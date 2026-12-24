use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::client::{key_refused, read_body, read_error, read_json};
use crate::error::Error;
use crate::policy::LocalityPolicy;
use crate::provider::{Api, ModelInfo};
use crate::secret::{
    allows_key_over_url, canonical_loopback_keys, goes_to_private_host, is_loopback_url,
    is_private_or_local, origin_only, AsyncSecretStore, Secret, SecretStore,
};

/// Standard loopback ports used by popular local model servers.
pub const DEFAULT_LOCAL_PORTS: &[u16] = &[11434, 1234, 8422, 8000, 10240, 8080];

/// Configuration for one endpoint (cloud provider, local server, or private LAN/VPN host).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EndpointConfig {
    pub id: String,
    pub name: String,
    pub api: Api,
    /// Base URL without trailing slash. For OpenAI-compatible servers, include `/v1` or omit it;
    /// discovery normalizes `/v1/models` automatically.
    pub base_url: String,
    #[serde(default)]
    pub key_service: Option<String>,
    #[serde(default)]
    pub free: bool,
    /// Optional locality override (for example, marking a mock test server as PrivateNetwork).
    #[serde(default)]
    pub locality_override: Option<LocalityPolicy>,
    #[serde(default)]
    pub static_models: Vec<ModelInfo>,
    /// When true, query `GET /v1/models` live and cache results for `discovery_ttl`.
    #[serde(default)]
    pub dynamic_models: bool,
    #[serde(default = "default_connect_timeout_ms")]
    pub connect_timeout_ms: u64,
    /// Optional explicit cap on simultaneous in-flight requests to this endpoint.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrency: Option<usize>,
}

fn default_connect_timeout_ms() -> u64 {
    1200
}

impl EndpointConfig {
    /// Classifies where this endpoint lives based on its URL (or explicit override).
    pub fn locality(&self) -> LocalityPolicy {
        if let Some(ov) = self.locality_override {
            return ov;
        }
        if is_loopback_url(&self.base_url) {
            LocalityPolicy::LocalMachineOnly
        } else if is_private_or_local(&self.base_url) {
            LocalityPolicy::PrivateNetwork
        } else {
            LocalityPolicy::Any
        }
    }

    /// Returns true if this endpoint is allowed under the caller's `LocalityPolicy`.
    pub fn allowed_by(&self, policy: LocalityPolicy) -> bool {
        match policy {
            LocalityPolicy::Any => true,
            LocalityPolicy::PrivateNetwork => matches!(
                self.locality(),
                LocalityPolicy::LocalMachineOnly | LocalityPolicy::PrivateNetwork
            ),
            LocalityPolicy::LocalMachineOnly => self.locality() == LocalityPolicy::LocalMachineOnly,
        }
    }

    /// True when a proxy must not stand between: the server is on this machine or a private network,
    /// or was declared to be.
    pub(crate) fn is_direct(&self) -> bool {
        self.locality() != LocalityPolicy::Any || goes_to_private_host(&self.base_url)
    }

    /// Normalized base URL ending with no trailing slash.
    pub fn clean_base(&self) -> &str {
        self.base_url.trim_end_matches('/')
    }

    /// Base URL guaranteed to include `/v1` (unless it already ends with `/v1` or a version segment like `/v1beta/openai`).
    pub fn v1_base(&self) -> String {
        let base = self.clean_base();
        if base.ends_with("/v1") || base.contains("/v1beta") {
            base.to_string()
        } else {
            format!("{base}/v1")
        }
    }

    /// The base URL that the paths of the API go behind: as it was given when `exact`, else with `/v1`.
    pub(crate) fn api_base(&self, exact: bool) -> String {
        if exact {
            self.clean_base().to_string()
        } else {
            self.v1_base()
        }
    }

    /// Server origin base URL with trailing `/v1` or `/v1beta/openai` stripped for non-versioned probes.
    pub fn origin_base(&self) -> String {
        let base = self.clean_base();
        let stripped = base
            .strip_suffix("/v1beta/openai")
            .or_else(|| base.strip_suffix("/v1"))
            .unwrap_or(base);
        stripped.trim_end_matches('/').to_string()
    }

    /// Resolves the credential for this endpoint, checking canonical loopback spellings when applicable.
    pub fn resolve_key(&self, secrets: &dyn SecretStore) -> Result<Option<Secret>, Error> {
        let Some(service) = &self.key_service else {
            return Ok(None);
        };
        let mut found = secrets.get(service);
        if found.is_none() && is_loopback_url(&self.base_url) {
            for candidate in canonical_loopback_keys(&self.base_url) {
                if let Some(s) = secrets.get(&format!("local:{candidate}")) {
                    found = Some(s);
                    break;
                }
                if let Some(s) = secrets.get(&candidate) {
                    found = Some(s);
                    break;
                }
            }
        }
        if let Some(secret) = &found {
            if !secret.is_empty() && !allows_key_over_url(&self.base_url) {
                return Err(Error::UnsafeKeyUrl(origin_only(&self.base_url)));
            }
        }
        Ok(found.filter(|s| !s.is_empty()))
    }

    /// Resolves the credential for this endpoint using an [`AsyncSecretStore`], checking
    /// canonical loopback spellings when applicable.
    pub async fn resolve_key_async(
        &self,
        secrets: &dyn AsyncSecretStore,
    ) -> Result<Option<Secret>, Error> {
        let Some(service) = &self.key_service else {
            return Ok(None);
        };
        let mut found = secrets.get(service).await?;
        if found.is_none() && is_loopback_url(&self.base_url) {
            for candidate in canonical_loopback_keys(&self.base_url) {
                if let Some(s) = secrets.get(&format!("local:{candidate}")).await? {
                    found = Some(s);
                    break;
                }
                if let Some(s) = secrets.get(&candidate).await? {
                    found = Some(s);
                    break;
                }
            }
        }
        if let Some(secret) = &found {
            if !secret.is_empty() && !allows_key_over_url(&self.base_url) {
                return Err(Error::UnsafeKeyUrl(origin_only(&self.base_url)));
            }
        }
        Ok(found.filter(|s| !s.is_empty()))
    }
}

/// Result of discovering an endpoint's models and optional stream concurrency limit.
#[derive(Debug, Clone)]
pub struct DiscoveredEndpoint {
    pub models: Vec<ModelInfo>,
    pub max_concurrency: Option<usize>,
}

/// TTL-cached model discovery per endpoint.
#[derive(Debug)]
pub struct DiscoveryCache {
    ttl: Duration,
    entries: Mutex<HashMap<String, (Instant, DiscoveredEndpoint)>>,
}

impl Default for DiscoveryCache {
    fn default() -> Self {
        Self::new(Duration::from_secs(30))
    }
}

impl DiscoveryCache {
    pub fn new(ttl: Duration) -> Self {
        Self {
            ttl,
            entries: Mutex::new(HashMap::new()),
        }
    }

    pub fn get(&self, endpoint_id: &str) -> Option<Vec<ModelInfo>> {
        self.get_discovered(endpoint_id).map(|d| d.models)
    }

    pub fn get_discovered(&self, endpoint_id: &str) -> Option<DiscoveredEndpoint> {
        let mut guard = self.entries.lock().expect("discovery cache lock");
        let now = Instant::now();
        match guard.get(endpoint_id) {
            Some((expires, entry)) if now < *expires => Some(entry.clone()),
            Some(_) => {
                guard.remove(endpoint_id);
                None
            }
            None => None,
        }
    }

    pub fn put(&self, endpoint_id: &str, models: Vec<ModelInfo>) {
        self.put_discovered(
            endpoint_id,
            DiscoveredEndpoint {
                models,
                max_concurrency: None,
            },
        );
    }

    pub fn put_discovered(&self, endpoint_id: &str, discovered: DiscoveredEndpoint) {
        let mut guard = self.entries.lock().expect("discovery cache lock");
        guard.insert(
            endpoint_id.to_string(),
            (Instant::now() + self.ttl, discovered),
        );
    }

    pub fn invalidate(&self, endpoint_id: &str) {
        let mut guard = self.entries.lock().expect("discovery cache lock");
        guard.remove(endpoint_id);
    }
}

/// Fetches models from `GET {v1_base}/models` and merges any server-reported context lengths.
pub async fn fetch_models(
    http: &reqwest::Client,
    endpoint: &EndpointConfig,
    key: Option<&Secret>,
) -> Result<Vec<ModelInfo>, Error> {
    fetch_models_with_capacity(http, endpoint, key)
        .await
        .map(|d| d.models)
}

/// Fetches models from `GET {v1_base}/models` and performs best-effort concurrency capacity discovery.
pub async fn fetch_models_with_capacity(
    http: &reqwest::Client,
    endpoint: &EndpointConfig,
    key: Option<&Secret>,
) -> Result<DiscoveredEndpoint, Error> {
    fetch_models_behind(http, endpoint, key, false).await
}

/// The same, with the base URL as it was given when `exact_base`.
pub(crate) async fn fetch_models_behind(
    http: &reqwest::Client,
    endpoint: &EndpointConfig,
    key: Option<&Secret>,
    exact_base: bool,
) -> Result<DiscoveredEndpoint, Error> {
    let url = format!("{}/models", endpoint.api_base(exact_base));
    let mut rb = http
        .get(&url)
        .timeout(Duration::from_millis(endpoint.connect_timeout_ms.max(200)));
    if let Some(secret) = key {
        match endpoint.api {
            Api::Anthropic => {
                rb = rb
                    .header("x-api-key", secret.expose())
                    .header("anthropic-version", "2023-06-01");
            }
            _ => {
                rb = rb.bearer_auth(secret.expose());
            }
        }
    }
    let resp = rb
        .send()
        .await
        .map_err(|e| Error::network(&endpoint.id, "", e))?;
    let status = resp.status();
    if !status.is_success() {
        let text = read_error(resp).await;
        if key_refused(endpoint.api, status.as_u16(), &text) {
            return Err(Error::Unauthorized {
                endpoint: endpoint.id.clone(),
                message: format!("HTTP {status} from /models"),
            });
        }
        return Err(Error::Provider {
            endpoint: endpoint.id.clone(),
            status: status.as_u16(),
            message: "failed to list models".into(),
        });
    }
    let header_cap = parse_concurrency_headers(resp.headers());
    let body = read_json(&endpoint.id, "invalid /models JSON: ", resp).await?;
    let models = parse_models_response(&body);
    let mut max_concurrency = header_cap.or_else(|| parse_models_concurrency(&body));
    if max_concurrency.is_none() && endpoint.dynamic_models && endpoint.api == Api::OpenAiChat {
        max_concurrency = probe_endpoint_capacity(http, endpoint, key).await;
    }
    Ok(DiscoveredEndpoint {
        models,
        max_concurrency,
    })
}

fn parse_concurrency_headers(headers: &reqwest::header::HeaderMap) -> Option<usize> {
    for name in [
        "x-max-concurrency",
        "x-concurrency-limit",
        "x-vllm-max-num-seqs",
    ] {
        if let Some(val) = headers.get(name).and_then(|v| v.to_str().ok()) {
            if let Ok(n) = val.trim().parse::<usize>() {
                if n > 0 {
                    return Some(n);
                }
            }
        }
    }
    None
}

fn parse_positive_usize(v: &Value) -> Option<usize> {
    v.as_u64()
        .and_then(|n| usize::try_from(n).ok())
        .filter(|&n| n > 0)
}

fn parse_models_concurrency(v: &Value) -> Option<usize> {
    const KEYS: &[&str] = &[
        "max_num_seqs",
        "max_concurrency",
        "max_concurrent_requests",
        "total_slots",
        "num_parallel",
    ];
    for key in KEYS {
        if let Some(n) = v.get(*key).and_then(parse_positive_usize) {
            return Some(n);
        }
    }
    if let Some(items) = v.get("data").and_then(Value::as_array) {
        for item in items {
            for key in KEYS {
                if let Some(n) = item.get(*key).and_then(parse_positive_usize) {
                    return Some(n);
                }
            }
        }
    }
    None
}

fn parse_server_info_concurrency(v: &Value) -> Option<usize> {
    const KEYS: &[&str] = &[
        "max_num_seqs",
        "max_running_requests",
        "max_concurrency",
        "max_concurrent_requests",
        "total_slots",
    ];
    for key in KEYS {
        if let Some(n) = v.get(*key).and_then(parse_positive_usize) {
            return Some(n);
        }
    }
    for nested in ["model_config", "scheduler_config", "config"] {
        if let Some(obj) = v.get(nested) {
            for key in KEYS {
                if let Some(n) = obj.get(*key).and_then(parse_positive_usize) {
                    return Some(n);
                }
            }
        }
    }
    None
}

fn parse_prometheus_concurrency(text: &str) -> Option<usize> {
    const METRIC_KEYS: &[&str] = &[
        "vllm:engine_max_num_seqs",
        "vllm:scheduler_max_num_seqs",
        "vllm:max_num_seqs",
        "max_num_seqs",
    ];
    for raw_line in text.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((name_part, val_part)) = line.split_once(char::is_whitespace) else {
            continue;
        };
        let metric_name = name_part.split('{').next().unwrap_or(name_part);
        if !METRIC_KEYS.contains(&metric_name) {
            continue;
        }
        let token = val_part.split_whitespace().next().unwrap_or_default();
        if let Ok(parsed) = token.parse::<f64>() {
            if parsed.is_finite() && parsed >= 1.0 {
                return Some(parsed.round() as usize);
            }
        }
    }
    None
}

/// Best-effort capacity probe for llama.cpp (`/props`, `/slots`) and vLLM (`/server_info`, `/metrics`).
/// Never returns errors or trips circuit breakers.
async fn probe_endpoint_capacity(
    http: &reqwest::Client,
    endpoint: &EndpointConfig,
    key: Option<&Secret>,
) -> Option<usize> {
    let origin = endpoint.origin_base();
    let timeout = Duration::from_millis(endpoint.connect_timeout_ms.clamp(200, 1000));

    // 1. llama.cpp GET /props -> total_slots
    if let Some(body) = get_json_best_effort(http, &format!("{origin}/props"), key, timeout).await {
        if let Some(n) = body.get("total_slots").and_then(parse_positive_usize) {
            return Some(n);
        }
    }

    // 2. llama.cpp GET /slots -> array length
    if let Some(body) = get_json_best_effort(http, &format!("{origin}/slots"), key, timeout).await {
        if let Some(arr) = body.as_array() {
            if !arr.is_empty() {
                return Some(arr.len());
            }
        }
    }

    // 3. vLLM / SGLang GET /server_info
    if let Some(body) =
        get_json_best_effort(http, &format!("{origin}/server_info"), key, timeout).await
    {
        if let Some(n) = parse_server_info_concurrency(&body) {
            return Some(n);
        }
    }

    // 4. vLLM Prometheus GET /metrics
    if let Some(text) = get_text_best_effort(http, &format!("{origin}/metrics"), key, timeout).await
    {
        if let Some(n) = parse_prometheus_concurrency(&text) {
            return Some(n);
        }
    }

    None
}

async fn get_json_best_effort(
    http: &reqwest::Client,
    url: &str,
    key: Option<&Secret>,
    timeout: Duration,
) -> Option<Value> {
    let mut rb = http.get(url).timeout(timeout);
    if let Some(secret) = key {
        rb = rb.bearer_auth(secret.expose());
    }
    let resp = rb.send().await.ok()?;
    if !resp.status().is_success() {
        return None;
    }
    read_json("", "", resp).await.ok()
}

async fn get_text_best_effort(
    http: &reqwest::Client,
    url: &str,
    key: Option<&Secret>,
    timeout: Duration,
) -> Option<String> {
    let mut rb = http.get(url).timeout(timeout);
    if let Some(secret) = key {
        rb = rb.bearer_auth(secret.expose());
    }
    let resp = rb.send().await.ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let body = read_body("", "", resp).await.ok()?;
    Some(String::from_utf8_lossy(&body).into_owned())
}

fn parse_created(item: &Value) -> Option<u64> {
    parse_created_value(item.get("created")).or_else(|| parse_created_value(item.get("created_at")))
}

fn parse_created_value(val: Option<&Value>) -> Option<u64> {
    let val = val?;
    if let Some(n) = val.as_u64() {
        return (n > 0).then_some(n);
    }
    if let Some(s) = val.as_str() {
        return parse_rfc3339_unix_secs(s.trim());
    }
    None
}

fn parse_rfc3339_unix_secs(s: &str) -> Option<u64> {
    let b = s.as_bytes();
    if !b.is_ascii() || b.len() < 20 {
        return None;
    }
    if b[4] != b'-'
        || b[7] != b'-'
        || !matches!(b[10], b'T' | b't' | b' ')
        || b[13] != b':'
        || b[16] != b':'
    {
        return None;
    }
    let year: i64 = s[0..4].parse().ok()?;
    let month: u32 = s[5..7].parse().ok()?;
    let day: u32 = s[8..10].parse().ok()?;
    let hour: u32 = s[11..13].parse().ok()?;
    let minute: u32 = s[14..16].parse().ok()?;
    let second: u32 = s[17..19].parse().ok()?;

    if !(1..=12).contains(&month) || day < 1 || day > days_in_month(year, month) {
        return None;
    }
    if hour > 23 || minute > 59 || second > 60 {
        return None;
    }

    let mut idx = 19;
    if idx < b.len() && b[idx] == b'.' {
        idx += 1;
        let frac_start = idx;
        while idx < b.len() && b[idx].is_ascii_digit() {
            idx += 1;
        }
        if idx == frac_start {
            return None;
        }
    }

    let tz = &s[idx..];
    let offset_secs: i64 = match tz {
        "Z" | "z" => 0,
        _ if tz.len() == 6 && tz.as_bytes()[3] == b':' => {
            let sign: i64 = match tz.as_bytes()[0] {
                b'+' => 1,
                b'-' => -1,
                _ => return None,
            };
            let off_h: i64 = tz[1..3].parse().ok()?;
            let off_m: i64 = tz[4..6].parse().ok()?;
            if off_h > 23 || off_m > 59 {
                return None;
            }
            sign * (off_h * 3600 + off_m * 60)
        }
        _ => return None,
    };

    let days = days_from_civil(year, month, day);
    let secs = days.checked_mul(86_400)?
        + i64::from(hour) * 3600
        + i64::from(minute) * 60
        + i64::from(second)
        - offset_secs;
    (secs > 0).then_some(secs as u64)
}

fn days_in_month(year: i64, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            let leap = (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0);
            if leap {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

/// Howard Hinnant's algorithm: days since 1970-01-01.
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = year - i64::from(month <= 2);
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400) as u64;
    let m = u64::from(month);
    let d = u64::from(day);
    let doy = (153 * if m > 2 { m - 3 } else { m + 9 } + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe as i64 - 719_468
}

fn parse_models_response(v: &Value) -> Vec<ModelInfo> {
    let mut out = Vec::new();
    let Some(items) = v.get("data").and_then(Value::as_array) else {
        return out;
    };
    for item in items {
        let Some(raw_id) = item.get("id").and_then(Value::as_str) else {
            continue;
        };
        let id = raw_id.strip_prefix("models/").unwrap_or(raw_id);
        let lower = id.to_lowercase();
        if ["embed", "whisper", "rerank", "tts"]
            .iter()
            .any(|skip| lower.contains(skip))
        {
            continue;
        }
        let mut info = ModelInfo::unknown(id);
        let display = ["display_name", "name"].into_iter().find_map(|k| {
            item.get(k)
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
        });
        info.name = display.unwrap_or(id).to_string();
        info.created = parse_created(item);
        info.context = item
            .get("max_model_len")
            .or_else(|| item.get("context_length"))
            .or_else(|| item.get("context_window"))
            .and_then(Value::as_u64);
        out.push(info);
    }
    out
}

/// Probes a list of loopback ports concurrently for OpenAI-compatible servers,
/// also reporting servers that respond with HTTP 401 or 403 (`Err(Error::Unauthorized { .. })`).
/// Ports where nothing listens and servers that do not answer like a model server are omitted.
/// No credentials are ever sent by the probe. Give it a client that uses no proxy, as from
/// [`crate::client::build_direct_http_client`].
pub async fn probe_local_ports_detailed(
    http: &reqwest::Client,
    ports: &[u16],
    timeout: Duration,
) -> Vec<(EndpointConfig, Result<Vec<ModelInfo>, Error>)> {
    let mut handles = Vec::with_capacity(ports.len());
    for &port in ports {
        let client = http.clone();
        handles.push(tokio::spawn(async move {
            let endpoint = EndpointConfig {
                id: format!("local-{port}"),
                name: format!("Local ({port})"),
                api: Api::OpenAiChat,
                base_url: format!("http://127.0.0.1:{port}/v1"),
                key_service: None,
                free: true,
                locality_override: Some(LocalityPolicy::LocalMachineOnly),
                static_models: Vec::new(),
                dynamic_models: true,
                connect_timeout_ms: timeout.as_millis() as u64,
                max_concurrency: None,
            };
            match fetch_models(&client, &endpoint, None).await {
                Ok(models) if !models.is_empty() => Some((endpoint, Ok(models))),
                Err(err @ Error::Unauthorized { .. }) => Some((endpoint, Err(err))),
                _ => None,
            }
        }));
    }
    let mut found = Vec::new();
    for h in handles {
        if let Ok(Some(item)) = h.await {
            found.push(item);
        }
    }
    found
}

/// Probes a list of loopback ports concurrently for OpenAI-compatible servers.
pub async fn probe_local_ports(
    http: &reqwest::Client,
    ports: &[u16],
    timeout: Duration,
) -> Vec<(EndpointConfig, Vec<ModelInfo>)> {
    probe_local_ports_detailed(http, ports, timeout)
        .await
        .into_iter()
        .filter_map(|(ep, res)| res.ok().map(|models| (ep, models)))
        .collect()
}
