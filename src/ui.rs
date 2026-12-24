//! Standard UI configuration, connection status DTOs, and helpers for binding settings
//! pages to `kamiai` without ever exposing raw credentials to a frontend.
//!
//! Keep [`UiConfig`] in your application's normal config storage (JSON file, SQL row, or
//! browser `localStorage`) and keep API keys exclusively in a [`crate::SecretStore`] or
//! [`crate::AsyncSecretStore`].

use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::client::InferenceRequest;
use crate::cost::Budget;
use crate::discovery::{EndpointConfig, DEFAULT_LOCAL_PORTS};
use crate::engine::{Engine, EngineBuilder};
use crate::error::{Error, NetworkKind};
use crate::policy::{Effort, LocalityPolicy, Policy, SpendPolicy, Target, Tier};
use crate::provider::{Api, CostClass, ModelInfo, Registry};
use crate::secret::{
    allows_key_over_url, is_loopback_url, normalize_server_url, origin_only, AsyncSecretStore,
};

fn default_true() -> bool {
    true
}

fn default_openai_chat() -> Api {
    Api::OpenAiChat
}

fn default_connect_timeout_ms() -> u64 {
    1500
}

fn default_tier() -> Tier {
    Tier::Standard
}

/// Non-secret configuration for a user-added OpenAI-compatible or custom server.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CustomServerConfig {
    pub id: String,
    pub name: String,
    pub base_url: String,
    #[serde(default = "default_openai_chat")]
    pub api: Api,
    #[serde(default = "default_true")]
    pub free: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub locality_override: Option<LocalityPolicy>,
    #[serde(default = "default_true")]
    pub dynamic_models: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub static_models: Vec<ModelInfo>,
    #[serde(default = "default_connect_timeout_ms")]
    pub connect_timeout_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrency: Option<usize>,
    #[serde(default)]
    pub key_required: bool,
}

impl CustomServerConfig {
    /// Converts this UI configuration record into an [`EndpointConfig`].
    ///
    /// `key_service` is only populated when [`allows_key_over_url`] accepts the server URL,
    /// ensuring credentials are never sent over plaintext public HTTP.
    pub fn to_endpoint(&self) -> EndpointConfig {
        let key_service = allows_key_over_url(&self.base_url).then(|| self.base_url.clone());
        EndpointConfig {
            id: self.id.clone(),
            name: self.name.clone(),
            api: self.api,
            base_url: self.base_url.clone(),
            key_service,
            free: self.free,
            locality_override: self.locality_override,
            static_models: self.static_models.clone(),
            dynamic_models: self.dynamic_models,
            connect_timeout_ms: self.connect_timeout_ms,
            max_concurrency: self.max_concurrency,
        }
    }
}

/// A model manually added or pinned by the user even when absent from `/v1/models`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PinnedModelEntry {
    pub endpoint_id: String,
    pub model_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
}

/// Non-secret user preferences suitable for persistence in a config file, database, or
/// browser `localStorage`. Never holds API keys or tokens.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UiConfig {
    #[serde(default)]
    pub selected_target: Target,
    #[serde(default)]
    pub policy: Policy,
    #[serde(default = "default_tier")]
    pub default_tier: Tier,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_effort: Option<Effort>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub budget_microdollars: Option<u64>,
    /// Built-in provider IDs to enable. Empty means all non-local providers in [`Registry`].
    #[serde(default)]
    pub enabled_providers: Vec<String>,
    #[serde(default)]
    pub custom_servers: Vec<CustomServerConfig>,
    #[serde(default)]
    pub pinned_models: Vec<PinnedModelEntry>,
    #[serde(default = "default_true")]
    pub probe_local: bool,
}

impl Default for UiConfig {
    fn default() -> Self {
        Self {
            selected_target: Target::Auto,
            policy: Policy::default(),
            default_tier: Tier::Standard,
            default_effort: None,
            budget_microdollars: None,
            enabled_providers: Vec::new(),
            custom_servers: Vec::new(),
            pinned_models: Vec::new(),
            probe_local: true,
        }
    }
}

impl UiConfig {
    /// Expands this UI configuration into [`EndpointConfig`] values using `registry` for
    /// built-in providers, appending custom servers and merging any pinned models.
    pub fn to_endpoints(&self, registry: &Registry) -> Vec<EndpointConfig> {
        let mut endpoints = Vec::new();
        for spec in registry.iter() {
            if spec.id == "local" && self.enabled_providers.is_empty() {
                continue;
            }
            if !self.enabled_providers.is_empty()
                && !self.enabled_providers.iter().any(|id| id == &spec.id)
            {
                continue;
            }
            endpoints.push(EndpointConfig {
                id: spec.id.clone(),
                name: spec.name.clone(),
                api: spec.api,
                base_url: spec.base_url.clone(),
                key_service: spec.key_service.clone(),
                free: spec.free,
                locality_override: None,
                static_models: spec.models.clone(),
                dynamic_models: spec.models.is_empty(),
                connect_timeout_ms: default_connect_timeout_ms(),
                max_concurrency: None,
            });
        }
        for server in &self.custom_servers {
            if !endpoints.iter().any(|e| e.id == server.id) {
                endpoints.push(server.to_endpoint());
            }
        }
        for pinned in &self.pinned_models {
            if let Some(ep) = endpoints.iter_mut().find(|e| e.id == pinned.endpoint_id) {
                if !ep.static_models.iter().any(|m| m.id == pinned.model_id) {
                    let mut info = ModelInfo::unknown(&pinned.model_id);
                    if let Some(name) = &pinned.display_name {
                        if !name.trim().is_empty() {
                            info.name = name.trim().to_string();
                        }
                    }
                    ep.static_models.push(info);
                }
            }
        }
        endpoints
    }

    /// Creates an [`EngineBuilder`] pre-populated with all configured endpoints and budget.
    pub fn build_engine_builder(&self, registry: &Registry) -> EngineBuilder {
        let mut builder = Engine::builder();
        for endpoint in self.to_endpoints(registry) {
            builder = builder.endpoint(endpoint);
        }
        if let Some(limit) = self.budget_microdollars {
            builder = builder.budget(Budget::new(limit));
        }
        builder
    }

    /// Validates, normalizes, and registers a custom OpenAI-compatible server.
    ///
    /// Returns [`Error::UnsafeKeyUrl`] if `has_key` is `true` for a plaintext public HTTP URL.
    pub fn add_custom_server(
        &mut self,
        raw_url: &str,
        name: Option<String>,
        has_key: bool,
    ) -> Result<CustomServerConfig, Error> {
        let base_url = normalize_server_url(raw_url)?;
        if has_key && !allows_key_over_url(&base_url) {
            return Err(Error::UnsafeKeyUrl(origin_only(&base_url)));
        }
        if let Some(existing) = self
            .custom_servers
            .iter_mut()
            .find(|s| s.base_url == base_url)
        {
            if let Some(n) = name.filter(|n| !n.trim().is_empty()) {
                existing.name = n.trim().to_string();
            }
            existing.key_required = has_key;
            return Ok(existing.clone());
        }
        let host = base_url
            .split_once("://")
            .map(|(_, rest)| rest)
            .unwrap_or(&base_url);
        let display = name
            .map(|n| n.trim().to_string())
            .filter(|n| !n.is_empty())
            .unwrap_or_else(|| host.to_string());
        let entry = CustomServerConfig {
            id: base_url.clone(),
            name: display,
            base_url,
            api: Api::OpenAiChat,
            free: true,
            locality_override: None,
            dynamic_models: true,
            static_models: Vec::new(),
            connect_timeout_ms: default_connect_timeout_ms(),
            max_concurrency: None,
            key_required: has_key,
        };
        self.custom_servers.push(entry.clone());
        Ok(entry)
    }

    /// Removes a custom server by `id` or normalized `base_url`, along with its pinned models.
    pub fn remove_custom_server(&mut self, id_or_url: &str) -> bool {
        let normalized = normalize_server_url(id_or_url).ok();
        let before = self.custom_servers.len();
        let mut removed_ids = Vec::new();
        self.custom_servers.retain(|s| {
            let matches = s.id == id_or_url
                || s.base_url == id_or_url
                || normalized
                    .as_deref()
                    .is_some_and(|n| s.base_url == n || s.id == n);
            if matches {
                removed_ids.push(s.id.clone());
            }
            !matches
        });
        if !removed_ids.is_empty() {
            self.pinned_models
                .retain(|p| !removed_ids.iter().any(|id| id == &p.endpoint_id));
        }
        self.custom_servers.len() < before
    }

    /// Copies the saved target, policy, default tier, and effort onto an [`InferenceRequest`].
    pub fn apply_to_request(&self, req: &mut InferenceRequest) {
        req.target = self.selected_target.clone();
        req.policy = self.policy;
        req.job.tier = self.default_tier;
        req.job.effort = self.default_effort;
    }
}

/// Model menu entry safe to send to a browser or desktop UI.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UiModelOption {
    /// Combined UI identifier in `{endpoint_id}|{model_id}` format.
    pub id: String,
    pub endpoint_id: String,
    pub model_id: String,
    pub name: String,
    pub place: String,
    pub free: bool,
    pub cost_class: CostClass,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_per_mtok: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_per_mtok: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tier: Option<Tier>,
    pub pinned: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub missing: Option<String>,
}

/// Non-secret connection status for one configured or auto-discovered endpoint.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ConnectionStatus {
    pub id: String,
    pub name: String,
    pub api: Api,
    pub base_url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_service: Option<String>,
    pub has_key: bool,
    pub free: bool,
    pub locality: LocalityPolicy,
    pub destination_summary: String,
    pub models: Vec<UiModelOption>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub missing: Option<String>,
}

/// Result of a live connection check triggered from a settings page.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConnectionTestResult {
    pub ok: bool,
    pub endpoint_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answered_by: Option<String>,
    pub latency_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Plain-language data destination and billing disclosure for UI display.
pub fn destination_summary(endpoint: &EndpointConfig) -> String {
    let where_to = match endpoint.locality() {
        LocalityPolicy::LocalMachineOnly => "Requests stay on this machine",
        LocalityPolicy::PrivateNetwork => "Requests stay on your private network",
        LocalityPolicy::Any => "Requests are sent to an external provider",
    };
    let billing = if endpoint.free {
        "free"
    } else {
        "billed to your key"
    };
    format!("{where_to} ({billing}).")
}

/// Formats any [`Error`] into a concise, user-facing, secret-safe message.
pub fn describe_error(err: &Error) -> String {
    match err {
        Error::NoEndpoint => "No configured model endpoint is reachable.".into(),
        Error::NoFreeEndpoint => "No free model endpoint is available right now.".into(),
        Error::ConsentRequired(quote) => {
            format!("Paid fallback requires approval: {quote}.")
        }
        Error::BudgetExceeded {
            estimated_microdollars,
            remaining_microdollars,
        } => {
            format!(
                "Estimated cost ({estimated_microdollars} microdollars) exceeds remaining budget ({remaining_microdollars} microdollars)."
            )
        }
        Error::PriceUnknown { endpoint, model } => {
            format!("Price is unknown for {model} on {endpoint}; cannot enforce a budget.")
        }
        Error::Cancelled => "Request cancelled.".into(),
        Error::Unauthorized { endpoint, .. } => {
            format!("Credentials were rejected by {endpoint}.")
        }
        Error::RateLimited {
            endpoint,
            retry_after_ms,
            ..
        } => match retry_after_ms {
            Some(ms) => format!("Rate limited by {endpoint}; retry in {ms} ms."),
            None => format!("Rate limited by {endpoint}."),
        },
        Error::ContextTooLarge {
            endpoint, model, ..
        } => {
            format!("Input exceeds context window for {model} on {endpoint}.")
        }
        Error::ModelNotFound {
            endpoint, model, ..
        } => {
            format!("Model {model} was not found on {endpoint}.")
        }
        Error::Network { endpoint, kind, .. } => match kind {
            NetworkKind::Refused => format!("Connection refused by {endpoint}."),
            NetworkKind::TimedOut => format!("Connection to {endpoint} timed out."),
            NetworkKind::Dns => format!("Could not resolve host for {endpoint}."),
            NetworkKind::Other => format!("Network error reaching {endpoint}."),
        },
        Error::Stopped {
            endpoint, reason, ..
        } => {
            format!("Model on {endpoint} stopped early ({reason}).")
        }
        Error::InvalidOutput(msg) => format!("Invalid model output: {msg}"),
        Error::Provider {
            endpoint, status, ..
        } => {
            format!("{endpoint} returned HTTP {status}.")
        }
        Error::UnsafeKeyUrl(origin) => {
            format!("Refusing to send an API key over an insecure URL ({origin}).")
        }
        Error::SecretStore { service, message } => {
            format!("Credential store error for {service}: {message}")
        }
    }
}

/// Inspects configured endpoints (and optionally probes local ports) and returns UI-safe
/// connection status records without ever exposing raw secrets.
pub async fn discover_status(
    engine: &Engine,
    config: &UiConfig,
    registry: &Registry,
    secrets: &dyn AsyncSecretStore,
) -> Vec<ConnectionStatus> {
    let endpoints = config.to_endpoints(registry);
    let mut statuses = Vec::with_capacity(endpoints.len());
    let mut seen_bases = Vec::with_capacity(endpoints.len());

    for ep in &endpoints {
        seen_bases.push(ep.origin_base());
        let key_result = ep.resolve_key_async(secrets).await;
        let (has_key, key_err) = match key_result {
            Ok(Some(_)) => (true, None),
            Ok(None) => (false, None),
            Err(err) => (false, Some(describe_error(&err))),
        };

        let mut missing = key_err;
        let is_cloud_requiring_key = ep.key_service.is_some()
            && ep.locality() == LocalityPolicy::Any
            && !ep.free
            && !has_key;
        if missing.is_none() && is_cloud_requiring_key {
            missing = Some("Needs an API key".into());
        }

        let mut discovered_models = Vec::new();
        if missing.is_none() {
            if ep.dynamic_models {
                match engine.discover_endpoint_with_secrets(ep, secrets).await {
                    Ok(models) => discovered_models = models,
                    Err(Error::Unauthorized { .. }) => {
                        missing = Some("Invalid credentials".into());
                    }
                    Err(Error::Network { .. }) => {
                        missing = Some("Server unreachable".into());
                    }
                    Err(err) => {
                        missing = Some(describe_error(&err));
                    }
                }
            } else {
                discovered_models = ep.static_models.clone();
            }
        }

        // Merge pinned models for this endpoint when not already present.
        for pinned in config
            .pinned_models
            .iter()
            .filter(|p| p.endpoint_id == ep.id)
        {
            if !discovered_models.iter().any(|m| m.id == pinned.model_id) {
                let mut info = ModelInfo::unknown(&pinned.model_id);
                if let Some(name) = &pinned.display_name {
                    if !name.trim().is_empty() {
                        info.name = name.trim().to_string();
                    }
                }
                discovered_models.push(info);
            }
        }

        let models = discovered_models
            .into_iter()
            .map(|m| {
                let is_pinned = config
                    .pinned_models
                    .iter()
                    .any(|p| p.endpoint_id == ep.id && p.model_id == m.id);
                let cost_class = m.cost_class(ep.free);
                UiModelOption {
                    id: format!("{}|{}", ep.id, m.id),
                    endpoint_id: ep.id.clone(),
                    model_id: m.id,
                    name: m.name,
                    place: ep.name.clone(),
                    free: ep.free,
                    cost_class,
                    input_per_mtok: m.input_per_mtok,
                    output_per_mtok: m.output_per_mtok,
                    context: m.context,
                    tier: m.tier,
                    pinned: is_pinned,
                    missing: missing.clone(),
                }
            })
            .collect();

        statuses.push(ConnectionStatus {
            id: ep.id.clone(),
            name: ep.name.clone(),
            api: ep.api,
            base_url: ep.base_url.clone(),
            key_service: ep.key_service.clone(),
            has_key,
            free: ep.free,
            locality: ep.locality(),
            destination_summary: destination_summary(ep),
            models,
            missing,
        });
    }

    if config.probe_local {
        let probed = engine
            .probe_local_ports_detailed(DEFAULT_LOCAL_PORTS, Duration::from_millis(500))
            .await;
        for (ep, result) in probed {
            let origin = ep.origin_base();
            if seen_bases.iter().any(|b| b == &origin) {
                continue;
            }
            seen_bases.push(origin);
            let (models, missing) = match result {
                Ok(list) => (
                    list.into_iter()
                        .map(|m| {
                            let cost_class = m.cost_class(true);
                            UiModelOption {
                                id: format!("{}|{}", ep.id, m.id),
                                endpoint_id: ep.id.clone(),
                                model_id: m.id,
                                name: m.name,
                                place: if is_loopback_url(&ep.base_url) {
                                    "On this machine".into()
                                } else {
                                    ep.name.clone()
                                },
                                free: true,
                                cost_class,
                                input_per_mtok: m.input_per_mtok,
                                output_per_mtok: m.output_per_mtok,
                                context: m.context,
                                tier: m.tier,
                                pinned: false,
                                missing: None,
                            }
                        })
                        .collect(),
                    None,
                ),
                Err(Error::Unauthorized { .. }) => (Vec::new(), Some("Needs an API key".into())),
                Err(err) => (Vec::new(), Some(describe_error(&err))),
            };
            statuses.push(ConnectionStatus {
                id: ep.id.clone(),
                name: ep.name.clone(),
                api: ep.api,
                base_url: ep.base_url.clone(),
                key_service: ep.key_service.clone(),
                has_key: false,
                free: true,
                locality: ep.locality(),
                destination_summary: destination_summary(&ep),
                models,
                missing,
            });
        }
    }

    statuses
}

/// Runs a live readiness check against `endpoint` using caller-supplied `secrets` without
/// mutating stored credentials or shared discovery caches.
///
/// When `model_id` is `None`, probes model discovery. When `model_id` is `Some(id)`, sends a
/// minimal JSON inference prompt pinned to that endpoint and model.
pub async fn test_connection(
    engine: &Engine,
    endpoint: &EndpointConfig,
    model_id: Option<&str>,
    secrets: Arc<dyn AsyncSecretStore>,
) -> ConnectionTestResult {
    let started = Instant::now();
    if let Err(err) = endpoint.resolve_key_async(secrets.as_ref()).await {
        return ConnectionTestResult {
            ok: false,
            endpoint_id: endpoint.id.clone(),
            model_id: model_id.map(str::to_string),
            answered_by: None,
            latency_ms: started.elapsed().as_millis() as u64,
            error: Some(describe_error(&err)),
        };
    }

    let Some(model) = model_id.filter(|m| !m.trim().is_empty()) else {
        return match engine
            .discover_endpoint_with_secrets(endpoint, secrets.as_ref())
            .await
        {
            Ok(models) => ConnectionTestResult {
                ok: true,
                endpoint_id: endpoint.id.clone(),
                model_id: models.first().map(|m| m.id.clone()),
                answered_by: None,
                latency_ms: started.elapsed().as_millis() as u64,
                error: None,
            },
            Err(err) => ConnectionTestResult {
                ok: false,
                endpoint_id: endpoint.id.clone(),
                model_id: None,
                answered_by: None,
                latency_ms: started.elapsed().as_millis() as u64,
                error: Some(describe_error(&err)),
            },
        };
    };

    let mut test_ep = endpoint.clone();
    test_ep.dynamic_models = false;
    test_ep.static_models = vec![ModelInfo::unknown(model)];
    let temp_engine = Engine::builder()
        .async_secrets(secrets)
        .request_timeout(Duration::from_secs(30))
        .breaker_ttl(Duration::ZERO)
        .endpoint(test_ep)
        .build();

    let mut req = InferenceRequest::new("Reply with JSON: {\"ready\": true}");
    req.system = "This only tests the connection. Reply immediately.".into();
    req.max_tokens = 32;
    req.json_schema = Some(json!({
        "type": "object",
        "properties": { "ready": { "type": "boolean" } },
        "required": ["ready"],
        "additionalProperties": false
    }));
    req.policy.spend = SpendPolicy::Unrestricted;
    req.target = Target::Pinned {
        endpoint: endpoint.id.clone(),
        model: model.to_string(),
    };

    match temp_engine.infer(&req).await {
        Ok(resp) => ConnectionTestResult {
            ok: true,
            endpoint_id: endpoint.id.clone(),
            model_id: Some(resp.model_id),
            answered_by: resp.answered_by,
            latency_ms: started.elapsed().as_millis() as u64,
            error: None,
        },
        Err(err) => ConnectionTestResult {
            ok: false,
            endpoint_id: endpoint.id.clone(),
            model_id: Some(model.to_string()),
            answered_by: None,
            latency_ms: started.elapsed().as_millis() as u64,
            error: Some(describe_error(&err)),
        },
    }
}
