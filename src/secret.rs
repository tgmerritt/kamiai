use std::collections::HashMap;
use std::fmt;
use std::net::IpAddr;
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use crate::client::BoxFuture;
use crate::error::Error;

/// A credential value whose `Debug` output is always redacted.
#[derive(Clone, PartialEq, Eq)]
pub struct Secret(String);

impl Secret {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    pub fn expose(&self) -> &str {
        &self.0
    }

    pub fn is_empty(&self) -> bool {
        self.0.trim().is_empty()
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<redacted>")
    }
}

impl From<&str> for Secret {
    fn from(value: &str) -> Self {
        Self::new(value)
    }
}

impl From<String> for Secret {
    fn from(value: String) -> Self {
        Self::new(value)
    }
}

/// Abstract secret lookup so OS keychains, env vars, and test fakes stay decoupled from core.
pub trait SecretStore: Send + Sync {
    fn get(&self, service: &str) -> Option<Secret>;
}

/// Simple in-memory `SecretStore` useful for tests and ephemeral CLI invocations.
#[derive(Debug, Default, Clone)]
pub struct MemorySecretStore {
    entries: Arc<RwLock<HashMap<String, Secret>>>,
}

impl MemorySecretStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert(&self, service: impl Into<String>, secret: impl Into<Secret>) {
        if let Ok(mut guard) = self.entries.write() {
            guard.insert(service.into(), secret.into());
        }
    }

    /// Removes the stored credential for `service`, returning `true` if one existed.
    pub fn remove(&self, service: &str) -> bool {
        self.entries
            .write()
            .ok()
            .and_then(|mut guard| guard.remove(service))
            .is_some()
    }

    /// Returns `true` if a non-empty credential is stored for `service`.
    pub fn contains(&self, service: &str) -> bool {
        self.entries
            .read()
            .ok()
            .and_then(|guard| guard.get(service).map(|s| !s.is_empty()))
            .unwrap_or(false)
    }

    /// Returns the sorted list of service names with non-empty secrets. Never returns secret values.
    pub fn services(&self) -> Vec<String> {
        let mut names: Vec<String> = self
            .entries
            .read()
            .ok()
            .map(|guard| {
                guard
                    .iter()
                    .filter(|(_, s)| !s.is_empty())
                    .map(|(k, _)| k.clone())
                    .collect()
            })
            .unwrap_or_default();
        names.sort();
        names
    }
}

impl SecretStore for MemorySecretStore {
    fn get(&self, service: &str) -> Option<Secret> {
        self.entries.read().ok()?.get(service).cloned()
    }
}

/// Async credential lookup for database, cache, vault, or remote secret backends.
pub trait AsyncSecretStore: Send + Sync {
    fn get<'a>(&'a self, service: &'a str) -> BoxFuture<'a, Result<Option<Secret>, Error>>;
}

/// Adapter that exposes any synchronous [`SecretStore`] as an [`AsyncSecretStore`].
#[derive(Clone)]
pub struct SyncSecretStore(Arc<dyn SecretStore>);

impl SyncSecretStore {
    pub fn new(inner: Arc<dyn SecretStore>) -> Self {
        Self(inner)
    }

    pub fn arc(inner: Arc<dyn SecretStore>) -> Arc<dyn AsyncSecretStore> {
        Arc::new(Self(inner))
    }
}

impl fmt::Debug for SyncSecretStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SyncSecretStore(<inner>)")
    }
}

impl AsyncSecretStore for SyncSecretStore {
    fn get<'a>(&'a self, service: &'a str) -> BoxFuture<'a, Result<Option<Secret>, Error>> {
        let result = self.0.get(service).filter(|s| !s.is_empty());
        Box::pin(async move { Ok(result) })
    }
}

type SyncLookupFn = Box<dyn Fn(&str) -> Option<Secret> + Send + Sync>;

/// Closure-backed synchronous [`SecretStore`].
pub struct FnSecretStore {
    lookup: SyncLookupFn,
}

impl FnSecretStore {
    pub fn new(lookup: impl Fn(&str) -> Option<Secret> + Send + Sync + 'static) -> Self {
        Self {
            lookup: Box::new(lookup),
        }
    }
}

impl fmt::Debug for FnSecretStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("FnSecretStore(<fn>)")
    }
}

impl SecretStore for FnSecretStore {
    fn get(&self, service: &str) -> Option<Secret> {
        (self.lookup)(service).filter(|s| !s.is_empty())
    }
}

type AsyncLookupFn =
    Box<dyn Fn(&str) -> BoxFuture<'static, Result<Option<Secret>, Error>> + Send + Sync>;

/// Closure-backed [`AsyncSecretStore`] for quick adapters around external SDKs.
pub struct AsyncFnSecretStore {
    lookup: AsyncLookupFn,
}

impl AsyncFnSecretStore {
    pub fn new(
        lookup: impl Fn(&str) -> BoxFuture<'static, Result<Option<Secret>, Error>>
            + Send
            + Sync
            + 'static,
    ) -> Self {
        Self {
            lookup: Box::new(lookup),
        }
    }
}

impl fmt::Debug for AsyncFnSecretStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AsyncFnSecretStore(<fn>)")
    }
}

impl AsyncSecretStore for AsyncFnSecretStore {
    fn get<'a>(&'a self, service: &'a str) -> BoxFuture<'a, Result<Option<Secret>, Error>> {
        let fut = (self.lookup)(service);
        Box::pin(async move { Ok(fut.await?.filter(|s| !s.is_empty())) })
    }
}

type EnvReaderFn = Arc<dyn Fn(&str) -> Option<String> + Send + Sync>;

/// Environment-variable credential lookup with standard provider defaults.
///
/// Built-in mappings:
/// - `"anthropic"` -> `ANTHROPIC_API_KEY`
/// - `"openai"` -> `OPENAI_API_KEY`
/// - `"google"` -> `GEMINI_API_KEY`, then `GOOGLE_API_KEY`
///
/// Any other service name is normalized to uppercase ASCII with `_` separators and checked
/// under `prefix` (default: `Some("KAMIAI_KEY_")`).
#[derive(Clone)]
pub struct EnvSecretStore {
    mappings: HashMap<String, Vec<String>>,
    prefix: Option<String>,
    reader: EnvReaderFn,
}

impl Default for EnvSecretStore {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for EnvSecretStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut keys: Vec<&String> = self.mappings.keys().collect();
        keys.sort();
        f.debug_struct("EnvSecretStore")
            .field("prefix", &self.prefix)
            .field("services", &keys)
            .finish()
    }
}

impl EnvSecretStore {
    pub fn new() -> Self {
        let mut mappings = HashMap::new();
        mappings.insert("anthropic".into(), vec!["ANTHROPIC_API_KEY".into()]);
        mappings.insert("openai".into(), vec!["OPENAI_API_KEY".into()]);
        mappings.insert(
            "google".into(),
            vec!["GEMINI_API_KEY".into(), "GOOGLE_API_KEY".into()],
        );
        Self {
            mappings,
            prefix: Some("KAMIAI_KEY_".into()),
            reader: Arc::new(|name| std::env::var(name).ok()),
        }
    }

    /// Sets or disables the fallback prefix for unmapped service names.
    pub fn with_prefix(mut self, prefix: Option<String>) -> Self {
        self.prefix = prefix;
        self
    }

    /// Maps a service name to an explicit environment variable (checked before any previous
    /// mapping for that service).
    pub fn map(mut self, service: impl Into<String>, env_var: impl Into<String>) -> Self {
        let service = service.into();
        let env_var = env_var.into();
        let list = self.mappings.entry(service).or_default();
        list.retain(|v| v != &env_var);
        list.insert(0, env_var);
        self
    }

    /// Overrides how environment variables are read (useful for deterministic unit tests).
    pub fn with_reader(mut self, reader: EnvReaderFn) -> Self {
        self.reader = reader;
        self
    }

    fn candidate_vars(&self, service: &str) -> Vec<String> {
        let mut vars = Vec::new();
        if let Some(mapped) = self.mappings.get(service) {
            vars.extend(mapped.iter().cloned());
        }
        if let Some(prefix) = &self.prefix {
            let normalized = normalize_env_suffix(service);
            if !normalized.is_empty() {
                let prefixed = format!("{prefix}{normalized}");
                if !vars.contains(&prefixed) {
                    vars.push(prefixed);
                }
            }
        }
        vars
    }
}

fn normalize_env_suffix(service: &str) -> String {
    let mut out = String::with_capacity(service.len());
    let mut last_underscore = true;
    for ch in service.chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch.to_ascii_uppercase());
            last_underscore = false;
        } else if !last_underscore {
            out.push('_');
            last_underscore = true;
        }
    }
    while out.ends_with('_') {
        out.pop();
    }
    out
}

impl SecretStore for EnvSecretStore {
    fn get(&self, service: &str) -> Option<Secret> {
        for var in self.candidate_vars(service) {
            if let Some(value) = (self.reader)(&var) {
                let secret = Secret::new(value);
                if !secret.is_empty() {
                    return Some(secret);
                }
            }
        }
        None
    }
}

impl AsyncSecretStore for EnvSecretStore {
    fn get<'a>(&'a self, service: &'a str) -> BoxFuture<'a, Result<Option<Secret>, Error>> {
        let result = SecretStore::get(self, service);
        Box::pin(async move { Ok(result) })
    }
}

/// Queries multiple synchronous [`SecretStore`] backends in order, returning the first hit.
#[derive(Default, Clone)]
pub struct ChainedSecretStore {
    stores: Vec<Arc<dyn SecretStore>>,
}

impl fmt::Debug for ChainedSecretStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ChainedSecretStore")
            .field("count", &self.stores.len())
            .finish()
    }
}

impl ChainedSecretStore {
    pub fn new(stores: Vec<Arc<dyn SecretStore>>) -> Self {
        Self { stores }
    }

    pub fn push(mut self, store: Arc<dyn SecretStore>) -> Self {
        self.stores.push(store);
        self
    }
}

impl SecretStore for ChainedSecretStore {
    fn get(&self, service: &str) -> Option<Secret> {
        for store in &self.stores {
            if let Some(secret) = store.get(service).filter(|s| !s.is_empty()) {
                return Some(secret);
            }
        }
        None
    }
}

/// Queries multiple [`AsyncSecretStore`] backends in order, returning the first non-empty hit.
///
/// By default, backend errors stop the chain immediately so database or vault failures are never
/// silently masked. Call [`Self::continue_on_error`] with `true` to treat errors as misses.
#[derive(Default, Clone)]
pub struct AsyncChainedSecretStore {
    stores: Vec<Arc<dyn AsyncSecretStore>>,
    continue_on_error: bool,
}

impl fmt::Debug for AsyncChainedSecretStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AsyncChainedSecretStore")
            .field("count", &self.stores.len())
            .field("continue_on_error", &self.continue_on_error)
            .finish()
    }
}

impl AsyncChainedSecretStore {
    pub fn new(stores: Vec<Arc<dyn AsyncSecretStore>>) -> Self {
        Self {
            stores,
            continue_on_error: false,
        }
    }

    pub fn push(mut self, store: Arc<dyn AsyncSecretStore>) -> Self {
        self.stores.push(store);
        self
    }

    pub fn continue_on_error(mut self, continue_on_error: bool) -> Self {
        self.continue_on_error = continue_on_error;
        self
    }
}

impl AsyncSecretStore for AsyncChainedSecretStore {
    fn get<'a>(&'a self, service: &'a str) -> BoxFuture<'a, Result<Option<Secret>, Error>> {
        Box::pin(async move {
            for store in &self.stores {
                match store.get(service).await {
                    Ok(Some(secret)) if !secret.is_empty() => return Ok(Some(secret)),
                    Ok(_) => continue,
                    Err(_) if self.continue_on_error => continue,
                    Err(err) => return Err(err),
                }
            }
            Ok(None)
        })
    }
}

/// TTL cache wrapping an [`AsyncSecretStore`].
pub struct CachedAsyncSecretStore {
    inner: Arc<dyn AsyncSecretStore>,
    ttl: Duration,
    cache_misses: bool,
    entries: Mutex<HashMap<String, (Instant, Option<Secret>)>>,
}

impl fmt::Debug for CachedAsyncSecretStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let len = self.entries.lock().map(|g| g.len()).unwrap_or(0);
        f.debug_struct("CachedAsyncSecretStore")
            .field("ttl", &self.ttl)
            .field("cache_misses", &self.cache_misses)
            .field("cached_entries", &len)
            .finish()
    }
}

impl CachedAsyncSecretStore {
    pub fn new(inner: Arc<dyn AsyncSecretStore>, ttl: Duration) -> Self {
        Self {
            inner,
            ttl,
            cache_misses: false,
            entries: Mutex::new(HashMap::new()),
        }
    }

    /// Controls whether missing (`None`) lookups are cached for `ttl` (default: `false`).
    pub fn with_cache_misses(mut self, cache_misses: bool) -> Self {
        self.cache_misses = cache_misses;
        self
    }

    /// Evicts a single service entry after key rotation or deletion.
    pub fn invalidate(&self, service: &str) {
        if let Ok(mut guard) = self.entries.lock() {
            guard.remove(service);
        }
    }

    /// Evicts all cached entries.
    pub fn clear(&self) {
        if let Ok(mut guard) = self.entries.lock() {
            guard.clear();
        }
    }
}

impl AsyncSecretStore for CachedAsyncSecretStore {
    fn get<'a>(&'a self, service: &'a str) -> BoxFuture<'a, Result<Option<Secret>, Error>> {
        Box::pin(async move {
            let now = Instant::now();
            if let Ok(mut guard) = self.entries.lock() {
                if let Some((expires_at, cached)) = guard.get(service) {
                    if now < *expires_at {
                        return Ok(cached.clone());
                    }
                    guard.remove(service);
                }
            }
            let value = self.inner.get(service).await?.filter(|s| !s.is_empty());
            if value.is_some() || self.cache_misses {
                if let Ok(mut guard) = self.entries.lock() {
                    guard.insert(
                        service.to_string(),
                        (Instant::now() + self.ttl, value.clone()),
                    );
                }
            }
            Ok(value)
        })
    }
}

/// Prefixes lookup keys with a scope identifier (for multi-tenant or per-user isolation).
#[derive(Clone)]
pub struct ScopedSecretStore {
    inner: Arc<dyn SecretStore>,
    scope: String,
    separator: String,
}

impl fmt::Debug for ScopedSecretStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScopedSecretStore")
            .field("scope", &self.scope)
            .field("separator", &self.separator)
            .finish()
    }
}

impl ScopedSecretStore {
    pub fn new(inner: Arc<dyn SecretStore>, scope: impl Into<String>) -> Self {
        Self {
            inner,
            scope: scope.into(),
            separator: ":".into(),
        }
    }

    pub fn with_separator(mut self, separator: impl Into<String>) -> Self {
        self.separator = separator.into();
        self
    }

    fn scoped_key(&self, service: &str) -> String {
        format!("{}{}{}", self.scope, self.separator, service)
    }
}

impl SecretStore for ScopedSecretStore {
    fn get(&self, service: &str) -> Option<Secret> {
        self.inner
            .get(&self.scoped_key(service))
            .filter(|s| !s.is_empty())
    }
}

/// Async variant of [`ScopedSecretStore`] for multi-tenant or per-user credential isolation.
#[derive(Clone)]
pub struct ScopedAsyncSecretStore {
    inner: Arc<dyn AsyncSecretStore>,
    scope: String,
    separator: String,
}

impl fmt::Debug for ScopedAsyncSecretStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScopedAsyncSecretStore")
            .field("scope", &self.scope)
            .field("separator", &self.separator)
            .finish()
    }
}

impl ScopedAsyncSecretStore {
    pub fn new(inner: Arc<dyn AsyncSecretStore>, scope: impl Into<String>) -> Self {
        Self {
            inner,
            scope: scope.into(),
            separator: ":".into(),
        }
    }

    pub fn with_separator(mut self, separator: impl Into<String>) -> Self {
        self.separator = separator.into();
        self
    }

    fn scoped_key(&self, service: &str) -> String {
        format!("{}{}{}", self.scope, self.separator, service)
    }
}

impl AsyncSecretStore for ScopedAsyncSecretStore {
    fn get<'a>(&'a self, service: &'a str) -> BoxFuture<'a, Result<Option<Secret>, Error>> {
        let key = self.scoped_key(service);
        Box::pin(async move { Ok(self.inner.get(&key).await?.filter(|s| !s.is_empty())) })
    }
}

/// Normalizes a user-supplied server address into a canonical `http://` or `https://` base URL
/// without trailing `/` or `/v1`.
///
/// When no scheme is provided, loopback and private-network addresses default to `http://` and
/// public hosts default to `https://`.
pub fn normalize_server_url(raw: &str) -> Result<String, Error> {
    let trimmed = raw.trim().trim_end_matches('/');
    let trimmed = trimmed
        .strip_suffix("/v1")
        .unwrap_or(trimmed)
        .trim_end_matches('/');
    if trimmed.is_empty() {
        return Err(Error::InvalidOutput(
            "server address cannot be empty".into(),
        ));
    }
    let with_scheme = if trimmed.contains("://") {
        trimmed.to_string()
    } else if is_private_or_local(trimmed) {
        format!("http://{trimmed}")
    } else {
        format!("https://{trimmed}")
    };
    let parsed = reqwest::Url::parse(&with_scheme)
        .map_err(|_| Error::InvalidOutput("invalid server address".into()))?;
    match parsed.scheme() {
        "http" | "https" => {}
        other => {
            return Err(Error::InvalidOutput(format!(
                "unsupported URL scheme `{other}` (expected http or https)"
            )));
        }
    }
    if parsed.host_str().is_none() {
        return Err(Error::InvalidOutput(
            "server address must include a host".into(),
        ));
    }
    Ok(with_scheme)
}

/// Returns true if the URL points to loopback, RFC1918 private space, link-local,
/// Tailscale CGNAT (`100.64.0.0/10`), `.local`, or `.ts.net`.
/// Rejects userinfo tricks (`user@host`) and numeric/hex IP obfuscations.
pub fn is_private_or_local(url_or_addr: &str) -> bool {
    let host = extract_host(url_or_addr);
    let Some(host) = host else {
        return false;
    };
    is_private_or_local_host(&host)
}

/// Returns true if the URL points strictly to the local machine (loopback).
pub fn is_loopback_url(url_or_addr: &str) -> bool {
    let Some(host) = extract_host(url_or_addr) else {
        return false;
    };
    is_loopback_host(&host)
}

/// Returns true when sending an API key to `url` is safe: HTTPS anywhere, or plaintext HTTP
/// only on loopback / private LAN / Tailscale addresses.
pub fn allows_key_over_url(url: &str) -> bool {
    let trimmed = url.trim();
    if let Some(rest) = trimmed.strip_prefix("https://") {
        // Ensure there is a valid host and no userinfo confusion.
        return extract_host(&format!("https://{rest}")).is_some();
    }
    if trimmed.starts_with("http://") {
        return is_private_or_local(trimmed);
    }
    false
}

/// True when the HTTP client would go to this machine or a private network, however the address is
/// written. [`is_private_or_local`] says no to an odd address, which is right for giving trust; for
/// keeping a proxy out, that would be wrong.
pub(crate) fn goes_to_private_host(url: &str) -> bool {
    let Ok(url) = reqwest::Url::parse(url.trim()) else {
        return false;
    };
    let host = url.host_str().unwrap_or_default();
    // A name may end with a dot, and an IPv4 address may be wrapped in an IPv6 one.
    let host = host.trim_matches(['[', ']']);
    let host = host.strip_suffix('.').unwrap_or(host);
    match host.parse::<IpAddr>().map(|ip| ip.to_canonical()) {
        // The address of "every interface" leads to this machine.
        Ok(ip) => ip.is_unspecified() || is_private_or_local_host(&ip.to_string()),
        Err(_) => host.ends_with(".localhost") || is_private_or_local_host(host),
    }
}

/// The scheme, host and port of a URL, for messages: the rest of it may hold a key.
pub(crate) fn origin_only(url: &str) -> String {
    let parsed = reqwest::Url::parse(url.trim()).ok();
    let Some((url, host)) = parsed.as_ref().and_then(|u| Some((u, u.host_str()?))) else {
        return "(an address that cannot be read)".into();
    };
    let port = url.port().map(|p| format!(":{p}")).unwrap_or_default();
    format!("{}://{host}{port}", url.scheme())
}

/// Canonical loopback spellings for credential lookup.
/// Only loopback hosts are expanded; non-loopback hosts are returned untouched so a key
/// never leaks to another machine.
pub fn canonical_loopback_keys(base_url: &str) -> Vec<String> {
    let clean = base_url.trim().trim_end_matches('/');
    let without_v1 = clean
        .strip_suffix("/v1")
        .unwrap_or(clean)
        .trim_end_matches('/');
    let mut keys = Vec::new();
    push_unique(&mut keys, clean);
    push_unique(&mut keys, without_v1);
    push_unique(&mut keys, &format!("{without_v1}/v1"));

    let Ok(parsed) = reqwest::Url::parse(clean) else {
        return keys;
    };
    let Some(host) = parsed.host_str() else {
        return keys;
    };
    if !is_loopback_host(host) {
        return keys;
    }

    let scheme = parsed.scheme();
    let port_part = parsed.port().map(|p| format!(":{p}")).unwrap_or_default();
    let path = parsed.path().trim_end_matches('/');
    let path_no_v1 = path
        .strip_suffix("/v1")
        .unwrap_or(path)
        .trim_end_matches('/');

    for sibling in ["127.0.0.1", "localhost", "[::1]"] {
        let base = format!("{scheme}://{sibling}{port_part}{path_no_v1}");
        push_unique(&mut keys, &base);
        push_unique(&mut keys, &format!("{base}/v1"));
    }
    keys
}

fn push_unique(out: &mut Vec<String>, s: &str) {
    if !s.is_empty() && !out.iter().any(|existing| existing == s) {
        out.push(s.to_string());
    }
}

fn extract_host(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    // Disallow userinfo `@` to prevent `http://127.0.0.1@evil.example` tricks.
    let authority = if let Some((_, rest)) = trimmed.split_once("://") {
        rest.split('/').next().unwrap_or(rest)
    } else {
        trimmed.split('/').next().unwrap_or(trimmed)
    };
    if authority.contains('@') {
        return None;
    }
    let with_scheme = if trimmed.contains("://") {
        trimmed.to_string()
    } else {
        format!("http://{trimmed}")
    };
    let parsed = reqwest::Url::parse(&with_scheme).ok()?;
    let host = parsed.host_str()?.to_lowercase();
    // Reject alternative numeric/hex IP encodings (e.g. `134744072`, `0x08080808`, `8.526344`).
    let raw_host = if authority.starts_with('[') {
        authority
            .split(']')
            .next()?
            .trim_start_matches('[')
            .to_lowercase()
    } else {
        authority.split(':').next()?.to_lowercase()
    };
    if raw_host != host {
        // Url::parse normalized something (like hex/decimal IP) into dotted quad.
        // Only allow IPv6 bracket differences.
        if !raw_host.contains(':') {
            return None;
        }
    }
    Some(host)
}

pub fn is_loopback_host(host: &str) -> bool {
    let clean = host.trim_matches(|c| c == '[' || c == ']').to_lowercase();
    if clean == "localhost" {
        return true;
    }
    match clean.parse::<IpAddr>() {
        Ok(ip) => ip.is_loopback(),
        Err(_) => false,
    }
}

fn is_private_or_local_host(host: &str) -> bool {
    let clean = host.trim_matches(|c| c == '[' || c == ']').to_lowercase();
    if clean == "localhost" || clean.ends_with(".local") || clean.ends_with(".ts.net") {
        return true;
    }
    match clean.parse::<IpAddr>() {
        Ok(IpAddr::V4(v4)) => {
            let o = v4.octets();
            let is_cgnat = o[0] == 100 && (o[1] & 0xc0) == 64;
            v4.is_loopback() || v4.is_private() || v4.is_link_local() || is_cgnat
        }
        Ok(IpAddr::V6(v6)) => {
            v6.is_loopback() || v6.is_unique_local() || v6.is_unicast_link_local()
        }
        Err(_) => false,
    }
}
