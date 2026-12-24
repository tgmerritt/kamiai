use std::collections::HashMap;
use std::fmt;
use std::net::IpAddr;
use std::sync::{Arc, RwLock};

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
}

impl SecretStore for MemorySecretStore {
    fn get(&self, service: &str) -> Option<Secret> {
        self.entries.read().ok()?.get(service).cloned()
    }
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
