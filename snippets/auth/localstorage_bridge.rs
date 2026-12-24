//! Boilerplate: Bridging browser `localStorage` to `kamiai`.
//!
//! Recommended pattern:
//! - Keep non-secret `kamiai::ui::UiConfig` in browser `localStorage` (`"kamiai:config"`).
//! - Keep API keys on the backend (PostgreSQL, MySQL, Redis, or OS Keychain).
//!
//! Opt-in BYOK pattern (shown below):
//! - The browser sends a JSON snapshot of `"kamiai:key:<service>"` entries over HTTPS.
//! - The backend parses it with `LocalStorageStore::from_json` and attaches it strictly to one
//!   `InferenceRequest` via `.with_secrets(...)` so credentials are never persisted or logged.

use std::sync::Arc;

use kamiai::stores::LocalStorageStore;
use kamiai::{Engine, Error, InferenceRequest, InferenceResponse};

/// Attaches browser-supplied BYOK credentials to a single request without storing them on disk
/// or mutating the shared `Engine`.
pub async fn infer_with_browser_keys(
    engine: &Engine,
    mut req: InferenceRequest,
    credentials_json: Option<&str>,
) -> Result<InferenceResponse, Error> {
    if let Some(raw_json) = credentials_json.filter(|s| !s.trim().is_empty()) {
        // Accepts either {"kamiai:key:openai":"sk-..."} or {"credentials":{"openai":"sk-..."}}.
        let store = LocalStorageStore::from_json(raw_json)?;
        req.set_secrets(Arc::new(store));
    }
    engine.infer(&req).await
}
