//! Boilerplate: Desktop Tauri IPC commands exposing `kamiai::ui` and OS Keychain storage.
//!
//! Copy into your Tauri app crate (matches `snippets/ui/client.ts` `createIpcClient`).

use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use kamiai::ui::{
    describe_error, discover_status, test_connection, ConnectionStatus, ConnectionTestResult,
    UiConfig,
};
use kamiai::{BlockingEngine, Error, InferenceRequest, Registry, SecretStore, SyncSecretStore};
use serde_json::{json, Value};

pub struct KamiaiDesktopState {
    pub config_path: PathBuf,
    pub registry: Registry,
    pub config: Mutex<UiConfig>,
    pub secrets: Arc<dyn SecretStore>,
}

fn load_config(path: &PathBuf) -> UiConfig {
    std::fs::read_to_string(path)
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or_default()
}

fn save_config_file(path: &PathBuf, config: &UiConfig) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    }
    let json = serde_json::to_string_pretty(config).map_err(|e| e.to_string())?;
    std::fs::write(path, json).map_err(|e| e.to_string())
}

fn build_blocking(state: &KamiaiDesktopState, cfg: &UiConfig) -> Result<BlockingEngine, String> {
    let engine = cfg
        .build_engine_builder(&state.registry)
        .secrets(state.secrets.clone())
        .build();
    BlockingEngine::new(engine).map_err(|e| describe_error(&e))
}

#[tauri::command]
pub fn kamiai_get_config(state: tauri::State<'_, KamiaiDesktopState>) -> UiConfig {
    state.config.lock().expect("config lock").clone()
}

#[tauri::command]
pub fn kamiai_save_config(
    state: tauri::State<'_, KamiaiDesktopState>,
    config: UiConfig,
) -> Result<UiConfig, String> {
    save_config_file(&state.config_path, &config)?;
    *state.config.lock().expect("config lock") = config.clone();
    Ok(config)
}

#[tauri::command]
pub fn kamiai_connections(
    state: tauri::State<'_, KamiaiDesktopState>,
) -> Result<Vec<ConnectionStatus>, String> {
    let cfg = state.config.lock().expect("config lock").clone();
    let blocking = build_blocking(&state, &cfg)?;
    let rt = tokio::runtime::Handle::current();
    let secrets = SyncSecretStore::arc(state.secrets.clone());
    Ok(rt.block_on(discover_status(
        blocking.engine(),
        &cfg,
        &state.registry,
        secrets.as_ref(),
    )))
}

#[tauri::command]
pub fn kamiai_test_connection(
    state: tauri::State<'_, KamiaiDesktopState>,
    endpoint_id: String,
    model_id: Option<String>,
) -> Result<ConnectionTestResult, String> {
    let cfg = state.config.lock().expect("config lock").clone();
    let endpoints = cfg.to_endpoints(&state.registry);
    let endpoint = endpoints
        .iter()
        .find(|e| e.id == endpoint_id)
        .ok_or_else(|| "Unknown endpoint".to_string())?;
    let blocking = build_blocking(&state, &cfg)?;
    let rt = tokio::runtime::Handle::current();
    let secrets = SyncSecretStore::arc(state.secrets.clone());
    Ok(rt.block_on(test_connection(
        blocking.engine(),
        endpoint,
        model_id.as_deref(),
        secrets,
    )))
}

#[tauri::command]
pub fn kamiai_infer(
    state: tauri::State<'_, KamiaiDesktopState>,
    prompt: String,
    system: Option<String>,
    consent_granted: Option<bool>,
) -> Result<Value, String> {
    let cfg = state.config.lock().expect("config lock").clone();
    let blocking = build_blocking(&state, &cfg)?;
    let mut req = InferenceRequest::new(prompt);
    if let Some(sys) = system {
        req.system = sys;
    }
    cfg.apply_to_request(&mut req);
    req.consent_granted = consent_granted.unwrap_or(false);

    match blocking.infer(&req) {
        Ok(resp) => Ok(json!({
            "status": "ok",
            "text": resp.text,
            "json": resp.json,
            "endpoint_id": resp.endpoint_id,
            "model_id": resp.model_id,
            "answered_by": resp.answered_by,
            "was_free": resp.was_free,
            "cost_microdollars": resp.cost_microdollars,
            "stop_reason": resp.stop_reason,
            "decision_reason": resp.decision_reason,
        })),
        Err(Error::ConsentRequired(quote)) => Ok(json!({
            "status": "consent_required",
            "quote": quote,
        })),
        Err(err) => Err(describe_error(&err)),
    }
}

/// Helper to initialize `KamiaiDesktopState` during Tauri setup.
pub fn init_desktop_state(
    config_path: PathBuf,
    secrets: Arc<dyn SecretStore>,
) -> KamiaiDesktopState {
    let config = load_config(&config_path);
    KamiaiDesktopState {
        config_path,
        registry: Registry::built_in(),
        config: Mutex::new(config),
        secrets,
    }
}
