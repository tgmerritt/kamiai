//! Boilerplate: Axum REST routes exposing `kamiai::ui` over `/api/kamiai/*`.
//!
//! Copy into your server crate (requires `axum`, `tokio`, `serde`, `serde_json`).

use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post, put};
use axum::{Json, Router};
use kamiai::ui::{
    describe_error, discover_status, test_connection, ConnectionStatus, ConnectionTestResult,
    UiConfig,
};
use kamiai::{
    AsyncSecretStore, CachedAsyncSecretStore, Engine, Error, InferenceRequest, MemorySecretStore,
    Registry, SyncSecretStore,
};
use serde::Deserialize;
use serde_json::json;
use tokio::sync::RwLock;

#[derive(Clone)]
pub struct AppState {
    pub registry: Arc<Registry>,
    pub config: Arc<RwLock<UiConfig>>,
    pub engine: Arc<RwLock<Engine>>,
    pub secrets: Arc<dyn AsyncSecretStore>,
    pub secret_cache: Option<Arc<CachedAsyncSecretStore>>,
    /// Replace these closures with your Postgres, MySQL, Redis, or Vault write/delete calls.
    pub write_secret: Arc<dyn Fn(String, String) -> Result<(), Error> + Send + Sync>,
    pub delete_secret: Arc<dyn Fn(String) -> Result<(), Error> + Send + Sync>,
}

pub fn kamiai_router(state: AppState) -> Router {
    Router::new()
        .route("/api/kamiai/config", get(get_config).put(save_config))
        .route("/api/kamiai/connections", get(list_connections))
        .route(
            "/api/kamiai/keys/:service",
            post(save_key).delete(remove_key),
        )
        .route("/api/kamiai/servers", post(add_server).delete(remove_server))
        .route("/api/kamiai/test", post(run_test))
        .route("/api/kamiai/infer", post(infer))
        .with_state(state)
}

async fn get_config(State(state): State<AppState>) -> Json<UiConfig> {
    Json(state.config.read().await.clone())
}

async fn save_config(
    State(state): State<AppState>,
    Json(next): Json<UiConfig>,
) -> Json<UiConfig> {
    let next_engine = next
        .build_engine_builder(&state.registry)
        .async_secrets(state.secrets.clone())
        .build();
    *state.config.write().await = next.clone();
    *state.engine.write().await = next_engine;
    Json(next)
}

async fn list_connections(State(state): State<AppState>) -> Json<Vec<ConnectionStatus>> {
    let cfg = state.config.read().await.clone();
    let engine = state.engine.read().await;
    let list = discover_status(&engine, &cfg, &state.registry, state.secrets.as_ref()).await;
    Json(list)
}

#[derive(Deserialize)]
struct KeyPayload {
    key: String,
}

async fn save_key(
    State(state): State<AppState>,
    Path(service): Path<String>,
    Json(payload): Json<KeyPayload>,
) -> Response {
    let trimmed = payload.key.trim();
    if trimmed.is_empty() {
        return err_response(StatusCode::BAD_REQUEST, "API key cannot be empty");
    }

    let cfg = state.config.read().await.clone();
    let endpoints = cfg.to_endpoints(&state.registry);
    let Some(endpoint) = endpoints
        .iter()
        .find(|e| e.key_service.as_deref() == Some(service.as_str()))
    else {
        return err_response(StatusCode::NOT_FOUND, "Unknown provider or server");
    };

    // Validate before saving using a temporary MemorySecretStore.
    let temp = Arc::new(MemorySecretStore::new());
    temp.insert(service.clone(), trimmed);
    let probe_res = {
        let engine = state.engine.read().await;
        engine
            .discover_endpoint_with_secrets(endpoint, &SyncSecretStore::new(temp))
            .await
    };
    if let Err(err) = probe_res {
        return err_response(StatusCode::BAD_REQUEST, &describe_error(&err));
    }

    if let Err(err) = (state.write_secret)(service.clone(), trimmed.to_string()) {
        return err_response(StatusCode::INTERNAL_SERVER_ERROR, &describe_error(&err));
    }
    if let Some(cache) = &state.secret_cache {
        cache.invalidate(&service);
    }
    StatusCode::NO_CONTENT.into_response()
}

async fn remove_key(State(state): State<AppState>, Path(service): Path<String>) -> Response {
    if let Err(err) = (state.delete_secret)(service.clone()) {
        return err_response(StatusCode::INTERNAL_SERVER_ERROR, &describe_error(&err));
    }
    if let Some(cache) = &state.secret_cache {
        cache.invalidate(&service);
    }
    StatusCode::NO_CONTENT.into_response()
}

#[derive(Deserialize)]
struct AddServerPayload {
    address: String,
    name: Option<String>,
    key: Option<String>,
}

async fn add_server(
    State(state): State<AppState>,
    Json(payload): Json<AddServerPayload>,
) -> Response {
    let key = payload.key.unwrap_or_default();
    let has_key = !key.trim().is_empty();
    let mut cfg = state.config.read().await.clone();
    let added = match cfg.add_custom_server(&payload.address, payload.name, has_key) {
        Ok(entry) => entry,
        Err(err) => return err_response(StatusCode::BAD_REQUEST, &describe_error(&err)),
    };

    if has_key {
        if let Err(err) = (state.write_secret)(added.base_url.clone(), key.trim().to_string()) {
            return err_response(StatusCode::INTERNAL_SERVER_ERROR, &describe_error(&err));
        }
        if let Some(cache) = &state.secret_cache {
            cache.invalidate(&added.base_url);
        }
    }

    let next_engine = cfg
        .build_engine_builder(&state.registry)
        .async_secrets(state.secrets.clone())
        .build();
    let list = discover_status(&next_engine, &cfg, &state.registry, state.secrets.as_ref()).await;
    *state.config.write().await = cfg;
    *state.engine.write().await = next_engine;
    Json(list).into_response()
}

#[derive(Deserialize)]
struct RemoveServerPayload {
    id: String,
}

async fn remove_server(
    State(state): State<AppState>,
    Json(payload): Json<RemoveServerPayload>,
) -> Response {
    let mut cfg = state.config.read().await.clone();
    cfg.remove_custom_server(&payload.id);
    let _ = (state.delete_secret)(payload.id.clone());
    if let Some(cache) = &state.secret_cache {
        cache.invalidate(&payload.id);
    }
    let next_engine = cfg
        .build_engine_builder(&state.registry)
        .async_secrets(state.secrets.clone())
        .build();
    let list = discover_status(&next_engine, &cfg, &state.registry, state.secrets.as_ref()).await;
    *state.config.write().await = cfg;
    *state.engine.write().await = next_engine;
    Json(list).into_response()
}

#[derive(Deserialize)]
struct TestPayload {
    endpoint_id: String,
    model_id: Option<String>,
}

async fn run_test(State(state): State<AppState>, Json(payload): Json<TestPayload>) -> Response {
    let cfg = state.config.read().await.clone();
    let endpoints = cfg.to_endpoints(&state.registry);
    let Some(endpoint) = endpoints.iter().find(|e| e.id == payload.endpoint_id) else {
        return err_response(StatusCode::NOT_FOUND, "Unknown endpoint");
    };
    let engine = state.engine.read().await;
    let res: ConnectionTestResult = test_connection(
        &engine,
        endpoint,
        payload.model_id.as_deref(),
        state.secrets.clone(),
    )
    .await;
    Json(res).into_response()
}

#[derive(Deserialize)]
struct InferPayload {
    prompt: String,
    system: Option<String>,
    #[serde(default)]
    consent_granted: bool,
}

async fn infer(State(state): State<AppState>, Json(payload): Json<InferPayload>) -> Response {
    let cfg = state.config.read().await.clone();
    let mut req = InferenceRequest::new(payload.prompt);
    if let Some(sys) = payload.system {
        req.system = sys;
    }
    cfg.apply_to_request(&mut req);
    req.consent_granted = payload.consent_granted;

    let engine = state.engine.read().await;
    match engine.infer(&req).await {
        Ok(resp) => Json(json!({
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
        }))
        .into_response(),
        Err(Error::ConsentRequired(quote)) => (
            StatusCode::PAYMENT_REQUIRED,
            Json(json!({
                "status": "consent_required",
                "quote": quote,
            })),
        )
            .into_response(),
        Err(err) => err_response(StatusCode::BAD_GATEWAY, &describe_error(&err)),
    }
}

fn err_response(code: StatusCode, message: &str) -> Response {
    (code, Json(json!({ "error": message }))).into_response()
}
