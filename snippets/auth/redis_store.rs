//! Boilerplate: Redis credential lookup for `kamiai`.
//!
//! Shows two options:
//! 1. Built-in zero-dependency `kamiai::stores::RedisRespStore` for loopback / private-network Redis.
//! 2. `AsyncFnSecretStore` adapter around the `redis` crate for TLS (`rediss://`) managed Redis.
//! 3. Composing Redis cache -> SQL fallback -> Env fallback using `AsyncChainedSecretStore`.

use std::sync::Arc;
use std::time::Duration;

use kamiai::stores::{RedisConfig, RedisRespStore, SecretDecoder};
use kamiai::{
    AsyncChainedSecretStore, AsyncFnSecretStore, AsyncSecretStore, CachedAsyncSecretStore,
    EnvSecretStore, Error, Secret,
};

/// Option 1: Built-in RESP2 client for local or private-network Redis (`redis://`).
pub fn build_private_redis_store(
    redis_url: &str,
    tenant_id: Option<&str>,
    hash_key: Option<&str>,
    decoder: Option<SecretDecoder>,
) -> Result<Arc<dyn AsyncSecretStore>, Error> {
    let mut store = RedisRespStore::new(RedisConfig {
        url: redis_url.to_string(),
        key_prefix: "kamiai:key:".into(),
        hash_key: hash_key.map(str::to_string),
        tenant_id: tenant_id.map(str::to_string),
        timeout: Duration::from_secs(2),
        allow_remote_plaintext: false,
    })?;
    if let Some(dec) = decoder {
        store = store.with_decoder(dec);
    }
    Ok(Arc::new(store))
}

/// Option 2: TLS Redis (`rediss://`) adapter using the external `redis` crate.
///
/// Requires `redis = { version = "0.27", features = ["tokio-comp", "connection-manager", "tokio-rustls-comp"] }`.
pub fn build_tls_redis_store(
    manager: redis::aio::ConnectionManager,
    key_prefix: impl Into<String>,
    tenant_id: Option<String>,
) -> Arc<dyn AsyncSecretStore> {
    let prefix = key_prefix.into();
    Arc::new(AsyncFnSecretStore::new(move |service: &str| {
        let mut conn = manager.clone();
        let key = match &tenant_id {
            Some(tid) => format!("{prefix}{tid}:{service}"),
            None => format!("{prefix}{service}"),
        };
        let service_name = service.to_string();
        Box::pin(async move {
            let value: Option<String> = redis::cmd("GET")
                .arg(&key)
                .query_async(&mut conn)
                .await
                .map_err(|e| Error::SecretStore {
                    service: service_name,
                    message: e.to_string(),
                })?;
            Ok(value
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
                .map(Secret::new))
        })
    }))
}

/// Option 3: Recommended production lookup chain:
/// In-memory TTL cache -> Redis -> SQL database -> Environment variables.
pub fn build_layered_secret_store(
    redis_store: Arc<dyn AsyncSecretStore>,
    sql_store: Arc<dyn AsyncSecretStore>,
) -> Arc<CachedAsyncSecretStore> {
    let chain = AsyncChainedSecretStore::new(vec![
        redis_store,
        sql_store,
        Arc::new(EnvSecretStore::new()),
    ]);
    Arc::new(CachedAsyncSecretStore::new(
        Arc::new(chain),
        Duration::from_secs(30),
    ))
}
