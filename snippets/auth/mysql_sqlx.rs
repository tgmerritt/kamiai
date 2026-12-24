//! Boilerplate: MySQL credential lookup for `kamiai` using `sqlx::MySqlPool`.
//!
//! Copy into your application crate (requires `sqlx` with `runtime-tokio` and `mysql`).

use std::sync::Arc;
use std::time::Duration;

use kamiai::client::BoxFuture;
use kamiai::stores::{SecretDecoder, SqlDialect, SqlQueryRunner, SqlSecretStore, SqlTableSchema};
use kamiai::{AsyncSecretStore, CachedAsyncSecretStore, Error};
use sqlx::{MySqlPool, Row};

/// Thin adapter exposing `sqlx::MySqlPool` to `kamiai::stores::SqlSecretStore`.
pub struct MySqlSecretRunner {
    pool: MySqlPool,
}

impl MySqlSecretRunner {
    pub fn new(pool: MySqlPool) -> Self {
        Self { pool }
    }
}

impl SqlQueryRunner for MySqlSecretRunner {
    fn fetch_secret<'a>(
        &'a self,
        sql: &'a str,
        params: &'a [&'a str],
    ) -> BoxFuture<'a, Result<Option<String>, Error>> {
        let sql = sql.to_owned();
        let params: Vec<String> = params.iter().map(|p| (*p).to_owned()).collect();
        let pool = self.pool.clone();
        Box::pin(async move {
            let mut query = sqlx::query(&sql);
            for param in &params {
                query = query.bind(param);
            }
            let row = query
                .fetch_optional(&pool)
                .await
                .map_err(|e| Error::SecretStore {
                    service: "mysql".into(),
                    message: e.to_string(),
                })?;
            Ok(row.and_then(|r| r.try_get::<String, _>(0).ok()))
        })
    }
}

/// Builds a tenant-scoped, TTL-cached MySQL credential store.
pub fn build_mysql_secret_store(
    pool: MySqlPool,
    tenant_id: Option<&str>,
    decoder: Option<SecretDecoder>,
) -> Result<Arc<CachedAsyncSecretStore>, Error> {
    let schema = SqlTableSchema {
        table: "kamiai_credentials".into(),
        service_column: "service".into(),
        secret_column: "secret_value".into(),
        tenant_column: tenant_id.map(|_| "tenant_id".into()),
        active_column: Some("is_active".into()),
    };

    // Starter DDL you can run in a migration:
    let _ddl = schema.recommended_ddl(SqlDialect::MySql)?;

    let mut store = SqlSecretStore::mysql(MySqlSecretRunner::new(pool), schema)?;
    if let Some(tid) = tenant_id {
        store = store.with_tenant(tid)?;
    }
    if let Some(dec) = decoder {
        store = store.with_decoder(dec);
    }

    let inner: Arc<dyn AsyncSecretStore> = Arc::new(store);
    Ok(Arc::new(CachedAsyncSecretStore::new(
        inner,
        Duration::from_secs(30),
    )))
}

/// Upserts an encrypted credential and invalidates the in-memory cache immediately.
pub async fn save_mysql_secret(
    pool: &MySqlPool,
    cache: &CachedAsyncSecretStore,
    tenant_id: &str,
    service: &str,
    encrypted_value: &str,
) -> Result<(), Error> {
    sqlx::query(
        "INSERT INTO kamiai_credentials (tenant_id, service, secret_value, is_active, updated_at)
         VALUES (?, ?, ?, 1, CURRENT_TIMESTAMP)
         ON DUPLICATE KEY UPDATE
             secret_value = VALUES(secret_value),
             is_active = 1,
             updated_at = CURRENT_TIMESTAMP",
    )
    .bind(tenant_id)
    .bind(service)
    .bind(encrypted_value)
    .execute(pool)
    .await
    .map_err(|e| Error::SecretStore {
        service: service.into(),
        message: e.to_string(),
    })?;
    cache.invalidate(service);
    Ok(())
}

/// Deletes a credential and invalidates the in-memory cache immediately.
pub async fn delete_mysql_secret(
    pool: &MySqlPool,
    cache: &CachedAsyncSecretStore,
    tenant_id: &str,
    service: &str,
) -> Result<(), Error> {
    sqlx::query("DELETE FROM kamiai_credentials WHERE tenant_id = ? AND service = ?")
        .bind(tenant_id)
        .bind(service)
        .execute(pool)
        .await
        .map_err(|e| Error::SecretStore {
            service: service.into(),
            message: e.to_string(),
        })?;
    cache.invalidate(service);
    Ok(())
}
