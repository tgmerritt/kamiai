//! Standard credential store adapters for SQL databases (PostgreSQL, MySQL, SQLite),
//! Redis (RESP2), and browser `localStorage` snapshots.
//!
//! All adapters keep zero extra crate dependencies. SQL adapters accept a thin
//! [`SqlQueryRunner`] around whatever driver your application already uses (`sqlx`,
//! `tokio-postgres`, `mysql_async`, `rusqlite`, and so on). [`RedisRespStore`] speaks RESP2
//! directly over `tokio::net::TcpStream` for loopback and private-network Redis instances.

use std::collections::HashMap;
use std::fmt;
use std::io;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::net::TcpStream;

use crate::client::BoxFuture;
use crate::error::Error;
use crate::secret::{is_private_or_local, AsyncSecretStore, Secret, SecretStore};

/// Optional decryption or decoding hook applied after reading a raw credential from a store.
pub type SecretDecoder = Arc<dyn Fn(&str) -> Result<String, Error> + Send + Sync>;

const MAX_REDIS_REPLY_BYTES: usize = 1024 * 1024;
const MAX_SQL_IDENTIFIER_LEN: usize = 64;

/// SQL dialect supported by [`SqlTableSchema`] and [`SqlSecretStore`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SqlDialect {
    Postgres,
    MySql,
    Sqlite,
}

/// Table and column mapping for storing provider credentials in a relational database.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SqlTableSchema {
    /// Table name (optionally `schema.table`).
    pub table: String,
    /// Column holding the service key (for example `"anthropic"`, `"openai"`, or a server URL).
    pub service_column: String,
    /// Column holding the secret value (plaintext or encrypted ciphertext if using a decoder).
    pub secret_column: String,
    /// Optional column holding a tenant, org, or user ID for row-level scoping.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant_column: Option<String>,
    /// Optional boolean/integer column marking active credentials (`TRUE` / `1`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_column: Option<String>,
}

impl Default for SqlTableSchema {
    fn default() -> Self {
        Self {
            table: "kamiai_credentials".into(),
            service_column: "service".into(),
            secret_column: "secret_value".into(),
            tenant_column: None,
            active_column: None,
        }
    }
}

impl SqlTableSchema {
    /// Validates every SQL identifier to prevent injection from configuration values.
    pub fn validate(&self) -> Result<(), Error> {
        validate_table_name(&self.table)?;
        validate_identifier(&self.service_column, "service_column")?;
        validate_identifier(&self.secret_column, "secret_column")?;
        if let Some(col) = &self.tenant_column {
            validate_identifier(col, "tenant_column")?;
        }
        if let Some(col) = &self.active_column {
            validate_identifier(col, "active_column")?;
        }
        Ok(())
    }

    /// Generates a parameterized `SELECT` statement for the given SQL dialect.
    pub fn select_query(&self, dialect: SqlDialect) -> Result<String, Error> {
        self.validate()?;
        let mut idx = 1usize;
        let mut conditions = Vec::with_capacity(3);
        if let Some(tenant_col) = &self.tenant_column {
            conditions.push(format!("{tenant_col} = {}", placeholder(dialect, idx)));
            idx += 1;
        }
        conditions.push(format!(
            "{} = {}",
            self.service_column,
            placeholder(dialect, idx)
        ));
        if let Some(active_col) = &self.active_column {
            let truthy = match dialect {
                SqlDialect::Sqlite => "1",
                SqlDialect::Postgres | SqlDialect::MySql => "TRUE",
            };
            conditions.push(format!("{active_col} = {truthy}"));
        }
        Ok(format!(
            "SELECT {} FROM {} WHERE {} LIMIT 1",
            self.secret_column,
            self.table,
            conditions.join(" AND ")
        ))
    }

    /// Generates a starter `CREATE TABLE IF NOT EXISTS` DDL statement for the dialect.
    pub fn recommended_ddl(&self, dialect: SqlDialect) -> Result<String, Error> {
        self.validate()?;
        let mut cols = Vec::new();
        let mut pk_cols = Vec::new();
        if let Some(tenant_col) = &self.tenant_column {
            let ty = match dialect {
                SqlDialect::MySql => "VARCHAR(255) NOT NULL",
                SqlDialect::Postgres | SqlDialect::Sqlite => "TEXT NOT NULL",
            };
            cols.push(format!("    {tenant_col} {ty}"));
            pk_cols.push(tenant_col.as_str());
        }
        let service_ty = match dialect {
            SqlDialect::MySql => "VARCHAR(255) NOT NULL",
            SqlDialect::Postgres | SqlDialect::Sqlite => "TEXT NOT NULL",
        };
        cols.push(format!("    {} {service_ty}", self.service_column));
        pk_cols.push(self.service_column.as_str());
        cols.push(format!("    {} TEXT NOT NULL", self.secret_column));
        if let Some(active_col) = &self.active_column {
            let active_ty = match dialect {
                SqlDialect::Postgres => "BOOLEAN NOT NULL DEFAULT TRUE",
                SqlDialect::MySql => "TINYINT(1) NOT NULL DEFAULT 1",
                SqlDialect::Sqlite => "INTEGER NOT NULL DEFAULT 1",
            };
            cols.push(format!("    {active_col} {active_ty}"));
        }
        let updated_ty = match dialect {
            SqlDialect::Postgres => "TIMESTAMPTZ NOT NULL DEFAULT NOW()",
            SqlDialect::MySql => "TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP",
            SqlDialect::Sqlite => "TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP",
        };
        cols.push(format!("    updated_at {updated_ty}"));
        cols.push(format!("    PRIMARY KEY ({})", pk_cols.join(", ")));
        Ok(format!(
            "CREATE TABLE IF NOT EXISTS {} (\n{}\n);",
            self.table,
            cols.join(",\n")
        ))
    }
}

fn placeholder(dialect: SqlDialect, index: usize) -> String {
    match dialect {
        SqlDialect::Postgres => format!("${index}"),
        SqlDialect::MySql => "?".into(),
        SqlDialect::Sqlite => format!("?{index}"),
    }
}

fn validate_table_name(name: &str) -> Result<(), Error> {
    let parts: Vec<&str> = name.split('.').collect();
    if parts.is_empty() || parts.len() > 2 {
        return Err(Error::SecretStore {
            service: "sql_schema".into(),
            message: "invalid table identifier".into(),
        });
    }
    for part in parts {
        validate_identifier(part, "table")?;
    }
    Ok(())
}

fn validate_identifier(name: &str, field: &str) -> Result<(), Error> {
    let mut chars = name.chars();
    let first_ok = chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_');
    let rest_ok = chars.all(|c| c.is_ascii_alphanumeric() || c == '_');
    if !first_ok || !rest_ok || name.len() > MAX_SQL_IDENTIFIER_LEN {
        return Err(Error::SecretStore {
            service: "sql_schema".into(),
            message: format!("invalid SQL identifier for {field}"),
        });
    }
    Ok(())
}

/// Thin query execution trait bridging your database pool to [`SqlSecretStore`].
pub trait SqlQueryRunner: Send + Sync {
    /// Executes `sql` with positional string parameters and returns the first column of the
    /// first matching row, if any.
    fn fetch_secret<'a>(
        &'a self,
        sql: &'a str,
        params: &'a [&'a str],
    ) -> BoxFuture<'a, Result<Option<String>, Error>>;
}

/// Relational-database [`AsyncSecretStore`] for PostgreSQL, MySQL, and SQLite.
pub struct SqlSecretStore<R: SqlQueryRunner> {
    dialect: SqlDialect,
    schema: SqlTableSchema,
    query: String,
    runner: R,
    tenant_id: Option<String>,
    decoder: Option<SecretDecoder>,
}

impl<R: SqlQueryRunner> fmt::Debug for SqlSecretStore<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SqlSecretStore")
            .field("dialect", &self.dialect)
            .field("table", &self.schema.table)
            .field("has_tenant", &self.tenant_id.is_some())
            .field("has_decoder", &self.decoder.is_some())
            .finish()
    }
}

impl<R: SqlQueryRunner> SqlSecretStore<R> {
    pub fn new(dialect: SqlDialect, schema: SqlTableSchema, runner: R) -> Result<Self, Error> {
        let query = schema.select_query(dialect)?;
        Ok(Self {
            dialect,
            schema,
            query,
            runner,
            tenant_id: None,
            decoder: None,
        })
    }

    pub fn postgres(runner: R, schema: SqlTableSchema) -> Result<Self, Error> {
        Self::new(SqlDialect::Postgres, schema, runner)
    }

    pub fn mysql(runner: R, schema: SqlTableSchema) -> Result<Self, Error> {
        Self::new(SqlDialect::MySql, schema, runner)
    }

    pub fn sqlite(runner: R, schema: SqlTableSchema) -> Result<Self, Error> {
        Self::new(SqlDialect::Sqlite, schema, runner)
    }

    /// Binds a tenant ID for multi-tenant credential rows.
    ///
    /// Returns an error if `schema.tenant_column` is `None`.
    pub fn with_tenant(mut self, tenant_id: impl Into<String>) -> Result<Self, Error> {
        if self.schema.tenant_column.is_none() {
            return Err(Error::SecretStore {
                service: "sql_schema".into(),
                message: "tenant_id requires tenant_column to be set in SqlTableSchema".into(),
            });
        }
        self.tenant_id = Some(tenant_id.into());
        Ok(self)
    }

    /// Installs a decryption or decoding callback invoked on non-empty values from the database.
    pub fn with_decoder(mut self, decoder: SecretDecoder) -> Self {
        self.decoder = Some(decoder);
        self
    }

    pub fn query(&self) -> &str {
        &self.query
    }

    pub fn dialect(&self) -> SqlDialect {
        self.dialect
    }

    pub fn schema(&self) -> &SqlTableSchema {
        &self.schema
    }
}

impl<R: SqlQueryRunner> AsyncSecretStore for SqlSecretStore<R> {
    fn get<'a>(&'a self, service: &'a str) -> BoxFuture<'a, Result<Option<Secret>, Error>> {
        Box::pin(async move {
            let raw = match (&self.schema.tenant_column, &self.tenant_id) {
                (Some(_), Some(tenant)) => {
                    let params = [tenant.as_str(), service];
                    self.runner.fetch_secret(&self.query, &params).await?
                }
                (Some(_), None) => {
                    return Err(Error::SecretStore {
                        service: service.to_string(),
                        message: "schema requires tenant_id but none was configured".into(),
                    });
                }
                (None, _) => {
                    let params = [service];
                    self.runner.fetch_secret(&self.query, &params).await?
                }
            };
            let Some(value) = raw else {
                return Ok(None);
            };
            let decoded = match &self.decoder {
                Some(decode) => decode(&value)?,
                None => value,
            };
            let trimmed = decoded.trim();
            if trimmed.is_empty() {
                Ok(None)
            } else {
                Ok(Some(Secret::new(trimmed.to_string())))
            }
        })
    }
}

/// Configuration for [`RedisRespStore`].
#[derive(Clone)]
pub struct RedisConfig {
    /// Redis connection URL (`redis://host:port/db` or `redis://:password@host:port/db`).
    pub url: String,
    /// Prefix prepended to service names in `GET` mode (default: `"kamiai:key:"`).
    pub key_prefix: String,
    /// Optional Redis hash name. When set, lookups use `HGET <hash_key> <field>`.
    pub hash_key: Option<String>,
    /// Optional tenant identifier prepended to the lookup field as `{tenant_id}:{service}`.
    pub tenant_id: Option<String>,
    /// Per-lookup timeout covering connect, auth, select, and read (default: 2 seconds).
    pub timeout: Duration,
    /// Allows plaintext `redis://` connections to non-private hosts (default: `false`).
    pub allow_remote_plaintext: bool,
}

impl Default for RedisConfig {
    fn default() -> Self {
        Self {
            url: "redis://127.0.0.1:6379/0".into(),
            key_prefix: "kamiai:key:".into(),
            hash_key: None,
            tenant_id: None,
            timeout: Duration::from_secs(2),
            allow_remote_plaintext: false,
        }
    }
}

impl fmt::Debug for RedisConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RedisConfig")
            .field("url", &redact_url_userinfo(&self.url))
            .field("key_prefix", &self.key_prefix)
            .field("hash_key", &self.hash_key)
            .field("tenant_id", &self.tenant_id)
            .field("timeout", &self.timeout)
            .field("allow_remote_plaintext", &self.allow_remote_plaintext)
            .finish()
    }
}

fn redact_url_userinfo(raw: &str) -> String {
    let Ok(parsed) = reqwest::Url::parse(raw.trim()) else {
        return "<invalid-url>".into();
    };
    let host = parsed.host_str().unwrap_or("<unknown>");
    let port = parsed.port().map(|p| format!(":{p}")).unwrap_or_default();
    let has_auth = !parsed.username().is_empty() || parsed.password().is_some();
    let auth = if has_auth { "<redacted>@" } else { "" };
    format!("{}://{auth}{host}{port}{}", parsed.scheme(), parsed.path())
}

/// Zero-dependency async RESP2 Redis credential store for loopback and private-network Redis.
///
/// For TLS-encrypted Redis (`rediss://`), wrap a TLS-capable Redis client crate using
/// [`crate::secret::AsyncFnSecretStore`].
pub struct RedisRespStore {
    host: String,
    port: u16,
    username: Option<String>,
    password: Option<String>,
    db: Option<u32>,
    key_prefix: String,
    hash_key: Option<String>,
    tenant_id: Option<String>,
    timeout: Duration,
    decoder: Option<SecretDecoder>,
}

impl fmt::Debug for RedisRespStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RedisRespStore")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("has_auth", &self.password.is_some())
            .field("db", &self.db)
            .field("key_prefix", &self.key_prefix)
            .field("hash_key", &self.hash_key)
            .field("tenant_id", &self.tenant_id)
            .field("timeout", &self.timeout)
            .field("has_decoder", &self.decoder.is_some())
            .finish()
    }
}

impl RedisRespStore {
    pub fn new(config: RedisConfig) -> Result<Self, Error> {
        let parsed = reqwest::Url::parse(config.url.trim()).map_err(|_| Error::SecretStore {
            service: "redis".into(),
            message: "invalid Redis URL".into(),
        })?;
        match parsed.scheme() {
            "redis" => {}
            "rediss" => {
                return Err(Error::SecretStore {
                    service: "redis".into(),
                    message: "TLS rediss:// requires an external TLS Redis client wrapped in AsyncFnSecretStore".into(),
                });
            }
            other => {
                return Err(Error::SecretStore {
                    service: "redis".into(),
                    message: format!("unsupported Redis URL scheme `{other}`"),
                });
            }
        }
        let host = parsed
            .host_str()
            .ok_or_else(|| Error::SecretStore {
                service: "redis".into(),
                message: "Redis URL must include a host".into(),
            })?
            .trim_matches(['[', ']'])
            .to_string();
        if !config.allow_remote_plaintext && !is_private_or_local(&host) {
            return Err(Error::SecretStore {
                service: "redis".into(),
                message: "refusing plaintext redis:// connection to non-private host".into(),
            });
        }
        let port = parsed.port().unwrap_or(6379);
        let username = (!parsed.username().is_empty()).then(|| percent_decode(parsed.username()));
        let password = parsed.password().map(percent_decode);
        let path = parsed.path().trim_matches('/');
        let db = if path.is_empty() {
            None
        } else {
            let parsed_db = path.parse::<u32>().map_err(|_| Error::SecretStore {
                service: "redis".into(),
                message: "invalid Redis database index".into(),
            })?;
            Some(parsed_db)
        };
        Ok(Self {
            host,
            port,
            username,
            password,
            db,
            key_prefix: config.key_prefix,
            hash_key: config.hash_key,
            tenant_id: config.tenant_id,
            timeout: config.timeout,
            decoder: None,
        })
    }

    pub fn with_decoder(mut self, decoder: SecretDecoder) -> Self {
        self.decoder = Some(decoder);
        self
    }

    fn format_field(&self, service: &str) -> String {
        match &self.tenant_id {
            Some(tenant) => format!("{tenant}:{service}"),
            None => service.to_string(),
        }
    }

    async fn fetch_raw(&self, service: &str) -> Result<Option<String>, Error> {
        let addr = format!("{}:{}", self.host, self.port);
        let mut stream = TcpStream::connect(&addr)
            .await
            .map_err(|e| redis_err(service, format!("connect failed: {e}")))?;
        let mut reader = RespReader::new();

        if let Some(password) = &self.password {
            let cmd = match &self.username {
                Some(user) => encode_resp_command(&["AUTH", user.as_str(), password.as_str()]),
                None => encode_resp_command(&["AUTH", password.as_str()]),
            };
            write_all_tcp(&stream, &cmd)
                .await
                .map_err(|e| redis_err(service, format!("AUTH write failed: {e}")))?;
            match reader.read_reply(&mut stream, service).await? {
                RespValue::Simple(_) => {}
                RespValue::Error(msg) => {
                    return Err(redis_err(service, format!("AUTH rejected: {msg}")));
                }
                _ => {
                    return Err(redis_err(service, "unexpected AUTH reply".into()));
                }
            }
        }

        if let Some(db) = self.db {
            let db_str = db.to_string();
            let cmd = encode_resp_command(&["SELECT", db_str.as_str()]);
            write_all_tcp(&stream, &cmd)
                .await
                .map_err(|e| redis_err(service, format!("SELECT write failed: {e}")))?;
            match reader.read_reply(&mut stream, service).await? {
                RespValue::Simple(_) => {}
                RespValue::Error(msg) => {
                    return Err(redis_err(service, format!("SELECT failed: {msg}")));
                }
                _ => {
                    return Err(redis_err(service, "unexpected SELECT reply".into()));
                }
            }
        }

        let field = self.format_field(service);
        let cmd = match &self.hash_key {
            Some(hash) => encode_resp_command(&["HGET", hash.as_str(), field.as_str()]),
            None => {
                let full_key = format!("{}{field}", self.key_prefix);
                encode_resp_command(&["GET", full_key.as_str()])
            }
        };
        write_all_tcp(&stream, &cmd)
            .await
            .map_err(|e| redis_err(service, format!("read command write failed: {e}")))?;
        match reader.read_reply(&mut stream, service).await? {
            RespValue::Bulk(val) => Ok(val),
            RespValue::Simple(val) => Ok(Some(val)),
            RespValue::Error(msg) => Err(redis_err(service, msg)),
        }
    }
}

impl AsyncSecretStore for RedisRespStore {
    fn get<'a>(&'a self, service: &'a str) -> BoxFuture<'a, Result<Option<Secret>, Error>> {
        Box::pin(async move {
            let raw = tokio::time::timeout(self.timeout, self.fetch_raw(service))
                .await
                .map_err(|_| redis_err(service, "Redis lookup timed out".into()))??;
            let Some(value) = raw else {
                return Ok(None);
            };
            let decoded = match &self.decoder {
                Some(decode) => decode(&value)?,
                None => value,
            };
            let trimmed = decoded.trim();
            if trimmed.is_empty() {
                Ok(None)
            } else {
                Ok(Some(Secret::new(trimmed.to_string())))
            }
        })
    }
}

fn redis_err(service: &str, message: String) -> Error {
    Error::SecretStore {
        service: service.to_string(),
        message,
    }
}

fn encode_resp_command(args: &[&str]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
    for arg in args {
        out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
        out.extend_from_slice(arg.as_bytes());
        out.extend_from_slice(b"\r\n");
    }
    out
}

async fn write_all_tcp(stream: &TcpStream, data: &[u8]) -> io::Result<()> {
    let mut written = 0;
    while written < data.len() {
        stream.writable().await?;
        match stream.try_write(&data[written..]) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "Redis connection closed while writing",
                ));
            }
            Ok(n) => written += n,
            Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

enum RespValue {
    Simple(String),
    Error(String),
    Bulk(Option<String>),
}

struct RespReader {
    buf: Vec<u8>,
}

impl RespReader {
    fn new() -> Self {
        Self {
            buf: Vec::with_capacity(256),
        }
    }

    async fn read_more(&mut self, stream: &mut TcpStream, service: &str) -> Result<(), Error> {
        let mut temp = [0u8; 1024];
        loop {
            stream
                .readable()
                .await
                .map_err(|e| redis_err(service, format!("read failed: {e}")))?;
            match stream.try_read(&mut temp) {
                Ok(0) => {
                    return Err(redis_err(
                        service,
                        "Redis closed connection unexpectedly".into(),
                    ));
                }
                Ok(n) => {
                    if self.buf.len() + n > MAX_REDIS_REPLY_BYTES {
                        return Err(redis_err(service, "Redis reply exceeded size limit".into()));
                    }
                    self.buf.extend_from_slice(&temp[..n]);
                    return Ok(());
                }
                Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                Err(e) => return Err(redis_err(service, format!("read failed: {e}"))),
            }
        }
    }

    async fn read_line(&mut self, stream: &mut TcpStream, service: &str) -> Result<String, Error> {
        loop {
            if let Some(pos) = self.buf.windows(2).position(|w| w == b"\r\n") {
                let line = String::from_utf8_lossy(&self.buf[..pos]).into_owned();
                self.buf.drain(..pos + 2);
                return Ok(line);
            }
            self.read_more(stream, service).await?;
        }
    }

    async fn read_exact_bytes(
        &mut self,
        stream: &mut TcpStream,
        service: &str,
        len: usize,
    ) -> Result<Vec<u8>, Error> {
        while self.buf.len() < len {
            self.read_more(stream, service).await?;
        }
        Ok(self.buf.drain(..len).collect())
    }

    async fn read_reply(
        &mut self,
        stream: &mut TcpStream,
        service: &str,
    ) -> Result<RespValue, Error> {
        let line = self.read_line(stream, service).await?;
        let mut chars = line.chars();
        let Some(prefix) = chars.next() else {
            return Err(redis_err(service, "empty Redis reply".into()));
        };
        let rest = chars.as_str();
        match prefix {
            '+' => Ok(RespValue::Simple(rest.to_string())),
            '-' => Ok(RespValue::Error(rest.to_string())),
            '$' => {
                let len = rest
                    .parse::<isize>()
                    .map_err(|_| redis_err(service, "invalid Redis bulk length".into()))?;
                if len < 0 {
                    return Ok(RespValue::Bulk(None));
                }
                let len = len as usize;
                if len > MAX_REDIS_REPLY_BYTES {
                    return Err(redis_err(service, "Redis bulk reply too large".into()));
                }
                let bytes = self.read_exact_bytes(stream, service, len + 2).await?;
                if !bytes.ends_with(b"\r\n") {
                    return Err(redis_err(service, "malformed Redis bulk terminator".into()));
                }
                let payload = String::from_utf8(bytes[..len].to_vec())
                    .map_err(|_| redis_err(service, "Redis value is not valid UTF-8".into()))?;
                Ok(RespValue::Bulk(Some(payload)))
            }
            _ => Err(redis_err(service, "unsupported Redis reply type".into())),
        }
    }
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(hex) = std::str::from_utf8(&bytes[i + 1..i + 3]) {
                if let Ok(val) = u8::from_str_radix(hex, 16) {
                    out.push(val);
                    i += 3;
                    continue;
                }
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Bridge [`SecretStore`] for credentials supplied from browser `localStorage` snapshots.
///
/// Accepts either a flat key-value object (`{"kamiai:key:openai": "..."}`) or a structured
/// snapshot (`{"credentials": {"openai": "..."}}`). Empty and non-string entries are ignored.
#[derive(Clone)]
pub struct LocalStorageStore {
    prefix: String,
    entries: Arc<RwLock<HashMap<String, Secret>>>,
}

impl Default for LocalStorageStore {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for LocalStorageStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let count = self.entries.read().map(|g| g.len()).unwrap_or(0);
        f.debug_struct("LocalStorageStore")
            .field("prefix", &self.prefix)
            .field("entry_count", &count)
            .finish()
    }
}

impl LocalStorageStore {
    pub fn new() -> Self {
        Self {
            prefix: "kamiai:key:".into(),
            entries: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub fn from_map(entries: HashMap<String, String>) -> Self {
        let store = Self::new();
        for (key, value) in entries {
            store.insert(key, value);
        }
        store
    }

    /// Parses a JSON snapshot exported from browser `localStorage`.
    pub fn from_json(json_str: &str) -> Result<Self, Error> {
        let parsed: Value = serde_json::from_str(json_str).map_err(|_| Error::SecretStore {
            service: "local_storage".into(),
            message: "invalid localStorage JSON snapshot".into(),
        })?;
        let Some(root) = parsed.as_object() else {
            return Err(Error::SecretStore {
                service: "local_storage".into(),
                message: "localStorage snapshot must be a JSON object".into(),
            });
        };
        let store = Self::new();
        let source = root
            .get("credentials")
            .and_then(Value::as_object)
            .unwrap_or(root);
        for (key, value) in source {
            if let Some(raw) = value.as_str() {
                store.insert(key.clone(), raw.to_string());
            }
        }
        Ok(store)
    }

    pub fn with_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.prefix = prefix.into();
        self
    }

    pub fn insert(&self, key: impl Into<String>, value: impl Into<String>) {
        let secret = Secret::new(value);
        if secret.is_empty() {
            return;
        }
        if let Ok(mut guard) = self.entries.write() {
            guard.insert(key.into(), secret);
        }
    }

    pub fn remove(&self, key: &str) -> bool {
        self.entries
            .write()
            .ok()
            .and_then(|mut guard| guard.remove(key))
            .is_some()
    }

    /// Returns sorted service names stored here (stripping `prefix` where present).
    /// Never returns secret values.
    pub fn services(&self) -> Vec<String> {
        let mut names: Vec<String> = self
            .entries
            .read()
            .ok()
            .map(|guard| {
                guard
                    .iter()
                    .filter(|(_, s)| !s.is_empty())
                    .map(|(k, _)| k.strip_prefix(&self.prefix).unwrap_or(k).to_string())
                    .collect()
            })
            .unwrap_or_default();
        names.sort();
        names.dedup();
        names
    }
}

impl SecretStore for LocalStorageStore {
    fn get(&self, service: &str) -> Option<Secret> {
        let guard = self.entries.read().ok()?;
        let prefixed = format!("{}{service}", self.prefix);
        guard
            .get(&prefixed)
            .or_else(|| guard.get(service))
            .cloned()
            .filter(|s| !s.is_empty())
    }
}

impl AsyncSecretStore for LocalStorageStore {
    fn get<'a>(&'a self, service: &'a str) -> BoxFuture<'a, Result<Option<Secret>, Error>> {
        let result = SecretStore::get(self, service);
        Box::pin(async move { Ok(result) })
    }
}
