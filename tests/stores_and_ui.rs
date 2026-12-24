use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use kamiai::client::BoxFuture;
use kamiai::stores::{
    LocalStorageStore, RedisConfig, RedisRespStore, SqlDialect, SqlQueryRunner, SqlSecretStore,
    SqlTableSchema,
};
use kamiai::ui::{
    describe_error, destination_summary, discover_status, test_connection, PinnedModelEntry,
    UiConfig,
};
use kamiai::{
    normalize_server_url, Api, AsyncChainedSecretStore, AsyncFnSecretStore, AsyncSecretStore,
    CachedAsyncSecretStore, ChainedSecretStore, EndpointConfig, Engine, EnvSecretStore, Error,
    InferenceRequest, LocalityPolicy, MemorySecretStore, ModelInfo, Registry,
    ScopedAsyncSecretStore, ScopedSecretStore, Secret, SecretStore, SpendPolicy, SyncSecretStore,
    Target,
};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

struct MockHttp {
    base_url: String,
    recorded_auth: Arc<Mutex<Vec<String>>>,
    _task: tokio::task::JoinHandle<()>,
}

impl MockHttp {
    async fn start(status: u16, models_json: Value, chat_content: &'static str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind http");
        let addr = listener.local_addr().expect("addr");
        let recorded_auth = Arc::new(Mutex::new(Vec::new()));
        let auth_clone = recorded_auth.clone();
        let task = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let auth_log = auth_clone.clone();
                let models = models_json.clone();
                tokio::spawn(async move {
                    let mut buf = Vec::with_capacity(2048);
                    let mut tmp = [0u8; 1024];
                    let header_end = loop {
                        let Ok(n) = stream.read(&mut tmp).await else {
                            return;
                        };
                        if n == 0 {
                            return;
                        }
                        buf.extend_from_slice(&tmp[..n]);
                        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            break pos + 4;
                        }
                    };
                    let head = String::from_utf8_lossy(&buf[..header_end]).to_string();
                    let path = head
                        .lines()
                        .next()
                        .and_then(|l| l.split_whitespace().nth(1))
                        .unwrap_or("/");
                    if let Some(auth_line) = head
                        .lines()
                        .find(|l| l.to_ascii_lowercase().starts_with("authorization:"))
                    {
                        auth_log
                            .lock()
                            .expect("auth lock")
                            .push(auth_line.trim().to_string());
                    }
                    let content_length = head
                        .lines()
                        .find_map(|l| {
                            let (k, v) = l.split_once(':')?;
                            k.eq_ignore_ascii_case("content-length")
                                .then(|| v.trim().parse::<usize>().ok())?
                        })
                        .unwrap_or(0);
                    let mut body_bytes = buf[header_end..].to_vec();
                    while body_bytes.len() < content_length {
                        let Ok(n) = stream.read(&mut tmp).await else {
                            break;
                        };
                        if n == 0 {
                            break;
                        }
                        body_bytes.extend_from_slice(&tmp[..n]);
                    }
                    let (code, body) = if status != 200 {
                        (status, json!({ "error": { "message": "unauthorized" } }))
                    } else if path == "/v1/models" {
                        (200, models)
                    } else {
                        (
                            200,
                            json!({
                                "model": "mock-answered-model",
                                "choices": [{ "message": { "content": chat_content }, "finish_reason": "stop" }],
                                "usage": { "prompt_tokens": 5, "completion_tokens": 5 }
                            }),
                        )
                    };
                    let body_str = body.to_string();
                    let resp = format!(
                        "HTTP/1.1 {code} OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body_str}",
                        body_str.len()
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                    let _ = stream.flush().await;
                });
            }
        });
        Self {
            base_url: format!("http://{addr}/v1"),
            recorded_auth,
            _task: task,
        }
    }

    fn auth_headers(&self) -> Vec<String> {
        self.recorded_auth.lock().expect("auth lock").clone()
    }
}

type SqlCallLog = Arc<Mutex<Vec<(String, Vec<String>)>>>;

#[derive(Clone)]
struct MockSqlRunner {
    calls: SqlCallLog,
    rows: HashMap<Vec<String>, String>,
}

impl SqlQueryRunner for MockSqlRunner {
    fn fetch_secret<'a>(
        &'a self,
        sql: &'a str,
        params: &'a [&'a str],
    ) -> BoxFuture<'a, Result<Option<String>, Error>> {
        let sql_owned = sql.to_string();
        let params_owned: Vec<String> = params.iter().map(|p| (*p).to_string()).collect();
        self.calls
            .lock()
            .expect("sql calls")
            .push((sql_owned, params_owned.clone()));
        let found = self.rows.get(&params_owned).cloned();
        Box::pin(async move { Ok(found) })
    }
}

struct MockRedisServer {
    addr: String,
    commands: Arc<Mutex<Vec<Vec<String>>>>,
    _task: tokio::task::JoinHandle<()>,
}

impl MockRedisServer {
    async fn start(
        expected_auth: Option<&'static str>,
        kv: HashMap<String, String>,
        hashes: HashMap<(String, String), String>,
        error_on_key: Option<&'static str>,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind redis");
        let addr = listener.local_addr().expect("redis addr").to_string();
        let commands = Arc::new(Mutex::new(Vec::new()));
        let cmds_clone = commands.clone();
        let task = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let cmds = cmds_clone.clone();
                let kv = kv.clone();
                let hashes = hashes.clone();
                tokio::spawn(async move {
                    let mut buf = Vec::with_capacity(512);
                    let mut tmp = [0u8; 512];
                    loop {
                        while parse_one_resp_command(&buf).is_none() {
                            let Ok(n) = stream.read(&mut tmp).await else {
                                return;
                            };
                            if n == 0 {
                                return;
                            }
                            buf.extend_from_slice(&tmp[..n]);
                        }
                        let Some((args, consumed)) = parse_one_resp_command(&buf) else {
                            return;
                        };
                        buf.drain(..consumed);
                        cmds.lock().expect("cmds").push(args.clone());
                        let reply = match args.first().map(String::as_str) {
                            Some("AUTH") => {
                                let pass = args.last().map(String::as_str);
                                if expected_auth.is_none() || pass == expected_auth {
                                    "+OK\r\n".to_string()
                                } else {
                                    "-WRONGPASS invalid username-password pair\r\n".to_string()
                                }
                            }
                            Some("SELECT") => "+OK\r\n".to_string(),
                            Some("GET") => {
                                let key = args.get(1).map(String::as_str).unwrap_or_default();
                                if error_on_key == Some(key) {
                                    "-ERR simulated redis failure\r\n".to_string()
                                } else if let Some(val) = kv.get(key) {
                                    format!("${}\r\n{val}\r\n", val.len())
                                } else {
                                    "$-1\r\n".to_string()
                                }
                            }
                            Some("HGET") => {
                                let h = args.get(1).cloned().unwrap_or_default();
                                let f = args.get(2).cloned().unwrap_or_default();
                                if let Some(val) = hashes.get(&(h, f)) {
                                    format!("${}\r\n{val}\r\n", val.len())
                                } else {
                                    "$-1\r\n".to_string()
                                }
                            }
                            _ => "-ERR unknown command\r\n".to_string(),
                        };
                        if stream.write_all(reply.as_bytes()).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        Self {
            addr,
            commands,
            _task: task,
        }
    }

    fn commands(&self) -> Vec<Vec<String>> {
        self.commands.lock().expect("cmds").clone()
    }
}

fn parse_one_resp_command(buf: &[u8]) -> Option<(Vec<String>, usize)> {
    let text = std::str::from_utf8(buf).ok()?;
    let mut rest = text.strip_prefix('*')?;
    let (count_str, after_count) = rest.split_once("\r\n")?;
    let count: usize = count_str.parse().ok()?;
    rest = after_count;
    let mut args = Vec::with_capacity(count);
    for _ in 0..count {
        let after_dollar = rest.strip_prefix('$')?;
        let (len_str, after_len) = after_dollar.split_once("\r\n")?;
        let len: usize = len_str.parse().ok()?;
        if after_len.len() < len + 2 {
            return None;
        }
        let val = &after_len[..len];
        if &after_len[len..len + 2] != "\r\n" {
            return None;
        }
        args.push(val.to_string());
        rest = &after_len[len + 2..];
    }
    let consumed = text.len() - rest.len();
    Some((args, consumed))
}

#[test]
fn env_secret_store_defaults_and_normalization() {
    let env_map = HashMap::from([
        ("ANTHROPIC_API_KEY".to_string(), "sk-ant-1".to_string()),
        ("OPENAI_API_KEY".to_string(), "   ".to_string()),
        ("GEMINI_API_KEY".to_string(), "gem-1".to_string()),
        (
            "KAMIAI_KEY_HTTP_127_0_0_1_8000".to_string(),
            "local-key".to_string(),
        ),
        ("CUSTOM_OAI_KEY".to_string(), "custom-oai".to_string()),
    ]);
    let store = EnvSecretStore::new()
        .map("openai", "CUSTOM_OAI_KEY")
        .with_reader(Arc::new(move |k| env_map.get(k).cloned()));

    assert_eq!(
        SecretStore::get(&store, "anthropic").unwrap().expose(),
        "sk-ant-1"
    );
    assert_eq!(
        SecretStore::get(&store, "openai").unwrap().expose(),
        "custom-oai"
    );
    assert_eq!(
        SecretStore::get(&store, "google").unwrap().expose(),
        "gem-1"
    );
    assert_eq!(
        SecretStore::get(&store, "http://127.0.0.1:8000")
            .unwrap()
            .expose(),
        "local-key"
    );
    assert!(SecretStore::get(&store, "missing-service").is_none());
}

#[tokio::test]
async fn chained_cached_and_scoped_stores_work() {
    let primary = Arc::new(MemorySecretStore::new());
    primary.insert("openai", "primary-key");
    let secondary = Arc::new(MemorySecretStore::new());
    secondary.insert("openai", "secondary-key");
    secondary.insert("anthropic", "secondary-ant");

    let chain = ChainedSecretStore::new(vec![primary, secondary]);
    assert_eq!(chain.get("openai").unwrap().expose(), "primary-key");
    assert_eq!(chain.get("anthropic").unwrap().expose(), "secondary-ant");

    let failing = Arc::new(AsyncFnSecretStore::new(|svc| {
        let svc = svc.to_string();
        Box::pin(async move {
            Err(Error::SecretStore {
                service: svc,
                message: "db down".into(),
            })
        })
    }));
    let fallback = SyncSecretStore::arc(Arc::new({
        let m = MemorySecretStore::new();
        m.insert("openai", "fallback-ok");
        m
    }));
    let strict_chain = AsyncChainedSecretStore::new(vec![failing.clone(), fallback.clone()]);
    assert!(matches!(
        strict_chain.get("openai").await,
        Err(Error::SecretStore { .. })
    ));
    let lenient_chain =
        AsyncChainedSecretStore::new(vec![failing, fallback]).continue_on_error(true);
    assert_eq!(
        lenient_chain.get("openai").await.unwrap().unwrap().expose(),
        "fallback-ok"
    );

    let hits = Arc::new(AtomicUsize::new(0));
    let hits_clone = hits.clone();
    let counting = Arc::new(AsyncFnSecretStore::new(move |_| {
        let n = hits_clone.fetch_add(1, Ordering::SeqCst) + 1;
        Box::pin(async move { Ok(Some(Secret::new(format!("v{n}")))) })
    }));
    let cached = CachedAsyncSecretStore::new(counting, Duration::from_secs(5));
    assert_eq!(cached.get("openai").await.unwrap().unwrap().expose(), "v1");
    assert_eq!(cached.get("openai").await.unwrap().unwrap().expose(), "v1");
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    assert!(!format!("{cached:?}").contains("v1"));
    cached.invalidate("openai");
    assert_eq!(cached.get("openai").await.unwrap().unwrap().expose(), "v2");
    cached.clear();
    assert_eq!(cached.get("openai").await.unwrap().unwrap().expose(), "v3");

    let tenant_mem = Arc::new(MemorySecretStore::new());
    tenant_mem.insert("acme:openai", "acme-key");
    tenant_mem.insert("globex:openai", "globex-key");
    let scoped = ScopedSecretStore::new(tenant_mem.clone(), "acme");
    assert_eq!(scoped.get("openai").unwrap().expose(), "acme-key");
    let scoped_async = ScopedAsyncSecretStore::new(SyncSecretStore::arc(tenant_mem), "globex");
    assert_eq!(
        scoped_async.get("openai").await.unwrap().unwrap().expose(),
        "globex-key"
    );
}

#[tokio::test]
async fn sql_secret_store_dialects_validation_decoder_and_engine() {
    let base_schema = SqlTableSchema {
        table: "app.kamiai_credentials".into(),
        service_column: "service".into(),
        secret_column: "secret_value".into(),
        tenant_column: Some("tenant_id".into()),
        active_column: Some("is_active".into()),
    };
    assert_eq!(
        base_schema.select_query(SqlDialect::Postgres).unwrap(),
        "SELECT secret_value FROM app.kamiai_credentials WHERE tenant_id = $1 AND service = $2 AND is_active = TRUE LIMIT 1"
    );
    assert_eq!(
        base_schema.select_query(SqlDialect::MySql).unwrap(),
        "SELECT secret_value FROM app.kamiai_credentials WHERE tenant_id = ? AND service = ? AND is_active = TRUE LIMIT 1"
    );
    assert_eq!(
        base_schema.select_query(SqlDialect::Sqlite).unwrap(),
        "SELECT secret_value FROM app.kamiai_credentials WHERE tenant_id = ?1 AND service = ?2 AND is_active = 1 LIMIT 1"
    );
    assert!(base_schema
        .recommended_ddl(SqlDialect::Postgres)
        .unwrap()
        .contains("CREATE TABLE IF NOT EXISTS app.kamiai_credentials"));

    let bad_schema = SqlTableSchema {
        table: "creds; DROP TABLE users".into(),
        ..SqlTableSchema::default()
    };
    assert!(bad_schema.validate().is_err());

    let calls = Arc::new(Mutex::new(Vec::new()));
    let rows = HashMap::from([(
        vec!["tenant-1".to_string(), "svc-a".to_string()],
        "enc:sql-secret-key".to_string(),
    )]);
    let runner = MockSqlRunner {
        calls: calls.clone(),
        rows,
    };
    let store = SqlSecretStore::postgres(runner, base_schema)
        .unwrap()
        .with_tenant("tenant-1")
        .unwrap()
        .with_decoder(Arc::new(|raw| {
            Ok(raw.strip_prefix("enc:").unwrap_or(raw).to_string())
        }));

    let mock_http = MockHttp::start(
        200,
        json!({ "data": [{ "id": "m1" }] }),
        r#"{"ready":true}"#,
    )
    .await;
    let engine = Engine::builder()
        .async_secrets(Arc::new(store))
        .endpoint(EndpointConfig {
            id: "ep".into(),
            name: "SQL Mock".into(),
            api: Api::OpenAiChat,
            base_url: mock_http.base_url.clone(),
            key_service: Some("svc-a".into()),
            free: true,
            locality_override: Some(LocalityPolicy::LocalMachineOnly),
            static_models: vec![ModelInfo::unknown("m1")],
            dynamic_models: false,
            connect_timeout_ms: 1000,
            max_concurrency: None,
        })
        .build();

    let resp = engine.infer(&InferenceRequest::new("ping")).await.unwrap();
    assert_eq!(resp.model_id, "m1");
    assert_eq!(
        mock_http.auth_headers(),
        vec!["authorization: Bearer sql-secret-key"]
    );
    assert_eq!(calls.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn redis_resp_store_get_hget_auth_select_and_guards() {
    let kv = HashMap::from([(
        "kamiai:key:t1:openai".to_string(),
        "redis-get-secret".to_string(),
    )]);
    let hashes = HashMap::from([(
        ("kamiai_keys".to_string(), "t1:openai".to_string()),
        "redis-hget-secret".to_string(),
    )]);
    let redis = MockRedisServer::start(Some("pw123"), kv, hashes, Some("kamiai:key:t1:bad")).await;

    // Public plaintext host must be rejected.
    assert!(RedisRespStore::new(RedisConfig {
        url: "redis://redis.example.com:6379/0".into(),
        ..RedisConfig::default()
    })
    .is_err());

    // TLS rediss:// gives clear guidance.
    assert!(RedisRespStore::new(RedisConfig {
        url: "rediss://127.0.0.1:6379/0".into(),
        ..RedisConfig::default()
    })
    .is_err());

    let get_cfg = RedisConfig {
        url: format!("redis://default:pw123@{}/2", redis.addr),
        key_prefix: "kamiai:key:".into(),
        hash_key: None,
        tenant_id: Some("t1".into()),
        timeout: Duration::from_secs(2),
        allow_remote_plaintext: false,
    };
    assert!(!format!("{get_cfg:?}").contains("pw123"));
    let get_store = RedisRespStore::new(get_cfg).unwrap();
    assert!(!format!("{get_store:?}").contains("pw123"));
    assert_eq!(
        get_store.get("openai").await.unwrap().unwrap().expose(),
        "redis-get-secret"
    );
    assert!(get_store.get("missing").await.unwrap().is_none());
    let err = get_store.get("bad").await.unwrap_err();
    assert!(!err.to_string().contains("pw123"));

    let cmds = redis.commands();
    assert_eq!(cmds[0], vec!["AUTH", "default", "pw123"]);
    assert_eq!(cmds[1], vec!["SELECT", "2"]);
    assert_eq!(cmds[2], vec!["GET", "kamiai:key:t1:openai"]);

    let hget_store = RedisRespStore::new(RedisConfig {
        url: format!("redis://:pw123@{}/0", redis.addr),
        key_prefix: "kamiai:key:".into(),
        hash_key: Some("kamiai_keys".into()),
        tenant_id: Some("t1".into()),
        timeout: Duration::from_secs(2),
        allow_remote_plaintext: false,
    })
    .unwrap();
    assert_eq!(
        hget_store.get("openai").await.unwrap().unwrap().expose(),
        "redis-hget-secret"
    );

    let mock_http = MockHttp::start(
        200,
        json!({ "data": [{ "id": "m1" }] }),
        r#"{"ready":true}"#,
    )
    .await;
    let engine = Engine::builder()
        .async_secrets(Arc::new(get_store))
        .endpoint(EndpointConfig {
            id: "ep".into(),
            name: "Redis Mock".into(),
            api: Api::OpenAiChat,
            base_url: mock_http.base_url.clone(),
            key_service: Some("openai".into()),
            free: true,
            locality_override: Some(LocalityPolicy::LocalMachineOnly),
            static_models: vec![ModelInfo::unknown("m1")],
            dynamic_models: false,
            connect_timeout_ms: 1000,
            max_concurrency: None,
        })
        .build();
    engine.infer(&InferenceRequest::new("hello")).await.unwrap();
    assert_eq!(
        mock_http.auth_headers(),
        vec!["authorization: Bearer redis-get-secret"]
    );
}

#[tokio::test]
async fn local_storage_store_and_per_request_tenant_isolation() {
    let flat =
        LocalStorageStore::from_json(r#"{"kamiai:key:openai":"sk-flat-a","empty":"   ","num":42}"#)
            .unwrap();
    assert_eq!(
        SecretStore::get(&flat, "openai").unwrap().expose(),
        "sk-flat-a"
    );
    assert_eq!(flat.services(), vec!["openai".to_string()]);
    assert!(!format!("{flat:?}").contains("sk-flat-a"));

    let nested =
        LocalStorageStore::from_json(r#"{"credentials":{"openai":"sk-tenant-b"}}"#).unwrap();
    assert_eq!(
        SecretStore::get(&nested, "openai").unwrap().expose(),
        "sk-tenant-b"
    );

    let mock_http = MockHttp::start(200, json!({ "data": [{ "id": "m1" }] }), "ok").await;
    let shared_engine = Engine::builder()
        .endpoint(EndpointConfig {
            id: "shared".into(),
            name: "Shared".into(),
            api: Api::OpenAiChat,
            base_url: mock_http.base_url.clone(),
            key_service: Some("openai".into()),
            free: true,
            locality_override: Some(LocalityPolicy::LocalMachineOnly),
            static_models: vec![ModelInfo::unknown("m1")],
            dynamic_models: false,
            connect_timeout_ms: 1000,
            max_concurrency: None,
        })
        .build();

    let req_a = InferenceRequest::new("from a").with_secrets(Arc::new(flat));
    let req_b = InferenceRequest::new("from b").with_secrets(Arc::new(nested));
    shared_engine.infer(&req_a).await.unwrap();
    shared_engine.infer(&req_b).await.unwrap();

    assert_eq!(
        mock_http.auth_headers(),
        vec![
            "authorization: Bearer sk-flat-a",
            "authorization: Bearer sk-tenant-b",
        ]
    );
}

#[tokio::test]
async fn ui_config_discover_status_and_test_connection() {
    assert_eq!(
        normalize_server_url("127.0.0.1:8000/v1/").unwrap(),
        "http://127.0.0.1:8000"
    );
    assert_eq!(
        normalize_server_url("api.example.com/v1").unwrap(),
        "https://api.example.com"
    );

    let mut cfg = UiConfig {
        probe_local: false,
        enabled_providers: vec!["openai".into()],
        ..UiConfig::default()
    };
    assert!(cfg
        .add_custom_server("http://api.example.com", None, true)
        .is_err());

    let mock_ok = MockHttp::start(
        200,
        json!({ "data": [{ "id": "local-writer" }] }),
        r#"{"ready":true}"#,
    )
    .await;
    let mock_401 = MockHttp::start(401, json!({}), "").await;

    let added = cfg
        .add_custom_server(&mock_ok.base_url, Some("Mock Local".into()), false)
        .unwrap();
    cfg.pinned_models.push(PinnedModelEntry {
        endpoint_id: added.id.clone(),
        model_id: "manual-model".into(),
        display_name: Some("Manual Model".into()),
    });

    let serialized = serde_json::to_string(&cfg).unwrap();
    let roundtrip: UiConfig = serde_json::from_str(&serialized).unwrap();
    assert_eq!(roundtrip, cfg);

    let mut req = InferenceRequest::new("hi");
    cfg.selected_target = Target::Provider(added.id.clone());
    cfg.policy.spend = SpendPolicy::FreeOnly;
    cfg.apply_to_request(&mut req);
    assert_eq!(req.target, Target::Provider(added.id.clone()));
    assert_eq!(req.policy.spend, SpendPolicy::FreeOnly);

    let registry = Registry::built_in();
    let secrets = Arc::new(MemorySecretStore::new());
    let async_secrets = SyncSecretStore::arc(secrets);
    let engine = cfg
        .build_engine_builder(&registry)
        .async_secrets(async_secrets.clone())
        .build();

    let statuses = discover_status(&engine, &cfg, &registry, async_secrets.as_ref()).await;
    let openai_status = statuses.iter().find(|s| s.id == "openai").unwrap();
    assert!(!openai_status.has_key);
    assert_eq!(openai_status.missing.as_deref(), Some("Needs an API key"));
    assert!(openai_status
        .destination_summary
        .contains("external provider"));

    let custom_status = statuses.iter().find(|s| s.id == added.id).unwrap();
    assert!(custom_status
        .models
        .iter()
        .any(|m| m.model_id == "local-writer"));
    assert!(custom_status
        .models
        .iter()
        .any(|m| m.model_id == "manual-model" && m.pinned));

    let ep_ok = added.to_endpoint();
    assert!(destination_summary(&ep_ok).contains("this machine"));
    let ok_res =
        test_connection(&engine, &ep_ok, Some("local-writer"), async_secrets.clone()).await;
    assert!(ok_res.ok, "expected ok, got {ok_res:?}");
    assert_eq!(ok_res.answered_by.as_deref(), Some("mock-answered-model"));

    let ep_401 = EndpointConfig {
        id: "bad-ep".into(),
        name: "Bad".into(),
        api: Api::OpenAiChat,
        base_url: mock_401.base_url.clone(),
        key_service: Some("bad-ep".into()),
        free: true,
        locality_override: Some(LocalityPolicy::LocalMachineOnly),
        static_models: Vec::new(),
        dynamic_models: true,
        connect_timeout_ms: 1000,
        max_concurrency: None,
    };
    let bad_res = test_connection(&engine, &ep_401, None, async_secrets).await;
    assert!(!bad_res.ok);
    assert!(bad_res.error.unwrap().contains("rejected"));

    assert!(describe_error(&Error::SecretStore {
        service: "pg".into(),
        message: "timeout".into()
    })
    .contains("Credential store error"));

    assert!(cfg.remove_custom_server(&added.id));
    assert!(cfg.pinned_models.is_empty());
}

#[test]
fn no_em_dashes_in_repo_sources_and_docs() {
    let em_dash = '\u{2014}';
    fn walk(dir: &Path, em_dash: char) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(&path, em_dash);
            } else if let Ok(text) = std::fs::read_to_string(&path) {
                assert!(
                    !text.contains(em_dash),
                    "found em-dash in {}",
                    path.display()
                );
            }
        }
    }
    for root in ["src", "tests", "snippets"] {
        walk(Path::new(root), em_dash);
    }
    for file in ["README.md", "HANDOFF.md"] {
        let text = std::fs::read_to_string(file).unwrap();
        assert!(!text.contains(em_dash), "found em-dash in {file}");
    }
}
