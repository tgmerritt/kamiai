#[cfg(feature = "blocking")]
use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use kamiai::client::{BoxFuture, CustomBackend};
use kamiai::cost::Budget;
#[cfg(feature = "blocking")]
use kamiai::{allows_key_over_url, canonical_loopback_keys, StopHandle};
use kamiai::{
    Api, Effort, EndpointConfig, Engine, Error, InferenceRequest, InferenceResponse, JobSpec,
    LocalityPolicy, MemorySecretStore, ModelInfo, SpendPolicy, StreamChunk, Target, Tier, Usage,
};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[derive(Debug, Clone)]
struct RecordedReq {
    path: String,
    headers: String,
    body: Value,
}

type HandlerFn = Arc<dyn Fn(&RecordedReq) -> (u16, &'static str, Vec<u8>) + Send + Sync>;

struct MockServer {
    addr: SocketAddr,
    recorded: Arc<Mutex<Vec<RecordedReq>>>,
    hits: Arc<AtomicUsize>,
    _task: tokio::task::JoinHandle<()>,
}

impl MockServer {
    async fn start(handler: HandlerFn) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local_addr");
        let recorded = Arc::new(Mutex::new(Vec::new()));
        let hits = Arc::new(AtomicUsize::new(0));
        let rec_clone = recorded.clone();
        let hits_clone = hits.clone();

        let task = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let handler = handler.clone();
                let rec = rec_clone.clone();
                let hits = hits_clone.clone();
                tokio::spawn(async move {
                    let req = read_http_request(&mut stream).await;
                    let Some(req) = req else {
                        return;
                    };
                    hits.fetch_add(1, Ordering::SeqCst);
                    rec.lock().expect("lock").push(req.clone());
                    let (status, content_type, body) = handler(&req);
                    let resp = format!(
                        "HTTP/1.1 {status} OK\r\ncontent-type: {content_type}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                    let _ = stream.write_all(&body).await;
                    let _ = stream.flush().await;
                });
            }
        });

        Self {
            addr,
            recorded,
            hits,
            _task: task,
        }
    }

    fn base_url(&self) -> String {
        format!("http://{}/v1", self.addr)
    }

    fn recorded(&self) -> Vec<RecordedReq> {
        self.recorded.lock().expect("lock").clone()
    }

    fn hits(&self) -> usize {
        self.hits.load(Ordering::SeqCst)
    }
}

async fn read_http_request(stream: &mut tokio::net::TcpStream) -> Option<RecordedReq> {
    let mut buf = Vec::with_capacity(4096);
    let mut temp = [0u8; 2048];
    let header_end = loop {
        let n = stream.read(&mut temp).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&temp[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
    };
    let head = String::from_utf8_lossy(&buf[..header_end]).to_string();
    let mut lines = head.lines();
    let first = lines.next()?;
    let mut parts = first.split_whitespace();
    let _method = parts.next()?.to_string();
    let path = parts.next()?.to_string();
    let content_length = head
        .lines()
        .find_map(|l| {
            let (k, v) = l.split_once(':')?;
            if k.eq_ignore_ascii_case("content-length") {
                v.trim().parse::<usize>().ok()
            } else {
                None
            }
        })
        .unwrap_or(0);

    let mut body_bytes = buf[header_end..].to_vec();
    while body_bytes.len() < content_length {
        let n = stream.read(&mut temp).await.ok()?;
        if n == 0 {
            break;
        }
        body_bytes.extend_from_slice(&temp[..n]);
    }
    body_bytes.truncate(content_length);
    let body: Value = serde_json::from_slice(&body_bytes).unwrap_or(Value::Null);
    Some(RecordedReq {
        path,
        headers: head.to_lowercase(),
        body,
    })
}

async fn unused_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    drop(listener);
    port
}

fn openai_chat_ok(content: &str) -> (u16, &'static str, Vec<u8>) {
    let body = json!({
        "choices": [{ "message": { "content": content }, "finish_reason": "stop" }],
        "usage": { "prompt_tokens": 20, "completion_tokens": 30 }
    });
    (200, "application/json", body.to_string().into_bytes())
}

#[tokio::test]
async fn offline_lan_host_fails_over_and_trips_breaker() {
    let dead_port = unused_port().await;
    let healthy = MockServer::start(Arc::new(|req| {
        if req.path == "/v1/models" {
            let body = json!({ "data": [{ "id": "models/local-model", "max_model_len": 32768 }] });
            (200, "application/json", body.to_string().into_bytes())
        } else {
            openai_chat_ok("from healthy")
        }
    }))
    .await;

    let engine = Engine::builder()
        .breaker_ttl(Duration::from_secs(30))
        .endpoint(EndpointConfig {
            id: "remote-box".into(),
            name: "Remote Box".into(),
            api: Api::OpenAiChat,
            base_url: format!("http://127.0.0.1:{dead_port}/v1"),
            key_service: None,
            free: true,
            locality_override: Some(LocalityPolicy::PrivateNetwork),
            static_models: Vec::new(),
            dynamic_models: true,
            connect_timeout_ms: 400,
            max_concurrency: None,
        })
        .endpoint(EndpointConfig {
            id: "local-box".into(),
            name: "Local Box".into(),
            api: Api::OpenAiChat,
            base_url: healthy.base_url(),
            key_service: None,
            free: true,
            locality_override: Some(LocalityPolicy::LocalMachineOnly),
            static_models: Vec::new(),
            dynamic_models: true,
            connect_timeout_ms: 1000,
            max_concurrency: None,
        })
        .build();

    let req = InferenceRequest::new("hello");
    let r1 = engine.infer(&req).await.expect("first infer succeeds");
    assert_eq!(r1.endpoint_id, "local-box");
    assert!(r1.was_free);
    assert!(engine.health().is_endpoint_open("remote-box"));

    let t0 = Instant::now();
    let r2 = engine.infer(&req).await.expect("second infer succeeds");
    assert_eq!(r2.endpoint_id, "local-box");
    assert!(t0.elapsed() < Duration::from_millis(300));
    assert!(healthy.hits() >= 2);
}

#[tokio::test]
async fn hot_model_swap_rediscovers_and_switches_quirks() {
    let swapped = Arc::new(AtomicBool::new(false));
    let swapped_clone = swapped.clone();
    let server = MockServer::start(Arc::new(move |req| {
        let is_swapped = swapped_clone.load(Ordering::SeqCst);
        if req.path == "/v1/models" {
            let id = if is_swapped {
                "new-model-mistral"
            } else {
                "qwen-model-a"
            };
            let body = json!({ "data": [{ "id": id, "max_model_len": 131072 }] });
            return (200, "application/json", body.to_string().into_bytes());
        }
        let model = req.body["model"].as_str().unwrap_or_default();
        if is_swapped && model == "qwen-model-a" {
            return (
                404,
                "application/json",
                json!({ "error": { "message": "model not found" } })
                    .to_string()
                    .into_bytes(),
            );
        }
        openai_chat_ok(&format!("served by {model}"))
    }))
    .await;

    let engine = Engine::builder()
        .discovery_ttl(Duration::from_secs(60))
        .endpoint(EndpointConfig {
            id: "desk".into(),
            name: "Desk Server".into(),
            api: Api::OpenAiChat,
            base_url: server.base_url(),
            key_service: None,
            free: true,
            locality_override: Some(LocalityPolicy::LocalMachineOnly),
            static_models: Vec::new(),
            dynamic_models: true,
            connect_timeout_ms: 1000,
            max_concurrency: None,
        })
        .build();

    let mut req = InferenceRequest::new("first task");
    req.job.effort = Some(Effort::Medium);

    let r1 = engine.infer(&req).await.expect("initial qwen call");
    assert_eq!(r1.model_id, "qwen-model-a");
    let first_post = server
        .recorded()
        .into_iter()
        .find(|r| r.path == "/v1/chat/completions")
        .expect("post recorded");
    assert!(first_post.body.get("chat_template_kwargs").is_some());
    assert!(first_post.body.get("reasoning_effort").is_none());

    // Simulate swapping the server's loaded model while the discovery cache is still warm.
    swapped.store(true, Ordering::SeqCst);

    let r2 = engine.infer(&req).await.expect("auto rediscover succeeds");
    assert_eq!(r2.model_id, "new-model-mistral");
    let last_post = server
        .recorded()
        .into_iter()
        .rfind(|r| r.path == "/v1/chat/completions")
        .expect("last post");
    assert_eq!(last_post.body["model"], "new-model-mistral");
    assert_eq!(last_post.body["reasoning_effort"], "high");
    assert!(last_post.body.get("chat_template_kwargs").is_none());
}

#[tokio::test]
async fn free_only_never_calls_paid_provider() {
    let dead_port = unused_port().await;
    let paid = MockServer::start(Arc::new(|_| openai_chat_ok("paid reply"))).await;
    let secrets = Arc::new(MemorySecretStore::new());
    secrets.insert("paid_key", "sk-test-secret");

    let mut paid_model = ModelInfo::unknown("paid-std");
    paid_model.input_per_mtok = Some(2.0);
    paid_model.output_per_mtok = Some(8.0);
    paid_model.tier = Some(Tier::Standard);

    let engine = Engine::builder()
        .secrets(secrets)
        .endpoint(EndpointConfig {
            id: "local".into(),
            name: "Local".into(),
            api: Api::OpenAiChat,
            base_url: format!("http://127.0.0.1:{dead_port}/v1"),
            key_service: None,
            free: true,
            locality_override: Some(LocalityPolicy::LocalMachineOnly),
            static_models: Vec::new(),
            dynamic_models: true,
            connect_timeout_ms: 300,
            max_concurrency: None,
        })
        .endpoint(EndpointConfig {
            id: "paid".into(),
            name: "Paid".into(),
            api: Api::OpenAiChat,
            base_url: paid.base_url(),
            key_service: Some("paid_key".into()),
            free: false,
            locality_override: Some(LocalityPolicy::Any),
            static_models: vec![paid_model],
            dynamic_models: false,
            connect_timeout_ms: 1000,
            max_concurrency: None,
        })
        .build();

    let mut req = InferenceRequest::new("hello");
    req.policy.spend = SpendPolicy::FreeOnly;

    let err = engine.infer(&req).await.expect_err("must block paid");
    assert!(matches!(err, Error::NoFreeEndpoint));
    assert_eq!(paid.hits(), 0);
}

#[tokio::test]
async fn free_preferred_requires_consent_before_paid_fallback() {
    let paid = MockServer::start(Arc::new(|_| openai_chat_ok("paid answer"))).await;
    let secrets = Arc::new(MemorySecretStore::new());
    secrets.insert("paid_key", "sk-test-secret");

    let mut paid_model = ModelInfo::unknown("paid-std");
    paid_model.input_per_mtok = Some(3.0);
    paid_model.output_per_mtok = Some(15.0);
    paid_model.tier = Some(Tier::Standard);

    let engine = Engine::builder()
        .secrets(secrets)
        .endpoint(EndpointConfig {
            id: "paid".into(),
            name: "Paid".into(),
            api: Api::OpenAiChat,
            base_url: paid.base_url(),
            key_service: Some("paid_key".into()),
            free: false,
            locality_override: Some(LocalityPolicy::Any),
            static_models: vec![paid_model],
            dynamic_models: false,
            connect_timeout_ms: 1000,
            max_concurrency: None,
        })
        .build();

    let mut req = InferenceRequest::new("Please summarize this paragraph.");
    req.policy.spend = SpendPolicy::FreePreferredWithConsent;

    let err = engine.infer(&req).await.expect_err("consent required");
    match err {
        Error::ConsentRequired(quote) => {
            assert_eq!(quote.endpoint_id, "paid");
            assert!(quote.estimate.price_known);
            assert!(quote.estimate.cost_microdollars > 0);
        }
        other => panic!("expected ConsentRequired, got {other:?}"),
    }
    assert_eq!(paid.hits(), 0);

    req.consent_granted = true;
    let ok = engine.infer(&req).await.expect("allowed after consent");
    assert!(!ok.was_free);
    assert!(ok.cost_microdollars.unwrap_or(0) > 0);
    assert_eq!(paid.hits(), 1);
}

#[tokio::test]
async fn unknown_price_is_never_treated_as_free() {
    let server = MockServer::start(Arc::new(|_| openai_chat_ok("mystery"))).await;
    let engine = Engine::builder()
        .endpoint(EndpointConfig {
            id: "unknown-ep".into(),
            name: "Unknown Price".into(),
            api: Api::OpenAiChat,
            base_url: server.base_url(),
            key_service: None,
            free: false,
            locality_override: Some(LocalityPolicy::Any),
            static_models: vec![ModelInfo::unknown("mystery-model")],
            dynamic_models: false,
            connect_timeout_ms: 1000,
            max_concurrency: None,
        })
        .build();

    let mut req = InferenceRequest::new("test");
    req.policy.spend = SpendPolicy::FreeOnly;
    assert!(matches!(
        engine.infer(&req).await,
        Err(Error::NoFreeEndpoint)
    ));
    assert_eq!(server.hits(), 0);

    req.policy.spend = SpendPolicy::FreePreferredWithConsent;
    match engine.infer(&req).await {
        Err(Error::ConsentRequired(quote)) => {
            assert!(!quote.estimate.price_known);
        }
        other => panic!("expected ConsentRequired with unknown price, got {other:?}"),
    }
    assert_eq!(server.hits(), 0);
}

#[tokio::test]
async fn explicit_provider_override_routes_to_anthropic_and_openai_responses() {
    let anthropic = MockServer::start(Arc::new(|_| {
        let body = json!({
            "content": [{ "type": "text", "text": "from anthropic" }],
            "stop_reason": "end_turn",
            "usage": { "input_tokens": 10, "output_tokens": 12 }
        });
        (200, "application/json", body.to_string().into_bytes())
    }))
    .await;

    let openai = MockServer::start(Arc::new(|_| {
        let body = json!({
            "output_text": "from responses",
            "status": "completed",
            "usage": { "input_tokens": 11, "output_tokens": 13 }
        });
        (200, "application/json", body.to_string().into_bytes())
    }))
    .await;

    let secrets = Arc::new(MemorySecretStore::new());
    secrets.insert("ant_key", "sk-ant-test");
    secrets.insert("oai_key", "sk-oai-test");

    let mut ant_m = ModelInfo::unknown("claude-test");
    ant_m.input_per_mtok = Some(3.0);
    ant_m.output_per_mtok = Some(15.0);

    let mut oai_m = ModelInfo::unknown("gpt-test");
    oai_m.input_per_mtok = Some(2.0);
    oai_m.output_per_mtok = Some(8.0);

    let engine = Engine::builder()
        .secrets(secrets)
        .endpoint(EndpointConfig {
            id: "anthropic".into(),
            name: "Anthropic".into(),
            api: Api::Anthropic,
            base_url: anthropic.base_url(),
            key_service: Some("ant_key".into()),
            free: false,
            locality_override: Some(LocalityPolicy::Any),
            static_models: vec![ant_m],
            dynamic_models: false,
            connect_timeout_ms: 1000,
            max_concurrency: None,
        })
        .endpoint(EndpointConfig {
            id: "openai".into(),
            name: "OpenAI".into(),
            api: Api::OpenAiResponses,
            base_url: openai.base_url(),
            key_service: Some("oai_key".into()),
            free: false,
            locality_override: Some(LocalityPolicy::Any),
            static_models: vec![oai_m],
            dynamic_models: false,
            connect_timeout_ms: 1000,
            max_concurrency: None,
        })
        .build();

    let mut req_a = InferenceRequest::new("hi");
    req_a.policy.spend = SpendPolicy::Unrestricted;
    req_a.target = Target::Provider("anthropic".into());
    let ra = engine.infer(&req_a).await.expect("anthropic ok");
    assert_eq!(ra.text, "from anthropic");
    let rec_a = &anthropic.recorded()[0];
    assert_eq!(rec_a.path, "/v1/messages");
    assert!(rec_a.headers.contains("x-api-key: sk-ant-test"));

    let mut req_o = InferenceRequest::new("hi");
    req_o.policy.spend = SpendPolicy::Unrestricted;
    req_o.target = Target::Provider("openai".into());
    let ro = engine.infer(&req_o).await.expect("openai responses ok");
    assert_eq!(ro.text, "from responses");
    let rec_o = &openai.recorded()[0];
    assert_eq!(rec_o.path, "/v1/responses");
    assert!(rec_o.headers.contains("authorization: bearer sk-oai-test"));
}

struct FakeOnDeviceBackend;

impl CustomBackend for FakeOnDeviceBackend {
    fn id(&self) -> &str {
        "on-device"
    }

    fn is_free(&self) -> bool {
        true
    }

    fn is_local(&self) -> bool {
        true
    }

    fn models(&self) -> Vec<ModelInfo> {
        let mut m = ModelInfo::unknown("device-small");
        m.context = Some(8192);
        m.tier = Some(Tier::Cheap);
        vec![m]
    }

    fn infer<'a>(
        &'a self,
        model: &'a str,
        _req: &'a InferenceRequest,
    ) -> BoxFuture<'a, Result<InferenceResponse, Error>> {
        let model = model.to_string();
        Box::pin(async move {
            Ok(InferenceResponse {
                text: "on-device ok".into(),
                json: None,
                usage: Usage {
                    input_tokens: 5,
                    output_tokens: 20,
                    cache_read_tokens: 0,
                    reasoning_tokens: None,
                },
                cost_microdollars: Some(0),
                endpoint_id: "on-device".into(),
                model_id: model,
                answered_by: None,
                was_free: true,
                stop_reason: "stop".into(),
                decision_reason: "custom".into(),
            })
        })
    }
}

#[derive(Debug, Clone, Copy)]
enum AppTask {
    Polish,
    Review,
}

impl From<AppTask> for JobSpec {
    fn from(t: AppTask) -> Self {
        match t {
            AppTask::Polish => JobSpec {
                tier: Tier::Cheap,
                effort: Some(Effort::Off),
                ..JobSpec::default()
            },
            AppTask::Review => JobSpec {
                tier: Tier::Strong,
                effort: Some(Effort::High),
                min_context_tokens: 16_000,
                ..JobSpec::default()
            },
        }
    }
}

#[tokio::test]
async fn async_app_swap_in_proof() {
    let context_calls = Arc::new(AtomicUsize::new(0));
    let cc = context_calls.clone();
    let stream_server = MockServer::start(Arc::new(move |req| {
        let n = cc.fetch_add(1, Ordering::SeqCst);
        if req.body["stream"] == true {
            let sse = "data: {\"choices\":[{\"delta\":{\"content\":\"hel\"}}]}\n\ndata: {\"choices\":[{\"delta\":{\"content\":\"lo\"}}]}\n\ndata: [DONE]\n\n";
            return (200, "text/event-stream", sse.as_bytes().to_vec());
        }
        if n == 0 {
            return (
                400,
                "application/json",
                json!({
                    "error": {
                        "message": "This model's maximum context length is 4096 tokens. However, your messages resulted in 1000 tokens."
                    }
                })
                .to_string()
                .into_bytes(),
            );
        }
        openai_chat_ok("shrunk ok")
    }))
    .await;

    let mut paid_m = ModelInfo::unknown("remote-big");
    paid_m.input_per_mtok = Some(100.0);
    paid_m.output_per_mtok = Some(200.0);
    paid_m.context = Some(128_000);
    paid_m.tier = Some(Tier::Strong);

    let engine = Engine::builder()
        .custom_backend(Arc::new(FakeOnDeviceBackend))
        .endpoint(EndpointConfig {
            id: "stream-local".into(),
            name: "Stream Local".into(),
            api: Api::OpenAiChat,
            base_url: stream_server.base_url(),
            key_service: None,
            free: true,
            locality_override: Some(LocalityPolicy::LocalMachineOnly),
            static_models: vec![ModelInfo::unknown("stream-m")],
            dynamic_models: false,
            connect_timeout_ms: 1000,
            max_concurrency: None,
        })
        .endpoint(EndpointConfig {
            id: "expensive".into(),
            name: "Expensive".into(),
            api: Api::OpenAiChat,
            base_url: stream_server.base_url(),
            key_service: None,
            free: false,
            locality_override: Some(LocalityPolicy::Any),
            static_models: vec![paid_m],
            dynamic_models: false,
            connect_timeout_ms: 1000,
            max_concurrency: None,
        })
        .budget(Budget::new(100))
        .build();

    // 1. Domain task enum maps cleanly to JobSpec; custom on-device backend wins under LocalMachineOnly.
    let mut local_req = InferenceRequest::new("polish this sentence");
    local_req.job = AppTask::Polish.into();
    local_req.policy.locality = LocalityPolicy::LocalMachineOnly;
    let r_local = engine.infer(&local_req).await.expect("on-device wins");
    assert_eq!(r_local.endpoint_id, "on-device");

    // 2. Streaming receives incremental deltas.
    let mut stream_req = InferenceRequest::new("stream please");
    stream_req.target = Target::Provider("stream-local".into());
    let mut chunks = Vec::new();
    let r_stream = engine
        .infer_stream(&stream_req, &mut |c| {
            if let StreamChunk::Text(t) = c {
                chunks.push(t);
            }
        })
        .await
        .expect("stream ok");
    assert_eq!(r_stream.text, "hello");
    assert_eq!(chunks, vec!["hel".to_string(), "lo".to_string()]);

    // 3. Context refusal triggers one-shot max_tokens shrink and succeeds.
    context_calls.store(0, Ordering::SeqCst);
    let mut shrink_req = InferenceRequest::new("needs shrinking");
    shrink_req.max_tokens = 3800;
    shrink_req.target = Target::Provider("stream-local".into());
    let r_shrunk = engine.infer(&shrink_req).await.expect("shrink retry ok");
    assert_eq!(r_shrunk.text, "shrunk ok");

    // 4. Budget blocks overspend.
    let mut paid_req = InferenceRequest::new("review entire document");
    paid_req.job = AppTask::Review.into();
    paid_req.policy.spend = SpendPolicy::Unrestricted;
    paid_req.target = Target::Provider("expensive".into());
    assert!(matches!(
        engine.infer(&paid_req).await,
        Err(Error::BudgetExceeded { .. })
    ));
}

#[cfg(feature = "blocking")]
#[test]
fn blocking_app_swap_in_proof() {
    // Verify URL credential guard and loopback canonicalization.
    for good in [
        "https://api.example.com/v1",
        "http://127.0.0.1:1234",
        "http://192.168.1.20:8000",
        "http://100.101.1.2:80",
        "http://[::1]:8000",
        "http://host.local:1234",
        "http://node.ts.net:8000",
    ] {
        assert!(allows_key_over_url(good), "expected allowed: {good}");
    }
    for bad in [
        "http://api.example.com/v1",
        "http://8.8.8.8:80",
        "http://100.1.1.1",
        "http://127.0.0.1@evil.example",
        "http://134744072",
        "http://0x08080808",
    ] {
        assert!(!allows_key_over_url(bad), "expected blocked: {bad}");
    }
    let keys = canonical_loopback_keys("http://localhost:8000/v1");
    assert!(keys.iter().any(|k| k == "http://127.0.0.1:8000/v1"));
    assert!(keys.iter().any(|k| k == "http://[::1]:8000"));
    assert_eq!(
        canonical_loopback_keys("https://api.example.com/v1")
            .iter()
            .filter(|k| k.contains("127.0.0.1"))
            .count(),
        0
    );

    // Run BlockingEngine from a plain OS thread with no Tokio runtime.
    let handle = std::thread::spawn(|| {
        let rt = tokio::runtime::Runtime::new().expect("test mock runtime");
        let _guard = rt.enter();
        let queue = Arc::new(Mutex::new(VecDeque::from(vec![
            (
                400u16,
                "application/json",
                json!({ "error": { "message": "response_format unsupported" } })
                    .to_string()
                    .into_bytes(),
            ),
            openai_chat_ok(&format!(
                "{}thinking{}\n```json\n{{\"ok\":true}}\n```",
                concat!("<", "think", ">"),
                concat!("</", "think", ">")
            )),
        ])));
        let q_clone = queue.clone();
        let server = rt.block_on(MockServer::start(Arc::new(move |_| {
            q_clone
                .lock()
                .expect("lock")
                .pop_front()
                .unwrap_or_else(|| openai_chat_ok("{\"ok\":true}"))
        })));

        let silent_listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind silent");
        let silent_addr = silent_listener.local_addr().expect("silent addr");
        std::thread::spawn(move || {
            for _stream in silent_listener.incoming().flatten() {
                std::thread::sleep(Duration::from_secs(5));
            }
        });

        let engine = Engine::builder()
            .endpoint(EndpointConfig {
                id: "degrade".into(),
                name: "Degrade".into(),
                api: Api::OpenAiChat,
                base_url: server.base_url(),
                key_service: None,
                free: true,
                locality_override: Some(LocalityPolicy::LocalMachineOnly),
                static_models: vec![ModelInfo::unknown("compat-m")],
                dynamic_models: false,
                connect_timeout_ms: 1000,
                max_concurrency: None,
            })
            .endpoint(EndpointConfig {
                id: "silent".into(),
                name: "Silent".into(),
                api: Api::OpenAiChat,
                base_url: format!("http://{silent_addr}/v1"),
                key_service: None,
                free: true,
                locality_override: Some(LocalityPolicy::LocalMachineOnly),
                static_models: vec![ModelInfo::unknown("silent-m")],
                dynamic_models: false,
                connect_timeout_ms: 5000,
                max_concurrency: None,
            })
            .build();
        let blocking = kamiai::BlockingEngine::new(engine).expect("blocking engine");

        // 1. ask_down degrades from strict json_schema (400) to prompt-shaped JSON and strips think tags.
        let mut req = InferenceRequest::new("return json");
        req.json_schema =
            Some(json!({ "type": "object", "properties": { "ok": { "type": "boolean" } } }));
        req.target = Target::Provider("degrade".into());
        let resp = blocking.infer(&req).expect("degrade succeeds");
        assert_eq!(resp.json.expect("parsed json")["ok"], true);
        let calls = server.recorded();
        assert_eq!(calls.len(), 2);
        assert!(calls[0].body.get("response_format").is_some());
        assert!(calls[1].body.get("response_format").is_none());

        // 2. StopHandle cancels a hung request quickly (< 500 ms).
        let stop = StopHandle::new();
        let stop_clone = stop.clone();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(120));
            stop_clone.stop();
        });
        let mut hang_req = InferenceRequest::new("wait");
        hang_req.target = Target::Provider("silent".into());
        hang_req.stop = stop;
        let t0 = Instant::now();
        let err = blocking.infer(&hang_req).expect_err("must cancel");
        assert!(matches!(err, Error::Cancelled), "got {err:?}");
        assert!(t0.elapsed() < Duration::from_millis(800));
    });

    handle.join().expect("thread succeeded");
}
