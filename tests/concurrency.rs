use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use kamiai::client::{BoxFuture, CustomBackend};
use kamiai::{
    Api, EndpointConfig, Engine, Error, InferenceRequest, InferenceResponse, LocalityPolicy,
    MemorySecretStore, ModelInfo, SpendPolicy, StopHandle, Tier, Usage,
};
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

type AsyncHandler = Arc<
    dyn Fn(
            String,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = (u16, &'static str, Vec<u8>)> + Send>,
        > + Send
        + Sync,
>;

struct AsyncMockServer {
    addr: SocketAddr,
    hits: Arc<AtomicUsize>,
    max_active: Arc<AtomicUsize>,
    _task: tokio::task::JoinHandle<()>,
}

impl AsyncMockServer {
    async fn start(handler: AsyncHandler) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local_addr");
        let hits = Arc::new(AtomicUsize::new(0));
        let active = Arc::new(AtomicUsize::new(0));
        let max_active = Arc::new(AtomicUsize::new(0));
        let h_clone = hits.clone();
        let a_clone = active.clone();
        let m_clone = max_active.clone();

        let task = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let handler = handler.clone();
                let hits = h_clone.clone();
                let active = a_clone.clone();
                let max_active = m_clone.clone();
                tokio::spawn(async move {
                    let Some(path) = read_request_path(&mut stream).await else {
                        return;
                    };
                    hits.fetch_add(1, Ordering::SeqCst);
                    let is_chat = path == "/v1/chat/completions";
                    if is_chat {
                        let cur = active.fetch_add(1, Ordering::SeqCst) + 1;
                        let mut prev = max_active.load(Ordering::SeqCst);
                        while cur > prev {
                            match max_active.compare_exchange_weak(
                                prev,
                                cur,
                                Ordering::SeqCst,
                                Ordering::SeqCst,
                            ) {
                                Ok(_) => break,
                                Err(p) => prev = p,
                            }
                        }
                    }
                    let (status, content_type, body) = handler(path).await;
                    if is_chat {
                        active.fetch_sub(1, Ordering::SeqCst);
                    }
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
            hits,
            max_active,
            _task: task,
        }
    }

    fn base_url(&self) -> String {
        format!("http://{}/v1", self.addr)
    }

    fn hits(&self) -> usize {
        self.hits.load(Ordering::SeqCst)
    }

    fn max_active(&self) -> usize {
        self.max_active.load(Ordering::SeqCst)
    }
}

async fn read_request_path(stream: &mut tokio::net::TcpStream) -> Option<String> {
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
    let first = head.lines().next()?;
    let path = first.split_whitespace().nth(1)?.to_string();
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
    Some(path)
}

fn chat_ok(content: &str) -> (u16, &'static str, Vec<u8>) {
    let body = json!({
        "choices": [{ "message": { "content": content }, "finish_reason": "stop" }],
        "usage": { "prompt_tokens": 10, "completion_tokens": 20 }
    });
    (200, "application/json", body.to_string().into_bytes())
}

#[tokio::test]
async fn enforces_explicit_max_concurrency_under_burst() {
    let server = AsyncMockServer::start(Arc::new(|_path| {
        Box::pin(async {
            tokio::time::sleep(Duration::from_millis(60)).await;
            chat_ok("ok")
        })
    }))
    .await;

    let engine = Arc::new(
        Engine::builder()
            .endpoint(EndpointConfig {
                id: "capped".into(),
                name: "Capped".into(),
                api: Api::OpenAiChat,
                base_url: server.base_url(),
                key_service: None,
                free: true,
                locality_override: Some(LocalityPolicy::LocalMachineOnly),
                static_models: vec![ModelInfo::unknown("m1")],
                dynamic_models: false,
                connect_timeout_ms: 1000,
                max_concurrency: Some(3),
            })
            .slot_wait_timeout(Duration::from_secs(5))
            .build(),
    );

    let mut handles = Vec::new();
    for _ in 0..12 {
        let e = engine.clone();
        handles.push(tokio::spawn(async move {
            e.infer(&InferenceRequest::new("burst")).await
        }));
    }
    for h in handles {
        let resp = h.await.expect("join").expect("infer ok");
        assert_eq!(resp.endpoint_id, "capped");
    }

    assert!(
        server.max_active() <= 3,
        "expected <= 3 active streams, observed {}",
        server.max_active()
    );
    assert_eq!(engine.concurrency().in_flight("capped"), 0);
}

#[tokio::test]
async fn spills_over_to_second_free_endpoint_when_primary_saturated() {
    let primary = AsyncMockServer::start(Arc::new(|_path| {
        Box::pin(async {
            tokio::time::sleep(Duration::from_millis(120)).await;
            chat_ok("from primary")
        })
    }))
    .await;

    let secondary = AsyncMockServer::start(Arc::new(|_path| {
        Box::pin(async {
            tokio::time::sleep(Duration::from_millis(30)).await;
            chat_ok("from secondary")
        })
    }))
    .await;

    let engine = Arc::new(
        Engine::builder()
            .endpoint(EndpointConfig {
                id: "a-primary".into(),
                name: "Primary".into(),
                api: Api::OpenAiChat,
                base_url: primary.base_url(),
                key_service: None,
                free: true,
                locality_override: Some(LocalityPolicy::LocalMachineOnly),
                static_models: vec![ModelInfo::unknown("m1")],
                dynamic_models: false,
                connect_timeout_ms: 1000,
                max_concurrency: Some(2),
            })
            .endpoint(EndpointConfig {
                id: "b-secondary".into(),
                name: "Secondary".into(),
                api: Api::OpenAiChat,
                base_url: secondary.base_url(),
                key_service: None,
                free: true,
                locality_override: Some(LocalityPolicy::LocalMachineOnly),
                static_models: vec![ModelInfo::unknown("m2")],
                dynamic_models: false,
                connect_timeout_ms: 1000,
                max_concurrency: Some(4),
            })
            .slot_wait_timeout(Duration::from_secs(5))
            .build(),
    );

    let mut handles = Vec::new();
    for _ in 0..6 {
        let e = engine.clone();
        handles.push(tokio::spawn(async move {
            e.infer(&InferenceRequest::new("swarm")).await
        }));
    }
    let mut primary_count = 0;
    let mut secondary_count = 0;
    for h in handles {
        let resp = h.await.expect("join").expect("ok");
        match resp.endpoint_id.as_str() {
            "a-primary" => primary_count += 1,
            "b-secondary" => secondary_count += 1,
            other => panic!("unexpected endpoint {other}"),
        }
    }

    assert!(primary.max_active() <= 2);
    assert!(primary_count > 0);
    assert!(secondary_count > 0, "expected spillover to secondary");
}

#[tokio::test]
async fn spillover_respects_free_only_and_consent_policies() {
    let free = AsyncMockServer::start(Arc::new(|_path| {
        Box::pin(async {
            tokio::time::sleep(Duration::from_millis(80)).await;
            chat_ok("free reply")
        })
    }))
    .await;

    let paid =
        AsyncMockServer::start(Arc::new(|_path| Box::pin(async { chat_ok("paid reply") }))).await;

    let secrets = Arc::new(MemorySecretStore::new());
    secrets.insert("paid_key", "sk-test");
    let mut paid_model = ModelInfo::unknown("paid-m");
    paid_model.input_per_mtok = Some(1.0);
    paid_model.output_per_mtok = Some(2.0);
    paid_model.tier = Some(Tier::Standard);

    let engine = Arc::new(
        Engine::builder()
            .secrets(secrets)
            .endpoint(EndpointConfig {
                id: "free".into(),
                name: "Free".into(),
                api: Api::OpenAiChat,
                base_url: free.base_url(),
                key_service: None,
                free: true,
                locality_override: Some(LocalityPolicy::LocalMachineOnly),
                static_models: vec![ModelInfo::unknown("free-m")],
                dynamic_models: false,
                connect_timeout_ms: 1000,
                max_concurrency: Some(1),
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
                max_concurrency: Some(4),
            })
            .slot_wait_timeout(Duration::from_secs(5))
            .build(),
    );

    for spend in [SpendPolicy::FreeOnly, SpendPolicy::FreePreferredWithConsent] {
        let mut handles = Vec::new();
        for _ in 0..3 {
            let e = engine.clone();
            handles.push(tokio::spawn(async move {
                let mut req = InferenceRequest::new("hello");
                req.policy.spend = spend;
                e.infer(&req).await
            }));
        }
        for h in handles {
            let resp = h.await.expect("join").expect("ok");
            assert_eq!(resp.endpoint_id, "free");
        }
    }

    assert_eq!(free.max_active(), 1);
    assert_eq!(paid.hits(), 0, "must never spill to paid without consent");
}

#[tokio::test]
async fn discovers_llama_cpp_props_total_slots() {
    let server = AsyncMockServer::start(Arc::new(|path| {
        Box::pin(async move {
            match path.as_str() {
                "/v1/models" => (
                    200,
                    "application/json",
                    json!({ "data": [{ "id": "llama-local", "max_model_len": 8192 }] })
                        .to_string()
                        .into_bytes(),
                ),
                "/props" => (
                    200,
                    "application/json",
                    json!({ "total_slots": 2 }).to_string().into_bytes(),
                ),
                "/v1/chat/completions" => {
                    tokio::time::sleep(Duration::from_millis(60)).await;
                    chat_ok("ok")
                }
                _ => (404, "application/json", b"{}".to_vec()),
            }
        })
    }))
    .await;

    let engine = Arc::new(
        Engine::builder()
            .endpoint(EndpointConfig {
                id: "llamacpp".into(),
                name: "Llama".into(),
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
            .slot_wait_timeout(Duration::from_secs(5))
            .build(),
    );

    // Prime discovery before burst so all requests observe the discovered limit.
    let ep = EndpointConfig {
        id: "llamacpp".into(),
        name: "Llama".into(),
        api: Api::OpenAiChat,
        base_url: server.base_url(),
        key_service: None,
        free: true,
        locality_override: Some(LocalityPolicy::LocalMachineOnly),
        static_models: Vec::new(),
        dynamic_models: true,
        connect_timeout_ms: 1000,
        max_concurrency: None,
    };
    engine.discover_endpoint(&ep).await.expect("discover");

    let snaps = engine.concurrency_report();
    let snap = snaps
        .iter()
        .find(|s| s.endpoint_id == "llamacpp")
        .expect("snap");
    assert_eq!(snap.discovered_limit, Some(2));
    assert_eq!(snap.effective_limit, Some(2));

    let mut handles = Vec::new();
    for _ in 0..6 {
        let e = engine.clone();
        handles.push(tokio::spawn(async move {
            e.infer(&InferenceRequest::new("hello")).await
        }));
    }
    for h in handles {
        h.await.expect("join").expect("ok");
    }
    assert!(server.max_active() <= 2);
}

#[tokio::test]
async fn discovers_vllm_server_info_and_metrics_max_num_seqs() {
    let info_server = AsyncMockServer::start(Arc::new(|path| {
        Box::pin(async move {
            match path.as_str() {
                "/v1/models" => (
                    200,
                    "application/json",
                    json!({ "data": [{ "id": "vllm-a" }] })
                        .to_string()
                        .into_bytes(),
                ),
                "/server_info" => (
                    200,
                    "application/json",
                    json!({ "model_config": { "max_num_seqs": 8 } })
                        .to_string()
                        .into_bytes(),
                ),
                _ => (404, "application/json", b"{}".to_vec()),
            }
        })
    }))
    .await;

    let metrics_server = AsyncMockServer::start(Arc::new(|path| {
        Box::pin(async move {
            match path.as_str() {
                "/v1/models" => (
                    200,
                    "application/json",
                    json!({ "data": [{ "id": "vllm-b" }] }).to_string().into_bytes(),
                ),
                "/metrics" => (
                    200,
                    "text/plain",
                    b"# HELP vllm:engine_max_num_seqs Max concurrent seqs\nvllm:engine_max_num_seqs{model=\"vllm-b\"} 4\n".to_vec(),
                ),
                _ => (404, "application/json", b"{}".to_vec()),
            }
        })
    }))
    .await;

    let missing_caps = AsyncMockServer::start(Arc::new(|path| {
        Box::pin(async move {
            match path.as_str() {
                "/v1/models" => (
                    200,
                    "application/json",
                    json!({ "data": [{ "id": "plain-m" }] })
                        .to_string()
                        .into_bytes(),
                ),
                _ => (404, "application/json", b"{}".to_vec()),
            }
        })
    }))
    .await;

    let engine = Engine::builder().build();
    let ep_info = EndpointConfig {
        id: "vllm-info".into(),
        name: "vLLM Info".into(),
        api: Api::OpenAiChat,
        base_url: info_server.base_url(),
        key_service: None,
        free: true,
        locality_override: Some(LocalityPolicy::LocalMachineOnly),
        static_models: Vec::new(),
        dynamic_models: true,
        connect_timeout_ms: 1000,
        max_concurrency: None,
    };
    let ep_metrics = EndpointConfig {
        id: "vllm-metrics".into(),
        name: "vLLM Metrics".into(),
        api: Api::OpenAiChat,
        base_url: metrics_server.base_url(),
        key_service: None,
        free: true,
        locality_override: Some(LocalityPolicy::LocalMachineOnly),
        static_models: Vec::new(),
        dynamic_models: true,
        connect_timeout_ms: 1000,
        max_concurrency: None,
    };
    let ep_plain = EndpointConfig {
        id: "plain".into(),
        name: "Plain".into(),
        api: Api::OpenAiChat,
        base_url: missing_caps.base_url(),
        key_service: None,
        free: true,
        locality_override: Some(LocalityPolicy::LocalMachineOnly),
        static_models: Vec::new(),
        dynamic_models: true,
        connect_timeout_ms: 1000,
        max_concurrency: None,
    };

    engine.discover_endpoint(&ep_info).await.expect("info");
    engine
        .discover_endpoint(&ep_metrics)
        .await
        .expect("metrics");
    engine.discover_endpoint(&ep_plain).await.expect("plain");

    assert_eq!(engine.concurrency().effective_limit("vllm-info"), Some(8));
    assert_eq!(
        engine.concurrency().effective_limit("vllm-metrics"),
        Some(4)
    );
    assert_eq!(engine.concurrency().effective_limit("plain"), None);
    assert!(!engine.health().is_endpoint_open("plain"));
}

#[tokio::test]
async fn stop_handle_cancels_caller_waiting_for_slot() {
    let server = AsyncMockServer::start(Arc::new(|_path| {
        Box::pin(async {
            tokio::time::sleep(Duration::from_secs(2)).await;
            chat_ok("slow")
        })
    }))
    .await;

    let engine = Arc::new(
        Engine::builder()
            .endpoint(EndpointConfig {
                id: "solo".into(),
                name: "Solo".into(),
                api: Api::OpenAiChat,
                base_url: server.base_url(),
                key_service: None,
                free: true,
                locality_override: Some(LocalityPolicy::LocalMachineOnly),
                static_models: vec![ModelInfo::unknown("m")],
                dynamic_models: false,
                connect_timeout_ms: 1000,
                max_concurrency: Some(1),
            })
            .slot_wait_timeout(Duration::from_secs(10))
            .build(),
    );

    let e1 = engine.clone();
    let holder_stop = StopHandle::new();
    let holder_stop_clone = holder_stop.clone();
    let holder = tokio::spawn(async move {
        let mut req = InferenceRequest::new("hold");
        req.stop = holder_stop_clone;
        let _ = e1.infer(&req).await;
    });

    while engine.concurrency().in_flight("solo") == 0 {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let stop = StopHandle::new();
    let stop_clone = stop.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(80)).await;
        stop_clone.stop();
    });

    let mut req = InferenceRequest::new("wait");
    req.stop = stop;
    let t0 = Instant::now();
    let err = engine.infer(&req).await.expect_err("must cancel");
    assert!(matches!(err, Error::Cancelled), "got {err:?}");
    assert!(t0.elapsed() < Duration::from_millis(600));

    holder_stop.stop();
    let _ = holder.await;
}

#[tokio::test]
async fn adaptive_backoff_reduces_concurrency_on_429() {
    let server = AsyncMockServer::start(Arc::new(|_path| {
        Box::pin(async {
            (
                429,
                "application/json",
                json!({ "error": { "message": "too many requests" } })
                    .to_string()
                    .into_bytes(),
            )
        })
    }))
    .await;

    let engine = Engine::builder()
        .endpoint(EndpointConfig {
            id: "busy".into(),
            name: "Busy".into(),
            api: Api::OpenAiChat,
            base_url: server.base_url(),
            key_service: None,
            free: true,
            locality_override: Some(LocalityPolicy::LocalMachineOnly),
            static_models: vec![ModelInfo::unknown("m")],
            dynamic_models: false,
            connect_timeout_ms: 1000,
            max_concurrency: Some(8),
        })
        .build();

    let err = engine
        .infer(&InferenceRequest::new("ping"))
        .await
        .expect_err("429");
    assert!(matches!(err, Error::RateLimited { .. }));

    let report = engine.health_report();
    let snap = report
        .concurrency
        .iter()
        .find(|s| s.endpoint_id == "busy")
        .expect("snap");
    assert_eq!(snap.configured_limit, Some(8));
    assert_eq!(snap.adaptive_limit, Some(4));
    assert_eq!(snap.effective_limit, Some(4));
}

struct SerialCustomBackend {
    active: AtomicUsize,
    max_active: AtomicUsize,
    seen: Mutex<usize>,
}

impl CustomBackend for SerialCustomBackend {
    fn id(&self) -> &str {
        "serial-custom"
    }

    fn is_free(&self) -> bool {
        true
    }

    fn is_local(&self) -> bool {
        true
    }

    fn models(&self) -> Vec<ModelInfo> {
        vec![ModelInfo::unknown("serial-m")]
    }

    fn max_concurrency(&self) -> Option<usize> {
        Some(1)
    }

    fn infer<'a>(
        &'a self,
        model: &'a str,
        _req: &'a InferenceRequest,
    ) -> BoxFuture<'a, Result<InferenceResponse, Error>> {
        let model = model.to_string();
        Box::pin(async move {
            let cur = self.active.fetch_add(1, Ordering::SeqCst) + 1;
            let mut prev = self.max_active.load(Ordering::SeqCst);
            while cur > prev {
                match self.max_active.compare_exchange_weak(
                    prev,
                    cur,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                ) {
                    Ok(_) => break,
                    Err(p) => prev = p,
                }
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
            *self.seen.lock().expect("lock") += 1;
            self.active.fetch_sub(1, Ordering::SeqCst);
            Ok(InferenceResponse {
                text: "serial ok".into(),
                json: None,
                usage: Usage::default(),
                cost_microdollars: Some(0),
                endpoint_id: "serial-custom".into(),
                model_id: model,
                answered_by: None,
                was_free: true,
                stop_reason: "stop".into(),
                decision_reason: "test".into(),
            })
        })
    }
}

#[tokio::test]
async fn custom_backend_max_concurrency_is_enforced() {
    let backend = Arc::new(SerialCustomBackend {
        active: AtomicUsize::new(0),
        max_active: AtomicUsize::new(0),
        seen: Mutex::new(0),
    });

    let engine = Arc::new(
        Engine::builder()
            .custom_backend(backend.clone())
            .slot_wait_timeout(Duration::from_secs(5))
            .build(),
    );

    let mut handles = Vec::new();
    for _ in 0..4 {
        let e = engine.clone();
        handles.push(tokio::spawn(async move {
            e.infer(&InferenceRequest::new("hi")).await
        }));
    }
    for h in handles {
        h.await.expect("join").expect("ok");
    }

    assert_eq!(backend.max_active.load(Ordering::SeqCst), 1);
    assert_eq!(*backend.seen.lock().expect("lock"), 4);
}

#[tokio::test]
async fn free_preferred_falls_back_to_consent_when_free_fails_at_runtime() {
    let failing_free = AsyncMockServer::start(Arc::new(|_path| {
        Box::pin(async {
            (
                500,
                "application/json",
                json!({ "error": { "message": "internal error" } })
                    .to_string()
                    .into_bytes(),
            )
        })
    }))
    .await;

    let paid =
        AsyncMockServer::start(Arc::new(|_path| Box::pin(async { chat_ok("paid ok") }))).await;

    let secrets = Arc::new(MemorySecretStore::new());
    secrets.insert("paid_key", "sk-test");
    let mut paid_model = ModelInfo::unknown("paid-m");
    paid_model.input_per_mtok = Some(1.0);
    paid_model.output_per_mtok = Some(2.0);

    let engine = Engine::builder()
        .secrets(secrets)
        .endpoint(EndpointConfig {
            id: "free-fail".into(),
            name: "Free Fail".into(),
            api: Api::OpenAiChat,
            base_url: failing_free.base_url(),
            key_service: None,
            free: true,
            locality_override: Some(LocalityPolicy::LocalMachineOnly),
            static_models: vec![ModelInfo::unknown("free-m")],
            dynamic_models: false,
            connect_timeout_ms: 1000,
            max_concurrency: Some(2),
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
            max_concurrency: Some(2),
        })
        .build();

    let mut req = InferenceRequest::new("hello");
    req.policy.spend = SpendPolicy::FreePreferredWithConsent;
    let err = engine.infer(&req).await.expect_err("must ask consent");
    assert!(matches!(err, Error::ConsentRequired(_)), "got {err:?}");
    assert_eq!(paid.hits(), 0);
}
