#![cfg(feature = "apple-foundation-models")]

use std::sync::Arc;
use std::time::{Duration, Instant};

use kamiai::{
    Api, AppleAvailability, AppleFoundationModelsBackend, CustomBackend, EndpointConfig, Engine,
    Error, InferenceRequest, LocalityPolicy, ModelInfo, StopHandle, StreamChunk,
    APPLE_FM_ENDPOINT_ID,
};
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[test]
fn availability_and_models_are_consistent() {
    let backend = AppleFoundationModelsBackend::new();
    let avail = backend.availability();
    let models = backend.models();
    if avail.is_available() {
        assert_eq!(models.len(), 1);
        assert!(models[0].context.unwrap_or(0) >= 1024);
        assert_eq!(models[0].structured_output, Some(true));
        assert_eq!(models[0].vision, Some(false));
    } else {
        assert!(models.is_empty());
    }
}

#[test]
fn backend_reports_free_local_and_single_concurrency() {
    let backend = AppleFoundationModelsBackend::new();
    assert_eq!(backend.id(), APPLE_FM_ENDPOINT_ID);
    assert!(backend.is_free());
    assert!(backend.is_local());
    assert_eq!(backend.max_concurrency(), Some(1));
}

#[tokio::test]
async fn unavailable_states_report_no_models_and_engine_skips_without_tripping_breaker() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let _task = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let mut buf = [0u8; 2048];
            let _ = stream.read(&mut buf).await;
            let body = json!({
                "choices": [{ "message": { "content": "fallback ok" }, "finish_reason": "stop" }],
                "usage": { "prompt_tokens": 4, "completion_tokens": 4 }
            })
            .to_string();
            let resp = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(resp.as_bytes()).await;
            let _ = stream.flush().await;
        }
    });

    for state in [
        AppleAvailability::OsTooOld,
        AppleAvailability::DeviceNotEligible,
        AppleAvailability::AppleIntelligenceNotEnabled,
        AppleAvailability::ModelNotReady,
        AppleAvailability::UnsupportedPlatform,
        AppleAvailability::SdkUnavailable,
    ] {
        let apple = Arc::new(AppleFoundationModelsBackend::with_availability_override(
            state,
        ));
        assert!(apple.models().is_empty());

        let engine = Engine::builder()
            .custom_backend(apple)
            .endpoint(EndpointConfig {
                id: "local-fallback".into(),
                name: "Local Fallback".into(),
                api: Api::OpenAiChat,
                base_url: format!("http://{addr}/v1"),
                key_service: None,
                free: true,
                locality_override: Some(LocalityPolicy::LocalMachineOnly),
                static_models: vec![ModelInfo::unknown("fallback-m")],
                dynamic_models: false,
                connect_timeout_ms: 1000,
                max_concurrency: None,
            })
            .build();

        let mut req = InferenceRequest::new("hello");
        req.policy.locality = LocalityPolicy::LocalMachineOnly;
        let resp = engine.infer(&req).await.expect("fallback succeeds");
        assert_eq!(resp.endpoint_id, "local-fallback");
        assert!(!engine.health().is_endpoint_open(APPLE_FM_ENDPOINT_ID));
    }
}

#[tokio::test]
#[ignore = "requires macOS 26+ Apple Silicon with Apple Intelligence enabled"]
async fn live_smoke_basic_completion() {
    let backend = Arc::new(AppleFoundationModelsBackend::new());
    assert_eq!(backend.availability(), AppleAvailability::Available);
    let engine = Engine::builder().custom_backend(backend).build();
    let mut req = InferenceRequest::new("Reply with the single word: ok");
    req.policy.locality = LocalityPolicy::LocalMachineOnly;
    let resp = engine.infer(&req).await.expect("apple fm infer");
    assert_eq!(resp.endpoint_id, APPLE_FM_ENDPOINT_ID);
    assert!(resp.was_free);
    assert!(!resp.text.trim().is_empty());
}

#[tokio::test]
#[ignore = "requires macOS 26+ Apple Silicon with Apple Intelligence enabled"]
async fn live_smoke_structured_output() {
    let backend = Arc::new(AppleFoundationModelsBackend::new());
    assert_eq!(backend.availability(), AppleAvailability::Available);
    let engine = Engine::builder().custom_backend(backend).build();
    let mut req = InferenceRequest::new("Return status ok and count 3.");
    req.policy.locality = LocalityPolicy::LocalMachineOnly;
    req.json_schema = Some(json!({
        "type": "object",
        "properties": {
            "status": { "type": "string" },
            "count": { "type": "integer" }
        },
        "required": ["status", "count"]
    }));
    let resp = engine.infer(&req).await.expect("apple fm structured");
    let val = resp.json.expect("parsed json");
    assert!(val.get("status").is_some());
    assert!(val.get("count").is_some());
}

#[tokio::test]
#[ignore = "requires macOS 26+ Apple Silicon with Apple Intelligence enabled"]
async fn live_smoke_streaming() {
    let backend = Arc::new(AppleFoundationModelsBackend::new());
    assert_eq!(backend.availability(), AppleAvailability::Available);
    let engine = Engine::builder().custom_backend(backend).build();
    let mut req = InferenceRequest::new("Write one short sentence about autumn leaves.");
    req.policy.locality = LocalityPolicy::LocalMachineOnly;
    let mut chunks = Vec::new();
    let resp = engine
        .infer_stream(&req, &mut |chunk| {
            if let StreamChunk::Text(delta) = chunk {
                chunks.push(delta);
            }
        })
        .await
        .expect("apple fm stream");
    assert!(!resp.text.trim().is_empty());
    assert!(!chunks.is_empty());
}

#[tokio::test]
#[ignore = "requires macOS 26+ Apple Silicon with Apple Intelligence enabled"]
async fn live_smoke_cancellation() {
    let backend = Arc::new(AppleFoundationModelsBackend::new());
    assert_eq!(backend.availability(), AppleAvailability::Available);
    let engine = Engine::builder().custom_backend(backend).build();
    let stop = StopHandle::new();
    let stop_clone = stop.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(20)).await;
        stop_clone.stop();
    });
    let mut req = InferenceRequest::new(
        "Write a detailed multi-paragraph essay about the history of mechanical clocks.",
    );
    req.policy.locality = LocalityPolicy::LocalMachineOnly;
    req.stop = stop;
    let t0 = Instant::now();
    let err = engine.infer(&req).await.expect_err("must cancel");
    assert!(matches!(err, Error::Cancelled), "got {err:?}");
    assert!(t0.elapsed() < Duration::from_secs(5));
}
