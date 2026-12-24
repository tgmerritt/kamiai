//! `InferenceResponse::answered_by` reports the model named by the service while keeping `model_id`.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::Arc;

use kamiai::client::{BoxFuture, CustomBackend};
use kamiai::{
    Api, Budget, EndpointConfig, Engine, Error, InferenceRequest, InferenceResponse, ModelInfo,
    SpendPolicy, Target, Usage,
};
use serde_json::{json, Value};

fn serve_body(body: String) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let base_url = format!("http://{}/v1", listener.local_addr().expect("addr"));
    std::thread::spawn(move || {
        for conn in listener.incoming() {
            let Ok(stream) = conn else { break };
            let mut reader = BufReader::new(stream);
            let mut head = String::new();
            while !head.ends_with("\r\n\r\n") && reader.read_line(&mut head).unwrap_or(0) > 0 {}
            let len = head
                .to_lowercase()
                .lines()
                .find_map(|l| l.strip_prefix("content-length:")?.trim().parse().ok())
                .unwrap_or(0);
            let mut req_body = vec![0; len];
            let _ = reader.read_exact(&mut req_body);
            let out = reader.get_mut();
            let _ = write!(
                out,
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = out.flush();
        }
    });
    base_url
}

fn events(items: &[Value]) -> String {
    items.iter().map(|v| format!("data: {v}\n\n")).collect()
}

fn engine(api: Api, base_url: String) -> Engine {
    Engine::builder()
        .endpoint(EndpointConfig {
            id: "ep".into(),
            name: "EP".into(),
            api,
            base_url,
            key_service: None,
            free: true,
            locality_override: None,
            static_models: vec![ModelInfo::unknown("requested-alias")],
            dynamic_models: false,
            connect_timeout_ms: 1000,
            max_concurrency: None,
        })
        .build()
}

fn request() -> InferenceRequest {
    let mut r = InferenceRequest::new("hello");
    r.target = Target::Pinned {
        endpoint: "ep".into(),
        model: "requested-alias".into(),
    };
    r
}

#[tokio::test]
async fn non_stream_answered_by_for_all_three_apis() {
    let cases = [
        (
            Api::OpenAiChat,
            json!({
                "model": "resolved-chat-2026-01-01",
                "choices": [{ "message": { "content": "hi" }, "finish_reason": "stop" }]
            }),
            Some("resolved-chat-2026-01-01"),
        ),
        (
            Api::OpenAiChat,
            json!({
                "choices": [{ "message": { "content": "hi" }, "finish_reason": "stop" }]
            }),
            None,
        ),
        (
            Api::OpenAiResponses,
            json!({
                "model": "resolved-resp-2026-01-01",
                "status": "completed",
                "output_text": "hi"
            }),
            Some("resolved-resp-2026-01-01"),
        ),
        (
            Api::OpenAiResponses,
            json!({
                "status": "completed",
                "output_text": "hi"
            }),
            None,
        ),
        (
            Api::Anthropic,
            json!({
                "model": "resolved-anth-2026-01-01",
                "stop_reason": "end_turn",
                "content": [{ "type": "text", "text": "hi" }]
            }),
            Some("resolved-anth-2026-01-01"),
        ),
        (
            Api::Anthropic,
            json!({
                "stop_reason": "end_turn",
                "content": [{ "type": "text", "text": "hi" }]
            }),
            None,
        ),
    ];

    for (api, payload, expected) in cases {
        let base_url = serve_body(payload.to_string());
        let resp = engine(api, base_url)
            .infer(&request())
            .await
            .expect("infer");
        assert_eq!(resp.model_id, "requested-alias");
        assert_eq!(resp.answered_by.as_deref(), expected, "api={api:?}");
    }
}

#[tokio::test]
async fn stream_answered_by_for_all_three_apis() {
    // OpenAI Chat: keeps the first chunk that reports a model.
    let chat_with = events(&[
        json!({ "choices": [{ "delta": { "content": "a" } }] }),
        json!({ "model": "resolved-chat-1", "choices": [{ "delta": { "content": "b" } }] }),
        json!({ "model": "other-chat", "choices": [{ "delta": { "content": "c" }, "finish_reason": "stop" }] }),
    ]);
    let resp = engine(Api::OpenAiChat, serve_body(chat_with))
        .infer_stream(&request(), &mut |_| {})
        .await
        .expect("chat stream");
    assert_eq!(resp.model_id, "requested-alias");
    assert_eq!(resp.answered_by.as_deref(), Some("resolved-chat-1"));

    let chat_none =
        events(&[json!({ "choices": [{ "delta": { "content": "a" }, "finish_reason": "stop" }] })]);
    let resp = engine(Api::OpenAiChat, serve_body(chat_none))
        .infer_stream(&request(), &mut |_| {})
        .await
        .expect("chat stream none");
    assert_eq!(resp.model_id, "requested-alias");
    assert_eq!(resp.answered_by, None);

    // OpenAI Responses: reads response.model from response.created, or response.completed.
    let resp_created = events(&[
        json!({ "type": "response.created", "response": { "model": "resolved-resp-created" } }),
        json!({ "type": "response.output_text.delta", "delta": "hi" }),
        json!({ "type": "response.completed", "response": { "status": "completed" } }),
    ]);
    let resp = engine(Api::OpenAiResponses, serve_body(resp_created))
        .infer_stream(&request(), &mut |_| {})
        .await
        .expect("responses created stream");
    assert_eq!(resp.model_id, "requested-alias");
    assert_eq!(resp.answered_by.as_deref(), Some("resolved-resp-created"));

    let resp_completed = events(&[
        json!({ "type": "response.output_text.delta", "delta": "hi" }),
        json!({ "type": "response.completed", "response": { "status": "completed", "model": "resolved-resp-completed" } }),
    ]);
    let resp = engine(Api::OpenAiResponses, serve_body(resp_completed))
        .infer_stream(&request(), &mut |_| {})
        .await
        .expect("responses completed stream");
    assert_eq!(resp.model_id, "requested-alias");
    assert_eq!(resp.answered_by.as_deref(), Some("resolved-resp-completed"));

    let resp_none = events(&[
        json!({ "type": "response.output_text.delta", "delta": "hi" }),
        json!({ "type": "response.completed", "response": { "status": "completed" } }),
    ]);
    let resp = engine(Api::OpenAiResponses, serve_body(resp_none))
        .infer_stream(&request(), &mut |_| {})
        .await
        .expect("responses none stream");
    assert_eq!(resp.model_id, "requested-alias");
    assert_eq!(resp.answered_by, None);

    // Anthropic: reads message.model from message_start.
    let anth_with = events(&[
        json!({ "type": "message_start", "message": { "model": "resolved-anth-1" } }),
        json!({ "type": "content_block_delta", "delta": { "text": "hi" } }),
        json!({ "type": "message_delta", "delta": { "stop_reason": "end_turn" } }),
        json!({ "type": "message_stop" }),
    ]);
    let resp = engine(Api::Anthropic, serve_body(anth_with))
        .infer_stream(&request(), &mut |_| {})
        .await
        .expect("anthropic stream");
    assert_eq!(resp.model_id, "requested-alias");
    assert_eq!(resp.answered_by.as_deref(), Some("resolved-anth-1"));

    let anth_none = events(&[
        json!({ "type": "content_block_delta", "delta": { "text": "hi" } }),
        json!({ "type": "message_delta", "delta": { "stop_reason": "end_turn" } }),
        json!({ "type": "message_stop" }),
    ]);
    let resp = engine(Api::Anthropic, serve_body(anth_none))
        .infer_stream(&request(), &mut |_| {})
        .await
        .expect("anthropic none stream");
    assert_eq!(resp.model_id, "requested-alias");
    assert_eq!(resp.answered_by, None);
}

#[tokio::test]
async fn pricing_and_model_id_remain_based_on_requested_model() {
    let mut model = ModelInfo::unknown("requested-alias");
    model.input_per_mtok = Some(3.0);
    model.output_per_mtok = Some(15.0);

    let payload = json!({
        "model": "resolved-other",
        "choices": [{ "message": { "content": "hi" }, "finish_reason": "stop" }],
        "usage": { "prompt_tokens": 100, "completion_tokens": 50 }
    })
    .to_string();
    let engine = Engine::builder()
        .endpoint(EndpointConfig {
            id: "paid".into(),
            name: "Paid".into(),
            api: Api::OpenAiChat,
            base_url: serve_body(payload),
            key_service: None,
            free: false,
            locality_override: None,
            static_models: vec![model],
            dynamic_models: false,
            connect_timeout_ms: 1000,
            max_concurrency: None,
        })
        .budget(Budget::new(1_000_000))
        .build();

    let mut req = InferenceRequest::new("hello");
    req.policy.spend = SpendPolicy::Budgeted {
        limit_microdollars: 1_000_000,
    };
    let resp = engine.infer(&req).await.expect("paid infer");
    assert_eq!(resp.model_id, "requested-alias");
    assert_eq!(resp.answered_by.as_deref(), Some("resolved-other"));
    assert!(resp.cost_microdollars.is_some());
    assert!(engine.budget().expect("budget").spent_microdollars > 0);
}

struct EchoAnsweredByBackend {
    id: &'static str,
    answered_by: Option<&'static str>,
}

impl CustomBackend for EchoAnsweredByBackend {
    fn id(&self) -> &str {
        self.id
    }
    fn is_free(&self) -> bool {
        true
    }
    fn is_local(&self) -> bool {
        true
    }
    fn models(&self) -> Vec<ModelInfo> {
        vec![ModelInfo::unknown("custom-m")]
    }
    fn infer<'a>(
        &'a self,
        model: &'a str,
        _req: &'a InferenceRequest,
    ) -> BoxFuture<'a, Result<InferenceResponse, Error>> {
        let id = self.id.to_string();
        let model_id = model.to_string();
        let answered_by = self.answered_by.map(str::to_string);
        Box::pin(async move {
            Ok(InferenceResponse {
                text: "ok".into(),
                json: None,
                usage: Usage::default(),
                cost_microdollars: Some(0),
                endpoint_id: id,
                model_id,
                answered_by,
                was_free: true,
                stop_reason: "stop".into(),
                decision_reason: "test".into(),
            })
        })
    }
}

#[tokio::test]
async fn custom_backend_answered_by_defaults_to_none_or_preserves_value() {
    let engine = Engine::builder()
        .custom_backend(Arc::new(EchoAnsweredByBackend {
            id: "c-none",
            answered_by: None,
        }))
        .custom_backend(Arc::new(EchoAnsweredByBackend {
            id: "c-set",
            answered_by: Some("custom-v2"),
        }))
        .build();

    let mut r1 = InferenceRequest::new("hi");
    r1.target = Target::Pinned {
        endpoint: "c-none".into(),
        model: "custom-m".into(),
    };
    assert_eq!(engine.infer(&r1).await.expect("c-none").answered_by, None);

    let mut r2 = InferenceRequest::new("hi");
    r2.target = Target::Pinned {
        endpoint: "c-set".into(),
        model: "custom-m".into(),
    };
    assert_eq!(
        engine
            .infer(&r2)
            .await
            .expect("c-set")
            .answered_by
            .as_deref(),
        Some("custom-v2")
    );
}
