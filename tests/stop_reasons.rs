//! Why an answer ended early is reported, and the token limit can be left out.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use kamiai::{
    Api, Budget, EndpointConfig, Engine, Error, InferenceRequest, ModelInfo, SpendPolicy, Target,
};
use serde_json::{json, Value};

type Seen = Arc<Mutex<Vec<Value>>>;

/// Gives every request the same answer, in pieces of `piece` bytes.
fn serve(answer: String, piece: usize) -> (String, Seen) {
    let door = TcpListener::bind("127.0.0.1:0").expect("bind");
    let base = format!("http://{}/v1", door.local_addr().expect("addr"));
    let seen = Seen::default();
    let kept = seen.clone();
    std::thread::spawn(move || {
        for c in door.incoming() {
            let mut c = BufReader::new(c.expect("connection"));
            let mut head = String::new();
            while !head.ends_with("\r\n\r\n") && c.read_line(&mut head).unwrap_or(0) > 0 {}
            let long = head
                .to_lowercase()
                .lines()
                .find_map(|l| l.strip_prefix("content-length:")?.trim().parse().ok())
                .unwrap_or(0);
            let mut body = vec![0; long];
            c.read_exact(&mut body).expect("body");
            kept.lock()
                .expect("lock")
                .push(serde_json::from_slice(&body).expect("JSON"));
            let to = c.get_mut();
            let _ = to.set_nodelay(true);
            let _ = write!(
                to,
                "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                answer.len()
            );
            for p in answer.as_bytes().chunks(piece) {
                let _ = to.write_all(p);
                let _ = to.flush();
                if piece < 64 {
                    std::thread::sleep(Duration::from_millis(2));
                }
            }
        }
    });
    (base, seen)
}

fn events(all: &[Value]) -> String {
    all.iter().map(|v| format!("data: {v}\n\n")).collect()
}

fn engine(api: Api, base_url: String) -> Engine {
    Engine::builder()
        .endpoint(EndpointConfig {
            id: "e".into(),
            name: "E".into(),
            api,
            base_url,
            key_service: None,
            free: true,
            locality_override: None,
            static_models: vec![ModelInfo::unknown("m")],
            dynamic_models: false,
            connect_timeout_ms: 1000,
            max_concurrency: None,
        })
        .build()
}

fn request(max_tokens: u32) -> InferenceRequest {
    let mut r = InferenceRequest::new("hi");
    r.max_tokens = max_tokens;
    r.json_schema = Some(json!({ "type": "object" }));
    r.policy.spend = SpendPolicy::Unrestricted;
    r.target = Target::Pinned {
        endpoint: "e".into(),
        model: "m".into(),
    };
    r
}

/// The reason and message of an answer that was streamed and stopped early.
async fn stopped(api: Api, all: &[Value]) -> (String, String) {
    let (base, _) = serve(events(all), usize::MAX);
    match engine(api, base)
        .infer_stream(&request(100), &mut |_| {})
        .await
    {
        Err(Error::Stopped {
            reason, message, ..
        }) => (reason, message),
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn an_early_stop_is_told_by_its_reason() {
    for reason in ["refusal", "max_tokens"] {
        let end = [
            json!({ "type": "message_delta", "delta": { "stop_reason": reason } }),
            json!({ "type": "message_stop" }),
        ];
        assert_eq!(stopped(Api::Anthropic, &end).await.0, reason);
    }
    let cut =
        [json!({ "choices": [{ "delta": { "content": "{\"a\":" }, "finish_reason": "length" }] })];
    assert_eq!(stopped(Api::OpenAiChat, &cut).await.0, "length");
    let cut = [
        json!({ "type": "response.incomplete", "response": { "status": "incomplete", "incomplete_details": { "reason": "max_output_tokens" } } }),
    ];
    assert_eq!(
        stopped(Api::OpenAiResponses, &cut).await.0,
        "max_output_tokens"
    );
    let no = [
        json!({ "type": "response.refusal.done" }),
        json!({ "type": "response.completed", "response": { "status": "completed" } }),
    ];
    assert_eq!(stopped(Api::OpenAiResponses, &no).await.0, "refusal");
}

#[tokio::test]
async fn an_error_inside_a_stream_is_not_lost() {
    let error = json!({ "code": "quota", "message": "used up" });
    for (api, event) in [
        (Api::OpenAiChat, json!({ "error": error })),
        (
            Api::OpenAiResponses,
            json!({ "type": "response.failed", "response": { "status": "failed", "error": error } }),
        ),
        (
            Api::OpenAiResponses,
            json!({ "type": "error", "code": "quota", "message": "used up" }),
        ),
        (Api::Anthropic, json!({ "type": "error", "error": error })),
    ] {
        let (reason, message) = stopped(api, &[event]).await;
        assert_eq!(reason, "failed");
        assert!(
            message.contains("quota") && message.contains("used up"),
            "{message}"
        );
    }
}

#[tokio::test]
async fn half_a_stream_is_not_an_answer() {
    let half = json!({ "type": "content_block_delta", "delta": { "text": "{\"a\":1}" } });
    assert_eq!(stopped(Api::Anthropic, &[half]).await.0, "unfinished");
    // A reason that was given counts, also when the last event is missing.
    let said = json!({ "type": "message_delta", "delta": { "stop_reason": "refusal" } });
    assert_eq!(stopped(Api::Anthropic, &[said]).await.0, "refusal");
    let half = json!({ "type": "response.output_text.delta", "delta": "{\"a\":1}" });
    assert_eq!(stopped(Api::OpenAiResponses, &[half]).await.0, "unfinished");
}

#[tokio::test]
async fn an_answer_that_broke_off_is_paid_for_and_not_asked_for_again() {
    let half = events(&[json!({ "type": "content_block_delta", "delta": { "text": "Half" } })]);
    let (first, seen) = serve(half.clone(), usize::MAX);
    let (second, unseen) = serve(half, usize::MAX);
    let paid = |id: &str, base_url| {
        let mut m = ModelInfo::unknown("m");
        (m.input_per_mtok, m.output_per_mtok) = (Some(3.0), Some(15.0));
        EndpointConfig {
            id: id.into(),
            name: id.into(),
            api: Api::Anthropic,
            base_url,
            key_service: None,
            free: false,
            locality_override: None,
            static_models: vec![m],
            dynamic_models: false,
            connect_timeout_ms: 1000,
            max_concurrency: None,
        }
    };
    let engine = Engine::builder()
        .endpoint(paid("a", first))
        .endpoint(paid("b", second))
        .budget(Budget::new(1_000_000))
        .build();
    let mut r = InferenceRequest::new("hi");
    r.policy.spend = SpendPolicy::Budgeted {
        limit_microdollars: 1_000_000,
    };
    let mut heard = String::new();
    let end = engine
        .infer_stream(&r, &mut |c| {
            if let kamiai::StreamChunk::Text(t) = c {
                heard += &t;
            }
        })
        .await;
    assert!(matches!(end, Err(Error::Stopped { .. })), "{end:?}");
    assert_eq!(heard, "Half");
    assert_eq!(
        (
            seen.lock().expect("lock").len(),
            unseen.lock().expect("lock").len()
        ),
        (1, 0)
    );
    assert!(engine.budget().expect("budget").spent_microdollars > 0);
}

#[tokio::test]
async fn an_early_stop_is_told_without_a_stream_too() {
    for (api, answer, reason) in [
        (
            Api::OpenAiResponses,
            json!({ "status": "incomplete", "incomplete_details": { "reason": "max_output_tokens" }, "output": [] }),
            "max_output_tokens",
        ),
        (
            Api::OpenAiResponses,
            json!({ "status": "completed", "output": [{ "content": [{ "type": "refusal", "refusal": "no" }] }] }),
            "refusal",
        ),
        (
            Api::OpenAiResponses,
            json!({ "status": "failed", "error": { "code": "quota" }, "output": [] }),
            "failed",
        ),
        (
            Api::Anthropic,
            json!({ "stop_reason": "refusal", "content": [] }),
            "refusal",
        ),
    ] {
        let (base, _) = serve(answer.to_string(), usize::MAX);
        match engine(api, base).infer(&request(100)).await {
            Err(Error::Stopped {
                reason: r, message, ..
            }) => {
                assert_eq!(r, reason);
                assert_eq!(message.contains("quota"), reason == "failed", "{message}");
            }
            other => panic!("{other:?}"),
        }
    }
}

#[tokio::test]
async fn the_limit_is_left_out_when_it_is_zero() {
    for (api, field) in [
        (Api::OpenAiChat, "max_tokens"),
        (Api::OpenAiResponses, "max_output_tokens"),
        (Api::Anthropic, "max_tokens"),
    ] {
        let (base, seen) = serve("{}".into(), usize::MAX);
        let e = engine(api, base);
        let _ = e.infer(&request(0)).await;
        let _ = e.infer(&request(77)).await;
        let seen = seen.lock().expect("lock");
        let none = if api == Api::Anthropic {
            json!(kamiai::DEFAULT_MAX_TOKENS)
        } else {
            Value::Null
        };
        assert_eq!((&seen[0][field], &seen[1][field]), (&none, &json!(77)));
    }
}

#[tokio::test]
async fn a_character_split_between_chunks_stays_whole() {
    let all = [
        json!({ "choices": [{ "delta": { "content": "{\"a\":\"結理愛 é\"}" }, "finish_reason": "stop" }] }),
    ];
    let (base, _) = serve(events(&all), 1);
    let r = engine(Api::OpenAiChat, base)
        .infer_stream(&request(100), &mut |_| {})
        .await
        .expect("answer");
    assert_eq!(r.json.expect("json")["a"], "結理愛 é");
}

fn serve_sequence(answers: Vec<String>) -> String {
    let door = TcpListener::bind("127.0.0.1:0").expect("bind");
    let base = format!("http://{}/v1", door.local_addr().expect("addr"));
    let count = Arc::new(AtomicUsize::new(0));
    std::thread::spawn(move || {
        for c in door.incoming() {
            let mut c = BufReader::new(c.expect("connection"));
            let mut head = String::new();
            while !head.ends_with("\r\n\r\n") && c.read_line(&mut head).unwrap_or(0) > 0 {}
            let long = head
                .to_lowercase()
                .lines()
                .find_map(|l| l.strip_prefix("content-length:")?.trim().parse().ok())
                .unwrap_or(0);
            let mut body = vec![0; long];
            c.read_exact(&mut body).expect("body");
            let idx = count.fetch_add(1, Ordering::SeqCst);
            let answer = answers.get(idx).or_else(|| answers.last()).expect("answer");
            let to = c.get_mut();
            let _ = to.set_nodelay(true);
            let _ = write!(
                to,
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                answer.len()
            );
            let _ = to.write_all(answer.as_bytes());
            let _ = to.flush();
        }
    });
    base
}

#[tokio::test]
async fn concurrency_permit_is_released_when_an_answer_stops_early() {
    // 1. Streaming answer ends in Error::Stopped; permit is released at once for the next call.
    let stream_stopped = events(&[json!({
        "choices": [{ "delta": { "content": "{\"a\":" }, "finish_reason": "length" }]
    })]);
    let stream_ok = events(&[json!({
        "choices": [{ "delta": { "content": "{\"ok\":true}" }, "finish_reason": "stop" }]
    })]);
    let base = serve_sequence(vec![stream_stopped, stream_ok]);
    let engine = Engine::builder()
        .endpoint(EndpointConfig {
            id: "e".into(),
            name: "E".into(),
            api: Api::OpenAiChat,
            base_url: base,
            key_service: None,
            free: true,
            locality_override: None,
            static_models: vec![ModelInfo::unknown("m")],
            dynamic_models: false,
            connect_timeout_ms: 1000,
            max_concurrency: Some(1),
        })
        .slot_wait_timeout(Duration::from_millis(500))
        .build();

    let first = engine.infer_stream(&request(100), &mut |_| {}).await;
    assert!(matches!(first, Err(Error::Stopped { .. })), "{first:?}");
    assert_eq!(engine.concurrency().in_flight("e"), 0);

    let start = Instant::now();
    let second = engine
        .infer_stream(&request(100), &mut |_| {})
        .await
        .expect("second request gets slot immediately");
    assert_eq!(second.json.expect("json")["ok"], true);
    assert!(start.elapsed() < Duration::from_millis(400));

    // 2. Non-stream answer ends in Error::Stopped; a concurrent waiter receives the slot right away.
    let non_stream_stopped = json!({
        "choices": [{ "message": { "content": "{\"a\":" }, "finish_reason": "length" }]
    })
    .to_string();
    let non_stream_ok = json!({
        "choices": [{ "message": { "content": "{\"ok\":true}" }, "finish_reason": "stop" }]
    })
    .to_string();
    let base = serve_sequence(vec![non_stream_stopped, non_stream_ok]);
    let engine = Arc::new(
        Engine::builder()
            .endpoint(EndpointConfig {
                id: "e".into(),
                name: "E".into(),
                api: Api::OpenAiChat,
                base_url: base,
                key_service: None,
                free: true,
                locality_override: None,
                static_models: vec![ModelInfo::unknown("m")],
                dynamic_models: false,
                connect_timeout_ms: 1000,
                max_concurrency: Some(1),
            })
            .slot_wait_timeout(Duration::from_millis(500))
            .build(),
    );

    let e1 = engine.clone();
    let e2 = engine.clone();
    let start = Instant::now();
    let (r1, r2) = tokio::join!(async move { e1.infer(&request(100)).await }, async move {
        e2.infer(&request(100)).await
    });
    let results = [r1, r2];
    assert!(
        results
            .iter()
            .any(|r| matches!(r, Err(Error::Stopped { .. }))),
        "{results:?}"
    );
    assert!(
        results
            .iter()
            .any(|r| matches!(r, Ok(resp) if resp.json.as_ref().is_some_and(|v| v["ok"] == true))),
        "{results:?}"
    );
    assert_eq!(engine.concurrency().in_flight("e"), 0);
    assert!(start.elapsed() < Duration::from_millis(400));
}

#[tokio::test]
async fn a_non_stream_answer_that_stopped_is_paid_for_and_not_asked_for_again() {
    let refusal = json!({ "stop_reason": "refusal", "content": [] }).to_string();
    let (first, seen) = serve(refusal.clone(), usize::MAX);
    let (second, unseen) = serve(refusal, usize::MAX);
    let paid = |id: &str, base_url| {
        let mut m = ModelInfo::unknown("m");
        (m.input_per_mtok, m.output_per_mtok) = (Some(3.0), Some(15.0));
        EndpointConfig {
            id: id.into(),
            name: id.into(),
            api: Api::Anthropic,
            base_url,
            key_service: None,
            free: false,
            locality_override: None,
            static_models: vec![m],
            dynamic_models: false,
            connect_timeout_ms: 1000,
            max_concurrency: None,
        }
    };
    let engine = Engine::builder()
        .endpoint(paid("a", first))
        .endpoint(paid("b", second))
        .budget(Budget::new(1_000_000))
        .build();
    let mut r = InferenceRequest::new("hi");
    r.json_schema = Some(json!({ "type": "object" }));
    r.policy.spend = SpendPolicy::Budgeted {
        limit_microdollars: 1_000_000,
    };
    let end = engine.infer(&r).await;
    assert!(
        matches!(end, Err(Error::Stopped { ref reason, .. }) if reason == "refusal"),
        "{end:?}"
    );
    assert_eq!(
        (
            seen.lock().expect("lock").len(),
            unseen.lock().expect("lock").len()
        ),
        (1, 0)
    );
    assert!(engine.budget().expect("budget").spent_microdollars > 0);
}
