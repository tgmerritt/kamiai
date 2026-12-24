//! A key that a service refuses is told apart from a request it did not understand.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use kamiai::{Api, EndpointConfig, Engine, Error, InferenceRequest, ModelInfo};
use serde_json::json;

/// Refuses every request with these words, as Google does, and counts the requests.
fn refuses(words: &str) -> (String, Arc<AtomicUsize>) {
    answers(
        json!([{ "error": { "code": 400, "message": words, "status": "INVALID_ARGUMENT" } }])
            .to_string(),
    )
}

/// Answers every request with a 400 and this body.
fn answers(body: String) -> (String, Arc<AtomicUsize>) {
    let door = TcpListener::bind("127.0.0.1:0").expect("bind");
    let base = format!("http://{}/v1beta/openai", door.local_addr().expect("addr"));
    let count = Arc::new(AtomicUsize::new(0));
    let asked = count.clone();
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
            c.read_exact(&mut vec![0; long]).expect("body");
            asked.fetch_add(1, Ordering::SeqCst);
            let _ = write!(
                c.get_mut(),
                "HTTP/1.1 400 Bad Request\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    (base, count)
}

fn endpoint(api: Api, base_url: String) -> EndpointConfig {
    EndpointConfig {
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
    }
}

#[tokio::test]
async fn google_refuses_a_key_with_a_400() {
    // The words of the service on 2026-12-24, for a wrong key and for none.
    for words in [
        "Please pass a valid API key",
        "Missing or invalid Authorization header.",
    ] {
        let (base, count) = refuses(words);
        let e = Engine::builder()
            .endpoint(endpoint(Api::Google, base))
            .build();
        let mut r = InferenceRequest::new("hi");
        r.json_schema = Some(json!({ "type": "object" }));
        let end = e.infer_stream(&r, &mut |_| {}).await;
        assert!(
            matches!(&end, Err(Error::Unauthorized { message, .. }) if message.contains(words)),
            "{end:?}"
        );
        // Asking more simply does not help against a wrong key.
        assert_eq!(count.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn the_reason_counts_whatever_the_message_says() {
    let body = json!({ "error": { "code": 400, "message": "New words", "details": [{ "reason": "API_KEY_INVALID" }] } });
    let (base, _) = answers(body.to_string());
    let e = Engine::builder()
        .endpoint(endpoint(Api::Google, base))
        .build();
    let end = e.infer(&InferenceRequest::new("hi")).await;
    assert!(matches!(end, Err(Error::Unauthorized { .. })), "{end:?}");
}

#[tokio::test]
async fn the_list_of_models_tells_a_refused_key_too() {
    let (base, _) = refuses("Please pass a valid API key");
    let place = EndpointConfig {
        dynamic_models: true,
        ..endpoint(Api::Google, base)
    };
    let end = Engine::builder().build().discover_endpoint(&place).await;
    assert!(matches!(end, Err(Error::Unauthorized { .. })), "{end:?}");
}

#[tokio::test]
async fn any_other_400_is_not_about_the_key() {
    for (api, words) in [
        (Api::Google, "Unknown field"),
        // Words of the request that the service repeats.
        (
            Api::Google,
            "Unknown name \"api key\": Please pass a valid API key",
        ),
        (Api::OpenAiChat, "Please pass a valid API key"),
    ] {
        let (base, _) = refuses(words);
        let e = Engine::builder()
            .endpoint(endpoint(api, base.clone()))
            .build();
        let end = e.infer(&InferenceRequest::new("hi")).await;
        assert!(
            matches!(end, Err(Error::Provider { status: 400, .. })),
            "{end:?}"
        );
        let place = EndpointConfig {
            dynamic_models: true,
            ..endpoint(api, base)
        };
        let end = Engine::builder().build().discover_endpoint(&place).await;
        assert!(
            matches!(end, Err(Error::Provider { status: 400, .. })),
            "{end:?}"
        );
    }
}
