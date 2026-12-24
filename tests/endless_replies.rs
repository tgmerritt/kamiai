//! A server that never stops talking does not fill the memory.

use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use kamiai::{Api, EndpointConfig, Engine, Error, InferenceRequest, ModelInfo};

/// Well above every limit, and far below what an endless answer would reach.
const TOO_MUCH: usize = 64 * 1024 * 1024;

/// Sends `head`, then `again` until the other side hangs up or `TOO_MUCH` was taken.
fn endless(head: &'static str, again: String) -> (EndpointConfig, Arc<AtomicUsize>) {
    let door = TcpListener::bind("127.0.0.1:0").expect("bind");
    let base_url = format!("http://{}", door.local_addr().expect("addr"));
    let sent = Arc::<AtomicUsize>::default();
    let count = sent.clone();
    std::thread::spawn(move || {
        for c in door.incoming() {
            let mut c = c.expect("connection");
            let _ = c.read(&mut [0; 4096]);
            let _ = write!(c, "HTTP/1.1 {head}\r\nconnection: close\r\n\r\n");
            let mut here = 0;
            while here < TOO_MUCH && c.write_all(again.as_bytes()).is_ok() {
                here += again.len();
                count.fetch_max(here, Ordering::SeqCst);
            }
        }
    });
    let place = EndpointConfig {
        id: "e".into(),
        name: "e".into(),
        api: Api::OpenAiChat,
        base_url,
        key_service: None,
        free: true,
        locality_override: None,
        static_models: vec![ModelInfo::unknown("m")],
        dynamic_models: false,
        connect_timeout_ms: 60_000,
        max_concurrency: None,
    };
    (place, sent)
}

fn engine(place: &EndpointConfig) -> Engine {
    Engine::builder()
        .request_timeout(Duration::from_secs(60))
        .endpoint(place.clone())
        .build()
}

fn too_large(e: &Error) -> bool {
    e.to_string().contains("larger than 32 MiB")
}

#[tokio::test]
async fn an_answer_without_an_end() {
    let (place, sent) = endless("200 OK", " ".repeat(65536));
    let e = engine(&place)
        .infer(&InferenceRequest::new("hi"))
        .await
        .expect_err("no answer");
    assert!(matches!(e, Error::Network { .. }) && too_large(&e), "{e:?}");
    assert!(sent.load(Ordering::SeqCst) < TOO_MUCH);
}

#[tokio::test]
async fn a_list_of_models_without_an_end() {
    let (mut place, sent) = endless("200 OK", " ".repeat(65536));
    place.dynamic_models = true;
    let e = engine(&place)
        .discover_endpoint(&place)
        .await
        .expect_err("no list");
    assert!(matches!(e, Error::Network { .. }) && too_large(&e), "{e:?}");
    assert!(sent.load(Ordering::SeqCst) < TOO_MUCH);
}

#[tokio::test]
async fn an_error_without_an_end() {
    let (place, sent) = endless("500 No", "x".repeat(65536));
    let e = engine(&place)
        .infer(&InferenceRequest::new("hi"))
        .await
        .expect_err("no answer");
    assert!(
        matches!(&e, Error::Provider { status: 500, message, .. } if message.starts_with("xxx")),
        "{e:?}"
    );
    assert!(sent.load(Ordering::SeqCst) < TOO_MUCH / 2);
}

#[tokio::test]
async fn a_line_of_a_stream_without_an_end() {
    let (place, sent) = endless("200 OK", "x".repeat(65536));
    let e = engine(&place)
        .infer_stream(&InferenceRequest::new("hi"), &mut |_| {})
        .await
        .expect_err("no stream");
    assert!(matches!(e, Error::Network { .. }) && too_large(&e), "{e:?}");
    assert!(sent.load(Ordering::SeqCst) < TOO_MUCH);
}

#[tokio::test]
async fn a_stream_without_an_end() {
    // The answer itself, or the thinking ahead of it.
    for field in ["content", "reasoning_content"] {
        let part = "y".repeat(65536);
        let event = format!("data: {{\"choices\":[{{\"delta\":{{\"{field}\":\"{part}\"}}}}]}}\n\n");
        let (place, sent) = endless("200 OK", event);
        let e = engine(&place)
            .infer_stream(&InferenceRequest::new("hi"), &mut |_| {})
            .await
            .expect_err("no end");
        // The caller has a part of the answer, so no other model may start a new one.
        assert!(
            matches!(&e, Error::Stopped { reason, .. } if reason == "unfinished") && too_large(&e),
            "{field}: {e:?}"
        );
        assert!(sent.load(Ordering::SeqCst) < TOO_MUCH);
    }
}
