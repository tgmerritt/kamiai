//! A failed call says why the network failed, and never where exactly it went or with which key.

use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::Arc;
use std::time::Duration;

use kamiai::{
    Api, EndpointConfig, Engine, Error, InferenceRequest, MemorySecretStore, ModelInfo,
    NetworkKind, StreamChunk,
};

const KEY: &str = "hidden-key";

/// How long to wait for a server. Windows tries a refused connection again for two seconds before it
/// says so.
const PATIENCE: Duration = Duration::from_millis(if cfg!(windows) { 5000 } else { 500 });

fn endpoint(base_url: &str) -> EndpointConfig {
    EndpointConfig {
        id: "e".into(),
        name: "e".into(),
        api: Api::OpenAiChat,
        base_url: base_url.into(),
        key_service: Some("e".into()),
        free: true,
        locality_override: None,
        static_models: vec![ModelInfo::unknown("m")],
        dynamic_models: false,
        connect_timeout_ms: PATIENCE.as_millis() as u64,
        max_concurrency: None,
    }
}

fn engine(base_url: &str) -> Engine {
    let secrets = Arc::new(MemorySecretStore::new());
    secrets.insert("e", KEY);
    Engine::builder()
        .secrets(secrets)
        .request_timeout(PATIENCE)
        .endpoint(endpoint(base_url))
        .build()
}

/// Asks in all three ways: for an answer, for a stream and for the list of models.
async fn all_ways(base_url: &str) -> Vec<Error> {
    let r = InferenceRequest::new("hi");
    let listing = EndpointConfig {
        dynamic_models: true,
        ..endpoint(base_url)
    };
    vec![
        engine(base_url).infer(&r).await.expect_err("no answer"),
        engine(base_url)
            .infer_stream(&r, &mut |_| {})
            .await
            .expect_err("no stream"),
        engine(base_url)
            .discover_endpoint(&listing)
            .await
            .expect_err("no list"),
    ]
}

fn nothing_hidden_is_told(e: &Error) {
    for said in [e.to_string(), format!("{e:?}")] {
        assert!(!said.contains("hidden") && !said.contains("v1"), "{said}");
    }
}

/// Every way to ask fails for this reason, and the message holds a cause.
async fn fails(authority: &str, reason: NetworkKind, cause: &str) {
    // A path, and a query with a key in it. The second address keeps both for the paths of the API.
    for base_url in [
        format!("{authority}/hidden-path/v1"),
        format!("{authority}/v1beta?key=hidden-too"),
    ] {
        for e in all_ways(&base_url).await {
            nothing_hidden_is_told(&e);
            assert!(e.trips_breaker());
            let Error::Network {
                endpoint,
                message,
                kind,
            } = e
            else {
                panic!("{e:?}");
            };
            assert_eq!((endpoint.as_str(), kind), ("e", reason), "{message}");
            assert!(message.to_lowercase().contains(cause), "{message}");
        }
    }
}

/// Takes every request and does with the connection what `then` says.
fn serve(then: impl Fn(std::net::TcpStream) + Send + 'static) -> String {
    let door = TcpListener::bind("127.0.0.1:0").expect("bind");
    let at = format!("http://{}", door.local_addr().expect("addr"));
    std::thread::spawn(move || {
        for c in door.incoming() {
            let mut c = c.expect("connection");
            let _ = c.read(&mut [0; 4096]);
            then(c);
        }
    });
    at
}

#[tokio::test]
async fn a_port_where_nothing_listens() {
    let door = TcpListener::bind("127.0.0.1:0").expect("bind");
    let at = format!("http://{}", door.local_addr().expect("addr"));
    drop(door);
    fails(&at, NetworkKind::Refused, "refused").await;
}

#[tokio::test]
async fn a_server_that_never_answers() {
    let at = serve(std::mem::forget);
    fails(&at, NetworkKind::TimedOut, "timed out").await;
}

#[tokio::test]
async fn a_name_that_does_not_resolve() {
    // The ending is reserved for names that never exist.
    fails(
        "https://no-such-host.invalid",
        NetworkKind::Dns,
        "dns error: ",
    )
    .await;
}

#[tokio::test]
async fn anything_else() {
    // Hangs up without a word.
    let at = serve(drop);
    fails(&at, NetworkKind::Other, "").await;

    // Answers, but not in JSON.
    let at = serve(|mut c| {
        let _ = c.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\nhi");
    });
    let e = engine(&format!("{at}/hidden-path/v1"))
        .infer(&InferenceRequest::new("hi"))
        .await
        .expect_err("no JSON");
    nothing_hidden_is_told(&e);
    assert!(
        matches!(&e, Error::Network { kind: NetworkKind::Other, message, .. } if message.starts_with("invalid JSON body: ")),
        "{e:?}"
    );
}

#[tokio::test]
async fn an_address_that_is_not_safe_for_a_key() {
    for (base_url, told) in [
        (
            "http://example.com:81/hidden-path/v1?key=hidden-too",
            "http://example.com:81",
        ),
        ("http://hidden:hidden@example.com/v1", "http://example.com"),
        (
            "hidden:hidden@example.com/v1",
            "(an address that cannot be read)",
        ),
    ] {
        for e in all_ways(base_url).await {
            nothing_hidden_is_told(&e);
            assert!(matches!(&e, Error::UnsafeKeyUrl(at) if at == told), "{e:?}");
        }
    }
}

#[tokio::test]
async fn a_stream_that_falls_silent() {
    for (said, heard_any) in [
        ("", false),
        (
            "data: {\"choices\":[{\"delta\":{\"content\":\"Half\"}}]}\n\n",
            true,
        ),
    ] {
        let at = serve(move |mut c| {
            let _ = write!(c, "HTTP/1.1 200 OK\r\ncontent-length: 9999\r\n\r\n{said}");
            std::mem::forget(c);
        });
        let mut heard = String::new();
        let e = engine(&format!("{at}/hidden-path/v1"))
            .infer_stream(&InferenceRequest::new("hi"), &mut |c| {
                if let StreamChunk::Text(t) = c {
                    heard += &t;
                }
            })
            .await
            .expect_err("no end");
        nothing_hidden_is_told(&e);
        assert_eq!(heard.is_empty(), !heard_any);
        if heard_any {
            assert!(
                matches!(&e, Error::Stopped { reason, .. } if reason == "unfinished"),
                "{e:?}"
            );
        } else {
            assert!(
                matches!(
                    &e,
                    Error::Network {
                        kind: NetworkKind::TimedOut,
                        ..
                    }
                ),
                "{e:?}"
            );
        }
    }
}
