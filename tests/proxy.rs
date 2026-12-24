//! A proxy that the environment names gets nothing that was meant to stay on this machine or on a
//! private network. This is a file of its own, as the environment belongs to the whole process.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use kamiai::{Api, EndpointConfig, Engine, InferenceRequest, LocalityPolicy, ModelInfo};

/// Answers every request like a chat server, and notes the first line of each.
fn serve() -> (String, Arc<Mutex<Vec<String>>>) {
    let door = TcpListener::bind("127.0.0.1:0").expect("bind");
    let at = format!("http://{}", door.local_addr().expect("addr"));
    let seen = Arc::<Mutex<Vec<String>>>::default();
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
            let _ = c.read_exact(&mut vec![0; long]);
            kept.lock()
                .expect("lock")
                .push(head.lines().next().unwrap_or_default().to_string());
            let body = r#"{"data":[{"id":"m"}],"choices":[{"message":{"content":"hi"},"finish_reason":"stop"}]}"#;
            let _ = write!(
                c.get_mut(),
                "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    (at, seen)
}

fn endpoint(base_url: &str, locality_override: Option<LocalityPolicy>) -> EndpointConfig {
    EndpointConfig {
        id: "e".into(),
        name: "e".into(),
        api: Api::OpenAiChat,
        base_url: base_url.into(),
        key_service: None,
        free: true,
        locality_override,
        static_models: vec![ModelInfo::unknown("m")],
        dynamic_models: false,
        connect_timeout_ms: 1000,
        max_concurrency: None,
    }
}

/// Asks for an answer, for a stream and for the list of models. True when all of them came.
async fn ask(place: EndpointConfig) -> bool {
    let engine = Engine::builder()
        .request_timeout(Duration::from_secs(1))
        .endpoint(place.clone())
        .build();
    let r = InferenceRequest::new("a private prompt");
    let listing = EndpointConfig {
        dynamic_models: true,
        ..place
    };
    let list = engine.discover_endpoint(&listing).await.is_ok();
    let answer = engine.infer(&r).await.is_ok();
    let stream = engine.infer_stream(&r, &mut |_| {}).await.is_ok();
    list && answer && stream
}

#[tokio::test]
async fn a_proxy_sees_only_what_goes_to_public_hosts() {
    let (proxy, through_proxy) = serve();
    let (server, at_server) = serve();
    for name in ["HTTP_PROXY", "http_proxy", "ALL_PROXY", "all_proxy"] {
        std::env::set_var(name, &proxy);
    }
    for name in ["NO_PROXY", "no_proxy"] {
        std::env::remove_var(name);
    }

    // The proxy is in use, or the rest would prove nothing.
    assert!(ask(endpoint("http://public.invalid", None)).await);
    let seen = std::mem::take(&mut *through_proxy.lock().expect("lock"));
    assert!(seen.len() >= 3, "{seen:?}");

    // On this machine, also when it was declared to be anywhere.
    assert!(ask(endpoint(&server, None)).await);
    assert!(ask(endpoint(&server, Some(LocalityPolicy::Any))).await);
    assert!(at_server.lock().expect("lock").len() >= 6);
    // And however the address is written. Not every system can connect to all of these, but none
    // may ask the proxy.
    for odd in [
        "user:word@127.0.0.1",
        "127.1",
        "0x7f000001",
        "[::ffff:127.0.0.1]",
        "localhost.",
        "0.0.0.0",
    ] {
        ask(endpoint(&server.replace("127.0.0.1", odd), None)).await;
        let seen = through_proxy.lock().expect("lock");
        assert!(seen.is_empty(), "{odd}: the proxy saw {seen:?}");
    }
    let port = server
        .rsplit(':')
        .next()
        .and_then(|p| p.parse().ok())
        .expect("port");
    let found = Engine::builder()
        .build()
        .probe_local_ports(&[port], Duration::from_secs(1))
        .await;
    assert_eq!(found.len(), 1);

    // On a private network, by its name or because it was declared so. Nobody is there.
    assert!(
        !ask(endpoint(
            "http://nobody.invalid",
            Some(LocalityPolicy::PrivateNetwork)
        ))
        .await
    );
    assert!(!ask(endpoint("http://kamiai-test-nobody.local", None)).await);

    let seen = through_proxy.lock().expect("lock");
    assert!(seen.is_empty(), "the proxy saw {seen:?}");
}
