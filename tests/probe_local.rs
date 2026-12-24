//! Local port probing reports auth-gated servers without sending credentials.

use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[cfg(feature = "blocking")]
use kamiai::BlockingEngine;
use kamiai::{Engine, Error, MemorySecretStore};
use serde_json::json;

struct MockPort {
    port: u16,
    headers: Arc<Mutex<Vec<String>>>,
}

fn spawn_server(status: &'static str, content_type: &'static str, body: String) -> MockPort {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let headers = Arc::new(Mutex::new(Vec::new()));
    let kept = headers.clone();
    std::thread::spawn(move || {
        for conn in listener.incoming() {
            let Ok(stream) = conn else { break };
            let mut reader = BufReader::new(stream);
            let mut head = String::new();
            while !head.ends_with("\r\n\r\n") && reader.read_line(&mut head).unwrap_or(0) > 0 {}
            kept.lock().expect("lock").push(head.to_lowercase());
            let out = reader.get_mut();
            let _ = write!(
                out,
                "HTTP/1.1 {status}\r\ncontent-type: {content_type}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = out.flush();
        }
    });
    MockPort { port, headers }
}

fn closed_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let port = listener.local_addr().expect("addr").port();
    drop(listener);
    port
}

#[tokio::test]
async fn probe_local_ports_detailed_reports_auth_required_and_sends_no_keys() {
    let ok_srv = spawn_server(
        "200 OK",
        "application/json",
        json!({ "data": [{ "id": "local-m" }] }).to_string(),
    );
    let auth_401 = spawn_server(
        "401 Unauthorized",
        "application/json",
        json!({ "error": "key required" }).to_string(),
    );
    let auth_403 = spawn_server(
        "403 Forbidden",
        "application/json",
        json!({ "error": "forbidden" }).to_string(),
    );
    let not_found = spawn_server("404 Not Found", "text/plain", "not found".into());
    let html = spawn_server(
        "200 OK",
        "text/html",
        "<html><body>not a model server</body></html>".into(),
    );
    let closed = closed_port();

    let ports = [
        ok_srv.port,
        auth_401.port,
        auth_403.port,
        not_found.port,
        html.port,
        closed,
    ];

    let secrets = Arc::new(MemorySecretStore::new());
    for port in ports {
        secrets.insert(format!("local-{port}"), "super-secret-value");
        secrets.insert(format!("local:127.0.0.1:{port}"), "super-secret-value");
    }

    let engine = Engine::builder().secrets(secrets).build();
    let timeout = Duration::from_millis(500);

    let detailed = engine.probe_local_ports_detailed(&ports, timeout).await;
    assert_eq!(
        detailed.len(),
        3,
        "expected ok, 401, and 403 only: {detailed:?}"
    );

    assert_eq!(detailed[0].0.id, format!("local-{}", ok_srv.port));
    match &detailed[0].1 {
        Ok(models) => assert_eq!(models[0].id, "local-m"),
        other => panic!("expected Ok(models), got {other:?}"),
    }

    assert_eq!(detailed[1].0.id, format!("local-{}", auth_401.port));
    assert!(
        matches!(detailed[1].1, Err(Error::Unauthorized { .. })),
        "expected Unauthorized for 401, got {:?}",
        detailed[1].1
    );

    assert_eq!(detailed[2].0.id, format!("local-{}", auth_403.port));
    assert!(
        matches!(detailed[2].1, Err(Error::Unauthorized { .. })),
        "expected Unauthorized for 403, got {:?}",
        detailed[2].1
    );

    for srv in [&ok_srv, &auth_401, &auth_403, &not_found, &html] {
        let recorded = srv.headers.lock().expect("lock");
        assert!(
            !recorded.is_empty(),
            "expected probe request on port {}",
            srv.port
        );
        for head in recorded.iter() {
            assert!(
                !head.contains("authorization:"),
                "probe leaked Authorization header: {head}"
            );
            assert!(
                !head.contains("x-api-key:"),
                "probe leaked x-api-key header: {head}"
            );
        }
    }

    // Existing probe_local_ports continues to return only servers that yielded models.
    let simple = engine.probe_local_ports(&ports, timeout).await;
    assert_eq!(simple.len(), 1);
    assert_eq!(simple[0].0.id, format!("local-{}", ok_srv.port));
    assert_eq!(simple[0].1[0].id, "local-m");
}

#[cfg(feature = "blocking")]
#[test]
fn blocking_engine_probe_local_ports_detailed() {
    let ok_srv = spawn_server(
        "200 OK",
        "application/json",
        json!({ "data": [{ "id": "local-m" }] }).to_string(),
    );
    let auth_401 = spawn_server(
        "401 Unauthorized",
        "application/json",
        json!({ "error": "key required" }).to_string(),
    );
    let not_found = spawn_server("404 Not Found", "text/plain", "nope".into());
    let html = spawn_server("200 OK", "text/html", "<html>hi</html>".into());
    let closed = closed_port();

    let ports = [
        ok_srv.port,
        auth_401.port,
        not_found.port,
        html.port,
        closed,
    ];
    let blocking = BlockingEngine::new(Engine::builder().build()).expect("blocking engine");
    let detailed = blocking.probe_local_ports_detailed(&ports, Duration::from_millis(500));

    assert_eq!(detailed.len(), 2, "got {detailed:?}");
    assert_eq!(detailed[0].0.id, format!("local-{}", ok_srv.port));
    assert!(matches!(&detailed[0].1, Ok(models) if models[0].id == "local-m"));
    assert_eq!(detailed[1].0.id, format!("local-{}", auth_401.port));
    assert!(matches!(detailed[1].1, Err(Error::Unauthorized { .. })));
}
