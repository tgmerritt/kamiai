//! Model discovery metadata: creation timestamp, display name, order preservation, and serde compat.

use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;

use kamiai::{Api, EndpointConfig, Engine, ModelInfo};
use serde_json::{json, Value};

fn serve_models(payload: Value) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let base_url = format!("http://{}/v1", listener.local_addr().expect("addr"));
    let body = payload.to_string();
    std::thread::spawn(move || {
        for conn in listener.incoming() {
            let mut reader = BufReader::new(conn.expect("conn"));
            let mut head = String::new();
            while !head.ends_with("\r\n\r\n") && reader.read_line(&mut head).unwrap_or(0) > 0 {}
            let stream = reader.get_mut();
            let _ = write!(
                stream,
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = stream.flush();
        }
    });
    base_url
}

async fn discover(payload: Value) -> Vec<ModelInfo> {
    let base_url = serve_models(payload);
    let ep = EndpointConfig {
        id: "disc".into(),
        name: "Discovery".into(),
        api: Api::OpenAiChat,
        base_url,
        key_service: None,
        free: true,
        locality_override: None,
        static_models: Vec::new(),
        dynamic_models: true,
        connect_timeout_ms: 1000,
        max_concurrency: None,
    };
    Engine::builder()
        .build()
        .discover_endpoint(&ep)
        .await
        .expect("discover")
}

#[tokio::test]
async fn openai_numeric_created_is_parsed_and_order_is_preserved() {
    let models = discover(json!({
        "data": [
            { "id": "older-model", "created": 1_700_000_000 },
            { "id": "newer-model", "created": 1_750_000_000 },
            { "id": "zero-model", "created": 0 }
        ]
    }))
    .await;

    let ids: Vec<&str> = models.iter().map(|m| m.id.as_str()).collect();
    assert_eq!(ids, vec!["older-model", "newer-model", "zero-model"]);
    assert_eq!(models[0].created, Some(1_700_000_000));
    assert_eq!(models[1].created, Some(1_750_000_000));
    assert_eq!(models[2].created, None);
}

#[tokio::test]
async fn anthropic_rfc3339_created_at_is_parsed() {
    let models = discover(json!({
        "data": [
            { "id": "utc-z", "created_at": "2025-02-19T00:00:00Z" },
            { "id": "frac-z", "created_at": "2025-02-19T00:00:00.123456Z" },
            { "id": "plus-offset", "created_at": "2025-02-19T02:00:00+02:00" },
            { "id": "minus-offset", "created_at": "2025-02-18T19:00:00-05:00" },
            { "id": "leap-day", "created_at": "2024-02-29T12:30:45Z" }
        ]
    }))
    .await;

    assert_eq!(models.len(), 5);
    assert_eq!(models[0].created, Some(1_739_923_200));
    assert_eq!(models[1].created, Some(1_739_923_200));
    assert_eq!(models[2].created, Some(1_739_923_200));
    assert_eq!(models[3].created, Some(1_739_923_200));
    assert_eq!(models[4].created, Some(1_709_209_845));
}

#[tokio::test]
async fn list_without_dates_keeps_none_and_service_order() {
    let models = discover(json!({
        "data": [
            { "id": "model-c" },
            { "id": "model-a" },
            { "id": "model-b" }
        ]
    }))
    .await;

    let ids: Vec<&str> = models.iter().map(|m| m.id.as_str()).collect();
    assert_eq!(ids, vec!["model-c", "model-a", "model-b"]);
    assert!(models.iter().all(|m| m.created.is_none()));
}

#[tokio::test]
async fn unreadable_dates_stay_none_without_dropping_models() {
    let models = discover(json!({
        "data": [
            { "id": "bad-str", "created_at": "not-a-date" },
            { "id": "bad-leap", "created_at": "2025-02-29T00:00:00Z" },
            { "id": "epoch-zero", "created_at": "1970-01-01T00:00:00Z" },
            { "id": "neg-num", "created": -5 },
            { "id": "str-num", "created": "invalid" }
        ]
    }))
    .await;

    assert_eq!(models.len(), 5);
    for m in &models {
        assert_eq!(m.created, None, "expected None for {}", m.id);
    }
}

#[tokio::test]
async fn display_name_prefers_display_name_then_name_then_id() {
    let models = discover(json!({
        "data": [
            { "id": "m1", "display_name": "Display One" },
            { "id": "m2", "name": "Named Two" },
            { "id": "m3", "display_name": "Display Three", "name": "Named Three" },
            { "id": "m4", "display_name": "   ", "name": "Fallback Four" },
            { "id": "org/model-a" },
            { "id": "models/model-b" }
        ]
    }))
    .await;

    assert_eq!(models.len(), 6);
    assert_eq!(models[0].name, "Display One");
    assert_eq!(models[1].name, "Named Two");
    assert_eq!(models[2].name, "Display Three");
    assert_eq!(models[3].name, "Fallback Four");
    assert_eq!(
        (models[4].id.as_str(), models[4].name.as_str()),
        ("org/model-a", "org/model-a")
    );
    assert_eq!(
        (models[5].id.as_str(), models[5].name.as_str()),
        ("model-b", "model-b")
    );
}

#[test]
fn model_info_deserializes_without_created_field() {
    let raw = r#"{"id":"legacy-m","name":"Legacy Model"}"#;
    let info: ModelInfo = serde_json::from_str(raw).expect("deserialize");
    assert_eq!(info.id, "legacy-m");
    assert_eq!(info.name, "Legacy Model");
    assert_eq!(info.created, None);
}
