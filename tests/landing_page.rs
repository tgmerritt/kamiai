//! The landing page has a small model of the router (docs/route.js). These are the answers of the
//! engine for its four servers, and landing_page.mjs compares the model with them.
//!
//! Not on Windows, where every refused connection takes two seconds.
#![cfg(not(windows))]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;

use kamiai::{
    Api, EndpointConfig, Engine, Error, InferenceRequest, LocalityPolicy, ModelInfo, Policy,
    Registry, SpendPolicy,
};

/// Answers like each of the four services at once.
fn serve() -> String {
    let door = TcpListener::bind("127.0.0.1:0").expect("bind");
    let at = format!("http://{}/v1", door.local_addr().expect("addr"));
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
            let body = r#"{"data":[{"id":"m"}],"choices":[{"message":{"content":"hi"},"finish_reason":"stop"}],"content":[{"type":"text","text":"hi"}],"status":"completed","output_text":"hi"}"#;
            let _ = write!(
                c.get_mut(),
                "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    at
}

fn endpoint(
    id: &str,
    api: Api,
    at: &str,
    reach: LocalityPolicy,
    paid: Option<&str>,
) -> EndpointConfig {
    let model = |wanted: &str| -> ModelInfo {
        let known = Registry::built_in();
        let provider = known.get(id).expect("provider");
        let found = provider.models.iter().find(|m| m.id == wanted);
        found.expect("model").clone()
    };
    EndpointConfig {
        id: id.into(),
        name: id.into(),
        api,
        base_url: at.into(),
        key_service: None,
        free: paid.is_none(),
        locality_override: Some(reach),
        static_models: paid.map(model).into_iter().collect(),
        dynamic_models: paid.is_none(),
        connect_timeout_ms: 1000,
        max_concurrency: None,
    }
}

#[tokio::test]
async fn the_demo_of_the_landing_page() {
    let up = serve();
    let down = {
        let door = TcpListener::bind("127.0.0.1:0").expect("bind");
        format!("http://{}/v1", door.local_addr().expect("addr"))
    };
    // About 10,000 tokens, as the page says.
    let report = "The report says that things went as planned in the third quarter. ".repeat(600);
    let ask = SpendPolicy::FreePreferredWithConsent;
    let mut outcomes = String::new();
    for (spend, policy, consent_granted) in [
        ("free", SpendPolicy::FreeOnly, false),
        ("ask", ask, false),
        ("yes", ask, true),
        ("pay", SpendPolicy::Unrestricted, false),
    ] {
        for (place, locality) in [
            ("machine", LocalityPolicy::LocalMachineOnly),
            ("network", LocalityPolicy::PrivateNetwork),
            ("anywhere", LocalityPolicy::Any),
        ] {
            for on in 0..16 {
                let at = |i: u8| if on >> i & 1 == 1 { &up } else { &down };
                let (machine, network, any) = (
                    LocalityPolicy::LocalMachineOnly,
                    LocalityPolicy::PrivateNetwork,
                    LocalityPolicy::Any,
                );
                let engine = Engine::builder()
                    .endpoint(endpoint("laptop", Api::OpenAiChat, at(0), machine, None))
                    .endpoint(endpoint(
                        "workstation",
                        Api::OpenAiChat,
                        at(1),
                        network,
                        None,
                    ))
                    .endpoint(endpoint(
                        "openai",
                        Api::OpenAiResponses,
                        at(2),
                        any,
                        Some("gpt-6.1-terra"),
                    ))
                    .endpoint(endpoint(
                        "anthropic",
                        Api::Anthropic,
                        at(3),
                        any,
                        Some("claude-sonnet-5-6"),
                    ))
                    .build();
                let mut req = InferenceRequest::new(report.clone());
                req.policy = Policy {
                    spend: policy,
                    locality,
                };
                req.consent_granted = consent_granted;
                let end = match engine.infer(&req).await {
                    Ok(answer) => format!("ok {}", answer.endpoint_id),
                    Err(Error::ConsentRequired(quote)) => {
                        assert_eq!(quote.to_string(), "openai/gpt-6.1-terra (about $0.02)");
                        format!("consent {}", quote.endpoint_id)
                    }
                    Err(Error::NoFreeEndpoint) => "nofree".into(),
                    Err(Error::NoEndpoint) => "noendpoint".into(),
                    Err(Error::Network { endpoint, .. }) => format!("network {endpoint}"),
                    Err(e) => panic!("{e:?}"),
                };
                let running: String = (0..4)
                    .map(|i| if on >> i & 1 == 1 { '1' } else { '0' })
                    .collect();
                outcomes += &format!("{spend} {place} {running} {end}\n");
            }
        }
    }
    assert_eq!(outcomes, include_str!("landing_page.txt").replace('\r', ""));
}
