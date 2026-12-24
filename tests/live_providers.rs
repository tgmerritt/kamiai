//! The same checks against the real services, and against a model server of your own.
//!
//! They cost a little money and need keys, so they only run when asked for:
//!
//! ```bash
//! ANTHROPIC_API_KEY=... cargo test --test live_providers anthropic -- --ignored
//! OPENAI_API_KEY=...    cargo test --test live_providers openai    -- --ignored
//! GEMINI_API_KEY=...    cargo test --test live_providers google    -- --ignored
//! KAMIAI_LIVE_LOCAL_URL=http://127.0.0.1:8080/v1 cargo test --test live_providers local -- --ignored
//! ```
//!
//! `KAMIAI_LIVE_ANTHROPIC_MODEL`, `KAMIAI_LIVE_OPENAI_MODEL`, `KAMIAI_LIVE_GOOGLE_MODEL` and
//! `KAMIAI_LIVE_LOCAL_MODEL` choose another model. A check fails when its key is missing: it
//! never passes without having asked anybody.
//!
//! `kamiai` asks again with less when a service refuses a part of a request, which would hide that
//! the request was wrong. So the calls go through a relay on this machine that counts them, and
//! each check says how many there may be.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use kamiai::{
    Api, Effort, EndpointConfig, Engine, Error, InferenceRequest, InferenceResponse,
    MemorySecretStore, Message, ModelInfo, Picture, Registry, SpendPolicy, StopHandle, StreamChunk,
    Target,
};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// A red square of 64 by 64 pixels.
const RED_PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAEAAAABACAIAAAAlC+aJAAAAT0lEQVR42u3PQQkAAAgEsItw/dMZxQi+hcEKLNO+FgEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQGBywLQTQDx3uY1cQAAAABJRU5ErkJggg==";

/// Status of every answer that went through the relay, with the text of those that were refused.
type Seen = Arc<Mutex<Vec<(u16, String)>>>;

struct Service {
    engine: Engine,
    endpoint: EndpointConfig,
    model: String,
    key: Option<String>,
    /// None where the calls go straight to the service.
    seen: Option<Seen>,
}

fn required(name: &str) -> String {
    match std::env::var(name) {
        Ok(v) if !v.trim().is_empty() => v.trim().to_string(),
        _ => panic!("set {name} to run this check"),
    }
}

fn chosen(name: &str, default: &str) -> String {
    std::env::var(name)
        .ok()
        .filter(|v| !v.trim().is_empty())
        .unwrap_or_else(|| default.to_string())
}

/// A service from the built-in list, asked with its cheapest model unless another is chosen.
async fn built_in(id: &str, key: Option<String>, model_var: &str) -> Service {
    let spec = Registry::built_in()
        .get(id)
        .expect("built-in provider")
        .clone();
    let model = chosen(model_var, &spec.models[0].id);
    let models = if spec.models.iter().any(|m| m.id == model) {
        spec.models
    } else {
        vec![ModelInfo::unknown(&model)]
    };
    service(spec.api, &spec.base_url, key, models, model, false, true).await
}

async fn anthropic(key: Option<String>) -> Service {
    let key = key.unwrap_or_else(|| required("ANTHROPIC_API_KEY"));
    built_in("anthropic", Some(key), "KAMIAI_LIVE_ANTHROPIC_MODEL").await
}

async fn openai(key: Option<String>) -> Service {
    let key = key.unwrap_or_else(|| required("OPENAI_API_KEY"));
    built_in("openai", Some(key), "KAMIAI_LIVE_OPENAI_MODEL").await
}

/// OpenAI's chat endpoint. It is known by its address, so there is no relay in between.
async fn openai_chat(key: Option<String>) -> Service {
    let key = key.unwrap_or_else(|| required("OPENAI_API_KEY"));
    let spec = Registry::built_in()
        .get("openai")
        .expect("built-in provider")
        .clone();
    let model = chosen("KAMIAI_LIVE_OPENAI_MODEL", &spec.models[0].id);
    let models = vec![spec
        .models
        .into_iter()
        .find(|m| m.id == model)
        .unwrap_or_else(|| ModelInfo::unknown(&model))];
    service(
        Api::OpenAiChat,
        &spec.base_url,
        Some(key),
        models,
        model,
        false,
        false,
    )
    .await
}

async fn google(key: Option<String>) -> Service {
    let key = key.unwrap_or_else(|| required("GEMINI_API_KEY"));
    built_in("google", Some(key), "KAMIAI_LIVE_GOOGLE_MODEL").await
}

/// A server of your own that speaks the chat protocol. The first model it lists is used.
async fn local(_: Option<String>) -> Service {
    let base = required("KAMIAI_LIVE_LOCAL_URL");
    let key = std::env::var("KAMIAI_LIVE_LOCAL_KEY").ok();
    let s = service(
        Api::OpenAiChat,
        &base,
        key.clone(),
        Vec::new(),
        String::new(),
        true,
        true,
    )
    .await;
    let first = s
        .engine
        .discover_endpoint(&s.endpoint)
        .await
        .expect("models")
        .remove(0)
        .id;
    let model = chosen("KAMIAI_LIVE_LOCAL_MODEL", &first);
    let models = vec![ModelInfo::unknown(&model)];
    service(Api::OpenAiChat, &base, key, models, model, true, true).await
}

async fn service(
    api: Api,
    base_url: &str,
    key: Option<String>,
    static_models: Vec<ModelInfo>,
    model: String,
    free: bool,
    watched: bool,
) -> Service {
    let seen = watched.then(Seen::default);
    let base_url = match &seen {
        Some(seen) => relay(base_url, seen.clone()).await,
        None => base_url.to_string(),
    };
    let endpoint = EndpointConfig {
        id: "live".into(),
        name: "live".into(),
        api,
        base_url,
        key_service: key.is_some().then(|| "live".into()),
        free,
        locality_override: None,
        static_models,
        dynamic_models: false,
        connect_timeout_ms: 10_000,
        max_concurrency: None,
    };
    let engine = engine(endpoint.clone(), key.as_deref());
    // Discovery asks the service itself and not the list above.
    let endpoint = EndpointConfig {
        dynamic_models: true,
        ..endpoint
    };
    Service {
        engine,
        endpoint,
        model,
        key,
        seen,
    }
}

fn engine(endpoint: EndpointConfig, key: Option<&str>) -> Engine {
    let secrets = Arc::new(MemorySecretStore::new());
    if let Some(key) = key {
        secrets.insert("live", key);
    }
    Engine::builder()
        .secrets(secrets)
        .endpoint(endpoint)
        .request_timeout(Duration::from_secs(180))
        .build()
}

/// Passes requests on to the host of `base_url` and notes what came back. Gives the address to use
/// in its place.
async fn relay(base_url: &str, seen: Seen) -> String {
    let url = reqwest::Url::parse(base_url).expect("base URL");
    let origin = url.origin().ascii_serialization();
    let door = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let here = door.local_addr().expect("addr");
    let http = reqwest::Client::new();
    tokio::spawn(async move {
        while let Ok((conn, _)) = door.accept().await {
            tokio::spawn(pass_on(conn, http.clone(), origin.clone(), seen.clone()));
        }
    });
    format!("http://{here}{}", url.path().trim_end_matches('/'))
}

async fn pass_on(mut conn: TcpStream, http: reqwest::Client, origin: String, seen: Seen) {
    let mut raw = Vec::new();
    let mut part = [0u8; 8192];
    let (head, mut body) = loop {
        let n = conn.read(&mut part).await.unwrap_or(0);
        if n == 0 {
            return;
        }
        raw.extend_from_slice(&part[..n]);
        if let Some(at) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
            break (
                String::from_utf8_lossy(&raw[..at]).to_string(),
                raw[at + 4..].to_vec(),
            );
        }
    };
    let mut lines = head.lines();
    let mut first = lines.next().unwrap_or_default().split(' ');
    let method = first.next().unwrap_or_default().to_string();
    let path = first.next().unwrap_or_default().to_string();
    let headers: Vec<(String, String)> = lines
        .filter_map(|l| l.split_once(':'))
        .map(|(name, value)| (name.trim().to_lowercase(), value.trim().to_string()))
        .collect();
    let long: usize = headers
        .iter()
        .find(|(name, _)| name == "content-length")
        .and_then(|(_, value)| value.parse().ok())
        .unwrap_or(0);
    while body.len() < long {
        let n = conn.read(&mut part).await.unwrap_or(0);
        if n == 0 {
            return;
        }
        body.extend_from_slice(&part[..n]);
    }

    let method = reqwest::Method::from_bytes(method.as_bytes()).expect("method");
    let is_call = method == reqwest::Method::POST;
    let mut request = http.request(method, format!("{origin}{path}")).body(body);
    for (name, value) in &headers {
        if !matches!(
            name.as_str(),
            "host" | "content-length" | "connection" | "accept-encoding"
        ) {
            request = request.header(name, value);
        }
    }
    let answer = request.send().await.expect("the service answers");
    let status = answer.status().as_u16();
    let kind = answer
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/json")
        .to_string();
    let head = format!("HTTP/1.1 {status} X\r\ncontent-type: {kind}\r\nconnection: close\r\n\r\n");
    if conn.write_all(head.as_bytes()).await.is_err() {
        return;
    }
    if is_call {
        seen.lock().expect("lock").push((status, String::new()));
    }
    let mut refusal = Vec::new();
    let mut parts = answer.bytes_stream();
    while let Some(Ok(bytes)) = parts.next().await {
        if status >= 400 {
            refusal.extend_from_slice(&bytes);
        }
        if conn.write_all(&bytes).await.is_err() {
            return;
        }
    }
    if is_call && status >= 400 {
        if let Some(last) = seen.lock().expect("lock").last_mut() {
            last.1 = String::from_utf8_lossy(&refusal).to_string();
        }
    }
}

impl Service {
    fn ask(&self, text: &str) -> InferenceRequest {
        let mut req = InferenceRequest::new(text);
        req.policy.spend = SpendPolicy::Unrestricted;
        req.target = Target::Pinned {
            endpoint: "live".into(),
            model: self.model.clone(),
        };
        req.job.effort = Some(Effort::Low);
        req
    }

    /// Fails unless the service took the request as it was sent the first time.
    fn took_it_at_once(&self, what: &str) {
        if let Some(seen) = &self.seen {
            let mut seen = seen.lock().expect("lock");
            assert!(
                seen.len() == 1 && seen[0].0 == 200,
                "{what}: the service answered {seen:?}"
            );
            seen.clear();
        }
    }

    /// The parts of a whole answer that every service has to give.
    fn check(&self, what: &str, resp: &InferenceResponse) {
        self.took_it_at_once(what);
        assert!(
            resp.usage.input_tokens > 0,
            "{what}: no input counted: {resp:?}"
        );
        assert!(
            resp.usage.output_tokens > 0,
            "{what}: no output counted: {resp:?}"
        );
        match resp.cost_microdollars {
            Some(cost) => assert_eq!(cost == 0, resp.was_free, "{what}: cost {cost}: {resp:?}"),
            None => assert!(!resp.was_free, "{what}: free, but the cost is unknown"),
        }
        let by = resp.answered_by.as_deref().unwrap_or_default();
        assert!(
            !by.is_empty(),
            "{what}: the service did not say which model answered"
        );
    }
}

async fn stream(s: &Service, req: &InferenceRequest) -> (String, Result<InferenceResponse, Error>) {
    let mut heard = String::new();
    let end = s
        .engine
        .infer_stream(req, &mut |chunk| {
            if let StreamChunk::Text(t) = chunk {
                heard += &t;
            }
        })
        .await;
    (heard, end)
}

fn schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "city": { "type": "string" },
            "country": { "type": "string" },
            "population_in_millions": { "type": "number" }
        },
        "required": ["city", "country", "population_in_millions"],
        "additionalProperties": false
    })
}

fn fits(json: Option<Value>) {
    let json = json.expect("parsed JSON");
    assert!(
        json["city"].is_string() && json["country"].is_string(),
        "{json}"
    );
    assert!(json["population_in_millions"].is_number(), "{json}");
    assert_eq!(json.as_object().map(|o| o.len()), Some(3), "{json}");
}

async fn lists_its_models(s: Service) {
    let models = s
        .engine
        .discover_endpoint(&s.endpoint)
        .await
        .expect("models");
    let ids: Vec<&str> = models
        .iter()
        .map(|m| m.id.trim_start_matches("models/"))
        .collect();
    assert!(
        ids.contains(&s.model.as_str()),
        "{} is not in {ids:?}",
        s.model
    );
}

/// Every built-in model is one that the service still has.
async fn has_the_built_in_models(s: Service, id: &str) {
    let models = s
        .engine
        .discover_endpoint(&s.endpoint)
        .await
        .expect("models");
    let ids: Vec<&str> = models
        .iter()
        .map(|m| m.id.trim_start_matches("models/"))
        .collect();
    for m in &Registry::built_in()
        .get(id)
        .expect("built-in provider")
        .models
    {
        assert!(ids.contains(&m.id.as_str()), "{} is not in {ids:?}", m.id);
    }
}

async fn answers(s: Service) {
    let mut req = s.ask("What is the capital of Japan? Answer with its name only.");
    req.system = "You answer in English.".into();
    let resp = s.engine.infer(&req).await.expect("answer");
    s.check("answer", &resp);
    assert!(resp.text.contains("Tokyo"), "{resp:?}");
}

async fn streams(s: Service) {
    let req = s.ask("Count from 1 to 20, separated by spaces. Write nothing else.");
    let (heard, end) = stream(&s, &req).await;
    let resp = end.expect("streamed answer");
    s.check("stream", &resp);
    assert_eq!(heard, resp.text);
    assert!(heard.contains("19 20"), "{heard}");
}

async fn remembers_a_conversation(s: Service) {
    let mut req = s.ask("My cat is called Biscuit.");
    req.messages.push(Message::assistant("What a lovely name!"));
    req.messages.push(Message::user(
        "What is my cat called? Answer with the name only.",
    ));
    let resp = s.engine.infer(&req).await.expect("answer");
    s.check("conversation", &resp);
    assert!(resp.text.contains("Biscuit"), "{resp:?}");
}

async fn keeps_to_a_schema(s: Service) {
    let mut req = s.ask("Describe the largest city of France.");
    req.json_schema = Some(schema());
    let resp = s.engine.infer(&req).await.expect("answer");
    s.check("schema", &resp);
    fits(resp.json);
    let (heard, end) = stream(&s, &req).await;
    let resp = end.expect("streamed answer");
    s.check("streamed schema", &resp);
    assert_eq!(heard, resp.text);
    fits(resp.json);
}

/// For a key that may only ask a few times a minute.
async fn pause() {
    if let Some(ms) = std::env::var("KAMIAI_LIVE_PAUSE_MS")
        .ok()
        .and_then(|v| v.parse().ok())
    {
        tokio::time::sleep(Duration::from_millis(ms)).await;
    }
}

async fn takes_every_effort(s: Service) {
    for effort in [
        None,
        Some(Effort::Off),
        Some(Effort::Low),
        Some(Effort::Medium),
        Some(Effort::High),
        Some(Effort::Max),
    ] {
        pause().await;
        let mut req = s.ask("What is 17 + 25? Answer with the number only.");
        req.job.effort = effort;
        let what = format!("effort {effort:?}");
        let resp = s
            .engine
            .infer(&req)
            .await
            .unwrap_or_else(|e| panic!("{what}: {e}"));
        s.check(&what, &resp);
        assert!(resp.text.contains("42"), "{what}: {resp:?}");
    }
}

async fn sees_a_picture(s: Service) {
    let mut req = s.ask("Which colour fills this picture? Answer with one word.");
    req.messages[0].pictures.push(Picture {
        media_type: "image/png".into(),
        data: RED_PNG.into(),
    });
    let resp = s.engine.infer(&req).await.expect("answer");
    s.check("picture", &resp);
    assert!(resp.text.to_lowercase().contains("red"), "{resp:?}");
}

async fn says_when_an_answer_is_cut_off(s: Service) {
    let mut req = s.ask("Write a story of 500 words about a lighthouse.");
    req.max_tokens = 40;
    let resp = s.engine.infer(&req).await.expect("a cut-off answer");
    s.took_it_at_once("cut off");
    assert!(
        matches!(
            resp.stop_reason.as_str(),
            "length" | "max_tokens" | "max_output_tokens"
        ),
        "{resp:?}"
    );
    req.json_schema = Some(json!({
        "type": "object",
        "properties": { "story": { "type": "string", "description": "All 500 words" } },
        "required": ["story"],
        "additionalProperties": false
    }));
    let err = s
        .engine
        .infer(&req)
        .await
        .expect_err("half an object is no answer");
    assert!(matches!(err, Error::Stopped { .. }), "{err:?}");
}

async fn stops_when_told(s: Service) {
    let mut req = s.ask("Write a story of 2000 words about a lighthouse.");
    req.stop = StopHandle::new();
    let stop = req.stop.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(400)).await;
        stop.stop();
    });
    let started = Instant::now();
    let (_, end) = stream(&s, &req).await;
    assert!(matches!(end, Err(Error::Cancelled)), "{end:?}");
    assert!(
        started.elapsed() < Duration::from_millis(900),
        "{:?}",
        started.elapsed()
    );
}

async fn knows_a_model_that_is_not_there(mut s: Service) {
    s.model = "no-such-model".into();
    let endpoint = EndpointConfig {
        dynamic_models: false,
        static_models: vec![ModelInfo::unknown("no-such-model")],
        ..s.endpoint.clone()
    };
    s.engine = engine(endpoint, s.key.as_deref());
    let err = s
        .engine
        .infer(&s.ask("hi"))
        .await
        .expect_err("no such model");
    assert!(matches!(err, Error::ModelNotFound { .. }), "{err:?}");
}

#[tokio::test]
#[ignore = "asks a real service"]
async fn anthropic_has_the_built_in_models() {
    has_the_built_in_models(anthropic(None).await, "anthropic").await;
}

/// The fallback is a beta, which this keeps an eye on. The model has to be one that supports it.
#[tokio::test]
#[ignore = "asks a real service"]
async fn anthropic_takes_the_refusal_fallback() {
    let mut s = anthropic(None).await;
    s.model = "claude-opus-5-6".into();
    let mut req = s.ask("What is the capital of Japan? Answer with its name only.");
    req.refusal_fallback = true;
    let resp = s.engine.infer(&req).await.expect("answer");
    s.check("fallback", &resp);
    let (heard, end) = stream(&s, &req).await;
    s.check("streamed fallback", &end.expect("streamed answer"));
    assert!(heard.contains("Tokyo"), "{heard}");
}

#[tokio::test]
#[ignore = "asks a real service"]
async fn openai_has_the_built_in_models() {
    has_the_built_in_models(openai(None).await, "openai").await;
}

#[tokio::test]
#[ignore = "asks a real service"]
async fn google_has_the_built_in_models() {
    has_the_built_in_models(google(None).await, "google").await;
}

// These need no key.

#[tokio::test]
#[ignore = "asks a real service"]
async fn anthropic_refuses_a_wrong_key() {
    knows_a_refused_key(anthropic(Some("sk-ant-wrong".into())).await).await;
}

#[tokio::test]
#[ignore = "asks a real service"]
async fn openai_refuses_a_wrong_key() {
    knows_a_refused_key(openai(Some("sk-wrong".into())).await).await;
}

#[tokio::test]
#[ignore = "asks a real service"]
async fn openai_chat_refuses_a_wrong_key() {
    knows_a_refused_key(openai_chat(Some("sk-wrong".into())).await).await;
}

#[tokio::test]
#[ignore = "asks a real service"]
async fn google_refuses_a_wrong_key() {
    knows_a_refused_key(google(Some("wrong".into())).await).await;
}

async fn knows_a_refused_key(s: Service) {
    let err = s.engine.infer(&s.ask("hi")).await.expect_err("a wrong key");
    assert!(matches!(err, Error::Unauthorized { .. }), "{err:?}");
    let err = s
        .engine
        .discover_endpoint(&s.endpoint)
        .await
        .expect_err("a wrong key");
    assert!(matches!(err, Error::Unauthorized { .. }), "{err:?}");
}

/// One test for each check, so that a run says by name what a service does not do.
macro_rules! checks {
    ($($service:ident: $($check:ident)+;)+) => {$(
        mod $service {
            $(
                #[tokio::test]
                #[ignore = "asks a real service"]
                async fn $check() {
                    super::$check(super::$service(None).await).await;
                }
            )+
        }
    )+};
}

checks! {
    anthropic: lists_its_models answers streams remembers_a_conversation keeps_to_a_schema
        takes_every_effort sees_a_picture says_when_an_answer_is_cut_off stops_when_told
        knows_a_model_that_is_not_there;
    openai: lists_its_models answers streams remembers_a_conversation keeps_to_a_schema
        takes_every_effort sees_a_picture says_when_an_answer_is_cut_off stops_when_told
        knows_a_model_that_is_not_there;
    openai_chat: lists_its_models answers streams remembers_a_conversation keeps_to_a_schema
        takes_every_effort sees_a_picture says_when_an_answer_is_cut_off stops_when_told
        knows_a_model_that_is_not_there;
    google: lists_its_models answers streams remembers_a_conversation keeps_to_a_schema
        takes_every_effort sees_a_picture says_when_an_answer_is_cut_off stops_when_told
        knows_a_model_that_is_not_there;
    local: lists_its_models answers streams remembers_a_conversation keeps_to_a_schema
        takes_every_effort says_when_an_answer_is_cut_off stops_when_told;
}
