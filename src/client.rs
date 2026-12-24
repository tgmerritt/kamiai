use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::Notify;

use crate::discovery::EndpointConfig;
use crate::error::{Error, NetworkKind, NotResolved};
use crate::policy::{Effort, JobSpec, Policy, Target};
use crate::provider::{Api, ModelInfo};
use crate::quirks::{extract_json, quirks_for_model, takes_max_effort, ThinkingStyle};
use crate::secret::{AsyncSecretStore, Secret, SecretStore, SyncSecretStore};

const ANTHROPIC_VERSION: &str = "2023-06-01";

/// The beta under which Anthropic lets another model answer a refused request.
const ANTHROPIC_FALLBACK_BETA: &str = "server-side-fallback-2026-07-01";

/// The field of self-hosted servers that holds the switch for thinking.
const THINKING_SWITCH: &str = "chat_template_kwargs";

/// How much of a server's error text is kept. What tells one error from another can come late.
const MAX_ERROR_CHARS: usize = 4000;

/// The most that is read of an error, so that a server cannot fill the memory.
const MAX_ERROR_BYTES: usize = 1024 * 1024;

/// The same for an answer, a list of models and the text of a stream. No real one comes near it.
const MAX_ANSWER_BYTES: usize = 32 * 1024 * 1024;

/// Answer limit of a new [`InferenceRequest`].
pub const DEFAULT_MAX_TOKENS: u32 = 4096;

/// Conversation role.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    User,
    Assistant,
}

/// Base64-encoded image attachment whose `Debug` output never prints raw image bytes.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Picture {
    pub media_type: String,
    pub data: String,
}

impl std::fmt::Debug for Picture {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Picture")
            .field("media_type", &self.media_type)
            .field("bytes", &self.data.len())
            .finish()
    }
}

/// One message turn.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Message {
    pub role: Role,
    pub text: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pictures: Vec<Picture>,
}

impl Message {
    pub fn user(text: impl Into<String>) -> Self {
        Self {
            role: Role::User,
            text: text.into(),
            pictures: Vec::new(),
        }
    }

    pub fn assistant(text: impl Into<String>) -> Self {
        Self {
            role: Role::Assistant,
            text: text.into(),
            pictures: Vec::new(),
        }
    }
}

/// Cancellation handle safe to share across threads and async tasks.
#[derive(Debug, Default, Clone)]
pub struct StopHandle {
    flag: Arc<AtomicBool>,
    notify: Arc<Notify>,
}

impl StopHandle {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn stop(&self) {
        self.flag.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    pub fn is_stopped(&self) -> bool {
        self.flag.load(Ordering::SeqCst)
    }

    pub fn check(&self) -> Result<(), Error> {
        if self.is_stopped() {
            Err(Error::Cancelled)
        } else {
            Ok(())
        }
    }

    pub async fn cancelled(&self) {
        loop {
            if self.is_stopped() {
                return;
            }
            let notified = self.notify.notified();
            if self.is_stopped() {
                return;
            }
            notified.await;
        }
    }
}

#[derive(Clone)]
pub(crate) struct SecretOverride(pub(crate) Arc<dyn AsyncSecretStore>);

impl std::fmt::Debug for SecretOverride {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("<secret-store>")
    }
}

/// Top-level inference request passed to `Engine::infer` / `Engine::infer_stream`.
#[derive(Debug, Clone)]
pub struct InferenceRequest {
    pub system: String,
    pub messages: Vec<Message>,
    /// The most tokens to answer with. `0` leaves the limit out, for endpoints that do not
    /// accept one. Anthropic requires a limit, so there `0` means [`DEFAULT_MAX_TOKENS`].
    pub max_tokens: u32,
    pub json_schema: Option<Value>,
    pub job: JobSpec,
    pub policy: Policy,
    pub target: Target,
    /// Set to true when retrying after the user approves `Error::ConsentRequired`. It holds for this
    /// request whichever paid endpoint answers: when the quoted one fails, another may be asked,
    /// at its own price. Set [`InferenceRequest::target`] to allow only one.
    pub consent_granted: bool,
    /// Anthropic only: when the model declines, the service may have another model answer in the
    /// same call. Turn it on for models that support it. `InferenceResponse::answered_by` says
    /// who answered. Each model is paid at its own price, which is read from the
    /// `static_models` of the endpoint.
    ///
    /// Not sent to a paid endpoint within a budget, be it the engine's or
    /// `SpendPolicy::Budgeted`, under `SpendPolicy::FreeOnly`, or before a consent that the policy
    /// asks for: the service picks the other model, so its price cannot be known beforehand. The
    /// request itself still goes. An endpoint counts as free by its own `free`, not by the price
    /// of the model that was asked.
    pub refusal_fallback: bool,
    pub stop: StopHandle,
    pub(crate) secrets: Option<SecretOverride>,
}

impl InferenceRequest {
    pub fn new(user_text: impl Into<String>) -> Self {
        Self {
            system: String::new(),
            messages: vec![Message::user(user_text)],
            max_tokens: DEFAULT_MAX_TOKENS,
            json_schema: None,
            job: JobSpec::default(),
            policy: Policy::default(),
            target: Target::Auto,
            consent_granted: false,
            refusal_fallback: false,
            stop: StopHandle::new(),
            secrets: None,
        }
    }

    /// Overrides the engine's credential store for this single request (for example per-tenant
    /// or per-user BYOK credentials).
    pub fn with_secrets(mut self, secrets: Arc<dyn SecretStore>) -> Self {
        self.set_secrets(secrets);
        self
    }

    /// Overrides the engine's credential store for this single request using an
    /// [`AsyncSecretStore`].
    pub fn with_async_secrets(mut self, secrets: Arc<dyn AsyncSecretStore>) -> Self {
        self.set_async_secrets(secrets);
        self
    }

    /// Sets a synchronous per-request credential store override.
    pub fn set_secrets(&mut self, secrets: Arc<dyn SecretStore>) {
        self.secrets = Some(SecretOverride(SyncSecretStore::arc(secrets)));
    }

    /// Sets an async per-request credential store override.
    pub fn set_async_secrets(&mut self, secrets: Arc<dyn AsyncSecretStore>) {
        self.secrets = Some(SecretOverride(secrets));
    }

    pub(crate) fn secrets_ref(&self) -> Option<&dyn AsyncSecretStore> {
        self.secrets.as_ref().map(|s| s.0.as_ref())
    }
}

/// Token usage returned by an inference call.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Usage {
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cache_read_tokens: u64,
    pub reasoning_tokens: Option<u32>,
}

/// Final inference response returned by `Engine`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InferenceResponse {
    pub text: String,
    pub json: Option<Value>,
    pub usage: Usage,
    /// Cost from the tokens in `usage`, or the estimate when the service counted none.
    /// `None` when the price of the model is unknown.
    pub cost_microdollars: Option<u64>,
    pub endpoint_id: String,
    pub model_id: String,
    /// Model identifier reported by the service in the response, if present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answered_by: Option<String>,
    pub was_free: bool,
    pub stop_reason: String,
    pub decision_reason: String,
}

/// Streamed delta emitted during `infer_stream`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamChunk {
    Text(String),
    Reasoning(String),
}

/// Boxed future helper for object-safe `CustomBackend`.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Extension hook for non-HTTP backends (on-device OS models, CLI wrappers, test doubles).
pub trait CustomBackend: Send + Sync {
    fn id(&self) -> &str;
    fn is_free(&self) -> bool;
    fn is_local(&self) -> bool;
    fn models(&self) -> Vec<ModelInfo>;
    /// Optional concurrency cap for this backend (`None` means unbounded unless overridden).
    fn max_concurrency(&self) -> Option<usize> {
        None
    }
    fn infer<'a>(
        &'a self,
        model: &'a str,
        req: &'a InferenceRequest,
    ) -> BoxFuture<'a, Result<InferenceResponse, Error>>;
    /// Optional streaming hook; default calls `infer` and emits the full text as one chunk.
    fn infer_stream<'a>(
        &'a self,
        model: &'a str,
        req: &'a InferenceRequest,
        on_chunk: &'a mut (dyn FnMut(StreamChunk) + Send),
    ) -> BoxFuture<'a, Result<InferenceResponse, Error>> {
        let model = model.to_string();
        Box::pin(async move {
            let resp = self.infer(&model, req).await?;
            if !resp.text.is_empty() {
                on_chunk(StreamChunk::Text(resp.text.clone()));
            }
            Ok(resp)
        })
    }
}

/// Builds a shared `reqwest::Client` that never follows redirects so credentials cannot leak across hosts.
/// It uses the proxy that the environment names (`HTTP_PROXY` and the like), for every address: for
/// a server on this machine or a private network, use [`build_direct_http_client`].
pub fn build_http_client(timeout: Duration) -> reqwest::Client {
    http_client(timeout).build().expect("build HTTP client")
}

/// The same, but it never goes through a proxy, which would get to see the prompt and the key.
pub fn build_direct_http_client(timeout: Duration) -> reqwest::Client {
    http_client(timeout)
        .no_proxy()
        .build()
        .expect("build HTTP client")
}

fn http_client(timeout: Duration) -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .timeout(timeout)
        .redirect(reqwest::redirect::Policy::none())
        .dns_resolver(Arc::new(SystemNames))
}

/// Reads a body up to `most` bytes. False when there was more.
async fn read_up_to(
    resp: &mut reqwest::Response,
    body: &mut Vec<u8>,
    most: usize,
) -> Result<bool, reqwest::Error> {
    while let Some(part) = resp.chunk().await? {
        let room = most - body.len();
        if part.len() > room {
            body.extend_from_slice(&part[..room]);
            return Ok(false);
        }
        body.extend_from_slice(&part);
    }
    Ok(true)
}

/// What a server says beside an error: its beginning, or as much as came.
pub(crate) async fn read_error(mut resp: reqwest::Response) -> String {
    let mut body = Vec::new();
    let _ = read_up_to(&mut resp, &mut body, MAX_ERROR_BYTES).await;
    String::from_utf8_lossy(&body).into_owned()
}

/// A whole body, unless it is too large.
pub(crate) async fn read_body(
    endpoint: &str,
    during: &str,
    mut resp: reqwest::Response,
) -> Result<Vec<u8>, Error> {
    let mut body = Vec::new();
    match read_up_to(&mut resp, &mut body, MAX_ANSWER_BYTES).await {
        Ok(true) => Ok(body),
        Ok(false) => Err(too_large(endpoint)),
        Err(e) => Err(Error::network(endpoint, during, e)),
    }
}

/// A whole body as JSON.
pub(crate) async fn read_json(
    endpoint: &str,
    during: &str,
    resp: reqwest::Response,
) -> Result<Value, Error> {
    let body = read_body(endpoint, during, resp).await?;
    serde_json::from_slice(&body).map_err(|e| Error::Network {
        endpoint: endpoint.to_string(),
        message: format!("{during}{e}"),
        kind: NetworkKind::Other,
    })
}

fn too_large(endpoint: &str) -> Error {
    Error::Network {
        endpoint: endpoint.to_string(),
        message: format!("the answer is larger than {} MiB", MAX_ANSWER_BYTES >> 20),
        kind: NetworkKind::Other,
    }
}

/// The system's own name lookup, with a failure that can be told from others by its type.
struct SystemNames;

impl reqwest::dns::Resolve for SystemNames {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        Box::pin(async move {
            // The client puts the port in.
            match tokio::net::lookup_host((name.as_str(), 0)).await {
                Ok(found) => {
                    Ok(Box::new(found.collect::<Vec<_>>().into_iter()) as reqwest::dns::Addrs)
                }
                Err(e) => Err(NotResolved(e).into()),
            }
        })
    }
}

/// Result of a single wire attempt before routing/fallback.
pub(crate) struct WireOutcome {
    pub text: String,
    pub usage: Usage,
    pub stop_reason: String,
    /// What the endpoint said about a stop that was not a normal end.
    pub detail: String,
    /// Model identifier reported by the service in the response, if present.
    pub answered_by: Option<String>,
    /// Every model that worked on the answer, when the request let another one take over.
    /// `usage` is then the sum of them.
    pub attempts: Vec<Attempt>,
}

/// What one model did for an answer. The model is empty when the service did not name it.
pub(crate) struct Attempt {
    pub model: String,
    pub usage: Usage,
}

/// What the engine decides about a call, beside the request itself.
#[derive(Clone, Copy)]
pub(crate) struct CallRules {
    /// Use the base URL as it was given, without adding `/v1`.
    pub exact_base: bool,
    /// Let another model answer what this one declines.
    pub refusal_fallback: bool,
}

/// Executes a request against an HTTP endpoint. A server that refuses the request is asked again
/// with less: without the count of streamed tokens, with the schema in the prompt, without the
/// effort, without the refusal fallback, or with a smaller `max_tokens`. Each step is taken at
/// most once. A server that does not say what it refused loses every optional part at once, so
/// it gets at most two requests. One that names one part after the other gets at most six: the
/// first, one for each of the four optional parts that a chat endpoint can have in a stream (the
/// count, the schema, the switch for thinking and the effort), and one for a smaller
/// `max_tokens`. The other APIs have at most three such parts, so five.
pub(crate) async fn call_endpoint<'cb>(
    http: &reqwest::Client,
    endpoint: &EndpointConfig,
    key: Option<&Secret>,
    model_id: &str,
    req: &InferenceRequest,
    rules: CallRules,
    mut on_chunk: Option<&mut (dyn FnMut(StreamChunk) + Send + 'cb)>,
) -> Result<WireOutcome, Error> {
    let stream = on_chunk.is_some();
    let effort = effort_fields(endpoint, model_id, req.job.effort);
    let mut shape = Shape {
        max_tokens: req.max_tokens,
        strict_schema: req.json_schema.is_some(),
        stream,
        stream_usage: stream && matches!(endpoint.api, Api::OpenAiChat | Api::Google),
        thinking_switch: effort.iter().any(|(name, _)| *name == THINKING_SWITCH),
        effort: effort.iter().any(|(name, _)| *name != THINKING_SWITCH),
        refusal_fallback: rules.refusal_fallback && endpoint.api == Api::Anthropic,
    };
    let mut shrunk = false;

    loop {
        req.stop.check()?;
        let (url, body) = build_request(endpoint, model_id, req, shape, rules.exact_base);
        let mut rb = http.post(&url).json(&body);
        if let Some(secret) = key {
            rb = apply_auth(rb, endpoint.api, secret);
        }
        if shape.refusal_fallback {
            rb = rb.header("anthropic-beta", ANTHROPIC_FALLBACK_BETA);
        }

        let resp = tokio::select! {
            _ = req.stop.cancelled() => return Err(Error::Cancelled),
            res = rb.send() => res.map_err(|e| Error::network(&endpoint.id, "", e))?,
        };

        let status = resp.status();
        if status.is_success() {
            if stream {
                return read_stream(endpoint, resp, shape, &req.stop, on_chunk.as_deref_mut())
                    .await;
            }
            let payload: Value = tokio::select! {
                _ = req.stop.cancelled() => return Err(Error::Cancelled),
                res = read_json(&endpoint.id, "invalid JSON body: ", resp) => res?,
            };
            return Ok(parse_non_stream(
                endpoint.api,
                &payload,
                shape.refusal_fallback,
            ));
        }

        let retry_after_ms = resp
            .headers()
            .get(reqwest::header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| retry_after_ms(s, SystemTime::now()));
        let text = read_error(resp).await;
        let code = status.as_u16();

        if key_refused(endpoint.api, code, &text) {
            return Err(Error::Unauthorized {
                endpoint: endpoint.id.clone(),
                message: truncate(&text, MAX_ERROR_CHARS),
            });
        }
        if code == 404 {
            return Err(Error::ModelNotFound {
                endpoint: endpoint.id.clone(),
                model: model_id.to_string(),
                message: truncate(&text, MAX_ERROR_CHARS),
            });
        }
        if code == 429 {
            return Err(Error::RateLimited {
                endpoint: endpoint.id.clone(),
                message: truncate(&text, MAX_ERROR_CHARS),
                retry_after_ms,
            });
        }
        if code == 400 || code == 422 {
            if looks_like_context_error(&text) {
                if !shrunk && shape.max_tokens > 256 {
                    if let Some(fits) = compute_shrunk_max_tokens(&text, shape.max_tokens) {
                        shape.max_tokens = fits;
                        shrunk = true;
                        continue;
                    }
                }
                return Err(Error::ContextTooLarge {
                    endpoint: endpoint.id.clone(),
                    model: model_id.to_string(),
                    message: truncate(&text, MAX_ERROR_CHARS),
                    max_window: parse_context_window(&text),
                });
            }
            if shape.give_up(endpoint.api, &text) {
                continue;
            }
        }
        return Err(Error::Provider {
            endpoint: endpoint.id.clone(),
            status: code,
            message: truncate(&text, MAX_ERROR_CHARS),
        });
    }
}

/// The parts of a request that change when a server refuses it.
#[derive(Clone, Copy)]
struct Shape {
    max_tokens: u32,
    strict_schema: bool,
    stream: bool,
    /// Ask a chat endpoint to count the tokens of a stream, which it does not do by itself.
    stream_usage: bool,
    /// Tell the server whether the model thinks at all.
    thinking_switch: bool,
    /// Tell the model how hard to think.
    effort: bool,
    /// Let another model answer what this one declines.
    refusal_fallback: bool,
}

impl Shape {
    /// Takes out the optional parts that a refusal names, or all of them when it names none that
    /// were sent. False when there was nothing left to take out.
    fn give_up(&mut self, api: Api, refusal: &str) -> bool {
        let refusal = refusal.to_lowercase();
        let names = |words: &[&str]| words.iter().any(|w| refusal.contains(w));
        let schema_field = names(&[
            "json_schema",
            "response_format",
            "text.format",
            "output_config.format",
        ]);
        let schema = schema_field || names(&["schema"]);
        // On Anthropic the field around the effort holds the schema too, so the name of such a
        // field alone means the effort only when the refusal is not about the schema.
        let around_effort = match api {
            Api::Anthropic => names(&["output_config"]),
            Api::OpenAiResponses => names(&["reasoning"]),
            Api::OpenAiChat | Api::Google => false,
        };
        let effort = names(&["effort"])
            || (around_effort && !schema)
            || (names(&["thinking"]) && !names(&["enable_thinking"]));
        // Some families have their effort inside the field of the switch.
        let switch = names(&[THINKING_SWITCH, "thinking"]) || (effort && !self.effort);

        let drop_usage = self.stream_usage && names(&["stream_options"]);
        let drop_switch = self.thinking_switch && switch;
        let drop_effort = self.effort && effort;
        let drop_fallback = self.refusal_fallback && names(&["fallback"]);
        // Beside the count, the word alone means the schema that the request itself has to match.
        let drop_schema = self.strict_schema && (schema_field || (schema && !drop_usage));
        let unnamed = !(drop_schema || drop_usage || drop_switch || drop_effort || drop_fallback);
        let had_any = self.strict_schema
            || self.stream_usage
            || self.thinking_switch
            || self.effort
            || self.refusal_fallback;

        self.strict_schema &= !(drop_schema || unnamed);
        self.stream_usage &= !(drop_usage || unnamed);
        self.thinking_switch &= !(drop_switch || unnamed);
        self.effort &= !(drop_effort || unnamed);
        self.refusal_fallback &= !(drop_fallback || unnamed);
        had_any
    }
}

/// The fields that tell a model how hard to think: none, one, or on a chat endpoint also the
/// switch beside the effort.
fn effort_fields(
    endpoint: &EndpointConfig,
    model_id: &str,
    effort: Option<Effort>,
) -> Vec<(&'static str, Value)> {
    let Some(effort) = effort else {
        return Vec::new();
    };
    // Some models of both makers refuse to be told not to think, so `Off` leaves it to them.
    let level = match effort {
        Effort::Off => None,
        Effort::Low => Some("low"),
        Effort::Medium => Some("medium"),
        Effort::Max if takes_max_effort(model_id) => Some("max"),
        Effort::High | Effort::Max => Some("high"),
    };
    let inside = |name| {
        level
            .map(|l| (name, json!({ "effort": l })))
            .into_iter()
            .collect()
    };
    match endpoint.api {
        Api::Anthropic => inside("output_config"),
        Api::OpenAiResponses => inside("reasoning"),
        Api::OpenAiChat | Api::Google => {
            let quirks = quirks_for_model(model_id);
            let mapped = quirks.map_effort(effort);
            let word = mapped.map(|m| ("reasoning_effort", json!(m)));
            match quirks.thinking_style {
                ThinkingStyle::ReasoningEffort => word.into_iter().collect(),
                ThinkingStyle::ChatTemplateBool if endpoint.api == Api::OpenAiChat => {
                    let mut switch = json!({ "enable_thinking": effort != Effort::Off });
                    // A family that is known has the effort in its template. Any other server
                    // is told both, each in the field where it is most widely understood.
                    let known = quirks.family != "generic";
                    if let (true, Some(m)) = (known, mapped) {
                        switch["reasoning_effort"] = json!(m);
                    }
                    let mut fields = Vec::new();
                    // Self-hosted servers have this field, and OpenAI's own does not.
                    if !quirks.rejects_chat_template_kwargs && !is_openai(&endpoint.base_url) {
                        fields.push((THINKING_SWITCH, switch));
                    }
                    if !known {
                        fields.extend(word);
                    }
                    fields
                }
                _ => Vec::new(),
            }
        }
    }
}

/// True for OpenAI's own service, in any of its regions.
fn is_openai(base_url: &str) -> bool {
    reqwest::Url::parse(base_url).is_ok_and(|url| {
        url.host_str()
            .is_some_and(|h| h == "api.openai.com" || h.ends_with(".api.openai.com"))
    })
}

fn apply_auth(rb: reqwest::RequestBuilder, api: Api, secret: &Secret) -> reqwest::RequestBuilder {
    match api {
        Api::Anthropic => rb
            .header("x-api-key", secret.expose())
            .header("anthropic-version", ANTHROPIC_VERSION),
        _ => rb.bearer_auth(secret.expose()),
    }
}

fn shaped_system(system: &str, schema: Option<&Value>) -> String {
    match schema {
        Some(s) => {
            format!("{system}\n\nRespond with a single JSON object matching this schema:\n{s}")
        }
        None => system.to_string(),
    }
}

fn build_request(
    endpoint: &EndpointConfig,
    model_id: &str,
    req: &InferenceRequest,
    shape: Shape,
    exact_base: bool,
) -> (String, Value) {
    let Shape {
        max_tokens,
        strict_schema: use_strict_schema,
        stream,
        stream_usage,
        ..
    } = shape;
    let mut effort = effort_fields(endpoint, model_id, req.job.effort);
    effort.retain(|(name, _)| {
        if *name == THINKING_SWITCH {
            shape.thinking_switch
        } else {
            shape.effort
        }
    });
    let base = endpoint.api_base(exact_base);
    let quirks = quirks_for_model(model_id);
    let system_text = if req.json_schema.is_some() && !use_strict_schema {
        shaped_system(&req.system, req.json_schema.as_ref())
    } else {
        req.system.clone()
    };

    match endpoint.api {
        Api::OpenAiChat | Api::Google => {
            let mut msgs = Vec::with_capacity(req.messages.len() + 1);
            if !system_text.is_empty() {
                msgs.push(json!({ "role": "system", "content": system_text }));
            }
            for m in &req.messages {
                if m.pictures.is_empty() {
                    msgs.push(json!({ "role": m.role, "content": m.text }));
                } else {
                    let mut parts: Vec<Value> = m
                        .pictures
                        .iter()
                        .map(|p| {
                            json!({
                                "type": "image_url",
                                "image_url": {
                                    "url": format!("data:{};base64,{}", p.media_type, p.data)
                                }
                            })
                        })
                        .collect();
                    parts.push(json!({ "type": "text", "text": m.text }));
                    msgs.push(json!({ "role": m.role, "content": parts }));
                }
            }
            let mut body = json!({
                "model": model_id,
                "messages": msgs,
                "stream": stream,
            });
            if stream_usage {
                body["stream_options"] = json!({ "include_usage": true });
            }
            if max_tokens > 0 {
                // OpenAI's reasoning models refuse the old name, and other servers may not know
                // the new one.
                let limit = if is_openai(&endpoint.base_url) {
                    "max_completion_tokens"
                } else {
                    "max_tokens"
                };
                body[limit] = json!(max_tokens);
            }
            if let Some(schema) = &req.json_schema {
                if use_strict_schema && quirks.supports_strict_schema {
                    body["response_format"] = json!({
                        "type": "json_schema",
                        "json_schema": {
                            "name": "answer",
                            "strict": true,
                            "schema": schema
                        }
                    });
                }
            }
            for (name, value) in effort {
                body[name] = value;
            }
            (format!("{base}/chat/completions"), body)
        }
        Api::OpenAiResponses => {
            let input: Vec<Value> = req
                .messages
                .iter()
                .map(|m| {
                    // What the model said before is not input, so it goes back as plain text.
                    if m.role == Role::Assistant {
                        return json!({ "role": m.role, "content": m.text });
                    }
                    let mut content: Vec<Value> = m
                        .pictures
                        .iter()
                        .map(|p| {
                            json!({
                                "type": "input_image",
                                "image_url": format!("data:{};base64,{}", p.media_type, p.data)
                            })
                        })
                        .collect();
                    content.push(json!({ "type": "input_text", "text": m.text }));
                    json!({ "role": m.role, "content": content })
                })
                .collect();
            let mut body = json!({
                "model": model_id,
                "instructions": system_text,
                "input": input,
                "store": false,
                "stream": stream,
            });
            if max_tokens > 0 {
                body["max_output_tokens"] = json!(max_tokens);
            }
            if let Some(schema) = &req.json_schema {
                if use_strict_schema {
                    body["text"] = json!({
                        "format": {
                            "type": "json_schema",
                            "name": "answer",
                            "strict": true,
                            "schema": schema
                        }
                    });
                }
            }
            for (name, value) in effort {
                body[name] = value;
            }
            (format!("{base}/responses"), body)
        }
        Api::Anthropic => {
            let messages: Vec<Value> = req
                .messages
                .iter()
                .map(|m| {
                    let mut content: Vec<Value> = m
                        .pictures
                        .iter()
                        .map(|p| {
                            json!({
                                "type": "image",
                                "source": {
                                    "type": "base64",
                                    "media_type": p.media_type,
                                    "data": p.data
                                }
                            })
                        })
                        .collect();
                    content.push(json!({ "type": "text", "text": m.text }));
                    json!({ "role": m.role, "content": content })
                })
                .collect();
            let mut body = json!({
                "model": model_id,
                "max_tokens": if max_tokens > 0 { max_tokens } else { DEFAULT_MAX_TOKENS },
                "stream": stream,
                "messages": messages,
            });
            if !system_text.is_empty() {
                body["system"] = json!(system_text);
            }
            for (name, value) in effort {
                body[name] = value;
            }
            if let Some(schema) = &req.json_schema {
                if use_strict_schema {
                    // Beside the effort, when there is one.
                    body["output_config"]["format"] = json!({
                        "type": "json_schema",
                        "schema": schema
                    });
                }
            }
            if shape.refusal_fallback {
                body["fallbacks"] = json!("default");
            }
            (format!("{base}/messages"), body)
        }
    }
}

fn non_empty_str(v: &Value) -> Option<String> {
    v.as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

/// Takes over the counts that a `usage` object holds. A stream may give them in parts, and
/// each count is a total so far, so a later one replaces an earlier one.
fn read_usage(api: Api, usage: &mut Usage, v: &Value) {
    let (input, output, cached, reasoning) = match api {
        Api::OpenAiChat | Api::Google => (
            &v["prompt_tokens"],
            &v["completion_tokens"],
            &v["prompt_tokens_details"]["cached_tokens"],
            &v["completion_tokens_details"]["reasoning_tokens"],
        ),
        Api::OpenAiResponses => (
            &v["input_tokens"],
            &v["output_tokens"],
            &v["input_tokens_details"]["cached_tokens"],
            &v["output_tokens_details"]["reasoning_tokens"],
        ),
        Api::Anthropic => (
            &v["input_tokens"],
            &v["output_tokens"],
            &v["cache_read_input_tokens"],
            &Value::Null,
        ),
    };
    usage.input_tokens = input.as_u64().unwrap_or(usage.input_tokens);
    usage.output_tokens = output.as_u64().unwrap_or(usage.output_tokens);
    usage.cache_read_tokens = cached.as_u64().unwrap_or(usage.cache_read_tokens);
    if api == Api::Google {
        // Thinking is charged as output, but Google counts it only in the total.
        let beyond_input = v["total_tokens"]
            .as_u64()
            .unwrap_or(0)
            .saturating_sub(usage.input_tokens);
        usage.output_tokens = usage.output_tokens.max(beyond_input);
    }
    usage.reasoning_tokens = reasoning
        .as_u64()
        .map(|n| n as u32)
        .or(usage.reasoning_tokens);
}

/// Every model that worked on an answer. The usage beside this list counts only the model that
/// answered, so without the list the count is whole only if no model handed over to another.
fn read_attempts(
    iterations: &Value,
    handed_over: bool,
    answered_by: &Option<String>,
    usage: Usage,
) -> Vec<Attempt> {
    let listed: Vec<Attempt> = iterations
        .as_array()
        .into_iter()
        .flatten()
        .map(|i| {
            let mut usage = Usage::default();
            read_usage(Api::Anthropic, &mut usage, i);
            Attempt {
                model: i["model"].as_str().unwrap_or_default().to_string(),
                usage,
            }
        })
        .collect();
    if !listed.is_empty() {
        return listed;
    }
    if handed_over {
        return vec![Attempt {
            model: String::new(),
            usage,
        }];
    }
    answered_by
        .iter()
        .map(|by| Attempt {
            model: by.clone(),
            usage,
        })
        .collect()
}

fn sum_usage(attempts: &[Attempt]) -> Usage {
    attempts.iter().fold(Usage::default(), |sum, a| Usage {
        input_tokens: sum.input_tokens.saturating_add(a.usage.input_tokens),
        output_tokens: sum.output_tokens.saturating_add(a.usage.output_tokens),
        cache_read_tokens: sum
            .cache_read_tokens
            .saturating_add(a.usage.cache_read_tokens),
        reasoning_tokens: sum.reasoning_tokens,
    })
}

fn parse_non_stream(api: Api, payload: &Value, refusal_fallback: bool) -> WireOutcome {
    let mut usage = Usage::default();
    read_usage(api, &mut usage, &payload["usage"]);
    match api {
        Api::OpenAiChat | Api::Google => {
            let text = content_text(&payload["choices"][0]["message"]["content"]);
            let stop_reason = payload["choices"][0]["finish_reason"]
                .as_str()
                .unwrap_or("stop")
                .to_string();
            WireOutcome {
                text,
                usage,
                stop_reason,
                detail: error_detail(payload),
                answered_by: non_empty_str(&payload["model"]),
                attempts: Vec::new(),
            }
        }
        Api::OpenAiResponses => {
            let text = payload["output_text"]
                .as_str()
                .map(str::to_string)
                .unwrap_or_else(|| {
                    payload["output"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .flat_map(|item| item["content"].as_array().into_iter().flatten())
                        .filter_map(|c| c["text"].as_str())
                        .collect::<String>()
                });
            let refused = payload["output"]
                .as_array()
                .into_iter()
                .flatten()
                .flat_map(|item| item["content"].as_array().into_iter().flatten())
                .any(|c| c["type"] == "refusal");
            let stop_reason = if refused {
                "refusal".to_string()
            } else {
                responses_stop_reason(payload)
            };
            WireOutcome {
                text,
                usage,
                stop_reason,
                detail: error_detail(payload),
                answered_by: non_empty_str(&payload["model"])
                    .or_else(|| non_empty_str(&payload["response"]["model"])),
                attempts: Vec::new(),
            }
        }
        Api::Anthropic => {
            let text = payload["content"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|b| b["type"] == "text")
                .filter_map(|b| b["text"].as_str())
                .collect::<String>();
            let stop_reason = payload["stop_reason"]
                .as_str()
                .unwrap_or("end_turn")
                .to_string();
            let answered_by = non_empty_str(&payload["model"]);
            let mut attempts = Vec::new();
            if refusal_fallback {
                let handed_over = payload["content"]
                    .as_array()
                    .is_some_and(|all| all.iter().any(|b| b["type"] == "fallback"));
                let iterations = &payload["usage"]["iterations"];
                attempts = read_attempts(iterations, handed_over, &answered_by, usage);
            }
            if !attempts.is_empty() {
                usage = sum_usage(&attempts);
            }
            WireOutcome {
                text,
                usage,
                stop_reason,
                detail: error_detail(payload),
                answered_by,
                attempts,
            }
        }
    }
}

/// The text of a chat reply: a string, or a list of parts of which only the text ones count.
fn content_text(content: &Value) -> String {
    match content {
        Value::String(text) => text.clone(),
        Value::Array(parts) => parts
            .iter()
            .filter(|p| matches!(p["type"].as_str(), None | Some("text" | "output_text")))
            .filter_map(|p| p["text"].as_str())
            .collect(),
        _ => String::new(),
    }
}

/// Why a Responses API answer ended: its status, or the reason it is incomplete.
fn responses_stop_reason(response: &Value) -> String {
    response["incomplete_details"]["reason"]
        .as_str()
        .or(response["status"].as_str())
        .unwrap_or("completed")
        .to_string()
}

/// The error object of a payload or stream event as text, or nothing when there is none.
fn error_detail(v: &Value) -> String {
    match v.get("error") {
        Some(e) if !e.is_null() => truncate(&json!({ "error": e }).to_string(), MAX_ERROR_CHARS),
        _ => String::new(),
    }
}

/// True when an answer did not come to its own end, so structured output cannot be trusted.
fn stopped_early(reason: &str) -> bool {
    matches!(
        reason,
        "length"
            | "max_tokens"
            | "max_output_tokens"
            | "model_context_window_exceeded"
            | "incomplete"
            | "refusal"
            | "content_filter"
            | "failed"
            | "cancelled"
            | "schema_enforcement_failed"
    )
}

async fn read_stream<'cb>(
    endpoint: &EndpointConfig,
    resp: reqwest::Response,
    shape: Shape,
    stop: &StopHandle,
    mut on_chunk: Option<&mut (dyn FnMut(StreamChunk) + Send + 'cb)>,
) -> Result<WireOutcome, Error> {
    let api = endpoint.api;
    let mut stream = resp.bytes_stream();
    // Bytes, not text: a character may arrive in two chunks.
    let mut buf: Vec<u8> = Vec::new();
    // How much of it is known to hold no end of a line.
    let mut searched = 0;
    // The length of all text and thinking so far.
    let mut told = 0;
    let mut text = String::new();
    let mut usage = Usage::default();
    let mut stop_reason = "stop".to_string();
    let mut answered_by: Option<String> = None;
    // True once the caller has a part of the answer.
    let mut heard = false;
    // True once the endpoint has said why it stopped.
    let mut ended = false;
    // Which models worked on the answer, and whether one took over from another.
    let mut iterations = Value::Null;
    let mut handed_over = false;

    'read: loop {
        let next = tokio::select! {
            _ = stop.cancelled() => return Err(Error::Cancelled),
            item = stream.next() => item,
        };
        let Some(chunk_res) = next else {
            break;
        };
        let broken = |e: Error, heard: bool, usage: Usage| {
            if !heard {
                return e;
            }
            // No other model may begin a new answer, and what was counted so far is kept.
            Error::Stopped {
                endpoint: endpoint.id.clone(),
                reason: "unfinished".into(),
                message: e.to_string(),
                usage,
            }
        };
        let bytes =
            chunk_res.map_err(|e| broken(Error::network(&endpoint.id, "", e), heard, usage))?;
        buf.extend_from_slice(&bytes);

        while let Some(found) = buf[searched..].iter().position(|b| *b == b'\n') {
            let pos = searched + found;
            let line = String::from_utf8_lossy(&buf[..pos])
                .trim_end_matches('\r')
                .to_string();
            buf.drain(..=pos);
            searched = 0;
            let Some(data) = line.strip_prefix("data:").map(str::trim) else {
                continue;
            };
            if data == "[DONE]" {
                return Ok(WireOutcome {
                    text,
                    usage,
                    stop_reason,
                    detail: String::new(),
                    answered_by,
                    attempts: Vec::new(),
                });
            }
            let Ok(v) = serde_json::from_str::<Value>(data) else {
                continue;
            };
            // Every protocol can report a failure after the answer has begun.
            let failed = match v["type"].as_str() {
                Some("response.failed") => Some(error_detail(&v["response"])),
                Some("error") if v.get("error").is_none() => Some(truncate(data, MAX_ERROR_CHARS)),
                _ => Some(error_detail(&v)).filter(|d| !d.is_empty()),
            };
            if let Some(message) = failed {
                // The event of the failure may hold the count.
                let counted = if api == Api::OpenAiResponses {
                    &v["response"]["usage"]
                } else {
                    &v["usage"]
                };
                read_usage(api, &mut usage, counted);
                return Err(Error::Stopped {
                    endpoint: endpoint.id.clone(),
                    reason: "failed".into(),
                    message,
                    usage,
                });
            }
            match api {
                Api::OpenAiChat | Api::Google => {
                    if answered_by.is_none() {
                        answered_by = non_empty_str(&v["model"]);
                    }
                    if let Some(r) = v["choices"][0]["delta"]["reasoning_content"].as_str() {
                        if !r.is_empty() {
                            told += r.len();
                            heard = true;
                            if let Some(cb) = on_chunk.as_deref_mut() {
                                cb(StreamChunk::Reasoning(r.to_string()));
                            }
                        }
                    }
                    let d = content_text(&v["choices"][0]["delta"]["content"]);
                    if !d.is_empty() {
                        text.push_str(&d);
                        told += d.len();
                        heard = true;
                        if let Some(cb) = on_chunk.as_deref_mut() {
                            cb(StreamChunk::Text(d));
                        }
                    }
                    if let Some(fr) = v["choices"][0]["finish_reason"].as_str() {
                        ended = true;
                        stop_reason = fr.to_string();
                    }
                    read_usage(api, &mut usage, &v["usage"]);
                }
                Api::OpenAiResponses => match v["type"].as_str().unwrap_or_default() {
                    "response.created" => {
                        if answered_by.is_none() {
                            answered_by = non_empty_str(&v["response"]["model"]);
                        }
                    }
                    "response.output_text.delta" => {
                        if let Some(d) = v["delta"].as_str() {
                            text.push_str(d);
                            told += d.len();
                            heard = true;
                            if let Some(cb) = on_chunk.as_deref_mut() {
                                cb(StreamChunk::Text(d.to_string()));
                            }
                        }
                    }
                    "response.refusal.done" => {
                        ended = true;
                        stop_reason = "refusal".to_string();
                    }
                    "response.completed" | "response.incomplete" => {
                        if let Some(m) = non_empty_str(&v["response"]["model"]) {
                            answered_by = Some(m);
                        }
                        read_usage(api, &mut usage, &v["response"]["usage"]);
                        if stop_reason != "refusal" {
                            stop_reason = responses_stop_reason(&v["response"]);
                        }
                        return Ok(WireOutcome {
                            text,
                            usage,
                            stop_reason,
                            detail: String::new(),
                            answered_by,
                            attempts: Vec::new(),
                        });
                    }
                    _ => {}
                },
                Api::Anthropic => match v["type"].as_str().unwrap_or_default() {
                    "message_start" => {
                        if answered_by.is_none() {
                            answered_by = non_empty_str(&v["message"]["model"]);
                        }
                        read_usage(api, &mut usage, &v["message"]["usage"]);
                    }
                    "content_block_start" if v["content_block"]["type"] == "fallback" => {
                        // The model that declined may have been named already, and may have
                        // left an unfinished object behind. Plain text is continued.
                        handed_over = true;
                        answered_by =
                            non_empty_str(&v["content_block"]["to"]["model"]).or(answered_by);
                        if shape.strict_schema {
                            text.clear();
                        }
                    }
                    "content_block_delta" => {
                        if let Some(d) = v["delta"]["text"].as_str() {
                            text.push_str(d);
                            told += d.len();
                            heard = true;
                            if let Some(cb) = on_chunk.as_deref_mut() {
                                cb(StreamChunk::Text(d.to_string()));
                            }
                        }
                    }
                    "message_delta" => {
                        read_usage(api, &mut usage, &v["usage"]);
                        if v["usage"]["iterations"].is_array() {
                            iterations = v["usage"]["iterations"].clone();
                        }
                        if let Some(sr) = v["delta"]["stop_reason"].as_str() {
                            ended = true;
                            stop_reason = sr.to_string();
                        }
                    }
                    "message_stop" => {
                        ended = true;
                        break 'read;
                    }
                    _ => {}
                },
            }
        }
        searched = buf.len();
        if buf.len().max(told) > MAX_ANSWER_BYTES {
            return Err(broken(too_large(&endpoint.id), heard, usage));
        }
    }

    // Some chat servers close the stream without a last word. Google and the other two protocols
    // always send one, so without it the answer is only a part.
    if !ended && api != Api::OpenAiChat {
        return Err(Error::Stopped {
            endpoint: endpoint.id.clone(),
            reason: "unfinished".into(),
            message: "the stream closed before the answer ended".into(),
            usage,
        });
    }
    let mut attempts = Vec::new();
    if shape.refusal_fallback {
        attempts = read_attempts(&iterations, handed_over, &answered_by, usage);
    }
    if !attempts.is_empty() {
        usage = sum_usage(&attempts);
    }
    Ok(WireOutcome {
        text,
        usage,
        stop_reason,
        detail: String::new(),
        answered_by,
        attempts,
    })
}

pub(crate) fn finalize_response(
    outcome: WireOutcome,
    json_schema: Option<&Value>,
    endpoint_id: String,
    model_id: String,
    was_free: bool,
    cost_microdollars: Option<u64>,
    decision_reason: String,
) -> Result<InferenceResponse, Error> {
    let parsed_json = if json_schema.is_some() {
        // Say why there is no whole object, not only that there is none.
        if stopped_early(&outcome.stop_reason) {
            return Err(Error::Stopped {
                endpoint: endpoint_id,
                reason: outcome.stop_reason,
                message: outcome.detail,
                usage: outcome.usage,
            });
        }
        Some(extract_json(&outcome.text)?)
    } else {
        None
    };
    Ok(InferenceResponse {
        text: outcome.text,
        json: parsed_json,
        usage: outcome.usage,
        cost_microdollars,
        endpoint_id,
        model_id,
        answered_by: outcome.answered_by,
        was_free,
        stop_reason: outcome.stop_reason,
        decision_reason,
    })
}

/// A `Retry-After` header as milliseconds from `now`: a count of seconds, or a date in the one
/// format that HTTP still writes (`Wed, 21 Oct 2015 07:28:00 GMT`). A date in the past is no wait.
fn retry_after_ms(value: &str, now: SystemTime) -> Option<u64> {
    let value = value.trim();
    if let Ok(secs) = value.parse::<u64>() {
        return Some(secs.saturating_mul(1000));
    }
    let (_, date) = value.strip_suffix(" GMT")?.split_once(", ")?;
    let mut parts = date.split([' ', ':']);
    let day: u64 = parts.next()?.parse().ok()?;
    let name = parts.next()?;
    let month = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ]
    .iter()
    .position(|m| *m == name)?;
    let mut number = || parts.next()?.parse::<u64>().ok();
    let (year, hour, minute, second) = (number()?, number()?, number()?, number()?);
    if !(1970..=9999).contains(&year)
        || !(1..=31).contains(&day)
        || hour > 23
        || minute > 59
        || second > 60
    {
        return None;
    }
    let leap = |y: u64| y.is_multiple_of(4) && (!y.is_multiple_of(100) || y.is_multiple_of(400));
    let days = (1970..year)
        .map(|y| if leap(y) { 366 } else { 365 })
        .sum::<u64>()
        + [0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334][month]
        + u64::from(leap(year) && month > 1)
        + day
        - 1;
    let at = Duration::from_secs(((days * 24 + hour) * 60 + minute) * 60 + second);
    let wait = at.saturating_sub(now.duration_since(UNIX_EPOCH).ok()?);
    u64::try_from(wait.as_millis()).ok()
}

/// True when a service did not accept the key. Google answers a wrong or missing key with a
/// plain 400, and only its message tells that from a request it did not understand.
pub(crate) fn key_refused(api: Api, status: u16, text: &str) -> bool {
    matches!(status, 401 | 403) || (api == Api::Google && status == 400 && google_refuses_key(text))
}

/// Looks only at the reason and at how the message begins: further on, a message may repeat words
/// of the request.
fn google_refuses_key(text: &str) -> bool {
    let body: Value = serde_json::from_str(text).unwrap_or_default();
    // The error comes alone or as the only item of a list.
    let error = body.get(0).unwrap_or(&body)["error"].clone();
    let says = error["message"].as_str().unwrap_or_default();
    [
        "Please pass a valid API key",
        "Missing or invalid Authorization header",
        "API key not valid",
        "API key expired",
    ]
    .iter()
    .any(|known| says.starts_with(known))
        || error["details"]
            .as_array()
            .is_some_and(|all| all.iter().any(|d| d["reason"] == "API_KEY_INVALID"))
}

fn looks_like_context_error(text: &str) -> bool {
    let lower = text.to_lowercase();
    lower.contains("maximum context length")
        || lower.contains("context length exceeded")
        || lower.contains("prompt is too long")
        || lower.contains("too many tokens")
}

fn parse_context_window(text: &str) -> Option<u64> {
    // Matches patterns like "maximum context length is 8192 tokens".
    let lower = text.to_lowercase();
    for marker in [
        "maximum context length is ",
        "context length is ",
        "context window of ",
    ] {
        if let Some(rest) = lower.split(marker).nth(1) {
            let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
            if let Ok(n) = digits.parse::<u64>() {
                return Some(n);
            }
        }
    }
    None
}

fn compute_shrunk_max_tokens(text: &str, current_max: u32) -> Option<u32> {
    let window = parse_context_window(text)?;
    // Look for "has X tokens" or "your messages resulted in X tokens".
    let lower = text.to_lowercase();
    let input_tokens = ["your messages resulted in ", "request has ", "prompt has "]
        .iter()
        .find_map(|marker| {
            let rest = lower.split(marker).nth(1)?;
            let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
            digits.parse::<u64>().ok()
        })?;
    if input_tokens + 64 >= window {
        return None;
    }
    let available = (window - input_tokens).saturating_sub(32) as u32;
    if available < current_max && available >= 64 {
        Some(available)
    } else {
        None
    }
}

fn truncate(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        s.to_string()
    } else {
        s.chars().take(max_chars).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Not with a stand-in server, as the address itself decides here. Nothing is sent.
    #[test]
    fn openais_own_chat_endpoint_never_gets_the_switch_of_self_hosted_servers() {
        for (base_url, own) in [
            ("https://api.openai.com/v1", true),
            ("https://eu.api.openai.com/v1", true),
            ("http://127.0.0.1:8000/v1", false),
            ("https://api.openai.com.example.com/v1", false),
        ] {
            let endpoint: EndpointConfig = serde_json::from_value(json!({
                "id": "e", "name": "e", "api": "open_ai_chat", "base_url": base_url
            }))
            .expect("endpoint");
            let names = |model: &str, effort| -> Vec<&str> {
                effort_fields(&endpoint, model, Some(effort))
                    .iter()
                    .map(|(name, _)| *name)
                    .collect()
            };
            for model in ["gpt-x", "unheard-of"] {
                let both = if own {
                    vec!["reasoning_effort"]
                } else {
                    vec![THINKING_SWITCH, "reasoning_effort"]
                };
                assert_eq!(names(model, Effort::High), both, "{base_url} {model}");
            }
            for (model, effort) in [
                ("gpt-x", Effort::Off),
                ("qwen-x", Effort::Off),
                ("qwen-x", Effort::Max),
            ] {
                let switch = if own { vec![] } else { vec![THINKING_SWITCH] };
                assert_eq!(names(model, effort), switch, "{base_url} {model}");
            }
        }
    }

    /// The body of a first request, with a limit of 50 tokens.
    fn body(api: &str, base_url: &str, req: &InferenceRequest) -> Value {
        let endpoint: EndpointConfig = serde_json::from_value(json!({
            "id": "e", "name": "e", "api": api, "base_url": base_url
        }))
        .expect("endpoint");
        let shape = Shape {
            max_tokens: 50,
            strict_schema: false,
            stream: false,
            stream_usage: false,
            thinking_switch: false,
            effort: false,
            refusal_fallback: false,
        };
        build_request(&endpoint, "m", req, shape, false).1
    }

    #[test]
    fn openais_own_chat_endpoint_gets_the_limit_by_its_new_name() {
        let req = InferenceRequest::new("hi");
        for (base_url, name, other) in [
            (
                "https://api.openai.com/v1",
                "max_completion_tokens",
                "max_tokens",
            ),
            (
                "https://eu.api.openai.com/v1",
                "max_completion_tokens",
                "max_tokens",
            ),
            (
                "http://127.0.0.1:8000/v1",
                "max_tokens",
                "max_completion_tokens",
            ),
            (
                "https://openrouter.ai/api/v1",
                "max_tokens",
                "max_completion_tokens",
            ),
        ] {
            let body = body("openai_chat", base_url, &req);
            assert_eq!(body[name], 50, "{base_url}");
            assert!(body.get(other).is_none(), "{base_url}");
        }
    }

    #[test]
    fn the_responses_api_gets_earlier_answers_as_plain_text() {
        let mut req = InferenceRequest::new("My cat is called Biscuit.");
        req.messages.push(Message::assistant("Lovely!"));
        req.messages.push(Message::user("What is it called?"));
        let said =
            |text| json!({ "role": "user", "content": [{ "type": "input_text", "text": text }] });
        assert_eq!(
            body("openai_responses", "https://api.openai.com/v1", &req)["input"],
            json!([
                said("My cat is called Biscuit."),
                { "role": "assistant", "content": "Lovely!" },
                said("What is it called?"),
            ])
        );
    }

    #[test]
    fn a_wait_is_read_from_seconds_and_from_a_date() {
        let at = |secs| UNIX_EPOCH + Duration::from_secs(secs);
        let date = "Wed, 21 Oct 2015 07:28:00 GMT";
        for (value, now, wait) in [
            ("7", 0, Some(7000)),
            (" 30 ", 0, Some(30_000)),
            ("99999999999999999999", 0, None),
            ("18446744073709551615", 0, Some(u64::MAX)),
            (date, 1_445_412_480 - 12, Some(12_000)),
            (date, 1_445_412_480, Some(0)),
            (date, 1_445_412_480 + 5, Some(0)),
            // The last day of a leap year, a leap day and the day after one.
            ("Thu, 31 Dec 2026 23:59:59 GMT", 1_798_761_599, Some(0)),
            (
                "Tue, 29 Feb 2028 00:00:00 GMT",
                1_835_395_200 - 1,
                Some(1000),
            ),
            (
                "Wed, 01 Mar 2028 00:00:00 GMT",
                1_835_395_200,
                Some(86_400_000),
            ),
            ("soon", 0, None),
            ("", 0, None),
            ("Wed, 21 Oct 2015 07:28:00", 0, None),
            ("Wed, 21 Okt 2015 07:28:00 GMT", 0, None),
            ("Wed, 99 Oct 2015 07:28:00 GMT", 0, None),
            ("Wed, 21 Oct 2015 07:28 GMT", 0, None),
        ] {
            assert_eq!(retry_after_ms(value, at(now)), wait, "{value}");
        }
    }
}
