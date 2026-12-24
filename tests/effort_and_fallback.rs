//! What a caller asks for reaches each API in its own words, a server that refuses a part of it
//! loses only that part, and an answer of two models costs what both of them cost.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex, OnceLock};

use kamiai::{
    Api, Budget, Effort, EndpointConfig, Engine, Error, InferenceRequest, InferenceResponse,
    MemorySecretStore, ModelInfo, SpendPolicy, StreamChunk, Target,
};
use serde_json::{json, Value};

/// Head and JSON body of every request a server got.
type Seen = Arc<Mutex<Vec<(String, Value)>>>;

/// Answers each request with what `answer` returns for its place in the row and its body.
fn serve(answer: impl Fn(usize, &Value) -> (u16, String) + Send + 'static) -> (String, Seen) {
    let door = TcpListener::bind("127.0.0.1:0").expect("bind");
    let base = format!("http://{}/v1", door.local_addr().expect("addr"));
    let seen = Seen::default();
    let kept = seen.clone();
    std::thread::spawn(move || {
        for (i, c) in door.incoming().enumerate() {
            let mut c = BufReader::new(c.expect("connection"));
            let mut head = String::new();
            while !head.ends_with("\r\n\r\n") && c.read_line(&mut head).unwrap_or(0) > 0 {}
            let head = head.to_lowercase();
            let long = head
                .lines()
                .find_map(|l| l.strip_prefix("content-length:")?.trim().parse().ok())
                .unwrap_or(0);
            let mut body = vec![0; long];
            c.read_exact(&mut body).expect("body");
            let body = serde_json::from_slice(&body).unwrap_or(Value::Null);
            let (status, out) = answer(i, &body);
            kept.lock().expect("lock").push((head, body));
            let _ = write!(
                c.get_mut(),
                "HTTP/1.1 {status} X\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{out}",
                out.len()
            );
        }
    });
    (base, seen)
}

fn events(all: &[Value]) -> String {
    all.iter().map(|v| format!("data: {v}\n\n")).collect()
}

/// A whole answer in the words of an API: a JSON object, so that it fits a schema too.
fn good(api: Api, stream: bool) -> (u16, String) {
    let text = "{\"a\":1}";
    let out = match (api, stream) {
        (Api::OpenAiChat | Api::Google, false) => {
            json!({ "choices": [{ "message": { "content": text }, "finish_reason": "stop" }] })
                .to_string()
        }
        (Api::OpenAiChat | Api::Google, true) => events(&[
            json!({ "choices": [{ "delta": { "content": text }, "finish_reason": "stop" }] }),
        ]),
        (Api::OpenAiResponses, false) => {
            json!({ "status": "completed", "output_text": text }).to_string()
        }
        (Api::OpenAiResponses, true) => events(&[
            json!({ "type": "response.output_text.delta", "delta": text }),
            json!({ "type": "response.completed", "response": { "status": "completed" } }),
        ]),
        (Api::Anthropic, false) => {
            json!({ "content": [{ "type": "text", "text": text }], "stop_reason": "end_turn" })
                .to_string()
        }
        (Api::Anthropic, true) => events(&[
            json!({ "type": "content_block_delta", "delta": { "text": text } }),
            json!({ "type": "message_delta", "delta": { "stop_reason": "end_turn" } }),
            json!({ "type": "message_stop" }),
        ]),
    };
    (200, out)
}

/// Dollars per million tokens in and out.
fn priced(id: &str, input: f64, output: f64) -> ModelInfo {
    let mut m = ModelInfo::unknown(id);
    m.input_per_mtok = Some(input);
    m.output_per_mtok = Some(output);
    m
}

fn engine(api: Api, base_url: &str, models: Vec<ModelInfo>, free: bool) -> Engine {
    let secrets = Arc::new(MemorySecretStore::new());
    secrets.insert("e", "k");
    Engine::builder()
        .secrets(secrets)
        .endpoint(EndpointConfig {
            id: "e".into(),
            name: "e".into(),
            api,
            base_url: base_url.into(),
            key_service: Some("e".into()),
            free,
            locality_override: None,
            static_models: models,
            dynamic_models: false,
            connect_timeout_ms: 1000,
            max_concurrency: None,
        })
        .build()
}

fn ask(max_tokens: u32, effort: Option<Effort>, schema: bool, fallback: bool) -> InferenceRequest {
    let mut r = InferenceRequest::new("hi");
    r.max_tokens = max_tokens;
    r.job.effort = effort;
    r.json_schema = schema.then(|| json!({ "type": "object" }));
    r.refusal_fallback = fallback;
    r.policy.spend = SpendPolicy::Unrestricted;
    r
}

/// Asks, streamed or not, and gives back what a caller of a stream heard too.
async fn run(
    e: &Engine,
    r: &InferenceRequest,
    stream: bool,
) -> (String, Result<InferenceResponse, Error>) {
    let mut heard = String::new();
    let end = if stream {
        e.infer_stream(r, &mut |c| {
            if let StreamChunk::Text(t) = c {
                heard += &t;
            }
        })
        .await
    } else {
        e.infer(r).await
    };
    (heard, end)
}

/// The whole body of a request that asks for nothing special.
fn plain(api: Api, model: &str, stream: bool) -> Value {
    match api {
        Api::OpenAiChat | Api::Google => {
            let mut body = json!({
                "model": model,
                "messages": [{ "role": "user", "content": "hi" }],
                "stream": stream,
                "max_tokens": 100,
            });
            if stream {
                body["stream_options"] = json!({ "include_usage": true });
            }
            body
        }
        Api::OpenAiResponses => json!({
            "model": model,
            "instructions": "",
            "input": [{ "role": "user", "content": [{ "type": "input_text", "text": "hi" }] }],
            "store": false,
            "stream": stream,
            "max_output_tokens": 100,
        }),
        Api::Anthropic => json!({
            "model": model,
            "max_tokens": 100,
            "stream": stream,
            "messages": [{ "role": "user", "content": [{ "type": "text", "text": "hi" }] }],
        }),
    }
}

/// Puts the fields of `more` into `body`.
fn with(mut body: Value, more: &Value) -> Value {
    for (name, value) in more.as_object().expect("object") {
        body[name] = value.clone();
    }
    body
}

fn without(mut body: Value, names: &[&str]) -> Value {
    for name in names {
        body.as_object_mut()
            .expect("object")
            .remove(*name)
            .expect("was there");
    }
    body
}

#[tokio::test]
async fn an_effort_reaches_each_api_in_its_own_words() {
    let claude = |e: &str| json!({ "output_config": { "effort": e } });
    let gpt = |e: &str| json!({ "reasoning": { "effort": e } });
    let word = |e: &str| json!({ "reasoning_effort": e });
    let think = |on: bool| json!({ "chat_template_kwargs": { "enable_thinking": on } });
    let both = |e: &str| with(think(true), &word(e));
    let (off, low, medium, high, max) = (
        Some(Effort::Off),
        Some(Effort::Low),
        Some(Effort::Medium),
        Some(Effort::High),
        Some(Effort::Max),
    );
    let nothing = || json!({});
    let cases = [
        (Api::Anthropic, "claude-opus-5-5", None, nothing()),
        (Api::Anthropic, "claude-opus-5-5", off, nothing()),
        (Api::Anthropic, "claude-opus-5-5", low, claude("low")),
        (Api::Anthropic, "claude-opus-5-5", medium, claude("medium")),
        (Api::Anthropic, "claude-opus-5-5", high, claude("high")),
        (Api::Anthropic, "claude-opus-5-5", max, claude("max")),
        (Api::Anthropic, "claude-sonnet-4-6", max, claude("max")),
        (Api::Anthropic, "claude-mythos-preview", max, claude("max")),
        (
            Api::Anthropic,
            "claude-opus-4-5-20251101",
            max,
            claude("high"),
        ),
        (
            Api::Anthropic,
            "claude-opus-4-20250514",
            max,
            claude("high"),
        ),
        (Api::OpenAiResponses, "gpt-5.6", None, nothing()),
        (Api::OpenAiResponses, "gpt-5.6", off, nothing()),
        (Api::OpenAiResponses, "gpt-5.6", low, gpt("low")),
        (Api::OpenAiResponses, "gpt-5.6", medium, gpt("medium")),
        (Api::OpenAiResponses, "gpt-5.6", high, gpt("high")),
        (Api::OpenAiResponses, "gpt-5.6", max, gpt("max")),
        (Api::OpenAiResponses, "gpt-6-luna", max, gpt("max")),
        (Api::OpenAiResponses, "gpt-5.5", max, gpt("high")),
        (Api::OpenAiResponses, "gpt-5-2025-08-07", max, gpt("high")),
        (Api::OpenAiResponses, "gpt-4o-2024-08-06", max, gpt("high")),
        (Api::Google, "gemini-4-neon", None, nothing()),
        (Api::Google, "gemini-4-neon", off, word("low")),
        (Api::Google, "gemini-4-neon", low, word("low")),
        (Api::Google, "gemini-4-neon", medium, word("medium")),
        (Api::Google, "gemini-4-neon", high, word("high")),
        (Api::Google, "gemini-4-neon", max, word("high")),
        (Api::Google, "gemini-2.5-flash-lite", off, word("none")),
        // No Gemini, and no server of one's own either.
        (Api::Google, "unheard-of", high, nothing()),
        (Api::OpenAiChat, "unheard-of", None, nothing()),
        (Api::OpenAiChat, "unheard-of", off, think(false)),
        (Api::OpenAiChat, "unheard-of", low, both("low")),
        (Api::OpenAiChat, "unheard-of", medium, both("medium")),
        (Api::OpenAiChat, "unheard-of", high, both("high")),
        (Api::OpenAiChat, "unheard-of", max, both("high")),
        // The families that were known before are asked as before.
        (Api::OpenAiChat, "qwen-x", off, think(false)),
        (
            Api::OpenAiChat,
            "qwen-x",
            low,
            json!({ "chat_template_kwargs": { "enable_thinking": true, "reasoning_effort": "low" } }),
        ),
        (Api::OpenAiChat, "mistral-x", medium, word("high")),
        (Api::OpenAiChat, "claude-x", high, nothing()),
    ];
    for (api, model, effort, more) in cases {
        for stream in [false, true] {
            let (base, seen) = serve(move |_, _| good(api, stream));
            let e = engine(api, &base, vec![ModelInfo::unknown(model)], true);
            run(&e, &ask(100, effort, false, false), stream)
                .await
                .1
                .expect("answer");
            let seen = seen.lock().expect("lock");
            assert_eq!(seen.len(), 1);
            assert_eq!(
                seen[0].1,
                with(plain(api, model, stream), &more),
                "{model} {effort:?}"
            );
        }
    }
}

const MODELS: [(Api, &str); 3] = [
    (Api::Anthropic, "claude-opus-5-5"),
    (Api::OpenAiResponses, "gpt-5.6"),
    (Api::OpenAiChat, "unheard-of"),
];

/// Everything optional that a request can hold.
fn everything(api: Api) -> Value {
    let schema = json!({ "type": "object" });
    match api {
        Api::Anthropic => json!({
            "output_config": { "effort": "high", "format": { "type": "json_schema", "schema": schema } },
            "fallbacks": "default",
        }),
        Api::OpenAiResponses => json!({
            "reasoning": { "effort": "high" },
            "text": { "format": { "type": "json_schema", "name": "answer", "strict": true, "schema": schema } },
        }),
        _ => json!({
            "chat_template_kwargs": { "enable_thinking": true },
            "reasoning_effort": "high",
            "response_format": { "type": "json_schema", "json_schema": { "name": "answer", "strict": true, "schema": schema } },
        }),
    }
}

/// Moves the schema from its own field into the words, as a server without one is asked.
fn schema_in_words(api: Api, mut body: Value) -> Value {
    let system =
        "\n\nRespond with a single JSON object matching this schema:\n{\"type\":\"object\"}";
    match api {
        Api::Anthropic => {
            body["system"] = json!(system);
            body["output_config"]
                .as_object_mut()
                .expect("object")
                .remove("format")
                .expect("was there");
            if body["output_config"] == json!({}) {
                return without(body, &["output_config"]);
            }
            body
        }
        Api::OpenAiResponses => {
            body["instructions"] = json!(system);
            without(body, &["text"])
        }
        _ => {
            body["messages"] = json!([{ "role": "system", "content": system }, { "role": "user", "content": "hi" }]);
            without(body, &["response_format"])
        }
    }
}

/// What is left when a server refuses the effort. The switch for thinking is a part of its own.
fn effort_gone(api: Api, mut body: Value) -> Value {
    match api {
        Api::Anthropic => {
            body["output_config"]
                .as_object_mut()
                .expect("object")
                .remove("effort")
                .expect("was there");
            body
        }
        Api::OpenAiResponses => without(body, &["reasoning"]),
        _ => without(body, &["reasoning_effort"]),
    }
}

/// Asks for everything and refuses with each of `words` in turn. Gives back the bodies.
async fn refused(
    api: Api,
    model: &str,
    stream: bool,
    words: &'static [&'static str],
) -> Vec<Value> {
    let (base, seen) = serve(move |i, _| match words.get(i) {
        Some(w) => (if i % 2 == 0 { 400 } else { 422 }, (*w).to_string()),
        None => good(api, stream),
    });
    let e = engine(api, &base, vec![ModelInfo::unknown(model)], true);
    let r = run(&e, &ask(100, Some(Effort::High), true, true), stream)
        .await
        .1
        .expect("answer");
    assert_eq!(r.json, Some(json!({ "a": 1 })));
    let seen = seen.lock().expect("lock");
    // The beta goes along with its field, and only with it.
    for (head, body) in seen.iter() {
        let beta = head.contains("anthropic-beta: server-side-fallback-2026-07-01\r\n");
        assert_eq!(beta, body.get("fallbacks").is_some());
        assert_eq!(head.contains("anthropic-beta"), beta);
    }
    let bodies: Vec<Value> = seen.iter().map(|(_, body)| body.clone()).collect();
    assert_eq!(bodies[0], with(plain(api, model, stream), &everything(api)));
    bodies
}

#[tokio::test]
async fn a_server_that_names_one_part_loses_only_that() {
    for stream in [false, true] {
        for (api, model) in MODELS {
            let words: &[&[&str]] = match api {
                Api::Anthropic => &[
                    &["This model does not support the effort parameter."],
                    &["output_config: Extra inputs are not permitted"],
                ],
                Api::OpenAiResponses => &[
                    &["Unsupported parameter: 'reasoning.effort' is not supported with this model."],
                    &["unknown field reasoning"],
                ],
                _ => &[&["reasoning_effort is not supported"], &["REASONING_EFFORT: extra field"]],
            };
            for w in words {
                let sent = refused(api, model, stream, w).await;
                assert_eq!(sent.len(), 2);
                assert_eq!(sent[1], effort_gone(api, sent[0].clone()), "{w:?}");
            }

            let sent = refused(api, model, stream, &["the schema is not supported"]).await;
            assert_eq!(sent.len(), 2);
            assert_eq!(sent[1], schema_in_words(api, sent[0].clone()));
        }

        // On Anthropic both are in one field, so its whole name decides.
        let (api, model) = MODELS[0];
        let sent = refused(api, model, stream, &["output_config.format: not supported"]).await;
        assert_eq!(
            (sent.len(), &sent[1]),
            (2, &schema_in_words(api, sent[0].clone()))
        );

        let sent = refused(
            api,
            model,
            stream,
            &["fallbacks: Extra inputs are not permitted"],
        )
        .await;
        assert_eq!(
            (sent.len(), &sent[1]),
            (2, &without(sent[0].clone(), &["fallbacks"]))
        );
    }

    let (api, model) = MODELS[2];
    for stream in [false, true] {
        for words in [
            &["chat_template_kwargs is not supported"],
            &["CHAT_TEMPLATE_KWARGS: extra field"],
            &["unknown key enable_thinking"],
        ] {
            let sent = refused(api, model, stream, words).await;
            assert_eq!(
                (sent.len(), &sent[1]),
                (2, &without(sent[0].clone(), &["chat_template_kwargs"]))
            );
        }
        // A server that takes neither loses them one after the other, or both when it names both.
        let neither = |b: &Value| without(b.clone(), &["chat_template_kwargs", "reasoning_effort"]);
        let sent = refused(
            api,
            model,
            stream,
            &["no chat_template_kwargs", "no reasoning_effort"],
        )
        .await;
        assert_eq!((sent.len(), &sent[2]), (3, &neither(&sent[0])));
        let sent = refused(
            api,
            model,
            stream,
            &["no chat_template_kwargs, no reasoning_effort"],
        )
        .await;
        assert_eq!((sent.len(), &sent[1]), (2, &neither(&sent[0])));
    }
    let sent = refused(api, model, true, &["unknown field stream_options"]).await;
    assert_eq!(
        (sent.len(), &sent[1]),
        (2, &without(sent[0].clone(), &["stream_options"]))
    );
}

/// A server may speak of the schema of the request itself when it refuses the count.
#[tokio::test]
async fn the_word_schema_beside_the_count_does_not_cost_the_schema() {
    for word in [
        "Request does not match the schema: unknown field `stream_options`",
        "stream_options: not in the schema",
    ] {
        let words: &'static [&'static str] = Box::leak(Box::new([word]));
        let sent = refused(Api::OpenAiChat, "unheard-of", true, words).await;
        assert_eq!(
            (sent.len(), &sent[1]),
            (2, &without(sent[0].clone(), &["stream_options"]))
        );
    }
}

#[tokio::test]
async fn gemini_is_asked_without_an_effort_that_it_refuses() {
    for (words, stream) in [
        ("reasoning_effort: Unknown name", false),
        ("Thinking level is not supported for this model.", true),
    ] {
        let (base, seen) = serve(move |i, _| {
            if i == 0 {
                (400, words.into())
            } else {
                good(Api::Google, stream)
            }
        });
        let e = engine(
            Api::Google,
            &base,
            vec![ModelInfo::unknown("gemini-x")],
            true,
        );
        run(&e, &ask(100, Some(Effort::Low), false, false), stream)
            .await
            .1
            .expect("answer");
        let seen = seen.lock().expect("lock");
        let first = with(
            plain(Api::Google, "gemini-x", stream),
            &json!({ "reasoning_effort": "low" }),
        );
        assert_eq!(
            (seen.len(), &seen[0].1, &seen[1].1),
            (2, &first, &plain(Api::Google, "gemini-x", stream))
        );
    }
}

#[tokio::test]
async fn an_effort_inside_the_switch_is_left_out_with_it() {
    for stream in [false, true] {
        let (base, seen) = serve(move |i, _| {
            if i == 0 {
                (400, "reasoning_effort: no".into())
            } else {
                good(Api::OpenAiChat, stream)
            }
        });
        let e = engine(
            Api::OpenAiChat,
            &base,
            vec![ModelInfo::unknown("qwen-x")],
            true,
        );
        run(&e, &ask(100, Some(Effort::Low), false, false), stream)
            .await
            .1
            .expect("answer");
        let seen = seen.lock().expect("lock");
        assert_eq!(seen[0].1["chat_template_kwargs"]["reasoning_effort"], "low");
        assert_eq!(
            (seen.len(), &seen[1].1),
            (2, &plain(Api::OpenAiChat, "qwen-x", stream))
        );
    }
}

#[tokio::test]
async fn two_steps_back_can_be_taken_together_or_one_after_the_other() {
    for stream in [false, true] {
        for (api, model) in MODELS {
            let both = |b: Value| schema_in_words(api, effort_gone(api, b));
            let sent = refused(api, model, stream, &["no effort", "no schema"]).await;
            assert_eq!(sent.len(), 3);
            assert_eq!(sent[1], effort_gone(api, sent[0].clone()));
            assert_eq!(sent[2], both(sent[0].clone()));

            let sent = refused(api, model, stream, &["neither effort nor schema"]).await;
            assert_eq!(sent.len(), 2);
            assert_eq!(sent[1], both(sent[0].clone()));
        }
    }
}

#[tokio::test]
async fn a_server_that_does_not_say_what_it_refused_gets_two_requests() {
    for stream in [false, true] {
        for (api, model) in MODELS {
            let sent = refused(api, model, stream, &["bad request"]).await;
            assert_eq!(sent.len(), 2);
            // Every optional part is gone at once.
            let mut bare = schema_in_words(api, effort_gone(api, sent[0].clone()));
            if api == Api::Anthropic {
                bare = without(bare, &["fallbacks"]);
            }
            if api == Api::OpenAiChat {
                bare = without(bare, &["chat_template_kwargs"]);
            }
            if api == Api::OpenAiChat && stream {
                bare = without(bare, &["stream_options"]);
            }
            assert_eq!(sent[1], bare);

            // And one that goes on refusing is not asked a third time.
            let (base, seen) = serve(|_, _| (400, "bad request".into()));
            let e = engine(api, &base, vec![ModelInfo::unknown(model)], true);
            let end = run(&e, &ask(100, Some(Effort::High), true, true), stream)
                .await
                .1;
            assert!(
                matches!(end, Err(Error::Provider { status: 400, .. })),
                "{end:?}"
            );
            assert_eq!(seen.lock().expect("lock").len(), 2);
        }
    }

    // With nothing optional in it, a request is not sent again at all. Nor is one with a bad key.
    for (status, effort) in [
        (400, None),
        (401, Some(Effort::High)),
        (403, Some(Effort::High)),
    ] {
        let (base, seen) = serve(move |_, _| (status, "no effort".into()));
        let e = engine(Api::OpenAiChat, &base, vec![ModelInfo::unknown("m")], true);
        run(&e, &ask(100, effort, false, false), false)
            .await
            .1
            .expect_err("refused");
        assert_eq!(seen.lock().expect("lock").len(), 1);
    }
}

#[tokio::test]
async fn a_refused_key_ends_the_call_before_any_step_back() {
    // A 400 that is about the key, though it names parts of the request too.
    let words = json!([{ "error": { "code": 400, "message": "API key not valid. (reasoning_effort, response_format)" } }]).to_string();
    for stream in [false, true] {
        let words = words.clone();
        let (base, seen) = serve(move |_, _| (400, words.clone()));
        let e = engine(
            Api::Google,
            &base,
            vec![ModelInfo::unknown("gemini-x")],
            true,
        );
        let end = run(&e, &ask(100, Some(Effort::High), true, false), stream)
            .await
            .1;
        assert!(matches!(end, Err(Error::Unauthorized { .. })), "{end:?}");
        let seen = seen.lock().expect("lock");
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].1["reasoning_effort"], "high");
        assert_eq!(seen[0].1["response_format"]["type"], "json_schema");
    }
}

#[tokio::test]
async fn one_call_makes_at_most_six_requests() {
    const TIGHT: &str = "This model's maximum context length is 4096 tokens. However, your messages resulted in 1000 tokens.";
    type Case = (Api, &'static str, bool, usize, &'static [&'static str]);
    let cases: [Case; 5] = [
        (
            Api::OpenAiChat,
            "unheard-of",
            true,
            6,
            &[
                "stream_options",
                "schema",
                TIGHT,
                "chat_template_kwargs",
                "reasoning_effort",
            ],
        ),
        (
            Api::OpenAiChat,
            "unheard-of",
            false,
            5,
            &["schema", TIGHT, "reasoning_effort", "chat_template_kwargs"],
        ),
        (
            Api::Anthropic,
            "claude-opus-5-5",
            true,
            5,
            &["fallbacks", "schema", TIGHT, "effort"],
        ),
        (
            Api::Anthropic,
            "claude-opus-5-5",
            false,
            5,
            &["effort", TIGHT, "fallbacks", "schema"],
        ),
        (
            Api::OpenAiResponses,
            "gpt-5.6",
            true,
            4,
            &["reasoning", "schema", TIGHT, "effort"],
        ),
    ];
    for (api, model, stream, most, words) in cases {
        // One that gives in at last, and one that never does and names the same parts again.
        for gives_in in [true, false] {
            let (base, seen) = serve(move |i, _| {
                if gives_in && i + 1 == most {
                    return good(api, stream);
                }
                (400, words[i % words.len()].to_string())
            });
            let e = engine(api, &base, vec![ModelInfo::unknown(model)], true);
            let end = run(&e, &ask(3800, Some(Effort::High), true, true), stream)
                .await
                .1;
            assert_eq!(end.is_ok(), gives_in, "{end:?}");
            assert_eq!(seen.lock().expect("lock").len(), most, "{api:?} {stream}");
        }
    }
}

#[tokio::test]
async fn another_model_may_answer_only_where_the_caller_said_so() {
    for stream in [false, true] {
        for (api, model) in MODELS {
            for on in [false, true] {
                let (base, seen) = serve(move |_, _| good(api, stream));
                let e = engine(api, &base, vec![ModelInfo::unknown(model)], true);
                run(&e, &ask(100, None, false, on), stream)
                    .await
                    .1
                    .expect("answer");
                let seen = seen.lock().expect("lock");
                let sent = on && api == Api::Anthropic;
                let more = if sent {
                    json!({ "fallbacks": "default" })
                } else {
                    json!({})
                };
                assert_eq!(seen[0].1, with(plain(api, model, stream), &more));
                assert_eq!(
                    seen[0]
                        .0
                        .contains("anthropic-beta: server-side-fallback-2026-07-01\r\n"),
                    sent
                );
                assert_eq!(seen[0].0.contains("anthropic-beta"), sent);
            }
        }
    }
    assert!(!InferenceRequest::new("hi").refusal_fallback);
}

const FIRST: &str = "claude-opus-5-5";
const SECOND: &str = "claude-opus-4-8";

/// The count of each attempt, and beside it only that of the last.
fn two_attempts() -> Value {
    json!({
        "input_tokens": 412,
        "output_tokens": 264,
        "iterations": [
            { "type": "message", "model": FIRST, "input_tokens": 535, "output_tokens": 20, "cache_read_input_tokens": 0 },
            { "type": "fallback_message", "model": SECOND, "input_tokens": 412, "output_tokens": 264, "cache_read_input_tokens": 100 },
        ],
    })
}

/// An answer that the first model began or declined and the second one ended.
fn handed_over(stream: bool, begun: &str, rest: &str, usage: Value) -> String {
    let change =
        json!({ "type": "fallback", "from": { "model": FIRST }, "to": { "model": SECOND } });
    if !stream {
        return json!({ "model": SECOND, "content": [change, { "type": "text", "text": rest }], "stop_reason": "end_turn", "usage": usage })
            .to_string();
    }
    events(&[
        json!({ "type": "message_start", "message": { "model": FIRST, "usage": { "input_tokens": 535, "output_tokens": 1 } } }),
        json!({ "type": "content_block_start", "index": 0, "content_block": { "type": "text", "text": "" } }),
        json!({ "type": "content_block_delta", "index": 0, "delta": { "type": "text_delta", "text": begun } }),
        json!({ "type": "content_block_stop", "index": 0 }),
        json!({ "type": "content_block_start", "index": 1, "content_block": change }),
        json!({ "type": "content_block_stop", "index": 1 }),
        json!({ "type": "content_block_start", "index": 2, "content_block": { "type": "text", "text": "" } }),
        json!({ "type": "content_block_delta", "index": 2, "delta": { "type": "text_delta", "text": rest } }),
        json!({ "type": "message_delta", "delta": { "stop_reason": "end_turn" }, "usage": usage }),
        json!({ "type": "message_stop" }),
    ])
}

/// Asks the first model, and gives back the answer and what was charged. The budget that shows
/// the charge begins while the call is under way: with one from the start there is no fallback.
async fn paid(
    models: Vec<ModelInfo>,
    stream: bool,
    schema: bool,
    out: String,
) -> (String, InferenceResponse, u64) {
    charged(models, false, stream, schema, out).await
}

async fn charged(
    models: Vec<ModelInfo>,
    free: bool,
    stream: bool,
    schema: bool,
    out: String,
) -> (String, InferenceResponse, u64) {
    let asked: Arc<OnceLock<Arc<Engine>>> = Arc::default();
    let asker = asked.clone();
    let (base, seen) = serve(move |_, _| {
        asker
            .get()
            .expect("engine")
            .set_budget(Some(Budget::new(1_000_000)));
        (200, out.clone())
    });
    let e = Arc::new(engine(Api::Anthropic, &base, models, free));
    assert!(asked.set(e.clone()).is_ok());
    let mut r = ask(100, None, schema, true);
    r.target = Target::Pinned {
        endpoint: "e".into(),
        model: FIRST.into(),
    };
    let (heard, end) = run(&e, &r, stream).await;
    assert_eq!(seen.lock().expect("lock")[0].1["fallbacks"], "default");
    (
        heard,
        end.expect("answer"),
        e.budget().expect("budget").spent_microdollars,
    )
}

#[tokio::test]
async fn a_budget_keeps_the_fallback_out_but_not_the_request() {
    let capped = || SpendPolicy::Budgeted {
        limit_microdollars: 1_000_000,
    };
    for stream in [false, true] {
        for (engine_has_one, spend, free, sent) in [
            (true, SpendPolicy::Unrestricted, false, false),
            (false, capped(), false, false),
            (true, capped(), false, false),
            (false, SpendPolicy::Unrestricted, false, true),
            // What costs nothing needs no price.
            (true, SpendPolicy::Unrestricted, true, true),
            (false, capped(), true, true),
        ] {
            let (base, seen) = serve(move |_, _| good(Api::Anthropic, stream));
            let e = engine(Api::Anthropic, &base, vec![priced(FIRST, 4.0, 20.0)], free);
            if engine_has_one {
                e.set_budget(Some(Budget::new(1_000_000)));
            }
            let mut r = ask(100, None, false, true);
            r.policy.spend = spend;
            run(&e, &r, stream).await.1.expect("answer");
            let seen = seen.lock().expect("lock");
            let more = if sent {
                json!({ "fallbacks": "default" })
            } else {
                json!({})
            };
            assert_eq!(
                (seen.len(), &seen[0].1),
                (1, &with(plain(Api::Anthropic, FIRST, stream), &more))
            );
            assert_eq!(seen[0].0.contains("anthropic-beta"), sent);
        }
    }
}

/// A model without a price of its own does not make the endpoint free: the one that takes over may cost.
#[tokio::test]
async fn a_model_that_costs_nothing_does_not_let_a_paid_one_answer_unasked() {
    let capped = SpendPolicy::Budgeted {
        limit_microdollars: 5,
    };
    for stream in [false, true] {
        for (engine_has_one, spend, consent, sent) in [
            (true, SpendPolicy::Unrestricted, false, false),
            (false, capped, false, false),
            (false, SpendPolicy::FreeOnly, false, false),
            (false, SpendPolicy::FreePreferredWithConsent, false, false),
            (false, SpendPolicy::FreePreferredWithConsent, true, true),
            (false, SpendPolicy::Unrestricted, false, true),
        ] {
            let (base, seen) = serve(move |_, _| good(Api::Anthropic, stream));
            let e = engine(Api::Anthropic, &base, vec![priced(FIRST, 0.0, 0.0)], false);
            if engine_has_one {
                e.set_budget(Some(Budget::new(5)));
            }
            let mut r = ask(100, None, false, true);
            (r.policy.spend, r.consent_granted) = (spend, consent);
            let end = run(&e, &r, stream).await.1.expect("answer");
            assert_eq!((end.was_free, end.cost_microdollars), (true, Some(0)));
            assert_eq!(
                seen.lock().expect("lock")[0].1.get("fallbacks").is_some(),
                sent,
                "{spend:?} {consent}"
            );
        }

        // Where it may take over, it is paid.
        let out = || handed_over(stream, "Be", "gun", two_attempts());
        let second = 412 * 5 + 100 * 5 + 264 * 25;
        let (_, r, spent) = paid(
            vec![priced(FIRST, 0.0, 0.0), priced(SECOND, 5.0, 25.0)],
            stream,
            false,
            out(),
        )
        .await;
        assert_eq!(
            (r.was_free, r.cost_microdollars, spent),
            (false, Some(second), second)
        );
        let r = paid(vec![priced(FIRST, 0.0, 0.0)], stream, false, out())
            .await
            .1;
        assert_eq!((r.was_free, r.cost_microdollars), (false, None));
    }
}

#[tokio::test]
async fn each_model_is_paid_at_its_own_price() {
    let first = || priced(FIRST, 4.0, 20.0);
    let alone = 535 * 4 + 20 * 20;
    let both = alone + 412 * 5 + 100 * 5 + 264 * 25;
    for stream in [false, true] {
        let out = || handed_over(stream, "Be", "gun", two_attempts());
        let (_, r, spent) = paid(
            vec![first(), priced(SECOND, 5.0, 25.0)],
            stream,
            false,
            out(),
        )
        .await;
        assert_eq!(r.answered_by.as_deref(), Some(SECOND));
        assert_eq!(r.text, if stream { "Begun" } else { "gun" });
        assert_eq!(
            (
                r.usage.input_tokens,
                r.usage.output_tokens,
                r.usage.cache_read_tokens
            ),
            (947, 284, 100)
        );
        assert_eq!((r.cost_microdollars, spent), (Some(both), both));

        // The service may name a model by its full name.
        let dated = priced("claude-opus-4-8-20260601", 5.0, 25.0);
        assert_eq!(
            paid(vec![first(), dated], stream, false, out())
                .await
                .1
                .cost_microdollars,
            Some(both)
        );

        // Without the price of the second there is no cost, and it is charged at the first's.
        for models in [vec![first()], vec![first(), ModelInfo::unknown(SECOND)]] {
            let (_, r, spent) = paid(models, stream, false, out()).await;
            assert_eq!((r.cost_microdollars, r.usage.output_tokens), (None, 284));
            assert_eq!(spent, alone + (412 + 100) * 4 + 264 * 20);
            assert!(spent > alone);
        }

        // Of several known prices the highest counts, for each kind of token by itself.
        let mut cached = priced("other-cached", 1.0, 1.0);
        cached.cache_read_per_mtok = Some(7.0);
        let models = vec![first(), priced("other-output", 1.0, 30.0), cached];
        let (_, r, spent) = paid(models, stream, false, out()).await;
        assert_eq!(
            (r.cost_microdollars, spent),
            (None, alone + 412 * 4 + 100 * 7 + 264 * 30)
        );

        // No attempt has a name, so none has a price of its own.
        let nameless = json!({ "iterations": [
            { "type": "message", "input_tokens": 535, "output_tokens": 20 },
            { "type": "fallback_message", "input_tokens": 412, "output_tokens": 264 },
        ] });
        let models = vec![first(), priced(SECOND, 5.0, 25.0)];
        let (_, r, spent) = paid(
            models,
            stream,
            false,
            handed_over(stream, "Be", "gun", nameless),
        )
        .await;
        assert_eq!((r.cost_microdollars, spent), (None, 947 * 5 + 284 * 25));

        // What is free stays free, whatever its models would cost.
        for models in [vec![first()], vec![ModelInfo::unknown(FIRST)]] {
            let (_, r, spent) = charged(models, true, stream, false, out()).await;
            assert_eq!((r.cost_microdollars, spent), (Some(0), 0));
        }
    }
}

#[tokio::test]
async fn a_charge_is_never_less_than_the_estimate_when_a_price_is_unknown() {
    // At these prices the estimate of even a short question is far above what was counted.
    let dear = priced(FIRST, 1000.0, 1000.0);
    let usage = json!({ "iterations": [
        { "type": "message", "model": FIRST, "input_tokens": 1, "output_tokens": 0 },
        { "type": "fallback_message", "model": SECOND, "input_tokens": 1, "output_tokens": 1 },
    ] });
    for stream in [false, true] {
        let (_, r, spent) = paid(
            vec![dear.clone()],
            stream,
            false,
            handed_over(stream, "a", "b", usage.clone()),
        )
        .await;
        assert_eq!(r.cost_microdollars, None);
        assert!(spent > 60_000, "{spent}");

        // The same when the service told of a change of models, but not of their counts.
        let bare = json!({ "input_tokens": 1, "output_tokens": 1 });
        let models = vec![dear.clone(), priced(SECOND, 5.0, 25.0)];
        let (_, r, spent) = paid(models, stream, false, handed_over(stream, "a", "b", bare)).await;
        assert_eq!(r.cost_microdollars, None);
        assert!(spent > 60_000, "{spent}");
    }
}

#[tokio::test]
async fn counts_beyond_all_reason_do_not_wrap_around() {
    let usage = json!({ "iterations": [
        { "type": "message", "model": FIRST, "input_tokens": u64::MAX, "output_tokens": 1 },
        { "type": "fallback_message", "model": FIRST, "input_tokens": u64::MAX, "output_tokens": 1 },
    ] });
    for stream in [false, true] {
        let (_, r, spent) = paid(
            vec![priced(FIRST, 4.0, 20.0)],
            stream,
            false,
            handed_over(stream, "a", "b", usage.clone()),
        )
        .await;
        assert_eq!(
            (r.usage.input_tokens, r.cost_microdollars, spent),
            (u64::MAX, Some(u64::MAX), u64::MAX)
        );
    }
}

#[tokio::test]
async fn a_model_that_answered_alone_is_paid_alone() {
    let prices = || vec![priced(FIRST, 4.0, 20.0), priced(SECOND, 5.0, 25.0)];
    let one = |by: &str, kind: &str, list: bool| {
        let mut usage = json!({ "input_tokens": 10, "output_tokens": 10 });
        if list {
            usage["iterations"] =
                json!([{ "type": kind, "model": by, "input_tokens": 10, "output_tokens": 10 }]);
        }
        json!({ "model": by, "content": [{ "type": "text", "text": "hi" }], "stop_reason": "end_turn", "usage": usage })
    };
    for list in [true, false] {
        let r = paid(
            prices(),
            false,
            false,
            one(FIRST, "message", list).to_string(),
        )
        .await
        .1;
        assert_eq!(r.cost_microdollars, Some(240));
        // The service may go straight to the model that answered the last time.
        let r = paid(
            prices(),
            false,
            false,
            one(SECOND, "fallback_message", list).to_string(),
        )
        .await
        .1;
        assert_eq!(
            (r.cost_microdollars, r.answered_by.as_deref()),
            (Some(300), Some(SECOND))
        );
    }
}

#[tokio::test]
async fn an_object_that_the_first_model_left_unfinished_is_not_read() {
    let (heard, r, _) = paid(
        vec![priced(FIRST, 4.0, 20.0)],
        true,
        true,
        handed_over(true, "{\"a\": {\"b\"", "{\"a\":1}", two_attempts()),
    )
    .await;
    assert_eq!(heard, "{\"a\": {\"b\"{\"a\":1}");
    assert_eq!(
        (r.text.as_str(), r.json),
        ("{\"a\":1}", Some(json!({ "a": 1 })))
    );
}
