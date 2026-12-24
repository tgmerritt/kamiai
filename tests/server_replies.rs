//! What servers answer is read whole: replies in parts, thinking in the text, the reasons they give
//! for a refusal, how long to wait, and what a cut-off answer cost.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use kamiai::{
    strip_think_tags, Api, EndpointConfig, Engine, Error, InferenceRequest, InferenceResponse,
    MemorySecretStore, ModelInfo, StreamChunk, Usage,
};
use serde_json::{json, Value};

/// Answers each request with what `answer` returns for its method and path, and notes those.
fn serve(answer: impl Fn(&str) -> String + Send + 'static) -> (String, Arc<Mutex<Vec<String>>>) {
    let door = TcpListener::bind("127.0.0.1:0").expect("bind");
    let base = format!("http://{}", door.local_addr().expect("addr"));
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
            c.read_exact(&mut vec![0; long]).expect("body");
            let asked = head.split(" HTTP/").next().unwrap_or_default().to_string();
            let out = answer(&asked);
            kept.lock().expect("lock").push(asked);
            let _ = c.get_mut().write_all(out.as_bytes());
        }
    });
    (base, seen)
}

fn http(status: u16, headers: &str, body: &str) -> String {
    format!(
        "HTTP/1.1 {status} X\r\n{headers}content-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    )
}

fn events(all: &[Value]) -> String {
    all.iter().map(|v| format!("data: {v}\n\n")).collect()
}

fn endpoint(api: Api, base_url: String, dynamic: bool) -> EndpointConfig {
    EndpointConfig {
        id: "e".into(),
        name: "e".into(),
        api,
        base_url,
        key_service: Some("e".into()),
        free: true,
        locality_override: None,
        static_models: if dynamic {
            vec![]
        } else {
            vec![ModelInfo::unknown("m")]
        },
        dynamic_models: dynamic,
        connect_timeout_ms: 1000,
        max_concurrency: None,
    }
}

fn engine(endpoint: EndpointConfig, exact: Option<bool>) -> Engine {
    let secrets = Arc::new(MemorySecretStore::new());
    secrets.insert("e", "k-of-the-test");
    let mut b = Engine::builder().secrets(secrets).endpoint(endpoint);
    if let Some(exact) = exact {
        b = b.exact_base_urls(exact);
    }
    b.build()
}

/// Asks, streamed or not, and gives back what a caller of a stream heard too.
async fn run(e: &Engine, schema: bool, stream: bool) -> (String, Result<InferenceResponse, Error>) {
    let mut r = InferenceRequest::new("words of the question");
    r.json_schema = schema.then(|| json!({ "type": "object" }));
    let mut heard = String::new();
    let end = if stream {
        e.infer_stream(&r, &mut |c| {
            if let StreamChunk::Text(t) = c {
                heard += &t;
            }
        })
        .await
    } else {
        e.infer(&r).await
    };
    (heard, end)
}

/// Asks a server that always answers `out`.
async fn answered(
    api: Api,
    schema: bool,
    stream: bool,
    out: String,
) -> (String, Result<InferenceResponse, Error>) {
    let (base, _) = serve(move |_| out.clone());
    run(&engine(endpoint(api, base, false), None), schema, stream).await
}

/// A chat answer with this content, streamed or not.
fn chat(content: &Value, stream: bool) -> String {
    let body = if stream {
        events(&[
            json!({ "choices": [{ "delta": { "content": content }, "finish_reason": "stop" }] }),
        ])
    } else {
        json!({ "choices": [{ "message": { "content": content }, "finish_reason": "stop" }] })
            .to_string()
    };
    http(200, "", &body)
}

#[tokio::test]
async fn a_base_url_is_used_as_it_was_given_when_the_caller_says_so() {
    let ok = |stream| {
        move |asked: &str| {
            if asked.starts_with("GET") {
                return http(200, "", &json!({ "data": [{ "id": "m" }] }).to_string());
            }
            if asked.ends_with("/chat/completions") {
                return chat(&json!("ink"), stream);
            }
            http(500, "", "")
        }
    };
    for stream in [false, true] {
        for (exact, path, behind) in [
            (Some(true), "/v4", "/v4"),
            (Some(true), "/v4/", "/v4"),
            (Some(true), "", ""),
            (Some(true), "/v1", "/v1"),
            (Some(false), "/v4", "/v4/v1"),
            (None, "/v4", "/v4/v1"),
            (None, "", "/v1"),
        ] {
            let (base, seen) = serve(ok(stream));
            let e = engine(endpoint(Api::OpenAiChat, base + path, true), exact);
            assert_eq!(run(&e, false, stream).await.1.expect("answer").text, "ink");
            let seen = seen.lock().expect("lock");
            assert_eq!(seen[0], format!("GET {behind}/models"));
            assert_eq!(
                *seen.last().expect("call"),
                format!("POST {behind}/chat/completions")
            );
            if exact == Some(true) && path != "/v1" {
                assert!(!seen.iter().any(|s| s.contains("/v1")), "{seen:?}");
            }
        }

        for (api, end) in [
            (Api::OpenAiResponses, "responses"),
            (Api::Anthropic, "messages"),
            (Api::Google, "chat/completions"),
        ] {
            let (base, seen) = serve(|_| http(500, "", ""));
            let e = engine(endpoint(api, base + "/v4", false), Some(true));
            run(&e, false, stream).await.1.expect_err("refused");
            assert_eq!(seen.lock().expect("lock")[0], format!("POST /v4/{end}"));
        }
    }
}

#[tokio::test]
async fn a_reply_in_parts_is_read_without_its_thinking() {
    let parts = json!([
        { "type": "thinking", "thinking": [{ "type": "text", "text": "hm" }] },
        { "type": "reasoning", "text": "hm" },
        { "type": "text", "text": "{\"a\"" },
        { "type": "output_text", "text": ":" },
        { "text": "1}" },
        { "type": "text" },
    ]);
    for stream in [false, true] {
        for api in [Api::OpenAiChat, Api::Google] {
            let (heard, end) = answered(api, true, stream, chat(&parts, stream)).await;
            let r = end.expect("answer");
            assert_eq!(
                (r.text.as_str(), r.json),
                ("{\"a\":1}", Some(json!({ "a": 1 })))
            );
            assert_eq!(heard, if stream { "{\"a\":1}" } else { "" });
        }
        for nothing in [
            json!([]),
            json!(null),
            json!([{ "type": "thinking", "text": "hm" }]),
        ] {
            let (heard, end) =
                answered(Api::OpenAiChat, false, stream, chat(&nothing, stream)).await;
            assert_eq!(
                (heard.as_str(), end.expect("answer").text.as_str()),
                ("", "")
            );
        }
    }
}

#[tokio::test]
async fn an_object_is_found_behind_the_thinking_in_the_text() {
    for stream in [false, true] {
        for text in [
            "[THINK]hm[/THINK]\n```json\n{\"a\":1}\n```",
            "[THINK]hm {not this} {\"a\":2}[/THINK]\n{\"a\":1}",
            "<think>hm {not this}</think>{\"a\":1}",
            "hm {not this}[/THINK]{\"a\":1}",
        ] {
            let end = answered(Api::OpenAiChat, true, stream, chat(&json!(text), stream))
                .await
                .1;
            assert_eq!(end.expect("answer").json, Some(json!({ "a": 1 })), "{text}");
        }
        // A tag in a string of the answer is a part of the answer.
        for tag in ["[/THINK]", concat!("</", "think", ">")] {
            let object = json!({ "a": format!("ends with {tag} here") });
            for text in [
                object.to_string(),
                format!("```json\n{object}\n```"),
                format!("[THINK]hm[/THINK]{object}"),
            ] {
                let end = answered(Api::OpenAiChat, true, stream, chat(&json!(text), stream))
                    .await
                    .1;
                assert_eq!(end.expect("answer").json.as_ref(), Some(&object), "{text}");
            }
            // An object that was only thought of is not the answer.
            let open = tag.replace('/', "");
            for text in [
                format!("hm {{\"a\":2}}{tag} no"),
                format!("{open}I could say {object} but no{tag} I cannot answer."),
                format!("{open}I could say {object}"),
            ] {
                let end = answered(Api::OpenAiChat, true, stream, chat(&json!(text), stream))
                    .await
                    .1;
                assert!(
                    matches!(end, Err(Error::InvalidOutput(_))),
                    "{text}: {end:?}"
                );
            }
        }
        // Thinking in one kind of tag, and the other kind in a string of the answer.
        let object = json!({ "a": "write [/THINK] at the end" });
        let text = format!(
            "{}plan {{x}}{}{object}",
            concat!("<", "think", ">"),
            concat!("</", "think", ">")
        );
        let end = answered(Api::OpenAiChat, true, stream, chat(&json!(text), stream))
            .await
            .1;
        assert_eq!(end.expect("answer").json, Some(object));
        let text = json!("[THINK]hm {\"a\":2}");
        let end = answered(Api::OpenAiChat, true, stream, chat(&text, stream))
            .await
            .1;
        assert!(matches!(end, Err(Error::InvalidOutput(_))), "{end:?}");
    }
    assert_eq!(strip_think_tags(" [THINK]a[/THINK] b "), "b");
    assert_eq!(strip_think_tags("[THINK]a"), "");
    assert_eq!(strip_think_tags("to [THINK] is"), "to [THINK] is");
}

#[tokio::test]
async fn a_wait_until_a_date_is_told_from_now() {
    for stream in [false, true] {
        let wait = |value: &str| {
            let out = http(429, &format!("retry-after: {value}\r\n"), "slow down");
            async move {
                match answered(Api::OpenAiChat, false, stream, out).await.1 {
                    Err(Error::RateLimited { retry_after_ms, .. }) => retry_after_ms,
                    other => panic!("{other:?}"),
                }
            }
        };
        assert_eq!(wait("7").await, Some(7000));
        assert_eq!(wait("Wed, 21 Oct 2015 07:28:00 GMT").await, Some(0));
        assert_eq!(wait("soon").await, None);
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_secs();
        let told = wait("Thu, 01 Jan 2099 00:00:00 GMT").await.expect("a wait") / 1000;
        let left = 4_070_908_800 - now;
        assert!((left - 60..=left).contains(&told), "{told} {left}");
    }
}

#[tokio::test]
async fn an_error_keeps_its_first_4000_characters() {
    // What matters can come late, and after more bytes than characters.
    let words = |n: usize| format!("{}limit: 0{}", "é".repeat(n), "x".repeat(5000));
    for stream in [false, true] {
        for status in [401, 404, 429, 500] {
            for (before, kept) in [(3992, true), (3993, false)] {
                let end = answered(
                    Api::OpenAiChat,
                    false,
                    stream,
                    http(status, "", &words(before)),
                )
                .await
                .1;
                let message = match (status, end) {
                    (401, Err(Error::Unauthorized { message, .. }))
                    | (404, Err(Error::ModelNotFound { message, .. }))
                    | (429, Err(Error::RateLimited { message, .. }))
                    | (500, Err(Error::Provider { message, .. })) => message,
                    other => panic!("{other:?}"),
                };
                assert_eq!(message.contains("limit: 0"), kept, "{status}");
                assert!(message.starts_with("éé") && !message.contains("xx"));
                assert!(!message.contains("question") && !message.contains("k-of-the-test"));
            }
        }
    }

    // The same for an error inside an answer.
    let long = format!("{}limit: 0", "x".repeat(3000));
    let failed = events(&[json!({ "error": { "message": long } })]);
    match answered(Api::OpenAiChat, false, true, http(200, "", &failed))
        .await
        .1
    {
        Err(Error::Stopped { message, .. }) => assert!(message.contains("limit: 0")),
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn a_404_keeps_the_words_of_the_server() {
    for stream in [false, true] {
        for dynamic in [false, true] {
            let (base, _) = serve(|asked| {
                if asked.starts_with("GET") {
                    return http(200, "", &json!({ "data": [{ "id": "m" }] }).to_string());
                }
                http(404, "", "pull the weights first")
            });
            let end = run(
                &engine(endpoint(Api::OpenAiChat, base, dynamic), None),
                false,
                stream,
            )
            .await
            .1;
            let Err(e @ Error::ModelNotFound { .. }) = end else {
                panic!("{end:?}")
            };
            assert_eq!(
                e.to_string(),
                "model m not found on endpoint e: pull the weights first"
            );
        }
    }
}

/// How a call ended that was to give an object, and what it had used by then.
async fn used(api: Api, stream: bool, out: String) -> (String, Usage) {
    match answered(api, true, stream, out).await.1 {
        Err(Error::Stopped { reason, usage, .. }) => (reason, usage),
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn a_stopped_answer_keeps_its_count() {
    let count = |input_tokens, output_tokens, reasoning_tokens| Usage {
        input_tokens,
        output_tokens,
        reasoning_tokens,
        ..Usage::default()
    };
    let chat_usage = json!({
        "prompt_tokens": 9, "completion_tokens": 5120, "completion_tokens_details": { "reasoning_tokens": 4096 }
    });
    let own_usage = json!({
        "input_tokens": 9, "output_tokens": 5120, "output_tokens_details": { "reasoning_tokens": 4096 }
    });
    let cut = json!({ "status": "incomplete", "incomplete_details": { "reason": "max_output_tokens" }, "usage": own_usage });
    let begun = [
        json!({ "type": "message_start", "message": { "model": "m", "usage": { "input_tokens": 9, "output_tokens": 1 } } }),
        json!({ "type": "content_block_delta", "delta": { "text": "{" } }),
    ];

    // Cut off by the limit.
    let whole = json!({ "choices": [{ "message": { "content": "{" }, "finish_reason": "length" }], "usage": chat_usage });
    let streamed = events(&[
        json!({ "choices": [{ "delta": { "content": "{" }, "finish_reason": "length" }] }),
        json!({ "choices": [], "usage": chat_usage }),
    ]);
    let all = count(9, 5120, Some(4096));
    assert_eq!(
        used(Api::OpenAiChat, false, http(200, "", &whole.to_string())).await,
        ("length".into(), all)
    );
    assert_eq!(
        used(Api::OpenAiChat, true, http(200, "", &streamed)).await,
        ("length".into(), all)
    );
    let streamed = events(&[json!({ "type": "response.incomplete", "response": cut })]);
    assert_eq!(
        used(Api::OpenAiResponses, false, http(200, "", &cut.to_string())).await,
        ("max_output_tokens".into(), all)
    );
    assert_eq!(
        used(Api::OpenAiResponses, true, http(200, "", &streamed)).await,
        ("max_output_tokens".into(), all)
    );
    let whole = json!({ "content": [], "stop_reason": "max_tokens", "usage": { "input_tokens": 9, "output_tokens": 70 } });
    assert_eq!(
        used(Api::Anthropic, false, http(200, "", &whole.to_string())).await,
        ("max_tokens".into(), count(9, 70, None))
    );

    // Failed, closed too soon, and broken off, each after the service had begun to count.
    let failed = events(&begun)
        + &events(&[json!({ "type": "error", "error": { "message": "overloaded" } })]);
    assert_eq!(
        used(Api::Anthropic, true, http(200, "", &failed)).await,
        ("failed".into(), count(9, 1, None))
    );
    let failure =
        json!({ "status": "failed", "error": { "message": "overloaded" }, "usage": own_usage });
    let failed = events(&[json!({ "type": "response.failed", "response": failure })]);
    assert_eq!(
        used(Api::OpenAiResponses, true, http(200, "", &failed)).await,
        ("failed".into(), all)
    );
    let failed = events(&[json!({ "error": { "message": "overloaded" }, "usage": chat_usage })]);
    assert_eq!(
        used(Api::OpenAiChat, true, http(200, "", &failed)).await,
        ("failed".into(), all)
    );
    let closed = events(&begun);
    assert_eq!(
        used(Api::Anthropic, true, http(200, "", &closed)).await,
        ("unfinished".into(), count(9, 1, None))
    );
    let broken = format!("HTTP/1.1 200 OK\r\ncontent-length: 9000\r\n\r\n{closed}");
    assert_eq!(
        used(Api::Anthropic, true, broken).await,
        ("unfinished".into(), count(9, 1, None))
    );

    // A server that counts nothing.
    let bare = events(&[
        json!({ "choices": [{ "delta": { "content": "{" }, "finish_reason": "length" }] }),
    ]);
    assert_eq!(
        used(Api::OpenAiChat, true, http(200, "", &bare)).await,
        ("length".into(), Usage::default())
    );
}

/// However the network cuts a stream, also in the middle of a character or of the end of a line,
/// the answer is the same.
#[tokio::test]
async fn a_stream_in_tiny_parts() {
    let words = "{\"city\": \"Zürich 噛み合い\", \"list\": [1, 2, 3]}";
    let mut all: Vec<Value> = words
        .chars()
        .map(|c| json!({ "choices": [{ "delta": { "content": c.to_string() } }] }))
        .collect();
    all.push(json!({ "choices": [{ "delta": {}, "finish_reason": "stop" }] }));
    let said = events(&all).replace("\n\n", "\r\n\r\n") + "data: [DONE]\r\n\r\n";
    for size in [1, 2, 3, 7, 64, 1000] {
        let door = TcpListener::bind("127.0.0.1:0").expect("bind");
        let base = format!("http://{}", door.local_addr().expect("addr"));
        let said = said.clone();
        std::thread::spawn(move || {
            let (mut c, _) = door.accept().expect("connection");
            let _ = c.set_nodelay(true);
            let _ = c.read(&mut [0; 4096]);
            let _ = c.write_all(b"HTTP/1.1 200 OK\r\nconnection: close\r\n\r\n");
            for part in said.as_bytes().chunks(size) {
                let _ = c.write_all(part);
                std::thread::sleep(std::time::Duration::from_micros(20));
            }
        });
        let engine = Engine::builder()
            .endpoint(EndpointConfig {
                key_service: None,
                ..endpoint(Api::OpenAiChat, base, false)
            })
            .build();
        let mut req = InferenceRequest::new("hi");
        req.json_schema = Some(json!({ "type": "object" }));
        let mut heard = String::new();
        let resp = engine
            .infer_stream(&req, &mut |c| {
                if let StreamChunk::Text(t) = c {
                    heard += &t;
                }
            })
            .await
            .expect("an answer");
        assert_eq!(
            (heard.as_str(), resp.text.as_str()),
            (words, words),
            "{size}"
        );
        assert_eq!(resp.json.expect("json")["list"], json!([1, 2, 3]));
    }
}

/// Google always says why an answer ended. Some other chat servers never do.
#[tokio::test]
async fn a_chat_stream_that_breaks_off() {
    let half = events(&[json!({ "choices": [{ "delta": { "content": "Half" } }] })]);
    let whole = events(&[
        json!({ "choices": [{ "delta": { "content": "Half" }, "finish_reason": "stop" }] }),
    ]);
    for (api, said, is_whole) in [
        (Api::Google, &half, false),
        (Api::Google, &whole, true),
        (Api::OpenAiChat, &half, true),
    ] {
        let reply = http(200, "", said);
        let (base, _) = serve(move |_| reply.clone());
        let end = Engine::builder()
            .endpoint(EndpointConfig {
                key_service: None,
                ..endpoint(api, base, false)
            })
            .build()
            .infer_stream(&InferenceRequest::new("hi"), &mut |_| {})
            .await;
        match end {
            Ok(resp) => assert!(is_whole && resp.text == "Half", "{resp:?}"),
            Err(Error::Stopped { reason, .. }) => assert!(!is_whole && reason == "unfinished"),
            Err(e) => panic!("{e:?}"),
        }
    }
}
