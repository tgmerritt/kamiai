# kamiai

[![A gold sheet of paper with notches, and strips of paper whose teeth fit them or do not](docs/card.png)](https://kamiai.tgmerritt.com)

[kamiai.tgmerritt.com](https://kamiai.tgmerritt.com) explains it in a minute, with a router to try.

**kamiai** (噛み合い, Japanese for "meshing / interlocking gears", and also a nod to *kami* "paper" + AI) is a provider-agnostic Rust LLM inference router with live endpoint discovery, strict free-vs-paid spend policy enforcement, adaptive health breakers, and dynamic model-family quirk normalization.

## Purpose

Applications should be able to describe what an inference call needs (`JobSpec`) and where data or money is allowed to go (`Policy`), rather than hard-coding provider URLs, model names, wire quirks, and fallback loops. `kamiai` sits between your application and your local, private-network, and cloud model servers to handle:

- discovering what models are online right now and skipping offline hosts,
- swapping cleanly when a local server changes its loaded model,
- enforcing strict free-vs-paid and locality boundaries before any request leaves the machine,
- normalizing model-family wire quirks (such as reasoning effort and think tags),
- degrading structured outputs and shrinking `max_tokens` on older or tighter servers, and
- protecting credentials from leaking over insecure URLs or HTTP redirects.

## Features

- **Async by default, optional `blocking` facade:** `Engine` is async (`tokio`). With the default `blocking` feature, `BlockingEngine` wraps an internal runtime for synchronous threaded callers.
- **Live discovery & hot model swap:** Dynamic endpoints query `GET /v1/models` with TTL caching. If an endpoint returns HTTP 404 for a swapped model, `kamiai` invalidates its cache, re-discovers the active model, re-applies model-family quirks, and retries once automatically. A `Target::Pinned` model is never replaced.
- **First-class free vs. paid policy:** Prices are `Option<f64>`. Unknown (`None`) is never treated as free. `SpendPolicy::FreeOnly` guarantees zero paid calls; `SpendPolicy::FreePreferredWithConsent` returns `Error::ConsentRequired(FallbackQuote)` before contacting any paid endpoint. Costs and budgets use the tokens the service counted, in streams too, and the pre-call estimate only where it counted none.
- **Locality & credential safety:** `LocalityPolicy` supports `LocalMachineOnly`, `PrivateNetwork` (loopback, RFC1918, link-local, Tailscale CGNAT `100.64.0.0/10`, `.local`, `.ts.net`), and `Any`. Plaintext HTTP keys are rejected for public hosts, `Secret` redacts its `Debug` output, and the HTTP client disables redirects so credentials never leak across hosts. A proxy from the environment (`HTTP_PROXY` and the like) is used for public hosts only, never for a server on your machine or a private network.
- **Adaptive health:** In-memory circuit breakers, learned context size caps from refusal errors, and rolling output tokens/sec tracking.
- **Per-endpoint concurrency & capacity discovery:** Bounds simultaneous in-flight requests per endpoint and `CustomBackend` using explicit `max_concurrency`, discovered server limits (`/v1/models` metadata/headers, llama.cpp `/props` and `/slots`, vLLM `/server_info` and `/metrics`), and AIMD adaptive backoff on HTTP 429/503. Overflow requests spill to the next eligible endpoint without violating `SpendPolicy` or `LocalityPolicy`.
- **Wire adapters & degradation:** Supports OpenAI Chat (`/v1/chat/completions`), OpenAI Responses (`/v1/responses`), Anthropic Messages (`/v1/messages`), and Google Gemini OpenAI-compatible endpoints, plus `CustomBackend` for on-device or CLI models. Includes automatic schema degradation (`json_schema` -> prompt-shaped JSON), one-shot `max_tokens` shrink on context-length refusals, and a reasoning effort that each API gets in its own words and that is left out for a model that refuses it. `max_tokens: 0` leaves the limit out for endpoints that do not accept one (Anthropic requires a limit, so `0` uses `DEFAULT_MAX_TOKENS`).
- **Honest endings:** With a `json_schema`, a refusal, a cut-off answer, an error inside a stream, or a stream that closed too soon returns `Error::Stopped { endpoint, reason, message, usage }` rather than a vague parse error. Once a part of a streamed answer has reached you, no other model starts a new one behind it.
- **Decoupled secrets:** Inject your own `SecretStore` (OS keychain, env vars, or `MemorySecretStore` for tests and ephemeral invocations).
- **Optional Apple on-device backend (macOS 26+):** Enable the `apple-foundation-models` feature to register `AppleFoundationModelsBackend` (`CustomBackend`, free, `LocalMachineOnly`, `max_concurrency = 1`). Weak-links `FoundationModels.framework` and checks `SystemLanguageModel.default.availability` at runtime so binaries stay compatible with older macOS versions and skip gracefully when unavailable. Downstream macOS crates linking `kamiai` as a library should pass `-Wl,-weak_framework,FoundationModels` and `-Wl,-rpath,/usr/lib/swift` in their own linker flags (for example via `build.rs` or `.cargo/config.toml`).

## Requirements & Installation

- **Minimum Rust version:** `1.88` (edition `2021`)

```bash
cargo add kamiai
```

### Feature Flags

| Feature | Default | Description |
| --- | --- | --- |
| `blocking` | Yes | Enables `BlockingEngine`, a synchronous facade backed by an internal Tokio runtime (`tokio/rt`). |
| `apple-foundation-models` | No | Enables `AppleFoundationModelsBackend`, Apple's on-device model. It needs macOS 26 with Apple Intelligence to run and Xcode 26 to build. Elsewhere the crate still compiles, and the backend says that it is unavailable. |

For async-only callers that do not want `BlockingEngine`:

```toml
[dependencies]
kamiai = { version = "0.2", default-features = false }
```

## Quick Start (Async)

```rust,no_run
use std::sync::Arc;
use std::time::Duration;

use kamiai::{
    Api, EndpointConfig, Engine, Error, InferenceRequest, LocalityPolicy, MemorySecretStore,
    ModelInfo, SpendPolicy, Tier,
};

#[tokio::main]
async fn main() -> Result<(), Error> {
    let secrets = Arc::new(MemorySecretStore::new());
    secrets.insert("anthropic", std::env::var("ANTHROPIC_API_KEY").unwrap_or_default());

    let mut cloud_model = ModelInfo::unknown("claude-sonnet-5-6");
    cloud_model.input_per_mtok = Some(2.0);
    cloud_model.output_per_mtok = Some(10.0);
    cloud_model.context = Some(1_000_000);
    cloud_model.tier = Some(Tier::Standard);

    let engine = Engine::builder()
        .secrets(secrets)
        .discovery_ttl(Duration::from_secs(30))
        .breaker_ttl(Duration::from_secs(60))
        .endpoint(EndpointConfig {
            id: "local".into(),
            name: "Local OpenAI-Compatible".into(),
            api: Api::OpenAiChat,
            base_url: "http://127.0.0.1:8000/v1".into(),
            key_service: None,
            free: true,
            locality_override: Some(LocalityPolicy::LocalMachineOnly),
            static_models: Vec::new(),
            dynamic_models: true,
            connect_timeout_ms: 1200,
            max_concurrency: None,
        })
        .endpoint(EndpointConfig {
            id: "anthropic".into(),
            name: "Anthropic".into(),
            api: Api::Anthropic,
            base_url: "https://api.anthropic.com/v1".into(),
            key_service: Some("anthropic".into()),
            free: false,
            locality_override: None,
            static_models: vec![cloud_model],
            dynamic_models: false,
            connect_timeout_ms: 1200,
            max_concurrency: None,
        })
        .build();

    let mut req = InferenceRequest::new("Summarize why error handling should be explicit.");
    req.policy.spend = SpendPolicy::FreePreferredWithConsent;

    let response = match engine.infer(&req).await {
        Ok(resp) => resp,
        Err(Error::ConsentRequired(quote)) => {
            println!("No free endpoint available. Paid fallback quote: {quote}");
            // Retry only after the user approves the quote:
            // For this request, whichever paid endpoint answers it.
            req.consent_granted = true;
            engine.infer(&req).await?
        }
        Err(err) => return Err(err),
    };

    println!("[{}/{}] {}", response.endpoint_id, response.model_id, response.text);
    Ok(())
}
```

## Usage Guides

### Synchronous / Threaded Callers (`BlockingEngine`)

With the default `blocking` feature enabled, wrap an `Engine` in `BlockingEngine` to call it from plain OS threads without managing your own Tokio runtime:

```rust,no_run
use kamiai::{BlockingEngine, Engine, Error, InferenceRequest};

fn run_blocking(engine: Engine) -> Result<String, Error> {
    let blocking = BlockingEngine::new(engine)?;
    let req = InferenceRequest::new("Hello from a sync thread.");
    let resp = blocking.infer(&req)?;
    Ok(resp.text)
}
```

`BlockingEngine` also exposes `infer_stream`, `discover_endpoint`, `probe_local_ports`, and `engine(&self) -> &Engine`.

### Streaming & Cancellation

Use `infer_stream` to receive incremental `StreamChunk::Text` and `StreamChunk::Reasoning` deltas, and share a `StopHandle` across tasks or threads to cancel in-flight requests cleanly:

```rust,no_run
use kamiai::{Engine, Error, InferenceRequest, StopHandle, StreamChunk};

async fn stream_with_cancel(engine: &Engine) -> Result<(), Error> {
    let stop = StopHandle::new();
    let mut req = InferenceRequest::new("Write a short haiku about gears.");
    req.stop = stop.clone();

    let resp = engine
        .infer_stream(&req, &mut |chunk| match chunk {
            StreamChunk::Text(delta) => print!("{delta}"),
            StreamChunk::Reasoning(_) => {}
        })
        .await?;

    println!("\n(stop_reason: {})", resp.stop_reason);
    // Call `stop.stop()` from another task/thread to abort and return `Err(Error::Cancelled)`.
    Ok(())
}
```

### Structured JSON Output & Honest Endings

Set `req.json_schema` to request a JSON object conforming to a schema. `kamiai` sends strict `json_schema` output formatting first and, if a server rejects it with HTTP 400 or 422, degrades automatically to prompt-shaped JSON, strips `<think>...</think>` and `[THINK]...[/THINK]` blocks, and parses the result into `resp.json`.

- Set `req.max_tokens = 0` to omit the token limit on endpoints that do not accept one. Anthropic requires a limit, so `0` falls back to `DEFAULT_MAX_TOKENS` (`4096`).
- When a `json_schema` request ends due to a refusal, token truncation, stream error, or premature stream close, `kamiai` returns `Error::Stopped { endpoint, reason, message, usage }` instead of a generic JSON parse failure. `usage` holds what the service had counted by then, with the reasoning.

### Reasoning Effort

Set `req.job.effort` to say how hard a model should think. Without it nothing is sent, and the model does what it does by default.

| `Effort` | `Api::Anthropic`<br>`output_config.effort` | `Api::OpenAiResponses`<br>`reasoning.effort` | `Api::Google`, Gemini models<br>`reasoning_effort` | `Api::OpenAiChat`, a model of no known family<br>`chat_template_kwargs.enable_thinking` and `reasoning_effort` |
| --- | --- | --- | --- | --- |
| `Off` | nothing | nothing | `low` (`none` for Gemini 2.5) | `false` and nothing |
| `Low` | `low` | `low` | `low` | `true` and `low` |
| `Medium` | `medium` | `medium` | `medium` | `true` and `medium` |
| `High` | `high` | `high` | `high` | `true` and `high` |
| `Max` | `max` from Claude 4.6 on and for Claude Mythos Preview, else `high` | `max` from GPT-5.6 on, else `high` | `high` | `true` and `high` |

- Many models of Anthropic and OpenAI cannot be told not to think, so `Off` leaves them at their default, which may be to think.
- Qwen and Mistral models on a chat endpoint keep their own mapping (see `quirks_for_model`). OpenAI's own chat endpoint never gets `chat_template_kwargs`, only `reasoning_effort`.

### When a Server Refuses a Part of a Request

A server that answers 400 or 422 and names the effort, the switch for thinking, the schema, the count of streamed tokens or the refusal fallback is asked again without that part only. One that does not say what it refused is asked once more without all of them, so it gets at most two requests. With one step for each part and one for a smaller `max_tokens`, a call makes at most six requests to one model (five where there is no switch or no stream).

### Refusal Fallback (Anthropic)

Set `req.refusal_fallback = true` to let the service have another model answer when the one you asked declines (`"fallbacks": "default"`, a beta of Anthropic). It is off by default and ignored by the other APIs. Turn it on for models that support it.

Within a budget it is not sent to a paid endpoint, be it the engine's budget or `SpendPolicy::Budgeted`: Anthropic picks the other model, so its price cannot be known beforehand. The same holds under `SpendPolicy::FreeOnly`, and without the consent that `FreePreferredWithConsent` asks for. The request itself still goes. What counts is that the endpoint is `free`, not that the model you asked costs nothing.

- `resp.answered_by` names the model that answered.
- `resp.usage` holds the tokens of every model that worked on the answer, and `resp.cost_microdollars` prices each at its own rate. Give the prices of the models that may take over in the endpoint's `static_models` and pin your model with `Target::Pinned`. If one price is unknown the cost is `None`. A budget set while the call was under way is then charged for those tokens at the highest prices known on the endpoint, and never less than the estimate.
- Anthropic does not bill every declined attempt and does not say which ones. All are counted, so the cost can be too high but not too low.
- In a stream the second model goes on from the text of the first. With a `json_schema` it starts a new object: `resp.text` and `resp.json` hold only that one, but your callback has already heard the unfinished one.

### What Servers Say

- The error text of a server is kept up to 4,000 characters, as what tells one refusal from another can come late. `Error::ModelNotFound { endpoint, model, message }` has it too.
- `Error::RateLimited` gives `retry_after_ms` from now, whether `Retry-After` holds seconds or a date.

### Errors of the Network

`Error::Network { endpoint, message, kind }` says why an endpoint could not be talked to:

| `NetworkKind` | Meaning |
| --- | --- |
| `Refused` | Nothing listens at the address. |
| `TimedOut` | No connection, or no whole answer, in the time allowed. |
| `Dns` | The name of the host does not resolve. |
| `Other` | Anything else, such as a broken connection, a failed TLS handshake or an answer that is not JSON. |

`message` holds the causes too, and never the path or query of the address or a key. More kinds may be added, so match with a `_` arm.

### Probing Local Ports

Discover OpenAI-compatible servers running on loopback ports concurrently:

```rust,no_run
use std::time::Duration;
use kamiai::{Engine, DEFAULT_LOCAL_PORTS};

async fn find_local_servers(engine: &Engine) {
    let found = engine
        .probe_local_ports(DEFAULT_LOCAL_PORTS, Duration::from_millis(500))
        .await;
    for (endpoint, models) in found {
        println!("{} ({}): {} model(s)", endpoint.id, endpoint.base_url, models.len());
    }
}
```

`DEFAULT_LOCAL_PORTS` checks: `11434`, `1234`, `8422`, `8000`, `10240`, and `8080`.

### Custom Backends & Secret Stores

- **`CustomBackend`**: Implement `kamiai::CustomBackend` (using `kamiai::client::BoxFuture`) and register it with `EngineBuilder::custom_backend` to route non-HTTP backends such as on-device OS models or CLI wrappers alongside HTTP endpoints.
- **`SecretStore` & `AsyncSecretStore`**: Implement `kamiai::SecretStore` (sync) or `kamiai::AsyncSecretStore` (async) to pull credentials from an OS keychain, database, cache, vault, or environment. `canonical_loopback_keys` normalizes loopback URL spellings (`127.0.0.1`, `localhost`, `[::1]`) without ever expanding non-loopback hosts, and `allows_key_over_url` ensures keys are only sent over HTTPS or local/private HTTP addresses.

### Standard Authentication & Data-Store Credential Lookups

`kamiai` includes composable, zero-dependency credential adapters for common application stacks:

- **Core combinators (`kamiai::secret`):** `EnvSecretStore` (defaults for `anthropic`, `openai`, `google`, plus `KAMIAI_KEY_<NORMALIZED>`), `ChainedSecretStore` / `AsyncChainedSecretStore`, `CachedAsyncSecretStore` (TTL cache with explicit `invalidate`), `ScopedSecretStore` / `ScopedAsyncSecretStore` (multi-tenant key prefixes), `FnSecretStore` / `AsyncFnSecretStore`, and `SyncSecretStore`.
- **Data-store adapters (`kamiai::stores`):**
  - `SqlSecretStore` (`SqlDialect::Postgres`, `SqlDialect::MySql`, `SqlDialect::Sqlite`) with validated `SqlTableSchema`, parameterized `SELECT` generation, starter `recommended_ddl`, optional tenant column, and decryption hook (`SecretDecoder`).
  - `RedisRespStore` speaking RESP2 directly over `tokio::net::TcpStream` (`GET` and `HGET`, optional `AUTH` / `SELECT`, tenant prefix, private-network plaintext guard).
  - `LocalStorageStore` for bridging browser `localStorage` JSON snapshots (`{"kamiai:key:openai": "..."}` or `{"credentials": {...}}`) into per-request overrides.
- **Per-request overrides:** Share one `Engine` across requests and attach tenant-specific or BYOK credentials with `req.with_secrets(...)` / `req.with_async_secrets(...)`.

### UI Configuration & Agent Handoff

Use `kamiai::ui` (`UiConfig`, `CustomServerConfig`, `PinnedModelEntry`, `ConnectionStatus`, `ConnectionTestResult`, `discover_status`, `test_connection`, `destination_summary`, and `describe_error`) to keep non-secret user preferences cleanly separated from API keys.

- Start with [`HANDOFF.md`](HANDOFF.md) for a ready-to-use agent integration prompt, complete UI field-to-API binding table, and verification checklist.
- Browse [`snippets/`](snippets/README.md) for copy-paste boilerplate covering PostgreSQL (`sqlx`), MySQL (`sqlx`), Redis, browser `localStorage`, OS Keychain, React settings + consent modal, vanilla HTML, Axum REST routes, and Tauri IPC commands.

## Policies, Routing & Providers

### `SpendPolicy`

| Variant | Behavior |
| --- | --- |
| `FreeOnly` | Never calls a paid or unknown-price endpoint. Returns `Error::NoFreeEndpoint` if none match. |
| `FreePreferredWithConsent` (default) | Prefers free endpoints. If only paid/unknown-price candidates remain, returns `Error::ConsentRequired(FallbackQuote)` before contacting them. |
| `Budgeted { limit_microdollars }` | Allows paid calls while the pre-call estimate fits both this limit and what is left of the engine's `Budget`, if it has one. A model of unknown price returns `Error::PriceUnknown`. |
| `Unrestricted` | Ranks purely by fit, locality, tier, price, and measured speed. |

A budget is checked against an estimate before each call and charged with the real cost after it. One long answer, or several calls at the same time, can therefore go past the limit; the calls after that are refused.

### `LocalityPolicy`

| Variant | Allowed Destinations |
| --- | --- |
| `LocalMachineOnly` | Loopback (`127.0.0.1`, `localhost`, `[::1]`) and local `CustomBackend`s only. |
| `PrivateNetwork` | Loopback, RFC1918 private IPs, link-local, Tailscale CGNAT (`100.64.0.0/10`), `.local`, and `.ts.net`. |
| `Any` (default) | Local, private-network, and public cloud endpoints. |

### `Target`

- `Target::Auto` (default): Ranks all healthy eligible `(endpoint, model)` candidates.
- `Target::Provider(id)`: Restricts routing to a single endpoint id.
- `Target::Pinned { endpoint, model }`: Pins both endpoint and model while still enforcing policy and health checks. If the model is gone, returns `Error::ModelNotFound`.

### Wire Adapters (`Api`) & Built-In `Registry`

| Variant | Protocol Path |
| --- | --- |
| `Api::OpenAiChat` | `{v1_base}/chat/completions` |
| `Api::OpenAiResponses` | `{v1_base}/responses` |
| `Api::Anthropic` | `{v1_base}/messages` |
| `Api::Google` | `{v1_base}/chat/completions` (OpenAI-compatible endpoint) |

`{v1_base}` is the `base_url` with `/v1` added where it is missing. For a server that answers at another path (`/v4`), or at none, build the engine with `.exact_base_urls(true)`: calls and model discovery then use every `base_url` as it was given.

`Registry::built_in()` loads default `ProviderSpec` definitions embedded from `schemas/providers/` (`openai.json`, `anthropic.json`, `google.json`, `local.json`). Custom JSON definitions can be loaded via `Registry::load_json`; their `api` is one of `openai_chat`, `openai_responses`, `anthropic` and `google`.

Each cloud provider comes with one model per `Tier`, at the prices its maker listed in December 2026. Prices change, and models are retired, so give your own `static_models` where the cost matters. A model has one price for input and one for output: some makers charge more for very long prompts (Claude Haiku 5.5 above 100,000 tokens, GPT-6 above 272,000), and `kamiai` does not know that.

### Candidate Ranking & Health

Eligible candidates (not blocked by open breakers, learned context caps, `min_context_tokens`, vision, or structured-output requirements) are ranked in this order:

1. Free preference (when `FreeOnly`, `FreePreferredWithConsent`, or `job.background` is set)
2. Local-machine preference
3. Distance from `job.tier` (`Cheap`, `Standard`, `Strong`)
4. Estimated cost (unknown prices sort after known prices)
5. Rolling output tokens/sec (higher is better)
6. Endpoint id, then model id (deterministic tie-breaker)

Inspect live circuit breakers, learned context caps, and measured throughput at any time with `engine.health().report()`.

## Project Layout

```text
src/
  lib.rs        Public API re-exports
  engine.rs     Engine, EngineBuilder, candidate gathering, failover, hot model swap
  blocking.rs   Optional BlockingEngine facade (feature = "blocking")
  apple_fm.rs   Optional Apple on-device backend (feature = "apple-foundation-models")
  concurrency.rs Per-endpoint limits on simultaneous requests
  client.rs     Wire adapters, streaming, cancellation, schema degradation, CustomBackend
  discovery.rs  EndpointConfig, TTL DiscoveryCache, /v1/models parsing, port probing
  policy.rs     JobSpec, Tier, Effort, Policy, SpendPolicy, LocalityPolicy, Target
  provider.rs   Api, CostClass, ModelInfo, ProviderSpec, Registry
  router.rs     Eligibility checks, candidate ranking, fallback quote building
  health.rs     Circuit breakers, learned context caps, rolling tok/s tracking
  quirks.rs     Model-family wire quirks, think-tag stripping, JSON extraction
  cost.rs       CJK-aware token estimation, Estimate, Budget
  secret.rs     Secret, SecretStore, AsyncSecretStore, Env/Chained/Cached/Scoped stores, URL guards
  stores.rs     SqlSecretStore (Postgres/MySQL/SQLite), RedisRespStore, LocalStorageStore
  ui.rs         Non-secret UiConfig, ConnectionStatus, ConnectionTestResult, UI helpers
  error.rs      Error enum, NetworkKind and breaker/size classification helpers
HANDOFF.md      Self-contained agent integration prompt and UI field-to-API binding spec
snippets/       Copy-paste boilerplate for auth stores, React/HTML UI, Axum REST, and Tauri IPC
docs/           The landing page
swift/          Bridge to Apple's FoundationModels framework, built by build.rs
schemas/
  providers/    Built-in JSON provider definitions (openai, anthropic, google, local)
tests/          One file per subject, against stand-in servers on this machine
  landing_page.*  Compares the demo of the landing page with the engine
  live_providers.rs The same checks against the real services (needs keys)
  apple_foundation_models.rs Apple's on-device model (partly needs macOS 26)
```

## Development & Testing

```bash
cargo test --all-features
cargo test --no-default-features
cargo clippy --all-targets --all-features -- -D warnings
cargo fmt --check
```

These need no key and no network. The checks against the real services are left out unless you ask for them, and cost a few cents:

```bash
ANTHROPIC_API_KEY=... cargo test --test live_providers anthropic -- --ignored
OPENAI_API_KEY=...    cargo test --test live_providers openai    -- --ignored
GEMINI_API_KEY=...    cargo test --test live_providers google    -- --ignored
KAMIAI_LIVE_LOCAL_URL=http://127.0.0.1:8080/v1 cargo test --test live_providers local -- --ignored

# On a Mac with Apple Intelligence
cargo test --features apple-foundation-models --test apple_foundation_models -- --ignored
```

See [CONTRIBUTING.md](CONTRIBUTING.md) to send a change and [SECURITY.md](SECURITY.md) to report a vulnerability.

## License

[MIT](LICENSE)
