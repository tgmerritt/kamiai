# kamiai Integration HANDOFF

This file is a self-contained prompt and specification for coding agents integrating `kamiai` into an application (web app, backend API, or desktop app). It covers UI field bindings, non-secret configuration persistence, standard authentication, credential lookups across PostgreSQL, MySQL, SQLite, Redis, browser `localStorage`, OS Keychain, and environment variables, and copy-paste boilerplate under [`snippets/`](snippets/README.md).

## Quick-Use Agent Prompt

Copy and paste the block below to an agent working inside a host application repository that has access to `kamiai`:

```text
Integrate kamiai into this application so users can configure providers, models, policies, and
credentials from the UI.

1. Read kamiai's HANDOFF.md, src/ui.rs, src/stores.rs, and snippets/README.md first.
2. Inspect this host application to identify:
   - Frontend framework and settings page location (React, vanilla HTML, or desktop WebView).
   - Backend transport (REST API such as Axum, or desktop IPC such as Tauri).
   - Existing persistence for non-secret settings (JSON file, SQL row, or localStorage).
   - Existing credential storage (PostgreSQL, MySQL, SQLite, Redis, OS Keychain, env vars, or
     opt-in browser localStorage BYOK mode).
3. Enforce strict config-vs-secrets separation:
   - Store non-secret preferences in kamiai::ui::UiConfig (never put API keys inside UiConfig).
   - Store API keys strictly in a kamiai::SecretStore or kamiai::AsyncSecretStore backend.
   - Never return raw API keys or tokens to the frontend; return only ConnectionStatus.has_key.
   - Always validate new credentials with a live probe (kamiai::ui::test_connection or
     Engine::discover_endpoint_with_secrets) BEFORE persisting them.
4. Bind every UI control using the "UI Field-to-API Binding Table" in HANDOFF.md.
   Reuse or adapt the matching boilerplate from snippets/ui/, snippets/auth/, and snippets/backend/.
5. Handle Error::ConsentRequired(FallbackQuote) explicitly in the UI before retrying a request
   with req.consent_granted = true. Never bypass SpendPolicy or LocalityPolicy checks.
6. Verify:
   - Saving/rotating/removing a key updates the store, invalidates CachedAsyncSecretStore, and
     never logs or echoes the raw secret.
   - Plaintext public http:// custom server URLs are rejected when a key is provided.
   - Connection tests report latency and answered_by on success and describe_error() on failure.
   - Build and test both backend and frontend.
```

## Architecture Contract

Every `kamiai` UI integration follows five rules:

1. **Separate config from secrets.** `UiConfig` is safe to serialize to JSON files, SQL columns, or `localStorage`. API keys live only in `SecretStore` / `AsyncSecretStore`.
2. **Validate before save.** Probe a newly entered key or server URL with `Engine::discover_endpoint_with_secrets` (using a temporary `MemorySecretStore`) before writing it to PostgreSQL, MySQL, Redis, or the OS Keychain. On failure, keep any previously saved key intact.
3. **Never echo secrets back to the UI.** Send `ConnectionStatus` (`has_key: bool`) and `ConnectionTestResult` (`ok`, `latency_ms`, `answered_by`, `error`) to the client. `Secret`, `LocalStorageStore`, `CachedAsyncSecretStore`, `RedisConfig`, and `RedisRespStore` all redact sensitive fields in `Debug`.
4. **Guard plaintext key transport.** `normalize_server_url` prepends `http://` only for loopback/private hosts and `https://` for public hosts. `allows_key_over_url` rejects sending credentials over plaintext public HTTP with `Error::UnsafeKeyUrl`.
5. **Invalidate caches on mutation.** When wrapping a database or Redis store in `CachedAsyncSecretStore`, call `cache.invalidate(service)` immediately after inserting, rotating, or deleting a key.

## Canonical `key_service` Names

Always use these standard service identifiers across your UI, backend, and credential store:

| Provider / Source | `key_service` value | Default Env Fallback (`EnvSecretStore`) |
| --- | --- | --- |
| Anthropic | `"anthropic"` | `ANTHROPIC_API_KEY` |
| OpenAI | `"openai"` | `OPENAI_API_KEY` |
| Google Gemini | `"google"` | `GEMINI_API_KEY`, `GOOGLE_API_KEY` |
| Custom server | Normalized `base_url` (no trailing `/` or `/v1`, e.g. `"http://127.0.0.1:8000"`) | `KAMIAI_KEY_<NORMALIZED>` |

For loopback servers, `EndpointConfig::resolve_key` and `resolve_key_async` automatically check canonical loopback aliases (`127.0.0.1`, `localhost`, `[::1]`, with/without `/v1`, and `local:` prefix). Non-loopback hosts are never expanded across spellings.

## UI Field-to-API Binding Table

| UI Control | Rust Field / Function (`kamiai`) | JSON Wire Shape | TypeScript (`snippets/ui/types.ts`) |
| --- | --- | --- | --- |
| Active model / routing selector | `UiConfig::selected_target` | `"auto"` \| `{"provider":"id"}` \| `{"pinned":{"endpoint":"e","model":"m"}}` | `Target` |
| Spend policy radio / select | `UiConfig::policy.spend` | `"free_only"` \| `"free_preferred_with_consent"` \| `{"budgeted":{"limit_microdollars":500000}}` \| `"unrestricted"` | `SpendPolicy` |
| Locality policy select | `UiConfig::policy.locality` | `"local_machine_only"` \| `"private_network"` \| `"any"` | `LocalityPolicy` |
| Budget cap input (USD -> microdollars) | `UiConfig::budget_microdollars` | `number \| null` (`Math.round(usd * 1_000_000)`) | `UiConfig.budget_microdollars` |
| Default tier select | `UiConfig::default_tier` | `"cheap"` \| `"standard"` \| `"strong"` | `Tier` |
| Reasoning effort select | `UiConfig::default_effort` | `"off"` \| `"low"` \| `"medium"` \| `"high"` \| `"max"` \| `null` | `Effort \| null` |
| Auto-discover local ports toggle | `UiConfig::probe_local` | `boolean` | `UiConfig.probe_local` |
| Enabled built-in providers | `UiConfig::enabled_providers` | `string[]` (empty = all non-local built-ins) | `UiConfig.enabled_providers` |
| Add / rotate API key form | Validate via `discover_endpoint_with_secrets`, then write to store + `invalidate` | `POST /api/kamiai/keys/:service` `{ "key": "..." }` | `KamiaiUiClient.saveKey` |
| Remove API key action | Delete from store + `invalidate` | `DELETE /api/kamiai/keys/:service` | `KamiaiUiClient.removeKey` |
| Add custom server form | `UiConfig::add_custom_server(url, name, has_key)` | `POST /api/kamiai/servers` `{ "address", "name?", "key?" }` | `KamiaiUiClient.addServer` |
| Remove custom server action | `UiConfig::remove_custom_server(id_or_url)` | `DELETE /api/kamiai/servers` `{ "id": "..." }` | `KamiaiUiClient.removeServer` |
| Manual / pinned model ID | `UiConfig::pinned_models` | `PinnedModelEntry[]` | `PinnedModelEntry` |
| Connection list & status badges | `kamiai::ui::discover_status(...)` | `ConnectionStatus[]` | `ConnectionStatus[]` |
| Data-destination disclosure | `kamiai::ui::destination_summary(ep)` | `ConnectionStatus.destination_summary` | `ConnectionStatus.destination_summary` |
| Test connection button | `kamiai::ui::test_connection(...)` | `POST /api/kamiai/test` `{ "endpoint_id", "model_id?" }` | `ConnectionTestResult` |
| Paid fallback consent modal | `Err(Error::ConsentRequired(quote))` -> retry with `req.consent_granted = true` | `{ "status": "consent_required", "quote": FallbackQuote }` | `FallbackQuote` |
| Streaming text & cancel button | `Engine::infer_stream` + `StopHandle::stop()` | SSE / IPC stream + cancel endpoint | `StopHandle` / `AbortController` |

## Standard Authentication & Data-Store Matrix

Choose the adapter matching your application's architecture:

| Data Store | Recommended Adapter | Multi-Tenant Support | Boilerplate Snippet |
| --- | --- | --- | --- |
| **PostgreSQL** | `stores::SqlSecretStore::postgres` + `CachedAsyncSecretStore` | `SqlTableSchema::tenant_column` + `.with_tenant(id)` | [`snippets/auth/postgres_sqlx.rs`](snippets/auth/postgres_sqlx.rs) |
| **MySQL** | `stores::SqlSecretStore::mysql` + `CachedAsyncSecretStore` | `SqlTableSchema::tenant_column` + `.with_tenant(id)` | [`snippets/auth/mysql_sqlx.rs`](snippets/auth/mysql_sqlx.rs) |
| **SQLite** | `stores::SqlSecretStore::sqlite` + `CachedAsyncSecretStore` | `SqlTableSchema::tenant_column` + `.with_tenant(id)` | Use `SqlDialect::Sqlite` with `SqlQueryRunner` |
| **Redis** (loopback / private) | `stores::RedisRespStore` (`GET` or `HGET`) | `RedisConfig::tenant_id` | [`snippets/auth/redis_store.rs`](snippets/auth/redis_store.rs) |
| **Redis** (TLS `rediss://`) | `AsyncFnSecretStore` wrapping a TLS Redis client | Prefix key with `{tenant_id}:{service}` | [`snippets/auth/redis_store.rs`](snippets/auth/redis_store.rs) |
| **Browser `localStorage`** | Non-secret `UiConfig` in `localStorage`; opt-in BYOK via `stores::LocalStorageStore` + `req.with_secrets(...)` | Per-request override on shared `Engine` | [`snippets/auth/localstorage_bridge.rs`](snippets/auth/localstorage_bridge.rs) + [`snippets/ui/storage.ts`](snippets/ui/storage.ts) |
| **OS Keychain** (desktop) | Custom `SecretStore` wrapping `keyring` / Keychain API | Per-OS-user keychain entry | [`snippets/auth/os_keychain.rs`](snippets/auth/os_keychain.rs) |
| **Environment variables** | `EnvSecretStore` (default fallback in `ChainedSecretStore`) | Single-tenant / server-wide | Built-in (`kamiai::EnvSecretStore`) |

### Recommended Chain Order

For server apps combining Redis, SQL, and environment defaults:

1. `CachedAsyncSecretStore` (in-memory TTL, e.g. 30 to 60 seconds, invalidated on write)
2. `AsyncChainedSecretStore`:
   - `RedisRespStore` (fast shared cache across replicas)
   - `SqlSecretStore` (PostgreSQL or MySQL source of truth, with `SecretDecoder` for decryption at rest)
   - `EnvSecretStore` (operator-provided fallback keys)

For multi-tenant SaaS or BYOK apps sharing one `Engine`, attach a tenant-scoped store per request using `req.with_async_secrets(...)` or `req.with_secrets(...)`. When a per-request secret override is present on a request, `Engine` automatically bypasses the shared discovery cache for key-bearing dynamic endpoints so tenant credentials never collide.

## Step-by-Step Integration Procedure

1. **Inspect the host app.** Locate its settings UI, backend router/IPC layer, config storage, and secret storage.
2. **Persist `UiConfig`.** Store serialized `kamiai::ui::UiConfig` in the host app's existing config file, SQL settings column, or `localStorage` (`"kamiai:config"`). Never store API keys in `UiConfig`.
3. **Wire credential lookup.** Implement or compose a `SecretStore` / `AsyncSecretStore` using `kamiai::stores::*` and `snippets/auth/*`. Wrap DB/Redis lookups in `CachedAsyncSecretStore` and invalidate entries on key write/delete.
4. **Expose backend routes or IPC commands.** Implement the contract from [`snippets/backend/axum_routes.rs`](snippets/backend/axum_routes.rs) (REST) or [`snippets/backend/tauri_commands.rs`](snippets/backend/tauri_commands.rs) (desktop IPC):
   - `GET /api/kamiai/config`, `PUT /api/kamiai/config`
   - `GET /api/kamiai/connections`
   - `POST /api/kamiai/keys/:service`, `DELETE /api/kamiai/keys/:service`
   - `POST /api/kamiai/servers`, `DELETE /api/kamiai/servers`
   - `POST /api/kamiai/test`
   - `POST /api/kamiai/infer`
5. **Add or bind the UI.** Drop in [`snippets/ui/react/KamiaiSettingsPage.tsx`](snippets/ui/react/KamiaiSettingsPage.tsx) (+ CSS) or [`snippets/ui/html/settings.html`](snippets/ui/html/settings.html), or bind existing form controls to [`snippets/ui/client.ts`](snippets/ui/client.ts) and [`snippets/ui/types.ts`](snippets/ui/types.ts).
6. **Handle consent and errors.** On `Error::ConsentRequired(quote)`, show the `FallbackQuote` (`endpoint_id`, `model_id`, `estimate`) and retry with `consent_granted: true` only after explicit user approval. Display all other failures using `kamiai::ui::describe_error(&err)`.
7. **Run verification.** Check every item below before finishing.

## Verification Checklist

- [ ] `UiConfig` JSON persisted on disk/DB/`localStorage` contains zero API keys or tokens.
- [ ] `ConnectionStatus` responses expose only `has_key: bool`, never raw secret strings.
- [ ] Entering an invalid API key fails validation and does NOT overwrite a working saved key.
- [ ] Entering a plaintext public `http://` server URL with a key is rejected with `Error::UnsafeKeyUrl`.
- [ ] Rotating or deleting a key invalidates `CachedAsyncSecretStore` immediately.
- [ ] Per-request overrides (`req.with_secrets` / `req.with_async_secrets`) isolate credentials across concurrent tenants.
- [ ] `Error::ConsentRequired` pauses before any paid network request and resumes only when approved.
- [ ] Connection test reports `ok`, `latency_ms`, and `answered_by` on success and a secret-safe message on failure.
