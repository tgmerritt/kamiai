# Standard Authentication & Credential Lookup Conventions

`kamiai` never dictates where your application stores secrets. Instead, it resolves every API key through `kamiai::SecretStore` (synchronous) or `kamiai::AsyncSecretStore` (async).

## Canonical Service Keys

Use consistent service names so UI forms, database rows, Redis keys, and environment fallbacks all agree:

- `"anthropic"` (env fallback: `ANTHROPIC_API_KEY`)
- `"openai"` (env fallback: `OPENAI_API_KEY`)
- `"google"` (env fallback: `GEMINI_API_KEY`, `GOOGLE_API_KEY`)
- Custom servers: normalized `base_url` produced by `kamiai::normalize_server_url` (no trailing `/` or `/v1`, e.g. `"http://127.0.0.1:8000"`). Env fallback: `KAMIAI_KEY_<NORMALIZED>`.

## Validate Before Save

When a user adds or rotates a key in your settings UI:

1. Put the candidate key into a temporary `MemorySecretStore`.
2. Call `engine.discover_endpoint_with_secrets(&endpoint, &SyncSecretStore::new(temp)).await` (or `kamiai::ui::test_connection`).
3. Only if it succeeds, persist the key into your real store (PostgreSQL, MySQL, Redis, or OS Keychain).
4. If the store is wrapped in `CachedAsyncSecretStore`, call `cache.invalidate(service)` right after writing or deleting.
5. Return `{ "ok": true }` or `ConnectionStatus` (`has_key: true`) to the UI. Never return the key value itself.

## Encryption at Rest

Both `SqlSecretStore` and `RedisRespStore` accept `.with_decoder(decoder: SecretDecoder)`. Pass a decryption closure (for example AES-256-GCM or envelope decryption using your app's KMS/master key) so ciphertext stays encrypted in the database and is decrypted only inside `Secret::new(...)` right before sending a request.

## Transport Safety

- `allows_key_over_url(url)` permits sending API keys over `https://` anywhere, and over `http://` only on loopback (`127.0.0.1`, `localhost`, `[::1]`), RFC1918 private LANs, link-local, Tailscale CGNAT (`100.64.0.0/10`), `.local`, and `.ts.net`.
- `RedisRespStore` rejects plaintext `redis://` connections to public hosts by default (`allow_remote_plaintext: false`). For managed cloud Redis using `rediss://`, wrap a TLS-capable Redis client crate in `AsyncFnSecretStore`.
- HTTP redirects are disabled on `Engine`'s client so credentials never leak across hosts.

## Multi-Tenant & Per-Request Overrides

Share a single `Engine` across requests (to preserve discovery caches, health breakers, and concurrency controllers) and attach tenant-specific credentials per call:

```rust,ignore
let tenant_store = Arc::new(ScopedAsyncSecretStore::new(shared_db_store.clone(), tenant_id));
let req = InferenceRequest::new("Summarize this note.")
    .with_async_secrets(tenant_store);
let resp = engine.infer(&req).await?;
```

When `req` carries a secret override, `Engine` skips the shared discovery cache for dynamic endpoints that use `key_service` so one tenant's credentials never populate another tenant's cache entry.

## Browser `localStorage` Guidance

- **Recommended default:** Store only non-secret `UiConfig` in `localStorage` (`"kamiai:config"`). Keep API keys on the backend (PostgreSQL, MySQL, Redis, OS Keychain, or env vars).
- **Opt-in BYOK mode:** If your app explicitly supports bring-your-own-key from the browser, warn users that `localStorage` is readable by any JavaScript running on the origin (XSS risk) and persists on shared devices. Send keys only over HTTPS, construct a per-request `LocalStorageStore` on the backend, attach it with `req.with_secrets(...)`, and never log or persist the incoming header.
