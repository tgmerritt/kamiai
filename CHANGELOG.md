# Changelog

## 0.2.0

- Async credential lookup (`AsyncSecretStore`), composable secret stores (`EnvSecretStore`, `ChainedSecretStore`, `AsyncChainedSecretStore`, `CachedAsyncSecretStore`, `ScopedSecretStore`, `ScopedAsyncSecretStore`, `FnSecretStore`, `AsyncFnSecretStore`, `SyncSecretStore`), and per-request credential overrides (`InferenceRequest::with_secrets` / `with_async_secrets`).
- Standard data-store credential adapters in `kamiai::stores`: `SqlSecretStore` (PostgreSQL, MySQL, SQLite), `RedisRespStore` (zero-dependency RESP2), and `LocalStorageStore`.
- Non-secret UI configuration and connection status helpers in `kamiai::ui`, agent integration prompt (`HANDOFF.md`), and boilerplate `snippets/` for auth stores, React/HTML UIs, Axum REST routes, and Tauri IPC commands.

## 0.1.0

First public version.
