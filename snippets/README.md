# kamiai Integration Snippets

Copy-paste boilerplate for connecting `kamiai` to real application UIs, backends, and credential stores. Start with [`../HANDOFF.md`](../HANDOFF.md) for the complete integration guide and agent prompt.

Note: Rust files under `snippets/` are reference boilerplate templates showing external crate patterns (`sqlx`, `redis`, `axum`, `keyring`, `tauri`) without adding those crates as dependencies of `kamiai`. Copy the file you need into your host application and adjust crate imports to match your `Cargo.toml`.

## Directory Index

### Authentication & Credential Stores (`auth/`)
- [`auth/README.md`](auth/README.md): Standard auth conventions, lookup keys, encryption at rest, cache invalidation, and `localStorage` security guidance.
- [`auth/postgres_sqlx.rs`](auth/postgres_sqlx.rs): `SqlSecretStore::postgres` runner for `sqlx::PgPool` with tenant scoping, decryption hook, and `CachedAsyncSecretStore`.
- [`auth/mysql_sqlx.rs`](auth/mysql_sqlx.rs): `SqlSecretStore::mysql` runner for `sqlx::MySqlPool` with tenant scoping, decryption hook, and `CachedAsyncSecretStore`.
- [`auth/redis_store.rs`](auth/redis_store.rs): Built-in `RedisRespStore` (`GET`/`HGET`) and TLS `rediss://` `AsyncFnSecretStore` adapter, plus Redis -> SQL -> Env chaining.
- [`auth/localstorage_bridge.rs`](auth/localstorage_bridge.rs): Non-secret config in `localStorage` vs. opt-in per-request BYOK credential forwarding with `LocalStorageStore`.
- [`auth/os_keychain.rs`](auth/os_keychain.rs): Desktop OS Keychain `SecretStore` with validate-before-save.

### Frontend UI (`ui/`)
- [`ui/types.ts`](ui/types.ts): TypeScript types matching `kamiai::ui`, `kamiai::policy`, `kamiai::provider`, and `kamiai::cost` JSON shapes.
- [`ui/storage.ts`](ui/storage.ts): Browser `localStorage` helpers for non-secret `UiConfig` and opt-in BYOK credentials.
- [`ui/client.ts`](ui/client.ts): Transport-agnostic `KamiaiUiClient` supporting REST (`fetch`) and desktop IPC (Tauri `invoke`).
- [`ui/react/KamiaiSettingsPage.tsx`](ui/react/KamiaiSettingsPage.tsx): Accessible React settings page and `ConsentDialog` component with zero third-party UI library dependencies.
- [`ui/react/kamiai-settings.css`](ui/react/kamiai-settings.css): Scoped themeable stylesheet for `KamiaiSettingsPage`.
- [`ui/html/settings.html`](ui/html/settings.html): Standalone zero-framework HTML + vanilla JS settings page boilerplate.

### Backend Transports (`backend/`)
- [`backend/axum_routes.rs`](backend/axum_routes.rs): REST API router implementing `/api/kamiai/*` including HTTP 402 `consent_required` handling.
- [`backend/tauri_commands.rs`](backend/tauri_commands.rs): Desktop Tauri command handlers backed by `UiConfig` file persistence and OS Keychain.
