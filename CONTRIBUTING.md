# Contributing

Bug reports and pull requests are welcome. For a larger change, please open an issue first.

Before you send a pull request:

```bash
cargo fmt
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-features
cargo test --no-default-features
```

- Give every change in behaviour a test. The tests run against stand-in servers on your own machine, so they need no key and no network.
- When you change what is sent to a service, link the page of its documentation, and run the checks in `tests/live_providers.rs` for it if you have a key.
- Never put a real key, or the address of a machine of yours, in a test, an issue or a log.

## Releasing

Merging to `main` publishes to crates.io only when the merge raises `version` in `Cargo.toml` above the newest published version. In that pull request, also run `cargo check` so `Cargo.lock` follows, and describe the version in `CHANGELOG.md`. The `Publish` workflow then runs the tests, publishes, and makes the tag and the GitHub release. A published version is permanent, so every other merge leaves crates.io alone.

By contributing you agree that your work is under the [MIT license](LICENSE).
