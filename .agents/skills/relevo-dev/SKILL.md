---
name: relevo-dev
description: >-
  Build, lint, test, and extend the relevo Rust codebase. Use when adding or modifying
  Rust modules, CLI subcommands, HTTP endpoints, or integration tests.
---

# relevo development workflow

## Environment notes

- Minimum Rust version: `1.93` (edition `2024`).
- Keep dependencies minimal, widely used, and Apache-2.0 compatible. Always keep `Cargo.lock` in sync.
- If the default `$HOME/.cargo` is read-only in a sandboxed environment, set `CARGO_HOME` to a writable cache directory (for example `CARGO_HOME=/home/$USER/.cache/cargo`).

## Verification commands

Run all checks before committing or pushing:

```sh
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```

Run targeted suites while iterating:

```sh
# Fast unit tests only (~1 s)
cargo test --lib

# Multi-tenant coordinator + worker integration tests
cargo test --test integration

# Real Gradle 8.14.2 and 9.0.0 configuration-cache tests (requires JDK 17)
cargo test --test gradle_integration
```

Check prose for disallowed pause dashes in changed docs and code:

```sh
! grep -rnP '[\x{2013}\x{2014}]' src/ tests/ assets/ examples/ docs/ README.md AGENTS.md CLAUDE.md .agents/
```

## Conventions when adding features

1. **Protocol changes:** define request/response types in `src/protocol.rs` with `#[serde(default)]` on new optional fields so clients and workers degrade cleanly.
2. **Tenant isolation:** every coordinator endpoint authenticated with a tenant token must scope reads and writes by `tenant_cfg.name`. Never leak another tenant's workers, tickets, or SQLite rows.
3. **Fallback guarantee:** client-side remote errors before receiving `JobStreamEvent::Started` must cancel the ticket and execute locally.
4. **Async test rule:** in integration tests that spawn in-process Axum servers alongside child `relevo` binaries, use `tokio::process::Command` (and `#[tokio::test(flavor = "multi_thread")]` for heavy tests) so child processes never starve the Tokio runtime.
5. **Config coverage:** whenever `CoordinatorConfig`, `WorkerConfig`, or `ClientConfig` changes, update `examples/*.toml` and verify `config::tests::example_configs_parse_cleanly`.
