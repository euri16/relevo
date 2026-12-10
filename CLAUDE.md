# CLAUDE.md

Read and follow [AGENTS.md](AGENTS.md) and [docs/design.md](docs/design.md) before making changes in this repository.

## Quick reminders

- Rust 1.93 MSRV, Apache-2.0 compatible dependencies only, keep `Cargo.lock` updated.
- Never put secrets in the repo or on CLI arguments; coordinator stores only `blake3:` token hashes.
- Run `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and `cargo test` before pushing.
- Plain, concrete English in code, commits, and docs; no em dashes or en dashes as pauses.
- Repo skills are available under `.claude/skills/` (symlinked to `.agents/skills/`).
