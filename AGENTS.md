# AGENTS.md

Guidelines for coding agents and contributors working in the `relevo` repository.

## Project overview

`relevo` is an Apache-2.0 Rust binary (MSRV 1.93, edition 2024) that runs each build on the machine that will finish it first. The authoritative design specification lives in [docs/design.md](docs/design.md). Follow it closely; if a requirement cannot be met as written, explain why before changing direction.

## Architecture map

| Path | Responsibility |
|---|---|
| `src/main.rs` | CLI entrypoint (`clap`) and JSON stderr logging (`tracing`) |
| `src/config.rs` | TOML + `RELEVO_*` env config for coordinator, worker, client, and kinds |
| `src/protocol.rs` | Shared HTTP/JSON payloads, NDJSON stream events, workspace hashing |
| `src/security.rs` | BLAKE3 token hashing, constant-time compare, `lstat` UID ownership checks, safe relative paths |
| `src/placement.rs` | `fastest` and `priority` (`last_resort`) placement policies, `finish(w)` formula, `kinds`/`max_job_mb` filters |
| `src/store.rs` | SQLite persistence (WAL) for placements, EWMA stats, and Remote Build Cache LRU index |
| `src/cache.rs` | Per-tenant HTTP Remote Build Cache storage, atomic streaming PUT, and LRU eviction |
| `src/sync.rs` | BLAKE3 manifest scanning/diffing, constant-memory streaming zstd tar extraction, fetch globs |
| `src/shard.rs` | Gradle module/class test discovery, shard planning, and JUnit XML summary aggregation |
| `src/tls.rs` | Optional native `rustls` TLS server acceptor and custom CA certificate HTTP client builder |
| `src/memory.rs` | Multi-source free memory (lowest wins: `machine`, `cgroup`, `container`, `command`), process-tree `RssAnon` sampler, cgroup v2 helper, daemon detection, `statvfs` |
| `src/admission.rs` | External memory broker hook (`acquire`, `renew`, `release`) |
| `src/solo.rs` | The lock that keeps local jobs without a memory turn to one at a time (`require_local_turn`) |
| `src/isolate.rs` | Client `isolate_command` hook for local jobs that are not Gradle builds, and the hidden `relevo isolate-exec` shim that runs it and then `exec`s the job |
| `src/local_oom.rs` | Whether the kernel OOM-killed a job the client ran here: a thread follows `memory.events` of the job's cgroup, which is gone by the time the job is reaped |
| `src/coordinator.rs` | Axum coordinator service, tenant/worker/admin auth, batch placement, build cache, Prometheus `/metrics`, ticket expiry reaper |
| `src/worker.rs` | Axum worker service, heartbeats, streaming uploads, process-group jobs, NDJSON streaming, `follow`, cancel, workspace cleanup |
| `src/client.rs` | `place`, `run` (`--summary`, lifelines), `test` (sharded), `status`, `ticket`, ticket renewal, fallback-to-local logic |
| `src/runs.rs` | Local run metadata/log persistence, compiler/test error extraction, compact summaries, stable CLI exit codes |
| `src/agent.rs` | Detached runs (`--detach`, `wait`, `logs`, `cancel`), `explain`, and `/v1/admin/*` client calls |
| `src/mcp.rs` | Thin stdio MCP server (`relevo mcp`) built on `rmcp` over the same client/run core |
| `skills/relevo/SKILL.md` | End-user / coding-agent Agent Skill (separate from developer skills in `.agents/skills/`) |
| `assets/relevo.gradle` | Embedded Gradle init script (Gradle 7/8/9 + `--configuration-cache` + `HttpBuildCache`) |
| `assets/gradlew-wrapper.sh` | Optional lightweight shell wrapper (`relevo gradlew-wrapper`) skipping local Gradle JVM startup |
| `tests/integration.rs` | Multi-tenant localhost coordinator + 2 workers + streaming + fetch + fallback + admission tests |
| `tests/gradle_integration.rs` | Real Gradle 8.14.2 and 9.0.0 tests with wrapper, JDK 17, and `--configuration-cache` |
| `tests/review_regressions.rs` | Regression tests covering the v1 independent review findings |
| `tests/review_coverage.rs` | Extended coverage: live Gradle 8.13/9.1.0 daemon, included builds, cancel, worker death, timeouts, concurrency, malicious HTTP tar |
| `tests/node_failures.rs` | Jobs a worker cannot start or that need something only this machine has |
| `tests/overload.rs` | Memory protections, with a scripted memory broker: turns required here, a lease asked back, a worker that hangs, pauses |
| `tests/isolate.rs` | Client `isolate_command`: the hook's parent becomes the job, `{mb}` from the placement or the kind, Gradle skipped, failing hooks never stop the job, OOM kills reported (the real one is `--ignored` and needs `RELEVO_TEST_ISOLATE_COMMAND`) |
| `tests/agent_ready.rs` | Agent CLI (`--summary`, `--detach`/`wait`/`logs`/`cancel`, `explain`, lifelines, exit codes), client vs admin key isolation, and `relevo mcp` stdio JSON-RPC |

## Non-negotiable rules

1. **Dependencies and MSRV:** keep dependencies small, actively maintained, and compatible with Apache-2.0. Maintain `rust-version = "1.93"` and commit `Cargo.lock`.
2. **Never put secrets in git or on command lines:** tokens belong in `0600` config files, environment variables, or stdin (`relevo hash-token`). The coordinator stores only `blake3:` hashes.
3. **Never lose a build to relevo:** any failure before a remote job starts (coordinator down, worker unreachable, admission rejected, upload error) must fall back cleanly to local execution.
4. **Strict tenant isolation:** every coordinator query, worker snapshot, ticket lookup, and SQLite query must filter by the authenticated tenant. Never expose one tenant's workers, jobs, or history to another.
5. **Path safety:** never follow symlinks when checking directory ownership or extracting tar archives. Always validate relative sync paths against `..` and absolute paths.
6. **Gradle configuration cache rules:**
   - Never mutate projects or tasks in `assets/relevo.gradle`, with one exception: a build placed locally sets `RELEVO_ACTIVE=1` on its `Exec` tasks and on those of its included builds and `buildSrc`, lazily (`withType(Exec).configureEach` through `gradle.lifecycle.beforeProject`). A `gradlew` such a task runs may connect to an idle daemon that descends from no process of the build, where `relevo place` cannot find the build's memory turn, so without the variable it would wait for a second turn until the build ends.
   - Never use `StartParameter.setSettingsFile`, `setBuildFile`, or `gradle.buildFinished` (removed or incompatible with Gradle 9 / configuration cache).
   - Never place ephemeral values (ticket ID, lease, streams) in `BuildServiceParameters`.
   - Confirm remote worker health and finish the upload sync (`relevo place --prepare`) BEFORE modifying `StartParameter`.
7. **Prose and commits:** write code, comments, commit messages, and documentation in plain, concrete English. Do not use em dashes or en dashes as pauses. Keep commits small and focused.
8. **Verification gate before pushing:** all three must pass with zero warnings:
   ```sh
   cargo fmt --check
   cargo clippy --all-targets -- -D warnings
   cargo test
   ```

## Repository skills

Task-specific runbooks live in `.agents/skills/` (also linked at `.claude/skills/`):

- `relevo-dev`: building, running unit/integration/Gradle tests, and adding endpoints or modules.
- `relevo-placement`: editing placement policies (`fastest`, `priority`, `last_resort`), EWMA learning, and multi-source memory reporting.
- `relevo-gradle-init`: maintaining `assets/relevo.gradle` across Gradle 8 and 9 with `--configuration-cache`.
- `relevo-ops`: deploying coordinator and per-tenant workers on a private network, token hashing, memory commands, and admission hooks.
