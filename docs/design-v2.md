# relevo: design v2

relevo v2 builds on v1 (dynamic placement, multi-tenant isolation, BLAKE3/zstd sync, Gradle 8/9 init script) with three high-return additions: a per-tenant HTTP Remote Build Cache, streaming uploads with optional native TLS and wrapper mode, and distributed test sharding across workers.

Non-goals remain unchanged: no Windows support, no generic task-level Remote Execution for arbitrary non-hermetic Gradle compilation tasks, and no web UI.

## 1. Per-tenant Remote Build Cache

Gradle natively supports an HTTP Remote Build Cache (`HttpBuildCache`) using standard `GET`, `HEAD`, and `PUT` requests against a cache URL. Adding this endpoint directly to `relevo coordinator` lets workers and clients share compiled task outputs across machines without running a separate cache service.

### HTTP API

- `GET /v1/cache/{key}`: returns `200 OK` streaming the cached entry body, or `404 Not Found`.
- `HEAD /v1/cache/{key}`: returns `200 OK` with `Content-Length`, or `404 Not Found`.
- `PUT /v1/cache/{key}`: streams the body into a temporary file, renames it atomically into place, records it in SQLite, and enforces the tenant's LRU quota.

Authentication accepts any of:
- `Authorization: Bearer <tenant_token>`
- `Authorization: Basic base64("relevo:<tenant_token>")`
- `Authorization: Basic base64("job:<job_token>")` (scoped to the active ticket's tenant, automatically injected by workers into remote job environments so remote Gradle builds never receive the tenant's long-lived token)

### Storage and LRU eviction

- Keys are validated strictly (1 to 128 ASCII alphanumeric, `-`, or `_` characters).
- Entries live on disk at `<cache_dir>/<tenant>/<key[0..2]>/<key>`.
- Metadata lives in SQLite (`cache_entries(tenant, cache_key, size_bytes, last_access)`).
- Each `PUT` enforces `max_cache_gb` (configurable in `coordinator.toml`, overridden by `RELEVO_MAX_CACHE_GB`) per tenant by evicting the least recently accessed entries for that tenant until usage is within quota.

### Gradle integration

`assets/relevo.gradle` configures `settings.buildCache { remote(HttpBuildCache) { ... } }` inside `gradle.settingsEvaluated` whenever `RELEVO_CACHE=1` or `RELEVO_CACHE_URL` is set in the environment. Because `settingsEvaluated` configures settings (never mutating projects) and reads environment variables via `ProviderFactory`, it stays compatible with `--configuration-cache` and isolated projects on Gradle 8 and 9, and runs on both local and remote worker invocations (`RELEVO_ACTIVE=1`). If the coordinator is unreachable, Gradle disables the remote cache for that build and continues locally.

## 2. Streaming uploads, optional wrapper, TLS, and metrics

### Constant-memory streaming upload

`POST /v1/workspaces/{hash}/upload` streams the incoming HTTP request body directly through a bounded channel into the zstd decoder and tar extractor on a blocking worker thread, removing the v1 512 MiB in-memory buffer limit and keeping worker memory constant regardless of repository size.

### Optional `relevo gradlew-wrapper`

`relevo gradlew-wrapper` prints a small POSIX shell script that intercepts `./gradlew` before the local Gradle JVM starts. When `RELEVO_ACTIVE=1` or `RELEVO_DISABLE=1`, it executes `./gradlew` directly; otherwise it invokes `relevo run --kind gradle -- ./gradlew "$@"`, saving local JVM startup time on remote builds while falling back to `./gradlew` if `relevo` is unavailable.

### Optional native TLS (`rustls`)

Coordinator and worker configs accept optional `tls_cert` and `tls_key` PEM file paths (`RELEVO_TLS_CERT`, `RELEVO_TLS_KEY`). Clients, workers, and coordinators accept an optional `tls_ca_cert` PEM path (`RELEVO_TLS_CA_CERT`) to trust a private CA. When unset, services serve plain HTTP on loopback or private networks as in v1.

### Prometheus metrics (`GET /metrics`)

The coordinator exposes aggregate Prometheus text metrics at `GET /metrics`. The scrape needs a Bearer key: an admin key or a dedicated metrics key (`metrics_token_hashes`, or `RELEVO_METRICS_TOKEN_HASH` as a comma-separated list). A metrics key can read `/metrics` and nothing else. Tenant client keys and worker tokens get `403`, and a missing or unknown key gets `401`.
- `relevo_placements_total{policy,outcome}`
- `relevo_active_tickets`
- `relevo_workers_healthy` and `relevo_workers_total`
- `relevo_cache_hits_total`, `relevo_cache_misses_total`, `relevo_cache_puts_total`
- `relevo_cache_bytes_served_total`, `relevo_cache_bytes_stored_total`

No tenant names, tokens, or directory paths appear in `/metrics`. `GET /health` stays open for monitors and reports only `{"status":"ok","workers_total":N,"workers_healthy":M}` (configured workers across all tenants, and how many of them heartbeated within `worker_timeout_secs`).

## 3. Distributed test sharding (`relevo test`)

Instead of splitting arbitrary compilation tasks, v2 distributes independent test suites across multiple healthy workers in parallel.

### Batch placement (`POST /v1/placements/batch`)

The client submits a list of shard specs (`shard_id`, `key`, `args`). The coordinator:
1. Looks up historical EWMA durations for each shard key in SQLite.
2. Sorts shards in Longest Processing Time first (LPT) order so the slowest shards get first pick of the best workers.
3. Evaluates each shard using the active placement policy (`fastest` or `priority` with `last_resort`), immediately reserving its ticket memory and slot before evaluating the next shard so shards naturally spread across workers.
4. Returns one `PlacementResponse` per shard in the original shard order.

### Shard discovery and execution (`relevo test`)

`relevo test [--kind K] [--dir DIR] [--shards N] [--by auto|module|class] [--fetch GLOB]... -- <command>`:
- **Module discovery (`--by module`):** parses Gradle `settings.gradle` / `settings.gradle.kts` `include(...)` declarations, selects subprojects containing a `src/test` directory, and packs module test tasks (for example `:core:test`, `:data:test`) into up to `N` shards.
- **Class discovery (`--by class`):** scans `**/src/test/**` for `*Test.kt`, `*Test.java`, `*Tests.kt`, and `*Tests.java`, resolves fully qualified class names, partitions them across `N` shards, and runs Gradle with `--tests <fqcn>`.
- **Auto (`--by auto`, default):** uses module sharding when multiple testable modules exist, otherwise class sharding for Gradle, or passes `RELEVO_SHARD_INDEX` and `RELEVO_SHARD_TOTAL` environment variables to generic commands.
- **Parallel run and reporting:** uploads once per distinct target worker, executes all shards concurrently with prefixed output (`[shard-1 @ worker] ...`), fetches `**/build/test-results/**` and `**/build/reports/**` without clobbering sibling shards, parses JUnit XML `<testsuite>` totals, prints a consolidated summary, and exits with `0` only if every shard succeeded. Any shard whose remote worker fails before start falls back to local execution.
