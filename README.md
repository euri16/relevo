# relevo

**Remote builds for humans and coding agents.**

relevo runs each build on the machine that will finish it first. A client asks a coordinator where a job should run. The coordinator weighs each worker's free memory, load, configured speed, warm workspaces and measured history, then picks one worker: the client's own machine or another one. When a remote worker is chosen, relevo syncs the working tree there, runs the command, streams stdout and stderr back live, fetches the build outputs and exits with the command's exit code.

Gradle works transparently through a small init script in `~/.gradle/init.d/relevo.gradle`, with no changes to project build files. Any other CLI build tool (Kotlin/kotlinc, Amper, Cargo, Bazel, Maven, Make) works through `relevo run`. Coding agents can use compact error summaries (`--summary`), detached builds (`--detach` / `wait` / `logs` / `cancel`), `--json` output, placement explanations (`relevo explain`), an open Agent Skill (`skills/relevo/SKILL.md`), a built-in stdio MCP server (`relevo mcp`) and least-privilege client keys separate from admin keys.

## Architecture

```mermaid
flowchart LR
    Client["Client (relevo run / test / ./gradlew)"]
    Coord["Coordinator (HTTP/TLS + SQLite + Build Cache)"]
    WLocal["Local Worker (tenant OS user)"]
    WRemote1["Remote Worker A (tenant OS user)"]
    WRemote2["Remote Worker B (tenant OS user)"]

    WLocal -- "Heartbeat every 5 s (free MB, load, warm ws, daemons)" --> Coord
    WRemote1 -- "Heartbeat every 5 s" --> Coord
    WRemote2 -- "Heartbeat every 5 s" --> Coord

    Client -- "1. POST /v1/placements[/batch] (tenant token)" --> Coord
    Coord -- "2. ticket + worker URL + per-job token" --> Client
    Client -- "3. BLAKE3 manifest + streaming zstd tar + NDJSON + fetch" --> WRemote1
    WRemote1 <-- "GET/PUT /v1/cache/{key} (optional HttpBuildCache)" --> Coord
    Client -- "4. Renew every 20 s / DELETE with exit, secs, peak MB" --> Coord
```

Each tenant has its own token, worker pool, SQLite history and OS-user worker processes. One coordinator serves multiple tenants without sharing workspaces, caches or placement history across them.

## How relevo differs from Mirakle and Mainframer

[Mirakle](https://github.com/skrugly/mirakle) and [Mainframer](https://github.com/buildfoundation/mainframer) have had no commits since 2022, and both assume one fixed remote build host reached over SSH and rsync:

| Feature | Mirakle / Mainframer | relevo |
|---|---|---|
| Target selection | One fixed remote host | Dynamic across all healthy workers, including local |
| Placement policies | None | `fastest` (lowest expected finish time) or `priority` (ordered tiers + `last_resort`) |
| Learning | None | SQLite EWMA per job key (warm/cold duration, cold penalty, peak MB, upload time) |
| Memory accounting | None | Multiple sources per worker (lowest wins), plus optional external admission hook |
| Transport | SSH + rsync | HTTP service mode with ephemeral per-job tokens, BLAKE3 manifests and zstd tar |
| Multi-tenancy | Single user | Strict per-tenant tokens, worker pools, SQLite isolation and OS-user workers |
| Gradle 8 and 9 + CC | No release since 2022, untested on Gradle 9; Mirakle uses `buildFinished` listeners, which the configuration cache does not support | Tested on Gradle 8.14.2 and 9.0.0 with `--configuration-cache` |
| Failure mode | Fails the build | Falls back to local on any failure before the remote command starts |

## Placement policies

For every healthy candidate worker `w`, the coordinator estimates:

```text
finish(w) = wait(w) + upload(w) + duration(w) * contention(w)
```

- `duration(w)`: EWMA of measured durations for `(kind, repo, tasks)` on `w`, tracked separately for warm and cold runs (warm requires the workspace on `w`, plus a live daemon for daemon kinds like Gradle). Without history on `w`, scales the client worker's duration by `speed[w]`, or falls back to the kind default.
- `wait(w)`: `0` when `expected_peak_mb + memory_margin_mb` fits now and active jobs are below `max_jobs[w]`; otherwise simulated wait until running jobs free enough memory and slots.
- `upload(w)`: `0` for the client's own worker; otherwise EWMA of earlier syncs of that workspace to `w`, or a first-run size estimate.
- `contention(w)`: `1 + alpha * running_jobs(w) / cores(w)`.

```mermaid
flowchart TD
    Start["POST /v1/placements"] --> CheckLocal{"local_only pattern,<br/>RELEVO_WHERE=local,<br/>or no other healthy worker?"}
    CheckLocal -- Yes --> Local["Run on client_worker<br/>(client takes its turn via<br/>POST /v1/tickets/{id}/admit)"]
    CheckLocal -- No --> Filter["Filter by healthy, kinds,<br/>max_job_mb, and total capacity"]
    Filter --> Policy{"Coordinator policy"}

    Policy -- "fastest" --> Fastest["Pick lowest finish(w)<br/>(honour last_resort if others free;<br/>tie goes to client_worker)"]
    Policy -- "priority" --> PrioNow{"Any non-last_resort worker<br/>free now?"}
    PrioNow -- Yes --> Tier0["Lowest priority,<br/>then lowest finish(w)"]
    PrioNow -- No --> LrNow{"Any last_resort worker<br/>free now?"}
    LrNow -- Yes --> Tier1["Pick last_resort worker<br/>(lowest priority, then finish)"]
    LrNow -- No --> Tier2["Wait for shortest wait(w)<br/>(tie: non-last_resort, then priority)"]

    Fastest --> Admit{"Worker has<br/>admission hook?"}
    Tier0 --> Admit
    Tier1 --> Admit
    Tier2 --> Admit
    Admit -- No --> Done["Issue ticket + job_token"]
    Admit -- Yes --> Hook["Reserve, release the placement lock,<br/>POST /v1/admit -> hook acquire"]
    Hook -- Admitted --> Done
    Hook -- Rejected/Timeout --> Next["Leave that worker out and evaluate again,<br/>or fall back to local"]
```

## Sync, streaming and fetch lifecycle

```mermaid
sequenceDiagram
    participant C as Client
    participant S as Coordinator
    participant W as Remote Worker

    C->>S: POST /v1/placements (tenant token)
    S-->>C: worker, ticket, worker_url, job_token
    C->>W: POST /v1/workspaces/{hash}/manifest (job_token)
    W->>S: POST /v1/workers/verify-job-token (cached)
    W-->>C: needed[], deleted count
    opt needed is non-empty
        C->>W: POST /v1/workspaces/{hash}/upload (zstd tar)
        W-->>C: extracted count
    end
    C->>W: POST /v1/jobs (command + env)
    loop Every 20 s
        C->>S: POST /v1/tickets/{id}/renew
    end
    W-->>C: NDJSON stream (started, stdout, stderr, exit + peak_mb)
    Note over C,W: On disconnect, client can reattach via GET /v1/jobs/{id}/follow?since=seq<br/>Worker cancels orphaned jobs after 30 s
    C->>W: POST /v1/workspaces/{hash}/fetch-manifest + fetch-download
    W-->>C: zstd tar of build outputs / reports / test results
    C->>S: DELETE /v1/tickets/{id} (exit, seconds, peak_mb)
```

If any step fails before the `started` event arrives from the worker, the client cancels the ticket and runs the command locally.

A failed fetch fails the run with exit `74` (or the command's own code when it failed). One common cause: an output directory, such as `build/`, that is a symlink `follow_links` does not allow. The fetch never writes through such a link, so it stops there and a remote run exits `74` even when the command succeeded. Add the directory it points into to `follow_links` (or `RELEVO_FOLLOW_LINKS`), or stop symlinking it. A directory link `follow_links` allows but that points where you cannot write stops the fetch the same way.

## Build

Requires Rust 1.93 or newer:

```sh
cargo build --release
```

The single binary is at `target/release/relevo`.

## Quickstart: one coordinator and two workers

This example runs one coordinator and two workers for one tenant (`dev`) on a private network (or localhost for testing). Never pass tokens on the command line; pipe them on stdin to `relevo hash-token` or provide them via environment variables and `0600` config files.

### 1. Generate tokens and hashes

```sh
TENANT_TOKEN=$(head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n')
LOCAL_WORKER_TOKEN=$(head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n')
REMOTE_WORKER_TOKEN=$(head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n')

printf '%s' "$TENANT_TOKEN" | relevo hash-token
printf '%s' "$LOCAL_WORKER_TOKEN" | relevo hash-token
printf '%s' "$REMOTE_WORKER_TOKEN" | relevo hash-token
```

### 2. Configure and start the coordinator

Copy [examples/coordinator.toml](examples/coordinator.toml), fill in the three `blake3:...` hashes, and choose `policy = "fastest"` or `policy = "priority"`:

```sh
relevo coordinator --config coordinator.toml
```

Check health (no token required; the answer carries only aggregate worker counts):

```sh
curl http://127.0.0.1:7420/health
```

### 3. Configure and start two workers

Run one worker on the remote build machine and one on the client machine (both as the tenant's own OS user, never as root). Copy [examples/worker.toml](examples/worker.toml) for each host:

```sh
RELEVO_WORKER_TOKEN="$LOCAL_WORKER_TOKEN" relevo worker --config worker-local.toml
RELEVO_WORKER_TOKEN="$REMOTE_WORKER_TOKEN" relevo worker --config worker-remote.toml
```

Each worker reports free memory (taking the lowest across one or more configured sources: `machine`, `cgroup`, `container`, or an external command printing megabytes), cores, load, warm workspaces and live build daemons every 5 seconds.

### 4. Configure the client and run a job

Copy [examples/client.toml](examples/client.toml) to `~/.config/relevo/client.toml` (mode `0600`) or pass `--config` / environment variables:

```sh
export RELEVO_COORDINATOR_URL=http://127.0.0.1:7420
export RELEVO_TOKEN="$TENANT_TOKEN"
export RELEVO_CLIENT_WORKER=workstation

relevo status
relevo run --fetch "out/**" -- ./build.sh
```

Force a specific target for one run with `RELEVO_WHERE=local` or `RELEVO_WHERE=builder-1`.

### Keeping your machine out of memory trouble

By default a local job whose memory turn never comes runs anyway. On a machine that must not run out of memory, set `require_local_turn = true` in `client.toml`:

- a job refused a turn, or that waited `admission_wait_secs` for one, does not run and relevo exits `75`;
- when nobody can say whether there is room (the coordinator, the worker or the memory broker does not answer), jobs without a turn run one at a time, each under its `isolate_command`;
- a job inside another job of relevo runs within the memory of the one around it.

### Pausing a machine

`relevo admin pause NAME [--reason TEXT]` sends no more jobs to a worker, or to every worker of a machine (its `machine` name), until `relevo admin resume NAME`; the coordinator remembers it across restarts. Jobs already running there go on, and a paused worker still gives turns to the local jobs of its own machine. A worker whose last three jobs all went wrong gets no more either, unless one is sent by name with `--where`, until the oldest of them is a day old. `/health` counts both, as `workers_paused` and `workers_failing`.

### Isolating jobs that run on the client

A job that runs on your own machine (a local placement, or a fallback to local) can first go through a hook that moves it into a memory-capped unit of its own. Set `isolate_command` in `client.toml` (or `RELEVO_ISOLATE_COMMAND`):

```toml
isolate_command = "stack build isolate --mb {mb}"
```

- `{mb}` becomes the job's memory turn in megabytes: the peak the coordinator expects of the job, or the kind's `default_peak_mb` when the coordinator cannot be reached.
- The command is split on whitespace and run without a shell. Its parent process is the one that then becomes the job (relevo runs it from a small shim that `exec`s the command when the hook returns), so a hook that caps "my parent and its children" caps exactly the job, and relevo stays outside the cap to report how the job ended.
- Gradle builds (kind `gradle`, or a `gradlew` or `gradle` program) skip it: isolate those from a Gradle init script, which runs in the build's own JVM.
- A hook that fails, cannot start or takes more than 30 s never stops the job. relevo prints `[relevo] isolate_command failed (...); running without isolation` and runs the command anyway; on success it prints `[relevo] isolated: <the hook's last line>`.
- Without the key, or with `RELEVO_ISOLATE_COMMAND=""`, relevo runs local commands exactly as before.

When the kernel OOM-kills a job that runs on your machine, relevo says so instead of leaving a bare `137` or `143`: it prints `[relevo] the job was OOM-killed on this machine ...`, `--summary` adds a line `oom_killed=true`, `--json` has `"oom_killed": true` (as it does for a job killed on a worker), and `relevo explain` shows it for the run's ticket. The exit code stays the command's. Without a unit of its own the job shares relevo's cgroup, where a kill may be of something else, so there it counts only when the job itself ended by `SIGKILL` (`137`). A Gradle daemon killed in a cgroup of its own is not noticed.

## Gradle setup

Install the init script once:

```sh
mkdir -p ~/.gradle/init.d
relevo gradle-init > ~/.gradle/init.d/relevo.gradle
```

Then run `./gradlew` as usual:

```sh
./gradlew :app:assembleDebug --configuration-cache
```

relevo prints one line to stderr showing where the build ran (`[relevo] running on builder-1 (...)` or `[relevo] running locally on workstation (...)`), streams the build output and fetches `**/build/outputs/**`, `**/build/reports/**` and `**/build/test-results/**`.

### How `relevo.gradle` works with Gradle 8, Gradle 9 and the configuration cache

```mermaid
flowchart TD
    Invoke["./gradlew tasks --configuration-cache"] --> Init["init.d/relevo.gradle<br/>(before settings.gradle, buildSrc, includeBuild)"]
    Init --> VS["ValueSource: relevo place --kind gradle --prepare"]
    VS --> Check{"Placement result?"}

    Check -- "Local or fallback<br/>(returns 'local')" --> Service["Register AutoCloseable BuildService<br/>(BuildServiceParameters.None)"]
    Service --> LocalRun["Gradle runs project locally"]
    LocalRun --> Close["BuildService.close() finishes ticket<br/>(reuses CC on next local hit)"]

    Check -- "Remote + upload OK<br/>(returns 'remote:worker')" --> Stub["Write job spec into the stable stub dir<br/>(settings.gradle + RelevoRemoteRunTask)"]
    Stub --> Redirect["StartParameter.setCurrentDir/setProjectDir(stubDir)<br/>setTaskNames(['relevoRemoteRun'])<br/>setExcludedTaskNames([])"]
    Redirect --> RemoteRun["RelevoRemoteRunTask runs<br/>relevo run --ticket ID --skip-upload -- ./gradlew ..."]
    RemoteRun --> Cleanup["Stream stdout/stderr, fetch outputs,<br/>delete the used job spec"]
```

Useful Gradle controls:
- `-Prelevo.where=local` or `-Prelevo.where=<worker>` overrides placement for one invocation.
- `RELEVO_CACHE=1` enables Gradle's `HttpBuildCache` automatically against the coordinator's per-tenant `/v1/cache/` endpoint (works with `--build-cache --configuration-cache` on both local and remote workers).
- `RELEVO_DISABLE=1` bypasses `relevo.gradle` completely.
- `RELEVO_BIN=/path/to/relevo` sets the binary path if `relevo` is not on `PATH`.
- Tasks matching `local_only` (`install*`, `uninstall*`, `connected*`, `device*`, `run`, `bootRun`) always stay local.
- A task that runs `gradlew` builds under its own build's memory turn instead of waiting for a second one: `Exec` tasks of a local build (and of its included builds and `buildSrc`) get `RELEVO_ACTIVE=1`, and `relevo place` recognises a build started from a process inside one that holds a turn.
- Other init scripts that take a memory turn of their own read the system property `relevo.turn`: `held` when relevo holds the build's turn on this machine, `remote` when the build runs on a worker, unset otherwise.
- Optional wrapper: `relevo gradlew-wrapper > ~/bin/gradlew-relevo && chmod +x ~/bin/gradlew-relevo` skips the ~1-2 s local Gradle JVM startup before routing remote builds through `relevo run`.

Full lifecycle notes are in [docs/design.md](docs/design.md) and [docs/design-v2.md](docs/design-v2.md).

## Distributed test sharding and Remote Build Cache (v2)

### Per-tenant Remote Build Cache

Set `cache_dir` and `max_cache_gb` in `coordinator.toml` (or `RELEVO_CACHE_DIR` / `RELEVO_MAX_CACHE_GB`), and enable `enable_build_cache = true` (or `RELEVO_CACHE=1`) on workers and clients:

```sh
RELEVO_CACHE=1 ./gradlew assembleDebug --build-cache --configuration-cache
```

Workers receive short-lived per-job Basic credentials (`job:<job_token>`) scoped to the active ticket's tenant so remote builds push and pull compiled task outputs without ever holding the tenant's long-lived token. When a tenant exceeds `max_cache_gb`, least recently accessed entries for that tenant are evicted automatically.

### Distributed tests (`relevo test`)

Spread independent test suites across multiple workers in parallel using `POST /v1/placements/batch` (ordered Longest Processing Time first using SQLite EWMA history):

```sh
# Multi-module Gradle project (sharded by module)
relevo test --kind gradle --shards 3 --by module -- ./gradlew test --no-daemon

# Single-module Gradle project (sharded by *Test.kt / *Test.java classes)
relevo test --kind gradle --shards 2 --by class -- ./gradlew test --no-daemon

# Any CLI test runner (receives RELEVO_SHARD_INDEX and RELEVO_SHARD_TOTAL)
relevo test --kind default --shards 2 --fetch "build/test-results/**" -- ./run-tests.sh
```

`relevo test` uploads once per distinct target worker, runs all shards concurrently with prefixed logs, fetches JUnit XML reports without clobbering sibling shards, prints a consolidated test summary, and exits non-zero if any shard fails.

## Running other toolchains (Kotlin, Amper, Cargo, Bazel)

`relevo run` is build-tool-agnostic and avoids any local JVM startup overhead when you do not invoke Gradle:

```sh
# Direct Kotlin compiler invocation
relevo run --kind kotlin --fetch "build/**" -- kotlinc src -include-runtime -d build/app.jar

# Amper, Cargo, or custom scripts
relevo run --kind cargo --fetch "target/release/**" -- cargo build --release
```

Define custom `[kinds.<name>]` sections in `coordinator.toml` and `client.toml` to configure `default_peak_mb`, `excludes`, `fetch` globs and `local_only` patterns per toolchain. In `client.toml`, `rerun_after_cap_kill = true` lets a job of that kind run again on your machine, once, when a worker kills it at its memory cap, ends it to free memory or goes away with it; set it only for commands that are safe to run twice (the built-in `gradle` kind has it on).

## Using relevo with coding agents

### Compact summaries, detached builds and lifelines

Coding agents work under tight context limits and per-command timeouts. relevo provides first-class primitives for both:

```sh
# Print only compiler errors, failed tests, exit code and the path to the full log
relevo run --kind gradle --summary -- ./gradlew :app:testDebugUnitTest

# Start a long build in the background and track it in bounded chunks
RUN_ID=$(relevo run --detach --kind gradle -- ./gradlew assembleDebug)
relevo wait "$RUN_ID" --timeout 120 --summary --json
relevo logs "$RUN_ID" --errors --json
relevo cancel "$RUN_ID" --json

# Explain why a placement ticket chose its worker (including rejected candidates)
relevo explain <ticket-id> --json
```

While waiting for a busy worker slot or a detached build, non-JSON `relevo run` and `relevo wait` print a periodic lifeline on stderr showing the worker, placement reason and approximate remaining or elapsed time so agents do not mistake queueing for a hung command.

### Stable exit codes

| Code | Meaning |
|---|---|
| `0` | Command or build succeeded |
| `1..63` | Underlying build command exit code (or generic error) |
| `64` | Invalid CLI usage or configuration error |
| `65` | Authentication or authorization failure (bad token, or client key used on admin API) |
| `66` | Requested run ID or placement ticket not found |
| `69` | Coordinator unavailable when local fallback does not apply |
| `74` | The command succeeded but fetching its outputs failed (a failed command keeps its own code) |
| `75` | The job did not run: it got no memory turn on this machine, which requires one (`require_local_turn`); nothing changed, so try again later |
| `124` | `relevo wait --timeout` expired while the build is still running |
| `130` | Cancelled by `SIGINT` (Ctrl-C) |
| `143` | Cancelled by `SIGTERM` or `relevo cancel` |

`relevo run`, `relevo test` and `relevo place` stop on Ctrl-C or SIGTERM in any phase: a memory turn wait or an upload cancels its ticket, a remote job is cancelled on its worker, and a local command gets the signal. At a terminal the command keeps job control and relevo waits for it to stop; without one its whole process group gets the signal and 3 s to end. relevo then dies of that signal (shells report `130` or `143`) so a script looping over builds stops, unless a local command handled the signal and exited with a code of its own, which relevo then exits with; a second signal ends the command and relevo at once.

### Agent Skill

An open Agent Skills definition for end users and coding agents lives at [skills/relevo/SKILL.md](skills/relevo/SKILL.md) (separate from the repository developer skills under `.agents/skills/relevo-*`). Install or point your coding agent at `skills/relevo/` so it knows when to use `relevo run --summary`, how to pin a machine (`--where` / `RELEVO_WHERE`), how to inspect errors and how to manage detached builds.

### MCP server (`relevo mcp`)

`relevo mcp` starts a stdio Model Context Protocol server built on the official Rust MCP SDK (`rmcp`), wrapping the same core client and detached-run logic:

```json
{
  "mcpServers": {
    "relevo": {
      "command": "relevo",
      "args": ["mcp"]
    }
  }
}
```

Exposed tools:
- `relevo_run`: run a build synchronously (returns structured errors, failed tests, exit code and full log path) or with `detach: true` (returns a run ID immediately).
- `relevo_wait`: wait for a detached run ID with an optional `timeout_secs`.
- `relevo_logs`: read logs or extracted compiler errors and failed tests (`errors_only: true`, optional `tail`).
- `relevo_cancel`: cancel a detached job remotely and locally.
- `relevo_status`: inspect workers, active tickets and recent placements.
- `relevo_workers`: list workers and placement policy for the caller's tenant.
- `relevo_explain`: explain why a placement ticket chose its worker.

### Separate client keys and admin keys

Give coding agents a tenant **client key** (`client_token_hashes` in `coordinator.toml`, passed to the agent via `RELEVO_TOKEN` or a `0600` `client.toml`). Keep **admin keys** (`admin_token_hashes` / `RELEVO_ADMIN_TOKEN`) restricted to operators:

- A client key can place, run, inspect status, explain placements and cancel jobs for its own tenant, and gets `403 Forbidden` (exit `65`) on `/v1/admin/*`.
- An admin key manages workers, rotates or revokes tenant client keys and inspects coordinator configuration via `relevo admin`:
  ```sh
  relevo admin config --json
  printf '%s' "$AGENT_TOKEN" | relevo hash-token | relevo admin add-key --tenant dev
  printf '%s' "$OLD_TOKEN"   | relevo hash-token | relevo admin revoke-key --tenant dev
  ```
- A client key can be bound to one client worker, so whoever holds it can only place jobs as that machine (`403` for any other `client_worker`) and only sees that machine's tickets and placements (`404` for the rest of the tenant's):
  ```toml
  [[tenants.clients]]
  token_hash = "blake3:..."
  client_worker = "workstation"
  ```
  At runtime: `printf '%s' "$TOKEN" | relevo hash-token | relevo admin add-key --tenant dev --client-worker workstation`.

## Subcommands, configuration and API

### Subcommands

| Subcommand | Purpose |
|---|---|
| `relevo coordinator` | Run the HTTP coordinator and SQLite placement store |
| `relevo worker` | Run a per-tenant worker daemon |
| `relevo run [--kind K] [--fetch GLOB]... [--summary] [--detach] [--where W] [--json] -- <cmd>` | Place, sync, run, stream output, fetch results, print summaries or detach |
| `relevo wait <id> [--timeout N] [--summary] [--json]` | Wait for a detached run ID with periodic progress lifelines |
| `relevo logs <id> [--errors] [--tail N] [--json]` | Read logs or extracted compiler errors and failed tests for a run ID |
| `relevo cancel <id> [--json]` | Cancel a detached job on the remote worker, coordinator and local runner |
| `relevo explain <ticket> [--json]` | Explain why a placement ticket ran on its chosen worker |
| `relevo test [--kind K] [--shards N] [--by auto\|module\|class] [--json] -- <cmd>` | Distribute test shards across workers in parallel and aggregate JUnit XML results |
| `relevo place [--kind K] [--dir DIR] [--prepare] [--json] -- <args>` | Request a placement (with `--prepare`, also verifies worker health and uploads files) |
| `relevo gradle-init` | Print `relevo.gradle` for `~/.gradle/init.d/` |
| `relevo gradlew-wrapper` | Print an optional lightweight shell wrapper for `gradlew` that skips local Gradle JVM startup |
| `relevo status [--json]` | Show workers, active tickets and recent placements for the caller's tenant |
| `relevo ticket renew\|finish [--json]` | Renew or close an existing placement ticket |
| `relevo mcp` | Start the stdio MCP server for coding agents |
| `relevo admin config\|upsert-worker\|delete-worker\|add-key\|revoke-key [--json]` | Manage workers, client keys and config (requires an admin key) |
| `relevo admin pause NAME [--reason TEXT]`, `relevo admin resume NAME` | Stop and resume sending jobs to a worker or a machine (requires an admin key) |
| `relevo hash-token [--json]` | Read a token from stdin and print its `blake3:` hash |

### Environment overrides

| Variable | Component | Purpose |
|---|---|---|
| `RELEVO_COORDINATOR_BIND`, `RELEVO_DB_PATH`, `RELEVO_POLICY` | Coordinator | Bind address, SQLite path, `fastest` or `priority` |
| `RELEVO_CACHE_DIR`, `RELEVO_MAX_CACHE_GB` | Coordinator | Per-tenant HTTP Remote Build Cache directory and LRU quota |
| `RELEVO_TLS_CERT`, `RELEVO_TLS_KEY`, `RELEVO_TLS_CA_CERT` | Coordinator / Worker / Client | Optional native rustls TLS server cert/key and custom CA cert |
| `RELEVO_CACHE`, `RELEVO_CACHE_PUSH` | Worker / Client / Gradle | Enable Gradle `HttpBuildCache` and push behavior |
| `RELEVO_ALPHA`, `RELEVO_EWMA_ALPHA`, `RELEVO_MEMORY_MARGIN_MB` | Coordinator | Contention factor, EWMA weight, memory safety margin |
| `RELEVO_ADMIN_TOKEN_HASH`, `RELEVO_METRICS_TOKEN_HASH` | Coordinator | Extra admin key hashes and metrics-only key hashes (comma-separated `blake3:` hashes) |
| `RELEVO_WORKER_NAME`, `RELEVO_TENANT`, `RELEVO_WORKER_TOKEN` | Worker | Identity and worker authentication token |
| `RELEVO_WORKER_BIND`, `RELEVO_WORKER_ADVERTISE_URL`, `RELEVO_WORKER_DATA_DIR` | Worker | Listen address, advertised URL, workspace storage root |
| `RELEVO_MEMORY_SOURCES`, `RELEVO_MEMORY_COMMAND`, `RELEVO_CGROUP_PATH` | Worker | Free memory sources (lowest wins) |
| `RELEVO_ADMISSION_HOOK`, `RELEVO_MAX_JOBS`, `RELEVO_WORKSPACE_TTL_DAYS`, `RELEVO_MIN_FREE_GB` | Worker | External memory broker hook, concurrency and cleanup limits |
| `RELEVO_KEEP_DAEMONS` | Worker | `0` kills everything a job leaves running (warm build daemons) when it ends, through its cgroup or else its process group and the processes that carry its id; it needs `max_jobs = 1` (default `1`, daemons stay warm) |
| `RELEVO_JOB_CGROUPS`, `RELEVO_JOB_MEMORY_MARGIN`, `RELEVO_JOB_MEMORY_FLOOR_MB` | Worker | Per-job memory caps under a delegated cgroup (off by default), the margin over the reserved peak (default `0.5`) and the lowest cap per kind (`gradle=8000,default=2048`; Gradle 8000 and others 1024 unless set) |
| `RELEVO_COORDINATOR_URL`, `RELEVO_TOKEN`, `RELEVO_ADMIN_TOKEN`, `RELEVO_CLIENT_WORKER` | Client | Coordinator URL, tenant client token, admin token and local worker name |
| `RELEVO_STATE_DIR`, `RELEVO_LIFELINE_SECS` | Client | Root for run logs, detached run metadata and memory turn records (default `$XDG_STATE_HOME/relevo`, `~/.cache/relevo`, without `HOME` `$XDG_RUNTIME_DIR/relevo`, else a private `/tmp/relevo-<uid>`), and waiting lifeline interval |
| `RELEVO_FORWARD_ENV` | Client | `:`-separated names of client variables a remote job gets; when set (even empty) it replaces `forward_env`. The values go only to that job: they are not logged, not sent to the coordinator and not shown by `relevo explain` |
| `RELEVO_FOLLOW_LINKS` | Client | `:`-separated directories that workspace symlinks may point into; such links are synced as their targets (default: none, links are skipped) |
| `RELEVO_SYNC_TIMEOUT_SECS` | Client | Seconds an upload or fetch may go without moving a byte before it fails (default `300`) |
| `RELEVO_ADMISSION_WAIT_SECS` | Client | Longest a local job waits for its memory turn on the client's own worker (default `1800`); then it runs without one, or not at all with `require_local_turn` |
| `RELEVO_ISOLATE_COMMAND` | Client | Hook run before a job that is not a Gradle build runs on this machine, `{mb}` replaced by its memory turn (`isolate_command`; empty turns it off) |
| `RELEVO_PLACE_TIMEOUT_SECS` | Gradle | Seconds `relevo place` may go without printing a line before the init script builds locally without it (default `120`) |
| `RELEVO_WHERE`, `RELEVO_CONFIG`, `RELEVO_BIN`, `RELEVO_DISABLE` | Client / Gradle | Placement override, config file path, binary path, disable init script |

### HTTP API

Coordinator:
- `GET /health` (unauthenticated; returns `status` and the counts `workers_total`, `workers_healthy`, `workers_failing` and `workers_paused`)
- `GET /metrics` (admin key or metrics key from `metrics_token_hashes`; aggregate Prometheus counters only)
- `POST /v1/placements`, `POST /v1/placements/batch`, `GET /v1/placements?days=N`, `GET /v1/placements/{id}` (tenant client token)
- `GET /v1/tickets/{id}`, `POST /v1/tickets/{id}/renew`, `DELETE /v1/tickets/{id}` (tenant client token)
- `POST /v1/tickets/{id}/admit` (tenant client token; takes a local job's memory turn on the client's own worker, answering `waiting` until it comes)
- `GET /v1/status` (tenant client token)
- `GET /v1/cache/{key}`, `HEAD /v1/cache/{key}`, `PUT /v1/cache/{key}` (tenant Bearer/Basic or per-job Basic token)
- `POST /v1/workers/heartbeat`, `POST /v1/workers/verify-job-token` (worker token)
- `GET /v1/admin/config`, `POST /v1/admin/workers`, `DELETE /v1/admin/workers/{tenant}/{name}`, `POST /v1/admin/pauses`, `DELETE /v1/admin/pauses/{name}`, `POST /v1/admin/tenants/{name}/keys`, `DELETE /v1/admin/tenants/{name}/keys` (admin token only; client keys receive `403 Forbidden`)

Worker:
- `GET /health` (unauthenticated)
- `POST /v1/workspaces/{hash}/manifest`, `POST /v1/workspaces/{hash}/upload` (per-job token)
- `POST /v1/workspaces/{hash}/fetch-manifest`, `POST /v1/workspaces/{hash}/fetch-download` (per-job token)
- `POST /v1/jobs`, `GET /v1/jobs/{id}/follow?since={seq}`, `DELETE /v1/jobs/{id}` (per-job token)
- `POST /v1/admit`, `DELETE /v1/admit/{ticket_id}` (ephemeral worker admission token)

## Security model

- **Hashed tokens and client/admin separation:** the coordinator stores only `blake3:` hashes of admin keys, tenant client keys and worker tokens and verifies them in constant time. Client keys (including keys issued to coding agents) cannot touch `/v1/admin/*` endpoints (`403 Forbidden`). Ephemeral per-job tokens are created per placement and validated by workers against the coordinator.
- **Tenant isolation:** every placement, status query, worker pool, ticket operation and SQLite lookup is scoped strictly to the authenticated tenant.
- **OS-user isolation on workers:** run one worker process per tenant as that tenant's OS user. Nothing runs as root. Workspaces live under `<data_dir>/<tenant>/<workspace_hash>`.
- **Per-job memory caps (opt-in):** with `job_cgroups = true` and `Delegate=yes` on the worker's systemd unit, each job runs in its own cgroup with `memory.max` at 1.5 times its reserved peak and at least its kind's floor (Gradle 8000 MB), without swap, and the worker asks its admission hook for that whole cap. A worker that cannot cap its jobs takes none. A job killed at its own cap runs again on the client's machine, once, only when its kind sets `rerun_after_cap_kill` (true for `gradle`), it was not forced onto that worker with `--where`, and the client holds a memory turn on its own worker; otherwise the run fails with the command's code and says why. A run that may run again is not fetched, since the kill cut its outputs short. The coordinator reserves more for it the next time. The caps guard against accidents, not against the job: it runs as the worker's user and can raise its own cap or leave its cgroup.
- **Directory ownership without following links:** clients and coordinators verify that a job directory is a real directory owned by the tenant's UID (using `lstat`) and reject symlinks and path traversal. Tar extraction rejects absolute paths, `..`, symlinks and non-regular files.
- **Private network transport and optional TLS:** coordinator and workers bind to `127.0.0.1` by default for loopback, VPN, or tailnet deployments, and support optional native `rustls` TLS (`tls_cert`, `tls_key`, `tls_ca_cert`).
- **Synced secrets:** untracked files inside a workspace that are not excluded (such as a properties file with API keys) are synced to the chosen worker like any other file. Treat every worker configured for a tenant as equally trusted as the client machine for that tenant's files.
