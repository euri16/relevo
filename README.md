# relevo

relevo runs each build on the machine that will finish it first. A client asks a coordinator where a job should run. The coordinator weighs each worker's free memory, load, configured speed, warm workspaces and measured history, then picks one worker: the client's own machine or another one. When a remote worker is chosen, relevo syncs the working tree there, runs the command, streams stdout and stderr back live, fetches the build outputs and exits with the command's exit code.

Gradle works transparently through a small init script in `~/.gradle/init.d/relevo.gradle`, with no changes to project build files.

## How relevo differs from Mirakle and Mainframer

[Mirakle](https://github.com/skrugly/mirakle) and [Mainframer](https://github.com/buildfoundation/mainframer) have not been maintained since 2023, and both assume one fixed remote build box reached over SSH and rsync:

- **Dynamic placement instead of one fixed host:** relevo evaluates every healthy worker for the tenant, including the client's own machine. Under the `fastest` policy it minimizes expected finish time (`wait + upload + duration * contention`). Under the `priority` policy it fills workers in priority order and supports a `last_resort = true` machine (such as a busy primary workstation) that only takes jobs when no other worker can take them now.
- **Measured history in SQLite:** relevo learns warm and cold build durations, cold penalties, peak memory and sync times per job key using EWMA. Each worker can also cap accepted job kinds (`kinds`) and peak memory (`max_job_mb`).
- **Service mode without SSH accounts:** clients talk to workers over HTTP with ephemeral per-job tokens issued by the coordinator. Sync uses BLAKE3 manifests and zstd-compressed tar streams.
- **Multi-tenant by design:** one coordinator serves multiple tenants. Each tenant has its own token and isolated worker pool, SQLite history and OS-user worker processes.
- **Gradle 8 and 9 with configuration cache:** Mirakle used `StartParameter.setSettingsFile` and `setBuildFile`, which were removed in Gradle 9. relevo redirects remote builds via a temporary stub directory (`setCurrentDir`/`setProjectDir`) and uses a `ValueSource` plus an `AutoCloseable` `BuildService` so `--configuration-cache` works cleanly.
- **Never lose a build:** if the coordinator is down, the worker is unreachable or upload fails before the remote command starts, relevo runs the build locally.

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

Check health (no token required):

```sh
curl http://127.0.0.1:7420/health
```

### 3. Configure and start two workers

Run one worker on the remote build machine and one on the client machine (both as the tenant's own OS user, never as root). Copy [examples/worker.toml](examples/worker.toml) for each host:

```sh
RELEVO_WORKER_TOKEN="$LOCAL_WORKER_TOKEN" relevo worker --config worker-local.toml
RELEVO_WORKER_TOKEN="$REMOTE_WORKER_TOKEN" relevo worker --config worker-remote.toml
```

Each worker reports free memory, cores, load, warm workspaces and live build daemons every 5 seconds.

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

Useful Gradle controls:
- `-Prelevo.where=local` or `-Prelevo.where=<worker>` overrides placement for one invocation.
- `RELEVO_DISABLE=1` bypasses `relevo.gradle` completely.
- `RELEVO_BIN=/path/to/relevo` sets the binary path if `relevo` is not on `PATH`.
- Tasks matching `local_only` (`install*`, `uninstall*`, `connected*`, `device*`, `run`, `bootRun`) always stay local.

Configuration cache behavior is documented in [docs/design.md](docs/design.md).

## Subcommands and API

| Subcommand | Purpose |
|---|---|
| `relevo coordinator` | Run the HTTP coordinator and SQLite placement store |
| `relevo worker` | Run a per-tenant worker daemon |
| `relevo run [--kind K] [--fetch GLOB]... -- <cmd>` | Place, sync, run, stream output, fetch results and exit with the command's code |
| `relevo place [--kind K] [--dir DIR] [--prepare] [--json] -- <args>` | Request a placement (with `--prepare`, also verifies worker health and uploads files) |
| `relevo gradle-init` | Print `relevo.gradle` for `~/.gradle/init.d/` |
| `relevo status [--json]` | Show workers, active tickets and recent placements for the caller's tenant |
| `relevo ticket renew\|finish` | Renew or close an existing placement ticket |
| `relevo hash-token` | Read a token from stdin and print its `blake3:` hash |

Coordinator HTTP endpoints:
- `GET /health` (unauthenticated)
- `POST /v1/placements`, `GET /v1/placements?days=N` (tenant token)
- `GET /v1/tickets/<id>`, `POST /v1/tickets/<id>/renew`, `DELETE /v1/tickets/<id>` (tenant token)
- `GET /v1/status` (tenant token)
- `POST /v1/workers/heartbeat`, `POST /v1/workers/verify-job-token` (worker token)

Worker HTTP endpoints:
- `GET /health` (unauthenticated)
- `POST /v1/workspaces/<hash>/manifest`, `POST /v1/workspaces/<hash>/upload` (per-job token)
- `POST /v1/workspaces/<hash>/fetch-manifest`, `POST /v1/workspaces/<hash>/fetch-download` (per-job token)
- `POST /v1/jobs`, `GET /v1/jobs/<id>/follow?since=<seq>`, `DELETE /v1/jobs/<id>` (per-job token)
- `POST /v1/admit`, `DELETE /v1/admit/<ticket_id>` (ephemeral worker admission token)

## Security model

- **Hashed tokens only:** the coordinator stores only `blake3:` hashes of tenant and worker tokens and verifies them in constant time. Ephemeral per-job tokens are created per placement and validated by workers against the coordinator.
- **Tenant isolation:** every placement, status query, worker pool, ticket operation and SQLite lookup is scoped strictly to the authenticated tenant.
- **OS-user isolation on workers:** run one worker process per tenant as that tenant's OS user. Nothing runs as root. Workspaces live under `<data_dir>/<tenant>/<workspace_hash>`.
- **Directory ownership without following links:** clients and coordinators verify that a job directory is a real directory owned by the tenant's UID (using `lstat`) and reject symlinks and path traversal. Tar extraction rejects absolute paths, `..`, symlinks and non-regular files.
- **Private network transport:** coordinator and workers bind to `127.0.0.1` by default and are intended to run over loopback, a VPN or a tailnet (TLS is optional in v1; terminate TLS in front if exposed across untrusted links).
- **Synced secrets:** untracked files inside a workspace that are not excluded (such as a properties file with API keys) are synced to the chosen worker like any other file. Treat every worker configured for a tenant as equally trusted as the client machine for that tenant's files.
