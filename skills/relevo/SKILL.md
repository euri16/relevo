---
name: relevo
description: Run remote or local builds and tests with relevo, inspect compact compiler and test errors, pin target machines, track long builds with --detach/wait/logs/cancel, and explain placement decisions. Use when working in a repository configured with relevo or when offloading heavy builds (Gradle, Cargo, Maven, CMake, npm).
---

# Using relevo

`relevo` runs each build on the machine that will finish it first, streaming output back and fetching build artifacts into the local workspace. If the coordinator or worker is unreachable before the remote job starts, `relevo` falls back to local execution automatically.

A build that runs locally may first wait for its memory turn on this machine: stderr then shows `[relevo] waiting for a memory turn on <worker> (<n>s so far)` until the turn comes. That is the build queuing for memory, not a hang; let it wait. If the turn does not come in time, relevo says so and runs the build anyway, or, where the machine requires turns, does not run it and exits `75`: nothing ran, so try again later instead of running the command without relevo.

## When to use `relevo run`

- Use `relevo run --summary -- <cmd...>` for compile, assemble, lint, or test commands that produce verbose logs. `--summary` keeps your context small by printing only compiler errors, failed tests, exit code, and the path to the full log file.
- Use `--json` on any `relevo` subcommand (`run`, `test`, `status`, `wait`, `logs`, `cancel`, `explain`, `place`) when you want machine-readable output.
- For Gradle repositories where the init script (`relevo gradle-init`) is already installed in `~/.gradle/init.d/relevo.gradle`, running `./gradlew ...` routes through `relevo` automatically. You can still invoke `relevo run --kind gradle --summary -- ./gradlew ...` directly when you want `--summary`, `--detach`, or `--json`.
- For short, local-only shell utilities (`git status`, `ls`, `rg`), run them directly without `relevo`.

## Pinning a target machine

By default, the coordinator selects the best machine using the tenant placement policy (`fastest` or `priority`). Override placement when debugging machine-specific issues or verifying a specific host:

- CLI flag on `relevo run`:
  ```sh
  relevo run --where build-box-1 --summary -- cargo test
  relevo run --where local --summary -- ./gradlew test
  ```
- Environment variable (applies to `relevo run`, `relevo place`, and the Gradle init script):
  ```sh
  RELEVO_WHERE=build-box-1 ./gradlew assembleDebug
  RELEVO_WHERE=local ./gradlew test
  ```
- Gradle project property:
  ```sh
  ./gradlew assembleDebug -Prelevo.where=build-box-1
  ./gradlew assembleDebug -Prelevo.where=local
  ```
- Disable `relevo` completely for a single Gradle invocation:
  ```sh
  RELEVO_DISABLE=1 ./gradlew check
  ```

Inspect available workers and their current free memory, active jobs, priority, and allowed kinds first:

```sh
relevo status --json
```

## Gradle builds inside builds, and other memory-turn scripts

- A Gradle task that runs `gradlew` (an `Exec` task, or a plain child process) builds under the outer build's memory turn: relevo does not make it wait for a second turn, which would only come once the outer build ended. The inner build's line reads `[relevo] running locally on <worker> (inside a build that holds a memory turn on <worker>; using its turn)`, or there is no line when it stepped aside through `RELEVO_ACTIVE=1`.
- An init script that takes a memory turn of its own reads the JVM system property `relevo.turn` once the task graph is ready: `held` means relevo holds this build's turn on this machine (its own or the enclosing build's), `remote` means the build runs on a worker, and unset means relevo stepped aside or holds no turn, so the script takes its own unless `RELEVO_ACTIVE=1`.

## Reading errors without flooding context

1. Run with `--summary` (human-readable) or `--summary --json` (structured):
   ```sh
   relevo run --kind gradle --summary -- ./gradlew :app:testDebugUnitTest
   ```
   The output includes `run=<id>`, `worker=<name>`, `exit=<code>`, extracted `errors:`, extracted `failed_tests:`, and `full_log=<path>`.
2. Re-read errors later from any recorded run ID:
   ```sh
   relevo logs <run-id> --errors
   relevo logs <run-id> --errors --json
   ```
3. Read only the end of the full log when you need extra context around a failure:
   ```sh
   relevo logs <run-id> --tail 120
   ```
4. Only open the `full_log` file directly if `--errors` and `--tail` do not show the root cause.
5. If stderr says `[relevo] the worker killed the job at its memory cap`, the build ran out of the memory reserved for it on that worker, not out of a compile error, and relevo reserves more memory for it the next time. `the worker ended the job: its machine was running out of memory` and `<worker> stopped answering after the job started` are not about the build either. In all three cases relevo runs a Gradle build again on this machine by itself, once, when it holds a memory turn here and the build was not pinned to that worker with `--where`, so read the result of that second run; otherwise `[relevo] not running it again locally: <why>` follows and you run it again yourself. `the job was OOM-killed on the worker by a memory limit above its own cap` means the worker or its machine ran out of memory; that run is not repeated, so run the build again.
6. If `--summary` prints `oom_killed=true` (`"oom_killed": true` in `--json`), the kernel killed the command for memory, here or on its worker, whatever its exit code (often `137` or `143`): it is not a bug in the command. Run it again with less parallelism, or where it has more memory.
7. If a remote build cannot find files that locally sit behind a symlink (a linked library or module), relevo skipped the link: it only syncs links into directories listed in the client's `follow_links` (`RELEVO_FOLLOW_LINKS`). Run that build with `--where local`, or ask the person using the agent to add the link's target directory there.

## Long builds with `--detach`

When a build may exceed your command execution timeout (for example clean Android builds, large Rust workspaces, or full test suites), launch it detached:

1. Start detached and capture the run ID:
   ```sh
   RUN_ID=$(relevo run --detach --kind gradle -- ./gradlew assembleDebug)
   ```
   Or with JSON metadata:
   ```sh
   relevo run --detach --json --kind gradle -- ./gradlew assembleDebug
   ```
2. Wait in bounded chunks using `--timeout` so each tool call finishes within your limit:
   ```sh
   relevo wait "$RUN_ID" --timeout 120 --summary --json
   ```
   - While a build is waiting for a worker slot or running, non-JSON `relevo run` and `relevo wait` print a periodic lifeline on stderr showing the worker name, reason, and approximate wait or elapsed time.
   - If `relevo wait` exits with code `124`, the build is still running; call `relevo wait "$RUN_ID"` again or inspect partial logs with `relevo logs "$RUN_ID" --tail 40`.
   - When the build finishes, `relevo wait` exits with the build command's own exit code.
3. Cancel a build that is stuck or no longer needed:
   ```sh
   relevo cancel "$RUN_ID" --json
   ```
   `relevo cancel` stops the remote job on the worker, cancels the coordinator ticket, and terminates the local runner process.

## Explaining placement decisions

Every remote or tracked build receives a placement ticket ID (printed in `--summary` and `--json` output, and listed in `relevo status --json`). Inspect why it ran where it ran, including every candidate worker's score or rejection reason:

```sh
relevo explain <ticket-id>
relevo explain <ticket-id> --json
```

## Using the MCP server (`relevo mcp`)

If your agent environment connects to `relevo mcp` over stdio, use the equivalent MCP tools instead of shelling out:

- `relevo_run`: run a build (returns summary JSON, or run metadata when `detach: true`).
- `relevo_wait`: wait for a detached run ID (supports `timeout_secs`).
- `relevo_logs`: fetch logs or extracted errors (`errors_only: true`, optional `tail`).
- `relevo_cancel`: cancel a detached run remotely and locally.
- `relevo_status`: inspect workers, active jobs, and recent placements.
- `relevo_workers`: list workers and placement policy for your tenant.
- `relevo_explain`: explain why a placement ticket chose its worker.

## Stable exit codes

| Code | Meaning |
|---|---|
| `0` | Success |
| `1..63` | Underlying build or command non-zero exit code (or generic error) |
| `64` | Invalid CLI usage or configuration error |
| `65` | Authentication or authorization failure (bad token, or client key used on admin endpoint) |
| `66` | Requested run ID or placement ticket not found |
| `69` | Coordinator or remote service unavailable when local fallback does not apply |
| `74` | The command succeeded but fetching its outputs failed; the message says why (a failed command keeps its own code) |
| `75` | The job did not run: it got no memory turn on this machine, which requires one (`require_local_turn`); nothing changed, so try again later |
| `124` | `relevo wait --timeout` reached before the build completed (job is still running) |
| `130` | Cancelled by `SIGINT` |
| `143` | Cancelled by `SIGTERM` or `relevo cancel` |

## Credentials and safety

- Coding agents should only be given a tenant **client key** (`RELEVO_TOKEN` or `~/.config/relevo/client.toml` with mode `0600`), never an admin key (`RELEVO_ADMIN_TOKEN`). A client key can run, inspect, explain, and cancel its own tenant's builds, and receives `403 Forbidden` (exit `65`) on admin endpoints.
- Never pass plaintext tokens on the command line or print secret files into logs.
