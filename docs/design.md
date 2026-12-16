# relevo: design

Remote builds for humans and coding agents.

relevo runs each build on the machine that will finish it first. A client asks a coordinator where a job should run. The coordinator weighs every worker's free memory, load, measured speed and what it already has warm, and answers with one worker: the client's own machine or another one. On another worker, relevo syncs the working tree there, runs the same command, streams its output back, brings the results home and exits with the command's exit code. Gradle is the first client and is transparent: `./gradlew` keeps working as before through an init script.

It is the successor of [Mirakle](https://github.com/skrugly/mirakle) and [Mainframer](https://github.com/buildfoundation/mainframer), neither with commits since 2022. They move every build to one fixed remote machine. relevo balances builds across machines and learns how long and how much memory each kind of build takes.

## Goals

- Place each job by an explicit policy: where it ends first, or on the preferred machines while they have room, keeping a busy machine (the one that runs the user's own heavy work) as the last resort. Local counts as a candidate like any other.
- Stay transparent: the user or an AI agent runs the usual command, and only one line says where it ran.
- Never lose a build to relevo. If anything fails before the command starts on a worker, the job runs locally.
- Keep tenants apart. One coordinator serves several tenants (users, teams, or work contexts on one machine). A tenant never sees or touches another tenant's workspaces, caches, jobs or history.
- Ship as one static binary for Linux and macOS, plus a tiny Gradle init script.

Non-goals for v1: Windows, distributing the tasks of one build across machines, remote build caches, and a web UI.

## Components

One Rust binary, `relevo`, with subcommands:

| Subcommand | Role |
|---|---|
| `relevo coordinator` | HTTP service that keeps the workers' state and the job history, and answers placements |
| `relevo worker` | Runs on every machine that can run jobs, including the client's own machine. One process per tenant, running as that tenant's OS user. Reports capacity, receives syncs, runs jobs, measures them and cleans up |
| `relevo run [--kind K] [--fetch GLOB]... [--summary] [--detach] [--where W] [--json] -- <command>` | Generic client: placement, sync, remote run, streaming, fetch, compact error summaries, detached execution and exit code. The Mainframer replacement |
| `relevo wait <id> [--timeout N] [--summary] [--json]` | Wait for a detached run with periodic progress lifelines |
| `relevo logs <id> [--errors] [--tail N] [--json]` | Read full logs or extracted compiler errors and failed tests for a run |
| `relevo cancel <id> [--json]` | Cancel a detached run remotely (worker + coordinator) and locally |
| `relevo explain <ticket> [--json]` | Show why a placement chose its worker and how every candidate scored |
| `relevo gradle-init` | Prints the Gradle init script (`relevo.gradle`) for `~/.gradle/init.d/` |
| `relevo status [--json]` | Workers, running jobs and recent placements visible to the caller's token |
| `relevo mcp` | Thin Model Context Protocol (MCP) server over stdio for coding agents |
| `relevo admin ...` | Manage workers, client keys and coordinator configuration (requires an admin key) |

## Placement

`POST /v1/placements` with the tenant's token:

```json
{"kind": "gradle", "key": {"repo": "<remote URL or dir name>", "tasks": [":app:assembleDebug"]},
 "dir": "/home/u/repos/app", "client_worker": "workstation", "args": ["..."]}
```

The answer is `{"worker": "<name>", "ticket": "<id>", "local": true|false, "reason": "..."}`. A ticket lives while the client renews it (`POST /v1/tickets/<id>/renew` every 20 s; it expires after 60 s without renewal). Its memory counts against the worker until it ends. `DELETE /v1/tickets/<id>` ends it and records the result (`{"exit", "seconds", "peak_mb"}`).

For each healthy candidate worker `w`:

```
finish(w) = wait(w) + upload(w) + duration(w) × contention(w)
```

| Term | How |
|---|---|
| `duration(w)` | EWMA of real durations for the same key on `w`, kept apart for warm and cold runs. Without history on `w`: the client worker's duration × `speed[w]`, the worker's measured factor in the config. Without any history: a configured default |
| warm / cold | Cold means the first job of that `dir` on `w`, or no live build daemon for that tenant there. The cold penalty is learned the same way, from the warm/cold difference |
| `wait(w)` | 0 if the job's expected peak memory fits now within `w`'s capacity with margin and below `max_jobs[w]`. Otherwise, when the running jobs are expected to end and free enough memory |
| `upload(w)` | 0 for the client's own worker. Otherwise the EWMA of earlier syncs of that `dir` to `w`, or an estimate from its size the first time |
| `contention(w)` | `1 + alpha × running_jobs(w) / cores(w)`, with `alpha` in the config (default 1) |

How `finish(w)` is used depends on the coordinator's `policy`:

- `fastest`: pick the lowest `finish(w)`. On a tie, the client's own worker.
- `priority`: every worker has a `priority` (lower goes first). Among the workers of the best priority that can take the job **now** (healthy, the expected peak fits with margin, below `max_jobs`), pick the lowest `finish(w)`. If none can, try the next priority, and so on. Only when no worker of any priority can take it now does the job wait, for the worker expected to free up first, still preferring better priorities on a tie. A machine marked `last_resort = true` gets a job only when no other worker can take it now. With it, a busy main machine is used only when nobody else is free and it can.

Both policies respect `local_only`, forced placements and the peak that must fit. Because the cold term favours where a working tree is warm, a loop of incremental builds stays where it started while that still pays, within the policy. Each worker can also limit which job kinds it takes (`kinds = [...]`) and the largest expected peak it accepts (`max_job_mb`), so a small or shared machine takes only small jobs.

The expected peak memory of a key is the EWMA of measured peaks plus a margin. The first job of a key uses a configured default per kind. A worker can only be chosen if the peak fits there. These always run on the client's own worker:
- jobs whose arguments match the kind's `local_only` patterns (for Gradle: `install*`, `uninstall*`, `connected*`, `device*`, `run`, `bootRun`);
- jobs where the user forces it with `RELEVO_WHERE=local|<worker>` (or `-Prelevo.where=` in Gradle);
- every job when no other worker is healthy.

Every placement is recorded: the policy, candidates, each term, why each candidate was or was not eligible, the choice, and the real result. That history is what the coordinator learns from. It lives in SQLite.

## Capacity and admission

A worker reports every 5 s:
- free memory;
- cores and load;
- running jobs and their live memory;
- warm workspaces and live build daemons per workspace;
- the URL where clients and the coordinator reach it.

A `[[workers]]` entry can pin two URLs, both optional:

- `url` (alias `advertise_url`): what the coordinator itself uses to reach the worker, for admission calls (which carry the worker's admission token). It defaults to the URL in the worker's heartbeats. When it is set, the coordinator ignores, with a log line, any other URL a heartbeat reports. Example: `http://127.0.0.1:7512`, the local end of an SSH tunnel on the coordinator host.
- `client_url`: what the coordinator returns to clients in placements and ticket lookups, so they upload to it, start jobs on it and fetch from it with their job tokens. It defaults to `url`. Example: `http://relevo-jose-ua.pasarela.internal:7512`, a name that only a sandbox's HTTP proxy resolves.

Clients reach every worker URL through the proxy their environment names: `HTTP_PROXY`/`http_proxy` for `http://` URLs, `HTTPS_PROXY` for `https://`, `ALL_PROXY` as a fallback, with `NO_PROXY` listing the hosts reached directly (typically the coordinator). No relevo client turns the proxy off.

Operators should pin `url` (and `client_url` when clients use another address) whenever jobs run as the worker's own OS user: such a job can read the worker's token, and without a pin it could heartbeat a URL it controls and receive the admission token and the next clients' job tokens. `relevo admin upsert-worker --url ... --client-url ...` sets the pins at runtime. The physical machine a worker shares with other tenants is taken from `url` unless `machine` is set, so set `machine` when `url` is a tunnel on the coordinator host.

Free memory comes from one or more configured sources, and the lowest wins: the machine (`MemAvailable`), a cgroup's `memory.max`/`memory.high` minus `memory.current`, a container's limits, or a command that prints megabytes (for a VM or container whose host can run short, or memory another service has reserved there).

A worker may also have an **admission hook**, a command that acquires, renews and releases memory from an outside accountant before a job starts there. A host that already has its own memory broker uses it to keep jobs from competing with its other work. The hook is called as `hook acquire <mb> <label>` (prints a handle), `hook renew <handle>` every 20 s and `hook release <handle>`, where `<mb>` is the job's expected peak and `<label>` is `<kind>:<repo>`. Every job that runs on a worker with a hook, remote or local, holds a lease from it while it runs:

- **Remote placement:** after choosing a worker, the coordinator reserves the job's memory there as a pending ticket and releases the placement lock before it asks the worker's hook, so other placements, and their own admission calls, go on meanwhile. This ask is a quick check: the hook gets `admission_timeout_secs` and no wait variables. If it refuses or times out, the coordinator drops the reservation, leaves that worker out and evaluates the placement again; when every eligible worker refuses, the job runs locally. A lease granted this way is released if no job starts on the worker within 90 s.
- **Local placement** (the client's own worker, chosen by ranking, by `RELEVO_WHERE=local`, a `local_only` pattern or a fallback): placing asks no hook. Before running the job, the client takes its turn through `POST /v1/tickets/{id}/admit`, which asks the hook of the client's own worker (the `[[workers]]` entry with the client's `client_worker` name) to wait for room. The hook gets `RELEVO_ADMISSION_WAIT` (and `RELEVO_QUEUE_WAIT`, its older name) set to the wait in seconds, and `admission_timeout_secs` plus that wait to answer. The wait is the client's `admission_wait_secs` (default 1800), cut to the coordinator's `admission_max_wait_secs` (default 3600). The worker holds the lease, without dropping it for lack of a worker job, until the ticket ends, and says so with `"held": true` in its answer. An answer without it (a worker that predates held leases runs every admit as a quick check, whose lease lapses on its own) gives the outcome `not_held`, and the job runs without a held turn. The first request starts the wait and every request answers within a few seconds with the outcome or `waiting` and renews the ticket, so the client asks again and no HTTP request stays open through a proxy for the whole wait. The client prints `[relevo] waiting for a memory turn on <worker> (<n>s so far)` each time. `relevo run`, `relevo test` shards and `relevo place --prepare` (which the Gradle init script uses) all take this turn, except a Gradle build inside another build that holds one, which uses that turn (see Gradle client). A job that falls back to running locally after its remote path failed (an unreachable worker, a failed upload, a refused or failed start) first asks for a local placement of its own (`RELEVO_WHERE=local`) and takes its turn the same way, and its local ticket records the run; only when the coordinator cannot be reached does it run without a turn.
- **Outcome:** the coordinator records how the turn went on the placement (`admitted after 12s`, `rejected`, `timed_out after 1800s`, `no_hook`, `not_held`, `cancelled`, `unavailable`), and `relevo explain` shows it. A refusal, a timeout or an unreachable worker never stops the job: the client says so and runs it locally anyway.
- **Ending:** finishing, cancelling or letting the ticket expire releases the lease, or withdraws the request if the hook is still waiting. The coordinator sends these releases in the background, never while holding the placement lock. A release that reaches the worker before its admit wins: the worker remembers released tickets for ten minutes and answers `cancelled` to a later admit for one of them without asking the hook. The coordinator's answer to each heartbeat lists the tickets it has on that worker, and the worker releases any lease, and withdraws any request still waiting for the hook, older than 120 s whose ticket is not listed and that no running job uses, which covers a release lost in transit, an expired ticket and a coordinator restart.

### Per-job memory caps

Per-job caps are off by default; `job_cgroups = true` (or `RELEVO_JOB_CGROUPS=1`) turns them on. They need the worker's own cgroup delegated to its user (systemd `Delegate=yes` on the worker's unit) with the memory controller; without delegation the worker logs why they are off and only measures jobs. When they are on, the worker moves itself into the leaf `<own cgroup>/worker` at start and enables the memory controller for its children. Each job then runs in its own leaf `<own cgroup>/job-<id>`, which the child enters before `exec`:

- `memory.max` is the peak the coordinator reserved for the job times `1 + job_memory_margin` (default 0.5, so 1.5 times the peak), and never below the floor of the job's kind (`job_memory_floor_mb`: Gradle 8000 MB unless set, other kinds their own entry, then `default`, then 1024 MB). A job with no reserved peak gets no cap. `memory.high` sits 5% below the cap so the kernel reclaims and throttles before it kills;
- `memory.oom.group = 1`, so an OOM kill takes down the whole job rather than one process of it;
- the job's peak comes from the leaf's `memory.peak`, and OOM kills from its `memory.events`.

A job counts as killed at its cap only when its own leaf's `memory.events` shows `max` above 0 together with `oom_kill`. A kill caused by a limit above the job (the worker's unit, a slice) or by the whole machine running out of memory leaves the leaf's `max` at 0: it is reported as an OOM kill, not as the cap, and the reported peak stays as measured. A job killed at its cap reports a peak of at least the cap, and the client finishes its ticket with `cap_killed`, so the coordinator records it on the placement and raises the learned peak for that key to at least the cap. The client then says so and fetches the run's outputs as usual. The command already ran, at least partly, so it runs again on the client's own machine only when all of these hold, and the client says which one did not when it does not:

- the job's kind sets `rerun_after_cap_kill` (a client `[kinds.<name>]` setting, default false; true in the built-in `gradle` kind, whose builds are safe to run twice);
- the user did not force the job onto that worker with `--where`, `RELEVO_WHERE` or `-Prelevo.where=`;
- the client holds a memory turn on its own worker: it asks for a local placement and its turn like any local fallback, and reruns only on the outcome `admitted` (a lease the worker holds). Any other outcome (`no_hook`, `not_held`, `rejected`, `timed_out`, `unavailable`) or an unreachable coordinator cancels the local ticket and the run fails with the command's code.

A rerun happens once, without a cap, and its exit code is the run's. Shards of `relevo test` killed at their caps run again one at a time, each with its own turn, so they never all land on the client's machine together. `relevo explain` tells a kill at the cap from any other OOM kill.

The caps guard against accidents, not against the job. A job runs as the worker's OS user, so it can raise its own `memory.max`, move itself to another cgroup of that user, signal the worker and read `/proc/<worker pid>/environ`. They keep a build that grows past its reservation from taking the machine with it; they are not a sandbox.

When the job ends, processes still in its leaf (a build daemon it started) move to `<own cgroup>/daemons`, which has no cap, and the leaf is removed. A later job that reuses such a daemon does its work outside its own leaf, so warm daemon builds are measured by sampling but not capped. A build can also connect to an idle daemon that a job still running started (another job of the worker, or a build of the same user outside relevo): its work then counts against that job's leaf, and a kill at that job's cap takes both builds, since `memory.oom.group = 1` kills the whole leaf. A worker that keeps no daemons rules this out.

A worker with `keep_daemons = false` (or `RELEVO_KEEP_DAEMONS=0`; default true) keeps nothing a job started, so a job's daemons serve that job alone:

- each job gets a Gradle daemon registry of its own: the worker adds `-Dorg.gradle.daemon.registry.base=<data dir>/<tenant>/job-daemons/<job id>` to the job's `GRADLE_OPTS` and removes the directory when the job ends, so no other job or build of the user connects to a daemon that dies with its job. The Kotlin compile daemon has no such setting and serves every Gradle daemon of the user, so on a worker that runs more than one job at a time, Kotlin builds compile in process (`kotlin.compiler.execution.strategy=in-process` in their `gradle.properties`), or the end of one job can kill the Kotlin daemon another job compiles with;
- when the job ends, the worker kills everything left in the job's leaf through `cgroup.kill` (falling back to `SIGKILL` for each process on kernels without it) and waits for it to exit before it reports the job's end. Without job cgroups it kills what is left of the job's process group, while the job's own process is still unreaped so the group's number cannot have been reused, and every process of the user whose environment carries the job's id (`RELEVO_JOB_ID`), which catches the daemons that start a session of their own. A process that clears its environment escapes that;
- on start it kills whatever an earlier run left in `daemons`.

That suits a machine whose memory other work shares, where a warm daemon would hold memory no reservation covers; every build then starts cold. The service's own memory limits cover the job leaves too, so size them for the jobs.

## Sync

Service mode needs no SSH accounts. The client talks to the worker's HTTP API, through the coordinator's address book, with a per-job token the coordinator hands out.

- **Up:**
  1. The client sends a manifest: path, size, mtime, mode and BLAKE3 hash of every file under `dir`, minus the kind's excludes (Gradle: `build/`, `.gradle/`, `.idea/`, `local.properties`, plus `.gitignore`d build outputs; never `.git` internals beyond what the build needs).
  2. The worker answers which files it lacks or has stale, and deletes the files that are gone.
  3. The client sends those files as a zstd-compressed tar stream.

  Workspaces live at `<worker data>/<tenant>/<hash of client worker + dir>` and persist between jobs. That keeps remote incremental builds incremental.

  Symlinks are skipped unless the client's `follow_links` (or `RELEVO_FOLLOW_LINKS`, a `:`-separated list) names directories they may point into. A link in the workspace that the user owns and that resolves inside one of those directories, to something the user also owns, is synced as what it points to: a linked file as a file at the link's path, a linked directory as a directory walked in place (with loops cut). Links to anywhere else stay skipped. On the way down, fetched outputs are written through such links into their targets when the user can write there (a linked file is replaced at its target and the link stays). The write opens each directory relative to the one before without following links, opens a followed link's target from its allowed root the same way, and checks it again on the open directory (still a directory, or a regular file, the user owns), so a link swapped during the fetch cannot redirect a write; the temporary file is created and renamed in that open directory. A followed link into a directory the user cannot write is not written through: a linked file is replaced by the fetched file, with a warning, and a linked directory stops the fetch. Any other symlinked directory stops the fetch too, and any other symlinked file is replaced by the fetched file, never written through. So an output directory such as `build/` that is a symlink `follow_links` does not allow makes every remote run that fetches into it exit `74`, even when the command succeeded; the fix is to add the directory it points into to `follow_links`, or to stop symlinking it. Workers never follow links: they skip every path that crosses one when they pack outputs, and refuse to extract an upload through one.
- **Run:** the worker runs the command in the workspace with the job's environment: the client variables named in its `forward_env` (or in `RELEVO_FORWARD_ENV`, a `:`-separated list that replaces it when set, so a sandbox can forward its stand-in tokens while a plain shell of the same user forwards nothing extra) plus the tenant's configured environment on that worker (proxies, CA bundles, SDK paths). Forwarded values travel only in the job's start request to the worker, which sets them on that job's process alone; they are not logged, not sent to the coordinator (so not in its database) and not shown by `relevo explain`. It streams stdout and stderr as JSON lines and measures the job's peak memory (cgroup v2 when it can create one, else sampling the process tree's anonymous memory every second). With a delegated cgroup the job also runs under a memory cap (see Per-job memory caps).
- **Down:** after the command ends, the worker lists the files matching the kind's fetch globs (Gradle: `**/build/outputs/**`, `**/build/reports/**`, `**/build/test-results/**`) that differ from the client's, and sends them back the same way. The client asks only for listed paths that match its own fetch globs and writes only those entries of the archive; it skips any other path the worker lists or sends and warns about it. Each file is written to a temporary file in its directory, its mode set on the open file and cut to the permission bits (no setuid, setgid or sticky bit), and renamed into place once complete, so an interrupted fetch leaves each output either as it was or whole. Temporary files are named `.relevo-part-` plus a random suffix and created only if the name is free; a taken name is skipped for another, so a file left or planted under such a name never fails a write. Ctrl-C or SIGTERM during the download stops it, removes the temporary file being written and exits 130 or 143. Neither side lists, sends, asks for or writes a `.relevo-part-*` file, and the scans each side makes of a workspace when a job starts or its outputs come back remove those older than an hour, left by a write that was killed. Once the fetch is done the client exits with the command's code. If the fetch fails, the run fails: the client says the command's exit code and why the fetch failed, and exits with the command's code when that is not 0, otherwise with `74`. A common cause is an output directory that is a symlink `follow_links` does not allow (see the symlink rules above): add the directory it points into to `follow_links`, or stop symlinking it.
- **Cancel:** if the client goes away, the worker cancels the job 30 s later unless the client reattaches (`GET /v1/jobs/<id>/follow`). `DELETE /v1/jobs/<id>` kills the whole process tree.

Both transfers stream on both ends: the client packs the upload while it sends it and unpacks the fetched archive while it arrives, through a few chunks of buffer, so neither side holds an archive in memory whatever the workspace's or the outputs' size. A transfer has no total time limit; it fails when no byte moves for the client's `sync_timeout_secs` (default 300). `relevo place --prepare` prints `[relevo] uploading to <worker> (<n> MB so far)` lines while it uploads, which the Gradle init script reads as progress.

## Gradle client

`relevo.gradle`, installed in `~/.gradle/init.d/`, applies only to the root build (`gradle.parent == null`). It must work with the configuration cache, isolated projects and Gradle 8 and 9, so it never mutates projects. Its work is limited to:
- running `relevo place --kind gradle --dir <root> -- <the original arguments>` before the settings are evaluated;
- for a local placement, which has already waited for its memory turn inside `relevo place --prepare`, keeping the ticket renewed and ending it when the build ends, and setting `RELEVO_ACTIVE=1` in the environment of the build's `Exec` tasks (lazily, through `gradle.lifecycle.beforeProject` where Gradle has it) so a Gradle build they start runs inside this one;
- for a remote placement, making the local build a no-op that runs `relevo run --ticket <id> -- ./gradlew <args>`, streams its output and fails or succeeds with it;
- saying in the `relevo.turn` system property whether it took care of the build's memory turn.

### Chosen mechanism and configuration cache behavior

Tested against Gradle 8.14.2 and Gradle 9.0.0 with `--configuration-cache` enabled on JDK 17.

1. **Before settings evaluation:** `init.d` scripts run after `gradle.properties` is loaded and before Gradle locates `settings.gradle`, `buildSrc` or any `includeBuild`. `relevo.gradle` clears `relevo.turn` in a root build, then skips nested builds (`gradle.parent != null`) and avoids recursion when `RELEVO_ACTIVE=1` (set by `relevo` for remote and local child invocations and on the `Exec` tasks of a local build) or `RELEVO_DISABLE=1`.
2. **Placement and preparation via `ValueSource`:** Gradle 8 and 9 reject spawning an external process directly during configuration time when `--configuration-cache` is active. `relevo.gradle` wraps the call to `relevo place --kind gradle --dir <root> --prepare --json -- <args>` inside a `ValueSource` obtained from `ProviderFactory`. With `--prepare`, `relevo place` checks the remote worker's `/health` endpoint and completes the upload sync before returning, and for a local placement it waits for the build's memory turn on the client's own worker. The init script forwards `relevo place`'s `[relevo]` lines to the console as they come and gives up on it only after `RELEVO_PLACE_TIMEOUT_SECS` (default 120) without a line, so a long wait for a turn goes on while a stuck call ends; the build's time starts when the turn comes. If anything fails (missing binary, coordinator offline, worker unreachable, upload error), `relevo place` returns a local fallback and `relevo.gradle` leaves `StartParameter` untouched so the build continues locally.
3. **Redirecting remote builds without removed Gradle 9 APIs:** Older Mirakle releases (up to 1.4.x) relied on `StartParameter.setSettingsFile` and `setBuildFile`, both removed in Gradle 9; later ones rename the project's build files on disk. `relevo.gradle` does neither: it keeps a stub directory at a stable path per build root and arguments (`<tmp>/relevo-gradle-stub-<user>-<hash>`) with its own `settings.gradle` and `build.gradle`, rewritten only when their content changes. The `ValueSource` writes the non-secret job spec (`relevo` path, project dir, ticket ID and Gradle command) into it on every remote placement, and the init script calls `setCurrentDir(stubDir)`, `setProjectDir(stubDir)`, `setTaskNames(['relevoRemoteRun'])` and `setExcludedTaskNames([])`. The stub task (`RelevoRemoteRunTask`, a typed `DefaultTask` with no project reference at execution time) runs `relevo run --kind gradle --dir <root> --ticket <id> --skip-upload --quiet-banner -- ./gradlew <args>`, pumps stdout and stderr through `System.out` and `System.err` so output streams live through the Gradle daemon, deletes the job spec as soon as it has read it so a ticket never runs twice, and throws `GradleException` on a non-zero exit code. Because `relevo run --ticket <id>` looks up the ephemeral `job_token` from the coordinator over HTTP using the tenant's configured token, no secrets ever appear on the command line or in the stub directory.
4. **Local builds and configuration cache hits:** `ValueSource.obtain()` returns the constant string `"local"` for local placements and `"remote:<worker>"` for remote placements. The ticket never enters the returned value, so it does not break configuration cache hits. Ephemeral state (the active ticket ID, start time and background 20 s renewal scheduler) lives only in an in-memory static holder and never enters `BuildServiceParameters`. A `BuildService<BuildServiceParameters.None>` implementing `OperationCompletionListener` and `AutoCloseable` is registered via `BuildEventsListenerRegistry.onTaskCompletion`. Gradle calls `close()` at the end of every build in Gradle 7, 8 and 9 (unlike `buildFinished`, which is unsupported under the configuration cache), finishing the ticket with the observed exit status, duration and memory.
   - On a **configuration cache miss** placed locally, `init.d` runs, registers the `AutoCloseable` service, and Gradle stores the configuration cache entry with zero problems.
   - On a subsequent **configuration cache hit**, the `init.d` script body does not run. Gradle re-evaluates the `ValueSource` fingerprint input: if the placement is still local, `"local"` matches the cached value, Gradle prints `Reusing configuration cache`, the build stays local and `AutoCloseable.close()` closes the fresh ticket cleanly. If a remote worker becomes the better choice while a local cache entry exists, `"remote:<worker>"` differs from `"local"`, which invalidates the cached local entry and lets `init.d` dispatch the build remotely.
   - On a **remote placement** to the same worker as last time, `"remote:<worker>"` matches, so the stub build reuses its configuration cache entry; the fingerprint check has already run the `ValueSource`, which placed the build, uploaded the workspace and wrote the new ticket into the job spec. The stub build lives in its own directory, so it never pollutes the project's `.gradle/configuration-cache`. The `--configuration-cache` flag (read via `BuildFeatures` rather than deprecated `StartParameter` getters) is forwarded to the remote `./gradlew` invocation so the remote workspace uses its own configuration cache.
5. **Builds inside a build:** a task that runs `gradlew` starts a second build while the first one holds the machine's memory turn. Asking for a second turn would wait for the first build to end while the first build waits for the task, so the inner build runs under the outer build's turn instead:
   - An `Exec` task of a build placed locally gets `RELEVO_ACTIVE=1`, so `relevo.gradle` steps aside in the build it starts. It is set on every local placement, with or without a turn, because a configuration cache entry stored with a turn is reused by a later build without one. A remote build runs on the worker with `RELEVO_ACTIVE=1` already.
   - A build started otherwise (a plain child process, a script) is recognised by `relevo place`. When `relevo place --prepare` takes a turn the worker holds, it records the process it answers to (the JVM running the build) in `<state dir>/turns/<ticket>`, with that process's start time and pid namespace and a fingerprint of the coordinator URL and client key (a truncated keyed BLAKE3 hash, never the key), and `relevo ticket finish` removes the record. A later `relevo place --prepare` whose ancestors, from above its own build's client up to 64 levels, include a recorded process that is alive, the same process (start time), owned by the same user and in the same pid namespace, answers local with admission `inherited` and no ticket, without asking for a turn. A daemon reused by a plain child process is not its descendant, so that case is covered only through `Exec`. Only Linux has the `/proc` this needs.
   - A record goes when its process is gone, when it is older than 7 days, or when the coordinator answers `404` for its ticket to the key that placed it; the next record up is then looked for. Any other key (another tenant's, or one bound to another client worker) gets `404` for a live ticket too, so for it the record stays and its turn is used. A record from another pid namespace (a build in a sandbox) cannot be checked against its process, so a prepared placement asks the coordinator about up to four of those its own key placed.
6. **The `relevo.turn` contract:** other init scripts that take a memory turn of their own (a memory queue on the machine) read the JVM system property `relevo.turn` to know that relevo took care of it. It is `held` when the build holds a memory turn on this machine (admission `admitted`, or `inherited` from an enclosing build) and `remote` when the build runs on a worker. It is unset when relevo stepped aside (`RELEVO_DISABLE=1`, `RELEVO_ACTIVE=1`, an IDE sync, an included build of its own) or holds no turn (no admission hook, a refused or timed out turn, a failed placement), and such a script should then take its own turn unless `RELEVO_ACTIVE=1`. Every root build clears it before anything else, so a daemon never carries it over from an earlier build, and the `ValueSource` clears and sets it again, because on a configuration cache hit only the `ValueSource` runs. It is set once the placement is decided, during configuration, so a script reads it when the task graph is ready or when its first task runs, not while it is itself being applied. `init.d` scripts run in alphabetical order.

## Coding agents and MCP

relevo is built to work equally well for humans at a terminal and for coding agents with strict context and command-timeout limits:

1. **Agent-friendly CLI:**
   - `relevo run --summary` captures the full build output in a local run log (`$RELEVO_STATE_DIR/runs/<id>/output.log`, defaulting to `$XDG_STATE_HOME/relevo` or `~/.cache/relevo`) and prints only extracted compiler errors, failed tests, exit code, ticket ID and the path to the full log.
   - `relevo run --detach` spawns the build in its own session and returns a short run ID immediately. Agents track long builds across bounded tool calls with `relevo wait <id> [--timeout SECS] [--summary]`, inspect failures with `relevo logs <id> [--errors] [--tail N]`, and stop stuck builds remotely and locally with `relevo cancel <id>`.
   - While a job waits for a worker slot or detached completion, non-JSON `relevo run` and `relevo wait` emit a periodic lifeline on stderr (worker name, placement reason and approximate remaining or elapsed time) so an agent knows the build is alive rather than hung.
   - Every operational subcommand supports `--json`. `relevo explain <ticket>` queries `GET /v1/placements/{id}` and prints every candidate worker's evaluation and rejection reason.
   - CLI exit codes are stable and documented: `0` success, `1..63` underlying command exit code or generic error, `64` usage or config error, `65` authentication or authorization failure, `66` run ID or ticket not found, `69` coordinator unavailable, `74` outputs could not be fetched after the command succeeded, `124` `wait --timeout` reached, `130` `SIGINT`, `143` `SIGTERM` or `relevo cancel`.
2. **User-facing Agent Skill (`skills/relevo/SKILL.md`):** packaged in the open Agent Skills format, separate from the repository contributor skills under `.agents/skills/relevo-*`. It explains when to use `relevo run --summary`, how to pin a machine, how to read errors compactly and how to drive detached builds.
3. **Stdio MCP server (`relevo mcp`):** a thin layer built on the official Rust MCP SDK (`rmcp`) over the same client and detached-run core. It exposes `relevo_run`, `relevo_status`, `relevo_workers`, `relevo_wait`, `relevo_logs`, `relevo_cancel` and `relevo_explain`. Raw build output is captured to the run log rather than written to stdout so MCP JSON-RPC frames are never corrupted.
4. **Separated client keys and admin keys:** the coordinator separates administrative credentials (`admin_token_hashes` / `RELEVO_ADMIN_TOKEN`) from tenant client keys (`client_token_hashes` and legacy `token_hash` / `RELEVO_TOKEN`). A client key (such as one given to a coding agent) can place, run, inspect, explain and cancel its own tenant's builds, and receives `403 Forbidden` (CLI exit `65`) on `/v1/admin/*` endpoints (`GET /v1/admin/config`, `POST /v1/admin/workers`, `DELETE /v1/admin/workers/{tenant}/{name}`, `POST /v1/admin/tenants/{name}/keys`, `DELETE /v1/admin/tenants/{name}/keys`).

## Tenancy and security

- **Tokens and privilege separation:** the coordinator stores only `blake3:` hashes of admin keys, tenant client keys and worker tokens, verified in constant time. Client keys cannot inspect or modify workers, keys or coordinator configuration.
- **Client keys bound to a client worker:** a client key declared under `[[tenants.clients]]` with `client_worker = "<name>"` always places as that client worker. A placement (single or batch) that declares another `client_worker` gets `403`; one that declares none uses the bound name. Each ticket records the client worker it was placed for, and a bound key sees and acts on only its own client worker's tickets and placements: `/v1/status` and `/v1/placements` list only those (the running jobs `/v1/status` shows for each worker included), and looking up, renewing, admitting or finishing any other ticket of the tenant, or reading its placement, gets `404`. The client worker decides where local jobs take their admission turn and which workspaces a job reuses, so a key used on one machine cannot reserve memory, reuse workspaces or pick up job tokens as another. Keys in `client_token_hashes` stay unbound and may declare any name. `relevo admin add-key --client-worker <name>` adds or binds a key at runtime. The coordinator and workers bind to the addresses in their config (loopback and private networks by default) and support optional native `rustls` TLS.
- **Directories:** the coordinator and workers check that a `dir` belongs to the tenant's OS user on the client machine, without following links. The local worker runs as that user, so it cannot read other tenants' trees anyway.
- **Isolation on remote workers:** one worker process per tenant OS user, so jobs run with that user's rights and its own build caches. Nothing runs as root.
- **Job environment:** a job inherits the worker's environment minus relevo's own secrets (`RELEVO_WORKER_TOKEN`, `RELEVO_TOKEN`, `RELEVO_ADMIN_TOKEN`, `RELEVO_ADMISSION_HOOK`, `RELEVO_TLS_KEY`, any `RELEVO_WORKER_*`) and what systemd hands the service (`CREDENTIALS_DIRECTORY`, `NOTIFY_SOCKET`, socket activation, watchdog and invocation variables). This is hygiene, not isolation: dropping `CREDENTIALS_DIRECTORY` keeps build tools from finding or logging it, but the directory stays readable by the worker's OS user, and a job running as that user can also read `/proc/<worker pid>/environ`, so it can still reach the worker's config and token. That is why worker URLs should be pinned in the coordinator (see Capacity and admission).
- **Synced secrets:** files the build needs that are not in git (for example a properties file with API keys) are synced like any other file unless excluded. The docs say plainly that a worker is as trusted as the client machine for that tenant's files.

## Operations

- Each subcommand reads a TOML config (example files in `examples/`). Every value can be overridden by environment.
- Logs are JSON lines to stderr. `GET /health` answers without a token with `{"status":"ok","workers_total":N,"workers_healthy":M}`: aggregate counts across every tenant, never worker or tenant names, so a monitor can alert on `workers_healthy`. `GET /metrics` needs an admin key or a metrics key (`metrics_token_hashes`); `GET /v1/status` and `GET /v1/placements?days=N` need a tenant key.
- Workspaces unused for 7 days are deleted. When the worker's data disk falls below a configured free space, the least recently used go first.
- Build daemons the jobs leave behind follow the build tool's own idle timeout. The worker reports them so the coordinator knows what is warm. With `keep_daemons = false` none survives its job, and none serves another job: each job has a Gradle daemon registry of its own, and the worker kills what is left in the job's cgroup, or without job cgroups what is left of its process group, of its measuring cgroup when it has one, and every process carrying its id (see Per-job memory caps).

## Code, tests and docs

- Rust stable as packaged by Ubuntu 26.04 (1.93) as the minimum supported version. Dependencies are few, widely used and maintained, all compatible with Apache-2.0.
- Unit tests cover the placement formula, warm/cold and peak learning, ticket expiry, path ownership checks, token separation between tenants, manifest diffing and cancellation.
- An integration test starts a coordinator and two workers on localhost (two tenants), runs `relevo run` against a fake build, and checks streaming, fetch, the exit code and the fallback to local when a worker dies.
- A Gradle test runs a small Gradle project through the init script, locally and on a localhost worker, with the configuration cache on.
- The README (English) explains what relevo is, how it differs from Mirakle and Mainframer, a quickstart with one coordinator and two workers, the Gradle setup and the security model. Plain, concrete prose, no em dashes or en dashes as pauses.
