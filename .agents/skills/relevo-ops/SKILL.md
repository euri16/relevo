---
name: relevo-ops
description: >-
  Configure, operate, and troubleshoot relevo coordinators, per-tenant workers,
  token hashes, memory sources, admission hooks, and Gradle clients.
---

# relevo operations runbook

## Token management

Never pass plaintext tokens on a command line or commit them to git.

1. Generate random tokens (32 bytes hex) and hash them via stdin:
   ```sh
   printf '%s' "$TOKEN" | relevo hash-token
   ```
2. Put only the `blake3:...` hashes in `coordinator.toml` (`[[tenants]]` and `[[workers]]`).
3. Supply plaintext tokens to workers via `RELEVO_WORKER_TOKEN` and to clients via `RELEVO_TOKEN` or a `0600` `~/.config/relevo/client.toml`.
4. Bind each client key used on one machine to that machine's client worker with a `[[tenants.clients]]` entry (`token_hash` plus `client_worker`), or at runtime with `relevo admin add-key --tenant <t> --client-worker <name>` (hash on stdin). A bound key gets `403` when it declares another `client_worker`, and sees only its own client worker's tickets and placements (`404` for the rest of the tenant's). Keys in `client_token_hashes` stay unbound and see the whole tenant's.

## Worker isolation and memory limits

- Run one `relevo worker` process per tenant as that tenant's own OS user (never as root).
- Bind coordinator and workers to loopback or a private tailnet/VPN interface. Set `advertise_url` on each worker to the URL reachable by both clients and coordinator, and pin it in the worker's `[[workers]]` entry in `coordinator.toml`: `url` is what the coordinator uses (admission calls) and `client_url` is what clients get for uploads, jobs and fetches (defaults to `url`; for example a name only a sandbox's HTTP proxy resolves, reached through the client's `HTTP_PROXY` with the coordinator in `NO_PROXY`). The pins are required whenever jobs run as the worker's own OS user: such a job can read the worker token, and the coordinator would otherwise trust whatever URL a heartbeat reports. Set `machine` too when `url` is a tunnel on the coordinator host.
- Combine multiple memory sources in `worker.toml` when running inside a VM, cgroup, or shared host; the lowest reported free MB wins:
  ```toml
  memory_sources = [
    "machine",
    { kind = "cgroup", path = "/sys/fs/cgroup/user.slice/user-1000.slice" },
    { kind = "command", command = ["/usr/local/bin/host-free-mb"] },
  ]
  ```
- Per-job memory caps are off by default. To turn them on, set `job_cgroups = true` in the worker's config, add `Delegate=yes` to its systemd unit and size the unit's own `MemoryMax`/`MemoryHigh` for the jobs it runs, since they cover the job cgroups too. The worker then runs each job in `<unit cgroup>/job-<id>` with `memory.max` at the reserved peak times `1 + job_memory_margin` (default 0.5) and at least the kind's floor (`job_memory_floor_mb`; Gradle 8000 MB unless set), and logs `per-job memory cgroups on`; without delegation it logs why and takes no jobs. The admission hook is asked for the whole cap, so keep `job_memory_margin` low on a small machine (0.15 leaves an 8000 MB Gradle job inside 8.4 GB; 0.5 asks for 10500 MB when it is expected to reach 7000). They guard against accidents, not against jobs, which run as the worker's user.
- On a machine that shares its memory with other work (a node that also runs emulators), set `keep_daemons = false` (`RELEVO_KEEP_DAEMONS=0`) so nothing a job started outlives it: the worker kills what is left in the job's cgroup (`cgroup.kill`), or without job cgroups its process group and the processes that carry its id. It needs `max_jobs = 1` (the worker refuses to start otherwise), since a daemon one job starts serves every build of the user; run a worker per user for more jobs at a time. The default keeps build daemons warm.
- If the host uses an external memory broker, set `admission_hook` to a script implementing:
  - `hook acquire <mb> <label>` (prints a lease handle on stdout, exits 0 if granted, `69` if it cannot tell whether there is room, anything else to refuse). For a remote placement it is a quick check within `admission_timeout_secs`. For a local job on the client's own worker it may wait for room: `RELEVO_ADMISSION_WAIT` (and `RELEVO_QUEUE_WAIT`) hold the wait in seconds, and the worker gives it that wait plus `admission_timeout_secs`.
  - `hook renew <handle>` (called every 10 s; exit `75` to ask for the memory back when the machine runs short: the worker ends that job)
  - `hook release <handle>` (called on completion, cancel, ticket expiry, or when the coordinator no longer lists the ticket)
- Local jobs take their turn only from the hook of the worker named like the client's `client_worker`, so give each client machine with a broker a `[[workers]]` entry of that name. The client's `admission_wait_secs` (default 1800) and the coordinator's `admission_max_wait_secs` (default 3600) bound the wait. `relevo explain <ticket>` shows the outcome on its `Admission:` line, and the coordinator logs each one as `local admission`.
- On a client machine that must not run out of memory, set `require_local_turn = true` in `client.toml`: a job without a turn does not run (exit `75`), and jobs run one at a time while the broker or the coordinator is down.
- To take a machine out from anywhere: `relevo admin pause <worker or machine> --reason "..."`, and `relevo admin resume <name>` to bring it back. `relevo admin config` shows what is paused. Running jobs go on; stop the worker's service to end them.

## Policy tuning

- Use `policy = "fastest"` to minimize finish time across equivalent workers.
- Use `policy = "priority"` when cheaper/dedicated build boxes should fill first (`priority = 10`, `20`, ...) and a primary machine should only accept overflow (`last_resort = true`).
- Use `kinds = ["gradle"]` and `max_job_mb = 4096` on smaller workers to keep heavy builds off them.

## Troubleshooting

- Check coordinator and worker reachability without tokens: `curl http://<host>:<port>/health`. The coordinator answers `status`, `workers_total`, `workers_healthy`, `workers_failing` and `workers_paused` (no names), so a monitor such as Gatus can alert on `[BODY].workers_healthy` and `[BODY].workers_failing`.
- Scrape aggregate Prometheus counters (no tenant names or secrets) with an admin key or a metrics-only key (`metrics_token_hashes` in `coordinator.toml`); keep the key in a `0600` file and let curl read the header from it: `curl -H @/path/to/metrics-auth-header http://<host>:<port>/metrics`, where the file holds `Authorization: Bearer <key>`.
- Enable the per-tenant Remote Build Cache by setting `cache_dir` and `max_cache_gb` in `coordinator.toml`, plus `enable_build_cache = true` (or `RELEVO_CACHE=1`) on workers and clients.
- Enable native TLS by setting `tls_cert` and `tls_key` on coordinator/workers and `tls_ca_cert` on clients and workers.
- Distribute Gradle test suites in parallel across workers: `relevo test --kind gradle --shards 2 --by module -- ./gradlew test --no-daemon`.
- Inspect visible workers, active tickets, and recent placement decisions: `relevo status` (or `relevo status --json`).
- Inspect full candidate evaluations and rejection reasons over the last N days: `GET /v1/placements?days=7` with the tenant Bearer token.
- Bypass Gradle offloading temporarily: `RELEVO_DISABLE=1 ./gradlew ...` or `./gradlew ... -Prelevo.where=local`.
- All coordinator and worker logs are JSON lines on stderr; increase verbosity with `RUST_LOG=relevo=debug`.
