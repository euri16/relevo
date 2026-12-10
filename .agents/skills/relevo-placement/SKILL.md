---
name: relevo-placement
description: >-
  Modify or debug relevo placement policies (fastest, priority, last_resort),
  EWMA learning in SQLite, worker filters (kinds, max_job_mb), and multi-source
  worker free-memory reporting.
---

# relevo placement and capacity guide

## Key files

- `src/placement.rs`: pure placement evaluation (`evaluate_placement`), candidate eligibility, wait-queue simulation, and policy ranking.
- `src/store.rs`: SQLite schema and EWMA updates (`duration_stats`, `cold_penalty_stats`, `peak_stats`, `upload_stats`, `placements`).
- `src/memory.rs`: multi-source free-memory evaluation (`read_memory_sources_mb`) and process-tree peak sampling.
- `src/coordinator.rs`: builds per-tenant `WorkerSnapshot`s, calls `evaluate_placement`, and negotiates worker admission hooks (`/v1/admit`) in ranked order.

## Placement invariants

1. **Formula:**
   `finish(w) = wait(w) + upload(w) + duration(w) * contention(w)`
   where `contention(w) = 1 + alpha * active_jobs(w) / cores(w)`.
2. **Hard filters (both policies):**
   - Worker must belong to the requesting tenant and have a fresh heartbeat within `worker_timeout_secs`.
   - `kinds` (if non-empty) must contain `req.kind`.
   - `max_job_mb` (if set) must be `>= expected_peak_mb`.
   - `expected_peak_mb + memory_margin_mb` must fit within the worker's idle capacity (`max_idle_mb`).
   - `local_only` globs, `RELEVO_WHERE` / `-Prelevo.where=`, and "no other healthy worker" always take precedence.
3. **`fastest` policy:** lowest `finish(w)` wins; ties (within `1e-6`) go to `client_worker`. Workers with `last_resort = true` are ordered after non-`last_resort` workers that can run now.
4. **`priority` policy (3 tiers):**
   - Tier 0: `!last_resort && can_run_now`, ordered by `(priority ASC, finish ASC, local tie-breaker)`.
   - Tier 1: `last_resort && can_run_now`, ordered by `(priority ASC, finish ASC, local tie-breaker)`.
   - Tier 2: `!can_run_now` (nobody can take the job now), ordered by `(wait ASC, last_resort ASC, priority ASC, finish ASC, local tie-breaker)`.
5. **Admission hooks:** if the top-ranked worker advertises `has_admission_hook = true`, the coordinator calls `POST <worker>/v1/admit`. On rejection or timeout, mark that candidate ineligible in the recorded `candidates` array and try the next ranked worker.
6. **Multi-source worker memory:** `read_memory_sources_mb` evaluates every configured source (`machine`, `cgroup`, `container`, `command`) and keeps the lowest `free_mb`. A failing or timed-out `command` source returns `0` MB free (fail-safe).

## Testing checklist

After changing placement, EWMA, or memory code, verify and extend tests in:
- `src/placement.rs` (`fastest`, `priority`, `last_resort`, `kinds`, `max_job_mb`, `local_only`, `RELEVO_WHERE`)
- `src/store.rs` (warm/cold duration, cold penalty, peak, upload EWMA, tenant isolation)
- `src/memory.rs` (cgroup v2 parsing, multi-source minimum, failing command fail-safe)
- `tests/integration.rs` (admission hook fallback across priorities)
