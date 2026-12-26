use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};

use globset::{Glob, GlobSetBuilder};

use crate::config::{KindConfig, PlacementPolicy};
use crate::protocol::{CandidateEval, LiveDaemonInfo, PlacementRequest, RunningJobInfo};
use crate::store::HistorySnapshot;

/// Active ticket reserved against a worker on the coordinator.
#[derive(Debug, Clone)]
pub struct ActiveTicketInfo {
    pub ticket_id: String,
    pub expected_peak_mb: u64,
    pub expected_duration_secs: f64,
    pub created_at: i64,
}

/// Combined configured + live state of one worker belonging to the requesting tenant.
#[derive(Debug, Clone)]
pub struct WorkerSnapshot {
    pub name: String,
    pub url: Option<String>,
    pub healthy: bool,
    pub speed: f64,
    pub max_jobs: usize,
    pub priority: i32,
    pub last_resort: bool,
    pub kinds: Vec<String>,
    pub max_job_mb: Option<u64>,
    pub free_mb: u64,
    pub total_mb: u64,
    pub cores: usize,
    pub load_1m: f64,
    pub has_admission_hook: bool,
    pub admit_token: Option<String>,
    pub running_jobs: Vec<RunningJobInfo>,
    pub warm_workspaces: HashSet<String>,
    pub live_daemons: Vec<LiveDaemonInfo>,
    pub active_tickets: Vec<ActiveTicketInfo>,
    /// Why an administrator paused it: it takes no job from another machine.
    pub paused: Option<String>,
    /// What went wrong with the last of the jobs that failed on it one after another: it
    /// takes none from another machine, unless one is forced onto it by name.
    pub failing: Option<String>,
}

/// Parameters controlling the placement calculation.
#[derive(Debug, Clone)]
pub struct PlacementParams<'a> {
    pub policy: PlacementPolicy,
    pub alpha: f64,
    pub memory_margin_mb: u64,
    pub peak_margin_ratio: f64,
    pub default_upload_bytes_per_sec: f64,
    pub default_upload_overhead_secs: f64,
    pub kind_cfg: &'a KindConfig,
    pub workspace_hash: &'a str,
    pub now: i64,
}

/// Result of placement evaluation: full candidate breakdown plus ranked choice order.
#[derive(Debug, Clone)]
pub struct PlacementDecision {
    pub expected_peak_mb: u64,
    pub candidates: Vec<CandidateEval>,
    /// Ordered list of eligible worker names from best to worst according to policy.
    /// Empty when forced to client's own worker (e.g. `local_only`, `RELEVO_WHERE=local`,
    /// or no other healthy worker).
    pub ranked_workers: Vec<String>,
    pub forced_local: bool,
    pub forced_worker: Option<String>,
    pub reason: String,
}

/// Check whether any non-option job argument or task matches the kind's `local_only` patterns.
pub fn matches_local_only(
    patterns: &[String],
    args: &[String],
    tasks: &[String],
) -> Option<String> {
    if patterns.is_empty() {
        return None;
    }
    let mut builder = GlobSetBuilder::new();
    for pat in patterns {
        if let Ok(g) = Glob::new(pat) {
            builder.add(g);
        }
    }
    let set = builder.build().ok()?;

    for token in args.iter().chain(tasks.iter()) {
        if token.starts_with('-') {
            continue;
        }
        let tail = token.rsplit(':').next().unwrap_or(token.as_str());
        if set.is_match(token) || set.is_match(tail) {
            return Some(token.clone());
        }
    }
    None
}

/// Extract `-Prelevo.where=<val>` from Gradle args if present.
pub fn extract_gradle_where(args: &[String]) -> Option<String> {
    for arg in args {
        if let Some(val) = arg.strip_prefix("-Prelevo.where=") {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    None
}

/// Evaluate all workers for a tenant and return both candidate telemetry and ranked choices.
pub fn evaluate_placement(
    params: &PlacementParams<'_>,
    req: &PlacementRequest,
    workers: &[WorkerSnapshot],
    history: &HistorySnapshot,
) -> PlacementDecision {
    let expected_peak_mb = match history.ewma_peak_mb {
        Some(ewma) => ((ewma * params.peak_margin_ratio).ceil() as u64).max(1),
        None => params.kind_cfg.default_peak_mb.max(1),
    };

    let client_speed = workers
        .iter()
        .find(|w| w.name == req.client_worker)
        .map(|w| w.speed)
        .unwrap_or(1.0)
        .max(0.01);

    // Evaluate every known worker for telemetry and eligibility.
    let mut candidates = Vec::with_capacity(workers.len());
    for w in workers {
        candidates.push(eval_worker(
            params,
            req,
            w,
            history,
            expected_peak_mb,
            client_speed,
        ));
    }

    // 1. Check `local_only` patterns.
    if let Some(matched) =
        matches_local_only(&params.kind_cfg.local_only, &req.args, &req.key.tasks)
    {
        return PlacementDecision {
            expected_peak_mb,
            candidates,
            ranked_workers: Vec::new(),
            forced_local: true,
            forced_worker: Some(req.client_worker.clone()),
            reason: format!("local_only pattern matched '{matched}'"),
        };
    }

    // 2. Check explicit `RELEVO_WHERE` or `-Prelevo.where=`.
    let where_override = req
        .where_override
        .clone()
        .or_else(|| extract_gradle_where(&req.args));
    if let Some(target) = where_override {
        if target == "local" || target == req.client_worker {
            return PlacementDecision {
                expected_peak_mb,
                candidates,
                ranked_workers: Vec::new(),
                forced_local: true,
                forced_worker: Some(req.client_worker.clone()),
                reason: req
                    .local_reason
                    .clone()
                    .unwrap_or_else(|| "forced local via RELEVO_WHERE".to_string()),
            };
        }
        if let Some(cand) = candidates.iter().find(|c| c.worker == target) {
            if cand.eligible {
                return PlacementDecision {
                    expected_peak_mb,
                    candidates,
                    ranked_workers: vec![target.clone()],
                    forced_local: false,
                    forced_worker: Some(target.clone()),
                    reason: format!("forced worker '{target}' via RELEVO_WHERE"),
                };
            }
            let why = cand
                .reject_reason
                .as_deref()
                .unwrap_or("worker ineligible")
                .to_string();
            return PlacementDecision {
                expected_peak_mb,
                candidates,
                ranked_workers: Vec::new(),
                forced_local: true,
                forced_worker: Some(req.client_worker.clone()),
                reason: format!(
                    "forced worker '{target}' unavailable ({why}); falling back to local"
                ),
            };
        }
        return PlacementDecision {
            expected_peak_mb,
            candidates,
            ranked_workers: Vec::new(),
            forced_local: true,
            forced_worker: Some(req.client_worker.clone()),
            reason: format!("forced worker '{target}' unknown; falling back to local"),
        };
    }

    // 3. Check if any non-local worker is healthy at all.
    let any_other_healthy = workers
        .iter()
        .any(|w| w.name != req.client_worker && w.healthy);
    if !any_other_healthy {
        return PlacementDecision {
            expected_peak_mb,
            candidates,
            ranked_workers: Vec::new(),
            forced_local: true,
            forced_worker: Some(req.client_worker.clone()),
            reason: "no other healthy worker".to_string(),
        };
    }

    // 4. Rank eligible candidates according to policy.
    let mut eligible: Vec<&CandidateEval> = candidates.iter().filter(|c| c.eligible).collect();
    if eligible.is_empty() {
        return PlacementDecision {
            expected_peak_mb,
            candidates,
            ranked_workers: Vec::new(),
            forced_local: true,
            forced_worker: Some(req.client_worker.clone()),
            reason: "no eligible worker fits job requirements; falling back to local".to_string(),
        };
    }

    let any_non_last_resort_now = eligible.iter().any(|c| !c.last_resort && c.can_run_now);

    match params.policy {
        PlacementPolicy::Fastest => {
            eligible.sort_by(|a, b| {
                // Honour last_resort when another worker can take the job now.
                if any_non_last_resort_now {
                    let a_lr = a.last_resort;
                    let b_lr = b.last_resort;
                    if a_lr != b_lr {
                        return a_lr.cmp(&b_lr);
                    }
                }
                cmp_finish_then_local(a, b, &req.client_worker)
            });
        }
        PlacementPolicy::Priority => {
            eligible.sort_by(|a, b| {
                let tier = |c: &CandidateEval| -> u8 {
                    if !c.last_resort && c.can_run_now {
                        0
                    } else if c.last_resort && c.can_run_now {
                        1
                    } else {
                        2
                    }
                };
                let ta = tier(a);
                let tb = tier(b);
                if ta != tb {
                    return ta.cmp(&tb);
                }
                if ta <= 1 {
                    // Both can take the job now in the same tier:
                    // lower priority first, then lowest finish(w), then local on tie.
                    a.priority
                        .cmp(&b.priority)
                        .then_with(|| cmp_finish_then_local(a, b, &req.client_worker))
                } else {
                    // Nobody can take it now: wait for whoever frees up first,
                    // preferring better priorities (and non-last-resort) on a tie.
                    cmp_f64(a.wait_secs, b.wait_secs)
                        .then_with(|| a.last_resort.cmp(&b.last_resort))
                        .then_with(|| a.priority.cmp(&b.priority))
                        .then_with(|| cmp_finish_then_local(a, b, &req.client_worker))
                }
            });
        }
    }

    let best = eligible[0];
    let reason = match params.policy {
        PlacementPolicy::Fastest => format!(
            "fastest finish {:.1}s (wait {:.1}s, upload {:.1}s, dur {:.1}s x {:.2}, {})",
            best.finish_secs,
            best.wait_secs,
            best.upload_secs,
            best.duration_secs,
            best.contention,
            if best.warm { "warm" } else { "cold" }
        ),
        PlacementPolicy::Priority => {
            if best.can_run_now && best.last_resort {
                format!(
                    "priority last_resort (no other worker free now; finish {:.1}s, {})",
                    best.finish_secs,
                    if best.warm { "warm" } else { "cold" }
                )
            } else if best.can_run_now {
                format!(
                    "priority {} immediate finish {:.1}s ({})",
                    best.priority,
                    best.finish_secs,
                    if best.warm { "warm" } else { "cold" }
                )
            } else {
                format!(
                    "priority {} shortest wait {:.1}s (finish {:.1}s)",
                    best.priority, best.wait_secs, best.finish_secs
                )
            }
        }
    };

    let ranked_workers = eligible.into_iter().map(|c| c.worker.clone()).collect();

    PlacementDecision {
        expected_peak_mb,
        candidates,
        ranked_workers,
        forced_local: false,
        forced_worker: None,
        reason,
    }
}

fn eval_worker(
    params: &PlacementParams<'_>,
    req: &PlacementRequest,
    w: &WorkerSnapshot,
    history: &HistorySnapshot,
    expected_peak_mb: u64,
    client_speed: f64,
) -> CandidateEval {
    let warm = is_warm(params.kind_cfg, req, w, params.workspace_hash);
    let duration_secs = estimate_duration(params.kind_cfg, req, w, history, warm, client_speed);
    let upload_secs = estimate_upload(params, req, w, history);
    let active_jobs = w.running_jobs.len().max(w.active_tickets.len());
    let contention = 1.0 + params.alpha * (active_jobs as f64 / w.cores.max(1) as f64);

    let mut reject_reason = None;
    let own = w.name == req.client_worker;
    let forced = req.where_override.as_deref() == Some(w.name.as_str());
    if !w.healthy {
        reject_reason = Some("worker unhealthy or offline".to_string());
    } else if let Some(why) = w.paused.as_ref().filter(|_| !own) {
        reject_reason = Some(format!("paused: {why}"));
    } else if let Some(last) = w.failing.as_ref().filter(|_| !own && !forced) {
        reject_reason = Some(format!("its last jobs all went wrong ({last})"));
    } else if !w.kinds.is_empty() && !w.kinds.iter().any(|k| k == &req.kind) {
        reject_reason = Some(format!("kind '{}' not allowed on worker", req.kind));
    } else if let Some(limit) = w.max_job_mb
        && expected_peak_mb > limit
    {
        reject_reason = Some(format!(
            "expected peak {expected_peak_mb} MB exceeds max_job_mb {limit} MB"
        ));
    } else if w.max_jobs == 0 {
        reject_reason = Some("max_jobs is 0".to_string());
    } else if let Some(exit) = history.unfit.get(&w.name).filter(|_| !forced) {
        reject_reason = Some(format!(
            "this job exited {exit} there and then passed on {}",
            req.client_worker
        ));
    }

    // Memory availability and wait calculation.
    let live_by_ticket: HashMap<&str, u64> = w
        .running_jobs
        .iter()
        .map(|j| (j.ticket_id.as_str(), j.live_mb))
        .collect();

    let mut reserved_unmeasured: u64 = 0;
    for t in &w.active_tickets {
        let live = live_by_ticket
            .get(t.ticket_id.as_str())
            .copied()
            .unwrap_or(0);
        reserved_unmeasured =
            reserved_unmeasured.saturating_add(t.expected_peak_mb.saturating_sub(live));
    }
    let running_live_total: u64 = w.running_jobs.iter().map(|j| j.live_mb).sum();
    let available_now_mb = w.free_mb.saturating_sub(reserved_unmeasured);
    let max_idle_mb = w
        .free_mb
        .saturating_add(running_live_total)
        .min(w.total_mb.max(w.free_mb));
    let required_mb = expected_peak_mb.saturating_add(params.memory_margin_mb);

    if reject_reason.is_none() && required_mb > max_idle_mb {
        reject_reason = Some(format!(
            "expected peak {expected_peak_mb} MB + {} MB margin exceeds capacity {max_idle_mb} MB",
            params.memory_margin_mb
        ));
    }

    let (can_run_now, wait_secs) = if reject_reason.is_some() {
        (false, 0.0)
    } else if required_mb <= available_now_mb && active_jobs < w.max_jobs {
        (true, 0.0)
    } else {
        let wait = estimate_wait_secs(
            w,
            &live_by_ticket,
            available_now_mb,
            max_idle_mb,
            required_mb,
            active_jobs,
            params.kind_cfg.default_duration_secs,
            params.now,
        );
        (false, wait)
    };

    let finish_secs = wait_secs + upload_secs + duration_secs * contention;

    CandidateEval {
        worker: w.name.clone(),
        priority: w.priority,
        last_resort: w.last_resort,
        eligible: reject_reason.is_none(),
        reject_reason,
        can_run_now,
        warm,
        wait_secs,
        upload_secs,
        duration_secs,
        contention,
        finish_secs,
    }
}

fn is_warm(
    kind_cfg: &KindConfig,
    req: &PlacementRequest,
    w: &WorkerSnapshot,
    workspace_hash: &str,
) -> bool {
    let has_workspace = w.name == req.client_worker || w.warm_workspaces.contains(workspace_hash);
    if !has_workspace {
        return false;
    }
    if kind_cfg.has_daemon {
        w.live_daemons
            .iter()
            .any(|d| d.kind == req.kind && d.count > 0)
    } else {
        true
    }
}

fn estimate_duration(
    kind_cfg: &KindConfig,
    req: &PlacementRequest,
    w: &WorkerSnapshot,
    history: &HistorySnapshot,
    warm: bool,
    client_speed: f64,
) -> f64 {
    if let Some(d) = history.duration(&w.name, warm) {
        return d.max(0.1);
    }

    let penalty = history
        .cold_penalty(&w.name)
        .unwrap_or(kind_cfg.default_cold_penalty_secs);

    if let Some(other) = history.duration(&w.name, !warm) {
        return if warm {
            (other - penalty).max(1.0)
        } else {
            other + penalty
        };
    }

    // Fallback to client worker's measured duration scaled by speed[w].
    let client_dur = history.duration(&req.client_worker, warm).or_else(|| {
        history.duration(&req.client_worker, !warm).map(|other| {
            let cp = history
                .cold_penalty(&req.client_worker)
                .unwrap_or(kind_cfg.default_cold_penalty_secs);
            if warm {
                (other - cp).max(1.0)
            } else {
                other + cp
            }
        })
    });

    if let Some(cd) = client_dur {
        let ratio = w.speed / client_speed;
        return (cd * ratio).max(1.0);
    }

    let base = kind_cfg.default_duration_secs * w.speed;
    if warm {
        base.max(1.0)
    } else {
        (base + kind_cfg.default_cold_penalty_secs).max(1.0)
    }
}

fn estimate_upload(
    params: &PlacementParams<'_>,
    req: &PlacementRequest,
    w: &WorkerSnapshot,
    history: &HistorySnapshot,
) -> f64 {
    if w.name == req.client_worker {
        return 0.0;
    }
    if let Some(ewma) = history.upload(&w.name) {
        return ewma.max(0.0);
    }
    match req.dir_size_bytes {
        Some(bytes) => {
            params.default_upload_overhead_secs
                + (bytes as f64 / params.default_upload_bytes_per_sec.max(1.0))
        }
        None => params.default_upload_overhead_secs + 2.0,
    }
}

#[allow(clippy::too_many_arguments)]
fn estimate_wait_secs(
    w: &WorkerSnapshot,
    live_by_ticket: &HashMap<&str, u64>,
    available_now_mb: u64,
    max_idle_mb: u64,
    required_mb: u64,
    active_jobs: usize,
    default_duration_secs: f64,
    now: i64,
) -> f64 {
    // Collect expected completions `(remaining_secs, freed_mb)`.
    let mut completions: Vec<(f64, u64)> = Vec::new();
    let mut seen_tickets = HashSet::new();

    for t in &w.active_tickets {
        seen_tickets.insert(t.ticket_id.as_str());
        let elapsed = (now - t.created_at).max(0) as f64;
        let rem = (t.expected_duration_secs - elapsed).max(1.0);
        let live = live_by_ticket
            .get(t.ticket_id.as_str())
            .copied()
            .unwrap_or(0);
        let freed = t.expected_peak_mb.max(live);
        completions.push((rem, freed));
    }

    for j in &w.running_jobs {
        if !seen_tickets.contains(j.ticket_id.as_str()) {
            let elapsed = (now - j.started_at).max(0) as f64;
            let rem = (default_duration_secs - elapsed).max(1.0);
            completions.push((rem, j.live_mb));
        }
    }

    completions.sort_by(|a, b| cmp_f64(a.0, b.0));

    let mut sim_free = available_now_mb;
    let mut sim_active = active_jobs;
    for (rem, freed) in completions {
        sim_free = sim_free.saturating_add(freed).min(max_idle_mb);
        sim_active = sim_active.saturating_sub(1);
        if required_mb <= sim_free && sim_active < w.max_jobs {
            return rem;
        }
    }

    // Fallback when running jobs didn't report enough tracked info.
    default_duration_secs.max(1.0)
}

fn cmp_f64(a: f64, b: f64) -> Ordering {
    const EPS: f64 = 1e-6;
    if (a - b).abs() <= EPS {
        Ordering::Equal
    } else if a < b {
        Ordering::Less
    } else {
        Ordering::Greater
    }
}

fn cmp_finish_then_local(a: &CandidateEval, b: &CandidateEval, client_worker: &str) -> Ordering {
    cmp_f64(a.finish_secs, b.finish_secs)
        .then_with(|| {
            let a_local = a.worker == client_worker;
            let b_local = b.worker == client_worker;
            // true < false so client's own worker wins on tie.
            b_local.cmp(&a_local)
        })
        .then_with(|| a.worker.cmp(&b.worker))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::default_gradle_kind;
    use crate::protocol::JobKey;

    fn make_worker(name: &str) -> WorkerSnapshot {
        WorkerSnapshot {
            name: name.to_string(),
            url: Some(format!("http://{name}:7421")),
            healthy: true,
            speed: 1.0,
            max_jobs: 2,
            priority: 100,
            last_resort: false,
            kinds: Vec::new(),
            max_job_mb: None,
            free_mb: 8192,
            total_mb: 16384,
            cores: 8,
            load_1m: 0.5,
            has_admission_hook: false,
            admit_token: None,
            running_jobs: Vec::new(),
            warm_workspaces: HashSet::new(),
            live_daemons: Vec::new(),
            active_tickets: Vec::new(),
            paused: None,
            failing: None,
        }
    }

    fn make_req(tasks: &[&str]) -> PlacementRequest {
        PlacementRequest {
            kind: "gradle".to_string(),
            key: JobKey {
                repo: "app".to_string(),
                tasks: tasks.iter().map(|s| s.to_string()).collect(),
            },
            dir: "/home/u/app".to_string(),
            client_worker: "local".to_string(),
            args: tasks.iter().map(|s| s.to_string()).collect(),
            dir_size_bytes: Some(10 * 1024 * 1024),
            where_override: None,
            local_reason: None,
        }
    }

    fn default_params<'a>(
        policy: PlacementPolicy,
        kind_cfg: &'a KindConfig,
    ) -> PlacementParams<'a> {
        PlacementParams {
            policy,
            alpha: 1.0,
            memory_margin_mb: 512,
            peak_margin_ratio: 1.15,
            default_upload_bytes_per_sec: 50.0 * 1024.0 * 1024.0,
            default_upload_overhead_secs: 0.5,
            kind_cfg,
            workspace_hash: "ws_abc",
            now: 1000,
        }
    }

    #[test]
    fn fastest_picks_lowest_finish_and_ties_go_to_client_worker() {
        let kind_cfg = default_gradle_kind();
        let req = make_req(&[":app:assembleDebug"]);

        let mut local = make_worker("local");
        local.speed = 1.0;
        let mut fast = make_worker("fast");
        fast.speed = 0.4;

        let dec = evaluate_placement(
            &default_params(PlacementPolicy::Fastest, &kind_cfg),
            &req,
            &[local.clone(), fast.clone()],
            &HistorySnapshot::default(),
        );
        assert_eq!(dec.ranked_workers[0], "fast");

        // Exact tie: give remote 0 upload and identical finish time -> client worker wins.
        let mut same_remote = make_worker("remote");
        same_remote.speed = 1.0;
        let mut hist = HistorySnapshot::default();
        hist.durations.insert(("local".to_string(), false), 30.0);
        hist.durations.insert(("remote".to_string(), false), 30.0);
        hist.uploads.insert("remote".to_string(), 0.0);

        let dec_tie = evaluate_placement(
            &default_params(PlacementPolicy::Fastest, &kind_cfg),
            &req,
            &[same_remote, local],
            &hist,
        );
        assert_eq!(dec_tie.ranked_workers[0], "local");
    }

    #[test]
    fn fastest_accounts_for_warm_vs_cold_and_contention() {
        let kind_cfg = default_gradle_kind();
        let req = make_req(&[":app:assembleDebug"]);

        let mut w_warm = make_worker("warm_box");
        w_warm.warm_workspaces.insert("ws_abc".to_string());
        w_warm.live_daemons.push(LiveDaemonInfo {
            kind: "gradle".to_string(),
            count: 1,
        });

        let w_cold = make_worker("cold_box");

        let mut hist = HistorySnapshot::default();
        hist.durations.insert(("warm_box".to_string(), true), 15.0);
        hist.durations.insert(("cold_box".to_string(), false), 45.0);
        hist.uploads.insert("warm_box".to_string(), 1.0);
        hist.uploads.insert("cold_box".to_string(), 1.0);

        let dec = evaluate_placement(
            &default_params(PlacementPolicy::Fastest, &kind_cfg),
            &req,
            &[w_cold, w_warm],
            &hist,
        );
        assert_eq!(dec.ranked_workers[0], "warm_box");

        // Contention formula: 1 + alpha * running / cores.
        let mut busy = make_worker("busy");
        busy.cores = 4;
        busy.max_jobs = 4;
        busy.active_tickets.push(ActiveTicketInfo {
            ticket_id: "t1".to_string(),
            expected_peak_mb: 512,
            expected_duration_secs: 20.0,
            created_at: 995,
        });
        busy.active_tickets.push(ActiveTicketInfo {
            ticket_id: "t2".to_string(),
            expected_peak_mb: 512,
            expected_duration_secs: 20.0,
            created_at: 995,
        });
        let dec_c = evaluate_placement(
            &default_params(PlacementPolicy::Fastest, &kind_cfg),
            &req,
            &[make_worker("local"), busy],
            &HistorySnapshot::default(),
        );
        let eval_busy = dec_c
            .candidates
            .iter()
            .find(|c| c.worker == "busy")
            .unwrap();
        assert!((eval_busy.contention - 1.5).abs() < 1e-6);
    }

    #[test]
    fn priority_policy_prefers_better_priority_immediate_then_last_resort_then_shortest_wait() {
        let kind_cfg = default_gradle_kind();
        let req = make_req(&[":app:assembleDebug"]);

        // 1. Both p10 and p20 free -> p10 wins even if p20 is faster.
        let mut p10 = make_worker("w_p10");
        p10.priority = 10;
        p10.speed = 1.5;

        let mut p20 = make_worker("w_p20");
        p20.priority = 20;
        p20.speed = 0.5;

        let mut main_lr = make_worker("local");
        main_lr.priority = 1; // Even with lower priority number, last_resort waits!
        main_lr.last_resort = true;
        main_lr.speed = 0.2;

        let dec1 = evaluate_placement(
            &default_params(PlacementPolicy::Priority, &kind_cfg),
            &req,
            &[main_lr.clone(), p20.clone(), p10.clone()],
            &HistorySnapshot::default(),
        );
        assert_eq!(dec1.ranked_workers[0], "w_p10");

        // 2. Two workers share priority 10 -> lower finish(w) wins.
        let mut p10_fast = make_worker("w_p10_fast");
        p10_fast.priority = 10;
        p10_fast.speed = 0.4;
        let dec2 = evaluate_placement(
            &default_params(PlacementPolicy::Priority, &kind_cfg),
            &req,
            &[p10.clone(), p10_fast],
            &HistorySnapshot::default(),
        );
        assert_eq!(dec2.ranked_workers[0], "w_p10_fast");

        // 3. p10 is full (max_jobs=1, 1 active), p20 is free -> p20 wins immediately.
        let mut p10_busy = p10.clone();
        p10_busy.max_jobs = 1;
        p10_busy.active_tickets.push(ActiveTicketInfo {
            ticket_id: "t1".to_string(),
            expected_peak_mb: 2048,
            expected_duration_secs: 20.0,
            created_at: 990, // 10s left
        });
        let dec3 = evaluate_placement(
            &default_params(PlacementPolicy::Priority, &kind_cfg),
            &req,
            &[main_lr.clone(), p10_busy.clone(), p20.clone()],
            &HistorySnapshot::default(),
        );
        assert_eq!(dec3.ranked_workers[0], "w_p20");

        // 4. Both p10 and p20 are full, main_lr (last_resort=true) is free -> main_lr takes it now!
        let mut p20_busy = p20.clone();
        p20_busy.max_jobs = 1;
        p20_busy.active_tickets.push(ActiveTicketInfo {
            ticket_id: "t2".to_string(),
            expected_peak_mb: 2048,
            expected_duration_secs: 15.0,
            created_at: 990, // 5s left
        });
        let dec4 = evaluate_placement(
            &default_params(PlacementPolicy::Priority, &kind_cfg),
            &req,
            &[main_lr.clone(), p10_busy.clone(), p20_busy.clone()],
            &HistorySnapshot::default(),
        );
        assert_eq!(dec4.ranked_workers[0], "local");
        assert!(dec4.reason.contains("last_resort"));

        // 5. All workers (including last_resort) are busy -> shortest wait wins (p20_busy: 5s < p10_busy: 10s).
        let mut main_lr_busy = main_lr.clone();
        main_lr_busy.max_jobs = 1;
        main_lr_busy.active_tickets.push(ActiveTicketInfo {
            ticket_id: "t3".to_string(),
            expected_peak_mb: 2048,
            expected_duration_secs: 30.0,
            created_at: 990, // 20s left
        });
        let dec5 = evaluate_placement(
            &default_params(PlacementPolicy::Priority, &kind_cfg),
            &req,
            &[main_lr_busy, p10_busy.clone(), p20_busy.clone()],
            &HistorySnapshot::default(),
        );
        assert_eq!(dec5.ranked_workers[0], "w_p20");

        // 6. Tie on wait time -> better priority wins (p10 over p20).
        p20_busy.active_tickets[0].expected_duration_secs = 20.0; // also 10s left
        let dec6 = evaluate_placement(
            &default_params(PlacementPolicy::Priority, &kind_cfg),
            &req,
            &[p20_busy, p10_busy],
            &HistorySnapshot::default(),
        );
        assert_eq!(dec6.ranked_workers[0], "w_p10");
    }

    #[test]
    fn worker_kinds_and_max_job_mb_and_capacity_filters() {
        let kind_cfg = default_gradle_kind(); // default peak 2048 MB
        let req = make_req(&[":app:assembleDebug"]);

        let mut wrong_kind = make_worker("rust_only");
        wrong_kind.priority = 1;
        wrong_kind.kinds = vec!["cargo".to_string()];

        let mut too_small_limit = make_worker("small_limit");
        too_small_limit.priority = 2;
        too_small_limit.max_job_mb = Some(1024);

        let mut low_ram = make_worker("low_ram");
        low_ram.priority = 3;
        low_ram.free_mb = 1500;
        low_ram.total_mb = 1500;

        let mut ok = make_worker("ok_worker");
        ok.priority = 50;
        ok.kinds = vec!["gradle".to_string()];
        ok.max_job_mb = Some(4096);

        let dec = evaluate_placement(
            &default_params(PlacementPolicy::Priority, &kind_cfg),
            &req,
            &[wrong_kind, too_small_limit, low_ram, ok],
            &HistorySnapshot::default(),
        );
        assert_eq!(dec.ranked_workers, vec!["ok_worker"]);

        let c_kind = dec
            .candidates
            .iter()
            .find(|c| c.worker == "rust_only")
            .unwrap();
        assert!(!c_kind.eligible);
        assert!(
            c_kind
                .reject_reason
                .as_ref()
                .unwrap()
                .contains("not allowed")
        );

        let c_limit = dec
            .candidates
            .iter()
            .find(|c| c.worker == "small_limit")
            .unwrap();
        assert!(!c_limit.eligible);
        assert!(
            c_limit
                .reject_reason
                .as_ref()
                .unwrap()
                .contains("max_job_mb")
        );

        let c_ram = dec
            .candidates
            .iter()
            .find(|c| c.worker == "low_ram")
            .unwrap();
        assert!(!c_ram.eligible);
        assert!(
            c_ram
                .reject_reason
                .as_ref()
                .unwrap()
                .contains("exceeds capacity")
        );
    }

    #[test]
    fn a_job_unfit_for_a_worker_goes_there_only_when_forced() {
        let kind_cfg = KindConfig::default();
        let params = default_params(PlacementPolicy::Fastest, &kind_cfg);
        let workers = vec![make_worker("local"), make_worker("fast")];
        let mut history = HistorySnapshot::default();
        history.unfit.insert("fast".to_string(), 127);

        let mut req = make_req(&["lint"]);
        let dec = evaluate_placement(&params, &req, &workers, &history);
        assert_eq!(dec.ranked_workers, vec!["local".to_string()]);
        let fast = dec.candidates.iter().find(|c| c.worker == "fast").unwrap();
        assert_eq!(
            fast.reject_reason.as_deref(),
            Some("this job exited 127 there and then passed on local")
        );

        req.where_override = Some("fast".to_string());
        let dec = evaluate_placement(&params, &req, &workers, &history);
        assert_eq!(dec.ranked_workers, vec!["fast".to_string()]);
    }

    #[test]
    fn the_clients_own_reason_replaces_the_forced_one() {
        let kind_cfg = KindConfig::default();
        let params = default_params(PlacementPolicy::Fastest, &kind_cfg);
        let mut req = make_req(&["build"]);
        req.where_override = Some("local".to_string());
        req.local_reason = Some("pnpm needs node_modules".to_string());
        let dec = evaluate_placement(&params, &req, &[], &HistorySnapshot::default());
        assert!(dec.forced_local);
        assert_eq!(dec.reason, "pnpm needs node_modules");
    }

    #[test]
    fn local_only_and_relevo_where_overrides() {
        let kind_cfg = default_gradle_kind();
        let workers = vec![make_worker("local"), make_worker("remote")];

        // local_only pattern `:app:installDebug` matches `install*`.
        let req_install = make_req(&[":app:installDebug"]);
        let dec = evaluate_placement(
            &default_params(PlacementPolicy::Fastest, &kind_cfg),
            &req_install,
            &workers,
            &HistorySnapshot::default(),
        );
        assert!(dec.forced_local);
        assert!(dec.reason.contains("local_only"));

        // -Prelevo.where=remote forces remote.
        let mut req_where = make_req(&[":app:test"]);
        req_where.args.push("-Prelevo.where=remote".to_string());
        let dec_w = evaluate_placement(
            &default_params(PlacementPolicy::Fastest, &kind_cfg),
            &req_where,
            &workers,
            &HistorySnapshot::default(),
        );
        assert!(!dec_w.forced_local);
        assert_eq!(dec_w.ranked_workers, vec!["remote"]);

        // RELEVO_WHERE=local forces local.
        let mut req_local = make_req(&[":app:test"]);
        req_local.where_override = Some("local".to_string());
        let dec_l = evaluate_placement(
            &default_params(PlacementPolicy::Fastest, &kind_cfg),
            &req_local,
            &workers,
            &HistorySnapshot::default(),
        );
        assert!(dec_l.forced_local);

        // No other healthy worker forces local.
        let mut offline = make_worker("remote");
        offline.healthy = false;
        let dec_none = evaluate_placement(
            &default_params(PlacementPolicy::Fastest, &kind_cfg),
            &make_req(&[":app:test"]),
            &[make_worker("local"), offline],
            &HistorySnapshot::default(),
        );
        assert!(dec_none.forced_local);
        assert!(dec_none.reason.contains("no other healthy worker"));
    }
}
