use std::collections::HashMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use tokio::process::Command;
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

use crate::agent::{RelevoCliError, append_log_bytes};
use crate::config::ClientConfig;
use crate::interrupt::{Interrupted, or_signal};
use crate::isolate::Isolation;
use crate::local_oom::OomWatch;
use crate::memory::sample_process_tree_anon_mb;
use crate::protocol::{
    AdmissionOutcome, BatchPlacementRequest, BatchPlacementResponse, BatchShardSpec,
    FetchDownloadRequest, FetchManifestRequest, FetchManifestResponse, JobKey, JobStartRequest,
    JobStreamEvent, ManifestEntry, ManifestRequest, ManifestResponse, PlacementRequest,
    PlacementResponse, StatusResponse, TicketAdmitRequest, TicketAdmitResponse,
    TicketFinishRequest,
};
use crate::runs::{
    RunMeta, RunResultOutput, ensure_run_dir, exit_code, extract_errors_and_failures,
    format_summary_text, generate_run_id, load_run_meta, now_epoch, read_log_text, save_run_meta,
};
use crate::security::{current_uid, verify_dir_ownership};
use crate::shard::{ShardBy, TestShardPlan, plan_test_shards, summarize_junit_xml};
use crate::solo::{self, Solo};
use crate::stays::stays_here;
use crate::sync::{
    ChannelReader, ChannelWriter, FetchFilter, LinkPolicy, UnpackReport, build_fetch_manifest_with,
    build_manifest_with, pack_zstd_tar_writer_with, unpack_zstd_tar_reader_filtered,
};
use crate::tls;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlaceOutput {
    pub worker: String,
    pub ticket: Option<String>,
    pub local: bool,
    pub reason: String,
    pub prepared: bool,
    pub upload_seconds: Option<f64>,
    /// How a prepared local job's memory turn went (`admitted`, `rejected`, `timed_out`...).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admission: Option<String>,
}

#[derive(Debug, Clone)]
pub struct RunOptions {
    pub kind: String,
    pub dir: PathBuf,
    pub extra_fetch: Vec<String>,
    pub ticket: Option<String>,
    pub skip_upload: bool,
    pub quiet_banner: bool,
    pub summary: bool,
    pub json_output: bool,
    pub detached_id: Option<String>,
    pub where_override: Option<String>,
    pub command: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct TestOptions {
    pub kind: String,
    pub dir: PathBuf,
    pub shards: usize,
    pub by: ShardBy,
    pub extra_fetch: Vec<String>,
    pub json_output: bool,
    pub command: Vec<String>,
}

/// How a remote job ended, from its `exit` stream event.
#[derive(Debug, Clone, Copy)]
struct JobExit {
    code: i32,
    seconds: f64,
    peak_mb: u64,
    oom_killed: bool,
    cap_killed: bool,
    memory_cap_mb: Option<u64>,
    /// The worker ended it because its machine was running out of memory.
    evicted: bool,
    /// The worker stopped answering after the job started, so how it ended is not known.
    lost: bool,
}

impl JobExit {
    /// A job cancelled or interrupted.
    fn interrupted(code: i32) -> Self {
        Self {
            code,
            seconds: 0.0,
            peak_mb: 0,
            oom_killed: false,
            cap_killed: false,
            memory_cap_mb: None,
            evicted: false,
            lost: false,
        }
    }

    fn lost() -> Self {
        Self {
            lost: true,
            ..Self::interrupted(1)
        }
    }

    fn finish_request(&self, upload_seconds: Option<f64>) -> TicketFinishRequest {
        TicketFinishRequest {
            exit: self.code,
            seconds: self.seconds,
            peak_mb: self.peak_mb,
            upload_seconds,
            oom_killed: self.oom_killed || self.evicted,
            cap_killed: self.cap_killed,
            outgrew_unit: false,
        }
    }

    /// The line printed when the kernel OOM-killed the job on its worker, or the worker
    /// ended it for memory. Whether a job cut short runs again here is said after its
    /// outputs are fetched (see [`JobExit::cut_short`]).
    fn oom_note(&self) -> Option<String> {
        let cap = self
            .memory_cap_mb
            .map(|mb| format!(" of {mb} MB"))
            .unwrap_or_default();
        if self.evicted {
            Some(
                "[relevo] the worker ended the job: its machine was running out of memory"
                    .to_string(),
            )
        } else if self.cap_killed {
            Some(format!(
                "[relevo] the worker killed the job at its memory cap{cap}; relevo will reserve more memory for it next time"
            ))
        } else if self.oom_killed {
            Some(
                "[relevo] the job was OOM-killed on the worker by a memory limit above its own cap or by the machine running out of memory"
                    .to_string(),
            )
        } else {
            None
        }
    }

    /// What kept the worker from running the job to its end, when that is no fault of the
    /// command: the worker could not give it the memory it needs, or went away with it. Such
    /// a job may run again on this machine; [`no_rerun_reason`] and [`rerun_with_held_turn`]
    /// decide whether it does.
    fn cut_short(&self) -> Option<&'static str> {
        if self.code == 0 {
            None
        } else if self.cap_killed {
            Some("killed at its memory cap")
        } else if self.evicted {
            Some("ended to free memory")
        } else if self.lost {
            Some("lost")
        } else {
            None
        }
    }
}

/// How a job that ran on this machine ended.
#[derive(Debug, Clone, Copy)]
struct LocalExit {
    code: i32,
    seconds: f64,
    peak_mb: u64,
    /// The kernel OOM-killed it, whatever limit ran out (see [`crate::local_oom`]).
    oom_killed: bool,
    /// The limit that ran out was that of the unit the job ran in.
    outgrew_unit: bool,
    /// Whether it ran at all.
    started: bool,
}

impl LocalExit {
    /// A job that never started: a signal came first, or it got no memory turn.
    fn not_started(code: i32) -> Self {
        Self {
            started: false,
            code,
            seconds: 0.0,
            peak_mb: 0,
            oom_killed: false,
            outgrew_unit: false,
        }
    }

    /// The unit that capped the job is the hook's, not relevo's, so a kill in it is never
    /// reported as one at relevo's own cap, but as a job that outgrew its unit.
    fn finish_request(&self) -> TicketFinishRequest {
        TicketFinishRequest {
            exit: self.code,
            seconds: self.seconds,
            peak_mb: self.peak_mb,
            upload_seconds: Some(0.0),
            oom_killed: self.oom_killed,
            cap_killed: false,
            outgrew_unit: self.outgrew_unit,
        }
    }
}

/// Whether a local job may start.
enum Leave {
    /// It holds its memory turn, or none is needed.
    Granted,
    /// Nobody can say whether there is room, and no other job runs without a turn. Kept
    /// while the job runs.
    Alone(#[allow(dead_code)] Solo),
    /// It runs inside a job of relevo on this machine, within that job's memory.
    Inside,
    /// It may not, and relevo ends with this code.
    Refused(i32),
}

/// Whether a local job whose memory turn went as `admission` says may run (`None` when no
/// turn could be asked for). Without `require_local_turn`, always. `say` prints to the
/// user and the log.
async fn leave_to_run(cfg: &ClientConfig, admission: Option<&str>, say: impl Fn(&str)) -> Leave {
    let is = |o: AdmissionOutcome| admission == Some(o.as_str());
    if !cfg.require_local_turn || is(AdmissionOutcome::Admitted) || is(AdmissionOutcome::NoHook) {
        return Leave::Granted;
    }
    // Waiting for the job around it, which waits for this one, would never end.
    if std::env::var_os("RELEVO_ACTIVE").is_some() {
        return Leave::Inside;
    }
    if is(AdmissionOutcome::Rejected) || is(AdmissionOutcome::TimedOut) {
        say("no room for this job on this machine now, so it did not run; try it again later");
        return Leave::Refused(exit_code::NO_TURN);
    }
    let started = Instant::now();
    let limit = Duration::from_secs(cfg.admission_wait_secs);
    let mut next_line = Duration::ZERO;
    loop {
        match solo::try_take() {
            Ok(Some(lock)) => {
                say("nobody can say how much memory is free here, so this job runs alone");
                return Leave::Alone(lock);
            }
            Ok(None) => {}
            Err(err) => {
                say(&format!(
                    "this job has no memory turn and cannot make sure it runs alone ({err:#}), so it did not run"
                ));
                return Leave::Refused(exit_code::NO_TURN);
            }
        }
        let waited = started.elapsed();
        if waited >= limit {
            say(&format!(
                "other jobs without a memory turn were running for {:.0}s, so this one did not run; try it again later",
                waited.as_secs_f64()
            ));
            return Leave::Refused(exit_code::NO_TURN);
        }
        if waited >= next_line {
            say(&format!(
                "waiting for another job without a memory turn to end ({:.0}s so far)",
                waited.as_secs_f64()
            ));
            next_line = waited + Duration::from_secs(lifeline_secs());
        }
        let pause = Duration::from_secs(1).min(limit - waited);
        if let Err(Interrupted(code)) = or_signal(tokio::time::sleep(pause)).await {
            return Leave::Refused(code);
        }
    }
}

/// Run a local job if [`leave_to_run`] lets it. `isolation` is the one it gets with a
/// turn of its own; inside another job it stays in that job's unit instead.
async fn run_if_allowed<F>(
    cfg: &ClientConfig,
    admission: Option<&str>,
    isolation: Option<Isolation>,
    say: impl Fn(&str),
    run: impl FnOnce(Option<Isolation>) -> F,
) -> Result<LocalExit>
where
    F: std::future::Future<Output = Result<LocalExit>>,
{
    match leave_to_run(cfg, admission, say).await {
        Leave::Refused(code) => Ok(LocalExit::not_started(code)),
        Leave::Inside => run(None).await,
        Leave::Granted => run(isolation).await,
        Leave::Alone(_lock) => run(isolation).await,
    }
}

/// Print a `[relevo]` line, unless `quiet`, and add it to the run's log.
fn say_line(line: &str, log_path: Option<&Path>, quiet: bool) {
    if let Some(lp) = log_path {
        append_log_bytes(lp, format!("[relevo] {line}\n").as_bytes());
    }
    if !quiet {
        eprintln!("[relevo] {line}");
    }
}

/// Say that the kernel OOM-killed a job that ran on this machine.
fn note_local_oom(log_path: Option<&Path>, quiet: bool) {
    let note = "[relevo] the job was OOM-killed on this machine by its unit's memory limit, a limit above it or the machine running out of memory";
    if let Some(lp) = log_path {
        append_log_bytes(lp, format!("{note}\n").as_bytes());
    }
    if !quiet {
        eprintln!("{note}");
    }
}

/// Why a job cut short on a worker does not run again here, or `None` when it may. The
/// command already ran, at least partly, so only a kind that sets `rerun_after_cap_kill`
/// (one whose commands are safe to run twice, like a Gradle build) runs again, and never
/// when the user forced the job onto that worker.
fn no_rerun_reason(cfg: &ClientConfig, req: &PlacementRequest) -> Option<String> {
    if !cfg.kind_config(&req.kind).rerun_after_cap_kill {
        return Some(format!(
            "the {} kind does not set rerun_after_cap_kill, and the command may already have done part of its work",
            req.kind
        ));
    }
    let forced = req
        .where_override
        .clone()
        .or_else(|| crate::placement::extract_gradle_where(&req.args))
        .filter(|w| w != "local" && *w != req.client_worker);
    forced.map(|worker| format!("the run was forced onto {worker}"))
}

/// Say that a run cut short, which may run again here, is not fetched.
fn note_outputs_left(worker: &str, prefix: &str, log_path: Option<&Path>, quiet: bool) {
    let note = format!(
        "{prefix}[relevo] not fetching the outputs of the run on {worker}: they are cut short, and it may run again here\n"
    );
    if let Some(lp) = log_path {
        append_log_bytes(lp, note.as_bytes());
    }
    if !quiet {
        eprint!("{note}");
    }
}

/// Say why a job cut short on a worker does not run again here.
fn report_no_rerun(why: &str, prefix: &str, log_path: Option<&Path>, quiet: bool) -> String {
    let note = format!("not running it again locally: {why}");
    if let Some(lp) = log_path {
        append_log_bytes(lp, format!("[relevo] {note}\n").as_bytes());
    }
    if !quiet {
        eprintln!("{prefix}[relevo] {note}");
    }
    note
}

fn build_http_client(cfg: &ClientConfig) -> Result<reqwest::Client> {
    tls::build_http_client(cfg.connect_timeout_secs, None, cfg.tls_ca_cert.as_deref())
}

/// Detect repository identifier from git remote origin URL (with credentials stripped),
/// falling back to directory basename.
pub fn detect_repo_name(dir: &Path) -> String {
    if let Ok(output) = std::process::Command::new("git")
        .args([
            "-C",
            &dir.to_string_lossy(),
            "config",
            "--get",
            "remote.origin.url",
        ])
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        && output.status.success()
    {
        let raw = String::from_utf8_lossy(&output.stdout).trim().to_string();
        if !raw.is_empty() {
            return strip_url_credentials(&raw);
        }
    }
    dir.file_name()
        .map(|s| s.to_string_lossy().into_owned())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "workspace".to_string())
}

fn strip_url_credentials(url: &str) -> String {
    if let Some(scheme_end) = url.find("://") {
        let after_scheme = &url[scheme_end + 3..];
        if let Some(at_pos) = after_scheme.find('@') {
            let slash_pos = after_scheme.find('/').unwrap_or(after_scheme.len());
            if at_pos < slash_pos {
                return format!("{}{}", &url[..scheme_end + 3], &after_scheme[at_pos + 1..]);
            }
        }
    }
    url.to_string()
}

/// Extract canonical task names from command arguments for EWMA key grouping.
pub fn extract_tasks(kind: &str, args: &[String]) -> Vec<String> {
    if kind == "gradle" {
        let mut tasks = Vec::new();
        let mut iter = args.iter().peekable();
        // Skip leading wrapper binary if present.
        if let Some(first) = iter.peek()
            && (first.ends_with("gradlew") || *first == "gradle")
        {
            iter.next();
        }
        let mut skip_next = false;
        for arg in iter {
            if skip_next {
                skip_next = false;
                continue;
            }
            if matches!(
                arg.as_str(),
                "-x" | "--exclude-task"
                    | "-p"
                    | "--project-dir"
                    | "-b"
                    | "--build-file"
                    | "-c"
                    | "--settings-file"
                    | "-I"
                    | "--init-script"
                    | "-g"
                    | "--gradle-user-home"
                    | "--console"
                    | "--warning-mode"
            ) {
                skip_next = true;
                continue;
            }
            if arg.starts_with('-') {
                continue;
            }
            tasks.push(arg.clone());
        }
        if tasks.is_empty() {
            tasks.push("default".to_string());
        }
        tasks
    } else {
        args.iter().take(6).cloned().collect()
    }
}

fn resolve_abs_dir(dir: &Path) -> Result<PathBuf> {
    let abs = if dir.is_absolute() {
        dir.to_path_buf()
    } else {
        std::env::current_dir()?.join(dir)
    };
    Ok(abs)
}

/// Request a placement from the coordinator. When `prepare` is true and the placement is
/// remote, verifies the worker responds and completes the Up sync before returning,
/// falling back to local if anything fails.
pub async fn place(
    cfg: &ClientConfig,
    kind: &str,
    dir: &Path,
    args: &[String],
    prepare: bool,
) -> Result<PlaceOutput> {
    // The caller runs the build, not relevo, and decides what it does without a turn.
    let cfg = &ClientConfig {
        require_local_turn: false,
        ..cfg.clone()
    };
    let abs_dir = resolve_abs_dir(dir)?;
    #[cfg(unix)]
    verify_dir_ownership(&abs_dir, current_uid())
        .with_context(|| format!("directory ownership check failed for {}", abs_dir.display()))?;

    let http = build_http_client(cfg)?;

    // A build started from inside a build that holds a memory turn here (a task that runs
    // gradlew) is part of it: it runs locally under that turn instead of asking for its
    // own, which would wait for the outer build while the outer build waits for it. Only a
    // prepared placement takes a turn, so only it looks. A record whose ticket the
    // coordinator no longer has (its build could not say it ended) is dropped and the next
    // one up is looked for, but only when this key placed it: any other key gets `404` for
    // a live ticket too, so its record stays (until its process ends, its build finishes or
    // it ages out) and its turn is used.
    let key = crate::turns::key_fingerprint(&cfg.coordinator_url, &cfg.token);
    for _ in 0..if prepare { 8 } else { 0 } {
        let Some(turn) = crate::turns::held_by_ancestor() else {
            break;
        };
        if turn.key == key
            && ticket_is_active(&http, cfg, &turn.ticket, request_timeout(cfg)).await == Some(false)
        {
            crate::turns::forget(&turn.ticket);
        } else {
            return Ok(PlaceOutput {
                worker: turn.worker.clone(),
                ticket: None,
                local: true,
                reason: format!(
                    "inside a build that holds a memory turn on {}; using its turn",
                    turn.worker
                ),
                prepared: false,
                upload_seconds: None,
                admission: Some(INHERITED_TURN.to_string()),
            });
        }
    }

    let kind_cfg = cfg.kind_config(kind);
    let repo = detect_repo_name(&abs_dir);
    let tasks = extract_tasks(kind, args);

    // Build manifest up front if we might prepare upload, or to estimate directory size.
    let abs_for_scan = abs_dir.clone();
    let excludes_for_scan = kind_cfg.excludes.clone();
    let links_for_scan = link_policy(cfg);
    let (manifest, dir_size_bytes) = match tokio::task::spawn_blocking(move || {
        build_manifest_with(
            &abs_for_scan,
            &excludes_for_scan,
            true,
            links_for_scan.as_ref(),
        )
    })
    .await
    {
        Ok(Ok(res)) => res,
        Ok(Err(err)) => {
            return Ok(PlaceOutput {
                worker: cfg.client_worker.clone(),
                ticket: None,
                local: true,
                reason: format!("workspace scan failed ({err}); running locally"),
                prepared: false,
                upload_seconds: None,
                admission: None,
            });
        }
        Err(_) => {
            return Ok(PlaceOutput {
                worker: cfg.client_worker.clone(),
                ticket: None,
                local: true,
                reason: "workspace scan failed; running locally".to_string(),
                prepared: false,
                upload_seconds: None,
                admission: None,
            });
        }
    };

    let where_override = std::env::var("RELEVO_WHERE")
        .ok()
        .filter(|s| !s.trim().is_empty());

    let req = PlacementRequest {
        kind: kind.to_string(),
        key: JobKey { repo, tasks },
        dir: abs_dir.to_string_lossy().into_owned(),
        client_worker: cfg.client_worker.clone(),
        args: args.to_vec(),
        dir_size_bytes: Some(dir_size_bytes),
        where_override,
        local_reason: None,
    };

    let placement = match request_placement(&http, cfg, &req).await {
        Ok(p) => p,
        Err(err) => {
            return Ok(PlaceOutput {
                worker: cfg.client_worker.clone(),
                ticket: None,
                local: true,
                reason: format!("coordinator unavailable ({err}); running locally"),
                prepared: false,
                upload_seconds: None,
                admission: None,
            });
        }
    };
    if prepare {
        tokio::spawn(forget_gone_turns_of_other_namespaces(
            http.clone(),
            cfg.clone(),
            key,
        ));
    }

    if placement.local && prepare {
        // A prepared local job (the Gradle init script) takes its memory turn before
        // Gradle goes on, renewing the ticket while it waits.
        let renewer = spawn_ticket_renewer(
            http.clone(),
            cfg.coordinator_url.clone(),
            cfg.token.clone(),
            placement.ticket.clone(),
            cfg.renew_interval_secs,
        );
        let admission =
            take_local_turn(&http, cfg, &placement.ticket, &placement.worker, true).await;
        renewer.abort();
        let admission = admission?;
        record_held_turn(
            cfg,
            &placement.ticket,
            &placement.worker,
            admission.as_deref(),
        );
        return Ok(PlaceOutput {
            worker: placement.worker,
            ticket: Some(placement.ticket),
            local: true,
            reason: placement.reason,
            prepared: false,
            upload_seconds: None,
            admission,
        });
    }
    if placement.local || !prepare {
        return Ok(PlaceOutput {
            worker: placement.worker,
            ticket: Some(placement.ticket),
            local: placement.local,
            reason: placement.reason,
            prepared: false,
            upload_seconds: None,
            admission: None,
        });
    }

    // Remote placement with `--prepare`: verify worker responds and complete upload BEFORE
    // Gradle touches startParameter.
    let Some(worker_url) = placement.worker_url.as_deref() else {
        let reason = "remote worker missing URL; falling back to local".to_string();
        fail_ticket_best_effort(&http, cfg, &placement.ticket, &reason).await;
        return place_local_fallback(&http, cfg, &req, reason).await;
    };
    let Some(job_token) = placement.job_token.as_deref() else {
        let reason = "remote placement missing job token; falling back to local".to_string();
        fail_ticket_best_effort(&http, cfg, &placement.ticket, &reason).await;
        return place_local_fallback(&http, cfg, &req, reason).await;
    };

    // 1. Confirm worker is reachable via /health.
    let health_ok = http
        .get(format!("{}/health", worker_url.trim_end_matches('/')))
        .timeout(Duration::from_secs(cfg.connect_timeout_secs.max(2)))
        .send()
        .await
        .map(|r| r.status().is_success())
        .unwrap_or(false);
    if !health_ok {
        let reason = format!(
            "worker '{}' unreachable; falling back to local",
            placement.worker
        );
        fail_ticket_best_effort(&http, cfg, &placement.ticket, &reason).await;
        return place_local_fallback(&http, cfg, &req, reason).await;
    }

    // 2. Upload workspace files while renewing the ticket so large/slow uploads (>60s)
    //    never expire their reservation.
    let renewer = spawn_ticket_renewer(
        http.clone(),
        cfg.coordinator_url.clone(),
        cfg.token.clone(),
        placement.ticket.clone(),
        cfg.renew_interval_secs,
    );
    let upload_res = or_signal(sync_up(
        &http,
        cfg,
        worker_url,
        job_token,
        &placement.workspace_hash,
        &abs_dir,
        &manifest,
        &kind_cfg.excludes,
        Some(&placement.worker),
    ))
    .await;
    renewer.abort();
    let upload_res = match upload_res {
        Ok(res) => res,
        Err(interrupted) => {
            cancel_ticket_best_effort(&http, cfg, &placement.ticket).await;
            return Err(interrupted.into());
        }
    };

    match upload_res {
        Ok(upload_secs) => Ok(PlaceOutput {
            worker: placement.worker,
            ticket: Some(placement.ticket),
            local: false,
            reason: placement.reason,
            prepared: true,
            upload_seconds: Some(upload_secs),
            admission: None,
        }),
        Err(err) => {
            let reason = format!(
                "upload to '{}' failed ({err}); falling back to local",
                placement.worker
            );
            fail_ticket_best_effort(&http, cfg, &placement.ticket, &reason).await;
            place_local_fallback(&http, cfg, &req, reason).await
        }
    }
}

/// A local placement taken for a job whose remote path failed, with its memory turn.
struct LocalTurn {
    placement: PlacementResponse,
    admission: Option<String>,
    /// Renews the ticket until aborted.
    renewer: JoinHandle<()>,
}

/// Get a local placement for a job whose remote path failed and take its memory turn on
/// the client's own worker, so the fallback waits for room like any local job. The
/// placement records `reason`. `None` when the coordinator cannot give one; the job then
/// runs without a turn.
async fn take_fallback_turn(
    http: &reqwest::Client,
    cfg: &ClientConfig,
    req: &PlacementRequest,
    reason: &str,
    announce: bool,
) -> Result<Option<LocalTurn>, Interrupted> {
    if let Some(code) = crate::interrupt::received() {
        return Err(Interrupted(code));
    }
    let mut local_req = req.clone();
    local_req.where_override = Some("local".to_string());
    local_req.local_reason = Some(reason.to_string());
    let placement = match request_placement(http, cfg, &local_req).await {
        Ok(p) if p.local => p,
        Ok(p) => {
            cancel_ticket_best_effort(http, cfg, &p.ticket).await;
            return Ok(None);
        }
        Err(err) => {
            warn!(error = %err, "no local placement for the fallback");
            if announce {
                eprintln!(
                    "[relevo] coordinator unavailable for a local turn ({err}){}",
                    if cfg.require_local_turn {
                        ""
                    } else {
                        "; running locally without one"
                    }
                );
            }
            return Ok(None);
        }
    };
    let renewer = spawn_ticket_renewer(
        http.clone(),
        cfg.coordinator_url.clone(),
        cfg.token.clone(),
        placement.ticket.clone(),
        cfg.renew_interval_secs,
    );
    let admission =
        take_local_turn(http, cfg, &placement.ticket, &placement.worker, announce).await;
    if admission.is_err() {
        renewer.abort();
    }
    Ok(Some(LocalTurn {
        placement,
        admission: admission?,
        renewer,
    }))
}

/// Run a job on this machine after its remote path failed: take its memory turn first
/// (see [`take_fallback_turn`]), then await `run`, which runs the job, isolated as it
/// says, and measures it, and finish the local ticket with the measurements. Returns how
/// the job ended and the local ticket, if one was placed.
async fn run_with_fallback_turn<F>(
    http: &reqwest::Client,
    cfg: &ClientConfig,
    req: &PlacementRequest,
    reason: &str,
    announce: bool,
    say: impl Fn(&str),
    run: impl FnOnce(Option<Isolation>) -> F,
) -> Result<(LocalExit, Option<String>)>
where
    F: std::future::Future<Output = Result<LocalExit>>,
{
    let turn = take_fallback_turn(http, cfg, req, reason, announce).await?;
    let expected_peak_mb = turn.as_ref().map(|t| t.placement.expected_peak_mb);
    let isolation = local_isolation(cfg, &req.kind, &req.args, expected_peak_mb);
    let Some(turn) = turn else {
        return run_if_allowed(cfg, None, isolation, say, run)
            .await
            .map(|exit| (exit, None));
    };
    let admission = turn.admission.clone();
    let job = run_if_allowed(cfg, admission.as_deref(), isolation, say, run);
    run_with_turn(http, cfg, turn, job).await
}

/// Run a job `cut_short` on a worker again on this machine, once, with a memory turn
/// held on the client's own worker (outcome `admitted`). Without one it does not run, and
/// the answer says why.
async fn rerun_with_held_turn<F>(
    http: &reqwest::Client,
    cfg: &ClientConfig,
    req: &PlacementRequest,
    cut_short: &str,
    worker: &str,
    announce: bool,
    run: impl FnOnce(Option<Isolation>) -> F,
) -> Result<std::result::Result<(LocalExit, Option<String>), String>>
where
    F: std::future::Future<Output = Result<LocalExit>>,
{
    let reason = format!("{cut_short} on {worker}; running again locally");
    let Some(turn) = take_fallback_turn(http, cfg, req, &reason, announce).await? else {
        return Ok(Err(
            "the coordinator gave no local placement to hold a memory turn with".to_string(),
        ));
    };
    if turn.admission.as_deref() != Some(AdmissionOutcome::Admitted.as_str()) {
        turn.renewer.abort();
        cancel_ticket_best_effort(http, cfg, &turn.placement.ticket).await;
        let outcome = turn
            .admission
            .unwrap_or_else(|| "no local admission".to_string());
        return Ok(Err(format!(
            "no memory turn is held on {} ({outcome})",
            turn.placement.worker
        )));
    }
    if announce {
        eprintln!(
            "[relevo] running it again locally, once, with its memory turn on {}",
            turn.placement.worker
        );
    }
    let expected_peak_mb = Some(turn.placement.expected_peak_mb);
    let isolation = local_isolation(cfg, &req.kind, &req.args, expected_peak_mb);
    run_with_turn(http, cfg, turn, run(isolation)).await.map(Ok)
}

/// Await `run` under `turn` and finish the local ticket with its measurements.
async fn run_with_turn(
    http: &reqwest::Client,
    cfg: &ClientConfig,
    turn: LocalTurn,
    run: impl std::future::Future<Output = Result<LocalExit>>,
) -> Result<(LocalExit, Option<String>)> {
    let measured = run.await;
    turn.renewer.abort();
    let ticket = turn.placement.ticket;
    match measured {
        Ok(exit) => {
            settle_local_ticket(http, cfg, &ticket, &exit).await;
            Ok((exit, Some(ticket)))
        }
        Err(err) => {
            cancel_ticket_best_effort(http, cfg, &ticket).await;
            Err(err)
        }
    }
}

/// Finish a local job's ticket with its measurements, or cancel it if the job never ran.
async fn settle_local_ticket(
    http: &reqwest::Client,
    cfg: &ClientConfig,
    ticket: &str,
    exit: &LocalExit,
) {
    if exit.started {
        let _ = finish_ticket(http, cfg, ticket, exit.finish_request()).await;
    } else {
        cancel_ticket_best_effort(http, cfg, ticket).await;
    }
}

/// [`run_with_fallback_turn`] for `relevo run`, whose output may be captured to a log.
#[allow(clippy::too_many_arguments)]
async fn run_local_fallback(
    http: &reqwest::Client,
    cfg: &ClientConfig,
    req: &PlacementRequest,
    reason: &str,
    dir: &Path,
    command: &[String],
    log_path: Option<&Path>,
    suppress_raw_stdio: bool,
    announce: bool,
) -> Result<(LocalExit, Option<String>)> {
    let run = |isolation| {
        run_local_measured_capture(dir, command, log_path, suppress_raw_stdio, isolation)
    };
    let say = |line: &str| say_line(line, log_path, suppress_raw_stdio);
    run_with_fallback_turn(http, cfg, req, reason, announce, say, run).await
}

/// What `relevo place` answers when a job falls back to running locally with `reason`:
/// a local ticket with its memory turn taken when the coordinator gives one.
async fn place_local_fallback(
    http: &reqwest::Client,
    cfg: &ClientConfig,
    req: &PlacementRequest,
    reason: String,
) -> Result<PlaceOutput> {
    let turn = take_fallback_turn(http, cfg, req, &reason, true).await?;
    let (worker, ticket, admission) = match turn {
        Some(t) => {
            t.renewer.abort();
            record_held_turn(
                cfg,
                &t.placement.ticket,
                &t.placement.worker,
                t.admission.as_deref(),
            );
            (t.placement.worker, Some(t.placement.ticket), t.admission)
        }
        None => (cfg.client_worker.clone(), None, None),
    };
    Ok(PlaceOutput {
        worker,
        ticket,
        local: true,
        reason,
        prepared: false,
        upload_seconds: None,
        admission,
    })
}

/// The `admission` `relevo place` answers for a build inside another build that holds a
/// memory turn here, whose turn it uses.
pub const INHERITED_TURN: &str = "inherited";

/// Record a turn `relevo place` took for the build that called it, when the worker holds
/// it, so builds started from inside that build find it (see [`crate::turns`]).
fn record_held_turn(cfg: &ClientConfig, ticket: &str, worker: &str, admission: Option<&str>) {
    if admission == Some(AdmissionOutcome::Admitted.as_str()) {
        let key = crate::turns::key_fingerprint(&cfg.coordinator_url, &cfg.token);
        crate::turns::record(ticket, worker, &key);
    }
}

/// Drop the records of builds in other pid namespaces (sandboxed builds) that this key
/// placed and whose tickets the coordinator no longer has. Their processes cannot be
/// checked from here, so the coordinator is asked. It is cleanup only (such a build is
/// never an ancestor), so it runs beside a placement that succeeded and never delays its
/// answer: up to four records at once, two seconds each, and what is not done when
/// `relevo place` answers is left for a later one.
async fn forget_gone_turns_of_other_namespaces(
    http: reqwest::Client,
    cfg: ClientConfig,
    key: String,
) {
    let checks = crate::turns::other_namespace_turns(&key)
        .into_iter()
        .take(4)
        .map(|turn| {
            let (http, cfg) = (&http, &cfg);
            async move {
                let active =
                    ticket_is_active(http, cfg, &turn.ticket, Duration::from_secs(2)).await;
                if active == Some(false) {
                    crate::turns::forget(&turn.ticket);
                }
            }
        });
    futures_util::future::join_all(checks).await;
}

fn request_timeout(cfg: &ClientConfig) -> Duration {
    Duration::from_secs(cfg.request_timeout_secs.max(1))
}

/// Whether the coordinator still has `ticket`: `None` when it cannot say.
async fn ticket_is_active(
    http: &reqwest::Client,
    cfg: &ClientConfig,
    ticket: &str,
    timeout: Duration,
) -> Option<bool> {
    let resp = http
        .get(format!(
            "{}/v1/tickets/{}",
            cfg.coordinator_url.trim_end_matches('/'),
            ticket
        ))
        .bearer_auth(&cfg.token)
        .timeout(timeout)
        .send()
        .await
        .ok()?;
    match resp.status() {
        s if s.is_success() => Some(true),
        reqwest::StatusCode::NOT_FOUND | reqwest::StatusCode::GONE => Some(false),
        _ => None,
    }
}

/// Run a command through relevo and return structured `RunResultOutput` (used by CLI
/// `--summary`/`--json`, detached background runners, and the MCP server).
pub async fn run_detailed(cfg: &ClientConfig, opts: RunOptions) -> Result<RunResultOutput> {
    if opts.command.is_empty() {
        anyhow::bail!("no command provided to relevo run");
    }

    let wall_start = Instant::now();
    let capture_log = opts.summary || opts.json_output || opts.detached_id.is_some();
    let suppress_raw_stdio = opts.summary || opts.json_output || opts.detached_id.is_some();
    let run_id = opts.detached_id.clone().unwrap_or_else(generate_run_id);

    let log_path: Option<PathBuf> = if capture_log {
        let (_, lp) = ensure_run_dir(&run_id)?;
        let _ = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&lp);
        Some(lp)
    } else {
        None
    };

    let abs_dir = resolve_abs_dir(&opts.dir)?;
    let update_meta = |worker: Option<String>,
                       worker_url: Option<String>,
                       ticket: Option<String>,
                       job_id: Option<String>,
                       local: bool,
                       reason: Option<String>,
                       state: &str,
                       exit: Option<i32>,
                       oom_killed: bool,
                       dur: Option<f64>| {
        if !capture_log {
            return;
        }
        let existing = load_run_meta(&run_id).ok().flatten();
        let meta = RunMeta {
            id: run_id.clone(),
            kind: opts.kind.clone(),
            dir: abs_dir.to_string_lossy().into_owned(),
            command: opts.command.clone(),
            ticket: ticket.or_else(|| existing.as_ref().and_then(|m| m.ticket.clone())),
            job_id: job_id.or_else(|| existing.as_ref().and_then(|m| m.job_id.clone())),
            worker: worker.or_else(|| existing.as_ref().and_then(|m| m.worker.clone())),
            worker_url: worker_url.or_else(|| existing.as_ref().and_then(|m| m.worker_url.clone())),
            local,
            reason: reason.or_else(|| existing.as_ref().and_then(|m| m.reason.clone())),
            state: state.to_string(),
            runner_pid: existing
                .as_ref()
                .and_then(|m| m.runner_pid)
                .or_else(|| Some(std::process::id())),
            exit_code: exit,
            oom_killed,
            started_at: existing
                .as_ref()
                .map(|m| m.started_at)
                .unwrap_or_else(now_epoch),
            finished_at: if exit.is_some() {
                Some(now_epoch())
            } else {
                None
            },
            duration_secs: dur,
            log_path: log_path
                .as_ref()
                .map(|p| p.to_string_lossy().into_owned())
                .unwrap_or_default(),
        };
        let _ = save_run_meta(&meta);
    };

    let finish_output = |worker: String,
                         local: bool,
                         ticket: Option<String>,
                         reason: String,
                         code: i32,
                         oom_killed: bool|
     -> RunResultOutput {
        let secs = wall_start.elapsed().as_secs_f64();
        // systemd stops what an OOM kill leaves of a unit with SIGTERM: nobody cancelled it.
        let final_state = if (code == 130 || code == 143) && !oom_killed {
            "cancelled"
        } else {
            "finished"
        };
        update_meta(
            Some(worker.clone()),
            None,
            ticket.clone(),
            None,
            local,
            Some(reason.clone()),
            final_state,
            Some(code),
            oom_killed,
            Some(secs),
        );
        let lp_str = log_path
            .as_ref()
            .map(|p| p.to_string_lossy().into_owned())
            .unwrap_or_default();
        let err_sum = log_path
            .as_deref()
            .and_then(|p| read_log_text(p, None).ok())
            .map(|txt| extract_errors_and_failures(&txt))
            .unwrap_or_default();
        let out = RunResultOutput {
            id: run_id.clone(),
            state: final_state.to_string(),
            worker,
            local,
            ticket,
            reason,
            exit_code: code,
            oom_killed,
            duration_secs: secs,
            log_path: lp_str,
            errors: err_sum.errors,
            failed_tests: err_sum.failed_tests,
        };
        if opts.summary && !opts.json_output && opts.detached_id.is_none() {
            print!("{}", format_summary_text(&out));
        }
        out
    };

    let say = |line: &str| say_line(line, log_path.as_deref(), suppress_raw_stdio);

    #[cfg(unix)]
    if let Err(err) = verify_dir_ownership(&abs_dir, current_uid()) {
        let reason = format!("directory ownership check failed ({err}); running locally");
        if !suppress_raw_stdio {
            eprintln!("[relevo] {reason}");
        }
        let isolation = local_isolation(cfg, &opts.kind, &opts.command, None);
        let run = |isolation| {
            run_local_capture(
                &abs_dir,
                &opts.command,
                log_path.as_deref(),
                suppress_raw_stdio,
                isolation,
            )
        };
        let exit = run_if_allowed(cfg, None, isolation, say, run).await?;
        return Ok(finish_output(
            cfg.client_worker.clone(),
            true,
            None,
            reason,
            exit.code,
            exit.oom_killed,
        ));
    }

    let http = build_http_client(cfg)?;
    let kind_cfg = cfg.kind_config(&opts.kind);

    let mut fetch_globs = kind_cfg.fetch.clone();
    fetch_globs.extend(opts.extra_fetch.iter().cloned());

    // The job's placement request. A fallback to local asks for a local placement with
    // it, to take the job's memory turn.
    let mut job_req = PlacementRequest {
        kind: opts.kind.clone(),
        key: JobKey {
            repo: detect_repo_name(&abs_dir),
            tasks: extract_tasks(&opts.kind, &opts.command),
        },
        dir: abs_dir.to_string_lossy().into_owned(),
        client_worker: cfg.client_worker.clone(),
        args: opts.command.clone(),
        dir_size_bytes: None,
        where_override: opts.where_override.clone().or_else(|| {
            std::env::var("RELEVO_WHERE")
                .ok()
                .filter(|s| !s.trim().is_empty())
        }),
        local_reason: None,
    };
    let announce = !(opts.json_output || opts.detached_id.is_some());

    let (placement, prebuilt_manifest) = if let Some(ticket_id) = &opts.ticket {
        match fetch_existing_ticket(&http, cfg, ticket_id).await {
            Ok(p) => (Some(p), None),
            Err(err) => {
                let reason = format!("ticket lookup failed ({err}); running locally");
                if !suppress_raw_stdio {
                    eprintln!("[relevo] {reason}");
                }
                let (exit, ticket) = run_local_fallback(
                    &http,
                    cfg,
                    &job_req,
                    &reason,
                    &abs_dir,
                    &opts.command,
                    log_path.as_deref(),
                    suppress_raw_stdio,
                    announce,
                )
                .await?;
                return Ok(finish_output(
                    cfg.client_worker.clone(),
                    true,
                    ticket,
                    reason,
                    exit.code,
                    exit.oom_killed,
                ));
            }
        }
    } else {
        let abs_for_scan = abs_dir.clone();
        let excludes_for_scan = kind_cfg.excludes.clone();
        let links_for_scan = link_policy(cfg);
        let (manifest, dir_size_bytes) = match tokio::task::spawn_blocking(move || {
            build_manifest_with(
                &abs_for_scan,
                &excludes_for_scan,
                true,
                links_for_scan.as_ref(),
            )
        })
        .await
        {
            Ok(Ok(res)) => res,
            Ok(Err(err)) => {
                let reason = format!("workspace scan failed ({err}); running locally");
                if !suppress_raw_stdio {
                    eprintln!("[relevo] {reason}");
                }
                let (exit, ticket) = run_local_fallback(
                    &http,
                    cfg,
                    &job_req,
                    &reason,
                    &abs_dir,
                    &opts.command,
                    log_path.as_deref(),
                    suppress_raw_stdio,
                    announce,
                )
                .await?;
                return Ok(finish_output(
                    cfg.client_worker.clone(),
                    true,
                    ticket,
                    reason,
                    exit.code,
                    exit.oom_killed,
                ));
            }
            Err(_) => {
                let reason = "workspace scan failed; running locally".to_string();
                if !suppress_raw_stdio {
                    eprintln!("[relevo] {reason}");
                }
                let (exit, ticket) = run_local_fallback(
                    &http,
                    cfg,
                    &job_req,
                    &reason,
                    &abs_dir,
                    &opts.command,
                    log_path.as_deref(),
                    suppress_raw_stdio,
                    announce,
                )
                .await?;
                return Ok(finish_output(
                    cfg.client_worker.clone(),
                    true,
                    ticket,
                    reason,
                    exit.code,
                    exit.oom_killed,
                ));
            }
        };

        job_req.dir_size_bytes = Some(dir_size_bytes);
        if job_req.where_override.is_none()
            && let Some(why) = stays_here(&opts.kind, &opts.command, &abs_dir, &manifest)
        {
            job_req.where_override = Some("local".to_string());
            job_req.local_reason = Some(why);
        }
        match request_placement(&http, cfg, &job_req).await {
            Ok(p) => (Some(p), Some(manifest)),
            Err(err) => {
                let reason = format!("coordinator unavailable ({err}); running locally");
                if !suppress_raw_stdio {
                    eprintln!("[relevo] {reason}");
                }
                let isolation = local_isolation(cfg, &opts.kind, &opts.command, None);
                let run = |isolation| {
                    run_local_capture(
                        &abs_dir,
                        &opts.command,
                        log_path.as_deref(),
                        suppress_raw_stdio,
                        isolation,
                    )
                };
                let exit = run_if_allowed(cfg, None, isolation, say, run).await?;
                return Ok(finish_output(
                    cfg.client_worker.clone(),
                    true,
                    None,
                    reason,
                    exit.code,
                    exit.oom_killed,
                ));
            }
        }
    };

    let placement = placement.unwrap();
    update_meta(
        Some(placement.worker.clone()),
        placement.worker_url.clone(),
        Some(placement.ticket.clone()),
        None,
        placement.local,
        Some(placement.reason.clone()),
        "running",
        None,
        false,
        None,
    );

    if !opts.quiet_banner && !opts.json_output && opts.detached_id.is_none() {
        if placement.local {
            eprintln!(
                "[relevo] running locally on {} ({})",
                placement.worker, placement.reason
            );
        } else if placement.wait_secs > 0.5 {
            eprintln!(
                "[relevo] waiting for {} (~{:.0}s estimated wait; {})",
                placement.worker, placement.wait_secs, placement.reason
            );
        } else {
            eprintln!(
                "[relevo] running on {} ({})",
                placement.worker, placement.reason
            );
        }
    }

    let renewer = spawn_ticket_renewer(
        http.clone(),
        cfg.coordinator_url.clone(),
        cfg.token.clone(),
        placement.ticket.clone(),
        cfg.renew_interval_secs,
    );

    if placement.local {
        let admission = take_local_turn(&http, cfg, &placement.ticket, &placement.worker, announce)
            .await
            .inspect_err(|_| renewer.abort())?;
        let isolation = local_isolation(
            cfg,
            &opts.kind,
            &opts.command,
            Some(placement.expected_peak_mb),
        );
        let run = |isolation| {
            run_local_measured_capture(
                &abs_dir,
                &opts.command,
                log_path.as_deref(),
                suppress_raw_stdio,
                isolation,
            )
        };
        let exit = run_if_allowed(cfg, admission.as_deref(), isolation, say, run).await?;
        renewer.abort();
        settle_local_ticket(&http, cfg, &placement.ticket, &exit).await;
        return Ok(finish_output(
            placement.worker,
            true,
            Some(placement.ticket),
            placement.reason,
            exit.code,
            exit.oom_killed,
        ));
    }

    let Some(worker_url) = placement.worker_url.clone() else {
        renewer.abort();
        let reason = "remote worker missing URL; falling back to local".to_string();
        fail_ticket_best_effort(&http, cfg, &placement.ticket, &reason).await;
        if !suppress_raw_stdio {
            eprintln!("[relevo] {reason}");
        }
        let (exit, ticket) = run_local_fallback(
            &http,
            cfg,
            &job_req,
            &reason,
            &abs_dir,
            &opts.command,
            log_path.as_deref(),
            suppress_raw_stdio,
            announce,
        )
        .await?;
        return Ok(finish_output(
            cfg.client_worker.clone(),
            true,
            ticket,
            reason,
            exit.code,
            exit.oom_killed,
        ));
    };
    let Some(job_token) = placement.job_token.clone() else {
        renewer.abort();
        let reason = "remote placement missing job token; falling back to local".to_string();
        fail_ticket_best_effort(&http, cfg, &placement.ticket, &reason).await;
        if !suppress_raw_stdio {
            eprintln!("[relevo] {reason}");
        }
        let (exit, ticket) = run_local_fallback(
            &http,
            cfg,
            &job_req,
            &reason,
            &abs_dir,
            &opts.command,
            log_path.as_deref(),
            suppress_raw_stdio,
            announce,
        )
        .await?;
        return Ok(finish_output(
            cfg.client_worker.clone(),
            true,
            ticket,
            reason,
            exit.code,
            exit.oom_killed,
        ));
    };

    // Emit periodic lifeline while waiting for sync lock or busy worker slot so agents know it is alive.
    let lifeline_worker = placement.worker.clone();
    let lifeline_reason = placement.reason.clone();
    let lifeline_est = placement.wait_secs;
    let lifeline_silent = opts.json_output || opts.detached_id.is_some();
    let lifeline_task = tokio::spawn(async move {
        if lifeline_silent {
            return;
        }
        let mut interval = tokio::time::interval(Duration::from_secs(lifeline_secs()));
        interval.tick().await;
        let t0 = Instant::now();
        loop {
            interval.tick().await;
            let elapsed = t0.elapsed().as_secs();
            let rem = (lifeline_est - elapsed as f64).max(0.0);
            if rem > 0.0 {
                eprintln!(
                    "[relevo] waiting for slot on {lifeline_worker} (~{rem:.0}s remaining; {lifeline_reason})"
                );
            } else {
                eprintln!(
                    "[relevo] waiting for slot on {lifeline_worker} ({elapsed}s elapsed; {lifeline_reason})"
                );
            }
        }
    });

    let upload_seconds = if opts.skip_upload {
        None
    } else {
        let manifest = match prebuilt_manifest {
            Some(m) => m,
            None => {
                let abs_for_scan = abs_dir.clone();
                let excludes_for_scan = kind_cfg.excludes.clone();
                let links_for_scan = link_policy(cfg);
                tokio::task::spawn_blocking(move || {
                    build_manifest_with(
                        &abs_for_scan,
                        &excludes_for_scan,
                        true,
                        links_for_scan.as_ref(),
                    )
                })
                .await
                .context("manifest scan panicked")??
                .0
            }
        };

        let uploaded = or_signal(sync_up(
            &http,
            cfg,
            &worker_url,
            &job_token,
            &placement.workspace_hash,
            &abs_dir,
            &manifest,
            &kind_cfg.excludes,
            None,
        ))
        .await;
        let uploaded = match uploaded {
            Ok(uploaded) => uploaded,
            Err(interrupted) => {
                lifeline_task.abort();
                renewer.abort();
                cancel_ticket_best_effort(&http, cfg, &placement.ticket).await;
                return Err(interrupted.into());
            }
        };
        match uploaded {
            Ok(secs) => Some(secs),
            Err(err) => {
                lifeline_task.abort();
                renewer.abort();
                let reason = format!(
                    "sync to {} failed before start ({err}); falling back to local",
                    placement.worker
                );
                fail_ticket_best_effort(&http, cfg, &placement.ticket, &reason).await;
                if !suppress_raw_stdio {
                    eprintln!("[relevo] {reason}");
                }
                let (exit, ticket) = run_local_fallback(
                    &http,
                    cfg,
                    &job_req,
                    &reason,
                    &abs_dir,
                    &opts.command,
                    log_path.as_deref(),
                    suppress_raw_stdio,
                    announce,
                )
                .await?;
                return Ok(finish_output(
                    cfg.client_worker.clone(),
                    true,
                    ticket,
                    reason,
                    exit.code,
                    exit.oom_killed,
                ));
            }
        }
    };

    let mut forwarded_env = HashMap::new();
    for var in &cfg.forward_env {
        if let Ok(val) = std::env::var(var) {
            forwarded_env.insert(var.clone(), val);
        }
    }
    if cfg.enable_build_cache {
        forwarded_env.insert("RELEVO_CACHE".to_string(), "1".to_string());
        forwarded_env.insert(
            "RELEVO_CACHE_PUSH".to_string(),
            if cfg.build_cache_push { "1" } else { "0" }.to_string(),
        );
    }

    let start_req = JobStartRequest {
        ticket_id: placement.ticket.clone(),
        workspace_hash: placement.workspace_hash.clone(),
        kind: opts.kind.clone(),
        command: opts.command.clone(),
        env: forwarded_env,
    };

    let start_res = http
        .post(format!("{}/v1/jobs", worker_url.trim_end_matches('/')))
        .bearer_auth(&job_token)
        .json(&start_req)
        .send()
        .await;
    lifeline_task.abort();

    let start_resp = match start_res {
        Ok(r) if r.status().is_success() => r,
        Ok(r) => {
            let status = r.status();
            renewer.abort();
            let reason = format!(
                "worker {} rejected job start (HTTP {}); falling back to local",
                placement.worker, status
            );
            fail_ticket_best_effort(&http, cfg, &placement.ticket, &reason).await;
            if !suppress_raw_stdio {
                eprintln!("[relevo] {reason}");
            }
            let (exit, ticket) = run_local_fallback(
                &http,
                cfg,
                &job_req,
                &reason,
                &abs_dir,
                &opts.command,
                log_path.as_deref(),
                suppress_raw_stdio,
                announce,
            )
            .await?;
            return Ok(finish_output(
                cfg.client_worker.clone(),
                true,
                ticket,
                reason,
                exit.code,
                exit.oom_killed,
            ));
        }
        Err(err) => {
            renewer.abort();
            let reason = format!(
                "worker {} failed before start ({err}); falling back to local",
                placement.worker
            );
            fail_ticket_best_effort(&http, cfg, &placement.ticket, &reason).await;
            if !suppress_raw_stdio {
                eprintln!("[relevo] {reason}");
            }
            let (exit, ticket) = run_local_fallback(
                &http,
                cfg,
                &job_req,
                &reason,
                &abs_dir,
                &opts.command,
                log_path.as_deref(),
                suppress_raw_stdio,
                announce,
            )
            .await?;
            return Ok(finish_output(
                cfg.client_worker.clone(),
                true,
                ticket,
                reason,
                exit.code,
                exit.oom_killed,
            ));
        }
    };

    let mut started_job_id: Option<String> = None;
    let mut last_seq: u64 = 0;
    let mut exit_info: Option<JobExit> = None;

    let stream_outcome = consume_job_stream(
        start_resp,
        &mut started_job_id,
        &mut last_seq,
        &mut exit_info,
        &http,
        &worker_url,
        &job_token,
        Duration::from_secs(cfg.stream_idle_timeout_secs.max(5)),
        log_path.as_deref(),
        suppress_raw_stdio,
    )
    .await;

    if let Err(err) = stream_outcome {
        if started_job_id.is_none() {
            let _ = http
                .delete(format!(
                    "{}/v1/jobs/by-ticket/{}",
                    worker_url.trim_end_matches('/'),
                    placement.ticket
                ))
                .bearer_auth(&job_token)
                .timeout(Duration::from_secs(3))
                .send()
                .await;
            renewer.abort();
            let reason = format!(
                "worker {} disconnected before start ({err}); falling back to local",
                placement.worker
            );
            fail_ticket_best_effort(&http, cfg, &placement.ticket, &reason).await;
            if !suppress_raw_stdio {
                eprintln!("[relevo] {reason}");
            }
            let (exit, ticket) = run_local_fallback(
                &http,
                cfg,
                &job_req,
                &reason,
                &abs_dir,
                &opts.command,
                log_path.as_deref(),
                suppress_raw_stdio,
                announce,
            )
            .await?;
            return Ok(finish_output(
                cfg.client_worker.clone(),
                true,
                ticket,
                reason,
                exit.code,
                exit.oom_killed,
            ));
        }
        if let Some(job_id) = started_job_id.clone() {
            for delay_ms in [500u64, 1000, 2000, 3000, 4000, 5000, 5000, 5000] {
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                let follow_url = format!(
                    "{}/v1/jobs/{}/follow?since={}",
                    worker_url.trim_end_matches('/'),
                    job_id,
                    last_seq
                );
                // Through a tunnel, a machine that hangs still accepts the connection.
                let asked = http.get(&follow_url).bearer_auth(&job_token).send();
                if let Ok(Ok(resp)) = tokio::time::timeout(request_timeout(cfg), asked).await
                    && resp.status().is_success()
                    && consume_job_stream(
                        resp,
                        &mut started_job_id,
                        &mut last_seq,
                        &mut exit_info,
                        &http,
                        &worker_url,
                        &job_token,
                        Duration::from_secs(cfg.stream_idle_timeout_secs.max(5)),
                        log_path.as_deref(),
                        suppress_raw_stdio,
                    )
                    .await
                    .is_ok()
                    && exit_info.is_some()
                {
                    break;
                }
            }
        }
    }

    if let Some(jid) = &started_job_id {
        update_meta(
            Some(placement.worker.clone()),
            Some(worker_url.clone()),
            Some(placement.ticket.clone()),
            Some(jid.clone()),
            false,
            Some(placement.reason.clone()),
            "running",
            None,
            false,
            None,
        );
    }

    let exit = exit_info.unwrap_or(JobExit::lost());
    let mut code = exit.code;
    let mut reason = placement.reason.clone();
    let mut interrupted = false;
    if exit.lost {
        say(&lost_note(&placement.worker));
    }
    // A run that will run again here leaves its outputs on the worker: they were cut
    // short, and fetched they would come first, newer than the workspace.
    let may_rerun = exit.cut_short().is_some() && no_rerun_reason(cfg, &job_req).is_none();
    if may_rerun && !exit.lost {
        note_outputs_left(
            &placement.worker,
            "",
            log_path.as_deref(),
            suppress_raw_stdio,
        );
    }
    if !fetch_globs.is_empty()
        && !may_rerun
        && !exit.lost
        && let Err(err) = sync_down(
            &http,
            cfg,
            &worker_url,
            &job_token,
            &placement.workspace_hash,
            &abs_dir,
            &fetch_globs,
        )
        .await
    {
        let failure = fetch_failure(&placement.worker, exit.code, &err);
        warn!(error = %format!("{err:#}"), command_exit = exit.code, "output fetch failed");
        if let Some(lp) = &log_path {
            append_log_bytes(lp, format!("[relevo] error: {failure}\n").as_bytes());
        }
        if !suppress_raw_stdio {
            eprintln!("[relevo] error: {failure}");
        }
        reason = format!("{reason}; {failure}");
        code = fetch_failed_code(exit.code, &err);
        interrupted = err.downcast_ref::<Interrupted>().is_some();
    }

    renewer.abort();

    finish_remote_ticket(&http, cfg, &placement, &exit, upload_seconds).await;

    if let Some(cut_short) = exit.cut_short().filter(|_| !interrupted) {
        let rerun = match no_rerun_reason(cfg, &job_req) {
            Some(why) => Err(why),
            None => {
                let run = |isolation| {
                    run_local_measured_capture(
                        &abs_dir,
                        &opts.command,
                        log_path.as_deref(),
                        suppress_raw_stdio,
                        isolation,
                    )
                };
                let worker = &placement.worker;
                rerun_with_held_turn(&http, cfg, &job_req, cut_short, worker, announce, run).await?
            }
        };
        match rerun {
            Ok((exit, ticket)) => {
                let reason = format!("{cut_short} on {}; ran again locally", placement.worker);
                return Ok(finish_output(
                    cfg.client_worker.clone(),
                    true,
                    ticket,
                    reason,
                    exit.code,
                    exit.oom_killed,
                ));
            }
            Err(why) => {
                let note = report_no_rerun(&why, "", log_path.as_deref(), suppress_raw_stdio);
                reason = format!("{reason}; {cut_short}; {note}");
            }
        }
    }

    Ok(finish_output(
        placement.worker,
        false,
        Some(placement.ticket),
        reason,
        code,
        exit.oom_killed,
    ))
}

/// What to say when a worker went away with a job it had started.
fn lost_note(worker: &str) -> String {
    format!("{worker} stopped answering after the job started, so how it ended is not known")
}

/// Finish a remote job's ticket with its measurements. A job lost with its worker has
/// none: it counts as a failure of the worker, not of the command.
async fn finish_remote_ticket(
    http: &reqwest::Client,
    cfg: &ClientConfig,
    placement: &PlacementResponse,
    exit: &JobExit,
    upload_seconds: Option<f64>,
) {
    if exit.lost {
        let note = lost_note(&placement.worker);
        fail_ticket_best_effort(http, cfg, &placement.ticket, &note).await;
    } else {
        let request = exit.finish_request(upload_seconds);
        let _ = finish_ticket(http, cfg, &placement.ticket, request).await;
    }
}

/// What to say when fetching a remote command's outputs failed.
fn fetch_failure(worker: &str, command_exit: i32, err: &anyhow::Error) -> String {
    format!(
        "the command exited {command_exit} on {worker}, but fetching its outputs failed ({err:#}); \
         outputs fetched before the failure are whole, the others were left as they were"
    )
}

/// The run's exit code when the fetch failed: 130 or 143 when Ctrl-C or SIGTERM stopped
/// it, else the command's own when it failed, else [`exit_code::FETCH_FAILED`].
fn fetch_failed_code(command_exit: i32, err: &anyhow::Error) -> i32 {
    if let Some(Interrupted(code)) = err.downcast_ref::<Interrupted>() {
        *code
    } else if command_exit != 0 {
        command_exit
    } else {
        exit_code::FETCH_FAILED
    }
}

/// A fetch stopped by Ctrl-C (130) or SIGTERM (143).
/// Run a command through relevo and return its exit code.
pub async fn run(cfg: &ClientConfig, opts: RunOptions) -> Result<i32> {
    let out = run_detailed(cfg, opts).await?;
    Ok(out.exit_code)
}

#[allow(clippy::too_many_arguments)]
async fn consume_job_stream(
    resp: reqwest::Response,
    job_id_out: &mut Option<String>,
    last_seq: &mut u64,
    exit_info: &mut Option<JobExit>,
    http: &reqwest::Client,
    worker_url: &str,
    job_token: &str,
    idle_timeout: Duration,
    log_path: Option<&Path>,
    suppress_raw_stdio: bool,
) -> Result<()> {
    let mut stream = resp.bytes_stream();
    let mut pending = Vec::new();
    let signal = crate::interrupt::signal();
    tokio::pin!(signal);

    loop {
        tokio::select! {
            code = &mut signal => {
                if let Some(jid) = job_id_out.as_deref() {
                    let del_url = format!("{}/v1/jobs/{}", worker_url.trim_end_matches('/'), jid);
                    let _ = http.delete(del_url).bearer_auth(job_token).timeout(Duration::from_secs(5)).send().await;
                }
                *exit_info = Some(JobExit::interrupted(code));
                return Ok(());
            }
            timed = tokio::time::timeout(idle_timeout, stream.next()) => {
                match timed {
                    Err(_) => anyhow::bail!("job stream idle timeout after {}s", idle_timeout.as_secs()),
                    Ok(Some(Ok(chunk))) => {
                        pending.extend_from_slice(&chunk);
                        while let Some(pos) = pending.iter().position(|&b| b == b'\n') {
                            let line_bytes: Vec<u8> = pending.drain(..=pos).collect();
                            let line = String::from_utf8_lossy(&line_bytes);
                            let trimmed = line.trim();
                            if trimmed.is_empty() {
                                continue;
                            }
                            if let Ok(ev) = serde_json::from_str::<JobStreamEvent>(trimmed) {
                                handle_stream_event(
                                    ev,
                                    job_id_out,
                                    last_seq,
                                    exit_info,
                                    log_path,
                                    suppress_raw_stdio,
                                )?;
                            }
                        }
                    }
                    Ok(Some(Err(err))) => return Err(err.into()),
                    Ok(None) => break,
                }
            }
        }
    }

    if !pending.is_empty() {
        let line = String::from_utf8_lossy(&pending);
        let trimmed = line.trim();
        if !trimmed.is_empty()
            && let Ok(ev) = serde_json::from_str::<JobStreamEvent>(trimmed)
        {
            handle_stream_event(
                ev,
                job_id_out,
                last_seq,
                exit_info,
                log_path,
                suppress_raw_stdio,
            )?;
        }
    }

    if exit_info.is_none() {
        anyhow::bail!("job stream ended before exit event");
    }
    Ok(())
}

fn handle_stream_event(
    ev: JobStreamEvent,
    job_id_out: &mut Option<String>,
    last_seq: &mut u64,
    exit_info: &mut Option<JobExit>,
    log_path: Option<&Path>,
    suppress_raw_stdio: bool,
) -> Result<()> {
    match ev {
        JobStreamEvent::Started { job_id } => {
            *job_id_out = Some(job_id);
        }
        JobStreamEvent::Waiting { message, .. } => {
            if !suppress_raw_stdio {
                eprintln!("[relevo] {message}");
            }
        }
        JobStreamEvent::Keepalive => {}
        JobStreamEvent::Stdout { seq, b64 } => {
            if seq > *last_seq {
                *last_seq = seq;
                if let Ok(bytes) = B64.decode(&b64) {
                    if let Some(lp) = log_path {
                        append_log_bytes(lp, &bytes);
                    }
                    if !suppress_raw_stdio {
                        let mut out = std::io::stdout().lock();
                        let _ = out.write_all(&bytes);
                        let _ = out.flush();
                    }
                }
            }
        }
        JobStreamEvent::Stderr { seq, b64 } => {
            if seq > *last_seq {
                *last_seq = seq;
                if let Ok(bytes) = B64.decode(&b64) {
                    if let Some(lp) = log_path {
                        append_log_bytes(lp, &bytes);
                    }
                    if !suppress_raw_stdio {
                        let mut err = std::io::stderr().lock();
                        let _ = err.write_all(&bytes);
                        let _ = err.flush();
                    }
                }
            }
        }
        JobStreamEvent::Exit {
            seq,
            code,
            seconds,
            peak_mb,
            oom_killed,
            cap_killed,
            memory_cap_mb,
            evicted,
        } => {
            *last_seq = seq;
            let exit = JobExit {
                code,
                seconds,
                peak_mb,
                oom_killed,
                cap_killed,
                memory_cap_mb,
                evicted,
                lost: false,
            };
            if let Some(note) = exit.oom_note() {
                if let Some(lp) = log_path {
                    append_log_bytes(lp, format!("{note}\n").as_bytes());
                }
                if !suppress_raw_stdio {
                    eprintln!("{note}");
                }
            }
            *exit_info = Some(exit);
        }
        JobStreamEvent::Error { message } => {
            if let Some(lp) = log_path {
                append_log_bytes(lp, format!("[relevo] remote error: {message}\n").as_bytes());
            }
            if !suppress_raw_stdio {
                eprintln!("[relevo] remote error: {message}");
            }
        }
    }
    Ok(())
}

/// Bring the worker's copy of the workspace up to date: send the manifest, then stream
/// the files the worker lacks as a zstd tar. `announce` names the worker in progress
/// lines printed while the upload runs (for callers whose stderr is read as progress).
#[allow(clippy::too_many_arguments)]
async fn sync_up(
    http: &reqwest::Client,
    cfg: &ClientConfig,
    worker_url: &str,
    job_token: &str,
    workspace_hash: &str,
    dir: &Path,
    manifest: &[ManifestEntry],
    excludes: &[String],
    announce: Option<&str>,
) -> Result<f64> {
    let start = Instant::now();
    let base = worker_url.trim_end_matches('/');

    let diff_resp = http
        .post(format!("{base}/v1/workspaces/{workspace_hash}/manifest"))
        .bearer_auth(job_token)
        .timeout(Duration::from_secs(cfg.request_timeout_secs.max(5)))
        .json(&ManifestRequest {
            files: manifest.to_vec(),
            excludes: excludes.to_vec(),
        })
        .send()
        .await
        .context("manifest request failed")?;
    if !diff_resp.status().is_success() {
        anyhow::bail!("manifest request returned HTTP {}", diff_resp.status());
    }
    let diff: ManifestResponse = diff_resp
        .json()
        .await
        .context("invalid manifest response")?;
    debug!(
        needed = diff.needed.len(),
        deleted = diff.deleted,
        "manifest diff complete"
    );

    if !diff.needed.is_empty() {
        upload_stream(
            http,
            &format!("{base}/v1/workspaces/{workspace_hash}/upload"),
            job_token,
            dir,
            diff.needed,
            link_policy(cfg),
            transfer_idle(cfg),
            announce,
        )
        .await?;
    }

    Ok(start.elapsed().as_secs_f64())
}

/// Chunks in flight between the tar packer or unpacker and the HTTP body. With zstd
/// writing about 128 KiB at a time, this bounds a transfer's buffers to a few MiB.
const TRANSFER_CHANNEL_CHUNKS: usize = 8;

/// How long a transfer may go without moving a byte (`sync_timeout_secs`).
fn transfer_idle(cfg: &ClientConfig) -> Duration {
    Duration::from_secs(cfg.sync_timeout_secs.max(1))
}

/// Bytes a transfer has moved and when it last moved some, for the no-progress watchdog
/// and the progress lines.
#[derive(Clone)]
struct TransferProgress {
    bytes: Arc<std::sync::atomic::AtomicU64>,
    last_moved: Arc<std::sync::Mutex<Instant>>,
}

impl TransferProgress {
    fn new() -> Self {
        Self {
            bytes: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            last_moved: Arc::new(std::sync::Mutex::new(Instant::now())),
        }
    }

    fn moved(&self, n: usize) {
        self.bytes
            .fetch_add(n as u64, std::sync::atomic::Ordering::Relaxed);
        *self.last_moved.lock().unwrap() = Instant::now();
    }

    fn bytes(&self) -> u64 {
        self.bytes.load(std::sync::atomic::Ordering::Relaxed)
    }

    fn idle_for(&self) -> Duration {
        self.last_moved.lock().unwrap().elapsed()
    }
}

/// Resolve once `progress` has not moved for `idle`. With `announce`, print a progress
/// line every `RELEVO_LIFELINE_SECS`.
async fn stall_watchdog(
    progress: &TransferProgress,
    idle: Duration,
    announce: Option<(&str, &str)>,
) {
    let tick = Duration::from_millis(250).min(idle);
    let every = Duration::from_secs(lifeline_secs());
    let mut last_line = Instant::now();
    loop {
        tokio::time::sleep(tick).await;
        if progress.idle_for() >= idle {
            return;
        }
        if let Some((verb, worker)) = announce
            && last_line.elapsed() >= every
        {
            last_line = Instant::now();
            eprintln!(
                "[relevo] {verb} {worker} ({:.1} MB so far)",
                progress.bytes() as f64 / 1_048_576.0
            );
        }
    }
}

/// Stream `paths` under `dir` to `url` as a zstd tar, packed while it is sent, so memory
/// stays bounded whatever the workspace's size. Fails when no byte moves for `idle`
/// rather than after a fixed total time.
#[allow(clippy::too_many_arguments)]
async fn upload_stream(
    http: &reqwest::Client,
    url: &str,
    job_token: &str,
    dir: &Path,
    paths: Vec<String>,
    links: Option<LinkPolicy>,
    idle: Duration,
    announce: Option<&str>,
) -> Result<()> {
    let (tx, rx) = tokio::sync::mpsc::channel::<std::result::Result<bytes::Bytes, std::io::Error>>(
        TRANSFER_CHANNEL_CHUNKS,
    );
    let dir_owned = dir.to_path_buf();
    let pack = tokio::task::spawn_blocking(move || {
        let fail = tx.clone();
        let packed =
            pack_zstd_tar_writer_with(&dir_owned, &paths, ChannelWriter::new(tx), links.as_ref());
        if let Err(e) = &packed {
            // End the body with an error so the request fails instead of sending a
            // truncated archive.
            let _ = fail.blocking_send(Err(std::io::Error::other(format!("{e:#}"))));
        }
        packed
    });

    let progress = TransferProgress::new();
    let counted = progress.clone();
    let body = tokio_stream::wrappers::ReceiverStream::new(rx).map(move |chunk| {
        if let Ok(bytes) = &chunk {
            counted.moved(bytes.len());
        }
        chunk
    });
    let send = http
        .post(url)
        .bearer_auth(job_token)
        .header("content-type", "application/zstd")
        .body(reqwest::Body::wrap_stream(body))
        .send();
    let sent = tokio::select! {
        sent = send => sent,
        _ = stall_watchdog(&progress, idle, announce.map(|w| ("uploading to", w))) => {
            anyhow::bail!("upload made no progress for {}s", idle.as_secs());
        }
    };
    let packed = pack.await.context("tar pack panicked")?;
    let resp = match (sent, packed) {
        (Err(e), Err(pack_err)) if !format!("{pack_err:#}").contains("receiver closed") => {
            return Err(pack_err.context(format!("packing the upload failed ({e})")));
        }
        (Err(e), _) => return Err(anyhow::Error::new(e).context("upload request failed")),
        (Ok(_), Err(pack_err)) => return Err(pack_err.context("packing the upload failed")),
        (Ok(resp), Ok(())) => resp,
    };
    if !resp.status().is_success() {
        anyhow::bail!("upload returned HTTP {}", resp.status());
    }
    Ok(())
}

/// Read a zstd tar response and unpack it into `dir` as it arrives, so memory stays
/// bounded whatever the outputs' size. Fails when no byte arrives for `idle`.
/// Stream a fetch download into `dir`, writing only the entries `only` allows (all of
/// them when `None`).
async fn download_unpack(
    mut resp: reqwest::Response,
    dir: &Path,
    links: Option<LinkPolicy>,
    idle: Duration,
    only: Option<FetchFilter>,
) -> Result<UnpackReport> {
    let (tx, rx) = tokio::sync::mpsc::channel::<std::result::Result<bytes::Bytes, String>>(
        TRANSFER_CHANNEL_CHUNKS,
    );
    let dir_extract = dir.to_path_buf();
    let unpack = tokio::task::spawn_blocking(move || {
        unpack_zstd_tar_reader_filtered(
            &dir_extract,
            ChannelReader::new(rx),
            links.as_ref(),
            only.as_ref(),
        )
    });
    let feed = async {
        loop {
            match tokio::time::timeout(idle, resp.chunk()).await {
                Err(_) => {
                    let _ = tx.send(Err("download stalled".to_string())).await;
                    anyhow::bail!("fetch made no progress for {}s", idle.as_secs());
                }
                Ok(Err(e)) => {
                    let _ = tx.send(Err(e.to_string())).await;
                    return Err(anyhow::Error::new(e).context("fetch download failed"));
                }
                Ok(Ok(None)) => return Ok(()),
                // A closed channel means the unpacker stopped; its error is reported below.
                Ok(Ok(Some(chunk))) => {
                    if tx.send(Ok(chunk)).await.is_err() {
                        return Ok(());
                    }
                }
            }
        }
    };
    // On Ctrl-C or SIGTERM the unpacker is told to stop and waited for, so it removes the
    // temporary file it was writing before the run exits.
    let fed: Result<()> = tokio::select! {
        fed = feed => fed,
        code = crate::interrupt::signal() => {
            let _ = tx.try_send(Err("interrupted".to_string()));
            Err(anyhow::Error::new(Interrupted(code)))
        }
    };
    drop(tx);
    let unpacked = unpack.await.context("fetch unpack panicked")?;
    fed?;
    unpacked
}

async fn sync_down(
    http: &reqwest::Client,
    cfg: &ClientConfig,
    worker_url: &str,
    job_token: &str,
    workspace_hash: &str,
    dir: &Path,
    globs: &[String],
) -> Result<()> {
    let base = worker_url.trim_end_matches('/');
    let dir_owned = dir.to_path_buf();
    let globs_owned = globs.to_vec();
    let links = link_policy(cfg);
    let local_files = tokio::task::spawn_blocking(move || {
        build_fetch_manifest_with(&dir_owned, &globs_owned, links.as_ref())
    })
    .await
    .context("fetch scan panicked")??;

    let fm_resp = http
        .post(format!(
            "{base}/v1/workspaces/{workspace_hash}/fetch-manifest"
        ))
        .bearer_auth(job_token)
        .timeout(Duration::from_secs(cfg.request_timeout_secs.max(5)))
        .json(&FetchManifestRequest {
            globs: globs.to_vec(),
            local_files,
        })
        .send()
        .await
        .context("fetch-manifest request failed")?;
    if !fm_resp.status().is_success() {
        anyhow::bail!("fetch-manifest returned HTTP {}", fm_resp.status());
    }
    let diff: FetchManifestResponse = fm_resp.json().await?;

    // Only paths that match the fetch globs are asked for, and only those are written.
    let (filter, refused) = FetchFilter::new(globs, diff.needed)?;
    warn_unrequested("offered", &refused);
    if !filter.is_empty() {
        let idle = transfer_idle(cfg);
        let request = http
            .post(format!(
                "{base}/v1/workspaces/{workspace_hash}/fetch-download"
            ))
            .bearer_auth(job_token)
            .json(&FetchDownloadRequest {
                paths: filter.paths(),
            })
            .send();
        let dl_resp = tokio::time::timeout(idle, request)
            .await
            .map_err(|_| anyhow::anyhow!("fetch-download got no answer for {}s", idle.as_secs()))?
            .context("fetch-download request failed")?;
        if !dl_resp.status().is_success() {
            anyhow::bail!("fetch-download returned HTTP {}", dl_resp.status());
        }
        let report = download_unpack(dl_resp, dir, link_policy(cfg), idle, Some(filter)).await?;
        warn_unrequested("sent", &report.skipped);
        if !report.replaced_links.is_empty() {
            warn!(
                count = report.replaced_links.len(),
                "fetched files replaced symlinks the user cannot write through"
            );
            eprintln!(
                "[relevo] warning: {} fetched file(s) replaced a symlink that points where you cannot write: {}",
                report.replaced_links.len(),
                report.replaced_links.join(", ")
            );
        }
    }

    // Never delete pre-existing local files on fetch (for example a release artifact built locally).
    Ok(())
}

/// Warn about files a worker `verb` (offered or sent) that the fetch did not ask for and
/// so did not write.
fn warn_unrequested(verb: &str, paths: &[String]) {
    if paths.is_empty() {
        return;
    }
    const SHOWN: usize = 5;
    let mut list = paths
        .iter()
        .take(SHOWN)
        .cloned()
        .collect::<Vec<_>>()
        .join(", ");
    if paths.len() > SHOWN {
        list.push_str(&format!(" and {} more", paths.len() - SHOWN));
    }
    warn!(
        count = paths.len(),
        "worker {verb} files the fetch did not ask for"
    );
    eprintln!(
        "[relevo] warning: the worker {verb} {} file(s) outside the fetch request, not written: {list}",
        paths.len()
    );
}

/// Run a sharded test suite concurrently across multiple workers using
/// `POST /v1/placements/batch`, aggregating JUnit XML totals and returning a
/// non-zero exit code if any shard failed.
pub async fn run_sharded_tests(cfg: &ClientConfig, opts: TestOptions) -> Result<i32> {
    if opts.command.is_empty() {
        anyhow::bail!("no command provided to relevo test");
    }

    let abs_dir = resolve_abs_dir(&opts.dir)?;
    #[cfg(unix)]
    verify_dir_ownership(&abs_dir, current_uid())
        .with_context(|| format!("directory ownership check failed for {}", abs_dir.display()))?;

    let plans = plan_test_shards(&opts.kind, &abs_dir, &opts.command, opts.shards, opts.by);
    // The whole command, run here when sharding cannot place it.
    let run_whole = async || {
        let isolation = local_isolation(cfg, &opts.kind, &opts.command, None);
        let say = |line: &str| eprintln!("[relevo] {line}");
        let run = |isolation| run_local_plain(&abs_dir, &opts.command, isolation);
        run_if_allowed(cfg, None, isolation, say, run)
            .await
            .map(|exit| exit.code)
    };
    if plans.len() <= 1 {
        let out = run_detailed(
            cfg,
            RunOptions {
                kind: opts.kind,
                dir: abs_dir,
                extra_fetch: opts.extra_fetch,
                ticket: None,
                skip_upload: false,
                quiet_banner: false,
                summary: false,
                json_output: opts.json_output,
                detached_id: None,
                where_override: None,
                command: opts.command,
            },
        )
        .await?;
        if opts.json_output {
            println!("{}", serde_json::to_string_pretty(&out)?);
        }
        return Ok(out.exit_code);
    }

    let http = build_http_client(cfg)?;
    let kind_cfg = cfg.kind_config(&opts.kind);
    let mut fetch_globs = kind_cfg.fetch.clone();
    fetch_globs.extend(opts.extra_fetch.iter().cloned());
    if fetch_globs.is_empty() {
        fetch_globs.push("**/build/test-results/**".to_string());
        fetch_globs.push("**/build/reports/**".to_string());
    }

    let abs_for_scan = abs_dir.clone();
    let excludes_for_scan = kind_cfg.excludes.clone();
    let links_for_scan = link_policy(cfg);
    let (manifest, dir_size_bytes) = match tokio::task::spawn_blocking(move || {
        build_manifest_with(
            &abs_for_scan,
            &excludes_for_scan,
            true,
            links_for_scan.as_ref(),
        )
    })
    .await
    {
        Ok(Ok(res)) => res,
        Ok(Err(err)) => {
            eprintln!("[relevo] workspace scan failed ({err}); running locally");
            return run_whole().await;
        }
        Err(_) => {
            eprintln!("[relevo] workspace scan failed; running locally");
            return run_whole().await;
        }
    };

    let repo = detect_repo_name(&abs_dir);
    let mut batch_where = std::env::var("RELEVO_WHERE")
        .ok()
        .filter(|s| !s.trim().is_empty());
    let mut batch_reason = None;
    if batch_where.is_none()
        && let Some(why) = stays_here(&opts.kind, &opts.command, &abs_dir, &manifest)
    {
        batch_where = Some("local".to_string());
        batch_reason = Some(why);
    }

    let batch_req = BatchPlacementRequest {
        kind: opts.kind.clone(),
        dir: abs_dir.to_string_lossy().into_owned(),
        client_worker: cfg.client_worker.clone(),
        dir_size_bytes: Some(dir_size_bytes),
        where_override: batch_where.clone(),
        local_reason: batch_reason.clone(),
        shards: plans
            .iter()
            .map(|p| BatchShardSpec {
                shard_id: p.shard_id.clone(),
                key: JobKey {
                    repo: repo.clone(),
                    tasks: p.tasks.clone(),
                },
                args: p.command.clone(),
            })
            .collect(),
    };

    let batch_url = format!(
        "{}/v1/placements/batch",
        cfg.coordinator_url.trim_end_matches('/')
    );
    let batch_resp: BatchPlacementResponse = match http
        .post(&batch_url)
        .bearer_auth(&cfg.token)
        .timeout(Duration::from_secs(cfg.connect_timeout_secs.max(5)))
        .json(&batch_req)
        .send()
        .await
    {
        Ok(r) if r.status().is_success() => r.json().await.context("invalid batch response")?,
        Ok(r) => {
            eprintln!(
                "[relevo] batch placement failed (HTTP {}); running locally",
                r.status()
            );
            return run_whole().await;
        }
        Err(err) => {
            eprintln!("[relevo] coordinator unavailable ({err}); running locally");
            return run_whole().await;
        }
    };

    // Deduplicate Up sync per distinct remote worker before launching parallel shards.
    let mut synced_workers: HashMap<String, Result<f64, String>> = HashMap::new();
    for sp in &batch_resp.shards {
        let p = &sp.placement;
        if p.local || synced_workers.contains_key(&p.worker) {
            continue;
        }
        let res = match (p.worker_url.as_deref(), p.job_token.as_deref()) {
            (Some(url), Some(tok)) => sync_up(
                &http,
                cfg,
                url,
                tok,
                &p.workspace_hash,
                &abs_dir,
                &manifest,
                &kind_cfg.excludes,
                None,
            )
            .await
            .map_err(|e| e.to_string()),
            _ => Err("missing worker_url or job_token".to_string()),
        };
        synced_workers.insert(p.worker.clone(), res);
    }

    let plan_by_id: HashMap<String, TestShardPlan> =
        plans.into_iter().map(|p| (p.shard_id.clone(), p)).collect();

    let mut join_set = tokio::task::JoinSet::new();
    let reruns = Arc::new(tokio::sync::Mutex::new(()));
    for sp in batch_resp.shards {
        let Some(plan) = plan_by_id.get(&sp.shard_id).cloned() else {
            continue;
        };
        let cfg_clone = cfg.clone();
        let http_clone = http.clone();
        let abs_dir_clone = abs_dir.clone();
        let kind_clone = opts.kind.clone();
        let fetch_clone = fetch_globs.clone();
        let upload_result = synced_workers.get(&sp.placement.worker).cloned();
        // The shard's own request, for a local placement if it falls back.
        let shard_req = PlacementRequest {
            kind: opts.kind.clone(),
            key: JobKey {
                repo: repo.clone(),
                tasks: plan.tasks.clone(),
            },
            dir: abs_dir.to_string_lossy().into_owned(),
            client_worker: cfg.client_worker.clone(),
            args: plan.command.clone(),
            dir_size_bytes: Some(dir_size_bytes),
            where_override: batch_where.clone(),
            local_reason: batch_reason.clone(),
        };
        let reruns = Arc::clone(&reruns);

        join_set.spawn(async move {
            execute_one_shard(
                cfg_clone,
                http_clone,
                abs_dir_clone,
                kind_clone,
                fetch_clone,
                plan,
                sp.placement,
                upload_result,
                shard_req,
                reruns,
            )
            .await
        });
    }

    let mut shard_results = Vec::new();
    while let Some(res) = join_set.join_next().await {
        match res {
            Ok(Ok(r)) => shard_results.push(r),
            Ok(Err(err)) => {
                eprintln!("[relevo] shard execution error: {err}");
                shard_results.push(("unknown".to_string(), "local".to_string(), 1));
            }
            Err(err) => {
                eprintln!("[relevo] shard task panicked: {err}");
                shard_results.push(("unknown".to_string(), "local".to_string(), 1));
            }
        }
    }

    shard_results.sort_by(|a, b| a.0.cmp(&b.0));
    let mut exit_code = 0;
    for (sid, worker, code) in &shard_results {
        if *code != 0 && exit_code == 0 {
            exit_code = *code;
        }
        eprintln!("[relevo] {sid} on {worker}: exit={code}");
    }

    let summary = summarize_junit_xml(&abs_dir);
    if opts.json_output {
        let shards_json: Vec<_> = shard_results
            .iter()
            .map(|(sid, worker, code)| {
                serde_json::json!({
                    "shard_id": sid,
                    "worker": worker,
                    "exit_code": code,
                })
            })
            .collect();
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "exit_code": exit_code,
                "shards": shards_json,
                "junit": {
                    "files": summary.files,
                    "tests": summary.tests,
                    "failures": summary.failures,
                    "errors": summary.errors,
                    "skipped": summary.skipped,
                }
            }))?
        );
    } else if summary.files > 0 {
        eprintln!(
            "[relevo] test summary: {} tests, {} failures, {} errors, {} skipped across {} shards",
            summary.tests,
            summary.failures,
            summary.errors,
            summary.skipped,
            shard_results.len()
        );
    }

    Ok(exit_code)
}

#[allow(clippy::too_many_arguments)]
async fn execute_one_shard(
    cfg: ClientConfig,
    http: reqwest::Client,
    abs_dir: PathBuf,
    kind: String,
    fetch_globs: Vec<String>,
    plan: TestShardPlan,
    placement: PlacementResponse,
    upload_result: Option<Result<f64, String>>,
    req: PlacementRequest,
    reruns: Arc<tokio::sync::Mutex<()>>,
) -> Result<(String, String, i32)> {
    let prefix = format!("[{} @ {}] ", plan.shard_id, placement.worker);
    let say = |line: &str| eprintln!("[relevo] {}: {line}", plan.shard_id);
    eprintln!(
        "[relevo] {} -> {} ({})",
        plan.shard_id, placement.worker, placement.reason
    );

    let renewer = spawn_ticket_renewer(
        http.clone(),
        cfg.coordinator_url.clone(),
        cfg.token.clone(),
        placement.ticket.clone(),
        cfg.renew_interval_secs,
    );

    if placement.local {
        let admission = take_local_turn(&http, &cfg, &placement.ticket, &placement.worker, true)
            .await
            .inspect_err(|_| renewer.abort())?;
        let isolation =
            local_isolation(&cfg, &kind, &plan.command, Some(placement.expected_peak_mb));
        let run = |isolation| {
            run_local_measured_with_env(&abs_dir, &plan.command, &plan.extra_env, isolation)
        };
        let exit = run_if_allowed(&cfg, admission.as_deref(), isolation, say, run).await?;
        renewer.abort();
        settle_local_ticket(&http, &cfg, &placement.ticket, &exit).await;
        return Ok((plan.shard_id, placement.worker, exit.code));
    }

    let upload_secs = match upload_result {
        Some(Ok(secs)) => Some(secs),
        Some(Err(err)) => {
            renewer.abort();
            let reason = format!(
                "upload to {} failed ({err}); falling back to local",
                placement.worker
            );
            fail_ticket_best_effort(&http, &cfg, &placement.ticket, &reason).await;
            eprintln!("[relevo] {} {reason}", plan.shard_id);
            let run = |isolation| {
                run_local_measured_with_env(&abs_dir, &plan.command, &plan.extra_env, isolation)
            };
            let (exit, _) =
                run_with_fallback_turn(&http, &cfg, &req, &reason, true, say, run).await?;
            return Ok((plan.shard_id, cfg.client_worker, exit.code));
        }
        None => None,
    };

    let (Some(worker_url), Some(job_token)) =
        (placement.worker_url.clone(), placement.job_token.clone())
    else {
        renewer.abort();
        let reason = "remote placement missing URL or job token; falling back to local";
        fail_ticket_best_effort(&http, &cfg, &placement.ticket, reason).await;
        let run = |isolation| {
            run_local_measured_with_env(&abs_dir, &plan.command, &plan.extra_env, isolation)
        };
        let (exit, _) = run_with_fallback_turn(&http, &cfg, &req, reason, true, say, run).await?;
        return Ok((plan.shard_id, cfg.client_worker, exit.code));
    };

    let mut env = HashMap::new();
    for var in &cfg.forward_env {
        if let Ok(val) = std::env::var(var) {
            env.insert(var.clone(), val);
        }
    }
    if cfg.enable_build_cache {
        env.insert("RELEVO_CACHE".to_string(), "1".to_string());
        env.insert(
            "RELEVO_CACHE_PUSH".to_string(),
            if cfg.build_cache_push { "1" } else { "0" }.to_string(),
        );
    }
    for (k, v) in &plan.extra_env {
        env.insert(k.clone(), v.clone());
    }

    let start_resp = match http
        .post(format!("{}/v1/jobs", worker_url.trim_end_matches('/')))
        .bearer_auth(&job_token)
        .json(&JobStartRequest {
            ticket_id: placement.ticket.clone(),
            workspace_hash: placement.workspace_hash.clone(),
            kind,
            command: plan.command.clone(),
            env,
        })
        .send()
        .await
    {
        Ok(r) if r.status().is_success() => r,
        Ok(r) => {
            renewer.abort();
            let reason = format!(
                "rejected by {} (HTTP {}); falling back to local",
                placement.worker,
                r.status()
            );
            fail_ticket_best_effort(&http, &cfg, &placement.ticket, &reason).await;
            eprintln!("[relevo] {} {reason}", plan.shard_id);
            let run = |isolation| {
                run_local_measured_with_env(&abs_dir, &plan.command, &plan.extra_env, isolation)
            };
            let (exit, _) =
                run_with_fallback_turn(&http, &cfg, &req, &reason, true, say, run).await?;
            return Ok((plan.shard_id, cfg.client_worker, exit.code));
        }
        Err(err) => {
            renewer.abort();
            let reason = format!(
                "worker {} failed before start ({err}); falling back to local",
                placement.worker
            );
            fail_ticket_best_effort(&http, &cfg, &placement.ticket, &reason).await;
            eprintln!("[relevo] {} {reason}", plan.shard_id);
            let run = |isolation| {
                run_local_measured_with_env(&abs_dir, &plan.command, &plan.extra_env, isolation)
            };
            let (exit, _) =
                run_with_fallback_turn(&http, &cfg, &req, &reason, true, say, run).await?;
            return Ok((plan.shard_id, cfg.client_worker, exit.code));
        }
    };

    let mut exit_info: Option<JobExit> = None;
    let mut stream = start_resp.bytes_stream();
    let mut pending = Vec::new();
    // The worker sends a line every 15 s, so a longer silence means it is gone.
    let idle = Duration::from_secs(cfg.stream_idle_timeout_secs.max(5));
    while let Ok(Some(Ok(chunk))) = tokio::time::timeout(idle, stream.next()).await {
        pending.extend_from_slice(&chunk);
        while let Some(pos) = pending.iter().position(|&b| b == b'\n') {
            let line_bytes: Vec<u8> = pending.drain(..=pos).collect();
            let trimmed = String::from_utf8_lossy(&line_bytes);
            if let Ok(ev) = serde_json::from_str::<JobStreamEvent>(trimmed.trim()) {
                match ev {
                    JobStreamEvent::Stdout { b64, .. } => {
                        if let Ok(bytes) = B64.decode(&b64) {
                            let text = String::from_utf8_lossy(&bytes);
                            let mut out = std::io::stdout().lock();
                            for l in text.lines() {
                                let _ = writeln!(out, "{prefix}{l}");
                            }
                            let _ = out.flush();
                        }
                    }
                    JobStreamEvent::Stderr { b64, .. } => {
                        if let Ok(bytes) = B64.decode(&b64) {
                            let text = String::from_utf8_lossy(&bytes);
                            let mut err = std::io::stderr().lock();
                            for l in text.lines() {
                                let _ = writeln!(err, "{prefix}{l}");
                            }
                            let _ = err.flush();
                        }
                    }
                    JobStreamEvent::Exit {
                        code,
                        seconds,
                        peak_mb,
                        oom_killed,
                        cap_killed,
                        memory_cap_mb,
                        evicted,
                        ..
                    } => {
                        let exit = JobExit {
                            code,
                            seconds,
                            peak_mb,
                            oom_killed,
                            cap_killed,
                            memory_cap_mb,
                            evicted,
                            lost: false,
                        };
                        if let Some(note) = exit.oom_note() {
                            eprintln!("{prefix}{note}");
                        }
                        exit_info = Some(exit);
                    }
                    _ => {}
                }
            }
        }
    }

    let exit = exit_info.unwrap_or(JobExit::lost());
    let mut code = exit.code;
    let mut interrupted = false;
    if exit.lost {
        say(&lost_note(&placement.worker));
    }
    // A shard that will run again here leaves its outputs on the worker (see run_detailed).
    let may_rerun = exit.cut_short().is_some() && no_rerun_reason(&cfg, &req).is_none();
    if may_rerun && !exit.lost {
        note_outputs_left(&placement.worker, &prefix, None, false);
    }
    // Fetch test results without deleting sibling shards' or local files.
    if !fetch_globs.is_empty()
        && !may_rerun
        && !exit.lost
        && let Err(err) = sync_down(
            &http,
            &cfg,
            &worker_url,
            &job_token,
            &placement.workspace_hash,
            &abs_dir,
            &fetch_globs,
        )
        .await
    {
        eprintln!(
            "{prefix}[relevo] error: {}",
            fetch_failure(&placement.worker, exit.code, &err)
        );
        code = fetch_failed_code(exit.code, &err);
        interrupted = err.downcast_ref::<Interrupted>().is_some();
    }

    renewer.abort();
    finish_remote_ticket(&http, &cfg, &placement, &exit, upload_secs).await;

    if let Some(cut_short) = exit.cut_short().filter(|_| !interrupted) {
        let why = match no_rerun_reason(&cfg, &req) {
            Some(why) => why,
            None => {
                // Shards run again one at a time, each with its own turn.
                let _one_at_a_time = reruns.lock().await;
                let run = |isolation| {
                    run_local_measured_with_env(&abs_dir, &plan.command, &plan.extra_env, isolation)
                };
                let worker = &placement.worker;
                match rerun_with_held_turn(&http, &cfg, &req, cut_short, worker, true, run).await? {
                    Ok((exit, _)) => return Ok((plan.shard_id, cfg.client_worker, exit.code)),
                    Err(why) => why,
                }
            }
        };
        report_no_rerun(&why, &prefix, None, false);
    }

    Ok((plan.shard_id, placement.worker, code))
}

async fn run_local_measured_with_env(
    dir: &Path,
    command: &[String],
    extra_env: &[(String, String)],
    isolation: Option<Isolation>,
) -> Result<LocalExit> {
    if let Some(code) = crate::interrupt::received() {
        return Ok(LocalExit::not_started(code));
    }
    let start = Instant::now();
    let mut cmd = local_command(command, isolation.as_ref());
    cmd.current_dir(dir)
        .env("RELEVO_ACTIVE", "1")
        .stdin(Stdio::inherit())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit());
    for (k, v) in extra_env {
        cmd.env(k, v);
    }
    let own_group = crate::interrupt::prepare_child(&mut cmd);
    let mut child = cmd
        .spawn()
        .with_context(|| format!("failed to spawn local command '{}'", command[0]))?;

    let oom = OomWatch::start(child.id());
    let mut peak = 0;
    let code = crate::interrupt::wait_child(&mut child, own_group, |pid| {
        peak = peak.max(sample_process_tree_anon_mb(pid));
    })
    .await?;
    let oom = oom.finish(code);
    if oom.killed {
        note_local_oom(None, false);
    }
    Ok(LocalExit {
        code,
        seconds: start.elapsed().as_secs_f64(),
        peak_mb: peak,
        oom_killed: oom.killed,
        outgrew_unit: oom.outgrew_unit,
        started: true,
    })
}

async fn request_placement(
    http: &reqwest::Client,
    cfg: &ClientConfig,
    req: &PlacementRequest,
) -> Result<PlacementResponse> {
    let url = format!(
        "{}/v1/placements",
        cfg.coordinator_url.trim_end_matches('/')
    );
    let resp = http
        .post(url)
        .bearer_auth(&cfg.token)
        .timeout(Duration::from_secs(cfg.connect_timeout_secs.max(5)))
        .json(req)
        .send()
        .await
        .context("placement request failed")?;
    if !resp.status().is_success() {
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        anyhow::bail!("coordinator returned HTTP {status}: {body}");
    }
    resp.json::<PlacementResponse>()
        .await
        .context("invalid placement response")
}

async fn fetch_existing_ticket(
    http: &reqwest::Client,
    cfg: &ClientConfig,
    ticket_id: &str,
) -> Result<PlacementResponse> {
    let url = format!(
        "{}/v1/tickets/{}",
        cfg.coordinator_url.trim_end_matches('/'),
        ticket_id
    );
    let resp = http
        .get(url)
        .bearer_auth(&cfg.token)
        .timeout(Duration::from_secs(cfg.request_timeout_secs.max(1)))
        .send()
        .await
        .context("ticket lookup failed")?;
    if !resp.status().is_success() {
        anyhow::bail!("ticket lookup returned HTTP {}", resp.status());
    }
    resp.json::<PlacementResponse>()
        .await
        .context("invalid ticket response")
}

/// Take a local job's memory turn on the client's own worker before it runs, through
/// `POST /v1/tickets/{id}/admit`, for up to `admission_wait_secs`. The caller keeps the
/// ticket renewed. Asks again every few seconds while the answer is `waiting`, printing a
/// `[relevo] waiting for a memory turn` line each time when `announce` is set (the Gradle
/// init script reads those lines as progress). Never fails: a refusal, a timeout or an
/// error means the job runs without a turn. Returns the outcome to report, or `None`
/// when the coordinator does not offer local admission.
async fn take_local_turn(
    http: &reqwest::Client,
    cfg: &ClientConfig,
    ticket: &str,
    worker: &str,
    announce: bool,
) -> Result<Option<String>, Interrupted> {
    let url = format!(
        "{}/v1/tickets/{}/admit",
        cfg.coordinator_url.trim_end_matches('/'),
        ticket
    );
    let answer_within = lifeline_secs().min(60);
    let deadline = Instant::now() + Duration::from_secs(cfg.admission_wait_secs + 120);
    let note = |msg: String| {
        if announce {
            eprintln!("[relevo] {msg}");
        } else {
            info!("{msg}");
        }
    };
    // What happens without a turn; with `require_local_turn`, `leave_to_run` says it.
    let anyway = if cfg.require_local_turn {
        ""
    } else {
        "; running locally anyway"
    };
    let mut failures = 0u32;
    // On Ctrl-C or SIGTERM the wait ends and the ticket is cancelled, which withdraws it.
    let interrupted = async |code: i32| {
        cancel_ticket_best_effort(http, cfg, ticket).await;
        Interrupted(code)
    };
    let answer = loop {
        let asked = or_signal(async {
            let r = http
                .post(&url)
                .bearer_auth(&cfg.token)
                .timeout(Duration::from_secs(answer_within + 30))
                .json(&TicketAdmitRequest {
                    wait_secs: Some(cfg.admission_wait_secs),
                    answer_within_secs: Some(answer_within),
                })
                .send()
                .await?;
            let status = r.status();
            if status.is_success() {
                Ok((status, Some(r.json::<TicketAdmitResponse>().await)))
            } else {
                Ok((status, None))
            }
        })
        .await;
        let resp: reqwest::Result<_> = match asked {
            Ok(resp) => resp,
            Err(Interrupted(code)) => return Err(interrupted(code).await),
        };
        let err = match resp {
            Ok((status, Some(answer))) if status.is_success() => match answer {
                Ok(a) if a.outcome == AdmissionOutcome::Waiting => {
                    failures = 0;
                    if Instant::now() >= deadline {
                        break None;
                    }
                    note(format!(
                        "waiting for a memory turn on {worker} ({:.0}s so far)",
                        a.waited_secs
                    ));
                    continue;
                }
                Ok(a) => break Some(a),
                Err(e) => format!("unreadable answer: {e}"),
            },
            Ok((status, _))
                if status == reqwest::StatusCode::NOT_FOUND
                    || status == reqwest::StatusCode::METHOD_NOT_ALLOWED =>
            {
                debug!(ticket, %status, "coordinator offers no local admission");
                return Ok(None);
            }
            Ok((status, _)) => format!("coordinator answered {status}"),
            Err(e) => e.to_string(),
        };
        failures += 1;
        if failures >= 5 || Instant::now() >= deadline {
            note(format!(
                "could not take a memory turn on {worker} ({err}){anyway}"
            ));
            return Ok(Some(AdmissionOutcome::Unavailable.as_str().to_string()));
        }
        if let Err(Interrupted(code)) = or_signal(tokio::time::sleep(Duration::from_secs(2))).await
        {
            return Err(interrupted(code).await);
        }
    };
    let Some(answer) = answer else {
        note(format!("no memory turn on {worker} in time{anyway}"));
        return Ok(Some(AdmissionOutcome::TimedOut.as_str().to_string()));
    };
    let waited = answer.waited_secs;
    let why = answer
        .reason
        .as_deref()
        .map(|r| format!(": {r}"))
        .unwrap_or_default();
    match answer.outcome {
        AdmissionOutcome::Admitted if waited >= 1.0 => {
            note(format!("memory turn on {worker} after {waited:.0}s"))
        }
        AdmissionOutcome::Admitted | AdmissionOutcome::NoHook | AdmissionOutcome::Waiting => {}
        AdmissionOutcome::Rejected => note(format!(
            "{worker} gave no memory turn (rejected{why}){anyway}"
        )),
        AdmissionOutcome::TimedOut => note(format!(
            "no memory turn on {worker} after {waited:.0}s{anyway}"
        )),
        AdmissionOutcome::NotHeld => note(format!(
            "{worker} cannot hold a memory turn for local jobs (an older worker){anyway}"
        )),
        AdmissionOutcome::Cancelled | AdmissionOutcome::Unavailable => note(format!(
            "could not take a memory turn on {worker} ({}{why}){anyway}",
            answer.outcome.as_str()
        )),
    }
    Ok(Some(answer.outcome.as_str().to_string()))
}

/// The symlinks this client follows when syncing (`follow_links`), with `~/` expanded;
/// `None` when it follows none.
fn link_policy(cfg: &ClientConfig) -> Option<LinkPolicy> {
    if cfg.follow_links.is_empty() {
        return None;
    }
    let home = std::env::var_os("HOME").map(PathBuf::from);
    let roots: Vec<PathBuf> = cfg
        .follow_links
        .iter()
        .map(|p| match (p.strip_prefix("~"), &home) {
            (Ok(rest), Some(home)) => home.join(rest),
            _ => p.clone(),
        })
        .collect();
    let policy = LinkPolicy::new(&roots);
    if policy.is_empty() {
        warn!("none of the follow_links directories exists; symlinks are not followed");
        return None;
    }
    Some(policy)
}

/// Seconds between progress lines (`RELEVO_LIFELINE_SECS`, default 10).
fn lifeline_secs() -> u64 {
    std::env::var("RELEVO_LIFELINE_SECS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(10)
        .max(1)
}

fn spawn_ticket_renewer(
    http: reqwest::Client,
    coordinator_url: String,
    token: String,
    ticket_id: String,
    interval_secs: u64,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(interval_secs.max(1)));
        ticker.tick().await;
        let url = format!(
            "{}/v1/tickets/{}/renew",
            coordinator_url.trim_end_matches('/'),
            ticket_id
        );
        loop {
            ticker.tick().await;
            let _ = http
                .post(&url)
                .bearer_auth(&token)
                .timeout(Duration::from_secs(10))
                .send()
                .await;
        }
    })
}

async fn finish_ticket(
    http: &reqwest::Client,
    cfg: &ClientConfig,
    ticket_id: &str,
    req: TicketFinishRequest,
) -> Result<()> {
    let url = format!(
        "{}/v1/tickets/{}",
        cfg.coordinator_url.trim_end_matches('/'),
        ticket_id
    );
    let resp = http
        .delete(url)
        .bearer_auth(&cfg.token)
        .timeout(Duration::from_secs(cfg.request_timeout_secs.max(1)))
        .json(&req)
        .send()
        .await?;
    if !resp.status().is_success() {
        anyhow::bail!("finish ticket returned HTTP {}", resp.status());
    }
    Ok(())
}

async fn cancel_ticket_best_effort(http: &reqwest::Client, cfg: &ClientConfig, ticket_id: &str) {
    let url = format!(
        "{}/v1/tickets/{}",
        cfg.coordinator_url.trim_end_matches('/'),
        ticket_id
    );
    let _ = http
        .delete(url)
        .bearer_auth(&cfg.token)
        .timeout(Duration::from_secs(cfg.request_timeout_secs.max(1)))
        .send()
        .await;
}

/// End the ticket of a job its worker could not start, recording why. An older
/// coordinator ignores the reason and records it as cancelled.
async fn fail_ticket_best_effort(
    http: &reqwest::Client,
    cfg: &ClientConfig,
    ticket_id: &str,
    reason: &str,
) {
    let why = reason.trim_end_matches("; falling back to local");
    let _ = http
        .delete(format!(
            "{}/v1/tickets/{}",
            cfg.coordinator_url.trim_end_matches('/'),
            ticket_id
        ))
        .query(&[("failed", why)])
        .bearer_auth(&cfg.token)
        .timeout(Duration::from_secs(cfg.request_timeout_secs.max(1)))
        .send()
        .await;
}

/// Renew an active ticket once (used by external integrations such as `relevo.gradle`).
pub async fn ticket_renew_once(cfg: &ClientConfig, ticket_id: &str) -> Result<()> {
    let http = build_http_client(cfg)?;
    let url = format!(
        "{}/v1/tickets/{}/renew",
        cfg.coordinator_url.trim_end_matches('/'),
        ticket_id
    );
    let resp = http
        .post(url)
        .bearer_auth(&cfg.token)
        .timeout(Duration::from_secs(cfg.request_timeout_secs.max(1)))
        .send()
        .await
        .map_err(|e| RelevoCliError::Unavailable(format!("coordinator unreachable: {e}")))?;
    if !resp.status().is_success() {
        return Err(match resp.status() {
            reqwest::StatusCode::UNAUTHORIZED | reqwest::StatusCode::FORBIDDEN => {
                RelevoCliError::Auth(format!("ticket renew returned HTTP {}", resp.status())).into()
            }
            reqwest::StatusCode::NOT_FOUND => {
                RelevoCliError::NotFound(format!("ticket '{ticket_id}' not found")).into()
            }
            s => RelevoCliError::Unavailable(format!("ticket renew returned HTTP {s}")).into(),
        });
    }
    Ok(())
}

/// Finish an active ticket and record its result (used by `relevo.gradle` on local builds).
pub async fn ticket_finish_once(
    cfg: &ClientConfig,
    ticket_id: &str,
    exit: i32,
    seconds: f64,
    peak_mb: u64,
) -> Result<()> {
    // The build that held this ticket's turn has ended, so no later build is inside it.
    crate::turns::forget(ticket_id);
    let http = build_http_client(cfg)?;
    let url = format!(
        "{}/v1/tickets/{}",
        cfg.coordinator_url.trim_end_matches('/'),
        ticket_id
    );
    let resp = http
        .delete(url)
        .bearer_auth(&cfg.token)
        .timeout(Duration::from_secs(cfg.request_timeout_secs.max(1)))
        .json(&TicketFinishRequest {
            exit,
            seconds,
            peak_mb,
            upload_seconds: Some(0.0),
            oom_killed: false,
            cap_killed: false,
            outgrew_unit: false,
        })
        .send()
        .await
        .map_err(|e| RelevoCliError::Unavailable(format!("coordinator unreachable: {e}")))?;
    if !resp.status().is_success() {
        return Err(match resp.status() {
            reqwest::StatusCode::UNAUTHORIZED | reqwest::StatusCode::FORBIDDEN => {
                RelevoCliError::Auth(format!("finish ticket returned HTTP {}", resp.status()))
                    .into()
            }
            reqwest::StatusCode::NOT_FOUND => {
                RelevoCliError::NotFound(format!("ticket '{ticket_id}' not found")).into()
            }
            s => RelevoCliError::Unavailable(format!("finish ticket returned HTTP {s}")).into(),
        });
    }
    Ok(())
}

/// Fetch status from coordinator.
pub async fn fetch_status(cfg: &ClientConfig) -> Result<StatusResponse> {
    let http = build_http_client(cfg)?;
    let url = format!("{}/v1/status", cfg.coordinator_url.trim_end_matches('/'));
    let resp = http
        .get(url)
        .bearer_auth(&cfg.token)
        .timeout(Duration::from_secs(cfg.request_timeout_secs.max(1)))
        .send()
        .await
        .map_err(|e| RelevoCliError::Unavailable(format!("coordinator unreachable: {e}")))?;
    if !resp.status().is_success() {
        return Err(match resp.status() {
            reqwest::StatusCode::UNAUTHORIZED | reqwest::StatusCode::FORBIDDEN => {
                RelevoCliError::Auth(format!("status returned HTTP {}", resp.status())).into()
            }
            s => RelevoCliError::Unavailable(format!("status returned HTTP {s}")).into(),
        });
    }
    resp.json::<StatusResponse>()
        .await
        .context("invalid status response")
}

/// The isolation for a job about to run on this machine (see [`crate::isolate`]). Its
/// memory turn is the peak the coordinator expects of it (`expected_peak_mb`, the size of
/// the turn it holds for the job), or the kind's `default_peak_mb` without a placement.
fn local_isolation(
    cfg: &ClientConfig,
    kind: &str,
    command: &[String],
    expected_peak_mb: Option<u64>,
) -> Option<Isolation> {
    let template = cfg.isolate_command.as_deref()?;
    let mb = expected_peak_mb
        .filter(|mb| *mb > 0)
        .unwrap_or_else(|| cfg.kind_config(kind).default_peak_mb)
        .max(1);
    Isolation::for_job(Some(template), kind, command, mb)
}

/// The process to spawn for a local job: `command` itself, or with `isolation`, relevo's
/// shim that runs the hook first and then becomes `command`.
fn local_command(command: &[String], isolation: Option<&Isolation>) -> Command {
    if let Some(isolation) = isolation {
        match isolation.command(command) {
            Some(cmd) => return cmd,
            None => eprintln!(
                "[relevo] cannot find relevo's own executable to run isolate_command; running without isolation"
            ),
        }
    }
    let mut cmd = Command::new(&command[0]);
    cmd.args(&command[1..]);
    cmd
}

/// Run a command locally, optionally capturing combined stdout/stderr into `log_path`.
async fn run_local_capture(
    dir: &Path,
    command: &[String],
    log_path: Option<&Path>,
    suppress_raw_stdio: bool,
    isolation: Option<Isolation>,
) -> Result<LocalExit> {
    if log_path.is_none() && !suppress_raw_stdio {
        return run_local_plain(dir, command, isolation).await;
    }
    run_local_measured_capture(dir, command, log_path, suppress_raw_stdio, isolation).await
}

/// Run a command locally while sampling peak memory and optionally capturing output to `log_path`.
async fn run_local_measured_capture(
    dir: &Path,
    command: &[String],
    log_path: Option<&Path>,
    suppress_raw_stdio: bool,
    isolation: Option<Isolation>,
) -> Result<LocalExit> {
    if let Some(code) = crate::interrupt::received() {
        return Ok(LocalExit::not_started(code));
    }
    let start = Instant::now();
    let mut cmd = local_command(command, isolation.as_ref());
    cmd.current_dir(dir)
        .env("RELEVO_ACTIVE", "1")
        .stdin(if suppress_raw_stdio {
            Stdio::null()
        } else {
            Stdio::inherit()
        });

    let pipe_output = log_path.is_some() || suppress_raw_stdio;
    if pipe_output {
        cmd.stdout(Stdio::piped()).stderr(Stdio::piped());
    } else {
        cmd.stdout(Stdio::inherit()).stderr(Stdio::inherit());
    }

    let own_group = crate::interrupt::prepare_child(&mut cmd);
    let mut child = cmd
        .spawn()
        .with_context(|| format!("failed to spawn local command '{}'", command[0]))?;

    let out_task = if let Some(mut stdout) = child.stdout.take() {
        let lp = log_path.map(PathBuf::from);
        Some(tokio::spawn(async move {
            use tokio::io::AsyncReadExt;
            let mut buf = [0u8; 8192];
            while let Ok(n) = stdout.read(&mut buf).await {
                if n == 0 {
                    break;
                }
                if let Some(p) = &lp {
                    append_log_bytes(p, &buf[..n]);
                }
                if !suppress_raw_stdio {
                    let mut out = std::io::stdout().lock();
                    let _ = out.write_all(&buf[..n]);
                    let _ = out.flush();
                }
            }
        }))
    } else {
        None
    };

    let err_task = if let Some(mut stderr) = child.stderr.take() {
        let lp = log_path.map(PathBuf::from);
        Some(tokio::spawn(async move {
            use tokio::io::AsyncReadExt;
            let mut buf = [0u8; 8192];
            while let Ok(n) = stderr.read(&mut buf).await {
                if n == 0 {
                    break;
                }
                if let Some(p) = &lp {
                    append_log_bytes(p, &buf[..n]);
                }
                if !suppress_raw_stdio {
                    let mut err = std::io::stderr().lock();
                    let _ = err.write_all(&buf[..n]);
                    let _ = err.flush();
                }
            }
        }))
    } else {
        None
    };

    let oom = OomWatch::start(child.id());
    let mut peak = 0;
    let code = crate::interrupt::wait_child(&mut child, own_group, |pid| {
        peak = peak.max(sample_process_tree_anon_mb(pid));
    })
    .await?;
    let oom = oom.finish(code);

    if let Some(t) = out_task {
        let _ = t.await;
    }
    if let Some(t) = err_task {
        let _ = t.await;
    }
    if oom.killed {
        note_local_oom(log_path, suppress_raw_stdio);
    }

    Ok(LocalExit {
        code,
        seconds: start.elapsed().as_secs_f64(),
        peak_mb: peak,
        oom_killed: oom.killed,
        outgrew_unit: oom.outgrew_unit,
        started: true,
    })
}

/// Run a command directly in `dir` with inherited stdio (fallback path).
async fn run_local_plain(
    dir: &Path,
    command: &[String],
    isolation: Option<Isolation>,
) -> Result<LocalExit> {
    if let Some(code) = crate::interrupt::received() {
        return Ok(LocalExit::not_started(code));
    }
    let start = Instant::now();
    let mut cmd = local_command(command, isolation.as_ref());
    cmd.current_dir(dir)
        .env("RELEVO_ACTIVE", "1")
        .stdin(Stdio::inherit())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit());
    let own_group = crate::interrupt::prepare_child(&mut cmd);
    let mut child = cmd
        .spawn()
        .with_context(|| format!("failed to run local command '{}'", command[0]))?;
    let oom = OomWatch::start(child.id());
    let code = crate::interrupt::wait_child(&mut child, own_group, |_| {}).await?;
    let oom = oom.finish(code);
    if oom.killed {
        note_local_oom(None, false);
    }
    Ok(LocalExit {
        code,
        seconds: start.elapsed().as_secs_f64(),
        peak_mb: 0,
        oom_killed: oom.killed,
        outgrew_unit: oom.outgrew_unit,
        started: true,
    })
}

/// Format a human-readable table for `relevo status`.
pub fn format_status_table(s: &StatusResponse) -> String {
    let mut out = String::new();
    out.push_str(&format!(
        "Tenant: {}  Policy: {}  Active tickets: {}\n\n",
        s.tenant,
        s.policy.as_str(),
        s.active_tickets
    ));
    out.push_str("Workers:\n");
    if s.workers.is_empty() {
        out.push_str("  (none)\n");
    } else {
        for w in &s.workers {
            let state = if w.healthy { "healthy" } else { "offline" };
            let lr = if w.last_resort { " last_resort" } else { "" };
            let kinds = if w.kinds.is_empty() {
                "*".to_string()
            } else {
                w.kinds.join(",")
            };
            let max_mb = w
                .max_job_mb
                .map(|m| format!("{m}MB"))
                .unwrap_or_else(|| "-".to_string());
            out.push_str(&format!(
                "  {:<16} {:<8} prio={:<4}{} free={}/{}MB cores={} load={:.2} jobs={}/{} kinds={} max_job={} warm_ws={}\n",
                w.name,
                state,
                w.priority,
                lr,
                w.free_mb,
                w.total_mb,
                w.cores,
                w.load_1m,
                w.running_jobs.len(),
                w.max_jobs,
                kinds,
                max_mb,
                w.warm_workspaces
            ));
        }
    }

    out.push_str("\nRecent placements:\n");
    if s.recent_placements.is_empty() {
        out.push_str("  (none)\n");
    } else {
        for p in &s.recent_placements {
            let dur = p
                .actual_seconds
                .map(|d| format!("{d:.1}s"))
                .unwrap_or_else(|| "-".to_string());
            let exit = p
                .exit_code
                .map(|c| c.to_string())
                .unwrap_or_else(|| "-".to_string());
            out.push_str(&format!(
                "  {} {:<8} {:<14} {:<12} {:<8} exit={:<3} dur={:<6} {}\n",
                &p.id[..p.id.len().min(8)],
                p.kind,
                p.repo,
                p.chosen_worker,
                p.status,
                exit,
                dur,
                p.reason
            ));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sync::pack_zstd_tar;
    use axum::Router;
    use axum::body::Body;
    use axum::routing::post;

    /// Write `len` bytes that zstd cannot shrink.
    fn write_noise(path: &Path, len: usize) {
        let mut f = std::io::BufWriter::new(std::fs::File::create(path).unwrap());
        let mut x: u64 = 0x9e37_79b9_7f4a_7c15;
        let mut left = len;
        while left > 0 {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            let bytes = x.to_le_bytes();
            let n = left.min(8);
            f.write_all(&bytes[..n]).unwrap();
            left -= n;
        }
        f.flush().unwrap();
    }

    async fn serve(app: Router) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn transfers_stream_and_fail_only_when_no_byte_moves() {
        let src = tempfile::tempdir().unwrap();
        write_noise(&src.path().join("big.bin"), 48 << 20);
        write_noise(&src.path().join("small.bin"), 6 << 20);
        let archive = pack_zstd_tar(src.path(), &["small.bin".to_string()]).unwrap();

        let chunks: Vec<bytes::Bytes> = archive
            .chunks(64 << 10)
            .map(bytes::Bytes::copy_from_slice)
            .collect();
        let first = chunks[0].clone();
        let app = Router::new()
            // Never reads the body: once the socket buffers fill, no byte moves.
            .route(
                "/stall-upload",
                post(|| async {
                    tokio::time::sleep(Duration::from_secs(60)).await;
                    "late"
                }),
            )
            // Sends the start of an archive, then nothing.
            .route(
                "/stall-download",
                post(move || {
                    let first = first.clone();
                    async move {
                        let head = futures_util::stream::iter([Ok::<_, std::io::Error>(first)]);
                        Body::from_stream(head.chain(futures_util::stream::pending()))
                    }
                }),
            )
            // Sends a whole archive slowly, a chunk every 5 ms.
            .route(
                "/download",
                post(move || {
                    let chunks = chunks.clone();
                    async move {
                        let slow = futures_util::stream::iter(chunks).then(|c| async move {
                            tokio::time::sleep(Duration::from_millis(5)).await;
                            Ok::<_, std::io::Error>(c)
                        });
                        Body::from_stream(slow)
                    }
                }),
            );
        let base = serve(app).await;
        let http = reqwest::Client::new();
        let idle = Duration::from_secs(1);

        let started = Instant::now();
        let err = upload_stream(
            &http,
            &format!("{base}/stall-upload"),
            "tok",
            src.path(),
            vec!["big.bin".to_string()],
            None,
            idle,
            None,
        )
        .await
        .unwrap_err();
        assert!(format!("{err:#}").contains("no progress for 1s"), "{err:#}");
        assert!(started.elapsed() < Duration::from_secs(20));

        let dest = tempfile::tempdir().unwrap();
        let resp = http
            .post(format!("{base}/stall-download"))
            .send()
            .await
            .unwrap();
        let err = download_unpack(resp, dest.path(), None, idle, None)
            .await
            .unwrap_err();
        assert!(format!("{err:#}").contains("no progress for 1s"), "{err:#}");

        // A slow transfer that keeps moving is not cut, and arrives whole.
        let resp = http.post(format!("{base}/download")).send().await.unwrap();
        assert_eq!(
            download_unpack(resp, dest.path(), None, idle, None)
                .await
                .unwrap()
                .written,
            1
        );
        assert_eq!(
            std::fs::read(dest.path().join("small.bin")).unwrap(),
            std::fs::read(src.path().join("small.bin")).unwrap()
        );
    }

    #[test]
    fn strip_credentials_from_git_url() {
        assert_eq!(
            strip_url_credentials("https://user:secret@github.com/org/repo.git"),
            "https://github.com/org/repo.git"
        );
        assert_eq!(
            strip_url_credentials("https://github.com/org/repo.git"),
            "https://github.com/org/repo.git"
        );
        assert_eq!(
            strip_url_credentials("git@github.com:org/repo.git"),
            "git@github.com:org/repo.git"
        );
    }

    #[test]
    fn extract_gradle_tasks_ignores_flags_and_exclusions() {
        let args: Vec<String> = [
            "./gradlew",
            ":app:assembleDebug",
            "-x",
            "lint",
            "--configuration-cache",
            "-Prelevo.where=remote",
            ":lib:test",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        assert_eq!(
            extract_tasks("gradle", &args),
            vec![":app:assembleDebug", ":lib:test"]
        );
    }
}
