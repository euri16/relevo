use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::process::Stdio;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use thiserror::Error;

use crate::config::{ClientConfig, CoordinatorWorkerConfig};
use crate::protocol::{
    AdminConfigResponse, AdminPauseRequest, AdminTenantKeyRequest, PlacementRecord,
    PlacementResponse,
};
use crate::runs::{
    RunMeta, RunResultOutput, ensure_run_dir, exit_code, extract_errors_and_failures,
    format_summary_text, generate_run_id, load_run_meta, now_epoch, pid_is_alive, read_log_text,
    save_run_meta,
};
use crate::tls;

/// Typed client error mapped to stable documented exit codes.
#[derive(Debug, Error)]
pub enum RelevoCliError {
    #[error("authentication or authorization failed: {0}")]
    Auth(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("service unavailable: {0}")]
    Unavailable(String),
    #[error("usage error: {0}")]
    Usage(String),
}

impl RelevoCliError {
    pub fn exit_code(&self) -> i32 {
        match self {
            Self::Auth(_) => exit_code::AUTH,
            Self::NotFound(_) => exit_code::NOT_FOUND,
            Self::Unavailable(_) => exit_code::UNAVAILABLE,
            Self::Usage(_) => exit_code::USAGE,
        }
    }
}

fn map_status_error(status: reqwest::StatusCode, context: &str) -> anyhow::Error {
    match status {
        reqwest::StatusCode::UNAUTHORIZED | reqwest::StatusCode::FORBIDDEN => {
            RelevoCliError::Auth(format!("{context} (HTTP {status})")).into()
        }
        reqwest::StatusCode::NOT_FOUND => {
            RelevoCliError::NotFound(format!("{context} (HTTP 404)")).into()
        }
        reqwest::StatusCode::BAD_REQUEST => {
            RelevoCliError::Usage(format!("{context} (HTTP 400)")).into()
        }
        _ => RelevoCliError::Unavailable(format!("{context} (HTTP {status})")).into(),
    }
}

fn build_client(cfg: &ClientConfig) -> Result<reqwest::Client> {
    tls::build_http_client(cfg.connect_timeout_secs, None, cfg.tls_ca_cert.as_deref())
}

/// Spawn a detached background `relevo run` process and immediately return its `RunMeta`.
#[allow(clippy::too_many_arguments)]
pub fn spawn_detached_run(
    config_path: Option<&Path>,
    kind: &str,
    dir: &Path,
    extra_fetch: &[String],
    where_override: Option<&str>,
    command: &[String],
) -> Result<RunMeta> {
    let run_id = generate_run_id();
    let (_run_dir, log_path) = ensure_run_dir(&run_id)?;
    let _ = OpenOptions::new().create(true).append(true).open(&log_path);

    let abs_dir = if dir.is_absolute() {
        dir.to_path_buf()
    } else {
        std::env::current_dir()?.join(dir)
    };

    let mut meta = RunMeta {
        id: run_id.clone(),
        kind: kind.to_string(),
        dir: abs_dir.to_string_lossy().into_owned(),
        command: command.to_vec(),
        ticket: None,
        job_id: None,
        worker: None,
        worker_url: None,
        local: false,
        reason: None,
        state: "running".to_string(),
        runner_pid: None,
        exit_code: None,
        oom_killed: false,
        started_at: now_epoch(),
        finished_at: None,
        duration_secs: None,
        log_path: log_path.to_string_lossy().into_owned(),
    };
    save_run_meta(&meta)?;

    let exe = std::env::current_exe().context("failed to resolve current relevo binary path")?;
    let mut cmd = std::process::Command::new(exe);
    if let Some(cfg_path) = config_path {
        cmd.arg("--config").arg(cfg_path);
    }
    cmd.args([
        "run",
        "--kind",
        kind,
        "--dir",
        &meta.dir,
        "--internal-detached-id",
        &run_id,
    ]);
    for glob in extra_fetch {
        cmd.arg("--fetch").arg(glob);
    }
    if let Some(w) = where_override {
        cmd.arg("--where").arg(w);
    }
    cmd.arg("--").args(command);
    cmd.stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());

    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        // Start in its own session so the detached build outlives the caller's shell.
        unsafe {
            cmd.pre_exec(|| {
                libc::setsid();
                Ok(())
            });
        }
    }

    let child = cmd
        .spawn()
        .context("failed to spawn detached relevo runner")?;
    meta.runner_pid = Some(child.id());
    save_run_meta(&meta)?;
    Ok(meta)
}

/// Wait for a detached run `<id>` to complete, printing a periodic waiting lifeline so
/// coding agents know the build is still alive.
pub async fn wait_for_run(
    run_id: &str,
    timeout_secs: Option<u64>,
    summary: bool,
    json_output: bool,
) -> Result<(i32, RunResultOutput)> {
    let start = Instant::now();
    let mut last_lifeline = Instant::now();

    let meta = loop {
        let Some(mut m) = load_run_meta(run_id)? else {
            return Err(RelevoCliError::NotFound(format!("unknown run id '{run_id}'")).into());
        };

        if matches!(m.state.as_str(), "finished" | "cancelled" | "failed") {
            break m;
        }

        // If the background runner process died unexpectedly without writing final state.
        if let Some(pid) = m.runner_pid
            && !pid_is_alive(pid)
            && start.elapsed() > Duration::from_millis(500)
        {
            // Reload once in case it finished right before exiting.
            if let Some(fresh) = load_run_meta(run_id)?
                && matches!(fresh.state.as_str(), "finished" | "cancelled" | "failed")
            {
                break fresh;
            }
            m.state = "failed".to_string();
            m.exit_code = Some(1);
            m.finished_at = Some(now_epoch());
            let _ = save_run_meta(&m);
            break m;
        }

        if let Some(limit) = timeout_secs
            && start.elapsed() >= Duration::from_secs(limit)
        {
            let log_text = read_log_text(Path::new(&m.log_path), None).unwrap_or_default();
            let err_sum = extract_errors_and_failures(&log_text);
            let out = RunResultOutput {
                id: m.id,
                state: m.state,
                worker: m.worker.unwrap_or_else(|| "pending".to_string()),
                local: m.local,
                ticket: m.ticket,
                reason: m.reason.unwrap_or_else(|| "wait timed out".to_string()),
                exit_code: exit_code::TIMEOUT,
                oom_killed: m.oom_killed,
                duration_secs: start.elapsed().as_secs_f64(),
                log_path: m.log_path,
                errors: err_sum.errors,
                failed_tests: err_sum.failed_tests,
            };
            return Ok((exit_code::TIMEOUT, out));
        }

        let lifeline_secs = std::env::var("RELEVO_LIFELINE_SECS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(10)
            .max(1);
        if !json_output && last_lifeline.elapsed() >= Duration::from_secs(lifeline_secs) {
            let where_str = m.worker.as_deref().unwrap_or("assigning worker");
            let reason_str = m.reason.as_deref().unwrap_or("running");
            eprintln!(
                "[relevo] waiting for run {} on {} ({}, {}s elapsed)",
                m.id,
                where_str,
                reason_str,
                start.elapsed().as_secs()
            );
            last_lifeline = Instant::now();
        }

        tokio::time::sleep(Duration::from_millis(200)).await;
    };

    let log_text = read_log_text(Path::new(&meta.log_path), None).unwrap_or_default();
    let err_sum = extract_errors_and_failures(&log_text);
    let code = meta.exit_code.unwrap_or(1);
    let duration_secs = meta
        .duration_secs
        .unwrap_or_else(|| (now_epoch() - meta.started_at).max(0) as f64);

    let out = RunResultOutput {
        id: meta.id,
        state: meta.state,
        worker: meta.worker.unwrap_or_else(|| "local".to_string()),
        local: meta.local,
        ticket: meta.ticket,
        reason: meta.reason.unwrap_or_default(),
        exit_code: code,
        oom_killed: meta.oom_killed,
        duration_secs,
        log_path: meta.log_path,
        errors: err_sum.errors,
        failed_tests: err_sum.failed_tests,
    };

    if !summary && !json_output && !log_text.is_empty() {
        let mut stdout = std::io::stdout().lock();
        let _ = stdout.write_all(log_text.as_bytes());
        let _ = stdout.flush();
    } else if summary && !json_output {
        print!("{}", format_summary_text(&out));
    }

    Ok((code, out))
}

/// Read logs or extracted errors for a recorded/detached run `<id>`.
pub fn fetch_run_logs(
    run_id: &str,
    errors_only: bool,
    tail: Option<usize>,
) -> Result<serde_json::Value> {
    let Some(meta) = load_run_meta(run_id)? else {
        return Err(RelevoCliError::NotFound(format!("unknown run id '{run_id}'")).into());
    };
    let log_path = Path::new(&meta.log_path);
    let raw = if log_path.exists() {
        read_log_text(log_path, if errors_only { None } else { tail })?
    } else {
        String::new()
    };
    let summary = extract_errors_and_failures(&raw);
    Ok(serde_json::json!({
        "id": meta.id,
        "state": meta.state,
        "worker": meta.worker,
        "exit_code": meta.exit_code,
        "log_path": meta.log_path,
        "errors": summary.errors,
        "failed_tests": summary.failed_tests,
        "log": if errors_only { None } else { Some(raw) }
    }))
}

/// Cancel a running detached job both remotely (worker + coordinator) and locally.
pub async fn cancel_detached_run(cfg: &ClientConfig, run_id: &str) -> Result<RunMeta> {
    let Some(mut meta) = load_run_meta(run_id)? else {
        return Err(RelevoCliError::NotFound(format!("unknown run id '{run_id}'")).into());
    };

    // Best-effort remote cancellation via coordinator ticket lookup -> worker DELETE.
    if let Some(ticket) = meta.ticket.clone()
        && !meta.local
        && !cfg.token.is_empty()
        && let Ok(http) = build_client(cfg)
    {
        let base = cfg.coordinator_url.trim_end_matches('/');
        if let Ok(resp) = http
            .get(format!("{base}/v1/tickets/{ticket}"))
            .bearer_auth(&cfg.token)
            .timeout(Duration::from_secs(cfg.request_timeout_secs.max(3)))
            .send()
            .await
            && resp.status().is_success()
            && let Ok(p) = resp.json::<PlacementResponse>().await
            && let (Some(wurl), Some(jtok)) = (p.worker_url, p.job_token)
        {
            let _ = http
                .delete(format!(
                    "{}/v1/jobs/by-ticket/{}",
                    wurl.trim_end_matches('/'),
                    ticket
                ))
                .bearer_auth(&jtok)
                .timeout(Duration::from_secs(5))
                .send()
                .await;
        }
        let _ = http
            .delete(format!("{base}/v1/tickets/{ticket}"))
            .bearer_auth(&cfg.token)
            .timeout(Duration::from_secs(5))
            .send()
            .await;
    }

    // Terminate local detached runner process if still alive.
    #[cfg(unix)]
    if let Some(pid) = meta.runner_pid
        && pid_is_alive(pid)
    {
        unsafe {
            libc::kill(pid as libc::pid_t, libc::SIGTERM);
        }
    }

    if !matches!(meta.state.as_str(), "finished" | "cancelled") {
        meta.state = "cancelled".to_string();
        meta.exit_code = Some(exit_code::CANCELLED_TERM);
        meta.finished_at = Some(now_epoch());
        meta.duration_secs = Some((now_epoch() - meta.started_at).max(0) as f64);
        let _ = save_run_meta(&meta);
    }

    Ok(meta)
}

/// Fetch detailed placement explanation (`GET /v1/placements/{ticket_id}`).
pub async fn fetch_placement_explain(
    cfg: &ClientConfig,
    ticket_id: &str,
) -> Result<PlacementRecord> {
    let http = build_client(cfg)?;
    let url = format!(
        "{}/v1/placements/{}",
        cfg.coordinator_url.trim_end_matches('/'),
        ticket_id
    );
    let resp = http
        .get(&url)
        .bearer_auth(&cfg.token)
        .timeout(Duration::from_secs(cfg.request_timeout_secs.max(1)))
        .send()
        .await
        .map_err(|e| RelevoCliError::Unavailable(format!("coordinator unreachable: {e}")))?;

    if !resp.status().is_success() {
        return Err(map_status_error(
            resp.status(),
            &format!("explain placement '{ticket_id}'"),
        ));
    }
    resp.json::<PlacementRecord>()
        .await
        .context("invalid placement record JSON")
}

/// Format a clear, concrete explanation of why a placement chose its worker.
pub fn format_explain_text(p: &PlacementRecord) -> String {
    let mut s = String::new();
    s.push_str(&format!("Ticket: {}\n", p.id));
    s.push_str(&format!(
        "Job: kind={} repo={} tasks={}\n",
        p.kind,
        p.repo,
        p.tasks.join(" ")
    ));
    s.push_str(&format!(
        "Choice: {} (local={}, policy={}, warm={}, expected_peak={}MB)\n",
        p.chosen_worker,
        p.local,
        p.policy.as_str(),
        p.warm,
        p.expected_peak_mb
    ));
    s.push_str(&format!("Reason: {}\n", p.reason));
    if let Some(admission) = &p.admission {
        s.push_str(&format!("Admission: {admission}\n"));
    }
    if let Some(failure) = &p.failure {
        s.push_str(&format!(
            "Failure: {} could not start the job: {failure}\n",
            p.chosen_worker
        ));
    }
    s.push_str(&format!(
        "Outcome: status={} exit={} actual_secs={} actual_peak_mb={}{}\n",
        p.status,
        p.exit_code
            .map(|c| c.to_string())
            .unwrap_or_else(|| "-".to_string()),
        p.actual_seconds
            .map(|d| format!("{d:.2}s"))
            .unwrap_or_else(|| "-".to_string()),
        p.actual_peak_mb
            .map(|m| m.to_string())
            .unwrap_or_else(|| "-".to_string()),
        if p.cap_killed {
            " (killed at its memory cap)"
        } else if p.oom_killed && p.local {
            " (OOM-killed by its unit's memory limit, a limit above it or the machine running out)"
        } else if p.oom_killed {
            " (OOM-killed by a memory limit above its cap or the machine running out)"
        } else {
            ""
        }
    ));
    s.push_str("Candidates:\n");
    if p.candidates.is_empty() {
        s.push_str("  (none)\n");
    } else {
        for c in &p.candidates {
            let marker = if c.worker == p.chosen_worker {
                "*"
            } else {
                " "
            };
            let lr = if c.last_resort { " last_resort" } else { "" };
            if c.eligible {
                s.push_str(&format!(
                    " {marker} {:<16} prio={:<4}{} now={:<5} warm={:<5} finish={:.1}s (wait={:.1}s up={:.1}s dur={:.1}s x{:.2})\n",
                    c.worker,
                    c.priority,
                    lr,
                    c.can_run_now,
                    c.warm,
                    c.finish_secs,
                    c.wait_secs,
                    c.upload_secs,
                    c.duration_secs,
                    c.contention
                ));
            } else {
                s.push_str(&format!(
                    " {marker} {:<16} prio={:<4}{} INELIGIBLE ({})\n",
                    c.worker,
                    c.priority,
                    lr,
                    c.reject_reason.as_deref().unwrap_or("unknown")
                ));
            }
        }
    }
    s
}

fn require_admin_token(cfg: &ClientConfig) -> Result<&str> {
    if cfg.admin_token.trim().is_empty() {
        return Err(RelevoCliError::Auth(
            "admin token not set (set RELEVO_ADMIN_TOKEN or admin_token in config)".to_string(),
        )
        .into());
    }
    Ok(cfg.admin_token.trim())
}

pub async fn admin_get_config(cfg: &ClientConfig) -> Result<AdminConfigResponse> {
    let tok = require_admin_token(cfg)?;
    let http = build_client(cfg)?;
    let url = format!(
        "{}/v1/admin/config",
        cfg.coordinator_url.trim_end_matches('/')
    );
    let resp = http
        .get(&url)
        .bearer_auth(tok)
        .timeout(Duration::from_secs(cfg.request_timeout_secs.max(1)))
        .send()
        .await
        .map_err(|e| RelevoCliError::Unavailable(format!("coordinator unreachable: {e}")))?;
    if !resp.status().is_success() {
        return Err(map_status_error(resp.status(), "admin config"));
    }
    resp.json::<AdminConfigResponse>()
        .await
        .context("invalid admin config JSON")
}

pub async fn admin_upsert_worker(
    cfg: &ClientConfig,
    worker: &CoordinatorWorkerConfig,
) -> Result<()> {
    let tok = require_admin_token(cfg)?;
    let http = build_client(cfg)?;
    let url = format!(
        "{}/v1/admin/workers",
        cfg.coordinator_url.trim_end_matches('/')
    );
    let resp = http
        .post(&url)
        .bearer_auth(tok)
        .timeout(Duration::from_secs(cfg.request_timeout_secs.max(1)))
        .json(worker)
        .send()
        .await
        .map_err(|e| RelevoCliError::Unavailable(format!("coordinator unreachable: {e}")))?;
    if !resp.status().is_success() {
        return Err(map_status_error(resp.status(), "admin upsert worker"));
    }
    Ok(())
}

pub async fn admin_delete_worker(cfg: &ClientConfig, tenant: &str, name: &str) -> Result<()> {
    let tok = require_admin_token(cfg)?;
    let http = build_client(cfg)?;
    let url = format!(
        "{}/v1/admin/workers/{}/{}",
        cfg.coordinator_url.trim_end_matches('/'),
        tenant,
        name
    );
    let resp = http
        .delete(&url)
        .bearer_auth(tok)
        .timeout(Duration::from_secs(cfg.request_timeout_secs.max(1)))
        .send()
        .await
        .map_err(|e| RelevoCliError::Unavailable(format!("coordinator unreachable: {e}")))?;
    if !resp.status().is_success() {
        return Err(map_status_error(resp.status(), "admin delete worker"));
    }
    Ok(())
}

/// Pause a worker or a machine, or with `resume` end its pause. Returns the names of the
/// workers paused.
pub async fn admin_pause(
    cfg: &ClientConfig,
    name: &str,
    reason: Option<&str>,
    resume: bool,
) -> Result<Vec<String>> {
    let tok = require_admin_token(cfg)?;
    let http = build_client(cfg)?;
    let base = format!(
        "{}/v1/admin/pauses",
        cfg.coordinator_url.trim_end_matches('/')
    );
    let request = if resume {
        http.delete(format!("{base}/{name}"))
    } else {
        http.post(&base).json(&AdminPauseRequest {
            name: name.to_string(),
            reason: reason.map(str::to_string),
        })
    };
    let resp = request
        .bearer_auth(tok)
        .timeout(Duration::from_secs(cfg.request_timeout_secs.max(1)))
        .send()
        .await
        .map_err(|e| RelevoCliError::Unavailable(format!("coordinator unreachable: {e}")))?;
    if !resp.status().is_success() {
        let what = if resume {
            "no pause by that name"
        } else {
            "no worker or machine by that name"
        };
        return Err(map_status_error(resp.status(), what));
    }
    let answer: serde_json::Value = resp.json().await.context("invalid pause response")?;
    let names = answer["workers"].as_array().cloned().unwrap_or_default();
    Ok(names
        .iter()
        .filter_map(|n| n.as_str().map(str::to_string))
        .collect())
}

pub async fn admin_mutate_tenant_key(
    cfg: &ClientConfig,
    tenant: &str,
    token_hash: &str,
    client_worker: Option<&str>,
    revoke: bool,
) -> Result<serde_json::Value> {
    let tok = require_admin_token(cfg)?;
    let http = build_client(cfg)?;
    let url = format!(
        "{}/v1/admin/tenants/{}/keys",
        cfg.coordinator_url.trim_end_matches('/'),
        tenant
    );
    let builder = if revoke {
        http.delete(&url)
    } else {
        http.post(&url)
    };
    let resp = builder
        .bearer_auth(tok)
        .timeout(Duration::from_secs(cfg.request_timeout_secs.max(1)))
        .json(&AdminTenantKeyRequest {
            token_hash: token_hash.to_string(),
            client_worker: client_worker.map(str::to_string),
        })
        .send()
        .await
        .map_err(|e| RelevoCliError::Unavailable(format!("coordinator unreachable: {e}")))?;
    if !resp.status().is_success() {
        return Err(map_status_error(resp.status(), "admin tenant key"));
    }
    resp.json::<serde_json::Value>()
        .await
        .context("invalid admin key response")
}

/// Helper to append raw bytes into an active run log file.
pub fn append_log_bytes(path: &Path, bytes: &[u8]) {
    if let Ok(mut f) = OpenOptions::new().create(true).append(true).open(path) {
        let _ = f.write_all(bytes);
    }
}

/// Remove a stale run directory if needed (used in tests).
#[allow(dead_code)]
pub fn remove_run_dir(run_id: &str) {
    if let Ok(d) = crate::runs::run_dir(run_id) {
        let _ = fs::remove_dir_all(d);
    }
}
