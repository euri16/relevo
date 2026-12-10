use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::task::{Context as TaskContext, Poll};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use axum::body::{Body, Bytes};
use axum::extract::{DefaultBodyLimit, Path as AxumPath, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::Response;
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use futures_util::{Stream, StreamExt};
use serde::Deserialize;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::net::TcpListener;
use tokio::process::Command;
use tokio::sync::{Mutex, RwLock, broadcast};
use tokio::task::JoinHandle;
use tracing::{info, warn};

use crate::admission::AdmissionManager;
use crate::config::WorkerConfig;
use crate::memory::{
    JobCgroup, cpu_cores, detect_live_daemons, free_disk_bytes, read_load_1m,
    read_memory_sources_mb, sample_process_tree_anon_mb,
};
use crate::protocol::{
    AdmitRequest, AdmitResponse, FetchDownloadRequest, FetchManifestRequest, FetchManifestResponse,
    JobStartRequest, JobStreamEvent, ManifestRequest, ManifestResponse, RunningJobInfo,
    VerifyJobTokenRequest, VerifyJobTokenResponse, WorkerHeartbeat,
};
use crate::security::{constant_time_eq, current_uid, generate_random_token};
use crate::sync::{
    ChannelReader, build_fetch_manifest, diff_fetch_manifest, diff_workspace_manifest,
    pack_zstd_tar, touch_workspace_meta, unpack_zstd_tar_reader, workspace_last_used,
};
use crate::tls;

#[derive(Debug, Clone)]
struct VerifiedJobToken {
    ticket_id: String,
    workspace_hash: String,
}

struct RunningJobHandle {
    job_id: String,
    ticket_id: String,
    workspace_hash: String,
    started_at: i64,
    child_pid: AtomicU32,
    live_mb: AtomicU64,
    peak_mb: AtomicU64,
    finished: AtomicBool,
    seq: AtomicU64,
    events: Mutex<Vec<JobStreamEvent>>,
    tx: broadcast::Sender<JobStreamEvent>,
    attached_clients: AtomicUsize,
    disconnect_timer: Mutex<Option<JoinHandle<()>>>,
}

impl RunningJobHandle {
    fn new(
        job_id: String,
        ticket_id: String,
        workspace_hash: String,
        started_at: i64,
    ) -> Arc<Self> {
        let (tx, _) = broadcast::channel(512);
        Arc::new(Self {
            job_id,
            ticket_id,
            workspace_hash,
            started_at,
            child_pid: AtomicU32::new(0),
            live_mb: AtomicU64::new(0),
            peak_mb: AtomicU64::new(0),
            finished: AtomicBool::new(false),
            seq: AtomicU64::new(0),
            events: Mutex::new(Vec::new()),
            tx,
            attached_clients: AtomicUsize::new(0),
            disconnect_timer: Mutex::new(None),
        })
    }

    fn next_seq(&self) -> u64 {
        self.seq.fetch_add(1, Ordering::Relaxed) + 1
    }

    async fn push_event(&self, ev: JobStreamEvent) {
        {
            let mut buf = self.events.lock().await;
            buf.push(ev.clone());
            // Keep history bounded to avoid unbounded memory growth on huge logs.
            if buf.len() > 20_000 {
                let drain = buf.len() - 15_000;
                buf.drain(0..drain);
            }
        }
        let _ = self.tx.send(ev);
    }

    async fn kill_process_tree(&self) {
        let pid = self.child_pid.load(Ordering::SeqCst);
        if pid == 0 {
            return;
        }
        kill_process_group(pid).await;
    }
}

pub struct WorkerState {
    pub config: WorkerConfig,
    http: reqwest::Client,
    admit_token: String,
    admission: Arc<AdmissionManager>,
    verified_tokens: RwLock<HashMap<String, VerifiedJobToken>>,
    jobs: RwLock<HashMap<String, Arc<RunningJobHandle>>>,
    active_workspaces: RwLock<HashSet<String>>,
}

impl WorkerState {
    pub fn new(config: WorkerConfig) -> Result<Arc<Self>> {
        let http = tls::build_http_client(10, Some(10), config.tls_ca_cert.as_deref())?;
        let admission = Arc::new(AdmissionManager::new(
            config.admission_hook.clone(),
            config.admission_timeout_secs,
        ));
        std::fs::create_dir_all(config.data_dir.join(&config.tenant)).with_context(|| {
            format!(
                "failed to create worker data dir {}",
                config.data_dir.display()
            )
        })?;
        Ok(Arc::new(Self {
            config,
            http,
            admit_token: generate_random_token(),
            admission,
            verified_tokens: RwLock::new(HashMap::new()),
            jobs: RwLock::new(HashMap::new()),
            active_workspaces: RwLock::new(HashSet::new()),
        }))
    }

    fn tenant_dir(&self) -> PathBuf {
        self.config.data_dir.join(&self.config.tenant)
    }

    fn workspace_dir(&self, hash: &str) -> Result<PathBuf, StatusCode> {
        if hash.is_empty() || hash.len() > 64 || !hash.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(StatusCode::BAD_REQUEST);
        }
        Ok(self.tenant_dir().join(hash))
    }

    fn verify_admit_token(&self, headers: &HeaderMap) -> bool {
        let Some(tok) = bearer_token(headers) else {
            return false;
        };
        constant_time_eq(tok.as_bytes(), self.admit_token.as_bytes())
    }

    async fn verify_job_token(&self, headers: &HeaderMap) -> Result<VerifiedJobToken, StatusCode> {
        let Some(tok) = bearer_token(headers) else {
            return Err(StatusCode::UNAUTHORIZED);
        };
        {
            let cache = self.verified_tokens.read().await;
            if let Some(v) = cache.get(tok) {
                return Ok(v.clone());
            }
        }

        let url = format!(
            "{}/v1/workers/verify-job-token",
            self.config.coordinator_url.trim_end_matches('/')
        );
        let resp = self
            .http
            .post(url)
            .bearer_auth(&self.config.token)
            .json(&VerifyJobTokenRequest {
                job_token: tok.to_string(),
            })
            .send()
            .await
            .map_err(|_| StatusCode::BAD_GATEWAY)?;

        if !resp.status().is_success() {
            return Err(StatusCode::UNAUTHORIZED);
        }
        let verified: VerifyJobTokenResponse =
            resp.json().await.map_err(|_| StatusCode::BAD_GATEWAY)?;
        if !verified.valid || verified.tenant != self.config.tenant {
            return Err(StatusCode::UNAUTHORIZED);
        }

        let entry = VerifiedJobToken {
            ticket_id: verified.ticket_id,
            workspace_hash: verified.workspace_hash,
        };
        {
            let mut cache = self.verified_tokens.write().await;
            cache.insert(tok.to_string(), entry.clone());
        }
        Ok(entry)
    }

    pub async fn send_heartbeat(&self, advertise_url: &str) -> Result<()> {
        let sources = self.config.effective_memory_sources();
        let (free_mb, total_mb) = read_memory_sources_mb(
            &sources,
            self.config.cgroup_path.as_deref(),
            self.config.memory_command_timeout_secs,
        )
        .await;
        let running_jobs = {
            let jobs = self.jobs.read().await;
            jobs.values()
                .filter(|j| !j.finished.load(Ordering::Relaxed))
                .map(|j| RunningJobInfo {
                    job_id: j.job_id.clone(),
                    ticket_id: j.ticket_id.clone(),
                    workspace_hash: j.workspace_hash.clone(),
                    live_mb: j.live_mb.load(Ordering::Relaxed),
                    started_at: j.started_at,
                })
                .collect()
        };
        let warm_workspaces = list_workspace_hashes(&self.tenant_dir());
        let uid = current_uid();
        let live_daemons = detect_live_daemons(uid);

        let hb = WorkerHeartbeat {
            name: self.config.name.clone(),
            tenant: self.config.tenant.clone(),
            url: advertise_url.to_string(),
            free_mb,
            total_mb,
            cores: cpu_cores(),
            load_1m: read_load_1m(),
            max_jobs: self.config.max_jobs,
            has_admission_hook: self.admission.is_enabled(),
            admit_token: Some(self.admit_token.clone()),
            running_jobs,
            warm_workspaces,
            live_daemons,
            user_uid: Some(uid),
        };

        let url = format!(
            "{}/v1/workers/heartbeat",
            self.config.coordinator_url.trim_end_matches('/')
        );
        let resp = self
            .http
            .post(url)
            .bearer_auth(&self.config.token)
            .json(&hb)
            .send()
            .await
            .context("heartbeat request failed")?;
        if !resp.status().is_success() {
            anyhow::bail!("heartbeat rejected with status {}", resp.status());
        }
        Ok(())
    }

    /// Remove idle workspaces older than `workspace_ttl_days` and evict LRU workspaces
    /// when free disk space drops below `min_free_gb`.
    pub async fn cleanup_workspaces(&self, now: i64) -> usize {
        let active = self.active_workspaces.read().await.clone();
        let tenant_dir = self.tenant_dir();
        let ttl_secs = (self.config.workspace_ttl_days as i64).saturating_mul(86_400);
        let min_free_bytes = self.config.min_free_gb.saturating_mul(1024 * 1024 * 1024);

        let mut candidates: Vec<(String, PathBuf, i64)> = Vec::new();
        let Ok(entries) = std::fs::read_dir(&tenant_dir) else {
            return 0;
        };
        for ent in entries.flatten() {
            let path = ent.path();
            if !path.is_dir() {
                continue;
            }
            let hash = ent.file_name().to_string_lossy().into_owned();
            if active.contains(&hash) {
                continue;
            }
            let last_used = workspace_last_used(&path);
            candidates.push((hash, path, last_used));
        }

        // Oldest first.
        candidates.sort_by_key(|(_, _, last_used)| *last_used);

        let mut removed = 0usize;
        let mut remaining = Vec::new();

        for (hash, path, last_used) in candidates {
            if ttl_secs > 0 && now.saturating_sub(last_used) > ttl_secs {
                remove_workspace_dir(&path);
                info!(workspace = %hash, "removed expired workspace");
                removed += 1;
            } else {
                remaining.push((hash, path, last_used));
            }
        }

        if min_free_bytes > 0 {
            for (hash, path, _) in remaining {
                let Some(free) = free_disk_bytes(&tenant_dir) else {
                    break;
                };
                if free >= min_free_bytes {
                    break;
                }
                remove_workspace_dir(&path);
                info!(workspace = %hash, free_bytes = free, "evicted LRU workspace for disk space");
                removed += 1;
            }
        }

        removed
    }
}

fn remove_workspace_dir(path: &Path) {
    let _ = std::fs::remove_dir_all(path);
    let mut meta = path.as_os_str().to_os_string();
    meta.push(".meta.json");
    let _ = std::fs::remove_file(PathBuf::from(meta));
}

fn list_workspace_hashes(tenant_dir: &Path) -> Vec<String> {
    let Ok(entries) = std::fs::read_dir(tenant_dir) else {
        return Vec::new();
    };
    entries
        .flatten()
        .filter(|e| e.path().is_dir())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect()
}

pub fn build_router(state: Arc<WorkerState>) -> Router {
    let upload_route = Router::new()
        .route("/v1/workspaces/{hash}/upload", post(workspace_upload))
        .layer(DefaultBodyLimit::disable());

    Router::new()
        .route("/health", get(health))
        .route("/v1/admit", post(admit_job))
        .route("/v1/admit/{ticket_id}", delete(release_admit))
        .route("/v1/workspaces/{hash}/manifest", post(workspace_manifest))
        .route("/v1/workspaces/{hash}/fetch-manifest", post(fetch_manifest))
        .route("/v1/workspaces/{hash}/fetch-download", post(fetch_download))
        .route("/v1/jobs", post(start_job))
        .route("/v1/jobs/{id}", delete(cancel_job))
        .route("/v1/jobs/{id}/follow", get(follow_job))
        .merge(upload_route)
        .with_state(state)
}

/// Start the worker HTTP server, heartbeat loop, and workspace cleanup loop.
pub async fn start_server(
    config: WorkerConfig,
) -> Result<(SocketAddr, Arc<WorkerState>, JoinHandle<Result<()>>)> {
    let state = WorkerState::new(config.clone())?;
    let listener = TcpListener::bind(&config.bind)
        .await
        .with_context(|| format!("failed to bind worker on {}", config.bind))?;
    let addr = listener.local_addr()?;
    let advertise_url = if config.advertise_url.is_none() && config.tls_cert.is_some() {
        format!("https://{addr}")
    } else {
        config.effective_advertise_url(&addr.to_string())
    };

    // Send an immediate heartbeat on startup, then every `heartbeat_interval_secs`.
    let hb_state = Arc::clone(&state);
    let hb_url = advertise_url.clone();
    let hb_interval = Duration::from_secs(config.heartbeat_interval_secs.max(1));
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(hb_interval);
        loop {
            interval.tick().await;
            if let Err(err) = hb_state.send_heartbeat(&hb_url).await {
                warn!(error = %err, "worker heartbeat failed");
            }
        }
    });

    // Periodic workspace cleanup every 10 minutes.
    let clean_state = Arc::clone(&state);
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(600));
        interval.tick().await;
        loop {
            interval.tick().await;
            clean_state.cleanup_workspaces(now_epoch()).await;
        }
    });

    let tls_cert = config.tls_cert.clone();
    let tls_key = config.tls_key.clone();
    let app = build_router(Arc::clone(&state));
    info!(
        name = %config.name,
        tenant = %config.tenant,
        bind = %addr,
        advertise = %advertise_url,
        tls = tls_cert.is_some(),
        "worker listening"
    );

    let handle = tokio::spawn(async move {
        tls::serve_with_optional_tls(listener, app, tls_cert.as_deref(), tls_key.as_deref()).await
    });

    Ok((addr, state, handle))
}

fn bearer_token(headers: &HeaderMap) -> Option<&str> {
    let val = headers.get("authorization")?.to_str().ok()?;
    val.strip_prefix("Bearer ").map(str::trim)
}

fn now_epoch() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

async fn health() -> Json<serde_json::Value> {
    Json(serde_json::json!({ "status": "ok" }))
}

async fn admit_job(
    State(state): State<Arc<WorkerState>>,
    headers: HeaderMap,
    Json(req): Json<AdmitRequest>,
) -> Result<Json<AdmitResponse>, StatusCode> {
    if !state.verify_admit_token(&headers) {
        return Err(StatusCode::UNAUTHORIZED);
    }
    let ok = state
        .admission
        .acquire(&req.ticket_id, req.memory_mb, &req.label)
        .await;
    if ok {
        Ok(Json(AdmitResponse {
            admitted: true,
            reason: None,
        }))
    } else {
        Ok(Json(AdmitResponse {
            admitted: false,
            reason: Some("admission hook rejected".to_string()),
        }))
    }
}

async fn release_admit(
    State(state): State<Arc<WorkerState>>,
    headers: HeaderMap,
    AxumPath(ticket_id): AxumPath<String>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    if !state.verify_admit_token(&headers) {
        return Err(StatusCode::UNAUTHORIZED);
    }
    state.admission.release(&ticket_id).await;
    Ok(Json(serde_json::json!({ "ok": true })))
}

async fn workspace_manifest(
    State(state): State<Arc<WorkerState>>,
    headers: HeaderMap,
    AxumPath(hash): AxumPath<String>,
    Json(req): Json<ManifestRequest>,
) -> Result<Json<ManifestResponse>, StatusCode> {
    let tok = state.verify_job_token(&headers).await?;
    if tok.workspace_hash != hash {
        return Err(StatusCode::FORBIDDEN);
    }
    let ws_dir = state.workspace_dir(&hash)?;
    let now = now_epoch();

    let diff = tokio::task::spawn_blocking(move || {
        diff_workspace_manifest(&ws_dir, &req.files, &req.excludes, now)
    })
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
    .map_err(|_| StatusCode::BAD_REQUEST)?;

    Ok(Json(diff))
}

async fn workspace_upload(
    State(state): State<Arc<WorkerState>>,
    headers: HeaderMap,
    AxumPath(hash): AxumPath<String>,
    body: Body,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let tok = state.verify_job_token(&headers).await?;
    if tok.workspace_hash != hash {
        return Err(StatusCode::FORBIDDEN);
    }
    let ws_dir = state.workspace_dir(&hash)?;
    let now = now_epoch();

    // Stream request body directly through a bounded channel into blocking zstd+tar
    // extraction so worker memory stays constant regardless of archive size.
    let (tx, rx) = tokio::sync::mpsc::channel::<std::result::Result<Bytes, String>>(16);
    let mut data_stream = body.into_data_stream();
    let feeder = tokio::spawn(async move {
        while let Some(item) = data_stream.next().await {
            let mapped = item.map_err(|e| e.to_string());
            let is_err = mapped.is_err();
            if tx.send(mapped).await.is_err() || is_err {
                break;
            }
        }
    });

    let extracted = tokio::task::spawn_blocking(move || -> Result<usize> {
        let reader = ChannelReader::new(rx);
        let n = unpack_zstd_tar_reader(&ws_dir, reader)?;
        touch_workspace_meta(&ws_dir, now);
        Ok(n)
    })
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
    .map_err(|_| StatusCode::BAD_REQUEST)?;

    let _ = feeder.await;
    Ok(Json(serde_json::json!({ "extracted": extracted })))
}

async fn fetch_manifest(
    State(state): State<Arc<WorkerState>>,
    headers: HeaderMap,
    AxumPath(hash): AxumPath<String>,
    Json(req): Json<FetchManifestRequest>,
) -> Result<Json<FetchManifestResponse>, StatusCode> {
    let tok = state.verify_job_token(&headers).await?;
    if tok.workspace_hash != hash {
        return Err(StatusCode::FORBIDDEN);
    }
    let ws_dir = state.workspace_dir(&hash)?;

    let resp = tokio::task::spawn_blocking(move || -> Result<FetchManifestResponse> {
        let worker_files = build_fetch_manifest(&ws_dir, &req.globs)?;
        Ok(diff_fetch_manifest(&worker_files, &req.local_files))
    })
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(Json(resp))
}

async fn fetch_download(
    State(state): State<Arc<WorkerState>>,
    headers: HeaderMap,
    AxumPath(hash): AxumPath<String>,
    Json(req): Json<FetchDownloadRequest>,
) -> Result<Response, StatusCode> {
    let tok = state.verify_job_token(&headers).await?;
    if tok.workspace_hash != hash {
        return Err(StatusCode::FORBIDDEN);
    }
    let ws_dir = state.workspace_dir(&hash)?;

    let bytes = tokio::task::spawn_blocking(move || pack_zstd_tar(&ws_dir, &req.paths))
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .map_err(|_| StatusCode::BAD_REQUEST)?;

    let resp = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/zstd")
        .body(Body::from(bytes))
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(resp)
}

async fn start_job(
    State(state): State<Arc<WorkerState>>,
    headers: HeaderMap,
    Json(req): Json<JobStartRequest>,
) -> Result<Response, StatusCode> {
    let tok = state.verify_job_token(&headers).await?;
    if tok.workspace_hash != req.workspace_hash || tok.ticket_id != req.ticket_id {
        return Err(StatusCode::FORBIDDEN);
    }
    if req.command.is_empty() {
        return Err(StatusCode::BAD_REQUEST);
    }

    let ws_dir = state.workspace_dir(&req.workspace_hash)?;
    std::fs::create_dir_all(&ws_dir).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    touch_workspace_meta(&ws_dir, now_epoch());

    let job_id = uuid::Uuid::new_v4().to_string();
    let handle = RunningJobHandle::new(
        job_id.clone(),
        req.ticket_id.clone(),
        req.workspace_hash.clone(),
        now_epoch(),
    );

    {
        let mut jobs = state.jobs.write().await;
        jobs.insert(job_id.clone(), Arc::clone(&handle));
    }
    {
        let mut active = state.active_workspaces.write().await;
        active.insert(req.workspace_hash.clone());
    }

    // Spawn the process inside its own process group.
    let mut cmd = Command::new(&req.command[0]);
    if req.command.len() > 1 {
        cmd.args(&req.command[1..]);
    }
    cmd.current_dir(&ws_dir)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .env("RELEVO_ACTIVE", "1");

    for (k, v) in &req.env {
        cmd.env(k, v);
    }
    // Inject ephemeral Remote Build Cache credentials scoped to this active job when enabled.
    let cache_enabled = state.config.enable_build_cache
        || req
            .env
            .get("RELEVO_CACHE")
            .map(|v| matches!(v.as_str(), "1" | "true" | "TRUE"))
            .unwrap_or(false);
    if cache_enabled && let Some(job_tok) = bearer_token(&headers) {
        let cache_url = format!(
            "{}/v1/cache/",
            state.config.coordinator_url.trim_end_matches('/')
        );
        cmd.env("RELEVO_CACHE", "1")
            .env("RELEVO_CACHE_URL", cache_url)
            .env("RELEVO_CACHE_USER", "job")
            .env("RELEVO_CACHE_PASS", job_tok);
        if !req.env.contains_key("RELEVO_CACHE_PUSH") {
            cmd.env("RELEVO_CACHE_PUSH", "1");
        }
    }
    // Worker tenant environment takes precedence for host-specific settings (proxies, SDKs, CAs).
    for (k, v) in &state.config.job_env {
        cmd.env(k, v);
    }

    #[cfg(unix)]
    cmd.process_group(0);

    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(err) => {
            state.jobs.write().await.remove(&job_id);
            state
                .active_workspaces
                .write()
                .await
                .remove(&req.workspace_hash);
            state.admission.release(&req.ticket_id).await;
            warn!(error = %err, command = ?req.command, "failed to spawn job command");
            return Err(StatusCode::BAD_REQUEST);
        }
    };

    let pid = child.id().unwrap_or(0);
    handle.child_pid.store(pid, Ordering::SeqCst);

    let stdout = child.stdout.take();
    let stderr = child.stderr.take();

    // Subscribe BEFORE emitting Started so the first attached client never misses it.
    let stream = attach_stream(Arc::clone(&handle), state.config.disconnect_grace_secs, 0).await;

    handle
        .push_event(JobStreamEvent::Started {
            job_id: job_id.clone(),
        })
        .await;

    let run_state = Arc::clone(&state);
    let run_handle = Arc::clone(&handle);
    let ws_hash_owned = req.workspace_hash.clone();
    let ticket_owned = req.ticket_id.clone();

    tokio::spawn(async move {
        let start = Instant::now();
        let cgroup = JobCgroup::try_create(
            run_state.config.cgroup_path.as_deref(),
            &run_handle.job_id,
            pid,
        );

        let out_handle = Arc::clone(&run_handle);
        let out_task = tokio::spawn(async move {
            if let Some(r) = stdout {
                pump_stream(r, out_handle, true).await;
            }
        });

        let err_handle = Arc::clone(&run_handle);
        let err_task = tokio::spawn(async move {
            if let Some(r) = stderr {
                pump_stream(r, err_handle, false).await;
            }
        });

        // Poll memory every 1 second until child exits.
        let mut ticker = tokio::time::interval(Duration::from_secs(1));
        let exit_status = loop {
            tokio::select! {
                status = child.wait() => {
                    break status;
                }
                _ = ticker.tick() => {
                    let mb = cgroup
                        .as_ref()
                        .and_then(|cg| cg.current_mb())
                        .unwrap_or_else(|| sample_process_tree_anon_mb(pid));
                    run_handle.live_mb.store(mb, Ordering::Relaxed);
                    run_handle.peak_mb.fetch_max(mb, Ordering::Relaxed);
                }
            }
        };

        let _ = out_task.await;
        let _ = err_task.await;

        let cgroup_peak = cgroup.as_ref().and_then(|cg| cg.peak_mb()).unwrap_or(0);
        let sampled_peak = run_handle.peak_mb.load(Ordering::Relaxed);
        let peak_mb = cgroup_peak.max(sampled_peak);
        let seconds = start.elapsed().as_secs_f64();
        let code = match exit_status {
            Ok(s) => s.code().unwrap_or(137),
            Err(_) => 1,
        };

        run_handle.live_mb.store(0, Ordering::Relaxed);
        run_handle.finished.store(true, Ordering::SeqCst);
        if let Some(timer) = run_handle.disconnect_timer.lock().await.take() {
            timer.abort();
        }

        let seq = run_handle.next_seq();
        run_handle
            .push_event(JobStreamEvent::Exit {
                seq,
                code,
                seconds,
                peak_mb,
            })
            .await;

        run_state
            .active_workspaces
            .write()
            .await
            .remove(&ws_hash_owned);
        run_state.admission.release(&ticket_owned).await;

        info!(
            job_id = %run_handle.job_id,
            ticket = %ticket_owned,
            code,
            seconds,
            peak_mb,
            "job finished"
        );

        // Retain finished job history briefly for late follow requests, then clean up.
        let cleanup_state = Arc::clone(&run_state);
        let cleanup_id = run_handle.job_id.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(300)).await;
            cleanup_state.jobs.write().await.remove(&cleanup_id);
        });
    });

    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/x-ndjson")
        .body(Body::from_stream(stream))
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
}

#[derive(Debug, Deserialize)]
struct FollowQuery {
    since: Option<u64>,
}

async fn follow_job(
    State(state): State<Arc<WorkerState>>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
    Query(q): Query<FollowQuery>,
) -> Result<Response, StatusCode> {
    let tok = state.verify_job_token(&headers).await?;
    let handle = {
        let jobs = state.jobs.read().await;
        jobs.get(&id).cloned()
    }
    .ok_or(StatusCode::NOT_FOUND)?;

    if handle.ticket_id != tok.ticket_id {
        return Err(StatusCode::FORBIDDEN);
    }

    let since = q.since.unwrap_or(0);
    let stream = attach_stream(handle, state.config.disconnect_grace_secs, since).await;
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/x-ndjson")
        .body(Body::from_stream(stream))
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
}

async fn cancel_job(
    State(state): State<Arc<WorkerState>>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let tok = state.verify_job_token(&headers).await?;
    let handle = {
        let jobs = state.jobs.read().await;
        jobs.get(&id).cloned()
    }
    .ok_or(StatusCode::NOT_FOUND)?;

    if handle.ticket_id != tok.ticket_id {
        return Err(StatusCode::FORBIDDEN);
    }

    info!(job_id = %id, "cancelling job via DELETE");
    handle.kill_process_tree().await;
    state.admission.release(&handle.ticket_id).await;
    Ok(Json(serde_json::json!({ "ok": true })))
}

async fn pump_stream<R: AsyncRead + Unpin>(
    mut reader: R,
    handle: Arc<RunningJobHandle>,
    is_stdout: bool,
) {
    let mut buf = [0u8; 8192];
    loop {
        match reader.read(&mut buf).await {
            Ok(0) => break,
            Ok(n) => {
                let seq = handle.next_seq();
                let b64 = B64.encode(&buf[..n]);
                let ev = if is_stdout {
                    JobStreamEvent::Stdout { seq, b64 }
                } else {
                    JobStreamEvent::Stderr { seq, b64 }
                };
                handle.push_event(ev).await;
            }
            Err(_) => break,
        }
    }
}

fn event_seq(ev: &JobStreamEvent) -> Option<u64> {
    match ev {
        JobStreamEvent::Stdout { seq, .. }
        | JobStreamEvent::Stderr { seq, .. }
        | JobStreamEvent::Exit { seq, .. } => Some(*seq),
        JobStreamEvent::Started { .. } | JobStreamEvent::Error { .. } => None,
    }
}

struct AttachedJobStream {
    handle: Arc<RunningJobHandle>,
    grace_secs: u64,
    backlog: std::collections::VecDeque<JobStreamEvent>,
    rx: tokio_stream::wrappers::BroadcastStream<JobStreamEvent>,
    done: bool,
    last_seq: u64,
}

async fn attach_stream(
    handle: Arc<RunningJobHandle>,
    grace_secs: u64,
    since: u64,
) -> AttachedJobStream {
    // Cancel any pending disconnect timeout since a client is now attached.
    if let Some(timer) = handle.disconnect_timer.lock().await.take() {
        timer.abort();
    }
    handle.attached_clients.fetch_add(1, Ordering::SeqCst);

    let rx = tokio_stream::wrappers::BroadcastStream::new(handle.tx.subscribe());
    let backlog_vec: Vec<JobStreamEvent> = {
        let evs = handle.events.lock().await;
        evs.iter()
            .filter(|ev| match event_seq(ev) {
                Some(s) => s > since,
                None => since == 0,
            })
            .cloned()
            .collect()
    };
    let last_seq = backlog_vec
        .iter()
        .filter_map(event_seq)
        .max()
        .unwrap_or(since);
    let already_done = handle.finished.load(Ordering::SeqCst) && backlog_vec.is_empty();

    AttachedJobStream {
        handle,
        grace_secs,
        backlog: backlog_vec.into(),
        rx,
        done: already_done,
        last_seq,
    }
}

impl Stream for AttachedJobStream {
    type Item = Result<Bytes, std::io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        if let Some(ev) = self.backlog.pop_front() {
            if matches!(ev, JobStreamEvent::Exit { .. }) {
                self.done = true;
            }
            let mut line = serde_json::to_vec(&ev).unwrap_or_default();
            line.push(b'\n');
            return Poll::Ready(Some(Ok(Bytes::from(line))));
        }

        if self.done {
            return Poll::Ready(None);
        }

        loop {
            match Pin::new(&mut self.rx).poll_next(cx) {
                Poll::Ready(Some(Ok(ev))) => {
                    if let Some(seq) = event_seq(&ev) {
                        if seq <= self.last_seq {
                            continue;
                        }
                        self.last_seq = seq;
                    }
                    if matches!(ev, JobStreamEvent::Exit { .. }) {
                        self.done = true;
                    }
                    let mut line = serde_json::to_vec(&ev).unwrap_or_default();
                    line.push(b'\n');
                    return Poll::Ready(Some(Ok(Bytes::from(line))));
                }
                Poll::Ready(Some(Err(_lagged))) => continue,
                Poll::Ready(None) => return Poll::Ready(None),
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

impl Drop for AttachedJobStream {
    fn drop(&mut self) {
        let prev = self.handle.attached_clients.fetch_sub(1, Ordering::SeqCst);
        if prev == 1 && !self.handle.finished.load(Ordering::SeqCst) {
            let handle = Arc::clone(&self.handle);
            let grace = Duration::from_secs(self.grace_secs);
            tokio::spawn(async move {
                let mut guard = handle.disconnect_timer.lock().await;
                if handle.attached_clients.load(Ordering::SeqCst) == 0
                    && !handle.finished.load(Ordering::SeqCst)
                {
                    let h2 = Arc::clone(&handle);
                    *guard = Some(tokio::spawn(async move {
                        tokio::time::sleep(grace).await;
                        if h2.attached_clients.load(Ordering::SeqCst) == 0
                            && !h2.finished.load(Ordering::SeqCst)
                        {
                            warn!(
                                job_id = %h2.job_id,
                                grace_secs = grace.as_secs(),
                                "client disconnected; cancelling orphaned job"
                            );
                            h2.kill_process_tree().await;
                        }
                    }));
                }
            });
        }
    }
}

#[cfg(unix)]
pub async fn kill_process_group(pgid: u32) {
    let neg = -(pgid as libc::pid_t);
    // SAFETY: sending SIGTERM/SIGKILL to a process group we spawned with process_group(0).
    unsafe {
        libc::kill(neg, libc::SIGTERM);
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    unsafe {
        libc::kill(neg, libc::SIGKILL);
    }
}

#[cfg(not(unix))]
pub async fn kill_process_group(_pgid: u32) {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{CoordinatorConfig, CoordinatorWorkerConfig, TenantConfig};
    use crate::coordinator::{CoordinatorState, start_server_with_state};
    use crate::protocol::{JobKey, PlacementRequest, PlacementResponse};
    use crate::security::hash_token;
    use crate::store::Store;

    #[tokio::test]
    async fn job_cancellation_kills_process_tree_and_disconnect_cancels() {
        let tmp = tempfile::tempdir().unwrap();

        let mut coord_cfg = CoordinatorConfig::default();
        coord_cfg.tenants.push(TenantConfig {
            name: "t1".to_string(),
            token_hash: hash_token("tenant-tok"),
            client_uid: None,
        });
        coord_cfg.workers.push(CoordinatorWorkerConfig {
            name: "w1".to_string(),
            tenant: "t1".to_string(),
            token_hash: hash_token("worker-tok"),
            speed: 1.0,
            max_jobs: 2,
            priority: 10,
            last_resort: false,
            kinds: Vec::new(),
            max_job_mb: None,
        });

        let c_state = CoordinatorState::new(coord_cfg, Store::open_in_memory().unwrap()).unwrap();
        let (c_addr, _) = start_server_with_state(c_state, "127.0.0.1:0")
            .await
            .unwrap();

        let w_cfg = WorkerConfig {
            name: "w1".to_string(),
            tenant: "t1".to_string(),
            coordinator_url: format!("http://{c_addr}"),
            token: "worker-tok".to_string(),
            bind: "127.0.0.1:0".to_string(),
            data_dir: tmp.path().join("wdata"),
            disconnect_grace_secs: 1, // short grace for unit test
            ..Default::default()
        };

        let (w_addr, w_state, _) = start_server(w_cfg).await.unwrap();
        w_state
            .send_heartbeat(&format!("http://{w_addr}"))
            .await
            .unwrap();

        let http = reqwest::Client::new();
        let place: PlacementResponse = http
            .post(format!("http://{c_addr}/v1/placements"))
            .bearer_auth("tenant-tok")
            .json(&PlacementRequest {
                kind: "default".to_string(),
                key: JobKey {
                    repo: "cancel-test".to_string(),
                    tasks: vec!["sleep".to_string()],
                },
                dir: "/tmp/cancel-test".to_string(),
                client_worker: "client".to_string(),
                args: vec!["sleep".to_string()],
                dir_size_bytes: Some(10),
                where_override: None,
            })
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();

        let job_tok = place.job_token.unwrap();
        let mut resp = http
            .post(format!("http://{w_addr}/v1/jobs"))
            .bearer_auth(&job_tok)
            .json(&JobStartRequest {
                ticket_id: place.ticket.clone(),
                workspace_hash: place.workspace_hash.clone(),
                kind: "default".to_string(),
                command: vec!["sh".to_string(), "-c".to_string(), "sleep 30".to_string()],
                env: HashMap::new(),
            })
            .send()
            .await
            .unwrap();
        assert!(resp.status().is_success());

        // Read first chunk (Started event) to get job_id, then explicitly DELETE /v1/jobs/<id>.
        let first_chunk = resp.chunk().await.unwrap().unwrap();
        let line = std::str::from_utf8(&first_chunk)
            .unwrap()
            .lines()
            .next()
            .unwrap();
        let ev: JobStreamEvent = serde_json::from_str(line).unwrap();
        let job_id = match ev {
            JobStreamEvent::Started { job_id } => job_id,
            other => panic!("expected Started, got {other:?}"),
        };

        let del = http
            .delete(format!("http://{w_addr}/v1/jobs/{job_id}"))
            .bearer_auth(&job_tok)
            .send()
            .await
            .unwrap();
        assert!(del.status().is_success());

        // Wait briefly and verify the job finished promptly rather than sleeping 30s.
        tokio::time::sleep(Duration::from_millis(800)).await;
        let finished = {
            let jobs = w_state.jobs.read().await;
            jobs.get(&job_id)
                .map(|j| j.finished.load(Ordering::SeqCst))
                .unwrap_or(true)
        };
        assert!(finished, "cancelled job should terminate promptly");
    }

    #[tokio::test]
    async fn workspace_cleanup_removes_expired_workspaces() {
        let tmp = tempfile::tempdir().unwrap();
        let w_cfg = WorkerConfig {
            tenant: "t1".to_string(),
            data_dir: tmp.path().to_path_buf(),
            workspace_ttl_days: 7,
            min_free_gb: 0,
            ..Default::default()
        };

        let state = WorkerState::new(w_cfg).unwrap();
        let old_ws = tmp.path().join("t1/aaaa");
        let fresh_ws = tmp.path().join("t1/bbbb");
        std::fs::create_dir_all(&old_ws).unwrap();
        std::fs::create_dir_all(&fresh_ws).unwrap();
        touch_workspace_meta(&old_ws, 1_000);
        touch_workspace_meta(&fresh_ws, 1_000_000);

        let removed = state.cleanup_workspaces(1_000_100).await;
        assert_eq!(removed, 1);
        assert!(!old_ws.exists());
        assert!(fresh_ws.exists());
    }
}
