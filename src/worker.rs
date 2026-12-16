use std::collections::{HashMap, HashSet, VecDeque};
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
use tokio::sync::{Mutex, Notify, RwLock, Semaphore};
use tokio::task::JoinHandle;
use tracing::{info, warn};

use crate::admission::{AcquireOptions, AdmissionManager};
use crate::config::WorkerConfig;
use crate::memory::{
    DelegatedJobCgroup, JobCgroup, JobCgroupRoot, cpu_cores, detect_live_daemons, free_disk_bytes,
    job_memory_cap_mb, read_load_1m, read_memory_sources_mb, sample_job_and_daemons_anon_mb,
};
use crate::protocol::{
    AdmissionOutcome, AdmitRequest, AdmitResponse, FetchDownloadRequest, FetchManifestRequest,
    FetchManifestResponse, JobStartRequest, JobStreamEvent, ManifestRequest, ManifestResponse,
    RunningJobInfo, VerifyJobTokenRequest, VerifyJobTokenResponse, WorkerHeartbeat,
};
use crate::security::{constant_time_eq, current_uid, generate_random_token};
use crate::sync::{
    ChannelReader, ChannelWriter, build_fetch_manifest, diff_fetch_manifest,
    diff_workspace_manifest, pack_zstd_tar_writer, touch_workspace_meta, unpack_zstd_tar_reader,
    workspace_last_used,
};
use crate::tls;

/// Maximum buffered output bytes retained per job in memory (4 MiB).
const MAX_JOB_BUFFER_BYTES: usize = 4 * 1024 * 1024;
/// Longest wait for a memory turn a coordinator can ask of this worker's hook.
const MAX_ADMISSION_WAIT_SECS: u64 = 6 * 3600;
/// A lease whose ticket the coordinator no longer has is released once it is this old.
const ORPHAN_LEASE_MIN_AGE_SECS: u64 = 120;

/// The coordinator's answer to a heartbeat. `tickets` lists the tickets it still has on
/// this worker; older coordinators leave it out.
#[derive(Debug, Default, serde::Deserialize)]
struct HeartbeatAck {
    #[serde(default)]
    tickets: Option<Vec<String>>,
}

#[derive(Debug, Clone)]
struct VerifiedJobToken {
    ticket_id: String,
    workspace_hash: String,
    /// Peak memory the coordinator reserved for this job (MB).
    expected_peak_mb: u64,
    expires_at: i64,
}

#[derive(Debug, Clone)]
struct StoredEvent {
    id: u64,
    event: JobStreamEvent,
    approx_bytes: usize,
}

struct EventRing {
    next_id: u64,
    total_bytes: usize,
    items: VecDeque<StoredEvent>,
}

impl EventRing {
    fn new() -> Self {
        Self {
            next_id: 1,
            total_bytes: 0,
            items: VecDeque::new(),
        }
    }

    fn push(&mut self, event: JobStreamEvent) {
        let approx_bytes = match &event {
            JobStreamEvent::Stdout { b64, .. } | JobStreamEvent::Stderr { b64, .. } => {
                b64.len() + 48
            }
            _ => 96,
        };
        let id = self.next_id;
        self.next_id += 1;
        self.total_bytes = self.total_bytes.saturating_add(approx_bytes);
        self.items.push_back(StoredEvent {
            id,
            event,
            approx_bytes,
        });
        while self.total_bytes > MAX_JOB_BUFFER_BYTES && self.items.len() > 2 {
            // Preserve the initial Started event when trimming old stdout/stderr chunks.
            let drop_idx = if matches!(
                self.items.front().map(|e| &e.event),
                Some(JobStreamEvent::Started { .. })
            ) {
                1
            } else {
                0
            };
            if let Some(removed) = self.items.remove(drop_idx) {
                self.total_bytes = self.total_bytes.saturating_sub(removed.approx_bytes);
            } else {
                break;
            }
        }
    }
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
    cancelled: AtomicBool,
    seq: AtomicU64,
    ring: Mutex<EventRing>,
    notify: Notify,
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
        Arc::new(Self {
            job_id,
            ticket_id,
            workspace_hash,
            started_at,
            child_pid: AtomicU32::new(0),
            live_mb: AtomicU64::new(0),
            peak_mb: AtomicU64::new(0),
            finished: AtomicBool::new(false),
            cancelled: AtomicBool::new(false),
            seq: AtomicU64::new(0),
            ring: Mutex::new(EventRing::new()),
            notify: Notify::new(),
            attached_clients: AtomicUsize::new(0),
            disconnect_timer: Mutex::new(None),
        })
    }

    fn next_seq(&self) -> u64 {
        self.seq.fetch_add(1, Ordering::Relaxed) + 1
    }

    async fn push_event(&self, ev: JobStreamEvent) {
        {
            let mut ring = self.ring.lock().await;
            ring.push(ev);
        }
        self.notify.notify_waiters();
    }

    async fn kill_process_tree(&self) {
        self.cancelled.store(true, Ordering::SeqCst);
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
    jobs_by_ticket: RwLock<HashMap<String, String>>,
    completed_tickets: RwLock<HashSet<String>>,
    /// Ref-counted active workspace users so cleanup never deletes an active workspace.
    active_workspaces: RwLock<HashMap<String, usize>>,
    /// Per-workspace mutex serializing mutating syncs and job execution in the same workspace.
    workspace_locks: Mutex<HashMap<String, Arc<Mutex<()>>>>,
    /// Enforces `max_jobs` concurrency on this worker.
    job_slots: Arc<Semaphore>,
    /// Delegated cgroup under which each job gets its own memory-capped leaf.
    job_cgroup_root: Option<JobCgroupRoot>,
}

impl WorkerState {
    pub fn new(config: WorkerConfig) -> Result<Arc<Self>> {
        let http = tls::build_http_client(10, Some(10), config.tls_ca_cert.as_deref())?;
        let admission = Arc::new(AdmissionManager::new(
            config.admission_hook.clone(),
            config.admission_timeout_secs,
        ));
        let tenant_dir = config.data_dir.join(&config.tenant);
        ensure_private_tenant_dir(&tenant_dir)?;

        let max_slots = config.max_jobs.max(1);
        let job_cgroup_root = if config.job_cgroups {
            match JobCgroupRoot::setup() {
                Ok(root) => {
                    info!(
                        cgroup = %root.path().display(),
                        margin = config.job_memory_margin,
                        keep_daemons = config.keep_daemons,
                        "per-job memory cgroups on"
                    );
                    if !config.keep_daemons {
                        root.kill_daemons();
                    }
                    Some(root)
                }
                Err(reason) => {
                    info!(%reason, "per-job memory cgroups off; measuring jobs only");
                    None
                }
            }
        } else {
            None
        };
        Ok(Arc::new(Self {
            config,
            http,
            admit_token: generate_random_token(),
            admission,
            verified_tokens: RwLock::new(HashMap::new()),
            jobs: RwLock::new(HashMap::new()),
            jobs_by_ticket: RwLock::new(HashMap::new()),
            completed_tickets: RwLock::new(HashSet::new()),
            active_workspaces: RwLock::new(HashMap::new()),
            workspace_locks: Mutex::new(HashMap::new()),
            job_slots: Arc::new(Semaphore::new(max_slots)),
            job_cgroup_root,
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

    async fn workspace_lock(&self, hash: &str) -> Arc<Mutex<()>> {
        let mut map = self.workspace_locks.lock().await;
        Arc::clone(
            map.entry(hash.to_string())
                .or_insert_with(|| Arc::new(Mutex::new(()))),
        )
    }

    async fn retain_workspace(&self, hash: &str) {
        let mut active = self.active_workspaces.write().await;
        *active.entry(hash.to_string()).or_insert(0) += 1;
    }

    async fn release_workspace(&self, hash: &str) {
        let mut active = self.active_workspaces.write().await;
        if let Some(count) = active.get_mut(hash) {
            if *count <= 1 {
                active.remove(hash);
            } else {
                *count -= 1;
            }
        }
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
        let now = now_epoch();

        // Check local cache and prune if expired.
        {
            let cache = self.verified_tokens.read().await;
            if let Some(v) = cache.get(tok)
                && (v.expires_at == 0 || now < v.expires_at)
            {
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
            self.verified_tokens.write().await.remove(tok);
            return Err(StatusCode::UNAUTHORIZED);
        }

        let expires_at = if verified.expires_at > 0 {
            verified.expires_at
        } else {
            now + 60
        };
        let entry = VerifiedJobToken {
            ticket_id: verified.ticket_id,
            workspace_hash: verified.workspace_hash,
            expected_peak_mb: verified.expected_peak_mb,
            expires_at,
        };
        {
            let mut cache = self.verified_tokens.write().await;
            cache.retain(|_, v| v.expires_at == 0 || now < v.expires_at);
            cache.insert(tok.to_string(), entry.clone());
        }
        Ok(entry)
    }

    async fn revoke_ticket_tokens(&self, ticket_id: &str) {
        let mut cache = self.verified_tokens.write().await;
        cache.retain(|_, v| v.ticket_id != ticket_id);
    }

    pub async fn send_heartbeat(&self, advertise_url: &str) -> Result<()> {
        let now = now_epoch();
        // Prune expired cached tokens periodically.
        {
            let mut cache = self.verified_tokens.write().await;
            cache.retain(|_, v| v.expires_at == 0 || now < v.expires_at);
        }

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
        let running_tickets: HashSet<String> = hb
            .running_jobs
            .iter()
            .map(|j| j.ticket_id.clone())
            .collect();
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
        // The coordinator answers with the tickets it still has on this worker. A lease
        // whose ticket is gone (ended while the release could not reach this worker, or
        // lost in a coordinator restart) and that no running job uses is given back.
        if self.admission.is_enabled()
            && let Ok(ack) = resp.json::<HeartbeatAck>().await
            && let Some(tickets) = ack.tickets
        {
            let mut keep: HashSet<String> = tickets.into_iter().collect();
            keep.extend(running_tickets);
            self.admission
                .release_unlisted(&keep, Duration::from_secs(ORPHAN_LEASE_MIN_AGE_SECS))
                .await;
        }
        Ok(())
    }

    /// Remove idle workspaces older than `workspace_ttl_days` and evict LRU workspaces
    /// when free disk space drops below `min_free_gb`.
    pub async fn cleanup_workspaces(&self, now: i64) -> usize {
        let active: HashSet<String> = {
            let map = self.active_workspaces.read().await;
            map.keys().cloned().collect()
        };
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

/// Ensure `<data_dir>/<tenant>` exists, is owned by the current OS user, and has mode `0700`
/// so other tenants on a shared host cannot read synced code or build outputs.
fn ensure_private_tenant_dir(tenant_dir: &Path) -> Result<()> {
    std::fs::create_dir_all(tenant_dir)
        .with_context(|| format!("failed to create tenant dir {}", tenant_dir.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let meta = std::fs::symlink_metadata(tenant_dir)?;
        if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
            anyhow::bail!(
                "tenant data dir {} must be a real directory",
                tenant_dir.display()
            );
        }
        let uid = current_uid();
        if meta.uid() != uid {
            anyhow::bail!(
                "tenant data dir {} is owned by uid {}, expected {}",
                tenant_dir.display(),
                meta.uid(),
                uid
            );
        }
        let mode = meta.permissions().mode() & 0o777;
        if mode != 0o700 {
            std::fs::set_permissions(tenant_dir, std::fs::Permissions::from_mode(0o700))
                .with_context(|| format!("failed to chmod 0700 on {}", tenant_dir.display()))?;
        }
    }
    Ok(())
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
        .route(
            "/v1/jobs/by-ticket/{ticket_id}",
            delete(cancel_job_by_ticket),
        )
        .merge(upload_route)
        .with_state(state)
}

/// Start the worker HTTP(S) server, heartbeat loop, and workspace cleanup loop.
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
    let opts = AcquireOptions {
        wait_secs: req.wait_secs.map(|w| w.min(MAX_ADMISSION_WAIT_SECS)),
        hold: req.hold,
    };
    let outcome = state
        .admission
        .acquire_with(&req.ticket_id, req.memory_mb, &req.label, opts)
        .await;
    let reason = match outcome {
        AdmissionOutcome::Rejected => Some("admission hook rejected".to_string()),
        AdmissionOutcome::TimedOut => Some("admission hook timed out".to_string()),
        AdmissionOutcome::Cancelled => {
            Some("admission request withdrawn or ticket already released".to_string())
        }
        _ => None,
    };
    Ok(Json(AdmitResponse {
        admitted: outcome.grants(),
        reason,
        outcome: Some(outcome),
        held: opts.hold && outcome == AdmissionOutcome::Admitted,
    }))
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
    let ws_lock = state.workspace_lock(&hash).await;
    let _guard = ws_lock.lock().await;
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
    let ws_lock = state.workspace_lock(&hash).await;
    let _guard = ws_lock.lock().await;
    let now = now_epoch();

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

    // Validate all requested relative paths before starting the response stream.
    for p in &req.paths {
        crate::security::validate_relative_path(p).map_err(|_| StatusCode::BAD_REQUEST)?;
    }

    // Stream zstd+tar directly through a bounded channel (constant memory).
    let (tx, rx) = tokio::sync::mpsc::channel::<std::result::Result<Bytes, std::io::Error>>(16);
    tokio::task::spawn_blocking(move || {
        let writer = ChannelWriter::new(tx.clone());
        if let Err(err) = pack_zstd_tar_writer(&ws_dir, &req.paths, writer) {
            let _ = tx.blocking_send(Err(std::io::Error::other(err.to_string())));
        }
    });

    let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/zstd")
        .body(Body::from_stream(stream))
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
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

    // Reject reusing a ticket whose job already completed.
    if state
        .completed_tickets
        .read()
        .await
        .contains(&req.ticket_id)
    {
        return Err(StatusCode::CONFLICT);
    }

    // Idempotent start: if a job is already running for this ticket, reattach to it.
    if let Some(existing_id) = state
        .jobs_by_ticket
        .read()
        .await
        .get(&req.ticket_id)
        .cloned()
        && let Some(handle) = state.jobs.read().await.get(&existing_id).cloned()
    {
        let stream = attach_stream(handle, state.config.disconnect_grace_secs, 0).await;
        return Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "application/x-ndjson")
            .body(Body::from_stream(stream))
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR);
    }

    let ws_dir = state.workspace_dir(&req.workspace_hash)?;
    std::fs::create_dir_all(&ws_dir).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    // Enforce max_jobs via worker semaphore (wait up to `queue_wait_secs` if busy).
    let permit = match tokio::time::timeout(
        Duration::from_secs(state.config.queue_wait_secs.max(1)),
        Arc::clone(&state.job_slots).acquire_owned(),
    )
    .await
    {
        Ok(Ok(p)) => p,
        _ => return Err(StatusCode::SERVICE_UNAVAILABLE),
    };

    // Acquire per-workspace lock so concurrent jobs in the same workspace do not collide.
    let ws_lock = state.workspace_lock(&req.workspace_hash).await;
    let ws_guard = match tokio::time::timeout(
        Duration::from_secs(state.config.queue_wait_secs.max(1)),
        ws_lock.lock_owned(),
    )
    .await
    {
        Ok(g) => g,
        Err(_) => return Err(StatusCode::SERVICE_UNAVAILABLE),
    };

    touch_workspace_meta(&ws_dir, now_epoch());
    state.admission.mark_job_started(&req.ticket_id).await;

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
        let mut by_ticket = state.jobs_by_ticket.write().await;
        by_ticket.insert(req.ticket_id.clone(), job_id.clone());
    }
    state.retain_workspace(&req.workspace_hash).await;

    // Spawn the process inside its own process group, scrubbing worker secret env vars.
    let mut cmd = Command::new(&req.command[0]);
    if req.command.len() > 1 {
        cmd.args(&req.command[1..]);
    }
    cmd.current_dir(&ws_dir)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .env("RELEVO_ACTIVE", "1");

    // Strip the worker's own secrets and service-manager handles so build code cannot
    // forge heartbeats or talk to systemd as the worker.
    for (k, _) in std::env::vars_os() {
        if let Some(name) = k.to_str()
            && is_worker_private_env(name)
        {
            cmd.env_remove(&k);
        }
    }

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

    // A worker that keeps no daemons kills what a job leaves behind, so the job's daemons
    // must serve that job alone: each job gets a Gradle daemon registry of its own, and no
    // other job or build of this user connects to a daemon that dies with the job. The job
    // id in the environment marks what the job started, daemons that left its process
    // group included.
    let job_daemon_dir =
        (!state.config.keep_daemons).then(|| job_daemon_dir(&state.config, &job_id));
    if let Some(dir) = &job_daemon_dir {
        let base = state
            .config
            .job_env
            .get("GRADLE_OPTS")
            .or_else(|| req.env.get("GRADLE_OPTS"))
            .cloned()
            .or_else(|| std::env::var("GRADLE_OPTS").ok());
        match gradle_opts_with_registry(base.as_deref(), dir) {
            Some(opts) => {
                cmd.env("GRADLE_OPTS", opts);
            }
            None => warn!(
                dir = %dir.display(),
                "the data directory has a space or quote in its path; jobs share Gradle daemons"
            ),
        }
        cmd.env(JOB_ID_ENV, &job_id);
    }

    #[cfg(unix)]
    cmd.process_group(0);

    // With a delegated cgroup, the job gets its own capped leaf, which the child enters
    // before `exec`. The cap guards against accidents only: the job runs as this user and
    // could raise it or leave the leaf.
    let job_cgroup: Option<DelegatedJobCgroup> = state.job_cgroup_root.as_ref().and_then(|root| {
        let cap = job_memory_cap_mb(
            tok.expected_peak_mb,
            state.config.job_memory_margin,
            state.config.job_memory_floor_mb(&req.kind),
        );
        root.create_job(&job_id, cap, state.config.keep_daemons)
            .map_err(|err| warn!(error = %err, job_id = %job_id, "cannot create job cgroup"))
            .ok()
    });
    #[cfg(target_os = "linux")]
    if let Some(cg) = &job_cgroup {
        enter_cgroup_before_exec(&mut cmd, &cg.procs_file());
    }

    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(err) => {
            state.jobs.write().await.remove(&job_id);
            state.jobs_by_ticket.write().await.remove(&req.ticket_id);
            state.release_workspace(&req.workspace_hash).await;
            state.admission.release(&req.ticket_id).await;
            drop(ws_guard);
            drop(permit);
            warn!(error = %err, command = ?req.command, "failed to spawn job command");
            return Err(StatusCode::BAD_REQUEST);
        }
    };

    let pid = child.id().unwrap_or(0);
    handle.child_pid.store(pid, Ordering::SeqCst);
    if let Some(cg) = &job_cgroup
        && pid != 0
    {
        // Normally a no-op: the child already moved itself in before `exec`.
        let _ = cg.add_pid(pid);
    }

    let stdout = child.stdout.take();
    let stderr = child.stderr.take();

    handle
        .push_event(JobStreamEvent::Started {
            job_id: job_id.clone(),
        })
        .await;

    let stream = attach_stream(Arc::clone(&handle), state.config.disconnect_grace_secs, 0).await;

    let run_state = Arc::clone(&state);
    let run_handle = Arc::clone(&handle);
    let ws_hash_owned = req.workspace_hash.clone();
    let ticket_owned = req.ticket_id.clone();
    let kind_owned = req.kind.clone();

    tokio::spawn(async move {
        let _permit = permit;
        let _ws_guard = ws_guard;
        let start = Instant::now();
        let uid = current_uid();
        let job_cgroup = job_cgroup;
        // Without per-job cgroups, measure through a plain child cgroup when possible.
        let measure_cgroup = if job_cgroup.is_none() {
            JobCgroup::try_create(
                run_state.config.cgroup_path.as_deref(),
                &run_handle.job_id,
                pid,
            )
        } else {
            None
        };
        let cgroup_current_mb = || {
            job_cgroup
                .as_ref()
                .and_then(|cg| cg.current_mb())
                .or_else(|| measure_cgroup.as_ref().and_then(|cg| cg.current_mb()))
        };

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

        // Take an immediate memory sample so even short warm builds record daemon memory,
        // then poll every 1 s and emit NDJSON keepalives every 15 s.
        let initial_mb = sample_job_and_daemons_anon_mb(pid, uid, &kind_owned);
        run_handle.live_mb.store(initial_mb, Ordering::Relaxed);
        run_handle.peak_mb.fetch_max(initial_mb, Ordering::Relaxed);

        let mut mem_ticker = tokio::time::interval(Duration::from_secs(1));
        let mut keepalive_ticker = tokio::time::interval(Duration::from_secs(15));
        keepalive_ticker.tick().await;

        // The job's process is reaped only after what is left of its group is killed: until
        // then its number stays taken, so the kill cannot reach a group that reused it.
        let early_status = {
            let leader_exited = async {
                #[cfg(target_os = "linux")]
                if pid != 0 {
                    let _ = tokio::task::spawn_blocking(move || wait_exit_unreaped(pid)).await;
                    return None;
                }
                Some(child.wait().await)
            };
            tokio::pin!(leader_exited);
            loop {
                tokio::select! {
                    status = &mut leader_exited => {
                        break status;
                    }
                    _ = mem_ticker.tick() => {
                        let cg_mb = cgroup_current_mb().unwrap_or(0);
                        let sampled_mb = sample_job_and_daemons_anon_mb(pid, uid, &kind_owned);
                        let mb = cg_mb.max(sampled_mb);
                        run_handle.live_mb.store(mb, Ordering::Relaxed);
                        run_handle.peak_mb.fetch_max(mb, Ordering::Relaxed);
                    }
                    _ = keepalive_ticker.tick() => {
                        run_handle.push_event(JobStreamEvent::Keepalive).await;
                    }
                }
            }
        };

        let _ = out_task.await;
        let _ = err_task.await;

        let final_daemon_mb = sample_job_and_daemons_anon_mb(pid, uid, &kind_owned);
        let cgroup_peak = job_cgroup
            .as_ref()
            .and_then(|cg| cg.peak_mb())
            .or_else(|| measure_cgroup.as_ref().and_then(|cg| cg.peak_mb()))
            .unwrap_or(0);
        let sampled_peak = run_handle.peak_mb.load(Ordering::Relaxed);
        let mut peak_mb = cgroup_peak.max(sampled_peak).max(final_daemon_mb);
        let memory_cap_mb = job_cgroup.as_ref().and_then(|cg| cg.cap_mb());
        let oom = job_cgroup
            .as_ref()
            .map(|cg| cg.oom_events())
            .unwrap_or_default();
        let cap_killed = oom.cap_killed && memory_cap_mb.is_some();
        if cap_killed && let Some(cap) = memory_cap_mb {
            // The job needed more than its cap; report at least the cap so the coordinator
            // reserves more next time. A kill from any other limit says nothing about the
            // job's own need, so it leaves the peak as measured.
            peak_mb = peak_mb.max(cap);
        }
        let oom_killed = oom.oom_killed;
        // Moves a daemon the job started out of the capped leaf, or kills it when the
        // worker keeps no daemons, and removes the leaf. Without a job cgroup, a worker that
        // keeps no daemons kills what is left of the job's process group (and of its
        // measuring cgroup).
        let keep_daemons = run_state.config.keep_daemons;
        let had_job_cgroup = job_cgroup.is_some();
        let _ = tokio::task::spawn_blocking(move || {
            if !keep_daemons && let Some(cg) = &measure_cgroup {
                cg.kill_all();
            }
            drop(job_cgroup);
            drop(measure_cgroup);
        })
        .await;
        if !keep_daemons && !had_job_cgroup {
            kill_leftover_group(pid).await;
            // Gradle and Kotlin daemons start their own session, so they leave the
            // process group; they still carry the job's id in their environment.
            let job_id = run_handle.job_id.clone();
            let _ = tokio::task::spawn_blocking(move || kill_tagged_processes(&job_id, uid)).await;
        }
        if let Some(dir) = &job_daemon_dir {
            let _ = std::fs::remove_dir_all(dir);
        }
        let exit_status = match early_status {
            Some(status) => status,
            None => child.wait().await,
        };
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
                oom_killed,
                cap_killed,
                memory_cap_mb,
            })
            .await;

        run_state.release_workspace(&ws_hash_owned).await;
        run_state.admission.release(&ticket_owned).await;
        run_state
            .completed_tickets
            .write()
            .await
            .insert(ticket_owned.clone());

        info!(
            job_id = %run_handle.job_id,
            ticket = %ticket_owned,
            code,
            seconds,
            peak_mb,
            oom_killed,
            cap_killed,
            "job finished"
        );

        // Allow a short window for Down fetch with the same job_token, then clean up handles.
        let cleanup_state = Arc::clone(&run_state);
        let cleanup_id = run_handle.job_id.clone();
        let cleanup_ticket = ticket_owned;
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(120)).await;
            cleanup_state.jobs.write().await.remove(&cleanup_id);
            cleanup_state
                .jobs_by_ticket
                .write()
                .await
                .remove(&cleanup_ticket);
            cleanup_state.revoke_ticket_tokens(&cleanup_ticket).await;
        });
    });

    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/x-ndjson")
        .body(Body::from_stream(stream))
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
}

/// Make the spawned child write `0` (itself) into `procs_file` between `fork` and `exec`,
/// so the job and everything it starts live in its cgroup from the first instruction.
/// Failures are ignored here; the parent also moves the pid after `spawn`.
#[cfg(target_os = "linux")]
fn enter_cgroup_before_exec(cmd: &mut Command, procs_file: &Path) {
    use std::os::unix::ffi::OsStrExt;
    let Ok(path) = std::ffi::CString::new(procs_file.as_os_str().as_bytes()) else {
        return;
    };
    // SAFETY: the closure runs in the forked child and only calls `open`, `write` and
    // `close`, which are async-signal-safe, on memory allocated before the fork.
    unsafe {
        cmd.pre_exec(move || {
            let fd = libc::open(path.as_ptr(), libc::O_WRONLY | libc::O_CLOEXEC);
            if fd >= 0 {
                let _ = libc::write(fd, b"0\n".as_ptr().cast(), 2);
                libc::close(fd);
            }
            Ok(())
        });
    }
}

/// Environment variables of the worker process that jobs never inherit: relevo's own
/// secrets, and what systemd hands the service (the credentials directory, which holds
/// the worker config with its token, the notify socket, socket activation and the
/// watchdog). The credentials directory stays readable by the worker's OS user; removing
/// the variable only keeps build tools from finding or logging it.
fn is_worker_private_env(name: &str) -> bool {
    const EXACT: &[&str] = &[
        "RELEVO_WORKER_TOKEN",
        "RELEVO_TOKEN",
        "RELEVO_ADMIN_TOKEN",
        "RELEVO_ADMISSION_HOOK",
        "RELEVO_TLS_KEY",
        "CREDENTIALS_DIRECTORY",
        "ENCRYPTED_CREDENTIALS_DIRECTORY",
        "NOTIFY_SOCKET",
        "LISTEN_FDS",
        "LISTEN_PID",
        "LISTEN_FDNAMES",
        "WATCHDOG_PID",
        "WATCHDOG_USEC",
        "MEMORY_PRESSURE_WATCH",
        "MEMORY_PRESSURE_WRITE",
        "INVOCATION_ID",
        "JOURNAL_STREAM",
        "MAINPID",
        "MANAGERPID",
        "MONITOR_SERVICE_RESULT",
        "MONITOR_EXIT_CODE",
        "MONITOR_EXIT_STATUS",
        "MONITOR_INVOCATION_ID",
        "MONITOR_UNIT",
    ];
    EXACT.contains(&name) || name.starts_with("RELEVO_WORKER_")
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

async fn cancel_job_by_ticket(
    State(state): State<Arc<WorkerState>>,
    headers: HeaderMap,
    AxumPath(ticket_id): AxumPath<String>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let tok = state.verify_job_token(&headers).await?;
    if tok.ticket_id != ticket_id {
        return Err(StatusCode::FORBIDDEN);
    }
    let job_id = state.jobs_by_ticket.read().await.get(&ticket_id).cloned();
    if let Some(id) = job_id
        && let Some(handle) = state.jobs.read().await.get(&id).cloned()
    {
        info!(job_id = %id, ticket = %ticket_id, "cancelling job by ticket");
        handle.kill_process_tree().await;
    }
    state.admission.release(&ticket_id).await;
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
        JobStreamEvent::Started { .. }
        | JobStreamEvent::Waiting { .. }
        | JobStreamEvent::Keepalive
        | JobStreamEvent::Error { .. } => None,
    }
}

/// Backpressure-safe NDJSON stream reading sequentially from `RunningJobHandle`'s ring
/// buffer via a `Notify` wake loop so slow clients never lose chunks to broadcast lag.
struct AttachedJobStream {
    handle: Arc<RunningJobHandle>,
    grace_secs: u64,
    inner: Pin<Box<dyn Stream<Item = Result<Bytes, std::io::Error>> + Send>>,
}

async fn attach_stream(
    handle: Arc<RunningJobHandle>,
    grace_secs: u64,
    since: u64,
) -> AttachedJobStream {
    if let Some(timer) = handle.disconnect_timer.lock().await.take() {
        timer.abort();
    }
    handle.attached_clients.fetch_add(1, Ordering::SeqCst);

    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(64);
    let h = Arc::clone(&handle);
    tokio::spawn(async move {
        let mut cursor_id: u64 = 0;
        loop {
            let notified = h.notify.notified();
            let batch: Vec<StoredEvent> = {
                let ring = h.ring.lock().await;
                ring.items
                    .iter()
                    .filter(|e| {
                        if e.id <= cursor_id {
                            return false;
                        }
                        if cursor_id == 0 {
                            match event_seq(&e.event) {
                                Some(s) => s > since,
                                None => since == 0 || matches!(e.event, JobStreamEvent::Keepalive),
                            }
                        } else {
                            true
                        }
                    })
                    .cloned()
                    .collect()
            };

            let mut saw_exit = false;
            for item in batch {
                cursor_id = item.id;
                if matches!(item.event, JobStreamEvent::Exit { .. }) {
                    saw_exit = true;
                }
                let mut line = serde_json::to_vec(&item.event).unwrap_or_default();
                line.push(b'\n');
                if tx.send(Ok(Bytes::from(line))).await.is_err() {
                    return;
                }
            }

            if saw_exit || h.finished.load(Ordering::SeqCst) {
                break;
            }
            notified.await;
        }
    });

    AttachedJobStream {
        handle,
        grace_secs,
        inner: Box::pin(tokio_stream::wrappers::ReceiverStream::new(rx)),
    }
}

impl Stream for AttachedJobStream {
    type Item = Result<Bytes, std::io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        self.inner.as_mut().poll_next(cx)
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

/// Wait until the child `pid` exits, leaving it unreaped (a zombie), so its number cannot
/// be reused until the caller reaps it.
#[cfg(target_os = "linux")]
fn wait_exit_unreaped(pid: u32) {
    // SAFETY: siginfo_t is plain data; waitid fills it in.
    let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
    loop {
        // SAFETY: waitid on our own child with WNOWAIT only waits; it reaps nothing.
        let rc = unsafe {
            libc::waitid(
                libc::P_PID,
                pid as libc::id_t,
                &mut info,
                libc::WEXITED | libc::WNOWAIT,
            )
        };
        if rc == 0 || std::io::Error::last_os_error().raw_os_error() != Some(libc::EINTR) {
            return;
        }
    }
}

/// The environment variable that carries a job's id on a worker that keeps no daemons.
pub const JOB_ID_ENV: &str = "RELEVO_JOB_ID";

/// Where a job's Gradle daemons register on a worker that keeps no daemons: inside the
/// tenant's private data directory, removed when the job ends.
fn job_daemon_dir(config: &WorkerConfig, job_id: &str) -> PathBuf {
    let base = config.data_dir.join(&config.tenant).join("job-daemons");
    std::path::absolute(&base).unwrap_or(base).join(job_id)
}

/// `GRADLE_OPTS` that point the Gradle client at the daemon registry in `dir`, after the
/// options already set. `None` when `dir` cannot be passed through `gradlew`, which splits
/// `GRADLE_OPTS` on spaces.
fn gradle_opts_with_registry(base: Option<&str>, dir: &Path) -> Option<String> {
    let dir = dir.to_str()?;
    if dir
        .chars()
        .any(|c| c.is_whitespace() || c == '"' || c == '\'' || c == '\\')
    {
        return None;
    }
    let opt = format!("-Dorg.gradle.daemon.registry.base={dir}");
    Some(match base.map(str::trim).filter(|b| !b.is_empty()) {
        Some(b) => format!("{b} {opt}"),
        None => opt,
    })
}

/// Kill this user's processes whose environment carries the job's id (see
/// [`JOB_ID_ENV`]): what a job started, daemons in their own session included. Each is
/// opened as a pidfd before its environment is read, so a number reused in between is
/// never signalled. A process that cleared its environment is not found.
#[cfg(target_os = "linux")]
fn kill_tagged_processes(job_id: &str, uid: u32) {
    use std::os::unix::fs::MetadataExt;
    let needle = format!("{JOB_ID_ENV}={job_id}");
    let me = std::process::id();
    // A process may start another while the first is being killed: look again until
    // nothing is found.
    for _ in 0..5 {
        let mut killed = 0;
        let Ok(entries) = std::fs::read_dir("/proc") else {
            return;
        };
        for ent in entries.flatten() {
            let Some(pid) = ent.file_name().to_str().and_then(|n| n.parse::<i32>().ok()) else {
                continue;
            };
            if pid as u32 == me || ent.metadata().map(|m| m.uid()).ok() != Some(uid) {
                continue;
            }
            // SAFETY: pidfd_open takes a pid and flags and returns a new descriptor.
            let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) } as i32;
            let tagged = std::fs::read(format!("/proc/{pid}/environ"))
                .is_ok_and(|env| env.split(|b| *b == 0).any(|v| v == needle.as_bytes()));
            if tagged {
                if fd >= 0 {
                    // SAFETY: the descriptor names the process whose environment was read.
                    unsafe {
                        libc::syscall(
                            libc::SYS_pidfd_send_signal,
                            fd,
                            libc::SIGKILL,
                            std::ptr::null::<libc::siginfo_t>(),
                            0,
                        )
                    };
                } else {
                    // SAFETY: plain kill(2); only without pidfds (Linux before 5.3).
                    unsafe { libc::kill(pid, libc::SIGKILL) };
                }
                killed += 1;
            }
            if fd >= 0 {
                // SAFETY: closing the descriptor pidfd_open returned.
                unsafe { libc::close(fd) };
            }
        }
        if killed == 0 {
            return;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[cfg(not(target_os = "linux"))]
fn kill_tagged_processes(_job_id: &str, _uid: u32) {}

/// Kill what is left of a finished job's process group, if anything is.
#[cfg(unix)]
async fn kill_leftover_group(pgid: u32) {
    if pgid == 0 {
        return;
    }
    // SAFETY: signal 0 only checks whether any process is left in the group.
    if unsafe { libc::kill(-(pgid as libc::pid_t), 0) } != 0 {
        return;
    }
    kill_process_group(pgid).await;
}

#[cfg(not(unix))]
async fn kill_leftover_group(_pgid: u32) {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{CoordinatorConfig, CoordinatorWorkerConfig, TenantConfig};
    use crate::coordinator::{CoordinatorState, start_server_with_state};
    use crate::protocol::{JobKey, PlacementRequest, PlacementResponse, TicketFinishRequest};
    use crate::security::hash_token;
    use crate::store::Store;

    #[test]
    fn job_env_drops_worker_secrets_and_systemd_handles() {
        for name in [
            "RELEVO_WORKER_TOKEN",
            "RELEVO_WORKER_ANYTHING",
            "RELEVO_TOKEN",
            "RELEVO_ADMIN_TOKEN",
            "CREDENTIALS_DIRECTORY",
            "ENCRYPTED_CREDENTIALS_DIRECTORY",
            "NOTIFY_SOCKET",
            "LISTEN_FDS",
            "WATCHDOG_USEC",
            "INVOCATION_ID",
        ] {
            assert!(is_worker_private_env(name), "{name} must not reach jobs");
        }
        for name in [
            "PATH",
            "HOME",
            "JAVA_HOME",
            "RELEVO_ACTIVE",
            "RELEVO_CACHE_URL",
        ] {
            assert!(!is_worker_private_env(name), "{name} must reach jobs");
        }
    }

    #[tokio::test]
    async fn job_cancellation_kills_process_tree_and_disconnect_cancels() {
        let tmp = tempfile::tempdir().unwrap();

        let mut coord_cfg = CoordinatorConfig::default();
        coord_cfg.tenants.push(TenantConfig {
            name: "t1".to_string(),
            token_hash: hash_token("tenant-tok"),
            client_token_hashes: Vec::new(),
            clients: Vec::new(),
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
            machine: None,
            url: None,
            client_url: None,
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
            disconnect_grace_secs: 1,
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

        tokio::time::sleep(Duration::from_millis(800)).await;
        let finished = {
            let jobs = w_state.jobs.read().await;
            jobs.get(&job_id)
                .map(|j| j.finished.load(Ordering::SeqCst))
                .unwrap_or(true)
        };
        assert!(finished, "cancelled job should terminate promptly");
    }

    /// Run one remote job through the worker API and return its stream events.
    async fn run_remote_job(
        http: &reqwest::Client,
        coord: &str,
        worker: &str,
        tasks: &str,
        script: &str,
    ) -> (PlacementResponse, Vec<JobStreamEvent>) {
        let place: PlacementResponse = http
            .post(format!("{coord}/v1/placements"))
            .bearer_auth("tenant-tok")
            .json(&PlacementRequest {
                kind: "default".to_string(),
                key: JobKey {
                    repo: "cgroup-test".to_string(),
                    tasks: vec![tasks.to_string()],
                },
                dir: "/tmp/cgroup-test".to_string(),
                client_worker: "client".to_string(),
                args: vec![tasks.to_string()],
                dir_size_bytes: Some(10),
                where_override: Some("w1".to_string()),
            })
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let body = http
            .post(format!("{worker}/v1/jobs"))
            .bearer_auth(place.job_token.as_ref().unwrap())
            .json(&JobStartRequest {
                ticket_id: place.ticket.clone(),
                workspace_hash: place.workspace_hash.clone(),
                kind: "default".to_string(),
                command: vec!["sh".to_string(), "-c".to_string(), script.to_string()],
                env: HashMap::new(),
            })
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        let events = body
            .lines()
            .filter_map(|l| serde_json::from_str::<JobStreamEvent>(l).ok())
            .collect();
        (place, events)
    }

    /// Whether the process with `pid` is gone (or a zombie waiting to be reaped).
    #[cfg(target_os = "linux")]
    fn process_gone(pid: u32) -> bool {
        match std::fs::read_to_string(format!("/proc/{pid}/stat")) {
            Err(_) => true,
            Ok(stat) => stat
                .rsplit_once(')')
                .and_then(|(_, rest)| rest.split_whitespace().next())
                .is_some_and(|state| state == "Z" || state == "X"),
        }
    }

    /// A worker that keeps no daemons kills what a job leaves running when it ends (here,
    /// without job cgroups, through the job's process group); by default it stays.
    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn keep_daemons_false_kills_what_a_job_leaves_behind() {
        let tmp = tempfile::tempdir().unwrap();
        let mut coord_cfg = CoordinatorConfig::default();
        coord_cfg.tenants.push(TenantConfig {
            name: "t1".to_string(),
            token_hash: hash_token("tenant-tok"),
            client_token_hashes: Vec::new(),
            clients: Vec::new(),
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
            machine: None,
            url: None,
            client_url: None,
        });
        let c_state = CoordinatorState::new(coord_cfg, Store::open_in_memory().unwrap()).unwrap();
        let (c_addr, _) = start_server_with_state(c_state, "127.0.0.1:0")
            .await
            .unwrap();
        let coord = format!("http://{c_addr}");
        let http = reqwest::Client::new();
        let pid_file = tmp.path().join("leftover.pid");
        let script = format!(
            "sleep 60 > /dev/null 2>&1 & echo $! > {}",
            pid_file.display()
        );

        for keep in [true, false] {
            let (w_addr, w_state, w_handle) = start_server(WorkerConfig {
                name: "w1".to_string(),
                tenant: "t1".to_string(),
                coordinator_url: coord.clone(),
                token: "worker-tok".to_string(),
                bind: "127.0.0.1:0".to_string(),
                data_dir: tmp.path().join(format!("wdata-{keep}")),
                keep_daemons: keep,
                ..Default::default()
            })
            .await
            .unwrap();
            let worker = format!("http://{w_addr}");
            w_state.send_heartbeat(&worker).await.unwrap();
            let (_, events) = run_remote_job(&http, &coord, &worker, "leave", &script).await;
            assert!(
                events
                    .iter()
                    .any(|e| matches!(e, JobStreamEvent::Exit { code: 0, .. })),
                "{events:?}"
            );
            let pid: u32 = std::fs::read_to_string(&pid_file)
                .unwrap()
                .trim()
                .parse()
                .unwrap();
            let mut gone = process_gone(pid);
            for _ in 0..40 {
                if gone {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
                gone = process_gone(pid);
            }
            assert_eq!(gone, !keep, "keep_daemons = {keep}");
            // SAFETY: plain kill(2) on the test's own leftover.
            unsafe { libc::kill(pid as libc::pid_t, libc::SIGKILL) };
            w_handle.abort();
        }
    }

    /// A Gradle or Kotlin daemon calls setsid(), so it leaves the job's process group.
    /// Without job cgroups (and with no measuring cgroup), a worker that keeps no daemons
    /// still kills it when the job ends, through the job id in its environment.
    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn keep_daemons_false_kills_a_setsid_daemon_without_cgroups() {
        let tmp = tempfile::tempdir().unwrap();
        let mut coord_cfg = CoordinatorConfig::default();
        coord_cfg.tenants.push(TenantConfig {
            name: "t1".to_string(),
            token_hash: hash_token("tenant-tok"),
            client_token_hashes: Vec::new(),
            clients: Vec::new(),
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
            machine: None,
            url: None,
            client_url: None,
        });
        let c_state = CoordinatorState::new(coord_cfg, Store::open_in_memory().unwrap()).unwrap();
        let (c_addr, _) = start_server_with_state(c_state, "127.0.0.1:0")
            .await
            .unwrap();
        let coord = format!("http://{c_addr}");
        let http = reqwest::Client::new();
        let pid_file = tmp.path().join("daemon.pid");
        // Like a Gradle daemon: a new session, so a new process group.
        let script = format!(
            "setsid sleep 60 > /dev/null 2>&1 < /dev/null & echo $! > {}",
            pid_file.display()
        );
        let (w_addr, w_state, w_handle) = start_server(WorkerConfig {
            name: "w1".to_string(),
            tenant: "t1".to_string(),
            coordinator_url: coord.clone(),
            token: "worker-tok".to_string(),
            bind: "127.0.0.1:0".to_string(),
            data_dir: tmp.path().join("wdata"),
            keep_daemons: false,
            // No measuring cgroup either.
            cgroup_path: Some(tmp.path().join("no-such-cgroup")),
            ..Default::default()
        })
        .await
        .unwrap();
        let worker = format!("http://{w_addr}");
        w_state.send_heartbeat(&worker).await.unwrap();
        let (_, events) = run_remote_job(&http, &coord, &worker, "leave", &script).await;
        assert!(
            events
                .iter()
                .any(|e| matches!(e, JobStreamEvent::Exit { code: 0, .. })),
            "{events:?}"
        );
        let pid: u32 = std::fs::read_to_string(&pid_file)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        tokio::time::sleep(Duration::from_millis(2000)).await;
        let gone = process_gone(pid);
        // SAFETY: plain kill(2) on the test's own leftover.
        unsafe { libc::kill(pid as libc::pid_t, libc::SIGKILL) };
        w_handle.abort();
        assert!(
            gone,
            "the setsid daemon {pid} outlived its job on a keep_daemons = false worker"
        );
    }

    /// A worker that keeps no daemons kills what is left of a job's process group while the
    /// job's own process is still unreaped, so the group's number cannot have been reused
    /// by then. The leftover here looks at the job's process when the kill reaches it.
    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_leftover_group_is_killed_before_its_leader_is_reaped() {
        let tmp = tempfile::tempdir().unwrap();
        let mut coord_cfg = CoordinatorConfig::default();
        coord_cfg.tenants.push(TenantConfig {
            name: "t1".to_string(),
            token_hash: hash_token("tenant-tok"),
            client_token_hashes: Vec::new(),
            clients: Vec::new(),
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
            machine: None,
            url: None,
            client_url: None,
        });
        let c_state = CoordinatorState::new(coord_cfg, Store::open_in_memory().unwrap()).unwrap();
        let (c_addr, _) = start_server_with_state(c_state, "127.0.0.1:0")
            .await
            .unwrap();
        let coord = format!("http://{c_addr}");
        let http = reqwest::Client::new();
        let seen = tmp.path().join("seen");
        // A leftover in the job's group that, when the kill reaches it, says whether the
        // job's process (its group leader) is a zombie or already gone.
        let script = format!(
            "leader=$$; (trap 'if grep -q \") Z \" /proc/$leader/stat; then echo zombie; else echo reaped; fi > {seen}; exit' TERM; sleep 30 & wait) > /dev/null 2>&1 < /dev/null & sleep 0.3; exit 0",
            seen = seen.display()
        );
        let (w_addr, w_state, w_handle) = start_server(WorkerConfig {
            name: "w1".to_string(),
            tenant: "t1".to_string(),
            coordinator_url: coord.clone(),
            token: "worker-tok".to_string(),
            bind: "127.0.0.1:0".to_string(),
            data_dir: tmp.path().join("wdata"),
            keep_daemons: false,
            cgroup_path: Some(tmp.path().join("no-such-cgroup")),
            ..Default::default()
        })
        .await
        .unwrap();
        let worker = format!("http://{w_addr}");
        w_state.send_heartbeat(&worker).await.unwrap();
        let (_, events) = run_remote_job(&http, &coord, &worker, "leader", &script).await;
        assert!(
            events
                .iter()
                .any(|e| matches!(e, JobStreamEvent::Exit { code: 0, .. })),
            "{events:?}"
        );
        for _ in 0..50 {
            if seen.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        w_handle.abort();
        assert_eq!(
            std::fs::read_to_string(&seen).unwrap_or_default().trim(),
            "zombie",
            "the job's process was reaped before its leftover group was killed"
        );
    }

    /// On a worker with job cgroups that keeps no daemons, job B's Gradle client never picks
    /// job A's idle daemon (same user, same Gradle user home), which `cgroup.kill` on A's
    /// leaf kills when A ends: each job has a daemon registry of its own. Run alone in a
    /// delegated scope, like `delegated_job_cgroup_caps_memory_and_reports_oom`, with a
    /// larger memory limit for Gradle, for example:
    /// `systemd-run --user --scope -p Delegate=yes -p MemoryMax=6G <test binary> --ignored
    /// --exact worker::tests::keep_daemons_false_never_kills_a_daemon_another_job_uses`.
    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "needs a delegated cgroup and network for the Gradle wrapper"]
    async fn keep_daemons_false_never_kills_a_daemon_another_job_uses() {
        use base64::Engine as _;
        let tmp = tempfile::tempdir().unwrap();
        let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/gradle-sample");
        let proj_a = tmp.path().join("proj-a");
        let proj_b = tmp.path().join("proj-b");
        for p in [&proj_a, &proj_b] {
            let ok = std::process::Command::new("cp")
                .arg("-a")
                .arg(&fixture)
                .arg(p)
                .status()
                .unwrap()
                .success();
            assert!(ok);
        }
        let build_b = proj_b.join("build.gradle");
        let text = std::fs::read_to_string(&build_b).unwrap();
        std::fs::write(
            &build_b,
            text + "\ntasks.register('slow') { doLast { Thread.sleep(12000); println 'SLOW DONE' } }\n",
        )
        .unwrap();
        let gradle_home = tmp.path().join("gradle-home");
        std::fs::create_dir_all(&gradle_home).unwrap();
        // The Gradle distribution the Gradle tests share, when there is one.
        if let Ok(home) = std::env::var("HOME") {
            let shared = Path::new(&home).join(".cache/gradle-relevo/wrapper");
            if shared.exists() {
                let _ = std::os::unix::fs::symlink(&shared, gradle_home.join("wrapper"));
            }
        }
        let marker = tmp.path().join("a-built");

        let mut coord_cfg = CoordinatorConfig::default();
        coord_cfg.tenants.push(TenantConfig {
            name: "t1".to_string(),
            token_hash: hash_token("tenant-tok"),
            client_token_hashes: Vec::new(),
            clients: Vec::new(),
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
            machine: None,
            url: None,
            client_url: None,
        });
        let c_state = CoordinatorState::new(coord_cfg, Store::open_in_memory().unwrap()).unwrap();
        let (c_addr, _) = start_server_with_state(c_state, "127.0.0.1:0")
            .await
            .unwrap();
        let coord = format!("http://{c_addr}");
        let (w_addr, w_state, _) = start_server(WorkerConfig {
            name: "w1".to_string(),
            tenant: "t1".to_string(),
            coordinator_url: coord.clone(),
            token: "worker-tok".to_string(),
            bind: "127.0.0.1:0".to_string(),
            data_dir: tmp.path().join("wdata"),
            job_cgroups: true,
            keep_daemons: false,
            job_memory_floor_mb: HashMap::from([("default".to_string(), 3000)]),
            job_env: HashMap::from([(
                "GRADLE_USER_HOME".to_string(),
                gradle_home.display().to_string(),
            )]),
            ..Default::default()
        })
        .await
        .unwrap();
        let worker = format!("http://{w_addr}");
        w_state.send_heartbeat(&worker).await.unwrap();
        assert!(w_state.job_cgroup_root.is_some(), "not a delegated cgroup");
        let http = reqwest::Client::new();

        // Job A builds, leaving its daemon idle, then keeps running a little.
        let script_a = format!(
            "cd {} && ./gradlew help --daemon --info > a.log 2>&1; grep -iE 'daemon' a.log | cut -c1-200 | head -20; date +%T.%N; touch {}; sleep 6; date +%T.%N; ./gradlew --status",
            proj_a.display(),
            marker.display()
        );
        let (http_a, coord_a, worker_a) = (http.clone(), coord.clone(), worker.clone());
        let job_a = tokio::spawn(async move {
            run_remote_job(&http_a, &coord_a, &worker_a, "job-a", &script_a).await
        });
        for _ in 0..1200 {
            if marker.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(marker.exists(), "job A never built");
        tokio::time::sleep(Duration::from_millis(500)).await;
        // Job B's client finds A's idle daemon and runs its build there.
        let script_b = format!(
            "date +%T.%N; cd {} && ./gradlew slow --daemon --info > b.log 2>&1; rc=$?; grep -iE 'daemon|SLOW DONE|BUILD|disappeared' b.log | cut -c1-200 | head -30; date +%T.%N; exit $rc",
            proj_b.display()
        );
        // Another workspace than A's, so the worker does not queue B behind A.
        let place_b: PlacementResponse = http
            .post(format!("{coord}/v1/placements"))
            .bearer_auth("tenant-tok")
            .json(&PlacementRequest {
                kind: "default".to_string(),
                key: JobKey {
                    repo: "other-repo".to_string(),
                    tasks: vec!["job-b".to_string()],
                },
                dir: "/tmp/other-workspace".to_string(),
                client_worker: "client".to_string(),
                args: vec!["job-b".to_string()],
                dir_size_bytes: Some(10),
                where_override: Some("w1".to_string()),
            })
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let body_b = http
            .post(format!("{worker}/v1/jobs"))
            .bearer_auth(place_b.job_token.as_ref().unwrap())
            .json(&JobStartRequest {
                ticket_id: place_b.ticket.clone(),
                workspace_hash: place_b.workspace_hash.clone(),
                kind: "default".to_string(),
                command: vec!["sh".to_string(), "-c".to_string(), script_b.clone()],
                env: HashMap::new(),
            })
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        let events_b: Vec<JobStreamEvent> = body_b
            .lines()
            .filter_map(|l| serde_json::from_str::<JobStreamEvent>(l).ok())
            .collect();
        let (_, events_a) = job_a.await.unwrap();
        let mut out_a = String::new();
        for e in &events_a {
            match e {
                JobStreamEvent::Stdout { b64: s, .. } | JobStreamEvent::Stderr { b64: s, .. } => {
                    out_a.push_str(&String::from_utf8_lossy(
                        &base64::engine::general_purpose::STANDARD
                            .decode(s)
                            .unwrap_or_default(),
                    ));
                }
                other => out_a.push_str(&format!("EVENT {other:?}\n")),
            }
        }
        eprintln!("job A output:\n{out_a}");
        let b64 = base64::engine::general_purpose::STANDARD;
        let mut out = String::new();
        let mut code = None;
        for e in &events_b {
            match e {
                JobStreamEvent::Stdout { b64: s, .. } | JobStreamEvent::Stderr { b64: s, .. } => {
                    out.push_str(&String::from_utf8_lossy(&b64.decode(s).unwrap_or_default()));
                }
                JobStreamEvent::Exit { code: c, .. } => code = Some(*c),
                _ => {}
            }
        }
        let _ = std::process::Command::new("./gradlew")
            .arg("--stop")
            .current_dir(&proj_a)
            .env("GRADLE_USER_HOME", &gradle_home)
            .output();
        eprintln!("job B code={code:?} output:\n{out}");
        assert_eq!(
            code,
            Some(0),
            "job B lost its build when job A ended:\n{out}"
        );
    }

    /// Needs a delegated cgroup v2 subtree with the memory controller, so it is ignored by
    /// default. Run it alone, in its own process, for example:
    /// `systemd-run --user --scope -p Delegate=yes -p MemoryMax=1G -p OOMPolicy=continue
    ///   target/debug/deps/relevo-<hash>
    ///   --ignored --exact worker::tests::delegated_job_cgroup_caps_memory_and_reports_oom`
    /// The scope's `MemoryMax` must stay well below 1.5 GB for the escape check.
    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "needs a delegated cgroup (systemd-run --user --scope -p Delegate=yes)"]
    async fn delegated_job_cgroup_caps_memory_and_reports_oom() {
        let tmp = tempfile::tempdir().unwrap();
        let mut coord_cfg = CoordinatorConfig::default();
        coord_cfg.kinds.get_mut("default").unwrap().default_peak_mb = 100;
        coord_cfg.tenants.push(TenantConfig {
            name: "t1".to_string(),
            token_hash: hash_token("tenant-tok"),
            client_token_hashes: Vec::new(),
            clients: Vec::new(),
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
            machine: None,
            url: None,
            client_url: None,
        });
        let c_state = CoordinatorState::new(coord_cfg, Store::open_in_memory().unwrap()).unwrap();
        let (c_addr, _) = start_server_with_state(c_state, "127.0.0.1:0")
            .await
            .unwrap();
        let coord = format!("http://{c_addr}");
        let (w_addr, w_state, _) = start_server(WorkerConfig {
            name: "w1".to_string(),
            tenant: "t1".to_string(),
            coordinator_url: coord.clone(),
            token: "worker-tok".to_string(),
            bind: "127.0.0.1:0".to_string(),
            data_dir: tmp.path().join("wdata"),
            job_cgroups: true,
            job_memory_floor_mb: HashMap::from([("default".to_string(), 0)]),
            ..Default::default()
        })
        .await
        .unwrap();
        let worker = format!("http://{w_addr}");
        w_state.send_heartbeat(&worker).await.unwrap();
        let root = w_state
            .job_cgroup_root
            .clone()
            .expect("per-job cgroups did not set up; is this cgroup delegated?");
        let own_cgroup = std::fs::read_to_string("/proc/self/cgroup").unwrap();
        assert!(own_cgroup.trim_end().ends_with("/worker"), "{own_cgroup}");

        let http = reqwest::Client::new();
        let exit_of = |events: &[JobStreamEvent]| {
            events
                .iter()
                .find_map(|e| match e {
                    JobStreamEvent::Exit {
                        code,
                        peak_mb,
                        oom_killed,
                        cap_killed,
                        memory_cap_mb,
                        ..
                    } => Some((*code, *peak_mb, *cap_killed, *memory_cap_mb, *oom_killed)),
                    _ => None,
                })
                .expect("no exit event")
        };

        // A small job runs under a 150 MB cap (100 MB reserved, 50% margin, no floor) and
        // its leaf is gone afterwards.
        let (_, events) = run_remote_job(&http, &coord, &worker, "small", "echo ok").await;
        let (code, _, at_cap, cap, oom) = exit_of(&events);
        assert_eq!((code, at_cap, cap, oom), (0, false, Some(150), false));
        let job_id = events
            .iter()
            .find_map(|e| match e {
                JobStreamEvent::Started { job_id } => Some(job_id.clone()),
                _ => None,
            })
            .unwrap();
        assert!(!root.path().join(format!("job-{job_id}")).exists());

        // A job that needs 400 MB is OOM-killed at the cap and reports at least the cap.
        let (place, events) = run_remote_job(
            &http,
            &coord,
            &worker,
            "hog",
            "head -c 400000000 /dev/zero | tail > /dev/null",
        )
        .await;
        let (code, peak, at_cap, cap, oom) = exit_of(&events);
        assert!(
            at_cap && oom,
            "expected a kill at the cap, got code={code} peak={peak}"
        );
        assert_ne!(code, 0);
        assert_eq!(cap, Some(150));
        assert!(peak >= 150, "peak {peak}");

        // Finishing the ticket as killed at its cap makes the next placement reserve more.
        let r = http
            .delete(format!("{coord}/v1/tickets/{}", place.ticket))
            .bearer_auth("tenant-tok")
            .json(&TicketFinishRequest {
                exit: code,
                seconds: 1.0,
                peak_mb: peak,
                upload_seconds: None,
                oom_killed: true,
                cap_killed: true,
            })
            .send()
            .await
            .unwrap();
        assert!(r.status().is_success());
        let (next, _) = run_remote_job(&http, &coord, &worker, "hog", "true").await;
        assert!(
            next.expected_peak_mb >= 150,
            "next reservation {} should be at least the old cap",
            next.expected_peak_mb
        );

        // The cap guards against accidents only: a job can lift its own limits. When it
        // then outgrows the limit above it (this scope's MemoryMax), the kill is an OOM
        // kill but not a kill at its cap.
        let (_, events) = run_remote_job(
            &http,
            &coord,
            &worker,
            "escape",
            "cg=/sys/fs/cgroup$(cut -d: -f3 /proc/self/cgroup); \
             echo max > $cg/memory.high && echo max > $cg/memory.max && \
             head -c 1500000000 /dev/zero | tail > /dev/null",
        )
        .await;
        let (code, peak, at_cap, _, oom) = exit_of(&events);
        assert_ne!(code, 0);
        assert!(
            oom && !at_cap,
            "expected an OOM kill from the scope's limit, got code={code} peak={peak} at_cap={at_cap}"
        );

        // What a job leaves running moves to `daemons` on this worker, which keeps daemons,
        // and is killed through `cgroup.kill` on one that keeps none. The leftover runs in
        // its own session, out of the job's process group, so only the cgroup reaches it.
        let pid_file = tmp.path().join("leftover.pid");
        let script = format!(
            "setsid sleep 60 > /dev/null 2>&1 < /dev/null & echo $! > {}",
            pid_file.display()
        );
        let leftover = || -> u32 {
            std::fs::read_to_string(&pid_file)
                .unwrap()
                .trim()
                .parse()
                .unwrap()
        };
        let (_, events) = run_remote_job(&http, &coord, &worker, "leave", &script).await;
        assert_eq!(exit_of(&events).0, 0);
        let kept = leftover();
        let daemons = std::fs::read_to_string(root.path().join("daemons/cgroup.procs")).unwrap();
        assert!(
            daemons.lines().any(|l| l.trim() == kept.to_string()),
            "{kept} not in daemons: {daemons}"
        );
        // SAFETY: plain kill(2) on the test's own leftover.
        unsafe { libc::kill(kept as libc::pid_t, libc::SIGKILL) };

        let (w2_addr, w2_state, _) = start_server(WorkerConfig {
            name: "w1".to_string(),
            tenant: "t1".to_string(),
            coordinator_url: coord.clone(),
            token: "worker-tok".to_string(),
            bind: "127.0.0.1:0".to_string(),
            data_dir: tmp.path().join("wdata2"),
            job_cgroups: true,
            keep_daemons: false,
            job_memory_floor_mb: HashMap::from([("default".to_string(), 0)]),
            ..Default::default()
        })
        .await
        .unwrap();
        let worker2 = format!("http://{w2_addr}");
        w2_state.send_heartbeat(&worker2).await.unwrap();
        let (_, events) = run_remote_job(&http, &coord, &worker2, "leave", &script).await;
        assert_eq!(exit_of(&events).0, 0);
        let killed = leftover();
        assert_ne!(killed, kept);
        let mut gone = process_gone(killed);
        for _ in 0..40 {
            if gone {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
            gone = process_gone(killed);
        }
        assert!(gone, "the leftover {killed} outlived its job");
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
