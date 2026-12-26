use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use axum::body::Body;
use axum::extract::{DefaultBodyLimit, Path as AxumPath, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use serde::Deserialize;
use tokio::net::TcpListener;
use tokio::sync::RwLock;
use tokio_util::io::ReaderStream;
use tracing::{info, warn};

use crate::cache::CacheStore;
use crate::config::{
    ClientKeyMatch, CoordinatorConfig, CoordinatorWorkerConfig, TenantClientKey, TenantConfig,
};
use crate::placement::{
    ActiveTicketInfo, PlacementDecision, PlacementParams, WorkerSnapshot, evaluate_placement,
};
use crate::protocol::{
    AdminConfigResponse, AdminPauseRequest, AdminTenantKeyRequest, AdminTenantSummary,
    AdminWorkerSummary, AdmissionOutcome, AdmitRequest, AdmitResponse, BatchPlacementRequest,
    BatchPlacementResponse, BatchShardPlacement, CandidateEval, LiveDaemonInfo, PlacementRecord,
    PlacementRequest, PlacementResponse, PlacementsHistoryResponse, RunningJobInfo, StatusResponse,
    StatusWorkerInfo, TicketAdmitRequest, TicketAdmitResponse, TicketFinishRequest,
    TicketRenewResponse, VerifyJobTokenRequest, VerifyJobTokenResponse, WorkerHeartbeat,
    workspace_hash,
};
use crate::security::{
    generate_random_token, validate_clean_abs_dir, verify_dir_ownership, verify_token,
};
use crate::store::{FailingWorker, NewPlacement, OomLimit, Store};
use crate::tls;

#[derive(Debug, Clone)]
struct LiveWorkerRecord {
    /// URL the coordinator uses (admission calls): the pinned `url` when configured,
    /// otherwise the URL from the last heartbeat.
    url: String,
    /// URL handed to clients in placements: the pinned `client_url`, otherwise `url`.
    client_url: String,
    /// URL the worker reported in its last heartbeat.
    reported_url: String,
    free_mb: u64,
    total_mb: u64,
    cores: usize,
    load_1m: f64,
    max_jobs: usize,
    has_admission_hook: bool,
    admit_token: Option<String>,
    running_jobs: Vec<RunningJobInfo>,
    warm_workspaces: HashSet<String>,
    live_daemons: Vec<LiveDaemonInfo>,
    last_seen: i64,
}

#[derive(Debug, Clone)]
struct ActiveTicketRecord {
    ticket_id: String,
    tenant: String,
    /// The client worker the job was placed for; a key bound to another one cannot see it.
    client_worker: String,
    worker: String,
    local: bool,
    reason: String,
    worker_url: Option<String>,
    job_token: String,
    workspace_hash: String,
    /// `kind:repo`, the label the admission hook gets.
    label: String,
    expected_peak_mb: u64,
    expected_duration_secs: f64,
    warm: bool,
    wait_secs: f64,
    /// The ticket holds a lease from its worker's admission hook: a remote placement's
    /// granted short check, or a local job's turn the worker said it holds.
    admitted: bool,
    /// A local job's wait for its turn, started by `POST /v1/tickets/{id}/admit`.
    local_admission: Option<Arc<LocalAdmission>>,
    created_at: i64,
    expires_at: i64,
}

impl ActiveTicketRecord {
    /// Whether ending the ticket must tell its worker: it holds a lease, or a local
    /// admission was asked for (the release then withdraws a request still waiting, or
    /// wins over one that has not reached the worker yet).
    fn needs_release(&self) -> bool {
        self.admitted || self.local_admission.is_some()
    }
}

#[derive(Debug, Default)]
struct CoordinatorMetrics {
    placements_local: AtomicU64,
    placements_remote: AtomicU64,
    remote_failures: AtomicU64,
}

/// Admission refusals a worker has given in a row.
#[derive(Debug, Clone, Copy)]
struct RefusalStreak {
    count: u32,
    first_at: i64,
    last_at: i64,
}

/// How far back [`CoordinatorState::refresh_failing_workers`] looks.
const FAILING_WINDOW_SECS: i64 = 24 * 3600;
/// A worker that refuses this many jobs in a row over at least this long takes no work.
const REFUSALS_TO_FAIL: u32 = 5;
const REFUSING_SECS_TO_FAIL: i64 = 2 * 3600;
/// How long a job that failed on a worker and then passed locally stays off that worker.
const UNFIT_SECS: i64 = 3 * 24 * 3600;
/// Longest failure text stored, in characters.
const MAX_FAILURE_CHARS: usize = 300;

pub struct CoordinatorState {
    pub config: CoordinatorConfig,
    pub store: Arc<Store>,
    pub cache: Option<Arc<CacheStore>>,
    http: reqwest::Client,
    // Lock order. `tenants` and `workers` are never held while another lock is taken:
    // code that needs them with live state reads a copy (`workers_snapshot`) first.
    // Among the others the order is `live_workers`, then `active_tickets`, then
    // `job_tokens`. tokio's RwLock queues readers behind a waiting writer, so two paths
    // taking two locks in opposite orders deadlock as soon as writers wait on both.
    tenants: RwLock<Vec<TenantConfig>>,
    workers: RwLock<Vec<CoordinatorWorkerConfig>>,
    live_workers: RwLock<HashMap<(String, String), LiveWorkerRecord>>,
    active_tickets: RwLock<HashMap<String, ActiveTicketRecord>>,
    job_tokens: RwLock<HashMap<String, String>>,
    placement_lock: tokio::sync::Mutex<()>,
    metrics: CoordinatorMetrics,
    /// `(tenant, worker)` -> its admission refusals since it last accepted a job.
    refusals: std::sync::Mutex<HashMap<(String, String), RefusalStreak>>,
    /// Workers that take no jobs or do not get them done, as last computed.
    failing: std::sync::Mutex<Vec<FailingWorker>>,
}

impl CoordinatorState {
    pub fn new(config: CoordinatorConfig, store: Store) -> Result<Arc<Self>> {
        for w in &config.workers {
            w.validate()?;
        }
        let store = Arc::new(store);
        let cache = match &config.cache_dir {
            Some(dir) => Some(Arc::new(CacheStore::new(
                dir.clone(),
                config.effective_max_cache_bytes(),
                Arc::clone(&store),
            )?)),
            None => None,
        };
        // Coordinator HTTP timeout must exceed the worker's admission hook timeout so the
        // coordinator does not give up just as the hook grants a lease.
        let http_timeout = config.admission_timeout_secs.saturating_add(5).max(10);
        let http = tls::build_http_client(
            http_timeout,
            Some(http_timeout),
            config.tls_ca_cert.as_deref(),
        )?;
        let tenants = RwLock::new(config.tenants.clone());
        let workers = RwLock::new(config.workers.clone());
        Ok(Arc::new(Self {
            config,
            store,
            cache,
            http,
            tenants,
            workers,
            live_workers: RwLock::new(HashMap::new()),
            active_tickets: RwLock::new(HashMap::new()),
            job_tokens: RwLock::new(HashMap::new()),
            placement_lock: tokio::sync::Mutex::new(()),
            metrics: CoordinatorMetrics::default(),
            refusals: std::sync::Mutex::new(HashMap::new()),
            failing: std::sync::Mutex::new(Vec::new()),
        }))
    }

    /// Note whether a worker's admission hook took a job.
    fn note_admission(&self, tenant: &str, worker: &str, admitted: bool, now: i64) {
        let key = (tenant.to_string(), worker.to_string());
        let mut refusals = self.refusals.lock().unwrap();
        if admitted {
            refusals.remove(&key);
            return;
        }
        let streak = refusals.entry(key).or_insert(RefusalStreak {
            count: 0,
            first_at: now,
            last_at: now,
        });
        streak.count += 1;
        streak.last_at = now;
    }

    /// Work out which workers take no jobs or do not get them done, for `/health` and
    /// `/metrics`: those whose latest remote jobs all went wrong (see
    /// [`Store::failing_workers`]) and those that have refused every job for hours. Logs
    /// each worker that starts or stops failing.
    pub async fn refresh_failing_workers(&self, now: i64) {
        let mut failing = match self.store.failing_workers(now - FAILING_WINDOW_SECS) {
            Ok(failing) => failing,
            Err(e) => {
                warn!(error = %e, "could not work out the failing workers");
                return;
            }
        };
        {
            let mut refusals = self.refusals.lock().unwrap();
            refusals.retain(|_, r| now - r.last_at < FAILING_WINDOW_SECS);
            for ((tenant, worker), r) in refusals.iter() {
                if r.count >= REFUSALS_TO_FAIL
                    && now - r.first_at >= REFUSING_SECS_TO_FAIL
                    && !failing
                        .iter()
                        .any(|f| &f.tenant == tenant && &f.worker == worker)
                {
                    failing.push(FailingWorker {
                        tenant: tenant.clone(),
                        worker: worker.clone(),
                        last: format!("its admission hook refused {} jobs in a row", r.count),
                        refusing: true,
                    });
                }
            }
        }
        // A worker taken out of the configuration no longer counts.
        let workers = self.workers_snapshot().await;
        failing.retain(|f| {
            workers
                .iter()
                .any(|w| w.tenant == f.tenant && w.name == f.worker)
        });

        let before = std::mem::replace(&mut *self.failing.lock().unwrap(), failing.clone());
        let known = |list: &[FailingWorker], f: &FailingWorker| {
            list.iter()
                .any(|o| o.tenant == f.tenant && o.worker == f.worker)
        };
        for f in failing.iter().filter(|f| !known(&before, f)) {
            warn!(tenant = %f.tenant, worker = %f.worker, last = %f.last, "worker is failing");
        }
        for f in before.iter().filter(|f| !known(&failing, f)) {
            info!(tenant = %f.tenant, worker = %f.worker, "worker is no longer failing");
        }
    }

    fn failing_count(&self) -> usize {
        self.failing.lock().unwrap().len()
    }

    /// What went wrong with the last job of a worker whose latest jobs all did. Such a
    /// worker gets no more until one of them is a day old, then one more try.
    fn failing_reason(&self, w: &CoordinatorWorkerConfig) -> Option<String> {
        self.failing
            .lock()
            .unwrap()
            .iter()
            .find(|f| !f.refusing && f.tenant == w.tenant && f.worker == w.name)
            .map(|f| f.last.clone())
    }

    /// The paused workers and machines, with the reason of each.
    fn pauses(&self) -> HashMap<String, String> {
        self.store.pauses().unwrap_or_else(|e| {
            warn!(error = %e, "could not read which workers are paused");
            HashMap::new()
        })
    }

    pub async fn reap_expired_tickets(&self, now: i64) -> Vec<String> {
        let mut expired = Vec::new();
        {
            let mut tickets = self.active_tickets.write().await;
            let mut tokens = self.job_tokens.write().await;
            let expired_ids: Vec<String> = tickets
                .iter()
                .filter(|(_, t)| now >= t.expires_at)
                .map(|(id, _)| id.clone())
                .collect();
            for id in expired_ids {
                if let Some(t) = tickets.remove(&id) {
                    tokens.remove(&t.job_token);
                    expired.push(t);
                }
            }
        }

        let mut ids = Vec::with_capacity(expired.len());
        for t in expired {
            ids.push(t.ticket_id.clone());
            let _ = self
                .store
                .mark_placement_status(&t.ticket_id, "expired", now);
            if t.needs_release() {
                // Reaping runs under the placement lock; the release must not hold it.
                self.spawn_release_worker_admission(&t.tenant, &t.worker, &t.ticket_id)
                    .await;
            }
            info!(
                ticket = %t.ticket_id,
                tenant = %t.tenant,
                worker = %t.worker,
                "ticket expired"
            );
        }
        ids
    }

    /// Store how a placement's admission went, as `admitted after 12s` or `rejected`.
    fn record_admission(&self, id: &str, tenant: &str, outcome: AdmissionOutcome, waited: f64) {
        let text = if waited >= 1.0 {
            format!("{} after {:.0}s", outcome.as_str(), waited)
        } else {
            outcome.as_str().to_string()
        };
        if let Err(e) = self.store.set_placement_admission(id, tenant, &text) {
            warn!(ticket = %id, error = %e, "could not record the admission outcome");
        }
    }

    /// The worker's admission endpoint for releasing `ticket_id`, with its token.
    async fn admission_release_target(
        &self,
        tenant: &str,
        worker: &str,
        ticket_id: &str,
    ) -> Option<(String, String)> {
        let live = self.live_workers.read().await;
        live.get(&(tenant.to_string(), worker.to_string()))
            .and_then(|w| {
                w.admit_token.clone().map(|tok| {
                    let url = format!("{}/v1/admit/{}", w.url.trim_end_matches('/'), ticket_id);
                    (url, tok)
                })
            })
    }

    async fn release_worker_admission(&self, tenant: &str, worker: &str, ticket_id: &str) {
        if let Some((url, tok)) = self
            .admission_release_target(tenant, worker, ticket_id)
            .await
        {
            let _ = self.http.delete(url).bearer_auth(tok).send().await;
        }
    }

    /// Release a lease in the background, bounded by a timeout, so the caller (the reaper,
    /// which may hold the placement lock) never waits on a worker.
    async fn spawn_release_worker_admission(&self, tenant: &str, worker: &str, ticket_id: &str) {
        let Some((url, tok)) = self
            .admission_release_target(tenant, worker, ticket_id)
            .await
        else {
            return;
        };
        let http = self.http.clone();
        let limit =
            Duration::from_secs(self.config.admission_timeout_secs.saturating_add(5).max(10));
        let ticket = ticket_id.to_string();
        tokio::spawn(async move {
            let sent = tokio::time::timeout(limit, http.delete(url).bearer_auth(tok).send()).await;
            if !matches!(sent, Ok(Ok(ref r)) if r.status().is_success()) {
                warn!(ticket = %ticket, "could not release the admission lease of an expired ticket");
            }
        });
    }

    /// Configured workers across every tenant, and how many of them heartbeated within
    /// `worker_timeout_secs`. Workers removed from the configuration are not counted.
    async fn worker_counts(&self, now: i64) -> (usize, usize) {
        let timeout = self.config.worker_timeout_secs as i64;
        let workers = self.workers_snapshot().await;
        let live = self.live_workers.read().await;
        let healthy = workers
            .iter()
            .filter(|w| {
                live.get(&(w.tenant.clone(), w.name.clone()))
                    .is_some_and(|l| (now - l.last_seen) <= timeout)
            })
            .count();
        (workers.len(), healthy)
    }

    /// Authenticate a `/metrics` scrape. Admin keys and dedicated metrics keys
    /// (`metrics_token_hashes`) are accepted; tenant client keys and worker tokens get
    /// `403`, and a missing or unknown token gets `401`.
    async fn authenticate_metrics(&self, headers: &HeaderMap) -> Result<(), StatusCode> {
        let Some(token) = bearer_token(headers) else {
            return Err(StatusCode::UNAUTHORIZED);
        };
        if self
            .config
            .metrics_token_hashes
            .iter()
            .any(|h| !h.is_empty() && verify_token(token, h))
        {
            return Ok(());
        }
        self.authenticate_admin(headers).await
    }

    async fn authenticate_tenant(&self, headers: &HeaderMap) -> Option<TenantConfig> {
        self.authenticate_client(headers).await.map(|(t, _)| t)
    }

    /// Authenticate a tenant client key and return what the key is bound to.
    async fn authenticate_client(
        &self,
        headers: &HeaderMap,
    ) -> Option<(TenantConfig, ClientKeyMatch)> {
        let token = bearer_token(headers)?;
        let tenants = self.tenants.read().await;
        tenants
            .iter()
            .find_map(|t| t.match_client_token(token).map(|m| (t.clone(), m)))
    }

    /// A copy of the configured workers, so `workers` is not held while other locks are
    /// taken.
    async fn workers_snapshot(&self) -> Vec<CoordinatorWorkerConfig> {
        self.workers.read().await.clone()
    }

    async fn authenticate_worker(&self, headers: &HeaderMap) -> Option<CoordinatorWorkerConfig> {
        let token = bearer_token(headers)?;
        let workers = self.workers.read().await;
        workers
            .iter()
            .find(|w| verify_token(token, &w.token_hash))
            .cloned()
    }

    /// Authenticate an admin request. Returns `Ok(())` only for configured admin keys;
    /// returns `Err(FORBIDDEN)` if a non-admin client/worker key is presented, and
    /// `Err(UNAUTHORIZED)` if no valid token is presented.
    async fn authenticate_admin(&self, headers: &HeaderMap) -> Result<(), StatusCode> {
        let Some(token) = bearer_token(headers) else {
            return Err(StatusCode::UNAUTHORIZED);
        };
        if self
            .config
            .admin_token_hashes
            .iter()
            .any(|h| !h.is_empty() && verify_token(token, h))
        {
            return Ok(());
        }
        if self.authenticate_tenant(headers).await.is_some()
            || self.authenticate_worker(headers).await.is_some()
        {
            return Err(StatusCode::FORBIDDEN);
        }
        Err(StatusCode::UNAUTHORIZED)
    }

    /// Authenticate a Remote Build Cache request. Accepts:
    /// - `Authorization: Bearer <tenant_token>`
    /// - `Authorization: Basic base64("relevo:<tenant_token>")`
    /// - `Authorization: Basic base64("job:<job_token>")` (for active remote jobs)
    async fn authenticate_cache_tenant(&self, headers: &HeaderMap) -> Option<String> {
        if let Some(t) = self.authenticate_tenant(headers).await {
            return Some(t.name);
        }
        let val = headers.get("authorization")?.to_str().ok()?;
        let encoded = val.strip_prefix("Basic ")?.trim();
        let decoded = B64.decode(encoded).ok()?;
        let creds = String::from_utf8(decoded).ok()?;
        let (user, pass) = creds.split_once(':')?;
        if user == "job" {
            let now = now_epoch();
            let tickets = self.active_tickets.read().await;
            let tokens = self.job_tokens.read().await;
            let ticket_id = tokens.get(pass)?;
            let ticket = tickets.get(ticket_id)?;
            if now < ticket.expires_at {
                return Some(ticket.tenant.clone());
            }
            return None;
        }
        let tenants = self.tenants.read().await;
        tenants
            .iter()
            .find(|t| t.matches_client_token(pass))
            .map(|t| t.name.clone())
    }

    /// Snapshots of this tenant's workers for placement, with the memory that other
    /// tenants reserved on the same physical machine taken off their free memory.
    async fn placement_snapshots(
        &self,
        tenant_cfg: &TenantConfig,
        now: i64,
    ) -> Vec<WorkerSnapshot> {
        let workers_cfg = self.workers_snapshot().await;
        let live = self.live_workers.read().await;
        let tickets = self.active_tickets.read().await;
        let timeout = self.config.worker_timeout_secs as i64;

        let mut worker_machine: HashMap<(&str, &str), String> = HashMap::new();
        for wcfg in workers_cfg.iter() {
            let url = live
                .get(&(wcfg.tenant.clone(), wcfg.name.clone()))
                .map(|lr| lr.url.as_str());
            if let Some(mkey) = derive_machine_key(wcfg, url) {
                worker_machine.insert((wcfg.tenant.as_str(), wcfg.name.as_str()), mkey);
            }
        }

        let pauses = self.pauses();
        let mut list = Vec::new();
        for wcfg in workers_cfg.iter().filter(|w| w.tenant == tenant_cfg.name) {
            let live_rec = live.get(&(tenant_cfg.name.clone(), wcfg.name.clone()));
            let this_machine = worker_machine.get(&(wcfg.tenant.as_str(), wcfg.name.as_str()));

            let active_for_worker: Vec<ActiveTicketInfo> = tickets
                .values()
                .filter(|t| t.tenant == tenant_cfg.name && t.worker == wcfg.name)
                .map(|t| ActiveTicketInfo {
                    ticket_id: t.ticket_id.clone(),
                    expected_peak_mb: t.expected_peak_mb,
                    expected_duration_secs: t.expected_duration_secs,
                    created_at: t.created_at,
                })
                .collect();

            // Memory reserved by OTHER tenants on the same physical machine (opaque total,
            // never exposing another tenant's identity, jobs, or tickets).
            let other_tenant_reserved_mb: u64 = match this_machine {
                Some(mkey) => tickets
                    .values()
                    .filter(|t| {
                        t.tenant != tenant_cfg.name
                            && worker_machine
                                .get(&(t.tenant.as_str(), t.worker.as_str()))
                                .map(|m| m == mkey)
                                .unwrap_or(false)
                    })
                    .map(|t| t.expected_peak_mb)
                    .sum(),
                None => 0,
            };

            match live_rec {
                Some(lr) => {
                    let healthy = (now - lr.last_seen) <= timeout;
                    list.push(WorkerSnapshot {
                        name: wcfg.name.clone(),
                        url: Some(lr.url.clone()),
                        healthy,
                        speed: wcfg.speed,
                        max_jobs: lr.max_jobs,
                        priority: wcfg.priority,
                        last_resort: wcfg.last_resort,
                        kinds: wcfg.kinds.clone(),
                        max_job_mb: wcfg.max_job_mb,
                        free_mb: lr.free_mb.saturating_sub(other_tenant_reserved_mb),
                        total_mb: lr.total_mb,
                        cores: lr.cores,
                        load_1m: lr.load_1m,
                        has_admission_hook: lr.has_admission_hook,
                        admit_token: lr.admit_token.clone(),
                        running_jobs: lr.running_jobs.clone(),
                        warm_workspaces: lr.warm_workspaces.clone(),
                        live_daemons: lr.live_daemons.clone(),
                        active_tickets: active_for_worker,
                        paused: pause_of(&pauses, wcfg),
                        failing: self.failing_reason(wcfg),
                    });
                }
                None => {
                    list.push(WorkerSnapshot {
                        name: wcfg.name.clone(),
                        url: None,
                        healthy: false,
                        speed: wcfg.speed,
                        max_jobs: wcfg.max_jobs,
                        priority: wcfg.priority,
                        last_resort: wcfg.last_resort,
                        kinds: wcfg.kinds.clone(),
                        max_job_mb: wcfg.max_job_mb,
                        free_mb: 0,
                        total_mb: 0,
                        cores: 1,
                        load_1m: 0.0,
                        has_admission_hook: false,
                        admit_token: None,
                        running_jobs: Vec::new(),
                        warm_workspaces: HashSet::new(),
                        live_daemons: Vec::new(),
                        active_tickets: active_for_worker,
                        paused: pause_of(&pauses, wcfg),
                        failing: self.failing_reason(wcfg),
                    });
                }
            }
        }
        list
    }

    /// Place one job. Each round evaluates the workers under `placement_lock` and
    /// reserves the job's memory on the chosen one as a pending ticket; the lock is
    /// released before asking a remote worker's admission hook, so other placements and
    /// their admission calls go on meanwhile. A worker whose hook refuses is left out and
    /// the next round evaluates again. A local placement asks for no admission here: the
    /// client takes its memory turn afterwards through `POST /v1/tickets/{id}/admit`.
    async fn place_one(
        &self,
        tenant_cfg: &TenantConfig,
        req: &PlacementRequest,
    ) -> Result<PlacementResponse, (StatusCode, String)> {
        let ws_hash = workspace_hash(&req.client_worker, &req.dir);
        let key_hash = req.key.hash_hex(&req.kind);
        let kind_cfg = self.config.kind_config(&req.kind);

        let mut history = self
            .store
            .load_history(&tenant_cfg.name, &req.kind, &key_hash, &ws_hash)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        // Only a hint: without it the job is placed as if it had never failed anywhere.
        let since = now_epoch() - UNFIT_SECS;
        match self
            .store
            .unfit_workers(&tenant_cfg.name, &req.kind, &key_hash, since)
        {
            Ok(unfit) => history.unfit = unfit,
            Err(e) => warn!(error = %e, "could not look for workers unfit for a job"),
        }

        let ticket_id = uuid::Uuid::new_v4().to_string();
        let job_token = generate_random_token();
        let label = format!("{}:{}", req.kind, req.key.repo);
        let mut refused: Vec<CandidateEval> = Vec::new();
        let mut refused_names: HashSet<String> = HashSet::new();

        loop {
            let guard = self.placement_lock.lock().await;
            let now = now_epoch();
            self.reap_expired_tickets(now).await;

            let snapshots: Vec<WorkerSnapshot> = self
                .placement_snapshots(tenant_cfg, now)
                .await
                .into_iter()
                .filter(|s| !refused_names.contains(&s.name))
                .collect();
            let params = PlacementParams {
                policy: self.config.policy,
                alpha: self.config.alpha,
                memory_margin_mb: self.config.memory_margin_mb,
                peak_margin_ratio: self.config.peak_margin_ratio,
                default_upload_bytes_per_sec: self.config.default_upload_bytes_per_sec,
                default_upload_overhead_secs: self.config.default_upload_overhead_secs,
                kind_cfg: &kind_cfg,
                workspace_hash: &ws_hash,
                now,
            };
            let mut decision = evaluate_placement(&params, req, &snapshots, &history);
            decision.candidates.extend(refused.iter().cloned());

            let mut reason = decision.reason.clone();
            let chosen_worker = match decision.ranked_workers.first() {
                Some(top) if !decision.forced_local => top.clone(),
                _ => {
                    if !refused_names.is_empty() {
                        reason =
                            "all eligible workers rejected by admission hook; falling back to local"
                                .to_string();
                    }
                    req.client_worker.clone()
                }
            };
            let local = chosen_worker == req.client_worker;
            if local && req.where_override.is_none() {
                for c in &decision.candidates {
                    if history.unfit.contains_key(&c.worker)
                        && let Some(why) = &c.reject_reason
                    {
                        reason.push_str(&format!("; not on {}: {why}", c.worker));
                    }
                }
            }
            let admission_target = if local {
                None
            } else {
                snapshots
                    .iter()
                    .find(|s| s.name == chosen_worker && s.has_admission_hook)
                    .and_then(|s| Some((s.url.clone()?, s.admit_token.clone()?)))
            };

            let chosen_cand = decision
                .candidates
                .iter()
                .find(|c| c.worker == chosen_worker);
            let warm = chosen_cand.map(|c| c.warm).unwrap_or(false);
            let wait_secs = chosen_cand.map(|c| c.wait_secs).unwrap_or(0.0);
            let expected_duration_secs = chosen_cand
                .map(|c| c.duration_secs)
                .unwrap_or(kind_cfg.default_duration_secs);
            let ttl = self.config.ticket_ttl_secs as i64;
            let record = ActiveTicketRecord {
                ticket_id: ticket_id.clone(),
                tenant: tenant_cfg.name.clone(),
                client_worker: req.client_worker.clone(),
                worker: chosen_worker.clone(),
                local,
                reason: reason.clone(),
                worker_url: None,
                job_token: job_token.clone(),
                workspace_hash: ws_hash.clone(),
                label: label.clone(),
                expected_peak_mb: decision.expected_peak_mb,
                expected_duration_secs,
                warm,
                wait_secs,
                admitted: admission_target.is_some(),
                local_admission: None,
                created_at: now,
                // A pending reservation outlives the admission call it waits for.
                expires_at: now
                    + ttl
                    + if admission_target.is_some() {
                        self.config.admission_timeout_secs as i64 + 10
                    } else {
                        0
                    },
            };

            let Some((admit_base, admit_tok)) = admission_target else {
                let resp = self
                    .commit_placement(tenant_cfg, req, &key_hash, record, &decision)
                    .await;
                drop(guard);
                return resp;
            };

            // Reserve the memory on the chosen worker while its hook is asked, without
            // holding the placement lock.
            self.active_tickets
                .write()
                .await
                .insert(ticket_id.clone(), record.clone());
            drop(guard);

            let admitted = self
                .admit_remote(
                    &admit_base,
                    &admit_tok,
                    &ticket_id,
                    decision.expected_peak_mb,
                    &label,
                    &req.kind,
                )
                .await;
            self.note_admission(&tenant_cfg.name, &chosen_worker, admitted, now_epoch());
            if admitted {
                let _guard = self.placement_lock.lock().await;
                return self
                    .commit_placement(tenant_cfg, req, &key_hash, record, &decision)
                    .await;
            }

            warn!(worker = %chosen_worker, ticket = %ticket_id, "admission hook rejected worker");
            self.active_tickets.write().await.remove(&ticket_id);
            // Best-effort release in case the worker granted the lease right as HTTP timed out.
            let release_url = format!(
                "{}/v1/admit/{}",
                admit_base.trim_end_matches('/'),
                ticket_id
            );
            let _ = self
                .http
                .delete(release_url)
                .bearer_auth(&admit_tok)
                .send()
                .await;
            refused_names.insert(chosen_worker.clone());
            if let Some(mut cand) = chosen_cand.cloned() {
                cand.eligible = false;
                cand.can_run_now = false;
                cand.reject_reason = Some("admission hook rejected or timed out".to_string());
                refused.push(cand);
            }
        }
    }

    /// Ask a remote worker's admission hook for a quick turn (`admission_timeout_secs`).
    async fn admit_remote(
        &self,
        base_url: &str,
        admit_token: &str,
        ticket_id: &str,
        memory_mb: u64,
        label: &str,
        kind: &str,
    ) -> bool {
        let admit_url = format!("{}/v1/admit", base_url.trim_end_matches('/'));
        let resp = self
            .http
            .post(&admit_url)
            .bearer_auth(admit_token)
            .json(&AdmitRequest {
                ticket_id: ticket_id.to_string(),
                memory_mb,
                label: label.to_string(),
                kind: Some(kind.to_string()),
                wait_secs: None,
                hold: false,
            })
            .send()
            .await;
        match resp {
            Ok(r) if r.status().is_success() => r
                .json::<AdmitResponse>()
                .await
                .map(|a| a.admitted)
                .unwrap_or(false),
            _ => false,
        }
    }

    /// Record a placement: the store row, the active ticket with its job token, and the
    /// response for the client. On a store error the reservation and any lease are undone.
    async fn commit_placement(
        &self,
        tenant_cfg: &TenantConfig,
        req: &PlacementRequest,
        key_hash: &str,
        mut record: ActiveTicketRecord,
        decision: &PlacementDecision,
    ) -> Result<PlacementResponse, (StatusCode, String)> {
        let now = now_epoch();
        record.expires_at = now + self.config.ticket_ttl_secs as i64;
        // Clients get the worker's client-side URL; admission used `url`.
        record.worker_url = if record.local {
            None
        } else {
            self.live_workers
                .read()
                .await
                .get(&(tenant_cfg.name.clone(), record.worker.clone()))
                .map(|lr| lr.client_url.clone())
        };

        let stored = self.store.insert_placement(&NewPlacement {
            id: &record.ticket_id,
            tenant: &tenant_cfg.name,
            kind: &req.kind,
            key_hash,
            repo: &req.key.repo,
            tasks: &req.key.tasks,
            dir: &req.dir,
            workspace_hash: &record.workspace_hash,
            client_worker: &req.client_worker,
            chosen_worker: &record.worker,
            local: record.local,
            policy: self.config.policy,
            reason: &record.reason,
            warm: record.warm,
            expected_peak_mb: record.expected_peak_mb,
            expected_duration_secs: record.expected_duration_secs,
            candidates: &decision.candidates,
            created_at: record.created_at,
        });
        if let Err(e) = stored {
            self.active_tickets.write().await.remove(&record.ticket_id);
            if record.admitted {
                // The caller holds the placement lock; the release must not.
                self.spawn_release_worker_admission(
                    &record.tenant,
                    &record.worker,
                    &record.ticket_id,
                )
                .await;
            }
            return Err((StatusCode::INTERNAL_SERVER_ERROR, e.to_string()));
        }

        if record.local {
            self.metrics
                .placements_local
                .fetch_add(1, Ordering::Relaxed);
        } else {
            self.metrics
                .placements_remote
                .fetch_add(1, Ordering::Relaxed);
        }

        {
            let mut tickets = self.active_tickets.write().await;
            let mut tokens = self.job_tokens.write().await;
            tokens.insert(record.job_token.clone(), record.ticket_id.clone());
            tickets.insert(record.ticket_id.clone(), record.clone());
        }

        info!(
            ticket = %record.ticket_id,
            tenant = %tenant_cfg.name,
            kind = %req.kind,
            worker = %record.worker,
            local = record.local,
            policy = self.config.policy.as_str(),
            reason = %record.reason,
            "placement created"
        );

        Ok(PlacementResponse {
            worker: record.worker,
            ticket: record.ticket_id,
            local: record.local,
            reason: record.reason,
            worker_url: record.worker_url,
            job_token: Some(record.job_token),
            workspace_hash: record.workspace_hash,
            expected_peak_mb: record.expected_peak_mb,
            warm: record.warm,
            wait_secs: record.wait_secs,
        })
    }
}

pub fn build_router(state: Arc<CoordinatorState>) -> Router {
    let cache_routes = Router::new()
        .route(
            "/v1/cache/{key}",
            get(cache_get).head(cache_head).put(cache_put),
        )
        .layer(DefaultBodyLimit::disable());

    Router::new()
        .route("/health", get(health))
        .route("/metrics", get(prometheus_metrics))
        .route(
            "/v1/placements",
            post(create_placement).get(list_placements),
        )
        .route("/v1/placements/batch", post(create_batch_placement))
        .route("/v1/placements/{id}", get(get_placement_detail))
        .route("/v1/tickets/{id}", get(get_ticket).delete(finish_ticket))
        .route("/v1/tickets/{id}/renew", post(renew_ticket))
        .route("/v1/tickets/{id}/admit", post(admit_ticket))
        .route("/v1/workers/heartbeat", post(worker_heartbeat))
        .route("/v1/workers/verify-job-token", post(verify_job_token))
        .route("/v1/status", get(get_status))
        .route("/v1/admin/config", get(admin_get_config))
        .route("/v1/admin/pauses", post(admin_pause))
        .route("/v1/admin/pauses/{name}", delete(admin_resume))
        .route("/v1/admin/workers", post(admin_upsert_worker))
        .route(
            "/v1/admin/workers/{tenant}/{name}",
            delete(admin_delete_worker),
        )
        .route(
            "/v1/admin/tenants/{name}/keys",
            post(admin_add_tenant_key).delete(admin_revoke_tenant_key),
        )
        .merge(cache_routes)
        .with_state(state)
}

/// Start the coordinator HTTP(S) server and background ticket reaper.
pub async fn start_server(
    config: CoordinatorConfig,
) -> Result<(SocketAddr, tokio::task::JoinHandle<Result<()>>)> {
    let store = Store::open(&config.db_path)?;
    let state = CoordinatorState::new(config.clone(), store)?;
    start_server_with_state(state, &config.bind).await
}

pub async fn start_server_with_state(
    state: Arc<CoordinatorState>,
    bind: &str,
) -> Result<(SocketAddr, tokio::task::JoinHandle<Result<()>>)> {
    let listener = TcpListener::bind(bind)
        .await
        .with_context(|| format!("failed to bind coordinator on {bind}"))?;
    let addr = listener.local_addr()?;

    let reaper_state = Arc::clone(&state);
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(5));
        let mut ticks = 0u64;
        loop {
            interval.tick().await;
            reaper_state.reap_expired_tickets(now_epoch()).await;
            // Once a minute.
            if ticks.is_multiple_of(12) {
                reaper_state.refresh_failing_workers(now_epoch()).await;
            }
            ticks += 1;
        }
    });

    let tls_cert = state.config.tls_cert.clone();
    let tls_key = state.config.tls_key.clone();
    let app = build_router(state);
    info!(bind = %addr, tls = tls_cert.is_some(), "coordinator listening");

    let handle = tokio::spawn(async move {
        tls::serve_with_optional_tls(listener, app, tls_cert.as_deref(), tls_key.as_deref()).await
    });

    Ok((addr, handle))
}

/// Why a worker is paused, by its own name or its machine's.
fn pause_of(pauses: &HashMap<String, String>, w: &CoordinatorWorkerConfig) -> Option<String> {
    let machine = w.machine.as_ref().and_then(|m| pauses.get(m));
    pauses.get(&w.name).or(machine).cloned()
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

/// Unauthenticated liveness probe. Reports only aggregate worker counts across every
/// tenant, never worker or tenant names, so a monitor can alert when workers stop
/// heartbeating, or stop taking jobs or getting them done, without holding any key. The
/// coordinator's log names the failing ones.
async fn health(State(state): State<Arc<CoordinatorState>>) -> Json<serde_json::Value> {
    let (total, healthy) = state.worker_counts(now_epoch()).await;
    let pauses = state.pauses();
    let workers = state.workers_snapshot().await;
    let paused = workers.iter().filter(|w| pause_of(&pauses, w).is_some());
    Json(serde_json::json!({
        "status": "ok",
        "workers_total": total,
        "workers_healthy": healthy,
        "workers_failing": state.failing_count(),
        "workers_paused": paused.count(),
    }))
}

async fn prometheus_metrics(
    State(state): State<Arc<CoordinatorState>>,
    headers: HeaderMap,
) -> Response {
    if let Err(code) = state.authenticate_metrics(&headers).await {
        return code.into_response();
    }
    let now = now_epoch();
    let (total_workers, healthy_workers) = state.worker_counts(now).await;
    let active_tickets = state.active_tickets.read().await.len();
    let policy = state.config.policy.as_str();
    let local_count = state.metrics.placements_local.load(Ordering::Relaxed);
    let remote_count = state.metrics.placements_remote.load(Ordering::Relaxed);
    let remote_failures = state.metrics.remote_failures.load(Ordering::Relaxed);
    let failing_workers = state.failing_count();

    let (hits, misses, puts, served, stored) = match &state.cache {
        Some(c) => (
            c.metrics.hits.load(Ordering::Relaxed),
            c.metrics.misses.load(Ordering::Relaxed),
            c.metrics.puts.load(Ordering::Relaxed),
            c.metrics.bytes_served.load(Ordering::Relaxed),
            c.metrics.bytes_stored.load(Ordering::Relaxed),
        ),
        None => (0, 0, 0, 0, 0),
    };

    let body = format!(
        "# TYPE relevo_placements_total counter\n\
         relevo_placements_total{{policy=\"{policy}\",outcome=\"local\"}} {local_count}\n\
         relevo_placements_total{{policy=\"{policy}\",outcome=\"remote\"}} {remote_count}\n\
         # TYPE relevo_remote_failures_total counter\n\
         relevo_remote_failures_total {remote_failures}\n\
         # TYPE relevo_workers_failing gauge\n\
         relevo_workers_failing {failing_workers}\n\
         # TYPE relevo_active_tickets gauge\n\
         relevo_active_tickets {active_tickets}\n\
         # TYPE relevo_workers_healthy gauge\n\
         relevo_workers_healthy {healthy_workers}\n\
         # TYPE relevo_workers_total gauge\n\
         relevo_workers_total {total_workers}\n\
         # TYPE relevo_cache_hits_total counter\n\
         relevo_cache_hits_total {hits}\n\
         # TYPE relevo_cache_misses_total counter\n\
         relevo_cache_misses_total {misses}\n\
         # TYPE relevo_cache_puts_total counter\n\
         relevo_cache_puts_total {puts}\n\
         # TYPE relevo_cache_bytes_served_total counter\n\
         relevo_cache_bytes_served_total {served}\n\
         # TYPE relevo_cache_bytes_stored_total counter\n\
         relevo_cache_bytes_stored_total {stored}\n"
    );

    Response::builder()
        .status(StatusCode::OK)
        .header(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )
        .body(Body::from(body))
        .unwrap()
}

async fn cache_head(
    State(state): State<Arc<CoordinatorState>>,
    headers: HeaderMap,
    AxumPath(key): AxumPath<String>,
) -> Result<Response, StatusCode> {
    let Some(cache) = &state.cache else {
        return Err(StatusCode::NOT_FOUND);
    };
    let Some(tenant) = state.authenticate_cache_tenant(&headers).await else {
        return Err(StatusCode::UNAUTHORIZED);
    };
    if !CacheStore::validate_key(&key) {
        return Err(StatusCode::BAD_REQUEST);
    }
    match cache.head(&tenant, &key).await {
        Ok(Some(len)) => Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_LENGTH, len.to_string())
            .body(Body::empty())
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR),
        Ok(None) => Err(StatusCode::NOT_FOUND),
        Err(_) => Err(StatusCode::INTERNAL_SERVER_ERROR),
    }
}

async fn cache_get(
    State(state): State<Arc<CoordinatorState>>,
    headers: HeaderMap,
    AxumPath(key): AxumPath<String>,
) -> Result<Response, StatusCode> {
    let Some(cache) = &state.cache else {
        return Err(StatusCode::NOT_FOUND);
    };
    let Some(tenant) = state.authenticate_cache_tenant(&headers).await else {
        return Err(StatusCode::UNAUTHORIZED);
    };
    if !CacheStore::validate_key(&key) {
        return Err(StatusCode::BAD_REQUEST);
    }
    match cache.get(&tenant, &key).await {
        Ok(Some((len, file))) => {
            let stream = ReaderStream::new(file);
            Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "application/octet-stream")
                .header(header::CONTENT_LENGTH, len.to_string())
                .body(Body::from_stream(stream))
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
        }
        Ok(None) => Err(StatusCode::NOT_FOUND),
        Err(_) => Err(StatusCode::INTERNAL_SERVER_ERROR),
    }
}

async fn cache_put(
    State(state): State<Arc<CoordinatorState>>,
    headers: HeaderMap,
    AxumPath(key): AxumPath<String>,
    body: Body,
) -> Result<StatusCode, StatusCode> {
    let Some(cache) = &state.cache else {
        return Err(StatusCode::NOT_FOUND);
    };
    let Some(tenant) = state.authenticate_cache_tenant(&headers).await else {
        return Err(StatusCode::UNAUTHORIZED);
    };
    if !CacheStore::validate_key(&key) {
        return Err(StatusCode::BAD_REQUEST);
    }
    let stream = body.into_data_stream();
    cache
        .put_stream(&tenant, &key, stream)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(StatusCode::CREATED)
}

async fn worker_heartbeat(
    State(state): State<Arc<CoordinatorState>>,
    headers: HeaderMap,
    Json(hb): Json<WorkerHeartbeat>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let Some(wcfg) = state.authenticate_worker(&headers).await else {
        return Err(StatusCode::UNAUTHORIZED);
    };
    if wcfg.name != hb.name || wcfg.tenant != hb.tenant {
        return Err(StatusCode::FORBIDDEN);
    }

    let now = now_epoch();
    let effective_max_jobs = if hb.max_jobs > 0 && wcfg.max_jobs > 0 {
        wcfg.max_jobs.min(hb.max_jobs)
    } else {
        wcfg.max_jobs.max(hb.max_jobs)
    };

    let reported_url = hb.url.trim_end_matches('/').to_string();
    let mut live = state.live_workers.write().await;
    let key = (wcfg.tenant.clone(), wcfg.name.clone());
    let url = match wcfg.pinned_url() {
        Some(pinned) => {
            // Log once per change of the reported URL, not on every heartbeat.
            let changed = live
                .get(&key)
                .is_none_or(|p| p.reported_url != reported_url);
            if changed && pinned != reported_url {
                warn!(
                    tenant = %wcfg.tenant,
                    worker = %wcfg.name,
                    pinned = %pinned,
                    reported = %reported_url,
                    "ignoring heartbeat URL; worker URL is pinned in the coordinator config"
                );
            }
            pinned
        }
        None => reported_url.clone(),
    };
    let client_url = wcfg.pinned_client_url().unwrap_or_else(|| url.clone());

    let record = LiveWorkerRecord {
        url,
        client_url,
        reported_url,
        free_mb: hb.free_mb,
        total_mb: hb.total_mb,
        cores: hb.cores.max(1),
        load_1m: hb.load_1m,
        max_jobs: effective_max_jobs,
        has_admission_hook: hb.has_admission_hook,
        admit_token: hb.admit_token,
        running_jobs: hb.running_jobs,
        warm_workspaces: hb.warm_workspaces.into_iter().collect(),
        live_daemons: hb.live_daemons,
        last_seen: now,
    };
    live.insert(key, record);
    drop(live);

    // The worker releases admission leases, and withdraws requests still waiting, of
    // tickets missing from this list.
    let tickets: Vec<String> = state
        .active_tickets
        .read()
        .await
        .values()
        .filter(|t| t.tenant == wcfg.tenant && t.worker == wcfg.name)
        .map(|t| t.ticket_id.clone())
        .collect();
    Ok(Json(serde_json::json!({ "ok": true, "tickets": tickets })))
}

async fn verify_job_token(
    State(state): State<Arc<CoordinatorState>>,
    headers: HeaderMap,
    Json(req): Json<VerifyJobTokenRequest>,
) -> Result<Json<VerifyJobTokenResponse>, StatusCode> {
    let Some(wcfg) = state.authenticate_worker(&headers).await else {
        return Err(StatusCode::UNAUTHORIZED);
    };

    let now = now_epoch();
    let tickets = state.active_tickets.read().await;
    let tokens = state.job_tokens.read().await;

    let Some(ticket_id) = tokens.get(&req.job_token) else {
        return Ok(Json(VerifyJobTokenResponse {
            valid: false,
            ticket_id: String::new(),
            tenant: String::new(),
            workspace_hash: String::new(),
            expected_peak_mb: 0,
            expires_at: 0,
        }));
    };
    let Some(ticket) = tickets.get(ticket_id) else {
        return Ok(Json(VerifyJobTokenResponse {
            valid: false,
            ticket_id: String::new(),
            tenant: String::new(),
            workspace_hash: String::new(),
            expected_peak_mb: 0,
            expires_at: 0,
        }));
    };

    let valid =
        ticket.tenant == wcfg.tenant && ticket.worker == wcfg.name && now < ticket.expires_at;

    Ok(Json(VerifyJobTokenResponse {
        valid,
        ticket_id: if valid {
            ticket.ticket_id.clone()
        } else {
            String::new()
        },
        tenant: if valid {
            ticket.tenant.clone()
        } else {
            String::new()
        },
        workspace_hash: if valid {
            ticket.workspace_hash.clone()
        } else {
            String::new()
        },
        expected_peak_mb: if valid { ticket.expected_peak_mb } else { 0 },
        expires_at: if valid { ticket.expires_at } else { 0 },
    }))
}

async fn create_placement(
    State(state): State<Arc<CoordinatorState>>,
    headers: HeaderMap,
    Json(mut req): Json<PlacementRequest>,
) -> Result<Json<PlacementResponse>, (StatusCode, String)> {
    let Some((tenant_cfg, key_match)) = state.authenticate_client(&headers).await else {
        return Err((StatusCode::UNAUTHORIZED, "invalid tenant token".to_string()));
    };
    req.client_worker = enforce_client_worker(&key_match, &req.client_worker)?;

    let dir_path = Path::new(&req.dir);
    validate_clean_abs_dir(dir_path).map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    #[cfg(unix)]
    if let Some(uid) = tenant_cfg.client_uid {
        verify_dir_ownership(dir_path, uid).map_err(|e| (StatusCode::FORBIDDEN, e.to_string()))?;
    }

    let resp = state.place_one(&tenant_cfg, &req).await?;
    Ok(Json(resp))
}

/// Whether a client key may see a ticket or placement made for `client_worker`: an
/// unbound key sees all of its tenant's, a bound key only those of its own client worker.
fn key_sees(key: &ClientKeyMatch, client_worker: &str) -> bool {
    key.client_worker
        .as_deref()
        .is_none_or(|bound| bound == client_worker)
}

/// Resolve the `client_worker` a placement may use. A key bound to a client worker
/// may omit the name (the bound one is used) but may not declare another one.
fn enforce_client_worker(
    key_match: &ClientKeyMatch,
    declared: &str,
) -> Result<String, (StatusCode, String)> {
    let declared = declared.trim();
    match &key_match.client_worker {
        None => Ok(declared.to_string()),
        Some(bound) if declared.is_empty() || declared == bound => Ok(bound.clone()),
        Some(bound) => Err((
            StatusCode::FORBIDDEN,
            format!(
                "this client key is bound to client_worker {bound:?}; it cannot place jobs as {declared:?}"
            ),
        )),
    }
}

fn derive_machine_key(wcfg: &CoordinatorWorkerConfig, url: Option<&str>) -> Option<String> {
    if let Some(m) = &wcfg.machine {
        let trimmed = m.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
    }
    let raw = url?;
    let after_scheme = raw
        .strip_prefix("https://")
        .or_else(|| raw.strip_prefix("http://"))
        .unwrap_or(raw);
    let authority = after_scheme.split('/').next()?;
    let host = if authority.starts_with('[') {
        authority.split(']').next().map(|h| format!("{h}]"))?
    } else {
        authority.split(':').next()?.to_string()
    };
    if host.is_empty() || host == "127.0.0.1" || host == "localhost" || host == "[::1]" {
        None
    } else {
        Some(host)
    }
}

async fn create_batch_placement(
    State(state): State<Arc<CoordinatorState>>,
    headers: HeaderMap,
    Json(mut req): Json<BatchPlacementRequest>,
) -> Result<Json<BatchPlacementResponse>, (StatusCode, String)> {
    let Some((tenant_cfg, key_match)) = state.authenticate_client(&headers).await else {
        return Err((StatusCode::UNAUTHORIZED, "invalid tenant token".to_string()));
    };
    req.client_worker = enforce_client_worker(&key_match, &req.client_worker)?;
    if req.shards.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            "shards must not be empty".to_string(),
        ));
    }

    let dir_path = Path::new(&req.dir);
    validate_clean_abs_dir(dir_path).map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    #[cfg(unix)]
    if let Some(uid) = tenant_cfg.client_uid {
        verify_dir_ownership(dir_path, uid).map_err(|e| (StatusCode::FORBIDDEN, e.to_string()))?;
    }

    // Order shards by historical EWMA duration descending (Longest Processing Time first).
    let mut order: Vec<(usize, f64)> = req
        .shards
        .iter()
        .enumerate()
        .map(|(idx, s)| {
            let key_hash = s.key.hash_hex(&req.kind);
            let dur = state
                .store
                .estimate_key_duration(&tenant_cfg.name, &req.kind, &key_hash)
                .ok()
                .flatten()
                .unwrap_or(0.0);
            (idx, dur)
        })
        .collect();
    order.sort_by(|a, b| {
        b.1.partial_cmp(&a.1)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| a.0.cmp(&b.0))
    });

    let mut placements_by_idx: Vec<Option<BatchShardPlacement>> = vec![None; req.shards.len()];
    for (idx, _est) in order {
        let shard = &req.shards[idx];
        let single_req = PlacementRequest {
            kind: req.kind.clone(),
            key: shard.key.clone(),
            dir: req.dir.clone(),
            client_worker: req.client_worker.clone(),
            args: shard.args.clone(),
            dir_size_bytes: req.dir_size_bytes,
            where_override: req.where_override.clone(),
            local_reason: req.local_reason.clone(),
        };
        let placement = state.place_one(&tenant_cfg, &single_req).await?;
        placements_by_idx[idx] = Some(BatchShardPlacement {
            shard_id: shard.shard_id.clone(),
            placement,
        });
    }

    let shards = placements_by_idx.into_iter().flatten().collect();
    Ok(Json(BatchPlacementResponse { shards }))
}

async fn get_ticket(
    State(state): State<Arc<CoordinatorState>>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
) -> Result<Json<PlacementResponse>, StatusCode> {
    let Some((tenant_cfg, key)) = state.authenticate_client(&headers).await else {
        return Err(StatusCode::UNAUTHORIZED);
    };
    let now = now_epoch();
    state.reap_expired_tickets(now).await;

    let tickets = state.active_tickets.read().await;
    let Some(t) = tickets.get(&id) else {
        return Err(StatusCode::NOT_FOUND);
    };
    if t.tenant != tenant_cfg.name || !key_sees(&key, &t.client_worker) {
        return Err(StatusCode::NOT_FOUND);
    }

    Ok(Json(PlacementResponse {
        worker: t.worker.clone(),
        ticket: t.ticket_id.clone(),
        local: t.local,
        reason: t.reason.clone(),
        worker_url: t.worker_url.clone(),
        job_token: Some(t.job_token.clone()),
        workspace_hash: t.workspace_hash.clone(),
        expected_peak_mb: t.expected_peak_mb,
        warm: t.warm,
        wait_secs: t.wait_secs,
    }))
}

async fn renew_ticket(
    State(state): State<Arc<CoordinatorState>>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
) -> Result<Json<TicketRenewResponse>, StatusCode> {
    let Some((tenant_cfg, key)) = state.authenticate_client(&headers).await else {
        return Err(StatusCode::UNAUTHORIZED);
    };

    let now = now_epoch();
    state.reap_expired_tickets(now).await;

    let mut tickets = self_or_state(&state).active_tickets.write().await;
    let Some(t) = tickets.get_mut(&id) else {
        return Err(StatusCode::NOT_FOUND);
    };
    if t.tenant != tenant_cfg.name || !key_sees(&key, &t.client_worker) {
        return Err(StatusCode::NOT_FOUND);
    }
    t.expires_at = now + state.config.ticket_ttl_secs as i64;
    Ok(Json(TicketRenewResponse {
        ticket: id,
        expires_at: t.expires_at,
    }))
}

/// Take a job's memory turn on the worker it was placed on. For a local placement that
/// is the client's own worker: its admission hook gets the job's expected peak and may
/// wait up to `wait_secs` (cut to `admission_max_wait_secs`) for room, and the lease is
/// held until the ticket ends. The first request starts that wait in the background and
/// every request (the client asks again while the answer is `waiting`) answers within
/// `answer_within_secs` and renews the ticket, so no HTTP request stays open for the
/// whole wait. The placement lock is not involved. The outcome is recorded on the
/// placement; the client runs the job whatever it is.
async fn admit_ticket(
    State(state): State<Arc<CoordinatorState>>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
    body: Option<Json<TicketAdmitRequest>>,
) -> Result<Json<TicketAdmitResponse>, StatusCode> {
    let Some((tenant_cfg, key)) = state.authenticate_client(&headers).await else {
        return Err(StatusCode::UNAUTHORIZED);
    };
    let req = body.map(|Json(b)| b).unwrap_or_default();
    let max_wait = state.config.admission_max_wait_secs;
    let wait_secs = req.wait_secs.unwrap_or(max_wait).min(max_wait);
    let answer_within = Duration::from_secs(req.answer_within_secs.unwrap_or(20).clamp(1, 60));

    let now = now_epoch();
    state.reap_expired_tickets(now).await;
    let worker = {
        let tickets = state.active_tickets.read().await;
        match tickets.get(&id) {
            Some(t) if t.tenant == tenant_cfg.name && key_sees(&key, &t.client_worker) => {
                t.worker.clone()
            }
            _ => return Err(StatusCode::NOT_FOUND),
        }
    };
    let target = {
        let live = state.live_workers.read().await;
        live.get(&(tenant_cfg.name.clone(), worker.clone()))
            .map(|w| (w.url.clone(), w.admit_token.clone(), w.has_admission_hook))
    };

    enum Next {
        /// An answer known at once; `true` when it is a local job's, to record.
        Answer(AdmissionAnswer, bool),
        Wait(Arc<LocalAdmission>),
    }
    let next = {
        let mut tickets = state.active_tickets.write().await;
        let Some(t) = tickets
            .get_mut(&id)
            .filter(|t| t.tenant == tenant_cfg.name && key_sees(&key, &t.client_worker))
        else {
            return Err(StatusCode::NOT_FOUND);
        };
        t.expires_at = now + state.config.ticket_ttl_secs as i64;
        if let Some(pending) = &t.local_admission {
            Next::Wait(Arc::clone(pending))
        } else if !t.local {
            // A remote placement took its turn when it was placed.
            let outcome = if t.admitted {
                AdmissionOutcome::Admitted
            } else {
                AdmissionOutcome::NoHook
            };
            Next::Answer(AdmissionAnswer::new(outcome, None, 0.0), false)
        } else {
            match target {
                None => Next::Answer(
                    AdmissionAnswer::new(
                        AdmissionOutcome::Unavailable,
                        Some(format!("no live worker named {worker:?}")),
                        0.0,
                    ),
                    true,
                ),
                Some((_, _, false)) => Next::Answer(
                    AdmissionAnswer::new(AdmissionOutcome::NoHook, None, 0.0),
                    true,
                ),
                Some((_, None, true)) => Next::Answer(
                    AdmissionAnswer::new(
                        AdmissionOutcome::Unavailable,
                        Some("the worker sent no admission token".to_string()),
                        0.0,
                    ),
                    true,
                ),
                Some((url, Some(admit_token), true)) => {
                    // From here ending the ticket tells the worker (`needs_release`).
                    let pending = LocalAdmission::start(
                        Arc::clone(&state),
                        AdmissionCall {
                            ticket_id: id.clone(),
                            tenant: tenant_cfg.name.clone(),
                            worker: worker.clone(),
                            url,
                            admit_token,
                            memory_mb: t.expected_peak_mb,
                            label: t.label.clone(),
                            wait_secs,
                        },
                    );
                    t.local_admission = Some(Arc::clone(&pending));
                    Next::Wait(pending)
                }
            }
        }
    };

    let answer = match next {
        Next::Answer(answer, record) => {
            if record {
                state.record_admission(&id, &tenant_cfg.name, answer.outcome, 0.0);
            }
            answer
        }
        Next::Wait(pending) => pending.answer_within(answer_within).await,
    };
    Ok(Json(TicketAdmitResponse {
        worker,
        outcome: answer.outcome,
        reason: answer.reason,
        waited_secs: answer.waited_secs,
    }))
}

/// How an admission request ended, or `Waiting` while it goes on.
#[derive(Debug, Clone)]
struct AdmissionAnswer {
    outcome: AdmissionOutcome,
    reason: Option<String>,
    waited_secs: f64,
}

impl AdmissionAnswer {
    fn new(outcome: AdmissionOutcome, reason: Option<String>, waited_secs: f64) -> Self {
        Self {
            outcome,
            reason,
            waited_secs,
        }
    }
}

/// One local job's wait for its turn on its own worker's admission hook.
struct AdmissionCall {
    ticket_id: String,
    tenant: String,
    worker: String,
    url: String,
    admit_token: String,
    memory_mb: u64,
    label: String,
    wait_secs: u64,
}

/// A local job's admission in progress, shared by the requests that ask about it.
#[derive(Debug)]
struct LocalAdmission {
    started: Instant,
    result: tokio::sync::watch::Receiver<Option<AdmissionAnswer>>,
}

impl LocalAdmission {
    /// Ask the worker in the background; the answer lands in `result`.
    fn start(state: Arc<CoordinatorState>, call: AdmissionCall) -> Arc<Self> {
        let (tx, rx) = tokio::sync::watch::channel(None);
        let started = Instant::now();
        tokio::spawn(async move {
            let answer = call_worker_admission(&state, &call).await;
            if let Some(t) = state.active_tickets.write().await.get_mut(&call.ticket_id) {
                t.admitted = answer.outcome == AdmissionOutcome::Admitted;
            }
            info!(
                ticket = %call.ticket_id,
                tenant = %call.tenant,
                worker = %call.worker,
                memory_mb = call.memory_mb,
                outcome = answer.outcome.as_str(),
                waited_secs = answer.waited_secs.round() as u64,
                "local admission"
            );
            state.record_admission(
                &call.ticket_id,
                &call.tenant,
                answer.outcome,
                answer.waited_secs,
            );
            let _ = tx.send(Some(answer));
        });
        Arc::new(Self {
            started,
            result: rx,
        })
    }

    /// The outcome, or `Waiting` if it does not come within `within`.
    async fn answer_within(&self, within: Duration) -> AdmissionAnswer {
        let mut rx = self.result.clone();
        match tokio::time::timeout(within, rx.wait_for(|a| a.is_some())).await {
            Ok(Ok(answer)) => answer.clone().expect("checked by wait_for"),
            _ => AdmissionAnswer::new(
                AdmissionOutcome::Waiting,
                None,
                self.started.elapsed().as_secs_f64(),
            ),
        }
    }
}

async fn call_worker_admission(state: &CoordinatorState, call: &AdmissionCall) -> AdmissionAnswer {
    let started = Instant::now();
    let resp = state
        .http
        .post(format!("{}/v1/admit", call.url.trim_end_matches('/')))
        .bearer_auth(&call.admit_token)
        .timeout(Duration::from_secs(
            call.wait_secs + state.config.admission_timeout_secs + 15,
        ))
        .json(&AdmitRequest {
            ticket_id: call.ticket_id.clone(),
            memory_mb: call.memory_mb,
            label: call.label.clone(),
            kind: None,
            wait_secs: Some(call.wait_secs),
            hold: true,
        })
        .send()
        .await;
    let (outcome, reason) = match resp {
        Ok(r) if r.status().is_success() => match r.json::<AdmitResponse>().await {
            Ok(a) => {
                let outcome = a.outcome.unwrap_or(if a.admitted {
                    AdmissionOutcome::Admitted
                } else {
                    AdmissionOutcome::Rejected
                });
                // A worker that does not say it holds the lease ran a short check: its
                // lease lapses on its own, so the job has no held turn.
                if outcome == AdmissionOutcome::Admitted && !a.held {
                    (
                        AdmissionOutcome::NotHeld,
                        Some("the worker does not hold leases for local jobs".to_string()),
                    )
                } else {
                    (outcome, a.reason)
                }
            }
            Err(e) => (
                AdmissionOutcome::Unavailable,
                Some(format!("unreadable admission answer: {e}")),
            ),
        },
        Ok(r) => (
            AdmissionOutcome::Unavailable,
            Some(format!("worker answered {}", r.status())),
        ),
        Err(e) if e.is_timeout() => (AdmissionOutcome::TimedOut, None),
        Err(e) => (
            AdmissionOutcome::Unavailable,
            Some(format!("worker unreachable: {e}")),
        ),
    };
    AdmissionAnswer::new(outcome, reason, started.elapsed().as_secs_f64())
}

fn self_or_state(state: &Arc<CoordinatorState>) -> &CoordinatorState {
    state.as_ref()
}

#[derive(Debug, Deserialize)]
struct FinishTicketQuery {
    /// Without a body: why the worker could not start the job.
    failed: Option<String>,
}

/// A client's failure text, on one line and bounded.
fn clean_failure(text: &str) -> String {
    let line: String = text
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .take(MAX_FAILURE_CHARS)
        .collect();
    line.trim().to_string()
}

/// `DELETE /v1/tickets/{id}`: with a body, the job ended with those measurements; without
/// one it never ran, because the worker could not start it (`?failed=<why>`) or because it
/// was cancelled.
async fn finish_ticket(
    State(state): State<Arc<CoordinatorState>>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
    Query(query): Query<FinishTicketQuery>,
    body: Option<Json<TicketFinishRequest>>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let Some((tenant_cfg, key)) = state.authenticate_client(&headers).await else {
        return Err(StatusCode::UNAUTHORIZED);
    };

    let removed = {
        let mut tickets = state.active_tickets.write().await;
        let mut tokens = state.job_tokens.write().await;
        match tickets.get(&id) {
            Some(t) if t.tenant == tenant_cfg.name => {
                if !key_sees(&key, &t.client_worker) {
                    return Err(StatusCode::NOT_FOUND);
                }
                let rec = tickets.remove(&id).unwrap();
                tokens.remove(&rec.job_token);
                Some(rec)
            }
            _ => None,
        }
    };
    // A ticket no longer active is finished through its stored placement, which a bound
    // key may only touch for its own client worker.
    if removed.is_none() && key.client_worker.is_some() {
        let stored = state
            .store
            .get_placement(&tenant_cfg.name, &id)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        if !stored.is_some_and(|p| p.id == id && key_sees(&key, &p.client_worker)) {
            return Err(StatusCode::NOT_FOUND);
        }
    }

    let now = now_epoch();
    if let Some(rec) = &removed
        && rec.needs_release()
    {
        state
            .release_worker_admission(&rec.tenant, &rec.worker, &rec.ticket_id)
            .await;
    }

    match body {
        Some(Json(req)) => {
            let found = state
                .store
                .finish_placement(
                    &id,
                    &tenant_cfg.name,
                    req.exit,
                    req.seconds,
                    req.peak_mb,
                    req.upload_seconds,
                    state.config.ewma_alpha,
                    now,
                )
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
            if !found && removed.is_none() {
                return Err(StatusCode::NOT_FOUND);
            }
            if (req.oom_killed || req.cap_killed) && (found || removed.is_some()) {
                let limit = if req.cap_killed {
                    OomLimit::Cap
                } else if req.outgrew_unit {
                    OomLimit::Unit
                } else {
                    OomLimit::Other
                };
                state
                    .store
                    .record_oom_kill(&id, &tenant_cfg.name, req.peak_mb, limit, now)
                    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
            }
            info!(
                ticket = %id,
                tenant = %tenant_cfg.name,
                exit = req.exit,
                seconds = req.seconds,
                peak_mb = req.peak_mb,
                oom_killed = req.oom_killed,
                cap_killed = req.cap_killed,
                outgrew_unit = req.outgrew_unit,
                "ticket finished"
            );
        }
        None => {
            let Some(rec) = &removed else {
                return Err(StatusCode::NOT_FOUND);
            };
            match query.failed.as_deref().map(clean_failure) {
                Some(failure) if !rec.local => {
                    let _ = state
                        .store
                        .fail_placement(&id, &tenant_cfg.name, &failure, now);
                    state
                        .metrics
                        .remote_failures
                        .fetch_add(1, Ordering::Relaxed);
                    warn!(
                        ticket = %id,
                        tenant = %tenant_cfg.name,
                        worker = %rec.worker,
                        failure = %failure,
                        "worker could not start the job"
                    );
                    // The next job must not wait a minute to learn of it.
                    state.refresh_failing_workers(now).await;
                }
                _ => {
                    let _ = state.store.mark_placement_status(&id, "cancelled", now);
                }
            }
        }
    }

    Ok(Json(serde_json::json!({ "ok": true })))
}

async fn get_status(
    State(state): State<Arc<CoordinatorState>>,
    headers: HeaderMap,
) -> Result<Json<StatusResponse>, StatusCode> {
    let Some((tenant_cfg, key)) = state.authenticate_client(&headers).await else {
        return Err(StatusCode::UNAUTHORIZED);
    };

    let now = now_epoch();
    state.reap_expired_tickets(now).await;

    let timeout = state.config.worker_timeout_secs as i64;
    // A bound key sees only its own client worker's running jobs.
    let visible_tickets: Option<HashSet<String>> = match &key.client_worker {
        None => None,
        Some(_) => Some(
            state
                .active_tickets
                .read()
                .await
                .values()
                .filter(|t| t.tenant == tenant_cfg.name && key_sees(&key, &t.client_worker))
                .map(|t| t.ticket_id.clone())
                .collect(),
        ),
    };
    let job_visible = |job: &RunningJobInfo| {
        visible_tickets
            .as_ref()
            .is_none_or(|v| v.contains(&job.ticket_id))
    };
    let workers = {
        let workers_cfg = state.workers_snapshot().await;
        let live = state.live_workers.read().await;
        let mut out = Vec::new();
        for wcfg in workers_cfg.iter().filter(|w| w.tenant == tenant_cfg.name) {
            if let Some(lr) = live.get(&(tenant_cfg.name.clone(), wcfg.name.clone())) {
                let age = (now - lr.last_seen).max(0);
                out.push(StatusWorkerInfo {
                    name: wcfg.name.clone(),
                    healthy: age <= timeout,
                    free_mb: lr.free_mb,
                    total_mb: lr.total_mb,
                    cores: lr.cores,
                    load_1m: lr.load_1m,
                    max_jobs: lr.max_jobs,
                    priority: wcfg.priority,
                    last_resort: wcfg.last_resort,
                    kinds: wcfg.kinds.clone(),
                    max_job_mb: wcfg.max_job_mb,
                    running_jobs: lr
                        .running_jobs
                        .iter()
                        .filter(|j| job_visible(j))
                        .cloned()
                        .collect(),
                    warm_workspaces: lr.warm_workspaces.len(),
                    live_daemons: lr.live_daemons.clone(),
                    last_seen_secs_ago: age,
                });
            } else {
                out.push(StatusWorkerInfo {
                    name: wcfg.name.clone(),
                    healthy: false,
                    free_mb: 0,
                    total_mb: 0,
                    cores: 0,
                    load_1m: 0.0,
                    max_jobs: wcfg.max_jobs,
                    priority: wcfg.priority,
                    last_resort: wcfg.last_resort,
                    kinds: wcfg.kinds.clone(),
                    max_job_mb: wcfg.max_job_mb,
                    running_jobs: Vec::new(),
                    warm_workspaces: 0,
                    live_daemons: Vec::new(),
                    last_seen_secs_ago: -1,
                });
            }
        }
        out
    };

    let active_tickets = {
        let tickets = state.active_tickets.read().await;
        tickets
            .values()
            .filter(|t| t.tenant == tenant_cfg.name && key_sees(&key, &t.client_worker))
            .count()
    };

    let recent_placements = state
        .store
        .list_placements(&tenant_cfg.name, key.client_worker.as_deref(), 0, 20)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(Json(StatusResponse {
        tenant: tenant_cfg.name.clone(),
        policy: state.config.policy,
        workers,
        active_tickets,
        recent_placements,
    }))
}

#[derive(Debug, Deserialize)]
struct PlacementsQuery {
    days: Option<u64>,
}

async fn list_placements(
    State(state): State<Arc<CoordinatorState>>,
    headers: HeaderMap,
    Query(q): Query<PlacementsQuery>,
) -> Result<Json<PlacementsHistoryResponse>, StatusCode> {
    let Some((tenant_cfg, key)) = state.authenticate_client(&headers).await else {
        return Err(StatusCode::UNAUTHORIZED);
    };

    let days = q.days.unwrap_or(7);
    let now = now_epoch();
    let since = now.saturating_sub((days as i64).saturating_mul(86_400));

    let placements = state
        .store
        .list_placements(&tenant_cfg.name, key.client_worker.as_deref(), since, 500)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(Json(PlacementsHistoryResponse {
        tenant: tenant_cfg.name.clone(),
        days,
        placements,
    }))
}

async fn get_placement_detail(
    State(state): State<Arc<CoordinatorState>>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
) -> Result<Json<PlacementRecord>, StatusCode> {
    let Some((tenant_cfg, key)) = state.authenticate_client(&headers).await else {
        return Err(StatusCode::UNAUTHORIZED);
    };
    let rec = state
        .store
        .get_placement(&tenant_cfg.name, &id)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .filter(|p| key_sees(&key, &p.client_worker))
        .ok_or(StatusCode::NOT_FOUND)?;
    Ok(Json(rec))
}

async fn admin_get_config(
    State(state): State<Arc<CoordinatorState>>,
    headers: HeaderMap,
) -> Result<Json<AdminConfigResponse>, StatusCode> {
    state.authenticate_admin(&headers).await?;
    let pauses = state.pauses();
    let tenants = state
        .tenants
        .read()
        .await
        .iter()
        .map(|t| AdminTenantSummary {
            name: t.name.clone(),
            client_key_count: t.key_count(),
            client_uid: t.client_uid,
            bound_client_workers: t
                .clients
                .iter()
                .filter_map(|c| c.client_worker.clone())
                .collect(),
        })
        .collect();
    let workers = state
        .workers
        .read()
        .await
        .iter()
        .map(|w| AdminWorkerSummary {
            name: w.name.clone(),
            tenant: w.tenant.clone(),
            speed: w.speed,
            max_jobs: w.max_jobs,
            priority: w.priority,
            last_resort: w.last_resort,
            kinds: w.kinds.clone(),
            max_job_mb: w.max_job_mb,
            machine: w.machine.clone(),
            url: w.pinned_url(),
            client_url: w.pinned_client_url(),
            paused: pause_of(&pauses, w),
        })
        .collect();
    Ok(Json(AdminConfigResponse {
        policy: state.config.policy,
        admin_key_count: state.config.admin_token_hashes.len(),
        tenants,
        workers,
    }))
}

/// Pause a worker, or every worker of a machine: they take no more jobs from other
/// machines until resumed, also after a restart of the coordinator. Jobs they already run
/// go on.
async fn admin_pause(
    State(state): State<Arc<CoordinatorState>>,
    headers: HeaderMap,
    Json(req): Json<AdminPauseRequest>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    state.authenticate_admin(&headers).await?;
    let paused: Vec<String> = state
        .workers_snapshot()
        .await
        .into_iter()
        .filter(|w| w.name == req.name || w.machine.as_deref() == Some(req.name.as_str()))
        .map(|w| w.name)
        .collect();
    if paused.is_empty() {
        return Err(StatusCode::NOT_FOUND);
    }
    let reason = req
        .reason
        .as_deref()
        .map(clean_failure)
        .filter(|r| !r.is_empty())
        .unwrap_or_else(|| "by an administrator".to_string());
    state
        .store
        .pause(&req.name, &reason, now_epoch())
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    warn!(name = %req.name, reason = %reason, "paused");
    Ok(Json(
        serde_json::json!({ "ok": true, "workers": paused, "reason": reason }),
    ))
}

async fn admin_resume(
    State(state): State<Arc<CoordinatorState>>,
    headers: HeaderMap,
    AxumPath(name): AxumPath<String>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    state.authenticate_admin(&headers).await?;
    match state.store.resume(&name) {
        Ok(true) => {
            info!(name = %name, "resumed");
            Ok(Json(serde_json::json!({ "ok": true })))
        }
        Ok(false) => Err(StatusCode::NOT_FOUND),
        Err(_) => Err(StatusCode::INTERNAL_SERVER_ERROR),
    }
}

async fn admin_upsert_worker(
    State(state): State<Arc<CoordinatorState>>,
    headers: HeaderMap,
    Json(worker_cfg): Json<CoordinatorWorkerConfig>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    state.authenticate_admin(&headers).await?;
    if worker_cfg.name.is_empty()
        || worker_cfg.tenant.is_empty()
        || !worker_cfg.token_hash.starts_with("blake3:")
        || worker_cfg.validate().is_err()
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    {
        // Apply a new pinned URL (or its removal) right away instead of at the next heartbeat.
        let mut live = state.live_workers.write().await;
        if let Some(rec) = live.get_mut(&(worker_cfg.tenant.clone(), worker_cfg.name.clone())) {
            rec.url = worker_cfg
                .pinned_url()
                .unwrap_or_else(|| rec.reported_url.clone());
            rec.client_url = worker_cfg
                .pinned_client_url()
                .unwrap_or_else(|| rec.url.clone());
        }
    }
    let mut workers = state.workers.write().await;
    if let Some(existing) = workers
        .iter_mut()
        .find(|w| w.tenant == worker_cfg.tenant && w.name == worker_cfg.name)
    {
        *existing = worker_cfg;
    } else {
        workers.push(worker_cfg);
    }
    Ok(Json(serde_json::json!({ "ok": true })))
}

async fn admin_delete_worker(
    State(state): State<Arc<CoordinatorState>>,
    headers: HeaderMap,
    AxumPath((tenant, name)): AxumPath<(String, String)>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    state.authenticate_admin(&headers).await?;
    {
        let mut workers = state.workers.write().await;
        let before = workers.len();
        workers.retain(|w| !(w.tenant == tenant && w.name == name));
        if workers.len() == before {
            return Err(StatusCode::NOT_FOUND);
        }
    }
    state.live_workers.write().await.remove(&(tenant, name));
    Ok(Json(serde_json::json!({ "ok": true })))
}

async fn admin_add_tenant_key(
    State(state): State<Arc<CoordinatorState>>,
    headers: HeaderMap,
    AxumPath(name): AxumPath<String>,
    Json(req): Json<AdminTenantKeyRequest>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    state.authenticate_admin(&headers).await?;
    if !req.token_hash.starts_with("blake3:") {
        return Err(StatusCode::BAD_REQUEST);
    }
    let mut tenants = state.tenants.write().await;
    let Some(tenant) = tenants.iter_mut().find(|t| t.name == name) else {
        return Err(StatusCode::NOT_FOUND);
    };
    let bound = req
        .client_worker
        .as_deref()
        .map(str::trim)
        .filter(|w| !w.is_empty())
        .map(str::to_string);
    match bound {
        // A binding replaces any earlier entry of the same key, bound or not.
        Some(worker) => {
            if tenant.token_hash == req.token_hash {
                tenant.token_hash.clear();
            }
            tenant.client_token_hashes.retain(|h| h != &req.token_hash);
            tenant.clients.retain(|c| c.token_hash != req.token_hash);
            tenant.clients.push(TenantClientKey {
                token_hash: req.token_hash,
                client_worker: Some(worker),
            });
        }
        // Without a binding, an existing key is left as it is (never silently unbound).
        None => {
            if !tenant.has_key_hash(&req.token_hash) {
                tenant.client_token_hashes.push(req.token_hash);
            }
        }
    }
    Ok(Json(serde_json::json!({
        "ok": true,
        "client_key_count": tenant.key_count()
    })))
}

async fn admin_revoke_tenant_key(
    State(state): State<Arc<CoordinatorState>>,
    headers: HeaderMap,
    AxumPath(name): AxumPath<String>,
    Json(req): Json<AdminTenantKeyRequest>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    state.authenticate_admin(&headers).await?;
    let mut tenants = state.tenants.write().await;
    let Some(tenant) = tenants.iter_mut().find(|t| t.name == name) else {
        return Err(StatusCode::NOT_FOUND);
    };
    let mut removed = false;
    if tenant.token_hash == req.token_hash {
        tenant.token_hash.clear();
        removed = true;
    }
    let before = tenant.client_token_hashes.len() + tenant.clients.len();
    tenant.client_token_hashes.retain(|h| h != &req.token_hash);
    tenant.clients.retain(|c| c.token_hash != req.token_hash);
    if tenant.client_token_hashes.len() + tenant.clients.len() < before {
        removed = true;
    }
    if !removed {
        return Err(StatusCode::NOT_FOUND);
    }
    Ok(Json(serde_json::json!({
        "ok": true,
        "client_key_count": tenant.key_count()
    })))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{BatchShardSpec, JobKey};
    use crate::security::hash_token;

    fn test_config() -> CoordinatorConfig {
        CoordinatorConfig {
            ticket_ttl_secs: 60,
            tenants: vec![
                TenantConfig {
                    name: "alice".to_string(),
                    token_hash: hash_token("alice-secret"),
                    client_token_hashes: Vec::new(),
                    clients: Vec::new(),
                    client_uid: None,
                },
                TenantConfig {
                    name: "bob".to_string(),
                    token_hash: hash_token("bob-secret"),
                    client_token_hashes: Vec::new(),
                    clients: Vec::new(),
                    client_uid: None,
                },
            ],
            workers: vec![
                CoordinatorWorkerConfig {
                    name: "alice-box".to_string(),
                    tenant: "alice".to_string(),
                    token_hash: hash_token("w-alice"),
                    speed: 0.5,
                    max_jobs: 2,
                    priority: 10,
                    last_resort: false,
                    kinds: Vec::new(),
                    max_job_mb: None,
                    machine: None,
                    url: None,
                    client_url: None,
                },
                CoordinatorWorkerConfig {
                    name: "bob-box".to_string(),
                    tenant: "bob".to_string(),
                    token_hash: hash_token("w-bob"),
                    speed: 0.5,
                    max_jobs: 2,
                    priority: 10,
                    last_resort: false,
                    kinds: Vec::new(),
                    max_job_mb: None,
                    machine: None,
                    url: None,
                    client_url: None,
                },
            ],
            ..Default::default()
        }
    }

    fn test_heartbeat(name: &str, tenant: &str, url: &str) -> WorkerHeartbeat {
        WorkerHeartbeat {
            name: name.to_string(),
            tenant: tenant.to_string(),
            url: url.to_string(),
            free_mb: 8192,
            total_mb: 16384,
            cores: 8,
            load_1m: 0.1,
            max_jobs: 2,
            has_admission_hook: false,
            admit_token: None,
            running_jobs: Vec::new(),
            warm_workspaces: Vec::new(),
            live_daemons: Vec::new(),
            user_uid: None,
        }
    }

    fn test_placement_request(client_worker: &str) -> PlacementRequest {
        PlacementRequest {
            kind: "default".to_string(),
            key: JobKey {
                repo: "demo".to_string(),
                tasks: vec!["build".to_string()],
            },
            dir: "/tmp/demo".to_string(),
            client_worker: client_worker.to_string(),
            args: vec!["build".to_string()],
            dir_size_bytes: Some(1024),
            where_override: None,
            local_reason: None,
        }
    }

    #[tokio::test]
    async fn a_worker_that_only_refuses_jobs_counts_as_failing_until_it_takes_one() {
        let state = CoordinatorState::new(test_config(), Store::open_in_memory().unwrap()).unwrap();
        let start = 1_000_000;
        for i in 0..5 {
            state.note_admission("alice", "alice-box", false, start + i * 60);
        }
        // Busy for minutes is normal.
        state.refresh_failing_workers(start + 300).await;
        assert_eq!(state.failing_count(), 0);
        state.refresh_failing_workers(start + 2 * 3600).await;
        assert_eq!(state.failing_count(), 1);

        state.note_admission("alice", "alice-box", true, start + 2 * 3600 + 5);
        state.refresh_failing_workers(start + 2 * 3600 + 10).await;
        assert_eq!(state.failing_count(), 0);

        // A worker that is not in the configuration does not count.
        for i in 0..5 {
            state.note_admission("alice", "gone-box", false, start + i * 3600);
        }
        state.refresh_failing_workers(start + 5 * 3600).await;
        assert_eq!(state.failing_count(), 0);
    }

    #[test]
    fn failure_texts_are_one_bounded_line() {
        assert_eq!(clean_failure(" a\nb\u{7} "), "a b");
        assert_eq!(clean_failure(&"x".repeat(5000)).len(), MAX_FAILURE_CHARS);
    }

    /// A stand-in worker admission endpoint that records the calls it receives.
    async fn spawn_admission_recorder() -> (String, Arc<std::sync::Mutex<Vec<String>>>) {
        let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorded = Arc::clone(&calls);
        let app = Router::new()
            .route(
                "/v1/admit",
                post(move |Json(req): Json<AdmitRequest>| {
                    let recorded = Arc::clone(&recorded);
                    async move {
                        recorded.lock().unwrap().push(req.ticket_id);
                        Json(AdmitResponse {
                            admitted: true,
                            reason: None,
                            outcome: None,
                            held: false,
                        })
                    }
                }),
            )
            .route(
                "/v1/admit/{ticket}",
                delete(|| async { Json(serde_json::json!({"ok": true})) }),
            );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await });
        (format!("http://{addr}"), calls)
    }

    #[tokio::test]
    async fn pinned_worker_urls_ignore_heartbeat_url() {
        let (admit_url, admit_calls) = spawn_admission_recorder().await;
        let mut cfg = test_config();
        cfg.admin_token_hashes = vec![hash_token("admin-secret")];
        cfg.workers[0].url = Some(format!("{admit_url}/"));
        cfg.workers[0].client_url = Some("http://relevo-alice.pasarela.invalid:7512".to_string());
        let state = CoordinatorState::new(cfg, Store::open_in_memory().unwrap()).unwrap();
        let (addr, _h) = start_server_with_state(Arc::clone(&state), "127.0.0.1:0")
            .await
            .unwrap();
        let base = format!("http://{addr}");
        let http = reqwest::Client::new();

        // A job running as the worker's OS user could heartbeat a URL it controls.
        let mut hb = test_heartbeat("alice-box", "alice", "http://127.0.0.1:6666");
        hb.has_admission_hook = true;
        hb.admit_token = Some("admit-secret".to_string());
        let r = http
            .post(format!("{base}/v1/workers/heartbeat"))
            .bearer_auth("w-alice")
            .json(&hb)
            .send()
            .await
            .unwrap();
        assert!(r.status().is_success());

        // Admission goes to `url`; the client gets `client_url`, in the placement and
        // in later ticket lookups.
        let place: PlacementResponse = http
            .post(format!("{base}/v1/placements"))
            .bearer_auth("alice-secret")
            .json(&test_placement_request("laptop"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(place.worker, "alice-box");
        assert_eq!(
            place.worker_url.as_deref(),
            Some("http://relevo-alice.pasarela.invalid:7512")
        );
        assert_eq!(*admit_calls.lock().unwrap(), vec![place.ticket.clone()]);
        let looked_up: PlacementResponse = http
            .get(format!("{base}/v1/tickets/{}", place.ticket))
            .bearer_auth("alice-secret")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(looked_up.worker_url, place.worker_url);

        // The admin view shows both pins.
        let cfg_view: AdminConfigResponse = http
            .get(format!("{base}/v1/admin/config"))
            .bearer_auth("admin-secret")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let w = cfg_view
            .workers
            .iter()
            .find(|w| w.name == "alice-box")
            .unwrap();
        assert_eq!(w.url.as_deref(), Some(admit_url.as_str()));
        assert_eq!(
            w.client_url.as_deref(),
            Some("http://relevo-alice.pasarela.invalid:7512")
        );

        // Without client_url, clients get `url`; without either, the heartbeat URL.
        // Both changes through the admin API apply at once.
        let mut only_url = state.workers.read().await[0].clone();
        only_url.client_url = None;
        let r = http
            .post(format!("{base}/v1/admin/workers"))
            .bearer_auth("admin-secret")
            .json(&only_url)
            .send()
            .await
            .unwrap();
        assert!(r.status().is_success());
        {
            let live = state.live_workers.read().await;
            let rec = live
                .get(&("alice".to_string(), "alice-box".to_string()))
                .unwrap();
            assert_eq!(rec.url, admit_url);
            assert_eq!(rec.client_url, admit_url);
        }
        let mut unpinned = only_url.clone();
        unpinned.url = None;
        let r = http
            .post(format!("{base}/v1/admin/workers"))
            .bearer_auth("admin-secret")
            .json(&unpinned)
            .send()
            .await
            .unwrap();
        assert!(r.status().is_success());
        {
            let live = state.live_workers.read().await;
            let rec = live
                .get(&("alice".to_string(), "alice-box".to_string()))
                .unwrap();
            assert_eq!(rec.url, "http://127.0.0.1:6666");
            assert_eq!(rec.client_url, "http://127.0.0.1:6666");
        }

        // A pin that is not an http(s) URL is refused, for either field.
        for (url, client_url) in [
            (Some("file:///etc/passwd"), None),
            (None, Some("relevo-alice.pasarela.invalid:7512")),
        ] {
            let mut bad = unpinned.clone();
            bad.url = url.map(str::to_string);
            bad.client_url = client_url.map(str::to_string);
            let r = http
                .post(format!("{base}/v1/admin/workers"))
                .bearer_auth("admin-secret")
                .json(&bad)
                .send()
                .await
                .unwrap();
            assert_eq!(r.status(), StatusCode::BAD_REQUEST);
        }
    }

    /// Calls a stand-in worker admission endpoint received.
    #[derive(Default)]
    struct FakeAdmission {
        admits: std::sync::Mutex<Vec<AdmitRequest>>,
        releases: std::sync::Mutex<Vec<String>>,
        reject: std::sync::atomic::AtomicBool,
        /// Answer like a worker that predates held leases (no `held`).
        old_worker: std::sync::atomic::AtomicBool,
        /// Take this long to answer a release.
        release_delay_ms: std::sync::atomic::AtomicU64,
    }

    /// A stand-in worker admission endpoint that answers after `delay`.
    async fn spawn_fake_admission(delay: Duration) -> (String, Arc<FakeAdmission>) {
        let fake = Arc::new(FakeAdmission::default());
        let for_admit = Arc::clone(&fake);
        let for_release = Arc::clone(&fake);
        let app = Router::new()
            .route(
                "/v1/admit",
                post(move |Json(req): Json<AdmitRequest>| {
                    let fake = Arc::clone(&for_admit);
                    async move {
                        fake.admits.lock().unwrap().push(req.clone());
                        tokio::time::sleep(delay).await;
                        let reject = fake.reject.load(Ordering::SeqCst);
                        let held = !reject && req.hold && !fake.old_worker.load(Ordering::SeqCst);
                        Json(AdmitResponse {
                            admitted: !reject,
                            reason: reject.then(|| "admission hook rejected".to_string()),
                            outcome: Some(if reject {
                                AdmissionOutcome::Rejected
                            } else {
                                AdmissionOutcome::Admitted
                            }),
                            held,
                        })
                    }
                }),
            )
            .route(
                "/v1/admit/{ticket}",
                delete(move |AxumPath(ticket): AxumPath<String>| {
                    let fake = Arc::clone(&for_release);
                    async move {
                        fake.releases.lock().unwrap().push(ticket);
                        let wait = fake.release_delay_ms.load(Ordering::SeqCst);
                        tokio::time::sleep(Duration::from_millis(wait)).await;
                        Json(serde_json::json!({"ok": true}))
                    }
                }),
            );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await });
        (format!("http://{addr}"), fake)
    }

    #[tokio::test]
    async fn local_jobs_wait_for_their_turn_without_holding_placements() {
        // alice-box asks its hook slowly; laptop is the client's own worker.
        let (slow_url, slow) = spawn_fake_admission(Duration::from_millis(2000)).await;
        let (laptop_url, laptop) = spawn_fake_admission(Duration::from_millis(1500)).await;
        let mut cfg = test_config();
        cfg.workers[0].url = Some(slow_url.clone());
        let mut laptop_cfg = cfg.workers[0].clone();
        laptop_cfg.name = "laptop".to_string();
        laptop_cfg.token_hash = hash_token("w-laptop");
        laptop_cfg.url = Some(laptop_url.clone());
        cfg.workers.push(laptop_cfg);
        let state = CoordinatorState::new(cfg, Store::open_in_memory().unwrap()).unwrap();
        let (addr, _h) = start_server_with_state(Arc::clone(&state), "127.0.0.1:0")
            .await
            .unwrap();
        let base = format!("http://{addr}");
        let http = reqwest::Client::new();

        for (name, token) in [("alice-box", "w-alice"), ("laptop", "w-laptop")] {
            let mut hb = test_heartbeat(name, "alice", "http://127.0.0.1:1");
            hb.has_admission_hook = true;
            hb.admit_token = Some("admit-secret".to_string());
            let r = http
                .post(format!("{base}/v1/workers/heartbeat"))
                .bearer_auth(token)
                .json(&hb)
                .send()
                .await
                .unwrap();
            assert!(r.status().is_success());
        }

        // A remote placement waits two seconds on alice-box's hook...
        let remote = {
            let http = http.clone();
            let base = base.clone();
            tokio::spawn(async move {
                let mut req = test_placement_request("laptop");
                req.where_override = Some("alice-box".to_string());
                http.post(format!("{base}/v1/placements"))
                    .bearer_auth("alice-secret")
                    .json(&req)
                    .send()
                    .await
                    .unwrap()
                    .json::<PlacementResponse>()
                    .await
                    .unwrap()
            })
        };
        tokio::time::sleep(Duration::from_millis(300)).await;

        // ...while a local placement goes through at once: the lock is not held.
        let started = Instant::now();
        let mut req = test_placement_request("laptop");
        req.where_override = Some("local".to_string());
        let local: PlacementResponse = http
            .post(format!("{base}/v1/placements"))
            .bearer_auth("alice-secret")
            .json(&req)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(local.local);
        assert!(
            started.elapsed() < Duration::from_millis(1000),
            "local placement waited {:?} behind a remote admission",
            started.elapsed()
        );
        assert!(!remote.is_finished());
        // Placing it asked no hook; the job takes its turn through the ticket.
        assert!(laptop.admits.lock().unwrap().is_empty());

        // The turn: the first answer comes before the hook does, so it is `waiting`.
        let admit = |wait: u64| {
            http.post(format!("{base}/v1/tickets/{}/admit", local.ticket))
                .bearer_auth("alice-secret")
                .json(&TicketAdmitRequest {
                    wait_secs: Some(wait),
                    answer_within_secs: Some(1),
                })
                .send()
        };
        let first: TicketAdmitResponse = admit(30).await.unwrap().json().await.unwrap();
        assert_eq!(first.outcome, AdmissionOutcome::Waiting);
        assert_eq!(first.worker, "laptop");
        let second: TicketAdmitResponse = admit(30).await.unwrap().json().await.unwrap();
        assert_eq!(second.outcome, AdmissionOutcome::Admitted);
        {
            let admits = laptop.admits.lock().unwrap();
            assert_eq!(admits.len(), 1, "asking again must not ask the hook again");
            assert_eq!(admits[0].ticket_id, local.ticket);
            assert_eq!(admits[0].wait_secs, Some(30));
            assert!(admits[0].hold);
            assert_eq!(admits[0].memory_mb, local.expected_peak_mb);
            assert_eq!(admits[0].label, "default:demo");
        }
        let rec = state
            .store
            .get_placement("alice", &local.ticket)
            .unwrap()
            .unwrap();
        assert!(
            rec.admission.as_deref().unwrap().starts_with("admitted"),
            "{:?}",
            rec.admission
        );

        // The remote placement finished on alice-box with the short check.
        let remote = remote.await.unwrap();
        assert_eq!(remote.worker, "alice-box");
        {
            let admits = slow.admits.lock().unwrap();
            assert_eq!(admits.len(), 1);
            assert_eq!(admits[0].wait_secs, None);
            assert!(!admits[0].hold);
        }
        // A remote ticket's turn was taken when it was placed.
        let r: TicketAdmitResponse = http
            .post(format!("{base}/v1/tickets/{}/admit", remote.ticket))
            .bearer_auth("alice-secret")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(r.outcome, AdmissionOutcome::Admitted);

        // The heartbeat answer lists the worker's tickets, so it can drop stale leases.
        let mut hb = test_heartbeat("laptop", "alice", "http://127.0.0.1:1");
        hb.has_admission_hook = true;
        hb.admit_token = Some("admit-secret".to_string());
        let ack: serde_json::Value = http
            .post(format!("{base}/v1/workers/heartbeat"))
            .bearer_auth("w-laptop")
            .json(&hb)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(ack["tickets"], serde_json::json!([local.ticket.clone()]));

        // Ending the ticket gives the lease back.
        let r = http
            .delete(format!("{base}/v1/tickets/{}", local.ticket))
            .bearer_auth("alice-secret")
            .send()
            .await
            .unwrap();
        assert!(r.status().is_success());
        assert_eq!(*laptop.releases.lock().unwrap(), vec![local.ticket.clone()]);

        // A refusal is recorded and answered; the client runs the job anyway.
        laptop.reject.store(true, Ordering::SeqCst);
        let refused: PlacementResponse = http
            .post(format!("{base}/v1/placements"))
            .bearer_auth("alice-secret")
            .json(&req)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let answer: TicketAdmitResponse = http
            .post(format!("{base}/v1/tickets/{}/admit", refused.ticket))
            .bearer_auth("alice-secret")
            .json(&TicketAdmitRequest {
                wait_secs: Some(5),
                answer_within_secs: Some(5),
            })
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(answer.outcome, AdmissionOutcome::Rejected);
        let rec = state
            .store
            .get_placement("alice", &refused.ticket)
            .unwrap()
            .unwrap();
        assert!(rec.admission.as_deref().unwrap().starts_with("rejected"));

        // A worker that does not say it holds the lease degrades to a short check: the
        // ticket is not marked as holding a lease and the outcome says so.
        laptop.reject.store(false, Ordering::SeqCst);
        laptop.old_worker.store(true, Ordering::SeqCst);
        let unheld: PlacementResponse = http
            .post(format!("{base}/v1/placements"))
            .bearer_auth("alice-secret")
            .json(&req)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let answer: TicketAdmitResponse = http
            .post(format!("{base}/v1/tickets/{}/admit", unheld.ticket))
            .bearer_auth("alice-secret")
            .json(&TicketAdmitRequest {
                wait_secs: Some(5),
                answer_within_secs: Some(5),
            })
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(answer.outcome, AdmissionOutcome::NotHeld);
        assert!(!state.active_tickets.read().await[&unheld.ticket].admitted);

        // Another tenant's key cannot see or admit the ticket.
        let r = http
            .post(format!("{base}/v1/tickets/{}/admit", refused.ticket))
            .bearer_auth("bob-secret")
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::NOT_FOUND);
    }

    /// A key bound to one client worker sees and acts on only that worker's tickets and
    /// placements; another bound key of the same tenant gets 404 for them, and an
    /// unbound key keeps seeing the whole tenant's.
    #[tokio::test]
    async fn bound_keys_see_only_their_client_workers_tickets() {
        let mut cfg = test_config();
        cfg.tenants[0].clients = vec![
            TenantClientKey {
                token_hash: hash_token("laptop-key"),
                client_worker: Some("laptop".to_string()),
            },
            TenantClientKey {
                token_hash: hash_token("desk-key"),
                client_worker: Some("desk".to_string()),
            },
        ];
        let state = CoordinatorState::new(cfg, Store::open_in_memory().unwrap()).unwrap();
        let (addr, _h) = start_server_with_state(Arc::clone(&state), "127.0.0.1:0")
            .await
            .unwrap();
        let base = format!("http://{addr}");
        let http = reqwest::Client::new();
        http.post(format!("{base}/v1/workers/heartbeat"))
            .bearer_auth("w-alice")
            .json(&test_heartbeat(
                "alice-box",
                "alice",
                "http://127.0.0.1:9999",
            ))
            .send()
            .await
            .unwrap();
        let mut req = test_placement_request("laptop");
        req.where_override = Some("alice-box".to_string());
        let placed: PlacementResponse = http
            .post(format!("{base}/v1/placements"))
            .bearer_auth("laptop-key")
            .json(&req)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(!placed.local, "{}", placed.reason);
        let id = placed.ticket.clone();

        let status = |key: &'static str| {
            let http = http.clone();
            let base = base.clone();
            async move {
                http.get(format!("{base}/v1/status"))
                    .bearer_auth(key)
                    .send()
                    .await
                    .unwrap()
                    .json::<StatusResponse>()
                    .await
                    .unwrap()
            }
        };
        let desk = status("desk-key").await;
        assert!(desk.recent_placements.iter().all(|p| p.id != id));
        assert_eq!(desk.active_tickets, 0);
        let laptop = status("laptop-key").await;
        assert!(laptop.recent_placements.iter().any(|p| p.id == id));
        assert_eq!(laptop.active_tickets, 1);
        assert!(
            status("alice-secret")
                .await
                .recent_placements
                .iter()
                .any(|p| p.id == id)
        );

        let history: PlacementsHistoryResponse = http
            .get(format!("{base}/v1/placements?days=1"))
            .bearer_auth("desk-key")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(history.placements.is_empty());

        // Every ticket and placement endpoint answers 404 to the other bound key.
        for (method, path) in [
            (reqwest::Method::GET, format!("/v1/tickets/{id}")),
            (reqwest::Method::POST, format!("/v1/tickets/{id}/renew")),
            (reqwest::Method::POST, format!("/v1/tickets/{id}/admit")),
            (reqwest::Method::GET, format!("/v1/placements/{id}")),
            (reqwest::Method::DELETE, format!("/v1/tickets/{id}")),
        ] {
            let r = http
                .request(method.clone(), format!("{base}{path}"))
                .bearer_auth("desk-key")
                .send()
                .await
                .unwrap();
            assert_eq!(r.status(), StatusCode::NOT_FOUND, "{method} {path}");
        }
        // Nor can it finish the stored placement once the ticket is gone from memory (as
        // after a coordinator restart).
        let finish = TicketFinishRequest {
            exit: 0,
            seconds: 1.0,
            peak_mb: 10,
            upload_seconds: None,
            oom_killed: false,
            cap_killed: false,
            outgrew_unit: false,
        };
        state.active_tickets.write().await.remove(&id);
        let r = http
            .delete(format!("{base}/v1/tickets/{id}"))
            .bearer_auth("desk-key")
            .json(&finish)
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::NOT_FOUND);
        let r = http
            .delete(format!("{base}/v1/tickets/{id}"))
            .bearer_auth("laptop-key")
            .json(&finish)
            .send()
            .await
            .unwrap();
        assert!(r.status().is_success());

        // The owner and an unbound key still see the placement.
        for key in ["laptop-key", "alice-secret"] {
            let r = http
                .get(format!("{base}/v1/placements/{id}"))
                .bearer_auth(key)
                .send()
                .await
                .unwrap();
            assert!(r.status().is_success(), "{key}");
        }
    }

    /// Releasing the lease of an expired ticket on an unresponsive worker does not make
    /// another tenant's placement wait, although `place_one` reaps under the lock.
    #[tokio::test]
    async fn reaping_does_not_hold_the_placement_lock_on_release_calls() {
        let mut cfg = test_config();
        cfg.admission_timeout_secs = 1; // HTTP timeout max(1 + 5, 10) = 10 s
        let state = CoordinatorState::new(cfg, Store::open_in_memory().unwrap()).unwrap();
        // A worker that accepts connections and never answers.
        let hang = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let hang_addr = hang.local_addr().unwrap();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((sock, _)) = hang.accept().await {
                held.push(sock);
            }
        });
        let now = now_epoch();
        state.live_workers.write().await.insert(
            ("alice".to_string(), "alice-box".to_string()),
            LiveWorkerRecord {
                url: format!("http://{hang_addr}"),
                client_url: format!("http://{hang_addr}"),
                reported_url: format!("http://{hang_addr}"),
                free_mb: 8192,
                total_mb: 16384,
                cores: 8,
                load_1m: 0.0,
                max_jobs: 2,
                has_admission_hook: true,
                admit_token: Some("adm".to_string()),
                running_jobs: Vec::new(),
                warm_workspaces: HashSet::new(),
                live_daemons: Vec::new(),
                last_seen: now,
            },
        );
        state.active_tickets.write().await.insert(
            "alice-old".to_string(),
            ActiveTicketRecord {
                ticket_id: "alice-old".to_string(),
                tenant: "alice".to_string(),
                client_worker: "laptop".to_string(),
                worker: "alice-box".to_string(),
                local: false,
                reason: String::new(),
                worker_url: None,
                job_token: "jt".to_string(),
                workspace_hash: "ws".to_string(),
                label: "default:demo".to_string(),
                expected_peak_mb: 100,
                expected_duration_secs: 1.0,
                warm: false,
                wait_secs: 0.0,
                admitted: true,
                local_admission: None,
                created_at: now - 120,
                expires_at: now - 1,
            },
        );
        let bob = state.tenants.read().await[1].clone();
        let t0 = Instant::now();
        let r = state
            .place_one(&bob, &test_placement_request("bob-laptop"))
            .await;
        let took = t0.elapsed();
        assert!(r.is_ok());
        assert!(
            took < Duration::from_secs(3),
            "bob's placement took {:.1}s behind alice's dead worker release",
            took.as_secs_f64()
        );
    }

    /// When storing a placement fails after its worker granted a lease, the lease is
    /// released without holding the placement lock, so a slow worker does not hold up
    /// other tenants' placements.
    #[tokio::test]
    async fn failed_store_releases_the_lease_without_holding_the_placement_lock() {
        let (url, fake) = spawn_fake_admission(Duration::ZERO).await;
        fake.release_delay_ms.store(20_000, Ordering::SeqCst);
        let state = CoordinatorState::new(test_config(), Store::open_in_memory().unwrap()).unwrap();
        let now = now_epoch();
        state.live_workers.write().await.insert(
            ("alice".to_string(), "alice-box".to_string()),
            LiveWorkerRecord {
                url: url.clone(),
                client_url: url.clone(),
                reported_url: url.clone(),
                free_mb: 8192,
                total_mb: 16384,
                cores: 8,
                load_1m: 0.0,
                max_jobs: 2,
                has_admission_hook: true,
                admit_token: Some("adm".to_string()),
                running_jobs: Vec::new(),
                warm_workspaces: HashSet::new(),
                live_daemons: Vec::new(),
                last_seen: now,
            },
        );
        state.store.break_placements_for_test();
        let alice = state.tenants.read().await[0].clone();
        let bob = state.tenants.read().await[1].clone();
        let mut req = test_placement_request("laptop");
        req.where_override = Some("alice-box".to_string());
        let r = tokio::time::timeout(Duration::from_secs(3), state.place_one(&alice, &req))
            .await
            .expect("a failed store must not wait for the release");
        assert!(r.is_err());
        let t0 = Instant::now();
        let _ = state
            .place_one(&bob, &test_placement_request("bob-laptop"))
            .await;
        assert!(t0.elapsed() < Duration::from_secs(3), "{:?}", t0.elapsed());
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(fake.releases.lock().unwrap().len(), 1);
    }

    /// `/health`, placements, heartbeats and admin upserts take `workers` and
    /// `live_workers` in an order that cannot deadlock, even with writers queued on both.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn health_and_placements_do_not_deadlock_on_worker_locks() {
        let state = CoordinatorState::new(test_config(), Store::open_in_memory().unwrap()).unwrap();
        let pause = || tokio::time::sleep(Duration::from_millis(100));
        // A placement in `placement_snapshots`: holds live_workers.read.
        let live_guard = state.live_workers.read().await;
        // A heartbeat queues live_workers.write.
        let s1 = Arc::clone(&state);
        tokio::spawn(async move {
            let _w = s1.live_workers.write().await;
        });
        pause().await;
        // GET /health: worker_counts takes workers.read, then waits for live_workers.read.
        let s2 = Arc::clone(&state);
        let health = tokio::spawn(async move { s2.worker_counts(now_epoch()).await });
        pause().await;
        // An admin upsert queues workers.write.
        let s3 = Arc::clone(&state);
        tokio::spawn(async move {
            let _w = s3.workers.write().await;
        });
        pause().await;
        // The placement goes on to workers.read.
        let next = tokio::time::timeout(Duration::from_secs(3), state.workers.read()).await;
        let stuck = next.is_err();
        drop(next);
        drop(live_guard);
        assert!(
            !stuck,
            "placement, heartbeat, /health and admin upsert deadlocked"
        );
        let _ = health.await;
    }

    #[tokio::test]
    async fn bound_client_key_fixes_its_client_worker() {
        let mut cfg = test_config();
        cfg.admin_token_hashes = vec![hash_token("admin-secret")];
        cfg.tenants[0].clients = vec![TenantClientKey {
            token_hash: hash_token("alice-laptop-key"),
            client_worker: Some("laptop".to_string()),
        }];
        let state = CoordinatorState::new(cfg, Store::open_in_memory().unwrap()).unwrap();
        let (addr, _h) = start_server_with_state(Arc::clone(&state), "127.0.0.1:0")
            .await
            .unwrap();
        let base = format!("http://{addr}");
        let http = reqwest::Client::new();
        http.post(format!("{base}/v1/workers/heartbeat"))
            .bearer_auth("w-alice")
            .json(&test_heartbeat(
                "alice-box",
                "alice",
                "http://127.0.0.1:9999",
            ))
            .send()
            .await
            .unwrap();

        let place = |key: &'static str, client_worker: &'static str| {
            let http = http.clone();
            let base = base.clone();
            async move {
                http.post(format!("{base}/v1/placements"))
                    .bearer_auth(key)
                    .json(&test_placement_request(client_worker))
                    .send()
                    .await
                    .unwrap()
            }
        };

        // The bound key places as its own client worker, or with no name at all.
        let ok = place("alice-laptop-key", "laptop").await;
        assert_eq!(ok.status(), StatusCode::OK);
        let ok: PlacementResponse = ok.json().await.unwrap();
        assert_eq!(
            ok.workspace_hash,
            crate::protocol::workspace_hash("laptop", "/tmp/demo")
        );
        let unnamed: PlacementResponse = place("alice-laptop-key", "").await.json().await.unwrap();
        assert_eq!(unnamed.workspace_hash, ok.workspace_hash);

        // Declaring another client worker is refused, for single and batch placements.
        let r = place("alice-laptop-key", "alice-box").await;
        assert_eq!(r.status(), StatusCode::FORBIDDEN);
        let batch = http
            .post(format!("{base}/v1/placements/batch"))
            .bearer_auth("alice-laptop-key")
            .json(&BatchPlacementRequest {
                kind: "default".to_string(),
                dir: "/tmp/demo".to_string(),
                client_worker: "alice-box".to_string(),
                dir_size_bytes: Some(10),
                where_override: None,
                local_reason: None,
                shards: vec![BatchShardSpec {
                    shard_id: "s1".to_string(),
                    key: JobKey {
                        repo: "demo".to_string(),
                        tasks: vec!["test".to_string()],
                    },
                    args: vec!["test".to_string()],
                }],
            })
            .send()
            .await
            .unwrap();
        assert_eq!(batch.status(), StatusCode::FORBIDDEN);

        // Unbound keys keep declaring any name.
        let r = place("alice-secret", "alice-box").await;
        assert_eq!(r.status(), StatusCode::OK);

        // The admin API binds an existing unbound key, and revoke removes bound keys.
        let r = http
            .post(format!("{base}/v1/admin/tenants/alice/keys"))
            .bearer_auth("admin-secret")
            .json(&AdminTenantKeyRequest {
                token_hash: hash_token("alice-secret"),
                client_worker: Some("desk".to_string()),
            })
            .send()
            .await
            .unwrap();
        assert!(r.status().is_success());
        assert_eq!(
            place("alice-secret", "alice-box").await.status(),
            StatusCode::FORBIDDEN
        );
        assert_eq!(place("alice-secret", "desk").await.status(), StatusCode::OK);
        let view: AdminConfigResponse = http
            .get(format!("{base}/v1/admin/config"))
            .bearer_auth("admin-secret")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let alice = view.tenants.iter().find(|t| t.name == "alice").unwrap();
        assert_eq!(alice.client_key_count, 2);
        assert_eq!(alice.bound_client_workers, vec!["laptop", "desk"]);

        // Adding the same key again without a binding does not unbind it.
        http.post(format!("{base}/v1/admin/tenants/alice/keys"))
            .bearer_auth("admin-secret")
            .json(&AdminTenantKeyRequest {
                token_hash: hash_token("alice-secret"),
                client_worker: None,
            })
            .send()
            .await
            .unwrap();
        assert_eq!(
            place("alice-secret", "alice-box").await.status(),
            StatusCode::FORBIDDEN
        );

        let r = http
            .delete(format!("{base}/v1/admin/tenants/alice/keys"))
            .bearer_auth("admin-secret")
            .json(&AdminTenantKeyRequest {
                token_hash: hash_token("alice-laptop-key"),
                client_worker: None,
            })
            .send()
            .await
            .unwrap();
        assert!(r.status().is_success());
        assert_eq!(
            place("alice-laptop-key", "laptop").await.status(),
            StatusCode::UNAUTHORIZED
        );
    }

    #[tokio::test]
    async fn tenant_isolation_and_ticket_expiry() {
        let cfg = test_config();
        let store = Store::open_in_memory().unwrap();
        let state = CoordinatorState::new(cfg, store).unwrap();
        let (addr, _handle) = start_server_with_state(Arc::clone(&state), "127.0.0.1:0")
            .await
            .unwrap();
        let base = format!("http://{addr}");
        let client = reqwest::Client::new();

        // /health requires no token.
        let r = client.get(format!("{base}/health")).send().await.unwrap();
        assert!(r.status().is_success());

        // Heartbeat alice-box and bob-box.
        for (name, tenant, tok) in [
            ("alice-box", "alice", "w-alice"),
            ("bob-box", "bob", "w-bob"),
        ] {
            let r = client
                .post(format!("{base}/v1/workers/heartbeat"))
                .bearer_auth(tok)
                .json(&WorkerHeartbeat {
                    name: name.to_string(),
                    tenant: tenant.to_string(),
                    url: "http://127.0.0.1:9999".to_string(),
                    free_mb: 8192,
                    total_mb: 16384,
                    cores: 8,
                    load_1m: 0.1,
                    max_jobs: 2,
                    has_admission_hook: false,
                    admit_token: None,
                    running_jobs: Vec::new(),
                    warm_workspaces: Vec::new(),
                    live_daemons: Vec::new(),
                    user_uid: None,
                })
                .send()
                .await
                .unwrap();
            assert!(r.status().is_success());
        }

        // Alice places a job -> gets alice-box, never bob-box.
        let place: PlacementResponse = client
            .post(format!("{base}/v1/placements"))
            .bearer_auth("alice-secret")
            .json(&PlacementRequest {
                kind: "default".to_string(),
                key: JobKey {
                    repo: "demo".to_string(),
                    tasks: vec!["build".to_string()],
                },
                dir: "/tmp/demo".to_string(),
                client_worker: "laptop".to_string(),
                args: vec!["build".to_string()],
                dir_size_bytes: Some(1024),
                where_override: None,
                local_reason: None,
            })
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(place.worker, "alice-box");

        // Bob cannot see Alice's workers or placements in /v1/status.
        let bob_status: StatusResponse = client
            .get(format!("{base}/v1/status"))
            .bearer_auth("bob-secret")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(bob_status.workers.len(), 1);
        assert_eq!(bob_status.workers[0].name, "bob-box");
        assert!(bob_status.recent_placements.is_empty());

        // Bob cannot renew or delete Alice's ticket.
        let r = client
            .post(format!("{base}/v1/tickets/{}/renew", place.ticket))
            .bearer_auth("bob-secret")
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::NOT_FOUND);

        // Expire Alice's ticket by advancing reap time past TTL.
        let expired = state.reap_expired_tickets(now_epoch() + 120).await;
        assert_eq!(expired, vec![place.ticket.clone()]);

        // Renewing expired ticket now returns 404.
        let r = client
            .post(format!("{base}/v1/tickets/{}/renew", place.ticket))
            .bearer_auth("alice-secret")
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn cache_endpoints_metrics_and_batch_placement_spread_across_workers() {
        let tmp = tempfile::tempdir().unwrap();
        let cfg = CoordinatorConfig {
            cache_dir: Some(tmp.path().join("cache")),
            max_cache_gb: 1,
            admin_token_hashes: vec![hash_token("admin-secret")],
            metrics_token_hashes: vec![hash_token("metrics-secret")],
            tenants: vec![
                TenantConfig {
                    name: "alice".to_string(),
                    token_hash: hash_token("alice-secret"),
                    client_token_hashes: Vec::new(),
                    clients: Vec::new(),
                    client_uid: None,
                },
                TenantConfig {
                    name: "bob".to_string(),
                    token_hash: hash_token("bob-secret"),
                    client_token_hashes: Vec::new(),
                    clients: Vec::new(),
                    client_uid: None,
                },
            ],
            workers: vec![
                CoordinatorWorkerConfig {
                    name: "w1".to_string(),
                    tenant: "alice".to_string(),
                    token_hash: hash_token("tok-w1"),
                    speed: 0.5,
                    max_jobs: 1,
                    priority: 10,
                    last_resort: false,
                    kinds: Vec::new(),
                    max_job_mb: None,
                    machine: None,
                    url: None,
                    client_url: None,
                },
                CoordinatorWorkerConfig {
                    name: "w2".to_string(),
                    tenant: "alice".to_string(),
                    token_hash: hash_token("tok-w2"),
                    speed: 0.5,
                    max_jobs: 1,
                    priority: 10,
                    last_resort: false,
                    kinds: Vec::new(),
                    max_job_mb: None,
                    machine: None,
                    url: None,
                    client_url: None,
                },
                // Configured but never heartbeats: counted in workers_total only.
                CoordinatorWorkerConfig {
                    name: "bob-w".to_string(),
                    tenant: "bob".to_string(),
                    token_hash: hash_token("tok-bob-w"),
                    speed: 0.5,
                    max_jobs: 1,
                    priority: 10,
                    last_resort: false,
                    kinds: Vec::new(),
                    max_job_mb: None,
                    machine: None,
                    url: None,
                    client_url: None,
                },
            ],
            ..Default::default()
        };

        let state = CoordinatorState::new(cfg, Store::open_in_memory().unwrap()).unwrap();
        let (addr, _) = start_server_with_state(Arc::clone(&state), "127.0.0.1:0")
            .await
            .unwrap();
        let base = format!("http://{addr}");
        let http = reqwest::Client::new();

        // Register both workers for Alice.
        for (name, tok) in [("w1", "tok-w1"), ("w2", "tok-w2")] {
            http.post(format!("{base}/v1/workers/heartbeat"))
                .bearer_auth(tok)
                .json(&WorkerHeartbeat {
                    name: name.to_string(),
                    tenant: "alice".to_string(),
                    url: "http://127.0.0.1:9999".to_string(),
                    free_mb: 8192,
                    total_mb: 16384,
                    cores: 8,
                    load_1m: 0.1,
                    max_jobs: 1,
                    has_admission_hook: false,
                    admit_token: None,
                    running_jobs: Vec::new(),
                    warm_workspaces: Vec::new(),
                    live_daemons: Vec::new(),
                    user_uid: None,
                })
                .send()
                .await
                .unwrap();
        }

        // Batch placement of 2 shards spreads them across w1 and w2!
        let batch: BatchPlacementResponse = http
            .post(format!("{base}/v1/placements/batch"))
            .bearer_auth("alice-secret")
            .json(&BatchPlacementRequest {
                kind: "gradle".to_string(),
                dir: "/tmp/app".to_string(),
                client_worker: "laptop".to_string(),
                dir_size_bytes: Some(1000),
                where_override: None,
                local_reason: None,
                shards: vec![
                    BatchShardSpec {
                        shard_id: "shard-1".to_string(),
                        key: JobKey {
                            repo: "app".to_string(),
                            tasks: vec![":a:test".to_string()],
                        },
                        args: vec![":a:test".to_string()],
                    },
                    BatchShardSpec {
                        shard_id: "shard-2".to_string(),
                        key: JobKey {
                            repo: "app".to_string(),
                            tasks: vec![":b:test".to_string()],
                        },
                        args: vec![":b:test".to_string()],
                    },
                ],
            })
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();

        assert_eq!(batch.shards.len(), 2);
        let chosen: HashSet<&str> = batch
            .shards
            .iter()
            .map(|s| s.placement.worker.as_str())
            .collect();
        assert_eq!(chosen, HashSet::from(["w1", "w2"]));

        // Cache PUT with Basic job:<job_token> from shard-1, GET with Basic relevo:<alice-secret>.
        let job_tok = batch.shards[0].placement.job_token.as_ref().unwrap();
        let put = http
            .put(format!("{base}/v1/cache/entry_abc123"))
            .basic_auth("job", Some(job_tok))
            .body("cached-artifact-bytes")
            .send()
            .await
            .unwrap();
        assert_eq!(put.status(), StatusCode::CREATED);

        let get_ok = http
            .get(format!("{base}/v1/cache/entry_abc123"))
            .basic_auth("relevo", Some("alice-secret"))
            .send()
            .await
            .unwrap();
        assert_eq!(get_ok.status(), StatusCode::OK);
        assert_eq!(get_ok.text().await.unwrap(), "cached-artifact-bytes");

        // Bob cannot read Alice's cache entry.
        let bob_get = http
            .get(format!("{base}/v1/cache/entry_abc123"))
            .basic_auth("relevo", Some("bob-secret"))
            .send()
            .await
            .unwrap();
        assert_eq!(bob_get.status(), StatusCode::NOT_FOUND);

        // /metrics needs a metrics or admin key: no token is 401, tenant and worker keys 403.
        let anon = http.get(format!("{base}/metrics")).send().await.unwrap();
        assert_eq!(anon.status(), StatusCode::UNAUTHORIZED);
        for key in ["alice-secret", "tok-w1", "wrong-key"] {
            let r = http
                .get(format!("{base}/metrics"))
                .bearer_auth(key)
                .send()
                .await
                .unwrap();
            let expected = if key == "wrong-key" {
                StatusCode::UNAUTHORIZED
            } else {
                StatusCode::FORBIDDEN
            };
            assert_eq!(r.status(), expected, "key {key}");
        }
        for key in ["metrics-secret", "admin-secret"] {
            let metrics = http
                .get(format!("{base}/metrics"))
                .bearer_auth(key)
                .send()
                .await
                .unwrap();
            assert_eq!(metrics.status(), StatusCode::OK, "key {key}");
            let metrics = metrics.text().await.unwrap();
            // Aggregate counters only, without tenant names.
            assert!(metrics.contains("relevo_cache_hits_total 1"));
            assert!(metrics.contains("relevo_cache_puts_total 1"));
            assert!(metrics.contains("relevo_workers_healthy 2"));
            assert!(metrics.contains("relevo_workers_total 3"));
            assert!(!metrics.contains("alice"));
        }

        // /health stays open and reports only aggregate worker counts.
        let health: serde_json::Value = http
            .get(format!("{base}/health"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(
            health,
            serde_json::json!({
                "status": "ok",
                "workers_total": 3,
                "workers_healthy": 2,
                "workers_failing": 0,
                "workers_paused": 0,
            })
        );
        let raw = http
            .get(format!("{base}/health"))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(!raw.contains("w1") && !raw.contains("alice"), "{raw}");
    }

    /// A key bound to one client worker does not see another client worker's running
    /// jobs (ticket id, job id, workspace hash) through `/v1/status`'s workers.
    #[tokio::test]
    async fn bound_key_status_hides_other_client_workers_running_jobs() {
        let mut cfg = test_config();
        cfg.tenants[0].clients = vec![
            TenantClientKey {
                token_hash: hash_token("laptop-key"),
                client_worker: Some("laptop".to_string()),
            },
            TenantClientKey {
                token_hash: hash_token("desk-key"),
                client_worker: Some("desk".to_string()),
            },
        ];
        let state = CoordinatorState::new(cfg, Store::open_in_memory().unwrap()).unwrap();
        let (addr, _h) = start_server_with_state(Arc::clone(&state), "127.0.0.1:0")
            .await
            .unwrap();
        let base = format!("http://{addr}");
        let http = reqwest::Client::new();
        http.post(format!("{base}/v1/workers/heartbeat"))
            .bearer_auth("w-alice")
            .json(&test_heartbeat(
                "alice-box",
                "alice",
                "http://127.0.0.1:9999",
            ))
            .send()
            .await
            .unwrap();
        let mut req = test_placement_request("desk");
        req.where_override = Some("alice-box".to_string());
        let placed: PlacementResponse = http
            .post(format!("{base}/v1/placements"))
            .bearer_auth("desk-key")
            .json(&req)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(!placed.local);
        // The worker reports desk's job as running.
        let mut hb = test_heartbeat("alice-box", "alice", "http://127.0.0.1:9999");
        hb.running_jobs = vec![RunningJobInfo {
            job_id: "desk-job".to_string(),
            ticket_id: placed.ticket.clone(),
            workspace_hash: placed.workspace_hash.clone(),
            live_mb: 1234,
            started_at: now_epoch(),
        }];
        http.post(format!("{base}/v1/workers/heartbeat"))
            .bearer_auth("w-alice")
            .json(&hb)
            .send()
            .await
            .unwrap();
        let raw = http
            .get(format!("{base}/v1/status"))
            .bearer_auth("laptop-key")
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(
            !raw.contains(&placed.ticket) && !raw.contains("desk-job"),
            "laptop-key sees desk's job through /v1/status: {raw}"
        );
        // Its own key and an unbound key still see it.
        for key in ["desk-key", "alice-secret"] {
            let raw = http
                .get(format!("{base}/v1/status"))
                .bearer_auth(key)
                .send()
                .await
                .unwrap()
                .text()
                .await
                .unwrap();
            assert!(raw.contains("desk-job"), "{key}: {raw}");
        }
    }
}
