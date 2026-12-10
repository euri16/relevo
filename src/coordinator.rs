use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use tokio::net::TcpListener;
use tokio::sync::RwLock;
use tracing::{info, warn};

use crate::config::{CoordinatorConfig, CoordinatorWorkerConfig, TenantConfig};
use crate::placement::{ActiveTicketInfo, PlacementParams, WorkerSnapshot, evaluate_placement};
use crate::protocol::{
    AdmitRequest, AdmitResponse, LiveDaemonInfo, PlacementRequest, PlacementResponse,
    PlacementsHistoryResponse, RunningJobInfo, StatusResponse, StatusWorkerInfo,
    TicketFinishRequest, TicketRenewResponse, VerifyJobTokenRequest, VerifyJobTokenResponse,
    WorkerHeartbeat, workspace_hash,
};
use crate::security::{
    generate_random_token, validate_clean_abs_dir, verify_dir_ownership, verify_token,
};
use crate::store::{NewPlacement, Store};

#[derive(Debug, Clone)]
struct LiveWorkerRecord {
    url: String,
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
    worker: String,
    local: bool,
    reason: String,
    worker_url: Option<String>,
    job_token: String,
    workspace_hash: String,
    expected_peak_mb: u64,
    expected_duration_secs: f64,
    warm: bool,
    admitted: bool,
    created_at: i64,
    expires_at: i64,
}

pub struct CoordinatorState {
    pub config: CoordinatorConfig,
    pub store: Store,
    http: reqwest::Client,
    live_workers: RwLock<HashMap<(String, String), LiveWorkerRecord>>,
    active_tickets: RwLock<HashMap<String, ActiveTicketRecord>>,
    job_tokens: RwLock<HashMap<String, String>>,
}

impl CoordinatorState {
    pub fn new(config: CoordinatorConfig, store: Store) -> Result<Arc<Self>> {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(config.admission_timeout_secs.max(5)))
            .build()
            .context("failed to build coordinator HTTP client")?;
        Ok(Arc::new(Self {
            config,
            store,
            http,
            live_workers: RwLock::new(HashMap::new()),
            active_tickets: RwLock::new(HashMap::new()),
            job_tokens: RwLock::new(HashMap::new()),
        }))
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
            if t.admitted {
                self.release_worker_admission(&t.tenant, &t.worker, &t.ticket_id)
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

    async fn release_worker_admission(&self, tenant: &str, worker: &str, ticket_id: &str) {
        let target = {
            let live = self.live_workers.read().await;
            live.get(&(tenant.to_string(), worker.to_string()))
                .and_then(|w| w.admit_token.clone().map(|tok| (w.url.clone(), tok)))
        };
        if let Some((url, tok)) = target {
            let endpoint = format!("{}/v1/admit/{}", url.trim_end_matches('/'), ticket_id);
            let _ = self.http.delete(endpoint).bearer_auth(tok).send().await;
        }
    }

    fn authenticate_tenant<'a>(&'a self, headers: &HeaderMap) -> Option<&'a TenantConfig> {
        let token = bearer_token(headers)?;
        self.config
            .tenants
            .iter()
            .find(|t| verify_token(token, &t.token_hash))
    }

    fn authenticate_worker<'a>(
        &'a self,
        headers: &HeaderMap,
    ) -> Option<&'a CoordinatorWorkerConfig> {
        let token = bearer_token(headers)?;
        self.config
            .workers
            .iter()
            .find(|w| verify_token(token, &w.token_hash))
    }
}

pub fn build_router(state: Arc<CoordinatorState>) -> Router {
    Router::new()
        .route("/health", get(health))
        .route(
            "/v1/placements",
            post(create_placement).get(list_placements),
        )
        .route("/v1/tickets/{id}", get(get_ticket).delete(finish_ticket))
        .route("/v1/tickets/{id}/renew", post(renew_ticket))
        .route("/v1/workers/heartbeat", post(worker_heartbeat))
        .route("/v1/workers/verify-job-token", post(verify_job_token))
        .route("/v1/status", get(get_status))
        .with_state(state)
}

/// Start the coordinator HTTP server and background ticket reaper.
/// Returns the bound socket address and a join handle for the server task.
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
        loop {
            interval.tick().await;
            reaper_state.reap_expired_tickets(now_epoch()).await;
        }
    });

    let app = build_router(state);
    info!(bind = %addr, "coordinator listening");

    let handle = tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .context("coordinator server exited with error")
    });

    Ok((addr, handle))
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

async fn worker_heartbeat(
    State(state): State<Arc<CoordinatorState>>,
    headers: HeaderMap,
    Json(hb): Json<WorkerHeartbeat>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let Some(wcfg) = state.authenticate_worker(&headers) else {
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

    let record = LiveWorkerRecord {
        url: hb.url.trim_end_matches('/').to_string(),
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

    let mut live = state.live_workers.write().await;
    live.insert((wcfg.tenant.clone(), wcfg.name.clone()), record);

    Ok(Json(serde_json::json!({ "ok": true })))
}

async fn verify_job_token(
    State(state): State<Arc<CoordinatorState>>,
    headers: HeaderMap,
    Json(req): Json<VerifyJobTokenRequest>,
) -> Result<Json<VerifyJobTokenResponse>, StatusCode> {
    let Some(wcfg) = state.authenticate_worker(&headers) else {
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
        }));
    };
    let Some(ticket) = tickets.get(ticket_id) else {
        return Ok(Json(VerifyJobTokenResponse {
            valid: false,
            ticket_id: String::new(),
            tenant: String::new(),
            workspace_hash: String::new(),
            expected_peak_mb: 0,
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
    }))
}

async fn create_placement(
    State(state): State<Arc<CoordinatorState>>,
    headers: HeaderMap,
    Json(req): Json<PlacementRequest>,
) -> Result<Json<PlacementResponse>, (StatusCode, String)> {
    let Some(tenant_cfg) = state.authenticate_tenant(&headers) else {
        return Err((StatusCode::UNAUTHORIZED, "invalid tenant token".to_string()));
    };

    // Validate `dir` format and ownership when coordinator can verify client_uid.
    let dir_path = Path::new(&req.dir);
    validate_clean_abs_dir(dir_path).map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    #[cfg(unix)]
    if let Some(uid) = tenant_cfg.client_uid {
        verify_dir_ownership(dir_path, uid).map_err(|e| (StatusCode::FORBIDDEN, e.to_string()))?;
    }

    let now = now_epoch();
    state.reap_expired_tickets(now).await;

    let ws_hash = workspace_hash(&req.client_worker, &req.dir);
    let key_hash = req.key.hash_hex(&req.kind);
    let kind_cfg = state.config.kind_config(&req.kind);

    let history = state
        .store
        .load_history(&tenant_cfg.name, &req.kind, &key_hash, &ws_hash)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    // Build worker snapshots exclusively for this tenant.
    let snapshots = {
        let live = state.live_workers.read().await;
        let tickets = state.active_tickets.read().await;
        let timeout = state.config.worker_timeout_secs as i64;

        let mut list = Vec::new();
        for wcfg in state
            .config
            .workers
            .iter()
            .filter(|w| w.tenant == tenant_cfg.name)
        {
            let live_rec = live.get(&(tenant_cfg.name.clone(), wcfg.name.clone()));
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
                        free_mb: lr.free_mb,
                        total_mb: lr.total_mb,
                        cores: lr.cores,
                        load_1m: lr.load_1m,
                        has_admission_hook: lr.has_admission_hook,
                        admit_token: lr.admit_token.clone(),
                        running_jobs: lr.running_jobs.clone(),
                        warm_workspaces: lr.warm_workspaces.clone(),
                        live_daemons: lr.live_daemons.clone(),
                        active_tickets: active_for_worker,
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
                    });
                }
            }
        }
        list
    };

    let params = PlacementParams {
        policy: state.config.policy,
        alpha: state.config.alpha,
        memory_margin_mb: state.config.memory_margin_mb,
        peak_margin_ratio: state.config.peak_margin_ratio,
        default_upload_bytes_per_sec: state.config.default_upload_bytes_per_sec,
        default_upload_overhead_secs: state.config.default_upload_overhead_secs,
        kind_cfg: &kind_cfg,
        workspace_hash: &ws_hash,
        now,
    };

    let mut decision = evaluate_placement(&params, &req, &snapshots, &history);
    let ticket_id = uuid::Uuid::new_v4().to_string();
    let job_token = generate_random_token();

    let mut chosen_worker = req.client_worker.clone();
    let mut reason = decision.reason.clone();
    let mut admitted = false;

    if !decision.forced_local {
        let mut selected = None;
        for wname in &decision.ranked_workers {
            let Some(snap) = snapshots.iter().find(|s| s.name == *wname) else {
                continue;
            };
            if snap.has_admission_hook
                && let (Some(url), Some(admit_tok)) = (&snap.url, &snap.admit_token)
            {
                let admit_url = format!("{}/v1/admit", url.trim_end_matches('/'));
                let label = format!("{}:{}", req.kind, req.key.repo);
                let resp = state
                    .http
                    .post(&admit_url)
                    .bearer_auth(admit_tok)
                    .json(&AdmitRequest {
                        ticket_id: ticket_id.clone(),
                        memory_mb: decision.expected_peak_mb,
                        label,
                    })
                    .send()
                    .await;

                let ok = match resp {
                    Ok(r) if r.status().is_success() => r
                        .json::<AdmitResponse>()
                        .await
                        .map(|a| a.admitted)
                        .unwrap_or(false),
                    _ => false,
                };

                if !ok {
                    warn!(worker = %wname, ticket = %ticket_id, "admission hook rejected worker");
                    if let Some(c) = decision.candidates.iter_mut().find(|c| c.worker == *wname) {
                        c.eligible = false;
                        c.can_run_now = false;
                        c.reject_reason = Some("admission hook rejected or timed out".to_string());
                    }
                    continue;
                }
                admitted = true;
            }
            selected = Some(wname.clone());
            break;
        }

        if let Some(w) = selected {
            chosen_worker = w;
        } else {
            chosen_worker = req.client_worker.clone();
            reason = "all eligible workers rejected by admission hook; falling back to local"
                .to_string();
        }
    }

    let local = chosen_worker == req.client_worker;
    let chosen_cand = decision
        .candidates
        .iter()
        .find(|c| c.worker == chosen_worker);
    let warm = chosen_cand.map(|c| c.warm).unwrap_or(false);
    let expected_duration_secs = chosen_cand
        .map(|c| c.duration_secs)
        .unwrap_or(kind_cfg.default_duration_secs);
    let worker_url = snapshots
        .iter()
        .find(|s| s.name == chosen_worker)
        .and_then(|s| s.url.clone());

    let expires_at = now + state.config.ticket_ttl_secs as i64;

    state
        .store
        .insert_placement(&NewPlacement {
            id: &ticket_id,
            tenant: &tenant_cfg.name,
            kind: &req.kind,
            key_hash: &key_hash,
            repo: &req.key.repo,
            tasks: &req.key.tasks,
            dir: &req.dir,
            workspace_hash: &ws_hash,
            client_worker: &req.client_worker,
            chosen_worker: &chosen_worker,
            local,
            policy: state.config.policy,
            reason: &reason,
            warm,
            expected_peak_mb: decision.expected_peak_mb,
            expected_duration_secs,
            candidates: &decision.candidates,
            created_at: now,
        })
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    {
        let mut tickets = state.active_tickets.write().await;
        let mut tokens = state.job_tokens.write().await;
        tokens.insert(job_token.clone(), ticket_id.clone());
        tickets.insert(
            ticket_id.clone(),
            ActiveTicketRecord {
                ticket_id: ticket_id.clone(),
                tenant: tenant_cfg.name.clone(),
                worker: chosen_worker.clone(),
                local,
                reason: reason.clone(),
                worker_url: worker_url.clone(),
                job_token: job_token.clone(),
                workspace_hash: ws_hash.clone(),
                expected_peak_mb: decision.expected_peak_mb,
                expected_duration_secs,
                warm,
                admitted,
                created_at: now,
                expires_at,
            },
        );
    }

    info!(
        ticket = %ticket_id,
        tenant = %tenant_cfg.name,
        kind = %req.kind,
        worker = %chosen_worker,
        local,
        policy = state.config.policy.as_str(),
        reason = %reason,
        "placement created"
    );

    Ok(Json(PlacementResponse {
        worker: chosen_worker,
        ticket: ticket_id,
        local,
        reason,
        worker_url,
        job_token: Some(job_token),
        workspace_hash: ws_hash,
        expected_peak_mb: decision.expected_peak_mb,
        warm,
    }))
}

async fn get_ticket(
    State(state): State<Arc<CoordinatorState>>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
) -> Result<Json<PlacementResponse>, StatusCode> {
    let Some(tenant_cfg) = state.authenticate_tenant(&headers) else {
        return Err(StatusCode::UNAUTHORIZED);
    };
    let now = now_epoch();
    state.reap_expired_tickets(now).await;

    let tickets = state.active_tickets.read().await;
    let Some(t) = tickets.get(&id) else {
        return Err(StatusCode::NOT_FOUND);
    };
    if t.tenant != tenant_cfg.name {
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
    }))
}

async fn renew_ticket(
    State(state): State<Arc<CoordinatorState>>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
) -> Result<Json<TicketRenewResponse>, StatusCode> {
    let Some(tenant_cfg) = state.authenticate_tenant(&headers) else {
        return Err(StatusCode::UNAUTHORIZED);
    };

    let now = now_epoch();
    state.reap_expired_tickets(now).await;

    let mut tickets = state.active_tickets.write().await;
    let Some(t) = tickets.get_mut(&id) else {
        return Err(StatusCode::NOT_FOUND);
    };
    if t.tenant != tenant_cfg.name {
        return Err(StatusCode::NOT_FOUND);
    }
    t.expires_at = now + state.config.ticket_ttl_secs as i64;
    Ok(Json(TicketRenewResponse {
        ticket: id,
        expires_at: t.expires_at,
    }))
}

async fn finish_ticket(
    State(state): State<Arc<CoordinatorState>>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
    body: Option<Json<TicketFinishRequest>>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    let Some(tenant_cfg) = state.authenticate_tenant(&headers) else {
        return Err(StatusCode::UNAUTHORIZED);
    };

    let removed = {
        let mut tickets = state.active_tickets.write().await;
        let mut tokens = state.job_tokens.write().await;
        match tickets.get(&id) {
            Some(t) if t.tenant == tenant_cfg.name => {
                let rec = tickets.remove(&id).unwrap();
                tokens.remove(&rec.job_token);
                Some(rec)
            }
            _ => None,
        }
    };

    let now = now_epoch();
    if let Some(rec) = &removed
        && rec.admitted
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
            info!(
                ticket = %id,
                tenant = %tenant_cfg.name,
                exit = req.exit,
                seconds = req.seconds,
                peak_mb = req.peak_mb,
                "ticket finished"
            );
        }
        None => {
            if removed.is_none() {
                return Err(StatusCode::NOT_FOUND);
            }
            let _ = state.store.mark_placement_status(&id, "cancelled", now);
        }
    }

    Ok(Json(serde_json::json!({ "ok": true })))
}

async fn get_status(
    State(state): State<Arc<CoordinatorState>>,
    headers: HeaderMap,
) -> Result<Json<StatusResponse>, StatusCode> {
    let Some(tenant_cfg) = state.authenticate_tenant(&headers) else {
        return Err(StatusCode::UNAUTHORIZED);
    };

    let now = now_epoch();
    state.reap_expired_tickets(now).await;

    let timeout = state.config.worker_timeout_secs as i64;
    let workers = {
        let live = state.live_workers.read().await;
        let mut out = Vec::new();
        for wcfg in state
            .config
            .workers
            .iter()
            .filter(|w| w.tenant == tenant_cfg.name)
        {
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
                    running_jobs: lr.running_jobs.clone(),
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
            .filter(|t| t.tenant == tenant_cfg.name)
            .count()
    };

    let recent_placements = state
        .store
        .list_placements(&tenant_cfg.name, 0, 20)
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
    let Some(tenant_cfg) = state.authenticate_tenant(&headers) else {
        return Err(StatusCode::UNAUTHORIZED);
    };

    let days = q.days.unwrap_or(7);
    let now = now_epoch();
    let since = now.saturating_sub((days as i64).saturating_mul(86_400));

    let placements = state
        .store
        .list_placements(&tenant_cfg.name, since, 500)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(Json(PlacementsHistoryResponse {
        tenant: tenant_cfg.name.clone(),
        days,
        placements,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::JobKey;
    use crate::security::hash_token;

    fn test_config() -> CoordinatorConfig {
        CoordinatorConfig {
            ticket_ttl_secs: 60,
            tenants: vec![
                TenantConfig {
                    name: "alice".to_string(),
                    token_hash: hash_token("alice-secret"),
                    client_uid: None,
                },
                TenantConfig {
                    name: "bob".to_string(),
                    token_hash: hash_token("bob-secret"),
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
                },
            ],
            ..Default::default()
        }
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
}
