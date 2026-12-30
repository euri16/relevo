use std::collections::HashMap;

use serde::{Deserialize, Serialize};

use crate::config::PlacementPolicy;

/// Stable key identifying a build workload for EWMA learning.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct JobKey {
    pub repo: String,
    pub tasks: Vec<String>,
}

impl JobKey {
    pub fn hash_hex(&self, kind: &str) -> String {
        let mut hasher = blake3::Hasher::new();
        hasher.update(kind.as_bytes());
        hasher.update(b"\0");
        hasher.update(self.repo.as_bytes());
        for t in &self.tasks {
            hasher.update(b"\0");
            hasher.update(t.as_bytes());
        }
        hasher.finalize().to_hex()[..32].to_string()
    }
}

/// Request sent to `POST /v1/placements`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlacementRequest {
    pub kind: String,
    pub key: JobKey,
    pub dir: String,
    pub client_worker: String,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub dir_size_bytes: Option<u64>,
    #[serde(default)]
    pub where_override: Option<String>,
    /// Why the client itself keeps the job on its own worker: something the job needs is
    /// not sent to workers, or its remote path just failed. Sent with `where_override`
    /// `local` and recorded as the placement's reason.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_reason: Option<String>,
}

/// Response returned from `POST /v1/placements`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlacementResponse {
    pub worker: String,
    pub ticket: String,
    pub local: bool,
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_token: Option<String>,
    #[serde(default)]
    pub workspace_hash: String,
    #[serde(default)]
    pub expected_peak_mb: u64,
    #[serde(default)]
    pub warm: bool,
    #[serde(default)]
    pub wait_secs: f64,
}

/// Evaluation of a single candidate worker during placement.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CandidateEval {
    pub worker: String,
    pub priority: i32,
    pub last_resort: bool,
    pub eligible: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reject_reason: Option<String>,
    pub can_run_now: bool,
    pub warm: bool,
    pub wait_secs: f64,
    pub upload_secs: f64,
    pub duration_secs: f64,
    pub contention: f64,
    pub finish_secs: f64,
}

/// Request sent to `DELETE /v1/tickets/<id>`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TicketFinishRequest {
    pub exit: i32,
    pub seconds: f64,
    pub peak_mb: u64,
    #[serde(default)]
    pub upload_seconds: Option<f64>,
    /// The kernel OOM-killed the job on its worker, whatever limit ran out, or the worker
    /// ended it because its machine was running out of memory.
    #[serde(default)]
    pub oom_killed: bool,
    /// The kill came from the job's own memory cap; `peak_mb` is then at least that cap,
    /// and the coordinator raises the learned peak to it.
    #[serde(default)]
    pub cap_killed: bool,
    /// A local job was killed at the limit of the unit `isolate_command` gave it, so its
    /// turn was too small. The coordinator raises the learned peak well past it.
    #[serde(default)]
    pub outgrew_unit: bool,
}

/// Response for `POST /v1/tickets/<id>/renew`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TicketRenewResponse {
    pub ticket: String,
    pub expires_at: i64,
}

/// Running job metrics reported in worker heartbeats.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunningJobInfo {
    pub job_id: String,
    pub ticket_id: String,
    pub workspace_hash: String,
    pub live_mb: u64,
    pub started_at: i64,
}

/// Live build daemon count reported by a worker.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LiveDaemonInfo {
    pub kind: String,
    pub count: usize,
}

/// Heartbeat sent every 5 s by a worker to `POST /v1/workers/heartbeat`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerHeartbeat {
    pub name: String,
    pub tenant: String,
    pub url: String,
    pub free_mb: u64,
    pub total_mb: u64,
    pub cores: usize,
    pub load_1m: f64,
    pub max_jobs: usize,
    pub has_admission_hook: bool,
    #[serde(default)]
    pub admit_token: Option<String>,
    #[serde(default)]
    pub running_jobs: Vec<RunningJobInfo>,
    #[serde(default)]
    pub warm_workspaces: Vec<String>,
    #[serde(default)]
    pub live_daemons: Vec<LiveDaemonInfo>,
    #[serde(default)]
    pub user_uid: Option<u32>,
}

/// Request from worker to coordinator to verify an ephemeral per-job token.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerifyJobTokenRequest {
    pub job_token: String,
}

/// Response from coordinator for job token verification.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerifyJobTokenResponse {
    pub valid: bool,
    pub ticket_id: String,
    pub tenant: String,
    pub workspace_hash: String,
    pub expected_peak_mb: u64,
    #[serde(default)]
    pub expires_at: i64,
}

/// Coordinator-to-worker admission hook acquisition request.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdmitRequest {
    pub ticket_id: String,
    pub memory_mb: u64,
    pub label: String,
    /// The job's kind, from which the worker knows the memory cap it will give the job.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// How long the hook may wait for a turn. `None` is the short check of a remote
    /// placement (`admission_timeout_secs`); `Some` is a local job waiting its turn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait_secs: Option<u64>,
    /// Keep the lease until it is released, instead of dropping it when no job starts on
    /// this worker (local jobs run on the client, not through the worker).
    #[serde(default)]
    pub hold: bool,
}

/// How an admission request ended.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AdmissionOutcome {
    /// The hook granted a lease.
    Admitted,
    /// The hook refused or failed.
    Rejected,
    /// The hook did not answer within its wait.
    TimedOut,
    /// The request was withdrawn (ticket finished or expired) before the hook answered.
    Cancelled,
    /// The worker has no admission hook, so there is nothing to wait for.
    NoHook,
    /// The worker that should admit the job is not reachable or not known.
    Unavailable,
    /// The turn has not come yet; ask again.
    Waiting,
    /// The hook admitted the job, but the worker did not keep the lease for it (a worker
    /// that predates held leases treats every admit as a short check), so the job runs
    /// without a held turn.
    NotHeld,
}

impl AdmissionOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Admitted => "admitted",
            Self::Rejected => "rejected",
            Self::TimedOut => "timed_out",
            Self::Cancelled => "cancelled",
            Self::NoHook => "no_hook",
            Self::Unavailable => "unavailable",
            Self::Waiting => "waiting",
            Self::NotHeld => "not_held",
        }
    }

    /// Whether the job may run with the memory it reserved.
    pub fn grants(self) -> bool {
        matches!(self, Self::Admitted | Self::NoHook | Self::NotHeld)
    }
}

/// Worker response to `/v1/admit`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdmitResponse {
    pub admitted: bool,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<AdmissionOutcome>,
    /// The worker keeps the lease until it is released (the request asked to `hold` and
    /// was admitted). Absent from older workers, which only ever run a short check.
    #[serde(default)]
    pub held: bool,
}

/// Request to `POST /v1/tickets/{id}/admit`: take the job's memory turn on the worker it
/// was placed on (the client's own worker for a local placement). The first request
/// starts the wait, of up to `wait_secs`; each request answers within
/// `answer_within_secs` with the outcome or `waiting`, and the client asks again.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TicketAdmitRequest {
    #[serde(default)]
    pub wait_secs: Option<u64>,
    #[serde(default)]
    pub answer_within_secs: Option<u64>,
}

/// Response to `POST /v1/tickets/{id}/admit`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TicketAdmitResponse {
    pub worker: String,
    pub outcome: AdmissionOutcome,
    #[serde(default)]
    pub reason: Option<String>,
    /// Seconds spent waiting for the turn.
    #[serde(default)]
    pub waited_secs: f64,
}

/// File entry in a sync manifest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManifestEntry {
    pub path: String,
    pub size: u64,
    pub mtime: i64,
    pub mode: u32,
    pub blake3: String,
}

/// Request sent to `POST /v1/workspaces/<hash>/manifest`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ManifestRequest {
    pub files: Vec<ManifestEntry>,
    #[serde(default)]
    pub excludes: Vec<String>,
}

/// Response returned from `POST /v1/workspaces/<hash>/manifest`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ManifestResponse {
    pub needed: Vec<String>,
    pub deleted: usize,
}

/// Request sent to `POST /v1/workspaces/<hash>/fetch-manifest`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FetchManifestRequest {
    pub globs: Vec<String>,
    #[serde(default)]
    pub local_files: Vec<ManifestEntry>,
}

/// Response returned from `POST /v1/workspaces/<hash>/fetch-manifest`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FetchManifestResponse {
    pub needed: Vec<String>,
    pub deleted: Vec<String>,
}

/// Request sent to `POST /v1/workspaces/<hash>/fetch-download`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FetchDownloadRequest {
    pub paths: Vec<String>,
}

/// Request sent to `POST /v1/jobs`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobStartRequest {
    pub ticket_id: String,
    pub workspace_hash: String,
    pub kind: String,
    pub command: Vec<String>,
    #[serde(default)]
    pub env: HashMap<String, String>,
}

/// NDJSON event streamed from `POST /v1/jobs` and `GET /v1/jobs/<id>/follow`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum JobStreamEvent {
    Started {
        job_id: String,
    },
    Waiting {
        message: String,
        position: usize,
    },
    Keepalive,
    Stdout {
        seq: u64,
        b64: String,
    },
    Stderr {
        seq: u64,
        b64: String,
    },
    Exit {
        seq: u64,
        code: i32,
        seconds: f64,
        peak_mb: u64,
        /// The kernel OOM-killed the job, whatever limit ran out.
        #[serde(default)]
        oom_killed: bool,
        /// The kill came from the job's own cap (`memory_cap_mb`), not from a limit
        /// above it or the machine running out of memory.
        #[serde(default)]
        cap_killed: bool,
        /// The job's `memory.max` in MB, when the worker capped it.
        #[serde(default)]
        memory_cap_mb: Option<u64>,
        /// The worker ended the job because its admission hook asked for the memory back:
        /// the machine was running out of it.
        #[serde(default)]
        evicted: bool,
    },
    Error {
        message: String,
    },
}

/// Worker summary returned in `GET /v1/status`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatusWorkerInfo {
    pub name: String,
    pub healthy: bool,
    pub free_mb: u64,
    pub total_mb: u64,
    pub cores: usize,
    pub load_1m: f64,
    pub max_jobs: usize,
    pub priority: i32,
    pub last_resort: bool,
    pub kinds: Vec<String>,
    pub max_job_mb: Option<u64>,
    pub running_jobs: Vec<RunningJobInfo>,
    pub warm_workspaces: usize,
    pub live_daemons: Vec<LiveDaemonInfo>,
    pub last_seen_secs_ago: i64,
}

/// Placement record stored in SQLite and returned by `GET /v1/placements` and `GET /v1/status`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlacementRecord {
    pub id: String,
    pub tenant: String,
    pub kind: String,
    pub repo: String,
    pub tasks: Vec<String>,
    pub dir: String,
    pub client_worker: String,
    pub chosen_worker: String,
    pub local: bool,
    pub policy: PlacementPolicy,
    pub reason: String,
    pub warm: bool,
    pub expected_peak_mb: u64,
    pub expected_duration_secs: f64,
    pub candidates: Vec<CandidateEval>,
    pub status: String,
    pub created_at: i64,
    pub finished_at: Option<i64>,
    pub exit_code: Option<i32>,
    pub actual_seconds: Option<f64>,
    pub actual_peak_mb: Option<u64>,
    pub actual_upload_seconds: Option<f64>,
    /// The kernel OOM-killed the job on its worker.
    #[serde(default)]
    pub oom_killed: bool,
    /// It was killed at its own memory cap.
    #[serde(default)]
    pub cap_killed: bool,
    /// How the job's admission turn went (`admitted after 12s`, `rejected`, `no_hook`...).
    #[serde(default)]
    pub admission: Option<String>,
    /// Why the worker could not start the job (`status` is then `failed`).
    #[serde(default)]
    pub failure: Option<String>,
}

/// Response returned by `GET /v1/status`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatusResponse {
    pub tenant: String,
    pub policy: PlacementPolicy,
    pub workers: Vec<StatusWorkerInfo>,
    pub active_tickets: usize,
    pub recent_placements: Vec<PlacementRecord>,
}

/// Response returned by `GET /v1/placements?days=N`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlacementsHistoryResponse {
    pub tenant: String,
    pub days: u64,
    pub placements: Vec<PlacementRecord>,
}

/// Single shard entry in `POST /v1/placements/batch`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BatchShardSpec {
    pub shard_id: String,
    pub key: JobKey,
    #[serde(default)]
    pub args: Vec<String>,
}

/// Request sent to `POST /v1/placements/batch` for distributed test sharding.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BatchPlacementRequest {
    pub kind: String,
    pub dir: String,
    pub client_worker: String,
    #[serde(default)]
    pub dir_size_bytes: Option<u64>,
    #[serde(default)]
    pub where_override: Option<String>,
    /// See [`PlacementRequest::local_reason`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local_reason: Option<String>,
    pub shards: Vec<BatchShardSpec>,
}

/// Placement result for one shard in a batch.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BatchShardPlacement {
    pub shard_id: String,
    pub placement: PlacementResponse,
}

/// Response returned from `POST /v1/placements/batch`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BatchPlacementResponse {
    pub shards: Vec<BatchShardPlacement>,
}

/// Sanitized tenant summary returned by `GET /v1/admin/config`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdminTenantSummary {
    pub name: String,
    pub client_key_count: usize,
    pub client_uid: Option<u32>,
    /// Client worker names that bound client keys are fixed to (no hashes).
    #[serde(default)]
    pub bound_client_workers: Vec<String>,
}

/// Sanitized worker summary returned by `GET /v1/admin/config`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdminWorkerSummary {
    pub name: String,
    pub tenant: String,
    pub speed: f64,
    pub max_jobs: usize,
    pub priority: i32,
    pub last_resort: bool,
    pub kinds: Vec<String>,
    pub max_job_mb: Option<u64>,
    pub machine: Option<String>,
    /// Pinned coordinator-side worker URL, when the coordinator config sets one.
    #[serde(default)]
    pub url: Option<String>,
    /// Pinned client-side worker URL, when the coordinator config sets one.
    #[serde(default)]
    pub client_url: Option<String>,
    /// Why it is paused, when it is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paused: Option<String>,
}

/// Request of `POST /v1/admin/pauses`: a worker, or a machine with all its workers.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdminPauseRequest {
    pub name: String,
    #[serde(default)]
    pub reason: Option<String>,
}

/// Response returned by `GET /v1/admin/config` (requires admin key).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdminConfigResponse {
    pub policy: PlacementPolicy,
    pub admin_key_count: usize,
    pub tenants: Vec<AdminTenantSummary>,
    pub workers: Vec<AdminWorkerSummary>,
}

/// Payload for adding or revoking a tenant client key hash via admin API.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdminTenantKeyRequest {
    pub token_hash: String,
    /// On add: bind the key to this client worker name. Ignored on revoke.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_worker: Option<String>,
}

/// Compute the deterministic workspace directory hash for `(client_worker, dir)`.
pub fn workspace_hash(client_worker: &str, dir: &str) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(client_worker.as_bytes());
    hasher.update(b"\0");
    hasher.update(dir.as_bytes());
    hasher.finalize().to_hex()[..32].to_string()
}
