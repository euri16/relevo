use std::collections::HashMap;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

/// Placement policy supported by the coordinator.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum PlacementPolicy {
    #[default]
    Fastest,
    Priority,
}

impl PlacementPolicy {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Fastest => "fastest",
            Self::Priority => "priority",
        }
    }
}

/// Simple built-in memory source name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum MemorySource {
    #[default]
    Machine,
    Cgroup,
    Container,
}

/// Detailed memory source table allowing optional paths or external commands.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum DetailedMemorySource {
    Machine,
    Cgroup {
        #[serde(default)]
        path: Option<PathBuf>,
    },
    Container {
        #[serde(default)]
        cgroup_path: Option<PathBuf>,
    },
    Command {
        command: Vec<String>,
        #[serde(default)]
        timeout_secs: Option<u64>,
    },
}

/// Configured memory source entry: either a simple name (`"machine"`, `"cgroup"`,
/// `"container"`) or a tagged table (such as `{ kind = "command", command = [...] }`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum MemorySourceSpec {
    Simple(MemorySource),
    Detailed(DetailedMemorySource),
}

impl From<MemorySource> for MemorySourceSpec {
    fn from(s: MemorySource) -> Self {
        Self::Simple(s)
    }
}

/// Configuration for a job kind (such as "gradle" or "default").
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KindConfig {
    #[serde(default = "default_duration_secs")]
    pub default_duration_secs: f64,
    #[serde(default = "default_cold_penalty_secs")]
    pub default_cold_penalty_secs: f64,
    #[serde(default = "default_peak_mb")]
    pub default_peak_mb: u64,
    #[serde(default)]
    pub has_daemon: bool,
    #[serde(default)]
    pub local_only: Vec<String>,
    #[serde(default)]
    pub excludes: Vec<String>,
    #[serde(default)]
    pub fetch: Vec<String>,
    /// Run a job of this kind again on the client, once and with a held memory turn, when a
    /// worker killed it at its memory cap. Only for kinds whose commands are safe to run
    /// twice, since the killed run already did part of its work.
    #[serde(default)]
    pub rerun_after_cap_kill: bool,
}

fn default_duration_secs() -> f64 {
    30.0
}

fn default_cold_penalty_secs() -> f64 {
    15.0
}

fn default_peak_mb() -> u64 {
    512
}

impl Default for KindConfig {
    fn default() -> Self {
        Self {
            default_duration_secs: default_duration_secs(),
            default_cold_penalty_secs: default_cold_penalty_secs(),
            default_peak_mb: default_peak_mb(),
            has_daemon: false,
            local_only: Vec::new(),
            excludes: default_generic_excludes(),
            fetch: Vec::new(),
            rerun_after_cap_kill: false,
        }
    }
}

pub fn default_generic_excludes() -> Vec<String> {
    vec![
        // The client carries its own self-contained `.git` (see `sync::GitWorkspace`),
        // which never holds these; excluding them also keeps what a build writes there
        // on a worker.
        ".git/logs/**".to_string(),
        ".git/hooks/**".to_string(),
        ".git/lfs/**".to_string(),
        ".git/modules/**".to_string(),
    ]
}

pub fn default_gradle_kind() -> KindConfig {
    KindConfig {
        default_duration_secs: 60.0,
        default_cold_penalty_secs: 25.0,
        default_peak_mb: 2048,
        has_daemon: true,
        local_only: vec![
            "install*".to_string(),
            "uninstall*".to_string(),
            "connected*".to_string(),
            "device*".to_string(),
            "run".to_string(),
            "bootRun".to_string(),
        ],
        excludes: vec![
            "build/**".to_string(),
            "**/build/**".to_string(),
            ".gradle/**".to_string(),
            "**/.gradle/**".to_string(),
            ".idea/**".to_string(),
            "local.properties".to_string(),
            ".git/logs/**".to_string(),
            ".git/hooks/**".to_string(),
            ".git/lfs/**".to_string(),
            ".git/modules/**".to_string(),
        ],
        fetch: vec![
            "**/build/outputs/**".to_string(),
            "**/build/reports/**".to_string(),
            "**/build/test-results/**".to_string(),
            "build/outputs/**".to_string(),
            "build/reports/**".to_string(),
            "build/test-results/**".to_string(),
        ],
        // A Gradle build is safe to run twice: its tasks are incremental and idempotent.
        rerun_after_cap_kill: true,
    }
}

pub fn default_kinds() -> HashMap<String, KindConfig> {
    let mut map = HashMap::new();
    map.insert("default".to_string(), KindConfig::default());
    map.insert("gradle".to_string(), default_gradle_kind());
    map
}

/// Partial kind overrides used during TOML parsing so overriding one field (such as
/// `default_peak_mb`) on a built-in kind like `gradle` preserves default `excludes`,
/// `local_only`, `fetch`, `has_daemon` and `rerun_after_cap_kill`.
#[derive(Debug, Clone, Default, Deserialize)]
struct PartialKindConfig {
    default_duration_secs: Option<f64>,
    default_cold_penalty_secs: Option<f64>,
    default_peak_mb: Option<u64>,
    has_daemon: Option<bool>,
    local_only: Option<Vec<String>>,
    excludes: Option<Vec<String>>,
    fetch: Option<Vec<String>>,
    rerun_after_cap_kill: Option<bool>,
}

impl PartialKindConfig {
    fn merge_into(self, mut base: KindConfig) -> KindConfig {
        if let Some(v) = self.default_duration_secs {
            base.default_duration_secs = v;
        }
        if let Some(v) = self.default_cold_penalty_secs {
            base.default_cold_penalty_secs = v;
        }
        if let Some(v) = self.default_peak_mb {
            base.default_peak_mb = v;
        }
        if let Some(v) = self.has_daemon {
            base.has_daemon = v;
        }
        if let Some(v) = self.local_only {
            base.local_only = v;
        }
        if let Some(v) = self.excludes {
            base.excludes = v;
        }
        if let Some(v) = self.fetch {
            base.fetch = v;
        }
        if let Some(v) = self.rerun_after_cap_kill {
            base.rerun_after_cap_kill = v;
        }
        base
    }
}

fn deserialize_kinds<'de, D>(
    deserializer: D,
) -> std::result::Result<HashMap<String, KindConfig>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let partials = HashMap::<String, PartialKindConfig>::deserialize(deserializer)?;
    let mut map = default_kinds();
    for (name, partial) in partials {
        let base = map.remove(&name).unwrap_or_default();
        map.insert(name, partial.merge_into(base));
    }
    Ok(map)
}

/// Tenant entry configured on the coordinator. Only token hashes are stored.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TenantConfig {
    pub name: String,
    #[serde(default)]
    pub token_hash: String,
    /// Client keys that may declare any `client_worker` name.
    #[serde(default)]
    pub client_token_hashes: Vec<String>,
    /// Client keys with their own settings (`[[tenants.clients]]`), such as a fixed
    /// `client_worker`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub clients: Vec<TenantClientKey>,
    #[serde(default)]
    pub client_uid: Option<u32>,
}

/// One tenant client key declared under `[[tenants.clients]]`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TenantClientKey {
    pub token_hash: String,
    /// When set, placements made with this key always come from this client worker: a
    /// request that declares another `client_worker` is refused with `403`.
    #[serde(default)]
    pub client_worker: Option<String>,
}

/// What a client token is allowed to do within its tenant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientKeyMatch {
    /// The client worker this key is bound to, if any.
    pub client_worker: Option<String>,
}

impl TenantConfig {
    /// Match `token` against this tenant's client keys. A key listed both bound and
    /// unbound counts as bound, so a binding can never be bypassed.
    pub fn match_client_token(&self, token: &str) -> Option<ClientKeyMatch> {
        let verify = |h: &str| !h.is_empty() && crate::security::verify_token(token, h);
        if let Some(c) = self.clients.iter().find(|c| verify(&c.token_hash)) {
            return Some(ClientKeyMatch {
                client_worker: c
                    .client_worker
                    .as_deref()
                    .map(str::trim)
                    .filter(|w| !w.is_empty())
                    .map(str::to_string),
            });
        }
        if verify(&self.token_hash) || self.client_token_hashes.iter().any(|h| verify(h)) {
            return Some(ClientKeyMatch {
                client_worker: None,
            });
        }
        None
    }

    pub fn matches_client_token(&self, token: &str) -> bool {
        self.match_client_token(token).is_some()
    }

    pub fn key_count(&self) -> usize {
        usize::from(!self.token_hash.is_empty())
            + self.client_token_hashes.len()
            + self.clients.len()
    }

    /// Whether `hash` is already one of this tenant's client keys, bound or not.
    pub fn has_key_hash(&self, hash: &str) -> bool {
        self.token_hash == hash
            || self.client_token_hashes.iter().any(|h| h == hash)
            || self.clients.iter().any(|c| c.token_hash == hash)
    }
}

/// Worker entry configured on the coordinator. Only the token hash is stored.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CoordinatorWorkerConfig {
    pub name: String,
    pub tenant: String,
    pub token_hash: String,
    #[serde(default = "default_speed")]
    pub speed: f64,
    #[serde(default = "default_max_jobs")]
    pub max_jobs: usize,
    #[serde(default = "default_priority")]
    pub priority: i32,
    #[serde(default)]
    pub last_resort: bool,
    #[serde(default)]
    pub kinds: Vec<String>,
    #[serde(default)]
    pub max_job_mb: Option<u64>,
    /// Optional physical machine identifier shared across tenants running on the same host.
    /// Defaults to the host extracted from the worker's URL.
    #[serde(default)]
    pub machine: Option<String>,
    /// Pinned URL the coordinator itself uses to reach the worker (`url` or
    /// `advertise_url`), for admission calls. When set, the URL in heartbeats is ignored.
    /// Set it whenever jobs run as the worker's OS user, since a job could read the worker
    /// token and heartbeat a URL it controls.
    #[serde(
        default,
        alias = "advertise_url",
        skip_serializing_if = "Option::is_none"
    )]
    pub url: Option<String>,
    /// Pinned URL the coordinator hands to clients in placements and ticket lookups, for
    /// uploads, jobs and fetches. Defaults to `url`. Clients reach it through the
    /// `HTTP_PROXY`/`HTTPS_PROXY` of their environment when one is set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_url: Option<String>,
}

impl CoordinatorWorkerConfig {
    /// Check fields an operator can get wrong in a way that would only show at runtime.
    pub fn validate(&self) -> Result<()> {
        for (field, value) in [("url", &self.url), ("client_url", &self.client_url)] {
            if let Some(url) = value {
                let u = url.trim();
                if !(u.starts_with("http://") || u.starts_with("https://")) || u.len() <= 8 {
                    anyhow::bail!(
                        "worker {}/{}: {field} must be an http:// or https:// URL, got {url:?}",
                        self.tenant,
                        self.name
                    );
                }
            }
        }
        Ok(())
    }

    /// The pinned coordinator-side URL without a trailing slash, if one is configured.
    pub fn pinned_url(&self) -> Option<String> {
        clean_url(self.url.as_deref())
    }

    /// The pinned client-side URL without a trailing slash, if one is configured.
    pub fn pinned_client_url(&self) -> Option<String> {
        clean_url(self.client_url.as_deref())
    }
}

fn clean_url(raw: Option<&str>) -> Option<String> {
    raw.map(|u| u.trim().trim_end_matches('/').to_string())
        .filter(|u| !u.is_empty())
}

fn default_speed() -> f64 {
    1.0
}

fn default_max_jobs() -> usize {
    2
}

fn default_priority() -> i32 {
    100
}

/// Coordinator configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CoordinatorConfig {
    #[serde(default = "default_coordinator_bind")]
    pub bind: String,
    #[serde(default = "default_db_path")]
    pub db_path: PathBuf,
    #[serde(default)]
    pub policy: PlacementPolicy,
    #[serde(default = "default_alpha")]
    pub alpha: f64,
    #[serde(default = "default_ewma_alpha")]
    pub ewma_alpha: f64,
    #[serde(default = "default_memory_margin_mb")]
    pub memory_margin_mb: u64,
    #[serde(default = "default_peak_margin_ratio")]
    pub peak_margin_ratio: f64,
    #[serde(default = "default_ticket_ttl_secs")]
    pub ticket_ttl_secs: u64,
    #[serde(default = "default_worker_timeout_secs")]
    pub worker_timeout_secs: u64,
    #[serde(default = "default_upload_bytes_per_sec")]
    pub default_upload_bytes_per_sec: f64,
    #[serde(default = "default_upload_overhead_secs")]
    pub default_upload_overhead_secs: f64,
    #[serde(default = "default_admission_timeout_secs")]
    pub admission_timeout_secs: u64,
    /// Longest a local job may wait for its memory turn on its own worker
    /// (`POST /v1/tickets/{id}/admit`); longer client requests are cut to this.
    #[serde(default = "default_admission_max_wait_secs")]
    pub admission_max_wait_secs: u64,
    #[serde(default)]
    pub cache_dir: Option<PathBuf>,
    #[serde(default = "default_max_cache_gb")]
    pub max_cache_gb: u64,
    #[serde(default)]
    pub max_cache_bytes: Option<u64>,
    #[serde(default)]
    pub tls_cert: Option<PathBuf>,
    #[serde(default)]
    pub tls_key: Option<PathBuf>,
    #[serde(default)]
    pub tls_ca_cert: Option<PathBuf>,
    #[serde(default = "default_kinds", deserialize_with = "deserialize_kinds")]
    pub kinds: HashMap<String, KindConfig>,
    #[serde(default)]
    pub admin_token_hashes: Vec<String>,
    /// Keys that may only scrape `GET /metrics` (for Prometheus). Admin keys work too.
    #[serde(default)]
    pub metrics_token_hashes: Vec<String>,
    #[serde(default)]
    pub tenants: Vec<TenantConfig>,
    #[serde(default)]
    pub workers: Vec<CoordinatorWorkerConfig>,
}

fn default_coordinator_bind() -> String {
    "127.0.0.1:7420".to_string()
}

fn default_db_path() -> PathBuf {
    PathBuf::from("relevo.db")
}

fn default_alpha() -> f64 {
    1.0
}

fn default_ewma_alpha() -> f64 {
    0.3
}

fn default_memory_margin_mb() -> u64 {
    512
}

fn default_peak_margin_ratio() -> f64 {
    1.15
}

fn default_ticket_ttl_secs() -> u64 {
    60
}

fn default_worker_timeout_secs() -> u64 {
    15
}

fn default_upload_bytes_per_sec() -> f64 {
    50.0 * 1024.0 * 1024.0
}

fn default_upload_overhead_secs() -> f64 {
    0.5
}

fn default_admission_timeout_secs() -> u64 {
    10
}

fn default_admission_max_wait_secs() -> u64 {
    3600
}

fn default_admission_wait_secs() -> u64 {
    1800
}

fn default_max_cache_gb() -> u64 {
    10
}

impl Default for CoordinatorConfig {
    fn default() -> Self {
        Self {
            bind: default_coordinator_bind(),
            db_path: default_db_path(),
            policy: PlacementPolicy::Fastest,
            alpha: default_alpha(),
            ewma_alpha: default_ewma_alpha(),
            memory_margin_mb: default_memory_margin_mb(),
            peak_margin_ratio: default_peak_margin_ratio(),
            ticket_ttl_secs: default_ticket_ttl_secs(),
            worker_timeout_secs: default_worker_timeout_secs(),
            default_upload_bytes_per_sec: default_upload_bytes_per_sec(),
            default_upload_overhead_secs: default_upload_overhead_secs(),
            admission_timeout_secs: default_admission_timeout_secs(),
            admission_max_wait_secs: default_admission_max_wait_secs(),
            cache_dir: None,
            max_cache_gb: default_max_cache_gb(),
            max_cache_bytes: None,
            tls_cert: None,
            tls_key: None,
            tls_ca_cert: None,
            kinds: default_kinds(),
            admin_token_hashes: Vec::new(),
            metrics_token_hashes: Vec::new(),
            tenants: Vec::new(),
            workers: Vec::new(),
        }
    }
}

impl CoordinatorConfig {
    pub fn load(path: Option<&Path>) -> Result<Self> {
        let mut cfg = match path {
            Some(p) => {
                let raw = std::fs::read_to_string(p).with_context(|| {
                    format!("failed to read coordinator config {}", p.display())
                })?;
                toml::from_str::<Self>(&raw).with_context(|| {
                    format!("failed to parse coordinator config {}", p.display())
                })?
            }
            None => Self::default(),
        };
        // Ensure built-in default kinds exist unless explicitly defined.
        for (k, v) in default_kinds() {
            cfg.kinds.entry(k).or_insert(v);
        }
        cfg.apply_env();
        Ok(cfg)
    }

    pub fn apply_env(&mut self) {
        if let Ok(v) = std::env::var("RELEVO_COORDINATOR_BIND") {
            self.bind = v;
        }
        if let Ok(v) = std::env::var("RELEVO_DB_PATH") {
            self.db_path = PathBuf::from(v);
        }
        if let Ok(v) = std::env::var("RELEVO_POLICY") {
            match v.to_lowercase().as_str() {
                "fastest" => self.policy = PlacementPolicy::Fastest,
                "priority" => self.policy = PlacementPolicy::Priority,
                _ => {}
            }
        }
        if let Ok(v) = std::env::var("RELEVO_ALPHA")
            && let Ok(parsed) = v.parse()
        {
            self.alpha = parsed;
        }
        if let Ok(v) = std::env::var("RELEVO_EWMA_ALPHA")
            && let Ok(parsed) = v.parse()
        {
            self.ewma_alpha = parsed;
        }
        if let Ok(v) = std::env::var("RELEVO_MEMORY_MARGIN_MB")
            && let Ok(parsed) = v.parse()
        {
            self.memory_margin_mb = parsed;
        }
        if let Ok(v) = std::env::var("RELEVO_TICKET_TTL_SECS")
            && let Ok(parsed) = v.parse()
        {
            self.ticket_ttl_secs = parsed;
        }
        if let Ok(v) = std::env::var("RELEVO_WORKER_TIMEOUT_SECS")
            && let Ok(parsed) = v.parse()
        {
            self.worker_timeout_secs = parsed;
        }
        if let Ok(v) = std::env::var("RELEVO_CACHE_DIR") {
            self.cache_dir = if v.is_empty() {
                None
            } else {
                Some(PathBuf::from(v))
            };
        }
        if let Ok(v) = std::env::var("RELEVO_MAX_CACHE_GB")
            && let Ok(parsed) = v.parse()
        {
            self.max_cache_gb = parsed;
        }
        if let Ok(v) = std::env::var("RELEVO_TLS_CERT")
            && !v.is_empty()
        {
            self.tls_cert = Some(PathBuf::from(v));
        }
        if let Ok(v) = std::env::var("RELEVO_TLS_KEY")
            && !v.is_empty()
        {
            self.tls_key = Some(PathBuf::from(v));
        }
        if let Ok(v) = std::env::var("RELEVO_TLS_CA_CERT")
            && !v.is_empty()
        {
            self.tls_ca_cert = Some(PathBuf::from(v));
        }
        if let Ok(v) = std::env::var("RELEVO_ADMIN_TOKEN_HASH") {
            append_hash_list(&mut self.admin_token_hashes, &v);
        }
        if let Ok(v) = std::env::var("RELEVO_METRICS_TOKEN_HASH") {
            append_hash_list(&mut self.metrics_token_hashes, &v);
        }
    }

    pub fn effective_max_cache_bytes(&self) -> u64 {
        self.max_cache_bytes
            .unwrap_or_else(|| self.max_cache_gb.saturating_mul(1024 * 1024 * 1024))
    }

    pub fn kind_config(&self, kind: &str) -> KindConfig {
        self.kinds
            .get(kind)
            .cloned()
            .or_else(|| self.kinds.get("default").cloned())
            .unwrap_or_default()
    }
}

/// Append each comma-separated hash in `raw` to `list`, skipping blanks and duplicates.
fn append_hash_list(list: &mut Vec<String>, raw: &str) {
    for part in raw.split(',') {
        let h = part.trim();
        if !h.is_empty() && !list.iter().any(|x| x == h) {
            list.push(h.to_string());
        }
    }
}

/// Worker daemon configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerConfig {
    pub name: String,
    pub tenant: String,
    pub coordinator_url: String,
    #[serde(default)]
    pub token: String,
    #[serde(default = "default_worker_bind")]
    pub bind: String,
    #[serde(default)]
    pub advertise_url: Option<String>,
    #[serde(default = "default_worker_data_dir")]
    pub data_dir: PathBuf,
    #[serde(default)]
    pub memory_source: Option<MemorySource>,
    #[serde(default)]
    pub memory_sources: Vec<MemorySourceSpec>,
    #[serde(default = "default_memory_command_timeout_secs")]
    pub memory_command_timeout_secs: u64,
    #[serde(default)]
    pub cgroup_path: Option<PathBuf>,
    #[serde(default = "default_max_jobs")]
    pub max_jobs: usize,
    #[serde(default = "default_heartbeat_secs")]
    pub heartbeat_interval_secs: u64,
    #[serde(default = "default_disconnect_grace_secs")]
    pub disconnect_grace_secs: u64,
    #[serde(default = "default_queue_wait_secs")]
    pub queue_wait_secs: u64,
    #[serde(default = "default_workspace_ttl_days")]
    pub workspace_ttl_days: u64,
    #[serde(default = "default_min_free_gb")]
    pub min_free_gb: u64,
    #[serde(default)]
    pub admission_hook: Option<String>,
    #[serde(default = "default_admission_timeout_secs")]
    pub admission_timeout_secs: u64,
    #[serde(default)]
    pub enable_build_cache: bool,
    #[serde(default)]
    pub tls_cert: Option<PathBuf>,
    #[serde(default)]
    pub tls_key: Option<PathBuf>,
    #[serde(default)]
    pub tls_ca_cert: Option<PathBuf>,
    #[serde(default)]
    pub job_env: HashMap<String, String>,
    /// Run each job in its own memory-capped cgroup when the worker's cgroup is
    /// delegated (systemd `Delegate=yes`). Off by default; without delegation it does
    /// nothing. The cap guards against accidents, not against the job, which runs as
    /// the worker's user.
    #[serde(default)]
    pub job_cgroups: bool,
    /// Whether processes a job leaves behind (warm build daemons) may outlive it. When
    /// false, everything left in the job's cgroup is killed when the job ends (without job
    /// cgroups, its process group). On by default.
    #[serde(default = "default_true")]
    pub keep_daemons: bool,
    /// A job's `memory.max` is its reserved peak times `1 + job_memory_margin`, and never
    /// below its kind's floor (`job_memory_floor_mb`).
    #[serde(default = "default_job_memory_margin")]
    pub job_memory_margin: f64,
    /// The lowest cap in MB per job kind. A kind not listed uses its built-in floor
    /// (Gradle: 8000), then the `default` entry, then 1024.
    #[serde(default)]
    pub job_memory_floor_mb: HashMap<String, u64>,
}

fn default_job_memory_margin() -> f64 {
    0.5
}

/// The built-in cap floor of a job kind, in MB, when `job_memory_floor_mb` does not set it.
fn builtin_job_memory_floor_mb(kind: &str) -> Option<u64> {
    match kind {
        "gradle" => Some(8000),
        _ => None,
    }
}

/// The cap floor of a kind that neither `job_memory_floor_mb` nor the built-in floors set.
const DEFAULT_JOB_MEMORY_FLOOR_MB: u64 = 1024;

fn default_worker_bind() -> String {
    "127.0.0.1:7421".to_string()
}

fn default_worker_data_dir() -> PathBuf {
    PathBuf::from("./relevo-worker-data")
}

fn default_heartbeat_secs() -> u64 {
    5
}

fn default_disconnect_grace_secs() -> u64 {
    30
}

fn default_queue_wait_secs() -> u64 {
    300
}

fn default_workspace_ttl_days() -> u64 {
    7
}

fn default_min_free_gb() -> u64 {
    5
}

fn default_memory_command_timeout_secs() -> u64 {
    5
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            name: hostname_or_default(),
            tenant: "default".to_string(),
            coordinator_url: "http://127.0.0.1:7420".to_string(),
            token: String::new(),
            bind: default_worker_bind(),
            advertise_url: None,
            data_dir: default_worker_data_dir(),
            memory_source: None,
            memory_sources: Vec::new(),
            memory_command_timeout_secs: default_memory_command_timeout_secs(),
            cgroup_path: None,
            max_jobs: default_max_jobs(),
            heartbeat_interval_secs: default_heartbeat_secs(),
            disconnect_grace_secs: default_disconnect_grace_secs(),
            queue_wait_secs: default_queue_wait_secs(),
            workspace_ttl_days: default_workspace_ttl_days(),
            min_free_gb: default_min_free_gb(),
            admission_hook: None,
            admission_timeout_secs: default_admission_timeout_secs(),
            enable_build_cache: false,
            tls_cert: None,
            tls_key: None,
            tls_ca_cert: None,
            job_env: HashMap::new(),
            job_cgroups: false,
            keep_daemons: true,
            job_memory_margin: default_job_memory_margin(),
            job_memory_floor_mb: HashMap::new(),
        }
    }
}

impl WorkerConfig {
    /// The lowest memory cap of a job of `kind`, in MB.
    pub fn job_memory_floor_mb(&self, kind: &str) -> u64 {
        self.job_memory_floor_mb
            .get(kind)
            .copied()
            .or_else(|| builtin_job_memory_floor_mb(kind))
            .or_else(|| self.job_memory_floor_mb.get("default").copied())
            .unwrap_or(DEFAULT_JOB_MEMORY_FLOOR_MB)
    }

    pub fn load(path: Option<&Path>) -> Result<Self> {
        let mut cfg = match path {
            Some(p) => {
                let raw = std::fs::read_to_string(p)
                    .with_context(|| format!("failed to read worker config {}", p.display()))?;
                toml::from_str::<Self>(&raw)
                    .with_context(|| format!("failed to parse worker config {}", p.display()))?
            }
            None => Self::default(),
        };
        cfg.apply_env();
        cfg.validate()?;
        Ok(cfg)
    }

    /// Settings that cannot work together.
    pub fn validate(&self) -> Result<()> {
        // What a job leaves running dies with it, and a daemon a job starts serves the
        // whole user: with two jobs at once, the end of one would kill a daemon (the
        // Kotlin daemon, an adb server, sccache) the other one uses.
        if !self.keep_daemons && self.max_jobs > 1 {
            anyhow::bail!(
                "keep_daemons = false needs max_jobs = 1 (it is {}): what a job leaves running is killed when it ends, and a daemon one job starts (the Kotlin daemon, an adb server, sccache) serves every build of the user, so it would die while another job uses it; run one job at a time per worker user, or keep daemons",
                self.max_jobs
            );
        }
        Ok(())
    }

    pub fn apply_env(&mut self) {
        if let Ok(v) = std::env::var("RELEVO_WORKER_NAME") {
            self.name = v;
        }
        if let Ok(v) = std::env::var("RELEVO_TENANT") {
            self.tenant = v;
        }
        if let Ok(v) = std::env::var("RELEVO_COORDINATOR_URL") {
            self.coordinator_url = v;
        }
        if let Ok(v) = std::env::var("RELEVO_WORKER_TOKEN") {
            self.token = v;
        }
        if let Ok(v) = std::env::var("RELEVO_WORKER_BIND") {
            self.bind = v;
        }
        if let Ok(v) = std::env::var("RELEVO_WORKER_ADVERTISE_URL") {
            self.advertise_url = Some(v);
        }
        if let Ok(v) = std::env::var("RELEVO_WORKER_DATA_DIR") {
            self.data_dir = PathBuf::from(v);
        }
        if let Ok(v) = std::env::var("RELEVO_MEMORY_SOURCE") {
            match v.to_lowercase().as_str() {
                "machine" => self.memory_source = Some(MemorySource::Machine),
                "cgroup" => self.memory_source = Some(MemorySource::Cgroup),
                "container" => self.memory_source = Some(MemorySource::Container),
                _ => {}
            }
        }
        if let Ok(v) = std::env::var("RELEVO_MEMORY_SOURCES") {
            let parsed: Vec<MemorySourceSpec> = v
                .split(',')
                .filter_map(|part| match part.trim().to_lowercase().as_str() {
                    "machine" => Some(MemorySourceSpec::Simple(MemorySource::Machine)),
                    "cgroup" => Some(MemorySourceSpec::Simple(MemorySource::Cgroup)),
                    "container" => Some(MemorySourceSpec::Simple(MemorySource::Container)),
                    _ => None,
                })
                .collect();
            if !parsed.is_empty() {
                self.memory_sources = parsed;
            }
        }
        if let Ok(v) = std::env::var("RELEVO_MEMORY_COMMAND") {
            let parts: Vec<String> = v.split_whitespace().map(|s| s.to_string()).collect();
            if !parts.is_empty() {
                if self.memory_sources.is_empty() {
                    self.memory_sources.push(MemorySourceSpec::Simple(
                        self.memory_source.unwrap_or(MemorySource::Machine),
                    ));
                }
                self.memory_sources.push(MemorySourceSpec::Detailed(
                    DetailedMemorySource::Command {
                        command: parts,
                        timeout_secs: None,
                    },
                ));
            }
        }
        if let Ok(v) = std::env::var("RELEVO_MEMORY_COMMAND_TIMEOUT_SECS")
            && let Ok(parsed) = v.parse()
        {
            self.memory_command_timeout_secs = parsed;
        }
        if let Ok(v) = std::env::var("RELEVO_CGROUP_PATH") {
            self.cgroup_path = Some(PathBuf::from(v));
        }
        if let Ok(v) = std::env::var("RELEVO_MAX_JOBS")
            && let Ok(parsed) = v.parse()
        {
            self.max_jobs = parsed;
        }
        if let Ok(v) = std::env::var("RELEVO_DISCONNECT_GRACE_SECS")
            && let Ok(parsed) = v.parse()
        {
            self.disconnect_grace_secs = parsed;
        }
        if let Ok(v) = std::env::var("RELEVO_WORKSPACE_TTL_DAYS")
            && let Ok(parsed) = v.parse()
        {
            self.workspace_ttl_days = parsed;
        }
        if let Ok(v) = std::env::var("RELEVO_MIN_FREE_GB")
            && let Ok(parsed) = v.parse()
        {
            self.min_free_gb = parsed;
        }
        if let Ok(v) = std::env::var("RELEVO_ADMISSION_HOOK") {
            self.admission_hook = if v.is_empty() { None } else { Some(v) };
        }
        if let Ok(v) = std::env::var("RELEVO_CACHE") {
            self.enable_build_cache = matches!(v.as_str(), "1" | "true" | "TRUE");
        }
        if let Ok(v) = std::env::var("RELEVO_KEEP_DAEMONS") {
            match v.to_ascii_lowercase().as_str() {
                "1" | "true" | "yes" | "on" => self.keep_daemons = true,
                "0" | "false" | "no" | "off" => self.keep_daemons = false,
                _ => {}
            }
        }
        if let Ok(v) = std::env::var("RELEVO_JOB_CGROUPS") {
            match v.to_ascii_lowercase().as_str() {
                "1" | "true" | "yes" | "on" => self.job_cgroups = true,
                "0" | "false" | "no" | "off" => self.job_cgroups = false,
                _ => {}
            }
        }
        if let Ok(v) = std::env::var("RELEVO_JOB_MEMORY_MARGIN")
            && let Ok(parsed) = v.parse::<f64>()
            && parsed.is_finite()
            && parsed >= 0.0
        {
            self.job_memory_margin = parsed;
        }
        if let Ok(v) = std::env::var("RELEVO_JOB_MEMORY_FLOOR_MB") {
            // `kind=mb` pairs separated by commas, such as `gradle=8000,default=2048`.
            for pair in v.split(',') {
                if let Some((kind, mb)) = pair.split_once('=')
                    && let Ok(mb) = mb.trim().parse::<u64>()
                    && !kind.trim().is_empty()
                {
                    self.job_memory_floor_mb.insert(kind.trim().to_string(), mb);
                }
            }
        }
        if let Ok(v) = std::env::var("RELEVO_TLS_CERT")
            && !v.is_empty()
        {
            self.tls_cert = Some(PathBuf::from(v));
        }
        if let Ok(v) = std::env::var("RELEVO_TLS_KEY")
            && !v.is_empty()
        {
            self.tls_key = Some(PathBuf::from(v));
        }
        if let Ok(v) = std::env::var("RELEVO_TLS_CA_CERT")
            && !v.is_empty()
        {
            self.tls_ca_cert = Some(PathBuf::from(v));
        }
    }

    pub fn effective_advertise_url(&self, actual_bind: &str) -> String {
        if let Some(url) = &self.advertise_url {
            url.trim_end_matches('/').to_string()
        } else {
            format!("http://{}", actual_bind)
        }
    }

    /// Return the effective list of configured memory sources (defaults to `[Machine]`).
    pub fn effective_memory_sources(&self) -> Vec<MemorySourceSpec> {
        if !self.memory_sources.is_empty() {
            self.memory_sources.clone()
        } else if let Some(single) = self.memory_source {
            vec![MemorySourceSpec::Simple(single)]
        } else {
            vec![MemorySourceSpec::Simple(MemorySource::Machine)]
        }
    }
}

/// Client configuration (for `relevo run`, `relevo place`, `relevo status`, `relevo ticket`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientConfig {
    #[serde(default = "default_coordinator_url")]
    pub coordinator_url: String,
    #[serde(default)]
    pub token: String,
    #[serde(default)]
    pub admin_token: String,
    #[serde(default = "hostname_or_default")]
    pub client_worker: String,
    #[serde(default = "default_renew_secs")]
    pub renew_interval_secs: u64,
    #[serde(default = "default_connect_timeout_secs")]
    pub connect_timeout_secs: u64,
    #[serde(default = "default_request_timeout_secs")]
    pub request_timeout_secs: u64,
    /// An upload or fetch fails when no byte moves for this many seconds.
    #[serde(default = "default_sync_timeout_secs")]
    pub sync_timeout_secs: u64,
    #[serde(default = "default_stream_idle_timeout_secs")]
    pub stream_idle_timeout_secs: u64,
    /// Longest a local job waits for its memory turn on the client's own worker before it
    /// runs anyway (the coordinator may cut it to its `admission_max_wait_secs`).
    #[serde(default = "default_admission_wait_secs")]
    pub admission_wait_secs: u64,
    /// Never run a local job just because its memory turn did not come. A job refused a
    /// turn, or that waited `admission_wait_secs` for one, does not run and ends with
    /// [`crate::runs::exit_code::NO_TURN`]. When nobody can say whether there is room (the
    /// coordinator or the hook does not answer), jobs without a turn run one at a time
    /// (see [`crate::solo`]). Off, a local job without a turn runs anyway.
    #[serde(default)]
    pub require_local_turn: bool,
    #[serde(default)]
    pub enable_build_cache: bool,
    #[serde(default = "default_true")]
    pub build_cache_push: bool,
    #[serde(default)]
    pub tls_ca_cert: Option<PathBuf>,
    #[serde(default = "default_kinds", deserialize_with = "deserialize_kinds")]
    pub kinds: HashMap<String, KindConfig>,
    /// Names of client environment variables a remote job gets. `RELEVO_FORWARD_ENV` (a
    /// `:`-separated list), when set, replaces it.
    #[serde(default)]
    pub forward_env: Vec<String>,
    /// Directories outside the workspace that symlinks in it may point into. Such a link,
    /// owned by the user and pointing at something the user owns, is synced as what it
    /// points to, and fetched outputs are written through it. Other links are skipped.
    #[serde(default)]
    pub follow_links: Vec<PathBuf>,
    /// Command run before a job that is not a Gradle build runs on this machine, with
    /// `{mb}` replaced by the job's memory turn in megabytes (for example
    /// `stack build isolate --mb {mb}`). Its parent is the process that then becomes the
    /// job, so it can move that process into a unit of its own. Unset, jobs run as they
    /// are. See [`crate::isolate`].
    #[serde(default)]
    pub isolate_command: Option<String>,
}

fn default_coordinator_url() -> String {
    "http://127.0.0.1:7420".to_string()
}

fn default_renew_secs() -> u64 {
    20
}

fn default_connect_timeout_secs() -> u64 {
    5
}

fn default_request_timeout_secs() -> u64 {
    30
}

fn default_sync_timeout_secs() -> u64 {
    300
}

fn default_stream_idle_timeout_secs() -> u64 {
    90
}

fn default_true() -> bool {
    true
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            coordinator_url: default_coordinator_url(),
            token: String::new(),
            admin_token: String::new(),
            client_worker: hostname_or_default(),
            renew_interval_secs: default_renew_secs(),
            connect_timeout_secs: default_connect_timeout_secs(),
            request_timeout_secs: default_request_timeout_secs(),
            sync_timeout_secs: default_sync_timeout_secs(),
            stream_idle_timeout_secs: default_stream_idle_timeout_secs(),
            admission_wait_secs: default_admission_wait_secs(),
            require_local_turn: false,
            enable_build_cache: false,
            build_cache_push: true,
            tls_ca_cert: None,
            kinds: default_kinds(),
            forward_env: vec![
                "CI".to_string(),
                "GRADLE_OPTS".to_string(),
                "JAVA_OPTS".to_string(),
                "TERM".to_string(),
            ],
            follow_links: Vec::new(),
            isolate_command: None,
        }
    }
}

impl ClientConfig {
    pub fn load(path: Option<&Path>) -> Result<Self> {
        let default_path = default_client_config_path();
        let chosen = match path {
            Some(p) => Some(p.to_path_buf()),
            None => std::env::var("RELEVO_CONFIG")
                .ok()
                .map(PathBuf::from)
                .or_else(|| default_path.filter(|p| p.exists())),
        };

        let mut cfg = match chosen {
            Some(p) => {
                let raw = std::fs::read_to_string(&p)
                    .with_context(|| format!("failed to read client config {}", p.display()))?;
                toml::from_str::<Self>(&raw)
                    .with_context(|| format!("failed to parse client config {}", p.display()))?
            }
            None => Self::default(),
        };
        for (k, v) in default_kinds() {
            cfg.kinds.entry(k).or_insert(v);
        }
        cfg.apply_env();
        Ok(cfg)
    }

    pub fn apply_env(&mut self) {
        if let Ok(v) = std::env::var("RELEVO_COORDINATOR_URL") {
            self.coordinator_url = v;
        }
        if let Ok(v) = std::env::var("RELEVO_TOKEN") {
            self.token = v;
        }
        if let Ok(v) = std::env::var("RELEVO_ADMIN_TOKEN") {
            self.admin_token = v;
        }
        if let Ok(v) = std::env::var("RELEVO_CLIENT_WORKER") {
            self.client_worker = v;
        }
        if let Ok(v) = std::env::var("RELEVO_RENEW_INTERVAL_SECS")
            && let Ok(parsed) = v.parse()
        {
            self.renew_interval_secs = parsed;
        }
        if let Ok(v) = std::env::var("RELEVO_CONNECT_TIMEOUT_SECS")
            && let Ok(parsed) = v.parse()
        {
            self.connect_timeout_secs = parsed;
        }
        if let Ok(v) = std::env::var("RELEVO_REQUEST_TIMEOUT_SECS")
            && let Ok(parsed) = v.parse()
        {
            self.request_timeout_secs = parsed;
        }
        if let Ok(v) = std::env::var("RELEVO_SYNC_TIMEOUT_SECS")
            && let Ok(parsed) = v.parse()
        {
            self.sync_timeout_secs = parsed;
        }
        if let Ok(v) = std::env::var("RELEVO_STREAM_IDLE_TIMEOUT_SECS")
            && let Ok(parsed) = v.parse()
        {
            self.stream_idle_timeout_secs = parsed;
        }
        if let Ok(v) = std::env::var("RELEVO_ADMISSION_WAIT_SECS")
            && let Ok(parsed) = v.parse()
        {
            self.admission_wait_secs = parsed;
        }
        if let Ok(v) = std::env::var("RELEVO_FORWARD_ENV") {
            self.forward_env = v
                .split(':')
                .map(str::trim)
                .filter(|name| !name.is_empty())
                .map(String::from)
                .collect();
        }
        if let Some(v) = std::env::var_os("RELEVO_FOLLOW_LINKS") {
            self.follow_links = std::env::split_paths(&v)
                .filter(|p| !p.as_os_str().is_empty())
                .collect();
        }
        if let Ok(v) = std::env::var("RELEVO_ISOLATE_COMMAND") {
            self.isolate_command = Some(v).filter(|v| !v.trim().is_empty());
        }
        if let Ok(v) = std::env::var("RELEVO_CACHE") {
            self.enable_build_cache = matches!(v.as_str(), "1" | "true" | "TRUE");
        }
        if let Ok(v) = std::env::var("RELEVO_CACHE_PUSH") {
            self.build_cache_push = !matches!(v.as_str(), "0" | "false" | "FALSE");
        }
        if let Ok(v) = std::env::var("RELEVO_TLS_CA_CERT")
            && !v.is_empty()
        {
            self.tls_ca_cert = Some(PathBuf::from(v));
        }
    }

    pub fn kind_config(&self, kind: &str) -> KindConfig {
        self.kinds
            .get(kind)
            .cloned()
            .or_else(|| self.kinds.get("default").cloned())
            .unwrap_or_default()
    }
}

fn default_client_config_path() -> Option<PathBuf> {
    std::env::var("HOME")
        .ok()
        .map(|h| PathBuf::from(h).join(".config/relevo/client.toml"))
}

pub fn hostname_or_default() -> String {
    if let Ok(h) = std::env::var("HOSTNAME")
        && !h.is_empty()
    {
        return h;
    }
    if let Ok(raw) = std::fs::read_to_string("/etc/hostname") {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            return trimmed.to_string();
        }
    }
    "localhost".to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The original `.git/config` stays home because the client carries a `.git` of its own
    /// (`sync::GitWorkspace`, tested there); the defaults must leave that one whole.
    #[test]
    fn default_excludes_leave_the_carried_git_whole() {
        for excludes in [default_generic_excludes(), default_gradle_kind().excludes] {
            let set = crate::sync::build_globset(&excludes).unwrap();
            for path in [
                ".git/HEAD",
                ".git/config",
                ".git/index",
                ".git/packed-refs",
                ".git/refs/heads/main",
                ".git/objects/pack/pack-1234.pack",
                ".git/objects/ab/cdef",
            ] {
                assert!(!set.is_match(path), "{path} is excluded");
            }
            assert!(set.is_match(".git/hooks/pre-commit"));
        }
    }

    #[test]
    fn example_configs_parse_cleanly() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("examples");
        let coord = CoordinatorConfig::load(Some(&root.join("coordinator.toml"))).unwrap();
        assert_eq!(coord.tenants.len(), 1);
        assert_eq!(coord.tenants[0].clients.len(), 1);
        assert_eq!(
            coord.tenants[0].clients[0].client_worker.as_deref(),
            Some("workstation")
        );
        assert_eq!(coord.workers.len(), 2);
        assert!(coord.workers.iter().any(|w| w.last_resort));
        assert_eq!(coord.admission_max_wait_secs, 3600);

        let worker = WorkerConfig::load(Some(&root.join("worker.toml"))).unwrap();
        assert_eq!(worker.name, "builder-1");
        assert_eq!(worker.tenant, "dev");
        assert!(!worker.job_cgroups);
        assert!((worker.job_memory_margin - 0.5).abs() < 1e-9);
        assert_eq!(worker.job_memory_floor_mb("gradle"), 8000);
        assert_eq!(worker.job_memory_floor_mb("lint"), 3000);
        assert_eq!(worker.job_memory_floor_mb("cargo"), 2048);
        assert_eq!(WorkerConfig::default().job_memory_floor_mb("cargo"), 1024);
        assert!(worker.keep_daemons && WorkerConfig::default().keep_daemons);
        // Killing what a job leaves running needs one job at a time.
        let lone = WorkerConfig {
            keep_daemons: false,
            max_jobs: 1,
            ..Default::default()
        };
        assert!(lone.validate().is_ok());
        let err = WorkerConfig {
            max_jobs: 2,
            ..lone
        }
        .validate()
        .unwrap_err();
        assert!(
            err.to_string()
                .contains("keep_daemons = false needs max_jobs = 1"),
            "{err}"
        );
        assert_eq!(
            worker.effective_memory_sources(),
            vec![MemorySourceSpec::Simple(MemorySource::Machine)]
        );

        let multi_toml = r#"
name = "vm-worker"
tenant = "dev"
coordinator_url = "http://127.0.0.1:7420"
memory_sources = [
  "machine",
  { kind = "cgroup", path = "/sys/fs/cgroup/dev" },
  { kind = "command", command = ["/usr/local/bin/host-free-mb", "--quiet"], timeout_secs = 3 },
]
"#;
        let parsed: WorkerConfig = toml::from_str(multi_toml).unwrap();
        assert_eq!(parsed.effective_memory_sources().len(), 3);

        let client = ClientConfig::load(Some(&root.join("client.toml"))).unwrap();
        assert_eq!(client.client_worker, "workstation");
        assert_eq!(client.admission_wait_secs, 1800);
        assert_eq!(client.sync_timeout_secs, 300);
        assert_eq!(
            client.follow_links,
            vec![PathBuf::from("~/src/shared-libs")]
        );
        // Kind settings merge over the built-in kinds; only Gradle reruns by default.
        assert!(client.kind_config("cargo").rerun_after_cap_kill);
        assert_eq!(client.kind_config("cargo").fetch, vec!["target/release/**"]);
        assert!(client.kind_config("gradle").rerun_after_cap_kill);
        assert!(!client.kind_config("kotlin").rerun_after_cap_kill);
    }

    #[test]
    fn tenant_clients_bind_keys_and_keep_unbound_keys_working() {
        let raw = r#"
[[tenants]]
name = "ua"
client_token_hashes = ["HASH_FREE"]

[[tenants.clients]]
token_hash = "HASH_BOUND"
client_worker = "sanson-ua"
"#
        .replace("HASH_FREE", &crate::security::hash_token("free-key"))
        .replace("HASH_BOUND", &crate::security::hash_token("bound-key"));
        let cfg: CoordinatorConfig = toml::from_str(&raw).unwrap();
        let t = &cfg.tenants[0];
        assert_eq!(t.key_count(), 2);
        assert_eq!(
            t.match_client_token("bound-key"),
            Some(ClientKeyMatch {
                client_worker: Some("sanson-ua".to_string())
            })
        );
        assert_eq!(
            t.match_client_token("free-key"),
            Some(ClientKeyMatch {
                client_worker: None
            })
        );
        assert_eq!(t.match_client_token("other"), None);

        // A key listed both bound and unbound counts as bound.
        let mut both = t.clone();
        both.client_token_hashes
            .push(crate::security::hash_token("bound-key"));
        assert_eq!(
            both.match_client_token("bound-key").unwrap().client_worker,
            Some("sanson-ua".to_string())
        );
    }

    #[test]
    fn worker_url_pins_accept_url_advertise_url_and_client_url_and_reject_non_http() {
        let toml_url = r#"
[[workers]]
name = "a"
tenant = "dev"
token_hash = "blake3:00"
url = "http://10.0.0.2:7421/"

[[workers]]
name = "b"
tenant = "dev"
token_hash = "blake3:00"
advertise_url = "https://b.example:7421"

[[workers]]
name = "c"
tenant = "dev"
token_hash = "blake3:00"
client_url = "http://relevo-c.pasarela.internal:7512/"
"#;
        let cfg: CoordinatorConfig = toml::from_str(toml_url).unwrap();
        assert_eq!(
            cfg.workers[0].pinned_url().as_deref(),
            Some("http://10.0.0.2:7421")
        );
        assert_eq!(
            cfg.workers[1].pinned_url().as_deref(),
            Some("https://b.example:7421")
        );
        assert_eq!(cfg.workers[2].pinned_url(), None);
        assert_eq!(
            cfg.workers[2].pinned_client_url().as_deref(),
            Some("http://relevo-c.pasarela.internal:7512")
        );
        assert_eq!(cfg.workers[0].pinned_client_url(), None);
        assert!(cfg.workers.iter().all(|w| w.validate().is_ok()));

        let mut bad = cfg.workers[0].clone();
        bad.url = Some("10.0.0.2:7421".to_string());
        assert!(bad.validate().is_err());
        let mut bad_client = cfg.workers[0].clone();
        bad_client.client_url = Some("relevo-c.pasarela.internal:7512".to_string());
        assert!(bad_client.validate().is_err());
    }
}
