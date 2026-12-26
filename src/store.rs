use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Mutex;

use anyhow::{Context, Result};
use rusqlite::{Connection, OptionalExtension, params};

use crate::config::PlacementPolicy;
use crate::protocol::{CandidateEval, PlacementRecord};

/// Pre-loaded EWMA history relevant to a single placement evaluation.
#[derive(Debug, Clone, Default)]
pub struct HistorySnapshot {
    /// `(worker, warm) -> ewma_seconds`
    pub durations: HashMap<(String, bool), f64>,
    /// `worker -> ewma_cold_penalty_seconds`
    pub cold_penalties: HashMap<String, f64>,
    /// Learned EWMA peak memory in MB for this job key.
    pub ewma_peak_mb: Option<f64>,
    /// `worker -> ewma_upload_seconds` for this workspace.
    pub uploads: HashMap<String, f64>,
    /// `worker -> exit code` for workers where this job lately failed and then passed on
    /// the client's own worker (see [`Store::unfit_workers`]).
    pub unfit: HashMap<String, i32>,
}

impl HistorySnapshot {
    pub fn duration(&self, worker: &str, warm: bool) -> Option<f64> {
        self.durations.get(&(worker.to_string(), warm)).copied()
    }

    pub fn cold_penalty(&self, worker: &str) -> Option<f64> {
        self.cold_penalties.get(worker).copied()
    }

    pub fn upload(&self, worker: &str) -> Option<f64> {
        self.uploads.get(worker).copied()
    }
}

/// How soon after a remote failure the same job must pass on the client's own worker for
/// the failure to be blamed on the worker and not on the code.
const LOCAL_PASS_WITHIN_SECS: i64 = 1800;

/// Remote placements in a row that must go wrong for a worker to count as failing.
pub const FAILING_STREAK: usize = 3;

/// A worker whose last [`FAILING_STREAK`] remote jobs all went wrong.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailingWorker {
    pub tenant: String,
    pub worker: String,
    /// What went wrong with the latest one.
    pub last: String,
    /// Its admission hook refuses every job, so it runs none. Asking it does no harm.
    pub refusing: bool,
}

/// Which memory limit an OOM-killed job ran into.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OomLimit {
    /// The cap relevo gave the job on a worker.
    Cap,
    /// The limit of the unit a local job ran in.
    Unit,
    /// One above those, or the whole machine.
    Other,
}

/// The largest peak learned by doubling, for a job that outgrew its unit. A job known to
/// need more is not limited by it.
const OUTGREW_LEARN_MAX_MB: u64 = 8192;

/// Parameters required to insert a newly created placement into SQLite.
#[derive(Debug, Clone)]
pub struct NewPlacement<'a> {
    pub id: &'a str,
    pub tenant: &'a str,
    pub kind: &'a str,
    pub key_hash: &'a str,
    pub repo: &'a str,
    pub tasks: &'a [String],
    pub dir: &'a str,
    pub workspace_hash: &'a str,
    pub client_worker: &'a str,
    pub chosen_worker: &'a str,
    pub local: bool,
    pub policy: PlacementPolicy,
    pub reason: &'a str,
    pub warm: bool,
    pub expected_peak_mb: u64,
    pub expected_duration_secs: f64,
    pub candidates: &'a [CandidateEval],
    pub created_at: i64,
}

/// Columns added to `placements` after its first release, with their SQL type. Databases
/// created earlier get them through `ALTER TABLE` when the store opens.
const PLACEMENT_ADDED_COLUMNS: &[(&str, &str)] = &[
    ("oom_killed", "INTEGER NOT NULL DEFAULT 0"),
    ("admission", "TEXT"),
    ("cap_killed", "INTEGER NOT NULL DEFAULT 0"),
    ("failure", "TEXT"),
];

/// SQL condition on a remote placement `f`: its command exited with an error of its own
/// and soon after the same job passed on the client's worker.
fn failed_there_passed_here() -> String {
    format!(
        "f.status = 'finished' AND f.exit_code NOT IN (0, 130, 143) AND f.oom_killed = 0
         AND EXISTS (
             SELECT 1 FROM placements here
             WHERE here.tenant = f.tenant AND here.kind = f.kind AND here.key_hash = f.key_hash
               AND here.client_worker = f.client_worker AND here.local = 1
               AND here.status = 'finished' AND here.exit_code = 0
               AND here.created_at BETWEEN f.finished_at
                                       AND f.finished_at + {LOCAL_PASS_WITHIN_SECS})"
    )
}

/// Columns read into a [`PlacementRecord`], in the order `placement_from_row` expects.
const PLACEMENT_COLUMNS: &str = "id, tenant, kind, repo, tasks_json, dir, client_worker, \
     chosen_worker, local, policy, reason, warm, expected_peak_mb, expected_duration_secs, \
     candidates_json, status, created_at, finished_at, exit_code, actual_seconds, \
     actual_peak_mb, actual_upload_seconds, oom_killed, admission, cap_killed, failure";

fn placement_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<PlacementRecord> {
    let tasks_json: String = row.get(4)?;
    let policy_str: String = row.get(9)?;
    let candidates_json: String = row.get(14)?;
    let policy = match policy_str.as_str() {
        "priority" => PlacementPolicy::Priority,
        _ => PlacementPolicy::Fastest,
    };
    Ok(PlacementRecord {
        id: row.get(0)?,
        tenant: row.get(1)?,
        kind: row.get(2)?,
        repo: row.get(3)?,
        tasks: serde_json::from_str(&tasks_json).unwrap_or_default(),
        dir: row.get(5)?,
        client_worker: row.get(6)?,
        chosen_worker: row.get(7)?,
        local: row.get::<_, i64>(8)? != 0,
        policy,
        reason: row.get(10)?,
        warm: row.get::<_, i64>(11)? != 0,
        expected_peak_mb: row.get::<_, i64>(12)?.max(0) as u64,
        expected_duration_secs: row.get(13)?,
        candidates: serde_json::from_str(&candidates_json).unwrap_or_default(),
        status: row.get(15)?,
        created_at: row.get(16)?,
        finished_at: row.get(17)?,
        exit_code: row.get(18)?,
        actual_seconds: row.get(19)?,
        actual_peak_mb: row.get::<_, Option<i64>>(20)?.map(|v| v.max(0) as u64),
        actual_upload_seconds: row.get(21)?,
        oom_killed: row.get::<_, i64>(22)? != 0,
        admission: row.get(23)?,
        cap_killed: row.get::<_, i64>(24)? != 0,
        failure: row.get(25)?,
    })
}

/// Add each of `columns` that `table` does not have yet.
fn add_missing_columns(conn: &Connection, table: &str, columns: &[(&str, &str)]) -> Result<()> {
    let existing: HashSet<String> = {
        let mut stmt = conn.prepare(&format!("PRAGMA table_info({table})"))?;
        let names = stmt.query_map([], |row| row.get::<_, String>(1))?;
        names.collect::<std::result::Result<_, _>>()?
    };
    for (name, sql_type) in columns {
        if !existing.contains(*name) {
            conn.execute_batch(&format!("ALTER TABLE {table} ADD COLUMN {name} {sql_type}"))?;
        }
    }
    Ok(())
}

/// SQLite-backed coordinator history and EWMA statistics store.
pub struct Store {
    conn: Mutex<Connection>,
}

impl Store {
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("failed to create db parent dir {}", parent.display()))?;
        }
        let conn = Connection::open(path)
            .with_context(|| format!("failed to open sqlite db {}", path.display()))?;
        let store = Self {
            conn: Mutex::new(conn),
        };
        store.init_schema()?;
        Ok(store)
    }

    pub fn open_in_memory() -> Result<Self> {
        let conn = Connection::open_in_memory().context("failed to open in-memory sqlite db")?;
        let store = Self {
            conn: Mutex::new(conn),
        };
        store.init_schema()?;
        Ok(store)
    }

    /// Make every later placement insert fail, to test how callers handle store errors.
    #[cfg(test)]
    pub(crate) fn break_placements_for_test(&self) {
        self.conn
            .lock()
            .unwrap()
            .execute_batch("DROP TABLE placements")
            .unwrap();
    }

    fn init_schema(&self) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute_batch(
            "
            PRAGMA journal_mode = WAL;
            PRAGMA synchronous = NORMAL;

            CREATE TABLE IF NOT EXISTS placements (
                id TEXT PRIMARY KEY,
                tenant TEXT NOT NULL,
                kind TEXT NOT NULL,
                key_hash TEXT NOT NULL,
                repo TEXT NOT NULL,
                tasks_json TEXT NOT NULL,
                dir TEXT NOT NULL,
                workspace_hash TEXT NOT NULL,
                client_worker TEXT NOT NULL,
                chosen_worker TEXT NOT NULL,
                local INTEGER NOT NULL,
                policy TEXT NOT NULL,
                reason TEXT NOT NULL,
                warm INTEGER NOT NULL,
                expected_peak_mb INTEGER NOT NULL,
                expected_duration_secs REAL NOT NULL,
                candidates_json TEXT NOT NULL,
                status TEXT NOT NULL,
                created_at INTEGER NOT NULL,
                finished_at INTEGER,
                exit_code INTEGER,
                actual_seconds REAL,
                actual_peak_mb INTEGER,
                actual_upload_seconds REAL
            );

            CREATE INDEX IF NOT EXISTS idx_placements_tenant_created
                ON placements (tenant, created_at DESC);

            CREATE TABLE IF NOT EXISTS duration_stats (
                tenant TEXT NOT NULL,
                kind TEXT NOT NULL,
                key_hash TEXT NOT NULL,
                worker TEXT NOT NULL,
                warm INTEGER NOT NULL,
                ewma_seconds REAL NOT NULL,
                samples INTEGER NOT NULL,
                updated_at INTEGER NOT NULL,
                PRIMARY KEY (tenant, kind, key_hash, worker, warm)
            );

            CREATE TABLE IF NOT EXISTS cold_penalty_stats (
                tenant TEXT NOT NULL,
                kind TEXT NOT NULL,
                worker TEXT NOT NULL,
                ewma_seconds REAL NOT NULL,
                samples INTEGER NOT NULL,
                updated_at INTEGER NOT NULL,
                PRIMARY KEY (tenant, kind, worker)
            );

            CREATE TABLE IF NOT EXISTS peak_stats (
                tenant TEXT NOT NULL,
                kind TEXT NOT NULL,
                key_hash TEXT NOT NULL,
                ewma_peak_mb REAL NOT NULL,
                samples INTEGER NOT NULL,
                updated_at INTEGER NOT NULL,
                PRIMARY KEY (tenant, kind, key_hash)
            );

            CREATE TABLE IF NOT EXISTS upload_stats (
                tenant TEXT NOT NULL,
                workspace_hash TEXT NOT NULL,
                worker TEXT NOT NULL,
                ewma_seconds REAL NOT NULL,
                samples INTEGER NOT NULL,
                updated_at INTEGER NOT NULL,
                PRIMARY KEY (tenant, workspace_hash, worker)
            );

            CREATE TABLE IF NOT EXISTS pauses (
                name TEXT PRIMARY KEY,
                reason TEXT NOT NULL,
                since INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS cache_entries (
                tenant TEXT NOT NULL,
                cache_key TEXT NOT NULL,
                size_bytes INTEGER NOT NULL,
                last_access INTEGER NOT NULL,
                PRIMARY KEY (tenant, cache_key)
            );

            CREATE INDEX IF NOT EXISTS idx_cache_entries_tenant_lru
                ON cache_entries (tenant, last_access ASC);
            ",
        )
        .context("failed to initialize sqlite schema")?;
        add_missing_columns(&conn, "placements", PLACEMENT_ADDED_COLUMNS)
            .context("failed to migrate sqlite schema")?;
        Ok(())
    }

    pub fn load_history(
        &self,
        tenant: &str,
        kind: &str,
        key_hash: &str,
        workspace_hash: &str,
    ) -> Result<HistorySnapshot> {
        let conn = self.conn.lock().unwrap();
        let mut snap = HistorySnapshot::default();

        {
            let mut stmt = conn.prepare(
                "SELECT worker, warm, ewma_seconds FROM duration_stats
                 WHERE tenant = ?1 AND kind = ?2 AND key_hash = ?3",
            )?;
            let rows = stmt.query_map(params![tenant, kind, key_hash], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)? != 0,
                    row.get::<_, f64>(2)?,
                ))
            })?;
            for row in rows {
                let (worker, warm, ewma) = row?;
                snap.durations.insert((worker, warm), ewma);
            }
        }

        {
            let mut stmt = conn.prepare(
                "SELECT worker, ewma_seconds FROM cold_penalty_stats
                 WHERE tenant = ?1 AND kind = ?2",
            )?;
            let rows = stmt.query_map(params![tenant, kind], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, f64>(1)?))
            })?;
            for row in rows {
                let (worker, ewma) = row?;
                snap.cold_penalties.insert(worker, ewma);
            }
        }

        snap.ewma_peak_mb = conn
            .query_row(
                "SELECT ewma_peak_mb FROM peak_stats
                 WHERE tenant = ?1 AND kind = ?2 AND key_hash = ?3",
                params![tenant, kind, key_hash],
                |row| row.get::<_, f64>(0),
            )
            .optional()?;

        {
            let mut stmt = conn.prepare(
                "SELECT worker, ewma_seconds FROM upload_stats
                 WHERE tenant = ?1 AND workspace_hash = ?2",
            )?;
            let rows = stmt.query_map(params![tenant, workspace_hash], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, f64>(1)?))
            })?;
            for row in rows {
                let (worker, ewma) = row?;
                snap.uploads.insert(worker, ewma);
            }
        }

        Ok(snap)
    }

    pub fn insert_placement(&self, p: &NewPlacement<'_>) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        let tasks_json = serde_json::to_string(p.tasks)?;
        let candidates_json = serde_json::to_string(p.candidates)?;
        conn.execute(
            "INSERT INTO placements (
                id, tenant, kind, key_hash, repo, tasks_json, dir, workspace_hash,
                client_worker, chosen_worker, local, policy, reason, warm,
                expected_peak_mb, expected_duration_secs, candidates_json,
                status, created_at
            ) VALUES (
                ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8,
                ?9, ?10, ?11, ?12, ?13, ?14,
                ?15, ?16, ?17, 'active', ?18
            )",
            params![
                p.id,
                p.tenant,
                p.kind,
                p.key_hash,
                p.repo,
                tasks_json,
                p.dir,
                p.workspace_hash,
                p.client_worker,
                p.chosen_worker,
                if p.local { 1 } else { 0 },
                p.policy.as_str(),
                p.reason,
                if p.warm { 1 } else { 0 },
                p.expected_peak_mb as i64,
                p.expected_duration_secs,
                candidates_json,
                p.created_at,
            ],
        )?;
        Ok(())
    }

    /// Mark a placement finished and update learned EWMA statistics for duration,
    /// warm/cold penalty, peak memory, and upload time.
    #[allow(clippy::too_many_arguments)]
    pub fn finish_placement(
        &self,
        id: &str,
        tenant: &str,
        exit_code: i32,
        actual_seconds: f64,
        actual_peak_mb: u64,
        actual_upload_seconds: Option<f64>,
        ewma_alpha: f64,
        finished_at: i64,
    ) -> Result<bool> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;

        let meta: Option<(String, String, String, String, bool)> = tx
            .query_row(
                "SELECT kind, key_hash, workspace_hash, chosen_worker, warm
                 FROM placements
                 WHERE id = ?1 AND tenant = ?2 AND status = 'active'",
                params![id, tenant],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get::<_, i64>(4)? != 0,
                    ))
                },
            )
            .optional()?;

        let Some((kind, key_hash, workspace_hash, worker, warm)) = meta else {
            return Ok(false);
        };

        tx.execute(
            "UPDATE placements
             SET status = 'finished',
                 finished_at = ?1,
                 exit_code = ?2,
                 actual_seconds = ?3,
                 actual_peak_mb = ?4,
                 actual_upload_seconds = ?5
             WHERE id = ?6 AND tenant = ?7",
            params![
                finished_at,
                exit_code,
                actual_seconds,
                actual_peak_mb as i64,
                actual_upload_seconds,
                id,
                tenant,
            ],
        )?;

        let alpha = ewma_alpha.clamp(0.05, 1.0);

        if actual_seconds > 0.0 {
            let warm_int = if warm { 1 } else { 0 };
            let prev: Option<(f64, i64)> = tx
                .query_row(
                    "SELECT ewma_seconds, samples FROM duration_stats
                     WHERE tenant = ?1 AND kind = ?2 AND key_hash = ?3
                       AND worker = ?4 AND warm = ?5",
                    params![tenant, kind, key_hash, worker, warm_int],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;

            let (new_ewma, new_samples) = match prev {
                Some((old, n)) => (alpha * actual_seconds + (1.0 - alpha) * old, n + 1),
                None => (actual_seconds, 1),
            };

            tx.execute(
                "INSERT INTO duration_stats
                    (tenant, kind, key_hash, worker, warm, ewma_seconds, samples, updated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                 ON CONFLICT(tenant, kind, key_hash, worker, warm)
                 DO UPDATE SET ewma_seconds = excluded.ewma_seconds,
                               samples = excluded.samples,
                               updated_at = excluded.updated_at",
                params![
                    tenant,
                    kind,
                    key_hash,
                    worker,
                    warm_int,
                    new_ewma,
                    new_samples,
                    finished_at,
                ],
            )?;

            // Learn cold penalty when both warm and cold durations exist for this key on this worker.
            let opposite_warm = if warm { 0 } else { 1 };
            let other: Option<f64> = tx
                .query_row(
                    "SELECT ewma_seconds FROM duration_stats
                     WHERE tenant = ?1 AND kind = ?2 AND key_hash = ?3
                       AND worker = ?4 AND warm = ?5",
                    params![tenant, kind, key_hash, worker, opposite_warm],
                    |row| row.get(0),
                )
                .optional()?;

            if let Some(other_ewma) = other {
                let (warm_dur, cold_dur) = if warm {
                    (new_ewma, other_ewma)
                } else {
                    (other_ewma, new_ewma)
                };
                let observed_penalty = (cold_dur - warm_dur).max(0.0);
                let prev_pen: Option<(f64, i64)> = tx
                    .query_row(
                        "SELECT ewma_seconds, samples FROM cold_penalty_stats
                         WHERE tenant = ?1 AND kind = ?2 AND worker = ?3",
                        params![tenant, kind, worker],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .optional()?;
                let (pen_ewma, pen_samples) = match prev_pen {
                    Some((old, n)) => (alpha * observed_penalty + (1.0 - alpha) * old, n + 1),
                    None => (observed_penalty, 1),
                };
                tx.execute(
                    "INSERT INTO cold_penalty_stats
                        (tenant, kind, worker, ewma_seconds, samples, updated_at)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                     ON CONFLICT(tenant, kind, worker)
                     DO UPDATE SET ewma_seconds = excluded.ewma_seconds,
                                   samples = excluded.samples,
                                   updated_at = excluded.updated_at",
                    params![tenant, kind, worker, pen_ewma, pen_samples, finished_at,],
                )?;
            }
        }

        if actual_peak_mb > 0 && !(exit_code != 0 && actual_seconds < 2.0) {
            let prev: Option<(f64, i64)> = tx
                .query_row(
                    "SELECT ewma_peak_mb, samples FROM peak_stats
                     WHERE tenant = ?1 AND kind = ?2 AND key_hash = ?3",
                    params![tenant, kind, key_hash],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            let peak_f = actual_peak_mb as f64;
            // Protect learned peak memory against anomalous tiny samples (such as a launcher-only
            // measurement or an instant UP-TO-DATE run): grow quickly on higher peaks, decay slowly
            // on lower peaks, and ignore samples below 10% of the established peak.
            let update = match prev {
                Some((old, _)) if peak_f < old * 0.1 => None,
                Some((old, n)) if peak_f >= old => {
                    Some((alpha * peak_f + (1.0 - alpha) * old, n + 1))
                }
                Some((old, n)) => {
                    let slow = (alpha * 0.25).clamp(0.02, 0.25);
                    Some((slow * peak_f + (1.0 - slow) * old, n + 1))
                }
                None => Some((peak_f, 1)),
            };
            if let Some((new_ewma, new_samples)) = update {
                tx.execute(
                    "INSERT INTO peak_stats
                        (tenant, kind, key_hash, ewma_peak_mb, samples, updated_at)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                     ON CONFLICT(tenant, kind, key_hash)
                     DO UPDATE SET ewma_peak_mb = excluded.ewma_peak_mb,
                                   samples = excluded.samples,
                                   updated_at = excluded.updated_at",
                    params![tenant, kind, key_hash, new_ewma, new_samples, finished_at],
                )?;
            }
        }

        if let Some(upload_secs) = actual_upload_seconds
            && upload_secs >= 0.0
        {
            let prev: Option<(f64, i64)> = tx
                .query_row(
                    "SELECT ewma_seconds, samples FROM upload_stats
                     WHERE tenant = ?1 AND workspace_hash = ?2 AND worker = ?3",
                    params![tenant, workspace_hash, worker],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            let (new_ewma, new_samples) = match prev {
                Some((old, n)) => (alpha * upload_secs + (1.0 - alpha) * old, n + 1),
                None => (upload_secs, 1),
            };
            tx.execute(
                "INSERT INTO upload_stats
                    (tenant, workspace_hash, worker, ewma_seconds, samples, updated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                 ON CONFLICT(tenant, workspace_hash, worker)
                 DO UPDATE SET ewma_seconds = excluded.ewma_seconds,
                               samples = excluded.samples,
                               updated_at = excluded.updated_at",
                params![
                    tenant,
                    workspace_hash,
                    worker,
                    new_ewma,
                    new_samples,
                    finished_at,
                ],
            )?;
        }

        tx.commit()?;
        Ok(true)
    }

    /// Record that a finished placement was OOM-killed. When the kill came from its own
    /// memory cap (`at_cap`), also make sure the learned peak for its key is at least
    /// `peak_mb` (the cap), so the next placement reserves more instead of hitting the
    /// same cap. A local job that outgrew its unit says nothing of how much more it
    /// needed, and its unit's limit is out of relevo's hands, so its learned peak doubles,
    /// up to [`OUTGREW_LEARN_MAX_MB`]: a job needs a few tries, not dozens, to get a turn
    /// it fits in. A kill from any other limit leaves the learned peak alone.
    pub fn record_oom_kill(
        &self,
        id: &str,
        tenant: &str,
        peak_mb: u64,
        limit: OomLimit,
        finished_at: i64,
    ) -> Result<bool> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        let key: Option<(String, String, i64)> = tx
            .query_row(
                "SELECT kind, key_hash, expected_peak_mb FROM placements
                 WHERE id = ?1 AND tenant = ?2",
                params![id, tenant],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()?;
        let Some((kind, key_hash, expected_peak_mb)) = key else {
            return Ok(false);
        };
        let at_cap = limit == OomLimit::Cap;
        let learned_mb = match limit {
            OomLimit::Cap => peak_mb,
            OomLimit::Unit => {
                let used = peak_mb.max(expected_peak_mb.max(0) as u64);
                used.max(used.saturating_mul(2).min(OUTGREW_LEARN_MAX_MB))
            }
            OomLimit::Other => 0,
        };
        tx.execute(
            "UPDATE placements SET oom_killed = 1, cap_killed = MAX(cap_killed, ?3)
             WHERE id = ?1 AND tenant = ?2",
            params![id, tenant, at_cap as i64],
        )?;
        if learned_mb > 0 {
            tx.execute(
                "INSERT INTO peak_stats
                    (tenant, kind, key_hash, ewma_peak_mb, samples, updated_at)
                 VALUES (?1, ?2, ?3, ?4, 1, ?5)
                 ON CONFLICT(tenant, kind, key_hash)
                 DO UPDATE SET ewma_peak_mb = MAX(ewma_peak_mb, excluded.ewma_peak_mb),
                               updated_at = excluded.updated_at",
                params![tenant, kind, key_hash, learned_mb as f64, finished_at],
            )?;
        }
        tx.commit()?;
        Ok(true)
    }

    /// Record how the placement's admission turn went (`admitted after 12s`, `rejected`).
    pub fn set_placement_admission(&self, id: &str, tenant: &str, admission: &str) -> Result<bool> {
        let conn = self.conn.lock().unwrap();
        let n = conn.execute(
            "UPDATE placements SET admission = ?1 WHERE id = ?2 AND tenant = ?3",
            params![admission, id, tenant],
        )?;
        Ok(n > 0)
    }

    pub fn mark_placement_status(&self, id: &str, status: &str, finished_at: i64) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE placements SET status = ?1, finished_at = ?2 WHERE id = ?3 AND status = 'active'",
            params![status, finished_at, id],
        )?;
        Ok(())
    }

    /// Record that the worker could not start an active placement's job, and why.
    pub fn fail_placement(
        &self,
        id: &str,
        tenant: &str,
        failure: &str,
        finished_at: i64,
    ) -> Result<bool> {
        let conn = self.conn.lock().unwrap();
        let n = conn.execute(
            "UPDATE placements SET status = 'failed', failure = ?1, finished_at = ?2
             WHERE id = ?3 AND tenant = ?4 AND status = 'active'",
            params![failure, finished_at, id, tenant],
        )?;
        Ok(n > 0)
    }

    /// Workers where this job (same kind and key) exited with an error since
    /// `since_epoch` and soon after passed on the client's own worker, with that exit
    /// code. The worker lacks something the job needs, such as a tool. A later success
    /// there clears it; kills and interruptions do not count.
    pub fn unfit_workers(
        &self,
        tenant: &str,
        kind: &str,
        key_hash: &str,
        since_epoch: i64,
    ) -> Result<HashMap<String, i32>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(&format!(
            "SELECT f.chosen_worker, f.exit_code FROM placements f
             WHERE f.tenant = ?1 AND f.kind = ?2 AND f.key_hash = ?3 AND f.created_at >= ?4
               AND f.local = 0 AND {}
               AND NOT EXISTS (
                   SELECT 1 FROM placements ok
                   WHERE ok.tenant = f.tenant AND ok.kind = f.kind AND ok.key_hash = f.key_hash
                     AND ok.chosen_worker = f.chosen_worker AND ok.local = 0
                     AND ok.exit_code = 0 AND ok.created_at >= f.finished_at)
             ORDER BY f.created_at",
            failed_there_passed_here()
        ))?;
        let rows = stmt.query_map(params![tenant, kind, key_hash, since_epoch], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?;
        Ok(rows.collect::<std::result::Result<_, _>>()?)
    }

    /// Workers, of every tenant, whose last [`FAILING_STREAK`] remote placements since
    /// `since_epoch` all went wrong: the job could not start there, its ticket expired
    /// unfinished, or it failed there and then passed on the client's own worker. A
    /// command that just fails counts as the worker doing its part, and a cancelled job
    /// says nothing.
    pub fn failing_workers(&self, since_epoch: i64) -> Result<Vec<FailingWorker>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(&format!(
            "SELECT f.tenant, f.chosen_worker, f.status, f.failure, f.exit_code,
                    ({})
             FROM placements f
             WHERE f.created_at >= ?1 AND f.local = 0
               AND f.status IN ('failed', 'expired', 'finished')
             ORDER BY f.tenant, f.chosen_worker, f.created_at DESC, f.rowid DESC",
            failed_there_passed_here()
        ))?;
        let mut rows = stmt.query(params![since_epoch])?;
        // Per worker: how many of its latest placements went wrong, until one did not.
        let mut streaks: Vec<(FailingWorker, usize, bool)> = Vec::new();
        while let Some(row) = rows.next()? {
            let (tenant, worker): (String, String) = (row.get(0)?, row.get(1)?);
            let status: String = row.get(2)?;
            let wrong = match status.as_str() {
                "failed" => Some(
                    row.get::<_, Option<String>>(3)?
                        .unwrap_or_else(|| "failed before start".to_string()),
                ),
                "expired" => Some("its ticket expired unfinished".to_string()),
                _ if row.get::<_, Option<i64>>(5)?.unwrap_or(0) != 0 => Some(format!(
                    "exited {} there and then passed locally",
                    row.get::<_, Option<i64>>(4)?.unwrap_or(-1)
                )),
                _ => None,
            };
            let same = streaks
                .last()
                .is_some_and(|(w, _, _)| w.tenant == tenant && w.worker == worker);
            if !same {
                let last = wrong.clone().unwrap_or_default();
                let entry = FailingWorker {
                    tenant,
                    worker,
                    last,
                    refusing: false,
                };
                streaks.push((entry, 0, true));
            }
            let (_, count, open) = streaks.last_mut().expect("just pushed");
            *open &= wrong.is_some();
            if *open {
                *count += 1;
            }
        }
        Ok(streaks
            .into_iter()
            .filter(|(_, count, _)| *count >= FAILING_STREAK)
            .map(|(worker, _, _)| worker)
            .collect())
    }

    /// Pause a worker or a machine by name, until [`Store::resume`].
    pub fn pause(&self, name: &str, reason: &str, now: i64) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO pauses (name, reason, since) VALUES (?1, ?2, ?3)
             ON CONFLICT(name) DO UPDATE SET reason = excluded.reason",
            params![name, reason, now],
        )?;
        Ok(())
    }

    /// End a pause. `false` when there was none by that name.
    pub fn resume(&self, name: &str) -> Result<bool> {
        let conn = self.conn.lock().unwrap();
        Ok(conn.execute("DELETE FROM pauses WHERE name = ?1", params![name])? > 0)
    }

    /// The paused workers and machines, with the reason of each.
    pub fn pauses(&self) -> Result<HashMap<String, String>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare("SELECT name, reason FROM pauses")?;
        let rows = stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?;
        Ok(rows.collect::<std::result::Result<_, _>>()?)
    }

    /// The tenant's latest placements since `since_epoch`, only `client_worker`'s when set.
    pub fn list_placements(
        &self,
        tenant: &str,
        client_worker: Option<&str>,
        since_epoch: i64,
        limit: usize,
    ) -> Result<Vec<PlacementRecord>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(&format!(
            "SELECT {PLACEMENT_COLUMNS}
             FROM placements
             WHERE tenant = ?1 AND created_at >= ?2 AND (?4 IS NULL OR client_worker = ?4)
             ORDER BY created_at DESC, rowid DESC
             LIMIT ?3"
        ))?;
        let rows = stmt.query_map(
            params![tenant, since_epoch, limit as i64, client_worker],
            placement_from_row,
        )?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    /// Fetch a single placement record by ticket ID (scoped strictly to `tenant`).
    /// Also accepts an unambiguous prefix of at least 8 characters, such as the
    /// short ID that `relevo status` prints.
    pub fn get_placement(&self, tenant: &str, id: &str) -> Result<Option<PlacementRecord>> {
        if let Some(rec) = self.get_placement_exact(tenant, id)? {
            return Ok(Some(rec));
        }
        let is_prefix =
            id.len() >= 8 && id.len() < 36 && id.chars().all(|c| c.is_ascii_hexdigit() || c == '-');
        if !is_prefix {
            return Ok(None);
        }
        let matches: Vec<String> = {
            let conn = self.conn.lock().unwrap();
            let mut stmt =
                conn.prepare("SELECT id FROM placements WHERE tenant = ?1 AND id LIKE ?2 LIMIT 2")?;
            let rows = stmt.query_map(params![tenant, format!("{id}%")], |row| row.get(0))?;
            rows.collect::<std::result::Result<_, _>>()?
        };
        match matches.as_slice() {
            [only] => self.get_placement_exact(tenant, only),
            _ => Ok(None),
        }
    }

    fn get_placement_exact(&self, tenant: &str, id: &str) -> Result<Option<PlacementRecord>> {
        let conn = self.conn.lock().unwrap();
        let rec = conn
            .query_row(
                &format!(
                    "SELECT {PLACEMENT_COLUMNS}
                     FROM placements
                     WHERE tenant = ?1 AND id = ?2"
                ),
                params![tenant, id],
                placement_from_row,
            )
            .optional()?;
        Ok(rec)
    }

    /// Estimate historical duration for a job key across workers (used for LPT shard ordering).
    pub fn estimate_key_duration(
        &self,
        tenant: &str,
        kind: &str,
        key_hash: &str,
    ) -> Result<Option<f64>> {
        let conn = self.conn.lock().unwrap();
        let val: Option<f64> = conn
            .query_row(
                "SELECT AVG(ewma_seconds) FROM duration_stats
                 WHERE tenant = ?1 AND kind = ?2 AND key_hash = ?3",
                params![tenant, kind, key_hash],
                |row| row.get(0),
            )
            .optional()?
            .flatten();
        Ok(val)
    }

    /// Update the last_access timestamp of a cache entry and return its size if tracked.
    pub fn cache_touch(&self, tenant: &str, cache_key: &str, now: i64) -> Result<Option<u64>> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE cache_entries SET last_access = ?1
             WHERE tenant = ?2 AND cache_key = ?3",
            params![now, tenant, cache_key],
        )?;
        let size: Option<i64> = conn
            .query_row(
                "SELECT size_bytes FROM cache_entries
                 WHERE tenant = ?1 AND cache_key = ?2",
                params![tenant, cache_key],
                |row| row.get(0),
            )
            .optional()?;
        Ok(size.map(|s| s.max(0) as u64))
    }

    /// Insert or update a cache entry for `tenant`, then evict the least recently accessed
    /// entries for that tenant while total bytes exceed `max_bytes`. Returns evicted keys.
    pub fn cache_upsert_and_evict(
        &self,
        tenant: &str,
        cache_key: &str,
        size_bytes: u64,
        now: i64,
        max_bytes: u64,
    ) -> Result<Vec<String>> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;

        tx.execute(
            "INSERT INTO cache_entries (tenant, cache_key, size_bytes, last_access)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(tenant, cache_key)
             DO UPDATE SET size_bytes = excluded.size_bytes,
                           last_access = excluded.last_access",
            params![tenant, cache_key, size_bytes as i64, now],
        )?;

        let mut evicted = Vec::new();
        if max_bytes > 0 {
            let mut total: u64 = tx
                .query_row(
                    "SELECT COALESCE(SUM(size_bytes), 0) FROM cache_entries WHERE tenant = ?1",
                    params![tenant],
                    |row| row.get::<_, i64>(0),
                )?
                .max(0) as u64;

            if total > max_bytes {
                let candidates: Vec<(String, u64)> = {
                    let mut stmt = tx.prepare(
                        "SELECT cache_key, size_bytes FROM cache_entries
                         WHERE tenant = ?1 AND cache_key != ?2
                         ORDER BY last_access ASC, rowid ASC",
                    )?;
                    let rows = stmt.query_map(params![tenant, cache_key], |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, i64>(1)?.max(0) as u64,
                        ))
                    })?;
                    let mut list = Vec::new();
                    for r in rows {
                        list.push(r?);
                    }
                    list
                };

                for (old_key, old_size) in candidates {
                    if total <= max_bytes {
                        break;
                    }
                    tx.execute(
                        "DELETE FROM cache_entries WHERE tenant = ?1 AND cache_key = ?2",
                        params![tenant, old_key],
                    )?;
                    total = total.saturating_sub(old_size);
                    evicted.push(old_key);
                }
            }
        }

        tx.commit()?;
        Ok(evicted)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::JobKey;

    #[test]
    fn get_placement_accepts_unambiguous_short_ids_within_tenant() {
        let store = Store::open_in_memory().unwrap();
        let tasks = vec!["assemble".to_string()];
        for (id, tenant) in [
            ("142c0b7d-c142-443e-91cd-7d5a509fea1e", "alice"),
            ("142c0b7d-ffff-443e-91cd-7d5a509fea1e", "bob"),
            ("9e1f0000-0000-4000-8000-000000000001", "alice"),
            ("9e1f0000-0000-4000-8000-000000000002", "alice"),
        ] {
            store
                .insert_placement(&NewPlacement {
                    id,
                    tenant,
                    kind: "gradle",
                    key_hash: "k",
                    repo: "demo",
                    tasks: &tasks,
                    dir: "/home/demo",
                    workspace_hash: "ws",
                    client_worker: "laptop",
                    chosen_worker: "builder",
                    local: false,
                    policy: PlacementPolicy::Fastest,
                    reason: "fastest",
                    warm: false,
                    expected_peak_mb: 2048,
                    expected_duration_secs: 60.0,
                    candidates: &[],
                    created_at: 1000,
                })
                .unwrap();
        }
        // The short ID printed by `relevo status` resolves within the caller's tenant only.
        let rec = store.get_placement("alice", "142c0b7d").unwrap().unwrap();
        assert_eq!(rec.id, "142c0b7d-c142-443e-91cd-7d5a509fea1e");
        // Ambiguous, too short or wildcard prefixes resolve to nothing.
        assert!(store.get_placement("alice", "9e1f0000").unwrap().is_none());
        assert!(store.get_placement("alice", "142c").unwrap().is_none());
        assert!(store.get_placement("alice", "%%%%%%%%").unwrap().is_none());
        assert!(store.get_placement("carol", "142c0b7d").unwrap().is_none());
    }

    #[test]
    fn ewma_learns_warm_cold_penalty_peak_and_upload() {
        let store = Store::open_in_memory().unwrap();
        let key = JobKey {
            repo: "demo".to_string(),
            tasks: vec!["assemble".to_string()],
        };
        let key_hash = key.hash_hex("gradle");

        // Record a cold run taking 50s, 1500 MB, 4s upload.
        store
            .insert_placement(&NewPlacement {
                id: "t1",
                tenant: "alice",
                kind: "gradle",
                key_hash: &key_hash,
                repo: "demo",
                tasks: &key.tasks,
                dir: "/home/alice/demo",
                workspace_hash: "ws1",
                client_worker: "laptop",
                chosen_worker: "builder",
                local: false,
                policy: PlacementPolicy::Fastest,
                reason: "fastest",
                warm: false,
                expected_peak_mb: 2048,
                expected_duration_secs: 60.0,
                candidates: &[],
                created_at: 1000,
            })
            .unwrap();
        store
            .finish_placement("t1", "alice", 0, 50.0, 1500, Some(4.0), 0.5, 1050)
            .unwrap();

        // Record a warm run taking 20s, 1700 MB, 1s upload.
        store
            .insert_placement(&NewPlacement {
                id: "t2",
                tenant: "alice",
                kind: "gradle",
                key_hash: &key_hash,
                repo: "demo",
                tasks: &key.tasks,
                dir: "/home/alice/demo",
                workspace_hash: "ws1",
                client_worker: "laptop",
                chosen_worker: "builder",
                local: false,
                policy: PlacementPolicy::Fastest,
                reason: "fastest",
                warm: true,
                expected_peak_mb: 1725,
                expected_duration_secs: 30.0,
                candidates: &[],
                created_at: 1100,
            })
            .unwrap();
        store
            .finish_placement("t2", "alice", 0, 20.0, 1700, Some(1.0), 0.5, 1120)
            .unwrap();

        let hist = store
            .load_history("alice", "gradle", &key_hash, "ws1")
            .unwrap();
        assert!((hist.duration("builder", false).unwrap() - 50.0).abs() < 1e-6);
        assert!((hist.duration("builder", true).unwrap() - 20.0).abs() < 1e-6);
        assert!((hist.cold_penalty("builder").unwrap() - 30.0).abs() < 1e-6);
        assert!((hist.ewma_peak_mb.unwrap() - 1600.0).abs() < 1e-6);
        assert!((hist.upload("builder").unwrap() - 2.5).abs() < 1e-6);

        // Tenant isolation: bob sees empty history and no placements.
        let bob_hist = store
            .load_history("bob", "gradle", &key_hash, "ws1")
            .unwrap();
        assert!(bob_hist.durations.is_empty());
        assert!(bob_hist.ewma_peak_mb.is_none());
        assert!(
            store
                .list_placements("bob", None, 0, 10)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            store.list_placements("alice", None, 0, 10).unwrap().len(),
            2
        );
    }

    fn insert_test_placement(store: &Store, id: &str, key_hash: &str, tasks: &[String]) {
        store
            .insert_placement(&NewPlacement {
                id,
                tenant: "alice",
                kind: "gradle",
                key_hash,
                repo: "demo",
                tasks,
                dir: "/home/alice/demo",
                workspace_hash: "ws1",
                client_worker: "laptop",
                chosen_worker: "builder",
                local: false,
                policy: PlacementPolicy::Fastest,
                reason: "fastest",
                warm: true,
                expected_peak_mb: 1000,
                expected_duration_secs: 30.0,
                candidates: &[],
                created_at: 1000,
            })
            .unwrap();
    }

    #[test]
    fn cap_kill_raises_learned_peak_to_at_least_the_cap() {
        let store = Store::open_in_memory().unwrap();
        let key = JobKey {
            repo: "demo".to_string(),
            tasks: vec![":app:assembleDebug".to_string()],
        };
        let key_hash = key.hash_hex("gradle");
        insert_test_placement(&store, "t1", &key_hash, &key.tasks);
        store
            .finish_placement("t1", "alice", 0, 30.0, 1000, None, 0.3, 1010)
            .unwrap();

        // Killed at a 1250 MB cap: plain EWMA blending would learn less than the cap.
        insert_test_placement(&store, "t2", &key_hash, &key.tasks);
        store
            .finish_placement("t2", "alice", 137, 12.0, 1250, None, 0.3, 1020)
            .unwrap();
        assert!(
            store
                .record_oom_kill("t2", "alice", 1250, OomLimit::Cap, 1020)
                .unwrap()
        );
        let hist = store
            .load_history("alice", "gradle", &key_hash, "ws1")
            .unwrap();
        assert!(hist.ewma_peak_mb.unwrap() >= 1250.0);
        let rec = store.get_placement("alice", "t2").unwrap().unwrap();
        assert!(rec.oom_killed && rec.cap_killed);
        assert!(
            !store
                .get_placement("alice", "t1")
                .unwrap()
                .unwrap()
                .oom_killed
        );

        // A lower OOM report never lowers the learned peak, and other tenants cannot mark it.
        assert!(
            store
                .record_oom_kill("t2", "alice", 100, OomLimit::Cap, 1030)
                .unwrap()
        );
        let hist = store
            .load_history("alice", "gradle", &key_hash, "ws1")
            .unwrap();
        assert!(hist.ewma_peak_mb.unwrap() >= 1250.0);
        assert!(
            !store
                .record_oom_kill("t2", "bob", 5000, OomLimit::Cap, 1030)
                .unwrap()
        );

        // A kill from a limit other than the job's cap is recorded but teaches no peak.
        let before = store
            .load_history("alice", "gradle", &key_hash, "ws1")
            .unwrap()
            .ewma_peak_mb
            .unwrap();
        insert_test_placement(&store, "t3", &key_hash, &key.tasks);
        assert!(
            store
                .record_oom_kill("t3", "alice", 99_000, OomLimit::Other, 1040)
                .unwrap()
        );
        let rec = store.get_placement("alice", "t3").unwrap().unwrap();
        assert!(rec.oom_killed && !rec.cap_killed);
        let after = store
            .load_history("alice", "gradle", &key_hash, "ws1")
            .unwrap()
            .ewma_peak_mb
            .unwrap();
        assert!((after - before).abs() < 1e-9);
    }

    #[test]
    fn a_job_that_outgrows_its_unit_gets_twice_the_memory_next_time_up_to_a_limit() {
        let store = Store::open_in_memory().unwrap();
        let learned = || {
            store
                .load_history("alice", "gradle", "k", "ws1")
                .unwrap()
                .ewma_peak_mb
                .unwrap() as u64
        };
        // Killed every time at the limit of its unit: its turn plus 1024 MB.
        let mut turn_mb = 512;
        let mut tries = Vec::new();
        for i in 0..5 {
            let id = format!("t{i}");
            insert_test_placement(&store, &id, "k", &[]);
            let peak = turn_mb + 1024;
            store
                .finish_placement(&id, "alice", 137, 5.0, peak, None, 0.3, 1000 + i)
                .unwrap();
            store
                .record_oom_kill(&id, "alice", peak, OomLimit::Unit, 1000 + i)
                .unwrap();
            turn_mb = learned();
            tries.push(turn_mb);
        }
        assert_eq!(tries[..2], [3072, 8192]);
        // Past the limit it only learns what it was seen to use.
        assert!(tries[4] < 8192 + 5 * 1024, "{tries:?}");
        let rec = store.get_placement("alice", "t0").unwrap().unwrap();
        assert!(rec.oom_killed && !rec.cap_killed);
    }

    #[test]
    fn a_pause_lasts_until_it_is_ended() {
        let tmp = tempfile::tempdir().unwrap();
        let db = tmp.path().join("relevo.db");
        let store = Store::open(&db).unwrap();
        store.pause("builder", "away", 1000).unwrap();
        store.pause("builder", "still away", 1001).unwrap();
        drop(store);
        let store = Store::open(&db).unwrap();
        assert_eq!(store.pauses().unwrap()["builder"], "still away");
        assert!(store.resume("builder").unwrap());
        assert!(!store.resume("builder").unwrap());
        assert!(store.pauses().unwrap().is_empty());
    }

    /// A placement of the job `key` on `worker` (`laptop` is the client's own), finished
    /// with `exit` one second after `at`, or left active.
    fn insert_run(store: &Store, id: &str, key: &str, worker: &str, at: i64, exit: Option<i32>) {
        store
            .insert_placement(&NewPlacement {
                id,
                tenant: "alice",
                kind: "default",
                key_hash: key,
                repo: "demo",
                tasks: &[],
                dir: "/home/alice/demo",
                workspace_hash: "ws1",
                client_worker: "laptop",
                chosen_worker: worker,
                local: worker == "laptop",
                policy: PlacementPolicy::Priority,
                reason: "r",
                warm: true,
                expected_peak_mb: 1000,
                expected_duration_secs: 30.0,
                candidates: &[],
                created_at: at,
            })
            .unwrap();
        if let Some(exit) = exit {
            store
                .finish_placement(id, "alice", exit, 5.0, 100, None, 0.3, at + 1)
                .unwrap();
        }
    }

    #[test]
    fn a_job_that_fails_there_and_passes_here_is_unfit_there_until_it_passes_there() {
        let store = Store::open_in_memory().unwrap();
        let unfit = |key: &str| store.unfit_workers("alice", "default", key, 1000).unwrap();

        insert_run(&store, "a1", "lint", "builder", 1000, Some(1));
        assert!(unfit("lint").is_empty(), "nothing passed here yet");
        insert_run(&store, "a2", "lint", "laptop", 1100, Some(0));
        assert_eq!(unfit("lint"), HashMap::from([("builder".to_string(), 1)]));
        assert!(unfit("test").is_empty(), "another job");
        assert!(
            store
                .unfit_workers("bob", "default", "lint", 1000)
                .unwrap()
                .is_empty()
        );
        assert!(
            store
                .unfit_workers("alice", "default", "lint", 1001)
                .unwrap()
                .is_empty(),
            "too old"
        );
        insert_run(&store, "a3", "lint", "builder", 1200, Some(0));
        assert!(unfit("lint").is_empty(), "it passed there since");

        // Broken code that passes here much later, or a kill, says nothing of the worker.
        insert_run(&store, "b1", "test", "builder", 2000, Some(101));
        insert_run(&store, "b2", "test", "laptop", 2000 + 7200, Some(0));
        assert!(unfit("test").is_empty());
        insert_run(&store, "c1", "big", "builder", 3000, Some(137));
        store
            .record_oom_kill("c1", "alice", 100, OomLimit::Cap, 3001)
            .unwrap();
        insert_run(&store, "c2", "big", "laptop", 3100, Some(0));
        assert!(unfit("big").is_empty());
    }

    #[test]
    fn a_worker_fails_after_three_jobs_in_a_row_go_wrong_there() {
        let store = Store::open_in_memory().unwrap();
        let failing = || store.failing_workers(1000).unwrap();

        insert_run(&store, "ok", "a", "builder", 1000, Some(0));
        insert_run(&store, "f1", "a", "builder", 1100, None);
        assert!(
            store
                .fail_placement("f1", "alice", "HTTP 413", 1101)
                .unwrap()
        );
        insert_run(&store, "f2", "b", "builder", 1200, None);
        store.mark_placement_status("f2", "expired", 1300).unwrap();
        // Cancelled and running jobs, and other workers, change nothing.
        insert_run(&store, "x1", "c", "builder", 1400, None);
        store
            .mark_placement_status("x1", "cancelled", 1401)
            .unwrap();
        insert_run(&store, "x2", "c", "builder", 1500, None);
        insert_run(&store, "x3", "c", "other", 1500, Some(0));
        assert!(failing().is_empty());

        // A command that fails there counts only once it passes here.
        insert_run(&store, "f3", "d", "builder", 1600, Some(127));
        assert!(failing().is_empty());
        insert_run(&store, "l3", "d", "laptop", 1700, Some(0));
        let expected = FailingWorker {
            tenant: "alice".to_string(),
            worker: "builder".to_string(),
            last: "exited 127 there and then passed locally".to_string(),
            refusing: false,
        };
        assert_eq!(failing(), vec![expected]);

        insert_run(&store, "f4", "e", "builder", 1800, Some(1));
        assert!(failing().is_empty(), "a red test is a finished job");

        let rec = store.get_placement("alice", "f1").unwrap().unwrap();
        assert_eq!(rec.status, "failed");
        assert_eq!(rec.failure.as_deref(), Some("HTTP 413"));
        assert!(!store.fail_placement("f1", "alice", "again", 1900).unwrap());
        assert!(
            !store
                .fail_placement("x2", "bob", "not theirs", 1900)
                .unwrap()
        );
    }

    #[test]
    fn opening_an_older_database_adds_new_placement_columns() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("old.db");
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(
                "CREATE TABLE placements (
                    id TEXT PRIMARY KEY, tenant TEXT NOT NULL, kind TEXT NOT NULL,
                    key_hash TEXT NOT NULL, repo TEXT NOT NULL, tasks_json TEXT NOT NULL,
                    dir TEXT NOT NULL, workspace_hash TEXT NOT NULL,
                    client_worker TEXT NOT NULL, chosen_worker TEXT NOT NULL,
                    local INTEGER NOT NULL, policy TEXT NOT NULL, reason TEXT NOT NULL,
                    warm INTEGER NOT NULL, expected_peak_mb INTEGER NOT NULL,
                    expected_duration_secs REAL NOT NULL, candidates_json TEXT NOT NULL,
                    status TEXT NOT NULL, created_at INTEGER NOT NULL, finished_at INTEGER,
                    exit_code INTEGER, actual_seconds REAL, actual_peak_mb INTEGER,
                    actual_upload_seconds REAL
                );
                INSERT INTO placements VALUES ('old1', 'alice', 'gradle', 'k', 'demo', '[]',
                    '/d', 'ws', 'laptop', 'builder', 0, 'fastest', 'r', 0, 100, 1.0, '[]',
                    'finished', 1, 2, 0, 1.0, 50, NULL);",
            )
            .unwrap();
        }
        let store = Store::open(&path).unwrap();
        let rec = store.get_placement("alice", "old1").unwrap().unwrap();
        assert!(!rec.oom_killed && !rec.cap_killed);
        assert_eq!(rec.admission, None);
        assert_eq!(rec.failure, None);
        assert_eq!(rec.actual_peak_mb, Some(50));
        assert!(
            store
                .set_placement_admission("old1", "alice", "admitted after 3s")
                .unwrap()
        );
        assert!(
            !store
                .set_placement_admission("old1", "bob", "rejected")
                .unwrap()
        );
        let rec = store.get_placement("alice", "old1").unwrap().unwrap();
        assert_eq!(rec.admission.as_deref(), Some("admitted after 3s"));
        // Opening again is a no-op.
        drop(store);
        Store::open(&path).unwrap();
    }
}
