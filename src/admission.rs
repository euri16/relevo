use std::collections::{HashMap, HashSet};
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::process::Command;
use tokio::sync::{Mutex, Notify, mpsc};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

use crate::protocol::AdmissionOutcome;

struct ActiveLease {
    handle: String,
    renew_task: JoinHandle<()>,
    idle_guard: Option<JoinHandle<()>>,
    acquired_at: Instant,
}

/// How one `acquire` call behaves.
#[derive(Debug, Clone, Copy, Default)]
pub struct AcquireOptions {
    /// Let the hook wait this long for a turn (sets `RELEVO_ADMISSION_WAIT` and
    /// `RELEVO_QUEUE_WAIT` for it). `None` is the short check: `admission_timeout_secs`.
    pub wait_secs: Option<u64>,
    /// Keep the lease until `release` instead of dropping it when no job starts on this
    /// worker within the idle window.
    pub hold: bool,
}

/// A released ticket is remembered this long, so an admit request that arrives after
/// its release (both sent by the coordinator, possibly in that order on the wire) is
/// refused instead of taking a lease nobody will release.
const RELEASED_MEMORY: Duration = Duration::from_secs(600);

/// How often a lease is renewed. A hook that asks for one back is heard at the next
/// renewal, so this is also how long a machine short of memory waits for it.
const RENEW_EVERY: Duration = Duration::from_secs(10);

/// An `acquire` call still waiting for the hook.
struct PendingEntry {
    notify: Arc<Notify>,
    since: Instant,
}

/// Pending `acquire` calls by ticket, so a `release` that arrives while the hook still
/// waits withdraws the request instead of leaking the lease it would get.
type PendingMap = Arc<std::sync::Mutex<HashMap<String, PendingEntry>>>;

/// Removes its ticket from the pending map when the `acquire` call ends or is dropped.
struct PendingGuard {
    map: PendingMap,
    ticket_id: String,
    notify: Arc<Notify>,
}

impl PendingGuard {
    fn register(map: &PendingMap, ticket_id: &str) -> Self {
        let notify = Arc::new(Notify::new());
        map.lock().unwrap().insert(
            ticket_id.to_string(),
            PendingEntry {
                notify: Arc::clone(&notify),
                since: Instant::now(),
            },
        );
        Self {
            map: Arc::clone(map),
            ticket_id: ticket_id.to_string(),
            notify,
        }
    }

    fn is_mine(&self, entry: Option<&PendingEntry>) -> bool {
        entry.is_some_and(|e| Arc::ptr_eq(&e.notify, &self.notify))
    }

    /// Whether a `release` withdrew this request.
    fn withdrawn(&self) -> bool {
        !self.is_mine(self.map.lock().unwrap().get(&self.ticket_id))
    }
}

impl Drop for PendingGuard {
    fn drop(&mut self) {
        let mut map = self.map.lock().unwrap();
        if self.is_mine(map.get(&self.ticket_id)) {
            map.remove(&self.ticket_id);
        }
    }
}

/// Manages external memory admission hooks (`hook acquire|renew|release`).
pub struct AdmissionManager {
    hook: Option<String>,
    timeout: Duration,
    idle_ttl: Duration,
    leases: Arc<Mutex<HashMap<String, ActiveLease>>>,
    pending: PendingMap,
    released: std::sync::Mutex<HashMap<String, Instant>>,
    /// Tickets whose lease the hook asked back ([`HOOK_GIVE_BACK`]).
    evict: mpsc::UnboundedSender<String>,
    evicted: std::sync::Mutex<Option<mpsc::UnboundedReceiver<String>>>,
}

impl AdmissionManager {
    pub fn new(hook: Option<String>, timeout_secs: u64) -> Self {
        Self::with_idle_ttl(hook, timeout_secs, 90)
    }

    pub fn with_idle_ttl(hook: Option<String>, timeout_secs: u64, idle_ttl_secs: u64) -> Self {
        let (evict, evicted) = mpsc::unbounded_channel();
        Self {
            hook,
            timeout: Duration::from_secs(timeout_secs.max(1)),
            idle_ttl: Duration::from_secs(idle_ttl_secs.max(5)),
            leases: Arc::new(Mutex::new(HashMap::new())),
            pending: Arc::new(std::sync::Mutex::new(HashMap::new())),
            released: std::sync::Mutex::new(HashMap::new()),
            evict,
            evicted: std::sync::Mutex::new(Some(evicted)),
        }
    }

    /// The tickets whose lease the hook asks back, as it does, except leases held for a
    /// job that does not run on this worker. Whoever takes this ends their jobs and
    /// releases them. Only the first call gets it.
    pub fn take_evictions(&self) -> Option<mpsc::UnboundedReceiver<String>> {
        self.evicted.lock().unwrap().take()
    }

    pub fn is_enabled(&self) -> bool {
        self.hook.is_some()
    }

    /// Short admission check: `true` if admitted (or no hook configured).
    pub async fn acquire(&self, ticket_id: &str, memory_mb: u64, label: &str) -> bool {
        self.acquire_with(ticket_id, memory_mb, label, AcquireOptions::default())
            .await
            .grants()
    }

    /// Run `hook acquire <mb> <label>` and keep the lease it prints, renewing it every
    /// [`RENEW_EVERY`]. A ticket that already holds a lease gets it back at once.
    pub async fn acquire_with(
        &self,
        ticket_id: &str,
        memory_mb: u64,
        label: &str,
        opts: AcquireOptions,
    ) -> AdmissionOutcome {
        let Some(hook) = &self.hook else {
            return AdmissionOutcome::NoHook;
        };
        {
            let mut leases = self.leases.lock().await;
            if let Some(lease) = leases.get_mut(ticket_id) {
                if opts.hold
                    && let Some(guard) = lease.idle_guard.take()
                {
                    guard.abort();
                }
                return AdmissionOutcome::Admitted;
            }
        }

        // Registered before the check, so a release either is seen here or withdraws
        // this request.
        let pending = PendingGuard::register(&self.pending, ticket_id);
        if self.was_released(ticket_id) {
            info!(
                ticket_id,
                "refusing an admit request for a ticket already released"
            );
            return AdmissionOutcome::Cancelled;
        }
        let wait = opts.wait_secs.map(Duration::from_secs);
        let timeout = self.timeout + wait.unwrap_or_default();
        let wait_env = opts.wait_secs.map(|w| w.to_string());
        let env: Vec<(&str, &str)> = match &wait_env {
            Some(w) => vec![("RELEVO_ADMISSION_WAIT", w), ("RELEVO_QUEUE_WAIT", w)],
            None => Vec::new(),
        };
        let started = Instant::now();
        let mb = memory_mb.to_string();
        let args = ["acquire", mb.as_str(), label];
        let run = tokio::select! {
            run = run_hook(hook, &args, &env, timeout) => run,
            _ = pending.notify.notified() => {
                info!(ticket_id, "admission request withdrawn while the hook was waiting");
                return AdmissionOutcome::Cancelled;
            }
        };
        let handle = match run {
            HookRun::Output(handle) => handle,
            HookRun::Failed(Some(HOOK_UNAVAILABLE)) => {
                warn!(ticket_id, "admission hook cannot say whether there is room");
                return AdmissionOutcome::Unavailable;
            }
            HookRun::Failed(_) => {
                warn!(
                    ticket_id,
                    memory_mb, label, "admission hook rejected the job"
                );
                return AdmissionOutcome::Rejected;
            }
            HookRun::TimedOut => {
                warn!(
                    ticket_id,
                    memory_mb,
                    label,
                    waited_secs = started.elapsed().as_secs(),
                    "admission hook did not answer in time"
                );
                return AdmissionOutcome::TimedOut;
            }
        };

        let mut leases = self.leases.lock().await;
        if pending.withdrawn() {
            drop(leases);
            let _ = run_hook(hook, &["release", &handle], &[], self.timeout).await;
            info!(ticket_id, %handle, "released a lease granted after its request was withdrawn");
            return AdmissionOutcome::Cancelled;
        }

        let hook_clone = hook.clone();
        let handle_clone = handle.clone();
        let hook_timeout = self.timeout;
        let ticket_owned = ticket_id.to_string();
        let evict = self.evict.clone();
        let renew_task = tokio::spawn(async move {
            let mut interval = tokio::time::interval(RENEW_EVERY);
            interval.tick().await; // skip immediate tick
            loop {
                interval.tick().await;
                match run_hook(&hook_clone, &["renew", &handle_clone], &[], hook_timeout).await {
                    HookRun::Output(_) => {
                        debug!(ticket = %ticket_owned, handle = %handle_clone, "admission hook renewed")
                    }
                    HookRun::Failed(Some(HOOK_GIVE_BACK)) if !opts.hold => {
                        warn!(ticket = %ticket_owned, handle = %handle_clone, "admission hook asks for the memory back");
                        let _ = evict.send(ticket_owned.clone());
                    }
                    _ => {
                        warn!(ticket = %ticket_owned, handle = %handle_clone, "admission hook renew failed")
                    }
                }
            }
        });

        // Unless held, auto-release if no job starts within `idle_ttl` (protects against
        // late coordinator timeouts on remote placements).
        let idle_guard = (!opts.hold).then(|| {
            let leases_for_guard = Arc::clone(&self.leases);
            let hook_for_guard = hook.clone();
            let ticket_for_guard = ticket_id.to_string();
            let idle_ttl = self.idle_ttl;
            tokio::spawn(async move {
                tokio::time::sleep(idle_ttl).await;
                let lease = leases_for_guard.lock().await.remove(&ticket_for_guard);
                if let Some(lease) = lease {
                    lease.renew_task.abort();
                    let _ = run_hook(
                        &hook_for_guard,
                        &["release", &lease.handle],
                        &[],
                        hook_timeout,
                    )
                    .await;
                    warn!(
                        ticket = %ticket_for_guard,
                        handle = %lease.handle,
                        "auto-released idle admission lease with no job start"
                    );
                }
            })
        });

        if let Some(old) = leases.insert(
            ticket_id.to_string(),
            ActiveLease {
                handle,
                renew_task,
                idle_guard,
                acquired_at: Instant::now(),
            },
        ) {
            old.renew_task.abort();
            if let Some(g) = old.idle_guard {
                g.abort();
            }
        }
        AdmissionOutcome::Admitted
    }

    /// Cancel the idle-start guard once the job for `ticket_id` has started running.
    pub async fn mark_job_started(&self, ticket_id: &str) {
        let mut leases = self.leases.lock().await;
        if let Some(lease) = leases.get_mut(ticket_id)
            && let Some(guard) = lease.idle_guard.take()
        {
            guard.abort();
        }
    }

    /// Whether `ticket_id` was released within `RELEASED_MEMORY`.
    fn was_released(&self, ticket_id: &str) -> bool {
        self.released
            .lock()
            .unwrap()
            .get(ticket_id)
            .is_some_and(|at| at.elapsed() < RELEASED_MEMORY)
    }

    /// Remember `ticket_id` as released, forgetting releases older than `RELEASED_MEMORY`.
    fn remember_released(&self, ticket_id: &str) {
        let mut released = self.released.lock().unwrap();
        released.retain(|_, at| at.elapsed() < RELEASED_MEMORY);
        released.insert(ticket_id.to_string(), Instant::now());
    }

    /// Withdraw a pending request for `ticket_id`, or stop renewing its lease and call
    /// `hook release <handle>`. The ticket is remembered for a while, so an admit request
    /// for it that arrives later is refused.
    pub async fn release(&self, ticket_id: &str) {
        let Some(hook) = &self.hook else {
            return;
        };
        self.remember_released(ticket_id);
        if let Some(waiting) = self.pending.lock().unwrap().remove(ticket_id) {
            waiting.notify.notify_one();
        }
        let lease = {
            let mut leases = self.leases.lock().await;
            leases.remove(ticket_id)
        };
        if let Some(lease) = lease {
            lease.renew_task.abort();
            if let Some(g) = lease.idle_guard {
                g.abort();
            }
            let _ = run_hook(hook, &["release", &lease.handle], &[], self.timeout).await;
            debug!(ticket_id, handle = %lease.handle, "admission hook released");
        }
    }

    /// Release every lease, and withdraw every request still waiting for the hook, older
    /// than `min_age` whose ticket is not in `active` (the coordinator's list of tickets
    /// holding or waiting for a turn on this worker). This covers tickets that ended or
    /// expired without a release reaching the worker, such as after a coordinator
    /// restart.
    pub async fn release_unlisted(&self, active: &HashSet<String>, min_age: Duration) {
        let mut stale: Vec<String> = {
            let leases = self.leases.lock().await;
            leases
                .iter()
                .filter(|(ticket, lease)| {
                    !active.contains(*ticket) && lease.acquired_at.elapsed() >= min_age
                })
                .map(|(ticket, _)| ticket.clone())
                .collect()
        };
        stale.extend(
            self.pending
                .lock()
                .unwrap()
                .iter()
                .filter(|(ticket, entry)| {
                    !active.contains(*ticket) && entry.since.elapsed() >= min_age
                })
                .map(|(ticket, _)| ticket.clone()),
        );
        for ticket in stale {
            warn!(ticket = %ticket, "releasing the admission of a ticket the coordinator no longer has");
            self.release(&ticket).await;
        }
    }

    /// Tickets holding a lease on this worker.
    pub async fn leased_tickets(&self) -> Vec<String> {
        self.leases.lock().await.keys().cloned().collect()
    }
}

/// The exit status of a hook that cannot say whether there is room, because what it asks
/// does not answer (`EX_UNAVAILABLE`). Any other failure of `acquire` is a refusal.
pub const HOOK_UNAVAILABLE: i32 = 69;

/// The exit status of a `renew` that asks for the lease back: its machine is running out
/// of memory, so the job that holds it must end (`EX_TEMPFAIL`).
pub const HOOK_GIVE_BACK: i32 = 75;

enum HookRun {
    Output(String),
    /// Its exit status, when it has one.
    Failed(Option<i32>),
    TimedOut,
}

async fn run_hook(hook: &str, args: &[&str], env: &[(&str, &str)], timeout: Duration) -> HookRun {
    let mut cmd = Command::new(hook);
    cmd.args(args)
        .envs(env.iter().copied())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    match tokio::time::timeout(timeout, cmd.output()).await {
        Err(_) => HookRun::TimedOut,
        Ok(Err(_)) => HookRun::Failed(None),
        Ok(Ok(output)) if !output.status.success() => HookRun::Failed(output.status.code()),
        Ok(Ok(output)) => {
            HookRun::Output(String::from_utf8_lossy(&output.stdout).trim().to_string())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::os::unix::fs::PermissionsExt;

    #[tokio::test]
    async fn admission_hook_acquire_and_release() {
        let tmp = tempfile::tempdir().unwrap();
        let log_file = tmp.path().join("hook.log");
        let hook_path = tmp.path().join("hook.sh");

        let script = format!(
            "#!/bin/sh\necho \"$@\" >> \"{}\"\nif [ \"$1\" = \"acquire\" ]; then\n  if [ \"$2\" -gt 4096 ]; then exit 1; fi\n  echo \"lease-123\"\nfi\nexit 0\n",
            log_file.display()
        );
        fs::write(&hook_path, script).unwrap();
        fs::set_permissions(&hook_path, fs::Permissions::from_mode(0o755)).unwrap();

        let mgr = AdmissionManager::new(Some(hook_path.to_string_lossy().into_owned()), 5);
        assert!(mgr.acquire("t1", 1024, "gradle:app").await);
        assert!(!mgr.acquire("t2", 8192, "gradle:big").await);
        mgr.release("t1").await;

        let logged = fs::read_to_string(&log_file).unwrap();
        assert!(logged.contains("acquire 1024 gradle:app"));
        assert!(logged.contains("acquire 8192 gradle:big"));
        assert!(logged.contains("release lease-123"));
    }

    /// A hook whose `acquire` logs its wait variables, sleeps `$SLEEP` seconds when that
    /// file exists, refuses above 4096 MB and prints `lease-<mb>`.
    fn waiting_hook(dir: &std::path::Path) -> (String, std::path::PathBuf) {
        let log = dir.join("hook.log");
        let hook = dir.join("hook.sh");
        let script = format!(
            "#!/bin/sh\nlog=\"{log}\"\necho \"$@ wait=${{RELEVO_ADMISSION_WAIT:-none}} queue=${{RELEVO_QUEUE_WAIT:-none}}\" >> \"$log\"\nif [ \"$1\" = acquire ]; then\n  if [ -f \"{dir}/sleep\" ]; then sleep \"$(cat {dir}/sleep)\"; fi\n  if [ \"$2\" -gt 4096 ]; then exit 1; fi\n  echo \"lease-$2\"\nfi\nexit 0\n",
            log = log.display(),
            dir = dir.display()
        );
        fs::write(&hook, script).unwrap();
        fs::set_permissions(&hook, fs::Permissions::from_mode(0o755)).unwrap();
        (hook.to_string_lossy().into_owned(), log)
    }

    #[tokio::test]
    async fn waiting_acquire_passes_the_wait_and_holds_the_lease() {
        let tmp = tempfile::tempdir().unwrap();
        let (hook, log) = waiting_hook(tmp.path());
        // Idle window of 5 s: a held lease must outlive it.
        let mgr = AdmissionManager::with_idle_ttl(Some(hook), 2, 5);

        // Short check: no wait variables, rejection and timeout are told apart.
        assert_eq!(
            mgr.acquire_with("big", 8192, "x", AcquireOptions::default())
                .await,
            AdmissionOutcome::Rejected
        );
        fs::write(tmp.path().join("sleep"), "4").unwrap();
        assert_eq!(
            mgr.acquire_with("slow", 1024, "x", AcquireOptions::default())
                .await,
            AdmissionOutcome::TimedOut
        );

        // Waiting acquire: the hook sees the wait, and its timeout grows by the wait.
        let opts = AcquireOptions {
            wait_secs: Some(5),
            hold: true,
        };
        assert_eq!(
            mgr.acquire_with("local", 1024, "gradle:app", opts).await,
            AdmissionOutcome::Admitted
        );
        let logged = fs::read_to_string(&log).unwrap();
        assert!(
            logged.contains("acquire 8192 x wait=none queue=none"),
            "{logged}"
        );
        assert!(
            logged.contains("acquire 1024 gradle:app wait=5 queue=5"),
            "{logged}"
        );

        // A second request for the same ticket returns the lease it already has.
        fs::remove_file(tmp.path().join("sleep")).unwrap();
        assert_eq!(
            mgr.acquire_with("local", 1024, "gradle:app", opts).await,
            AdmissionOutcome::Admitted
        );
        assert_eq!(
            fs::read_to_string(&log)
                .unwrap()
                .matches("acquire 1024 gradle:app")
                .count(),
            1
        );

        // Held past the idle window, then released.
        tokio::time::sleep(Duration::from_secs(6)).await;
        assert_eq!(mgr.leased_tickets().await, vec!["local".to_string()]);
        mgr.release("local").await;
        assert!(mgr.leased_tickets().await.is_empty());
        assert!(
            fs::read_to_string(&log)
                .unwrap()
                .contains("release lease-1024")
        );
    }

    #[tokio::test]
    async fn release_withdraws_a_waiting_request_and_sweeps_unlisted_leases() {
        let tmp = tempfile::tempdir().unwrap();
        let (hook, log) = waiting_hook(tmp.path());
        let mgr = Arc::new(AdmissionManager::new(Some(hook), 2));

        fs::write(tmp.path().join("sleep"), "3").unwrap();
        let waiting = {
            let mgr = Arc::clone(&mgr);
            tokio::spawn(async move {
                mgr.acquire_with(
                    "gone",
                    512,
                    "x",
                    AcquireOptions {
                        wait_secs: Some(30),
                        hold: true,
                    },
                )
                .await
            })
        };
        tokio::time::sleep(Duration::from_millis(300)).await;
        mgr.release("gone").await;
        assert_eq!(waiting.await.unwrap(), AdmissionOutcome::Cancelled);
        assert!(mgr.leased_tickets().await.is_empty());

        // A release that arrives before its admit wins: the late admit is refused and
        // the hook is not asked.
        let asked = fs::read_to_string(&log).unwrap().matches("acquire").count();
        mgr.release("early").await;
        assert_eq!(
            mgr.acquire_with("early", 512, "x", AcquireOptions::default())
                .await,
            AdmissionOutcome::Cancelled
        );
        assert_eq!(
            fs::read_to_string(&log).unwrap().matches("acquire").count(),
            asked
        );

        // A request still waiting for a ticket the coordinator no longer lists is
        // withdrawn by the sweep.
        let orphan_wait = {
            let mgr = Arc::clone(&mgr);
            tokio::spawn(async move {
                mgr.acquire_with(
                    "lost",
                    512,
                    "x",
                    AcquireOptions {
                        wait_secs: Some(30),
                        hold: true,
                    },
                )
                .await
            })
        };
        tokio::time::sleep(Duration::from_millis(300)).await;
        mgr.release_unlisted(&HashSet::new(), Duration::ZERO).await;
        assert_eq!(orphan_wait.await.unwrap(), AdmissionOutcome::Cancelled);

        // Leases whose ticket the coordinator no longer lists are released once old enough.
        fs::remove_file(tmp.path().join("sleep")).unwrap();
        let hold = AcquireOptions {
            wait_secs: Some(1),
            hold: true,
        };
        assert_eq!(
            mgr.acquire_with("kept", 100, "x", hold).await,
            AdmissionOutcome::Admitted
        );
        assert_eq!(
            mgr.acquire_with("orphan", 200, "x", hold).await,
            AdmissionOutcome::Admitted
        );
        let active: HashSet<String> = ["kept".to_string()].into();
        mgr.release_unlisted(&active, Duration::from_secs(60)).await;
        assert_eq!(mgr.leased_tickets().await.len(), 2);
        mgr.release_unlisted(&active, Duration::ZERO).await;
        assert_eq!(mgr.leased_tickets().await, vec!["kept".to_string()]);
        assert!(
            fs::read_to_string(&log)
                .unwrap()
                .contains("release lease-200")
        );
    }
}
