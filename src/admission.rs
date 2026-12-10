use std::collections::HashMap;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use tokio::process::Command;
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tracing::{debug, warn};

struct ActiveLease {
    handle: String,
    renew_task: JoinHandle<()>,
    idle_guard: Option<JoinHandle<()>>,
}

/// Manages external memory admission hooks (`hook acquire|renew|release`).
pub struct AdmissionManager {
    hook: Option<String>,
    timeout: Duration,
    idle_ttl: Duration,
    leases: Arc<Mutex<HashMap<String, ActiveLease>>>,
}

impl AdmissionManager {
    pub fn new(hook: Option<String>, timeout_secs: u64) -> Self {
        Self::with_idle_ttl(hook, timeout_secs, 90)
    }

    pub fn with_idle_ttl(hook: Option<String>, timeout_secs: u64, idle_ttl_secs: u64) -> Self {
        Self {
            hook,
            timeout: Duration::from_secs(timeout_secs.max(1)),
            idle_ttl: Duration::from_secs(idle_ttl_secs.max(5)),
            leases: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn is_enabled(&self) -> bool {
        self.hook.is_some()
    }

    /// Run `hook acquire <mb> <label>`. Returns `Ok(true)` if admitted (or no hook configured),
    /// `Ok(false)` if rejected or timed out.
    pub async fn acquire(&self, ticket_id: &str, memory_mb: u64, label: &str) -> bool {
        let Some(hook) = &self.hook else {
            return true;
        };

        let out = run_hook_cmd(
            hook,
            &["acquire", &memory_mb.to_string(), label],
            self.timeout,
        )
        .await;

        let Some(handle) = out else {
            warn!(
                ticket_id,
                memory_mb, label, "admission hook acquire rejected or timed out"
            );
            return false;
        };

        let hook_clone = hook.clone();
        let handle_clone = handle.clone();
        let timeout = self.timeout;
        let ticket_owned = ticket_id.to_string();

        let renew_task = tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(20));
            interval.tick().await; // skip immediate tick
            loop {
                interval.tick().await;
                let res = run_hook_cmd(&hook_clone, &["renew", &handle_clone], timeout).await;
                if res.is_none() {
                    warn!(ticket = %ticket_owned, handle = %handle_clone, "admission hook renew failed");
                } else {
                    debug!(ticket = %ticket_owned, handle = %handle_clone, "admission hook renewed");
                }
            }
        });

        // Auto-release if no job starts within `idle_ttl` (protects against late coordinator timeouts).
        let leases_for_guard = Arc::clone(&self.leases);
        let hook_for_guard = hook.clone();
        let ticket_for_guard = ticket_id.to_string();
        let idle_ttl = self.idle_ttl;
        let idle_guard = tokio::spawn(async move {
            tokio::time::sleep(idle_ttl).await;
            let lease = {
                let mut map = leases_for_guard.lock().await;
                map.remove(&ticket_for_guard)
            };
            if let Some(lease) = lease {
                lease.renew_task.abort();
                let _ = run_hook_cmd(&hook_for_guard, &["release", &lease.handle], timeout).await;
                warn!(
                    ticket = %ticket_for_guard,
                    handle = %lease.handle,
                    "auto-released idle admission lease with no job start"
                );
            }
        });

        let mut leases = self.leases.lock().await;
        if let Some(old) = leases.insert(
            ticket_id.to_string(),
            ActiveLease {
                handle,
                renew_task,
                idle_guard: Some(idle_guard),
            },
        ) {
            old.renew_task.abort();
            if let Some(g) = old.idle_guard {
                g.abort();
            }
        }
        true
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

    /// Stop renewing and call `hook release <handle>` for `ticket_id`.
    pub async fn release(&self, ticket_id: &str) {
        let Some(hook) = &self.hook else {
            return;
        };
        let lease = {
            let mut leases = self.leases.lock().await;
            leases.remove(ticket_id)
        };
        if let Some(lease) = lease {
            lease.renew_task.abort();
            if let Some(g) = lease.idle_guard {
                g.abort();
            }
            let _ = run_hook_cmd(hook, &["release", &lease.handle], self.timeout).await;
            debug!(ticket_id, handle = %lease.handle, "admission hook released");
        }
    }
}

async fn run_hook_cmd(hook: &str, args: &[&str], timeout: Duration) -> Option<String> {
    let mut cmd = Command::new(hook);
    cmd.args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    let output = tokio::time::timeout(timeout, cmd.output())
        .await
        .ok()?
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let stdout = String::from_utf8_lossy(&output.stdout).trim().to_string();
    Some(stdout)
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
}
