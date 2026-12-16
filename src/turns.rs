//! Memory turns held by builds on this machine, so a build started from inside one (a task
//! that runs `gradlew` through a plain child process) uses its turn instead of asking for
//! another, which it would wait for until the outer build ends while the outer build waits
//! for it.
//!
//! When `relevo place` takes a held local turn, it records the process it answers to (its
//! parent: the JVM running the build, which keeps the turn until `relevo ticket finish`) in
//! `<state dir>/turns/<ticket>`, with that process's start time and pid namespace.
//! `relevo ticket finish` removes the record. A later `relevo place` that has such a
//! process among its ancestors, alive, owned by the same user and in the same pid
//! namespace, uses that turn. The walk starts above its own build's client, so a build
//! never finds its own turn. Only Linux has the `/proc` this needs; elsewhere nothing is
//! recorded or found.

use std::path::{Path, PathBuf};

/// A turn an ancestor process holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldTurn {
    pub ticket: String,
    pub worker: String,
    pub pid: u32,
}

fn turns_dir() -> PathBuf {
    crate::runs::state_dir().join("turns")
}

/// Ticket ids name files: only plain ids are recorded.
fn valid_ticket(ticket: &str) -> bool {
    !ticket.is_empty()
        && ticket.len() <= 128
        && ticket
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

/// Record that the caller's parent process holds the turn of `ticket` on `worker`.
pub fn record(ticket: &str, worker: &str) {
    #[cfg(target_os = "linux")]
    {
        let _ = imp::record_in(
            &turns_dir(),
            std::os::unix::process::parent_id(),
            ticket,
            worker,
        );
    }
    #[cfg(not(target_os = "linux"))]
    let _ = (ticket, worker);
}

/// Forget the turn of `ticket`, once its build has ended.
pub fn forget(ticket: &str) {
    forget_in(&turns_dir(), ticket);
}

fn forget_in(dir: &Path, ticket: &str) {
    if valid_ticket(ticket) {
        let _ = std::fs::remove_file(dir.join(ticket));
    }
}

/// The turn a live ancestor of this process holds, if any.
pub fn held_by_ancestor() -> Option<HeldTurn> {
    #[cfg(target_os = "linux")]
    {
        // This process is `relevo place`; its parent runs its own build, and that build's
        // client is the next one up. Above them, a holder means an enclosing build.
        let me = std::process::id();
        let first = imp::parent_of(imp::parent_of(me)?)?;
        imp::find_in(&turns_dir(), first)
    }
    #[cfg(not(target_os = "linux"))]
    None
}

#[cfg(target_os = "linux")]
mod imp {
    use std::collections::HashMap;
    use std::fs;
    use std::io::Write;
    use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
    use std::path::Path;

    use super::{HeldTurn, valid_ticket};

    /// How far up the process tree a holder is looked for.
    const MAX_DEPTH: usize = 64;

    fn pid_namespace() -> Option<String> {
        fs::read_link("/proc/self/ns/pid")
            .ok()
            .map(|p| p.to_string_lossy().into_owned())
    }

    /// The parent and start time of `pid`, from `/proc/<pid>/stat`: the fields after the
    /// command name in parentheses (which may hold spaces), where the parent is the second
    /// and the start time the twentieth.
    fn stat_of(pid: u32) -> Option<(u32, u64)> {
        let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
        let (_, rest) = stat.rsplit_once(')')?;
        let fields: Vec<&str> = rest.split_whitespace().collect();
        Some((fields.get(1)?.parse().ok()?, fields.get(19)?.parse().ok()?))
    }

    pub(super) fn parent_of(pid: u32) -> Option<u32> {
        stat_of(pid).map(|(ppid, _)| ppid)
    }

    /// Whether `pid` is the same live process that was recorded, owned by this user.
    fn same_process(pid: u32, start: u64) -> bool {
        stat_of(pid).is_some_and(|(_, s)| s == start)
            && fs::metadata(format!("/proc/{pid}"))
                .is_ok_and(|m| m.uid() == crate::security::current_uid())
    }

    pub(super) fn record_in(
        dir: &Path,
        holder: u32,
        ticket: &str,
        worker: &str,
    ) -> std::io::Result<()> {
        if !valid_ticket(ticket) || worker.contains('\n') {
            return Ok(());
        }
        let (Some(ns), Some((_, start))) = (pid_namespace(), stat_of(holder)) else {
            return Ok(());
        };
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(dir)?;
        let tmp = dir.join(format!(".{ticket}.tmp"));
        let mut f = fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&tmp)?;
        write!(
            f,
            "pid={holder}\npidns={ns}\nstart={start}\nworker={worker}\n"
        )?;
        fs::rename(&tmp, dir.join(ticket))
    }

    /// The turn held by `first` or one of its ancestors, among the records in `dir`; of a
    /// process with several (a daemon whose earlier build could not say it ended), the
    /// newest. Records of a process that is gone (in this pid namespace) are removed.
    pub(super) fn find_in(dir: &Path, first: u32) -> Option<HeldTurn> {
        let ns = pid_namespace()?;
        let mut holders: HashMap<u32, (std::time::SystemTime, HeldTurn)> = HashMap::new();
        for ent in fs::read_dir(dir).ok()?.flatten() {
            let ticket = ent.file_name().to_string_lossy().into_owned();
            if !valid_ticket(&ticket) {
                continue;
            }
            let Ok(text) = fs::read_to_string(ent.path()) else {
                continue;
            };
            let field = |key: &str| {
                text.lines()
                    .find_map(|l| l.strip_prefix(key)?.strip_prefix('='))
                    .map(str::to_string)
            };
            let (Some(pid), Some(start)) = (
                field("pid").and_then(|v| v.parse::<u32>().ok()),
                field("start").and_then(|v| v.parse::<u64>().ok()),
            ) else {
                continue;
            };
            if field("pidns").as_deref() != Some(ns.as_str()) {
                continue;
            }
            if !same_process(pid, start) {
                let _ = fs::remove_file(ent.path());
                continue;
            }
            let worker = field("worker").unwrap_or_default();
            let written = ent
                .metadata()
                .and_then(|m| m.modified())
                .unwrap_or(std::time::UNIX_EPOCH);
            if holders.get(&pid).is_some_and(|(t, _)| *t > written) {
                continue;
            }
            holders.insert(
                pid,
                (
                    written,
                    HeldTurn {
                        ticket,
                        worker,
                        pid,
                    },
                ),
            );
        }
        let mut cur = first;
        for _ in 0..MAX_DEPTH {
            if cur <= 1 {
                break;
            }
            if let Some((_, turn)) = holders.remove(&cur) {
                return Some(turn);
            }
            cur = parent_of(cur)?;
        }
        None
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        /// A turn recorded for a live process is found from it and from its descendants,
        /// not from elsewhere; the record of a process that is gone is dropped.
        #[test]
        fn a_recorded_turn_is_found_from_its_holder_and_below() {
            let tmp = tempfile::tempdir().unwrap();
            let dir = tmp.path().join("turns");
            let me = std::process::id();
            record_in(&dir, me, "t-1", "laptop").unwrap();
            let mut child = std::process::Command::new("sleep")
                .arg("30")
                .spawn()
                .unwrap();
            let found = find_in(&dir, child.id()).expect("found from a child");
            assert_eq!(
                found,
                HeldTurn {
                    ticket: "t-1".to_string(),
                    worker: "laptop".to_string(),
                    pid: me,
                }
            );
            assert!(find_in(&dir, parent_of(me).unwrap()).is_none());

            // The child's own record goes once the child is gone.
            record_in(&dir, child.id(), "t-2", "laptop").unwrap();
            child.kill().unwrap();
            child.wait().unwrap();
            assert_eq!(find_in(&dir, me).unwrap().ticket, "t-1");
            assert!(!dir.join("t-2").exists());

            super::super::forget_in(&dir, "t-1");
            assert!(find_in(&dir, me).is_none());
            // Ticket ids that are not plain names are never used as file names.
            record_in(&dir, me, "../escape", "laptop").unwrap();
            assert!(!tmp.path().join("escape").exists());
        }
    }
}
