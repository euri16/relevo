//! Memory turns held by builds on this machine, so a build started from inside one (a task
//! that runs `gradlew` through a plain child process) uses its turn instead of asking for
//! another, which it would wait for until the outer build ends while the outer build waits
//! for it.
//!
//! When `relevo place` takes a held local turn, it records the process it answers to (its
//! parent: the JVM running the build, which keeps the turn until `relevo ticket finish`) in
//! `<state dir>/turns/<ticket>`, with that process's start time and pid namespace and a
//! fingerprint of the coordinator and key that placed it (never the key itself).
//! `relevo ticket finish` removes the record. A later `relevo place` that has such a
//! process among its ancestors, alive, owned by the same user and in the same pid
//! namespace, uses that turn. The walk starts above its own build's client, so a build
//! never finds its own turn.
//!
//! A record goes when its process is gone, when it is older than any build runs
//! ([`MAX_AGE`]), or when the coordinator no longer has its ticket and the key asking is
//! the one that placed it (any other key gets `404` for a live ticket too). A record from
//! another pid namespace (a sandboxed build) cannot be checked against its process, so
//! only the last two apply to it. Only Linux has the `/proc` this needs; elsewhere nothing
//! is recorded or found.

use std::path::{Path, PathBuf};
use std::sync::Once;
use std::time::Duration;

/// A turn a process holds, as its record says.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldTurn {
    pub ticket: String,
    pub worker: String,
    pub pid: u32,
    /// [`key_fingerprint`] of the coordinator and key that placed the ticket.
    pub key: String,
}

/// A record older than this is dropped whatever it says: no build holds a turn this long.
pub const MAX_AGE: Duration = Duration::from_secs(7 * 24 * 3600);

/// A fingerprint of a coordinator and client key, to tell whether a ticket's `404` means
/// it is gone (the key that placed it asked) or only hidden from the key asking: the first
/// 128 bits of a BLAKE3 key derivation over both, which do not give the key back.
pub fn key_fingerprint(coordinator_url: &str, token: &str) -> String {
    let material = format!("{}\0{token}", coordinator_url.trim_end_matches('/'));
    let derived = blake3::derive_key(KEY_FINGERPRINT_CONTEXT, material.as_bytes());
    blake3::Hash::from(derived).to_hex()[..32].to_string()
}

/// The BLAKE3 key derivation context of [`key_fingerprint`].
const KEY_FINGERPRINT_CONTEXT: &str = "relevo turn records 2026-12 client key fingerprint";

/// `<state dir>/turns`, created private, or `None` (said once) when it cannot be used.
fn turns_dir() -> Option<PathBuf> {
    static WARNED: Once = Once::new();
    let dir = match crate::runs::state_dir() {
        Ok(d) => d.join("turns"),
        Err(err) => {
            WARNED.call_once(|| eprintln!("[relevo] warning: no memory turn records: {err:#}"));
            return None;
        }
    };
    match private_dir(&dir) {
        Ok(false) => Some(dir),
        Ok(true) => {
            eprintln!(
                "[relevo] made {} private: other users could write to it",
                dir.display()
            );
            Some(dir)
        }
        Err(why) => {
            WARNED.call_once(|| {
                eprintln!(
                    "[relevo] warning: not using {} for memory turn records: {why}",
                    dir.display()
                )
            });
            None
        }
    }
}

/// Create `dir` and its parents (mode 0700), or check the one there: it must be a
/// directory, not a link, owned by this user. One that others can write to is made
/// private, and the answer is `true`. An error says why `dir` cannot be used.
#[cfg(unix)]
pub fn private_dir(dir: &Path) -> Result<bool, String> {
    use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)
        .map_err(|e| format!("cannot create it ({e})"))?;
    let meta = std::fs::symlink_metadata(dir).map_err(|e| format!("cannot read it ({e})"))?;
    if !meta.file_type().is_dir() {
        return Err("it is not a directory".to_string());
    }
    let uid = crate::security::current_uid();
    if meta.uid() != uid {
        return Err(format!(
            "it belongs to uid {}, not to you (uid {uid})",
            meta.uid()
        ));
    }
    if meta.mode() & 0o022 == 0 {
        return Ok(false);
    }
    std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))
        .map_err(|e| format!("other users can write to it, and it cannot be made private ({e})"))?;
    Ok(true)
}

#[cfg(not(unix))]
pub fn private_dir(dir: &Path) -> Result<bool, String> {
    std::fs::create_dir_all(dir).map_err(|e| format!("cannot create it ({e})"))?;
    Ok(false)
}

/// Ticket ids name files: only plain ids are recorded.
fn valid_ticket(ticket: &str) -> bool {
    !ticket.is_empty()
        && ticket.len() <= 128
        && ticket
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

/// Record that the caller's parent process holds the turn of `ticket` on `worker`, placed
/// with the key whose [`key_fingerprint`] is `key`.
pub fn record(ticket: &str, worker: &str, key: &str) {
    #[cfg(target_os = "linux")]
    if let Some(dir) = turns_dir() {
        let _ = imp::record_in(
            &dir,
            std::os::unix::process::parent_id(),
            ticket,
            worker,
            key,
        );
    }
    #[cfg(not(target_os = "linux"))]
    let _ = (ticket, worker, key);
}

/// Forget the turn of `ticket`, once its build has ended or its ticket is gone.
pub fn forget(ticket: &str) {
    if let Some(dir) = turns_dir() {
        forget_in(&dir, ticket);
    }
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
        imp::find_in(&turns_dir()?, first)
    }
    #[cfg(not(target_os = "linux"))]
    None
}

/// Records from other pid namespaces placed with the key whose fingerprint is `key`, which
/// only the coordinator can tell are stale.
pub fn other_namespace_turns(key: &str) -> Vec<HeldTurn> {
    #[cfg(target_os = "linux")]
    if let Some(dir) = turns_dir() {
        return imp::other_namespaces_in(&dir, key);
    }
    let _ = key;
    Vec::new()
}

#[cfg(target_os = "linux")]
mod imp {
    use std::collections::HashMap;
    use std::fs;
    use std::io::Write;
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
    use std::path::{Path, PathBuf};
    use std::time::{SystemTime, UNIX_EPOCH};

    use super::{HeldTurn, MAX_AGE, valid_ticket};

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
        key: &str,
    ) -> std::io::Result<()> {
        if !valid_ticket(ticket) || worker.contains('\n') || key.contains('\n') {
            return Ok(());
        }
        let (Some(ns), Some((_, start))) = (pid_namespace(), stat_of(holder)) else {
            return Ok(());
        };
        let tmp = dir.join(format!(".{ticket}.tmp"));
        let mut f = fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&tmp)?;
        write!(
            f,
            "pid={holder}\npidns={ns}\nstart={start}\nworker={worker}\nkey={key}\n"
        )?;
        fs::rename(&tmp, dir.join(ticket))
    }

    /// A record as written by [`record_in`].
    struct Record {
        path: PathBuf,
        written: SystemTime,
        pidns: String,
        start: u64,
        turn: HeldTurn,
    }

    /// The records in `dir`. Those older than [`MAX_AGE`] are removed on the way.
    fn records(dir: &Path) -> Vec<Record> {
        let Ok(entries) = fs::read_dir(dir) else {
            return Vec::new();
        };
        let now = SystemTime::now();
        let mut out = Vec::new();
        for ent in entries.flatten() {
            let ticket = ent.file_name().to_string_lossy().into_owned();
            let leftover = ticket
                .strip_prefix('.')
                .and_then(|t| t.strip_suffix(".tmp"))
                .is_some_and(valid_ticket);
            if !valid_ticket(&ticket) && !leftover {
                continue;
            }
            let written = ent
                .metadata()
                .and_then(|m| m.modified())
                .unwrap_or(UNIX_EPOCH);
            if now.duration_since(written).unwrap_or_default() > MAX_AGE {
                let _ = fs::remove_file(ent.path());
                continue;
            }
            if leftover {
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
            let (Some(pid), Some(start), Some(pidns)) = (
                field("pid").and_then(|v| v.parse::<u32>().ok()),
                field("start").and_then(|v| v.parse::<u64>().ok()),
                field("pidns"),
            ) else {
                continue;
            };
            out.push(Record {
                path: ent.path(),
                written,
                pidns,
                start,
                turn: HeldTurn {
                    ticket,
                    worker: field("worker").unwrap_or_default(),
                    pid,
                    key: field("key").unwrap_or_default(),
                },
            });
        }
        out
    }

    /// The turn held by `first` or one of its ancestors, among the records in `dir`; of a
    /// process with several (a daemon whose earlier build could not say it ended), the
    /// newest. Records of a process of this pid namespace that is gone are removed.
    pub(super) fn find_in(dir: &Path, first: u32) -> Option<HeldTurn> {
        let ns = pid_namespace()?;
        let mut holders: HashMap<u32, (SystemTime, HeldTurn)> = HashMap::new();
        for rec in records(dir) {
            if rec.pidns != ns {
                continue;
            }
            if !same_process(rec.turn.pid, rec.start) {
                let _ = fs::remove_file(&rec.path);
                continue;
            }
            if holders
                .get(&rec.turn.pid)
                .is_some_and(|(t, _)| *t > rec.written)
            {
                continue;
            }
            holders.insert(rec.turn.pid, (rec.written, rec.turn));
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

    /// The records in `dir` from other pid namespaces placed with `key`.
    pub(super) fn other_namespaces_in(dir: &Path, key: &str) -> Vec<HeldTurn> {
        let Some(ns) = pid_namespace() else {
            return Vec::new();
        };
        records(dir)
            .into_iter()
            .filter(|r| r.pidns != ns && r.turn.key == key)
            .map(|r| r.turn)
            .collect()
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
            fs::create_dir(&dir).unwrap();
            let me = std::process::id();
            record_in(&dir, me, "t-1", "laptop", "k1").unwrap();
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
                    key: "k1".to_string(),
                }
            );
            assert!(find_in(&dir, parent_of(me).unwrap()).is_none());

            // The child's own record goes once the child is gone.
            record_in(&dir, child.id(), "t-2", "laptop", "k1").unwrap();
            child.kill().unwrap();
            child.wait().unwrap();
            assert_eq!(find_in(&dir, me).unwrap().ticket, "t-1");
            assert!(!dir.join("t-2").exists());

            super::super::forget_in(&dir, "t-1");
            assert!(find_in(&dir, me).is_none());
            // Ticket ids that are not plain names are never used as file names.
            record_in(&dir, me, "../escape", "laptop", "k1").unwrap();
            assert!(!tmp.path().join("escape").exists());
        }

        /// The record of a build that ran in another pid namespace (a sandboxed command
        /// killed before `relevo ticket finish`) cannot be checked against its process: it
        /// is offered for a coordinator check to the key that placed it, and it goes once it
        /// is older than any build runs.
        #[test]
        fn records_of_other_pid_namespaces_are_checked_and_age_out() {
            let tmp = tempfile::tempdir().unwrap();
            let dir = tmp.path().join("turns");
            fs::create_dir(&dir).unwrap();
            let me = std::process::id();
            let mut child = std::process::Command::new("sleep")
                .arg("30")
                .spawn()
                .unwrap();
            record_in(&dir, child.id(), "t-gone", "laptop", "k1").unwrap();
            child.kill().unwrap();
            child.wait().unwrap();
            // The same record, as written from inside another pid namespace.
            let path = dir.join("t-gone");
            let text = fs::read_to_string(&path).unwrap();
            let other = text
                .lines()
                .map(|l| {
                    if l.starts_with("pidns=") {
                        "pidns=pid:[4026599999]".to_string()
                    } else {
                        l.to_string()
                    }
                })
                .collect::<Vec<_>>()
                .join("\n");
            fs::write(&path, other + "\n").unwrap();
            assert!(find_in(&dir, me).is_none());
            assert!(path.exists(), "its process cannot be checked from here");
            let offered = other_namespaces_in(&dir, "k1");
            assert_eq!(offered.len(), 1);
            assert_eq!(offered[0].ticket, "t-gone");
            assert!(other_namespaces_in(&dir, "k2").is_empty());

            // Older than any build: gone, whichever namespace wrote it.
            let old = SystemTime::now() - MAX_AGE - std::time::Duration::from_secs(60);
            fs::File::options()
                .write(true)
                .open(&path)
                .unwrap()
                .set_modified(old)
                .unwrap();
            assert!(find_in(&dir, me).is_none());
            assert!(
                !path.exists(),
                "a record older than any build stays forever"
            );
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    /// The records' directory is created private; one others can write to is made private,
    /// and one that is not this user's is refused.
    #[test]
    fn the_records_directory_is_private_and_this_users() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("state/turns");
        assert_eq!(private_dir(&dir), Ok(false));
        let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&dir), 0o700);
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o777)).unwrap();
        assert_eq!(private_dir(&dir), Ok(true));
        assert_eq!(mode(&dir), 0o700);
        if crate::security::current_uid() != 0 {
            let refused = private_dir(Path::new("/")).unwrap_err();
            assert!(refused.contains("belongs to uid 0"), "{refused}");
        }
        let link = tmp.path().join("link");
        std::os::unix::fs::symlink(&dir, &link).unwrap();
        assert_eq!(private_dir(&link), Err("it is not a directory".to_string()));
    }

    /// Fingerprints differ by key and by coordinator, and do not contain the key.
    #[test]
    fn key_fingerprints_tell_keys_apart_without_holding_them() {
        let a = key_fingerprint("http://coord:7700/", "secret-a");
        assert_eq!(a, key_fingerprint("http://coord:7700", "secret-a"));
        assert_ne!(a, key_fingerprint("http://coord:7700", "secret-b"));
        assert_ne!(a, key_fingerprint("http://other:7700", "secret-a"));
        assert!(!a.contains("secret"));
        assert_eq!(a.len(), 32);
        let derived = blake3::derive_key(KEY_FINGERPRINT_CONTEXT, b"http://coord:7700\0secret-a");
        assert_eq!(a, blake3::Hash::from(derived).to_hex()[..32]);
    }
}
