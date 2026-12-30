//! Whether the kernel OOM-killed a job the client ran on this machine.
//!
//! A worker owns the cgroup of each job and reads its counters after the job ends. The
//! client does not: `isolate_command` moves the job into a unit of someone else's (a
//! systemd scope, for example), and systemd removes that cgroup, with its counters, as
//! soon as the kill leaves it empty, usually before relevo sees the job end. So a thread
//! follows the `memory.events` of the job's cgroup while the job runs. The kernel counts
//! the kill and wakes whoever polls the file before the killed process has given its
//! memory back, so the count is read while the cgroup still exists.

use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::memory::{cgroup_v2_dir_of, parse_limit_ooms, parse_oom_kills};

/// How often the thread looks whether the job moved to a cgroup of its own.
const MOVE_CHECK: Duration = Duration::from_millis(50);

/// How often it looks again once the job is in its own cgroup. A kill wakes it at once.
const OWN_CHECK: Duration = Duration::from_secs(1);

/// The code of a job that died of SIGKILL, as relevo and shells report it.
const SIGKILLED: i32 = 128 + 9;

/// The job's cgroup and the OOM kills counted in it.
#[derive(Debug, Default)]
struct Seen {
    dir: Option<PathBuf>,
    /// The job shares this cgroup with relevo, and so with whatever else runs in it.
    shared: bool,
    /// The count when the job was first seen in it.
    before: u64,
    now: u64,
    /// The same two counts, of the times the cgroup's own limit ran out.
    limit_before: u64,
    limit_now: u64,
}

/// Whether the kernel OOM-killed a job.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LocalOom {
    /// It did, whatever limit ran out.
    pub killed: bool,
    /// The limit that ran out was that of the job's own unit, so the job needs more than
    /// the unit gave it.
    pub outgrew_unit: bool,
}

impl Seen {
    fn count(&mut self, raw: &str) {
        self.now = self.now.max(parse_oom_kills(raw));
        self.limit_now = self.limit_now.max(parse_limit_ooms(raw));
    }

    fn oom(&self, code: i32) -> LocalOom {
        let killed = self.oom_killed(code);
        LocalOom {
            killed,
            outgrew_unit: killed && !self.shared && self.limit_now > self.limit_before,
        }
    }

    /// Whether a job that ended with `code` was OOM-killed. In a cgroup of its own, every
    /// kill counted is the job's, and it may end with any failure (a shell or a build tool
    /// whose child was killed, or the SIGTERM systemd sends to the rest of the unit). In a
    /// cgroup it shares, a kill may be of something else, so the job must have died of
    /// SIGKILL too.
    fn oom_killed(&self, code: i32) -> bool {
        self.now > self.before
            && if self.shared {
                code == SIGKILLED
            } else {
                code != 0
            }
    }
}

/// Follows a local job until [`OomWatch::finish`].
pub struct OomWatch {
    seen: Arc<Mutex<Seen>>,
    done: Arc<AtomicBool>,
}

impl OomWatch {
    /// Follow the job whose process is `pid`. Off Linux, or without cgroup v2, nothing is
    /// ever counted.
    pub fn start(pid: Option<u32>) -> Self {
        let own = cgroup_v2_dir_of("self");
        match pid {
            Some(pid) => Self::follow(own, move || cgroup_v2_dir_of(&pid.to_string())),
            None => Self::follow(own, || None),
        }
    }

    /// Follow the job whose cgroup is the one `job_dir` answers at each moment, for a
    /// relevo that runs in `own`.
    fn follow(
        own: Option<PathBuf>,
        job_dir: impl Fn() -> Option<PathBuf> + Send + 'static,
    ) -> Self {
        let watch = Self {
            seen: Arc::default(),
            done: Arc::default(),
        };
        let mut follower = Follower {
            own,
            seen: watch.seen.clone(),
            events: None,
        };
        // The first look is here, so the count before the job is taken before it runs far.
        follower.look(job_dir());
        let done = watch.done.clone();
        let _ = std::thread::Builder::new()
            .name("relevo-oom".to_string())
            .spawn(move || {
                while !done.load(Ordering::Relaxed) {
                    follower.wait();
                    follower.look(job_dir());
                }
            });
        watch
    }

    /// Whether the job, which has just ended with `code`, was OOM-killed.
    pub fn finish(self, code: i32) -> LocalOom {
        let Ok(mut seen) = self.seen.lock() else {
            return LocalOom::default();
        };
        // A cgroup that outlives the job has the final count.
        if let Some(raw) = seen
            .dir
            .as_ref()
            .and_then(|dir| fs::read_to_string(dir.join("memory.events")).ok())
        {
            seen.count(&raw);
        }
        seen.oom(code)
    }
}

impl Drop for OomWatch {
    fn drop(&mut self) {
        self.done.store(true, Ordering::Relaxed);
    }
}

struct Follower {
    own: Option<PathBuf>,
    seen: Arc<Mutex<Seen>>,
    /// `memory.events` of the cgroup in `seen`, while it exists.
    events: Option<File>,
}

impl Follower {
    /// Read the count of the cgroup being followed, then go to `dir` if the job is there
    /// now.
    fn look(&mut self, dir: Option<PathBuf>) {
        let Ok(mut seen) = self.seen.lock() else {
            return;
        };
        if let Some(file) = &mut self.events {
            match read_again(file) {
                Ok(raw) => seen.count(&raw),
                Err(_) => self.events = None,
            }
        }
        if dir.is_none() || dir == seen.dir {
            return;
        }
        let Some((file, raw)) = dir.as_ref().and_then(|dir| {
            let mut file = File::open(dir.join("memory.events")).ok()?;
            let raw = read_again(&mut file).ok()?;
            Some((file, raw))
        }) else {
            return;
        };
        let kills = parse_oom_kills(&raw);
        let limit_ooms = parse_limit_ooms(&raw);
        *seen = Seen {
            shared: dir == self.own,
            dir,
            before: kills,
            now: kills,
            limit_before: limit_ooms,
            limit_now: limit_ooms,
        };
        self.events = Some(file);
    }

    /// Wait until the count may have changed, or it is time to look again.
    fn wait(&self) {
        let own_cgroup = self
            .seen
            .lock()
            .is_ok_and(|seen| seen.dir.is_some() && !seen.shared);
        let timeout = if own_cgroup { OWN_CHECK } else { MOVE_CHECK };
        match &self.events {
            Some(file) => wait_for_change(file, timeout),
            None => std::thread::sleep(timeout),
        }
    }
}

fn read_again(file: &mut File) -> std::io::Result<String> {
    file.seek(SeekFrom::Start(0))?;
    let mut raw = String::new();
    file.read_to_string(&mut raw)?;
    Ok(raw)
}

/// Wait until the kernel says that a cgroup file changed since it was last read, at most
/// `timeout`. Answers at once when the cgroup is gone, and the next read then fails.
#[cfg(target_os = "linux")]
fn wait_for_change(file: &File, timeout: Duration) {
    use std::os::fd::AsRawFd;
    let mut fd = libc::pollfd {
        fd: file.as_raw_fd(),
        events: libc::POLLPRI,
        revents: 0,
    };
    // SAFETY: one valid pollfd, whose descriptor stays open during the call.
    let rc = unsafe { libc::poll(&mut fd, 1, timeout.as_millis() as libc::c_int) };
    if rc < 0 {
        std::thread::sleep(MOVE_CHECK);
    }
}

#[cfg(not(target_os = "linux"))]
fn wait_for_change(_file: &File, timeout: Duration) {
    std::thread::sleep(timeout);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;
    use std::time::Instant;

    /// A directory that stands in for a cgroup, with `kills` counted.
    fn cgroup(root: &Path, name: &str, kills: u64) -> PathBuf {
        let dir = root.join(name);
        fs::create_dir_all(&dir).unwrap();
        count(&dir, kills);
        dir
    }

    fn count(dir: &Path, kills: u64) {
        // Written in place, so the file already open sees it.
        fs::write(
            dir.join("memory.events"),
            format!("low 0\nhigh 0\nmax 9\noom {kills}\noom_kill {kills}\noom_group_kill 0\n"),
        )
        .unwrap();
    }

    fn wait_until(what: &str, ok: impl Fn() -> bool) {
        let start = Instant::now();
        while !ok() {
            assert!(start.elapsed() < Duration::from_secs(10), "never: {what}");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// A job that starts in relevo's cgroup and that the returned slot moves elsewhere.
    fn job_in(own: &Path) -> (OomWatch, Arc<Mutex<PathBuf>>) {
        let at = Arc::new(Mutex::new(own.to_path_buf()));
        let job = at.clone();
        let watch = OomWatch::follow(Some(own.to_path_buf()), move || {
            Some(job.lock().unwrap().clone())
        });
        (watch, at)
    }

    fn move_to(watch: &OomWatch, at: &Mutex<PathBuf>, dir: &Path) {
        *at.lock().unwrap() = dir.to_path_buf();
        wait_until("the job's own cgroup is followed", || {
            watch.seen.lock().unwrap().dir.as_deref() == Some(dir)
        });
    }

    #[test]
    fn a_kill_counts_after_the_jobs_own_cgroup_is_gone() {
        let tmp = tempfile::tempdir().unwrap();
        let own = cgroup(tmp.path(), "agents", 4);
        let unit = cgroup(tmp.path(), "build.scope", 0);
        let (watch, at) = job_in(&own);
        move_to(&watch, &at, &unit);

        count(&unit, 1);
        wait_until("the kill is counted", || {
            watch.seen.lock().unwrap().now == 1
        });
        fs::remove_dir_all(&unit).unwrap();
        // What /proc says of a job whose cgroup was removed.
        *at.lock().unwrap() = tmp.path().join("build.scope (deleted)");
        std::thread::sleep(MOVE_CHECK * 2);
        assert_eq!(
            watch.finish(143),
            LocalOom {
                killed: true,
                outgrew_unit: true
            }
        );
    }

    #[test]
    fn a_kill_from_a_limit_above_the_unit_does_not_say_the_job_outgrew_it() {
        let tmp = tempfile::tempdir().unwrap();
        let own = cgroup(tmp.path(), "agents", 0);
        let unit = cgroup(tmp.path(), "build.scope", 0);
        let (watch, at) = job_in(&own);
        move_to(&watch, &at, &unit);
        // The kill counts in the unit; the limit that ran out counts above it.
        fs::write(
            unit.join("memory.events"),
            "low 0\nhigh 0\nmax 0\noom 0\noom_kill 1\noom_group_kill 0\n",
        )
        .unwrap();
        assert_eq!(
            watch.finish(SIGKILLED),
            LocalOom {
                killed: true,
                outgrew_unit: false
            }
        );
    }

    #[test]
    fn a_failure_without_a_kill_is_not_an_oom_kill() {
        let tmp = tempfile::tempdir().unwrap();
        let own = cgroup(tmp.path(), "agents", 4);
        // Kills from before the job came to a unit are not the job's.
        let unit = cgroup(tmp.path(), "build.scope", 2);
        let (watch, at) = job_in(&own);
        move_to(&watch, &at, &unit);
        assert_eq!(watch.finish(SIGKILLED), LocalOom::default());
    }

    #[test]
    fn a_job_that_succeeds_was_not_killed() {
        let tmp = tempfile::tempdir().unwrap();
        let own = cgroup(tmp.path(), "agents", 0);
        let unit = cgroup(tmp.path(), "build.scope", 0);
        let (watch, at) = job_in(&own);
        move_to(&watch, &at, &unit);
        count(&unit, 1);
        assert_eq!(watch.finish(0), LocalOom::default());
    }

    #[test]
    fn in_a_shared_cgroup_the_job_must_have_died_of_sigkill() {
        let tmp = tempfile::tempdir().unwrap();
        let own = cgroup(tmp.path(), "agents", 4);
        for (kills, code, oom_killed) in [
            (5, SIGKILLED, true),
            // Something else in the cgroup was killed while the job failed by itself.
            (6, 1, false),
            // Someone sent the job a SIGKILL.
            (6, SIGKILLED, false),
        ] {
            let (watch, _at) = job_in(&own);
            count(&own, kills);
            // The limit of a cgroup it shares is not the job's own.
            let expected = LocalOom {
                killed: oom_killed,
                outgrew_unit: false,
            };
            assert_eq!(watch.finish(code), expected, "kills={kills} code={code}");
        }
    }

    #[test]
    fn without_a_cgroup_nothing_is_counted() {
        let watch = OomWatch::follow(None, || None);
        assert_eq!(watch.finish(SIGKILLED), LocalOom::default());
    }
}
