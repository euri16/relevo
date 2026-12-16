//! Ctrl-C and SIGTERM in the client commands that place builds (`run`, `test`, `place`),
//! the only ones that call [`install`]. Elsewhere (`relevo mcp` included) nothing here
//! listens, and the signals keep their default effect.
//!
//! Once relevo listens for a signal, the signal no longer ends it by default, so a signal
//! that comes while no phase is waiting for one must not be lost: it is kept here, and a
//! phase that starts after it sees it at once. The phases that wait (a memory turn, an
//! upload, a remote job, a fetch, a local command) stop on it and leave nothing behind (the
//! ticket is cancelled, the job or command stopped), and then relevo ends as
//! [`end_after_signal`] says, so a shell running it in a loop stops too. A second signal
//! ends relevo at once.

use std::sync::OnceLock;
use std::time::Duration;
use tokio::process::Child;
use tokio::sync::watch;

static RECEIVED: OnceLock<watch::Receiver<Option<i32>>> = OnceLock::new();

/// How long a local command has to end after relevo passes a signal on to it.
pub const GRACE: Duration = Duration::from_secs(3);

/// What a phase stopped by a signal returns: the exit code it stands for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Interrupted(pub i32);

impl std::fmt::Display for Interrupted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let signal = if self.0 == 130 { "Ctrl-C" } else { "SIGTERM" };
        write!(f, "interrupted by {signal}")
    }
}

impl std::error::Error for Interrupted {}

/// Start listening for Ctrl-C and SIGTERM, once per process, from inside the runtime.
pub fn install() {
    RECEIVED.get_or_init(|| {
        let (tx, rx) = watch::channel(None);
        // Registered here, before anything else runs, so no signal finds them missing. A
        // signal ignored when relevo started (`relevo run ... &` in a script) stays ignored,
        // and the commands relevo runs inherit that.
        #[cfg(unix)]
        let (mut int, mut term) = {
            use tokio::signal::unix::{SignalKind, signal};
            let int = (!ignored(libc::SIGINT)).then(|| {
                note_where_sigint_comes_from();
                signal(SignalKind::interrupt()).ok()
            });
            let term = (!ignored(libc::SIGTERM)).then(|| signal(SignalKind::terminate()).ok());
            (int.flatten(), term.flatten())
        };
        tokio::spawn(async move {
            loop {
                #[cfg(unix)]
                let code = {
                    let int = async {
                        match int.as_mut() {
                            Some(s) => s.recv().await,
                            None => std::future::pending().await,
                        }
                    };
                    let term = async {
                        match term.as_mut() {
                            Some(s) => s.recv().await,
                            None => std::future::pending().await,
                        }
                    };
                    tokio::select! {
                        _ = int => 130,
                        _ = term => 143,
                    }
                };
                #[cfg(not(unix))]
                let code = {
                    if tokio::signal::ctrl_c().await.is_err() {
                        std::future::pending::<()>().await;
                    }
                    130
                };
                if tx.borrow().is_some() {
                    force_end(code);
                }
                tx.send_replace(Some(code));
            }
        });
        rx
    });
}

/// Whether `sig` was ignored when relevo started.
#[cfg(unix)]
fn ignored(sig: libc::c_int) -> bool {
    // SAFETY: a zeroed sigaction is a valid out-parameter; nothing is changed.
    let mut old: libc::sigaction = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::sigaction(sig, std::ptr::null(), &mut old) };
    rc == 0 && old.sa_sigaction == libc::SIG_IGN
}

/// Whether the last SIGINT came from the terminal (Ctrl-C), which sends it to the whole
/// foreground process group, rather than to relevo alone (`kill -INT`, an IDE's stop).
#[cfg(target_os = "linux")]
static SIGINT_FROM_TERMINAL: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

#[cfg(target_os = "linux")]
fn note_where_sigint_comes_from() {
    // SAFETY: the action only stores to an atomic, which is async-signal-safe. Registered
    // before tokio's, so it has run by the time the listener wakes up.
    let _ = unsafe {
        signal_hook_registry::register_sigaction(libc::SIGINT, |info: &libc::siginfo_t| {
            SIGINT_FROM_TERMINAL.store(
                info.si_code == libc::SI_KERNEL,
                std::sync::atomic::Ordering::SeqCst,
            );
        })
    };
}

#[cfg(all(unix, not(target_os = "linux")))]
fn note_where_sigint_comes_from() {}

#[cfg(target_os = "linux")]
fn sigint_from_terminal() -> bool {
    SIGINT_FROM_TERMINAL.load(std::sync::atomic::Ordering::SeqCst)
}

/// Elsewhere the sender is not known: a SIGINT counts as the terminal's when relevo's
/// process group is in the terminal's foreground, where a Ctrl-C reaches all of it.
#[cfg(all(unix, not(target_os = "linux")))]
fn sigint_from_terminal() -> bool {
    use std::os::fd::AsRawFd;
    let Ok(tty) = std::fs::File::open("/dev/tty") else {
        return false;
    };
    // SAFETY: plain queries on an open descriptor.
    unsafe { libc::tcgetpgrp(tty.as_raw_fd()) == libc::getpgrp() }
}

/// The local commands running now: a pid, or a process group as its negative.
static CHILDREN: std::sync::Mutex<Vec<i32>> = std::sync::Mutex::new(Vec::new());

/// A second signal: kill the local commands still running and die of it.
fn force_end(code: i32) -> ! {
    #[cfg(unix)]
    for target in CHILDREN.lock().map(|c| c.clone()).unwrap_or_default() {
        // SAFETY: kill has no memory effects.
        unsafe { libc::kill(target, libc::SIGKILL) };
    }
    die_of(code)
}

/// How the local command that ran when a signal came ended: its exit code, or the signal
/// it died of.
#[derive(Debug, Clone, Copy)]
enum LocalEnd {
    Exited(i32),
    Signaled(i32),
}

static LOCAL_END: std::sync::Mutex<Option<LocalEnd>> = std::sync::Mutex::new(None);

/// After a command, end relevo the way a shell expects once a signal came. A local command
/// that ran then decides: if it died of a signal, relevo dies of it (of the one relevo got
/// when relevo itself killed the command); if it exited with 128 plus the number of the
/// signal relevo got (a JVM), relevo dies of that signal; any other exit is the command
/// handling the signal, and relevo exits with its code. With no local command running then
/// (a turn wait, an upload, a remote job, a fetch), relevo dies of the signal.
pub fn end_after_signal() {
    let local = LOCAL_END.lock().ok().and_then(|end| *end);
    match (received(), local) {
        #[cfg(unix)]
        (_, Some(LocalEnd::Signaled(sig))) if sig == libc::SIGINT || sig == libc::SIGTERM => {
            die_of(128 + sig)
        }
        (Some(code), Some(LocalEnd::Signaled(_))) => die_of(code),
        (Some(code), Some(LocalEnd::Exited(exit))) if exit == code => die_of(code),
        (Some(_), Some(LocalEnd::Exited(_))) | (None, _) => {}
        (Some(code), None) => die_of(code),
    }
}

/// End relevo by the signal that `code` stands for (130 Ctrl-C, 143 SIGTERM), with its
/// default effect, so whoever waits for relevo sees it die of that signal, as it would
/// have without relevo listening. Nothing is flushed: output still buffered is lost rather
/// than waited for, since a stdout nobody reads (a pager, a paused terminal) would block
/// relevo here, a second signal included.
pub fn die_of(code: i32) -> ! {
    #[cfg(unix)]
    {
        let sig = if code == 130 {
            libc::SIGINT
        } else {
            libc::SIGTERM
        };
        // SAFETY: restoring the default action and raising the signal end the process.
        unsafe {
            libc::signal(sig, libc::SIG_DFL);
            libc::raise(sig);
        }
    }
    std::process::exit(code)
}

/// The exit code of the signal received, if one was.
pub fn received() -> Option<i32> {
    RECEIVED.get().and_then(|rx| *rx.borrow())
}

/// Wait for Ctrl-C or SIGTERM and return the exit code it stands for (130 or 143). Ready
/// at once when one came already; never ready when nothing listens ([`install`]).
pub async fn signal() -> i32 {
    let Some(rx) = RECEIVED.get() else {
        return std::future::pending().await;
    };
    let mut rx = rx.clone();
    loop {
        if let Some(code) = *rx.borrow_and_update() {
            return code;
        }
        if rx.changed().await.is_err() {
            // The listener's runtime is gone (a test's); no signal will come.
            std::future::pending::<()>().await;
        }
    }
}

/// Await `fut` unless a signal comes first.
pub async fn or_signal<T>(fut: impl std::future::Future<Output = T>) -> Result<T, Interrupted> {
    tokio::select! {
        out = fut => Ok(out),
        code = signal() => Err(Interrupted(code)),
    }
}

/// Whether relevo has a controlling terminal (a shell, an IDE's terminal), whose job
/// control and prompts (`/dev/tty`, as ssh and git use for passphrases) its commands keep.
/// Sandboxes, daemons and services have none.
fn has_controlling_terminal() -> bool {
    static CTTY: OnceLock<bool> = OnceLock::new();
    *CTTY.get_or_init(|| {
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            std::fs::OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_NOCTTY)
                .open("/dev/tty")
                .is_ok()
        }
        #[cfg(not(unix))]
        true
    })
}

/// Set a local command up to stop with relevo. Without a controlling terminal the command
/// gets its own process group, so a signal relevo passes on reaches all it started; with
/// one it stays in relevo's group, where it keeps the terminal's job control (Ctrl-C,
/// Ctrl-Z) and prompts. On Linux it also gets SIGTERM when relevo dies without passing one
/// on (a Gradle stub's `destroyForcibly`). Returns whether it has its own group.
pub fn prepare_child(cmd: &mut tokio::process::Command) -> bool {
    #[cfg(unix)]
    {
        let own_group = !has_controlling_terminal();
        if own_group {
            cmd.process_group(0);
        }
        #[cfg(target_os = "linux")]
        {
            let parent = std::process::id() as libc::pid_t;
            // SAFETY: only async-signal-safe calls between fork and exec.
            unsafe {
                cmd.pre_exec(move || {
                    if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGTERM) != 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                    // relevo died before the line above: nothing would stop the command.
                    if libc::getppid() != parent {
                        libc::_exit(143);
                    }
                    Ok(())
                });
            }
        }
        own_group
    }
    #[cfg(not(unix))]
    {
        let _ = cmd;
        false
    }
}

/// Wait for a local command set up with [`prepare_child`], calling `tick` with its pid
/// every second. On Ctrl-C or SIGTERM the command gets the signal and ends in its own time
/// ([`stop_child`]). Returns its exit code, or 128 plus the signal it died of.
pub async fn wait_child(
    child: &mut Child,
    own_group: bool,
    mut tick: impl FnMut(u32),
) -> std::io::Result<i32> {
    let pid = child.id().unwrap_or(0);
    let _running = Running::new(pid, own_group);
    let mut ticker = tokio::time::interval(Duration::from_secs(1));
    let signal = signal();
    tokio::pin!(signal);
    let status = loop {
        tokio::select! {
            res = child.wait() => break res?,
            code = &mut signal => break stop_child(child, pid, own_group, code).await?,
            _ = ticker.tick() => {
                if pid > 0 {
                    tick(pid);
                }
            }
        }
    };
    #[cfg(unix)]
    let died_of = std::os::unix::process::ExitStatusExt::signal(&status);
    #[cfg(not(unix))]
    let died_of: Option<i32> = None;
    // A Ctrl-C at a terminal may end the command before relevo notes its own.
    #[cfg(unix)]
    let ours = matches!(died_of, Some(s) if s == libc::SIGINT || s == libc::SIGTERM);
    #[cfg(not(unix))]
    let ours = false;
    let code = died_of.map_or_else(|| status.code().unwrap_or(1), |sig| 128 + sig);
    // Only where relevo listens: the MCP server ends as its own signals say.
    if RECEIVED.get().is_some()
        && (received().is_some() || ours)
        && let Ok(mut end) = LOCAL_END.lock()
    {
        *end = Some(died_of.map_or(LocalEnd::Exited(code), LocalEnd::Signaled));
    }
    Ok(code)
}

/// A local command in [`CHILDREN`] while it runs.
struct Running(i32);

impl Running {
    fn new(pid: u32, own_group: bool) -> Self {
        let target = if own_group { -(pid as i32) } else { pid as i32 };
        if let Ok(mut c) = CHILDREN.lock() {
            c.push(target);
        }
        Self(target)
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        if let Ok(mut c) = CHILDREN.lock()
            && let Some(i) = c.iter().position(|t| *t == self.0)
        {
            c.remove(i);
        }
    }
}

/// Pass a signal on to a local command and wait for it. Without a terminal its whole group
/// gets the signal and [`GRACE`] to end, and what is left then is killed. At a terminal it
/// shares relevo's group: a Ctrl-C typed there reached it already, a signal sent to relevo
/// alone is passed on, and nothing kills it on a timer, since some tools take a while to
/// stop cleanly; a second signal ends it at once ([`force_end`]).
async fn stop_child(
    child: &mut Child,
    pid: u32,
    own_group: bool,
    code: i32,
) -> std::io::Result<std::process::ExitStatus> {
    #[cfg(unix)]
    if pid > 0 {
        let sig = if code == 130 {
            libc::SIGINT
        } else {
            libc::SIGTERM
        };
        if own_group {
            stop_group(pid, sig, GRACE, Some(child)).await;
        } else if !(sig == libc::SIGINT && sigint_from_terminal()) {
            // SAFETY: kill has no memory effects.
            unsafe { libc::kill(pid as libc::pid_t, sig) };
        }
    }
    #[cfg(not(unix))]
    {
        let _ = (pid, own_group, code);
        let _ = child.start_kill();
    }
    child.wait().await
}

/// Send `sig` to process group `pgid` and give it `grace` to end, then kill what is left.
/// The group is watched as a whole, so processes its leader started get the grace too
/// when the leader ends at once. `leader` is the group's leader, if this process started
/// it: where the group cannot be read past a zombie leader (not Linux), it is reaped.
#[cfg(unix)]
pub async fn stop_group(pgid: u32, sig: libc::c_int, grace: Duration, leader: Option<&mut Child>) {
    let group = -(pgid as libc::pid_t);
    // SAFETY: kill has no memory effects.
    unsafe { libc::kill(group, sig) };
    let deadline = tokio::time::Instant::now() + grace;
    #[cfg(target_os = "linux")]
    let _ = leader;
    #[cfg(not(target_os = "linux"))]
    let mut leader = leader;
    loop {
        #[cfg(not(target_os = "linux"))]
        if let Some(c) = leader.as_mut() {
            let _ = c.try_wait();
        }
        if !group_has_live_members(pgid) {
            return;
        }
        if tokio::time::Instant::now() >= deadline {
            // SAFETY: as above. On Linux the leader is not reaped yet, so the group's
            // number cannot belong to another group.
            unsafe { libc::kill(group, libc::SIGKILL) };
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Whether process group `pgid` has a process that is not a zombie. Exact while its leader
/// is a zombie (not reaped), which keeps the group's number from being reused.
#[cfg(target_os = "linux")]
pub fn group_has_live_members(pgid: u32) -> bool {
    let Ok(entries) = std::fs::read_dir("/proc") else {
        return false;
    };
    entries.flatten().any(|e| {
        let name = e.file_name();
        let Some(pid) = name
            .to_str()
            .filter(|n| n.bytes().all(|b| b.is_ascii_digit()))
        else {
            return false;
        };
        let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat")) else {
            return false;
        };
        // After the command name: state, ppid, pgrp.
        let Some((_, rest)) = stat.rsplit_once(')') else {
            return false;
        };
        let mut fields = rest.split_whitespace();
        let state = fields.next();
        let pgrp = fields.nth(1).and_then(|p| p.parse::<u32>().ok());
        pgrp == Some(pgid) && !matches!(state, Some("Z") | Some("X"))
    })
}

/// Elsewhere, whether any process is left in the group (a zombie leader counts).
#[cfg(all(unix, not(target_os = "linux")))]
pub fn group_has_live_members(pgid: u32) -> bool {
    // SAFETY: signal 0 only checks.
    unsafe { libc::kill(-(pgid as libc::pid_t), 0) == 0 }
}
