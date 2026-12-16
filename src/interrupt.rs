//! Ctrl-C and SIGTERM in the client commands that place builds (`run`, `test`, `place`),
//! the only ones that call [`install`]. Elsewhere (`relevo mcp` included) nothing here
//! listens, and the signals keep their default effect.
//!
//! Once relevo listens for a signal, the signal no longer ends it by default, so a signal
//! that comes while no phase is waiting for one must not be lost: it is kept here, and a
//! phase that starts after it sees it at once. The phases that wait (a memory turn, an
//! upload, a remote job, a fetch, a local command) stop on it and leave nothing behind (the
//! ticket is cancelled, the job or command stopped), and then relevo dies of the signal
//! ([`die_of`]), so a shell running it in a loop stops too. A second signal ends relevo at
//! once.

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
        // Registered here, before anything else runs, so no signal finds them missing.
        #[cfg(unix)]
        let (mut int, mut term) = {
            use tokio::signal::unix::{SignalKind, signal};
            (
                signal(SignalKind::interrupt()).ok(),
                signal(SignalKind::terminate()).ok(),
            )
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
                    die_of(code);
                }
                tx.send_replace(Some(code));
            }
        });
        rx
    });
}

/// End relevo by the signal that `code` stands for (130 Ctrl-C, 143 SIGTERM), with its
/// default effect, so whoever waits for relevo sees it die of that signal, as it would
/// have without relevo listening.
pub fn die_of(code: i32) -> ! {
    use std::io::Write;
    let _ = std::io::stdout().flush();
    let _ = std::io::stderr().flush();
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

/// Set a local command up to stop with relevo. When relevo runs without a terminal (none
/// of its stdin, stdout and stderr is one) the command gets its own process group, so a
/// signal relevo passes on reaches all it started; at a terminal it stays in relevo's
/// group, where it can use the terminal and a Ctrl-C reaches it directly. On Linux it also gets SIGTERM when relevo dies without passing one on (a
/// Gradle stub's `destroyForcibly`). Returns whether it has its own group.
pub fn prepare_child(cmd: &mut tokio::process::Command) -> bool {
    #[cfg(unix)]
    {
        use std::io::IsTerminal;
        let own_group = !(std::io::stdin().is_terminal()
            || std::io::stdout().is_terminal()
            || std::io::stderr().is_terminal());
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
/// every second. On Ctrl-C or SIGTERM the signal goes on to the command (to its group when
/// it has one; a Ctrl-C at a terminal reached it already), and what is left of it after
/// [`GRACE`] is killed. Returns its exit code, or the signal's.
pub async fn wait_child(
    child: &mut Child,
    own_group: bool,
    mut tick: impl FnMut(u32),
) -> std::io::Result<i32> {
    let pid = child.id().unwrap_or(0);
    let mut ticker = tokio::time::interval(Duration::from_secs(1));
    let signal = signal();
    tokio::pin!(signal);
    let code = loop {
        tokio::select! {
            res = child.wait() => return Ok(res?.code().unwrap_or(1)),
            code = &mut signal => break code,
            _ = ticker.tick() => {
                if pid > 0 {
                    tick(pid);
                }
            }
        }
    };
    stop_child(child, pid, own_group, code).await;
    Ok(code)
}

async fn stop_child(child: &mut Child, pid: u32, own_group: bool, code: i32) {
    #[cfg(unix)]
    if pid > 0 {
        let target = if own_group {
            -(pid as libc::pid_t)
        } else {
            pid as libc::pid_t
        };
        if own_group || code != 130 {
            let sig = if code == 130 {
                libc::SIGINT
            } else {
                libc::SIGTERM
            };
            // SAFETY: kill has no memory effects.
            unsafe { libc::kill(target, sig) };
        }
        let exited = exited_within(child, pid, GRACE).await;
        if own_group || !exited {
            // SAFETY: as above. The command is not reaped yet, so its group's number
            // cannot belong to another group.
            unsafe { libc::kill(target, libc::SIGKILL) };
        }
    }
    #[cfg(not(unix))]
    {
        let _ = (pid, own_group, code);
        let _ = child.start_kill();
    }
    let _ = child.wait().await;
}

/// Whether the command exits within `grace`, left unreaped where the system allows it.
#[cfg(target_os = "linux")]
async fn exited_within(_child: &mut Child, pid: u32, grace: Duration) -> bool {
    let waited = tokio::task::spawn_blocking(move || {
        loop {
            // SAFETY: a zeroed siginfo_t is a valid out-parameter for waitid.
            let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
            let rc = unsafe {
                libc::waitid(
                    libc::P_PID,
                    pid as libc::id_t,
                    &mut info,
                    libc::WEXITED | libc::WNOWAIT,
                )
            };
            if rc == 0 || std::io::Error::last_os_error().kind() != std::io::ErrorKind::Interrupted
            {
                return;
            }
        }
    });
    tokio::time::timeout(grace, waited).await.is_ok()
}

#[cfg(all(unix, not(target_os = "linux")))]
async fn exited_within(child: &mut Child, _pid: u32, grace: Duration) -> bool {
    tokio::time::timeout(grace, child.wait()).await.is_ok()
}
