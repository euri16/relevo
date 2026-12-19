//! The client's local isolation hook (`isolate_command` in `client.toml`).
//!
//! Before the client runs a command on this machine that is not a Gradle build, it can
//! call a command that moves the job into a memory-capped unit of its own, such as
//! `stack build isolate --mb {mb}`, which caps the process that called it and that
//! process's children. relevo does not call the hook from its own process: it starts the
//! job as `relevo isolate-exec --hook <hook> -- <command>`, which runs the hook and then
//! replaces itself with the command. So the hook's parent is the process that becomes the
//! job, each job gets its own unit (shards that run here in parallel too), and relevo stays
//! outside it, free to report how the job ended even when the unit kills it.
//!
//! Gradle builds are left out: a Gradle init script, which runs in the build's own JVM,
//! isolates those better. A hook that fails, hangs or cannot start never stops the job: it
//! runs without isolation, with a note.

use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;

/// The hidden subcommand that runs the hook and then becomes the job.
pub const SUBCOMMAND: &str = "isolate-exec";

/// Longest the hook may take before the job runs without it.
const HOOK_TIMEOUT: Duration = Duration::from_secs(30);

/// The hook to run before one local job, with `{mb}` replaced by the job's memory turn.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Isolation {
    hook: String,
}

impl Isolation {
    /// The isolation for a local job of `kind` running `command` with a memory turn of
    /// `mb` megabytes: `template` with every `{mb}` replaced. `None` when no hook is set
    /// (or it is blank), when the job is a Gradle build, and off Unix.
    pub fn for_job(
        template: Option<&str>,
        kind: &str,
        command: &[String],
        mb: u64,
    ) -> Option<Self> {
        let template = template.map(str::trim).filter(|t| !t.is_empty())?;
        if !cfg!(unix) || is_gradle(kind, command) {
            return None;
        }
        Some(Self {
            hook: template.replace("{mb}", &mb.to_string()),
        })
    }

    /// The hook command line, as it will run.
    pub fn hook(&self) -> &str {
        &self.hook
    }

    /// The command that runs the hook and then `command` in its place, or `None` when
    /// relevo cannot find its own executable to start it with.
    pub fn command(&self, command: &[String]) -> Option<tokio::process::Command> {
        let exe = own_executable()?;
        let mut cmd = tokio::process::Command::new(exe);
        cmd.arg(SUBCOMMAND)
            .arg("--hook")
            .arg(&self.hook)
            .arg("--")
            .args(command);
        Some(cmd)
    }
}

/// Whether a job is a Gradle build: its kind is `gradle`, or its program is `gradlew` or
/// `gradle`.
pub fn is_gradle(kind: &str, command: &[String]) -> bool {
    if kind == "gradle" {
        return true;
    }
    let Some(program) = command.first() else {
        return false;
    };
    let name = program.rsplit(['/', '\\']).next().unwrap_or(program);
    matches!(name, "gradlew" | "gradlew.bat" | "gradle" | "gradle.bat")
}

fn own_executable() -> Option<PathBuf> {
    // The running binary even when it was replaced on disk since it started.
    #[cfg(target_os = "linux")]
    {
        let exe = PathBuf::from("/proc/self/exe");
        if exe.exists() {
            return Some(exe);
        }
    }
    std::env::current_exe().ok()
}

/// Body of `relevo isolate-exec`: run `hook`, then replace this process with `command`.
/// Returns only when the command cannot be started, with the code to exit with (127 when
/// it does not exist, 126 otherwise), as a shell does.
#[cfg(unix)]
pub fn exec_isolated(hook: &str, command: &[String]) -> i32 {
    use std::os::unix::process::CommandExt;

    run_hook(hook);
    let Some((program, args)) = command.split_first() else {
        eprintln!("[relevo] isolate-exec: no command to run");
        return 127;
    };
    let err = std::process::Command::new(program).args(args).exec();
    eprintln!("[relevo] failed to run local command '{program}': {err}");
    if err.kind() == std::io::ErrorKind::NotFound {
        127
    } else {
        126
    }
}

#[cfg(not(unix))]
pub fn exec_isolated(_hook: &str, _command: &[String]) -> i32 {
    eprintln!("[relevo] isolate-exec is only available on Unix");
    126
}

/// Run the hook with this process as its parent and wait for it, at most [`HOOK_TIMEOUT`].
/// Says in one line on stderr what it printed, or why the job runs without isolation.
#[cfg(unix)]
fn run_hook(hook: &str) {
    use std::io::Read;
    use std::time::Instant;

    let argv: Vec<&str> = hook.split_whitespace().collect();
    let Some((program, args)) = argv.split_first() else {
        return;
    };
    let child = std::process::Command::new(program)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn();
    let mut child = match child {
        Ok(child) => child,
        Err(err) => {
            eprintln!(
                "[relevo] isolate_command could not start ({program}: {err}); running without isolation"
            );
            return;
        }
    };
    // Read both pipes on threads, so a chatty hook never blocks on a full pipe.
    let read = |pipe: Option<Box<dyn Read + Send>>| {
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let mut buf = Vec::new();
            if let Some(mut pipe) = pipe {
                let _ = pipe.read_to_end(&mut buf);
            }
            let _ = tx.send(buf);
        });
        rx
    };
    let stdout = read(
        child
            .stdout
            .take()
            .map(|p| Box::new(p) as Box<dyn Read + Send>),
    );
    let stderr = read(
        child
            .stderr
            .take()
            .map(|p| Box::new(p) as Box<dyn Read + Send>),
    );

    let deadline = Instant::now() + HOOK_TIMEOUT;
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(20));
            }
            Ok(None) => {
                let _ = child.kill();
                let _ = child.wait();
                eprintln!(
                    "[relevo] isolate_command did not finish in {} s; running without isolation",
                    HOOK_TIMEOUT.as_secs()
                );
                return;
            }
            Err(err) => {
                eprintln!("[relevo] isolate_command failed ({err}); running without isolation");
                return;
            }
        }
    };
    // A process the hook left behind may hold its pipes open: do not wait for it.
    let collect = |rx: std::sync::mpsc::Receiver<Vec<u8>>| {
        rx.recv_timeout(Duration::from_secs(1)).unwrap_or_default()
    };
    let (stdout, stderr) = (collect(stdout), collect(stderr));
    if status.success() {
        if let Some(line) = last_line(&stdout) {
            eprintln!("[relevo] isolated: {line}");
        }
        return;
    }
    let status = match status.code() {
        Some(code) => format!("exit {code}"),
        None => "killed by a signal".to_string(),
    };
    let detail = last_line(&stderr)
        .or_else(|| last_line(&stdout))
        .map(|line| format!(": {line}"))
        .unwrap_or_default();
    eprintln!("[relevo] isolate_command failed ({status}{detail}); running without isolation");
}

fn last_line(bytes: &[u8]) -> Option<String> {
    String::from_utf8_lossy(bytes)
        .lines()
        .map(str::trim)
        .rfind(|l| !l.is_empty())
        .map(String::from)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(list: &[&str]) -> Vec<String> {
        list.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn hook_gets_the_memory_turn_in_place_of_mb() {
        let iso = Isolation::for_job(
            Some("stack build isolate --mb {mb}"),
            "default",
            &args(&["cargo", "test"]),
            2048,
        )
        .unwrap();
        assert_eq!(iso.hook(), "stack build isolate --mb 2048");
    }

    #[test]
    fn no_hook_without_a_template() {
        let cmd = args(&["cargo", "test"]);
        assert_eq!(Isolation::for_job(None, "default", &cmd, 512), None);
        assert_eq!(Isolation::for_job(Some("  "), "default", &cmd, 512), None);
    }

    #[test]
    fn gradle_builds_are_not_isolated() {
        let hook = Some("isolate --mb {mb}");
        for cmd in [
            args(&["./gradlew", "build"]),
            args(&["/repo/gradlew", "test"]),
            args(&["gradle", "assemble"]),
            args(&["gradlew.bat", "build"]),
        ] {
            assert_eq!(
                Isolation::for_job(hook, "default", &cmd, 512),
                None,
                "{cmd:?}"
            );
        }
        assert_eq!(
            Isolation::for_job(hook, "gradle", &args(&["sh", "build.sh"]), 512),
            None
        );
        assert!(Isolation::for_job(hook, "default", &args(&["./gradlew-lint.sh"]), 512).is_some());
    }

    #[test]
    fn last_line_skips_blank_lines() {
        assert_eq!(last_line(b"a\nb\n\n"), Some("b".to_string()));
        assert_eq!(last_line(b"  \n"), None);
    }
}
