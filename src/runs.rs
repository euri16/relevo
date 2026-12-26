use std::fs;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

/// Stable, documented CLI exit codes for humans and coding agents.
pub mod exit_code {
    /// Command or build succeeded.
    pub const OK: i32 = 0;
    /// Invalid CLI arguments or configuration error.
    pub const USAGE: i32 = 64;
    /// Authentication or authorization failure (bad token, or client key used on admin API).
    pub const AUTH: i32 = 65;
    /// Requested run ID or placement ticket was not found.
    pub const NOT_FOUND: i32 = 66;
    /// Coordinator or remote service unavailable when local fallback does not apply.
    pub const UNAVAILABLE: i32 = 69;
    /// The command succeeded on a worker but fetching its outputs failed (a failed
    /// command keeps its own code).
    pub const FETCH_FAILED: i32 = 74;
    /// The job did not run: it got no memory turn on this machine (`require_local_turn`).
    /// Nothing was changed, so it can be tried again later.
    pub const NO_TURN: i32 = 75;
    /// Wait operation timed out (`relevo wait --timeout`).
    pub const TIMEOUT: i32 = 124;
    /// Cancelled by SIGINT.
    pub const CANCELLED_INT: i32 = 130;
    /// Cancelled by SIGTERM or explicit `relevo cancel`.
    pub const CANCELLED_TERM: i32 = 143;
}

/// Persistent metadata stored locally for a recorded or detached `relevo run`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunMeta {
    pub id: String,
    pub kind: String,
    pub dir: String,
    pub command: Vec<String>,
    #[serde(default)]
    pub ticket: Option<String>,
    #[serde(default)]
    pub job_id: Option<String>,
    #[serde(default)]
    pub worker: Option<String>,
    #[serde(default)]
    pub worker_url: Option<String>,
    #[serde(default)]
    pub local: bool,
    #[serde(default)]
    pub reason: Option<String>,
    /// Lifecycle state: `starting`, `running`, `finished`, `cancelled`, or `failed`.
    pub state: String,
    #[serde(default)]
    pub runner_pid: Option<u32>,
    #[serde(default)]
    pub exit_code: Option<i32>,
    /// The kernel OOM-killed the command, on this machine or on its worker.
    #[serde(default)]
    pub oom_killed: bool,
    pub started_at: i64,
    #[serde(default)]
    pub finished_at: Option<i64>,
    #[serde(default)]
    pub duration_secs: Option<f64>,
    pub log_path: String,
}

/// Extracted compiler errors and failed test lines from a build log.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ErrorSummary {
    pub errors: Vec<String>,
    pub failed_tests: Vec<String>,
}

/// Structured output returned by `relevo run --json` / `--summary` and `relevo wait`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunResultOutput {
    pub id: String,
    pub state: String,
    pub worker: String,
    pub local: bool,
    pub ticket: Option<String>,
    pub reason: String,
    pub exit_code: i32,
    /// The kernel OOM-killed the command, on this machine or on its worker.
    #[serde(default)]
    pub oom_killed: bool,
    pub duration_secs: f64,
    pub log_path: String,
    pub errors: Vec<String>,
    pub failed_tests: Vec<String>,
}

/// Return the base state directory for local run logs, detached run metadata and memory
/// turn records: `RELEVO_STATE_DIR`, else `$XDG_STATE_HOME/relevo`, else
/// `~/.cache/relevo`, else `$XDG_RUNTIME_DIR/relevo`. Never a shared directory such as
/// `/tmp`, where another user could create it first.
pub fn state_dir() -> Result<PathBuf> {
    state_dir_from(|name| std::env::var(name).ok(), Path::new("/tmp"))
}

/// The state directory the environment `var` names; without one, `<tmp>/relevo-<uid>`,
/// used only once it is a private directory of this user's.
fn state_dir_from(var: impl Fn(&str) -> Option<String>, tmp: &Path) -> Result<PathBuf> {
    let set = |name: &str| var(name).filter(|v| !v.trim().is_empty());
    if let Some(v) = set("RELEVO_STATE_DIR") {
        return Ok(PathBuf::from(v));
    }
    if let Some(v) = set("XDG_STATE_HOME") {
        return Ok(PathBuf::from(v).join("relevo"));
    }
    if let Some(home) = set("HOME") {
        return Ok(PathBuf::from(home).join(".cache/relevo"));
    }
    if let Some(v) = set("XDG_RUNTIME_DIR") {
        return Ok(PathBuf::from(v).join("relevo"));
    }
    // A shared directory: another user may have made the name first, so it is used only
    // once it is a real directory of this user's, made private.
    let dir = tmp.join(format!("relevo-{}", crate::security::current_uid()));
    match crate::security::private_dir(&dir) {
        Ok(_) => Ok(dir),
        Err(why) => anyhow::bail!(
            "no directory for relevo's state: none of RELEVO_STATE_DIR, XDG_STATE_HOME, HOME and XDG_RUNTIME_DIR is set, and {} cannot be used: {why}",
            dir.display()
        ),
    }
}

pub fn run_dir(run_id: &str) -> Result<PathBuf> {
    if run_id.is_empty()
        || run_id.len() > 64
        || !run_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        anyhow::bail!("invalid run id '{run_id}'");
    }
    Ok(state_dir()?.join("runs").join(run_id))
}

pub fn ensure_run_dir(run_id: &str) -> Result<(PathBuf, PathBuf)> {
    let dir = run_dir(run_id)?;
    fs::create_dir_all(&dir)
        .with_context(|| format!("failed to create run dir {}", dir.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(&dir, fs::Permissions::from_mode(0o700));
    }
    let log_path = dir.join("output.log");
    Ok((dir, log_path))
}

pub fn save_run_meta(meta: &RunMeta) -> Result<()> {
    let (dir, _) = ensure_run_dir(&meta.id)?;
    let tmp = dir.join("meta.json.tmp");
    let final_path = dir.join("meta.json");
    let json = serde_json::to_string_pretty(meta)?;
    fs::write(&tmp, json)?;
    fs::rename(&tmp, &final_path)?;
    Ok(())
}

pub fn load_run_meta(run_id: &str) -> Result<Option<RunMeta>> {
    let dir = run_dir(run_id)?;
    let path = dir.join("meta.json");
    if !path.exists() {
        return Ok(None);
    }
    let raw = fs::read_to_string(&path)
        .with_context(|| format!("failed to read run metadata {}", path.display()))?;
    let meta = serde_json::from_str(&raw)
        .with_context(|| format!("failed to parse run metadata {}", path.display()))?;
    Ok(Some(meta))
}

pub fn generate_run_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()[..12].to_string()
}

pub fn now_epoch() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// Extract compilation errors and failed test lines from build output so coding agents
/// can inspect failures without consuming an entire multi-megabyte build log.
pub fn extract_errors_and_failures(log: &str) -> ErrorSummary {
    const MAX_ERRORS: usize = 60;
    const MAX_TESTS: usize = 60;

    let mut errors: Vec<String> = Vec::new();
    let mut failed_tests: Vec<String> = Vec::new();
    let lines: Vec<&str> = log.lines().collect();

    let mut in_gradle_what_went_wrong = false;
    for (idx, raw_line) in lines.iter().enumerate() {
        let line = raw_line.trim();
        if line.is_empty() {
            if in_gradle_what_went_wrong {
                in_gradle_what_went_wrong = false;
            }
            continue;
        }

        if line == "* What went wrong:" {
            in_gradle_what_went_wrong = true;
            continue;
        }
        if line.starts_with("* Try:") || line.starts_with("* Exception is:") {
            in_gradle_what_went_wrong = false;
        }

        // Failed test patterns (Gradle, Cargo, JUnit, pytest, Go, Jest).
        let is_failed_test = (line.ends_with(" FAILED") && !line.starts_with("> Task "))
            || (line.starts_with("test ") && line.ends_with("... FAILED"))
            || line.starts_with("--- FAIL:")
            || line.starts_with("FAILED ")
            || line.contains("AssertionError")
            || line.contains("AssertionFailedError");

        if is_failed_test {
            if failed_tests.len() < MAX_TESTS && !failed_tests.iter().any(|x| x == line) {
                failed_tests.push(line.to_string());
            }
            continue;
        }

        // Compiler / build failure patterns (Kotlin, Java, Rust, GCC/Clang, Gradle, TypeScript).
        let is_error = in_gradle_what_went_wrong
            || line.starts_with("e: ")
            || line.starts_with("error[")
            || line.starts_with("error:")
            || line.starts_with("ERROR:")
            || line.starts_with("FAILURE:")
            || (line.starts_with("> Task ") && line.ends_with(" FAILED"))
            || line.contains(": error:")
            || line.contains("error TS")
            || (line.contains(".java:") && line.contains("error:"))
            || (line.contains(".kt:") && line.contains("error:"));

        if is_error && errors.len() < MAX_ERRORS {
            if !errors.iter().any(|x| x == line) {
                errors.push(line.to_string());
            }
            // Include the immediate next context line for Rust `--> file:line:col` pointers.
            if (line.starts_with("error[") || line.starts_with("error:"))
                && let Some(next) = lines.get(idx + 1)
            {
                let next_trimmed = next.trim();
                if next_trimmed.starts_with("--> ") && errors.len() < MAX_ERRORS {
                    errors.push(next_trimmed.to_string());
                }
            }
        }
    }

    ErrorSummary {
        errors,
        failed_tests,
    }
}

/// Format a concise human/agent summary from a `RunResultOutput`.
pub fn format_summary_text(out: &RunResultOutput) -> String {
    let mut s = String::new();
    s.push_str(&format!(
        "run={} state={} worker={} exit={} duration={:.2}s\n",
        out.id, out.state, out.worker, out.exit_code, out.duration_secs
    ));
    if let Some(ticket) = &out.ticket {
        s.push_str(&format!("ticket={ticket}\n"));
    }
    if out.oom_killed {
        s.push_str("oom_killed=true\n");
    }
    if !out.errors.is_empty() {
        s.push_str("errors:\n");
        for e in &out.errors {
            s.push_str(&format!("  {e}\n"));
        }
    }
    if !out.failed_tests.is_empty() {
        s.push_str("failed_tests:\n");
        for t in &out.failed_tests {
            s.push_str(&format!("  {t}\n"));
        }
    }
    s.push_str(&format!("full_log={}\n", out.log_path));
    s
}

/// Check if a local Unix PID is still alive.
#[cfg(unix)]
pub fn pid_is_alive(pid: u32) -> bool {
    if pid == 0 {
        return false;
    }
    // SAFETY: kill with signal 0 only checks process existence.
    let rc = unsafe { libc::kill(pid as libc::pid_t, 0) };
    rc == 0
}

#[cfg(not(unix))]
pub fn pid_is_alive(_pid: u32) -> bool {
    false
}

/// Read the last `tail` lines (or all lines) of a log file.
pub fn read_log_text(path: &Path, tail: Option<usize>) -> Result<String> {
    let raw = fs::read_to_string(path)
        .with_context(|| format!("failed to read log file {}", path.display()))?;
    match tail {
        Some(n) => {
            let lines: Vec<&str> = raw.lines().collect();
            let start = lines.len().saturating_sub(n);
            let mut out = lines[start..].join("\n");
            if !out.is_empty() {
                out.push('\n');
            }
            Ok(out)
        }
        None => Ok(raw),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The state directory never falls back to a shared directory another user could
    /// create first: without `HOME` it is the user's runtime directory, or there is none.
    #[test]
    fn the_state_directory_is_never_a_shared_one() {
        let env = |pairs: &'static [(&'static str, &'static str)]| {
            move |name: &str| {
                pairs
                    .iter()
                    .find(|(k, _)| *k == name)
                    .map(|(_, v)| v.to_string())
            }
        };
        let tmp = tempfile::tempdir().unwrap();
        assert_eq!(
            state_dir_from(
                env(&[("HOME", "/home/u"), ("XDG_RUNTIME_DIR", "/run/user/1")]),
                tmp.path()
            )
            .unwrap(),
            PathBuf::from("/home/u/.cache/relevo")
        );
        assert_eq!(
            state_dir_from(
                env(&[("HOME", " "), ("XDG_RUNTIME_DIR", "/run/user/1")]),
                tmp.path()
            )
            .unwrap(),
            PathBuf::from("/run/user/1/relevo")
        );
        // Without any, a private directory of this user's in /tmp.
        let own = tmp
            .path()
            .join(format!("relevo-{}", crate::security::current_uid()));
        assert_eq!(state_dir_from(env(&[]), tmp.path()).unwrap(), own);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::symlink_metadata(&own)
                .unwrap()
                .permissions()
                .mode();
            assert_eq!(mode & 0o777, 0o700);
            // A name someone else made first (here a link) is refused.
            let other = tempfile::tempdir().unwrap();
            std::fs::create_dir(other.path().join("elsewhere")).unwrap();
            std::os::unix::fs::symlink(
                other.path().join("elsewhere"),
                other
                    .path()
                    .join(format!("relevo-{}", crate::security::current_uid())),
            )
            .unwrap();
            let err = state_dir_from(env(&[]), other.path())
                .unwrap_err()
                .to_string();
            assert!(err.contains("it is not a directory"), "{err}");
        }
    }

    #[test]
    fn extracts_kotlin_java_rust_gradle_errors_and_failed_tests() {
        let log = r#"
> Task :app:compileKotlin FAILED
e: file:///repo/app/Main.kt:12:5 Unresolved reference: foo
src/lib.rs:42:10: error: mismatched types
error[E0308]: mismatched types
  --> src/main.rs:10:5
com.example.AppTest > parsesInput FAILED
test placement::tests::bad_case ... FAILED
FAILURE: Build failed with an exception.
* What went wrong:
Execution failed for task ':app:compileKotlin'.
> Compilation error. See log for more details
* Try:
> Run with --stacktrace
"#;
        let summary = extract_errors_and_failures(log);
        assert!(
            summary
                .errors
                .iter()
                .any(|e| e.contains("Unresolved reference: foo"))
        );
        assert!(summary.errors.iter().any(|e| e.contains("error[E0308]")));
        assert!(
            summary
                .errors
                .iter()
                .any(|e| e.contains("--> src/main.rs:10:5"))
        );
        assert!(
            summary
                .errors
                .iter()
                .any(|e| e.contains("Execution failed for task"))
        );
        assert_eq!(summary.failed_tests.len(), 2);
        assert!(
            summary
                .failed_tests
                .iter()
                .any(|t| t.contains("parsesInput FAILED"))
        );
    }
}
