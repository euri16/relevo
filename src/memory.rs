use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use tokio::process::Command;
use tracing::warn;

use crate::config::{DetailedMemorySource, MemorySource, MemorySourceSpec};
use crate::protocol::LiveDaemonInfo;

/// Evaluate one or more configured memory sources and return `(min_free_mb, total_mb)`.
/// The lowest reported free memory across all sources wins.
pub async fn read_memory_sources_mb(
    sources: &[MemorySourceSpec],
    default_cgroup_path: Option<&Path>,
    default_cmd_timeout_secs: u64,
) -> (u64, u64) {
    if sources.is_empty() {
        return read_memory_mb(MemorySource::Machine, default_cgroup_path);
    }

    let mut min_free: Option<u64> = None;
    let mut min_total: Option<u64> = None;

    for src in sources {
        let reading: (u64, Option<u64>) = match src {
            MemorySourceSpec::Simple(s) => {
                let (f, t) = read_memory_mb(*s, default_cgroup_path);
                (f, Some(t))
            }
            MemorySourceSpec::Detailed(DetailedMemorySource::Machine) => {
                let (f, t) = read_memory_mb(MemorySource::Machine, None);
                (f, Some(t))
            }
            MemorySourceSpec::Detailed(DetailedMemorySource::Cgroup { path }) => {
                let p = path.as_deref().or(default_cgroup_path);
                let (f, t) = read_memory_mb(MemorySource::Cgroup, p);
                (f, Some(t))
            }
            MemorySourceSpec::Detailed(DetailedMemorySource::Container { cgroup_path }) => {
                let p = cgroup_path.as_deref().or(default_cgroup_path);
                let (f, t) = read_memory_mb(MemorySource::Container, p);
                (f, Some(t))
            }
            MemorySourceSpec::Detailed(DetailedMemorySource::Command {
                command,
                timeout_secs,
            }) => {
                let timeout =
                    Duration::from_secs(timeout_secs.unwrap_or(default_cmd_timeout_secs).max(1));
                let free = run_memory_command_mb(command, timeout).await;
                (free, None)
            }
        };

        min_free = Some(match min_free {
            Some(cur) => cur.min(reading.0),
            None => reading.0,
        });
        if let Some(t) = reading.1 {
            min_total = Some(match min_total {
                Some(cur) => cur.min(t),
                None => t,
            });
        }
    }

    let free_mb = min_free.unwrap_or(0);
    let total_mb = min_total.unwrap_or(free_mb);
    (free_mb, total_mb)
}

/// Execute an external command that prints free memory in megabytes to stdout.
/// On failure, timeout, or unparseable output, returns `0` so the worker fails safe.
async fn run_memory_command_mb(command: &[String], timeout: Duration) -> u64 {
    let Some((program, args)) = command.split_first() else {
        warn!("memory command source has empty command");
        return 0;
    };

    let mut cmd = Command::new(program);
    cmd.args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    let output = match tokio::time::timeout(timeout, cmd.output()).await {
        Ok(Ok(o)) => o,
        Ok(Err(err)) => {
            warn!(program = %program, error = %err, "memory command failed to run");
            return 0;
        }
        Err(_) => {
            warn!(program = %program, "memory command timed out");
            return 0;
        }
    };

    if !output.status.success() {
        warn!(
            program = %program,
            code = ?output.status.code(),
            "memory command exited non-zero"
        );
        return 0;
    }

    let stdout = String::from_utf8_lossy(&output.stdout);
    match parse_mb_output(&stdout) {
        Some(mb) => mb,
        None => {
            warn!(program = %program, stdout = %stdout.trim(), "memory command output not a valid MB number");
            0
        }
    }
}

fn parse_mb_output(stdout: &str) -> Option<u64> {
    let token = stdout.split_whitespace().next()?;
    if let Ok(v) = token.parse::<u64>() {
        return Some(v);
    }
    let f = token.parse::<f64>().ok()?;
    if !f.is_finite() || f < 0.0 {
        return None;
    }
    Some(f.floor() as u64)
}

/// Return `(free_mb, total_mb)` according to the configured memory source.
pub fn read_memory_mb(source: MemorySource, cgroup_path: Option<&Path>) -> (u64, u64) {
    match source {
        MemorySource::Machine => read_machine_memory_mb(),
        MemorySource::Cgroup => {
            read_cgroup_memory_mb(cgroup_path).unwrap_or_else(read_machine_memory_mb)
        }
        MemorySource::Container => {
            let (m_free, m_total) = read_machine_memory_mb();
            match read_cgroup_memory_mb(cgroup_path) {
                Some((c_free, c_total)) => (m_free.min(c_free), m_total.min(c_total)),
                None => (m_free, m_total),
            }
        }
    }
}

#[cfg(target_os = "linux")]
fn read_machine_memory_mb() -> (u64, u64) {
    let raw = match fs::read_to_string("/proc/meminfo") {
        Ok(s) => s,
        Err(_) => return (1024, 2048),
    };
    let mut total_kb = 0u64;
    let mut avail_kb = 0u64;
    let mut free_kb = 0u64;
    for line in raw.lines() {
        if let Some(val) = parse_meminfo_kb(line, "MemTotal:") {
            total_kb = val;
        } else if let Some(val) = parse_meminfo_kb(line, "MemAvailable:") {
            avail_kb = val;
        } else if let Some(val) = parse_meminfo_kb(line, "MemFree:") {
            free_kb = val;
        }
    }
    let free = if avail_kb > 0 { avail_kb } else { free_kb };
    (free / 1024, total_kb / 1024)
}

#[cfg(target_os = "macos")]
fn read_machine_memory_mb() -> (u64, u64) {
    let total_bytes = std::process::Command::new("sysctl")
        .args(["-n", "hw.memsize"])
        .output()
        .ok()
        .and_then(|o| String::from_utf8(o.stdout).ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
        .unwrap_or(0);
    let total_mb = total_bytes / (1024 * 1024);

    let vm_out = std::process::Command::new("vm_stat")
        .output()
        .ok()
        .and_then(|o| String::from_utf8(o.stdout).ok())
        .unwrap_or_default();
    let mut page_size: u64 = 4096;
    let mut free_pages: u64 = 0;
    let mut inactive_pages: u64 = 0;
    let mut speculative_pages: u64 = 0;
    let mut purgeable_pages: u64 = 0;
    for line in vm_out.lines() {
        if let Some(pos) = line.find("page size of ") {
            let rest = &line[pos + "page size of ".len()..];
            if let Some(ps) = rest.split_whitespace().next().and_then(|s| s.parse().ok()) {
                page_size = ps;
            }
        } else if let Some((k, v)) = line.split_once(':') {
            let count = v.trim().trim_end_matches('.').parse::<u64>().unwrap_or(0);
            match k.trim() {
                "Pages free" => free_pages = count,
                "Pages inactive" => inactive_pages = count,
                "Pages speculative" => speculative_pages = count,
                "Pages purgeable" => purgeable_pages = count,
                _ => {}
            }
        }
    }
    let avail_bytes = (free_pages + inactive_pages + speculative_pages + purgeable_pages)
        .saturating_mul(page_size);
    let free_mb = (avail_bytes / (1024 * 1024)).min(total_mb);
    (free_mb, total_mb)
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn read_machine_memory_mb() -> (u64, u64) {
    (1024, 2048)
}

#[cfg(target_os = "linux")]
fn parse_meminfo_kb(line: &str, prefix: &str) -> Option<u64> {
    let rest = line.strip_prefix(prefix)?;
    rest.split_whitespace().next()?.parse::<u64>().ok()
}

#[cfg(target_os = "linux")]
fn read_cgroup_memory_mb(configured_path: Option<&Path>) -> Option<(u64, u64)> {
    // Prefer cgroup v2 (`memory.max` / `memory.high` minus `memory.current`).
    let cg_dir = configured_path
        .map(PathBuf::from)
        .or_else(detect_self_cgroup_v2_dir);

    if let Some(dir) = cg_dir
        && let Some((free_b, limit_b)) = read_cgroup_v2_bytes(&dir)
    {
        return Some((free_b / (1024 * 1024), limit_b / (1024 * 1024)));
    }

    // Fallback: cgroup v1 container memory limits.
    let v1_limit = fs::read_to_string("/sys/fs/cgroup/memory/memory.limit_in_bytes")
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok());
    let v1_usage = fs::read_to_string("/sys/fs/cgroup/memory/memory.usage_in_bytes")
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok());

    if let (Some(limit), Some(usage)) = (v1_limit, v1_usage) {
        // Ignore unrealistically huge sentinel limits (~2^63).
        if limit < (1u64 << 50) {
            let free = limit.saturating_sub(usage);
            return Some((free / (1024 * 1024), limit / (1024 * 1024)));
        }
    }

    None
}

#[cfg(not(target_os = "linux"))]
fn read_cgroup_memory_mb(_configured_path: Option<&Path>) -> Option<(u64, u64)> {
    None
}

/// The worker's own cgroup v2 directory with memory accounting. Once per-job cgroups are
/// set up the process lives in the `worker` leaf, so this answers the delegated root
/// (the service's cgroup), which is the one whose limits and usage matter.
#[cfg(target_os = "linux")]
fn detect_self_cgroup_v2_dir() -> Option<PathBuf> {
    if let Some(Ok(root)) = JOB_CGROUP_ROOT.get()
        && root.root.join("memory.current").exists()
    {
        return Some(root.root.clone());
    }
    let dir = cgroup_v2_dir_of("self")?;
    dir.join("memory.current").exists().then_some(dir)
}

/// The cgroup v2 directory the process `pid` (`self` for this one) belongs to, from
/// `/proc/<pid>/cgroup`.
#[cfg(target_os = "linux")]
pub fn cgroup_v2_dir_of(pid: &str) -> Option<PathBuf> {
    let raw = fs::read_to_string(format!("/proc/{pid}/cgroup")).ok()?;
    raw.lines().find_map(|line| {
        let rel = line.strip_prefix("0::")?.trim().trim_start_matches('/');
        Some(if rel.is_empty() {
            PathBuf::from("/sys/fs/cgroup")
        } else {
            PathBuf::from("/sys/fs/cgroup").join(rel)
        })
    })
}

#[cfg(not(target_os = "linux"))]
pub fn cgroup_v2_dir_of(_pid: &str) -> Option<PathBuf> {
    None
}

#[cfg(target_os = "linux")]
fn read_cgroup_v2_bytes(dir: &Path) -> Option<(u64, u64)> {
    let current = fs::read_to_string(dir.join("memory.current"))
        .ok()?
        .trim()
        .parse::<u64>()
        .ok()?;
    let max = fs::read_to_string(dir.join("memory.max"))
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok());
    let high = fs::read_to_string(dir.join("memory.high"))
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok());

    let limit = match (max, high) {
        (Some(a), Some(b)) => a.min(b),
        (Some(a), None) => a,
        (None, Some(b)) => b,
        (None, None) => return None,
    };
    Some((limit.saturating_sub(current), limit))
}

/// Return 1-minute system load average.
pub fn read_load_1m() -> f64 {
    #[cfg(target_os = "linux")]
    {
        if let Ok(raw) = fs::read_to_string("/proc/loadavg")
            && let Some(first) = raw.split_whitespace().next()
            && let Ok(val) = first.parse::<f64>()
        {
            return val;
        }
    }
    0.0
}

/// Return available CPU cores.
pub fn cpu_cores() -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1)
}

/// Sample total anonymous memory (MB) across a process tree rooted at `root_pid`
/// (including every process in `root_pid`'s process group and all its descendants).
#[cfg(target_os = "linux")]
pub fn sample_process_tree_anon_mb(root_pid: u32) -> u64 {
    let mut children_by_ppid: HashMap<u32, Vec<u32>> = HashMap::new();
    let mut pgid_by_pid: HashMap<u32, u32> = HashMap::new();

    let Ok(entries) = fs::read_dir("/proc") else {
        return 0;
    };
    for ent in entries.flatten() {
        let name = ent.file_name();
        let Ok(pid) = name.to_string_lossy().parse::<u32>() else {
            continue;
        };
        if let Some((ppid, pgid)) = read_proc_ppid_pgid(pid) {
            children_by_ppid.entry(ppid).or_default().push(pid);
            pgid_by_pid.insert(pid, pgid);
        }
    }

    let mut tree = HashSet::new();
    let mut stack = vec![root_pid];
    // Include all members of the job's process group as well.
    for (&pid, &pgid) in &pgid_by_pid {
        if pgid == root_pid {
            stack.push(pid);
        }
    }

    while let Some(pid) = stack.pop() {
        if tree.insert(pid)
            && let Some(kids) = children_by_ppid.get(&pid)
        {
            stack.extend(kids.iter().copied());
        }
    }

    let mut total_kb: u64 = 0;
    for pid in tree {
        total_kb = total_kb.saturating_add(read_proc_anon_kb(pid));
    }

    if total_kb == 0 {
        0
    } else {
        total_kb.div_ceil(1024)
    }
}

#[cfg(target_os = "macos")]
pub fn sample_process_tree_anon_mb(root_pid: u32) -> u64 {
    let Ok(out) = std::process::Command::new("ps")
        .args(["-axo", "pid=,ppid=,pgid=,rss="])
        .output()
    else {
        return 0;
    };
    let text = String::from_utf8_lossy(&out.stdout);
    let mut children: HashMap<u32, Vec<u32>> = HashMap::new();
    let mut pgids: HashMap<u32, u32> = HashMap::new();
    let mut rss_kb: HashMap<u32, u64> = HashMap::new();
    for line in text.lines() {
        let mut parts = line.split_whitespace();
        let (Some(p), Some(pp), Some(pg), Some(rss)) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            continue;
        };
        if let (Ok(pid), Ok(ppid), Ok(pgid), Ok(kb)) = (
            p.parse::<u32>(),
            pp.parse::<u32>(),
            pg.parse::<u32>(),
            rss.parse::<u64>(),
        ) {
            children.entry(ppid).or_default().push(pid);
            pgids.insert(pid, pgid);
            rss_kb.insert(pid, kb);
        }
    }
    let mut tree = HashSet::new();
    let mut stack = vec![root_pid];
    for (&pid, &pgid) in &pgids {
        if pgid == root_pid {
            stack.push(pid);
        }
    }
    while let Some(pid) = stack.pop() {
        if tree.insert(pid)
            && let Some(kids) = children.get(&pid)
        {
            stack.extend(kids.iter().copied());
        }
    }
    let total_kb: u64 = tree.iter().filter_map(|p| rss_kb.get(p)).sum();
    if total_kb == 0 {
        0
    } else {
        total_kb.div_ceil(1024)
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub fn sample_process_tree_anon_mb(_root_pid: u32) -> u64 {
    0
}

/// Sample total anonymous memory (MB) of a job's process tree PLUS any detached live build
/// daemons owned by `uid` for `kind` (union of PIDs so single-use daemons are never double-counted).
#[cfg(target_os = "linux")]
pub fn sample_job_and_daemons_anon_mb(root_pid: u32, uid: u32, kind: &str) -> u64 {
    use std::os::unix::fs::MetadataExt;

    let mut children_by_ppid: HashMap<u32, Vec<u32>> = HashMap::new();
    let mut pgid_by_pid: HashMap<u32, u32> = HashMap::new();
    let mut daemon_pids: Vec<u32> = Vec::new();

    let Ok(entries) = fs::read_dir("/proc") else {
        return 0;
    };
    for ent in entries.flatten() {
        let name = ent.file_name();
        let Ok(pid) = name.to_string_lossy().parse::<u32>() else {
            continue;
        };
        if let Some((ppid, pgid)) = read_proc_ppid_pgid(pid) {
            children_by_ppid.entry(ppid).or_default().push(pid);
            pgid_by_pid.insert(pid, pgid);
        }
        if kind == "gradle" {
            let path = ent.path();
            if let Ok(meta) = fs::metadata(&path)
                && meta.uid() == uid
                && let Ok(cmdline) = fs::read(path.join("cmdline"))
                && String::from_utf8_lossy(&cmdline).contains("GradleDaemon")
            {
                daemon_pids.push(pid);
            }
        }
    }

    let mut tree = HashSet::new();
    let mut stack = vec![root_pid];
    for (&pid, &pgid) in &pgid_by_pid {
        if pgid == root_pid {
            stack.push(pid);
        }
    }
    stack.extend(daemon_pids);

    while let Some(pid) = stack.pop() {
        if tree.insert(pid)
            && let Some(kids) = children_by_ppid.get(&pid)
        {
            stack.extend(kids.iter().copied());
        }
    }

    let mut total_kb: u64 = 0;
    for pid in tree {
        total_kb = total_kb.saturating_add(read_proc_anon_kb(pid));
    }
    if total_kb == 0 {
        0
    } else {
        total_kb.div_ceil(1024)
    }
}

#[cfg(not(target_os = "linux"))]
pub fn sample_job_and_daemons_anon_mb(root_pid: u32, uid: u32, kind: &str) -> u64 {
    sample_process_tree_anon_mb(root_pid).max(sample_daemons_anon_mb(uid, kind))
}

/// Sample total anonymous memory (MB) of live build daemons owned by `uid` for `kind`
/// (for example detached `GradleDaemon` JVMs outside the `./gradlew` launcher tree).
#[cfg(target_os = "linux")]
pub fn sample_daemons_anon_mb(uid: u32, kind: &str) -> u64 {
    use std::os::unix::fs::MetadataExt;

    if kind != "gradle" {
        return 0;
    }
    let Ok(entries) = fs::read_dir("/proc") else {
        return 0;
    };
    let mut total_kb: u64 = 0;
    for ent in entries.flatten() {
        let name = ent.file_name();
        let Ok(pid) = name.to_string_lossy().parse::<u32>() else {
            continue;
        };
        let path = ent.path();
        let Ok(meta) = fs::metadata(&path) else {
            continue;
        };
        if meta.uid() != uid {
            continue;
        }
        if let Ok(cmdline) = fs::read(path.join("cmdline")) {
            let text = String::from_utf8_lossy(&cmdline);
            if text.contains("GradleDaemon") {
                total_kb = total_kb.saturating_add(read_proc_anon_kb(pid));
            }
        }
    }
    if total_kb == 0 {
        0
    } else {
        total_kb.div_ceil(1024)
    }
}

#[cfg(target_os = "macos")]
pub fn sample_daemons_anon_mb(uid: u32, kind: &str) -> u64 {
    if kind != "gradle" {
        return 0;
    }
    let Ok(out) = std::process::Command::new("ps")
        .args(["-axo", "uid=,rss=,command="])
        .output()
    else {
        return 0;
    };
    let text = String::from_utf8_lossy(&out.stdout);
    let mut total_kb: u64 = 0;
    for line in text.lines() {
        let mut parts = line.splitn(3, char::is_whitespace);
        let trimmed = line.trim_start();
        let mut ws = trimmed.split_whitespace();
        let (Some(u_str), Some(r_str)) = (ws.next(), ws.next()) else {
            continue;
        };
        let _ = parts.next();
        if u_str.parse::<u32>().ok() == Some(uid) && trimmed.contains("GradleDaemon") {
            if let Ok(kb) = r_str.parse::<u64>() {
                total_kb = total_kb.saturating_add(kb);
            }
        }
    }
    if total_kb == 0 {
        0
    } else {
        total_kb.div_ceil(1024)
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub fn sample_daemons_anon_mb(_uid: u32, _kind: &str) -> u64 {
    0
}

#[cfg(target_os = "linux")]
fn read_proc_ppid_pgid(pid: u32) -> Option<(u32, u32)> {
    let raw = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let rparen = raw.rfind(')')?;
    let rest = raw.get(rparen + 2..)?;
    let mut parts = rest.split_whitespace();
    let _state = parts.next()?;
    let ppid = parts.next()?.parse::<u32>().ok()?;
    let pgid = parts.next()?.parse::<u32>().ok()?;
    Some((ppid, pgid))
}

#[cfg(target_os = "linux")]
fn read_proc_anon_kb(pid: u32) -> u64 {
    let Ok(raw) = fs::read_to_string(format!("/proc/{pid}/status")) else {
        return 0;
    };
    let mut rss_anon = None;
    let mut vm_rss = None;
    for line in raw.lines() {
        if let Some(v) = parse_meminfo_kb(line, "RssAnon:") {
            rss_anon = Some(v);
        } else if let Some(v) = parse_meminfo_kb(line, "VmRSS:") {
            vm_rss = Some(v);
        }
    }
    rss_anon.or(vm_rss).unwrap_or(0)
}

/// Measurement-only per-job cgroup v2, used when per-job cgroups are not delegated. Created
/// only when the worker may create a child cgroup; otherwise returns `None` and the worker
/// falls back to sampling.
pub struct JobCgroup {
    path: PathBuf,
}

impl JobCgroup {
    #[cfg(target_os = "linux")]
    pub fn try_create(base: Option<&Path>, job_id: &str, pid: u32) -> Option<Self> {
        let parent = base.map(PathBuf::from).or_else(detect_self_cgroup_v2_dir)?;
        let child = parent.join(format!("relevo-job-{job_id}"));
        if fs::create_dir(&child).is_err() {
            return None;
        }
        if fs::write(child.join("cgroup.procs"), format!("{pid}\n")).is_err() {
            let _ = fs::remove_dir(&child);
            return None;
        }
        Some(Self { path: child })
    }

    #[cfg(not(target_os = "linux"))]
    pub fn try_create(_base: Option<&Path>, _job_id: &str, _pid: u32) -> Option<Self> {
        None
    }

    pub fn current_mb(&self) -> Option<u64> {
        read_cgroup_file_mb(&self.path, "memory.current")
    }

    pub fn peak_mb(&self) -> Option<u64> {
        read_cgroup_file_mb(&self.path, "memory.peak")
    }
}

impl JobCgroup {
    /// Kill every process left in this cgroup.
    pub fn kill_all(&self) {
        kill_cgroup(&self.path);
    }
}

impl Drop for JobCgroup {
    fn drop(&mut self) {
        let _ = fs::remove_dir(&self.path);
    }
}

/// Kill every process in the cgroup at `dir` and its descendants: through `cgroup.kill`
/// (Linux 5.14 and later), else with `SIGKILL` to each listed process. Waits up to a
/// second for them to exit, so the cgroup can be removed.
pub fn kill_cgroup(dir: &Path) {
    if read_cgroup_pids(dir).is_empty() {
        return;
    }
    if fs::write(dir.join("cgroup.kill"), "1").is_err() {
        #[cfg(unix)]
        for pid in read_cgroup_pids(dir) {
            // SAFETY: plain kill(2) on a pid listed in a cgroup this worker created.
            unsafe {
                libc::kill(pid as libc::pid_t, libc::SIGKILL);
            }
        }
    }
    for _ in 0..50 {
        if read_cgroup_pids(dir).is_empty() {
            return;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

const MB: u64 = 1024 * 1024;

fn read_cgroup_file_mb(dir: &Path, file: &str) -> Option<u64> {
    let raw = fs::read_to_string(dir.join(file)).ok()?;
    let bytes = raw.trim().parse::<u64>().ok()?;
    Some(bytes.div_ceil(MB))
}

/// Move `pid` into the cgroup at `dir`. One `write` per pid, as cgroupfs requires.
fn write_cgroup_pid(dir: &Path, pid: u32) -> std::io::Result<()> {
    use std::io::Write;
    let mut f = fs::OpenOptions::new()
        .write(true)
        .open(dir.join("cgroup.procs"))?;
    f.write_all(format!("{pid}\n").as_bytes())
}

fn read_cgroup_pids(dir: &Path) -> Vec<u32> {
    fs::read_to_string(dir.join("cgroup.procs"))
        .unwrap_or_default()
        .split_whitespace()
        .filter_map(|p| p.parse().ok())
        .collect()
}

/// Memory cap for a job that reserved `reserved_mb`: the reservation plus `margin`
/// (a fraction, such as 0.5), and at least `floor_mb`. `None` when nothing was reserved,
/// since a job with no expected peak has nothing to size a cap from.
pub fn job_memory_cap_mb(reserved_mb: u64, margin: f64, floor_mb: u64) -> Option<u64> {
    if reserved_mb == 0 {
        return None;
    }
    let margin = if margin.is_finite() {
        margin.max(0.0)
    } else {
        0.5
    };
    let cap = ((reserved_mb as f64) * (1.0 + margin)).ceil() as u64;
    Some(cap.max(floor_mb))
}

/// How the kernel's OOM handling touched a job's cgroup, from its `memory.events`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct JobOomEvents {
    /// Something in the job was OOM-killed, whatever limit ran out.
    pub oom_killed: bool,
    /// The kill came from the job's own cap: its cgroup hit `memory.max` (`max` above
    /// 0) and something in it was OOM-killed. A kill from an ancestor's limit or from
    /// the machine running out of memory does not count the job's `max` event.
    pub cap_killed: bool,
}

/// Read a job cgroup's `memory.events` (`max`, `oom_kill`, `oom_group_kill` counters).
pub fn parse_job_oom_events(raw: &str) -> JobOomEvents {
    let mut max = 0u64;
    let mut killed = 0u64;
    for line in raw.lines() {
        let mut parts = line.split_whitespace();
        let (Some(name), Some(Ok(n))) = (parts.next(), parts.next().map(str::parse::<u64>)) else {
            continue;
        };
        match name {
            "max" => max = n,
            "oom_kill" | "oom_group_kill" => killed += n,
            _ => {}
        }
    }
    JobOomEvents {
        oom_killed: killed > 0,
        cap_killed: killed > 0 && max > 0,
    }
}

/// The processes the kernel OOM-killed in a cgroup, from its `memory.events`.
pub fn parse_oom_kills(raw: &str) -> u64 {
    memory_event(raw, "oom_kill")
}

/// The times a cgroup, or one below it, was at its own memory limit with nothing left to
/// reclaim, from its `memory.events`. A limit above it is not counted here.
pub fn parse_limit_ooms(raw: &str) -> u64 {
    memory_event(raw, "oom")
}

fn memory_event(raw: &str, name: &str) -> u64 {
    raw.lines()
        .filter_map(|line| line.split_once(' '))
        .filter(|(key, _)| *key == name)
        .filter_map(|(_, n)| n.trim().parse::<u64>().ok())
        .sum()
}

/// Per-process result of setting up per-job cgroups; set up at most once because the
/// layout moves the whole process.
static JOB_CGROUP_ROOT: std::sync::OnceLock<Result<JobCgroupRoot, String>> =
    std::sync::OnceLock::new();

/// Per-job memory cgroups under a delegated cgroup v2 subtree (systemd `Delegate=yes`).
///
/// Layout under the worker's own cgroup `<own>`:
/// - `<own>/worker`: the worker process, since cgroup v2 allows no processes in a
///   cgroup whose children have controllers enabled;
/// - `<own>/job-<id>`: one leaf per running job, with `memory.max`, `memory.high` and
///   `memory.oom.group = 1`;
/// - `<own>/daemons`: build daemons a job leaves behind, moved out of the job leaf when
///   the job ends so they are never killed by, or counted against, a later job's cap.
///   With `keep_daemons = false` nothing is moved there: what a job leaves is killed.
#[derive(Debug, Clone)]
pub struct JobCgroupRoot {
    root: PathBuf,
}

impl JobCgroupRoot {
    /// Set up the layout in this process's own cgroup, once per process. Fails (and
    /// changes nothing) when the cgroup is not delegated to this user or lacks the
    /// memory controller.
    pub fn setup() -> Result<Self, String> {
        JOB_CGROUP_ROOT
            .get_or_init(|| {
                #[cfg(target_os = "linux")]
                {
                    let own = cgroup_v2_dir_of("self").ok_or_else(|| {
                        "this process is not in a cgroup v2 hierarchy".to_string()
                    })?;
                    Self::setup_at(&own, std::process::id())
                }
                #[cfg(not(target_os = "linux"))]
                {
                    Err("per-job cgroups need Linux cgroup v2".to_string())
                }
            })
            .clone()
    }

    /// Lay out `own` for per-job cgroups, moving `self_pid` (and anything else in `own`)
    /// into the `worker` leaf.
    pub fn setup_at(own: &Path, self_pid: u32) -> Result<Self, String> {
        let controllers = fs::read_to_string(own.join("cgroup.controllers"))
            .map_err(|e| format!("cannot read {}/cgroup.controllers: {e}", own.display()))?;
        if !controllers.split_whitespace().any(|c| c == "memory") {
            return Err(format!(
                "the memory controller is not available in {}",
                own.display()
            ));
        }
        let worker_leaf = own.join("worker");
        match fs::create_dir(&worker_leaf) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(e) => {
                return Err(format!(
                    "cannot create {} ({e}); is the cgroup delegated to this user?",
                    worker_leaf.display()
                ));
            }
        }
        let mut pids = read_cgroup_pids(own);
        if !pids.contains(&self_pid) {
            pids.push(self_pid);
        }
        for pid in pids {
            if let Err(e) = write_cgroup_pid(&worker_leaf, pid)
                && pid == self_pid
            {
                let _ = fs::remove_dir(&worker_leaf);
                return Err(format!(
                    "cannot move the worker into {}: {e}",
                    worker_leaf.display()
                ));
            }
        }
        let subtree = fs::read_to_string(own.join("cgroup.subtree_control")).unwrap_or_default();
        if !subtree.split_whitespace().any(|c| c == "memory")
            && let Err(e) = fs::write(own.join("cgroup.subtree_control"), "+memory")
        {
            // Leave the process where it started so nothing else sees the half-done layout.
            let _ = write_cgroup_pid(own, self_pid);
            return Err(format!(
                "cannot enable the memory controller for children of {}: {e}",
                own.display()
            ));
        }
        let _ = fs::create_dir(own.join("daemons"));
        let root = Self {
            root: own.to_path_buf(),
        };
        root.remove_stale_jobs();
        Ok(root)
    }

    /// A root that is a plain directory, where nothing is capped.
    #[cfg(test)]
    pub fn fake(root: PathBuf) -> Self {
        Self { root }
    }

    pub fn path(&self) -> &Path {
        &self.root
    }

    /// Remove job leaves an earlier run of the worker left behind.
    fn remove_stale_jobs(&self) {
        let Ok(entries) = fs::read_dir(&self.root) else {
            return;
        };
        for ent in entries.flatten() {
            if ent.file_name().to_string_lossy().starts_with("job-") {
                drop(DelegatedJobCgroup {
                    path: ent.path(),
                    daemons: self.root.join("daemons"),
                    cap_mb: None,
                    keep_daemons: true,
                });
            }
        }
    }

    /// Kill every process in `<own>/daemons`: build daemons earlier jobs left behind,
    /// for a worker that keeps none.
    pub fn kill_daemons(&self) {
        kill_cgroup(&self.root.join("daemons"));
    }

    /// Create the leaf for one job, capped at `cap_mb` when given. When the job ends, what
    /// it left in the leaf moves to `<own>/daemons` when `keep_daemons`, else is killed.
    pub fn create_job(
        &self,
        job_id: &str,
        cap_mb: Option<u64>,
        keep_daemons: bool,
    ) -> std::io::Result<DelegatedJobCgroup> {
        let path = self.root.join(format!("job-{job_id}"));
        fs::create_dir(&path)?;
        let cg = DelegatedJobCgroup {
            path,
            daemons: self.root.join("daemons"),
            cap_mb,
            keep_daemons,
        };
        if let Some(cap) = cap_mb {
            let max_bytes = cap.saturating_mul(MB);
            // Throttle and reclaim a little before the hard cap.
            let high_bytes = max_bytes - max_bytes / 20;
            fs::write(cg.path.join("memory.max"), max_bytes.to_string())?;
            fs::write(cg.path.join("memory.high"), high_bytes.to_string())?;
        }
        // Swap would let a job past its cap, at the cost of everything else here.
        let swap_max = cg.path.join("memory.swap.max");
        if swap_max.exists() {
            fs::write(swap_max, "0")?;
        }
        // An OOM kill takes the whole job down instead of leaving a half-dead build.
        fs::write(cg.path.join("memory.oom.group"), "1")?;
        Ok(cg)
    }
}

/// One job's leaf under a [`JobCgroupRoot`]. Dropping it moves any process still inside
/// (a build daemon the job started) to `<own>/daemons`, or kills it when the worker keeps
/// no daemons, and removes the leaf. Killing waits up to a second for the processes to
/// exit, so drop it off the async runtime.
pub struct DelegatedJobCgroup {
    path: PathBuf,
    daemons: PathBuf,
    cap_mb: Option<u64>,
    keep_daemons: bool,
}

impl DelegatedJobCgroup {
    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn cap_mb(&self) -> Option<u64> {
        self.cap_mb
    }

    /// The `cgroup.procs` file a child writes `0` to, to move itself in before `exec`.
    pub fn procs_file(&self) -> PathBuf {
        self.path.join("cgroup.procs")
    }

    pub fn add_pid(&self, pid: u32) -> std::io::Result<()> {
        write_cgroup_pid(&self.path, pid)
    }

    pub fn current_mb(&self) -> Option<u64> {
        read_cgroup_file_mb(&self.path, "memory.current")
    }

    pub fn peak_mb(&self) -> Option<u64> {
        read_cgroup_file_mb(&self.path, "memory.peak")
    }

    /// Whether the kernel OOM-killed anything in this job's cgroup, and whether at the
    /// job's own cap.
    pub fn oom_events(&self) -> JobOomEvents {
        fs::read_to_string(self.path.join("memory.events"))
            .map(|raw| parse_job_oom_events(&raw))
            .unwrap_or_default()
    }
}

impl Drop for DelegatedJobCgroup {
    fn drop(&mut self) {
        if !self.keep_daemons {
            kill_cgroup(&self.path);
            let _ = fs::remove_dir(&self.path);
            return;
        }
        for _ in 0..3 {
            let pids = read_cgroup_pids(&self.path);
            if pids.is_empty() {
                break;
            }
            for pid in pids {
                let _ = write_cgroup_pid(&self.daemons, pid);
            }
        }
        let _ = fs::remove_dir(&self.path);
    }
}

/// Detect live build daemons owned by `uid` (currently Gradle daemons).
#[cfg(target_os = "linux")]
pub fn detect_live_daemons(uid: u32) -> Vec<LiveDaemonInfo> {
    use std::os::unix::fs::MetadataExt;

    let mut gradle_count = 0usize;
    let Ok(entries) = fs::read_dir("/proc") else {
        return Vec::new();
    };
    for ent in entries.flatten() {
        let name = ent.file_name();
        if name.to_string_lossy().parse::<u32>().is_err() {
            continue;
        }
        let path = ent.path();
        let Ok(meta) = fs::metadata(&path) else {
            continue;
        };
        if meta.uid() != uid {
            continue;
        }
        if let Ok(cmdline) = fs::read(path.join("cmdline")) {
            let text = String::from_utf8_lossy(&cmdline);
            if text.contains("GradleDaemon") {
                gradle_count += 1;
            }
        }
    }

    if gradle_count > 0 {
        vec![LiveDaemonInfo {
            kind: "gradle".to_string(),
            count: gradle_count,
        }]
    } else {
        Vec::new()
    }
}

#[cfg(not(target_os = "linux"))]
pub fn detect_live_daemons(_uid: u32) -> Vec<LiveDaemonInfo> {
    Vec::new()
}

/// Return free disk space in bytes on the filesystem containing `path`.
#[cfg(unix)]
pub fn free_disk_bytes(path: &Path) -> Option<u64> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    let c_path = CString::new(path.as_os_str().as_bytes()).ok()?;
    let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
    // SAFETY: `c_path` is a valid NUL-terminated string and `stat` is a valid out-pointer.
    let rc = unsafe { libc::statvfs(c_path.as_ptr(), &mut stat) };
    if rc == 0 {
        #[allow(clippy::unnecessary_cast)]
        Some((stat.f_bavail as u64).saturating_mul(stat.f_frsize as u64))
    } else {
        None
    }
}

#[cfg(not(unix))]
pub fn free_disk_bytes(_path: &Path) -> Option<u64> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn job_cap_adds_the_margin_over_a_floor_and_only_own_max_counts_as_a_cap_kill() {
        assert_eq!(job_memory_cap_mb(0, 0.5, 8000), None);
        assert_eq!(job_memory_cap_mb(7000, 0.5, 8000), Some(10500));
        assert_eq!(job_memory_cap_mb(3000, 0.5, 8000), Some(8000));
        assert_eq!(job_memory_cap_mb(1001, 0.1, 0), Some(1102));
        assert_eq!(job_memory_cap_mb(1000, -1.0, 0), Some(1000));
        assert_eq!(job_memory_cap_mb(1000, f64::NAN, 0), Some(1500));

        let none = JobOomEvents::default();
        assert_eq!(
            parse_job_oom_events("low 0\nhigh 12\nmax 3\noom 0\noom_kill 0\noom_group_kill 0\n"),
            none
        );
        // Killed at its own cap.
        assert_eq!(
            parse_job_oom_events("low 0\nhigh 12\nmax 3\noom 1\noom_kill 2\noom_group_kill 0\n"),
            JobOomEvents {
                oom_killed: true,
                cap_killed: true
            }
        );
        // Killed by an ancestor's limit or the machine running out: no `max` of its own.
        assert_eq!(
            parse_job_oom_events("max 0\noom 0\noom_kill 1\noom_group_kill 1\n"),
            JobOomEvents {
                oom_killed: true,
                cap_killed: false
            }
        );
    }

    /// A plain directory standing in for a delegated cgroup: checks which files the layout
    /// writes, not kernel behavior (`delegated_job_cgroup_caps_memory_and_reports_oom`
    /// in the worker tests covers that on a real delegated cgroup).
    #[test]
    fn job_cgroup_layout_writes_caps_and_moves_or_kills_leftovers() {
        let own = tempfile::tempdir().unwrap();
        let own = own.path();
        fs::write(own.join("cgroup.controllers"), "cpu pids\n").unwrap();
        fs::write(own.join("cgroup.procs"), "4242\n").unwrap();
        fs::write(own.join("cgroup.subtree_control"), "").unwrap();
        let err = JobCgroupRoot::setup_at(own, 4242).unwrap_err();
        assert!(err.contains("memory controller"), "{err}");
        assert!(!own.join("worker").exists());

        fs::write(own.join("cgroup.controllers"), "cpu memory pids\n").unwrap();
        fs::create_dir(own.join("worker")).unwrap();
        fs::write(own.join("worker/cgroup.procs"), "").unwrap();
        let root = JobCgroupRoot::setup_at(own, 4242).unwrap();
        assert_eq!(
            fs::read_to_string(own.join("worker/cgroup.procs")).unwrap(),
            "4242\n"
        );
        assert_eq!(
            fs::read_to_string(own.join("cgroup.subtree_control")).unwrap(),
            "+memory"
        );
        assert!(own.join("daemons").is_dir());

        let job = root.create_job("abc", Some(1000), true).unwrap();
        let leaf = own.join("job-abc");
        assert_eq!(job.path(), leaf.as_path());
        assert_eq!(job.cap_mb(), Some(1000));
        let max: u64 = fs::read_to_string(leaf.join("memory.max"))
            .unwrap()
            .parse()
            .unwrap();
        let high: u64 = fs::read_to_string(leaf.join("memory.high"))
            .unwrap()
            .parse()
            .unwrap();
        assert_eq!(max, 1000 * 1024 * 1024);
        assert!(high < max && high >= max * 9 / 10);
        assert_eq!(
            fs::read_to_string(leaf.join("memory.oom.group")).unwrap(),
            "1"
        );
        assert_eq!(job.procs_file(), leaf.join("cgroup.procs"));

        // A daemon left in the leaf moves to `daemons` when the job ends.
        fs::write(leaf.join("cgroup.procs"), "777\n").unwrap();
        fs::write(own.join("daemons/cgroup.procs"), "").unwrap();
        fs::write(leaf.join("memory.events"), "max 2\noom_kill 1\n").unwrap();
        assert!(job.oom_events().cap_killed);
        drop(job);
        assert_eq!(
            fs::read_to_string(own.join("daemons/cgroup.procs")).unwrap(),
            "777\n"
        );

        // Without a reservation there is no cap, only the OOM grouping.
        let uncapped = root.create_job("def", None, true).unwrap();
        assert!(!own.join("job-def/memory.max").exists());
        assert_eq!(uncapped.cap_mb(), None);

        // A worker that keeps no daemons kills what a job leaves instead of moving it.
        let job = root.create_job("ghi", None, false).unwrap();
        fs::write(own.join("job-ghi/cgroup.procs"), "778\n").unwrap();
        fs::write(own.join("daemons/cgroup.procs"), "").unwrap();
        drop(job);
        assert_eq!(
            fs::read_to_string(own.join("job-ghi/cgroup.kill")).unwrap(),
            "1"
        );
        assert_eq!(
            fs::read_to_string(own.join("daemons/cgroup.procs")).unwrap(),
            ""
        );
    }

    #[test]
    fn machine_memory_and_self_process_sampling_work() {
        let (free_mb, total_mb) = read_memory_mb(MemorySource::Machine, None);
        assert!(total_mb > 0);
        assert!(free_mb <= total_mb);

        let pid = std::process::id();
        let self_mb = sample_process_tree_anon_mb(pid);
        #[cfg(target_os = "linux")]
        assert!(self_mb > 0);
    }

    #[test]
    fn cgroup_v2_parser_reads_fake_cgroup_dir() {
        let tmp = tempfile::tempdir().unwrap();
        fs::write(
            tmp.path().join("memory.max"),
            format!("{}\n", 4u64 * 1024 * 1024 * 1024),
        )
        .unwrap();
        fs::write(
            tmp.path().join("memory.high"),
            format!("{}\n", 2u64 * 1024 * 1024 * 1024),
        )
        .unwrap();
        fs::write(
            tmp.path().join("memory.current"),
            format!("{}\n", 512u64 * 1024 * 1024),
        )
        .unwrap();

        #[cfg(target_os = "linux")]
        {
            let (free_mb, total_mb) = read_memory_mb(MemorySource::Cgroup, Some(tmp.path()));
            assert_eq!(total_mb, 2048);
            assert_eq!(free_mb, 1536);
        }
    }

    #[tokio::test]
    async fn multiple_memory_sources_pick_lowest_including_command() {
        let tmp = tempfile::tempdir().unwrap();
        let cg = tmp.path().join("cg");
        fs::create_dir(&cg).unwrap();
        // Fake cgroup with 4096 MB max, 1024 MB current -> 3072 MB free.
        fs::write(
            cg.join("memory.max"),
            format!("{}\n", 4096u64 * 1024 * 1024),
        )
        .unwrap();
        fs::write(
            cg.join("memory.current"),
            format!("{}\n", 1024u64 * 1024 * 1024),
        )
        .unwrap();

        // Command prints 1200.7 MB -> lowest wins (1200 MB).
        let sources = vec![
            MemorySourceSpec::Detailed(DetailedMemorySource::Cgroup {
                path: Some(cg.clone()),
            }),
            MemorySourceSpec::Detailed(DetailedMemorySource::Command {
                command: vec![
                    "sh".to_string(),
                    "-c".to_string(),
                    "echo 1200.7".to_string(),
                ],
                timeout_secs: Some(5),
            }),
        ];
        let (free_mb, total_mb) = read_memory_sources_mb(&sources, None, 5).await;
        assert_eq!(free_mb, 1200);
        #[cfg(target_os = "linux")]
        assert_eq!(total_mb, 4096);

        // When command reports MORE (8000 MB) than cgroup (3072 MB), cgroup wins!
        let sources_higher = vec![
            MemorySourceSpec::Detailed(DetailedMemorySource::Cgroup {
                path: Some(cg.clone()),
            }),
            MemorySourceSpec::Detailed(DetailedMemorySource::Command {
                command: vec!["sh".to_string(), "-c".to_string(), "echo 8000".to_string()],
                timeout_secs: Some(5),
            }),
        ];
        let (free_mb2, _) = read_memory_sources_mb(&sources_higher, None, 5).await;
        #[cfg(target_os = "linux")]
        assert_eq!(free_mb2, 3072);

        // Failing command fails safe to 0 MB free.
        let sources_fail = vec![
            MemorySourceSpec::Simple(MemorySource::Machine),
            MemorySourceSpec::Detailed(DetailedMemorySource::Command {
                command: vec!["sh".to_string(), "-c".to_string(), "exit 1".to_string()],
                timeout_secs: Some(5),
            }),
        ];
        let (free_fail, _) = read_memory_sources_mb(&sources_fail, None, 5).await;
        assert_eq!(free_fail, 0);

        // Command as the sole source sets both free and total to its reported value.
        let sole_cmd = vec![MemorySourceSpec::Detailed(DetailedMemorySource::Command {
            command: vec!["sh".to_string(), "-c".to_string(), "echo 2048".to_string()],
            timeout_secs: Some(5),
        })];
        let (free_sole, total_sole) = read_memory_sources_mb(&sole_cmd, None, 5).await;
        assert_eq!(free_sole, 2048);
        assert_eq!(total_sole, 2048);
    }
}
