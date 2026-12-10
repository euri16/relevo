use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};

use crate::config::MemorySource;
use crate::protocol::LiveDaemonInfo;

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

#[cfg(not(target_os = "linux"))]
fn read_machine_memory_mb() -> (u64, u64) {
    // Portable fallback for non-Linux targets (such as macOS).
    (4096, 8192)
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

#[cfg(target_os = "linux")]
fn detect_self_cgroup_v2_dir() -> Option<PathBuf> {
    let raw = fs::read_to_string("/proc/self/cgroup").ok()?;
    for line in raw.lines() {
        if let Some(rel) = line.strip_prefix("0::") {
            let rel = rel.trim().trim_start_matches('/');
            let dir = if rel.is_empty() {
                PathBuf::from("/sys/fs/cgroup")
            } else {
                PathBuf::from("/sys/fs/cgroup").join(rel)
            };
            if dir.join("memory.current").exists() {
                return Some(dir);
            }
        }
    }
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

#[cfg(not(target_os = "linux"))]
pub fn sample_process_tree_anon_mb(_root_pid: u32) -> u64 {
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

/// Optional per-job cgroup v2 guard. Created only when the worker has write permissions
/// to create a child cgroup; otherwise returns `None` and the worker falls back to sampling.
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
        let raw = fs::read_to_string(self.path.join("memory.current")).ok()?;
        let bytes = raw.trim().parse::<u64>().ok()?;
        Some(bytes.div_ceil(1024 * 1024))
    }

    pub fn peak_mb(&self) -> Option<u64> {
        let raw = fs::read_to_string(self.path.join("memory.peak")).ok()?;
        let bytes = raw.trim().parse::<u64>().ok()?;
        Some(bytes.div_ceil(1024 * 1024))
    }
}

impl Drop for JobCgroup {
    fn drop(&mut self) {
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
}
