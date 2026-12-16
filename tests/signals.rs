//! How `relevo run` and the MCP server behave on Ctrl-C and SIGTERM, seen from outside:
//! from a shell at a terminal, from a supervisor without one, and as a server.
#![cfg(target_os = "linux")]

use std::io::{Read, Write};
use std::os::fd::{FromRawFd, OwnedFd};
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

fn relevo_bin() -> &'static str {
    env!("CARGO_BIN_EXE_relevo")
}

/// A client whose coordinator refuses connections: every run falls back to local.
fn client_env(cmd: &mut Command, state: &std::path::Path) {
    cmd.env("RELEVO_COORDINATOR_URL", "http://127.0.0.1:1")
        .env("RELEVO_TOKEN", "t")
        .env("RELEVO_CLIENT_WORKER", "box")
        .env("RELEVO_STATE_DIR", state)
        .env_remove("RELEVO_CONFIG")
        .env_remove("RELEVO_ACTIVE");
}

fn wait_for(path: &std::path::Path, secs: u64) -> bool {
    let deadline = Instant::now() + Duration::from_secs(secs);
    while Instant::now() < deadline {
        if path.exists() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    false
}

/// Run without a controlling terminal, as a service or a sandbox does.
fn no_terminal(cmd: &mut Command) {
    // SAFETY: setsid is async-signal-safe.
    unsafe {
        cmd.pre_exec(|| {
            libc::setsid();
            Ok(())
        });
    }
}

/// Without a terminal, SIGTERM goes to the command's whole group, which gets 3 s to end:
/// a grandchild that traps SIGTERM and needs 1 s to clean up gets that time even when its
/// parent (a wrapper shell) dies at once.
#[test]
fn without_a_terminal_the_whole_group_gets_the_grace() {
    let tmp = tempfile::tempdir().unwrap();
    let ready = tmp.path().join("ready");
    let cleaned = tmp.path().join("cleaned");
    let py = format!(
        "import signal,time,sys\n\
         def h(*a):\n    time.sleep(1); open('{c}','w').write('ok'); sys.exit(0)\n\
         signal.signal(signal.SIGTERM, h)\n\
         open('{r}','w').write('1')\n\
         time.sleep(60)\n",
        c = cleaned.display(),
        r = ready.display()
    );
    let mut cmd = Command::new(relevo_bin());
    cmd.args(["run", "--dir"]).arg(tmp.path()).args([
        "--",
        "sh",
        "-c",
        "python3 -c \"$0\"; echo wrapper-done",
        &py,
    ]);
    client_env(&mut cmd, &tmp.path().join("state"));
    no_terminal(&mut cmd);
    let mut child = cmd
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    assert!(wait_for(&ready, 30), "the command never started");
    unsafe { libc::kill(child.id() as i32, libc::SIGTERM) };
    let status = child.wait().unwrap();
    assert_eq!(status.signal(), Some(libc::SIGTERM));
    assert!(
        wait_for(&cleaned, 5),
        "the grandchild was SIGKILLed before its 3 s grace: it never finished its SIGTERM cleanup"
    );
}

/// At a terminal, Ctrl-C in a bash script loop that runs relevo must stop the loop, as it
/// did when relevo died of SIGINT. A child that exits with 130 instead of dying of SIGINT
/// makes bash assume the child handled it, and the loop goes on.
#[test]
fn ctrl_c_at_a_terminal_stops_a_bash_loop_around_relevo_run() {
    let tmp = tempfile::tempdir().unwrap();
    let state = tmp.path().join("state");
    let (mut master, mut slave) = (0, 0);
    let rc = unsafe {
        libc::openpty(
            &mut master,
            &mut slave,
            std::ptr::null_mut(),
            std::ptr::null(),
            std::ptr::null(),
        )
    };
    assert_eq!(rc, 0);
    let script = "for i in 1 2; do echo \"iter $i\"; \"$RELEVO\" run --dir \"$DIR\" -- sh -c 'echo started; sleep 20'; echo \"after $i rc=$?\"; done; echo loop-done";
    let mut cmd = Command::new("bash");
    cmd.arg("-c")
        .arg(script)
        .env("RELEVO", relevo_bin())
        .env("DIR", tmp.path());
    client_env(&mut cmd, &state);
    let s = unsafe { OwnedFd::from_raw_fd(slave) };
    cmd.stdin(Stdio::from(s.try_clone().unwrap()))
        .stdout(Stdio::from(s.try_clone().unwrap()))
        .stderr(Stdio::from(s));
    unsafe {
        cmd.pre_exec(|| {
            libc::setsid();
            if libc::ioctl(0, libc::TIOCSCTTY, 0) != 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let mut child = cmd.spawn().unwrap();
    drop(cmd);
    let mut m = unsafe { std::fs::File::from_raw_fd(master) };
    let out = Arc::new(Mutex::new(String::new()));
    let out2 = Arc::clone(&out);
    let mut reader = m.try_clone().unwrap();
    std::thread::spawn(move || {
        let mut buf = [0u8; 4096];
        while let Ok(n) = reader.read(&mut buf) {
            if n == 0 {
                break;
            }
            out2.lock()
                .unwrap()
                .push_str(&String::from_utf8_lossy(&buf[..n]));
        }
    });
    let deadline = Instant::now() + Duration::from_secs(30);
    while !out.lock().unwrap().contains("started") {
        assert!(Instant::now() < deadline, "{}", out.lock().unwrap());
        std::thread::sleep(Duration::from_millis(50));
    }
    std::thread::sleep(Duration::from_millis(300));
    m.write_all(&[3]).unwrap();
    // Give bash time to start a second iteration if it is going to.
    std::thread::sleep(Duration::from_secs(5));
    let text = out.lock().unwrap().clone();
    let pid = child.id() as i32;
    unsafe { libc::kill(-pid, libc::SIGKILL) };
    let _ = child.wait();
    assert!(
        !text.contains("iter 2"),
        "Ctrl-C did not stop the bash loop; relevo exited instead of dying of SIGINT:\n{text}"
    );
}

/// `relevo mcp` never listens for signals, a local run included: SIGTERM still ends the
/// server after one, instead of being kept and failing every later run with 143.
#[test]
fn the_mcp_server_still_ends_on_sigterm_after_a_local_run() {
    use std::io::BufRead;
    let tmp = tempfile::tempdir().unwrap();
    let proj = tmp.path().join("proj");
    std::fs::create_dir_all(&proj).unwrap();
    let mut cmd = Command::new(relevo_bin());
    cmd.arg("mcp");
    client_env(&mut cmd, &tmp.path().join("state"));
    let mut child = cmd
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let mut lines = std::io::BufReader::new(child.stdout.take().unwrap()).lines();
    let mut send = |v: serde_json::Value| {
        let mut s = v.to_string();
        s.push('\n');
        stdin.write_all(s.as_bytes()).unwrap();
        stdin.flush().unwrap();
    };
    send(
        serde_json::json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"t","version":"1"}}}),
    );
    let _ = lines.next().unwrap().unwrap();
    send(serde_json::json!({"jsonrpc":"2.0","method":"notifications/initialized"}));
    let run = |id: u64| serde_json::json!({"jsonrpc":"2.0","id":id,"method":"tools/call","params":{"name":"relevo_run","arguments":{"dir":proj.to_str().unwrap(),"command":["sh","-c","echo ran"]}}});
    send(run(2));
    let first = lines.next().unwrap().unwrap();
    eprintln!("first run: {first}");
    unsafe { libc::kill(child.id() as i32, libc::SIGTERM) };
    std::thread::sleep(Duration::from_secs(2));
    let alive = child.try_wait().unwrap().is_none();
    let mut second = String::new();
    if alive {
        send(run(3));
        second = lines.next().map(|l| l.unwrap()).unwrap_or_default();
        eprintln!("second run after SIGTERM: {second}");
    }
    let _ = child.kill();
    let _ = child.wait();
    assert!(
        !alive,
        "relevo mcp survived SIGTERM; a later run answered: {second}"
    );
}

/// A bash script run as the session of a terminal of its own, as from a user's shell.
struct Terminal {
    child: std::process::Child,
    master: std::fs::File,
    out: Arc<Mutex<String>>,
}

impl Terminal {
    fn run(script: &str, dir: &std::path::Path, envs: &[(&str, &std::path::Path)]) -> Self {
        let (mut master, mut slave) = (0, 0);
        // SAFETY: openpty fills in two descriptors.
        let rc = unsafe {
            libc::openpty(
                &mut master,
                &mut slave,
                std::ptr::null_mut(),
                std::ptr::null(),
                std::ptr::null(),
            )
        };
        assert_eq!(rc, 0);
        let mut cmd = Command::new("bash");
        cmd.arg("-c")
            .arg(script)
            .env("RELEVO", relevo_bin())
            .env("DIR", dir);
        for (k, v) in envs {
            cmd.env(k, v);
        }
        client_env(&mut cmd, &dir.join("state"));
        // SAFETY: the descriptors are ours.
        let s = unsafe { OwnedFd::from_raw_fd(slave) };
        cmd.stdin(Stdio::from(s.try_clone().unwrap()))
            .stdout(Stdio::from(s.try_clone().unwrap()))
            .stderr(Stdio::from(s));
        // SAFETY: setsid and ioctl are async-signal-safe.
        unsafe {
            cmd.pre_exec(|| {
                libc::setsid();
                if libc::ioctl(0, libc::TIOCSCTTY, 0) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let child = cmd.spawn().unwrap();
        drop(cmd);
        // SAFETY: the descriptor is ours.
        let master = unsafe { std::fs::File::from_raw_fd(master) };
        let out = Arc::new(Mutex::new(String::new()));
        let (out2, mut reader) = (Arc::clone(&out), master.try_clone().unwrap());
        std::thread::spawn(move || {
            let mut buf = [0u8; 4096];
            while let Ok(n) = reader.read(&mut buf) {
                if n == 0 {
                    break;
                }
                out2.lock()
                    .unwrap()
                    .push_str(&String::from_utf8_lossy(&buf[..n]));
            }
        });
        Terminal { child, master, out }
    }

    fn wait_text(&self, text: &str) {
        let deadline = Instant::now() + Duration::from_secs(30);
        while !self.out.lock().unwrap().contains(text) {
            assert!(Instant::now() < deadline, "{}", self.out.lock().unwrap());
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    fn ctrl_c(&mut self) {
        self.master.write_all(&[3]).unwrap();
    }
}

impl Drop for Terminal {
    fn drop(&mut self) {
        // SAFETY: the session's process group, which this test started.
        unsafe { libc::kill(-(self.child.id() as i32), libc::SIGKILL) };
        let _ = self.child.wait();
    }
}

/// A command that takes 4 s to stop cleanly on SIGINT (more than the 3 s grace), and logs
/// each SIGINT it gets to `$LOG`; it writes its own pid and relevo's to `$PIDS`.
const SLOW_TO_STOP: &str = "echo $$ $PPID > \"$PIDS\"; trap 'echo int >> \"$LOG\"; sleep 4; echo done >> \"$LOG\"; exit 0' INT; echo started; while :; do sleep 0.1; done";

fn read(path: &std::path::Path) -> String {
    std::fs::read_to_string(path).unwrap_or_default()
}

fn alive(pid: &str) -> bool {
    std::fs::read_to_string(format!("/proc/{pid}/stat"))
        .map(|st| !st.rsplit_once(')').unwrap().1.trim_start().starts_with('Z'))
        .unwrap_or(false)
}

/// At a terminal the command stays in relevo's process group, with its streams redirected
/// too, so it keeps job control and the terminal's prompts. A Ctrl-C reaches it once, from
/// the terminal, and nothing kills it on a timer while it stops cleanly.
#[test]
fn at_a_terminal_the_command_keeps_job_control_and_stops_in_its_own_time() {
    let tmp = tempfile::tempdir().unwrap();
    let (groups, log, pids) = (
        tmp.path().join("groups"),
        tmp.path().join("log"),
        tmp.path().join("pids"),
    );
    let probe = tmp.path().join("probe.sh");
    std::fs::write(
        &probe,
        "echo \"$(cut -d' ' -f5 /proc/$$/stat) $(cut -d' ' -f5 /proc/$PPID/stat)\" > \"$GROUPS\"",
    )
    .unwrap();
    let slow = tmp.path().join("slow.sh");
    std::fs::write(&slow, SLOW_TO_STOP).unwrap();
    let mut term = Terminal::run(
        "\"$RELEVO\" run --dir \"$DIR\" -- sh \"$PROBE\" < /dev/null > /dev/null 2>&1; \"$RELEVO\" run --dir \"$DIR\" -- sh \"$SLOW\"",
        tmp.path(),
        &[
            ("GROUPS", &groups),
            ("LOG", &log),
            ("PIDS", &pids),
            ("PROBE", &probe),
            ("SLOW", &slow),
        ],
    );
    term.wait_text("started");
    let line = read(&groups);
    let ids: Vec<&str> = line.split_whitespace().collect();
    assert!(ids.len() == 2 && ids[0] == ids[1], "own group: {line:?}");

    std::thread::sleep(Duration::from_millis(300));
    term.ctrl_c();
    assert!(
        wait_for_text(&log, "done", 10),
        "the command was killed before it stopped cleanly: {:?}",
        read(&log)
    );
    assert_eq!(read(&log).matches("int").count(), 1, "{:?}", read(&log));
}

/// A SIGINT sent to relevo alone (`kill -INT`, an IDE's stop button) reaches the command at
/// a terminal too, once.
#[test]
fn at_a_terminal_a_sigint_to_relevo_alone_reaches_the_command() {
    let tmp = tempfile::tempdir().unwrap();
    let (log, pids, slow) = (
        tmp.path().join("log"),
        tmp.path().join("pids"),
        tmp.path().join("slow.sh"),
    );
    std::fs::write(&slow, SLOW_TO_STOP).unwrap();
    let term = Terminal::run(
        "\"$RELEVO\" run --dir \"$DIR\" -- sh \"$SLOW\"",
        tmp.path(),
        &[("LOG", &log), ("PIDS", &pids), ("SLOW", &slow)],
    );
    term.wait_text("started");
    let relevo: i32 = read(&pids)
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    // SAFETY: plain kill(2).
    unsafe { libc::kill(relevo, libc::SIGINT) };
    assert!(wait_for_text(&log, "done", 10), "{:?}", read(&log));
    assert_eq!(read(&log).matches("int").count(), 1, "{:?}", read(&log));
}

/// A second Ctrl-C at a terminal ends the command at once.
#[test]
fn at_a_terminal_a_second_ctrl_c_ends_the_command_at_once() {
    let tmp = tempfile::tempdir().unwrap();
    let (log, pids, slow) = (
        tmp.path().join("log"),
        tmp.path().join("pids"),
        tmp.path().join("slow.sh"),
    );
    std::fs::write(&slow, SLOW_TO_STOP).unwrap();
    let mut term = Terminal::run(
        "\"$RELEVO\" run --dir \"$DIR\" -- sh \"$SLOW\"",
        tmp.path(),
        &[("LOG", &log), ("PIDS", &pids), ("SLOW", &slow)],
    );
    term.wait_text("started");
    let command = read(&pids).split_whitespace().next().unwrap().to_string();
    std::thread::sleep(Duration::from_millis(300));
    term.ctrl_c();
    assert!(wait_for_text(&log, "int", 5));
    term.ctrl_c();
    std::thread::sleep(Duration::from_secs(1));
    assert!(!alive(&command), "the command outlived a second Ctrl-C");
    std::thread::sleep(Duration::from_secs(4));
    assert!(!read(&log).contains("done"), "{:?}", read(&log));
}

/// A signal ignored when relevo starts (`relevo run ... &` in a script) is not listened
/// for, so the command inherits the ignore.
#[test]
fn a_signal_ignored_when_relevo_starts_stays_ignored_for_its_command() {
    let tmp = tempfile::tempdir().unwrap();
    let seen = tmp.path().join("ignored");
    let mut cmd = Command::new("bash");
    cmd.arg("-c")
        .arg("trap '' INT TERM; exec \"$RELEVO\" run --dir \"$DIR\" -- sh -c 'grep SigIgn /proc/self/status > \"$SEEN\"'")
        .env("RELEVO", relevo_bin())
        .env("DIR", tmp.path())
        .env("SEEN", &seen);
    client_env(&mut cmd, &tmp.path().join("state"));
    no_terminal(&mut cmd);
    let status = cmd.stdin(Stdio::null()).status().unwrap();
    assert!(status.success());
    let line = read(&seen);
    let mask = u64::from_str_radix(line.split_whitespace().nth(1).unwrap(), 16).unwrap();
    let bit = |sig: i32| 1u64 << (sig - 1);
    assert_eq!(
        mask & (bit(libc::SIGINT) | bit(libc::SIGTERM)),
        bit(libc::SIGINT) | bit(libc::SIGTERM),
        "{line}"
    );
}

fn wait_for_text(path: &std::path::Path, text: &str, secs: u64) -> bool {
    let deadline = Instant::now() + Duration::from_secs(secs);
    while Instant::now() < deadline {
        if read(path).contains(text) {
            return true;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    false
}

/// A second signal must end relevo at once. While a remote job's output is being written
/// to a stdout nobody reads (a pager, a paused terminal), the stream task holds the stdout
/// lock in a blocked write, and `die_of` waits for that lock to flush stdout.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_sigterm_ends_relevo_while_its_stdout_is_stalled() {
    use relevo::config::{CoordinatorConfig, CoordinatorWorkerConfig, TenantConfig, WorkerConfig};
    use relevo::coordinator::{CoordinatorState, start_server_with_state};
    use relevo::security::hash_token;
    use relevo::store::Store;

    let tmp = tempfile::tempdir().unwrap();
    let coord_cfg = CoordinatorConfig {
        db_path: tmp.path().join("coord.db"),
        tenants: vec![TenantConfig {
            name: "t".to_string(),
            token_hash: hash_token("client-tok"),
            client_token_hashes: Vec::new(),
            clients: Vec::new(),
            client_uid: None,
        }],
        workers: vec![CoordinatorWorkerConfig {
            name: "w".to_string(),
            tenant: "t".to_string(),
            token_hash: hash_token("worker-tok"),
            speed: 0.4,
            max_jobs: 2,
            priority: 10,
            last_resort: false,
            kinds: Vec::new(),
            max_job_mb: None,
            machine: None,
            url: None,
            client_url: None,
        }],
        ..Default::default()
    };
    let store = Store::open(&coord_cfg.db_path).unwrap();
    let c_state = CoordinatorState::new(coord_cfg, store).unwrap();
    let (c_addr, _c) = start_server_with_state(c_state, "127.0.0.1:0")
        .await
        .unwrap();
    let coord = format!("http://{c_addr}");
    let (w_addr, w_state, _w) = relevo::worker::start_server(WorkerConfig {
        name: "w".to_string(),
        tenant: "t".to_string(),
        coordinator_url: coord.clone(),
        token: "worker-tok".to_string(),
        bind: "127.0.0.1:0".to_string(),
        data_dir: tmp.path().join("wdata"),
        ..Default::default()
    })
    .await
    .unwrap();
    w_state
        .send_heartbeat(&format!("http://{w_addr}"))
        .await
        .unwrap();
    let proj = tmp.path().join("proj");
    std::fs::create_dir_all(&proj).unwrap();
    std::fs::write(proj.join("a.txt"), "x").unwrap();

    let mut cmd = Command::new(relevo_bin());
    cmd.args(["run", "--dir"])
        .arg(&proj)
        .args([
            "--",
            "sh",
            "-c",
            "i=0; while [ $i -lt 4000 ]; do echo line-$i-xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx; i=$((i+1)); done; sleep 20",
        ])
        .env("RELEVO_COORDINATOR_URL", &coord)
        .env("RELEVO_TOKEN", "client-tok")
        .env("RELEVO_CLIENT_WORKER", "laptop")
        .env("RELEVO_STATE_DIR", tmp.path().join("state"))
        .env_remove("RELEVO_CONFIG")
        .env_remove("RELEVO_ACTIVE")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    // No terminal, as from a supervisor.
    unsafe {
        cmd.pre_exec(|| {
            libc::setsid();
            Ok(())
        });
    }
    let mut child = cmd.spawn().unwrap();
    // Nobody reads stdout: wait until relevo is blocked writing it.
    let mut err = child.stderr.take().unwrap();
    let errbuf = Arc::new(Mutex::new(String::new()));
    let errbuf2 = Arc::clone(&errbuf);
    std::thread::spawn(move || {
        let mut b = [0u8; 4096];
        while let Ok(n) = err.read(&mut b) {
            if n == 0 {
                break;
            }
            errbuf2
                .lock()
                .unwrap()
                .push_str(&String::from_utf8_lossy(&b[..n]));
        }
    });
    let started = Instant::now();
    while !errbuf.lock().unwrap().contains("running on")
        && started.elapsed() < Duration::from_secs(30)
    {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    tokio::time::sleep(Duration::from_secs(3)).await;
    let pid = child.id() as i32;
    unsafe { libc::kill(pid, libc::SIGTERM) };
    tokio::time::sleep(Duration::from_millis(500)).await;
    unsafe { libc::kill(pid, libc::SIGTERM) };
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut ended = None;
    while Instant::now() < deadline {
        if let Some(s) = child.try_wait().unwrap() {
            ended = Some(s);
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let wchan = std::fs::read_to_string(format!("/proc/{pid}/wchan")).unwrap_or_default();
    // Unblock and clean up whatever happened.
    let mut out = child.stdout.take().unwrap();
    std::thread::spawn(move || {
        let mut b = [0u8; 65536];
        while let Ok(n) = out.read(&mut b) {
            if n == 0 {
                break;
            }
        }
    });
    let after_unblock = {
        let d = Instant::now() + Duration::from_secs(5);
        let mut s = ended;
        while s.is_none() && Instant::now() < d {
            s = child.try_wait().unwrap();
            std::thread::sleep(Duration::from_millis(100));
        }
        s
    };
    let _ = child.kill();
    let _ = child.wait();
    assert!(
        ended.is_some(),
        "relevo outlived a second SIGTERM by 5 s with a stalled stdout (wchan {wchan}); once stdout was read it ended: {:?}; stderr: {}",
        after_unblock.map(|s| s.signal()),
        errbuf.lock().unwrap()
    );
}

/// A command that takes SIGINT and SIGTERM as requests: it logs each one and exits 0 once
/// none came for `quiet` seconds (its second argument).
const HANDLES_SIGNALS: &str = r#"# Logs every SIGINT/SIGTERM it gets with si_code and si_pid, then exits 0 after
# `quiet` seconds without a signal (or `max` seconds in all).
import os, signal, sys, time
log = sys.argv[1]
quiet = float(sys.argv[2]) if len(sys.argv) > 2 else 1.5
mode = sys.argv[3] if len(sys.argv) > 3 else "wait"
signal.signal(signal.SIGINT, signal.SIG_DFL)
signal.signal(signal.SIGTERM, signal.SIG_DFL)
signal.pthread_sigmask(signal.SIG_BLOCK, [signal.SIGINT, signal.SIGTERM])
with open(log, "a") as f:
    f.write(f"pid {os.getpid()} pgrp {os.getpgrp()} ppid {os.getppid()}\n")
print("started", flush=True)
got = 0
deadline = time.time() + 60
while time.time() < deadline:
    info = signal.sigtimedwait([signal.SIGINT, signal.SIGTERM], quiet if got else 60)
    if info is None:
        break
    got += 1
    with open(log, "a") as f:
        f.write(f"sig {info.si_signo} code {info.si_code} from {info.si_pid}\n")
with open(log, "a") as f:
    f.write("done\n")
sys.exit(0)"#;

/// A command that handles Ctrl-C and exits 0 lets a script go on, with relevo as without:
/// relevo exits with the command's code instead of dying of the SIGINT.
#[test]
fn a_command_that_handles_ctrl_c_and_exits_0_lets_the_script_go_on() {
    let tmp = tempfile::tempdir().unwrap();
    let (log1, log2, probe) = (
        tmp.path().join("log1"),
        tmp.path().join("log2"),
        tmp.path().join("probe.py"),
    );
    std::fs::write(&probe, HANDLES_SIGNALS).unwrap();
    let mut term = Terminal::run(
        "python3 \"$PROBE\" \"$LOG1\" 0.3; echo \"bare rc=$?\"; \"$RELEVO\" run --dir \"$DIR\" -- python3 \"$PROBE\" \"$LOG2\" 0.3; echo \"relevo rc=$?\"",
        tmp.path(),
        &[("PROBE", &probe), ("LOG1", &log1), ("LOG2", &log2)],
    );
    term.wait_text("started");
    std::thread::sleep(Duration::from_millis(300));
    term.ctrl_c();
    term.wait_text("bare rc=");
    assert!(wait_for_text(&log2, "pid", 30), "relevo run never started");
    std::thread::sleep(Duration::from_millis(500));
    term.ctrl_c();
    term.wait_text("relevo rc=");
    let text = term.out.lock().unwrap().clone();
    assert!(text.contains("bare rc=0"), "{text}");
    assert!(
        text.contains("relevo rc=0"),
        "{text}\nlog2: {}",
        read(&log2)
    );
}
