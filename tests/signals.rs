//! How `relevo run` and the MCP server behave on Ctrl-C and SIGTERM, seen from outside:
//! from a shell at a terminal, from a supervisor without one, and as a server.
#![cfg(target_os = "linux")]

use std::io::{Read, Write};
use std::os::fd::{FromRawFd, OwnedFd};
use std::os::unix::process::CommandExt;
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
