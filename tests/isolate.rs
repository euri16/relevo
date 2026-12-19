//! The client's `isolate_command`: the hook a job that runs on this machine goes through
//! first, unless it is a Gradle build.
#![cfg(target_os = "linux")]

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;

use relevo::config::{CoordinatorConfig, PlacementPolicy, TenantConfig};
use relevo::coordinator;
use relevo::security::hash_token;

fn relevo_bin() -> &'static str {
    env!("CARGO_BIN_EXE_relevo")
}

struct Setup {
    _tmp: tempfile::TempDir,
    root: PathBuf,
    project: PathBuf,
    /// What the hook wrote: its parent's pid and its arguments.
    record: PathBuf,
    hook: PathBuf,
}

fn setup() -> Setup {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().to_path_buf();
    let project = root.join("proj");
    std::fs::create_dir_all(&project).unwrap();
    std::fs::write(project.join("main.rs"), "fn main() {}\n").unwrap();
    let record = root.join("hook.txt");
    let hook = root.join("hook.sh");
    write_script(
        &hook,
        &format!(
            "echo \"$PPID $*\" > {}\necho 'build-test.scope: capped at 1 MB, no swap'\n",
            record.display()
        ),
    );
    Setup {
        _tmp: tmp,
        root,
        project,
        record,
        hook,
    }
}

fn write_script(path: &Path, body: &str) {
    std::fs::write(path, format!("#!/bin/sh\n{body}")).unwrap();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
}

/// A client config for `coordinator_url`, with `isolate_command` when given, and the
/// default kind's peak set to 777 MB so the hook shows where its figure came from.
fn client_config(s: &Setup, coordinator_url: &str, token: &str, hook: Option<&str>) -> PathBuf {
    let path = s.root.join("client.toml");
    let mut toml = format!(
        "coordinator_url = \"{coordinator_url}\"\ntoken = \"{token}\"\nclient_worker = \"box\"\n\
         connect_timeout_secs = 1\nrequest_timeout_secs = 5\nadmission_wait_secs = 5\n"
    );
    if let Some(hook) = hook {
        toml.push_str(&format!("isolate_command = \"{hook}\"\n"));
    }
    toml.push_str("\n[kinds.default]\ndefault_peak_mb = 777\n");
    std::fs::write(&path, toml).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    path
}

/// `relevo run` with a coordinator that refuses connections, so the job runs here.
fn run_offline(s: &Setup, hook: Option<&str>, args: &[&str]) -> std::process::Output {
    let cfg = client_config(s, "http://127.0.0.1:1", "t", hook);
    relevo(s, &cfg).args(args).output().unwrap()
}

fn relevo(s: &Setup, cfg: &Path) -> Command {
    let mut cmd = Command::new(relevo_bin());
    cmd.arg("--config")
        .arg(cfg)
        .current_dir(&s.project)
        .env("RELEVO_STATE_DIR", s.root.join("state"))
        .env_remove("RELEVO_CONFIG")
        .env_remove("RELEVO_ACTIVE")
        .env_remove("RELEVO_WHERE")
        .env_remove("RELEVO_ISOLATE_COMMAND")
        .env_remove("RELEVO_COORDINATOR_URL")
        .env_remove("RELEVO_TOKEN");
    cmd
}

fn read(path: &Path) -> String {
    std::fs::read_to_string(path).unwrap().trim().to_string()
}

#[test]
fn the_hook_is_the_parent_of_the_process_that_becomes_the_command() {
    let s = setup();
    let hook = format!("{} --mb {{mb}}", s.hook.display());
    let out = run_offline(
        &s,
        Some(&hook),
        &["run", "--", "sh", "-c", "echo $$ > cmd.pid; exit 3"],
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(3), "stderr: {stderr}");

    // Without a placement the hook gets the kind's default peak.
    let command_pid = read(&s.project.join("cmd.pid"));
    assert_eq!(read(&s.record), format!("{command_pid} --mb 777"));
    assert!(
        stderr.contains("[relevo] isolated: build-test.scope: capped at 1 MB, no swap"),
        "stderr: {stderr}"
    );
}

#[test]
fn the_hook_never_reaches_relevos_own_output() {
    let s = setup();
    let hook = format!("{} --mb {{mb}}", s.hook.display());
    let out = run_offline(&s, Some(&hook), &["run", "--json", "--", "true"]);
    assert_eq!(out.status.code(), Some(0));
    let json: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(json["local"], true);
    assert!(s.record.exists());
    let log = std::fs::read_to_string(json["log_path"].as_str().unwrap()).unwrap();
    assert!(log.contains("[relevo] isolated:"), "log: {log}");
}

#[test]
fn gradle_builds_skip_the_hook() {
    let s = setup();
    let hook = format!("{} --mb {{mb}}", s.hook.display());
    write_script(&s.project.join("gradlew"), "echo ran > ran.txt\n");

    let out = run_offline(&s, Some(&hook), &["run", "--", "./gradlew", "build"]);
    assert_eq!(out.status.code(), Some(0));
    assert_eq!(read(&s.project.join("ran.txt")), "ran");

    let out = run_offline(
        &s,
        Some(&hook),
        &[
            "run",
            "--kind",
            "gradle",
            "--",
            "sh",
            "-c",
            "echo $PPID > ppid",
        ],
    );
    assert_eq!(out.status.code(), Some(0));
    assert!(!s.record.exists(), "the hook ran for a Gradle build");
}

#[test]
fn without_the_key_the_command_is_relevos_own_child() {
    let s = setup();
    let cfg = client_config(&s, "http://127.0.0.1:1", "t", None);
    let child = relevo(&s, &cfg)
        .args(["run", "--", "sh", "-c", "echo $PPID > ppid"])
        .spawn()
        .unwrap();
    let relevo_pid = child.id();
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success());
    assert_eq!(read(&s.project.join("ppid")), relevo_pid.to_string());
    assert!(!s.record.exists());
}

#[test]
fn a_hook_that_fails_or_is_missing_never_stops_the_command() {
    let s = setup();
    write_script(
        &s.root.join("refuse.sh"),
        "echo 'not a build of a Paseo agent' >&2\nexit 1\n",
    );
    let refuse = format!("{} --mb {{mb}}", s.root.join("refuse.sh").display());
    let out = run_offline(&s, Some(&refuse), &["run", "--", "sh", "-c", "exit 4"]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(4), "stderr: {stderr}");
    assert!(
        stderr.contains(
            "isolate_command failed (exit 1: not a build of a Paseo agent); running without isolation"
        ),
        "stderr: {stderr}"
    );

    let missing = format!("{} --mb {{mb}}", s.root.join("missing").display());
    let out = run_offline(&s, Some(&missing), &["run", "--", "sh", "-c", "exit 5"]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(5), "stderr: {stderr}");
    assert!(
        stderr.contains("isolate_command could not start"),
        "stderr: {stderr}"
    );
}

#[test]
fn the_environment_variable_sets_and_clears_the_hook() {
    let s = setup();
    let cfg = client_config(&s, "http://127.0.0.1:1", "t", None);
    let hook = format!("{} --mb {{mb}}", s.hook.display());
    let out = relevo(&s, &cfg)
        .env("RELEVO_ISOLATE_COMMAND", &hook)
        .args(["run", "--", "true"])
        .output()
        .unwrap();
    assert!(out.status.success());
    assert!(read(&s.record).ends_with(" --mb 777"));

    std::fs::remove_file(&s.record).unwrap();
    let cfg = client_config(&s, "http://127.0.0.1:1", "t", Some(&hook));
    let out = relevo(&s, &cfg)
        .env("RELEVO_ISOLATE_COMMAND", "")
        .args(["run", "--", "true"])
        .output()
        .unwrap();
    assert!(out.status.success());
    assert!(
        !s.record.exists(),
        "an empty RELEVO_ISOLATE_COMMAND should turn it off"
    );
}

/// A local placement gives the hook the memory turn the coordinator expects the job to
/// need, the same figure it holds the turn for, rather than the client's own default.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_local_placement_gives_the_hook_the_coordinators_expected_peak() {
    let s = setup();
    let token = "isolate-client-tok";
    let coord_cfg = CoordinatorConfig {
        bind: "127.0.0.1:0".to_string(),
        db_path: s.root.join("coord.db"),
        policy: PlacementPolicy::Fastest,
        tenants: vec![TenantConfig {
            name: "eng".to_string(),
            token_hash: String::new(),
            client_token_hashes: vec![hash_token(token)],
            clients: Vec::new(),
            client_uid: None,
        }],
        ..Default::default()
    };
    let expected_mb = coord_cfg.kind_config("default").default_peak_mb;
    assert_ne!(expected_mb, 777);
    let (addr, handle) = coordinator::start_server(coord_cfg).await.unwrap();

    let hook = format!("{} --mb {{mb}}", s.hook.display());
    let cfg = client_config(&s, &format!("http://{addr}"), token, Some(&hook));
    let mut cmd = relevo(&s, &cfg);
    cmd.env("RELEVO_WHERE", "local")
        .args(["run", "--", "sh", "-c", "echo $$ > cmd.pid"]);
    let out = tokio::task::spawn_blocking(move || cmd.output().unwrap())
        .await
        .unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "stderr: {stderr}");
    assert!(stderr.contains("running locally"), "stderr: {stderr}");

    let command_pid = read(&s.project.join("cmd.pid"));
    assert_eq!(read(&s.record), format!("{command_pid} --mb {expected_mb}"));
    handle.abort();
}
