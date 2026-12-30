//! What happens when a worker cannot run a job: large file lists reach it, a job it
//! cannot start is recorded as failed with its reason, and jobs that need something only
//! this machine has stay here.

use std::fs;
use std::path::Path;
use std::process::Output;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use relevo::config::{CoordinatorConfig, CoordinatorWorkerConfig, TenantConfig, WorkerConfig};
use relevo::coordinator::{CoordinatorState, start_server_with_state};
use relevo::protocol::{PlacementRecord, StatusResponse, WorkerHeartbeat};
use relevo::security::hash_token;
use relevo::store::Store;
use relevo::worker::{self, WorkerState};
use tokio::process::Command;

const TENANT_TOKEN: &str = "t-secret";
const WORKER_TOKEN: &str = "w-secret";

/// A coordinator that knows one worker, `builder`.
async fn coordinator() -> (Arc<CoordinatorState>, String) {
    let cfg = CoordinatorConfig {
        tenants: vec![TenantConfig {
            name: "team".to_string(),
            token_hash: hash_token(TENANT_TOKEN),
            client_token_hashes: Vec::new(),
            clients: Vec::new(),
            client_uid: None,
        }],
        workers: vec![CoordinatorWorkerConfig {
            name: "builder".to_string(),
            tenant: "team".to_string(),
            token_hash: hash_token(WORKER_TOKEN),
            speed: 1.0,
            max_jobs: 2,
            priority: 1,
            last_resort: false,
            kinds: Vec::new(),
            max_job_mb: None,
            machine: None,
            url: None,
            client_url: None,
        }],
        ..Default::default()
    };
    let state = CoordinatorState::new(cfg, Store::open_in_memory().unwrap()).unwrap();
    let (addr, _) = start_server_with_state(Arc::clone(&state), "127.0.0.1:0")
        .await
        .unwrap();
    (state, format!("http://{addr}"))
}

async fn builder(coord_url: &str, data_dir: &Path) -> (String, Arc<WorkerState>) {
    let cfg = WorkerConfig {
        name: "builder".to_string(),
        tenant: "team".to_string(),
        coordinator_url: coord_url.to_string(),
        token: WORKER_TOKEN.to_string(),
        bind: "127.0.0.1:0".to_string(),
        data_dir: data_dir.to_path_buf(),
        ..Default::default()
    };
    let (addr, state, _) = worker::start_server(cfg).await.unwrap();
    let url = format!("http://{addr}");
    state.send_heartbeat(&url).await.unwrap();
    (url, state)
}

fn relevo(coord_url: &str, dir: &Path, command: &[&str]) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_relevo"));
    cmd.args(["run", "--dir", dir.to_str().unwrap(), "--"])
        .args(command)
        .env("RELEVO_COORDINATOR_URL", coord_url)
        .env("RELEVO_TOKEN", TENANT_TOKEN)
        .env("RELEVO_CLIENT_WORKER", "laptop")
        .env_remove("RELEVO_WHERE")
        .env_remove("RELEVO_ISOLATE_COMMAND");
    cmd
}

fn stderr(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).into_owned()
}

/// The tenant's placements, oldest first.
async fn placements(coord_url: &str) -> Vec<PlacementRecord> {
    let status: StatusResponse = reqwest::Client::new()
        .get(format!("{coord_url}/v1/status"))
        .bearer_auth(TENANT_TOKEN)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    status.recent_placements.into_iter().rev().collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_file_list_over_two_megabytes_reaches_the_worker() {
    let tmp = tempfile::tempdir().unwrap();
    let (_state, coord_url) = coordinator().await;
    let (worker_url, _worker) = builder(&coord_url, &tmp.path().join("w")).await;

    // Long names make a long list out of few files.
    let project = tmp.path().join("proj");
    fs::create_dir_all(project.join("files")).unwrap();
    let padding = "n".repeat(230);
    for i in 0..6000 {
        fs::write(project.join(format!("files/{i:05}-{padding}")), "").unwrap();
    }

    let out = relevo(&coord_url, &project, &["sh", "-c", "ls files | wc -l"])
        .output()
        .await
        .unwrap();
    let err = stderr(&out);
    assert!(out.status.success(), "{err}");
    assert!(err.contains("[relevo] running on builder"), "{err}");
    assert!(!err.contains("falling back"), "{err}");
    assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "6000");

    // The token is checked before the body is read, so an unknown caller learns nothing
    // from it, not even that it is no JSON.
    let refused = reqwest::Client::new()
        .post(format!("{worker_url}/v1/workspaces/abc/manifest"))
        .bearer_auth("nobody")
        .body("not json")
        .send()
        .await
        .unwrap();
    assert_eq!(refused.status().as_u16(), 401);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_the_worker_cannot_start_is_recorded_as_failed_with_its_reason() {
    let tmp = tempfile::tempdir().unwrap();
    let (state, coord_url) = coordinator().await;

    // A worker that beats but refuses every file list.
    let refusing = axum::Router::new().fallback(|| async { axum::http::StatusCode::IM_A_TEAPOT });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, refusing).await });
    let beat = reqwest::Client::new()
        .post(format!("{coord_url}/v1/workers/heartbeat"))
        .bearer_auth(WORKER_TOKEN)
        .json(&WorkerHeartbeat {
            name: "builder".to_string(),
            tenant: "team".to_string(),
            url,
            free_mb: 8192,
            total_mb: 16384,
            cores: 8,
            load_1m: 0.1,
            max_jobs: 2,
            has_admission_hook: false,
            admit_token: None,
            running_jobs: Vec::new(),
            warm_workspaces: Vec::new(),
            live_daemons: Vec::new(),
            user_uid: None,
        })
        .send()
        .await
        .unwrap();
    assert!(beat.status().is_success());

    let failing = async || -> u64 {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        state.refresh_failing_workers(now.as_secs() as i64).await;
        let health: serde_json::Value = reqwest::get(format!("{coord_url}/health"))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(health["workers_healthy"], 1);
        health["workers_failing"].as_u64().unwrap()
    };

    let project = tmp.path().join("proj");
    fs::create_dir_all(&project).unwrap();
    for round in 1..=3 {
        assert_eq!(failing().await, 0, "before round {round}");
        let out = relevo(&coord_url, &project, &["sh", "-c", "echo ran"])
            .output()
            .await
            .unwrap();
        assert!(out.status.success(), "{}", stderr(&out));
        assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "ran");
    }
    assert_eq!(failing().await, 1);

    let records = placements(&coord_url).await;
    assert_eq!(records.len(), 6, "a remote and a local one per run");
    for pair in records.chunks(2) {
        let (remote, local) = (&pair[0], &pair[1]);
        assert_eq!(remote.chosen_worker, "builder");
        assert_eq!(remote.status, "failed");
        let failure = remote.failure.as_deref().unwrap();
        assert!(failure.contains("HTTP 418"), "{failure}");
        assert!(local.local);
        assert_eq!(local.status, "finished");
        assert!(
            local.reason.contains("sync to builder failed before start"),
            "{}",
            local.reason
        );
    }

    let metrics = reqwest::Client::new()
        .get(format!("{coord_url}/metrics"))
        .bearer_auth(TENANT_TOKEN)
        .send()
        .await
        .unwrap();
    if metrics.status().is_success() {
        let text = metrics.text().await.unwrap();
        assert!(text.contains("relevo_remote_failures_total 3"), "{text}");
        assert!(text.contains("relevo_workers_failing 1"), "{text}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_that_only_passes_here_is_not_sent_there_again() {
    let tmp = tempfile::tempdir().unwrap();
    let (_state, coord_url) = coordinator().await;
    let (_url, _worker) = builder(&coord_url, &tmp.path().join("w")).await;
    let project = tmp.path().join("proj");
    fs::create_dir_all(&project).unwrap();

    // The variable stands for a tool that only this machine has.
    let command = ["sh", "-c", "test \"$ONLY_HERE\" = yes"];
    let run = |place: Option<&str>| {
        let mut cmd = relevo(&coord_url, &project, &command);
        cmd.env("ONLY_HERE", "yes");
        if let Some(place) = place {
            cmd.env("RELEVO_WHERE", place);
        }
        cmd
    };

    let there = run(None).output().await.unwrap();
    assert!(!there.status.success());
    assert!(stderr(&there).contains("running on builder"));
    let here = run(Some("local")).output().await.unwrap();
    assert!(here.status.success(), "{}", stderr(&here));

    let next = run(None).output().await.unwrap();
    let err = stderr(&next);
    assert!(next.status.success(), "{err}");
    assert!(err.contains("running locally on laptop"), "{err}");
    assert!(
        err.contains("not on builder: this job exited 1 there and then passed on laptop"),
        "{err}"
    );
    // Asking for the worker by name still sends it.
    let forced = run(Some("builder")).output().await.unwrap();
    assert!(stderr(&forced).contains("running on builder"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_command_stays_with_its_node_modules() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().unwrap();
    let (_state, coord_url) = coordinator().await;
    let (_url, _worker) = builder(&coord_url, &tmp.path().join("w")).await;
    let project = tmp.path().join("proj");
    fs::create_dir_all(project.join(".git")).unwrap();
    fs::create_dir_all(project.join("node_modules/dep")).unwrap();
    fs::write(project.join("node_modules/dep/index.js"), "").unwrap();
    fs::write(project.join(".gitignore"), "node_modules\n").unwrap();
    let bin = tmp.path().join("bin");
    fs::create_dir_all(&bin).unwrap();
    fs::write(bin.join("pnpm"), "#!/bin/sh\nls node_modules\n").unwrap();
    fs::set_permissions(bin.join("pnpm"), fs::Permissions::from_mode(0o755)).unwrap();
    let path = format!("{}:{}", bin.display(), std::env::var("PATH").unwrap());

    let out = relevo(&coord_url, &project, &["pnpm", "run", "build"])
        .env("PATH", path)
        .output()
        .await
        .unwrap();
    let err = stderr(&out);
    assert!(out.status.success(), "{err}");
    assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "dep");
    assert!(
        err.contains("pnpm needs node_modules, which is not sent to workers"),
        "{err}"
    );
    let records = placements(&coord_url).await;
    assert_eq!(records.len(), 1);
    assert!(records[0].reason.contains("needs node_modules"));
}
