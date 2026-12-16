use std::path::PathBuf;
use std::process::Stdio;
use std::time::{Duration, Instant};

use relevo::config::{
    CoordinatorConfig, CoordinatorWorkerConfig, PlacementPolicy, TenantConfig, WorkerConfig,
};
use relevo::coordinator;
use relevo::runs::exit_code;
use relevo::security::hash_token;
use relevo::worker;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;

fn relevo_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_relevo"))
}

fn write_client_toml(dir: &std::path::Path, coord_url: &str, token: &str) -> PathBuf {
    let path = dir.join("client.toml");
    let content = format!(
        "coordinator_url = \"{}\"\ntoken = \"{}\"\nclient_worker = \"local-dev\"\nconnect_timeout_secs = 2\nrequest_timeout_secs = 5\n",
        coord_url, token
    );
    std::fs::write(&path, content).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    path
}

async fn wait_for_healthy_worker(coord_url: &str, token: &str, worker_name: &str) {
    let client = reqwest::Client::new();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(resp) = client
            .get(format!("{coord_url}/v1/status"))
            .bearer_auth(token)
            .send()
            .await
            && resp.status().is_success()
            && let Ok(status) = resp.json::<relevo::protocol::StatusResponse>().await
            && status
                .workers
                .iter()
                .any(|w| w.name == worker_name && w.healthy)
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "worker {worker_name} did not become healthy in time"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn agent_cli_summary_json_explain_lifeline_and_exit_codes() {
    let tmp = tempfile::tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let project_dir = tmp.path().join("proj");
    std::fs::create_dir_all(&project_dir).unwrap();
    std::fs::write(project_dir.join("main.kt"), "fun main() {}\n").unwrap();

    let client_tok = "agent-client-tok-1";
    let worker_tok = "agent-worker-tok-1";

    let coord_cfg = CoordinatorConfig {
        bind: "127.0.0.1:0".to_string(),
        db_path: tmp.path().join("coord.db"),
        policy: PlacementPolicy::Fastest,
        tenants: vec![TenantConfig {
            name: "eng".to_string(),
            token_hash: String::new(),
            client_token_hashes: vec![hash_token(client_tok)],
            clients: Vec::new(),
            client_uid: None,
        }],
        workers: vec![CoordinatorWorkerConfig {
            name: "w1".to_string(),
            tenant: "eng".to_string(),
            token_hash: hash_token(worker_tok),
            speed: 2.0,
            max_jobs: 1,
            priority: 10,
            last_resort: false,
            kinds: Vec::new(),
            max_job_mb: None,
            machine: Some("box-1".to_string()),
            url: None,
            client_url: None,
        }],
        ..Default::default()
    };

    let (coord_addr, coord_handle) = coordinator::start_server(coord_cfg).await.unwrap();
    let coord_url = format!("http://{coord_addr}");

    let worker_cfg = WorkerConfig {
        bind: "127.0.0.1:0".to_string(),
        name: "w1".to_string(),
        tenant: "eng".to_string(),
        coordinator_url: coord_url.clone(),
        token: worker_tok.to_string(),
        data_dir: tmp.path().join("w1-data"),
        max_jobs: 1,
        heartbeat_interval_secs: 1,
        queue_wait_secs: 15,
        ..Default::default()
    };
    let (_w_addr, _w_state, w_handle) = worker::start_server(worker_cfg).await.unwrap();
    wait_for_healthy_worker(&coord_url, client_tok, "w1").await;

    let cfg_path = write_client_toml(tmp.path(), &coord_url, client_tok);

    // 1. `relevo run --summary --json` extracts compiler errors and failed tests cleanly.
    let out = Command::new(relevo_bin())
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "run",
            "--dir",
            project_dir.to_str().unwrap(),
            "--summary",
            "--json",
            "--",
            "sh",
            "-c",
            "echo 'Compiling 200 noisy files...'; echo 'e: file:///repo/App.kt:9:4 Unresolved reference: bar'; echo 'com.example.AppTest > failsFast FAILED'; exit 2",
        ])
        .env("RELEVO_STATE_DIR", &state_dir)
        .output()
        .await
        .unwrap();
    assert_eq!(out.status.code(), Some(2));
    let json: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(json["worker"], "w1");
    assert_eq!(json["exit_code"], 2);
    let ticket = json["ticket"].as_str().unwrap().to_string();
    assert!(!ticket.is_empty());
    assert!(
        json["errors"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v.as_str().unwrap().contains("Unresolved reference: bar"))
    );
    assert!(
        json["failed_tests"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v.as_str().unwrap().contains("failsFast FAILED"))
    );
    let log_path = PathBuf::from(json["log_path"].as_str().unwrap());
    assert!(log_path.exists());
    let full_log = std::fs::read_to_string(&log_path).unwrap();
    assert!(full_log.contains("Compiling 200 noisy files..."));

    // 2. `relevo run --summary` (text mode) prints compact summary without raw noise.
    let sum_out = Command::new(relevo_bin())
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "run",
            "--dir",
            project_dir.to_str().unwrap(),
            "--summary",
            "--",
            "sh",
            "-c",
            "echo 'NOISY_LINE_HIDDEN_IN_SUMMARY'; echo 'error[E0425]: cannot find value x'; exit 3",
        ])
        .env("RELEVO_STATE_DIR", &state_dir)
        .output()
        .await
        .unwrap();
    assert_eq!(sum_out.status.code(), Some(3));
    let sum_stdout = String::from_utf8_lossy(&sum_out.stdout);
    assert!(!sum_stdout.contains("NOISY_LINE_HIDDEN_IN_SUMMARY"));
    assert!(sum_stdout.contains("error[E0425]: cannot find value x"));
    assert!(sum_stdout.contains("full_log="));

    // 3. `relevo explain <ticket> --json` and text mode.
    let exp_out = Command::new(relevo_bin())
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "explain",
            &ticket,
            "--json",
        ])
        .output()
        .await
        .unwrap();
    assert_eq!(exp_out.status.code(), Some(exit_code::OK));
    let exp_json: serde_json::Value = serde_json::from_slice(&exp_out.stdout).unwrap();
    assert_eq!(exp_json["id"], ticket);
    assert_eq!(exp_json["chosen_worker"], "w1");
    assert!(!exp_json["candidates"].as_array().unwrap().is_empty());

    // Unknown ticket returns stable exit code 66 (NOT_FOUND).
    let missing = Command::new(relevo_bin())
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "explain",
            "does-not-exist",
        ])
        .output()
        .await
        .unwrap();
    assert_eq!(missing.status.code(), Some(exit_code::NOT_FOUND));

    // 4. Waiting lifeline while a busy worker slot queues the second job.
    let mut blocker = Command::new(relevo_bin())
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "run",
            "--dir",
            project_dir.to_str().unwrap(),
            "--where",
            "w1",
            "--",
            "sh",
            "-c",
            "sleep 3",
        ])
        .env("RELEVO_STATE_DIR", &state_dir)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();

    // Give the blocker a moment to occupy w1's single slot.
    tokio::time::sleep(Duration::from_millis(600)).await;

    let waiter = Command::new(relevo_bin())
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "run",
            "--dir",
            project_dir.to_str().unwrap(),
            "--where",
            "w1",
            "--",
            "sh",
            "-c",
            "echo after-queue",
        ])
        .env("RELEVO_STATE_DIR", &state_dir)
        .env("RELEVO_LIFELINE_SECS", "1")
        .output()
        .await
        .unwrap();
    let _ = blocker.wait().await;
    assert_eq!(waiter.status.code(), Some(0));
    let waiter_stderr = String::from_utf8_lossy(&waiter.stderr);
    assert!(
        waiter_stderr.contains("waiting for slot on w1"),
        "expected waiting lifeline in stderr, got: {waiter_stderr}"
    );

    // 5. Stable exit codes: 64 (usage), 65 (auth), 69 (unavailable).
    let usage_out = Command::new(relevo_bin())
        .args(["--definitely-invalid-flag"])
        .output()
        .await
        .unwrap();
    assert_eq!(usage_out.status.code(), Some(exit_code::USAGE));

    let bad_auth = Command::new(relevo_bin())
        .args(["--config", cfg_path.to_str().unwrap(), "status"])
        .env("RELEVO_TOKEN", "wrong-token")
        .output()
        .await
        .unwrap();
    assert_eq!(bad_auth.status.code(), Some(exit_code::AUTH));

    let dead_coord = Command::new(relevo_bin())
        .args(["--config", cfg_path.to_str().unwrap(), "status"])
        .env("RELEVO_COORDINATOR_URL", "http://127.0.0.1:1")
        .output()
        .await
        .unwrap();
    assert_eq!(dead_coord.status.code(), Some(exit_code::UNAVAILABLE));

    w_handle.abort();
    coord_handle.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn agent_detach_wait_timeout_logs_and_cancel() {
    let tmp = tempfile::tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let project_dir = tmp.path().join("proj");
    std::fs::create_dir_all(&project_dir).unwrap();
    std::fs::write(project_dir.join("a.txt"), "hello\n").unwrap();

    let client_tok = "detach-client-tok";
    let worker_tok = "detach-worker-tok";

    let coord_cfg = CoordinatorConfig {
        bind: "127.0.0.1:0".to_string(),
        db_path: tmp.path().join("coord.db"),
        policy: PlacementPolicy::Fastest,
        tenants: vec![TenantConfig {
            name: "eng".to_string(),
            token_hash: hash_token(client_tok),
            client_token_hashes: Vec::new(),
            clients: Vec::new(),
            client_uid: None,
        }],
        workers: vec![CoordinatorWorkerConfig {
            name: "w1".to_string(),
            tenant: "eng".to_string(),
            token_hash: hash_token(worker_tok),
            speed: 2.0,
            max_jobs: 2,
            priority: 10,
            last_resort: false,
            kinds: Vec::new(),
            max_job_mb: None,
            machine: Some("box-1".to_string()),
            url: None,
            client_url: None,
        }],
        ..Default::default()
    };

    let (coord_addr, coord_handle) = coordinator::start_server(coord_cfg).await.unwrap();
    let coord_url = format!("http://{coord_addr}");

    let worker_cfg = WorkerConfig {
        bind: "127.0.0.1:0".to_string(),
        name: "w1".to_string(),
        tenant: "eng".to_string(),
        coordinator_url: coord_url.clone(),
        token: worker_tok.to_string(),
        data_dir: tmp.path().join("w1-data"),
        max_jobs: 2,
        heartbeat_interval_secs: 1,
        ..Default::default()
    };
    let (_w_addr, _w_state, w_handle) = worker::start_server(worker_cfg).await.unwrap();
    wait_for_healthy_worker(&coord_url, client_tok, "w1").await;

    let cfg_path = write_client_toml(tmp.path(), &coord_url, client_tok);

    // 1. Launch detached build that takes ~2s and fails with a compiler error.
    let detach_out = Command::new(relevo_bin())
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "run",
            "--dir",
            project_dir.to_str().unwrap(),
            "--detach",
            "--json",
            "--",
            "sh",
            "-c",
            "echo line1; sleep 2; echo 'e: file:///src/Bad.kt:3:1 Syntax error'; exit 4",
        ])
        .env("RELEVO_STATE_DIR", &state_dir)
        .output()
        .await
        .unwrap();
    assert_eq!(detach_out.status.code(), Some(0));
    let meta: serde_json::Value = serde_json::from_slice(&detach_out.stdout).unwrap();
    let run_id = meta["id"].as_str().unwrap().to_string();

    // 2. Bounded `relevo wait --timeout 1` returns exit code 124 (TIMEOUT) while running.
    let timeout_out = Command::new(relevo_bin())
        .args(["wait", &run_id, "--timeout", "1", "--json"])
        .env("RELEVO_STATE_DIR", &state_dir)
        .output()
        .await
        .unwrap();
    assert_eq!(timeout_out.status.code(), Some(exit_code::TIMEOUT));
    let t_json: serde_json::Value = serde_json::from_slice(&timeout_out.stdout).unwrap();
    assert_eq!(t_json["exit_code"], exit_code::TIMEOUT);

    // 3. Full `relevo wait --summary --json` waits to completion and returns command exit code 4.
    let done_out = Command::new(relevo_bin())
        .args(["wait", &run_id, "--summary", "--json"])
        .env("RELEVO_STATE_DIR", &state_dir)
        .output()
        .await
        .unwrap();
    assert_eq!(done_out.status.code(), Some(4));
    let done_json: serde_json::Value = serde_json::from_slice(&done_out.stdout).unwrap();
    assert_eq!(done_json["state"], "finished");
    assert_eq!(done_json["worker"], "w1");
    assert!(
        done_json["errors"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v.as_str().unwrap().contains("Syntax error"))
    );

    // 4. `relevo logs <id> --errors --json` and `--tail`.
    let err_logs = Command::new(relevo_bin())
        .args(["logs", &run_id, "--errors", "--json"])
        .env("RELEVO_STATE_DIR", &state_dir)
        .output()
        .await
        .unwrap();
    assert_eq!(err_logs.status.code(), Some(0));
    let err_json: serde_json::Value = serde_json::from_slice(&err_logs.stdout).unwrap();
    assert!(err_json["log"].is_null());
    assert!(
        err_json["errors"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v.as_str().unwrap().contains("Syntax error"))
    );

    let tail_logs = Command::new(relevo_bin())
        .args(["logs", &run_id, "--tail", "1"])
        .env("RELEVO_STATE_DIR", &state_dir)
        .output()
        .await
        .unwrap();
    assert_eq!(tail_logs.status.code(), Some(0));
    assert!(String::from_utf8_lossy(&tail_logs.stdout).contains("Syntax error"));

    // 5. Detached long sleep cancelled promptly via `relevo cancel <id>`.
    let long_out = Command::new(relevo_bin())
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "run",
            "--dir",
            project_dir.to_str().unwrap(),
            "--detach",
            "--",
            "sh",
            "-c",
            "sleep 30",
        ])
        .env("RELEVO_STATE_DIR", &state_dir)
        .output()
        .await
        .unwrap();
    assert_eq!(long_out.status.code(), Some(0));
    let long_id = String::from_utf8_lossy(&long_out.stdout).trim().to_string();

    // Wait briefly so the remote job is started on w1.
    tokio::time::sleep(Duration::from_millis(800)).await;

    let t0 = Instant::now();
    let cancel_out = Command::new(relevo_bin())
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "cancel",
            &long_id,
            "--json",
        ])
        .env("RELEVO_STATE_DIR", &state_dir)
        .output()
        .await
        .unwrap();
    assert_eq!(cancel_out.status.code(), Some(0));
    let c_json: serde_json::Value = serde_json::from_slice(&cancel_out.stdout).unwrap();
    assert_eq!(c_json["state"], "cancelled");
    assert!(t0.elapsed() < Duration::from_secs(5));

    // Verify worker slot drains quickly (remote sleep 30 was killed).
    let client = reqwest::Client::new();
    let deadline = Instant::now() + Duration::from_secs(6);
    loop {
        let status = client
            .get(format!("{coord_url}/v1/status"))
            .bearer_auth(client_tok)
            .send()
            .await
            .unwrap()
            .json::<relevo::protocol::StatusResponse>()
            .await
            .unwrap();
        if status.workers.iter().all(|w| w.running_jobs.is_empty()) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "remote job did not stop after relevo cancel"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    w_handle.abort();
    coord_handle.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn client_key_vs_admin_key_isolation_and_live_key_rotation() {
    let tmp = tempfile::tempdir().unwrap();
    let admin_tok = "coord-super-admin-secret";
    let client_tok_1 = "agent-scoped-client-1";
    let client_tok_2 = "agent-scoped-client-2";

    let coord_cfg = CoordinatorConfig {
        bind: "127.0.0.1:0".to_string(),
        db_path: tmp.path().join("coord.db"),
        policy: PlacementPolicy::Priority,
        admin_token_hashes: vec![hash_token(admin_tok)],
        tenants: vec![TenantConfig {
            name: "agents".to_string(),
            token_hash: String::new(),
            client_token_hashes: vec![hash_token(client_tok_1)],
            clients: Vec::new(),
            client_uid: None,
        }],
        workers: Vec::new(),
        ..Default::default()
    };

    let (coord_addr, coord_handle) = coordinator::start_server(coord_cfg).await.unwrap();
    let coord_url = format!("http://{coord_addr}");
    let cfg_path = write_client_toml(tmp.path(), &coord_url, client_tok_1);

    // 1. Client key works for normal tenant operations (`status`).
    let status_ok = Command::new(relevo_bin())
        .args(["--config", cfg_path.to_str().unwrap(), "status", "--json"])
        .output()
        .await
        .unwrap();
    assert_eq!(status_ok.status.code(), Some(0));

    // 2. Client key is REJECTED (HTTP 403 -> exit 65 AUTH) on all admin endpoints.
    let http = reqwest::Client::new();
    let r_cfg = http
        .get(format!("{coord_url}/v1/admin/config"))
        .bearer_auth(client_tok_1)
        .send()
        .await
        .unwrap();
    assert_eq!(r_cfg.status(), reqwest::StatusCode::FORBIDDEN);

    let r_key = http
        .post(format!("{coord_url}/v1/admin/tenants/agents/keys"))
        .bearer_auth(client_tok_1)
        .json(&serde_json::json!({ "token_hash": hash_token(client_tok_2) }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_key.status(), reqwest::StatusCode::FORBIDDEN);

    let cli_forbidden = Command::new(relevo_bin())
        .args(["--config", cfg_path.to_str().unwrap(), "admin", "config"])
        .env("RELEVO_ADMIN_TOKEN", client_tok_1)
        .output()
        .await
        .unwrap();
    assert_eq!(cli_forbidden.status.code(), Some(exit_code::AUTH));

    // 3. Unknown key gets 401 Unauthorized.
    let r_unauth = http
        .get(format!("{coord_url}/v1/admin/config"))
        .bearer_auth("totally-unknown")
        .send()
        .await
        .unwrap();
    assert_eq!(r_unauth.status(), reqwest::StatusCode::UNAUTHORIZED);

    // 4. Admin key can inspect config, add a second client key via stdin, upsert/delete a worker, and revoke keys live.
    let admin_cfg_out = Command::new(relevo_bin())
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "admin",
            "config",
            "--json",
        ])
        .env("RELEVO_ADMIN_TOKEN", admin_tok)
        .output()
        .await
        .unwrap();
    assert_eq!(admin_cfg_out.status.code(), Some(0));
    let admin_json: serde_json::Value = serde_json::from_slice(&admin_cfg_out.stdout).unwrap();
    assert_eq!(admin_json["admin_key_count"], 1);
    assert_eq!(admin_json["tenants"][0]["client_key_count"], 1);

    // Add client_tok_2 hash via stdin.
    let mut add_child = Command::new(relevo_bin())
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "admin",
            "add-key",
            "--tenant",
            "agents",
            "--json",
        ])
        .env("RELEVO_ADMIN_TOKEN", admin_tok)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    add_child
        .stdin
        .as_mut()
        .unwrap()
        .write_all(format!("{}\n", hash_token(client_tok_2)).as_bytes())
        .await
        .unwrap();
    let add_res = add_child.wait_with_output().await.unwrap();
    assert_eq!(add_res.status.code(), Some(0));

    // New client key works immediately.
    let status_2 = Command::new(relevo_bin())
        .args(["--config", cfg_path.to_str().unwrap(), "status", "--json"])
        .env("RELEVO_TOKEN", client_tok_2)
        .output()
        .await
        .unwrap();
    assert_eq!(status_2.status.code(), Some(0));

    // Upsert and delete a worker via admin CLI.
    let upsert = Command::new(relevo_bin())
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "admin",
            "upsert-worker",
            "--tenant",
            "agents",
            "--name",
            "ephemeral-box",
            "--token-hash",
            &hash_token("ephemeral-worker-tok"),
            "--priority",
            "5",
            "--json",
        ])
        .env("RELEVO_ADMIN_TOKEN", admin_tok)
        .output()
        .await
        .unwrap();
    assert_eq!(upsert.status.code(), Some(0));

    let del_w = Command::new(relevo_bin())
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "admin",
            "delete-worker",
            "--tenant",
            "agents",
            "--name",
            "ephemeral-box",
            "--json",
        ])
        .env("RELEVO_ADMIN_TOKEN", admin_tok)
        .output()
        .await
        .unwrap();
    assert_eq!(del_w.status.code(), Some(0));

    // Revoke client_tok_2 and verify it immediately fails with exit 65.
    let revoke = Command::new(relevo_bin())
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "admin",
            "revoke-key",
            "--tenant",
            "agents",
            "--token-hash",
            &hash_token(client_tok_2),
            "--json",
        ])
        .env("RELEVO_ADMIN_TOKEN", admin_tok)
        .output()
        .await
        .unwrap();
    assert_eq!(revoke.status.code(), Some(0));

    let revoked_status = Command::new(relevo_bin())
        .args(["--config", cfg_path.to_str().unwrap(), "status"])
        .env("RELEVO_TOKEN", client_tok_2)
        .output()
        .await
        .unwrap();
    assert_eq!(revoked_status.status.code(), Some(exit_code::AUTH));

    coord_handle.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mcp_stdio_server_lists_and_executes_tools() {
    let tmp = tempfile::tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let project_dir = tmp.path().join("proj");
    std::fs::create_dir_all(&project_dir).unwrap();
    std::fs::write(project_dir.join("hello.txt"), "mcp\n").unwrap();

    let client_tok = "mcp-client-tok";
    let worker_tok = "mcp-worker-tok";

    let coord_cfg = CoordinatorConfig {
        bind: "127.0.0.1:0".to_string(),
        db_path: tmp.path().join("coord.db"),
        policy: PlacementPolicy::Fastest,
        tenants: vec![TenantConfig {
            name: "mcp".to_string(),
            token_hash: String::new(),
            client_token_hashes: vec![hash_token(client_tok)],
            clients: Vec::new(),
            client_uid: None,
        }],
        workers: vec![CoordinatorWorkerConfig {
            name: "mcp-box".to_string(),
            tenant: "mcp".to_string(),
            token_hash: hash_token(worker_tok),
            speed: 2.0,
            max_jobs: 2,
            priority: 10,
            last_resort: false,
            kinds: Vec::new(),
            max_job_mb: None,
            machine: Some("mcp-host".to_string()),
            url: None,
            client_url: None,
        }],
        ..Default::default()
    };

    let (coord_addr, coord_handle) = coordinator::start_server(coord_cfg).await.unwrap();
    let coord_url = format!("http://{coord_addr}");

    let worker_cfg = WorkerConfig {
        bind: "127.0.0.1:0".to_string(),
        name: "mcp-box".to_string(),
        tenant: "mcp".to_string(),
        coordinator_url: coord_url.clone(),
        token: worker_tok.to_string(),
        data_dir: tmp.path().join("w-data"),
        max_jobs: 2,
        heartbeat_interval_secs: 1,
        ..Default::default()
    };
    let (_w_addr, _w_state, w_handle) = worker::start_server(worker_cfg).await.unwrap();
    wait_for_healthy_worker(&coord_url, client_tok, "mcp-box").await;

    let cfg_path = write_client_toml(tmp.path(), &coord_url, client_tok);

    // Spawn `relevo mcp` over stdio.
    let mut child = Command::new(relevo_bin())
        .args(["--config", cfg_path.to_str().unwrap(), "mcp"])
        .env("RELEVO_STATE_DIR", &state_dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    let mut stdin = child.stdin.take().unwrap();
    let stdout = child.stdout.take().unwrap();
    let mut lines = BufReader::new(stdout).lines();

    async fn send_rpc(stdin: &mut tokio::process::ChildStdin, payload: serde_json::Value) {
        let mut s = serde_json::to_string(&payload).unwrap();
        s.push('\n');
        stdin.write_all(s.as_bytes()).await.unwrap();
        stdin.flush().await.unwrap();
    }

    async fn recv_rpc(
        lines: &mut tokio::io::Lines<BufReader<tokio::process::ChildStdout>>,
    ) -> serde_json::Value {
        let line = tokio::time::timeout(Duration::from_secs(15), lines.next_line())
            .await
            .expect("timed out reading MCP response")
            .unwrap()
            .expect("unexpected EOF from MCP server");
        serde_json::from_str(&line).expect("invalid JSON-RPC frame from MCP server")
    }

    // 1. Initialize handshake.
    send_rpc(
        &mut stdin,
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": { "name": "test-agent", "version": "1.0.0" }
            }
        }),
    )
    .await;
    let init_resp = recv_rpc(&mut lines).await;
    assert_eq!(init_resp["id"], 1);
    assert_eq!(init_resp["result"]["serverInfo"]["name"], "relevo");
    assert!(init_resp["result"]["capabilities"]["tools"].is_object());

    // 2. Initialized notification.
    send_rpc(
        &mut stdin,
        serde_json::json!({
            "jsonrpc": "2.0",
            "method": "notifications/initialized"
        }),
    )
    .await;

    // 3. List tools.
    send_rpc(
        &mut stdin,
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/list"
        }),
    )
    .await;
    let list_resp = recv_rpc(&mut lines).await;
    let tool_names: Vec<&str> = list_resp["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    for expected in [
        "relevo_run",
        "relevo_status",
        "relevo_workers",
        "relevo_wait",
        "relevo_logs",
        "relevo_cancel",
        "relevo_explain",
    ] {
        assert!(
            tool_names.contains(&expected),
            "missing MCP tool {expected} in {tool_names:?}"
        );
    }

    // 4. Call `relevo_workers`.
    send_rpc(
        &mut stdin,
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": { "name": "relevo_workers", "arguments": {} }
        }),
    )
    .await;
    let workers_resp = recv_rpc(&mut lines).await;
    let workers_text = workers_resp["result"]["content"][0]["text"]
        .as_str()
        .unwrap();
    let workers_json: serde_json::Value = serde_json::from_str(workers_text).unwrap();
    assert_eq!(workers_json["workers"][0]["name"], "mcp-box");

    // 5. Call `relevo_run` synchronously (verifies raw build stdout does NOT corrupt MCP stdio!).
    send_rpc(
        &mut stdin,
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {
                "name": "relevo_run",
                "arguments": {
                    "dir": project_dir.to_str().unwrap(),
                    "command": ["sh", "-c", "echo 'RAW_STDOUT_MUST_NOT_BREAK_JSONRPC' && echo 'ok'"]
                }
            }
        }),
    )
    .await;
    let run_resp = recv_rpc(&mut lines).await;
    assert_eq!(run_resp["id"], 4);
    let run_text = run_resp["result"]["content"][0]["text"].as_str().unwrap();
    let run_json: serde_json::Value = serde_json::from_str(run_text).unwrap();
    assert_eq!(run_json["worker"], "mcp-box");
    assert_eq!(run_json["exit_code"], 0);
    let ticket = run_json["ticket"].as_str().unwrap().to_string();

    // 6. Call `relevo_explain` for that ticket.
    send_rpc(
        &mut stdin,
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": {
                "name": "relevo_explain",
                "arguments": { "ticket": ticket }
            }
        }),
    )
    .await;
    let exp_resp = recv_rpc(&mut lines).await;
    let exp_text = exp_resp["result"]["content"][0]["text"].as_str().unwrap();
    let exp_json: serde_json::Value = serde_json::from_str(exp_text).unwrap();
    assert_eq!(exp_json["chosen_worker"], "mcp-box");

    // 7. Call `relevo_run` detached -> `relevo_wait` -> `relevo_logs`.
    send_rpc(
        &mut stdin,
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": 6,
            "method": "tools/call",
            "params": {
                "name": "relevo_run",
                "arguments": {
                    "dir": project_dir.to_str().unwrap(),
                    "detach": true,
                    "command": ["sh", "-c", "echo 'e: file:///x.kt:1:1 boom'; exit 1"]
                }
            }
        }),
    )
    .await;
    let det_resp = recv_rpc(&mut lines).await;
    let det_json: serde_json::Value =
        serde_json::from_str(det_resp["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    let det_id = det_json["id"].as_str().unwrap().to_string();

    send_rpc(
        &mut stdin,
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": 7,
            "method": "tools/call",
            "params": {
                "name": "relevo_wait",
                "arguments": { "id": det_id, "timeout_secs": 15 }
            }
        }),
    )
    .await;
    let wait_resp = recv_rpc(&mut lines).await;
    let wait_json: serde_json::Value =
        serde_json::from_str(wait_resp["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(wait_json["exit_code"], 1);
    assert!(
        wait_json["errors"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v.as_str().unwrap().contains("boom"))
    );

    send_rpc(
        &mut stdin,
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": 8,
            "method": "tools/call",
            "params": {
                "name": "relevo_logs",
                "arguments": { "id": det_id, "errors_only": true }
            }
        }),
    )
    .await;
    let logs_resp = recv_rpc(&mut lines).await;
    let logs_json: serde_json::Value =
        serde_json::from_str(logs_resp["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert!(
        logs_json["errors"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v.as_str().unwrap().contains("boom"))
    );

    // Cleanly close stdin so the MCP server exits.
    drop(stdin);
    let status = tokio::time::timeout(Duration::from_secs(5), child.wait())
        .await
        .expect("MCP server did not exit on EOF")
        .unwrap();
    assert!(status.success());

    w_handle.abort();
    coord_handle.abort();
}
