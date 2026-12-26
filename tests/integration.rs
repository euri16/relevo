use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::time::Duration;

use tokio::process::Command;

use relevo::config::{
    CoordinatorConfig, CoordinatorWorkerConfig, PlacementPolicy, TenantConfig, WorkerConfig,
};
use relevo::coordinator::{CoordinatorState, start_server_with_state};
use relevo::protocol::{
    JobStreamEvent, ManifestResponse, PlacementsHistoryResponse, StatusResponse,
};
use relevo::security::hash_token;
use relevo::store::Store;
use relevo::worker;

fn relevo_bin() -> &'static str {
    env!("CARGO_BIN_EXE_relevo")
}

#[tokio::test]
async fn end_to_end_two_tenants_streaming_fetch_exit_code_and_fallback() {
    let tmp = tempfile::tempdir().unwrap();

    let alice_token = "alice-client-secret";
    let bob_token = "bob-client-secret";
    let alice_worker_token = "alice-worker-secret";
    let bob_worker_token = "bob-worker-secret";

    let coord_cfg = CoordinatorConfig {
        db_path: tmp.path().join("coord.db"),
        policy: PlacementPolicy::Fastest,
        tenants: vec![
            TenantConfig {
                name: "alice".to_string(),
                token_hash: hash_token(alice_token),
                client_token_hashes: Vec::new(),
                clients: Vec::new(),
                client_uid: None,
            },
            TenantConfig {
                name: "bob".to_string(),
                token_hash: hash_token(bob_token),
                client_token_hashes: Vec::new(),
                clients: Vec::new(),
                client_uid: None,
            },
        ],
        workers: vec![
            CoordinatorWorkerConfig {
                name: "alice-remote".to_string(),
                tenant: "alice".to_string(),
                token_hash: hash_token(alice_worker_token),
                speed: 0.4,
                max_jobs: 2,
                priority: 10,
                last_resort: false,
                kinds: Vec::new(),
                max_job_mb: None,
                machine: None,
                url: None,
                client_url: None,
            },
            CoordinatorWorkerConfig {
                name: "bob-remote".to_string(),
                tenant: "bob".to_string(),
                token_hash: hash_token(bob_worker_token),
                speed: 0.4,
                max_jobs: 2,
                priority: 10,
                last_resort: false,
                kinds: Vec::new(),
                max_job_mb: None,
                machine: None,
                url: None,
                client_url: None,
            },
        ],
        ..Default::default()
    };

    let store = Store::open(&coord_cfg.db_path).unwrap();
    let c_state = CoordinatorState::new(coord_cfg, store).unwrap();
    let (c_addr, _c_handle) = start_server_with_state(c_state, "127.0.0.1:0")
        .await
        .unwrap();
    let coord_url = format!("http://{c_addr}");

    // Start Alice's worker with custom tenant environment marker.
    let mut alice_env = std::collections::HashMap::new();
    alice_env.insert(
        "WORKER_MARKER".to_string(),
        "ran-on-alice-remote".to_string(),
    );
    let alice_w_cfg = WorkerConfig {
        name: "alice-remote".to_string(),
        tenant: "alice".to_string(),
        coordinator_url: coord_url.clone(),
        token: alice_worker_token.to_string(),
        bind: "127.0.0.1:0".to_string(),
        data_dir: tmp.path().join("worker-alice"),
        job_env: alice_env,
        ..Default::default()
    };
    let (aw_addr, aw_state, aw_handle) = worker::start_server(alice_w_cfg).await.unwrap();
    aw_state
        .send_heartbeat(&format!("http://{aw_addr}"))
        .await
        .unwrap();

    // Start Bob's worker (second tenant).
    let mut bob_env = std::collections::HashMap::new();
    bob_env.insert("WORKER_MARKER".to_string(), "ran-on-bob-remote".to_string());
    let bob_w_cfg = WorkerConfig {
        name: "bob-remote".to_string(),
        tenant: "bob".to_string(),
        coordinator_url: coord_url.clone(),
        token: bob_worker_token.to_string(),
        bind: "127.0.0.1:0".to_string(),
        data_dir: tmp.path().join("worker-bob"),
        job_env: bob_env,
        ..Default::default()
    };
    let (bw_addr, bw_state, _bw_handle) = worker::start_server(bob_w_cfg).await.unwrap();
    bw_state
        .send_heartbeat(&format!("http://{bw_addr}"))
        .await
        .unwrap();

    // Create a fake build project directory for Alice.
    let project_dir = tmp.path().join("alice-project");
    fs::create_dir_all(project_dir.join("src")).unwrap();
    fs::write(project_dir.join("src/input.txt"), "hello-from-source").unwrap();
    let build_script = project_dir.join("build.sh");
    fs::write(
        &build_script,
        r#"#!/bin/sh
set -e
echo "STDOUT_LINE: marker=${WORKER_MARKER:-local} input=$(cat src/input.txt)"
echo "STDERR_LINE: building..." >&2
mkdir -p out
echo "artifact:${WORKER_MARKER:-local}:$(cat src/input.txt)" > out/result.txt
if [ "${FAIL_CODE:-0}" != "0" ]; then
  echo "failing with ${FAIL_CODE}" >&2
  exit "${FAIL_CODE}"
fi
"#,
    )
    .unwrap();
    fs::set_permissions(&build_script, fs::Permissions::from_mode(0o755)).unwrap();

    // 1. Run Alice's build via `relevo run` -> runs on alice-remote, streams stdout & stderr, fetches out/**.
    let output = Command::new(relevo_bin())
        .args([
            "run",
            "--dir",
            project_dir.to_str().unwrap(),
            "--fetch",
            "out/**",
            "--",
            "./build.sh",
        ])
        .env("RELEVO_COORDINATOR_URL", &coord_url)
        .env("RELEVO_TOKEN", alice_token)
        .env("RELEVO_CLIENT_WORKER", "alice-laptop")
        .output()
        .await
        .unwrap();

    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "expected success; stdout={stdout} stderr={stderr}"
    );
    assert!(stdout.contains("STDOUT_LINE: marker=ran-on-alice-remote input=hello-from-source"));
    assert!(stderr.contains("[relevo] running on alice-remote"));
    assert!(stderr.contains("STDERR_LINE: building..."));

    let fetched = fs::read_to_string(project_dir.join("out/result.txt")).unwrap();
    assert_eq!(
        fetched.trim(),
        "artifact:ran-on-alice-remote:hello-from-source"
    );

    // 2. Verify non-zero exit code propagation AND fetch on failure.
    let output_fail = Command::new(relevo_bin())
        .args([
            "run",
            "--dir",
            project_dir.to_str().unwrap(),
            "--fetch",
            "out/**",
            "--",
            "sh",
            "-c",
            "FAIL_CODE=42 ./build.sh",
        ])
        .env("RELEVO_COORDINATOR_URL", &coord_url)
        .env("RELEVO_TOKEN", alice_token)
        .env("RELEVO_CLIENT_WORKER", "alice-laptop")
        .output()
        .await
        .unwrap();
    assert_eq!(
        output_fail.status.code(),
        Some(42),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&output_fail.stdout),
        String::from_utf8_lossy(&output_fail.stderr)
    );

    // 2b. A fetch that fails fails the run, and says the command's own exit code. Here
    // the output directory is a symlink the client does not follow.
    let elsewhere = tmp.path().join("elsewhere");
    fs::create_dir_all(&elsewhere).unwrap();
    fs::remove_dir_all(project_dir.join("out")).unwrap();
    std::os::unix::fs::symlink(&elsewhere, project_dir.join("out")).unwrap();
    let output_fetch = Command::new(relevo_bin())
        .args([
            "run",
            "--dir",
            project_dir.to_str().unwrap(),
            "--fetch",
            "out/**",
            "--",
            "./build.sh",
        ])
        .env("RELEVO_COORDINATOR_URL", &coord_url)
        .env("RELEVO_TOKEN", alice_token)
        .env("RELEVO_CLIENT_WORKER", "alice-laptop")
        .output()
        .await
        .unwrap();
    let fetch_stderr = String::from_utf8_lossy(&output_fetch.stderr);
    assert_eq!(
        output_fetch.status.code(),
        Some(74),
        "stderr={fetch_stderr}"
    );
    assert!(
        fetch_stderr
            .contains("the command exited 0 on alice-remote, but fetching its outputs failed"),
        "stderr={fetch_stderr}"
    );
    assert!(fs::read_dir(&elsewhere).unwrap().next().is_none());
    fs::remove_file(project_dir.join("out")).unwrap();

    // 3. Verify tenant isolation via `relevo status` and `/v1/placements?days=7`.
    let bob_status_out = Command::new(relevo_bin())
        .args(["status", "--json"])
        .env("RELEVO_COORDINATOR_URL", &coord_url)
        .env("RELEVO_TOKEN", bob_token)
        .output()
        .await
        .unwrap();
    assert!(bob_status_out.status.success());
    let bob_status: StatusResponse = serde_json::from_slice(&bob_status_out.stdout).unwrap();
    assert_eq!(bob_status.tenant, "bob");
    assert_eq!(bob_status.workers.len(), 1);
    assert_eq!(bob_status.workers[0].name, "bob-remote");
    assert!(
        bob_status.recent_placements.is_empty(),
        "bob must never see alice's placements"
    );

    let http = reqwest::Client::new();
    let alice_hist: PlacementsHistoryResponse = http
        .get(format!("{coord_url}/v1/placements?days=7"))
        .bearer_auth(alice_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    // The placement keeps the command's own code; only the run failed on its fetch.
    assert_eq!(alice_hist.placements.len(), 3);
    assert_eq!(alice_hist.placements[0].exit_code, Some(0));
    assert_eq!(alice_hist.placements[1].exit_code, Some(42));
    assert_eq!(alice_hist.placements[2].exit_code, Some(0));

    // 4. Kill Alice's remote worker while coordinator still thinks it is healthy ->
    //    `relevo run` must fall back to local and still succeed!
    aw_handle.abort();
    tokio::time::sleep(Duration::from_millis(150)).await;
    let _ = fs::remove_file(project_dir.join("out/result.txt"));

    let fallback_out = Command::new(relevo_bin())
        .args([
            "run",
            "--dir",
            project_dir.to_str().unwrap(),
            "--fetch",
            "out/**",
            "--",
            "./build.sh",
        ])
        .env("RELEVO_COORDINATOR_URL", &coord_url)
        .env("RELEVO_TOKEN", alice_token)
        .env("RELEVO_CLIENT_WORKER", "alice-laptop")
        .output()
        .await
        .unwrap();

    let fb_stdout = String::from_utf8_lossy(&fallback_out.stdout);
    let fb_stderr = String::from_utf8_lossy(&fallback_out.stderr);
    assert!(
        fallback_out.status.success(),
        "fallback should succeed locally; stdout={fb_stdout} stderr={fb_stderr}"
    );
    assert!(fb_stderr.contains("falling back to local"));
    assert!(fb_stdout.contains("STDOUT_LINE: marker=local input=hello-from-source"));
    let local_art = fs::read_to_string(project_dir.join("out/result.txt")).unwrap();
    assert_eq!(local_art.trim(), "artifact:local:hello-from-source");
}

#[tokio::test]
async fn admission_hook_rejection_routes_to_next_worker() {
    let tmp = tempfile::tempdir().unwrap();
    let tenant_tok = "t-secret";
    let w1_tok = "w1-secret";
    let w2_tok = "w2-secret";

    // Hook that rejects all acquisitions.
    let reject_hook = tmp.path().join("reject.sh");
    fs::write(&reject_hook, "#!/bin/sh\nexit 1\n").unwrap();
    fs::set_permissions(&reject_hook, fs::Permissions::from_mode(0o755)).unwrap();

    let coord_cfg = CoordinatorConfig {
        db_path: tmp.path().join("coord-admit.db"),
        policy: PlacementPolicy::Priority,
        tenants: vec![TenantConfig {
            name: "team".to_string(),
            token_hash: hash_token(tenant_tok),
            client_token_hashes: Vec::new(),
            clients: Vec::new(),
            client_uid: None,
        }],
        workers: vec![
            CoordinatorWorkerConfig {
                name: "w-prio1".to_string(),
                tenant: "team".to_string(),
                token_hash: hash_token(w1_tok),
                speed: 0.5,
                max_jobs: 2,
                priority: 1,
                last_resort: false,
                kinds: Vec::new(),
                max_job_mb: None,
                machine: None,
                url: None,
                client_url: None,
            },
            CoordinatorWorkerConfig {
                name: "w-prio2".to_string(),
                tenant: "team".to_string(),
                token_hash: hash_token(w2_tok),
                speed: 0.8,
                max_jobs: 2,
                priority: 2,
                last_resort: false,
                kinds: Vec::new(),
                max_job_mb: None,
                machine: None,
                url: None,
                client_url: None,
            },
        ],
        ..Default::default()
    };

    let c_state = CoordinatorState::new(coord_cfg, Store::open_in_memory().unwrap()).unwrap();
    let (c_addr, _) = start_server_with_state(c_state, "127.0.0.1:0")
        .await
        .unwrap();
    let coord_url = format!("http://{c_addr}");

    let w1_cfg = WorkerConfig {
        name: "w-prio1".to_string(),
        tenant: "team".to_string(),
        coordinator_url: coord_url.clone(),
        token: w1_tok.to_string(),
        bind: "127.0.0.1:0".to_string(),
        data_dir: tmp.path().join("w1"),
        admission_hook: Some(reject_hook.to_string_lossy().into_owned()),
        ..Default::default()
    };
    let (w1_addr, w1_state, _) = worker::start_server(w1_cfg).await.unwrap();
    w1_state
        .send_heartbeat(&format!("http://{w1_addr}"))
        .await
        .unwrap();

    let w2_cfg = WorkerConfig {
        name: "w-prio2".to_string(),
        tenant: "team".to_string(),
        coordinator_url: coord_url.clone(),
        token: w2_tok.to_string(),
        bind: "127.0.0.1:0".to_string(),
        data_dir: tmp.path().join("w2"),
        ..Default::default()
    };
    let (w2_addr, w2_state, _) = worker::start_server(w2_cfg).await.unwrap();
    w2_state
        .send_heartbeat(&format!("http://{w2_addr}"))
        .await
        .unwrap();

    let workdir = tmp.path().join("proj");
    fs::create_dir_all(&workdir).unwrap();
    let out = Command::new(relevo_bin())
        .args([
            "run",
            "--dir",
            workdir.to_str().unwrap(),
            "--",
            "echo",
            "ok",
        ])
        .env("RELEVO_COORDINATOR_URL", &coord_url)
        .env("RELEVO_TOKEN", tenant_tok)
        .env("RELEVO_CLIENT_WORKER", "client")
        .output()
        .await
        .unwrap();

    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "stderr={stderr}");
    assert!(
        stderr.contains("[relevo] running on w-prio2"),
        "expected w-prio2 after w-prio1 admission hook rejected; got stderr={stderr}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn distributed_relevo_test_runs_shards_across_two_workers_and_aggregates_junit() {
    let tmp = tempfile::tempdir().unwrap();
    let tenant_tok = "shard-tenant-secret";
    let w1_tok = "shard-w1-secret";
    let w2_tok = "shard-w2-secret";

    let coord_cfg = CoordinatorConfig {
        db_path: tmp.path().join("coord-shard.db"),
        policy: PlacementPolicy::Fastest,
        tenants: vec![TenantConfig {
            name: "qa".to_string(),
            token_hash: hash_token(tenant_tok),
            client_token_hashes: Vec::new(),
            clients: Vec::new(),
            client_uid: None,
        }],
        workers: vec![
            CoordinatorWorkerConfig {
                name: "w1".to_string(),
                tenant: "qa".to_string(),
                token_hash: hash_token(w1_tok),
                speed: 0.5,
                max_jobs: 1,
                priority: 10,
                last_resort: false,
                kinds: Vec::new(),
                max_job_mb: None,
                machine: None,
                url: None,
                client_url: None,
            },
            CoordinatorWorkerConfig {
                name: "w2".to_string(),
                tenant: "qa".to_string(),
                token_hash: hash_token(w2_tok),
                speed: 0.5,
                max_jobs: 1,
                priority: 10,
                last_resort: false,
                kinds: Vec::new(),
                max_job_mb: None,
                machine: None,
                url: None,
                client_url: None,
            },
        ],
        ..Default::default()
    };

    let c_state = CoordinatorState::new(coord_cfg, Store::open_in_memory().unwrap()).unwrap();
    let (c_addr, _) = start_server_with_state(c_state, "127.0.0.1:0")
        .await
        .unwrap();
    let coord_url = format!("http://{c_addr}");

    for (name, tok, marker) in [("w1", w1_tok, "worker-one"), ("w2", w2_tok, "worker-two")] {
        let mut env = std::collections::HashMap::new();
        env.insert("WORKER_MARKER".to_string(), marker.to_string());
        let w_cfg = WorkerConfig {
            name: name.to_string(),
            tenant: "qa".to_string(),
            coordinator_url: coord_url.clone(),
            token: tok.to_string(),
            bind: "127.0.0.1:0".to_string(),
            data_dir: tmp.path().join(format!("data-{name}")),
            max_jobs: 1,
            job_env: env,
            ..Default::default()
        };
        let (addr, state, _) = worker::start_server(w_cfg).await.unwrap();
        state
            .send_heartbeat(&format!("http://{addr}"))
            .await
            .unwrap();
    }

    let proj = tmp.path().join("sharded-proj");
    fs::create_dir_all(&proj).unwrap();
    let script = proj.join("run-tests.sh");
    fs::write(
        &script,
        r#"#!/bin/sh
set -eu
mkdir -p build/test-results
echo "SHARD=${RELEVO_SHARD_INDEX}/${RELEVO_SHARD_TOTAL} WORKER=${WORKER_MARKER:-local}"
cat > "build/test-results/TEST-shard-${RELEVO_SHARD_INDEX}.xml" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<testsuite name="Shard${RELEVO_SHARD_INDEX}" tests="3" failures="0" errors="0" skipped="0"></testsuite>
EOF
"#,
    )
    .unwrap();
    fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();

    let out = Command::new(relevo_bin())
        .args([
            "test",
            "--kind",
            "default",
            "--dir",
            proj.to_str().unwrap(),
            "--shards",
            "2",
            "--fetch",
            "build/test-results/**",
            "--",
            "./run-tests.sh",
        ])
        .env("RELEVO_COORDINATOR_URL", &coord_url)
        .env("RELEVO_TOKEN", tenant_tok)
        .env("RELEVO_CLIENT_WORKER", "client")
        .output()
        .await
        .unwrap();

    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success(),
        "relevo test failed:\nstdout={stdout}\nstderr={stderr}"
    );
    assert!(stdout.contains("WORKER=worker-one"), "stdout={stdout}");
    assert!(stdout.contains("WORKER=worker-two"), "stdout={stdout}");
    assert!(
        stderr.contains("test summary: 6 tests, 0 failures, 0 errors, 0 skipped across 2 shards"),
        "stderr={stderr}"
    );
    assert!(proj.join("build/test-results/TEST-shard-0.xml").exists());
    assert!(proj.join("build/test-results/TEST-shard-1.xml").exists());

    // Also verify `relevo gradlew-wrapper` prints a working wrapper script.
    let wrap_out = Command::new(relevo_bin())
        .arg("gradlew-wrapper")
        .output()
        .await
        .unwrap();
    assert!(wrap_out.status.success());
    let wrap_script = String::from_utf8_lossy(&wrap_out.stdout);
    assert!(wrap_script.contains("run --kind gradle --"));
}

/// A worker pinned with `url` (what the coordinator uses) and `client_url` (a name only
/// the client's HTTP proxy resolves): the client uploads, runs and fetches through
/// `HTTP_PROXY`, while `NO_PROXY` keeps the coordinator direct.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn client_reaches_pinned_client_url_through_http_proxy() {
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    let tmp = tempfile::tempdir().unwrap();
    let tenant_tok = "proxy-tenant-secret";
    let w_tok = "proxy-w1-secret";

    let probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let w_port = probe.local_addr().unwrap().port();
    drop(probe);

    let coord_cfg = CoordinatorConfig {
        db_path: tmp.path().join("coord-proxy.db"),
        tenants: vec![TenantConfig {
            name: "team".to_string(),
            token_hash: hash_token(tenant_tok),
            client_token_hashes: Vec::new(),
            clients: Vec::new(),
            client_uid: None,
        }],
        workers: vec![CoordinatorWorkerConfig {
            name: "w1".to_string(),
            tenant: "team".to_string(),
            token_hash: hash_token(w_tok),
            speed: 0.5,
            max_jobs: 2,
            priority: 1,
            last_resort: false,
            kinds: Vec::new(),
            max_job_mb: None,
            machine: None,
            url: Some(format!("http://127.0.0.1:{w_port}")),
            client_url: Some(format!("http://relevo-w1.pasarela.invalid:{w_port}")),
        }],
        ..Default::default()
    };
    let c_state = CoordinatorState::new(coord_cfg, Store::open_in_memory().unwrap()).unwrap();
    let (c_addr, _) = start_server_with_state(c_state, "127.0.0.1:0")
        .await
        .unwrap();
    let coord_url = format!("http://{c_addr}");

    let w_cfg = WorkerConfig {
        name: "w1".to_string(),
        tenant: "team".to_string(),
        coordinator_url: coord_url.clone(),
        token: w_tok.to_string(),
        bind: format!("127.0.0.1:{w_port}"),
        // The heartbeat advertises an address that must not be used.
        advertise_url: Some("http://127.0.0.1:1".to_string()),
        data_dir: tmp.path().join("w1"),
        ..Default::default()
    };
    let (_w_addr, w_state, _) = worker::start_server(w_cfg).await.unwrap();
    w_state.send_heartbeat("http://127.0.0.1:1").await.unwrap();

    // Minimal forward proxy: records each connection's first request line and pipes the
    // bytes to the worker, which accepts absolute-form request targets.
    let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_url = format!("http://{}", proxy.local_addr().unwrap());
    let seen: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_by_proxy = Arc::clone(&seen);
    tokio::spawn(async move {
        loop {
            let Ok((mut inbound, _)) = proxy.accept().await else {
                return;
            };
            let seen = Arc::clone(&seen_by_proxy);
            tokio::spawn(async move {
                let mut buf = vec![0u8; 8192];
                let Ok(n) = inbound.read(&mut buf).await else {
                    return;
                };
                let head = String::from_utf8_lossy(&buf[..n]).into_owned();
                seen.lock()
                    .unwrap()
                    .push(head.lines().next().unwrap_or_default().to_string());
                let Ok(mut outbound) = TcpStream::connect(("127.0.0.1", w_port)).await else {
                    return;
                };
                if outbound.write_all(&buf[..n]).await.is_err() {
                    return;
                }
                let _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
            });
        }
    });

    let workdir = tmp.path().join("proj");
    fs::create_dir_all(&workdir).unwrap();
    fs::write(workdir.join("input.txt"), "through-the-proxy").unwrap();
    let out = Command::new(relevo_bin())
        .args([
            "run",
            "--dir",
            workdir.to_str().unwrap(),
            "--fetch",
            "out/**",
            "--",
            "sh",
            "-c",
            "mkdir -p out && cat input.txt > out/copy.txt",
        ])
        .env("RELEVO_COORDINATOR_URL", &coord_url)
        .env("RELEVO_TOKEN", tenant_tok)
        .env("RELEVO_CLIENT_WORKER", "laptop")
        .env("RELEVO_WHERE", "w1")
        .env("HTTP_PROXY", &proxy_url)
        .env("NO_PROXY", "127.0.0.1,localhost")
        .env_remove("http_proxy")
        .env_remove("ALL_PROXY")
        .env_remove("all_proxy")
        .env_remove("no_proxy")
        .output()
        .await
        .unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "stderr={stderr}");
    assert!(
        stderr.contains("[relevo] running on w1"),
        "expected a remote run, got stderr={stderr}"
    );
    assert!(!stderr.contains("falling back to local"), "stderr={stderr}");
    assert_eq!(
        fs::read_to_string(workdir.join("out/copy.txt")).unwrap(),
        "through-the-proxy"
    );
    let seen = seen.lock().unwrap().clone();
    assert!(
        !seen.is_empty()
            && seen
                .iter()
                .all(|l| l.contains("http://relevo-w1.pasarela.invalid:")),
        "every proxied request must target client_url: {seen:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_jobs_take_a_memory_turn_on_the_clients_own_worker() {
    let tmp = tempfile::tempdir().unwrap();
    let tenant_tok = "t-secret";
    let w_tok = "w-secret";

    // A hook that takes three seconds to grant a turn and logs what it is asked.
    let log = tmp.path().join("hook.log");
    let hook = tmp.path().join("hook.sh");
    fs::write(
        &hook,
        format!(
            "#!/bin/sh\nlog={log}\ncase \"$1\" in\n  acquire) [ -e {reject} ] && exit 3; echo \"acquire $2 $3 wait=$RELEVO_ADMISSION_WAIT queue=$RELEVO_QUEUE_WAIT\" >> \"$log\"; sleep 3; while [ -e {hold} ]; do sleep 0.2; done; echo \"grant lease-$$\" >> \"$log\"; echo lease-$$ ;;\n  release) echo \"release $2\" >> \"$log\" ;;\nesac\nexit 0\n",
            log = log.display(),
            reject = tmp.path().join("reject").display(),
            hold = tmp.path().join("hold").display()
        ),
    )
    .unwrap();
    fs::set_permissions(&hook, fs::Permissions::from_mode(0o755)).unwrap();

    let mut coord_cfg = CoordinatorConfig {
        db_path: tmp.path().join("coord-turn.db"),
        tenants: vec![TenantConfig {
            name: "team".to_string(),
            token_hash: hash_token(tenant_tok),
            client_token_hashes: Vec::new(),
            clients: Vec::new(),
            client_uid: None,
        }],
        workers: vec![CoordinatorWorkerConfig {
            name: "box".to_string(),
            tenant: "team".to_string(),
            token_hash: hash_token(w_tok),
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
    // Jobs of kind "capped" can run only on "tight", unless forced local.
    coord_cfg.workers[0].kinds = vec!["default".to_string(), "gradle".to_string()];
    // A remote worker that is gone by the time the client uploads to it.
    let mut far = coord_cfg.workers[0].clone();
    far.name = "far".to_string();
    far.token_hash = hash_token("w-far");
    coord_cfg.workers.push(far.clone());
    // A remote worker that kills every job at its memory cap.
    let mut tight = far;
    tight.name = "tight".to_string();
    tight.token_hash = hash_token("w-tight");
    tight.kinds = vec!["default".to_string(), "capped".to_string()];
    coord_cfg.workers.push(tight);
    let c_state = CoordinatorState::new(coord_cfg, Store::open_in_memory().unwrap()).unwrap();
    let (c_addr, _) = start_server_with_state(c_state, "127.0.0.1:0")
        .await
        .unwrap();
    let coord_url = format!("http://{c_addr}");

    let w_cfg = WorkerConfig {
        name: "box".to_string(),
        tenant: "team".to_string(),
        coordinator_url: coord_url.clone(),
        token: w_tok.to_string(),
        bind: "127.0.0.1:0".to_string(),
        data_dir: tmp.path().join("w"),
        admission_hook: Some(hook.to_string_lossy().into_owned()),
        ..Default::default()
    };
    let (w_addr, w_state, _) = worker::start_server(w_cfg).await.unwrap();
    w_state
        .send_heartbeat(&format!("http://{w_addr}"))
        .await
        .unwrap();
    let far_cfg = WorkerConfig {
        name: "far".to_string(),
        tenant: "team".to_string(),
        coordinator_url: coord_url.clone(),
        token: "w-far".to_string(),
        bind: "127.0.0.1:0".to_string(),
        // Nothing listens on the discard port, so uploads to "far" fail at once.
        advertise_url: Some("http://127.0.0.1:9".to_string()),
        data_dir: tmp.path().join("w-far"),
        ..Default::default()
    };
    let (_, far_state, _) = worker::start_server(far_cfg).await.unwrap();
    far_state
        .send_heartbeat("http://127.0.0.1:9")
        .await
        .unwrap();
    // "tight" answers like a worker whose job was killed at its cap. A real worker sends
    // its heartbeats with the fake one's address.
    let fake = axum::Router::new()
        .route(
            "/v1/workspaces/{hash}/manifest",
            axum::routing::post(|| async {
                axum::Json(ManifestResponse {
                    needed: Vec::new(),
                    deleted: 0,
                })
            }),
        )
        .route(
            "/v1/jobs",
            axum::routing::post(|| async {
                [
                    JobStreamEvent::Started {
                        job_id: "capped".to_string(),
                    },
                    JobStreamEvent::Exit {
                        seq: 1,
                        code: 137,
                        seconds: 1.0,
                        peak_mb: 8000,
                        oom_killed: true,
                        cap_killed: true,
                        memory_cap_mb: Some(8000),
                        evicted: false,
                    },
                ]
                .iter()
                .map(|e| serde_json::to_string(e).unwrap() + "\n")
                .collect::<String>()
            }),
        );
    // Its killed run leaves a partial output, which it offers to a fetch.
    let killed_out = tmp.path().join("killed-run");
    fs::create_dir_all(killed_out.join("out")).unwrap();
    fs::write(killed_out.join("out/partial.bin"), "cut short").unwrap();
    let archive =
        relevo::sync::pack_zstd_tar(&killed_out, &["out/partial.bin".to_string()]).unwrap();
    let fake = fake
        .route(
            "/v1/workspaces/{hash}/fetch-manifest",
            axum::routing::post(|| async {
                axum::Json(serde_json::json!({"needed": ["out/partial.bin"], "deleted": []}))
            }),
        )
        .route(
            "/v1/workspaces/{hash}/fetch-download",
            axum::routing::post(move || {
                let archive = archive.clone();
                async move { archive }
            }),
        );
    let fake_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let fake_url = format!("http://{}", fake_listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(fake_listener, fake).await });
    let tight_cfg = WorkerConfig {
        name: "tight".to_string(),
        tenant: "team".to_string(),
        coordinator_url: coord_url.clone(),
        token: "w-tight".to_string(),
        bind: "127.0.0.1:0".to_string(),
        advertise_url: Some(fake_url.clone()),
        data_dir: tmp.path().join("w-tight"),
        ..Default::default()
    };
    let (_, tight_state, _) = worker::start_server(tight_cfg).await.unwrap();
    tight_state.send_heartbeat(&fake_url).await.unwrap();

    let workdir = tmp.path().join("proj");
    fs::create_dir_all(&workdir).unwrap();
    // The client's own settings: jobs of kind "capped" may run again after a cap kill.
    let client_toml = tmp.path().join("client.toml");
    fs::write(
        &client_toml,
        "[kinds.capped]\nrerun_after_cap_kill = true\nfetch = [\"out/**\"]\n",
    )
    .unwrap();
    let client = |args: &[&str]| {
        let mut cmd = Command::new(relevo_bin());
        cmd.args(args)
            .env("RELEVO_CONFIG", &client_toml)
            .env("RELEVO_COORDINATOR_URL", &coord_url)
            .env("RELEVO_TOKEN", tenant_tok)
            .env("RELEVO_CLIENT_WORKER", "box")
            .env("RELEVO_ADMISSION_WAIT_SECS", "30")
            .env("RELEVO_LIFELINE_SECS", "1")
            .env("RELEVO_STATE_DIR", tmp.path().join("state"));
        cmd
    };

    // `relevo run` on the client's own worker waits for the turn, then runs the job.
    let probe = format!("grep -c acquire {}", log.display());
    let out = client(&[
        "run",
        "--dir",
        workdir.to_str().unwrap(),
        "--",
        "sh",
        "-c",
        &probe,
    ])
    .output()
    .await
    .unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(out.status.success(), "stderr={stderr}");
    assert!(
        stderr.contains("[relevo] running locally on box"),
        "{stderr}"
    );
    assert!(
        stderr.contains("[relevo] waiting for a memory turn on box"),
        "{stderr}"
    );
    assert!(
        stderr.contains("[relevo] memory turn on box after"),
        "{stderr}"
    );
    assert_eq!(
        stdout.trim(),
        "1",
        "the job must run after the turn: {stdout}"
    );
    let logged = fs::read_to_string(&log).unwrap();
    assert!(
        logged.contains("acquire ") && logged.contains("wait=30 queue=30"),
        "{logged}"
    );
    assert_eq!(logged.matches("release lease-").count(), 1, "{logged}");

    // `relevo place --prepare` (the Gradle init script) takes the turn before answering.
    let out = client(&[
        "place",
        "--kind",
        "gradle",
        "--dir",
        workdir.to_str().unwrap(),
        "--prepare",
        "--json",
        "--",
        "assembleDebug",
    ])
    .output()
    .await
    .unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "stderr={stderr}");
    assert!(
        stderr.contains("[relevo] waiting for a memory turn on box"),
        "{stderr}"
    );
    let placed: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(placed["local"], true);
    assert_eq!(placed["admission"], "admitted");
    let ticket = placed["ticket"].as_str().unwrap().to_string();
    assert_eq!(
        fs::read_to_string(&log)
            .unwrap()
            .matches("release lease-")
            .count(),
        1,
        "the lease is held until the build ends"
    );

    // `relevo explain` shows the outcome, and finishing the build releases the lease.
    let out = client(&["explain", &ticket]).output().await.unwrap();
    let explained = String::from_utf8_lossy(&out.stdout);
    assert!(
        explained.contains("Admission: admitted after"),
        "{explained}"
    );
    let out = client(&[
        "ticket",
        "finish",
        &ticket,
        "--exit",
        "0",
        "--seconds",
        "1",
        "--peak-mb",
        "10",
    ])
    .output()
    .await
    .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        fs::read_to_string(&log)
            .unwrap()
            .matches("release lease-")
            .count(),
        2
    );

    // A job that falls back to local after its remote path failed takes its turn too.
    let out = client(&[
        "run",
        "--dir",
        workdir.to_str().unwrap(),
        "--where",
        "far",
        "--",
        "sh",
        "-c",
        &probe,
    ])
    .output()
    .await
    .unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(out.status.success(), "stderr={stderr}");
    assert!(stderr.contains("falling back to local"), "{stderr}");
    assert!(
        stderr.contains("[relevo] memory turn on box after"),
        "{stderr}"
    );
    assert_eq!(stdout.trim(), "3", "the fallback must run after its turn");
    assert_eq!(
        fs::read_to_string(&log)
            .unwrap()
            .matches("release lease-")
            .count(),
        3
    );

    // A job killed at its memory cap already ran in part, so it runs again here only when
    // its kind allows it, it was not forced onto that worker, and it holds a turn here.
    let tight_run_with = |extra: &[&str], script: &str| {
        let mut args = vec!["run", "--dir", workdir.to_str().unwrap()];
        args.extend_from_slice(extra);
        args.extend_from_slice(&["--", "sh", "-c", script]);
        client(&args)
    };
    let tight_run = |extra: &[&str]| tight_run_with(extra, &probe);
    let acquires = || {
        fs::read_to_string(&log)
            .unwrap()
            .matches("acquire ")
            .count()
    };
    let out = tight_run(&["--where", "tight"]).output().await.unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(137), "stderr={stderr}");
    assert!(
        stderr.contains("killed the job at its memory cap of 8000 MB"),
        "{stderr}"
    );
    assert!(
        stderr.contains(
            "not running it again locally: the default kind does not set rerun_after_cap_kill"
        ),
        "{stderr}"
    );
    let out = tight_run(&["--kind", "capped", "--where", "tight"])
        .output()
        .await
        .unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(137), "stderr={stderr}");
    assert!(
        stderr.contains("not running it again locally: the run was forced onto tight"),
        "{stderr}"
    );
    assert_eq!(acquires(), 3, "no rerun took a turn");
    // A run that does not run again here is fetched as usual.
    let partial = workdir.join("out/partial.bin");
    assert!(partial.exists(), "{stderr}");
    fs::remove_file(&partial).unwrap();

    // Without a held turn (the hook refuses it), there is no rerun either.
    fs::write(tmp.path().join("reject"), "").unwrap();
    let out = tight_run(&["--kind", "capped"]).output().await.unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(137), "stderr={stderr}");
    assert!(
        stderr.contains("not running it again locally: no memory turn is held on box (rejected)"),
        "{stderr}"
    );
    fs::remove_file(tmp.path().join("reject")).unwrap();

    // With all three, it runs again here, once, after its turn, and the coordinator
    // records the kill on the remote placement.
    let out = tight_run(&["--kind", "capped"]).output().await.unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(out.status.success(), "stderr={stderr}");
    assert!(
        stderr.contains("running it again locally, once, with its memory turn on box"),
        "{stderr}"
    );
    assert!(
        stderr.contains("[relevo] memory turn on box after"),
        "{stderr}"
    );
    assert_eq!(stdout.trim(), "4", "the rerun must run after its turn");
    // The killed run's outputs stay on the worker: the rerun starts from the workspace.
    assert!(
        stderr.contains("not fetching the outputs of the run on tight"),
        "{stderr}"
    );
    assert!(
        !partial.exists(),
        "the rerun found the killed run's outputs"
    );
    let out = client(&["status", "--json"]).output().await.unwrap();
    let status: StatusResponse = serde_json::from_slice(&out.stdout).unwrap();
    let capped: Vec<_> = status
        .recent_placements
        .iter()
        .filter(|p| p.chosen_worker == "tight")
        .collect();
    assert_eq!(capped.len(), 4, "{capped:?}");
    assert!(
        capped
            .iter()
            .all(|p| p.cap_killed && p.oom_killed && p.exit_code == Some(137))
    );
    assert_eq!(status.active_tickets, 0);

    // Shards killed at their caps run again one at a time, each with its own turn: two at
    // once would find the lock directory taken.
    let lock = tmp.path().join("one-at-a-time");
    let script = format!("mkdir {0} || exit 9; sleep 1; rmdir {0}", lock.display());
    let out = client(&[
        "test",
        "--kind",
        "capped",
        "--dir",
        workdir.to_str().unwrap(),
        "--shards",
        "2",
        "--",
        "sh",
        "-c",
        &script,
    ])
    .output()
    .await
    .unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "stderr={stderr}");
    assert_eq!(
        stderr
            .matches("running it again locally, once, with its memory turn on box")
            .count(),
        2,
        "{stderr}"
    );
    assert_eq!(acquires(), 6, "each shard took its own turn");

    // Ctrl-C and SIGTERM stop every phase of a run. During the rerun's turn wait, the
    // ticket is withdrawn and nothing runs; during the rerun, the command gets the signal
    // and is gone before relevo exits 143; if relevo is killed outright, it gets SIGTERM.
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::process::ExitStatusExt;
        use tokio::io::{AsyncBufReadExt, BufReader};
        let terminate = |pid: u32, sig: &str| {
            assert!(
                std::process::Command::new("kill")
                    .args([sig, &pid.to_string()])
                    .status()
                    .unwrap()
                    .success()
            );
        };
        let gone = |pid: &str| {
            fs::read_to_string(format!("/proc/{pid}/stat"))
                .map(|st| st.rsplit_once(')').unwrap().1.trim_start().starts_with('Z'))
                .unwrap_or(true)
        };
        let wait_gone = async |pid: &str| {
            for _ in 0..50 {
                if gone(pid) {
                    return true;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            false
        };
        let active_tickets = async || {
            let out = client(&["status", "--json"]).output().await.unwrap();
            serde_json::from_slice::<StatusResponse>(&out.stdout)
                .unwrap()
                .active_tickets
        };
        let wait_file = async |path: &std::path::Path| {
            for _ in 0..600 {
                if let Ok(text) = fs::read_to_string(path)
                    && text.ends_with('\n')
                {
                    return text;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            panic!("{} never came", path.display());
        };

        // SIGTERM while the rerun waits for its turn.
        let hold = tmp.path().join("hold");
        fs::write(&hold, "").unwrap();
        let ran = tmp.path().join("rerun-ran");
        let script = format!("echo $$ > {}; exec sleep 30", ran.display());
        let mut run = tight_run_with(&["--kind", "capped"], &script)
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(run.stderr.take().unwrap()).lines();
        let mut seen = String::new();
        while !(seen.contains("killed the job at its memory cap")
            && seen.contains("waiting for a memory turn on box"))
        {
            let line = tokio::time::timeout(Duration::from_secs(60), lines.next_line())
                .await
                .unwrap()
                .unwrap()
                .unwrap_or_else(|| panic!("{seen}"));
            seen.push_str(&line);
            seen.push('\n');
        }
        terminate(run.id().unwrap(), "-TERM");
        let status = tokio::time::timeout(Duration::from_secs(30), run.wait())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(status.signal(), Some(libc::SIGTERM), "{seen}");
        assert!(!ran.exists(), "the rerun ran after SIGTERM");
        assert_eq!(
            active_tickets().await,
            0,
            "the rerun's ticket was left open"
        );
        // The worker stopped asking its hook, or released what the hook granted.
        fs::remove_file(&hold).unwrap();
        tokio::time::sleep(Duration::from_secs(2)).await;
        let mut balanced = false;
        for _ in 0..100 {
            let text = fs::read_to_string(&log).unwrap();
            if text.matches("grant ").count() == text.matches("release ").count() {
                balanced = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        assert!(balanced, "{}", fs::read_to_string(&log).unwrap());

        // SIGTERM while the rerun runs: its whole process group gets it.
        let pids = tmp.path().join("rerun-pids");
        let script = format!("sleep 30 & echo $$ $! > {}; wait", pids.display());
        let mut run = tight_run_with(&["--kind", "capped"], &script)
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let text = wait_file(&pids).await;
        terminate(run.id().unwrap(), "-TERM");
        let status = tokio::time::timeout(Duration::from_secs(30), run.wait())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(status.signal(), Some(libc::SIGTERM));
        for pid in text.split_whitespace() {
            assert!(wait_gone(pid).await, "process {pid} of the rerun is left");
        }
        assert_eq!(
            active_tickets().await,
            0,
            "the rerun's ticket was left open"
        );

        // Killed outright (a Gradle stub's destroyForcibly), relevo leaves no command.
        let pid_file = tmp.path().join("rerun-pid");
        let script = format!("echo $$ > {}; exec sleep 30", pid_file.display());
        let mut run = tight_run_with(&["--kind", "capped"], &script)
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let text = wait_file(&pid_file).await;
        terminate(run.id().unwrap(), "-KILL");
        let _ = run.wait().await;
        assert!(wait_gone(text.trim()).await, "the rerun outlived relevo");
    }
}

/// Peak resident memory of a running process in KiB (`VmHWM`, Linux).
fn peak_rss_kib(pid: u32) -> Option<u64> {
    let status = fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    status
        .lines()
        .find(|l| l.starts_with("VmHWM:"))?
        .split_whitespace()
        .nth(1)?
        .parse()
        .ok()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn large_uploads_and_fetches_stream_with_bounded_client_memory() {
    if !std::path::Path::new("/proc/self/status").exists() {
        eprintln!("skipped: measuring the client's peak memory needs /proc");
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let tenant_tok = "t-secret";
    let w_tok = "w-secret";
    let coord_cfg = CoordinatorConfig {
        db_path: tmp.path().join("coord-big.db"),
        tenants: vec![TenantConfig {
            name: "team".to_string(),
            token_hash: hash_token(tenant_tok),
            client_token_hashes: Vec::new(),
            clients: Vec::new(),
            client_uid: None,
        }],
        workers: vec![CoordinatorWorkerConfig {
            name: "builder".to_string(),
            tenant: "team".to_string(),
            token_hash: hash_token(w_tok),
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
    let c_state = CoordinatorState::new(coord_cfg, Store::open_in_memory().unwrap()).unwrap();
    let (c_addr, _) = start_server_with_state(c_state, "127.0.0.1:0")
        .await
        .unwrap();
    let coord_url = format!("http://{c_addr}");
    let w_cfg = WorkerConfig {
        name: "builder".to_string(),
        tenant: "team".to_string(),
        coordinator_url: coord_url.clone(),
        token: w_tok.to_string(),
        bind: "127.0.0.1:0".to_string(),
        data_dir: tmp.path().join("w"),
        ..Default::default()
    };
    let (w_addr, w_state, _) = worker::start_server(w_cfg).await.unwrap();
    w_state
        .send_heartbeat(&format!("http://{w_addr}"))
        .await
        .unwrap();

    // 160 MB that zstd cannot shrink: holding the archive in memory would show.
    const SIZE: usize = 160 << 20;
    let workdir = tmp.path().join("proj");
    fs::create_dir_all(&workdir).unwrap();
    {
        use std::io::Write;
        let mut f = std::io::BufWriter::new(fs::File::create(workdir.join("big.bin")).unwrap());
        let mut x: u64 = 0x2545_f491_4f6c_dd1d;
        for _ in 0..SIZE / 8 {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            f.write_all(&x.to_le_bytes()).unwrap();
        }
        f.flush().unwrap();
    }

    // The job checks the uploaded copy and hands it back as an output to fetch.
    let script = format!(
        "cmp big.bin {}/big.bin && mkdir -p out && cp big.bin out/fetched.bin && echo same",
        workdir.display()
    );
    let mut child = Command::new(relevo_bin())
        .args([
            "run",
            "--dir",
            workdir.to_str().unwrap(),
            "--fetch",
            "out/**",
            "--",
            "sh",
            "-c",
            &script,
        ])
        .env("RELEVO_COORDINATOR_URL", &coord_url)
        .env("RELEVO_TOKEN", tenant_tok)
        .env("RELEVO_CLIENT_WORKER", "client")
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let pid = child.id().unwrap();
    let mut peak_kib = 0;
    while child.try_wait().unwrap().is_none() {
        if let Some(kib) = peak_rss_kib(pid) {
            peak_kib = peak_kib.max(kib);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let out = child.wait_with_output().await.unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "stdout={stdout} stderr={stderr}");
    assert!(stderr.contains("[relevo] running on builder"), "{stderr}");
    assert!(stdout.contains("same"), "{stdout}");
    assert!(
        fs::read(workdir.join("out/fetched.bin")).unwrap()
            == fs::read(workdir.join("big.bin")).unwrap(),
        "the fetched output differs from what was uploaded"
    );
    assert!(peak_kib > 0, "could not read the client's memory");
    eprintln!("client peak resident memory: {} MiB", peak_kib / 1024);
    assert!(
        peak_kib < 96 * 1024,
        "the client peaked at {} MiB moving {} MiB each way",
        peak_kib / 1024,
        SIZE >> 20
    );
}

/// `RELEVO_FORWARD_ENV`, when set, replaces the client's `forward_env`: the job gets
/// exactly those variables, and their values reach neither the coordinator's database nor
/// `relevo status`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn relevo_forward_env_replaces_forward_env() {
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join("coord-env.db");
    let coord_cfg = CoordinatorConfig {
        db_path: db.clone(),
        tenants: vec![TenantConfig {
            name: "team".to_string(),
            token_hash: hash_token("t-secret"),
            client_token_hashes: Vec::new(),
            clients: Vec::new(),
            client_uid: None,
        }],
        workers: vec![CoordinatorWorkerConfig {
            name: "builder".to_string(),
            tenant: "team".to_string(),
            token_hash: hash_token("w-secret"),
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
    let c_state = CoordinatorState::new(coord_cfg, Store::open(&db).unwrap()).unwrap();
    let (c_addr, _) = start_server_with_state(c_state, "127.0.0.1:0")
        .await
        .unwrap();
    let coord_url = format!("http://{c_addr}");
    let w_cfg = WorkerConfig {
        name: "builder".to_string(),
        tenant: "team".to_string(),
        coordinator_url: coord_url.clone(),
        token: "w-secret".to_string(),
        bind: "127.0.0.1:0".to_string(),
        data_dir: tmp.path().join("w"),
        ..Default::default()
    };
    let (w_addr, w_state, _) = worker::start_server(w_cfg).await.unwrap();
    w_state
        .send_heartbeat(&format!("http://{w_addr}"))
        .await
        .unwrap();
    let workdir = tmp.path().join("proj");
    fs::create_dir_all(&workdir).unwrap();

    let run = |forward: Option<&str>| {
        let mut cmd = Command::new(relevo_bin());
        cmd.args([
            "run",
            "--dir",
            workdir.to_str().unwrap(),
            "--where",
            "builder",
            "--",
            "sh",
            "-c",
            "echo \"tok=${STANDIN_TOKEN:-unset} ci=${CI:-unset}\"",
        ])
        .env("RELEVO_COORDINATOR_URL", &coord_url)
        .env("RELEVO_TOKEN", "t-secret")
        .env("RELEVO_CLIENT_WORKER", "laptop")
        .env("STANDIN_TOKEN", "standin-value-7f3a")
        .env("CI", "yes")
        .env_remove("RELEVO_FORWARD_ENV");
        if let Some(list) = forward {
            cmd.env("RELEVO_FORWARD_ENV", list);
        }
        cmd.output()
    };

    // Unset: the configured list (CI among the defaults), not the token.
    let out = run(None).await.unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(stdout.trim(), "tok=unset ci=yes");
    // Set: exactly the listed variables.
    let out = run(Some("STANDIN_TOKEN")).await.unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(stdout.trim(), "tok=standin-value-7f3a ci=unset");
    // Set but empty: nothing.
    let out = run(Some("")).await.unwrap();
    assert_eq!(
        String::from_utf8_lossy(&out.stdout).trim(),
        "tok=unset ci=unset"
    );

    let status = Command::new(relevo_bin())
        .args(["status", "--json"])
        .env("RELEVO_COORDINATOR_URL", &coord_url)
        .env("RELEVO_TOKEN", "t-secret")
        .output()
        .await
        .unwrap();
    assert!(!String::from_utf8_lossy(&status.stdout).contains("standin-value"));
    for file in [db.clone(), db.with_extension("db-wal")] {
        if let Ok(bytes) = fs::read(&file) {
            assert!(
                !bytes.windows(18).any(|w| w == b"standin-value-7f3a"),
                "{} holds the forwarded value",
                file.display()
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn follow_links_syncs_and_fetches_through_links_into_allowed_roots() {
    let tmp = tempfile::tempdir().unwrap();
    let tenant_tok = "t-secret";
    let w_tok = "w-secret";
    let coord_cfg = CoordinatorConfig {
        db_path: tmp.path().join("coord-links.db"),
        tenants: vec![TenantConfig {
            name: "team".to_string(),
            token_hash: hash_token(tenant_tok),
            client_token_hashes: Vec::new(),
            clients: Vec::new(),
            client_uid: None,
        }],
        workers: vec![CoordinatorWorkerConfig {
            name: "builder".to_string(),
            tenant: "team".to_string(),
            token_hash: hash_token(w_tok),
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
    let c_state = CoordinatorState::new(coord_cfg, Store::open_in_memory().unwrap()).unwrap();
    let (c_addr, _) = start_server_with_state(c_state, "127.0.0.1:0")
        .await
        .unwrap();
    let coord_url = format!("http://{c_addr}");
    let w_cfg = WorkerConfig {
        name: "builder".to_string(),
        tenant: "team".to_string(),
        coordinator_url: coord_url.clone(),
        token: w_tok.to_string(),
        bind: "127.0.0.1:0".to_string(),
        data_dir: tmp.path().join("w"),
        ..Default::default()
    };
    let (w_addr, w_state, _) = worker::start_server(w_cfg).await.unwrap();
    w_state
        .send_heartbeat(&format!("http://{w_addr}"))
        .await
        .unwrap();

    // The workspace links to a shared library checked out next to it.
    let workdir = tmp.path().join("proj");
    let shared = tmp.path().join("shared");
    fs::create_dir_all(&workdir).unwrap();
    fs::create_dir_all(&shared).unwrap();
    fs::write(shared.join("a.txt"), "shared a").unwrap();
    std::os::unix::fs::symlink(&shared, workdir.join("libs")).unwrap();

    let run = |follow: Option<&std::path::Path>| {
        let mut cmd = Command::new(relevo_bin());
        cmd.args([
            "run",
            "--dir",
            workdir.to_str().unwrap(),
            "--fetch",
            "libs/gen/**",
            "--",
            "sh",
            "-c",
            "cat libs/a.txt && mkdir -p libs/gen && echo built > libs/gen/out.txt",
        ])
        .env("RELEVO_COORDINATOR_URL", &coord_url)
        .env("RELEVO_TOKEN", tenant_tok)
        .env("RELEVO_CLIENT_WORKER", "client")
        .env_remove("RELEVO_FOLLOW_LINKS");
        if let Some(root) = follow {
            cmd.env("RELEVO_FOLLOW_LINKS", root);
        }
        cmd.output()
    };

    // Without follow_links the link is not synced, so the job cannot read through it.
    let out = run(None).await.unwrap();
    assert!(!out.status.success());
    assert!(!shared.join("gen/out.txt").exists());

    // With it, the job sees the shared files and its outputs land behind the link.
    let out = run(Some(&shared)).await.unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "stdout={stdout} stderr={stderr}");
    assert!(stderr.contains("[relevo] running on builder"), "{stderr}");
    assert!(stdout.contains("shared a"), "{stdout}");
    assert_eq!(
        fs::read_to_string(shared.join("gen/out.txt")).unwrap(),
        "built\n"
    );
    assert!(
        fs::symlink_metadata(workdir.join("libs"))
            .unwrap()
            .file_type()
            .is_symlink()
    );
}

/// A record of a held turn goes when the coordinator no longer has its ticket only if the
/// key asking placed it: another key (another tenant, or a key bound to another client
/// worker) gets `404` for a live ticket too, so the record stays and its turn is used.
/// Records from other pid namespaces are checked the same way, as their processes cannot
/// be.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_404_for_another_key_keeps_a_live_turn_record() {
    let tmp = tempfile::tempdir().unwrap();
    let (tok_a, tok_b) = ("team-secret", "other-secret");
    let tenant = |name: &str, tok: &str| TenantConfig {
        name: name.to_string(),
        token_hash: hash_token(tok),
        client_token_hashes: Vec::new(),
        clients: Vec::new(),
        client_uid: None,
    };
    let coord_cfg = CoordinatorConfig {
        db_path: tmp.path().join("coord.db"),
        tenants: vec![tenant("team", tok_a), tenant("other", tok_b)],
        workers: vec![CoordinatorWorkerConfig {
            name: "box".to_string(),
            tenant: "team".to_string(),
            token_hash: hash_token("w-secret"),
            speed: 1.0,
            max_jobs: 4,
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
    let c_state = CoordinatorState::new(coord_cfg, Store::open_in_memory().unwrap()).unwrap();
    let (c_addr, _) = start_server_with_state(c_state, "127.0.0.1:0")
        .await
        .unwrap();
    let coord_url = format!("http://{c_addr}");
    // Turns take a moment, as on a busy machine: the placement is not answered at once.
    let hook = tmp.path().join("hook.sh");
    fs::write(
        &hook,
        "#!/bin/sh\ncase \"$1\" in\n  acquire) sleep 0.3; echo lease-$$ ;;\nesac\nexit 0\n",
    )
    .unwrap();
    fs::set_permissions(&hook, fs::Permissions::from_mode(0o755)).unwrap();
    let (w_addr, w_state, _) = worker::start_server(WorkerConfig {
        name: "box".to_string(),
        tenant: "team".to_string(),
        coordinator_url: coord_url.clone(),
        token: "w-secret".to_string(),
        bind: "127.0.0.1:0".to_string(),
        data_dir: tmp.path().join("w"),
        admission_hook: Some(hook.to_string_lossy().into_owned()),
        ..Default::default()
    })
    .await
    .unwrap();
    w_state
        .send_heartbeat(&format!("http://{w_addr}"))
        .await
        .unwrap();

    let workdir = tmp.path().join("proj");
    fs::create_dir_all(&workdir).unwrap();
    let http = reqwest::Client::new();
    let place = |tok: &'static str| {
        let http = http.clone();
        let url = format!("{coord_url}/v1/placements");
        let dir = workdir.display().to_string();
        async move {
            let p: serde_json::Value = http
                .post(url)
                .bearer_auth(tok)
                .json(&serde_json::json!({
                    "kind": "gradle",
                    "key": {"repo": "proj", "tasks": ["help"]},
                    "dir": dir,
                    "client_worker": "box",
                    "where_override": "local",
                }))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            p["ticket"].as_str().unwrap().to_string()
        }
    };
    let finish = |ticket: String| {
        let http = http.clone();
        let url = format!("{coord_url}/v1/tickets/{ticket}");
        async move {
            let r = http
                .delete(url)
                .bearer_auth(tok_a)
                .json(&serde_json::json!({"exit": 0, "seconds": 1.0, "peak_mb": 10}))
                .send()
                .await
                .unwrap();
            assert!(r.status().is_success(), "{}", r.status());
        }
    };

    // Records written as `relevo place --prepare` writes them. The holder of the live one
    // is this test process, an ancestor of the `relevo place` below.
    let turns = tmp.path().join("state/turns");
    fs::create_dir_all(&turns).unwrap();
    fs::set_permissions(&turns, fs::Permissions::from_mode(0o700)).unwrap();
    let ns = fs::read_link("/proc/self/ns/pid")
        .unwrap()
        .display()
        .to_string();
    let stat = fs::read_to_string("/proc/self/stat").unwrap();
    let start = stat
        .rsplit_once(')')
        .unwrap()
        .1
        .split_whitespace()
        .nth(19)
        .unwrap()
        .to_string();
    let me = std::process::id();
    let key_a = relevo::turns::key_fingerprint(&coord_url, tok_a);
    let key_b = relevo::turns::key_fingerprint(&coord_url, tok_b);
    let write = |ticket: &str, pidns: &str, key: &str| {
        fs::write(
            turns.join(ticket),
            format!("pid={me}\npidns={pidns}\nstart={start}\nworker=box\nkey={key}\n"),
        )
        .unwrap();
    };
    let live = place(tok_a).await;
    write(&live, &ns, &key_a);
    // Two builds that ran in a sandbox (another pid namespace) and never finished.
    let gone_a = place(tok_a).await;
    finish(gone_a.clone()).await;
    write(&gone_a, "pid:[4026599999]", &key_a);
    let gone_b = place(tok_a).await;
    finish(gone_b.clone()).await;
    write(&gone_b, "pid:[4026599999]", &key_b);

    // `relevo place` two processes below this one, as the build a task starts.
    let nested = |tok: &str| {
        let mut cmd = Command::new("sh");
        cmd.arg("-c")
            .arg("\"$0\" place --kind gradle --dir \"$1\" --prepare --json -- help; true")
            .arg(relevo_bin())
            .arg(&workdir)
            .env("RELEVO_COORDINATOR_URL", &coord_url)
            .env("RELEVO_TOKEN", tok)
            .env("RELEVO_CLIENT_WORKER", "box")
            .env("RELEVO_STATE_DIR", tmp.path().join("state"))
            .env_remove("RELEVO_CONFIG");
        cmd
    };

    // Another tenant's key: its `404` says nothing, so the live record stays and is used.
    let out = nested(tok_b).output().await.unwrap();
    let placed: serde_json::Value = serde_json::from_slice(&out.stdout)
        .unwrap_or_else(|_| panic!("stderr={}", String::from_utf8_lossy(&out.stderr)));
    assert_eq!(placed["admission"], "inherited", "{placed}");
    assert!(
        turns.join(&live).exists(),
        "a live turn's record was deleted"
    );
    assert!(
        turns.join(&gone_a).exists(),
        "a record was checked by another key"
    );
    assert!(
        turns.join(&gone_b).exists(),
        "a record was checked with no placement"
    );

    // The key that placed it, once its ticket is gone: the record goes. Its sandboxed
    // records go beside a placement that took a moment, which does not wait for them.
    finish(live.clone()).await;
    let mut placements = 0;
    while placements < 3 {
        let out = nested(tok_a).output().await.unwrap();
        let placed: serde_json::Value = serde_json::from_slice(&out.stdout)
            .unwrap_or_else(|_| panic!("stderr={}", String::from_utf8_lossy(&out.stderr)));
        assert_ne!(placed["admission"], "inherited", "{placed}");
        if let Some(t) = placed["ticket"].as_str() {
            finish(t.to_string()).await;
        }
        placements += 1;
        if !turns.join(&gone_a).exists() {
            break;
        }
    }
    assert!(!turns.join(&live).exists());
    assert!(
        !turns.join(&gone_a).exists(),
        "its own stale record stayed after {placements} placements"
    );
    assert!(
        turns.join(&gone_b).exists(),
        "another key's record was checked"
    );
}

/// Records of sandboxed builds (other pid namespaces) are cleanup only, so a coordinator
/// that accepts connections but never answers delays `relevo place --prepare` by its own
/// placement timeout and nothing more.
#[cfg(target_os = "linux")]
#[test]
fn place_is_not_delayed_by_sandboxed_turn_records_when_the_coordinator_hangs() {
    use std::time::Instant;
    let tmp = tempfile::tempdir().unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    // Accept and hold connections without answering.
    std::thread::spawn(move || {
        let mut held = Vec::new();
        for s in listener.incoming() {
            held.push(s);
        }
    });
    let state = tmp.path().join("state");
    let turns = state.join("turns");
    fs::create_dir_all(&turns).unwrap();
    fs::set_permissions(&turns, fs::Permissions::from_mode(0o700)).unwrap();
    fs::set_permissions(&state, fs::Permissions::from_mode(0o700)).unwrap();
    let key = relevo::turns::key_fingerprint(&url, "t");
    for i in 0..4 {
        fs::write(
            turns.join(format!("sandboxed-{i}")),
            format!("pid=2\npidns=pid:[4026599999]\nstart=1\nworker=box\nkey={key}\n"),
        )
        .unwrap();
    }
    let proj = tmp.path().join("proj");
    fs::create_dir_all(&proj).unwrap();
    let started = Instant::now();
    let out = std::process::Command::new(relevo_bin())
        .args(["place", "--kind", "gradle", "--dir"])
        .arg(&proj)
        .args(["--prepare", "--json", "--", "help"])
        .env("RELEVO_COORDINATOR_URL", &url)
        .env("RELEVO_TOKEN", "t")
        .env("RELEVO_CLIENT_WORKER", "box")
        .env("RELEVO_STATE_DIR", &state)
        .env("RELEVO_REQUEST_TIMEOUT_SECS", "3")
        .env_remove("RELEVO_CONFIG")
        .env_remove("RELEVO_ACTIVE")
        .output()
        .unwrap();
    let took = started.elapsed();
    // The placement alone gives up after 5 s (connect_timeout_secs.max(5)).
    assert!(
        took < Duration::from_secs(9),
        "place --prepare took {took:?} with a hung coordinator and 4 sandboxed records: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

/// Run git in `dir` for the test's repositories, with no user or system config.
fn git(dir: &std::path::Path, args: &[&str]) -> String {
    let out = std::process::Command::new("git")
        .args(args)
        .current_dir(dir)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_AUTHOR_NAME", "Test")
        .env("GIT_AUTHOR_EMAIL", "test@example.com")
        .env("GIT_COMMITTER_NAME", "Test")
        .env("GIT_COMMITTER_EMAIL", "test@example.com")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {args:?} in {}: {}",
        dir.display(),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

fn commit_file(dir: &std::path::Path, name: &str) {
    fs::write(dir.join(name), name).unwrap();
    git(dir, &["add", name]);
    git(dir, &["commit", "-q", "-m", &format!("add {name}")]);
}

/// A remote job can ask git about its checkout: the client carries a complete,
/// self-contained `.git` from a linked worktree whose refs are all packed and from a
/// clone that borrows its objects through alternates, with a config of its own instead of
/// the original (which holds a credential here) and without hooks. A later run carries only
/// what changed and still sees the new commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_jobs_get_a_self_contained_git_from_worktrees_and_shared_clones() {
    let tmp = tempfile::tempdir().unwrap();

    // The main clone: history in a pack, an annotated tag, a credential in a remote URL
    // and a hook.
    let main = tmp.path().join("main");
    fs::create_dir_all(&main).unwrap();
    git(&main, &["init", "-q", "-b", "main"]);
    commit_file(&main, "a.txt");
    git(&main, &["tag", "-a", "v1.0", "-m", "v1.0"]);
    commit_file(&main, "b.txt");
    git(
        &main,
        &[
            "remote",
            "add",
            "origin",
            "https://user:secret-token@example.com/repo.git",
        ],
    );
    fs::write(main.join(".git/hooks/pre-commit"), "#!/bin/sh\nexit 1\n").unwrap();
    git(&main, &["gc", "-q"]);

    // A linked worktree with a loose commit of its own, then every ref packed: nothing is
    // left under refs/.
    let wt = tmp.path().join("wt");
    git(
        &main,
        &[
            "worktree",
            "add",
            "-q",
            "-b",
            "feature",
            wt.to_str().unwrap(),
        ],
    );
    commit_file(&wt, "c.txt");
    git(&main, &["pack-refs", "--all"]);
    assert!(fs::metadata(wt.join(".git")).unwrap().is_file());
    let loose_refs = walkdir_files(&main.join(".git/refs"));
    assert!(loose_refs.is_empty(), "loose refs left: {loose_refs:?}");

    // A clone that reads its objects from the main clone through alternates.
    let shared = tmp.path().join("shared");
    git(
        tmp.path(),
        &[
            "clone",
            "-q",
            "--shared",
            main.to_str().unwrap(),
            shared.to_str().unwrap(),
        ],
    );
    assert!(shared.join(".git/objects/info/alternates").exists());

    let tenant_tok = "t-secret";
    let w_tok = "w-secret";
    let coord_cfg = CoordinatorConfig {
        db_path: tmp.path().join("coord-git.db"),
        tenants: vec![TenantConfig {
            name: "team".to_string(),
            token_hash: hash_token(tenant_tok),
            client_token_hashes: Vec::new(),
            clients: Vec::new(),
            client_uid: None,
        }],
        workers: vec![CoordinatorWorkerConfig {
            name: "builder".to_string(),
            tenant: "team".to_string(),
            token_hash: hash_token(w_tok),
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
    let c_state = CoordinatorState::new(coord_cfg, Store::open_in_memory().unwrap()).unwrap();
    let (c_addr, _) = start_server_with_state(c_state, "127.0.0.1:0")
        .await
        .unwrap();
    let coord_url = format!("http://{c_addr}");
    let w_cfg = WorkerConfig {
        name: "builder".to_string(),
        tenant: "team".to_string(),
        coordinator_url: coord_url.clone(),
        token: w_tok.to_string(),
        bind: "127.0.0.1:0".to_string(),
        data_dir: tmp.path().join("w"),
        ..Default::default()
    };
    let (w_addr, w_state, _) = worker::start_server(w_cfg).await.unwrap();
    w_state
        .send_heartbeat(&format!("http://{w_addr}"))
        .await
        .unwrap();

    let script = "git rev-parse HEAD && git rev-list --count HEAD && git describe --tags \
                  && git log -1 --format=%s && git status --porcelain && echo clean \
                  && if test -e .git/hooks/pre-commit; then echo hook; fi \
                  && if git config --get remote.origin.url; then :; else echo no-remote; fi";
    let state_dir = tmp.path().join("state");
    let remote = |dir: std::path::PathBuf| {
        let mut cmd = Command::new(relevo_bin());
        cmd.args([
            "run",
            "--dir",
            dir.to_str().unwrap(),
            "--",
            "sh",
            "-c",
            script,
        ])
        .env("RELEVO_COORDINATOR_URL", &coord_url)
        .env("RELEVO_TOKEN", tenant_tok)
        .env("RELEVO_CLIENT_WORKER", "client")
        .env("RELEVO_STATE_DIR", &state_dir)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env_remove("RELEVO_CONFIG")
        .env_remove("RELEVO_ACTIVE")
        .env_remove("RELEVO_WHERE")
        .env_remove("RELEVO_FOLLOW_LINKS");
        cmd.output()
    };
    let expected = |dir: &std::path::Path| {
        format!(
            "{}{}{}{}clean\nno-remote\n",
            git(dir, &["rev-parse", "HEAD"]),
            git(dir, &["rev-list", "--count", "HEAD"]),
            git(dir, &["describe", "--tags"]),
            git(dir, &["log", "-1", "--format=%s"]),
        )
    };

    for dir in [&wt, &shared] {
        let out = remote(dir.clone()).await.unwrap();
        let stdout = String::from_utf8_lossy(&out.stdout);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "stdout={stdout} stderr={stderr}");
        assert!(stderr.contains("[relevo] running on builder"), "{stderr}");
        assert_eq!(stdout, expected(dir), "in {}: {stderr}", dir.display());
    }

    // A new commit in the worktree reaches the same workspace on the next run.
    commit_file(&wt, "d.txt");
    let out = remote(wt.clone()).await.unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "stdout={stdout} stderr={stderr}");
    assert_eq!(stdout, expected(&wt), "{stderr}");
    assert!(stdout.contains("v1.0-3-g"), "{stdout}");
}

/// The regular files below `dir`, recursively.
fn walkdir_files(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut files = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        for entry in fs::read_dir(&d).into_iter().flatten().flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else {
                files.push(path);
            }
        }
    }
    files
}
