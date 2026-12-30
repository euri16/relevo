use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::process::Command;

use relevo::config::{
    CoordinatorConfig, CoordinatorWorkerConfig, PlacementPolicy, TenantConfig, WorkerConfig,
};
use relevo::coordinator::{CoordinatorState, start_server_with_state};
use relevo::protocol::{
    FetchDownloadRequest, FetchManifestRequest, JobKey, JobStartRequest, JobStreamEvent,
    ManifestEntry, ManifestRequest, PlacementRequest, PlacementResponse, PlacementsHistoryResponse,
    WorkerHeartbeat,
};
use relevo::security::hash_token;
use relevo::store::Store;
use relevo::worker;

fn relevo_bin() -> &'static str {
    env!("CARGO_BIN_EXE_relevo")
}

fn copy_dir_recursive(src: &Path, dst: &Path) {
    fs::create_dir_all(dst).unwrap();
    for entry in fs::read_dir(src).unwrap() {
        let entry = entry.unwrap();
        let ty = entry.file_type().unwrap();
        let from = entry.path();
        let to = dst.join(entry.file_name());
        if ty.is_dir() {
            copy_dir_recursive(&from, &to);
        } else {
            fs::copy(&from, &to).unwrap();
            #[cfg(unix)]
            {
                let perms = fs::metadata(&from).unwrap().permissions();
                let _ = fs::set_permissions(&to, perms);
            }
        }
    }
}

fn shared_gradle_user_home_for_wrapper() -> PathBuf {
    let base = std::env::var("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("/tmp"));
    base.join(".cache/gradle-relevo")
}

/// Coverage: malicious manifest, malicious tar over HTTP, and another tenant's job token
/// rejected across manifest, upload, fetch-manifest, fetch-download, jobs, follow, and cancel.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn malicious_http_sync_and_cross_tenant_token_against_all_worker_endpoints() {
    let tmp = tempfile::tempdir().unwrap();
    let cfg = CoordinatorConfig {
        tenants: vec![
            TenantConfig {
                name: "alice".to_string(),
                token_hash: hash_token("alice-tok"),
                client_token_hashes: Vec::new(),
                clients: Vec::new(),
                client_uid: None,
            },
            TenantConfig {
                name: "bob".to_string(),
                token_hash: hash_token("bob-tok"),
                client_token_hashes: Vec::new(),
                clients: Vec::new(),
                client_uid: None,
            },
        ],
        workers: vec![
            CoordinatorWorkerConfig {
                name: "wa".to_string(),
                tenant: "alice".to_string(),
                token_hash: hash_token("wa-tok"),
                speed: 0.5,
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
                name: "wb".to_string(),
                tenant: "bob".to_string(),
                token_hash: hash_token("wb-tok"),
                speed: 0.5,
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
    let c_state = CoordinatorState::new(cfg, Store::open_in_memory().unwrap()).unwrap();
    let (c_addr, _) = start_server_with_state(c_state, "127.0.0.1:0")
        .await
        .unwrap();
    let coord_url = format!("http://{c_addr}");

    let (wa_addr, wa_state, _) = worker::start_server(WorkerConfig {
        name: "wa".to_string(),
        tenant: "alice".to_string(),
        coordinator_url: coord_url.clone(),
        token: "wa-tok".to_string(),
        bind: "127.0.0.1:0".to_string(),
        data_dir: tmp.path().join("wa"),
        ..Default::default()
    })
    .await
    .unwrap();
    wa_state
        .send_heartbeat(&format!("http://{wa_addr}"))
        .await
        .unwrap();

    let (wb_addr, wb_state, _) = worker::start_server(WorkerConfig {
        name: "wb".to_string(),
        tenant: "bob".to_string(),
        coordinator_url: coord_url.clone(),
        token: "wb-tok".to_string(),
        bind: "127.0.0.1:0".to_string(),
        data_dir: tmp.path().join("wb"),
        ..Default::default()
    })
    .await
    .unwrap();
    wb_state
        .send_heartbeat(&format!("http://{wb_addr}"))
        .await
        .unwrap();

    let http = reqwest::Client::new();
    let place_a: PlacementResponse = http
        .post(format!("{coord_url}/v1/placements"))
        .bearer_auth("alice-tok")
        .json(&PlacementRequest {
            kind: "default".to_string(),
            key: JobKey {
                repo: "a".to_string(),
                tasks: vec!["sleep".to_string()],
            },
            dir: "/tmp/a".to_string(),
            client_worker: "ca".to_string(),
            args: vec!["sleep".to_string()],
            dir_size_bytes: Some(10),
            where_override: None,
            local_reason: None,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let place_b: PlacementResponse = http
        .post(format!("{coord_url}/v1/placements"))
        .bearer_auth("bob-tok")
        .json(&PlacementRequest {
            kind: "default".to_string(),
            key: JobKey {
                repo: "b".to_string(),
                tasks: vec!["echo".to_string()],
            },
            dir: "/tmp/b".to_string(),
            client_worker: "cb".to_string(),
            args: vec!["echo".to_string()],
            dir_size_bytes: Some(10),
            where_override: None,
            local_reason: None,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let tok_a = place_a.job_token.unwrap();
    let tok_b = place_b.job_token.unwrap();
    let ws_a = place_a.workspace_hash;

    // 1. Malicious manifest with `../escape.txt` -> HTTP 400.
    let bad_manifest = http
        .post(format!("http://{wa_addr}/v1/workspaces/{ws_a}/manifest"))
        .bearer_auth(&tok_a)
        .json(&ManifestRequest {
            files: vec![ManifestEntry {
                path: "../escape.txt".to_string(),
                size: 4,
                mtime: 0,
                mode: 0o644,
                blake3: "0000".to_string(),
            }],
            excludes: Vec::new(),
        })
        .send()
        .await
        .unwrap();
    assert_eq!(bad_manifest.status(), reqwest::StatusCode::BAD_REQUEST);

    // 2. Malicious tar with `../escape.txt` path traversal over HTTP -> HTTP 400.
    let mut enc = zstd::stream::Encoder::new(Vec::new(), 1).unwrap();
    {
        let mut hdr = tar::Header::new_gnu();
        let data = b"evil";
        hdr.set_size(data.len() as u64);
        hdr.set_mode(0o644);
        hdr.set_entry_type(tar::EntryType::Regular);
        // Write raw `../escape.txt` directly into GNU header name bytes (bypassing tar::Builder checks).
        let raw = hdr.as_gnu_mut().unwrap();
        let name = b"../escape.txt";
        raw.name[..name.len()].copy_from_slice(name);
        hdr.set_cksum();
        std::io::Write::write_all(&mut enc, hdr.as_bytes()).unwrap();
        let mut block = [0u8; 512];
        block[..data.len()].copy_from_slice(data);
        std::io::Write::write_all(&mut enc, &block).unwrap();
        std::io::Write::write_all(&mut enc, &[0u8; 1024]).unwrap();
    }
    let bad_zstd = enc.finish().unwrap();

    let bad_upload = http
        .post(format!("http://{wa_addr}/v1/workspaces/{ws_a}/upload"))
        .bearer_auth(&tok_a)
        .header("content-type", "application/zstd")
        .body(bad_zstd)
        .send()
        .await
        .unwrap();
    assert_eq!(bad_upload.status(), reqwest::StatusCode::BAD_REQUEST);
    assert!(!tmp.path().join("wa/alice/escape.txt").exists());

    // 3. Malicious fetch-download with `../secret` -> HTTP 400.
    let bad_fetch = http
        .post(format!(
            "http://{wa_addr}/v1/workspaces/{ws_a}/fetch-download"
        ))
        .bearer_auth(&tok_a)
        .json(&FetchDownloadRequest {
            paths: vec!["../secret".to_string()],
        })
        .send()
        .await
        .unwrap();
    assert_eq!(bad_fetch.status(), reqwest::StatusCode::BAD_REQUEST);

    // 4. Start a real job on Worker A so we have a live job_id to test follow & cancel with Bob's token.
    let mut start_a = http
        .post(format!("http://{wa_addr}/v1/jobs"))
        .bearer_auth(&tok_a)
        .json(&JobStartRequest {
            ticket_id: place_a.ticket.clone(),
            workspace_hash: ws_a.clone(),
            kind: "default".to_string(),
            command: vec!["sh".to_string(), "-c".to_string(), "sleep 10".to_string()],
            env: HashMap::new(),
        })
        .send()
        .await
        .unwrap();
    assert!(start_a.status().is_success());
    let first = start_a.chunk().await.unwrap().unwrap();
    let ev: JobStreamEvent =
        serde_json::from_str(std::str::from_utf8(&first).unwrap().lines().next().unwrap()).unwrap();
    let job_a = match ev {
        JobStreamEvent::Started { job_id } => job_id,
        other => panic!("expected Started, got {other:?}"),
    };

    // Bob's valid job token MUST be rejected (401) by Worker A on every endpoint!
    let r_manifest = http
        .post(format!("http://{wa_addr}/v1/workspaces/{ws_a}/manifest"))
        .bearer_auth(&tok_b)
        .json(&ManifestRequest {
            files: Vec::new(),
            excludes: Vec::new(),
        })
        .send()
        .await
        .unwrap();
    assert_eq!(r_manifest.status(), reqwest::StatusCode::UNAUTHORIZED);

    let r_upload = http
        .post(format!("http://{wa_addr}/v1/workspaces/{ws_a}/upload"))
        .bearer_auth(&tok_b)
        .body(Vec::<u8>::new())
        .send()
        .await
        .unwrap();
    assert_eq!(r_upload.status(), reqwest::StatusCode::UNAUTHORIZED);

    let r_fm = http
        .post(format!(
            "http://{wa_addr}/v1/workspaces/{ws_a}/fetch-manifest"
        ))
        .bearer_auth(&tok_b)
        .json(&FetchManifestRequest {
            globs: vec!["**".to_string()],
            local_files: Vec::new(),
        })
        .send()
        .await
        .unwrap();
    assert_eq!(r_fm.status(), reqwest::StatusCode::UNAUTHORIZED);

    let r_fd = http
        .post(format!(
            "http://{wa_addr}/v1/workspaces/{ws_a}/fetch-download"
        ))
        .bearer_auth(&tok_b)
        .json(&FetchDownloadRequest { paths: Vec::new() })
        .send()
        .await
        .unwrap();
    assert_eq!(r_fd.status(), reqwest::StatusCode::UNAUTHORIZED);

    let r_follow = http
        .get(format!("http://{wa_addr}/v1/jobs/{job_a}/follow"))
        .bearer_auth(&tok_b)
        .send()
        .await
        .unwrap();
    assert_eq!(r_follow.status(), reqwest::StatusCode::UNAUTHORIZED);

    let r_cancel = http
        .delete(format!("http://{wa_addr}/v1/jobs/{job_a}"))
        .bearer_auth(&tok_b)
        .send()
        .await
        .unwrap();
    assert_eq!(r_cancel.status(), reqwest::StatusCode::UNAUTHORIZED);

    // Clean up Alice's running job.
    let _ = http
        .delete(format!("http://{wa_addr}/v1/jobs/{job_a}"))
        .bearer_auth(&tok_a)
        .send()
        .await;
}

/// Coverage: concurrency (simultaneous placements do not double-book max_jobs=1),
/// SIGTERM cancellation stops remote job, worker env scrubbing (`RELEVO_WORKER_TOKEN`,
/// `CREDENTIALS_DIRECTORY`, `NOTIFY_SOCKET`),
/// idle stream timeout against a half-open silent server, and worker dying mid-run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrency_cancel_env_scrubbing_timeouts_and_worker_death_mid_run() {
    let tmp = tempfile::tempdir().unwrap();
    let cfg = CoordinatorConfig {
        tenants: vec![TenantConfig {
            name: "t1".to_string(),
            token_hash: hash_token("tok1"),
            client_token_hashes: Vec::new(),
            clients: Vec::new(),
            client_uid: None,
        }],
        workers: vec![
            CoordinatorWorkerConfig {
                name: "w1".to_string(),
                tenant: "t1".to_string(),
                token_hash: hash_token("w1-secret"),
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
                tenant: "t1".to_string(),
                token_hash: hash_token("w2-secret"),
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
    let c_state = CoordinatorState::new(cfg, Store::open_in_memory().unwrap()).unwrap();
    let (c_addr, _) = start_server_with_state(Arc::clone(&c_state), "127.0.0.1:0")
        .await
        .unwrap();
    let coord_url = format!("http://{c_addr}");
    let http = reqwest::Client::new();

    // 1. Concurrent placement race test: two simultaneous requests against two max_jobs=1 workers
    //    must land on DIFFERENT workers (never double-booking w1).
    for (name, tok) in [("w1", "w1-secret"), ("w2", "w2-secret")] {
        http.post(format!("{coord_url}/v1/workers/heartbeat"))
            .bearer_auth(tok)
            .json(&WorkerHeartbeat {
                name: name.to_string(),
                tenant: "t1".to_string(),
                url: "http://127.0.0.1:9999".to_string(),
                free_mb: 8192,
                total_mb: 16384,
                cores: 8,
                load_1m: 0.1,
                max_jobs: 1,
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
    }

    let make_req = || PlacementRequest {
        kind: "default".to_string(),
        key: JobKey {
            repo: "race".to_string(),
            tasks: vec!["build".to_string()],
        },
        dir: "/tmp/race".to_string(),
        client_worker: "client".to_string(),
        args: vec!["build".to_string()],
        dir_size_bytes: Some(10),
        where_override: None,
        local_reason: None,
    };

    let (r1, r2) = tokio::join!(
        http.post(format!("{coord_url}/v1/placements"))
            .bearer_auth("tok1")
            .json(&make_req())
            .send(),
        http.post(format!("{coord_url}/v1/placements"))
            .bearer_auth("tok1")
            .json(&make_req())
            .send(),
    );
    let p1: PlacementResponse = r1.unwrap().json().await.unwrap();
    let p2: PlacementResponse = r2.unwrap().json().await.unwrap();
    assert_ne!(
        p1.worker, p2.worker,
        "concurrent placements double-booked {}",
        p1.worker
    );

    // Release those test tickets.
    for tid in [&p1.ticket, &p2.ticket] {
        let _ = http
            .delete(format!("{coord_url}/v1/tickets/{tid}"))
            .bearer_auth("tok1")
            .send()
            .await;
    }

    // 2. Spawn a real `relevo worker` subprocess with `RELEVO_WORKER_TOKEN` in its env
    //    and verify a remote job cannot read `RELEVO_WORKER_TOKEN` (Finding #10).
    let w_cfg_path = tmp.path().join("w1.toml");
    let w_port_probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let w_port = w_port_probe.local_addr().unwrap().port();
    drop(w_port_probe);
    fs::write(
        &w_cfg_path,
        format!(
            r#"
name = "w1"
tenant = "t1"
coordinator_url = "{coord_url}"
bind = "127.0.0.1:{w_port}"
data_dir = "{}"
heartbeat_interval_secs = 1
"#,
            tmp.path().join("w1-sub").display()
        ),
    )
    .unwrap();
    let mut w_child = Command::new(relevo_bin())
        .args(["worker", "--config", w_cfg_path.to_str().unwrap()])
        .env("RELEVO_WORKER_TOKEN", "w1-secret")
        // What systemd hands a service with LoadCredential= and Type=notify.
        .env(
            "CREDENTIALS_DIRECTORY",
            "/run/credentials/relevo-worker@t1.service",
        )
        .env("NOTIFY_SOCKET", "/run/systemd/notify")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();

    // Wait for worker subprocess /health.
    for _ in 0..30 {
        if http
            .get(format!("http://127.0.0.1:{w_port}/health"))
            .send()
            .await
            .is_ok()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    tokio::time::sleep(Duration::from_millis(200)).await;

    let workdir = tmp.path().join("proj");
    fs::create_dir_all(&workdir).unwrap();

    let env_check = Command::new(relevo_bin())
        .args([
            "run",
            "--dir",
            workdir.to_str().unwrap(),
            "--",
            "sh",
            "-c",
            "echo TOKEN=${RELEVO_WORKER_TOKEN:-clean} CREDS=${CREDENTIALS_DIRECTORY:-clean} NOTIFY=${NOTIFY_SOCKET:-clean}",
        ])
        .env("RELEVO_COORDINATOR_URL", &coord_url)
        .env("RELEVO_TOKEN", "tok1")
        .env("RELEVO_CLIENT_WORKER", "client")
        .env("RELEVO_WHERE", "w1")
        .output()
        .await
        .unwrap();
    assert!(env_check.status.success());
    let env_out = String::from_utf8_lossy(&env_check.stdout);
    assert!(
        env_out.contains("TOKEN=clean CREDS=clean NOTIFY=clean"),
        "worker secrets or systemd handles leaked into the job env: stdout={env_out}"
    );

    // 3. SIGTERM cancellation of `relevo run` stops the remote job promptly.
    let marker = tmp.path().join("should_not_finish");
    let mut run_child = Command::new(relevo_bin())
        .args([
            "run",
            "--dir",
            workdir.to_str().unwrap(),
            "--",
            "sh",
            "-c",
            &format!("echo STARTED; sleep 20; touch {}", marker.display()),
        ])
        .env("RELEVO_COORDINATOR_URL", &coord_url)
        .env("RELEVO_TOKEN", "tok1")
        .env("RELEVO_CLIENT_WORKER", "client")
        .env("RELEVO_WHERE", "w1")
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    tokio::time::sleep(Duration::from_millis(600)).await;
    let rpid = run_child.id().unwrap() as libc::pid_t;
    unsafe {
        libc::kill(rpid, libc::SIGTERM);
    }
    let t0 = Instant::now();
    let status = tokio::time::timeout(Duration::from_secs(5), run_child.wait())
        .await
        .expect("relevo run should exit promptly on SIGTERM")
        .unwrap();
    // relevo dies of the SIGTERM once it has cleaned up.
    assert_eq!(
        std::os::unix::process::ExitStatusExt::signal(&status),
        Some(libc::SIGTERM)
    );
    assert!(t0.elapsed() < Duration::from_secs(4));
    assert!(!marker.exists());

    // 4. Worker dying mid-run: start a remote job, kill worker subprocess mid-run, verify client exits non-zero.
    let mid_child = Command::new(relevo_bin())
        .args([
            "run",
            "--dir",
            workdir.to_str().unwrap(),
            "--",
            "sh",
            "-c",
            "echo MID_START; sleep 10",
        ])
        .env("RELEVO_COORDINATOR_URL", &coord_url)
        .env("RELEVO_TOKEN", "tok1")
        .env("RELEVO_CLIENT_WORKER", "client")
        .env("RELEVO_WHERE", "w1")
        .env("RELEVO_STREAM_IDLE_TIMEOUT_SECS", "5")
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    tokio::time::sleep(Duration::from_millis(600)).await;
    let _ = w_child.kill().await;
    let mid_out = tokio::time::timeout(Duration::from_secs(35), mid_child.wait_with_output())
        .await
        .expect("client must not hang forever when worker dies mid-run")
        .unwrap();
    assert!(!mid_out.status.success());

    // 5. Read timeout against a silent half-open TCP server: `relevo status` fails promptly.
    let silent = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let silent_addr = silent.local_addr().unwrap();
    let _silent_task = tokio::spawn(async move {
        if let Ok((mut sock, _)) = silent.accept().await {
            let _ = sock.flush().await;
            tokio::time::sleep(Duration::from_secs(30)).await;
        }
    });
    let t_start = Instant::now();
    let timed_out = Command::new(relevo_bin())
        .args(["status"])
        .env("RELEVO_COORDINATOR_URL", format!("http://{silent_addr}"))
        .env("RELEVO_TOKEN", "tok1")
        .env("RELEVO_REQUEST_TIMEOUT_SECS", "2")
        .env("RELEVO_CONNECT_TIMEOUT_SECS", "2")
        .output()
        .await
        .unwrap();
    assert!(!timed_out.status.success());
    assert!(
        t_start.elapsed() < Duration::from_secs(8),
        "request hung without timeout: {:?}",
        t_start.elapsed()
    );
}

/// Coverage: Gradle WITH live daemon (not `--no-daemon`), Gradle 8.13, Gradle 9.1.0,
/// included builds (`--include-build`), dry-run `-m` forwarding, and realistic warm-daemon peak MB.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gradle_daemon_peak_memory_included_build_and_versions_8_13_and_9_1() {
    let tmp = tempfile::tempdir().unwrap();
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/gradle-sample");

    let shared_wrapper = shared_gradle_user_home_for_wrapper().join("wrapper");
    let init_out = Command::new(relevo_bin())
        .arg("gradle-init")
        .output()
        .await
        .unwrap();
    assert!(init_out.status.success());

    let tenant_tok = "daemon-tenant";
    let worker_tok = "daemon-worker";
    let coord_cfg = CoordinatorConfig {
        db_path: tmp.path().join("coord.db"),
        policy: PlacementPolicy::Fastest,
        tenants: vec![TenantConfig {
            name: "dev".to_string(),
            token_hash: hash_token(tenant_tok),
            client_token_hashes: Vec::new(),
            clients: Vec::new(),
            client_uid: None,
        }],
        workers: vec![CoordinatorWorkerConfig {
            name: "remote-daemon".to_string(),
            tenant: "dev".to_string(),
            token_hash: hash_token(worker_tok),
            speed: 0.4,
            max_jobs: 2,
            priority: 10,
            last_resort: false,
            kinds: vec!["gradle".to_string()],
            max_job_mb: None,
            machine: None,
            url: None,
            client_url: None,
        }],
        ..Default::default()
    };
    let c_state = CoordinatorState::new(
        coord_cfg,
        Store::open(&tmp.path().join("coord.db")).unwrap(),
    )
    .unwrap();
    let (c_addr, _) = start_server_with_state(c_state, "127.0.0.1:0")
        .await
        .unwrap();
    let coord_url = format!("http://{c_addr}");

    let client_gh = tmp.path().join("client-gh");
    fs::create_dir_all(client_gh.join("init.d")).unwrap();
    fs::write(client_gh.join("init.d/relevo.gradle"), &init_out.stdout).unwrap();
    let remote_gh = tmp.path().join("remote-gh");
    fs::create_dir_all(&remote_gh).unwrap();
    if shared_wrapper.exists() {
        #[cfg(unix)]
        {
            let _ = std::os::unix::fs::symlink(&shared_wrapper, client_gh.join("wrapper"));
            let _ = std::os::unix::fs::symlink(&shared_wrapper, remote_gh.join("wrapper"));
        }
    }

    let mut worker_env = HashMap::new();
    worker_env.insert("RELEVO_WORKER_MARKER".to_string(), "daemon-box".to_string());
    worker_env.insert(
        "GRADLE_USER_HOME".to_string(),
        remote_gh.to_string_lossy().into_owned(),
    );
    let (w_addr, w_state, _) = worker::start_server(WorkerConfig {
        name: "remote-daemon".to_string(),
        tenant: "dev".to_string(),
        coordinator_url: coord_url.clone(),
        token: worker_tok.to_string(),
        bind: "127.0.0.1:0".to_string(),
        data_dir: tmp.path().join("wdata"),
        job_env: worker_env,
        ..Default::default()
    })
    .await
    .unwrap();
    w_state
        .send_heartbeat(&format!("http://{w_addr}"))
        .await
        .unwrap();

    // 1. Test Gradle 8.13 WITH LIVE DAEMON (cold run + warm daemon run) + included build + `-m` dry run!
    let proj_813 = tmp.path().join("proj-813");
    copy_dir_recursive(&fixture, &proj_813);
    let props_813 = proj_813.join("gradle/wrapper/gradle-wrapper.properties");
    fs::write(
        &props_813,
        fs::read_to_string(&props_813)
            .unwrap()
            .replace("gradle-8.14.2-bin.zip", "gradle-8.13-bin.zip"),
    )
    .unwrap();
    // Add an included build (`inc-lib/`).
    fs::create_dir_all(proj_813.join("inc-lib")).unwrap();
    fs::write(
        proj_813.join("inc-lib/settings.gradle"),
        "rootProject.name = 'inc-lib'\n",
    )
    .unwrap();
    fs::write(
        proj_813.join("inc-lib/build.gradle"),
        "tasks.register('incCheck') { doLast { println('INCLUDED_BUILD_OK') } }\n",
    )
    .unwrap();

    // Cold daemon run + Warm daemon run (NO --no-daemon!).
    for run_idx in 1..=2 {
        let out = Command::new("./gradlew")
            .args([
                "produceArtifact",
                "--include-build",
                "inc-lib",
                "--rerun-tasks",
                "--configuration-cache",
            ])
            .current_dir(&proj_813)
            .env("GRADLE_USER_HOME", &client_gh)
            .env("RELEVO_BIN", relevo_bin())
            .env("RELEVO_COORDINATOR_URL", &coord_url)
            .env("RELEVO_TOKEN", tenant_tok)
            .env("RELEVO_CLIENT_WORKER", "dev-laptop")
            .output()
            .await
            .unwrap();
        assert!(
            out.status.success(),
            "Gradle 8.13 daemon run #{run_idx} failed:\nstdout={}\nstderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(
            String::from_utf8_lossy(&out.stdout)
                .contains("PRODUCED: marker=daemon-box;src=hello-gradle")
        );
    }

    // Verify `-m` dry-run is forwarded and does NOT execute produceArtifact!
    let dry = Command::new("./gradlew")
        .args(["produceArtifact", "-m"])
        .current_dir(&proj_813)
        .env("GRADLE_USER_HOME", &client_gh)
        .env("RELEVO_BIN", relevo_bin())
        .env("RELEVO_COORDINATOR_URL", &coord_url)
        .env("RELEVO_TOKEN", tenant_tok)
        .env("RELEVO_CLIENT_WORKER", "dev-laptop")
        .output()
        .await
        .unwrap();
    let dry_out = String::from_utf8_lossy(&dry.stdout);
    assert!(dry.status.success(), "dry run failed: {dry_out}");
    assert!(
        dry_out.contains("SKIPPED") && !dry_out.contains("PRODUCED:"),
        "Finding #14: -m dry-run actually built remotely!\nstdout={dry_out}"
    );

    // Stop test daemons cleanly so they do not linger after the test.
    for gh in [&client_gh, &remote_gh] {
        let _ = Command::new("./gradlew")
            .arg("--stop")
            .current_dir(&proj_813)
            .env("GRADLE_USER_HOME", gh)
            .env("RELEVO_DISABLE", "1")
            .output()
            .await;
    }

    // Verify Finding #1: BOTH cold and warm daemon runs reported realistic peak memory (>= 40 MB),
    // NOT 2 MB launcher-only!
    let http = reqwest::Client::new();
    let hist: PlacementsHistoryResponse = http
        .get(format!("{coord_url}/v1/placements?days=7"))
        .bearer_auth(tenant_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let daemon_runs: Vec<_> = hist
        .placements
        .iter()
        .filter(|p| p.chosen_worker == "remote-daemon" && p.status == "finished")
        .collect();
    assert!(daemon_runs.len() >= 2);
    for p in &daemon_runs {
        let peak = p.actual_peak_mb.unwrap_or(0);
        assert!(
            peak >= 40,
            "Finding #1: warm/cold Gradle daemon run reported unrealistically low peak {} MB!",
            peak
        );
    }

    // 2. Test Gradle 9.1.0 with --configuration-cache!
    let proj_91 = tmp.path().join("proj-91");
    copy_dir_recursive(&fixture, &proj_91);
    let props_91 = proj_91.join("gradle/wrapper/gradle-wrapper.properties");
    fs::write(
        &props_91,
        fs::read_to_string(&props_91)
            .unwrap()
            .replace("gradle-8.14.2-bin.zip", "gradle-9.1.0-bin.zip"),
    )
    .unwrap();
    let out_91 = Command::new("./gradlew")
        .args(["produceArtifact", "--configuration-cache", "--no-daemon"])
        .current_dir(&proj_91)
        .env("GRADLE_USER_HOME", &client_gh)
        .env("RELEVO_BIN", relevo_bin())
        .env("RELEVO_COORDINATOR_URL", &coord_url)
        .env("RELEVO_TOKEN", tenant_tok)
        .env("RELEVO_CLIENT_WORKER", "dev-laptop")
        .output()
        .await
        .unwrap();
    assert!(
        out_91.status.success()
            && String::from_utf8_lossy(&out_91.stdout)
                .contains("PRODUCED: marker=daemon-box;src=hello-gradle"),
        "Gradle 9.1.0 failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&out_91.stdout),
        String::from_utf8_lossy(&out_91.stderr)
    );
}
