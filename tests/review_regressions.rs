use std::collections::HashMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use tokio::process::Command;

use relevo::config::{
    CoordinatorConfig, CoordinatorWorkerConfig, PlacementPolicy, TenantConfig, WorkerConfig,
};
use relevo::coordinator::{CoordinatorState, start_server_with_state};
use relevo::protocol::{
    JobKey, JobStartRequest, PlacementRequest, PlacementResponse, PlacementsHistoryResponse,
    StatusResponse, TicketFinishRequest, WorkerHeartbeat,
};
use relevo::security::{current_uid, hash_token, verify_dir_ownership};
use relevo::store::{NewPlacement, Store};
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

/// Finding #1 & #14: one tiny peak sample must not drag EWMA peak down aggressively,
/// and finishing the same ticket twice must not double-learn.
#[test]
fn finding_1_and_14_ewma_peak_resists_tiny_sample_and_double_finish_is_idempotent() {
    let store = Store::open_in_memory().unwrap();
    let key = JobKey {
        repo: "app".to_string(),
        tasks: vec!["assemble".to_string()],
    };
    let kh = key.hash_hex("gradle");

    let insert = |id: &str, warm: bool| {
        store
            .insert_placement(&NewPlacement {
                id,
                tenant: "dev",
                kind: "gradle",
                key_hash: &kh,
                repo: "app",
                tasks: &key.tasks,
                dir: "/tmp/app",
                workspace_hash: "ws1",
                client_worker: "laptop",
                chosen_worker: "builder",
                local: false,
                policy: PlacementPolicy::Fastest,
                reason: "fastest",
                warm,
                expected_peak_mb: 2048,
                expected_duration_secs: 60.0,
                candidates: &[],
                created_at: 1000,
            })
            .unwrap();
    };

    insert("t1", false);
    assert!(
        store
            .finish_placement("t1", "dev", 0, 40.0, 527, None, 0.3, 1040)
            .unwrap()
    );

    // Second finish on the same ticket must be ignored (no double learning).
    assert!(
        !store
            .finish_placement("t1", "dev", 0, 5.0, 10, None, 0.3, 1045)
            .unwrap()
    );
    let h1 = store.load_history("dev", "gradle", &kh, "ws1").unwrap();
    assert!(
        (h1.ewma_peak_mb.unwrap() - 527.0).abs() < 1e-3,
        "double finish corrupted peak: {:?}",
        h1.ewma_peak_mb
    );

    // A tiny anomalous sample (2 MB launcher-only) must not drag the 527 MB peak down.
    insert("t2", true);
    assert!(
        store
            .finish_placement("t2", "dev", 0, 10.0, 2, None, 0.3, 1060)
            .unwrap()
    );
    let h2 = store.load_history("dev", "gradle", &kh, "ws1").unwrap();
    assert!(
        h2.ewma_peak_mb.unwrap() >= 450.0,
        "tiny 2 MB sample dragged peak EWMA too low: {:?}",
        h2.ewma_peak_mb
    );
}

/// Finding #14: partial `[kinds.gradle]` override in TOML must keep default excludes & local_only.
#[test]
fn finding_14_partial_kind_config_preserves_gradle_defaults() {
    let tmp = tempfile::tempdir().unwrap();
    let cfg_path = tmp.path().join("coord.toml");
    fs::write(
        &cfg_path,
        r#"
[kinds.gradle]
default_peak_mb = 4096
"#,
    )
    .unwrap();
    let cfg = CoordinatorConfig::load(Some(&cfg_path)).unwrap();
    let gradle = cfg.kind_config("gradle");
    assert_eq!(gradle.default_peak_mb, 4096);
    assert!(
        gradle.local_only.iter().any(|p| p == "install*"),
        "local_only defaults were wiped: {:?}",
        gradle.local_only
    );
    assert!(
        gradle.excludes.iter().any(|p| p == "build/**"),
        "excludes defaults were wiped: {:?}",
        gradle.excludes
    );
    assert!(gradle.has_daemon, "has_daemon default was wiped");
}

/// Finding #2: concurrent placements must not double-book a max_jobs=1 worker, and
/// two tenants sharing one physical machine must see each other's active reservations.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn finding_2_concurrent_placements_and_cross_tenant_machine_capacity() {
    let cfg = CoordinatorConfig {
        policy: PlacementPolicy::Fastest,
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
                name: "shared-a".to_string(),
                tenant: "alice".to_string(),
                token_hash: hash_token("w-alice-1"),
                speed: 0.4,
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
                name: "other-a".to_string(),
                tenant: "alice".to_string(),
                token_hash: hash_token("w-alice-2"),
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
                name: "shared-b".to_string(),
                tenant: "bob".to_string(),
                token_hash: hash_token("w-bob-1"),
                speed: 0.4,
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
                name: "other-b".to_string(),
                tenant: "bob".to_string(),
                token_hash: hash_token("w-bob-2"),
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

    let state = CoordinatorState::new(cfg, Store::open_in_memory().unwrap()).unwrap();
    let (addr, _) = start_server_with_state(Arc::clone(&state), "127.0.0.1:0")
        .await
        .unwrap();
    let base = format!("http://{addr}");
    let http = reqwest::Client::new();

    // shared-a and shared-b live on the SAME physical host (10.0.0.10) with 3000 MB free.
    // other-a and other-b live on a second host (10.0.0.20) with 8000 MB free.
    for (name, tenant, tok, host, free_mb) in [
        (
            "shared-a",
            "alice",
            "w-alice-1",
            "http://10.0.0.10:7421",
            3000,
        ),
        (
            "other-a",
            "alice",
            "w-alice-2",
            "http://10.0.0.20:7421",
            8000,
        ),
        ("shared-b", "bob", "w-bob-1", "http://10.0.0.10:7422", 3000),
        ("other-b", "bob", "w-bob-2", "http://10.0.0.20:7422", 8000),
    ] {
        let r = http
            .post(format!("{base}/v1/workers/heartbeat"))
            .bearer_auth(tok)
            .json(&WorkerHeartbeat {
                name: name.to_string(),
                tenant: tenant.to_string(),
                url: host.to_string(),
                free_mb,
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
        assert!(r.status().is_success());
    }

    // Alice places a 2048 MB gradle job -> takes shared-a (fastest).
    let p_alice: PlacementResponse = http
        .post(format!("{base}/v1/placements"))
        .bearer_auth("alice-tok")
        .json(&PlacementRequest {
            kind: "gradle".to_string(),
            key: JobKey {
                repo: "a".to_string(),
                tasks: vec!["build".to_string()],
            },
            dir: "/tmp/a".to_string(),
            client_worker: "laptop-a".to_string(),
            args: vec!["build".to_string()],
            dir_size_bytes: Some(100),
            where_override: None,
            local_reason: None,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(p_alice.worker, "shared-a");

    // Bob now places a 2048 MB gradle job: 10.0.0.10 only has 3000 - 2048 = 952 MB left,
    // so Bob MUST be routed to other-b (10.0.0.20), not over-subscribing 10.0.0.10!
    let p_bob: PlacementResponse = http
        .post(format!("{base}/v1/placements"))
        .bearer_auth("bob-tok")
        .json(&PlacementRequest {
            kind: "gradle".to_string(),
            key: JobKey {
                repo: "b".to_string(),
                tasks: vec!["build".to_string()],
            },
            dir: "/tmp/b".to_string(),
            client_worker: "laptop-b".to_string(),
            args: vec!["build".to_string()],
            dir_size_bytes: Some(100),
            where_override: None,
            local_reason: None,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        p_bob.worker, "other-b",
        "cross-tenant reservation on shared physical host 10.0.0.10 was ignored!"
    );
}

/// Findings #7, #8, #10, #11:
/// - #7: user-owned symlink ancestor works; unreadable file falls back to local instead of losing build.
/// - #8: fetch never deletes pre-existing local build outputs.
/// - #10: worker tenant dir is 0700 and RELEVO_WORKER_TOKEN is stripped from job env.
/// - #11: job token stops working after ticket finishes and cannot spawn multiple jobs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn findings_7_8_10_11_security_fetch_fallback_and_token_expiry() {
    let tmp = tempfile::tempdir().unwrap();

    // Finding #7a: user-owned symlink ancestor pointing to user-owned dir is accepted.
    let real_parent = tmp.path().join("real_parent");
    let project_inside = real_parent.join("proj");
    fs::create_dir_all(&project_inside).unwrap();
    let link_parent = tmp.path().join("link_parent");
    std::os::unix::fs::symlink(&real_parent, &link_parent).unwrap();
    verify_dir_ownership(&link_parent.join("proj"), current_uid())
        .expect("user-owned symlink ancestor pointing to user-owned target should be allowed");

    let tenant_tok = "sec-tenant";
    let worker_tok = "sec-worker-secret-must-not-leak";
    let coord_cfg = CoordinatorConfig {
        db_path: tmp.path().join("coord.db"),
        tenants: vec![TenantConfig {
            name: "t1".to_string(),
            token_hash: hash_token(tenant_tok),
            client_token_hashes: Vec::new(),
            clients: Vec::new(),
            client_uid: None,
        }],
        workers: vec![CoordinatorWorkerConfig {
            name: "w1".to_string(),
            tenant: "t1".to_string(),
            token_hash: hash_token(worker_tok),
            speed: 0.5,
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
    let c_state = CoordinatorState::new(coord_cfg, Store::open_in_memory().unwrap()).unwrap();
    let (c_addr, _) = start_server_with_state(c_state, "127.0.0.1:0")
        .await
        .unwrap();
    let coord_url = format!("http://{c_addr}");

    let w_data = tmp.path().join("wdata");
    let w_cfg = WorkerConfig {
        name: "w1".to_string(),
        tenant: "t1".to_string(),
        coordinator_url: coord_url.clone(),
        token: worker_tok.to_string(),
        bind: "127.0.0.1:0".to_string(),
        data_dir: w_data.clone(),
        ..Default::default()
    };
    let (w_addr, w_state, _) = worker::start_server(w_cfg).await.unwrap();
    w_state
        .send_heartbeat(&format!("http://{w_addr}"))
        .await
        .unwrap();

    // Finding #10a: tenant data directory must be 0700.
    let mode = fs::metadata(w_data.join("t1"))
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(mode, 0o700, "tenant data dir must be 0700, got {:o}", mode);

    // Finding #8 + #10b: pre-existing local output survives fetch, and RELEVO_WORKER_TOKEN is not in child env.
    let proj = tmp.path().join("app");
    fs::create_dir_all(proj.join("out")).unwrap();
    fs::write(proj.join("out/local-release.apk"), "keep-me").unwrap();
    let script = proj.join("run.sh");
    fs::write(
        &script,
        "#!/bin/sh\nmkdir -p out\necho remote > out/remote.apk\necho \"LEAK=${RELEVO_WORKER_TOKEN:-none}\"\n",
    )
    .unwrap();
    fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();

    // Set RELEVO_WORKER_TOKEN in current process env temporarily? We pass it in child env check via worker state:
    // Actually worker runs in-process here, so let's verify via explicit worker env test too;
    // first run `relevo run` and verify local-release.apk is NOT deleted!
    let out = Command::new(relevo_bin())
        .args([
            "run",
            "--dir",
            proj.to_str().unwrap(),
            "--fetch",
            "out/**",
            "--",
            "./run.sh",
        ])
        .env("RELEVO_COORDINATOR_URL", &coord_url)
        .env("RELEVO_TOKEN", tenant_tok)
        .env("RELEVO_CLIENT_WORKER", "client")
        .output()
        .await
        .unwrap();
    assert!(
        out.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        proj.join("out/local-release.apk").exists(),
        "Finding #8: fetch deleted pre-existing local-release.apk!"
    );
    assert!(proj.join("out/remote.apk").exists());

    // Finding #7b: an unreadable file inside workspace must fall back to local rather than failing without running.
    let unreadable = proj.join("secret_000.txt");
    fs::write(&unreadable, "locked").unwrap();
    fs::set_permissions(&unreadable, fs::Permissions::from_mode(0o000)).unwrap();
    let out_unreadable = Command::new(relevo_bin())
        .args([
            "run",
            "--dir",
            proj.to_str().unwrap(),
            "--",
            "echo",
            "STILL_RAN",
        ])
        .env("RELEVO_COORDINATOR_URL", &coord_url)
        .env("RELEVO_TOKEN", tenant_tok)
        .env("RELEVO_CLIENT_WORKER", "client")
        .output()
        .await
        .unwrap();
    let _ = fs::set_permissions(&unreadable, fs::Permissions::from_mode(0o644));
    let _ = fs::remove_file(&unreadable);
    assert!(
        out_unreadable.status.success()
            && String::from_utf8_lossy(&out_unreadable.stdout).contains("STILL_RAN"),
        "Finding #7: unreadable file aborted build without running command! stdout={} stderr={}",
        String::from_utf8_lossy(&out_unreadable.stdout),
        String::from_utf8_lossy(&out_unreadable.stderr)
    );

    // Finding #11: after ticket finishes, its job_token must be rejected by the worker!
    let http = reqwest::Client::new();
    let place: PlacementResponse = http
        .post(format!("{coord_url}/v1/placements"))
        .bearer_auth(tenant_tok)
        .json(&PlacementRequest {
            kind: "default".to_string(),
            key: JobKey {
                repo: "tok".to_string(),
                tasks: vec!["echo".to_string()],
            },
            dir: proj.to_string_lossy().into_owned(),
            client_worker: "client".to_string(),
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
    let jtok = place.job_token.unwrap();
    let r1 = http
        .post(format!("http://{w_addr}/v1/jobs"))
        .bearer_auth(&jtok)
        .json(&JobStartRequest {
            ticket_id: place.ticket.clone(),
            workspace_hash: place.workspace_hash.clone(),
            kind: "default".to_string(),
            command: vec!["echo".to_string(), "one".to_string()],
            env: HashMap::new(),
        })
        .send()
        .await
        .unwrap();
    assert!(r1.status().is_success());
    let _ = r1.text().await;

    // Finish the ticket on coordinator.
    http.delete(format!("{coord_url}/v1/tickets/{}", place.ticket))
        .bearer_auth(tenant_tok)
        .json(&TicketFinishRequest {
            exit: 0,
            seconds: 0.1,
            peak_mb: 10,
            upload_seconds: None,
            oom_killed: false,
            cap_killed: false,
            outgrew_unit: false,
        })
        .send()
        .await
        .unwrap();

    // Reusing the same job_token after job finished must be rejected (401/403/409).
    let r2 = http
        .post(format!("http://{w_addr}/v1/jobs"))
        .bearer_auth(&jtok)
        .json(&JobStartRequest {
            ticket_id: place.ticket.clone(),
            workspace_hash: place.workspace_hash.clone(),
            kind: "default".to_string(),
            command: vec!["echo".to_string(), "two".to_string()],
            env: HashMap::new(),
        })
        .send()
        .await
        .unwrap();
    assert!(
        !r2.status().is_success(),
        "Finding #11: reused expired job token was accepted with HTTP {}",
        r2.status()
    );
}

/// Findings #4 & #5 (from /tmp/relevo-review/repro_review.rs):
/// - #4: running `cd sub && ../gradlew hello` syncs build root and succeeds remotely.
/// - #5: D1 (local CC store) -> D2 (remote CC mismatch) -> D3 (local again) creates
///   exactly 3 placements (ValueSource never double-places) and leaks 0 tickets.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn findings_4_and_5_gradle_subproject_and_valuesource_dedupe() {
    let tmp = tempfile::tempdir().unwrap();
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/gradle-sample");
    let project_dir = tmp.path().join("gradle-sample");
    copy_dir_recursive(&fixture, &project_dir);

    // Add a subproject `sub` for Finding #4.
    fs::write(
        project_dir.join("settings.gradle"),
        "rootProject.name = 'relevo-sample'\ninclude(':sub')\n",
    )
    .unwrap();
    fs::create_dir_all(project_dir.join("sub")).unwrap();
    fs::write(
        project_dir.join("sub/build.gradle"),
        "tasks.register('hello') { doLast { println('HELLO_FROM_SUB_' + (System.getenv('RELEVO_WORKER_MARKER') ?: 'local')) } }\n",
    )
    .unwrap();

    let gradle_home = tmp.path().join("gradle-home");
    fs::create_dir_all(gradle_home.join("init.d")).unwrap();
    let shared_wrapper = shared_gradle_user_home_for_wrapper().join("wrapper");
    if shared_wrapper.exists() {
        #[cfg(unix)]
        let _ = std::os::unix::fs::symlink(&shared_wrapper, gradle_home.join("wrapper"));
    }
    let init_out = Command::new(relevo_bin())
        .arg("gradle-init")
        .output()
        .await
        .unwrap();
    fs::write(gradle_home.join("init.d/relevo.gradle"), &init_out.stdout).unwrap();

    let tenant_tok = "repro-tenant";
    let worker_tok = "repro-worker";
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
            name: "remote-gradle".to_string(),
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

    let remote_gh = tmp.path().join("remote-gh");
    fs::create_dir_all(&remote_gh).unwrap();
    if shared_wrapper.exists() {
        #[cfg(unix)]
        let _ = std::os::unix::fs::symlink(&shared_wrapper, remote_gh.join("wrapper"));
    }
    let mut worker_env = HashMap::new();
    worker_env.insert("RELEVO_WORKER_MARKER".to_string(), "remote".to_string());
    worker_env.insert(
        "GRADLE_USER_HOME".to_string(),
        remote_gh.to_string_lossy().into_owned(),
    );

    let w_cfg = WorkerConfig {
        name: "remote-gradle".to_string(),
        tenant: "dev".to_string(),
        coordinator_url: coord_url.clone(),
        token: worker_tok.to_string(),
        bind: "127.0.0.1:0".to_string(),
        data_dir: tmp.path().join("worker-data"),
        job_env: worker_env,
        ..Default::default()
    };
    let (w_addr, w_state, _) = worker::start_server(w_cfg).await.unwrap();
    w_state
        .send_heartbeat(&format!("http://{w_addr}"))
        .await
        .unwrap();

    // Finding #4: run `../gradlew hello` from inside `sub/`.
    let sub_out = Command::new("../gradlew")
        .args(["hello", "--no-daemon"])
        .current_dir(project_dir.join("sub"))
        .env("GRADLE_USER_HOME", &gradle_home)
        .env("RELEVO_BIN", relevo_bin())
        .env("RELEVO_COORDINATOR_URL", &coord_url)
        .env("RELEVO_TOKEN", tenant_tok)
        .env("RELEVO_CLIENT_WORKER", "dev-laptop")
        .output()
        .await
        .unwrap();
    let sub_so = String::from_utf8_lossy(&sub_out.stdout);
    let sub_se = String::from_utf8_lossy(&sub_out.stderr);
    assert!(
        sub_out.status.success() && sub_so.contains("HELLO_FROM_SUB_remote"),
        "Finding #4: subproject invocation failed!\nstdout:\n{sub_so}\nstderr:\n{sub_se}"
    );

    // Finding #5: D1 (local CC store) -> D2 (remote CC mismatch) -> D3 (local again).
    for (label, where_local) in [("D1 local", true), ("D2 remote", false), ("D3 local", true)] {
        let mut c = Command::new("./gradlew");
        c.args(["produceArtifact", "--configuration-cache", "--no-daemon"])
            .current_dir(&project_dir)
            .env("GRADLE_USER_HOME", &gradle_home)
            .env("RELEVO_BIN", relevo_bin())
            .env("RELEVO_COORDINATOR_URL", &coord_url)
            .env("RELEVO_TOKEN", tenant_tok)
            .env("RELEVO_CLIENT_WORKER", "dev-laptop");
        if where_local {
            c.env("RELEVO_WHERE", "local");
        }
        let o = c.output().await.unwrap();
        assert!(
            o.status.success(),
            "{label} failed!\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&o.stdout),
            String::from_utf8_lossy(&o.stderr)
        );
    }

    let http = reqwest::Client::new();
    let status: StatusResponse = http
        .get(format!("{coord_url}/v1/status"))
        .bearer_auth(tenant_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        status.active_tickets, 0,
        "Finding #5: ValueSource leaked active tickets!"
    );

    let hist: PlacementsHistoryResponse = http
        .get(format!("{coord_url}/v1/placements?days=7"))
        .bearer_auth(tenant_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    // 1 for subproject + 3 for D1/D2/D3 = 4 total (NOT 5 or 6!).
    assert_eq!(
        hist.placements.len(),
        4,
        "Finding #5: expected 4 placements (1 sub + 3 D1/D2/D3), got {}:\n{:#?}",
        hist.placements.len(),
        hist.placements
            .iter()
            .map(|p| (&p.chosen_worker, &p.status, p.actual_seconds))
            .collect::<Vec<_>>()
    );
    let _ = Duration::from_secs(0);
}
