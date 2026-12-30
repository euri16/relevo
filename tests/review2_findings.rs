//! Regression tests for the findings of the second review.

use std::fs;

/// A file left (by a killed client) or planted (by another user in a shared allowed
/// root) under a name a fetch could pick for its temporary file never fails the fetch.
#[test]
fn taken_temp_names_never_fail_a_fetch() {
    let src = tempfile::tempdir().unwrap();
    fs::create_dir_all(src.path().join("build/outputs")).unwrap();
    fs::write(src.path().join("build/outputs/app.apk"), b"new apk").unwrap();
    let archive =
        relevo::sync::pack_zstd_tar(src.path(), &["build/outputs/app.apk".to_string()]).unwrap();

    let dest = tempfile::tempdir().unwrap();
    let out = dest.path().join("build/outputs");
    fs::create_dir_all(&out).unwrap();
    let pid = std::process::id();
    for n in 0..2000u64 {
        fs::write(out.join(format!(".relevo-part-{pid}-{n}")), b"").unwrap();
    }
    let res = relevo::sync::unpack_zstd_tar_reader(dest.path(), archive.as_slice());
    assert!(
        res.is_ok(),
        "fetch failed because a temp name was taken: {:#}",
        res.unwrap_err()
    );
}

/// Ctrl-C or SIGTERM during a fetch stops the download, removes the temporary file being
/// written and exits 130 or 143, leaving the output as it was.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sigterm_during_a_fetch_removes_its_temporary_file() {
    use relevo::config::{CoordinatorConfig, CoordinatorWorkerConfig, TenantConfig, WorkerConfig};
    use relevo::coordinator::{CoordinatorState, start_server_with_state};
    use relevo::protocol::{FetchManifestResponse, JobStreamEvent, ManifestResponse};
    use relevo::security::hash_token;
    use relevo::store::Store;
    use std::time::Duration;

    let tmp = tempfile::tempdir().unwrap();
    let coord_cfg = CoordinatorConfig {
        db_path: tmp.path().join("coord.db"),
        tenants: vec![TenantConfig {
            name: "team".to_string(),
            token_hash: hash_token("t-secret"),
            client_token_hashes: Vec::new(),
            clients: Vec::new(),
            client_uid: None,
        }],
        workers: vec![CoordinatorWorkerConfig {
            name: "slow".to_string(),
            tenant: "team".to_string(),
            token_hash: hash_token("w-slow"),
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

    // A worker whose job succeeds and whose fetch sends half of a large output, then
    // stalls. A real worker sends its heartbeats with the fake one's address.
    let src = tempfile::tempdir().unwrap();
    fs::create_dir_all(src.path().join("out")).unwrap();
    let mut data = Vec::with_capacity(8 << 20);
    let mut x: u64 = 0x2545_F491_4F6C_DD1D;
    while data.len() < (8 << 20) {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        data.extend_from_slice(&x.to_le_bytes());
    }
    fs::write(src.path().join("out/big.bin"), &data).unwrap();
    let archive = relevo::sync::pack_zstd_tar(src.path(), &["out/big.bin".to_string()]).unwrap();
    let half = bytes::Bytes::from(archive[..archive.len() / 2].to_vec());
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
                        job_id: "ok".to_string(),
                    },
                    JobStreamEvent::Exit {
                        seq: 1,
                        code: 0,
                        seconds: 1.0,
                        peak_mb: 10,
                        oom_killed: false,
                        cap_killed: false,
                        memory_cap_mb: None,
                        evicted: false,
                    },
                ]
                .iter()
                .map(|e| serde_json::to_string(e).unwrap() + "\n")
                .collect::<String>()
            }),
        )
        .route(
            "/v1/workspaces/{hash}/fetch-manifest",
            axum::routing::post(|| async {
                axum::Json(FetchManifestResponse {
                    needed: vec!["out/big.bin".to_string()],
                    deleted: Vec::new(),
                })
            }),
        )
        .route(
            "/v1/workspaces/{hash}/fetch-download",
            axum::routing::post(move || {
                let half = half.clone();
                async move {
                    let first =
                        futures_util::stream::once(async move { Ok::<_, std::io::Error>(half) });
                    axum::body::Body::from_stream(futures_util::StreamExt::chain(
                        first,
                        futures_util::stream::pending(),
                    ))
                }
            }),
        );
    let fake_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let fake_url = format!("http://{}", fake_listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(fake_listener, fake).await });
    let w_cfg = WorkerConfig {
        name: "slow".to_string(),
        tenant: "team".to_string(),
        coordinator_url: coord_url.clone(),
        token: "w-slow".to_string(),
        bind: "127.0.0.1:0".to_string(),
        advertise_url: Some(fake_url.clone()),
        data_dir: tmp.path().join("w"),
        ..Default::default()
    };
    let (_, w_state, _) = relevo::worker::start_server(w_cfg).await.unwrap();
    w_state.send_heartbeat(&fake_url).await.unwrap();

    let workdir = tmp.path().join("proj");
    let out = workdir.join("out");
    fs::create_dir_all(&out).unwrap();
    fs::write(out.join("big.bin"), "previous").unwrap();
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_relevo"))
        .args([
            "run",
            "--dir",
            workdir.to_str().unwrap(),
            "--where",
            "slow",
            "--fetch",
            "out/**",
            "--",
            "true",
        ])
        .env("RELEVO_COORDINATOR_URL", &coord_url)
        .env("RELEVO_TOKEN", "t-secret")
        .env("RELEVO_CLIENT_WORKER", "laptop")
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let parts = || -> Vec<String> {
        fs::read_dir(&out)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|n| n.starts_with(relevo::sync::PART_PREFIX))
            .collect()
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while parts().is_empty() {
        assert!(
            std::time::Instant::now() < deadline,
            "the fetch never started writing"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // SAFETY: plain kill(2) on the child's pid.
    unsafe { libc::kill(child.id().unwrap() as libc::pid_t, libc::SIGTERM) };
    let status = tokio::time::timeout(Duration::from_secs(20), child.wait())
        .await
        .expect("the client exits after SIGTERM")
        .unwrap();
    let mut stderr = String::new();
    tokio::io::AsyncReadExt::read_to_string(&mut child.stderr.take().unwrap(), &mut stderr)
        .await
        .unwrap();
    // relevo dies of the SIGTERM once it has cleaned up.
    assert_eq!(
        std::os::unix::process::ExitStatusExt::signal(&status),
        Some(libc::SIGTERM),
        "stderr={stderr}"
    );
    assert!(stderr.contains("interrupted by SIGTERM"), "{stderr}");
    assert!(parts().is_empty(), "left behind: {:?}", parts());
    assert_eq!(fs::read_to_string(out.join("big.bin")).unwrap(), "previous");
}

/// A symlinked directory flipped between a target inside the allowed roots and one
/// outside them while a fetch writes through it never lets a write land outside.
#[cfg(unix)]
#[test]
fn a_link_swapped_during_a_fetch_never_redirects_a_write() {
    use std::os::unix::fs::symlink;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    let tmp = tempfile::tempdir().unwrap();
    let ws = tmp.path().join("ws");
    let shared = tmp.path().join("shared");
    let outside = tmp.path().join("outside");
    for d in [&ws, &shared.join("out"), &outside.join("out")] {
        fs::create_dir_all(d).unwrap();
    }
    symlink(shared.join("out"), ws.join("out")).unwrap();
    let policy = relevo::sync::LinkPolicy::new(std::slice::from_ref(&shared));

    let src = tempfile::tempdir().unwrap();
    fs::create_dir_all(src.path().join("out")).unwrap();
    fs::write(src.path().join("out/f.txt"), "fetched").unwrap();
    let archive = relevo::sync::pack_zstd_tar(src.path(), &["out/f.txt".to_string()]).unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let flipper = {
        let stop = Arc::clone(&stop);
        let (ws, shared, outside) = (ws.clone(), shared.clone(), outside.clone());
        std::thread::spawn(move || {
            let mut out = true;
            while !stop.load(Ordering::Relaxed) {
                let target = if out { &outside } else { &shared };
                let next = ws.join("out.next");
                let _ = fs::remove_file(&next);
                symlink(target.join("out"), &next).unwrap();
                fs::rename(&next, ws.join("out")).unwrap();
                out = !out;
            }
        })
    };
    let mut written = 0;
    for _ in 0..3000 {
        if relevo::sync::unpack_zstd_tar_reader_with(&ws, archive.as_slice(), Some(&policy)).is_ok()
        {
            written += 1;
        }
        let escaped: Vec<_> = fs::read_dir(outside.join("out"))
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        if !escaped.is_empty() {
            stop.store(true, Ordering::Relaxed);
            panic!("a write landed outside the allowed roots: {escaped:?}");
        }
    }
    stop.store(true, Ordering::Relaxed);
    flipper.join().unwrap();
    assert!(written > 0, "no write went through the allowed target");
    assert_eq!(
        fs::read_to_string(shared.join("out/f.txt")).unwrap(),
        "fetched"
    );
}
