//! What keeps a machine from running out of memory: a job here waits for its turn and
//! does not run without one, a worker gives up a job when its machine needs the memory,
//! and a worker that fails, hangs or is paused gets no more jobs, whose work comes back
//! here one job at a time. The memory queue is a script, so no test fills any memory.

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Output;
use std::sync::Arc;
use std::time::{Duration, Instant};

use relevo::config::{CoordinatorConfig, CoordinatorWorkerConfig, TenantConfig, WorkerConfig};
use relevo::coordinator::{CoordinatorState, start_server_with_state};
use relevo::protocol::{
    JobStreamEvent, ManifestResponse, PlacementRecord, StatusResponse, WorkerHeartbeat,
};
use relevo::security::hash_token;
use relevo::store::Store;
use relevo::worker::{self, WorkerState};
use tokio::process::Command;

const TENANT_TOKEN: &str = "t-secret";
const ADMIN_TOKEN: &str = "a-secret";
/// What relevo exits with when a job got no memory turn (`runs::exit_code::NO_TURN`).
const NO_TURN: i32 = 75;

/// Files in `dir` steer it: `refuse` and `silent` answer an `acquire` with a refusal and
/// with "cannot say", `give-back` answers a `renew` by asking for the memory back. It has
/// room for one lease at a time and logs what it is asked.
const HOOK: &str = r#"#!/bin/sh
dir=DIR
echo "$*" >> $dir/log
case "$1" in
acquire)
    [ -e $dir/refuse ] && exit 1
    [ -e $dir/silent ] && exit 69
    tries=0
    until mkdir $dir/lease 2> /dev/null; do
        tries=$((tries + 1))
        [ $tries -gt $((${RELEVO_ADMISSION_WAIT:-0} * 10)) ] && exit 1
        sleep 0.1
    done
    echo lease
    ;;
renew) [ -e $dir/give-back ] && exit 75 ;;
release) rmdir $dir/lease 2> /dev/null ;;
esac
exit 0
"#;

/// A job that notes when it starts, and whether another one was running.
const JOB: &str = r#"
mkdir "$DIR/running" 2> /dev/null || echo overlap >> "$DIR/overlaps"
echo ran >> "$DIR/ran"
sleep 0.5
rmdir "$DIR/running" 2> /dev/null
exit 0
"#;

struct Setup {
    tmp: tempfile::TempDir,
    coord_url: String,
    _state: Arc<CoordinatorState>,
}

impl Setup {
    /// A coordinator that knows `box`, this machine's worker, and `node` on the machine
    /// `rack`. Neither runs yet.
    async fn new() -> Self {
        let tmp = tempfile::tempdir().unwrap();
        fs::create_dir_all(tmp.path().join("proj")).unwrap();
        fs::write(
            tmp.path().join("client.toml"),
            "require_local_turn = true\n[kinds.again]\nrerun_after_cap_kill = true\n",
        )
        .unwrap();
        let (state, coord_url) = coordinator(tmp.path()).await;
        Self {
            tmp,
            coord_url,
            _state: state,
        }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.tmp.path().join(name)
    }

    fn read(&self, name: &str) -> String {
        fs::read_to_string(self.path(name)).unwrap_or_default()
    }

    /// Start the worker `name` with a hook steered by the files of the folder `name`.
    async fn worker(&self, name: &str) -> Arc<WorkerState> {
        let dir = self.path(name);
        fs::create_dir_all(&dir).unwrap();
        let hook = dir.join("hook");
        fs::write(&hook, HOOK.replace("DIR", dir.to_str().unwrap())).unwrap();
        fs::set_permissions(&hook, fs::Permissions::from_mode(0o755)).unwrap();
        let cfg = WorkerConfig {
            name: name.to_string(),
            tenant: "team".to_string(),
            coordinator_url: self.coord_url.clone(),
            token: format!("w-{name}"),
            bind: "127.0.0.1:0".to_string(),
            data_dir: dir.join("data"),
            admission_hook: Some(hook.to_string_lossy().into_owned()),
            ..Default::default()
        };
        let (addr, state, _) = worker::start_server(cfg).await.unwrap();
        state
            .send_heartbeat(&format!("http://{addr}"))
            .await
            .unwrap();
        state
    }

    /// `node` as a server of the test's own.
    async fn fake_node(&self, app: axum::Router) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await });
        let beat = reqwest::Client::new()
            .post(format!("{}/v1/workers/heartbeat", self.coord_url))
            .bearer_auth("w-node")
            .json(&WorkerHeartbeat {
                name: "node".to_string(),
                tenant: "team".to_string(),
                url,
                free_mb: 8192,
                total_mb: 16384,
                cores: 8,
                load_1m: 0.1,
                max_jobs: 4,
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
    }

    /// `relevo <args>` on this machine. The variable `DIR` reaches only jobs that run here.
    fn relevo(&self, args: &[&str]) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_relevo"));
        cmd.args(args)
            .env("RELEVO_CONFIG", self.path("client.toml"))
            .env("RELEVO_COORDINATOR_URL", &self.coord_url)
            .env("RELEVO_TOKEN", TENANT_TOKEN)
            .env("RELEVO_ADMIN_TOKEN", ADMIN_TOKEN)
            .env("RELEVO_CLIENT_WORKER", "box")
            .env("RELEVO_ADMISSION_WAIT_SECS", "30")
            .env("RELEVO_REQUEST_TIMEOUT_SECS", "2")
            .env("RELEVO_CONNECT_TIMEOUT_SECS", "2")
            .env("RELEVO_STREAM_IDLE_TIMEOUT_SECS", "5")
            .env("RELEVO_STATE_DIR", self.path("state"))
            .env("DIR", self.tmp.path())
            .env_remove("RELEVO_WHERE")
            .env_remove("RELEVO_ACTIVE")
            .env_remove("RELEVO_ISOLATE_COMMAND")
            .stdin(std::process::Stdio::null())
            .kill_on_drop(true);
        cmd
    }

    /// `relevo run <options> -- sh -c <script>` in the project.
    fn run(&self, options: &[&str], script: &str) -> Command {
        let project = self.path("proj");
        let mut args = vec!["run", "--dir", project.to_str().unwrap()];
        args.extend_from_slice(options);
        args.extend_from_slice(&["--", "sh", "-c", script]);
        self.relevo(&args)
    }

    /// Run `n` of them at once.
    async fn run_together(&self, n: usize, options: &[&str], script: &str) -> Vec<Output> {
        let children: Vec<_> = (0..n)
            .map(|_| {
                self.run(options, script)
                    .stdout(std::process::Stdio::piped())
                    .stderr(std::process::Stdio::piped())
                    .spawn()
                    .unwrap()
            })
            .collect();
        let mut outs = Vec::new();
        for child in children {
            outs.push(child.wait_with_output().await.unwrap());
        }
        outs
    }

    /// The tenant's placements, oldest first.
    async fn placements(&self) -> Vec<PlacementRecord> {
        let status: StatusResponse = reqwest::Client::new()
            .get(format!("{}/v1/status", self.coord_url))
            .bearer_auth(TENANT_TOKEN)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        status.recent_placements.into_iter().rev().collect()
    }

    async fn health(&self) -> serde_json::Value {
        reqwest::get(format!("{}/health", self.coord_url))
            .await
            .unwrap()
            .json()
            .await
            .unwrap()
    }
}

async fn coordinator(dir: &Path) -> (Arc<CoordinatorState>, String) {
    let worker = |name: &str, priority, machine: Option<&str>| CoordinatorWorkerConfig {
        name: name.to_string(),
        tenant: "team".to_string(),
        token_hash: hash_token(&format!("w-{name}")),
        speed: 1.0,
        max_jobs: 8,
        priority,
        last_resort: name == "box",
        kinds: Vec::new(),
        max_job_mb: None,
        machine: machine.map(str::to_string),
        url: None,
        client_url: None,
    };
    let cfg = CoordinatorConfig {
        policy: relevo::config::PlacementPolicy::Priority,
        admin_token_hashes: vec![hash_token(ADMIN_TOKEN)],
        tenants: vec![TenantConfig {
            name: "team".to_string(),
            token_hash: hash_token(TENANT_TOKEN),
            client_token_hashes: Vec::new(),
            clients: Vec::new(),
            client_uid: None,
        }],
        workers: vec![worker("box", 1, None), worker("node", 10, Some("rack"))],
        ..Default::default()
    };
    let store = Store::open(&dir.join("coordinator.db")).unwrap();
    let state = CoordinatorState::new(cfg, store).unwrap();
    let (addr, _) = start_server_with_state(Arc::clone(&state), "127.0.0.1:0")
        .await
        .unwrap();
    (state, format!("http://{addr}"))
}

fn stderr(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).into_owned()
}

fn lines(text: &str) -> usize {
    text.lines().count()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn without_a_coordinator_jobs_run_here_one_at_a_time() {
    let mut s = Setup::new().await;
    // Nothing listens on the discard port.
    s.coord_url = "http://127.0.0.1:9".to_string();
    let outs = s.run_together(5, &[], JOB).await;
    for out in &outs {
        assert!(out.status.success(), "{}", stderr(out));
        assert!(stderr(out).contains("so this job runs alone"));
    }
    assert_eq!(lines(&s.read("ran")), 5);
    assert_eq!(s.read("overlaps"), "", "two jobs ran at once");

    // One that waited as long as it may gives up instead of joining the one that runs.
    let mut long = s.run(&[], "sleep 6").spawn().unwrap();
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let out = s
        .run(&[], JOB)
        .env("RELEVO_ADMISSION_WAIT_SECS", "1")
        .output()
        .await
        .unwrap();
    assert_eq!(out.status.code(), Some(NO_TURN), "{}", stderr(&out));
    assert_eq!(lines(&s.read("ran")), 5, "it must not run");
    long.kill().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_job_without_room_here_does_not_run() {
    let s = Setup::new().await;
    let _box = s.worker("box").await;

    // With turns for one job at a time, three at once run one after another.
    for out in s.run_together(3, &[], JOB).await {
        assert!(out.status.success(), "{}", stderr(&out));
    }
    assert_eq!(lines(&s.read("ran")), 3);
    assert_eq!(s.read("overlaps"), "");

    // Refused: it does not run, and its ticket holds nothing.
    fs::write(s.path("box/refuse"), "").unwrap();
    let out = s.run(&[], JOB).output().await.unwrap();
    assert_eq!(out.status.code(), Some(NO_TURN), "{}", stderr(&out));
    assert!(stderr(&out).contains("no room for this job"));
    assert_eq!(lines(&s.read("ran")), 3);
    assert_eq!(s.placements().await.last().unwrap().status, "cancelled");

    // A job inside another one uses the memory of the one around it.
    let inner = s.run(&[], JOB).env("RELEVO_ACTIVE", "1").output().await;
    let inner = inner.unwrap();
    assert!(inner.status.success(), "{}", stderr(&inner));
    assert_eq!(lines(&s.read("ran")), 4);

    // Without the setting it runs as it always did.
    fs::write(s.path("client.toml"), "").unwrap();
    let out = s.run(&[], JOB).output().await.unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(lines(&s.read("ran")), 5);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn when_the_memory_queue_does_not_answer_jobs_run_here_one_at_a_time() {
    let s = Setup::new().await;
    let _box = s.worker("box").await;
    fs::write(s.path("box/silent"), "").unwrap();
    for out in s.run_together(4, &[], JOB).await {
        assert!(out.status.success(), "{}", stderr(&out));
        assert!(stderr(&out).contains("so this job runs alone"));
    }
    assert_eq!(lines(&s.read("ran")), 4);
    assert_eq!(s.read("overlaps"), "", "two jobs ran at once");
}

/// Runs for a minute on the worker, where `DIR` is not set, and at once here.
const LONG_THERE: &str = r#"[ -n "$DIR" ] || exec sleep 60; echo here >> "$DIR/ran""#;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_machine_short_of_memory_gets_it_back_from_its_job() {
    let s = Setup::new().await;
    let _box = s.worker("box").await;
    let _node = s.worker("node").await;
    fs::write(s.path("node/give-back"), "").unwrap();

    // A kind that may run twice comes back here, with its turn.
    let started = Instant::now();
    let out = s
        .run(&["--kind", "again"], LONG_THERE)
        .output()
        .await
        .unwrap();
    let err = stderr(&out);
    assert!(out.status.success(), "{err}");
    assert!(err.contains("running on node"), "{err}");
    assert!(
        err.contains("its machine was running out of memory"),
        "{err}"
    );
    assert!(err.contains("running it again locally, once"), "{err}");
    assert_eq!(lines(&s.read("ran")), 1);
    assert!(started.elapsed() < Duration::from_secs(30));
    assert!(s.read("box/log").contains("acquire "), "it took no turn");
    assert!(!s.path("node/lease").exists(), "the lease is still held");

    let records = s.placements().await;
    assert_eq!(records.len(), 2);
    assert!(records[0].oom_killed && !records[0].cap_killed);
    assert!(records[1].local);

    // Any other ends there, and says why.
    let out = s.run(&[], LONG_THERE).output().await.unwrap();
    let err = stderr(&out);
    assert!(!out.status.success(), "{err}");
    assert!(err.contains("not running it again locally"), "{err}");
    assert_eq!(lines(&s.read("ran")), 1);

    // The machine was short of memory, the job was not wrong: it may go there again.
    fs::remove_file(s.path("node/give-back")).unwrap();
    let out = s
        .run(&["--kind", "again"], "[ -z \"$DIR\" ]")
        .output()
        .await
        .unwrap();
    assert!(stderr(&out).contains("running on node"), "{}", stderr(&out));
    assert!(out.status.success(), "{}", stderr(&out));
}

/// A worker that starts every job and then says nothing more, like a machine that hangs
/// behind a tunnel: it still accepts connections.
fn hanging_node() -> axum::Router {
    use axum::routing::{get, post};
    let started = || async {
        let line = serde_json::to_string(&JobStreamEvent::Started {
            job_id: "j".to_string(),
        });
        let first = futures_util::stream::iter([Ok::<_, std::io::Error>(line.unwrap() + "\n")]);
        let silence = futures_util::stream::pending();
        axum::body::Body::from_stream(futures_util::StreamExt::chain(first, silence))
    };
    axum::Router::new()
        .route(
            "/v1/workspaces/{hash}/manifest",
            post(|| async {
                axum::Json(ManifestResponse {
                    needed: Vec::new(),
                    deleted: 0,
                })
            }),
        )
        .route("/v1/jobs", post(started))
        .route(
            "/v1/jobs/{id}/follow",
            get(|| async { std::future::pending::<String>().await }),
        )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn jobs_of_a_machine_that_hangs_come_back_here_one_at_a_time() {
    let s = Setup::new().await;
    let _box = s.worker("box").await;
    s.fake_node(hanging_node()).await;

    let outs = s.run_together(3, &["--kind", "again"], JOB).await;
    for out in &outs {
        let err = stderr(out);
        assert!(out.status.success(), "{err}");
        assert!(err.contains("running on node"), "{err}");
        assert!(err.contains("node stopped answering after the job started"));
        assert!(err.contains("running it again locally, once"), "{err}");
    }
    assert_eq!(lines(&s.read("ran")), 3, "each runs here once");
    assert_eq!(s.read("overlaps"), "", "two jobs ran at once");
    assert_eq!(s.read("box/log").matches("acquire ").count(), 3);

    let records = s.placements().await;
    let there: Vec<_> = records.iter().filter(|r| !r.local).collect();
    assert_eq!(there.len(), 3);
    for r in there {
        assert_eq!(r.status, "failed");
        assert!(r.failure.as_deref().unwrap().contains("stopped answering"));
    }

    // Three in a row: it is out, and the next job does not even try it.
    assert_eq!(s.health().await["workers_failing"], 1);
    let out = s.run(&["--kind", "again"], JOB).output().await.unwrap();
    let err = stderr(&out);
    assert!(out.status.success(), "{err}");
    assert!(err.contains("running locally on box"), "{err}");
    assert!(!err.contains("running on node"), "{err}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_paused_machine_gets_no_job_until_it_is_resumed() {
    let mut s = Setup::new().await;
    let _box = s.worker("box").await;
    let _node = s.worker("node").await;
    let where_it_ran = async |s: &Setup, options: &[&str]| -> String {
        let out = s.run(options, "true").output().await.unwrap();
        let err = stderr(&out);
        assert!(out.status.success(), "{err}");
        let node = err.contains("[relevo] running on node");
        assert!(node || err.contains("running locally"), "{err}");
        if node { "node" } else { "box" }.to_string()
    };
    let admin = async |s: &Setup, args: &[&str]| -> Output {
        let args = [&["admin"], args].concat();
        s.relevo(&args).output().await.unwrap()
    };
    assert_eq!(where_it_ran(&s, &[]).await, "node");

    // By the name of its machine, for whoever has the administrator's token.
    let out = admin(&s, &["pause", "rack", "--reason", "away"]).await;
    assert!(out.status.success(), "{}", stderr(&out));
    assert!(String::from_utf8_lossy(&out.stdout).contains("node"));
    assert_eq!(s.health().await["workers_paused"], 1);
    assert_eq!(where_it_ran(&s, &[]).await, "box");
    assert_eq!(where_it_ran(&s, &["--where", "node"]).await, "box");
    let out = s
        .relevo(&["admin", "pause", "node"])
        .env("RELEVO_ADMIN_TOKEN", TENANT_TOKEN)
        .output()
        .await
        .unwrap();
    assert!(!out.status.success());

    // A coordinator that starts again remembers it.
    let (state, url) = coordinator(s.tmp.path()).await;
    s._state = state;
    s.coord_url = url;
    let _box = s.worker("box").await;
    let _node = s.worker("node").await;
    assert_eq!(s.health().await["workers_paused"], 1);
    assert_eq!(where_it_ran(&s, &[]).await, "box");

    assert!(admin(&s, &["resume", "rack"]).await.status.success());
    assert_eq!(where_it_ran(&s, &[]).await, "node");
    assert!(!admin(&s, &["resume", "rack"]).await.status.success());
    assert!(!admin(&s, &["pause", "nothing"]).await.status.success());
    assert_eq!(s.health().await["workers_paused"], 0);
}
