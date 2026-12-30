use std::io::Read;
use std::path::PathBuf;
use std::process::ExitCode;

use anyhow::Result;
use clap::{Parser, Subcommand};
use tracing_subscriber::EnvFilter;

use relevo::agent::{self, RelevoCliError};
use relevo::client::{self, RunOptions, TestOptions};
use relevo::config::{ClientConfig, CoordinatorConfig, CoordinatorWorkerConfig, WorkerConfig};
use relevo::coordinator;
use relevo::gradle;
use relevo::interrupt::{self, Interrupted};
use relevo::mcp;
use relevo::runs::exit_code;
use relevo::security::hash_token;
use relevo::shard::ShardBy;
use relevo::worker;

#[derive(Debug, Parser)]
#[command(
    name = "relevo",
    version,
    about = "Remote builds for humans and coding agents"
)]
struct Cli {
    /// Path to TOML configuration file
    #[arg(short, long, global = true)]
    config: Option<PathBuf>,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Run the coordinator HTTP service
    Coordinator,

    /// Run a worker daemon for one tenant
    Worker,

    /// Request a placement decision from the coordinator
    Place {
        /// Build kind (for example: gradle, default)
        #[arg(long, default_value = "default")]
        kind: String,

        /// Working tree directory (defaults to current directory)
        #[arg(long)]
        dir: Option<PathBuf>,

        /// Verify remote worker health and upload files before returning
        #[arg(long)]
        prepare: bool,

        /// Output JSON
        #[arg(long)]
        json: bool,

        /// Build arguments passed to placement
        #[arg(last = true)]
        args: Vec<String>,
    },

    /// Run a command locally or on the chosen remote worker
    Run {
        /// Build kind (for example: gradle, default)
        #[arg(long, default_value = "default")]
        kind: String,

        /// Working tree directory (defaults to current directory)
        #[arg(long)]
        dir: Option<PathBuf>,

        /// Additional glob patterns to fetch back after the command ends
        #[arg(long = "fetch")]
        fetch: Vec<String>,

        /// Attach to an existing placement ticket ID
        #[arg(long)]
        ticket: Option<String>,

        /// Skip the upload sync step (when already prepared by `relevo place --prepare`)
        #[arg(long)]
        skip_upload: bool,

        /// Suppress the one-line placement banner (when already printed by caller)
        #[arg(long)]
        quiet_banner: bool,

        /// Print only extracted compiler errors, failed tests, and the full log path
        #[arg(long)]
        summary: bool,

        /// Start the build detached in the background and return its run ID immediately
        #[arg(long)]
        detach: bool,

        /// Force placement onto a specific worker name or "local"
        #[arg(long = "where")]
        where_override: Option<String>,

        /// Output structured JSON
        #[arg(long)]
        json: bool,

        /// Internal run ID used by detached background runners
        #[arg(long, hide = true)]
        internal_detached_id: Option<String>,

        /// Command and arguments to run
        #[arg(last = true, required = true)]
        command: Vec<String>,
    },

    /// Wait for a detached run ID to finish
    Wait {
        /// Run ID returned by `relevo run --detach`
        id: String,

        /// Maximum seconds to wait before returning exit code 124
        #[arg(long)]
        timeout: Option<u64>,

        /// Print only extracted errors, failed tests, and full log path
        #[arg(long)]
        summary: bool,

        /// Output structured JSON
        #[arg(long)]
        json: bool,
    },

    /// Inspect logs or extracted errors for a run ID
    Logs {
        /// Run ID returned by `relevo run`
        id: String,

        /// Print only extracted compiler errors, failed tests, and full log path
        #[arg(long)]
        errors: bool,

        /// Limit output to the last N lines (ignored when --errors is set)
        #[arg(long)]
        tail: Option<usize>,

        /// Output structured JSON
        #[arg(long)]
        json: bool,
    },

    /// Cancel a running detached job remotely and locally
    Cancel {
        /// Run ID returned by `relevo run --detach`
        id: String,

        /// Output structured JSON
        #[arg(long)]
        json: bool,
    },

    /// Explain why a placement ticket ran on its chosen worker
    Explain {
        /// Placement ticket ID
        ticket: String,

        /// Output structured JSON
        #[arg(long)]
        json: bool,
    },

    /// Print the Gradle init script (`relevo.gradle`) for `~/.gradle/init.d/`
    GradleInit,

    /// Print an optional lightweight shell wrapper for `gradlew` that skips local Gradle JVM startup
    GradlewWrapper,

    /// Internal: run the client's `isolate_command`, then replace this process with the
    /// local command
    #[command(name = "isolate-exec", hide = true)]
    IsolateExec {
        /// The hook command line, `{mb}` already replaced
        #[arg(long, allow_hyphen_values = true)]
        hook: String,

        /// Command and arguments to run
        #[arg(last = true, required = true)]
        command: Vec<String>,
    },

    /// Run tests distributed across multiple workers in parallel
    Test {
        /// Build kind (defaults to gradle)
        #[arg(long, default_value = "gradle")]
        kind: String,

        /// Working tree directory (defaults to current directory)
        #[arg(long)]
        dir: Option<PathBuf>,

        /// Number of parallel shards
        #[arg(long, default_value_t = 2)]
        shards: usize,

        /// Sharding strategy: auto, module, or class
        #[arg(long, default_value = "auto")]
        by: String,

        /// Additional glob patterns to fetch back after each shard ends
        #[arg(long = "fetch")]
        fetch: Vec<String>,

        /// Output structured JSON
        #[arg(long)]
        json: bool,

        /// Test command and arguments to run
        #[arg(last = true, required = true)]
        command: Vec<String>,
    },

    /// Show workers, running jobs, and recent placements visible to the caller's token
    Status {
        /// Output JSON instead of a table
        #[arg(long)]
        json: bool,
    },

    /// Renew or finish an existing placement ticket
    Ticket {
        #[command(subcommand)]
        action: TicketAction,
    },

    /// Manage coordinator workers, keys, and configuration (requires an admin key)
    Admin {
        #[command(subcommand)]
        action: AdminAction,
    },

    /// Start the Model Context Protocol (MCP) server over stdio
    Mcp,

    /// Hash a token read from stdin for coordinator configuration
    HashToken {
        /// Output JSON
        #[arg(long)]
        json: bool,
    },
}

#[derive(Debug, Subcommand)]
enum TicketAction {
    /// Renew an active ticket lease
    Renew {
        ticket_id: String,
        /// Output JSON
        #[arg(long)]
        json: bool,
    },

    /// Finish a ticket and record its execution result
    Finish {
        ticket_id: String,
        #[arg(long)]
        exit: i32,
        #[arg(long)]
        seconds: f64,
        #[arg(long, default_value_t = 0)]
        peak_mb: u64,
        /// Output JSON
        #[arg(long)]
        json: bool,
    },
}

#[derive(Debug, Subcommand)]
enum AdminAction {
    /// Inspect coordinator tenants, workers, and configuration summary
    Config {
        /// Output JSON
        #[arg(long)]
        json: bool,
    },

    /// Register or update a worker on the coordinator
    UpsertWorker {
        #[arg(long)]
        tenant: String,
        #[arg(long)]
        name: String,
        /// Worker token hash (`blake3:...`). If omitted, read from stdin.
        #[arg(long)]
        token_hash: Option<String>,
        #[arg(long, default_value_t = 1.0)]
        speed: f64,
        #[arg(long, default_value_t = 2)]
        max_jobs: usize,
        #[arg(long, default_value_t = 100)]
        priority: i32,
        #[arg(long)]
        last_resort: bool,
        #[arg(long)]
        max_job_mb: Option<u64>,
        #[arg(long = "kind")]
        kinds: Vec<String>,
        #[arg(long)]
        machine: Option<String>,
        /// Pin the URL the coordinator uses to reach the worker: heartbeats can no longer
        /// change it. Set it whenever jobs run as the worker's OS user.
        #[arg(long)]
        url: Option<String>,
        /// Pin the URL handed to clients for uploads, jobs and fetches (defaults to --url).
        #[arg(long)]
        client_url: Option<String>,
        /// Output JSON
        #[arg(long)]
        json: bool,
    },

    /// Stop sending jobs to a worker, or to every worker of a machine, until resumed
    Pause {
        /// Worker or machine name
        name: String,
        #[arg(long)]
        reason: Option<String>,
    },

    /// Send jobs again to a paused worker or machine
    Resume {
        /// The name it was paused by
        name: String,
    },

    /// Remove a worker from the coordinator
    DeleteWorker {
        #[arg(long)]
        tenant: String,
        #[arg(long)]
        name: String,
        /// Output JSON
        #[arg(long)]
        json: bool,
    },

    /// Add a client key hash (`blake3:...`) to a tenant
    AddKey {
        #[arg(long)]
        tenant: String,
        /// Client token hash (`blake3:...`). If omitted, read from stdin.
        #[arg(long)]
        token_hash: Option<String>,
        /// Bind the key to this client worker: placements made with it can only come
        /// from that worker name.
        #[arg(long)]
        client_worker: Option<String>,
        /// Output JSON
        #[arg(long)]
        json: bool,
    },

    /// Revoke a client key hash (`blake3:...`) from a tenant
    RevokeKey {
        #[arg(long)]
        tenant: String,
        /// Client token hash (`blake3:...`). If omitted, read from stdin.
        #[arg(long)]
        token_hash: Option<String>,
        /// Output JSON
        #[arg(long)]
        json: bool,
    },
}

fn read_hash_arg_or_stdin(arg: Option<String>) -> Result<String> {
    let raw = match arg {
        Some(v) => v,
        None => {
            let mut input = String::new();
            std::io::stdin().read_to_string(&mut input)?;
            input
        }
    };
    let trimmed = raw.trim().to_string();
    if !trimmed.starts_with("blake3:") {
        return Err(RelevoCliError::Usage(
            "expected a token hash starting with 'blake3:' (generate with `relevo hash-token`)"
                .to_string(),
        )
        .into());
    }
    Ok(trimmed)
}

fn init_logging(is_service: bool) {
    let default_level = if is_service { "info" } else { "warn" };
    let filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(default_level));
    let _ = tracing_subscriber::fmt()
        .json()
        .with_writer(std::io::stderr)
        .with_env_filter(filter)
        .try_init();
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = match Cli::try_parse() {
        Ok(c) => c,
        Err(err) => {
            let is_help_or_version = matches!(
                err.kind(),
                clap::error::ErrorKind::DisplayHelp | clap::error::ErrorKind::DisplayVersion
            );
            let _ = err.print();
            return if is_help_or_version {
                ExitCode::from(exit_code::OK as u8)
            } else {
                ExitCode::from(exit_code::USAGE as u8)
            };
        }
    };

    let is_service = matches!(cli.command, Commands::Coordinator | Commands::Worker);
    init_logging(is_service);

    let result = dispatch(cli).await;
    if let Err(err) = &result {
        eprintln!("relevo: {err:#}");
    }
    // Stopped by Ctrl-C or SIGTERM: everything is cleaned up, so end as a shell expects.
    interrupt::end_after_signal();
    match result {
        Ok(code) => ExitCode::from(code as u8),
        Err(err) => {
            let code = err
                .downcast_ref::<RelevoCliError>()
                .map(RelevoCliError::exit_code)
                .or_else(|| err.downcast_ref::<Interrupted>().map(|i| i.0))
                .unwrap_or(1);
            ExitCode::from(code as u8)
        }
    }
}

async fn dispatch(cli: Cli) -> Result<i32> {
    match cli.command {
        Commands::Coordinator => {
            let cfg = CoordinatorConfig::load(cli.config.as_deref())?;
            let (_addr, handle) = coordinator::start_server(cfg).await?;
            tokio::select! {
                res = handle => {
                    res??;
                }
                _ = tokio::signal::ctrl_c() => {}
            }
            Ok(exit_code::OK)
        }
        Commands::Worker => {
            let cfg = WorkerConfig::load(cli.config.as_deref())?;
            let (_addr, _state, handle) = worker::start_server(cfg).await?;
            tokio::select! {
                res = handle => {
                    res??;
                }
                _ = tokio::signal::ctrl_c() => {}
            }
            Ok(exit_code::OK)
        }
        Commands::Place {
            kind,
            dir,
            prepare,
            json,
            args,
        } => {
            interrupt::install();
            let cfg = ClientConfig::load(cli.config.as_deref())?;
            let dir = match dir {
                Some(d) => d,
                None => std::env::current_dir()?,
            };
            let out = client::place(&cfg, &kind, &dir, &args, prepare).await?;
            if json {
                println!("{}", serde_json::to_string(&out)?);
            } else {
                println!(
                    "worker={} local={} ticket={} reason={}",
                    out.worker,
                    out.local,
                    out.ticket.as_deref().unwrap_or("-"),
                    out.reason
                );
            }
            Ok(exit_code::OK)
        }
        Commands::Run {
            kind,
            dir,
            fetch,
            ticket,
            skip_upload,
            quiet_banner,
            summary,
            detach,
            where_override,
            json,
            internal_detached_id,
            command,
        } => {
            let dir = match dir {
                Some(d) => d,
                None => std::env::current_dir()?,
            };
            if detach {
                let meta = agent::spawn_detached_run(
                    cli.config.as_deref(),
                    &kind,
                    &dir,
                    &fetch,
                    where_override.as_deref(),
                    &command,
                )?;
                if json {
                    println!("{}", serde_json::to_string_pretty(&meta)?);
                } else {
                    println!("{}", meta.id);
                }
                return Ok(exit_code::OK);
            }

            interrupt::install();
            let cfg = ClientConfig::load(cli.config.as_deref())?;
            let out = client::run_detailed(
                &cfg,
                RunOptions {
                    kind,
                    dir,
                    extra_fetch: fetch,
                    ticket,
                    skip_upload,
                    quiet_banner,
                    summary,
                    json_output: json,
                    detached_id: internal_detached_id,
                    where_override,
                    command,
                },
            )
            .await?;
            if json {
                println!("{}", serde_json::to_string_pretty(&out)?);
            }
            Ok(out.exit_code)
        }
        Commands::Wait {
            id,
            timeout,
            summary,
            json,
        } => {
            let (code, out) = agent::wait_for_run(&id, timeout, summary, json).await?;
            if json {
                println!("{}", serde_json::to_string_pretty(&out)?);
            }
            Ok(code)
        }
        Commands::Logs {
            id,
            errors,
            tail,
            json,
        } => {
            let payload = agent::fetch_run_logs(&id, errors, tail)?;
            if json {
                println!("{}", serde_json::to_string_pretty(&payload)?);
            } else if errors {
                if let Some(arr) = payload["errors"].as_array()
                    && !arr.is_empty()
                {
                    println!("errors:");
                    for e in arr {
                        if let Some(s) = e.as_str() {
                            println!("  {s}");
                        }
                    }
                }
                if let Some(arr) = payload["failed_tests"].as_array()
                    && !arr.is_empty()
                {
                    println!("failed_tests:");
                    for t in arr {
                        if let Some(s) = t.as_str() {
                            println!("  {s}");
                        }
                    }
                }
                if let Some(lp) = payload["log_path"].as_str() {
                    println!("full_log={lp}");
                }
            } else if let Some(text) = payload["log"].as_str() {
                print!("{text}");
            }
            Ok(exit_code::OK)
        }
        Commands::Cancel { id, json } => {
            let cfg = ClientConfig::load(cli.config.as_deref())?;
            let meta = agent::cancel_detached_run(&cfg, &id).await?;
            if json {
                println!("{}", serde_json::to_string_pretty(&meta)?);
            } else {
                println!("cancelled run={} state={}", meta.id, meta.state);
            }
            Ok(exit_code::OK)
        }
        Commands::Explain { ticket, json } => {
            let cfg = ClientConfig::load(cli.config.as_deref())?;
            let record = agent::fetch_placement_explain(&cfg, &ticket).await?;
            if json {
                println!("{}", serde_json::to_string_pretty(&record)?);
            } else {
                print!("{}", agent::format_explain_text(&record));
            }
            Ok(exit_code::OK)
        }
        Commands::GradleInit => {
            print!("{}", gradle::init_script());
            Ok(exit_code::OK)
        }
        Commands::IsolateExec { hook, command } => {
            Ok(relevo::isolate::exec_isolated(&hook, &command))
        }
        Commands::GradlewWrapper => {
            print!("{}", gradle::gradlew_wrapper_script());
            Ok(exit_code::OK)
        }
        Commands::Test {
            kind,
            dir,
            shards,
            by,
            fetch,
            json,
            command,
        } => {
            interrupt::install();
            let cfg = ClientConfig::load(cli.config.as_deref())?;
            let dir = match dir {
                Some(d) => d,
                None => std::env::current_dir()?,
            };
            let shard_by = match by.to_lowercase().as_str() {
                "module" => ShardBy::Module,
                "class" => ShardBy::Class,
                _ => ShardBy::Auto,
            };
            client::run_sharded_tests(
                &cfg,
                TestOptions {
                    kind,
                    dir,
                    shards,
                    by: shard_by,
                    extra_fetch: fetch,
                    json_output: json,
                    command,
                },
            )
            .await
        }
        Commands::Status { json } => {
            let cfg = ClientConfig::load(cli.config.as_deref())?;
            let status = client::fetch_status(&cfg).await?;
            if json {
                println!("{}", serde_json::to_string_pretty(&status)?);
            } else {
                print!("{}", client::format_status_table(&status));
            }
            Ok(exit_code::OK)
        }
        Commands::Ticket { action } => {
            let cfg = ClientConfig::load(cli.config.as_deref())?;
            match action {
                TicketAction::Renew { ticket_id, json } => {
                    client::ticket_renew_once(&cfg, &ticket_id).await?;
                    if json {
                        println!(
                            "{}",
                            serde_json::to_string(&serde_json::json!({
                                "ticket": ticket_id,
                                "renewed": true
                            }))?
                        );
                    }
                }
                TicketAction::Finish {
                    ticket_id,
                    exit,
                    seconds,
                    peak_mb,
                    json,
                } => {
                    client::ticket_finish_once(&cfg, &ticket_id, exit, seconds, peak_mb).await?;
                    if json {
                        println!(
                            "{}",
                            serde_json::to_string(&serde_json::json!({
                                "ticket": ticket_id,
                                "finished": true,
                                "exit": exit
                            }))?
                        );
                    }
                }
            }
            Ok(exit_code::OK)
        }
        Commands::Admin { action } => {
            let cfg = ClientConfig::load(cli.config.as_deref())?;
            match action {
                AdminAction::Config { json } => {
                    let resp = agent::admin_get_config(&cfg).await?;
                    if json {
                        println!("{}", serde_json::to_string_pretty(&resp)?);
                    } else {
                        println!(
                            "Coordinator policy={} admin_keys={}",
                            resp.policy.as_str(),
                            resp.admin_key_count
                        );
                        println!("Tenants:");
                        for t in &resp.tenants {
                            println!("  {:<16} client_keys={}", t.name, t.client_key_count);
                        }
                        println!("Workers:");
                        for w in &resp.workers {
                            let paused = w
                                .paused
                                .as_ref()
                                .map(|why| format!(" paused ({why})"))
                                .unwrap_or_default();
                            println!(
                                "  {}/{} speed={:.2} max_jobs={} prio={} last_resort={}{paused}",
                                w.tenant, w.name, w.speed, w.max_jobs, w.priority, w.last_resort
                            );
                        }
                    }
                }
                AdminAction::UpsertWorker {
                    tenant,
                    name,
                    token_hash,
                    speed,
                    max_jobs,
                    priority,
                    last_resort,
                    max_job_mb,
                    kinds,
                    machine,
                    url,
                    client_url,
                    json,
                } => {
                    let hash = read_hash_arg_or_stdin(token_hash)?;
                    let worker_cfg = CoordinatorWorkerConfig {
                        name: name.clone(),
                        tenant: tenant.clone(),
                        token_hash: hash,
                        speed,
                        max_jobs,
                        priority,
                        last_resort,
                        kinds,
                        max_job_mb,
                        machine,
                        url,
                        client_url,
                    };
                    worker_cfg
                        .validate()
                        .map_err(|e| RelevoCliError::Usage(e.to_string()))?;
                    agent::admin_upsert_worker(&cfg, &worker_cfg).await?;
                    if json {
                        println!(
                            "{}",
                            serde_json::to_string(&serde_json::json!({
                                "tenant": tenant,
                                "name": name,
                                "upserted": true
                            }))?
                        );
                    } else {
                        println!("upserted worker {tenant}/{name}");
                    }
                }
                AdminAction::Pause { name, reason } => {
                    let workers = agent::admin_pause(&cfg, &name, reason.as_deref(), false).await?;
                    println!(
                        "paused {name}: {} take no more jobs from other machines (those they run go on)",
                        workers.join(", ")
                    );
                }
                AdminAction::Resume { name } => {
                    agent::admin_pause(&cfg, &name, None, true).await?;
                    println!("resumed {name}");
                }
                AdminAction::DeleteWorker { tenant, name, json } => {
                    agent::admin_delete_worker(&cfg, &tenant, &name).await?;
                    if json {
                        println!(
                            "{}",
                            serde_json::to_string(&serde_json::json!({
                                "tenant": tenant,
                                "name": name,
                                "deleted": true
                            }))?
                        );
                    } else {
                        println!("deleted worker {tenant}/{name}");
                    }
                }
                AdminAction::AddKey {
                    tenant,
                    token_hash,
                    client_worker,
                    json,
                } => {
                    let hash = read_hash_arg_or_stdin(token_hash)?;
                    let resp = agent::admin_mutate_tenant_key(
                        &cfg,
                        &tenant,
                        &hash,
                        client_worker.as_deref(),
                        false,
                    )
                    .await?;
                    if json {
                        println!("{}", serde_json::to_string_pretty(&resp)?);
                    } else if let Some(w) = client_worker {
                        println!(
                            "added client key for tenant {tenant}, bound to client worker {w}"
                        );
                    } else {
                        println!("added client key for tenant {tenant}");
                    }
                }
                AdminAction::RevokeKey {
                    tenant,
                    token_hash,
                    json,
                } => {
                    let hash = read_hash_arg_or_stdin(token_hash)?;
                    let resp =
                        agent::admin_mutate_tenant_key(&cfg, &tenant, &hash, None, true).await?;
                    if json {
                        println!("{}", serde_json::to_string_pretty(&resp)?);
                    } else {
                        println!("revoked client key for tenant {tenant}");
                    }
                }
            }
            Ok(exit_code::OK)
        }
        Commands::Mcp => {
            let cfg = ClientConfig::load(cli.config.as_deref())?;
            mcp::serve_stdio(cfg, cli.config).await?;
            Ok(exit_code::OK)
        }
        Commands::HashToken { json } => {
            let mut input = String::new();
            std::io::stdin().read_to_string(&mut input)?;
            let trimmed = input.trim();
            if trimmed.is_empty() {
                return Err(RelevoCliError::Usage(
                    "provide a token on stdin (never as a CLI argument)".to_string(),
                )
                .into());
            }
            let digest = hash_token(trimmed);
            if json {
                println!(
                    "{}",
                    serde_json::to_string(&serde_json::json!({ "hash": digest }))?
                );
            } else {
                println!("{digest}");
            }
            Ok(exit_code::OK)
        }
    }
}
