use std::io::Read;
use std::path::PathBuf;
use std::process::ExitCode;

use anyhow::Result;
use clap::{Parser, Subcommand};
use tracing_subscriber::EnvFilter;

use relevo::client::{self, RunOptions, TestOptions};
use relevo::config::{ClientConfig, CoordinatorConfig, WorkerConfig};
use relevo::coordinator;
use relevo::gradle;
use relevo::security::hash_token;
use relevo::shard::ShardBy;
use relevo::worker;

#[derive(Debug, Parser)]
#[command(
    name = "relevo",
    version,
    about = "Run each build on the machine that will finish it first"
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

        /// Command and arguments to run
        #[arg(last = true, required = true)]
        command: Vec<String>,
    },

    /// Print the Gradle init script (`relevo.gradle`) for `~/.gradle/init.d/`
    GradleInit,

    /// Print an optional lightweight shell wrapper for `gradlew` that skips local Gradle JVM startup
    GradlewWrapper,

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

    /// Hash a token read from stdin for coordinator configuration
    HashToken,
}

#[derive(Debug, Subcommand)]
enum TicketAction {
    /// Renew an active ticket lease
    Renew { ticket_id: String },

    /// Finish a ticket and record its execution result
    Finish {
        ticket_id: String,
        #[arg(long)]
        exit: i32,
        #[arg(long)]
        seconds: f64,
        #[arg(long, default_value_t = 0)]
        peak_mb: u64,
    },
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
    let cli = Cli::parse();
    let is_service = matches!(cli.command, Commands::Coordinator | Commands::Worker);
    init_logging(is_service);

    match dispatch(cli).await {
        Ok(code) => ExitCode::from(code as u8),
        Err(err) => {
            eprintln!("relevo: {err:#}");
            ExitCode::from(1)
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
            Ok(0)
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
            Ok(0)
        }
        Commands::Place {
            kind,
            dir,
            prepare,
            json,
            args,
        } => {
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
            Ok(0)
        }
        Commands::Run {
            kind,
            dir,
            fetch,
            ticket,
            skip_upload,
            quiet_banner,
            command,
        } => {
            let cfg = ClientConfig::load(cli.config.as_deref())?;
            let dir = match dir {
                Some(d) => d,
                None => std::env::current_dir()?,
            };
            client::run(
                &cfg,
                RunOptions {
                    kind,
                    dir,
                    extra_fetch: fetch,
                    ticket,
                    skip_upload,
                    quiet_banner,
                    command,
                },
            )
            .await
        }
        Commands::GradleInit => {
            print!("{}", gradle::init_script());
            Ok(0)
        }
        Commands::GradlewWrapper => {
            print!("{}", gradle::gradlew_wrapper_script());
            Ok(0)
        }
        Commands::Test {
            kind,
            dir,
            shards,
            by,
            fetch,
            command,
        } => {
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
            Ok(0)
        }
        Commands::Ticket { action } => {
            let cfg = ClientConfig::load(cli.config.as_deref())?;
            match action {
                TicketAction::Renew { ticket_id } => {
                    client::ticket_renew_once(&cfg, &ticket_id).await?;
                }
                TicketAction::Finish {
                    ticket_id,
                    exit,
                    seconds,
                    peak_mb,
                } => {
                    client::ticket_finish_once(&cfg, &ticket_id, exit, seconds, peak_mb).await?;
                }
            }
            Ok(0)
        }
        Commands::HashToken => {
            let mut input = String::new();
            std::io::stdin().read_to_string(&mut input)?;
            let trimmed = input.trim();
            if trimmed.is_empty() {
                anyhow::bail!("provide a token on stdin (never as a CLI argument)");
            }
            println!("{}", hash_token(trimmed));
            Ok(0)
        }
    }
}
