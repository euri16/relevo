use std::path::PathBuf;

use anyhow::Result;
use rmcp::handler::server::router::tool::ToolRouter;
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::{CallToolResult, ContentBlock, Implementation, ServerCapabilities, ServerConfig};
use rmcp::{ErrorData, ServerHandler, ServiceExt, tool, tool_handler, tool_router};
use schemars::JsonSchema;
use serde::Deserialize;

use crate::agent;
use crate::client::{self, RunOptions};
use crate::config::ClientConfig;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct RunToolParams {
    /// Command and arguments to execute (for example: ["./gradlew", "test"]).
    pub command: Vec<String>,
    /// Working tree directory (defaults to the server's current working directory).
    pub dir: Option<String>,
    /// Build kind (for example: "gradle" or "default").
    pub kind: Option<String>,
    /// Extra output glob patterns to fetch back after a remote run finishes.
    pub fetch: Option<Vec<String>>,
    /// Force placement onto a specific worker name or "local".
    #[serde(rename = "where")]
    pub where_override: Option<String>,
    /// When true, start the build detached in the background and return its run ID immediately.
    pub detach: Option<bool>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct WaitToolParams {
    /// Detached run ID returned by `relevo_run` with `detach: true`.
    pub id: String,
    /// Optional timeout in seconds. If reached, returns state with exit_code 124.
    pub timeout_secs: Option<u64>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct LogsToolParams {
    /// Run ID returned by `relevo_run`.
    pub id: String,
    /// When true, return only extracted compiler errors, failed tests, and log path.
    pub errors_only: Option<bool>,
    /// Optional maximum number of trailing log lines to return (ignored when errors_only is true).
    pub tail: Option<usize>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct CancelToolParams {
    /// Detached run ID to cancel.
    pub id: String,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct ExplainToolParams {
    /// Placement ticket ID to explain.
    pub ticket: String,
}

#[derive(Clone)]
pub struct RelevoMcpServer {
    cfg: ClientConfig,
    config_path: Option<PathBuf>,
    tool_router: ToolRouter<Self>,
}

impl RelevoMcpServer {
    pub fn new(cfg: ClientConfig, config_path: Option<PathBuf>) -> Self {
        Self {
            cfg,
            config_path,
            tool_router: Self::tool_router(),
        }
    }

    fn json_ok<T: serde::Serialize>(value: &T) -> Result<CallToolResult, ErrorData> {
        let text = serde_json::to_string_pretty(value).map_err(|e| {
            ErrorData::internal_error(format!("failed to serialize JSON: {e}"), None)
        })?;
        Ok(CallToolResult::success(vec![ContentBlock::text(text)]))
    }

    fn internal_err(err: anyhow::Error) -> ErrorData {
        ErrorData::internal_error(format!("{err:#}"), None)
    }
}

#[tool_router(router = tool_router)]
impl RelevoMcpServer {
    #[tool(
        name = "relevo_run",
        description = "Run a build or command via relevo. Returns extracted errors, failed tests, exit code, and full log path, or a run ID when detach=true."
    )]
    async fn relevo_run(
        &self,
        Parameters(params): Parameters<RunToolParams>,
    ) -> Result<CallToolResult, ErrorData> {
        if params.command.is_empty() {
            return Err(ErrorData::invalid_params(
                "command must contain at least one element",
                None,
            ));
        }
        let dir = match params.dir {
            Some(d) => PathBuf::from(d),
            None => std::env::current_dir()
                .map_err(|e| ErrorData::internal_error(format!("cwd error: {e}"), None))?,
        };
        let kind = params.kind.unwrap_or_else(|| "default".to_string());
        let fetch = params.fetch.unwrap_or_default();

        if params.detach.unwrap_or(false) {
            let meta = agent::spawn_detached_run(
                self.config_path.as_deref(),
                &kind,
                &dir,
                &fetch,
                params.where_override.as_deref(),
                &params.command,
            )
            .map_err(Self::internal_err)?;
            return Self::json_ok(&meta);
        }

        let out = client::run_detailed(
            &self.cfg,
            RunOptions {
                kind,
                dir,
                extra_fetch: fetch,
                ticket: None,
                skip_upload: false,
                quiet_banner: true,
                summary: true,
                json_output: true,
                detached_id: None,
                where_override: params.where_override,
                command: params.command,
            },
        )
        .await
        .map_err(Self::internal_err)?;
        Self::json_ok(&out)
    }

    #[tool(
        name = "relevo_status",
        description = "Return coordinator status visible to the configured client token, including workers, active jobs, and recent placements."
    )]
    async fn relevo_status(&self) -> Result<CallToolResult, ErrorData> {
        let status = client::fetch_status(&self.cfg)
            .await
            .map_err(Self::internal_err)?;
        Self::json_ok(&status)
    }

    #[tool(
        name = "relevo_workers",
        description = "List workers visible to the caller's tenant along with free memory, active jobs, priority, and placement policy."
    )]
    async fn relevo_workers(&self) -> Result<CallToolResult, ErrorData> {
        let status = client::fetch_status(&self.cfg)
            .await
            .map_err(Self::internal_err)?;
        let payload = serde_json::json!({
            "tenant": status.tenant,
            "policy": status.policy,
            "workers": status.workers,
        });
        Self::json_ok(&payload)
    }

    #[tool(
        name = "relevo_wait",
        description = "Wait for a detached relevo run to finish (or until timeout_secs) and return its structured summary and full log path."
    )]
    async fn relevo_wait(
        &self,
        Parameters(params): Parameters<WaitToolParams>,
    ) -> Result<CallToolResult, ErrorData> {
        let (_code, out) = agent::wait_for_run(&params.id, params.timeout_secs, true, true)
            .await
            .map_err(Self::internal_err)?;
        Self::json_ok(&out)
    }

    #[tool(
        name = "relevo_logs",
        description = "Read the build log or extracted compiler errors and failed tests for a relevo run ID."
    )]
    async fn relevo_logs(
        &self,
        Parameters(params): Parameters<LogsToolParams>,
    ) -> Result<CallToolResult, ErrorData> {
        let payload =
            agent::fetch_run_logs(&params.id, params.errors_only.unwrap_or(false), params.tail)
                .map_err(Self::internal_err)?;
        Self::json_ok(&payload)
    }

    #[tool(
        name = "relevo_cancel",
        description = "Cancel a detached relevo run both on the remote worker/coordinator and locally."
    )]
    async fn relevo_cancel(
        &self,
        Parameters(params): Parameters<CancelToolParams>,
    ) -> Result<CallToolResult, ErrorData> {
        let meta = agent::cancel_detached_run(&self.cfg, &params.id)
            .await
            .map_err(Self::internal_err)?;
        Self::json_ok(&meta)
    }

    #[tool(
        name = "relevo_explain",
        description = "Explain why a placement ticket selected its worker, including every evaluated candidate."
    )]
    async fn relevo_explain(
        &self,
        Parameters(params): Parameters<ExplainToolParams>,
    ) -> Result<CallToolResult, ErrorData> {
        let record = agent::fetch_placement_explain(&self.cfg, &params.ticket)
            .await
            .map_err(Self::internal_err)?;
        Self::json_ok(&record)
    }
}

#[tool_handler(router = self.tool_router)]
impl ServerHandler for RelevoMcpServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(Implementation::new("relevo", env!("CARGO_PKG_VERSION")))
            .with_instructions(
                "Run remote or local builds with relevo. Prefer detach=true for long builds and use relevo_wait, relevo_logs (with errors_only=true), relevo_cancel, relevo_workers, and relevo_explain.",
            )
    }
}

/// Start the MCP server over stdio until the client disconnects.
pub async fn serve_stdio(cfg: ClientConfig, config_path: Option<PathBuf>) -> Result<()> {
    let server = RelevoMcpServer::new(cfg, config_path);
    let service = server
        .serve(rmcp::transport::stdio())
        .await
        .map_err(|e| anyhow::anyhow!("MCP stdio server init failed: {e}"))?;
    service
        .waiting()
        .await
        .map_err(|e| anyhow::anyhow!("MCP stdio server exited with error: {e}"))?;
    Ok(())
}
