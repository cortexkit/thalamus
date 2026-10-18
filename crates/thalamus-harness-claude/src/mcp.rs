//! Claude Code identifies the originating tool use in MCP metadata. The runner's
//! owner table binds that native ID to an authorized execution scope; the shared
//! loopback front refuses unknown tool-use IDs rather than granting them the parent
//! agent's execution scope.

use std::{io, sync::Arc, time::Duration};
use thalamus_harness::mcp_front::{CallId, CallOwners, Config, McpFront};
use uuid::Uuid;

pub use thalamus_harness::mcp_front::{
    AgentRef, ToolCarrier, ToolDefinition, ToolError, DEADLINE_EXCEEDED, DEFAULT_ATTRIBUTION_WAIT,
    DEFAULT_CALL_DEADLINE, OWNER_UNAVAILABLE,
};

/// A non-blocking lookup of the owner recorded from an assistant's tool-use frame.
/// `None` may mean that stdout has not been read yet; the front retries until its deadline.
pub trait ToolUseOwners: Send + Sync {
    fn owner(&self, tool_use_id: &str) -> Option<AgentRef>;
}

struct Owners(Arc<dyn ToolUseOwners>);
impl CallOwners for Owners {
    fn owner(&self, id: &str) -> Option<AgentRef> {
        self.0.owner(id)
    }
}

/// One loopback endpoint and bearer per host session. Put `authorization()` literally in
/// a private MCP config file, not a `${VAR}` header reference: with Claude Code's
/// `CLAUDE_CODE_SUBPROCESS_ENV_SCRUB=1`, its MCP client expands env references to empty
/// values; without scrubbing, credentials in the environment reach tool shells.
pub struct McpServer {
    front: McpFront,
}

impl McpServer {
    pub async fn bind(
        tools: Vec<ToolDefinition>,
        owners: Arc<dyn ToolUseOwners>,
        carrier: Arc<dyn ToolCarrier>,
        attribution_wait: Duration,
    ) -> io::Result<Self> {
        let front = McpFront::bind(
            tools,
            Arc::new(Owners(owners)),
            carrier,
            Config {
                authorization: format!(
                    "Bearer {}{}",
                    Uuid::new_v4().simple(),
                    Uuid::new_v4().simple()
                ),
                session_id: Uuid::new_v4().to_string(),
                metadata_key: "claudecode/toolUseId",
                call_id: CallId::Attribution,
                call_deadline: DEFAULT_CALL_DEADLINE,
                attribution_wait,
                valid_tool_name: |name| !name.is_empty(),
                server_name: "thalamus",
                server_version: env!("CARGO_PKG_VERSION"),
            },
        )
        .await?;
        Ok(Self { front })
    }

    pub fn endpoint(&self) -> String {
        self.front.endpoint()
    }
    pub fn authorization(&self) -> &str {
        self.front.authorization()
    }
    pub async fn shutdown(self) {
        self.front.shutdown().await;
    }
}

#[cfg(test)]
mod tests;
