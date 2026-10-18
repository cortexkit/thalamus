//! Codex addresses MCP tools by namespace (`mcp__thalamus`) and bare tool name.
//! Its `_meta.threadId` identifies a runner-registered thread, not a native call ID.
//! The shared front attributes by thread and generates a unique key for each call.

use crate::config::ToolFrontBinding;
use std::{io, sync::Arc, time::Duration};
use thalamus_harness::mcp_front::{CallId, CallOwners, Config, Execution, McpFront};

pub use thalamus_harness::mcp_front::{
    AgentRef, RequestCounts, ToolCarrier, ToolDefinition, ToolError, DEADLINE_EXCEEDED,
    DEFAULT_ATTRIBUTION_WAIT, OWNER_UNAVAILABLE, UNATTRIBUTABLE,
};

/// The per-call deadline used when the module declares none.
pub const DEFAULT_CALL_DEADLINE: Duration = Duration::from_secs(60);
/// The `[mcp_servers.<name>]` key Codex registers under namespace `mcp__thalamus`.
pub const SERVER_NAME: &str = "thalamus";

/// Non-blocking lookup of the owner registered for a Codex session or subagent thread.
/// Missing registrations are retried until the attribution deadline.
pub trait ThreadOwners: Send + Sync {
    fn owner(&self, thread_id: &str) -> Option<AgentRef>;
}
struct Owners(Arc<dyn ThreadOwners>);
impl CallOwners for Owners {
    fn owner(&self, id: &str) -> Option<AgentRef> {
        self.0.owner(id)
    }
}

/// Bounds for thread registration and one call's execution.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    pub attribution_wait: Duration,
    pub call_deadline: Duration,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            attribution_wait: DEFAULT_ATTRIBUTION_WAIT,
            call_deadline: DEFAULT_CALL_DEADLINE,
        }
    }
}

/// One loopback endpoint and bearer per host session. The bearer goes literally into the
/// session's owner-only `$CODEX_HOME/config.toml` (`SealedConfig`), not into the
/// app-server's environment, where Codex shell commands could inherit it.
pub struct McpServer {
    front: McpFront,
    limits: Limits,
}
impl McpServer {
    pub async fn bind(
        tools: Vec<ToolDefinition>,
        owners: Arc<dyn ThreadOwners>,
        carrier: Arc<dyn ToolCarrier>,
        limits: Limits,
    ) -> io::Result<Self> {
        let front = McpFront::bind(
            tools,
            Arc::new(Owners(owners)),
            carrier,
            Config {
                authorization: format!("Bearer {}", random_hex()),
                session_id: random_hex(),
                metadata_key: "threadId",
                call_id: CallId::Sequence,
                execution: Execution::Bounded(limits.call_deadline),
                attribution_wait: limits.attribution_wait,
                valid_tool_name: crate::config::valid_tool_name,
                server_name: SERVER_NAME,
                server_version: env!("CARGO_PKG_VERSION"),
            },
        )
        .await?;
        Ok(Self { front, limits })
    }
    pub fn endpoint(&self) -> String {
        self.front.endpoint()
    }
    pub fn authorization(&self) -> &str {
        self.front.authorization()
    }
    /// Live counters of the requests this front received.
    pub fn request_counts(&self) -> Arc<RequestCounts> {
        self.front.request_counts()
    }
    /// Private Codex configuration, with a client timeout beyond the front's own bounds.
    pub fn binding(&self) -> ToolFrontBinding {
        let front_bound = (self.limits.attribution_wait + self.limits.call_deadline).as_secs() + 5;
        ToolFrontBinding {
            endpoint: self.endpoint(),
            authorization: self.authorization().to_owned(),
            tools: self.front.tool_names().to_vec(),
            tool_timeout_sec: front_bound,
        }
    }
    pub async fn shutdown(self) {
        self.front.shutdown().await;
    }
}

/// 256 random bits as lowercase hex, for the bearer and the MCP session id.
fn random_hex() -> String {
    let bytes: [u8; 32] = rand::random();
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
pub(crate) mod tests;
