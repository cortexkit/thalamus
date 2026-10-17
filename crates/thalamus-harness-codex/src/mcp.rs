//! Per-session loopback MCP front that offers the module's tools to one Codex app-server.
//!
//! Codex 0.144.0 calls an MCP tool registered under `[mcp_servers.thalamus]` with the
//! namespace `mcp__thalamus` plus the bare tool name; a flat `mcp__thalamus__name` call is
//! refused by Codex (`harness-step3-codex.md` §3.1). Each outgoing `tools/call` carries the
//! calling Codex session's thread id as `_meta.threadId` (codex-rs/core/src/mcp_tool_call.rs
//! at rust-v0.144.0), and no native call id. A subagent runs as its own Codex session with
//! its own thread id. This front therefore attributes every call by that thread id through
//! the runner's `ThreadOwners` table, and refuses a call whose thread nobody registered.
//!
//! The HTTP, bearer and catalog handling deliberately follows the Claude Code front in
//! `thalamus-harness-claude/src/mcp.rs` line for line, so the two can later share one front.

use std::{
    collections::HashSet,
    convert::Infallible,
    io,
    net::SocketAddr,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};

use async_trait::async_trait;
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{body::Incoming, service::service_fn, Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::{net::TcpListener, task::JoinSet, time::Instant};

use crate::config::ToolFrontBinding;

const MAX_BODY_BYTES: usize = 1024 * 1024;
const OWNER_POLL: Duration = Duration::from_millis(5);
pub const DEFAULT_ATTRIBUTION_WAIT: Duration = Duration::from_secs(1);
/// The per-call deadline used when the module declares none.
pub const DEFAULT_CALL_DEADLINE: Duration = Duration::from_secs(60);
/// The `[mcp_servers.<name>]` key Codex registers this front under. Codex addresses its
/// tools with the namespace `mcp__thalamus`.
pub const SERVER_NAME: &str = "thalamus";

/// Tool-error code for a call whose module owner did not answer: its carrier task panicked
/// or was cancelled, or the carrier itself reported the owner unavailable.
pub const OWNER_UNAVAILABLE: &str = "tool_owner_unavailable";
/// Tool-error code for a call that outlived the declared per-call deadline.
pub const DEADLINE_EXCEEDED: &str = "tool_deadline_exceeded";
/// Tool-error code for a call that cannot be attributed to a registered Codex thread.
pub const UNATTRIBUTABLE: &str = "unattributable_tool_call";

/// Identifier supplied by the runner's `ThreadOwners` table. `ToolCarrier` interprets it
/// as an agent's authorized execution scope. The MCP front never derives it from a
/// model-supplied argument or header, and refuses calls for which the runner supplies no
/// owner.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct AgentRef(pub String);

/// A non-blocking lookup of the owner registered for a Codex thread id: the session's own
/// thread when it starts or resumes, and each subagent thread once the runner sees it.
/// `None` may mean the subagent has not been registered yet; the front retries until its
/// attribution deadline.
pub trait ThreadOwners: Send + Sync {
    fn owner(&self, thread_id: &str) -> Option<AgentRef>;
}

/// Records an attributed call and executes it under the scope represented by `owner`.
/// `call_id` is unique per call on this front, because Codex sends no native call id. The
/// front serializes `Ok` as JSON text content and exposes `Err` as a named MCP tool error
/// (`isError: true`). Return `ToolError { code: OWNER_UNAVAILABLE, .. }` when the module
/// owner that would execute the call is down.
#[async_trait]
pub trait ToolCarrier: Send + Sync {
    async fn execute(
        &self,
        owner: AgentRef,
        name: &str,
        call_id: &str,
        args: Value,
    ) -> Result<Value, ToolError>;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolError {
    pub code: String,
    pub message: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ToolDefinition {
    pub name: String,
    pub description: String,
    #[serde(rename = "inputSchema")]
    pub input_schema: Value,
}

/// How long the front waits for a thread's owner to be registered, and how long one call
/// may run before it fails with `DEADLINE_EXCEEDED`.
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

/// How many HTTP requests reached this front, split by whether they carried its bearer.
/// Lets a caller check that nothing but Codex's own MCP client talks to the front.
#[derive(Debug, Default)]
pub struct RequestCounts {
    pub authorized: AtomicU64,
    pub refused: AtomicU64,
}
impl RequestCounts {
    /// `(authorized, refused)` at this moment.
    pub fn snapshot(&self) -> (u64, u64) {
        (
            self.authorized.load(Ordering::SeqCst),
            self.refused.load(Ordering::SeqCst),
        )
    }
}

struct Front {
    authorization: String,
    session_id: String,
    catalog: Bytes,
    names: HashSet<String>,
    owners: Arc<dyn ThreadOwners>,
    carrier: Arc<dyn ToolCarrier>,
    limits: Limits,
    calls: AtomicU64,
    counts: Arc<RequestCounts>,
}

/// One loopback endpoint and bearer per host session. The bearer goes literally into the
/// session's owner-only `$CODEX_HOME/config.toml` (`SealedConfig`), not into the
/// app-server's environment, where Codex shell commands could inherit it.
pub struct McpServer {
    address: SocketAddr,
    front: Arc<Front>,
    tool_names: Vec<String>,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl McpServer {
    pub async fn bind(
        tools: Vec<ToolDefinition>,
        owners: Arc<dyn ThreadOwners>,
        carrier: Arc<dyn ToolCarrier>,
        limits: Limits,
    ) -> io::Result<Self> {
        let mut names = HashSet::new();
        for tool in &tools {
            if !crate::config::valid_tool_name(&tool.name)
                || !names.insert(tool.name.clone())
                || tool.input_schema["type"] != "object"
                || !tool.input_schema["properties"].is_object()
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "invalid MCP catalog",
                ));
            }
        }
        if limits.call_deadline.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "call deadline must be positive",
            ));
        }
        let tool_names = tools.iter().map(|tool| tool.name.clone()).collect();
        // Serialize once, so list requests cannot re-discover or reorder the module's tools.
        let catalog = Bytes::from(serde_json::to_vec(&json!({"tools": tools}))?);
        let front = Arc::new(Front {
            authorization: format!("Bearer {}", random_hex()),
            session_id: random_hex(),
            catalog,
            names,
            owners,
            carrier,
            limits,
            calls: AtomicU64::new(0),
            counts: Arc::default(),
        });
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).await?;
        let address = listener.local_addr()?;
        let service = front.clone();
        let task = tokio::spawn(async move {
            // Dropping the accept task also drops this set, cancelling active connections and
            // their pending scoped calls rather than leaving a detached server after session end.
            let mut connections = JoinSet::new();
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let Ok((socket, _)) = accepted else { break };
                        let service = service.clone();
                        connections.spawn(async move {
                            let _ = hyper::server::conn::http1::Builder::new()
                                .serve_connection(TokioIo::new(socket), service_fn(move |req| {
                                    let service = service.clone();
                                    async move { Ok::<_, Infallible>(service.handle(req).await) }
                                }))
                                .await;
                        });
                    }
                    _ = connections.join_next(), if !connections.is_empty() => {}
                }
            }
        });
        Ok(Self {
            address,
            front,
            tool_names,
            task: Some(task),
        })
    }

    pub fn endpoint(&self) -> String {
        format!("http://{}/mcp", self.address)
    }

    pub fn authorization(&self) -> &str {
        &self.front.authorization
    }

    /// Live counters of the requests this front received.
    pub fn request_counts(&self) -> Arc<RequestCounts> {
        self.front.counts.clone()
    }

    /// What `SealedConfig` writes into `[mcp_servers.thalamus]`: this endpoint and bearer,
    /// the frozen tool names as Codex's `enabled_tools`, and a Codex-side tool timeout that
    /// outlasts this front's own attribution wait and call deadline, so the model sees the
    /// front's named failure rather than a generic Codex timeout.
    pub fn binding(&self) -> ToolFrontBinding {
        let limits = self.front.limits;
        let front_bound = (limits.attribution_wait + limits.call_deadline).as_secs() + 5;
        ToolFrontBinding {
            endpoint: self.endpoint(),
            authorization: self.front.authorization.clone(),
            tools: self.tool_names.clone(),
            tool_timeout_sec: front_bound,
        }
    }

    pub async fn shutdown(mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
            let _ = task.await;
        }
    }
}

impl Drop for McpServer {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

impl Front {
    async fn handle(&self, req: Request<Incoming>) -> Response<Full<Bytes>> {
        let mut auth = req.headers().get_all("authorization").iter();
        let authorized = auth.next().map(|h| h.as_bytes()) == Some(self.authorization.as_bytes())
            && auth.next().is_none();
        let counter = if authorized {
            &self.counts.authorized
        } else {
            &self.counts.refused
        };
        counter.fetch_add(1, Ordering::SeqCst);
        if !authorized {
            return response(
                StatusCode::UNAUTHORIZED,
                Bytes::from_static(b"unauthorized"),
            );
        }
        if req.uri().path() != "/mcp" {
            return response(StatusCode::NOT_FOUND, Bytes::new());
        }
        if req.method() != Method::POST {
            // This front has no unsolicited notifications, so it does not offer a GET SSE stream.
            let mut reply = response(StatusCode::METHOD_NOT_ALLOWED, Bytes::new());
            reply.headers_mut().insert("allow", "POST".parse().unwrap());
            return reply;
        }
        if req
            .headers()
            .get("mcp-session-id")
            .is_some_and(|sid| sid.as_bytes() != self.session_id.as_bytes())
        {
            return response(StatusCode::NOT_FOUND, Bytes::new());
        }
        let body = match Limited::new(req.into_body(), MAX_BODY_BYTES)
            .collect()
            .await
        {
            Ok(body) => body.to_bytes(),
            Err(_) => return response(StatusCode::PAYLOAD_TOO_LARGE, Bytes::new()),
        };
        let message: Value = match serde_json::from_slice(&body) {
            Ok(message) => message,
            Err(_) => return rpc_error(Value::Null, -32700, "parse error"),
        };
        let id = message.get("id").cloned().unwrap_or(Value::Null);
        if message["jsonrpc"] != "2.0"
            || !message["method"].is_string()
            || !(id.is_null() || id.is_string() || id.is_number())
        {
            return rpc_error(Value::Null, -32600, "invalid request");
        }
        if message.get("id").is_none() {
            // Notifications have no result and must not execute tools without a request id.
            return response(StatusCode::ACCEPTED, Bytes::new());
        }
        match message["method"].as_str().unwrap() {
            "initialize" => {
                let version = message["params"]["protocolVersion"]
                    .as_str()
                    .filter(|v| matches!(*v, "2024-11-05" | "2025-03-26" | "2025-06-18"))
                    .unwrap_or("2025-06-18");
                let mut reply = rpc_result(
                    id,
                    json!({
                        "protocolVersion": version,
                        "capabilities": {"tools": {"listChanged": false}},
                        "serverInfo": {"name": SERVER_NAME, "version": env!("CARGO_PKG_VERSION")}
                    }),
                );
                reply
                    .headers_mut()
                    .insert("mcp-session-id", self.session_id.parse().unwrap());
                reply
            }
            "tools/list" => {
                let mut bytes =
                    format!("{{\"jsonrpc\":\"2.0\",\"id\":{id},\"result\":").into_bytes();
                bytes.extend_from_slice(&self.catalog);
                bytes.push(b'}');
                response(StatusCode::OK, Bytes::from(bytes))
            }
            "tools/call" => self.call(id, &message["params"]).await,
            "ping" => rpc_result(id, json!({})),
            _ => rpc_error(id, -32601, "method not found"),
        }
    }

    async fn attributed_owner(&self, thread_id: &str) -> Option<AgentRef> {
        let deadline = Instant::now() + self.limits.attribution_wait;
        loop {
            if let Some(owner) = self.owners.owner(thread_id) {
                return Some(owner);
            }
            let now = Instant::now();
            if now >= deadline {
                return None;
            }
            // A subagent's thread id reaches the runner on the app-server's stdout while its
            // first tool call arrives here over HTTP, so either can come first. Poll the owner
            // table until the runner registers this thread, or give up at the deadline.
            tokio::time::sleep_until((now + OWNER_POLL).min(deadline)).await;
        }
    }

    async fn call(&self, id: Value, params: &Value) -> Response<Full<Bytes>> {
        let Some(name) = params["name"].as_str() else {
            return rpc_error(id, -32602, "tool name required");
        };
        if !self.names.contains(name) {
            return tool_error(id, "tool_not_selected", name);
        }
        let args = params
            .get("arguments")
            .cloned()
            .unwrap_or_else(|| json!({}));
        if !args.is_object() {
            return rpc_error(id, -32602, "tool arguments must be an object");
        }
        let thread_id = params["_meta"]["threadId"].as_str().unwrap_or_default();
        let owner = if thread_id.is_empty() {
            None
        } else {
            self.attributed_owner(thread_id).await
        };
        let Some(owner) = owner else {
            // Unknown attribution is never a head call: that would grant a subagent the head's scope.
            return tool_error(id, UNATTRIBUTABLE, &format!("{name}: {thread_id}"));
        };
        let call_id = format!(
            "{}-{}",
            self.session_id,
            self.calls.fetch_add(1, Ordering::Relaxed)
        );
        // The carrier runs as its own task so a panicking owner fails only this call, and so
        // the deadline can abort it instead of leaving work running after Codex gave up.
        let carrier = self.carrier.clone();
        let tool = name.to_owned();
        let mut task =
            tokio::spawn(async move { carrier.execute(owner, &tool, &call_id, args).await });
        let outcome = match tokio::time::timeout(self.limits.call_deadline, &mut task).await {
            Ok(Ok(outcome)) => outcome,
            Ok(Err(_)) => return tool_error(id, OWNER_UNAVAILABLE, name),
            Err(_) => {
                task.abort();
                return tool_error(id, DEADLINE_EXCEEDED, name);
            }
        };
        match outcome {
            Ok(result) => rpc_result(
                id,
                json!({"content": [{"type": "text", "text": result.to_string()}], "isError": false}),
            ),
            Err(error) if error.code == OWNER_UNAVAILABLE => {
                tool_error(id, OWNER_UNAVAILABLE, &format!("{name}: {}", error.message))
            }
            Err(error) => tool_error(id, &error.code, &error.message),
        }
    }
}

/// 256 random bits as lowercase hex, for the bearer and the MCP session id.
fn random_hex() -> String {
    let bytes: [u8; 32] = rand::random();
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn response(status: StatusCode, body: Bytes) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(Full::new(body))
        .unwrap()
}

fn rpc_result(id: Value, result: Value) -> Response<Full<Bytes>> {
    response(
        StatusCode::OK,
        Bytes::from(json!({"jsonrpc": "2.0", "id": id, "result": result}).to_string()),
    )
}

fn rpc_error(id: Value, code: i64, message: &str) -> Response<Full<Bytes>> {
    response(
        StatusCode::OK,
        Bytes::from(
            json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message}})
                .to_string(),
        ),
    )
}

fn tool_error(id: Value, code: &str, message: &str) -> Response<Full<Bytes>> {
    rpc_result(
        id,
        json!({"isError": true, "content": [{"type": "text", "text": format!("{code}: {message}")}]}),
    )
}

#[cfg(test)]
pub(crate) mod tests;
