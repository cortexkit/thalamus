//! Claude Code sends each module-tool request with the originating tool-use ID in its metadata.
//! This per-session loopback MCP server uses that ID to resolve the owner and route key, keeping
//! the tool result attached to the assistant request that made it; the host schema is recorded
//! in `.cortexkit/internal-docs/investigations/harness-step3-claude-code.md` §2.8.

use std::{
    collections::HashSet, convert::Infallible, io, net::SocketAddr, sync::Arc, time::Duration,
};

use async_trait::async_trait;
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{body::Incoming, service::service_fn, Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::{net::TcpListener, task::JoinSet, time::Instant};
use uuid::Uuid;

const MAX_BODY_BYTES: usize = 1024 * 1024;
const OWNER_POLL: Duration = Duration::from_millis(5);
pub const DEFAULT_ATTRIBUTION_WAIT: Duration = Duration::from_secs(1);

/// Identifier supplied by the runner's `ToolUseOwners` table. `ToolCarrier` interprets it
/// as an agent's authorized execution scope. The MCP front never derives it from a client
/// agent header or session id, and refuses calls for which the runner supplies no owner.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct AgentRef(pub String);

/// A non-blocking lookup of the owner recorded from an assistant's tool-use frame.
/// `None` may mean that stdout has not been read yet; the front retries until its deadline.
pub trait ToolUseOwners: Send + Sync {
    fn owner(&self, tool_use_id: &str) -> Option<AgentRef>;
}

/// Records an attributed call and executes it under the scope represented by `owner`.
/// `call_id` is the Claude tool-use id, used as the module's call key. The front serializes
/// `Ok` as JSON text content and exposes `Err` as a named MCP tool error (`isError: true`).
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

struct Front {
    authorization: String,
    session_id: String,
    catalog: Bytes,
    names: HashSet<String>,
    owners: Arc<dyn ToolUseOwners>,
    carrier: Arc<dyn ToolCarrier>,
    attribution_wait: Duration,
}

/// One loopback endpoint and bearer per host session. Put `authorization()` literally in
/// a private MCP config file, not a `${VAR}` header reference: with Claude Code's
/// `CLAUDE_CODE_SUBPROCESS_ENV_SCRUB=1`, its MCP client expands env references to empty
/// values; without scrubbing, credentials in the environment reach tool shells.
pub struct McpServer {
    address: SocketAddr,
    front: Arc<Front>,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl McpServer {
    pub async fn bind(
        tools: Vec<ToolDefinition>,
        owners: Arc<dyn ToolUseOwners>,
        carrier: Arc<dyn ToolCarrier>,
        attribution_wait: Duration,
    ) -> io::Result<Self> {
        let mut names = HashSet::new();
        for tool in &tools {
            if tool.name.is_empty()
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
        // Serialize once, so list requests cannot re-discover or reorder the module's tools.
        let catalog = Bytes::from(serde_json::to_vec(&json!({"tools": tools}))?);
        let front = Arc::new(Front {
            authorization: format!(
                "Bearer {}{}",
                Uuid::new_v4().simple(),
                Uuid::new_v4().simple()
            ),
            session_id: Uuid::new_v4().to_string(),
            catalog,
            names,
            owners,
            carrier,
            attribution_wait,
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
            task: Some(task),
        })
    }

    pub fn endpoint(&self) -> String {
        format!("http://{}/mcp", self.address)
    }

    pub fn authorization(&self) -> &str {
        &self.front.authorization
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
                        "serverInfo": {"name": "thalamus", "version": env!("CARGO_PKG_VERSION")}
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

    async fn attributed_owner(&self, tool_use_id: &str) -> Option<AgentRef> {
        let deadline = Instant::now() + self.attribution_wait;
        loop {
            if let Some(owner) = self.owners.owner(tool_use_id) {
                return Some(owner);
            }
            let now = Instant::now();
            if now >= deadline {
                return None;
            }
            // The assistant frame arrives on stdout while the tool call arrives over HTTP, so
            // either can be read first. Poll the tool-use owner table until the runner records
            // this frame's owner, or give up at the deadline.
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
        let tool_use_id = params["_meta"]["claudecode/toolUseId"]
            .as_str()
            .unwrap_or_default();
        let owner = if tool_use_id.is_empty() {
            None
        } else {
            self.attributed_owner(tool_use_id).await
        };
        let Some(owner) = owner else {
            // Unknown attribution is never a head call: that would grant a subagent the head's scope.
            return tool_error(
                id,
                "unattributable_tool_call",
                &format!("{name}: {tool_use_id}"),
            );
        };
        match self.carrier.execute(owner, name, tool_use_id, args).await {
            Ok(result) => rpc_result(
                id,
                json!({"content": [{"type": "text", "text": result.to_string()}], "isError": false}),
            ),
            Err(error) => tool_error(id, &error.code, &error.message),
        }
    }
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
mod tests;
