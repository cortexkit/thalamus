//! Authenticated, session-scoped loopback MCP transport shared by harness adapters.

use async_trait::async_trait;
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{body::Incoming, service::service_fn, Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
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
use subtle::ConstantTimeEq;
use tokio::{net::TcpListener, task::JoinSet, time::Instant};

#[cfg(any(test, feature = "test-support"))]
pub mod test_support;

#[cfg(test)]
mod tests;

const MAX_BODY_BYTES: usize = 1024 * 1024;
const OWNER_POLL: Duration = Duration::from_millis(5);
/// Last-resort execution budget when neither the carrier nor its caller supplies one.
pub const DEFAULT_CALL_DEADLINE: Duration = Duration::from_secs(120);
/// Bounds uploads, including bodies consumed only to deliver a refusal reliably.
pub const BODY_READ_DEADLINE: Duration = Duration::from_secs(2);
pub const DEFAULT_ATTRIBUTION_WAIT: Duration = Duration::from_secs(1);
pub const OWNER_UNAVAILABLE: &str = "tool_owner_unavailable";
pub const DEADLINE_EXCEEDED: &str = "tool_deadline_exceeded";
pub const UNATTRIBUTABLE: &str = "unattributable_tool_call";

/// Authorized execution scope supplied by the runner, never by an HTTP header or argument.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct AgentRef(pub String);

/// Non-blocking runner lookup. Missing entries are retried until the attribution deadline.
pub trait CallOwners: Send + Sync {
    fn owner(&self, attribution_id: &str) -> Option<AgentRef>;
}

/// Executes a call under its runner-supplied scope. The adapter chooses the call-key policy.
#[async_trait]
pub trait ToolCarrier: Send + Sync {
    /// Effective tool reply budget, calculated from the frozen catalog and call arguments.
    /// `None` uses the front's configured fallback; a declared budget is never clamped to it.
    fn call_deadline(&self, _name: &str, _args: &Value) -> Option<Duration> {
        None
    }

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

/// Native tool-use IDs are already unique; thread IDs need a per-front sequence number.
pub enum CallId {
    Attribution,
    Sequence,
}

/// Only adapter policy belongs here; HTTP admission and JSON-RPC encoding are shared.
pub struct Config {
    pub authorization: String,
    pub session_id: String,
    pub metadata_key: &'static str,
    pub call_id: CallId,
    pub call_deadline: Duration,
    pub attribution_wait: Duration,
    pub valid_tool_name: fn(&str) -> bool,
    pub server_name: &'static str,
    pub server_version: &'static str,
}

/// Live request counts, split by bearer authentication, including refused requests.
#[derive(Debug, Default)]
pub struct RequestCounts {
    pub authorized: AtomicU64,
    pub refused: AtomicU64,
}
impl RequestCounts {
    pub fn snapshot(&self) -> (u64, u64) {
        (
            self.authorized.load(Ordering::SeqCst),
            self.refused.load(Ordering::SeqCst),
        )
    }
}

struct Front {
    config: Config,
    catalog: Bytes,
    names: HashSet<String>,
    owners: Arc<dyn CallOwners>,
    carrier: Arc<dyn ToolCarrier>,
    calls: AtomicU64,
    counts: Arc<RequestCounts>,
}

/// Owns the listener and all its HTTP connections for exactly one harness session.
pub struct McpFront {
    address: SocketAddr,
    front: Arc<Front>,
    tool_names: Vec<String>,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl McpFront {
    pub async fn bind(
        tools: Vec<ToolDefinition>,
        owners: Arc<dyn CallOwners>,
        carrier: Arc<dyn ToolCarrier>,
        config: Config,
    ) -> io::Result<Self> {
        let mut names = HashSet::new();
        for tool in &tools {
            if !(config.valid_tool_name)(&tool.name)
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
        if config.call_deadline.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "call deadline must be positive",
            ));
        }
        let tool_names = tools.iter().map(|tool| tool.name.clone()).collect();
        // Serialize once so requests cannot rediscover or reorder the selected catalog.
        let catalog = Bytes::from(serde_json::to_vec(&json!({"tools": tools}))?);
        let front = Arc::new(Front {
            config,
            catalog,
            names,
            owners,
            carrier,
            calls: AtomicU64::new(0),
            counts: Arc::default(),
        });
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).await?;
        let address = listener.local_addr()?;
        let service = front.clone();
        let task = tokio::spawn(async move {
            // Aborting the accept task drops this set and cancels its active connections.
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
                                })).await;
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

    pub fn address(&self) -> SocketAddr {
        self.address
    }
    pub fn endpoint(&self) -> String {
        format!("http://{}/mcp", self.address)
    }
    pub fn authorization(&self) -> &str {
        &self.front.config.authorization
    }
    pub fn session_id(&self) -> &str {
        &self.front.config.session_id
    }
    pub fn tool_names(&self) -> &[String] {
        &self.tool_names
    }
    pub fn request_counts(&self) -> Arc<RequestCounts> {
        self.front.counts.clone()
    }

    pub async fn shutdown(mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
            let _ = task.await;
        }
    }
}

impl Drop for McpFront {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

impl Front {
    async fn handle(&self, req: Request<Incoming>) -> Response<Full<Bytes>> {
        let (parts, body) = req.into_parts();
        // macOS can reset a connection closed with unread upload data, hiding the
        // refusal from the client. Consume a bounded body before any admission reply.
        let body = tokio::time::timeout(
            BODY_READ_DEADLINE,
            Limited::new(body, MAX_BODY_BYTES).collect(),
        )
        .await;
        let mut auth = parts.headers.get_all("authorization").iter();
        let authorized = auth
            .next()
            .is_some_and(|h| bool::from(h.as_bytes().ct_eq(self.config.authorization.as_bytes())))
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
        if parts.uri.path() != "/mcp" {
            return response(StatusCode::NOT_FOUND, Bytes::new());
        }
        if parts.method != Method::POST {
            // No unsolicited notifications are sent, so there is no GET SSE stream.
            let mut reply = response(StatusCode::METHOD_NOT_ALLOWED, Bytes::new());
            reply.headers_mut().insert("allow", "POST".parse().unwrap());
            return reply;
        }
        if parts
            .headers
            .get("mcp-session-id")
            .is_some_and(|sid| sid.as_bytes() != self.config.session_id.as_bytes())
        {
            return response(StatusCode::NOT_FOUND, Bytes::new());
        }
        let body = match body {
            Ok(Ok(body)) => body.to_bytes(),
            Ok(Err(_)) => return response(StatusCode::PAYLOAD_TOO_LARGE, Bytes::new()),
            Err(_) => return response(StatusCode::REQUEST_TIMEOUT, Bytes::new()),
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
            // Notifications must not execute a tool without a request ID.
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
                        "serverInfo": {"name": self.config.server_name, "version": self.config.server_version}
                    }),
                );
                reply
                    .headers_mut()
                    .insert("mcp-session-id", self.config.session_id.parse().unwrap());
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

    async fn attributed_owner(&self, attribution_id: &str) -> Option<AgentRef> {
        let deadline = Instant::now() + self.config.attribution_wait;
        loop {
            if let Some(owner) = self.owners.owner(attribution_id) {
                return Some(owner);
            }
            let now = Instant::now();
            if now >= deadline {
                return None;
            }
            // Runner stdout and HTTP can arrive in either order. Only the runner may
            // establish ownership; expiry must never turn an unknown caller into the head.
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
        let attribution_id = params["_meta"][self.config.metadata_key]
            .as_str()
            .unwrap_or_default();
        let owner = if attribution_id.is_empty() {
            None
        } else {
            self.attributed_owner(attribution_id).await
        };
        let Some(owner) = owner else {
            return tool_error(id, UNATTRIBUTABLE, &format!("{name}: {attribution_id}"));
        };
        let call_id = match self.config.call_id {
            CallId::Attribution => attribution_id.to_owned(),
            CallId::Sequence => format!(
                "{}-{}",
                self.config.session_id,
                self.calls.fetch_add(1, Ordering::Relaxed)
            ),
        };
        let deadline = self
            .carrier
            .call_deadline(name, &args)
            .unwrap_or(self.config.call_deadline);
        let carrier = self.carrier.clone();
        let tool = name.to_owned();
        // Dropping the connection or timing out must also cancel the scoped work.
        // JoinSet aborts its children on drop, unlike a detached JoinHandle.
        let mut calls = JoinSet::new();
        calls.spawn(async move { carrier.execute(owner, &tool, &call_id, args).await });
        let outcome = match tokio::time::timeout(deadline, calls.join_next()).await {
            Ok(Some(Ok(outcome))) => outcome,
            Ok(_) => return tool_error(id, OWNER_UNAVAILABLE, name),
            Err(_) => return tool_error(id, DEADLINE_EXCEEDED, name),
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
