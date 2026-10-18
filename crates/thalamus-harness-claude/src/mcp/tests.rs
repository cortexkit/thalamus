use super::*;
use async_trait::async_trait;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Method, Request, StatusCode};
use hyper_util::rt::TokioIo;
use serde_json::{json, Value};
use std::sync::Mutex;
use tokio::net::TcpStream;
use tokio::time::Instant;

#[derive(Default)]
struct Owners(Mutex<std::collections::HashMap<String, AgentRef>>);

impl Owners {
    fn insert(&self, id: &str, agent: &str) {
        self.0
            .lock()
            .unwrap()
            .insert(id.into(), AgentRef(agent.into()));
    }
}

impl ToolUseOwners for Owners {
    fn owner(&self, id: &str) -> Option<AgentRef> {
        self.0.lock().unwrap().get(id).cloned()
    }
}

type RecordedCall = (AgentRef, String, String, Value);

#[derive(Default)]
struct Carrier(Mutex<Vec<RecordedCall>>);

#[async_trait]
impl ToolCarrier for Carrier {
    async fn execute(
        &self,
        owner: AgentRef,
        name: &str,
        id: &str,
        args: Value,
    ) -> Result<Value, ToolError> {
        self.0
            .lock()
            .unwrap()
            .push((owner, name.into(), id.into(), args.clone()));
        Ok(json!({"echo": args}))
    }
}

fn catalog() -> Vec<ToolDefinition> {
    vec![ToolDefinition {
        name: "echo".into(),
        description: "Echo text through the scoped module carrier.".into(),
        input_schema: json!({"type":"object", "properties":{"text":{"type":"string"}}, "required":["text"]}),
    }]
}

async fn bind_server(wait: Duration) -> (McpServer, Arc<Owners>, Arc<Carrier>) {
    let owners = Arc::new(Owners::default());
    let carrier = Arc::new(Carrier::default());
    let server = McpServer::bind(catalog(), owners.clone(), carrier.clone(), wait)
        .await
        .unwrap();
    (server, owners, carrier)
}

async fn request(
    server: &McpServer,
    request: Request<Full<Bytes>>,
) -> (StatusCode, hyper::HeaderMap, Bytes) {
    let socket = TcpStream::connect(server.front.address()).await.unwrap();
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(socket))
        .await
        .unwrap();
    let task = tokio::spawn(connection);
    let response = sender.send_request(request).await.unwrap();
    let (parts, body) = response.into_parts();
    let bytes = body.collect().await.unwrap().to_bytes();
    task.abort();
    (parts.status, parts.headers, bytes)
}

async fn request_after_shutdown(
    address: std::net::SocketAddr,
    request: Request<Full<Bytes>>,
) -> Option<StatusCode> {
    let socket = TcpStream::connect(address).await.ok()?;
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(socket))
        .await
        .ok()?;
    let task = tokio::spawn(connection);
    let response = sender.send_request(request).await.ok();
    task.abort();
    response.map(|response| response.status())
}

fn post(server: &McpServer, method: &str, params: Value) -> Request<Full<Bytes>> {
    Request::builder()
        .method(Method::POST)
        .uri(server.endpoint())
        .header("authorization", server.authorization())
        .header("content-type", "application/json")
        .header("accept", "application/json, text/event-stream")
        .body(Full::new(Bytes::from(
            json!({"jsonrpc":"2.0", "id":7, "method":method, "params":params}).to_string(),
        )))
        .unwrap()
}

async fn rpc(server: &McpServer, method: &str, params: Value) -> Value {
    let (status, _, bytes) = request(server, post(server, method, params)).await;
    assert_eq!(status, StatusCode::OK);
    serde_json::from_slice(&bytes).unwrap()
}

fn call(id: &str, text: &str) -> Value {
    json!({"name":"echo", "arguments":{"text":text}, "_meta":{"claudecode/toolUseId":id, "progressToken":4}})
}

#[tokio::test]
async fn bearer_checked_on_every_request() {
    let (server, owners, carrier) = bind_server(Duration::ZERO).await;
    owners.insert("known", "head");
    for method in [
        "initialize",
        "tools/list",
        "tools/call",
        "notifications/initialized",
    ] {
        let mut req = post(&server, method, call("known", "secret"));
        req.headers_mut()
            .insert("authorization", "Bearer wrong".parse().unwrap());
        assert_eq!(
            request(&server, req).await.0,
            StatusCode::UNAUTHORIZED,
            "{method}"
        );
    }
    for method in [Method::GET, Method::DELETE, Method::POST] {
        let req = Request::builder()
            .method(method)
            .uri(server.endpoint())
            .body(Full::new(Bytes::new()))
            .unwrap();
        assert_eq!(request(&server, req).await.0, StatusCode::UNAUTHORIZED);
    }
    let mut duplicate = post(&server, "tools/list", json!({}));
    duplicate
        .headers_mut()
        .append("authorization", server.authorization().parse().unwrap());
    assert_eq!(
        request(&server, duplicate).await.0,
        StatusCode::UNAUTHORIZED
    );
    assert!(carrier.0.lock().unwrap().is_empty());
    let (other, _, _) = bind_server(Duration::ZERO).await;
    let mut cross_session = post(&server, "tools/list", json!({}));
    cross_session
        .headers_mut()
        .insert("authorization", other.authorization().parse().unwrap());
    assert_eq!(
        request(&server, cross_session).await.0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        rpc(&server, "tools/call", call("known", "allowed")).await["result"]["isError"],
        false
    );
    assert_eq!(carrier.0.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn head_and_subagent_share_session_but_not_scope() {
    let (server, owners, carrier) = bind_server(Duration::ZERO).await;
    owners.insert("toolu_head", "head-scope");
    owners.insert("toolu_sub", "worker-scope");
    let (status, headers, bytes) = request(
        &server,
        post(
            &server,
            "initialize",
            json!({"protocolVersion":"2025-06-18"}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let init: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(init["result"]["protocolVersion"], "2025-06-18");
    assert_eq!(
        init["result"]["capabilities"]["tools"]["listChanged"],
        false
    );
    for (id, text) in [("toolu_head", "head"), ("toolu_sub", "sub")] {
        let mut req = post(&server, "tools/call", call(id, text));
        req.headers_mut()
            .insert("mcp-session-id", headers["mcp-session-id"].clone());
        // A forged agent header cannot override attribution from the runner's tool-use table.
        req.headers_mut()
            .insert("x-claude-code-agent-id", "head-scope".parse().unwrap());
        let (status, _, bytes) = request(&server, req).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            serde_json::from_slice::<Value>(&bytes).unwrap()["result"]["isError"],
            false
        );
    }
    assert_eq!(
        *carrier.0.lock().unwrap(),
        vec![
            (
                AgentRef("head-scope".into()),
                "echo".into(),
                "toolu_head".into(),
                json!({"text":"head"})
            ),
            (
                AgentRef("worker-scope".into()),
                "echo".into(),
                "toolu_sub".into(),
                json!({"text":"sub"})
            ),
        ]
    );
}

#[tokio::test]
async fn parallel_calls_wait_for_their_own_tool_use_frames() {
    let (server, owners, carrier) = bind_server(Duration::from_secs(1)).await;
    let (first, second, ()) = tokio::join!(
        rpc(&server, "tools/call", call("late-head", "head")),
        rpc(&server, "tools/call", call("late-sub", "sub")),
        async {
            tokio::time::sleep(Duration::from_millis(30)).await;
            assert!(carrier.0.lock().unwrap().is_empty());
            owners.insert("late-sub", "worker");
            tokio::time::sleep(Duration::from_millis(20)).await;
            owners.insert("late-head", "head");
        }
    );
    assert_eq!(first["result"]["isError"], false);
    assert_eq!(second["result"]["isError"], false);
    let mut recorded = carrier.0.lock().unwrap().clone();
    recorded.sort_by(|a, b| a.2.cmp(&b.2));
    assert_eq!(
        recorded,
        vec![
            (
                AgentRef("head".into()),
                "echo".into(),
                "late-head".into(),
                json!({"text":"head"})
            ),
            (
                AgentRef("worker".into()),
                "echo".into(),
                "late-sub".into(),
                json!({"text":"sub"})
            ),
        ]
    );
}

#[tokio::test]
async fn unknown_tool_use_is_refused_after_bounded_wait() {
    let wait = Duration::from_millis(40);
    let (server, _, carrier) = bind_server(wait).await;
    let started = Instant::now();
    let result = rpc(&server, "tools/call", call("never-seen", "forbidden")).await;
    assert!(started.elapsed() >= wait);
    assert!(started.elapsed() < Duration::from_secs(2));
    assert_eq!(
        result["result"]["isError"], true,
        "unattributable calls must be refused"
    );
    assert_eq!(
        result["result"]["content"][0]["text"],
        "unattributable_tool_call: echo: never-seen"
    );
    assert!(carrier.0.lock().unwrap().is_empty());
}

#[tokio::test]
async fn missing_meta_and_unselected_tools_never_reach_carrier() {
    let (server, owners, carrier) = bind_server(Duration::ZERO).await;
    owners.insert("known", "head");
    for meta in [
        Value::Null,
        json!({}),
        json!({"claudecode/toolUseId":7}),
        json!({"claudecode/toolUseId":""}),
    ] {
        let result = rpc(&server, "tools/call", json!({"name":"echo", "_meta":meta})).await;
        assert_eq!(result["result"]["isError"], true);
        assert!(result["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .starts_with("unattributable_tool_call:"));
    }
    let mut params = call("known", "no");
    params["name"] = "not-in-catalog".into();
    assert_eq!(
        rpc(&server, "tools/call", params).await["result"]["content"][0]["text"],
        "tool_not_selected: not-in-catalog"
    );
    let mut params = call("known", "no");
    params["arguments"] = Value::Null;
    assert_eq!(
        rpc(&server, "tools/call", params).await["error"]["code"],
        -32602
    );
    assert!(carrier.0.lock().unwrap().is_empty());
}

#[tokio::test]
async fn frozen_tool_list_is_byte_stable_with_many_tools() {
    let mut tools = catalog();
    for n in 0..256 {
        let mut tool = tools[0].clone();
        tool.name = format!("tool_{n}");
        tools.push(tool);
    }
    let server = McpServer::bind(
        tools.clone(),
        Arc::new(Owners::default()),
        Arc::new(Carrier::default()),
        Duration::ZERO,
    )
    .await
    .unwrap();
    tools[0].name = "changed-after-freeze".into();
    let first = request(&server, post(&server, "tools/list", json!({})))
        .await
        .2;
    for _ in 0..8 {
        assert_eq!(
            request(&server, post(&server, "tools/list", json!({})))
                .await
                .2,
            first
        );
    }
    let list: Value = serde_json::from_slice(&first).unwrap();
    assert_eq!(list["result"]["tools"].as_array().unwrap().len(), 257);
    assert_eq!(list["result"]["tools"][0]["name"], "echo");
    assert_eq!(
        list["result"]["tools"][0]["inputSchema"],
        catalog()[0].input_schema
    );
}

#[tokio::test]
async fn sessions_are_independent_and_shutdown_closes_listener() {
    let (one, _, _) = bind_server(Duration::ZERO).await;
    let (two, _, _) = bind_server(Duration::ZERO).await;
    assert_eq!(one.front.address().ip(), std::net::Ipv4Addr::LOCALHOST);
    assert_ne!(one.front.address().port(), two.front.address().port());
    assert_ne!(one.authorization(), two.authorization());
    let mut req = post(&two, "tools/list", json!({}));
    req.headers_mut()
        .insert("mcp-session-id", one.front.session_id().parse().unwrap());
    assert_eq!(request(&two, req).await.0, StatusCode::NOT_FOUND);
    let address = one.front.address();
    let mut shutdown_probe = post(&one, "tools/list", json!({}));
    shutdown_probe
        .headers_mut()
        .insert("mcp-session-id", one.front.session_id().parse().unwrap());
    one.shutdown().await;
    if let Some(status) = request_after_shutdown(address, shutdown_probe).await {
        assert!(
            status == StatusCode::UNAUTHORIZED || status == StatusCode::NOT_FOUND,
            "shutdown server answered with status {status}"
        );
    }
}

#[tokio::test]
async fn invalid_catalogs_are_rejected_before_listening() {
    let tool = catalog().remove(0);
    let mut invalid = tool.clone();
    invalid.input_schema = json!({"type":"string"});
    for tools in [vec![tool.clone(), tool], vec![invalid]] {
        assert!(McpServer::bind(
            tools,
            Arc::new(Owners::default()),
            Arc::new(Carrier::default()),
            Duration::ZERO
        )
        .await
        .is_err());
    }
}

#[path = "live.rs"]
mod live;

#[path = "wire.rs"]
mod wire;

#[path = "security.rs"]
mod security;
