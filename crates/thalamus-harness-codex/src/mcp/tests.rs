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
pub(crate) struct Owners(Mutex<std::collections::HashMap<String, AgentRef>>);

impl Owners {
    pub(crate) fn insert(&self, thread: &str, agent: &str) {
        self.0
            .lock()
            .unwrap()
            .insert(thread.into(), AgentRef(agent.into()));
    }
}

impl ThreadOwners for Owners {
    fn owner(&self, thread: &str) -> Option<AgentRef> {
        self.0.lock().unwrap().get(thread).cloned()
    }
}

pub(crate) type RecordedCall = (AgentRef, String, String, Value);

/// The module side of the front in these tests. `mode` picks how it answers: echo the
/// arguments, sleep past any deadline, panic (a crashed owner), or report the owner down.
#[derive(Default)]
pub(crate) struct Carrier {
    pub(crate) calls: Mutex<Vec<RecordedCall>>,
    pub(crate) mode: Mutex<CarrierMode>,
    /// Set when a slow call ran to completion instead of being aborted at its deadline.
    pub(crate) finished_late: std::sync::atomic::AtomicBool,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum CarrierMode {
    #[default]
    Echo,
    Slow,
    Panic,
    Down,
}

#[async_trait]
impl ToolCarrier for Carrier {
    async fn execute(
        &self,
        owner: AgentRef,
        name: &str,
        id: &str,
        args: Value,
    ) -> Result<Value, ToolError> {
        self.calls
            .lock()
            .unwrap()
            .push((owner, name.into(), id.into(), args.clone()));
        let mode = *self.mode.lock().unwrap();
        match mode {
            CarrierMode::Echo => Ok(json!({"echo": args})),
            CarrierMode::Slow => {
                tokio::time::sleep(Duration::from_secs(5)).await;
                self.finished_late
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                Ok(json!({"late": true}))
            }
            CarrierMode::Panic => panic!("synthetic owner crash"),
            CarrierMode::Down => Err(ToolError {
                code: OWNER_UNAVAILABLE.into(),
                message: "owner process exited".into(),
            }),
        }
    }
}

pub(crate) fn catalog() -> Vec<ToolDefinition> {
    vec![ToolDefinition {
        name: "echo".into(),
        description: "Echo text through the scoped module carrier.".into(),
        input_schema: json!({"type":"object", "properties":{"text":{"type":"string"}}, "required":["text"]}),
    }]
}

fn limits(attribution_wait: Duration, call_deadline: Duration) -> Limits {
    Limits {
        attribution_wait,
        call_deadline,
    }
}

async fn bind_server(limits: Limits) -> (McpServer, Arc<Owners>, Arc<Carrier>) {
    let owners = Arc::new(Owners::default());
    let carrier = Arc::new(Carrier::default());
    let server = McpServer::bind(catalog(), owners.clone(), carrier.clone(), limits)
        .await
        .unwrap();
    (server, owners, carrier)
}

async fn quick_server() -> (McpServer, Arc<Owners>, Arc<Carrier>) {
    bind_server(limits(Duration::ZERO, Duration::from_secs(5))).await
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

/// A `tools/call` shaped like Codex 0.144.0's: `_meta.threadId` names the calling session's
/// thread, beside its turn metadata.
fn call(thread: &str, text: &str) -> Value {
    json!({"name":"echo", "arguments":{"text":text}, "_meta":{"threadId":thread, "x-codex-turn-metadata":{"turn_id":"U"}, "progressToken":4}})
}

fn text(result: &Value) -> &str {
    result["result"]["content"][0]["text"].as_str().unwrap()
}

#[tokio::test]
async fn bearer_checked_on_every_request() {
    let (server, owners, carrier) = quick_server().await;
    owners.insert("T-head", "head");
    for method in [
        "initialize",
        "tools/list",
        "tools/call",
        "notifications/initialized",
    ] {
        let mut req = post(&server, method, call("T-head", "secret"));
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
    assert!(carrier.calls.lock().unwrap().is_empty());
    // Every refused request is counted, and none of them as authorized.
    assert_eq!(server.request_counts().snapshot(), (0, 8));
    let (other, _, _) = quick_server().await;
    let mut cross_session = post(&server, "tools/call", call("T-head", "other"));
    cross_session
        .headers_mut()
        .insert("authorization", other.authorization().parse().unwrap());
    assert_eq!(
        request(&server, cross_session).await.0,
        StatusCode::UNAUTHORIZED
    );
    assert!(carrier.calls.lock().unwrap().is_empty());
    let allowed = rpc(&server, "tools/call", call("T-head", "allowed")).await;
    assert_eq!(allowed["result"]["isError"], false);
    assert_eq!(text(&allowed), r#"{"echo":{"text":"allowed"}}"#);
    assert_eq!(server.request_counts().snapshot(), (1, 9));
    assert_eq!(carrier.calls.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn head_and_subagent_threads_share_the_front_but_not_scope() {
    let (server, owners, carrier) = quick_server().await;
    owners.insert("T-head", "head-scope");
    owners.insert("T-sub", "worker-scope");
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
    assert_eq!(init["result"]["serverInfo"]["name"], "thalamus");
    for (thread, text) in [("T-head", "head"), ("T-sub", "sub")] {
        let mut params = call(thread, text);
        // A model-supplied argument cannot override attribution from the owner table.
        params["arguments"]["threadId"] = json!("T-head");
        let mut req = post(&server, "tools/call", params);
        req.headers_mut()
            .insert("mcp-session-id", headers["mcp-session-id"].clone());
        let (status, _, bytes) = request(&server, req).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            serde_json::from_slice::<Value>(&bytes).unwrap()["result"]["isError"],
            false
        );
    }
    let calls = carrier.calls.lock().unwrap().clone();
    let owners: Vec<_> = calls
        .iter()
        .map(|c| (c.0.clone(), c.3["text"].clone()))
        .collect();
    assert_eq!(
        owners,
        vec![
            (AgentRef("head-scope".into()), json!("head")),
            (AgentRef("worker-scope".into()), json!("sub")),
        ]
    );
    // Codex sends no native call id, so the front gives each call its own key.
    assert_ne!(calls[0].2, calls[1].2);
}

#[tokio::test]
async fn concurrent_calls_wait_for_their_own_thread_registration() {
    let (server, owners, carrier) =
        bind_server(limits(Duration::from_secs(1), Duration::from_secs(5))).await;
    owners.insert("T-head", "head");
    let (first, second, third, ()) = tokio::join!(
        rpc(&server, "tools/call", call("T-head", "head")),
        rpc(&server, "tools/call", call("T-sub-late", "sub")),
        rpc(&server, "tools/call", call("T-head", "head-again")),
        async {
            tokio::time::sleep(Duration::from_millis(40)).await;
            assert!(carrier
                .calls
                .lock()
                .unwrap()
                .iter()
                .all(|c| c.0 == AgentRef("head".into())));
            owners.insert("T-sub-late", "worker");
        }
    );
    for result in [&first, &second, &third] {
        assert_eq!(result["result"]["isError"], false, "{result}");
    }
    let mut recorded: Vec<_> = carrier
        .calls
        .lock()
        .unwrap()
        .iter()
        .map(|c| (c.3["text"].as_str().unwrap().to_owned(), c.0.clone()))
        .collect();
    recorded.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        recorded,
        vec![
            ("head".into(), AgentRef("head".into())),
            ("head-again".into(), AgentRef("head".into())),
            ("sub".into(), AgentRef("worker".into())),
        ]
    );
}

#[tokio::test]
async fn unattributable_calls_are_refused_and_never_reach_the_module() {
    let wait = Duration::from_millis(40);
    let (server, owners, carrier) = bind_server(limits(wait, Duration::from_secs(5))).await;
    owners.insert("T-head", "head");
    let started = Instant::now();
    let result = rpc(
        &server,
        "tools/call",
        call("T-never-registered", "forbidden"),
    )
    .await;
    assert!(started.elapsed() >= wait);
    assert!(started.elapsed() < Duration::from_secs(2));
    assert_eq!(
        result["result"]["isError"], true,
        "unattributable calls must be refused"
    );
    assert_eq!(
        text(&result),
        "unattributable_tool_call: echo: T-never-registered"
    );
    for meta in [
        Value::Null,
        json!({}),
        json!({"threadId":7}),
        json!({"threadId":""}),
        // Codex's turn metadata alone does not name a thread this front can attribute.
        json!({"x-codex-turn-metadata":{"turn_id":"U"}}),
    ] {
        let result = rpc(
            &server,
            "tools/call",
            json!({"name":"echo", "arguments":{"text":"x"}, "_meta":meta}),
        )
        .await;
        assert_eq!(result["result"]["isError"], true);
        assert!(
            text(&result).starts_with("unattributable_tool_call:"),
            "{meta}"
        );
    }
    let mut params = call("T-head", "no");
    params["name"] = "not-in-catalog".into();
    assert_eq!(
        text(&rpc(&server, "tools/call", params).await),
        "tool_not_selected: not-in-catalog"
    );
    let mut params = call("T-head", "no");
    params["arguments"] = json!([1]);
    assert_eq!(
        rpc(&server, "tools/call", params).await["error"]["code"],
        -32602
    );
    assert!(carrier.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_call_past_its_deadline_fails_by_name_and_is_stopped() {
    let deadline = Duration::from_millis(100);
    let (server, owners, carrier) = bind_server(limits(Duration::ZERO, deadline)).await;
    owners.insert("T-head", "head");
    *carrier.mode.lock().unwrap() = CarrierMode::Slow;
    let started = Instant::now();
    let result = rpc(&server, "tools/call", call("T-head", "slow")).await;
    assert!(started.elapsed() >= deadline);
    assert!(started.elapsed() < Duration::from_secs(3));
    assert_eq!(result["result"]["isError"], true);
    assert_eq!(text(&result), "tool_deadline_exceeded: echo");
    assert_eq!(carrier.calls.lock().unwrap().len(), 1);
    // The module call was aborted at the deadline rather than left running.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!carrier
        .finished_late
        .load(std::sync::atomic::Ordering::SeqCst));
}

#[tokio::test]
async fn a_down_owner_fails_the_call_by_name() {
    let (server, owners, carrier) = quick_server().await;
    owners.insert("T-head", "head");
    *carrier.mode.lock().unwrap() = CarrierMode::Down;
    let result = rpc(&server, "tools/call", call("T-head", "x")).await;
    assert_eq!(result["result"]["isError"], true);
    assert_eq!(
        text(&result),
        "tool_owner_unavailable: echo: owner process exited"
    );
    *carrier.mode.lock().unwrap() = CarrierMode::Panic;
    let result = rpc(&server, "tools/call", call("T-head", "x")).await;
    assert_eq!(result["result"]["isError"], true);
    assert_eq!(text(&result), "tool_owner_unavailable: echo");
    // The front keeps serving after a crashed owner.
    *carrier.mode.lock().unwrap() = CarrierMode::Echo;
    assert_eq!(
        rpc(&server, "tools/call", call("T-head", "x")).await["result"]["isError"],
        false
    );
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
        Limits::default(),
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
    assert_eq!(server.binding().tools.len(), 257);
    assert_eq!(server.binding().tools[0], "echo");
}

#[tokio::test]
async fn binding_names_this_front_and_outlasts_its_deadlines() {
    let (server, _, _) = bind_server(limits(Duration::from_secs(1), Duration::from_secs(60))).await;
    let binding = server.binding();
    binding.validate().unwrap();
    assert_eq!(binding.endpoint, server.endpoint());
    assert_eq!(binding.authorization, server.authorization());
    assert_eq!(binding.tools, vec!["echo".to_string()]);
    assert_eq!(binding.tool_timeout_sec, 66);
}

#[tokio::test]
async fn sessions_are_independent_and_shutdown_closes_listener() {
    let (one, _, _) = quick_server().await;
    let (two, _, _) = quick_server().await;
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
async fn invalid_catalogs_and_deadlines_are_rejected_before_listening() {
    let tool = catalog().remove(0);
    let mut invalid = tool.clone();
    invalid.input_schema = json!({"type":"string"});
    let mut unsafe_name = tool.clone();
    unsafe_name.name = "echo\"]\nrequired = false".into();
    for tools in [
        vec![tool.clone(), tool.clone()],
        vec![invalid],
        vec![unsafe_name],
    ] {
        assert!(McpServer::bind(
            tools,
            Arc::new(Owners::default()),
            Arc::new(Carrier::default()),
            Limits::default(),
        )
        .await
        .is_err());
    }
    assert!(McpServer::bind(
        vec![tool],
        Arc::new(Owners::default()),
        Arc::new(Carrier::default()),
        limits(Duration::ZERO, Duration::ZERO),
    )
    .await
    .is_err());
}

/// A real front on its own Tokio runtime, for the live tests that drive the synchronous
/// `Host` and runner against a real Codex: the runtime's worker threads serve the front
/// while the test thread blocks on Codex.
pub(crate) struct LiveFront {
    pub(crate) server: McpServer,
    // Read only by the Linux-only live tests; the macOS test build still constructs it.
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    pub(crate) owners: Arc<Owners>,
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    pub(crate) carrier: Arc<Carrier>,
    // Declared last so it is dropped after the server's accept task is aborted.
    _runtime: tokio::runtime::Runtime,
}
impl LiveFront {
    pub(crate) fn start() -> Self {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let owners = Arc::new(Owners::default());
        let carrier = Arc::new(Carrier::default());
        let server = runtime
            .block_on(McpServer::bind(
                catalog(),
                owners.clone(),
                carrier.clone(),
                Limits {
                    attribution_wait: DEFAULT_ATTRIBUTION_WAIT,
                    call_deadline: Duration::from_secs(20),
                },
            ))
            .unwrap();
        Self {
            server,
            owners,
            carrier,
            _runtime: runtime,
        }
    }
}

/// The same front for every launch, as a module would hand back the session's front.
impl crate::runner::ToolFronts for LiveFront {
    fn front(
        &self,
        _: &thalamus_harness::contract::HostHandle,
        _: &crate::runner::LaunchMode,
    ) -> Result<crate::config::ToolFrontBinding, crate::runner::LaunchError> {
        Ok(self.server.binding())
    }
}

#[path = "live_tests.rs"]
mod live_tests;

#[path = "wire.rs"]
mod wire;

#[path = "security.rs"]
mod security;
