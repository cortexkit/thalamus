//! The MCP server over its loopback listener, as Claude Code reaches it: the session
//! token, the protocol, the tool list, calls with their progress, cancellation and the
//! closing of a call's stream. A scripted [`Fake`] stands in for the tool lane, except in
//! the tests that run a call through the module's own lane.
use super::*;
use crate::RunnerAssembly;
use http_body_util::BodyExt;
use hyper::body::Incoming;
use hyper_util::rt::TokioIo;
use std::time::Instant;

pub(crate) mod cut_note;
mod keyed;
mod real;

/// Short enough that a test sees several progress notifications in well under a second.
const TEST_KEEPALIVE: Duration = Duration::from_millis(25);

/// A scripted tool lane: its tools, and for each call a number of steps that answer
/// `pending` before the call settles with `answer` (never, when `held` is `None`).
struct Fake {
    tools: Vec<Value>,
    held: Option<usize>,
    answer: Value,
    steps: Mutex<Vec<(CallStep, Value)>>,
    lists: AtomicU64,
}

impl Fake {
    fn new(tools: Vec<Value>, held: Option<usize>, answer: Value) -> Arc<Self> {
        Arc::new(Self {
            tools,
            held,
            answer,
            steps: Mutex::default(),
            lists: AtomicU64::new(0),
        })
    }
    fn steps(&self) -> Vec<(CallStep, Value)> {
        self.steps.lock().unwrap().clone()
    }
    fn kinds(&self) -> Vec<CallStep> {
        self.steps().into_iter().map(|(step, _)| step).collect()
    }
}

#[async_trait::async_trait]
impl PlanTools for Fake {
    async fn list(&self) -> Result<Vec<Value>, &'static str> {
        self.lists.fetch_add(1, Ordering::SeqCst);
        Ok(self.tools.clone())
    }
    async fn step(&self, step: CallStep, call: &Value) -> Result<Value, &'static str> {
        let earlier = {
            let mut steps = self.steps.lock().unwrap();
            let earlier = steps
                .iter()
                .filter(|(kind, _)| *kind != CallStep::Stop)
                .count();
            steps.push((step, call.clone()));
            earlier
        };
        if step == CallStep::Stop {
            return Ok(json!({"accepted": true}));
        }
        // Each step waits a while before it answers, as the lane's own does.
        tokio::time::sleep(Duration::from_millis(40)).await;
        match self.held {
            Some(pending) if earlier >= pending => Ok(self.answer.clone()),
            _ => Ok(json!({"pending": true})),
        }
    }
}

fn echo_tool() -> Value {
    json!({"name": "echo", "module_id": "aft", "description": "Echo the given text back.",
        "input_schema": {"type": "object", "properties": {"text": {"type": "string"}}, "required": ["text"]}})
}

/// Call keys as a test sets them: a `tool_use` id is keyed under the response `msg_test`
/// unless the test gave it another key, or none; `stored` holds the keys whose results
/// Claude Code stored, and `steps` the model step of the run each response is, by its id.
/// `refused` takes each call the gate refused at the run's step limit, with its answer.
#[derive(Default)]
pub(super) struct Keys {
    pub(super) set: Mutex<HashMap<String, Result<String, Unkeyed>>>,
    pub(super) stored: Mutex<std::collections::BTreeSet<String>>,
    pub(super) steps: Mutex<HashMap<String, u64>>,
    pub(super) refused: Mutex<Vec<(String, Value)>>,
}

#[async_trait::async_trait]
impl CallKeys for Keys {
    async fn key(&self, tool_use: &str) -> Result<String, Unkeyed> {
        self.set
            .lock()
            .unwrap()
            .get(tool_use)
            .cloned()
            .unwrap_or_else(|| Ok(format!("msg_test/{tool_use}")))
    }

    async fn result_stored(&self, key: &str) -> Result<bool, ()> {
        Ok(self.stored.lock().unwrap().contains(key))
    }

    fn step_of(&self, key: &str) -> Option<u64> {
        let (message, _) = key.split_once('/')?;
        self.steps.lock().unwrap().get(message).copied()
    }

    fn refused_at_step_limit(&self, key: &str, content: &Value) {
        self.refused
            .lock()
            .unwrap()
            .push((key.to_owned(), content.clone()));
    }
}

fn completed(text: &str) -> Value {
    json!({"result": {"outcome": "completed", "result": {"content": [{"type": "text", "text": text}]}}})
}

struct Served {
    server: Arc<Server>,
    listener: Listener,
}

async fn serve() -> Served {
    set_keepalive_for_test(TEST_KEEPALIVE);
    let server = Server::new();
    let listener = listen(server.clone()).await.unwrap();
    Served { server, listener }
}

/// A connection that couldn't be accepted (the module ran short of file descriptors, say)
/// leaves the server serving the next one.
#[tokio::test]
async fn a_failed_accept_leaves_the_server_serving() {
    let socket = Arc::new(
        tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap(),
    );
    let url = format!("http://{}", socket.local_addr().unwrap());
    let failed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let serving = tokio::spawn(super::serve(
        move || {
            let (socket, failed) = (socket.clone(), failed.clone());
            async move {
                if !failed.swap(true, Ordering::SeqCst) {
                    return Err(std::io::Error::from_raw_os_error(libc::EMFILE));
                }
                socket.accept().await.map(|(stream, _)| stream)
            }
        },
        Server::new(),
        super::MAX_CONNECTIONS,
    ));
    // No token: the server's own refusal shows it answered.
    let answered = tokio::time::timeout(
        Duration::from_secs(5),
        exchange(&url, request(Method::POST, None, &json!({}))),
    )
    .await;
    serving.abort();
    let (status, _, _) = answered.expect("the connection after the failed accept is served");
    assert_eq!(status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn mcp_refuses_invalid_request_heads_without_waiting_for_the_body() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let served = serve().await;
    let token = served
        .server
        .admit("s1", Fake::new(vec![], Some(0), completed("unused")));
    for (path, origin, token, status, reason) in [
        (
            "/other",
            "",
            token.as_str(),
            "404",
            "mcp_path_not_found: path",
        ),
        (
            PATH,
            "Origin: http://example.com\r\n",
            token.as_str(),
            "403",
            "mcp_origin_refused: Origin",
        ),
        (
            PATH,
            "",
            "wrong",
            "403",
            "mcp_token_refused: x-thalamus-session-token",
        ),
    ] {
        let mut stream = tokio::net::TcpStream::connect(&served.listener.url[7..])
            .await
            .unwrap();
        // Keep the write side open but send only the head. A server that reads the body
        // before admission waits for its upload deadline instead of refusing at once.
        stream.write_all(format!(
            "POST {path} HTTP/1.1\r\nHost: localhost\r\n{origin}{TOKEN_HEADER}: {token}\r\nContent-Length: 128\r\n\r\n"
        ).as_bytes()).await.unwrap();
        let mut response = String::new();
        tokio::time::timeout(Duration::from_secs(2), stream.read_to_string(&mut response))
            .await
            .expect("the refusal must not wait for a body")
            .unwrap();
        assert!(
            response.starts_with(&format!("HTTP/1.1 {status} ")),
            "{response}"
        );
        assert!(response.contains("connection: close\r\n"), "{response}");
        assert!(response.ends_with(reason), "{response}");
    }
}

#[tokio::test]
async fn mcp_closes_new_connections_when_the_listener_is_at_capacity() {
    use tokio::io::AsyncReadExt;

    let socket = Arc::new(
        tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap(),
    );
    let address = socket.local_addr().unwrap();
    let server = Server::new();
    let token = server.admit("s1", Fake::new(vec![], Some(0), completed("unused")));
    let serving = tokio::spawn(super::serve(
        move || {
            let socket = socket.clone();
            async move { socket.accept().await.map(|(stream, _)| stream) }
        },
        server,
        1,
    ));
    let (response, connection) = send(
        &format!("http://{address}"),
        request(Method::GET, Some(&token), &json!({})),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut extra = tokio::net::TcpStream::connect(address).await.unwrap();
    let mut byte = [0];
    let result = tokio::time::timeout(Duration::from_secs(2), extra.read(&mut byte)).await;
    connection.abort();
    serving.abort();
    assert_eq!(
        result
            .expect("the listener must close the excess socket")
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn mcp_closes_idle_and_partial_request_heads_at_the_header_deadline() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let served = serve().await;
    let address = &served.listener.url[7..];
    let check = |head: &'static [u8]| async move {
        let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
        stream.write_all(head).await.unwrap();
        let mut response = Vec::new();
        assert!(
            tokio::time::timeout(Duration::from_millis(50), stream.read_to_end(&mut response))
                .await
                .is_err()
        );
        tokio::time::timeout(
            super::HEADER_DEADLINE + Duration::from_secs(3),
            stream.read_to_end(&mut response),
        )
        .await
        .expect("the header deadline must close the connection")
        .unwrap();
    };
    tokio::join!(check(b""), check(b"POST /mcp HTTP/1.1\r\nHost:"));
}

/// A request to the server, with the token header when one is given.
fn request(method: Method, token: Option<&str>, body: &Value) -> Request<Full<Bytes>> {
    let mut builder = Request::builder()
        .method(method)
        .uri(PATH)
        .header("host", "127.0.0.1")
        .header("content-type", "application/json")
        .header("accept", "application/json, text/event-stream");
    if let Some(token) = token {
        builder = builder.header(TOKEN_HEADER, token);
    }
    builder
        .body(Full::new(Bytes::from(body.to_string())))
        .unwrap()
}

/// Send `request` on a connection of its own; the connection's task is answered too, so a
/// test can close the connection under a response.
async fn send(
    url: &str,
    request: Request<Full<Bytes>>,
) -> (Response<Incoming>, tokio::task::JoinHandle<()>) {
    let stream = tokio::net::TcpStream::connect(url.strip_prefix("http://").unwrap())
        .await
        .unwrap();
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .unwrap();
    let connection = tokio::spawn(async move {
        let _ = connection.await;
    });
    (sender.send_request(request).await.unwrap(), connection)
}

async fn exchange(url: &str, request: Request<Full<Bytes>>) -> (StatusCode, String, String) {
    let (response, _connection) = send(url, request).await;
    let status = response.status();
    let kind = response
        .headers()
        .get("content-type")
        .map(|value| value.to_str().unwrap().to_owned())
        .unwrap_or_default();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    (status, kind, String::from_utf8(body.to_vec()).unwrap())
}

fn message(method: &str, id: Value, params: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params})
}

async fn rpc(url: &str, token: &str, method: &str, params: Value) -> Value {
    let (status, kind, body) = exchange(
        url,
        request(
            Method::POST,
            Some(token),
            &message(method, json!(1), params),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(kind, "application/json");
    serde_json::from_str(&body).unwrap()
}

fn call_params(name: &str, tool_use: Option<&str>, progress: Option<Value>) -> Value {
    let mut meta = serde_json::Map::new();
    if let Some(id) = tool_use {
        meta.insert(TOOL_USE_ID.into(), json!(id));
    }
    if let Some(token) = progress {
        meta.insert("progressToken".into(), token);
    }
    json!({"name": name, "arguments": {"text": "hello"}, "_meta": meta})
}

/// The JSON-RPC messages in a stream's text, in order; comments are left out.
fn events(text: &str) -> Vec<Value> {
    text.split("\n\n")
        .filter_map(|event| {
            let data: Vec<&str> = event
                .lines()
                .filter_map(|line| line.strip_prefix("data: "))
                .collect();
            (!data.is_empty()).then(|| serde_json::from_str(&data.join("\n")).unwrap())
        })
        .collect()
}

/// Read a stream until `done` holds for its text, or it ends; answers the text and
/// whether it ended.
async fn read_until(body: &mut Incoming, done: impl Fn(&str) -> bool) -> (String, bool) {
    let mut text = String::new();
    let deadline = Instant::now() + Duration::from_secs(10);
    while !done(&text) {
        assert!(Instant::now() < deadline, "the stream stalled: {text}");
        match tokio::time::timeout(Duration::from_secs(10), body.frame())
            .await
            .unwrap()
        {
            Some(frame) => {
                if let Ok(data) = frame.unwrap().into_data() {
                    text.push_str(std::str::from_utf8(&data).unwrap());
                }
            }
            None => return (text, true),
        }
    }
    (text, false)
}

async fn eventually(what: &str, check: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !check() {
        assert!(Instant::now() < deadline, "never: {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[test]
fn the_config_names_the_server_its_address_and_the_session_token() {
    let config = config_for("http://127.0.0.1:4100", "abc");
    assert_eq!(
        config,
        json!({"mcpServers": {"thalamus": {"type": "http", "url": "http://127.0.0.1:4100/mcp",
            "headers": {TOKEN_HEADER: "abc"}, "alwaysLoad": true}}})
    );
    // Claude Code prefixes the tools by this server name, as the tool-name rule says.
    assert_eq!(
        crate::claude_code::tool_names::model_name(&crate::claude_code::tool_names::claude_name(
            "echo"
        )),
        Some("echo")
    );
    assert!(config["mcpServers"]
        .as_object()
        .unwrap()
        .contains_key(crate::claude_code::tool_names::SERVER));
}

#[tokio::test]
async fn initialize_answers_a_revision_claude_code_speaks() {
    let served = serve().await;
    let token = served
        .server
        .admit("s1", Fake::new(vec![], None, json!({})));
    let url = &served.listener.url;
    for (asked, answered) in [
        ("2025-11-25", "2025-11-25"),
        ("2025-06-18", "2025-06-18"),
        ("2025-03-26", "2025-03-26"),
        ("2099-01-01", "2025-11-25"),
    ] {
        let reply = rpc(
            url,
            &token,
            "initialize",
            json!({"protocolVersion": asked, "capabilities": {},
            "clientInfo": {"name": "claude-code", "version": crate::claude_code::process::PINNED_VERSION}}),
        )
        .await;
        assert_eq!(reply["id"], 1);
        assert_eq!(reply["result"]["protocolVersion"], answered, "{asked}");
        assert_eq!(
            reply["result"]["capabilities"],
            json!({"tools": {"listChanged": true}})
        );
        assert_eq!(reply["result"]["serverInfo"]["name"], "thalamus");
        // No instructions: Claude Code would put them in front of the model.
        assert!(reply["result"].get("instructions").is_none());
    }
    assert_eq!(
        rpc(url, &token, "ping", json!({})).await["result"],
        json!({})
    );
    // The later revision's discovery is not answered, so Claude Code speaks an earlier one.
    let discover = rpc(url, &token, "server/discover", json!({})).await;
    assert_eq!(discover["error"]["code"], METHOD_NOT_FOUND);
    assert_eq!(
        rpc(url, &token, "resources/list", json!({})).await["error"]["code"],
        METHOD_NOT_FOUND
    );
}

#[tokio::test]
async fn a_session_is_told_on_its_event_stream_that_its_tools_changed() {
    let served = serve().await;
    let fake = Fake::new(vec![echo_tool()], None, json!({}));
    let token = served.server.admit("s1", fake.clone());
    let other = served
        .server
        .admit("s2", Fake::new(vec![echo_tool()], None, json!({})));
    let url = &served.listener.url;
    // Before Claude Code opened its event stream, nothing can carry the news.
    let started = Instant::now();
    assert!(
        !served
            .server
            .list_changed("s1", Duration::from_secs(5))
            .await
    );
    assert!(started.elapsed() < Duration::from_secs(1));

    let (response, connection) = send(url, request(Method::GET, Some(&token), &json!({}))).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["content-type"], "text/event-stream");
    let mut stream = response.into_body();
    let (opened, ended) = read_until(&mut stream, |text| text.contains(": open")).await;
    assert!(!ended, "{opened}");
    let (other_stream, _other_connection) =
        send(url, request(Method::GET, Some(&other), &json!({}))).await;
    let mut other_stream = other_stream.into_body();

    // Told, Claude Code asks for its tools again, and the change's sender learns it did.
    let server = served.server.clone();
    let told = tokio::spawn(async move { server.list_changed("s1", Duration::from_secs(5)).await });
    let (text, _) = read_until(&mut stream, |text| {
        text.contains("notifications/tools/list_changed")
    })
    .await;
    assert_eq!(
        events(&text),
        [json!({"jsonrpc": "2.0", "method": "notifications/tools/list_changed"})]
    );
    let lists = fake.lists.load(Ordering::SeqCst);
    rpc(url, &token, "tools/list", json!({})).await;
    assert!(
        told.await.unwrap(),
        "the list asked for after the news counts"
    );
    assert_eq!(fake.lists.load(Ordering::SeqCst), lists + 1);
    // The other session's stream heard nothing of it.
    let (text, _) = read_until(&mut other_stream, |text| text.contains(": open")).await;
    assert!(events(&text).is_empty(), "{text}");

    // A process that doesn't ask again in time leaves the sender to start it again.
    assert!(
        !served
            .server
            .list_changed("s1", Duration::from_millis(200))
            .await
    );

    // An idle stream carries a comment now and then, so it isn't taken for a dead one.
    let (text, ended) = read_until(&mut stream, |text| text.matches(": open").count() >= 2).await;
    assert!(!ended, "{text}");

    // A stream Claude Code closed carries nothing more.
    drop(stream);
    connection.abort();
    let admitted = served
        .server
        .sessions
        .lock()
        .unwrap()
        .iter()
        .find(|admitted| admitted.session == "s1")
        .cloned()
        .unwrap();
    eventually("the server sees the stream closed", || {
        admitted
            .events
            .lock()
            .unwrap()
            .iter()
            .all(|events| events.is_closed())
    })
    .await;
    let started = Instant::now();
    assert!(
        !served
            .server
            .list_changed("s1", Duration::from_secs(5))
            .await
    );
    assert!(started.elapsed() < Duration::from_secs(1));
}

/// A client with two MCP connections, each keeping an event stream open, is told on both
/// that its tools changed, and the sender waits until it has listed them once for each.
/// With only one stream open, one connection would keep its old list, so it isn't told.
#[tokio::test]
async fn a_client_is_told_on_every_event_stream_and_lists_again_on_each() {
    let served = serve().await;
    let token = served
        .server
        .admit("s1", Fake::new(vec![echo_tool()], None, json!({})));
    let url = &served.listener.url;
    let (first, _first_connection) =
        send(url, request(Method::GET, Some(&token), &json!({}))).await;
    let mut first = first.into_body();
    read_until(&mut first, |text| text.contains(": open")).await;
    let started = Instant::now();
    assert!(served
        .server
        .list_changed_on_connections(&token, 2, Duration::from_secs(5))
        .await
        .is_none());
    assert!(started.elapsed() < Duration::from_secs(1));

    let (second, _second_connection) =
        send(url, request(Method::GET, Some(&token), &json!({}))).await;
    let mut second = second.into_body();
    read_until(&mut second, |text| text.contains(": open")).await;
    let server = served.server.clone();
    let told_token = token.clone();
    let told = tokio::spawn(async move {
        server
            .list_changed_on_connections(&told_token, 2, Duration::from_secs(5))
            .await
    });
    for stream in [&mut first, &mut second] {
        let (text, _) = read_until(stream, |text| {
            text.contains("notifications/tools/list_changed")
        })
        .await;
        assert_eq!(
            events(&text),
            [json!({"jsonrpc": "2.0", "method": "notifications/tools/list_changed"})]
        );
    }
    // One list is not enough: the other connection still holds the old one.
    rpc(url, &token, "tools/list", json!({})).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!told.is_finished());
    rpc(url, &token, "tools/list", json!({})).await;
    assert!(told.await.unwrap().is_some());

    // A client that doesn't list again in time leaves the sender with no answer.
    assert!(served
        .server
        .list_changed_on_connections(&token, 2, Duration::from_millis(200))
        .await
        .is_none());
}

/// A client's tools count as listed once every MCP connection it initialized has had the
/// list served, and at least as many as the caller names: a client can list on one
/// connection before it opens the next. The answer is when the list was last served.
#[tokio::test]
async fn tools_count_as_listed_once_every_connection_had_the_list() {
    let served = serve().await;
    let token = served
        .server
        .admit("s1", Fake::new(vec![echo_tool()], None, json!({})));
    let url = &served.listener.url;
    let short = Duration::from_millis(300);
    let listed = |connections| {
        served
            .server
            .listed_on_connections(&token, connections, short)
    };
    assert!(listed(1).await.is_none(), "nothing was listed yet");

    rpc(url, &token, "initialize", json!({})).await;
    rpc(url, &token, "tools/list", json!({})).await;
    assert!(listed(1).await.is_some());
    assert!(
        listed(2).await.is_none(),
        "one connection listed, two named"
    );

    // A wait that runs while the second connection lists ends when that list is served.
    rpc(url, &token, "initialize", json!({})).await;
    let server = served.server.clone();
    let waiting = {
        let token = token.clone();
        tokio::spawn(async move {
            server
                .listed_on_connections(&token, 2, Duration::from_secs(5))
                .await
        })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!waiting.is_finished());
    let before = tokio::time::Instant::now();
    rpc(url, &token, "tools/list", json!({})).await;
    let last = waiting.await.unwrap().expect("both connections listed");
    assert!(last >= before && last <= tokio::time::Instant::now());

    // A connection that initialized and has no list yet keeps the wait going, even past
    // the number named.
    rpc(url, &token, "initialize", json!({})).await;
    assert!(
        listed(2).await.is_none(),
        "the third connection has no list"
    );
    rpc(url, &token, "tools/list", json!({})).await;
    assert!(listed(2).await.is_some());

    assert!(served
        .server
        .listed_on_connections("not-a-token", 1, short)
        .await
        .is_none());
}

#[tokio::test]
async fn the_plans_tools_are_listed_under_their_own_names_and_schemas() {
    let served = serve().await;
    let bare = json!({"name": "note", "description": "Take a note."});
    let no_properties = json!({"name": "status", "description": "Read status.", "schema_digest": "a".repeat(64),
        "input_schema": {"type": "object", "additionalProperties": false}});
    let submit = json!({"name": "submit_result", "input_schema": {"type": "object"}});
    let token = served.server.admit(
        "s1",
        Fake::new(
            vec![
                echo_tool(),
                bare,
                no_properties,
                submit,
                json!({"description": "no name"}),
            ],
            None,
            json!({}),
        ),
    );
    let reply = rpc(&served.listener.url, &token, "tools/list", json!({})).await;
    assert_eq!(
        reply["result"]["tools"],
        json!([
            {"name": "echo", "description": "Echo the given text back.",
             "inputSchema": {"type": "object", "properties": {"text": {"type": "string"}}, "required": ["text"]},
             "_meta": {"anthropic/maxResultSizeChars": RESULT_CHARS}},
            {"name": "note", "description": "Take a note.", "inputSchema": {"type": "object", "properties": {}},
             "_meta": {"anthropic/maxResultSizeChars": RESULT_CHARS}},
            {"name": "status", "description": "Read status.",
             "inputSchema": {"type": "object", "properties": {}, "additionalProperties": false},
             "_meta": {"anthropic/maxResultSizeChars": RESULT_CHARS}},
            {"name": "submit_result", "description": "", "inputSchema": {"type": "object"},
             "_meta": {"anthropic/maxResultSizeChars": RESULT_CHARS}},
        ])
    );
}

#[tokio::test]
async fn a_request_without_the_sessions_token_is_refused_before_any_work() {
    let served = serve().await;
    let fake = Fake::new(vec![echo_tool()], Some(0), completed("ran"));
    let token = served.server.admit("s1", fake.clone());
    let url = &served.listener.url;
    let list = message("tools/list", json!(1), json!({}));
    let call = message(
        "tools/call",
        json!(2),
        call_params("echo", Some("toolu_1"), None),
    );
    for body in [&list, &call] {
        for token in [None, Some("wrong"), Some(&token[1..])] {
            let (status, _, _) = exchange(url, request(Method::POST, token, body)).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{token:?}");
            // Nor is the event stream opened.
            let (status, _, _) = exchange(url, request(Method::GET, token, body)).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{token:?}");
        }
        // The token twice.
        let mut twice = request(Method::POST, Some(&token), body);
        twice
            .headers_mut()
            .append(TOKEN_HEADER, token.parse().unwrap());
        assert_eq!(exchange(url, twice).await.0, StatusCode::FORBIDDEN);
        // From a browser page.
        let mut page = request(Method::POST, Some(&token), body);
        page.headers_mut()
            .insert("origin", "http://example.com".parse().unwrap());
        assert_eq!(exchange(url, page).await.0, StatusCode::FORBIDDEN);
        // Elsewhere on the port.
        let mut elsewhere = request(Method::POST, Some(&token), body);
        *elsewhere.uri_mut() = "/other".parse().unwrap();
        assert_eq!(exchange(url, elsewhere).await.0, StatusCode::NOT_FOUND);
    }
    assert_eq!(fake.lists.load(Ordering::SeqCst), 0);
    assert!(fake.steps().is_empty());
    // No session to end.
    let (status, _, _) = exchange(url, request(Method::DELETE, Some(&token), &json!({}))).await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
    // A released session's token is refused from then on.
    served.server.release("s1");
    assert_eq!(
        exchange(url, request(Method::POST, Some(&token), &list))
            .await
            .0,
        StatusCode::FORBIDDEN
    );
}

#[tokio::test]
async fn each_token_reaches_its_own_sessions_tools_only() {
    let served = serve().await;
    let one = Fake::new(vec![echo_tool()], Some(0), completed("from one"));
    let two = Fake::new(
        vec![
            json!({"name": "other", "description": "", "input_schema": {"type": "object", "properties": {}}}),
        ],
        Some(0),
        completed("from two"),
    );
    let first = served.server.admit("s1", one.clone());
    let second = served.server.admit("s2", two.clone());
    assert_ne!(first, second);
    let url = &served.listener.url;
    assert_eq!(
        rpc(url, &first, "tools/list", json!({})).await["result"]["tools"][0]["name"],
        "echo"
    );
    assert_eq!(
        rpc(url, &second, "tools/list", json!({})).await["result"]["tools"][0]["name"],
        "other"
    );
    // Session two's plan has no `echo`: the call never reaches a lane.
    let (_, kind, body) = exchange(
        url,
        request(
            Method::POST,
            Some(&second),
            &message(
                "tools/call",
                json!(5),
                call_params("echo", Some("toolu_x"), None),
            ),
        ),
    )
    .await;
    assert_eq!(kind, "application/json");
    let reply: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(reply["result"], reply::refusal("tool_not_selected"));
    assert!(one.steps().is_empty() && two.steps().is_empty());
    // Admitting a session again replaces its token.
    let renewed = served.server.admit("s1", one.clone());
    assert_eq!(
        exchange(
            url,
            request(
                Method::POST,
                Some(&first),
                &message("ping", json!(1), json!({}))
            )
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        rpc(url, &renewed, "ping", json!({})).await["result"],
        json!({})
    );
}

#[tokio::test]
async fn a_call_runs_in_the_lane_and_answers_its_result_on_the_stream() {
    let served = serve().await;
    let fake = Fake::new(vec![echo_tool()], Some(0), completed("echo: hello"));
    let token = served.server.admit("s1", fake.clone());
    let (status, kind, body) = exchange(
        &served.listener.url,
        request(
            Method::POST,
            Some(&token),
            &message(
                "tools/call",
                json!("call-7"),
                call_params("echo", Some("toolu_standin_0001_0"), Some(json!(3))),
            ),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(kind, "text/event-stream");
    let events = events(&body);
    assert_eq!(
        events.last().unwrap(),
        &json!({"jsonrpc": "2.0", "id": "call-7", "result": {"content": [{"type": "text", "text": "echo: hello"}]}})
    );
    // The lane is handed the model's call id, the plan's tool name and the arguments.
    assert_eq!(
        fake.steps(),
        vec![(
            CallStep::Start,
            json!({"call_id": "toolu_standin_0001_0", "tool": "echo", "args": {"text": "hello"}})
        )]
    );
}

#[tokio::test]
async fn a_held_call_sends_progress_until_it_settles() {
    let served = serve().await;
    // Pending for four steps of 40 ms each: several keepalives pass meanwhile.
    let fake = Fake::new(vec![echo_tool()], Some(4), completed("settled"));
    let token = served.server.admit("s1", fake.clone());
    let (_, _, body) = exchange(
        &served.listener.url,
        request(
            Method::POST,
            Some(&token),
            &message(
                "tools/call",
                json!(9),
                call_params("echo", Some("toolu_held"), Some(json!("tok-1"))),
            ),
        ),
    )
    .await;
    let events = events(&body);
    let (last, progress) = events.split_last().unwrap();
    assert_eq!(last["id"], 9);
    assert_eq!(last["result"]["content"][0]["text"], "settled");
    assert!(progress.len() >= 2, "{body}");
    for (n, notification) in progress.iter().enumerate() {
        assert_eq!(notification["method"], "notifications/progress");
        assert_eq!(notification["params"]["progressToken"], "tok-1");
        // Progress only grows, as MCP requires.
        assert_eq!(notification["params"]["progress"], n as u64 + 1);
    }
    assert_eq!(
        fake.kinds(),
        vec![
            CallStep::Start,
            CallStep::Wait,
            CallStep::Wait,
            CallStep::Wait,
            CallStep::Wait
        ]
    );
    // Every step names the same call.
    assert!(fake
        .steps()
        .iter()
        .all(|(_, call)| call["call_id"] == "toolu_held"));
}

#[tokio::test]
async fn without_a_progress_token_a_held_call_keeps_its_stream_moving_with_comments() {
    let served = serve().await;
    let fake = Fake::new(vec![echo_tool()], Some(4), completed("settled"));
    let token = served.server.admit("s1", fake.clone());
    let (_, _, body) = exchange(
        &served.listener.url,
        request(
            Method::POST,
            Some(&token),
            &message(
                "tools/call",
                json!(9),
                call_params("echo", Some("toolu_held"), None),
            ),
        ),
    )
    .await;
    let events = events(&body);
    assert_eq!(events.len(), 1, "{body}");
    assert_eq!(events[0]["result"]["content"][0]["text"], "settled");
    assert!(body.matches(": running\n\n").count() >= 3, "{body}");
}

#[tokio::test]
async fn claude_codes_cancel_stops_the_call_in_the_lane() {
    let served = serve().await;
    let fake = Fake::new(vec![echo_tool()], None, json!({}));
    let token = served.server.admit("s1", fake.clone());
    let url = served.listener.url.clone();
    let (response, _connection) = send(
        &url,
        request(
            Method::POST,
            Some(&token),
            &message(
                "tools/call",
                json!(4),
                call_params("echo", Some("toolu_cancel"), Some(json!(1))),
            ),
        ),
    )
    .await;
    let mut body = response.into_body();
    let (text, ended) = read_until(&mut body, |text| text.contains("notifications/progress")).await;
    assert!(!ended, "{text}");
    // A cancel for another request id stops nothing.
    let other =
        json!({"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": 5}});
    assert_eq!(
        exchange(&url, request(Method::POST, Some(&token), &other))
            .await
            .0,
        StatusCode::ACCEPTED
    );
    let cancel = json!({"jsonrpc": "2.0", "method": "notifications/cancelled",
        "params": {"requestId": 4, "reason": "The user interrupted"}});
    assert_eq!(
        exchange(&url, request(Method::POST, Some(&token), &cancel))
            .await
            .0,
        StatusCode::ACCEPTED
    );
    // The stream ends without an answer, which MCP says a cancelled request gets none of.
    let (rest, ended) = read_until(&mut body, |_| false).await;
    assert!(ended);
    assert!(events(&format!("{text}{rest}"))
        .iter()
        .all(|event| event.get("id").is_none()));
    assert_eq!(
        fake.steps().last().unwrap(),
        &(
            CallStep::Stop,
            json!({"call_id": "toolu_cancel", "tool": "echo", "args": {"text": "hello"}})
        )
    );
}

#[tokio::test]
async fn a_stalled_response_does_not_block_cancellation_or_deadline() {
    set_keepalive_for_test(TEST_KEEPALIVE);
    for cancel in [true, false] {
        let server = Server::new();
        let fake = Fake::new(vec![echo_tool()], None, json!({}));
        let token = server.admit("s1", fake.clone());
        let admission = server.admitted(&token).unwrap();
        let id = json!(42);
        let (registration, stopped) = admission.register(&id).unwrap();
        let (frames, mut body) = tokio::sync::mpsc::channel(8);
        let bound = if cancel {
            Duration::from_secs(5)
        } else {
            TEST_KEEPALIVE * 20
        };
        let mut running = tokio::spawn(admission.clone().run(
            registration,
            id,
            json!({"call_id":"held", "tool":"echo", "args":{"text":"hello"}}),
            echo_tool(),
            bound,
            Some(json!(1)),
            frames,
            stopped,
            None,
            Open::new(admission.tools.clone()),
        ));
        // Keep the receiver open without taking a single frame. The producer reaches
        // the response buffer's capacity before the deadline or the cancel.
        if cancel {
            tokio::time::sleep(TEST_KEEPALIVE * 16).await;
            assert!(!fake.kinds().is_empty());
            admission.stop("42");
        }
        if tokio::time::timeout(Duration::from_secs(2), &mut running)
            .await
            .is_err()
        {
            running.abort();
            panic!("the full response blocked the tool's stop (explicit cancel: {cancel})");
        }
        assert_eq!(fake.kinds().last(), Some(&CallStep::Stop));
        let mut response = String::new();
        while let Some(frame) = body.recv().await {
            response.push_str(std::str::from_utf8(&frame).unwrap());
        }
        assert_eq!(response.contains("deadline"), !cancel, "{response}");
    }
}

struct WaitingForKey {
    lane: Arc<Fake>,
    finding_key: tokio::sync::Notify,
    key_ready: tokio::sync::Notify,
    hold_in_structured: bool,
    structured_calls: AtomicU64,
}

struct BlockedStop {
    stopping: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

#[async_trait::async_trait]
impl PlanTools for BlockedStop {
    async fn list(&self) -> Result<Vec<Value>, &'static str> {
        Ok(vec![echo_tool()])
    }

    async fn step(&self, step: CallStep, _: &Value) -> Result<Value, &'static str> {
        if step == CallStep::Stop {
            self.stopping.notify_one();
            self.release.notified().await;
            Ok(json!({"accepted": true}))
        } else {
            std::future::pending().await
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_keyed_mcp_call_answers_unknown_before_waiting_on_stop() {
    set_keepalive_for_test(TEST_KEEPALIVE);
    let server = Server::new();
    let lane = Arc::new(BlockedStop {
        stopping: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
    });
    let token = server.admit("s1", lane.clone());
    let admission = server.admitted(&token).unwrap();
    let id = json!(42);
    let (registration, stopped) = admission.register(&id).unwrap();
    let (frames, mut body) = tokio::sync::mpsc::channel(2);
    let open = Open::new(admission.tools.clone());
    let running = tokio::spawn(admission.run(
        registration,
        id,
        json!({"call_id":"held", "call_key":"msg/held", "tool":"echo", "args":{}}),
        echo_tool(),
        Duration::from_secs(1),
        None,
        frames,
        stopped,
        Some("msg/held".to_owned()),
        open,
    ));
    assert_eq!(body.recv().await.unwrap(), ": running\n\n");
    lane.stopping.notified().await;
    // Keep-alive comments come first (the period is set short above, and is
    // process-wide, so other tests in this file shorten it too).
    let mut frame = body.try_recv().expect("final result before Stop returns");
    while frame.starts_with(b":") {
        frame = body.try_recv().expect("final result before Stop returns");
    }
    let events = events(std::str::from_utf8(&frame).unwrap());
    assert_eq!(events[0]["result"]["isError"], true);
    let text = events[0]["result"]["content"][0]["text"].as_str().unwrap();
    let outcome: Value = serde_json::from_str(text).unwrap();
    assert_eq!(outcome["outcome"], "outcome_unknown");
    assert_eq!(
        outcome["message"],
        "this call may have run; check its effects before repeating it"
    );
    assert!(body.recv().await.is_none());
    lane.release.notify_one();
    running.await.unwrap();
}

#[async_trait::async_trait]
impl PlanTools for WaitingForKey {
    async fn key(&self, _tool_use: &str) -> Result<CallKey, &'static str> {
        if !self.hold_in_structured {
            self.finding_key.notify_one();
            self.key_ready.notified().await;
        }
        Ok(CallKey {
            key: None,
            recorded: false,
        })
    }

    async fn structured(&self, _call: &Value) -> Result<Option<Value>, &'static str> {
        self.structured_calls.fetch_add(1, Ordering::Relaxed);
        if self.hold_in_structured {
            self.finding_key.notify_one();
            self.key_ready.notified().await;
        }
        Ok(Some(completed("structured answer")))
    }

    async fn list(&self) -> Result<Vec<Value>, &'static str> {
        self.lane.list().await
    }

    async fn step(&self, step: CallStep, call: &Value) -> Result<Value, &'static str> {
        self.lane.step(step, call).await
    }
}

async fn stop_during_admission(release: bool, hold_in_structured: bool) {
    let served = serve().await;
    let tools = Arc::new(WaitingForKey {
        lane: Fake::new(vec![echo_tool()], Some(0), completed("ran")),
        finding_key: tokio::sync::Notify::new(),
        key_ready: tokio::sync::Notify::new(),
        hold_in_structured,
        structured_calls: AtomicU64::new(0),
    });
    let token = served.server.admit("s1", tools.clone());
    let url = served.listener.url.clone();
    let call = request(
        Method::POST,
        Some(&token),
        &message(
            "tools/call",
            json!(4),
            call_params("echo", Some("toolu_wait"), None),
        ),
    );
    let pending = tokio::spawn({
        let url = url.clone();
        async move { exchange(&url, call).await }
    });
    tokio::time::timeout(Duration::from_secs(5), tools.finding_key.notified())
        .await
        .expect("the call reached the admission pause");
    if release {
        served.server.release("s1");
    } else {
        let cancel = json!({"jsonrpc": "2.0", "method": "notifications/cancelled",
            "params": {"requestId": 4}});
        assert_eq!(
            exchange(&url, request(Method::POST, Some(&token), &cancel))
                .await
                .0,
            StatusCode::ACCEPTED
        );
    }
    tools.key_ready.notify_one();
    let (status, _, body) = tokio::time::timeout(Duration::from_secs(5), pending)
        .await
        .expect("the cancelled call ended")
        .unwrap();
    assert_eq!(
        tools.lane.kinds(),
        [],
        "a stopped call must not reach the lane"
    );
    assert_eq!(
        tools.structured_calls.load(Ordering::Relaxed),
        u64::from(hold_in_structured)
    );
    assert_eq!(status, StatusCode::ACCEPTED);
    assert!(
        body.is_empty(),
        "a cancelled request has no JSON-RPC answer: {body}"
    );
}

#[tokio::test]
async fn cancellation_during_attribution_does_not_start_a_tool_call() {
    stop_during_admission(false, false).await;
}

#[tokio::test]
async fn release_during_attribution_does_not_start_a_tool_call() {
    stop_during_admission(true, false).await;
}

#[tokio::test]
async fn cancellation_while_the_structured_gate_waits_suppresses_its_answer() {
    stop_during_admission(false, true).await;
}

/// A call runs apart from the stream that asked for it: a connection that drops under it
/// (Claude Code's process gone, say) stops nothing, and the call is asked after until it
/// settles, so its outcome is recorded for a repeat of its key to be answered.
#[tokio::test]
async fn a_stream_closed_under_a_call_leaves_it_running() {
    let served = serve().await;
    let fake = Fake::new(vec![echo_tool()], Some(6), completed("ran on"));
    let token = served.server.admit("s1", fake.clone());
    let (response, connection) = send(
        &served.listener.url,
        request(
            Method::POST,
            Some(&token),
            &message(
                "tools/call",
                json!(4),
                call_params("echo", Some("toolu_gone"), Some(json!(1))),
            ),
        ),
    )
    .await;
    let mut body = response.into_body();
    read_until(&mut body, |text| text.contains("notifications/progress")).await;
    connection.abort();
    drop(body);
    // Started, then waited on until it settled, six steps later.
    eventually("the call was waited on to its end", || {
        fake.kinds().len() == 7
    })
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        fake.kinds(),
        [vec![CallStep::Start], vec![CallStep::Wait; 6]].concat(),
        "the call was stopped, or asked after once it settled"
    );
}

/// A process started again for a session (`--resume`) gets a new token, and the calls the
/// one before started run on. Its exit refuses its token without stopping them either.
/// Only the session's release, once it is no longer hosted, stops them.
#[tokio::test]
async fn a_session_admitted_again_leaves_its_running_calls_until_it_is_released() {
    let served = serve().await;
    let fake = Fake::new(vec![echo_tool()], None, json!({}));
    let first = served.server.admit("s1", fake.clone());
    let (response, _connection) = send(
        &served.listener.url,
        request(
            Method::POST,
            Some(&first),
            &message(
                "tools/call",
                json!(4),
                call_params("echo", Some("toolu_resumed"), Some(json!(1))),
            ),
        ),
    )
    .await;
    let mut body = response.into_body();
    read_until(&mut body, |text| text.contains("notifications/progress")).await;
    served.server.revoke("s1", &first);
    let second = served.server.admit("s1", fake.clone());
    for (token, refused) in [(&first, true), (&second, false)] {
        let (status, _, _) = exchange(
            &served.listener.url,
            request(
                Method::POST,
                Some(token),
                &message("ping", json!(1), json!({})),
            ),
        )
        .await;
        assert_eq!(status == StatusCode::FORBIDDEN, refused, "{status}");
    }
    // The first process's call still streams its progress.
    let (text, ended) = read_until(&mut body, |text| {
        text.matches("notifications/progress").count() >= 2
    })
    .await;
    assert!(!ended, "{text}");
    assert!(!fake.kinds().contains(&CallStep::Stop));
    served.server.release("s1");
    let (_, ended) = read_until(&mut body, |_| false).await;
    assert!(ended);
    eventually("the call is stopped", || {
        fake.kinds().contains(&CallStep::Stop)
    })
    .await;
}

#[tokio::test]
async fn releasing_a_session_stops_its_running_calls() {
    let served = serve().await;
    let fake = Fake::new(vec![echo_tool()], None, json!({}));
    let token = served.server.admit("s1", fake.clone());
    let (response, _connection) = send(
        &served.listener.url,
        request(
            Method::POST,
            Some(&token),
            &message(
                "tools/call",
                json!(4),
                call_params("echo", Some("toolu_released"), Some(json!(1))),
            ),
        ),
    )
    .await;
    let mut body = response.into_body();
    read_until(&mut body, |text| text.contains("notifications/progress")).await;
    served.server.release("s1");
    let (_, ended) = read_until(&mut body, |_| false).await;
    assert!(ended);
    eventually("the call is stopped", || {
        fake.kinds().contains(&CallStep::Stop)
    })
    .await;
}

#[tokio::test]
async fn a_call_the_plan_does_not_name_or_without_the_models_call_id_is_not_run() {
    let served = serve().await;
    let fake = Fake::new(vec![echo_tool()], Some(0), completed("ran"));
    let token = served.server.admit("s1", fake.clone());
    let url = &served.listener.url;
    let unnamed = rpc(
        url,
        &token,
        "tools/call",
        call_params("Bash", Some("toolu_1"), None),
    )
    .await;
    assert_eq!(unnamed["result"], reply::refusal("tool_not_selected"));
    let unattributed = rpc(url, &token, "tools/call", call_params("echo", None, None)).await;
    assert_eq!(
        unattributed["result"],
        reply::refusal("unattributable_tool_call")
    );
    let bad = rpc(
        url,
        &token,
        "tools/call",
        json!({"name": "echo", "arguments": [1], "_meta": {TOOL_USE_ID: "toolu_2"}}),
    )
    .await;
    assert_eq!(bad["error"]["code"], INVALID_PARAMS);
    assert!(fake.steps().is_empty());
}

#[tokio::test]
async fn messages_that_are_not_requests_get_no_answer() {
    let served = serve().await;
    let token = served
        .server
        .admit("s1", Fake::new(vec![], None, json!({})));
    let url = &served.listener.url;
    for body in [
        json!({"jsonrpc": "2.0", "method": "notifications/initialized"}),
        json!({"jsonrpc": "2.0", "id": 3, "result": {}}),
    ] {
        let (status, _, text) = exchange(url, request(Method::POST, Some(&token), &body)).await;
        assert_eq!((status, text.as_str()), (StatusCode::ACCEPTED, ""));
    }
    for (body, code) in [
        (
            json!([{"jsonrpc": "2.0", "id": 1, "method": "ping"}]),
            INVALID_REQUEST,
        ),
        (json!({"id": 1, "method": "ping"}), INVALID_REQUEST),
        (
            json!({"jsonrpc": "2.0", "id": null, "method": "ping"}),
            INVALID_REQUEST,
        ),
        (
            json!({"jsonrpc": "2.0", "id": 1.5, "method": "ping"}),
            INVALID_REQUEST,
        ),
    ] {
        let (_, _, text) = exchange(url, request(Method::POST, Some(&token), &body)).await;
        assert_eq!(
            serde_json::from_str::<Value>(&text).unwrap()["error"]["code"],
            code,
            "{body}"
        );
    }
    let mut broken = request(Method::POST, Some(&token), &json!({}));
    *broken.body_mut() = Full::new(Bytes::from_static(b"{"));
    let (_, _, text) = exchange(url, broken).await;
    assert_eq!(
        serde_json::from_str::<Value>(&text).unwrap()["error"]["code"],
        PARSE_ERROR
    );
}

#[test]
fn a_call_is_bounded_as_the_other_hosts_bound_it() {
    let args = json!({"wait_ms": 5_000});
    let margin = REPLY_MARGIN;
    assert_eq!(
        reply::bound(&json!({}), &args),
        Duration::from_secs(24 * 60 * 60) + margin
    );
    assert_eq!(
        reply::bound(&json!({"reply": {"max_ms": 90_000}}), &args),
        Duration::from_millis(90_000) + margin
    );
    let held = json!({"reply": {"max_ms": 60_000, "hold_argument": {"name": "wait_ms", "default_ms": 20_000, "grace_ms": 1_000}}});
    assert_eq!(
        reply::bound(&held, &args),
        Duration::from_millis(6_000) + margin
    );
    assert_eq!(
        reply::bound(&held, &json!({})),
        Duration::from_millis(21_000) + margin
    );
    assert_eq!(
        reply::bound(&held, &json!({"wait_ms": 0})),
        Duration::from_millis(21_000) + margin
    );
    assert_eq!(
        reply::bound(&held, &json!({"wait_ms": 600_000})),
        Duration::from_millis(60_000) + margin
    );
}

const REPLY_MARGIN: Duration = Duration::from_millis(30_000);

#[test]
fn a_lane_reply_becomes_the_tool_result_the_model_reads() {
    let tool = echo_tool();
    let done = |result: Value| json!({"result": {"outcome": "completed", "result": result}});
    assert_eq!(
        reply::result(&done(json!("plain")), &tool),
        json!({"content": [{"type": "text", "text": "plain"}]})
    );
    assert_eq!(
        reply::result(&done(json!({"output": "out"})), &tool),
        json!({"content": [{"type": "text", "text": "out"}]})
    );
    assert_eq!(
        reply::result(&done(json!({"output": "failed", "isError": true})), &tool),
        reply::refusal("failed")
    );
    assert_eq!(
        reply::result(&done(json!({"output": "out", "isError": false})), &tool),
        json!({"content": [{"type": "text", "text": "out"}]})
    );
    assert_eq!(
        reply::result(
            &done(json!({"content": [
            {"type": "text", "text": "a"}, {"type": "image", "data": "AAAA", "mimeType": "image/png"},
            {"type": "audio", "data": "x"}, {"type": "text", "text": "b"}],
            "structuredContent": {"n": 1}})),
            &tool
        ),
        json!({"content": [{"type": "text", "text": "a"}, {"type": "image", "data": "AAAA", "mimeType": "image/png"},
            {"type": "text", "text": "b"}]})
    );
    assert_eq!(
        reply::result(&done(json!({"n": 2})), &tool),
        reply::refusal(cortexkit_role_tool_provider::result::NO_MODEL_FACING_CONTENT)
    );
    assert_eq!(
        reply::result(&done(json!([1, 2])), &tool),
        json!({"content": [{"type": "text", "text": "[1,2]"}]})
    );
    assert_eq!(
        reply::result(
            &json!({"result": {"outcome": "provider_unavailable", "provider": "daemon", "message": "x"}}),
            &tool
        ),
        reply::refusal("provider_unavailable: aft")
    );
    let error = json!({"outcome": "provider_error", "code": "tool_not_selected", "message": "m", "detail": null});
    assert_eq!(
        reply::result(&json!({"result": error}), &tool),
        reply::refusal(&error.to_string())
    );
    assert_eq!(
        reply::result(
            &json!({"accepted": false, "reason": "session_not_served"}),
            &tool
        ),
        reply::refusal("session_not_served")
    );
    assert_eq!(
        reply::result(&json!({}), &tool),
        reply::refusal("{\"outcome\":\"invalid_reply\"}")
    );
}

#[test]
fn missing_model_text_never_echoes_program_data() {
    let tool = echo_tool();
    for shape in [
        json!({}),
        json!({"content":2}),
        json!({"content":[]}),
        json!({"content":[{"type":"text","text":"ok"}]}),
    ] {
        for error in [true, false] {
            let mut reply = shape.clone();
            reply["isError"] = json!(error);
            let shown = |reply: &Value| {
                reply::result(
                    &json!({"result":{"outcome":"completed","result":reply}}),
                    &tool,
                )
            };
            let without = shown(&reply);
            for size in [1, 60_000] {
                reply["structuredContent"] = json!({"program_only":"q".repeat(size)});
                assert_eq!(shown(&reply), without, "{shape} {error} {size}");
            }
        }
    }
}

#[test]
fn a_lane_reply_sends_only_model_facing_tool_content() {
    let tool = echo_tool();
    let done = |result: Value| json!({"result": {"outcome": "completed", "result": result}});
    assert_eq!(
        reply::result(
            &done(json!({"content": [{"type": "text", "text": "read me"}],
                "structuredContent": {"n": 1}})),
            &tool
        ),
        json!({"content": [{"type": "text", "text": "read me"}]})
    );
    assert_eq!(
        reply::result(
            &done(
                json!({"content": [{"type": "image", "data": "AAAA", "mimeType": "image/png"}],
                "structuredContent": {"n": 1}})
            ),
            &tool
        ),
        json!({"content": [{"type": "image", "data": "AAAA", "mimeType": "image/png"}]})
    );
    assert_eq!(
        reply::result(
            &done(
                json!({"content": [{"type": "text", "text": "failed"}], "isError": true,
                "structuredContent": {"n": 1}})
            ),
            &tool
        ),
        json!({"content": [{"type": "text", "text": "failed"}], "isError": true})
    );
    assert_eq!(
        reply::result(&done(json!({"structuredContent": {"n": 2}})), &tool),
        reply::refusal(cortexkit_role_tool_provider::result::NO_MODEL_FACING_CONTENT)
    );
}

/// A session the module hosts, with its plan's tools served by the fake provider the
/// runner tests use. No Claude Code host exists yet to open one, so the session is opened
/// the way a person's own Pi process attaches to the module (a "Pi head",
/// `Runner::open_pi_head`): what the server serves (the record's plan tools, the lane its
/// calls run in) is the same for every host that serves the plan's tools from the module.
pub(crate) struct Hosted {
    _dir: tempfile::TempDir,
    pub(crate) runner: Arc<crate::runner::Runner>,
    pub(crate) provider: Arc<crate::runner::test_fakes::FakeProvider>,
    pub(crate) lane: Arc<ModuleLane>,
    pub(crate) host: Arc<dyn crate::runner::host::Host>,
    pi: Arc<crate::pi_head::PiHeadHost>,
    pub(crate) reference: String,
    pub(crate) session: String,
    ledger: crate::management::SharedLedger,
}

/// Hands out one plan to every head opened with it.
struct Source(Value);

#[async_trait::async_trait]
impl crate::runner::plan::HeadPlanSource for Source {
    async fn plan(
        &self,
        _request: &crate::pi_head::OpenRequest,
    ) -> Result<crate::runner::plan::HeadPlan, crate::runner::Refusal> {
        Ok(crate::runner::plan::HeadPlan {
            plan: self.0.as_object().unwrap().clone(),
            scope: crate::management::SessionScope {
                owner: subc_protocol::Principal::Reserved {
                    module_id: "core".into(),
                },
                scope_ref: "claude-code-mcp-test".into(),
                epoch: 1,
                project_id: None,
            },
        })
    }
}

fn open_request(session: &str) -> crate::pi_head::OpenRequest {
    serde_json::from_value(json!({
        "session_id": session, "session_file": "/must-not-be-opened/session.jsonl", "cwd": "/project",
        "pi_version": "1.4.0",
        "model": {"provider": "test", "id": "test-model", "context_window": 1000, "max_output_tokens": 200}}))
    .unwrap()
}

pub(super) async fn hosted(session: &str) -> Hosted {
    hosted_with(
        session,
        crate::pi_head::open::tests::head_plan(false, false, false),
    )
    .await
}

async fn hosted_with(session: &str, plan: Value) -> Hosted {
    hosted_serving(session, plan, |provider| Arc::new(provider)).await
}

/// [`hosted_with`], with the session's tools served through `serve`'s provider.
async fn hosted_serving(
    session: &str,
    plan: Value,
    serve: impl FnOnce(
        crate::runner::test_fakes::ProviderHandle,
    ) -> Arc<dyn crate::native_tools::Provider>,
) -> Hosted {
    hosted_configured(session, plan, serve, |_, _, _, _| {}).await
}

async fn hosted_configured(
    session: &str,
    mut plan: Value,
    serve: impl FnOnce(
        crate::runner::test_fakes::ProviderHandle,
    ) -> Arc<dyn crate::native_tools::Provider>,
    configure: impl FnOnce(
        &Arc<crate::runner::Runner>,
        &Arc<cortexkit_store::SqliteStore>,
        &crate::runner::test_fakes::FakeProvider,
        &mut Value,
    ),
) -> Hosted {
    use crate::runner::test_fakes::{FakeProvider, ProviderHandle};
    let dir = tempfile::tempdir().unwrap();
    let (store, ledger) = crate::tests::open(&dir.path().join("store.db"));
    let host = Arc::new(crate::pi_head::PiHeadHost::new(ledger.clone()).unwrap());
    let provider = FakeProvider::with_modules(&["aft", "prefrontal-core"]);
    let runner = crate::runner::Runner::pi_heads_with(
        store.clone(),
        crate::high_water::test_handle(&store),
        ledger.clone(),
        host.clone(),
        Some(serve(ProviderHandle(provider.clone()))),
    )
    .unwrap();
    configure(&runner, &store, &provider, &mut plan);
    let (reference, _) = runner
        .open_pi_head(&host, &Source(plan), &open_request(session))
        .await
        .unwrap();
    let lane = ModuleLane::new(runner.clone(), ledger.clone());
    Hosted {
        _dir: dir,
        runner,
        provider,
        lane,
        host: host.clone(),
        pi: host,
        reference,
        session: session.to_owned(),
        ledger,
    }
}

pub(crate) async fn hosted_with_tool_alias(
    session: &str,
) -> (Hosted, Arc<crate::runner::test_providers::Mc>) {
    use crate::runner::test_providers::{attach_to_runner, Mc};
    let name = "probe.search_code";
    let mc = Arc::new(Mc::default());
    let hosted = hosted_configured(
        session,
        crate::pi_head::open::tests::head_plan(false, false, false),
        |provider| Arc::new(provider),
        |runner, store, provider, plan| {
            provider.probe_tools(plan, "aft", &[name]);
            provider.tool_replies.lock().unwrap().insert(
                ("aft".into(), name.into()),
                json!({"content":[{"type":"text","text":"THE_DOTTED_TOOL_RAN"}]}),
            );
            let hooks = json!([{"hook":"pre_tool","phase":"validate","ops":[],"tools":[name],
                "on_unavailable":"refuse","budget_ms":20_000}]);
            *mc.declaration.lock().unwrap() = Some(json!({"subscriptions":hooks}));
            *mc.hook_answer.lock().unwrap() = Some(json!({"answer":"pass"}));
            plan["step_transform_items"] =
                json!([{"provider":"rules","params":{},"subscriptions":hooks}]);
            attach_to_runner(runner, store, &mc);
        },
    )
    .await;
    (hosted, mc)
}

#[tokio::test]
async fn claude_code_tool_alias_runs_under_the_plan_name() {
    let name = "probe.search_code";
    let alias = "probe_search_code_HuyCFG";
    let (hosted, mc) = hosted_with_tool_alias("cc-dotted").await;
    let served = serve().await;
    let token = served.server.admit(
        &hosted.session,
        hosted.lane.session(
            &hosted.reference,
            &hosted.session,
            hosted.host.clone(),
            "dotted",
            Arc::new(Keys::default()),
        ),
    );
    let url = &served.listener.url;
    let listed = rpc(url, &token, "tools/list", json!({})).await;
    assert!(
        listed["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|tool| tool["name"] == alias),
        "{listed}"
    );
    let (_, _, body) = exchange(
        url,
        request(
            Method::POST,
            Some(&token),
            &message(
                "tools/call",
                json!(1),
                json!({"name":alias,"arguments":{},"_meta":{TOOL_USE_ID:"toolu_dotted"}}),
            ),
        ),
    )
    .await;
    assert_eq!(
        events(&body).last().unwrap()["result"]["content"][0]["text"],
        "THE_DOTTED_TOOL_RAN",
        "{body}"
    );
    assert_eq!(mc.calls_to("transform.hook").len(), 1);
    assert!(hosted
        .provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .any(|(module, body)| module == "aft" && body["name"] == name));
}

/// The head plan with only `prefrontal-core`'s tools: no `aft` tool such as `bash`.
fn plan_without_aft() -> Value {
    let mut plan = crate::pi_head::open::tests::head_plan(false, false, false);
    let keep = |item: &Value| item["provider"] == "prefrontal-core";
    for list in ["tool_items", "system_text_items"] {
        let items: Vec<Value> = plan[list]
            .as_array()
            .unwrap()
            .iter()
            .filter(|item| keep(item))
            .cloned()
            .collect();
        plan[list] = json!(items);
    }
    let providers: Vec<Value> = plan["composition"]["providers"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|item| keep(item))
        .cloned()
        .collect();
    plan["composition"]["providers"] = json!(providers);
    plan["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &plan["composition"]
    )
    .unwrap());
    plan
}

/// A Claude Code session registered again on another plan (a head started again under
/// the id its owner chose, say) runs its calls on that plan's tools: a tool the first
/// plan lacked runs, rather than being refused by a lane frozen on the first plan.
#[tokio::test]
async fn a_session_started_on_another_plan_runs_that_plans_tools() {
    let hosted = hosted_with("claude-session-1", plan_without_aft()).await;
    hosted.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "PLAN_TOOL_RAN"}]}),
    );
    let served = serve().await;
    let url = &served.listener.url;
    let call = |token: String, tool: &'static str, id: u64| async move {
        let (_, _, body) = exchange(
            url,
            request(
                Method::POST,
                Some(&token),
                &message(
                    "tools/call",
                    json!(id),
                    json!({"name": tool, "arguments": {},
                        "_meta": {TOOL_USE_ID: format!("toolu_plan_{id}")}}),
                ),
            ),
        )
        .await;
        events(&body)
            .pop()
            .unwrap_or_else(|| panic!("no answer: {body}"))
    };
    // The first plan's process makes a call, which fixes the lane's tools.
    let first = served.server.admit(
        &hosted.session,
        hosted.lane.session(
            &hosted.reference,
            &hosted.session,
            hosted.host.clone(),
            "plan-1",
            Arc::new(Keys::default()),
        ),
    );
    call(first, "knowhow", 1).await;
    // The same Claude Code session, registered again on a plan with `aft`'s tools.
    let (reference, _) = hosted
        .runner
        .open_pi_head(
            &hosted.pi,
            &Source(crate::pi_head::open::tests::head_plan(false, false, false)),
            &open_request("claude-session-2"),
        )
        .await
        .unwrap();
    let second = served.server.admit(
        &hosted.session,
        hosted.lane.session(
            &reference,
            &hosted.session,
            hosted.host.clone(),
            "plan-2",
            Arc::new(Keys::default()),
        ),
    );
    let ran = call(second, "bash", 2).await;
    assert_eq!(
        ran["result"],
        json!({"content": [{"type": "text", "text": "PLAN_TOOL_RAN"}]}),
        "{ran}"
    );
}

#[tokio::test]
async fn a_hosted_sessions_plan_tools_are_listed_and_run_in_the_modules_lane() {
    let hosted = hosted("claude-session-1").await;
    hosted.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "PLAN_TOOL_RAN"}]}),
    );
    let served = serve().await;
    let token = served.server.admit(
        &hosted.session,
        hosted.lane.session(
            &hosted.reference,
            &hosted.session,
            hosted.host.clone(),
            "plan",
            Arc::new(Keys::default()),
        ),
    );
    let url = &served.listener.url;
    // Exactly the plan's tools, as its record holds them.
    let plan = hosted
        .runner
        .surface_in_effect(&hosted.reference)
        .await
        .unwrap();
    let plan = plan["tools"].as_array().unwrap();
    assert!(plan.iter().any(|tool| tool["name"] == "bash"), "{plan:?}");
    let listed = rpc(url, &token, "tools/list", json!({})).await;
    let listed = listed["result"]["tools"].as_array().unwrap().clone();
    assert_eq!(listed.len(), plan.len());
    for (listed, tool) in listed.iter().zip(plan) {
        assert_eq!(listed["name"], tool["name"]);
        assert_eq!(listed["description"], tool["description"]);
        assert_eq!(listed["inputSchema"], tool["input_schema"]);
    }
    // A call runs through the lane to the plan's provider, under the model's call id.
    let (_, kind, body) = exchange(
        url,
        request(
            Method::POST,
            Some(&token),
            &message(
                "tools/call",
                json!(1),
                json!({"name": "bash", "arguments": {"command": "true"},
            "_meta": {TOOL_USE_ID: "toolu_module_1", "progressToken": 1}}),
            ),
        ),
    )
    .await;
    assert_eq!(kind, "text/event-stream");
    let answer = events(&body).pop().unwrap();
    assert_eq!(
        answer["result"],
        json!({"content": [{"type": "text", "text": "PLAN_TOOL_RAN"}]}),
        "{body}"
    );
    let requests = hosted.provider.requests.lock().unwrap().clone();
    let (module, call) = requests
        .iter()
        .rev()
        .find(|(_, body)| body["name"] == "bash")
        .unwrap();
    assert_eq!(module, "aft");
    assert_eq!(call["tool_call_id"], "toolu_module_1");
    assert_eq!(call["arguments"], json!({"command": "true"}));
    // A tool outside the plan never reaches the provider.
    let unnamed = rpc(
        url,
        &token,
        "tools/call",
        json!({"name": "Bash", "arguments": {},
        "_meta": {TOOL_USE_ID: "toolu_module_2"}}),
    )
    .await;
    assert_eq!(unnamed["result"], reply::refusal("tool_not_selected"));
}

/// A tool lane whose call's provider can't be reached: each start of the call answers
/// `recovering` until `recovers_after` starts were made (never, when `None`), and then
/// the call completes.
struct Unreachable {
    recovers_after: Option<usize>,
    steps: Mutex<Vec<CallStep>>,
}

#[async_trait::async_trait]
impl PlanTools for Unreachable {
    async fn list(&self) -> Result<Vec<Value>, &'static str> {
        Ok(vec![echo_tool()])
    }
    async fn step(&self, step: CallStep, _call: &Value) -> Result<Value, &'static str> {
        let starts = {
            let mut steps = self.steps.lock().unwrap();
            steps.push(step);
            steps
                .iter()
                .filter(|step| **step == CallStep::Start)
                .count()
        };
        match step {
            CallStep::Stop => Ok(json!({"accepted": true})),
            CallStep::Start if self.recovers_after.is_some_and(|after| starts > after) => {
                Ok(completed("echo: back"))
            }
            _ => Err(crate::runner::steps::RECOVERING),
        }
    }
}

/// Run one keyed call of `echo` to its end in a lane `tools`, within `bound`, and the
/// text of the response stream Claude Code reads.
async fn run_keyed(tools: Arc<dyn PlanTools>, bound: Duration) -> String {
    let server = Server::new();
    let token = server.admit("s1", tools);
    let admission = server.admitted(&token).unwrap();
    let id = json!(7);
    let (registration, stopped) = admission.register(&id).unwrap();
    let (frames, mut body) = tokio::sync::mpsc::channel(64);
    let open = Open::new(admission.tools.clone());
    admission
        .run(
            registration,
            id,
            json!({"call_id":"away", "call_key":"msg_test/away", "tool":"echo",
                "args":{"text":"hello"}}),
            echo_tool(),
            bound,
            None,
            frames,
            stopped,
            Some("msg_test/away".into()),
            open,
        )
        .await;
    let mut response = String::new();
    while let Some(frame) = body.recv().await {
        response.push_str(std::str::from_utf8(&frame).unwrap());
    }
    response
}

/// A provider can hold a call until a person approves it, which can take longer than the
/// tool itself may: the call then ends with the provider's answer, not at the tool's limit.
#[tokio::test]
async fn a_call_that_its_provider_holds_outlasts_the_tools_own_limit() {
    struct Held(AtomicU64);
    #[async_trait::async_trait]
    impl PlanTools for Held {
        async fn list(&self) -> Result<Vec<Value>, &'static str> {
            Ok(vec![echo_tool()])
        }
        async fn step(&self, step: CallStep, _call: &Value) -> Result<Value, &'static str> {
            assert_ne!(step, CallStep::Stop, "the held call was given up");
            tokio::time::sleep(Duration::from_millis(100)).await;
            Ok(match self.0.fetch_add(1, Ordering::SeqCst) {
                0 => json!({"pending": true, "held": true}),
                1..=9 => json!({"pending": true}),
                _ => completed("approved"),
            })
        }
    }
    set_keepalive_for_test(TEST_KEEPALIVE);
    let response = run_keyed(
        Arc::new(Held(AtomicU64::new(0))),
        Duration::from_millis(300),
    )
    .await;
    let answer = events(&response).pop().unwrap();
    assert_eq!(
        answer["result"]["content"][0]["text"], "approved",
        "{response}"
    );
}

/// The lane answers `recovering` for a call whose provider it waits for, as it answers
/// the OpenCode 2 plugin and the Pi extension, which ask again. Claude Code and
/// Antigravity reach the lane through this server, which asks again the same way: the
/// model never reads `recovering` as the call's error.
#[tokio::test]
async fn a_call_whose_provider_is_recovering_is_started_again_until_it_runs() {
    set_keepalive_for_test(TEST_KEEPALIVE);
    let tools = Arc::new(Unreachable {
        recovers_after: Some(2),
        steps: Mutex::default(),
    });
    let response = run_keyed(tools.clone(), Duration::from_secs(30)).await;
    let answer = events(&response).pop().unwrap();
    assert_eq!(
        answer["result"],
        json!({"content": [{"type": "text", "text": "echo: back"}]}),
        "{response}"
    );
    assert_eq!(
        *tools.steps.lock().unwrap(),
        vec![CallStep::Start, CallStep::Start, CallStep::Start]
    );
}

/// A provider still unreachable when the tool's own bound ends: the call never ran, and
/// the model reads that the tools are only unavailable for now, not `recovering` and not
/// that the call may have run.
#[tokio::test]
async fn a_call_still_recovering_at_its_bound_says_to_call_again() {
    set_keepalive_for_test(TEST_KEEPALIVE);
    let tools = Arc::new(Unreachable {
        recovers_after: None,
        steps: Mutex::default(),
    });
    let response = run_keyed(tools.clone(), Duration::from_millis(2_500)).await;
    let answer = events(&response).pop().unwrap();
    let text = answer["result"]["content"][0]["text"].as_str().unwrap();
    assert_eq!(answer["result"]["isError"], true, "{response}");
    assert!(
        text.contains("Tools from aft are temporarily unavailable; call again later."),
        "{response}"
    );
    assert!(!text.contains("result_lost"), "{response}");
    let steps = tools.steps.lock().unwrap().clone();
    assert!(
        steps
            .iter()
            .filter(|step| **step == CallStep::Start)
            .count()
            >= 2,
        "{steps:?}"
    );
    assert_eq!(steps.last(), Some(&CallStep::Stop));
}

/// A tool lane whose call spends `checks` on the plan's own checks before its tool runs. Until
/// they are done the lane asks for the call again, as it does for every host.
struct Checking {
    checks: Duration,
    since: Mutex<Option<Instant>>,
    answers: bool,
}

#[async_trait::async_trait]
impl PlanTools for Checking {
    async fn list(&self) -> Result<Vec<Value>, &'static str> {
        Ok(vec![echo_tool()])
    }
    async fn step(&self, step: CallStep, _call: &Value) -> Result<Value, &'static str> {
        if step == CallStep::Stop {
            return Ok(json!({"accepted": true}));
        }
        let since = *self.since.lock().unwrap().get_or_insert_with(Instant::now);
        if since.elapsed() < self.checks {
            tokio::time::sleep(Duration::from_millis(100)).await;
            return Err(crate::runner::steps::RECOVERING);
        }
        if self.answers {
            return Ok(completed("echo: back"));
        }
        // A wait of the lane's own takes a while too.
        tokio::time::sleep(Duration::from_millis(40)).await;
        Ok(json!({"pending": true}))
    }
    fn check_time(&self, _call: &Value) -> Duration {
        let since = *self.since.lock().unwrap();
        since.map_or(Duration::ZERO, |since| since.elapsed().min(self.checks))
    }
}

/// How long the plan's checks of a call take is no part of the time its tool may take. The
/// call's response keeps sending bytes during them, so the agent doesn't give up on it, and
/// after them the tool's own bound still ends the call.
#[tokio::test]
async fn the_plans_checks_do_not_use_up_the_time_a_tool_may_take() {
    set_keepalive_for_test(TEST_KEEPALIVE);
    let checks = Duration::from_millis(1_500);
    let run = |answers| {
        let since = Mutex::default();
        let tools = Arc::new(Checking {
            checks,
            since,
            answers,
        });
        run_keyed(tools, Duration::from_millis(1_200))
    };
    let response = run(true).await;
    let answer = events(&response).pop().unwrap();
    let text = &answer["result"]["content"][0]["text"];
    assert_eq!(text, "echo: back", "{response}");
    assert!(response.matches(": running").count() > 10, "{response}");

    let started = Instant::now();
    let response = run(false).await;
    assert!(started.elapsed() >= checks + Duration::from_millis(1_200));
    assert!(response.contains("deadline"), "{response}");
}

/// One of the session's two providers can't be reached when its tool lane opens: a call
/// of the other provider's tool runs at once, and a call of the unreachable provider's
/// tool waits for it and runs once it answers.
#[tokio::test]
async fn an_unreachable_providers_call_waits_while_the_other_providers_tools_run() {
    use crate::native_tools::open_test_support::{refusal, Opening, Opens};
    let opens = Arc::new(Opens::default());
    let serving = opens.clone();
    let hosted = hosted_serving(
        "claude-session-1",
        crate::pi_head::open::tests::head_plan(false, false, false),
        move |provider| Arc::new(Opening(provider, serving)),
    )
    .await;
    // The session opened while both providers answered; its tool lane opens with its
    // first call.
    *opens.catalog.lock().unwrap() = Some((
        "prefrontal-core".into(),
        refusal("target_unavailable", json!({"expected_back": false})),
    ));
    {
        let mut replies = hosted.provider.tool_replies.lock().unwrap();
        replies.insert(
            ("aft".into(), "bash".into()),
            json!({"content": [{"type": "text", "text": "PLAN_TOOL_RAN"}]}),
        );
        replies.insert(
            ("prefrontal-core".into(), "knowhow".into()),
            json!({"content": [{"type": "text", "text": "KNOWN"}]}),
        );
    }
    let served = serve().await;
    let token = served.server.admit(
        &hosted.session,
        hosted.lane.session(
            &hosted.reference,
            &hosted.session,
            hosted.host.clone(),
            "plan",
            Arc::new(Keys::default()),
        ),
    );
    let url = served.listener.url.clone();
    let call = |tool: &'static str, arguments: Value, id: u64| {
        let (url, token) = (url.clone(), token.clone());
        async move {
            let (_, _, body) = exchange(
                &url,
                request(
                    Method::POST,
                    Some(&token),
                    &message(
                        "tools/call",
                        json!(id),
                        json!({"name": tool, "arguments": arguments,
                            "_meta": {TOOL_USE_ID: format!("toolu_away_{id}")}}),
                    ),
                ),
            )
            .await;
            events(&body)
                .pop()
                .unwrap_or_else(|| panic!("no answer: {body}"))
        }
    };
    let waiting = tokio::spawn(call("knowhow", json!({"query": "q"}), 1));
    let ran = call("bash", json!({"command": "true"}), 2).await;
    assert_eq!(
        ran["result"],
        json!({"content": [{"type": "text", "text": "PLAN_TOOL_RAN"}]}),
        "{ran}"
    );
    assert!(
        !waiting.is_finished(),
        "the unreachable provider's call waits"
    );
    *opens.catalog.lock().unwrap() = None;
    let known = waiting.await.unwrap();
    assert_eq!(
        known["result"],
        json!({"content": [{"type": "text", "text": "KNOWN"}]}),
        "{known}"
    );
    let runs = hosted
        .provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, body)| body["name"] == "knowhow")
        .count();
    assert_eq!(runs, 1);
}
