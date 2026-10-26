//! A real codex-cli 0.144.0 launched by `HostLauncher` the way the module will launch
//! it, talking to a loopback fake gateway that records every model request and passes
//! it on to a loopback fake backend. No credentials, no quota, no operator Codex home.
//! Ignored in CI, which has no Codex. On the Mac:
//!
//! ```sh
//! THALAMUS_CODEX_BIN="$(command -v codex)" cargo test --locked -p thalamus-harness-codex \
//!   --lib gateway::tests::live::real_codex_through_a_fake_gateway -- --ignored --exact
//! ```
//!
//! It fails when `THALAMUS_CODEX_BIN` is unset rather than passing without Codex.
use super::*;
use crate::protocol::Event;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Mutex;
use std::thread::{self, JoinHandle};
use std::time::Instant;

/// One model request as the fake gateway received it.
struct Seen {
    request_line: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl Seen {
    fn all(&self, name: &str) -> Vec<&str> {
        self.headers
            .iter()
            .filter(|(header, _)| header == name)
            .map(|(_, value)| value.as_str())
            .collect()
    }
    fn one(&self, name: &str) -> &str {
        match self.all(name).as_slice() {
            [value] => value,
            other => panic!("{name}: expected exactly one, found {other:?}"),
        }
    }
}

/// A loopback server on an ephemeral port that hands each connection to `serve`.
struct Server {
    port: u16,
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl Server {
    fn start(serve: impl Fn(TcpStream) + Send + Sync + 'static) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let port = listener.local_addr().unwrap().port();
        let stop = Arc::new(AtomicBool::new(false));
        let stopping = stop.clone();
        let serve = Arc::new(serve);
        let thread = thread::spawn(move || {
            let mut workers = Vec::new();
            while !stopping.load(Ordering::SeqCst) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let serve = serve.clone();
                        workers.push(thread::spawn(move || serve(stream)));
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5))
                    }
                    Err(e) => panic!("fake server accept: {e}"),
                }
            }
            for worker in workers {
                let _ = worker.join();
            }
        });
        Self {
            port,
            stop,
            thread: Some(thread),
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// Read one HTTP/1.1 request with a `content-length` body.
fn read_request(stream: &TcpStream) -> Option<Seen> {
    // On macOS an accepted socket inherits the listener's non-blocking mode.
    stream.set_nonblocking(false).ok()?;
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .ok()?;
    let mut reader = BufReader::new(stream);
    let mut request_line = String::new();
    reader.read_line(&mut request_line).ok()?;
    let mut headers = Vec::new();
    loop {
        let mut line = String::new();
        reader.read_line(&mut line).ok()?;
        let line = line.trim_end();
        if line.is_empty() {
            break;
        }
        let (name, value) = line.split_once(':')?;
        headers.push((name.trim().to_ascii_lowercase(), value.trim().to_owned()));
    }
    let length = headers
        .iter()
        .find(|(name, _)| name == "content-length")
        .and_then(|(_, value)| value.parse::<usize>().ok())
        .unwrap_or(0);
    let mut body = vec![0; length];
    reader.read_exact(&mut body).ok()?;
    Some(Seen {
        request_line: request_line.trim_end().to_owned(),
        headers,
        body,
    })
}

/// The fake ChatGPT backend: answers every request with one completed SSE reply.
fn backend_reply(mut stream: TcpStream, bodies: &Mutex<Vec<Vec<u8>>>) {
    let Some(seen) = read_request(&stream) else {
        return;
    };
    bodies.lock().unwrap().push(seen.body);
    let n = bodies.lock().unwrap().len();
    let item = json!({"type":"message","id":format!("msg_{n}"),"role":"assistant","phase":"final_answer","status":"completed","content":[{"type":"output_text","text":"offline-ok"}]});
    let events = [
        json!({"type":"response.created","response":{"id":format!("resp_{n}")}}),
        json!({"type":"response.output_item.added","output_index":0,"item":item}),
        json!({"type":"response.output_text.delta","item_id":format!("msg_{n}"),"output_index":0,"content_index":0,"delta":"offline-ok"}),
        json!({"type":"response.output_item.done","output_index":0,"item":item}),
        json!({"type":"response.completed","response":{"id":format!("resp_{n}"),"status":"completed","output":[item],"usage":{"input_tokens":40,"output_tokens":8,"total_tokens":48}}}),
    ];
    let payload: String = events
        .iter()
        .map(|e| format!("event: {}\ndata: {e}\n\n", e["type"].as_str().unwrap()))
        .collect();
    let _ = stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}", payload.len()).as_bytes());
}

/// The fake gateway: records the request (and its arrival in the shared event log),
/// forwards the same body to the backend's responses endpoint and relays the reply.
fn gateway_relay(
    mut stream: TcpStream,
    backend: u16,
    seen: &Mutex<Vec<Seen>>,
    registry: &RecordingRegistry,
) {
    let Some(request) = read_request(&stream) else {
        return;
    };
    let token = request.all(INSTANCE_HEADER).join(",");
    registry.record(format!("request {token}"));
    let mut upstream = TcpStream::connect(("127.0.0.1", backend)).unwrap();
    upstream
        .write_all(
            format!(
                "POST /backend-api/codex/responses HTTP/1.1\r\nHost: 127.0.0.1:{backend}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                request.body.len()
            )
            .as_bytes(),
        )
        .unwrap();
    upstream.write_all(&request.body).unwrap();
    let mut reply = Vec::new();
    upstream.read_to_end(&mut reply).unwrap();
    seen.lock().unwrap().push(request);
    let _ = stream.write_all(&reply);
}

/// Send one turn and read events until it completes.
fn run_turn(conn: &mut dyn crate::transport::Connection, thread: &str, text: &str, n: u8) {
    conn.call(
        Method::TurnStart,
        json!({"threadId":thread,"clientUserMessageId":format!("00000000-0000-4000-8000-{n:012}"),"input":[{"type":"text","text":text}]}),
        Duration::from_secs(20),
    )
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        assert!(Instant::now() < deadline, "turn did not complete");
        match conn.next_event(Duration::from_secs(20)).unwrap() {
            Event::Notification { method, params } if method == "turn/completed" => {
                assert_eq!(params["turn"]["status"], "completed", "{params}");
                return;
            }
            Event::ServerRequest { .. } => panic!("unexpected reverse request in a text turn"),
            _ => {}
        }
    }
}

#[test]
#[ignore = "requires THALAMUS_CODEX_BIN pointing at installed codex-cli 0.144.0; loopback fake gateway and backend only"]
fn real_codex_through_a_fake_gateway() {
    let binary = std::env::var_os("THALAMUS_CODEX_BIN")
        .expect("set THALAMUS_CODEX_BIN to the pinned installed Codex executable");
    // Scratch under TMPDIR, outside any git checkout: `SealedConfig`'s file audit
    // refuses a private root with a `.git` above it, because Codex would send that
    // checkout's metadata with every request.
    let temp = tempfile::tempdir().unwrap();
    let registry = RecordingRegistry::new(temp.path().join("events.log"));
    let bodies = Arc::new(Mutex::new(Vec::new()));
    let backend_bodies = bodies.clone();
    let backend = Server::start(move |stream| backend_reply(stream, &backend_bodies));
    let seen = Arc::new(Mutex::new(Vec::new()));
    let (gateway_seen, gateway_registry, backend_port) =
        (seen.clone(), registry.clone(), backend.port);
    let gateway = Server::start(move |stream| {
        gateway_relay(stream, backend_port, &gateway_seen, &gateway_registry)
    });
    let front = Arc::new(crate::mcp::tests::LiveFront::start());
    let roots = temp.path().join("roots");
    std::fs::create_dir(&roots).unwrap();
    let launcher = HostLauncher::new(
        binary.into(),
        roots,
        gateway.port,
        Duration::from_secs(20),
        front.clone(),
        registry.clone(),
    );
    let mut conn = launcher
        .launch(&codex_host(), &LaunchMode::Start)
        .expect("the sealed gateway launch passes the effective-layer audit");
    let params = conn.thread_start_params();
    let started = conn
        .call(Method::ThreadStart, params, Duration::from_secs(20))
        .unwrap();
    let thread = started["thread"]["id"].as_str().unwrap().to_owned();
    run_turn(conn.as_mut(), &thread, "FIRST_SYNTHETIC_USER", 1);
    run_turn(conn.as_mut(), &thread, "SECOND_SYNTHETIC_USER", 2);
    conn.stop();

    let events = registry.events();
    let token = events[0]
        .strip_prefix("register ")
        .and_then(|rest| rest.strip_suffix(" gpt-5.4"))
        .expect("the first event is the registration")
        .to_owned();
    let requests = seen.lock().unwrap();
    assert!(requests.len() >= 2, "one model request per turn at least");
    let mut expected = vec![
        format!("register {token} gpt-5.4"),
        format!("bind {token} {thread}"),
        format!("admission {token} admitted"),
    ];
    expected.extend(std::iter::repeat_n(
        format!("request {token}"),
        requests.len(),
    ));
    expected.push(format!("unregister {token}"));
    assert_eq!(
        events, expected,
        "no model request before registration, binding and admission; the token on every one"
    );
    let dummy = format!("Bearer {}", crate::config::DUMMY_TOKEN);
    for request in requests.iter() {
        assert_eq!(request.request_line, "POST /codex/v1/responses HTTP/1.1");
        assert_eq!(request.one(INSTANCE_HEADER), token);
        assert_eq!(request.one("originator"), "codex_cli_rs");
        assert!(
            request
                .one("user-agent")
                .starts_with("codex_cli_rs/0.144.0 ("),
            "{}",
            request.one("user-agent")
        );
        assert_eq!(request.one("authorization"), dummy);
        assert_eq!(request.one("session-id"), thread);
        assert_eq!(request.one("thread-id"), thread);
        for (name, _) in &request.headers {
            for part in [
                "account",
                "chatgpt",
                "openai",
                "organization",
                "fedramp",
                "cookie",
            ] {
                assert!(
                    !name.contains(part),
                    "Codex sent an account-like header {name}"
                );
            }
        }
        let metadata: Value = serde_json::from_str(request.one("x-codex-turn-metadata")).unwrap();
        assert_eq!(metadata["request_kind"], "turn");
        assert!(
            metadata.get("workspaces").is_none(),
            "a private root outside any checkout sends no workspace metadata: {metadata}"
        );
        let body: Value = serde_json::from_slice(&request.body).unwrap();
        assert_eq!(
            body["client_metadata"]["x-codex-turn-metadata"],
            request.one("x-codex-turn-metadata")
        );
    }
    assert_eq!(
        *bodies.lock().unwrap(),
        requests.iter().map(|r| r.body.clone()).collect::<Vec<_>>(),
        "the fake backend received what the fake gateway received"
    );
}
