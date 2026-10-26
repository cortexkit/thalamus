//! Local driver for the daemon-backed shipping-gateway test. The parent integration
//! test supplies only private loopback ports, and the sealed launcher owns Codex.
use crate::gateway::{self, GatewayError, GatewayRegistry, InstanceToken};
use crate::host_connection::HostLauncher;
use crate::protocol::{Event, Id, Method};
use crate::transport::{CallError, Connection, EventError, LaunchError, LaunchMode, Launcher};
use serde_json::{json, Value};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use thalamus_harness::contract::{HarnessIdentity, HostHandle, HostId};

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn http(port: u16, path: &str, request: Value) -> Value {
    assert_ne!(port, 9999);
    let body = serde_json::to_vec(&request).unwrap();
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(50)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    write!(stream, "POST {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).unwrap();
    stream.write_all(&body).unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).unwrap();
    let start = response.windows(4).position(|v| v == b"\r\n\r\n").unwrap() + 4;
    serde_json::from_slice(&response[start..]).unwrap()
}

struct Registry {
    port: u16,
    token: Mutex<String>,
    pending: AtomicBool,
}
impl Registry {
    fn rpc(&self, method: &str, params: Value) -> Result<(), GatewayError> {
        let reply = http(self.port, "/", json!({"method":method,"params":params}));
        if reply.get("error").is_some() {
            Err(GatewayError("private management bridge refused".into()))
        } else {
            Ok(())
        }
    }
    fn identity(&self) -> Value {
        json!({"instance_token":lock(&self.token).clone()})
    }
}
impl GatewayRegistry for Registry {
    fn register(&self, token: &InstanceToken, model: &str) -> Result<(), GatewayError> {
        self.rpc("instance.register", gateway::register_params(token, model))?;
        *lock(&self.token) = token.as_str().to_owned();
        Ok(())
    }
    fn bind_thread(&self, token: &InstanceToken, thread: &str) -> Result<(), GatewayError> {
        self.rpc(
            "instance.bind_thread",
            gateway::bind_thread_params(token, thread),
        )
    }
    fn report_admission(&self, token: &InstanceToken, admitted: bool) -> Result<(), GatewayError> {
        if self.pending.load(Ordering::SeqCst) {
            return Ok(());
        }
        self.rpc(
            "instance.admission",
            gateway::admission_params(token, admitted),
        )
    }
    fn unregister(&self, token: &InstanceToken) -> Result<(), GatewayError> {
        self.rpc("instance.unregister", gateway::unregister_params(token))
    }
}

struct ObservedLauncher {
    inner: HostLauncher,
    turns: Arc<Mutex<Vec<Value>>>,
    stopped: Arc<AtomicU64>,
}
impl Launcher for ObservedLauncher {
    fn launch(
        &self,
        host: &HostHandle,
        mode: &LaunchMode,
    ) -> Result<Box<dyn Connection>, LaunchError> {
        let inner = self.inner.launch(host, mode)?;
        assert_eq!(
            inner.process_alive(),
            Some(true),
            "must observe an owned live Codex process"
        );
        Ok(Box::new(ObservedConnection {
            inner,
            turns: self.turns.clone(),
            stopped: self.stopped.clone(),
            ended: false,
        }))
    }
}
struct ObservedConnection {
    inner: Box<dyn Connection>,
    turns: Arc<Mutex<Vec<Value>>>,
    stopped: Arc<AtomicU64>,
    ended: bool,
}
impl Connection for ObservedConnection {
    fn thread_start_params(&self) -> Value {
        self.inner.thread_start_params()
    }
    fn locator(&self) -> Option<String> {
        self.inner.locator()
    }
    fn call(
        &mut self,
        method: Method,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, CallError> {
        self.inner.call(method, params, timeout)
    }
    fn next_event(&mut self, timeout: Duration) -> Result<Event, EventError> {
        let event = self.inner.next_event(timeout)?;
        if let Event::Notification { method, params } = &event {
            if method == "turn/completed" {
                lock(&self.turns).push(params["turn"].clone());
            }
        }
        Ok(event)
    }
    fn answer(&mut self, id: &Id, result: Value, timeout: Duration) -> Result<(), CallError> {
        self.inner.answer(id, result, timeout)
    }
    fn alive(&self) -> bool {
        self.inner.alive()
    }
    fn process_alive(&self) -> Option<bool> {
        self.inner.process_alive()
    }
    fn stop(&mut self) {
        if !self.ended {
            self.inner.stop();
            assert_eq!(
                self.inner.process_alive(),
                Some(false),
                "owned Codex process survived stop"
            );
            self.stopped.fetch_add(1, Ordering::SeqCst);
            self.ended = true;
        }
    }
}
impl Drop for ObservedConnection {
    fn drop(&mut self) {
        self.stop();
    }
}

struct Rig {
    launcher: ObservedLauncher,
    registry: Arc<Registry>,
    observer: u16,
    turns: Arc<Mutex<Vec<Value>>>,
    stopped: Arc<AtomicU64>,
    _root: PathBuf,
}

fn port(name: &str) -> u16 {
    let port = std::env::var(name)
        .unwrap_or_else(|_| panic!("set {name} through the module conformance test"))
        .parse()
        .unwrap();
    assert_ne!(port, 9999);
    port
}

impl Rig {
    fn new() -> Self {
        let root = tempfile::tempdir_in(
            std::env::var_os("THALAMUS_CODEX_EVIDENCE").expect("set THALAMUS_CODEX_EVIDENCE"),
        )
        .unwrap()
        .keep();
        let registry = Arc::new(Registry {
            port: port("THALAMUS_CODEX_BRIDGE_PORT"),
            token: Mutex::new(String::new()),
            pending: AtomicBool::new(false),
        });
        let turns = Arc::new(Mutex::new(Vec::new()));
        let stopped = Arc::new(AtomicU64::new(0));
        let launcher = ObservedLauncher {
            inner: HostLauncher::new(
                PathBuf::from(
                    std::env::var_os("THALAMUS_CODEX_BIN").expect("set THALAMUS_CODEX_BIN"),
                ),
                root.clone(),
                port("THALAMUS_CODEX_OBSERVER_PORT"),
                Duration::from_secs(40),
                Arc::new(crate::mcp::tests::LiveFront::start()),
                registry.clone(),
            ),
            turns: turns.clone(),
            stopped: stopped.clone(),
        };
        Self {
            launcher,
            registry,
            observer: port("THALAMUS_CODEX_OBSERVER_PORT"),
            turns,
            stopped,
            _root: root,
        }
    }
    fn control(&self, request: Value) -> Value {
        http(self.observer, "/control", request)
    }
    fn check(&self) -> Value {
        let state = self.control(json!({}));
        assert_eq!(
            state["errors"],
            json!([]),
            "wire invariants: {}",
            state["errors"]
        );
        assert_eq!(
            state["remaining_plans"], 0,
            "scenario did not consume its backend answers"
        );
        state
    }
    fn start(&self) -> Session {
        let mut conn = self
            .launcher
            .launch(
                &HostHandle {
                    id: HostId("private".into()),
                    harness: HarnessIdentity::Codex,
                },
                &LaunchMode::Start,
            )
            .unwrap();
        let params = conn.thread_start_params();
        let reply = conn
            .call(Method::ThreadStart, params, Duration::from_secs(40))
            .unwrap();
        Session {
            conn,
            thread: reply["thread"]["id"].as_str().unwrap().to_owned(),
        }
    }
    fn turn(&self, session: &mut Session, text: &str, error: Option<(&str, &str)>) {
        let before = lock(&self.turns).len();
        session
            .conn
            .call(
                Method::TurnStart,
                json!({"threadId":session.thread,"clientUserMessageId":format!("{:08x}-0000-4000-8000-000000000000", before),"input":[{"type":"text","text":text}]}),
                Duration::from_secs(40),
            )
            .unwrap();
        session.finish_turn();
        let turns = lock(&self.turns);
        assert_eq!(turns.len(), before + 1, "one terminal turn per delivery");
        let turn = &turns[before];
        let mut evidence = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(
                PathBuf::from(std::env::var_os("THALAMUS_CODEX_EVIDENCE").unwrap())
                    .join("turns.jsonl"),
            )
            .unwrap();
        writeln!(evidence, "{}", json!({"scenario":text,"turn":turn})).unwrap();
        if let Some((info, reason)) = error {
            assert_eq!(turn["status"], "failed", "{text}: {turn}");
            let e = &turn["error"];
            if info == "native" {
                assert!(
                    e["codexErrorInfo"].is_string() || e["codexErrorInfo"].is_object(),
                    "{text}: {e}"
                );
            } else if info == "responseTooManyFailedAttempts" {
                assert_eq!(
                    e["codexErrorInfo"][info]["httpStatusCode"], 429,
                    "{text}: {e}"
                );
            } else {
                assert_eq!(e["codexErrorInfo"], info, "{text}: {e}");
            }
            assert!(
                e["message"].as_str().unwrap().contains(reason),
                "{text}: {e}"
            );
        } else {
            assert_eq!(turn["status"], "completed", "{text}: {turn}");
            assert!(turn["error"].is_null());
        }
    }
}

struct Session {
    conn: Box<dyn Connection>,
    thread: String,
}

impl Session {
    fn finish_turn(&mut self) {
        let deadline = Instant::now() + Duration::from_secs(45);
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(!remaining.is_zero(), "Codex turn did not complete");
            match self.conn.next_event(remaining).unwrap() {
                Event::Notification { method, params }
                    if method == "turn/completed" && params["threadId"] == self.thread =>
                {
                    return;
                }
                Event::ServerRequest { id, kind, params } => self
                    .conn
                    .answer(
                        &id,
                        crate::approvals::refusal(&kind, &params),
                        Duration::from_secs(40),
                    )
                    .unwrap(),
                _ => {}
            }
        }
    }
}

fn vault(port: u16, params: Value) -> Value {
    http(
        port,
        "/",
        json!({"module":"claustrum","method":"test.codex","params":params}),
    )
}
fn stats(port: u16) -> Value {
    http(
        port,
        "/",
        json!({"module":"claustrum","method":"test.stats","params":{}}),
    )["result"]
        .clone()
}

#[test]
#[ignore = "local-only driver: THALAMUS_CODEX_BIN, THALAMUS_CODEX_OBSERVER_PORT, THALAMUS_CODEX_BRIDGE_PORT, THALAMUS_CODEX_GATEWAY_PORT, THALAMUS_CODEX_EVIDENCE supplied by real_codex_gateway_conformance"]
fn real_codex_gateway_conformance_driver() {
    let rig = Rig::new();
    rig.control(json!({"gateway":port("THALAMUS_CODEX_GATEWAY_PORT"),"reset":true}));
    let mut session = rig.start();
    let warm = stats(rig.registry.port);
    rig.control(json!({"plans":[{"text":"ordinary"}]}));
    rig.turn(&mut session, "ordinary", None);
    rig.control(json!({"plans":[{"tool":["update_plan",{"plan":[{"step":"offline step","status":"completed"}]}]},{"text":"after-tool"}]}));
    rig.turn(&mut session, "tool-followup", None);
    let state = rig.check();
    assert_eq!(state["inputs"].as_array().unwrap().len(), 3);
    let followup: Value =
        serde_json::from_str(state["inputs"][2]["raw"].as_str().unwrap()).unwrap();
    assert!(
        followup["input"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v["type"] == "function_call_output"),
        "Codex must execute the tool before sampling again"
    );
    assert_eq!(
        warm["gets"],
        stats(rig.registry.port)["gets"],
        "warm turns must not read the vault"
    );

    rig.control(json!({"reset":true,"plans":[{"text":"SYNTHETIC_MANUAL_SUMMARY"}]}));
    session
        .conn
        .call(
            Method::Compact,
            json!({"threadId":session.thread}),
            Duration::from_secs(40),
        )
        .unwrap();
    session.finish_turn();
    assert_eq!(lock(&rig.turns).last().unwrap()["status"], "completed");
    let compact = rig.check();
    let body: Value = serde_json::from_str(compact["inputs"][0]["raw"].as_str().unwrap()).unwrap();
    assert_eq!(body["tools"], json!([]));
    assert_eq!(body["parallel_tool_calls"], false);
    assert!(body["input"]
        .to_string()
        .contains("CONTEXT CHECKPOINT COMPACTION"));
    let metadata: Value = serde_json::from_str(
        body["client_metadata"]["x-codex-turn-metadata"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(metadata["request_kind"], "compaction");
    assert_eq!(metadata["compaction"]["implementation"], "responses");
    rig.control(json!({"plans":[{"text":"after-compact"}]}));
    rig.turn(&mut session, "after-compact", None);
    let state = rig.check();
    let next: Value = serde_json::from_str(state["inputs"][1]["raw"].as_str().unwrap()).unwrap();
    assert!(next["input"]
        .to_string()
        .contains("SYNTHETIC_MANUAL_SUMMARY"));
    let after: Value = serde_json::from_str(
        next["client_metadata"]["x-codex-turn-metadata"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    assert_ne!(metadata["window_id"], after["window_id"]);

    for fault in [
        "path",
        "no-token",
        "duplicate-token",
        "unknown-token",
        "no-session",
        "duplicate-session",
        "wrong-session",
        "no-thread",
        "duplicate-thread",
        "wrong-thread",
        "claude-lane",
        "originator",
        "user-agent",
        "auth",
        "account",
        "encoding",
        "api-key",
        "kind",
        "metadata",
        "chaining",
        "model",
    ] {
        rig.control(json!({"reset":true,"fault":fault}));
        let reason = match fault {
            "path" => "404",
            "originator" | "user-agent" | "auth" | "account" | "encoding" | "api-key" | "kind"
            | "metadata" | "chaining" | "model" => "codex_request_refused",
            _ => "upstream_credential_unavailable",
        };
        rig.turn(&mut session, fault, Some(("other", reason)));
        assert_eq!(
            rig.check()["upstream"],
            json!([]),
            "refusal forwarded: {fault}"
        );
    }

    let unauthorized =
        json!({"status":401,"error_body":{"error":{"message":"expired fixture token"}}});
    rig.control(json!({"reset":true,"plans":[unauthorized,{"text":"fresh-token"}]}));
    let before = stats(rig.registry.port);
    rig.turn(&mut session, "401-refresh", None);
    let state = rig.check();
    let attempts = state["upstream"].as_array().unwrap();
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0]["raw"], attempts[1]["raw"]);
    assert_eq!(attempts[0]["account"], attempts[1]["account"]);
    assert_eq!(
        attempts[1]["version"].as_u64().unwrap(),
        attempts[0]["version"].as_u64().unwrap() + 1
    );
    let refreshed = stats(rig.registry.port);
    assert_eq!(
        refreshed["gets"].as_u64().unwrap(),
        before["gets"].as_u64().unwrap() + 1
    );
    assert_eq!(
        refreshed["reports"].as_u64().unwrap(),
        before["reports"].as_u64().unwrap() + 1
    );

    for (label, plans, info, reason) in [
        (
            "401-twice",
            json!([unauthorized, unauthorized]),
            "other",
            "upstream_credential_unavailable",
        ),
        (
            "401-sk",
            json!([{"status":401,"error_body":{"error":{"message":"Incorrect API key provided: sk-synthetic"}}}]),
            "other",
            "upstream_transient",
        ),
        (
            "503",
            json!([{"status":503,"error_body":{"error":{"message":"synthetic backend unavailable"}}}]),
            "other",
            "503",
        ),
        (
            "ordinary-429",
            json!([{"status":429,"error_body":{"error":{"message":"ordinary throttle"}},"headers":{"retry-after":"1"}}]),
            "responseTooManyFailedAttempts",
            "429",
        ),
        (
            "header-timeout",
            json!([{"text":"too-late","hold":true}]),
            "other",
            "504",
        ),
    ] {
        rig.control(json!({"reset":true,"plans":plans}));
        rig.turn(&mut session, label, Some((info, reason)));
        rig.check();
        if label == "401-twice" {
            // Two 401s mark this credential version dead, and the gateway refuses it
            // until the vault serves a newer version. Model that refresh so the
            // following scenarios reach the upstream again.
            vault(rig.registry.port, json!({"bump":true}));
        }
    }
    for flag in ["unavailable", "short_ttl", "missing_account", "mismatch"] {
        vault(rig.registry.port, json!({(flag):true}));
        rig.control(json!({"reset":true,"plans":[unauthorized]}));
        rig.turn(
            &mut session,
            flag,
            Some(("other", "upstream_credential_unavailable")),
        );
        rig.check();
        vault(rig.registry.port, json!({(flag):false}));
        rig.control(json!({"reset":true,"plans":[{"text":"vault-recovered"}]}));
        rig.turn(&mut session, &format!("recovered-{flag}"), None);
        rig.check();
    }
    rig.control(
        json!({"reset":true,"plans":[{"text":"ciphertext-before-plan-refusal","reasoning":true}]}),
    );
    rig.turn(&mut session, "before-plan-refusal", None);
    rig.check();
    let plan_error = json!({"error":{"type":"usage_not_included","message":"synthetic plan does not include this usage"}});
    rig.control(json!({"reset":true,"plans":[{"status":429,"error_body":plan_error}]}));
    rig.turn(&mut session, "usage-not-included", Some(("native", "")));
    let state = rig.check();
    assert_eq!(
        state["upstream"].as_array().unwrap().len(),
        1,
        "ciphertext prevents a plan-error switch"
    );
    assert!(state["inputs"][0]["raw"]
        .as_str()
        .unwrap()
        .contains("encrypted_content"));
    assert_eq!(state["responses"][0]["status"], 429);
    assert_eq!(
        serde_json::from_str::<Value>(state["responses"][0]["raw"].as_str().unwrap()).unwrap(),
        plan_error,
        "Codex receives the backend's own plan error"
    );
    session.conn.stop();

    for state in ["expired", "unregistered", "admission-refused", "pending"] {
        rig.control(json!({"reset":true}));
        rig.registry
            .pending
            .store(state == "pending", Ordering::SeqCst);
        let mut session = rig.start();
        let mut identity = rig.registry.identity();
        match state {
            "expired" => {
                identity["lifetime_ms"] = json!(1);
                rig.registry.rpc("instance.renew", identity).unwrap();
                std::thread::sleep(Duration::from_millis(10));
            }
            "unregistered" => rig.registry.rpc("instance.unregister", identity).unwrap(),
            "admission-refused" => {
                identity["status"] = json!("refused");
                rig.registry.rpc("instance.admission", identity).unwrap();
            }
            _ => {}
        }
        rig.turn(
            &mut session,
            state,
            Some(("other", "upstream_credential_unavailable")),
        );
        assert_eq!(rig.check()["upstream"], json!([]));
        session.conn.stop();
    }
    rig.registry.pending.store(false, Ordering::SeqCst);
    let mut session = rig.start();
    let limit = json!({"status":429,"error_body":{"error":{"type":"usage_limit_reached","resets_at":4102444800_i64,"plan_type":"pro"}}});
    rig.control(json!({"reset":true,"plans":[limit,{"text":"switched","reasoning":true}]}));
    rig.turn(&mut session, "limit-before-ciphertext", None);
    let state = rig.check();
    let attempts = state["upstream"].as_array().unwrap();
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0]["raw"], attempts[1]["raw"]);
    assert_ne!(attempts[0]["account"], attempts[1]["account"]);
    rig.control(json!({"reset":true,"plans":[limit]}));
    rig.turn(
        &mut session,
        "limit-after-ciphertext",
        Some(("usageLimitExceeded", "usage limit")),
    );
    let state = rig.check();
    assert_eq!(state["upstream"].as_array().unwrap().len(), 1);
    assert!(
        state["inputs"][0]["raw"]
            .as_str()
            .unwrap()
            .contains("encrypted_content"),
        "replay guard must actually see ciphertext"
    );
    rig.control(json!({"reset":true}));
    rig.turn(
        &mut session,
        "accounts-walled",
        Some(("other", "chatgpt_accounts_exhausted")),
    );
    assert_eq!(rig.check()["upstream"], json!([]));
    session.conn.stop();
    assert_eq!(
        rig.stopped.load(Ordering::SeqCst),
        6,
        "every sealed Codex process was stopped and observed gone"
    );
}
