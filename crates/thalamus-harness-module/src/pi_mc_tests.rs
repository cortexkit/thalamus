//! Pi's Magic Context lane through the module: Magic Context's Pi relay vectors replayed byte
//! for byte through the HTTP relay endpoint the Pi extension calls and the real relay session
//! behind it, with a fake Magic Context answering from the recorded bytes.
//!
//! `relay-pi-v1.json` (Magic Context commit 41a427a7d87aa2a846863ac9bb8a802dd2e787e9) records every
//! exchange its Pi bridge adapter made with the real ck-mc oracle: the exact request bytes
//! ck-mc received and the exact answer bytes it sent. Unlike `relay-v1.json`, its eight cases
//! are one ordered session in one Magic Context store, so they replay in order through one
//! relay session. The `expected` blocks describe the adapter's own results; the module is
//! opaque transport and cannot see them, so they are classified here, not interpreted.
use super::*;
use crate::{
    bridge::Bridge,
    health::Health,
    lanes::Lane,
    management::SessionScope,
    mc_relay::{self, Failure, Reply, Route},
};
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{HeaderMap, Request, StatusCode};
use hyper_util::rt::TokioIo;
use serde_json::json;
use std::{
    collections::VecDeque,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Mutex,
    },
    time::Duration,
};

const FIXTURE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/testdata/mc-relay-pi-v1/relay-pi-v1.json"
);
const SHA256: &str = "5b7c90f938807234713dccfbe1e54347cc186a599cbdae2e7676e27938f0f6cd";
const SIZE: usize = 79_122;
const EXCHANGES: usize = 25;

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Vectors {
    schema: String,
    generator: Value,
    cases: Vec<Case>,
}
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Case {
    id: String,
    steps: Vec<Step>,
    expected: Value,
}
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Step {
    action: Value,
    exchanges: Vec<Exchange>,
}
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Exchange {
    method: String,
    request_bytes: String,
    answer_bytes: String,
    delivery: String,
}

/// Who owns each recorded action. A `run`, `delete` or `step_deleted` step talks to
/// Magic Context; every other action is the
/// adapter's local work or a control sent to the ck-mc test oracle that recorded the file.
/// An unknown action is refused rather than treated as an empty exchange list.
fn action_owner(action: &Value) -> Result<&'static str, &'static str> {
    match action["kind"].as_str() {
        Some("bind") if action["harness"] == "pi" => Ok("oracle control: bind the MC session"),
        Some("run") => Ok("adapter model pass: its Magic Context calls go through the relay"),
        Some("delivery") => Ok("adapter completeRequest against its saved receipt"),
        Some("publish") => Ok("oracle-only compartment seeding in the MC store"),
        Some("native_marker") => Ok("adapter native cut through its journal owner"),
        Some("fallback_check") => Ok("adapter fallback admission from its saved record"),
        Some("branch") => Ok("host journal /tree selection"),
        Some("delete") => Ok("adapter permanent conversation deletion"),
        Some("step_deleted") => Ok("oracle confirms deleted conversation cannot step"),
        Some("system_prompt") => Ok("adapter receipt-free before_agent_start composition"),
        Some("check_system_prompt") => Ok("adapter local final-provider-byte check"),
        _ => Err("unclassified relay-pi-v1 action"),
    }
}

fn expected_keys(id: &str) -> Result<&'static [&'static str], &'static str> {
    Ok(match id {
        "single-op-retry" => &["hook_calls", "receipt", "wire_sha256"],
        "hook-timeout-fallback-freeze" | "tree-branch-switch" => &["receipt", "wire_sha256"],
        "receipt-publish-and-complete" => &["complete", "headers", "pending"],
        "native-cut-applied-and-recovered" => &[
            "appends",
            "receipt",
            "recovered",
            "uncertain",
            "wire_sha256",
        ],
        "forked-session" => &["kind", "receipt", "wire_sha256"],
        "session-delete-idempotent-and-terminal-step" => &["answer", "subsequent_step_error"],
        "system-prompt-first-turn" => &[
            "digest",
            "force",
            "managed",
            "receipt",
            "skipped",
            "systemPrompt",
            "unmanaged",
        ],
        _ => return Err("unclassified relay-pi-v1 case"),
    })
}

fn sha256(bytes: &[u8]) -> String {
    use sha2::Digest;
    sha2::Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// Reads `FIXTURE`, checks its size and SHA-256 before parsing, then classifies every case,
/// action, method and delivery mode.
fn vectors() -> Vectors {
    let bytes = std::fs::read(FIXTURE).unwrap();
    assert_eq!(bytes.len(), SIZE);
    assert_eq!(sha256(&bytes), SHA256, "fixture SHA256 before parsing");
    let vectors: Vectors = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        vectors.schema, "mc-relay-pi/v1",
        "unknown schemas are not replayable"
    );
    assert_eq!(vectors.generator["version"], 1);
    assert_eq!(
        vectors
            .cases
            .iter()
            .map(|c| c.id.as_str())
            .collect::<Vec<_>>(),
        [
            "single-op-retry",
            "hook-timeout-fallback-freeze",
            "receipt-publish-and-complete",
            "native-cut-applied-and-recovered",
            "tree-branch-switch",
            "forked-session",
            "session-delete-idempotent-and-terminal-step",
            "system-prompt-first-turn"
        ],
        "the cases are one ordered session; their order is part of the contract"
    );
    for case in &vectors.cases {
        let mut keys: Vec<_> = case
            .expected
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            expected_keys(&case.id).unwrap(),
            "{}: unclassified expectation",
            case.id
        );
        for step in &case.steps {
            action_owner(&step.action).expect("every action has an explicit owner");
            assert!(
                step.exchanges.is_empty()
                    || matches!(
                        step.action["kind"].as_str(),
                        Some("run" | "delete" | "step_deleted")
                    ),
                "{}: a local action carried Magic Context exchanges",
                case.id
            );
            for exchange in &step.exchanges {
                assert!(matches!(
                    exchange.method.as_str(),
                    "transform.declare"
                        | "compaction.setup"
                        | "state_sync"
                        | "transform.hook"
                        | "compaction.step"
                        | "compaction.delete"
                ));
                assert!(matches!(exchange.delivery.as_str(), "answer" | "timeout"));
            }
        }
    }
    vectors
}

#[test]
fn relay_pi_vectors_are_pinned_and_every_step_is_classified() {
    let vectors = vectors();
    let exchanges: usize = vectors
        .cases
        .iter()
        .flat_map(|c| &c.steps)
        .map(|s| s.exchanges.len())
        .sum();
    assert_eq!(exchanges, EXCHANGES);
    assert!(action_owner(&json!({"kind":"a-new-action"})).is_err());
    assert!(action_owner(&json!({"kind":"bind","harness":"opencode"})).is_err());
    assert!(expected_keys("a-new-case").is_err());
}

/// One scripted Magic Context reply.
pub(crate) enum Answer {
    Bytes(Vec<u8>),
    /// A Magic Context Error frame, relayed with its source marked `module`.
    Error(Vec<u8>),
    /// The route to Magic Context breaks, as when ck-mc stops.
    Lost,
    /// A reply that arrives after `Duration`.
    Late(Duration, Vec<u8>),
    /// No reply until the call is dropped.
    Hold,
}

/// A fake Magic Context behind the module's relay. It records every request's bytes, each
/// route opening, and every call the relay gave up on before it was answered.
#[derive(Default)]
pub(crate) struct FakeMc {
    pub script: Mutex<VecDeque<Answer>>,
    pub seen: Mutex<Vec<Vec<u8>>>,
    pub opened: Mutex<Vec<(SessionScope, PathBuf, String, String)>>,
    pub abandoned: AtomicUsize,
    pub late_ready: AtomicUsize,
    /// When non-empty, opening a route fails as if the daemon refused it with these
    /// error-frame bytes, after recording the attempted opening.
    pub refuse_open: Mutex<Vec<u8>>,
}
impl FakeMc {
    pub fn push(&self, answer: Answer) {
        self.script.lock().unwrap().push_back(answer);
    }
    pub fn relay(self: &Arc<Self>) -> Arc<mc_relay::Relay> {
        mc_relay::Relay::new(Some(Arc::new(McProvider(self.clone()))), 32)
    }
}
struct McProvider(Arc<FakeMc>);
#[async_trait]
impl mc_relay::Provider for McProvider {
    async fn open(
        &self,
        scope: &SessionScope,
        root: &Path,
        harness: &str,
        session: &str,
    ) -> Result<Arc<dyn Route>, Failure> {
        self.0.opened.lock().unwrap().push((
            scope.clone(),
            root.to_owned(),
            harness.into(),
            session.into(),
        ));
        let refusal = self.0.refuse_open.lock().unwrap();
        if !refusal.is_empty() {
            return Err(Failure::upstream("route_open_refused", &refusal));
        }
        Ok(Arc::new(McRoute(self.0.clone())))
    }
}
struct McRoute(Arc<FakeMc>);
/// Counts a call whose future the relay dropped before Magic Context answered it.
struct Pending<'a>(&'a FakeMc, bool);
impl Drop for Pending<'_> {
    fn drop(&mut self) {
        if !self.1 {
            self.0.abandoned.fetch_add(1, Ordering::SeqCst);
        }
    }
}
#[async_trait]
impl Route for McRoute {
    async fn request(&self, bytes: Vec<u8>) -> Result<Reply, Failure> {
        self.0.seen.lock().unwrap().push(bytes);
        let mut pending = Pending(&self.0, false);
        let answer = self
            .0
            .script
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(Answer::Lost);
        let reply = match answer {
            Answer::Bytes(bytes) => Ok(Reply::Answer(bytes)),
            Answer::Error(bytes) => Ok(Reply::Module(bytes)),
            Answer::Lost => Err(Failure::new("fake_mc_stopped")),
            Answer::Late(delay, bytes) => {
                tokio::time::sleep(delay).await;
                self.0.late_ready.fetch_add(1, Ordering::SeqCst);
                Ok(Reply::Answer(bytes))
            }
            Answer::Hold => std::future::pending().await,
        };
        pending.1 = true;
        reply
    }
    fn close(&self) {}
}

pub(crate) fn scope() -> SessionScope {
    serde_json::from_value(json!({"owner":"reserved:prefrontal-core","ref":"pi-mc-lane","epoch":3}))
        .unwrap()
}

pub(crate) struct HttpReply {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Vec<u8>,
}
pub(crate) async fn http(
    url: &str,
    token: &str,
    path: &str,
    headers: &[(&str, String)],
    body: Vec<u8>,
) -> HttpReply {
    let address = url.strip_prefix("http://").unwrap();
    let stream = tokio::net::TcpStream::connect(address).await.unwrap();
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .unwrap();
    let task = tokio::spawn(async move {
        let _ = connection.await;
    });
    let mut request = Request::builder()
        .method("POST")
        .uri(path)
        .header("Host", address)
        .header("Authorization", format!("Bearer {token}"));
    for (name, value) in headers {
        request = request.header(*name, value);
    }
    let response = sender
        .send_request(request.body(Full::new(Bytes::from(body))).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let headers = response.headers().clone();
    let body = response
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes()
        .to_vec();
    task.abort();
    HttpReply {
        status,
        headers,
        body,
    }
}

pub(crate) const SESSION: &str = "pi-mc-session";

/// A bridge launch with Pi's Magic Context lane for the project at `root`, its relay session
/// served by `fake`. Admission is left to the caller: the tests below play the extension, the
/// live test runs the real one.
pub(crate) fn pi_mc_launch(
    root: &Path,
    ledger: crate::management::SharedLedger,
    host_runner: PathBuf,
    fake: &Arc<FakeMc>,
) -> (Bridge, Launch, MagicContextLaunch) {
    let bridge = Bridge::start(Arc::new(Health::default())).unwrap();
    let mc = MagicContextLaunch {
        host_runner,
        project_root: root.to_owned(),
        connection_file: root.join("mc/subc.json"),
        storage_dir: root.join("mc/store"),
        config_path: root.join("mc/magic-context.jsonc"),
    };
    let launch = bridge.launch_with_magic_context(Some(mc.clone())).unwrap();
    launch.select(Lane::Pi, ledger);
    launch.relay_scope(
        fake.relay()
            .session(Some(scope()), root.to_owned(), "pi".into()),
    );
    (bridge, launch, mc)
}

/// Admits `SESSION` the way the extension does: a `prepare` naming the Pi binding, then a
/// ready report. Returns the binding.
async fn admit(bridge: &Bridge, launch: &Launch) -> Value {
    let envelope = |id: &str| json!({"protocol_version":2,"request_id":id,"session_id":SESSION});
    let mut admit = envelope("00000000-0000-4000-8000-000000000001");
    admit["plugin_version"] = json!("0.1.0");
    admit["pi_version"] = json!("1.3.0");
    admit["capabilities"] = Lane::Pi.admission_capabilities(false, true);
    let json_headers = [("Content-Type", "application/json".to_owned())];
    let prepared = http(
        &bridge.url,
        &launch.token,
        "/bridge/v2/admit",
        &json_headers,
        admit.to_string().into_bytes(),
    )
    .await;
    let prepared: Value = serde_json::from_slice(&prepared.body).unwrap();
    assert_eq!(prepared["decision"], "prepare", "{prepared}");
    let mut ready = envelope("00000000-0000-4000-8000-000000000002");
    ready["ready"] = json!(true);
    ready["last_failure"] = Value::Null;
    let ready = http(
        &bridge.url,
        &launch.token,
        "/bridge/v2/magic-context/ready",
        &json_headers,
        ready.to_string().into_bytes(),
    )
    .await;
    assert_eq!(
        serde_json::from_slice::<Value>(&ready.body).unwrap()["decision"],
        "allow"
    );
    prepared["magic_context"].clone()
}

fn unix_ms(after: Duration) -> String {
    (std::time::SystemTime::now() + after)
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis()
        .to_string()
}

struct Endpoint<'a> {
    bridge: &'a Bridge,
    launch: &'a Launch,
    root: &'a Path,
}
impl Endpoint<'_> {
    async fn send(&self, session: &str, id: &str, deadline: Duration, body: &[u8]) -> HttpReply {
        http(
            &self.bridge.url,
            &self.launch.token,
            "/bridge/v2/mc/request",
            &[
                ("Content-Type", "application/octet-stream".into()),
                ("x-thalamus-session", session.into()),
                ("x-thalamus-request-id", id.into()),
                (
                    "x-thalamus-project-root",
                    self.root.to_string_lossy().into(),
                ),
                ("x-thalamus-deadline-ms", unix_ms(deadline)),
            ],
            body.to_vec(),
        )
        .await
    }
}

fn refused(reply: &HttpReply, code: &str) {
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(reply.headers["content-type"], "application/json");
    assert_eq!(
        serde_json::from_slice::<Value>(&reply.body).unwrap(),
        json!({"source":"relay","code":code})
    );
}

/// One recorded exchange as the fake Magic Context plays it. ck-mc reports its own refusals in
/// an Error frame; the oracle that recorded the file writes such an answer as
/// `{"oracle_error": ...}`, so that answer goes back on the Error-frame path, bytes unchanged.
fn scripted(exchange: &Exchange) -> Answer {
    let bytes = exchange.answer_bytes.as_bytes().to_vec();
    match exchange.delivery.as_str() {
        "timeout" => Answer::Late(Duration::from_millis(400), bytes),
        _ if serde_json::from_slice::<Value>(&bytes)
            .is_ok_and(|a| a.get("oracle_error").is_some()) =>
        {
            Answer::Error(bytes)
        }
        _ => Answer::Bytes(bytes),
    }
}

#[tokio::test]
async fn relay_pi_v1_replays_every_exchange_byte_for_byte() {
    let vectors = vectors();
    let root = tempfile::tempdir().unwrap();
    let fake = Arc::new(FakeMc::default());
    let (_store, ledger) = crate::tests::open(&root.path().join("ledger.db"));
    let (bridge, launch, _) = pi_mc_launch(
        root.path(),
        ledger,
        root.path().join("host-runner.js"),
        &fake,
    );
    assert_eq!(admit(&bridge, &launch).await["harness"], "pi");
    let endpoint = Endpoint {
        bridge: &bridge,
        launch: &launch,
        root: root.path(),
    };
    let (mut exchanges, mut module_errors, mut timeouts) = (0, 0, 0);
    // One relay session for all eight cases, in file order: they share one Magic Context store.
    for case in &vectors.cases {
        for (index, step) in case.steps.iter().enumerate() {
            eprintln!(
                "{} step {index}: {} => {}; {} exchanges",
                case.id,
                step.action["kind"],
                action_owner(&step.action).unwrap(),
                step.exchanges.len()
            );
            for exchange in &step.exchanges {
                let request = exchange.request_bytes.as_bytes();
                let id = format!("00000000-0000-4000-8000-{exchanges:012}");
                let answer = scripted(exchange);
                let late = matches!(answer, Answer::Late(..));
                let module = matches!(answer, Answer::Error(_));
                fake.push(answer);
                let abandoned = fake.abandoned.load(Ordering::SeqCst);
                let deadline = if late {
                    Duration::from_millis(100)
                } else {
                    Duration::from_secs(3)
                };
                let reply = endpoint.send(SESSION, &id, deadline, request).await;
                let context = format!("{} step {index} {}", case.id, exchange.method);
                assert_eq!(
                    fake.seen.lock().unwrap()[exchanges],
                    request,
                    "{context}: request bytes changed in transit"
                );
                if late {
                    refused(&reply, "deadline");
                    assert!(
                        fake.abandoned.load(Ordering::SeqCst) > abandoned,
                        "{context}: the relay kept waiting after the deadline"
                    );
                    timeouts += 1;
                } else {
                    assert_eq!(reply.status, StatusCode::OK, "{context}");
                    assert_eq!(
                        reply.headers["x-thalamus-mc-source"],
                        if module { "module" } else { "answer" },
                        "{context}: a Magic Context error became a relay error, or the reverse"
                    );
                    assert_eq!(
                        reply.body,
                        exchange.answer_bytes.as_bytes(),
                        "{context}: answer bytes changed in transit"
                    );
                    module_errors += usize::from(module);
                }
                exchanges += 1;
            }
        }
    }
    assert_eq!((exchanges, module_errors, timeouts), (EXCHANGES, 2, 1));
    // Replay the deleted conversation's original declare/setup once more. The
    // module must not tombstone its relay; MC owns fresh conversation creation.
    let deleted = vectors
        .cases
        .iter()
        .find(|case| case.id == "session-delete-idempotent-and-terminal-step")
        .unwrap();
    for (i, exchange) in deleted.steps[1].exchanges[..2].iter().enumerate() {
        fake.push(scripted(exchange));
        let reply = endpoint
            .send(
                SESSION,
                &format!("00000000-0000-4000-8001-{i:012}"),
                Duration::from_secs(3),
                exchange.request_bytes.as_bytes(),
            )
            .await;
        assert_eq!(reply.status, StatusCode::OK);
        assert_eq!(reply.headers["x-thalamus-mc-source"], "answer");
        assert_eq!(reply.body, exchange.answer_bytes.as_bytes());
        assert_eq!(
            fake.seen.lock().unwrap()[exchanges + i],
            exchange.request_bytes.as_bytes()
        );
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        fake.late_ready.load(Ordering::SeqCst),
        0,
        "the timed-out exchange's late answer was still awaited"
    );
    assert!(
        fake.script.lock().unwrap().is_empty(),
        "all recorded answers consumed"
    );
    let opened = fake.opened.lock().unwrap();
    assert_eq!(opened.len(), 1, "the session's route was reopened");
    assert_eq!(
        opened[0],
        (scope(), root.path().to_owned(), "pi".into(), SESSION.into())
    );
    drop(opened);
    bridge.revoke(&launch);
}
