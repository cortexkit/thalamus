//! Pi's Magic Context lane through the module: the pinned Pi vector file and the HTTP relay
//! endpoint the Pi extension calls, with a fake Magic Context behind the real relay session.
//!
//! `relay-pi-v1.json` holds only the outcomes Magic Context's own generator recorded when it ran
//! its Pi adapter against its real ck-mc oracle: receipts, returned-message digests and counts.
//! Unlike `relay-v1.json` it carries no exchange bytes, so nothing in it can be served through
//! this relay. Replaying those outcomes is Magic Context's job, on its side. The module's part
//! is opaque transport, so these tests pin the file and classify every case, then drive one
//! scripted exchange sequence per case through the endpoint, covering the transport behaviour
//! the case depends on: exact bytes both ways, Magic Context's own errors, deadlines with a
//! late reply, cancellation, a lost route and a session that is not the admitted one.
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
const SHA256: &str = "e23e6be35115206e5bee84280fb4771fba54d62bf2661ae6bedd05ade0fcd5d2";
const SIZE: usize = 7748;

/// What each case's recorded outcome depends on, and so which transport behaviour this
/// module's replay of that case covers. An unknown case is refused rather than skipped.
fn case_transport(id: &str) -> Result<&'static str, &'static str> {
    match id {
        "single-op-retry" => Ok("a retried operation's identical bytes and answer"),
        "hook-timeout-fallback-freeze" => Ok("a deadline whose late reply is dropped"),
        "receipt-publish-and-complete" => Ok("an answer and a Magic Context error frame"),
        "native-cut-applied-and-recovered" => Ok("a lost route that the next call reopens"),
        "tree-branch-switch" => Ok("opaque Pi entry bytes in both directions"),
        "forked-session" => Ok("refusal of a session other than the admitted one"),
        _ => Err("unclassified relay-pi-v1 case"),
    }
}

fn expected_keys(id: &str) -> &'static [&'static str] {
    match id {
        "single-op-retry" => &["hook_calls", "receipt", "wire_sha256"],
        "hook-timeout-fallback-freeze" | "tree-branch-switch" => &["receipt", "wire_sha256"],
        "receipt-publish-and-complete" => &["complete", "headers", "pending"],
        "native-cut-applied-and-recovered" => {
            &["appends", "receipt", "recovered", "uncertain", "wire_sha256"]
        }
        "forked-session" => &["kind", "receipt", "wire_sha256"],
        _ => &[],
    }
}

fn sha256(bytes: &[u8]) -> String {
    use sha2::Digest;
    sha2::Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

#[test]
fn relay_pi_vectors_are_pinned_and_every_case_is_classified() {
    let bytes = std::fs::read(FIXTURE).unwrap();
    assert_eq!(bytes.len(), SIZE);
    assert_eq!(sha256(&bytes), SHA256, "fixture SHA256 before parsing");
    let vectors: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        vectors["schema"], "mc-relay-pi/v1",
        "unknown schemas are not replayable"
    );
    assert_eq!(vectors["generator"]["version"], 1);
    let cases = vectors["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 6);
    for case in cases {
        let id = case["id"].as_str().unwrap();
        case_transport(id).expect("every case has an explicit transport replay");
        let object = case.as_object().unwrap();
        assert_eq!(
            object.keys().map(String::as_str).collect::<Vec<_>>(),
            ["expected", "id"],
            "{id}: exchange bytes appeared; this file can now be replayed byte for byte"
        );
        let mut keys: Vec<_> = case["expected"]
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        assert_eq!(keys, expected_keys(id), "{id}: unclassified expectation");
    }
    assert!(case_transport("a-new-case").is_err());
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
    serde_json::from_value(
        json!({"owner":"reserved:prefrontal-core","ref":"pi-mc-lane","epoch":3}),
    )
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
    launch.relay_scope(fake.relay().session(Some(scope()), root.to_owned(), "pi".into()));
    (bridge, launch, mc)
}

/// Admits `SESSION` the way the extension does: a `prepare` naming the Pi binding, then a
/// ready report. Returns the binding.
async fn admit(bridge: &Bridge, launch: &Launch) -> Value {
    let envelope = |id: &str| json!({"protocol_version":2,"request_id":id,"session_id":SESSION});
    let mut admit = envelope("00000000-0000-4000-8000-000000000001");
    admit["plugin_version"] = json!("0.1.0");
    admit["pi_version"] = json!("1.1.0");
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
                ("x-thalamus-project-root", self.root.to_string_lossy().into()),
                ("x-thalamus-deadline-ms", unix_ms(deadline)),
            ],
            body.to_vec(),
        )
        .await
    }
    async fn cancel(&self, id: &str) -> HttpReply {
        http(
            &self.bridge.url,
            &self.launch.token,
            "/bridge/v2/mc/cancel",
            &[
                ("x-thalamus-session", SESSION.into()),
                ("x-thalamus-request-id", id.into()),
            ],
            vec![],
        )
        .await
    }
}

fn answered(reply: &HttpReply, source: &str, bytes: &[u8]) {
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(reply.headers["content-type"], "application/octet-stream");
    assert_eq!(reply.headers["x-thalamus-mc-source"], source);
    assert_eq!(reply.body, bytes, "the relay changed Magic Context's bytes");
}
fn refused(reply: &HttpReply, code: &str) {
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(reply.headers["content-type"], "application/json");
    assert_eq!(
        serde_json::from_slice::<Value>(&reply.body).unwrap(),
        json!({"source":"relay","code":code})
    );
}

/// Opaque Pi-shaped request bytes for one case: a journal entry with CRLF, non-ASCII text and
/// one byte that is not UTF-8, which the relay must carry without decoding.
fn pi_request(case: &str, step: usize) -> Vec<u8> {
    let mut bytes = json!({"method":"transform.hook","params":{"case":case,"step":step,
        "message":{"id":"9471c07c","type":"message","parentId":null,
            "message":{"role":"user","content":[{"type":"text","text":"Pi entry \r\n\u{e9}\u{2028}"}]}}}})
    .to_string()
    .into_bytes();
    bytes.push(0xff);
    bytes
}

#[tokio::test]
async fn relay_pi_cases_replay_their_transport_through_the_module_endpoint() {
    let root = tempfile::tempdir().unwrap();
    let fake = Arc::new(FakeMc::default());
    let (_store, ledger) = crate::tests::open(&root.path().join("ledger.db"));
    let (bridge, launch, _) = pi_mc_launch(root.path(), ledger, root.path().join("host-runner.js"), &fake);
    let binding = admit(&bridge, &launch).await;
    assert_eq!(binding["harness"], "pi");
    let endpoint = Endpoint {
        bridge: &bridge,
        launch: &launch,
        root: root.path(),
    };
    let vectors: Value = serde_json::from_slice(&std::fs::read(FIXTURE).unwrap()).unwrap();
    let mut exchanges = 0;
    for (index, case) in vectors["cases"].as_array().unwrap().iter().enumerate() {
        let id = case["id"].as_str().unwrap();
        let call = |n: usize| format!("00000000-0000-4000-8000-{:012}", index * 10 + n);
        let request = pi_request(id, 0);
        let answer = [b"{\"answer\":\"".as_slice(), id.as_bytes(), b"\"}\r\n\xfe"].concat();
        let seen_before = fake.seen.lock().unwrap().len();
        eprintln!("{id}: {}", case_transport(id).unwrap());
        match id {
            "single-op-retry" => {
                for n in 0..2 {
                    fake.push(Answer::Bytes(answer.clone()));
                    let reply = endpoint.send(SESSION, &call(n), Duration::from_secs(3), &request).await;
                    answered(&reply, "answer", &answer);
                }
                let seen = fake.seen.lock().unwrap();
                assert_eq!(seen[seen_before..], [request.clone(), request.clone()]);
            }
            "hook-timeout-fallback-freeze" => {
                fake.push(Answer::Late(Duration::from_millis(400), b"LATE".to_vec()));
                let reply = endpoint.send(SESSION, &call(0), Duration::from_millis(150), &request).await;
                refused(&reply, "deadline");
                let abandoned = fake.abandoned.load(Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(400)).await;
                assert_eq!(fake.late_ready.load(Ordering::SeqCst), 0, "a late reply was still awaited");
                assert!(abandoned >= 1, "the relay kept waiting after the deadline");
                fake.push(Answer::Bytes(answer.clone()));
                let next = endpoint.send(SESSION, &call(1), Duration::from_secs(3), &request).await;
                answered(&next, "answer", &answer);
            }
            "receipt-publish-and-complete" => {
                fake.push(Answer::Bytes(answer.clone()));
                answered(&endpoint.send(SESSION, &call(0), Duration::from_secs(3), &request).await, "answer", &answer);
                let error = br#"{"code":"receipt_superseded","message":"MC's own words"}"#;
                fake.push(Answer::Error(error.to_vec()));
                answered(&endpoint.send(SESSION, &call(1), Duration::from_secs(3), &request).await, "module", error);
                // A held call cancelled through the endpoint fails as aborted, not as an answer.
                fake.push(Answer::Hold);
                let held_id = call(2);
                let held = endpoint.send(SESSION, &held_id, Duration::from_secs(3), &request);
                let cancel = async {
                    // Cancel only once Magic Context holds the call, so the cancel has a target.
                    while fake.seen.lock().unwrap().len() < seen_before + 3 {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    endpoint.cancel(&held_id).await
                };
                let (held, cancelled) = tokio::join!(held, cancel);
                assert_eq!(cancelled.status, StatusCode::OK);
                refused(&held, "aborted");
            }
            "native-cut-applied-and-recovered" => {
                let opens = fake.opened.lock().unwrap().len();
                fake.push(Answer::Lost);
                refused(&endpoint.send(SESSION, &call(0), Duration::from_secs(3), &request).await, "relay_unavailable");
                fake.push(Answer::Bytes(answer.clone()));
                answered(&endpoint.send(SESSION, &call(1), Duration::from_secs(3), &request).await, "answer", &answer);
                assert_eq!(fake.opened.lock().unwrap().len(), opens + 1, "the lost route was not reopened");
            }
            "tree-branch-switch" => {
                for step in 0..2 {
                    let request = pi_request(id, step);
                    fake.push(Answer::Bytes(request.clone()));
                    answered(&endpoint.send(SESSION, &call(step), Duration::from_secs(3), &request).await, "answer", &request);
                }
            }
            "forked-session" => {
                let reply = endpoint.send("pi-forked-session", &call(0), Duration::from_secs(3), &request).await;
                assert_eq!(reply.status, StatusCode::UNAUTHORIZED);
                assert_eq!(fake.seen.lock().unwrap().len(), seen_before, "another session reached Magic Context");
                fake.push(Answer::Bytes(answer.clone()));
                answered(&endpoint.send(SESSION, &call(1), Duration::from_secs(3), &request).await, "answer", &answer);
            }
            other => panic!("unhandled case {other}"),
        }
        exchanges += fake.seen.lock().unwrap().len() - seen_before;
    }
    assert_eq!(exchanges, 12);
    assert!(fake.script.lock().unwrap().is_empty(), "all scripted answers consumed");
    for (opened_scope, opened_root, harness, session) in fake.opened.lock().unwrap().iter() {
        assert_eq!(opened_scope, &scope());
        assert_eq!(opened_root, root.path());
        assert_eq!(harness, "pi");
        assert_eq!(session, SESSION);
    }
    bridge.revoke(&launch);
}
