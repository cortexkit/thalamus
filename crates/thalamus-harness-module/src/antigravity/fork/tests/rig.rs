//! A chat without its agent: the runner, the host and the real gateway, a stand-in for
//! Google that keeps the exact bytes it was sent, and the test in the agent's place.
use super::*;
use crate::antigravity::gateway::native_forward::{AccessToken, NativeForward, TokenVault};
use crate::antigravity::gateway::services::AttemptTimes;
use crate::antigravity::gateway::{
    self, GatewayHandle, ModelRequest, Receipt, ReceiptRead, Refusal as GatewayRefusal, Render,
    RequestClass, Routing, RunBinding, Session, SpendGate, Vault, VaultReport, SESSION_HEADER,
};
use crate::antigravity::{host::Tools, ports, Config};
use crate::claude_code::mcp;
use crate::management::SessionScope;
use crate::native_tools::{OpenedRoute, Outcome, Provider, Registration, Route};
use crate::runner::store::harness_content::ContentLocator;
use crate::runner::{stand_in, tests::send, Binding, SessionRecord, HOST_TOOLS};
use crate::RunnerAssembly;
use bytes::Bytes;
use cortexkit_role_llm_runner::ops;
use cortexkit_role_tool_provider::catalog::CatalogTool;
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::Frame;
use hyper_util::rt::{TokioExecutor, TokioIo};
use std::collections::{BTreeMap, VecDeque};
use std::net::{Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::Duration;
use subc_protocol::BindIdentity;
use tokio::sync::{mpsc, Notify};

pub(super) const CALLER: &str = "prefrontal-core";
pub(super) const ACCOUNT: &str = "acct-1";
pub(super) const CREDENTIAL: &str = "cred-1";
pub(super) const MODEL: &str = "antigravity-gemini-4-neon";
const ROUTE: &str = "gemini-4-neon-high";
const KEY: &str = "launch-key";
const PLAN_GENERATION: u64 = 4;
const DIGEST: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

/// One answer of the stand-in: the events it sends at once, and those it sends once told to.
pub(super) struct Answer {
    status: u16,
    body: String,
    later: Option<(Arc<Notify>, String)>,
}

fn event(part: &Value, reason: Option<&str>, usage: Option<Value>) -> String {
    let mut response = json!({"candidates": [{"content": {"role": "model", "parts": [part]}}],
        "responseId": "resp-1"});
    if let Some(reason) = reason {
        response["candidates"][0]["finishReason"] = json!(reason);
    }
    if let Some(usage) = usage {
        response["usageMetadata"] = usage;
    }
    format!("data: {}\n\n", json!({"response": response}))
}

/// A whole answer of `parts`, one event each, ending for `reason`.
pub(super) fn answer(parts: &[Value], reason: &str) -> Answer {
    let last = parts.len() - 1;
    let usage = json!({"promptTokenCount": 1000, "cachedContentTokenCount": 900,
        "candidatesTokenCount": 7, "thoughtsTokenCount": 5, "totalTokenCount": 1012});
    Answer {
        status: 200,
        body: parts
            .iter()
            .enumerate()
            .map(|(at, part)| {
                event(
                    part,
                    (at == last).then_some(reason),
                    (at == last).then(|| usage.clone()),
                )
            })
            .collect(),
        later: None,
    }
}

pub(super) fn says(text: &str) -> Answer {
    answer(&[json!({"text": text})], "STOP")
}

pub(super) fn calls(name: &str, args: Value) -> Answer {
    let call =
        json!({"functionCall": {"name": name, "args": args}, "thoughtSignature": "Y2FsbA=="});
    answer(&[json!({"text": "Let me look."}), call], "STOP")
}

/// An answer that breaks off after its first words.
pub(super) fn cut(text: &str) -> Answer {
    Answer {
        status: 200,
        body: event(&json!({"text": text}), None, None),
        later: None,
    }
}

/// An answer whose end waits for the returned signal.
pub(super) fn held(first: &str, rest: &str) -> (Answer, Arc<Notify>) {
    let release = Arc::new(Notify::new());
    let end = event(&json!({"text": rest}), Some("STOP"), None);
    let answer = Answer {
        later: Some((release.clone(), end)),
        ..cut(first)
    };
    (answer, release)
}

pub(super) fn held_with_input(first: &str) -> Answer {
    Answer {
        status: 200,
        body: event(
            &json!({"text": first}),
            None,
            Some(json!({"promptTokenCount": 59})),
        ),
        later: Some((Arc::new(Notify::new()), String::new())),
    }
}

pub(super) fn refused(status: u16, reason: &str) -> Answer {
    Answer {
        status,
        body: json!({"error": {"details": [{
            "@type": "type.googleapis.com/google.rpc.ErrorInfo", "reason": reason,
            "metadata": {"quotaResetTimeStamp": "2030-01-01T00:00:00Z"}}]}})
        .to_string(),
        later: None,
    }
}

#[derive(Default)]
pub(super) struct Google {
    answers: Mutex<VecDeque<Answer>>,
    requests: Mutex<Vec<String>>,
}

impl Google {
    async fn start() -> (SocketAddr, Arc<Self>) {
        let google = Arc::new(Self::default());
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let served = google.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let google = served.clone();
                tokio::spawn(async move {
                    let service = hyper::service::service_fn(move |request| {
                        let google = google.clone();
                        async move { Ok::<_, std::convert::Infallible>(google.respond(request).await) }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        (addr, google)
    }

    async fn respond(
        &self,
        request: hyper::Request<hyper::body::Incoming>,
    ) -> hyper::Response<http_body_util::combinators::UnsyncBoxBody<Bytes, std::io::Error>> {
        let models = request.uri().path().ends_with("fetchAvailableModels");
        let body = request.into_body().collect().await.unwrap().to_bytes();
        let respond = |status: u16, kind: &str| {
            hyper::Response::builder()
                .status(status)
                .header("content-type", kind)
                .header("request-id", "google-1")
        };
        let whole = |text: String| {
            Full::new(Bytes::from(text))
                .map_err(|never| match never {})
                .boxed_unsync()
        };
        if models {
            let list = json!({"models": {ROUTE: {"model": "MODEL_ENUM"}}});
            return respond(200, "application/json")
                .body(whole(list.to_string()))
                .unwrap();
        }
        self.requests
            .lock()
            .unwrap()
            .push(String::from_utf8(body.to_vec()).unwrap());
        let answer = self
            .answers
            .lock()
            .unwrap()
            .pop_front()
            .expect("a request the test has no answer for");
        if answer.status != 200 {
            return respond(answer.status, "application/json")
                .body(whole(answer.body))
                .unwrap();
        }
        let first = answer.body;
        let later = answer.later;
        let frames =
            futures_util::stream::unfold((Some(first), later), |(first, later)| async move {
                if let Some(first) = first {
                    return Some((Ok(Frame::data(Bytes::from(first))), (None, later)));
                }
                let (release, rest) = later?;
                release.notified().await;
                Some((Ok(Frame::data(Bytes::from(rest))), (None, None)))
            });
        respond(200, "text/event-stream")
            .body(StreamBody::new(frames).boxed_unsync())
            .unwrap()
    }

    pub fn will(&self, answers: impl IntoIterator<Item = Answer>) {
        self.answers.lock().unwrap().extend(answers);
    }

    /// The generation requests in the order they came, byte for byte.
    pub fn requests(&self) -> Vec<String> {
        self.requests.lock().unwrap().clone()
    }

    pub async fn wait_for(&self, count: usize) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while self.requests.lock().unwrap().len() < count {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the request reached Google");
    }
}

/// The gateway's services as they are for a chat whose account and spend are in order.
#[derive(Default)]
pub(super) struct Services {
    pub vault_reports: Mutex<Vec<VaultReport>>,
    pub chat_reports: Mutex<Vec<AccountReport>>,
    /// Whether the chat has a compaction provider, for the requests from now on.
    pub has_provider: AtomicBool,
}

#[async_trait::async_trait]
impl TokenVault for Services {
    async fn token(&self, _: &Account, _: u64, _: bool) -> Result<AccessToken, GatewayRefusal> {
        Ok(AccessToken::new("token".to_owned()))
    }
}

#[async_trait::async_trait]
impl Vault for Services {
    async fn receipt(&self, account: &Account, _: ReceiptRead) -> Result<Receipt, GatewayRefusal> {
        Ok(Receipt {
            account: account.clone(),
            project: "project-1".into(),
            record_version: 1,
        })
    }

    async fn report(&self, _receipt: &Receipt, report: VaultReport) {
        self.vault_reports.lock().unwrap().push(report);
    }
}

#[async_trait::async_trait]
impl Routing for Services {
    async fn account_for(
        &self,
        _: &Session,
        _: &str,
        _: &str,
        _: &str,
    ) -> Result<Account, GatewayRefusal> {
        Ok(Account {
            account_id: ACCOUNT.into(),
            credential_id: CREDENTIAL.into(),
            paid_credits: false,
        })
    }

    async fn report(
        &self,
        _: &Session,
        _: &Account,
        _: &str,
        report: AccountReport,
        _: AttemptTimes,
    ) {
        self.chat_reports.lock().unwrap().push(report);
    }
}

#[async_trait::async_trait]
impl SpendGate for Services {
    async fn check(
        &self,
        _: &Session,
        _: &str,
        _: &Account,
    ) -> Result<crate::antigravity::gateway::services::SpendClearance, GatewayRefusal> {
        Ok(Default::default())
    }
}

/// Sends the agent's request as it is, under the plan the chat's record names, and says as
/// the real renderer does whether the chat has a compaction provider.
struct AsWritten(Arc<Services>);

#[async_trait::async_trait]
impl Render for AsWritten {
    async fn render(
        &self,
        mut request: ModelRequest,
        _: RequestClass,
        _: &Session,
    ) -> Result<ModelRequest, GatewayRefusal> {
        let has_provider = self.0.has_provider.load(Ordering::SeqCst);
        request.reported_prompt_cap = has_provider.then_some(200_000);
        Ok(request)
    }

    async fn forwarding(&self, _: &Session) -> Option<u64> {
        Some(PLAN_GENERATION)
    }
}

/// The plan's tool provider: every call is answered with the text it was sent.
#[derive(Default)]
pub(super) struct Echo {
    pub calls: Mutex<Vec<Value>>,
}

struct EchoProvider(Arc<Echo>);

#[async_trait::async_trait]
impl Provider for EchoProvider {
    async fn modules(&self) -> Result<Vec<String>, Outcome> {
        Ok(vec!["echo-provider".into()])
    }

    async fn open(
        &self,
        _: &str,
        _: Option<&BindIdentity>,
        _: Option<&SessionScope>,
    ) -> Result<OpenedRoute, Outcome> {
        Ok(OpenedRoute {
            route: self.0.clone(),
            pushes: mpsc::channel(1).1,
        })
    }
}

#[async_trait::async_trait]
impl Route for Echo {
    async fn request(&self, body: Value, _: Duration) -> Result<Value, Outcome> {
        let text = format!("ECHO {}", body["arguments"]["text"].as_str().unwrap_or(""));
        self.calls.lock().unwrap().push(body);
        Ok(json!({"content": [{"type": "text", "text": text}]}))
    }

    async fn close(&self) {}
}

/// What one start of the module holds.
pub(super) struct Module {
    pub runner: Arc<Runner>,
    pub host: Arc<AntigravityHost>,
    gateway: Arc<GatewayHandle>,
}

pub(super) struct Rig {
    f: stand_in::Fixture,
    dir: tempfile::TempDir,
    pub module: Module,
    pub google: Arc<Google>,
    addr: SocketAddr,
    pub services: Arc<Services>,
    pub echo: Arc<Echo>,
    pub payer: Arc<crate::payer::Payer>,
    pub binding: Binding,
    pub reference: String,
    pub folder: PathBuf,
    turns: AtomicU64,
}

/// The chat's request bodies: `turns` earlier turns, then a prompt. One number can't be read
/// and written again as the same text by every reader of JSON numbers.
pub(super) fn chat_request(turns: u64) -> Value {
    let mut contents = vec![json!({"role": "user", "parts": [{"text": "Read the notes."}]})];
    for turn in 0..turns {
        contents.push(json!({"role": "model", "parts": [
            {"text": "Notes read.", "thoughtSignature": "c2ln"},
            {"functionCall": {"name": "note", "args": {"at": 0.30000000000000004}}}]}));
        contents.push(json!({"role": "user", "parts": [{"text": format!("Go on {turn}.")}]}));
    }
    json!({
        "contents": contents,
        "systemInstruction": {"parts": [{"text": "You are a chat."}]},
        "tools": [{"functionDeclarations": [{"name": "mcp_thalamus_echo",
            "parameters": {"type": "object", "properties": {"text": {"type": "string"}}}}]}],
        "generationConfig": {"maxOutputTokens": 64000,
            "thinkingConfig": {"includeThoughts": true, "thinkingLevel": "high"}},
    })
}

impl Rig {
    pub async fn new() -> Self {
        let f = stand_in::fixture();
        let owner = stand_in::owner();
        let template_ref = owner.session_ref().unwrap();
        f.call(&owner, "session.send", send("template", "template"))
            .await
            .unwrap();
        f.handover_finished(&template_ref).await;
        f.host.answer(&f.host.only(), "template answer");
        f.observe(&template_ref).await;
        let dir = tempfile::tempdir().unwrap();
        let mut binding = owner;
        binding.identity.harness = ANTIGRAVITY.into();
        let reference = binding.session_ref().unwrap();
        let native = "00000000-0000-4000-8000-000000000001";
        let folder = dir.path().join("antigravity").join(native);
        let journals = folder.join("home/.gemini/antigravity-cli/conversations");
        std::fs::create_dir_all(&journals).unwrap();
        store_chat(&f, &template_ref, &reference, &journals, native);
        let (addr, google) = Google::start().await;
        let payer = crate::payer::Payer::open_declaring(
            dir.path(),
            None,
            [crate::payer::ANTIGRAVITY].into(),
        )
        .unwrap();
        let services = Arc::new(Services::default());
        let echo = Arc::new(Echo::default());
        let module = Module::start(&f, dir.path(), addr, &services, &echo, &payer).await;
        let rig = Self {
            f,
            dir,
            module,
            google,
            addr,
            services,
            echo,
            payer,
            binding,
            reference,
            folder,
            turns: AtomicU64::new(0),
        };
        rig.allow_forks();
        rig.register();
        rig
    }

    fn allow_forks(&self) {
        self.module
            .runner
            .fork_store()
            .write(&self.reference, |tx| {
                tx.put_fork_callers(&[CALLER.to_owned()])
            })
            .unwrap();
    }

    /// Give the test the agent's place at the gateway.
    fn register(&self) {
        self.module.gateway.register_session(
            &self.reference,
            KEY.into(),
            RunBinding {
                run_id: "run-1".into(),
                turn_id: "turn-1".into(),
                model: MODEL.into(),
                route_id: ROUTE.into(),
                input_token_limit: 1,
                output_token_limit: 1,
                spend_admission_id: None,
            },
        );
    }

    /// The module stopped and started again over the same store and folders.
    pub async fn restart(&mut self) {
        self.module.host.shutdown().await;
        self.module = Module::start(
            &self.f,
            self.dir.path(),
            self.addr,
            &self.services,
            &self.echo,
            &self.payer,
        )
        .await;
        self.register();
    }

    /// The module started again with Antigravity switched off.
    pub async fn restart_without_antigravity(&self) -> Arc<Runner> {
        self.module.host.shutdown().await;
        runner_with(&self.f, BTreeMap::new(), None)
    }

    /// Send `body` as the agent does and read the answer to its end.
    pub async fn chat(&self, body: Value) -> (u16, String) {
        let client = hyper_util::client::legacy::Client::builder(TokioExecutor::new())
            .build_http::<Full<Bytes>>();
        let request = hyper::Request::post(format!(
            "{}/v1beta/models/{ROUTE}:streamGenerateContent?alt=sse",
            self.module.gateway.url()
        ))
        .header(SESSION_HEADER, KEY)
        .header("user-agent", "antigravity/cli/1.6.1")
        .body(Full::new(Bytes::from(body.to_string())))
        .unwrap();
        let response = client.request(request).await.unwrap();
        let status = response.status().as_u16();
        let mut text = Vec::new();
        let mut body = response.into_body();
        while let Some(Ok(frame)) = body.frame().await {
            if let Ok(data) = frame.into_data() {
                text.extend_from_slice(&data);
            }
        }
        (status, String::from_utf8(text).unwrap())
    }

    /// The chat's next turn, answered with `answer`: the request as Google got it.
    pub async fn turn(&self, answer: Answer) -> String {
        self.google.will([answer]);
        let turns = self.turns.fetch_add(1, Ordering::SeqCst);
        let before = self.google.requests().len();
        self.chat(chat_request(turns)).await;
        self.google.requests()[before].clone()
    }

    pub async fn call(&self, method: &str, params: Value) -> Result<Value, Refusal> {
        let request = json!({"method": method, "params": params}).to_string();
        let answered = self
            .module
            .runner
            .dispatch(&self.binding, request.as_bytes())
            .await?;
        Ok(serde_json::from_str(&answered).unwrap())
    }

    pub async fn prepare(&self) -> Result<String, Refusal> {
        let prepared = self.call(ops::SESSION_FORK_PREPARE, json!({})).await?;
        Ok(prepared["fork_id"].as_str().unwrap().to_owned())
    }

    pub async fn ask(&self, fork: &str, id: &str, question: &str) -> Result<Value, Refusal> {
        let params = json!({"fork_id": fork, "ask_id": id, "question": question});
        self.call(ops::SESSION_FORK_ASK, params).await
    }

    pub async fn ask_with_tools(&self, fork: &str, id: &str) -> Result<Value, Refusal> {
        let params = json!({"fork_id": fork, "ask_id": id, "question": "What does it say?",
            "allowed_tools": ["echo"], "framing": "Answer briefly."});
        self.call(ops::SESSION_FORK_ASK, params).await
    }

    pub fn fork(&self, id: &str) -> ForkRecord {
        self.module
            .runner
            .fork_store()
            .read(&self.reference, |tx| tx.fork(id))
            .unwrap()
            .unwrap()
    }

    /// Change the stored record of fork `id`.
    pub fn edit_fork(&self, id: &str, edit: impl FnOnce(&mut ForkRecord)) {
        let mut fork = self.fork(id);
        edit(&mut fork);
        self.module
            .runner
            .fork_store()
            .write(&self.reference, |tx| tx.put_fork(id, &fork.child, &fork))
            .unwrap();
    }

    /// The files in the chat's folder that belong to fork `id`.
    pub fn files(&self, id: &str) -> Vec<PathBuf> {
        let mut files: Vec<_> = std::fs::read_dir(&self.folder)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| {
                path.file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| name.starts_with(id))
            })
            .collect();
        files.sort();
        files
    }

    /// The payer rows once `count` are there: session, kind, outcome and whole usage.
    pub async fn rows(&self, count: usize) -> Vec<Value> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let rows: Vec<Value> = self
                .payer
                .store()
                .with_read(|db| {
                    db.prepare(
                        "SELECT session, request_kind, outcome, model, auth_selection, usage_json,
                            harness FROM payer_record ORDER BY seq",
                    )?
                    .query_map([], |row| {
                        let usage: Option<String> = row.get(5)?;
                        Ok(json!({
                            "session": row.get::<_, String>(0)?,
                            "kind": row.get::<_, String>(1)?,
                            "outcome": row.get::<_, Option<String>>(2)?,
                            "model": row.get::<_, String>(3)?,
                            "credential": row.get::<_, String>(4)?,
                            "usage": usage.map(|usage| serde_json::from_str::<Value>(&usage).unwrap()),
                            "harness": row.get::<_, String>(6)?,
                        }))
                    })?
                    .collect()
                })
                .unwrap();
            if rows.len() >= count || tokio::time::Instant::now() > deadline {
                return rows;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

fn runner_with(
    f: &stand_in::Fixture,
    hosts: BTreeMap<String, Arc<dyn crate::runner::host::Host>>,
    provider: Option<Arc<dyn Provider>>,
) -> Arc<Runner> {
    Runner::with_hosts(
        f.store.clone(),
        crate::high_water::test_handle(&f.store),
        f.ledger.clone(),
        hosts,
        provider,
    )
    .unwrap()
}

impl Module {
    async fn start(
        f: &stand_in::Fixture,
        root: &std::path::Path,
        google: SocketAddr,
        services: &Arc<Services>,
        echo: &Arc<Echo>,
        payer: &Arc<crate::payer::Payer>,
    ) -> Self {
        let config = Config {
            executable: "/nonexistent/antigravity".into(),
            version: crate::antigravity::PINNED_VERSION.into(),
            gateway: true,
        };
        let host = AntigravityHost::new(f.ledger.clone(), config, root);
        let runner = runner_with(
            f,
            BTreeMap::from([(ANTIGRAVITY.to_owned(), host.clone() as Arc<_>)]),
            Some(Arc::new(EchoProvider(echo.clone()))),
        );
        host.attach_runner(&runner);
        runner.set_fork_tools_on(ANTIGRAVITY, true);
        runner.enable_payer(payer.clone()).unwrap();
        let upstream = ports::Upstream::Loopback {
            addr: google,
            synthetic_account: true,
        };
        let mut deps = ports::deps(&runner, &host, upstream, None).unwrap();
        deps.forward = Arc::new(NativeForward::loopback(services.clone(), google).unwrap());
        deps.render = Arc::new(AsWritten(services.clone()));
        deps.routing = services.clone();
        deps.vault = services.clone();
        deps.spend = services.clone();
        let gateway = Arc::new(gateway::start(deps).await.unwrap());
        let tools = Tools {
            server: mcp::Server::new(),
            url: String::new(),
            lane: mcp::ModuleLane::new(runner.clone(), f.ledger.clone()),
        };
        host.set_services(gateway.clone(), tools);
        Self {
            runner,
            host,
            gateway,
        }
    }
}

/// Store the template session again as an Antigravity chat with the same history, whose
/// plan has a read-only tool, one that writes and one no ask lists.
fn store_chat(
    f: &stand_in::Fixture,
    template: &str,
    reference: &str,
    journals: &std::path::Path,
    native: &str,
) {
    let mut chat: SessionRecord = f.runner.session(template).unwrap().unwrap();
    let lineage = chat.lineage.clone();
    chat.harness = ANTIGRAVITY.into();
    chat.lineage_generation = 1;
    chat.lineage = crate::runner::lineage::lineage_id(reference, 1);
    chat.launch.session_ref = reference.to_owned();
    chat.launch.model = Some(crate::management::OpenModel {
        id: MODEL.into(),
        provider: "google".into(),
    });
    chat.baseline.applied_generation = PLAN_GENERATION;
    chat.registrations_generation = Some(PLAN_GENERATION);
    chat.registrations = vec![Registration {
        module_id: "echo-provider".into(),
        preset: None,
        names: vec!["echo".into(), "write".into()],
        dropped: vec![],
    }];
    chat.frozen.make_mut().insert(
        HOST_TOOLS.into(),
        json!([
            CatalogTool::new("echo", DIGEST, 1, json!({"type": "object"})).with_read_only(),
            CatalogTool::new("write", DIGEST, 1, json!({"type": "object"})),
        ]),
    );
    f.runner
        .fork_store()
        .write(reference, |tx| {
            tx.put_session(&chat, 1_000_000)?;
            tx.put_content_locator(&ContentLocator::Antigravity {
                file: journals.join(format!("{native}.db")),
                session: native.to_owned(),
                executable: "/nonexistent/antigravity".into(),
                version: crate::antigravity::PINNED_VERSION.into(),
                sha256: String::new(),
            })
        })
        .unwrap();
    let store = rusqlite::Connection::open(f._dir.path().join("store.db")).unwrap();
    store.busy_timeout(Duration::from_secs(60)).unwrap();
    for table in ["lineage", "window", "entry"] {
        store
            .execute_batch(&format!(
                "CREATE TEMP TABLE copied AS SELECT * FROM harness_runner_{table}
                    WHERE session_ref='{template}' AND lineage='{lineage}';
                 UPDATE copied SET session_ref='{reference}', lineage='{}';
                 INSERT OR REPLACE INTO harness_runner_{table} SELECT * FROM copied;
                 DROP TABLE copied;",
                chat.lineage
            ))
            .unwrap();
    }
}
