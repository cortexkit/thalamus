use std::collections::{HashSet, VecDeque};
use std::convert::Infallible;
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use futures_util::stream::StreamExt;
use hyper::body::Frame;
use hyper::HeaderMap;
use hyper_util::rt::TokioIo;
use thalamus_harness_runner::payer::report::Row;
use tokio::task::JoinSet;

use super::step_model::{StepModel, StepModels};
use super::*;

mod connections;
mod limits;
mod long_history;
mod model_change;
pub(in crate::antigravity) mod module_vault;
mod outages;

fn client() -> hyper_util::client::legacy::Client<
    hyper_util::client::legacy::connect::HttpConnector,
    Full<Bytes>,
> {
    hyper_util::client::legacy::Client::builder(hyper_util::rt::TokioExecutor::new()).build_http()
}

const KEY: &str = "synthetic-session-key";
const MODELS: &str = "/v1beta/models?pageSize=1000";
const GENERATE: &str = "/v1beta/models/test-route:streamGenerateContent?alt=sse";

#[derive(Default)]
struct Services {
    /// What the run was said to wait for, in order; `None` when a wait ended.
    waits_told: Mutex<Vec<Option<crate::runner::host_retry::RetryScheduled>>>,
    choices: Mutex<Vec<(String, String, String)>>,
    route_reports: Mutex<Vec<(Account, AccountReport)>>,
    /// The request id of each report, in order.
    report_ids: Mutex<Vec<String>>,
    /// The accounts named as refusing, for each question after a limit.
    after_limit: Mutex<Vec<Vec<Account>>>,
    /// What routing answers those questions, in turn; no account once they are used.
    continued: Mutex<VecDeque<Account>>,
    /// Routing says "wait" to every question while set, until the notification.
    waits: Mutex<Option<Arc<tokio::sync::Notify>>>,
    waiting: tokio::sync::Notify,
    /// Dropped waits: a question that ended before routing answered it.
    abandoned: Arc<std::sync::atomic::AtomicUsize>,
    reads: Mutex<Vec<(Account, ReceiptRead)>>,
    vault_reports: Mutex<Vec<(u64, VaultReport)>>,
    spend_checks: Mutex<Vec<(String, String, String)>>,
    spend_refusal: AtomicBool,
    spend_switch: Mutex<Option<Account>>,
    /// What requests go out on instead of the registered model.
    model: Mutex<Option<StepModel>>,
    /// The error codes that the newly picked model was given up with, or none.
    model_refusals: Mutex<Vec<Option<String>>>,
    /// What routing answers instead of an account, when set.
    routing_refusal: Mutex<Option<Refusal>>,
    decision_grant_not_reusable: AtomicBool,
    rows: Mutex<Vec<Row>>,
    /// How many more sends the catalog's trust state allows; without one, every send.
    catalog_allows: Mutex<Option<usize>>,
}

#[async_trait]
impl CatalogCheck for Services {
    async fn check(&self, _session: &Session) -> Result<(), Refusal> {
        use crate::catalog_trust::TrustRefusal::Withdrawn;
        match self.catalog_allows.lock().unwrap().as_mut() {
            None => Ok(()),
            Some(0) => Err(Refusal::new(
                StatusCode::BAD_REQUEST,
                services::CATALOG_WITHDRAWN,
                Withdrawn.message(),
            )
            .ending_run(Withdrawn.run_error())),
            Some(left) => {
                *left -= 1;
                Ok(())
            }
        }
    }
}

struct Waiting(Arc<std::sync::atomic::AtomicUsize>);

impl Drop for Waiting {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

impl Services {
    async fn wait(&self) {
        let release = self.waits.lock().unwrap().clone();
        if let Some(release) = release {
            let waiting = Waiting(self.abandoned.clone());
            self.waiting.notify_one();
            release.notified().await;
            std::mem::forget(waiting);
        }
    }
}

#[async_trait]
impl Routing for Services {
    fn may_reuse(&self, _session: &Session, _provider: &str, _account: &Account) -> bool {
        !self.decision_grant_not_reusable.load(Ordering::SeqCst)
    }

    fn decision_in_force(&self, _session: &Session) -> bool {
        self.decision_grant_not_reusable.load(Ordering::SeqCst)
    }

    fn waiting(
        &self,
        _session: &Session,
        retry: Option<crate::runner::host_retry::RetryScheduled>,
    ) {
        self.waits_told.lock().unwrap().push(retry);
    }

    async fn account_for(
        &self,
        session: &Session,
        provider: &str,
        plane: &str,
        _request_id: &str,
    ) -> Result<Account, Refusal> {
        self.wait().await;
        let mut choices = self.choices.lock().unwrap();
        choices.push((session.run.run_id.clone(), provider.into(), plane.into()));
        if let Some(refusal) = self.routing_refusal.lock().unwrap().clone() {
            return Err(refusal);
        }
        Ok(Account {
            account_id: format!("account-{}", choices.len()),
            credential_id: format!("credential-{}", choices.len()),
            paid_credits: false,
        })
    }

    async fn account_after_limit(
        &self,
        _session: &Session,
        _provider: &str,
        _request_id: &str,
        refused: &[Account],
    ) -> Option<Account> {
        self.after_limit.lock().unwrap().push(refused.to_vec());
        self.wait().await;
        self.continued.lock().unwrap().pop_front()
    }

    async fn report(
        &self,
        _session: &Session,
        account: &Account,
        request_id: &str,
        observation: AccountReport,
        _times: services::AttemptTimes,
    ) {
        self.route_reports
            .lock()
            .unwrap()
            .push((account.clone(), observation));
        self.report_ids.lock().unwrap().push(request_id.to_owned());
    }
}

#[async_trait]
impl Vault for Services {
    async fn receipt(&self, account: &Account, read: ReceiptRead) -> Result<Receipt, Refusal> {
        self.reads.lock().unwrap().push((account.clone(), read));
        let (version, project) = match read {
            ReceiptRead::Current => (3, "project-from-vault"),
            ReceiptRead::Fresh => (4, "different-project-from-renewed-receipt"),
        };
        Ok(Receipt {
            account: account.clone(),
            record_version: version,
            project: project.into(),
        })
    }

    async fn report(&self, receipt: &Receipt, observation: VaultReport) {
        self.vault_reports
            .lock()
            .unwrap()
            .push((receipt.record_version, observation));
    }
}

#[async_trait]
impl StepModels for Services {
    async fn of_request(
        &self,
        _session: &Session,
        _step: bool,
    ) -> Result<Option<StepModel>, Refusal> {
        Ok(self.model.lock().unwrap().clone())
    }

    async fn answered(&self, _session: &Session) {
        let mut model = self.model.lock().unwrap();
        model.as_mut().expect("a model was tried").trial = false;
    }

    async fn refused(&self, _session: &Session, refused: Option<&RunError>) -> bool {
        self.model_refusals
            .lock()
            .unwrap()
            .push(refused.map(|error| error.provider_code.clone()));
        refused.is_some() && self.model.lock().unwrap().take().is_some()
    }
}

#[async_trait]
impl SpendGate for Services {
    async fn check(
        &self,
        session: &Session,
        digest: &str,
        account: &Account,
    ) -> Result<super::services::SpendClearance, Refusal> {
        self.spend_checks.lock().unwrap().push((
            session.run.run_id.clone(),
            digest.into(),
            account.credential_id.clone(),
        ));
        if self.spend_refusal.load(Ordering::Acquire) {
            return Err(Refusal::new(
                StatusCode::FORBIDDEN,
                "SPEND_LIMIT_REACHED",
                "the run is paused at its spending limit",
            ));
        }
        if let Some(account) = self.spend_switch.lock().unwrap().take() {
            return Ok(super::services::SpendClearance {
                admission_id: Some("admission-new".into()),
                account: Some(account),
            });
        }
        Ok(super::services::SpendClearance {
            admission_id: Some("verified-spend-admission".into()),
            account: None,
        })
    }
}

impl PayerSink for Services {
    fn record(&self, row: Row) {
        self.rows.lock().unwrap().push(row);
    }
}

enum Reply {
    Stream {
        chunks: Vec<&'static str>,
        stays_open: bool,
    },
    Error(StatusCode, Value),
    /// A refusal whose body breaks off.
    Broken(StatusCode),
}

fn success() -> Reply {
    Reply::Stream {
        chunks: vec!["data: {\"response\":{\"candidates\":[{\"finishReason\":\"STOP\"}]}}\n\n"],
        stays_open: false,
    }
}

fn error(status: StatusCode, reason: &str) -> Reply {
    Reply::Error(
        status,
        json!({"error": {"message": "synthetic refusal", "details": [{
            "@type": "type.googleapis.com/google.rpc.ErrorInfo", "reason": reason,
            "metadata": {"quotaResetTimeStamp": "2030-01-01T00:00:00Z"}
        }]}}),
    )
}

#[derive(Default)]
struct Upstream {
    replies: Mutex<VecDeque<Reply>>,
    seen: Mutex<Vec<(HeaderMap, Value)>>,
}

impl Upstream {
    async fn respond(&self, request: Request<Incoming>) -> Result<Response<Body>, Infallible> {
        let path = request.uri().path_and_query().unwrap().as_str();
        let model_list = path == "/v1internal:fetchAvailableModels";
        assert!(
            model_list
                || matches!(
                    path,
                    "/stream" | "/v1internal:streamGenerateContent?alt=sse"
                )
        );
        assert_eq!(request.method(), Method::POST);
        let (parts, body) = request.into_parts();
        let data = body.collect().await.unwrap().to_bytes();
        self.seen
            .lock()
            .unwrap()
            .push((parts.headers, serde_json::from_slice(&data).unwrap()));
        if model_list {
            return Ok(json_response(
                StatusCode::OK,
                json!({"models": {"test-route": {"model": "TEST_MODEL"}}}),
            ));
        }
        let reply = self.replies.lock().unwrap().pop_front();
        Ok(match reply {
            Some(Reply::Stream { chunks, stays_open }) => {
                let frames = futures_util::stream::iter(
                    chunks
                        .into_iter()
                        .map(|chunk| Ok(Frame::data(Bytes::from_static(chunk.as_bytes())))),
                );
                let tail = futures_util::stream::poll_fn(move |_| {
                    if stays_open {
                        std::task::Poll::Pending
                    } else {
                        std::task::Poll::Ready(None)
                    }
                });
                Response::builder()
                    .header(CONTENT_TYPE, "text/event-stream")
                    .body(http_body_util::StreamBody::new(frames.chain(tail)).boxed_unsync())
                    .unwrap()
            }
            Some(Reply::Error(status, body)) => {
                let mut reply = json_response(status, body);
                reply
                    .headers_mut()
                    .insert("retry-after", "0".parse().unwrap());
                reply
            }
            Some(Reply::Broken(status)) => {
                let frames = futures_util::stream::iter([
                    Ok(Frame::data(Bytes::from_static(b"{\"error\":"))),
                    Err("the connection broke".into()),
                ]);
                Response::builder()
                    .status(status)
                    .body(http_body_util::StreamBody::new(frames).boxed_unsync())
                    .unwrap()
            }
            None => json_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                json!({"error": "unexpected request"}),
            ),
        })
    }
}

struct Fixture {
    gateway: GatewayHandle,
    terminal: watch::Receiver<Option<RunError>>,
    services: Arc<Services>,
    upstream: Arc<Upstream>,
    upstream_task: JoinHandle<()>,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.upstream_task.abort();
    }
}

impl Fixture {
    async fn new(replies: Vec<Reply>, render: impl Render + 'static) -> Self {
        Self::with_deps(replies, |address, services| deps(address, services, render)).await
    }

    async fn with_deps(
        replies: Vec<Reply>,
        make_deps: impl FnOnce(SocketAddr, Arc<Services>) -> GatewayDeps,
    ) -> Self {
        let services = Arc::new(Services::default());
        let upstream = Arc::new(Upstream {
            replies: Mutex::new(replies.into()),
            ..Upstream::default()
        });
        let tcp = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let gateway = start_at_pace(
            make_deps(tcp.local_addr().unwrap(), services.clone()),
            Duration::from_millis(5),
        )
        .await
        .unwrap();
        let terminal = gateway.register_session("session", KEY.into(), binding("run"));
        let stand_in = upstream.clone();
        let upstream_task = tokio::spawn(async move {
            let mut children = JoinSet::new();
            loop {
                tokio::select! {
                    _ = children.join_next(), if !children.is_empty() => {},
                    accepted = tcp.accept() => {
                        let stand_in = stand_in.clone();
                        let (socket, _) = accepted.unwrap();
                        children.spawn(async move {
                            let service = hyper::service::service_fn(move |request| {
                                let stand_in = stand_in.clone();
                                async move { stand_in.respond(request).await }
                            });
                            hyper::server::conn::http1::Builder::new().serve_connection(TokioIo::new(socket), service).await.ok();
                        });
                    }
                }
            }
        });
        Self {
            gateway,
            terminal,
            services,
            upstream,
            upstream_task,
        }
    }

    async fn call(
        &self,
        method: Method,
        path: &str,
        key: Option<&str>,
        body: Value,
    ) -> (StatusCode, Bytes) {
        let mut request = Request::builder()
            .method(method)
            .uri(format!("{}{path}", self.gateway.url()))
            .header(hyper::header::USER_AGENT, "antigravity/test");
        if let Some(key) = key {
            request = request.header(SESSION_HEADER, key);
        }
        let response = client()
            .request(
                request
                    .body(Full::new(Bytes::from(body.to_string())))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let body = tokio::time::timeout(Duration::from_secs(5), response.into_body().collect())
            .await
            .unwrap()
            .unwrap()
            .to_bytes();
        (status, body)
    }

    /// Send a request whose answer may break off, and read what comes of it.
    async fn begin(&self, body: Value) -> Result<Bytes, hyper::Error> {
        let request = Request::post(format!("{}{GENERATE}", self.gateway.url()))
            .header(SESSION_HEADER, KEY)
            .body(Full::new(Bytes::from(body.to_string())))
            .unwrap();
        match client().request(request).await {
            Ok(response) => Ok(response.into_body().collect().await?.to_bytes()),
            Err(_) => Ok(Bytes::new()),
        }
    }

    async fn generate(&self, body: Value) -> (StatusCode, Bytes) {
        self.call(Method::POST, GENERATE, Some(KEY), body).await
    }
}

fn deps(
    upstream: SocketAddr,
    services: Arc<Services>,
    render: impl Render + 'static,
) -> GatewayDeps {
    GatewayDeps {
        forward: Arc::new(SyntheticForward::new(upstream).unwrap()),
        render: Arc::new(render),
        routing: services.clone(),
        vault: services.clone(),
        spend: services.clone(),
        models: services.clone(),
        payer: services.clone(),
        catalog: services,
    }
}

fn binding(run: &str) -> RunBinding {
    RunBinding {
        run_id: run.into(),
        turn_id: format!("turn-for-{run}"),
        model: "google/test-model".into(),
        route_id: "test-route".into(),
        input_token_limit: 524_288,
        output_token_limit: 1_024,
        spend_admission_id: Some("run-spend-admission".into()),
    }
}

fn planner() -> Value {
    json!({"contents": [{"role": "user", "parts": [{"text": "synthetic prompt"}]}], "project": "not-the-receipt-project"})
}

/// Holds every request that ends in tool results, as the host does while a message waits.
#[derive(Default)]
struct Steered {
    rendered: Arc<std::sync::atomic::AtomicUsize>,
}

#[async_trait]
impl Render for Steered {
    async fn render(
        &self,
        request: ModelRequest,
        _class: RequestClass,
        _session: &Session,
    ) -> Result<ModelRequest, Refusal> {
        self.rendered.fetch_add(1, Ordering::SeqCst);
        Ok(request)
    }

    async fn hold_for_steer(&self, _session: &Session, body: &Value) -> bool {
        body["contents"]
            .as_array()
            .and_then(|items| items.last())
            .is_some_and(history::is_results)
    }
}

#[tokio::test]
async fn a_request_held_for_a_message_counts_nowhere() {
    let render = Steered::default();
    let rendered = render.rendered.clone();
    let fixture = Fixture::new(vec![success()], render).await;
    let mut held = planner();
    held["contents"].as_array_mut().unwrap().extend([
        json!({"role": "model", "parts": [{"functionCall": {"name": "echo", "args": {}}}]}),
        json!({"role": "user", "parts": [{"functionResponse": {"name": "echo", "response": {"output": "done"}}}]}),
    ]);
    let (status, body) = fixture.generate(held).await;
    // The agent asks again after a 429 or a 5xx, and never after a 400.
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let body: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["error"]["status"], generate::RUN_STEERED);
    let services = &fixture.services;
    let counted = || {
        (
            rendered.load(Ordering::SeqCst),
            services.choices.lock().unwrap().len(),
            services.reads.lock().unwrap().len(),
            services.spend_checks.lock().unwrap().len(),
            fixture.upstream.seen.lock().unwrap().len(),
            services.rows.lock().unwrap().len(),
        )
    };
    assert_eq!(counted(), (0, 0, 0, 0, 0, 0));
    assert!(fixture.terminal.borrow().is_none(), "the run goes on");

    let (status, _) = fixture.generate(planner()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(counted(), (1, 1, 1, 1, 1, 1));
}

/// A restart that begins after a request has passed the first look for one.
#[derive(Default)]
struct RestartsMeanwhile {
    looks: Arc<std::sync::atomic::AtomicUsize>,
    held: Arc<tokio::sync::Notify>,
}

#[async_trait]
impl Render for RestartsMeanwhile {
    async fn render(
        &self,
        request: ModelRequest,
        _class: RequestClass,
        _session: &Session,
    ) -> Result<ModelRequest, Refusal> {
        Ok(request)
    }

    async fn hold_before_restart(&self, _session: &Session) {
        if self.looks.fetch_add(1, Ordering::SeqCst) > 0 {
            self.held.notify_one();
            std::future::pending::<()>().await;
        }
    }
}

/// A request can wait for its account while a restart begins, and the restart doesn't wait for
/// it. It must not go out afterwards.
#[tokio::test]
async fn a_request_that_waited_into_a_restart_never_goes_out() {
    let render = RestartsMeanwhile::default();
    let held = render.held.clone();
    let fixture = Fixture::new(vec![success()], render).await;
    tokio::select! {
        _ = fixture.generate(planner()) => panic!("the request went out"),
        () = held.notified() => {}
    }
    let services = &fixture.services;
    assert_eq!(services.spend_checks.lock().unwrap().len(), 1);
    assert_eq!(fixture.upstream.seen.lock().unwrap().len(), 0);
    assert_eq!(services.rows.lock().unwrap().len(), 0, "nothing to bill");
}

/// Knows one trigger, and keeps what each hook and the upstream get to see.
#[derive(Default)]
struct Resumed {
    seen: Arc<Mutex<Vec<(&'static str, Value)>>>,
    unreadable: bool,
}

#[async_trait]
impl Render for Resumed {
    async fn render(
        &self,
        request: ModelRequest,
        class: RequestClass,
        _session: &Session,
    ) -> Result<ModelRequest, Refusal> {
        let class = match class {
            RequestClass::Planner => "planner",
            RequestClass::Checkpoint => "checkpoint",
            RequestClass::Title => "title",
        };
        let contents = request.body["contents"].clone();
        self.seen.lock().unwrap().push((class, contents));
        Ok(request)
    }

    async fn hold_for_steer(&self, _session: &Session, body: &Value) -> bool {
        let contents = body["contents"].clone();
        self.seen.lock().unwrap().push(("hold", contents));
        false
    }

    async fn left_out(
        &self,
        _session: &Session,
    ) -> Result<std::collections::BTreeSet<String>, String> {
        if self.unreadable {
            return Err("busy".into());
        }
        Ok(["msg_a".to_owned()].into())
    }
}

/// The trigger and its notice are gone before anything looks at the request, whatever kind
/// of request it is, and a session whose record can't be read sends nothing.
#[tokio::test]
async fn no_part_of_the_gateway_sees_a_trigger() {
    let text = |text: &str| json!({"role": "user", "parts": [{"text": text}]});
    let results = json!({"role": "user", "parts": [{"functionResponse": {"name": "echo", "response": {"output": "done"}}}]});
    let trigger =
        text("<USER_REQUEST>\nthalamus-resume:msg_a\n</USER_REQUEST>\n<ADDITIONAL_METADATA>");
    let notice = text(&format!("{}. Stopped.", history::NOTICE_PREFIX));
    let summarize = text(
        "You have been working on the task described above but have not yet completed it. Write a summary.",
    );
    let render = Resumed::default();
    let seen = render.seen.clone();
    let fixture = Fixture::new(vec![success(), success()], render).await;
    let cut = json!([text("go"), results]);
    let resumed = json!([text("go"), results, trigger, notice]);
    let (status, _) = fixture.generate(json!({ "contents": resumed })).await;
    assert_eq!(status, StatusCode::OK);
    let summary = json!([text("go"), results, trigger, notice, summarize]);
    let (status, _) = fixture.generate(json!({ "contents": summary })).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        *seen.lock().unwrap(),
        [
            ("hold", cut.clone()),
            ("planner", cut),
            ("checkpoint", json!([text("go"), results, summarize])),
        ]
    );

    let render = Resumed {
        unreadable: true,
        ..Default::default()
    };
    let fixture = Fixture::new(vec![success()], render).await;
    let (status, _) = fixture.generate(json!({ "contents": resumed })).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(fixture.upstream.seen.lock().unwrap().is_empty());
}

#[tokio::test]
async fn listener_checks_launch_key_and_only_serves_the_bound_model() {
    let fixture = Fixture::new(vec![], IdentityRender).await;
    for key in [None, Some("wrong-key")] {
        assert_eq!(
            fixture.call(Method::GET, MODELS, key, Value::Null).await.0,
            StatusCode::UNAUTHORIZED
        );
    }
    let (status, body) = fixture
        .call(Method::GET, MODELS, Some(KEY), Value::Null)
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({"models": [{
            "name": "models/test-route", "displayName": "test-route", "version": "001",
            "inputTokenLimit": 524_288, "outputTokenLimit": 1_024, "supportedGenerationMethods": ["generateContent"],
        }]})
    );
    for (method, path) in [
        (
            Method::POST,
            "/v1beta/models/wrong:streamGenerateContent?alt=sse",
        ),
        (
            Method::POST,
            "/v1beta/models/test-route:streamGenerateContent",
        ),
        (Method::GET, "/v1beta/models?pageSize=1"),
    ] {
        assert_eq!(
            fixture.call(method, path, Some(KEY), planner()).await.0,
            StatusCode::NOT_FOUND
        );
    }
    fixture
        .gateway
        .register_session("session", "replacement-key".into(), binding("run"));
    assert_eq!(
        fixture
            .call(Method::POST, GENERATE, Some(KEY), planner())
            .await
            .0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        fixture
            .call(Method::GET, MODELS, Some("replacement-key"), Value::Null)
            .await
            .0,
        StatusCode::OK
    );
    fixture.gateway.forget_session("session");
    assert_eq!(
        fixture
            .call(Method::GET, MODELS, Some("replacement-key"), Value::Null)
            .await
            .0,
        StatusCode::UNAUTHORIZED
    );
    assert!(fixture.services.choices.lock().unwrap().is_empty());
    assert!(fixture.upstream.seen.lock().unwrap().is_empty());
}

#[test]
fn synthetic_forward_rejects_non_loopback_and_zero_port() {
    for address in ["192.0.2.1:8080", "127.0.0.1:0"] {
        let error = SyntheticForward::new(address.parse().unwrap())
            .err()
            .unwrap_or_else(|| panic!("accepted invalid upstream {address}"));
        assert_eq!(
            error.downcast_ref::<io::Error>().unwrap().kind(),
            io::ErrorKind::InvalidInput
        );
    }
}

#[tokio::test]
async fn sse_relay_unwraps_fragmented_events_and_stops_before_the_upstream_closes() {
    let fixture = Fixture::new(vec![Reply::Stream { stays_open: true, chunks: vec![
        ": keepalive\r\nda",
        "ta: {\"discard\":true,\"response\":{\"candidates\":[{\"content\":{\"parts\":[{\"thoughtSignature\":\"opaque\",\"text\":\"first\"}]}}],\"usageMetadata\":{\"promptTokenCount\":10,\"cachedContentTokenCount\":3}}}\r\n\r\n",
        "data: {\"response\":{\"responseId\":\"do-not-use-after-finish\",\"candidates\":[{}, {\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"candidatesTokenCount\":2,\"thoughtsTokenCount\":4}}}\n\ndata: {\"response\":{\"responseId\":\"too-late\",\"usageMetadata\":{\"promptTokenCount\":999}}}\n\n",
    ]}], IdentityRender).await;
    let incoming = planner();
    let (status, body) = fixture.generate(incoming.clone()).await;
    assert_eq!(status, StatusCode::OK);
    let events: Vec<Value> = std::str::from_utf8(&body)
        .unwrap()
        .lines()
        .filter_map(|line| line.strip_prefix("data: "))
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(
        events,
        vec![
            json!({"candidates": [{"content": {"parts": [{"thoughtSignature": "opaque", "text": "first"}]}}],
        "usageMetadata": {"promptTokenCount": 10, "cachedContentTokenCount": 3}}),
            json!({"responseId": "do-not-use-after-finish", "candidates": [{}, {"finishReason": "STOP"}],
        "usageMetadata": {"candidatesTokenCount": 2, "thoughtsTokenCount": 4}})
        ]
    );
    let seen = fixture.upstream.seen.lock().unwrap();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].0[CONTENT_TYPE], "application/json");
    assert!(!seen[0].0.contains_key(SESSION_HEADER));
    assert!(!seen[0].0.contains_key("authorization"));
    assert_eq!(
        seen[0].1,
        json!({"project": "project-from-vault", "model": "test-route", "input": incoming})
    );
    let rows = fixture.services.rows.lock().unwrap();
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(
        row.admission_id.as_deref(),
        Some("verified-spend-admission")
    );
    assert_eq!(row.run_id.as_deref(), Some("run"));
    assert_eq!(row.turn_id.as_deref(), Some("turn-for-run"));
    assert_eq!(row.account_ref.as_deref(), Some("account-1"));
    assert_eq!(row.request_kind, "main");
    assert_eq!(row.outcome.as_deref(), Some("completed"));
    assert_eq!(
        row.provider_response_id.as_deref(),
        Some("do-not-use-after-finish")
    );
    assert_eq!(
        serde_json::from_str::<Value>(row.usage_json.as_deref().unwrap()).unwrap(),
        json!({
            "usage": {"input_tokens": 7, "cached_input_tokens": 3, "output_tokens": 2, "reasoning_tokens": 4},
            "reasoning_included_in_output": false,
        })
    );
}

#[tokio::test]
async fn antigravity_tool_alias_round_trips_through_the_gateway() {
    const LONG: &str = "probe_search_code_with_a_really_long_name_for_a_gemini_request";
    let native = format!("mcp_thalamus_{LONG}");
    let fixture = Fixture::new(vec![Reply::Stream { stays_open: false, chunks: vec![concat!(
        "data: {\"response\":{\"candidates\":[{\"content\":{\"parts\":[{\"functionCall\":{\"name\":",
        "\"probe_search_code_with_a_really_long_name_for_a_gemini_request\",\"args\":{}}}]},",
        "\"finishReason\":\"STOP\"}]}}\n\n",
    )] }], IdentityRender).await;
    let mut incoming = planner();
    incoming["tools"] =
        json!([{"functionDeclarations":[{"name":native},{"name":"mcp_thalamus_read"}]}]);
    incoming["contents"].as_array_mut().unwrap().extend([
        json!({"role":"model", "parts":[{"functionCall":{"name":native,"args":{}}}]}),
        json!({"role":"user", "parts":[{"functionResponse":{"name":native,"response":{"ok":true}}}]}),
    ]);
    let (status, body) = fixture.generate(incoming).await;
    assert_eq!(status, StatusCode::OK);
    let text = std::str::from_utf8(&body).unwrap();
    let event: Value = serde_json::from_str(
        text.lines()
            .find_map(|line| line.strip_prefix("data: "))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        event["candidates"][0]["content"]["parts"][0]["functionCall"]["name"],
        native
    );

    let seen = fixture.upstream.seen.lock().unwrap();
    let wire = &seen[0].1["input"];
    assert_eq!(wire["tools"][0]["functionDeclarations"][0]["name"], LONG);
    assert_eq!(
        wire["tools"][0]["functionDeclarations"][1]["name"],
        "mcp_thalamus_read"
    );
    assert_eq!(
        wire["contents"][1]["parts"][0]["functionCall"]["name"],
        LONG
    );
    assert_eq!(
        wire["contents"][2]["parts"][0]["functionResponse"]["name"],
        LONG
    );
}

#[tokio::test]
async fn malformed_sse_after_usage_records_one_cut_attempt() {
    let fixture = Fixture::new(
        vec![Reply::Stream {
            chunks: vec![
                "data: {\"response\":{\"usageMetadata\":{\"promptTokenCount\":9}}}\n\n",
                "data: []\n\n",
            ],
            stays_open: false,
        }],
        IdentityRender,
    )
    .await;
    let request = Request::post(format!("{}{GENERATE}", fixture.gateway.url()))
        .header(SESSION_HEADER, KEY)
        .body(Full::new(Bytes::from(planner().to_string())))
        .unwrap();
    let response = client().request(request).await;
    if let Ok(response) = response {
        assert!(response.into_body().collect().await.is_err());
    }
    let rows = fixture.services.rows.lock().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].outcome.as_deref(), Some("cut"));
    assert_eq!(
        serde_json::from_str::<Value>(rows[0].usage_json.as_deref().unwrap()).unwrap(),
        json!({"usage": {"input_tokens": 9}})
    );
}

#[test]
fn antigravity_payer_declares_and_records_a_neon_step() {
    use crate::payer::{self, Payer};

    let root = tempfile::tempdir().unwrap();
    let (store, high_water) = payer::store::open(&payer::store::path(root.path())).unwrap();
    let payer = Payer::with(
        store,
        high_water,
        None,
        Box::new(|| 1_000),
        [payer::ANTIGRAVITY].into(),
    );
    let session = Session {
        session_ref: "demo-session-ref".into(),
        run: RunBinding {
            turn_id: "demo-run".into(),
            model: "antigravity-gemini-4-neon".into(),
            route_id: "gemini-4-neon-high".into(),
            ..binding("demo-run")
        },
    };
    let native = "demo-native-session";
    payer.observe(
        &session.session_ref,
        &json!({"harness":"antigravity", "host":{"native_id":native},
                "owner":{"principal":{"kind":"reserved", "module_id":"prefrontal-core"}}}),
    );

    let services = Arc::new(Services::default());
    let account = Account {
        account_id: "demo-account".into(),
        credential_id: "demo-credential".into(),
        paid_credits: false,
    };
    let mut attempt = super::payer::Attempt::new(
        services.clone(),
        &session,
        &account,
        RequestClass::Planner,
        Some("demo-spend-admission".into()),
    );
    let mut headers = HeaderMap::new();
    headers.insert(
        "request-id",
        hyper::header::HeaderValue::from_static("demo-request"),
    );
    attempt.accept(&headers);
    attempt.observe(
        &json!({"responseId":"demo-response", "usageMetadata":{
            "promptTokenCount":10, "cachedContentTokenCount":3,
            "candidatesTokenCount":2, "thoughtsTokenCount":4}}),
        true,
    );
    drop(attempt);
    let mut rows = services.rows.lock().unwrap();
    assert_eq!(rows.len(), 1);
    let mut row = rows.pop().unwrap();
    assert_eq!(row.session, session.session_ref);
    // The production payer sink joins billing rows to the declaration by native session ID.
    row.session = native.into();
    assert_eq!(payer.insert(&[row]).unwrap(), 1);

    let (declaration, usage): (String, String) = payer
        .store()
        .with_read(|db| {
            Ok((
                db.query_row("SELECT json_object('harness', harness, 'session', session,
                    'owner_principal', owner_principal, 'declared_at_ms', declared_at_ms)
                    FROM payer_session", [], |row| row.get(0))?,
                db.query_row("SELECT json_object('seq', seq, 'attempt_id', attempt_id,
                    'harness', harness, 'session', session, 'request_kind', request_kind,
                    'step_ref', step_ref, 'recorded_at_ms', recorded_at_ms, 'provider', provider,
                    'model', model, 'charge_basis', charge_basis, 'auth_selection', auth_selection,
                    'account_ref', account_ref, 'outcome', outcome, 'provider_request_id', provider_request_id,
                    'provider_response_id', provider_response_id, 'usage_json', usage_json,
                    'admission_id', admission_id, 'run_id', run_id, 'turn_id', turn_id)
                    FROM payer_record", [], |row| row.get(0))?,
            ))
        })
        .unwrap();
    let declared: Value = serde_json::from_str(&declaration).unwrap();
    let recorded: Value = serde_json::from_str(&usage).unwrap();
    assert_eq!(declared["harness"], "antigravity");
    assert_eq!(recorded["harness"], declared["harness"]);
    assert_eq!(recorded["session"], declared["session"]);
    assert_eq!(recorded["provider"], "google");
    assert_eq!(recorded["model"], "antigravity-gemini-4-neon");
    assert_eq!(recorded["outcome"], "completed");
    assert_eq!(
        serde_json::from_str::<Value>(recorded["usage_json"].as_str().unwrap()).unwrap(),
        json!({"usage":{"input_tokens":7, "cached_input_tokens":3, "output_tokens":2,
                        "reasoning_tokens":4}, "reasoning_included_in_output":false})
    );
    if let Some(output) = std::env::var_os("THALAMUS_RECORD_ANTIGRAVITY_ON") {
        let output = std::path::PathBuf::from(output);
        std::fs::write(output.join("payer-declaration.json"), declaration).unwrap();
        std::fs::write(output.join("payer-usage-row.json"), usage).unwrap();
    }
}

#[tokio::test]
async fn terminal_account_errors_report_once_and_never_lease_or_send_again_for_that_run() {
    // After a usage limit the gateway asks routing once which account the run goes on with.
    // Here routing names none, so the limit ends the run as the sign-outs do.
    for (status, reason, code, routing, vault) in [
        (
            StatusCode::TOO_MANY_REQUESTS,
            "QUOTA_EXHAUSTED",
            "ACCOUNT_LIMIT_EXHAUSTED",
            AccountReport::Exhausted {
                resets_at_ms: Some(1_893_456_000_000),
            },
            None,
        ),
        (
            StatusCode::FORBIDDEN,
            "TOS_VIOLATION",
            "ACCOUNT_SIGNED_OUT",
            AccountReport::SignedOut,
            Some("provider_suspended"),
        ),
        (
            StatusCode::FORBIDDEN,
            "VALIDATION_REQUIRED",
            "ACCOUNT_SIGNED_OUT",
            AccountReport::SignedOut,
            Some("provider_verification_required"),
        ),
        (
            StatusCode::FORBIDDEN,
            "ACCOUNT_INELIGIBLE",
            "ACCOUNT_SIGNED_OUT",
            AccountReport::SignedOut,
            Some("provider_ineligible"),
        ),
    ] {
        let fixture = Fixture::new(vec![error(status, reason)], IdentityRender).await;
        for _ in 0..2 {
            let (actual, body) = fixture.generate(planner()).await;
            assert_eq!(actual, status, "{reason}");
            assert_eq!(
                serde_json::from_slice::<Value>(&body).unwrap()["error"]["status"],
                code
            );
        }
        assert_eq!(fixture.upstream.seen.lock().unwrap().len(), 1, "{reason}");
        assert_eq!(fixture.services.reads.lock().unwrap().len(), 1, "{reason}");
        assert_eq!(
            fixture.services.route_reports.lock().unwrap()[0].1,
            routing,
            "{reason}"
        );
        assert_eq!(
            fixture.services.route_reports.lock().unwrap().len(),
            1,
            "{reason}"
        );
        let expected: Vec<_> = vault
            .into_iter()
            .map(|reason| {
                (
                    3,
                    VaultReport::Condition {
                        reason,
                        status: 403,
                    },
                )
            })
            .collect();
        assert_eq!(*fixture.services.vault_reports.lock().unwrap(), expected);
        let rows = fixture.services.rows.lock().unwrap();
        assert_eq!(rows.len(), 1, "{reason}");
        assert_eq!(rows[0].outcome.as_deref(), Some("failed"));
        assert_eq!(
            fixture.services.after_limit.lock().unwrap().len(),
            usize::from(code == "ACCOUNT_LIMIT_EXHAUSTED"),
            "{reason}"
        );
    }
}

fn named(account: &str) -> Account {
    Account {
        account_id: account.into(),
        credential_id: format!("{account}-key"),
        paid_credits: false,
    }
}

/// The request that met the limit goes out again on the account routing continues the run
/// with, first another one and then the run's first account again. Each attempt has a
/// billing row of its own and is reported under an id of its own, and the run's later
/// requests stay on the last account.
#[tokio::test]
async fn a_request_that_met_a_usage_limit_goes_out_again_on_the_account_routing_names_with_its_paid_credits(
) {
    let quota = || error(StatusCode::TOO_MANY_REQUESTS, "QUOTA_EXHAUSTED");
    let fixture = Fixture::new(vec![quota(), quota(), success(), success()], IdentityRender).await;
    let first = Account {
        account_id: "account-1".into(),
        credential_id: "credential-1".into(),
        paid_credits: false,
    };
    let marked = Account {
        paid_credits: true,
        ..first.clone()
    };
    fixture
        .services
        .continued
        .lock()
        .unwrap()
        .extend([named("other"), marked.clone()]);
    for _ in 0..2 {
        assert_eq!(fixture.generate(planner()).await.0, StatusCode::OK);
    }
    assert_eq!(
        *fixture.services.after_limit.lock().unwrap(),
        [vec![first.clone()], vec![first.clone(), named("other")]]
    );
    let limit = AccountReport::Exhausted {
        resets_at_ms: Some(1_893_456_000_000),
    };
    assert_eq!(
        *fixture.services.route_reports.lock().unwrap(),
        [
            (first.clone(), limit),
            (named("other"), limit),
            (marked.clone(), AccountReport::Served),
            (marked, AccountReport::Served),
        ]
    );
    assert_eq!(
        *fixture.services.report_ids.lock().unwrap(),
        ["run", "run:limit-1", "run:limit-2", "run:limit-2"]
    );
    let seen = fixture.upstream.seen.lock().unwrap();
    assert_eq!(seen.len(), 4);
    assert_eq!(seen[0].1["request"], seen[2].1["request"]);
    let rows = fixture.services.rows.lock().unwrap();
    assert_eq!(
        rows.iter().map(|row| row.paid_credits).collect::<Vec<_>>(),
        [false, false, true, true]
    );
    assert_eq!(
        rows.iter()
            .map(|row| (row.auth_selection.as_str(), row.outcome.as_deref().unwrap()))
            .collect::<Vec<_>>(),
        [
            ("credential-1", "failed"),
            ("other-key", "failed"),
            ("credential-1", "completed"),
            ("credential-1", "completed"),
        ]
    );
    assert!(fixture.terminal.borrow().is_none());
}

/// The wait holds the agent's request at the start of a turn and in the middle of one, and
/// ends at once when the agent closes the request, as it does when a person stops the turn,
/// or when the session is gone. Nothing is sent then, and a request the agent sends again
/// is asked for as the one that met the limit.
#[tokio::test]
async fn a_wait_for_an_account_ends_with_the_agents_request() {
    for middle in [false, true] {
        for forgotten in [false, true] {
            let mut replies = vec![success()];
            if middle {
                replies.insert(0, error(StatusCode::TOO_MANY_REQUESTS, "QUOTA_EXHAUSTED"));
            }
            let fixture = Fixture::new(replies, IdentityRender).await;
            let services = fixture.services.clone();
            services.continued.lock().unwrap().push_back(named("other"));
            *services.waits.lock().unwrap() = Some(Arc::default());
            if middle {
                // The first question of the run is answered at once.
                let release = services.waits.lock().unwrap().clone().unwrap();
                release.notify_one();
            }
            let sent = usize::from(middle);
            {
                let request = fixture.generate(planner());
                tokio::pin!(request);
                let waiting = async {
                    for _ in 0..=sent {
                        services.waiting.notified().await;
                    }
                };
                tokio::select! {
                    answer = &mut request => panic!("the request didn't wait: {answer:?}"),
                    _ = waiting => (),
                }
                if forgotten {
                    fixture.gateway.forget_session("session");
                    let (status, _) = tokio::time::timeout(Duration::from_secs(5), request)
                        .await
                        .expect("the wait went on after its session was forgotten");
                    assert_eq!(status, StatusCode::UNAUTHORIZED);
                }
            }
            tokio::time::timeout(Duration::from_secs(5), async {
                while services.abandoned.load(Ordering::SeqCst) == 0 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("the wait went on after its request ended");
            assert_eq!(fixture.upstream.seen.lock().unwrap().len(), sent);
            assert!(fixture.terminal.borrow().is_none());
            if forgotten {
                continue;
            }
            *services.waits.lock().unwrap() = None;
            assert_eq!(fixture.generate(planner()).await.0, StatusCode::OK);
            assert_eq!(fixture.upstream.seen.lock().unwrap().len(), sent + 1);
            let after = services.after_limit.lock().unwrap();
            assert_eq!(after.len(), 2 * sent);
            assert!(after.iter().all(|refused| refused.len() == 1), "{after:?}");
        }
    }
}

#[tokio::test]
async fn plain_forbidden_does_not_report_a_condition_or_retry() {
    let fixture = Fixture::new(
        vec![Reply::Error(
            StatusCode::FORBIDDEN,
            json!({"error": {"message": "TOS_VIOLATION VALIDATION_REQUIRED ACCOUNT_INELIGIBLE"}}),
        )],
        IdentityRender,
    )
    .await;
    let (status, body) = fixture.generate(planner()).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap()["error"]["status"],
        "UPSTREAM_REFUSAL"
    );
    assert_eq!(fixture.upstream.seen.lock().unwrap().len(), 1);
    assert!(fixture.services.route_reports.lock().unwrap().is_empty());
    assert!(fixture.services.vault_reports.lock().unwrap().is_empty());
    assert_eq!(fixture.services.rows.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn transient_429_retries_on_the_same_account_with_a_row_per_attempt() {
    let fixture = Fixture::new(
        (0..9)
            .map(|_| error(StatusCode::TOO_MANY_REQUESTS, "RATE_LIMIT_EXCEEDED"))
            .collect(),
        IdentityRender,
    )
    .await;
    assert_eq!(
        fixture.generate(planner()).await.0,
        StatusCode::TOO_MANY_REQUESTS
    );
    assert_eq!(fixture.upstream.seen.lock().unwrap().len(), 9);
    assert_eq!(fixture.services.reads.lock().unwrap().len(), 1);
    assert_eq!(
        fixture.services.choices.lock().unwrap().as_slice(),
        &[("run".into(), "google".into(), "antigravity".into())]
    );
    assert_eq!(fixture.services.spend_checks.lock().unwrap().len(), 9);
    let routing = fixture.services.route_reports.lock().unwrap();
    assert_eq!(routing.len(), 9);
    assert!(routing.iter().all(|(account, observed)| account.account_id == "account-1" && matches!(observed, AccountReport::TransientBackoff { retry_at_ms } if *retry_at_ms > 0)));
    let rows = fixture.services.rows.lock().unwrap();
    assert_eq!(rows.len(), 9);
    assert_eq!(
        rows.iter()
            .map(|row| &row.attempt_id)
            .collect::<HashSet<_>>()
            .len(),
        9
    );
    assert!(rows.iter().all(
        |row| row.auth_selection == "credential-1" && row.outcome.as_deref() == Some("failed")
    ));
    assert!(fixture.services.vault_reports.lock().unwrap().is_empty());
}

#[tokio::test]
async fn unauthorized_refreshes_once_and_only_reports_a_second_401() {
    for denied_twice in [false, true] {
        let denied = || error(StatusCode::UNAUTHORIZED, "INVALID_TOKEN");
        let fixture = Fixture::new(
            vec![denied(), if denied_twice { denied() } else { success() }],
            IdentityRender,
        )
        .await;
        let expected = if denied_twice {
            StatusCode::UNAUTHORIZED
        } else {
            StatusCode::OK
        };
        assert_eq!(fixture.generate(planner()).await.0, expected);
        if denied_twice {
            assert_eq!(fixture.generate(planner()).await.0, expected);
        }
        let terminal = fixture.terminal.borrow();
        if denied_twice {
            let terminal = terminal.as_ref().unwrap();
            assert_eq!(terminal.class, "auth_required");
            assert_eq!(terminal.provider_code, "provider_error");
            assert_eq!(
                terminal.provider_detail_code.as_deref(),
                Some("UNAUTHENTICATED")
            );
        } else {
            assert!(terminal.is_none(), "a refreshed receipt worked");
        }
        let reads = fixture.services.reads.lock().unwrap();
        assert_eq!(
            reads.iter().map(|(_, kind)| *kind).collect::<Vec<_>>(),
            [ReceiptRead::Current, ReceiptRead::Fresh]
        );
        assert_eq!(reads[0].0, reads[1].0);
        let attempts = fixture.upstream.seen.lock().unwrap();
        assert_eq!(attempts.len(), 2);
        assert_eq!(attempts[0].1["project"], "project-from-vault");
        assert_eq!(
            attempts[1].1["project"],
            "different-project-from-renewed-receipt"
        );
        let reports = fixture.services.vault_reports.lock().unwrap();
        if denied_twice {
            assert_eq!(
                reports.as_slice(),
                &[(4, VaultReport::AuthFailure { status: 401 })]
            );
        } else {
            assert!(reports.is_empty());
        }
        let rows = fixture.services.rows.lock().unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].outcome.as_deref(), Some("failed"));
        assert_eq!(
            rows[1].outcome.as_deref(),
            Some(if denied_twice { "failed" } else { "completed" })
        );
    }
}

#[tokio::test]
async fn routing_choice_is_reused_within_a_run_but_not_across_runs() {
    let fixture = Fixture::new(vec![success(), success(), success()], IdentityRender).await;
    assert_eq!(fixture.generate(planner()).await.0, StatusCode::OK);
    fixture
        .gateway
        .register_session("session", KEY.into(), binding("run"));
    assert_eq!(fixture.generate(planner()).await.0, StatusCode::OK);
    fixture
        .gateway
        .register_session("session", KEY.into(), binding("next"));
    assert_eq!(fixture.generate(planner()).await.0, StatusCode::OK);
    let choices = fixture.services.choices.lock().unwrap();
    assert_eq!(
        choices
            .iter()
            .map(|(run, _, _)| run.as_str())
            .collect::<Vec<_>>(),
        ["run", "next"]
    );
    let reads = fixture.services.reads.lock().unwrap();
    assert_eq!(
        reads
            .iter()
            .map(|(account, _)| account.account_id.as_str())
            .collect::<Vec<_>>(),
        ["account-1", "account-1", "account-2"]
    );
    let rows = fixture.services.rows.lock().unwrap();
    assert_eq!(
        rows.iter()
            .map(|row| row.run_id.as_deref().unwrap())
            .collect::<Vec<_>>(),
        ["run", "run", "next"]
    );
}

#[tokio::test]
async fn routing_decision_expired_antigravity_grant_never_reaches_upstream() {
    let fixture = Fixture::new(vec![success(), success()], IdentityRender).await;
    assert_eq!(fixture.generate(planner()).await.0, StatusCode::OK);
    fixture
        .services
        .decision_grant_not_reusable
        .store(true, Ordering::SeqCst);
    *fixture.services.routing_refusal.lock().unwrap() = Some(Refusal::new(
        StatusCode::SERVICE_UNAVAILABLE,
        "account_unavailable",
        "decision refused",
    ));
    assert_eq!(
        fixture.generate(planner()).await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(fixture.services.choices.lock().unwrap().len(), 2);
    assert_eq!(fixture.upstream.seen.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn routing_decision_antigravity_refusal_asks_for_another_account_instead_of_refreshing() {
    let fixture = Fixture::new(
        vec![
            error(StatusCode::UNAUTHORIZED, "UNAUTHENTICATED"),
            success(),
        ],
        IdentityRender,
    )
    .await;
    fixture
        .services
        .decision_grant_not_reusable
        .store(true, Ordering::SeqCst);
    fixture
        .services
        .continued
        .lock()
        .unwrap()
        .push_back(named("replacement"));
    assert_eq!(fixture.generate(planner()).await.0, StatusCode::OK);
    let reads = fixture.services.reads.lock().unwrap();
    assert_eq!(
        reads
            .iter()
            .map(|(account, _)| account.account_id.as_str())
            .collect::<Vec<_>>(),
        ["account-1", "replacement"]
    );
    assert_eq!(
        fixture.services.after_limit.lock().unwrap()[0][0].account_id,
        "account-1"
    );
    assert_eq!(fixture.upstream.seen.lock().unwrap().len(), 2);
}

struct RecordingRender(Arc<Mutex<Vec<(RequestClass, String)>>>);

/// Routing refused the run an account, with the run error its answer builds: nothing is
/// sent, the run's turn ends at once with that error, and the run's later requests get
/// the same refusal without asking routing again.
#[tokio::test]
async fn a_routing_refusal_ends_the_runs_turn_with_routings_answer_and_sends_nothing() {
    let fixture = Fixture::new(vec![success()], IdentityRender).await;
    let mut error = RunError::new(
        "transient",
        "the account's usage limit is reached; continue the work once it resets",
        "account_limit_exhausted",
    );
    error.routing_code = Some("account_pool_exhausted".into());
    *fixture.services.routing_refusal.lock().unwrap() = Some(
        Refusal::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "account_unavailable",
            "routing refused the session an account (account_pool_exhausted)",
        )
        .ending_run(error),
    );
    for _ in 0..2 {
        let (status, body) = fixture.generate(planner()).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap()["error"]["status"],
            "account_unavailable"
        );
    }
    let terminal = fixture.terminal.borrow();
    let terminal = terminal
        .as_ref()
        .expect("the run's turn was not ended with routing's answer");
    assert_eq!(terminal.provider_code, "account_limit_exhausted");
    assert_eq!(
        terminal.routing_code.as_deref(),
        Some("account_pool_exhausted")
    );
    assert!(fixture.upstream.seen.lock().unwrap().is_empty());
    assert!(fixture.services.reads.lock().unwrap().is_empty());
    assert!(fixture.services.rows.lock().unwrap().is_empty());
    assert_eq!(fixture.services.choices.lock().unwrap().len(), 1);
}

/// The agent stays alive while its run waits for the reset, and the run's next turn then
/// registers under the same run id.
#[tokio::test]
async fn a_run_that_goes_on_after_its_refusal_gets_an_account() {
    let fixture = Fixture::new(vec![success()], IdentityRender).await;
    let refusal = Refusal::new(
        StatusCode::SERVICE_UNAVAILABLE,
        "account_unavailable",
        "routing refused the session an account (account_pool_exhausted)",
    );
    let error = RunError::new(
        "transient",
        "the account's usage limit is reached; continue the work once it resets",
        "account_limit_exhausted",
    );
    *fixture.services.routing_refusal.lock().unwrap() = Some(refusal.ending_run(error));
    let (status, _) = fixture.generate(planner()).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(fixture.terminal.borrow().is_some());

    *fixture.services.routing_refusal.lock().unwrap() = None;
    let terminal = fixture
        .gateway
        .register_session("session", KEY.into(), binding("run"));
    assert!(terminal.borrow().is_none(), "the old refusal ends the turn");
    let (status, _) = fixture.generate(planner()).await;
    assert_eq!(status, StatusCode::OK);
    assert!(terminal.borrow().is_none());
    assert_eq!(fixture.upstream.seen.lock().unwrap().len(), 1);
}

/// Refuses every request for the session's compaction, with the code it holds.
struct CompactionRefusingRender(&'static str);

#[async_trait::async_trait]
impl Render for CompactionRefusingRender {
    async fn render(
        &self,
        _request: ModelRequest,
        _class: RequestClass,
        _session: &Session,
    ) -> Result<ModelRequest, Refusal> {
        Err(Refusal::new(
            StatusCode::BAD_REQUEST,
            self.0,
            "the request can't be rendered from the session's compaction view",
        ))
    }
}

/// The agent doesn't end a turn whose planner request was refused. A request refused for
/// the session's compaction ends the run's turn at once, with `compaction_unavailable`,
/// and nothing reaches the upstream.
#[tokio::test]
async fn a_compaction_refusal_ends_the_runs_turn_with_compaction_unavailable() {
    for code in [history::COMPACTION_UNAVAILABLE, history::COMPACTION_REFUSED] {
        let fixture = Fixture::new(vec![success()], CompactionRefusingRender(code)).await;
        let (status, body) = fixture.generate(planner()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{code}");
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap()["error"]["status"],
            code
        );
        let terminal = fixture.terminal.borrow();
        let terminal = terminal
            .as_ref()
            .unwrap_or_else(|| panic!("{code}: the run's turn was not ended"));
        assert_eq!(terminal.provider_code, "compaction_unavailable", "{code}");
        assert!(fixture.upstream.seen.lock().unwrap().is_empty(), "{code}");
        assert!(
            fixture.services.choices.lock().unwrap().is_empty(),
            "{code}"
        );
    }
}

#[async_trait::async_trait]
impl Render for RecordingRender {
    async fn render(
        &self,
        mut request: ModelRequest,
        class: RequestClass,
        session: &Session,
    ) -> Result<ModelRequest, Refusal> {
        self.0
            .lock()
            .unwrap()
            .push((class, session.session_ref.clone()));
        if request.body["refuse"] == true {
            return Err(Refusal::new(
                StatusCode::BAD_REQUEST,
                "RENDER_REFUSED",
                "render declined this request",
            ));
        }
        request.body["syntheticRender"] = true.into();
        Ok(request)
    }
}

#[tokio::test]
async fn render_sees_all_classes_and_a_spend_pause_stops_only_planner_attempts() {
    let classified = Arc::new(Mutex::new(Vec::new()));
    let fixture = Fixture::new(
        vec![success(), success()],
        RecordingRender(classified.clone()),
    )
    .await;
    assert_eq!(
        fixture.generate(json!({"refuse": true})).await.0,
        StatusCode::BAD_REQUEST
    );
    assert!(fixture.services.choices.lock().unwrap().is_empty());

    fixture
        .services
        .spend_refusal
        .store(true, Ordering::Release);
    let (status, body) = fixture.generate(planner()).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap()["error"]["status"],
        "SPEND_LIMIT_REACHED"
    );
    assert!(fixture.upstream.seen.lock().unwrap().is_empty());
    assert!(fixture.services.rows.lock().unwrap().is_empty());

    let title = json!({"systemInstruction": {"parts": [{"text": "You are a conversation title generator. Name this chat."}]}});
    let checkpoint = json!({"contents": [{"role": "user", "parts": [{"text": "You have been working on the task described above but have not yet completed it. Summarize progress."}]}]});
    assert_eq!(fixture.generate(title).await.0, StatusCode::OK);
    assert_eq!(fixture.generate(checkpoint).await.0, StatusCode::OK);
    assert_eq!(
        classified.lock().unwrap().as_slice(),
        &[
            (RequestClass::Planner, "session".into()),
            (RequestClass::Planner, "session".into()),
            (RequestClass::Title, "session".into()),
            (RequestClass::Checkpoint, "session".into()),
        ]
    );
    assert_eq!(fixture.services.spend_checks.lock().unwrap().len(), 1);
    let sent = fixture.upstream.seen.lock().unwrap();
    assert_eq!(sent.len(), 2);
    assert!(sent
        .iter()
        .all(|(_, body)| body["input"]["syntheticRender"] == true));
    let rows = fixture.services.rows.lock().unwrap();
    assert_eq!(
        rows.iter()
            .map(|row| row.request_kind.as_str())
            .collect::<Vec<_>>(),
        ["title", "compaction_hook"]
    );
    assert!(rows
        .iter()
        .all(|row| row.admission_id.as_deref() == Some("run-spend-admission")));
}

#[tokio::test]
async fn spending_key_antigravity_loads_the_new_receipt_and_sends_once() {
    let fixture = Fixture::new(vec![success()], IdentityRender).await;
    let next = Account {
        account_id: "account-new".into(),
        credential_id: "credential-new".into(),
        paid_credits: false,
    };
    *fixture.services.spend_switch.lock().unwrap() = Some(next.clone());
    assert_eq!(fixture.generate(planner()).await.0, StatusCode::OK);
    assert_eq!(fixture.upstream.seen.lock().unwrap().len(), 1);
    assert_eq!(
        fixture.services.spend_checks.lock().unwrap()[0].2,
        "credential-1"
    );
    let reads = fixture.services.reads.lock().unwrap();
    assert_eq!(reads.len(), 2);
    assert_eq!(reads[1], (next, ReceiptRead::Current));
    let rows = fixture.services.rows.lock().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].auth_selection, "credential-new");
    assert_eq!(rows[0].admission_id.as_deref(), Some("admission-new"));
}

/// A run whose model catalog is withdrawn sends nothing more: not its first request, and
/// not a retry the gateway makes itself. The run ends with that code, no request of it is
/// billed for what wasn't sent, and the agent asking again gets the same answer.
#[tokio::test]
async fn a_withdrawn_catalog_stops_the_first_send_and_a_retry() {
    for already_sent in [0, 1] {
        let replies = vec![
            error(StatusCode::TOO_MANY_REQUESTS, "RATE_LIMIT_EXCEEDED"),
            success(),
        ];
        let fixture = Fixture::new(replies, IdentityRender).await;
        *fixture.services.catalog_allows.lock().unwrap() = Some(already_sent);
        for _ in 0..2 {
            let (status, body) = fixture.generate(planner()).await;
            assert_eq!(status, StatusCode::BAD_REQUEST);
            let body: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(body["error"]["status"], "CATALOG_WITHDRAWN");
            // The run keeps its answer, also when the catalog is trusted again.
            *fixture.services.catalog_allows.lock().unwrap() = None;
        }
        assert_eq!(fixture.upstream.seen.lock().unwrap().len(), already_sent);
        assert_eq!(fixture.services.rows.lock().unwrap().len(), already_sent);
        let terminal = fixture.terminal.borrow();
        let terminal = terminal.as_ref().expect("the run's turn was not ended");
        assert_eq!(terminal.provider_code, "catalog_withdrawn");
        assert_eq!(
            terminal.message,
            "The model list was withdrawn. The next request was not sent."
        );
    }
}
