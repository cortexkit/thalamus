//! Authenticates plugin admission and allows model/tool steps only for the bound session.
//! A private launch admits only its bound session and forwards observations to the runner.
use crate::{
    health::Health,
    lanes::{Lane, Runner},
    Error,
};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{body::Incoming, service::service_fn, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use rand::RngCore;
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use thalamus_harness::contract::{NativeSessionId, SessionHandle};
use thalamus_harness_opencode::runner::Admission;
use tokio::sync::{mpsc, oneshot};
type ResponseBody = http_body_util::combinators::BoxBody<Bytes, std::convert::Infallible>;

const LIMIT: usize = 1024 * 1024;
#[derive(Default)]
struct LaunchState {
    lane: Lane,
    pi_step: Option<String>,
    ledger: Option<crate::management::SharedLedger>,
    active: bool,
    session: Option<String>,
    recorded: bool,
    sequence: u64,
    sink: Option<(Runner, SessionHandle)>,
    native_tools: Option<Arc<crate::native_tools::Lane>>,
    scope_missing: bool,
    ui_route: Option<Arc<crate::mc_ui::route::Session>>,
    ui: Option<Arc<crate::mc_ui::Session>>,
    ui_binding: Option<(crate::management::SessionScope, std::path::PathBuf, String)>,
    ui_workers: Option<Arc<crate::mc_ui::Workers>>,
    /// The runner owns this session's history: admission tells the plugin to route
    /// model steps through its thin shim, and only then may it call the shim routes.
    runner_managed: bool,
    runner_session_ref: Option<String>,
}
#[derive(Clone)]
pub struct Launch {
    state: Arc<Mutex<LaunchState>>,
    pub token: String,
}
impl Admission for Launch {
    fn admitted(&self, native_id: &NativeSessionId) -> bool {
        self.state
            .lock()
            .map(|s| s.active && s.recorded && s.session.as_deref() == Some(&native_id.0))
            .unwrap_or(false)
    }
}
impl thalamus_harness_pi::runner::Admission for Launch {
    fn admitted(&self, native_id: &NativeSessionId) -> bool {
        Admission::admitted(self, native_id)
    }
}
impl Launch {
    pub(crate) fn ui_route(&self, route: Arc<crate::mc_ui::route::Session>) {
        let mut state = self.state.lock().expect("bridge state");
        if let Some(old) = state.ui_route.take() {
            old.close();
        }
        if let Some(ui) = state.ui.take() {
            ui.close();
        }
        state.ui_route = Some(route);
    }
    pub(crate) async fn native_scope(&self, scope: crate::management::SessionScope) {
        let lane = self
            .state
            .lock()
            .expect("bridge state")
            .native_tools
            .clone();
        if let Some(lane) = lane {
            let rebound = lane.rebind(scope).await;
            self.state.lock().expect("bridge state").native_tools = Some(rebound);
        }
    }
    pub fn ui_scope(
        &self,
        scope: Option<crate::management::SessionScope>,
        root: std::path::PathBuf,
        harness: String,
    ) {
        let mut state = self.state.lock().expect("bridge state");
        let binding = scope.map(|scope| (scope, root, harness));
        if state.ui_binding != binding {
            if let Some(ui) = state.ui.take() {
                ui.close();
            }
        }
        state.ui_binding = binding;
    }
    pub fn select(&self, lane: Lane, ledger: crate::management::SharedLedger) {
        if let Ok(mut state) = self.state.lock() {
            state.lane = lane;
            state.ledger = Some(ledger);
        }
    }
    /// Marks the launch's session as runner-managed (off by default). Set it before
    /// the plugin admits the session, since only the admission reply carries it.
    pub fn set_runner_managed(&self, managed: bool) {
        if let Ok(mut state) = self.state.lock() {
            state.runner_managed = managed;
        }
    }
    pub(crate) fn set_runner_session(&self, session_ref: Option<&str>) {
        if let Ok(mut state) = self.state.lock() {
            state.runner_managed = session_ref.is_some();
            state.runner_session_ref = session_ref.map(str::to_owned);
        }
    }
    pub fn require_scope(&self, missing: bool) {
        if let Ok(mut state) = self.state.lock() {
            state.scope_missing = missing;
        }
    }
    pub fn attach(&self, runner: impl Into<Runner>, session: SessionHandle) -> Result<(), Error> {
        let mut state = self.state.lock().map_err(|_| "bridge state poisoned")?;
        if !state.active
            || !state.recorded
            || state.session.as_deref() != Some(&session.native_id.0)
        {
            return Err("not_admitted".into());
        }
        state.sink = Some((runner.into(), session));
        Ok(())
    }
    pub fn revoke(&self) {
        if let Ok(mut state) = self.state.lock() {
            if let Some(route) = &state.ui_route {
                route.close();
            }
            if let Some(ui) = &state.ui {
                ui.close();
            }
            if let Some(lane) = state.native_tools.clone() {
                // Let pending executions settle to typed cancellation before their
                // owner route is closed; never abort the HTTP execution task here.
                tokio::spawn(async move {
                    lane.close().await;
                });
            }
            state.active = false;
            state.recorded = false;
            state.sink = None;
        }
    }
}
struct State {
    launches: Mutex<BTreeMap<String, Arc<Mutex<LaunchState>>>>,
    health: Arc<Health>,
    observations: mpsc::Sender<(Runner, SessionHandle, Value)>,
    ui_routes: Arc<crate::mc_ui::route::Routes>,
    ui_workers: Option<Arc<crate::mc_ui::Workers>>,
    shim: Arc<shim::Shim>,
}
pub struct Bridge {
    pub url: String,
    state: Arc<State>,
    stop: Option<oneshot::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}
impl Bridge {
    #[cfg(test)]
    pub(crate) fn reopen_system_store(&self) {
        self.state.shim.reopen_system_store();
    }
    #[cfg(test)]
    pub(crate) fn stop_for_tests(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
    pub fn start(health: Arc<Health>) -> Result<Self, Error> {
        Self::with_mc_ui(health, &crate::mc_ui::Config::default(), None)
    }
    pub fn with_mc_ui(
        health: Arc<Health>,
        ui: &crate::mc_ui::Config,
        store: Option<Arc<cortexkit_store::SqliteStore>>,
    ) -> Result<Self, Error> {
        let ui_routes = crate::mc_ui::route::Routes::configured(
            &crate::mc_ui::route::Config {
                connection_file: ui.connection_file.clone(),
            },
            ui.enabled,
        )?;
        let workers = if ui.enabled {
            let store = store.as_ref().cloned().ok_or("mc_ui_store_unavailable")?;
            Some(crate::mc_ui::Workers::new(Arc::new(
                crate::ledger_ui::Outbox::open(store)?,
            )))
        } else {
            None
        };
        Self::with_routes(health, ui_routes, workers, store)
    }
    /// A bridge whose shim routes store their journal in `store`.
    #[cfg(test)]
    pub(crate) fn with_shim_store_for_tests(
        health: Arc<Health>,
        store: Arc<cortexkit_store::SqliteStore>,
    ) -> Result<Self, Error> {
        let routes = crate::mc_ui::route::Routes::configured(
            &crate::mc_ui::route::Config::default(),
            false,
        )?;
        Self::with_routes(health, routes, None, Some(store))
    }
    #[cfg(test)]
    pub(super) fn with_ui_workers_for_tests(
        health: Arc<Health>,
        routes: Arc<crate::mc_ui::route::Routes>,
        ui: Option<Arc<crate::mc_ui::Workers>>,
    ) -> Result<Self, Error> {
        Self::with_routes(health, routes, ui, None)
    }
    fn with_routes(
        health: Arc<Health>,
        ui_routes: Arc<crate::mc_ui::route::Routes>,
        ui: Option<Arc<crate::mc_ui::Workers>>,
        shim_store: Option<Arc<cortexkit_store::SqliteStore>>,
    ) -> Result<Self, Error> {
        let listener = std::net::TcpListener::bind(("127.0.0.1", 0))?;
        listener.set_nonblocking(true)?;
        let url = format!("http://{}", listener.local_addr()?);
        let (observations, mut rx) = mpsc::channel::<(Runner, SessionHandle, Value)>(64);
        let state = Arc::new(State {
            launches: Mutex::new(BTreeMap::new()),
            health,
            observations,
            ui_routes,
            ui_workers: ui,
            shim: Arc::new(shim::Shim::new(shim_store)),
        });
        let (stop, stopped) = oneshot::channel();
        let shared = state.clone();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()?;
        let thread = std::thread::Builder::new().name("harness-bridge".into()).spawn(move || {
            runtime.block_on(async move {
                let Ok(listener) = tokio::net::TcpListener::from_std(listener) else { return; };
                let worker_health = shared.health.clone();
                let worker = tokio::spawn(async move {
                    while let Some((runner, session, event)) = rx.recv().await {
                        if runner.observe(&session, event).await.is_err() {
                            worker_health.observation(Some("observation reconciliation failed".into()));
                        }
                    }
                });
                let mut connections = tokio::task::JoinSet::new();
                tokio::pin!(stopped);
                loop {
                    tokio::select! {
                        _ = &mut stopped => break,
                        Some(_) = connections.join_next(), if !connections.is_empty() => {},
                         accepted = listener.accept(), if connections.len() < 64 => {
                             let Ok((stream, _)) = accepted else { break; };
                             let state = shared.clone();
            // Native tool calls, UI routes and a runner-managed session's model steps (a
            // step may wait for a compaction ride or a ceiling hold) hold a request for
            // as long as their own budget allows, so their connections are not cut at
            // two seconds.
            let native = state.launches.lock().ok().is_some_and(|launches| launches.values().any(|launch| launch.lock().ok().is_some_and(|s| s.native_tools.is_some() || s.ui_route.is_some() || s.runner_managed)));
                             connections.spawn(async move {
                                let service = service_fn(move |request| exchange(state.clone(), request));
                                 let mut builder = hyper::server::conn::http1::Builder::new();
                                 if native {
                                     builder.timer(hyper_util::rt::TokioTimer::new()).header_read_timeout(Duration::from_secs(2)).keep_alive(false);
                                 }
                                 let connection = builder.serve_connection(TokioIo::new(stream), service);
                                 // Gate/body budgets stay bounded in exchange. Execution
                                 // has the owner's budget and may hold a connection for minutes.
                                 if native { let _ = connection.await; }
                                 else { let _ = tokio::time::timeout(Duration::from_secs(2), connection).await; }
                            });
                        }
                    }
                }
                worker.abort();
                connections.abort_all();
                while connections.join_next().await.is_some() {}
                let _ = worker.await;
            });
        })?;
        Ok(Self {
            url,
            state,
            stop: Some(stop),
            thread: Some(thread),
        })
    }
    pub fn launch(&self) -> Result<Launch, Error> {
        self.launch_with_native_tools(None)
    }
    pub(crate) fn ui_route_session(
        &self,
        scope: Option<crate::management::SessionScope>,
        root: std::path::PathBuf,
        harness: String,
    ) -> Arc<crate::mc_ui::route::Session> {
        self.state.ui_routes.session(scope, root, harness)
    }
    pub fn launch_with_native_tools(
        &self,
        native_tools: Option<Arc<crate::native_tools::Lane>>,
    ) -> Result<Launch, Error> {
        let token = secret_hex();
        let state = Arc::new(Mutex::new(LaunchState {
            active: true,
            native_tools,
            ui_workers: self.state.ui_workers.clone(),
            ..LaunchState::default()
        }));
        self.state
            .launches
            .lock()
            .map_err(|_| "bridge registry poisoned")?
            .insert(token.clone(), state.clone());
        Ok(Launch { state, token })
    }
    /// Replaces the source of the views the shim's step replies carry; the identity
    /// view until a source is set.
    pub fn set_view_source(&self, views: Arc<dyn shim::ViewSource>) {
        self.state.shim.set_views(views);
    }
    /// Route every runner-managed model step through the runner's step boundary.
    pub fn set_step_hook(&self, steps: Arc<dyn shim::StepHook>) {
        self.state.shim.set_steps(steps);
    }
    pub fn revoke(&self, launch: &Launch) {
        launch.revoke();
        if let Ok(mut launches) = self.state.launches.lock() {
            launches.remove(&launch.token);
        }
    }
    /// Revokes a launch whose session is closing on purpose.
    pub async fn close_launch(&self, launch: &Launch) {
        self.revoke(launch);
    }
}
impl Drop for Bridge {
    fn drop(&mut self) {
        if let Ok(launches) = self.state.launches.lock() {
            for launch in launches.values() {
                if let Ok(launch) = launch.lock() {
                    if let Some(route) = &launch.ui_route {
                        route.close();
                    }
                    if let Some(ui) = &launch.ui {
                        ui.close();
                    }
                }
            }
        }
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}
/// 32 bytes from the operating system's generator, as 64 lowercase hex characters.
fn secret_hex() -> String {
    let mut entropy = [0u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut entropy);
    entropy.iter().map(|b| format!("{b:02x}")).collect()
}
fn response(status: StatusCode, body: Value) -> Response<Full<Bytes>> {
    crate::logging::refusal("bridge", &body);
    Response::builder()
        .status(status)
        .header("Content-Type", "application/json")
        .body(Full::new(Bytes::from(body.to_string())))
        .expect("fixed response headers")
}
fn valid_id(value: &Value) -> bool {
    value
        .as_str()
        .is_some_and(|s| !s.trim().is_empty() && s.len() <= 512)
}
fn notice_id(value: &Value) -> bool {
    // Notice IDs also travel in Pi's command argument, whose alphabet and size
    // are narrower than the bridge envelope's general session/message identities.
    value.as_str().is_some_and(|id| {
        !id.is_empty()
            && id.len() <= 128
            && id.bytes().all(|byte| {
                byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b':' | b'-')
            })
    })
}
fn uuid(value: &Value) -> bool {
    value.as_str().is_some_and(|s| {
        s.len() == 36
            && s.bytes().enumerate().all(|(i, b)| {
                if [8, 13, 18, 23].contains(&i) {
                    b == b'-'
                } else {
                    b.is_ascii_hexdigit()
                }
            })
    })
}
async fn exchange(
    state: Arc<State>,
    request: Request<Incoming>,
) -> Result<Response<ResponseBody>, std::convert::Infallible> {
    let (parts, body) = request.into_parts();
    let mut upload = upload::Upload::new(&parts, body);
    let reply = dispatch(state, Request::from_parts(parts, &mut upload)).await;
    Ok(upload.respond(reply).await)
}

async fn dispatch(
    state: Arc<State>,
    request: Request<&mut upload::Upload>,
) -> Response<ResponseBody> {
    let denied = || response(StatusCode::UNAUTHORIZED, json!({"error":"unauthorized"}));
    let token = request
        .headers()
        .get("Authorization")
        .and_then(|h| h.to_str().ok())
        .and_then(|h| h.strip_prefix("Bearer "));
    let launch = token.and_then(|token| state.launches.lock().ok()?.get(token).cloned());
    let Some(launch) = launch else {
        return denied().map(BodyExt::boxed);
    };
    if request.uri().path().starts_with("/bridge/v2/ui/") {
        return ui::exchange(&launch, request).await;
    }
    if request.method() != "POST"
        || request
            .headers()
            .get("Content-Type")
            .and_then(|h| h.to_str().ok())
            != Some("application/json")
    {
        return response(StatusCode::BAD_REQUEST, json!({"error":"invalid_request"}))
            .map(BodyExt::boxed);
    }
    let path = request.uri().path().to_owned();
    let body = tokio::time::timeout(
        Duration::from_secs(1),
        Limited::new(request.into_body().take(), LIMIT).collect(),
    )
    .await;
    let value: Value = match body {
        Ok(Ok(body)) => match serde_json::from_slice(&body.to_bytes()) {
            Ok(value) => value,
            Err(_) => {
                return response(StatusCode::BAD_REQUEST, json!({"error":"invalid_json"}))
                    .map(BodyExt::boxed)
            }
        },
        _ => {
            return response(StatusCode::PAYLOAD_TOO_LARGE, json!({"error":"body_limit"}))
                .map(BodyExt::boxed)
        }
    };
    if path.starts_with("/bridge/v3/shim/") {
        return shim::exchange(&state.shim, &launch, &path, value)
            .await
            .map(BodyExt::boxed);
    }
    if path.starts_with("/bridge/v2/native-tools/") {
        return native_exchange(&launch, &path, value)
            .await
            .map(BodyExt::boxed);
    }
    handle(&state, &launch, &path, value).map(BodyExt::boxed)
}

pub mod shim;
mod upload;

#[path = "bridge/ui.rs"]
mod ui;

async fn native_exchange(
    launch: &Mutex<LaunchState>,
    path: &str,
    value: Value,
) -> Response<Full<Bytes>> {
    if value["protocol_version"] != 2 || !uuid(&value["request_id"]) {
        return response(StatusCode::BAD_REQUEST, json!({"error":"invalid_request"}));
    }
    let (lane, sink) = {
        let Ok(launch) = launch.lock() else {
            return response(
                StatusCode::SERVICE_UNAVAILABLE,
                json!({"error":"unavailable"}),
            );
        };
        if !launch.active {
            return response(StatusCode::UNAUTHORIZED, json!({"error":"unauthorized"}));
        }
        if path != "/bridge/v2/native-tools/catalog"
            && (!launch.recorded || launch.session.as_deref() != value["session_id"].as_str())
        {
            return response(StatusCode::UNAUTHORIZED, json!({"error":"not_admitted"}));
        }
        let Some(lane) = launch.native_tools.clone() else {
            if launch.scope_missing && path == "/bridge/v2/native-tools/execute" {
                return response(
                    StatusCode::OK,
                    json!({"protocol_version":2,"request_id":value["request_id"],"result":{"outcome":"session_scope_missing"}}),
                );
            }
            return response(StatusCode::NOT_FOUND, json!({"error":"lane_disabled"}));
        };
        (lane, launch.sink.clone())
    };
    let mut reply = json!({"protocol_version":2,"request_id":value["request_id"]});
    match path {
        "/bridge/v2/native-tools/catalog" => reply["catalog"] = lane.catalog(),
        "/bridge/v2/native-tools/cancel" if valid_id(&value["call_id"]) => {
            lane.cancel(value["call_id"].as_str().expect("validated id"))
                .await;
            reply["accepted"] = json!(true);
        }
        "/bridge/v2/native-tools/execute"
            if valid_id(&value["call_id"])
                && valid_id(&value["tool"])
                && value["args"].is_object() =>
        {
            let Some((runner, session)) = sink else {
                return response(
                    StatusCode::CONFLICT,
                    json!({"error":"session_not_attached"}),
                );
            };
            let outcome = lane
                .execute(
                    runner,
                    session,
                    value["tool"].as_str().expect("validated tool"),
                    value["call_id"].as_str().expect("validated id"),
                    value["args"].clone(),
                )
                .await;
            reply["result"] = serde_json::to_value(outcome).expect("typed outcome");
        }
        _ => return response(StatusCode::BAD_REQUEST, json!({"error":"invalid_request"})),
    }
    response(StatusCode::OK, reply)
}
fn handle(
    state: &State,
    launch: &Mutex<LaunchState>,
    path: &str,
    value: Value,
) -> Response<Full<Bytes>> {
    let invalid = || response(StatusCode::BAD_REQUEST, json!({"error":"invalid_request"}));
    if value["protocol_version"] != 2
        || !uuid(&value["request_id"])
        || !valid_id(&value["session_id"])
    {
        return invalid();
    }
    let mut reply = json!({"protocol_version":2,"request_id":value["request_id"]});
    let Ok(mut launch) = launch.lock() else {
        return response(
            StatusCode::SERVICE_UNAVAILABLE,
            json!({"error":"unavailable"}),
        );
    };
    let session = value["session_id"].as_str().expect("validated identity");
    if !launch.active
        || launch
            .session
            .as_deref()
            .is_some_and(|bound| bound != session)
    {
        return response(StatusCode::UNAUTHORIZED, json!({"error":"unauthorized"}));
    }
    match path {
        "/bridge/v2/admit" => {
            let capabilities = launch.lane.capabilities(launch.native_tools.is_some());
            let version_key = if launch.lane == Lane::Pi {
                "pi_version"
            } else {
                "opencode_version"
            };
            if value["plugin_version"] != "0.1.0"
                || value[version_key] != launch.lane.version()
                || value["capabilities"] != capabilities
            {
                reply["decision"] = json!("deny");
                reply["reason"] = json!("unsupported_capabilities_or_version");
            } else {
                launch.session = Some(session.to_owned());
                if launch.runner_managed {
                    reply["runner_managed"] = json!(true);
                }
                launch.recorded = true;
                reply["decision"] = json!("allow");
            }
        }
        "/bridge/v2/hook" => {
            let allowed = hook_allowed(&mut launch, &value);
            reply["decision"] = json!(if allowed { "allow" } else { "deny" });
            if !allowed {
                reply["reason"] = json!(if launch.recorded {
                    "invalid_hook_payload_or_policy"
                } else {
                    "not_admitted"
                });
            }
        }
        "/bridge/v2/notice" => {
            use thalamus_harness::{contract::*, ledger::ReceiptState};
            if launch.lane != Lane::Pi || !launch.recorded {
                return response(StatusCode::UNAUTHORIZED, json!({"error":"not_admitted"}));
            }
            if !notice_id(&value["delivery_id"]) {
                return response(
                    StatusCode::BAD_REQUEST,
                    json!({"error":"invalid_notice_payload"}),
                );
            }
            let receipt = launch.ledger.as_ref().and_then(|ledger| {
                ledger
                    .lock()
                    .ok()?
                    .record(&DeliveryId(value["delivery_id"].as_str()?.into()))
                    .ok()?
            });
            let receipt = receipt.filter(|r| {
                launch
                    .sink
                    .as_ref()
                    .is_some_and(|(_, s)| r.request.session == s.id)
                    && r.request.origin == DeliveryOrigin::SystemNotice
                    && !r.request.text.is_empty()
                    && matches!(
                        r.state,
                        ReceiptState::HandedToHost | ReceiptState::OutcomeUnknown
                    )
            });
            if let Some(receipt) = receipt {
                reply["decision"] = json!("allow");
                reply["notice"] = json!({"delivery_id":receipt.request.delivery_id,"content":receipt.request.text});
            } else {
                reply["decision"] = json!("deny");
                reply["reason"] = json!("notice_not_pending_for_session");
            }
        }
        "/bridge/v2/observe" => {
            if !launch.recorded || launch.session.as_deref() != Some(session) {
                return response(StatusCode::UNAUTHORIZED, json!({"error":"not_admitted"}));
            }
            let Some(sequence) = value["sequence"].as_u64().filter(|s| *s > 0) else {
                return invalid();
            };
            if !value["hook"]
                .as_str()
                .is_some_and(|hook| launch.lane.observe_hooks().contains(&hook))
                || !value["payload"].is_object()
            {
                return invalid();
            }
            if let Some(loss) = value.get("loss") {
                let (Some(overflow), Some(failed)) =
                    (loss["overflow"].as_u64(), loss["failed"].as_u64())
                else {
                    return invalid();
                };
                if overflow > 0 || failed > 0 {
                    state
                        .health
                        .observation(Some("plugin reported lost observations".into()));
                }
            }
            if sequence > launch.sequence {
                if sequence != launch.sequence + 1 {
                    state
                        .health
                        .observation(Some("observation sequence gap".into()));
                }
                launch.sequence = sequence;
                state.health.observed();
                if value["hook"] == "event" {
                    if let Some((runner, session)) = &launch.sink {
                        if state
                            .observations
                            .try_send((
                                runner.clone(),
                                session.clone(),
                                value["payload"]["event"].clone(),
                            ))
                            .is_err()
                        {
                            state
                                .health
                                .observation(Some("module observation queue overflow".into()));
                        }
                    }
                }
            }
            reply["accepted"] = json!(true);
        }
        _ => return response(StatusCode::NOT_FOUND, json!({"error":"unknown_route"})),
    }
    response(StatusCode::OK, reply)
}
fn hook_allowed(launch: &mut LaunchState, value: &Value) -> bool {
    // A hook report counts only after the plugin has checked in for this exact
    // session (`launch.recorded`): that check-in is what proves the plugin's refusal
    // hooks are loaded, so a report from any other session is ignored.
    if !launch.recorded || launch.session.as_deref() != value["session_id"].as_str() {
        return false;
    }
    let payload = &value["payload"];
    match value["hook"].as_str() {
        Some("experimental.chat.messages.transform") if launch.lane == Lane::V1 => {
            payload["message_ids"].as_array().is_some_and(|ids| {
                !ids.is_empty()
                    && ids.iter().all(valid_id)
                    && payload["message_count"].as_u64() == Some(ids.len() as u64)
            })
        }
        Some("session.context") if launch.lane == Lane::V2 => {
            payload["message_ids"].as_array().is_some_and(|ids| {
                !ids.is_empty()
                    && ids.iter().all(valid_id)
                    && payload["message_count"]
                        .as_u64()
                        .is_some_and(|count| count >= ids.len() as u64)
            })
        }
        Some("pi.context") if launch.lane == Lane::Pi => {
            launch.pi_step = None;
            if !uuid(&payload["step_id"])
                || payload.get("leaf_id").is_none()
                || !(payload["leaf_id"].is_null() || valid_id(&payload["leaf_id"]))
                || payload["message_count"].as_u64().is_none()
            {
                return false;
            }
            launch.pi_step = payload["step_id"].as_str().map(str::to_owned);
            true
        }
        Some("pi.before_provider_request") if launch.lane == Lane::Pi => {
            let step = launch.pi_step.take();
            uuid(&payload["step_id"])
                && step.as_deref() == payload["step_id"].as_str()
                && valid_id(&payload["provider"])
                && valid_id(&payload["model"])
                && payload["api"] == "openai-completions"
        }
        Some("tool.execute.before") if launch.lane != Lane::Pi => {
            valid_id(&payload["tool"])
                && valid_id(&payload["call_id"])
                && payload["args"].is_object()
        }
        Some("pi.tool_call") if launch.lane == Lane::Pi => {
            valid_id(&payload["tool"])
                && valid_id(&payload["call_id"])
                && payload["args"].is_object()
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    pub(super) async fn post(
        url: &str,
        token: &str,
        path: &str,
        body: Value,
    ) -> (StatusCode, Value) {
        let address = url.strip_prefix("http://").unwrap();
        let stream = tokio::net::TcpStream::connect(address).await.unwrap();
        let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .unwrap();
        let task = tokio::spawn(async move {
            let _ = connection.await;
        });
        let request = Request::builder()
            .method("POST")
            .uri(path)
            .header("Host", address)
            .header("Authorization", format!("Bearer {token}"))
            .header("Content-Type", "application/json")
            .body(Full::new(Bytes::from(body.to_string())))
            .unwrap();
        let response = sender.send_request(request).await.unwrap();
        let status = response.status();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        task.abort();
        (status, serde_json::from_slice(&body).unwrap())
    }
    fn admit(session: &str) -> Value {
        json!({"protocol_version":2,"request_id":"00000000-0000-4000-8000-000000000001","session_id":session,
            "plugin_version":"0.1.0","opencode_version":"1.18.35","capabilities":{"model_send_gate":true,"tool_gate":true,"observe_hooks":["event","chat.message","tool.execute.after"],"native_tools":false}})
    }
    fn hook(session: &str) -> Value {
        json!({"protocol_version":2,"request_id":"00000000-0000-4000-8000-000000000002","session_id":session,"hook":"experimental.chat.messages.transform","payload":{"message_ids":["msg_fake"],"message_count":1}})
    }
    #[tokio::test]
    async fn wrong_bridge_credential_is_rejected() {
        let bridge = Bridge::start(Arc::new(Health::default())).unwrap();
        let launch = bridge.launch().unwrap();
        let reply = post(
            &bridge.url,
            "wrong-token",
            "/bridge/v2/admit",
            admit("ses_one"),
        )
        .await;
        assert_eq!(
            reply.0,
            StatusCode::UNAUTHORIZED,
            "wrong credential accepted"
        );
        assert!(!launch.admitted(&NativeSessionId("ses_one".into())));
        assert_eq!(
            post(
                &bridge.url,
                &launch.token,
                "/bridge/v2/admit",
                admit("ses_one")
            )
            .await
            .1["decision"],
            "allow"
        );
    }
    #[tokio::test]
    async fn another_session_cannot_use_bound_bridge_credential() {
        let bridge = Bridge::start(Arc::new(Health::default())).unwrap();
        let launch = bridge.launch().unwrap();
        assert_eq!(
            post(
                &bridge.url,
                &launch.token,
                "/bridge/v2/admit",
                admit("ses_one")
            )
            .await
            .1["decision"],
            "allow"
        );
        for (path, body) in [
            ("/bridge/v2/admit", admit("ses_other")),
            ("/bridge/v2/hook", hook("ses_other")),
            (
                "/bridge/v2/observe",
                json!({"protocol_version":2,"request_id":"00000000-0000-4000-8000-000000000003","session_id":"ses_other","hook":"event","sequence":1,"payload":{}}),
            ),
        ] {
            assert_eq!(
                post(&bridge.url, &launch.token, path, body).await.0,
                StatusCode::UNAUTHORIZED,
                "another session accepted"
            );
        }
    }
    #[tokio::test]
    async fn session_admission_is_recorded_before_allow() {
        let bridge = Bridge::start(Arc::new(Health::default())).unwrap();
        let launch = bridge.launch().unwrap();
        assert_eq!(
            post(
                &bridge.url,
                &launch.token,
                "/bridge/v2/hook",
                hook("ses_one")
            )
            .await
            .1["decision"],
            "deny"
        );
        assert_eq!(
            post(
                &bridge.url,
                &launch.token,
                "/bridge/v2/admit",
                admit("ses_one")
            )
            .await
            .1["decision"],
            "allow"
        );
        assert!(
            launch.admitted(&NativeSessionId("ses_one".into())),
            "allow did not record admission"
        );
        assert_eq!(
            post(
                &bridge.url,
                &launch.token,
                "/bridge/v2/hook",
                hook("ses_one")
            )
            .await
            .1["decision"],
            "allow"
        );
        bridge.revoke(&launch);
        assert_eq!(
            post(
                &bridge.url,
                &launch.token,
                "/bridge/v2/hook",
                hook("ses_one")
            )
            .await
            .0,
            StatusCode::UNAUTHORIZED
        );
    }
    #[tokio::test]
    async fn protocol_v1_is_not_compatible_with_v2() {
        let bridge = Bridge::start(Arc::new(Health::default())).unwrap();
        let launch = bridge.launch().unwrap();
        let mut body = admit("ses_one");
        body["protocol_version"] = json!(1);
        assert_eq!(
            post(&bridge.url, &launch.token, "/bridge/v2/admit", body)
                .await
                .0,
            StatusCode::BAD_REQUEST
        );
        assert!(!launch.admitted(&NativeSessionId("ses_one".into())));
        assert_eq!(
            post(
                &bridge.url,
                &launch.token,
                "/bridge/v1/admit",
                admit("ses_one")
            )
            .await
            .0,
            StatusCode::NOT_FOUND
        );
    }
    #[tokio::test]
    async fn unsupported_bridge_shapes_and_loss_are_visible() {
        let health = Arc::new(Health::default());
        let bridge = Bridge::start(health.clone()).unwrap();
        let launch = bridge.launch().unwrap();
        for field in ["plugin_version", "opencode_version", "capabilities"] {
            let mut body = admit("ses_one");
            body[field] = json!("unsupported");
            assert_eq!(
                post(&bridge.url, &launch.token, "/bridge/v2/admit", body)
                    .await
                    .1["decision"],
                "deny"
            );
            assert!(!launch.admitted(&NativeSessionId("ses_one".into())));
        }
        assert_eq!(
            post(
                &bridge.url,
                &launch.token,
                "/bridge/v2/admit",
                admit("ses_one")
            )
            .await
            .1["decision"],
            "allow"
        );
        let mut bad = hook("ses_one");
        bad["payload"]["message_count"] = json!(2);
        assert_eq!(
            post(&bridge.url, &launch.token, "/bridge/v2/hook", bad)
                .await
                .1["decision"],
            "deny"
        );
        let observe = json!({"protocol_version":2,"request_id":"00000000-0000-4000-8000-000000000003","session_id":"ses_one","hook":"chat.message","payload":{},"sequence":3,"loss":{"overflow":1,"failed":2}});
        assert_eq!(
            post(&bridge.url, &launch.token, "/bridge/v2/observe", observe)
                .await
                .1["accepted"],
            true
        );
        let (_, _, metrics) = health.report();
        assert_eq!(metrics["components"]["observation_quality"]["ready"], false);
        assert_eq!(metrics["observations"], 1);
    }
}

#[cfg(test)]
mod lane_tests {
    use super::tests::post;
    use super::*;
    fn body(lane: Lane) -> Value {
        let mut body = json!({"protocol_version":2,"request_id":"00000000-0000-4000-8000-000000000001","session_id":"session_one","plugin_version":"0.1.0","capabilities":lane.capabilities(false)});
        body[if lane == Lane::Pi {
            "pi_version"
        } else {
            "opencode_version"
        }] = json!(lane.version());
        body
    }
    async fn admitted(lane: Lane) -> (Bridge, Launch) {
        let bridge = Bridge::start(Arc::new(Health::default())).unwrap();
        let launch = bridge.launch().unwrap();
        launch.state.lock().unwrap().lane = lane;
        assert_eq!(
            post(&bridge.url, &launch.token, "/bridge/v2/admit", body(lane))
                .await
                .1["decision"],
            "allow"
        );
        (bridge, launch)
    }
    async fn gate(bridge: &Bridge, launch: &Launch, hook: &str, payload: Value) -> Value {
        post(&bridge.url,&launch.token,"/bridge/v2/hook",json!({"protocol_version":2,"request_id":"00000000-0000-4000-8000-000000000002","session_id":"session_one","hook":hook,"payload":payload})).await.1
    }
    #[tokio::test]
    async fn opencode2_model_send_rejects_empty_ids() {
        let (bridge, launch) = admitted(Lane::V2).await;
        let reply = gate(
            &bridge,
            &launch,
            "session.context",
            json!({"message_ids":[],"message_count":1}),
        )
        .await;
        assert_eq!(
            reply["decision"], "deny",
            "empty message_ids authorized a model send"
        );
        assert_eq!(reply["reason"], "invalid_hook_payload_or_policy");
    }
    #[tokio::test]
    async fn opencode2_model_send_validates_each_id_and_total_count() {
        let (bridge, launch) = admitted(Lane::V2).await;
        for payload in [
            json!({"message_ids":["msg_a",null],"message_count":2}),
            json!({"message_ids":[""],"message_count":1}),
            json!({"message_ids":["a","b"],"message_count":1}),
            json!({"message_ids":["a"],"message_count":1.5}),
        ] {
            assert_eq!(
                gate(&bridge, &launch, "session.context", payload).await["decision"],
                "deny"
            );
        }
        assert_eq!(
            gate(
                &bridge,
                &launch,
                "session.context",
                json!({"message_ids":["a","b"],"message_count":3})
            )
            .await["decision"],
            "allow"
        );
        assert_eq!(
            gate(
                &bridge,
                &launch,
                "experimental.chat.messages.transform",
                json!({"message_ids":["a"],"message_count":1})
            )
            .await["decision"],
            "deny"
        );
    }
    #[tokio::test]
    async fn admission_versions_and_observe_hooks_are_lane_exact() {
        for lane in [Lane::V1, Lane::V2, Lane::Pi] {
            let (bridge, launch) = admitted(lane).await;
            for other in [Lane::V1, Lane::V2, Lane::Pi]
                .into_iter()
                .filter(|other| *other != lane)
            {
                assert_eq!(
                    post(&bridge.url, &launch.token, "/bridge/v2/admit", body(other))
                        .await
                        .1["decision"],
                    "deny"
                );
            }
            for hook in lane.observe_hooks() {
                assert_eq!(post(&bridge.url,&launch.token,"/bridge/v2/observe",json!({"protocol_version":2,"request_id":"00000000-0000-4000-8000-000000000003","session_id":"session_one","sequence":1,"hook":hook,"payload":{"event":{}}})).await.1["accepted"],true);
            }
        }
    }
    #[tokio::test]
    async fn pi_notice_rejects_malformed_command_ids_by_name() {
        let (bridge, launch) = admitted(Lane::Pi).await;
        for id in [
            json!(null),
            json!(""),
            json!("bad id"),
            json!("bad@id"),
            json!("a".repeat(129)),
        ] {
            let mut request = body(Lane::Pi);
            request["delivery_id"] = id;
            let reply = post(&bridge.url, &launch.token, "/bridge/v2/notice", request).await;
            assert_eq!(reply.0, StatusCode::BAD_REQUEST);
            assert_eq!(reply.1["error"], "invalid_notice_payload");
        }
    }

    #[tokio::test]
    async fn pi_dispatch_consumes_the_same_step_once_and_only_measured_provider_api() {
        let (bridge, launch) = admitted(Lane::Pi).await;
        let step = "00000000-0000-4000-8000-000000000005";
        let dispatch =
            json!({"step_id":step,"provider":"probe","api":"openai-completions","model":"probe"});
        assert_eq!(
            gate(
                &bridge,
                &launch,
                "pi.context",
                json!({"step_id":step,"message_count":1})
            )
            .await["decision"],
            "deny"
        );
        assert_eq!(
            gate(
                &bridge,
                &launch,
                "pi.before_provider_request",
                dispatch.clone()
            )
            .await["decision"],
            "deny"
        );
        assert_eq!(
            gate(
                &bridge,
                &launch,
                "pi.context",
                json!({"step_id":step,"leaf_id":null,"message_count":1})
            )
            .await["decision"],
            "allow"
        );
        assert_eq!(
            gate(
                &bridge,
                &launch,
                "pi.before_provider_request",
                dispatch.clone()
            )
            .await["decision"],
            "allow"
        );
        assert_eq!(
            gate(&bridge, &launch, "pi.before_provider_request", dispatch).await["decision"],
            "deny"
        );
        assert_eq!(
            gate(
                &bridge,
                &launch,
                "pi.context",
                json!({"step_id":step,"leaf_id":"entry_1","message_count":1})
            )
            .await["decision"],
            "allow"
        );
        assert_eq!(gate(&bridge,&launch,"pi.before_provider_request",json!({"step_id":step,"provider":"probe","api":"anthropic-messages","model":"probe"})).await["decision"],"deny");
        assert_eq!(
            gate(
                &bridge,
                &launch,
                "pi.tool_call",
                json!({"tool":"read","call_id":"call1","args":{}})
            )
            .await["decision"],
            "allow"
        );
        assert_eq!(
            gate(
                &bridge,
                &launch,
                "pi.tool_call",
                json!({"tool":"read","call_id":"call1","args":[]})
            )
            .await["decision"],
            "deny"
        );
    }
}
