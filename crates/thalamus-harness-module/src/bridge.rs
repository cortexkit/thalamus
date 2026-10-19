//! Authenticates plugin admission and allows model/tool steps only for the bound session.
//! Returning Magic Context's launch binding is not permission to send. The plugin must
//! confirm that its history adapter initialized before the runner may dispatch a prompt.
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
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};
use thalamus_harness::contract::{NativeSessionId, SessionHandle};
use thalamus_harness_opencode::host::MagicContextLaunch;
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
    magic_context: Option<MagicContextLaunch>,
    native_tools: Option<Arc<crate::native_tools::Lane>>,
    scope_missing: bool,
    mc_relay: Option<Arc<crate::mc_relay::Session>>,
    ui: Option<Arc<crate::mc_ui::Session>>,
    ui_binding: Option<(crate::management::SessionScope, std::path::PathBuf, String)>,
    ui_workers: Option<Arc<crate::mc_ui::Workers>>,
    historian_journal: Option<Arc<crate::mc_historian::Journal>>,
    historian_host: bool,
    historian: Option<Arc<crate::mc_historian::Session>>,
    dreamer_journal: Option<Arc<crate::mc_dreamer::Journal>>,
    dreamer_host: bool,
    dreamer: Option<Arc<crate::mc_dreamer::Session>>,
    /// Issued by `/bridge/v2/user/admit` to an enrolled session of a user-run OpenCode,
    /// not by a launch. Such a credential may call only `user::ENDPOINTS`.
    user: bool,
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
    pub fn relay_scope(&self, relay: Arc<crate::mc_relay::Session>) {
        let mut state = self.state.lock().expect("bridge state");
        if let Some(old) = state.mc_relay.take() {
            old.close();
        }
        if let Some(ui) = state.ui.take() {
            ui.close();
        }
        state.mc_relay = Some(relay);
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
            if let Some(relay) = &state.mc_relay {
                relay.close();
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
    mc_relay: Arc<crate::mc_relay::Relay>,
    ui_workers: Option<Arc<crate::mc_ui::Workers>>,
    historian_journal: Option<Arc<crate::mc_historian::Journal>>,
    dreamer_journal: Option<Arc<crate::mc_dreamer::Journal>>,
    /// Set once at start-up when the user bridge is enabled; empty means
    /// `/bridge/v2/user/admit` refuses as disabled.
    user: OnceLock<Arc<user::UserAdmission>>,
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
        Self::with_mc_relay(health, &crate::mc_relay::Config::default())
    }
    pub fn with_mc_relay(
        health: Arc<Health>,
        config: &crate::mc_relay::Config,
    ) -> Result<Self, Error> {
        Self::with_ui_workers(health, config, None)
    }
    pub fn with_mc_ui(
        health: Arc<Health>,
        relay: &crate::mc_relay::Config,
        ui: &crate::mc_ui::Config,
        store: Option<Arc<cortexkit_store::SqliteStore>>,
    ) -> Result<Self, Error> {
        Self::with_historian(health, relay, ui, store, None)
    }
    pub fn with_historian(
        health: Arc<Health>,
        relay: &crate::mc_relay::Config,
        ui: &crate::mc_ui::Config,
        store: Option<Arc<cortexkit_store::SqliteStore>>,
        historian: Option<Arc<crate::mc_historian::Journal>>,
    ) -> Result<Self, Error> {
        Self::with_claimants(health, relay, ui, store, historian, None)
    }
    /// Magic Context's historian and dreamer claimants are each off unless their
    /// journal is supplied.
    pub fn with_claimants(
        health: Arc<Health>,
        relay: &crate::mc_relay::Config,
        ui: &crate::mc_ui::Config,
        store: Option<Arc<cortexkit_store::SqliteStore>>,
        historian: Option<Arc<crate::mc_historian::Journal>>,
        dreamer: Option<Arc<crate::mc_dreamer::Journal>>,
    ) -> Result<Self, Error> {
        let shim_store = store.clone();
        let workers = if ui.enabled {
            if !relay.enabled {
                return Err("mc_ui_requires_relay".into());
            }
            let store = store.ok_or("mc_ui_store_unavailable")?;
            Some(crate::mc_ui::Workers::new(Arc::new(
                crate::ledger_ui::Outbox::open(store)?,
            )))
        } else {
            None
        };
        Self::with_workers(health, relay, workers, historian, dreamer, shim_store)
    }
    fn with_ui_workers(
        health: Arc<Health>,
        config: &crate::mc_relay::Config,
        ui: Option<Arc<crate::mc_ui::Workers>>,
    ) -> Result<Self, Error> {
        Self::with_workers(health, config, ui, None, None, None)
    }
    fn with_workers(
        health: Arc<Health>,
        config: &crate::mc_relay::Config,
        ui: Option<Arc<crate::mc_ui::Workers>>,
        historian: Option<Arc<crate::mc_historian::Journal>>,
        dreamer: Option<Arc<crate::mc_dreamer::Journal>>,
        shim_store: Option<Arc<cortexkit_store::SqliteStore>>,
    ) -> Result<Self, Error> {
        let mc_relay = crate::mc_relay::Relay::configured(config)?;
        Self::with_relay(health, mc_relay, ui, historian, dreamer, shim_store)
    }
    #[cfg(test)]
    pub(crate) fn with_relay_for_tests(
        health: Arc<Health>,
        relay: Arc<crate::mc_relay::Relay>,
    ) -> Result<Self, Error> {
        Self::with_relay(health, relay, None, None, None, None)
    }
    /// A bridge whose shim routes store their journal in `store`.
    #[cfg(test)]
    pub(crate) fn with_shim_store_for_tests(
        health: Arc<Health>,
        store: Arc<cortexkit_store::SqliteStore>,
    ) -> Result<Self, Error> {
        let relay = crate::mc_relay::Relay::configured(&crate::mc_relay::Config::default())?;
        Self::with_relay(health, relay, None, None, None, Some(store))
    }
    fn with_relay(
        health: Arc<Health>,
        mc_relay: Arc<crate::mc_relay::Relay>,
        ui: Option<Arc<crate::mc_ui::Workers>>,
        historian: Option<Arc<crate::mc_historian::Journal>>,
        dreamer: Option<Arc<crate::mc_dreamer::Journal>>,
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
            mc_relay,
            ui_workers: ui,
            historian_journal: historian,
            dreamer_journal: dreamer,
            user: OnceLock::new(),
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
                              let native = state.launches.lock().ok().is_some_and(|launches| launches.values().any(|launch| launch.lock().ok().is_some_and(|s| s.native_tools.is_some() || s.mc_relay.is_some())));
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
        self.launch_with_magic_context(None)
    }
    pub fn mc_relay_session(
        &self,
        scope: Option<crate::management::SessionScope>,
        root: std::path::PathBuf,
        harness: String,
    ) -> Arc<crate::mc_relay::Session> {
        self.state.mc_relay.session(scope, root, harness)
    }
    pub fn launch_with_magic_context(
        &self,
        magic_context: Option<MagicContextLaunch>,
    ) -> Result<Launch, Error> {
        self.launch_with_lanes(magic_context, None)
    }
    pub fn launch_with_lanes(
        &self,
        magic_context: Option<MagicContextLaunch>,
        native_tools: Option<Arc<crate::native_tools::Lane>>,
    ) -> Result<Launch, Error> {
        let token = secret_hex();
        let state = Arc::new(Mutex::new(LaunchState {
            active: true,
            magic_context,
            native_tools,
            ui_workers: self.state.ui_workers.clone(),
            historian_journal: self.state.historian_journal.clone(),
            dreamer_journal: self.state.dreamer_journal.clone(),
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
    pub fn revoke(&self, launch: &Launch) {
        launch.revoke();
        if let Ok(mut launches) = self.state.launches.lock() {
            launches.remove(&launch.token);
        }
    }
    /// Revokes a launch whose session is closing on purpose. Its dreamer first
    /// withdraws its dream-ownership declaration, while the MC route is still
    /// open, so MC stops queueing dream work for a session that is going away.
    /// The withdrawal waits at most `mc_dreamer::WITHDRAW_BUDGET`.
    pub async fn close_launch(&self, launch: &Launch) {
        let dreamer = launch.state.lock().ok().and_then(|s| s.dreamer.clone());
        if let Some(dreamer) = dreamer {
            dreamer.withdraw().await;
        }
        self.revoke(launch);
    }
}
impl Drop for Bridge {
    fn drop(&mut self) {
        if let Ok(launches) = self.state.launches.lock() {
            for launch in launches.values() {
                if let Ok(launch) = launch.lock() {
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
/// The `magic_context` binding an admission reply carries, for module-launched sessions
/// and enrolled user-run sessions alike.
fn magic_context_binding(lane: Lane, session: &str, mc: &MagicContextLaunch) -> Value {
    let (harness, profile) = lane.mc_binding();
    json!({"enabled":true,"session":session,"harness":harness,"project_root":mc.project_root,"host_runner":mc.host_runner,"storage_dir":mc.storage_dir,"config_path":mc.config_path,"subc":{"connection_file":mc.connection_file},"serializer_profile":profile,"observation":"answer"})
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
fn valid_mc_code(value: &Value) -> bool {
    value.as_str().is_some_and(|code| {
        !code.is_empty()
            && code.len() <= 96
            && code
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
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
    if request.uri().path() == user::ADMIT {
        return user::admit(&state, request).await.map(BodyExt::boxed);
    }
    let token = request
        .headers()
        .get("Authorization")
        .and_then(|h| h.to_str().ok())
        .and_then(|h| h.strip_prefix("Bearer "));
    let launch = token.and_then(|token| state.launches.lock().ok()?.get(token).cloned());
    let Some(launch) = launch else {
        return denied().map(BodyExt::boxed);
    };
    if launch.lock().is_ok_and(|launch| launch.user)
        && !user::ENDPOINTS.contains(&request.uri().path())
    {
        return response(
            StatusCode::FORBIDDEN,
            json!({"error":"user_bridge_endpoint_refused"}),
        )
        .map(BodyExt::boxed);
    }
    if request.uri().path().starts_with("/bridge/v2/ui/") {
        return ui::exchange(&launch, request).await;
    }
    if request.uri().path().starts_with("/bridge/v2/mc/") {
        return mc_exchange(&launch, request).await.map(BodyExt::boxed);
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
    if path.starts_with("/bridge/v2/dreamer/") {
        return dreamer::exchange(&launch, &path, value)
            .await
            .map(BodyExt::boxed);
    }
    if path == "/bridge/v2/historian/check-in" {
        return historian::exchange(&launch, value)
            .await
            .map(BodyExt::boxed);
    }
    handle(&state, &launch, &path, value).map(BodyExt::boxed)
}

mod dreamer;
mod historian;
pub mod shim;
mod upload;

#[path = "bridge/mc.rs"]
mod mc;
use mc::exchange as mc_exchange;
#[path = "bridge/ui.rs"]
mod ui;
#[path = "bridge/user.rs"]
mod user;
#[cfg(test)]
pub(crate) fn same_root_for_tests(enrolled: &std::path::Path, requested: &std::path::Path) -> bool {
    user::same_root(enrolled, requested)
}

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
            let mut capabilities = launch.lane.admission_capabilities(
                launch.native_tools.is_some(),
                launch.magic_context.is_some(),
            );
            let historian_host =
                launch.lane == Lane::V1 && value["capabilities"]["historian_host"] == true;
            if historian_host {
                capabilities["historian_host"] = json!(true);
            }
            let dreamer_host =
                launch.lane == Lane::V1 && value["capabilities"]["dreamer_host"] == true;
            if dreamer_host {
                capabilities["dreamer_host"] = json!(true);
            }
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
                launch.historian_host = historian_host;
                reply["historian"] = json!(
                    historian_host
                        && launch.magic_context.is_some()
                        && launch.historian_journal.is_some()
                );
                launch.dreamer_host = dreamer_host;
                reply["dreamer"] = json!(
                    dreamer_host
                        && launch.magic_context.is_some()
                        && launch.dreamer_journal.is_some()
                );
                if launch.runner_managed {
                    reply["runner_managed"] = json!(true);
                }
                if let Some(mc) = &launch.magic_context {
                    let binding = magic_context_binding(launch.lane, session, mc);
                    launch.recorded = false;
                    reply["decision"] = json!("prepare");
                    reply["magic_context"] = binding;
                } else {
                    launch.recorded = true;
                    reply["decision"] = json!("allow");
                    reply["magic_context"] = Value::Null;
                }
            }
        }
        "/bridge/v2/magic-context/ready" => {
            if launch.magic_context.is_none() || launch.session.as_deref() != Some(session) {
                return invalid();
            }
            if value["ready"] == true && value["last_failure"].is_null() {
                launch.recorded = true;
                state.health.magic_context_ready(true);
                reply["decision"] = json!("allow");
            } else if value["ready"] == false
                && valid_mc_code(&value["last_failure"])
                && value["last_failure"] != "store_version_mismatch"
            {
                launch.recorded = false;
                state.health.magic_context_ready(false);
                state
                    .health
                    .magic_context_failure(value["last_failure"].as_str().expect("checked code"));
                reply["decision"] = json!("deny");
            } else if value["ready"] == false && value["last_failure"] == "store_version_mismatch" {
                let (Some(found), Some(expected)) = (
                    value["version_mismatch"]["found"].as_u64(),
                    value["version_mismatch"]["expected"].as_u64(),
                ) else {
                    return invalid();
                };
                if found == expected {
                    return invalid();
                }
                launch.recorded = false;
                state.health.magic_context_store_mismatch(found, expected);
                reply["decision"] = json!("deny");
            } else {
                return invalid();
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
                    if launch.magic_context.is_some() {
                        let failure = &value["payload"]["magic_context"]["last_failure"];
                        if let Some(kind) = value["payload"]["magic_context"]["kind"]
                            .as_str()
                            .filter(|kind| {
                                !kind.is_empty()
                                    && kind.len() <= 32
                                    && kind
                                        .bytes()
                                        .all(|byte| byte.is_ascii_lowercase() || byte == b'_')
                            })
                        {
                            state.health.magic_context_kind(kind);
                        }
                        if valid_mc_code(failure) {
                            state.health.magic_context_ready(false);
                            state
                                .health
                                .magic_context_failure(failure.as_str().expect("checked failure"));
                        } else if value["payload"].get("magic_context").is_some()
                            && failure.is_null()
                        {
                            state.health.magic_context_ready(true);
                        }
                    }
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
    // Magic Context's history decisions and AFT's tool policy will use cached session-open
    // bindings here. Admission currently proves only that the plugin's refusal hooks loaded;
    // it does not prove context was managed or register any provider tools.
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
            "plugin_version":"0.1.0","opencode_version":"1.18.35","capabilities":{"model_send_gate":true,"tool_gate":true,"observe_hooks":["event","chat.message","tool.execute.after"],"history_transform":false,"magic_context":false,"native_tools":false}})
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
    async fn magic_context_preparation_is_not_admission() {
        let health = Arc::new(Health::default());
        health.magic_context_configured(true, true);
        let bridge = Bridge::start(health.clone()).unwrap();
        let launch = bridge
            .launch_with_magic_context(Some(MagicContextLaunch {
                host_runner: "/scratch/host-runner.js".into(),
                project_root: "/scratch/project".into(),
                connection_file: "/scratch/subc.json".into(),
                storage_dir: "/scratch/store".into(),
                config_path: "/scratch/mc.jsonc".into(),
            }))
            .unwrap();
        let prepared = post(
            &bridge.url,
            &launch.token,
            "/bridge/v2/admit",
            admit("ses_one"),
        )
        .await
        .1;
        assert_eq!(prepared["decision"], "prepare");
        assert_eq!(prepared["magic_context"]["session"], "ses_one");
        assert_eq!(
            prepared["magic_context"]["subc"]["connection_file"],
            "/scratch/subc.json"
        );
        assert!(
            !launch.admitted(&NativeSessionId("ses_one".into())),
            "MC preparation admitted an unready adapter"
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
            "deny"
        );
        let ready = |ready: bool| json!({"protocol_version":2,"request_id":"00000000-0000-4000-8000-000000000004","session_id":"ses_one","ready":ready,"last_failure":if ready { Value::Null } else { json!("magic_context_adapter_unavailable") }});
        assert_eq!(
            post(
                &bridge.url,
                &launch.token,
                "/bridge/v2/magic-context/ready",
                ready(false)
            )
            .await
            .1["decision"],
            "deny"
        );
        assert_eq!(
            health.report().2["components"]["magic_context"]["last_failure"],
            "magic_context_adapter_unavailable"
        );
        assert_eq!(
            post(
                &bridge.url,
                &launch.token,
                "/bridge/v2/magic-context/ready",
                ready(true)
            )
            .await
            .1["decision"],
            "allow"
        );
        assert!(launch.admitted(&NativeSessionId("ses_one".into())));
        assert_eq!(
            health.report().2["components"]["magic_context"]["ready"],
            true
        );
        post(
            &bridge.url,
            &launch.token,
            "/bridge/v2/admit",
            admit("ses_one"),
        )
        .await;
        assert!(
            !launch.admitted(&NativeSessionId("ses_one".into())),
            "MC preparation admitted an unready adapter"
        );
    }
    #[tokio::test]
    async fn magic_context_schema_refusal_is_visible_without_admission() {
        let health = Arc::new(Health::default());
        health.storage(None);
        health.connected(true);
        health.magic_context_configured(true, true);
        let bridge = Bridge::start(health.clone()).unwrap();
        let launch = bridge
            .launch_with_magic_context(Some(MagicContextLaunch {
                host_runner: "/scratch/host-runner.js".into(),
                project_root: "/scratch/project".into(),
                connection_file: "/scratch/subc.json".into(),
                storage_dir: "/scratch/store".into(),
                config_path: "/scratch/mc.jsonc".into(),
            }))
            .unwrap();
        post(
            &bridge.url,
            &launch.token,
            "/bridge/v2/admit",
            admit("ses_one"),
        )
        .await;
        let mismatch = json!({"protocol_version":2,"request_id":"00000000-0000-4000-8000-000000000004","session_id":"ses_one","ready":false,"last_failure":"store_version_mismatch","version_mismatch":{"found":95,"expected":100}});
        assert_eq!(
            post(
                &bridge.url,
                &launch.token,
                "/bridge/v2/magic-context/ready",
                mismatch
            )
            .await
            .1["decision"],
            "deny"
        );
        assert!(!launch.admitted(&NativeSessionId("ses_one".into())));
        let (status, reason, metrics) = health.report();
        assert_eq!(status, subc_protocol::session::HealthStatus::Degraded);
        assert_eq!(
            reason.as_deref(),
            Some("Magic Context not ready (store version mismatch)")
        );
        let component = &metrics["components"]["magic_context"];
        assert_eq!(component["ready"], false);
        assert_eq!(component["last_failure"], "store_version_mismatch");
        assert_eq!(
            component["version_mismatch"],
            json!({"found":95,"expected":100})
        );
        assert_eq!(
            component["reason"],
            "Magic Context not ready (store version mismatch)"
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

    /// An MC route that logs each request (an ownership call as `declare` or
    /// `withdraw`) and its own closing, in order. With `hang` set it never answers
    /// a withdrawal.
    #[derive(Default)]
    struct OwnershipRoute {
        log: Mutex<Vec<String>>,
        hang: bool,
    }
    #[async_trait::async_trait]
    impl crate::mc_relay::Route for OwnershipRoute {
        async fn request(
            &self,
            bytes: Vec<u8>,
        ) -> Result<crate::mc_relay::Reply, crate::mc_relay::Failure> {
            let request: Value = serde_json::from_slice(&bytes).unwrap();
            let withdrawal = request["claimant"].is_null();
            let entry = match request["method"].as_str().unwrap() {
                "dream.ownership" if withdrawal => "withdraw",
                "dream.ownership" => "declare",
                other => other.trim_start_matches("dream.child."),
            };
            self.log.lock().unwrap().push(entry.to_owned());
            if entry == "withdraw" && self.hang {
                std::future::pending::<()>().await;
            }
            let answer = if entry == "pending" {
                json!({"ok":true,"entries":[]})
            } else {
                json!({"ok":true,"v":1,"activated":true,
                    "runner":{"kind":"host","source":"default_for_harness"},
                    "claimant_declared":!withdrawal,"published":[],"withheld":[]})
            };
            Ok(crate::mc_relay::Reply::Answer(
                serde_json::to_vec(&answer).unwrap(),
            ))
        }
        fn close(&self) {
            // Runs from destructors too, so it must not panic on a poisoned lock.
            let mut log = self.log.lock().unwrap_or_else(|p| p.into_inner());
            log.push("close".into());
        }
    }
    struct OwnershipProvider(Arc<OwnershipRoute>);
    #[async_trait::async_trait]
    impl crate::mc_relay::Provider for OwnershipProvider {
        async fn open(
            &self,
            _: &crate::management::SessionScope,
            _: &std::path::Path,
            _: &str,
            _: &str,
        ) -> Result<Arc<dyn crate::mc_relay::Route>, crate::mc_relay::Failure> {
            Ok(self.0.clone())
        }
    }
    /// A launch whose dreamer has declared dream ownership to the fake Magic
    /// Context behind `route`.
    async fn declared_launch(
        bridge: &Bridge,
        route: Arc<OwnershipRoute>,
    ) -> (Launch, Arc<crate::mc_relay::Session>) {
        let path = crate::tests::scratch::scratch("bridge-dreamer-withdraw").join("store.sqlite");
        let (store, _) = crate::tests::open(&path);
        let launch = bridge.launch().unwrap();
        let relay = crate::mc_relay::Relay::new(Some(Arc::new(OwnershipProvider(route))), 32);
        let scope = serde_json::from_value(
            json!({"owner":{"kind":"reserved","module_id":"thalamus-harness"},"ref":"scope","epoch":1}),
        )
        .unwrap();
        let mc = relay.session(Some(scope), "/project".into(), "opencode".into());
        launch.relay_scope(mc.clone());
        let dreamer = crate::mc_dreamer::Session::new(
            "binding".into(),
            "session-1".into(),
            mc.clone(),
            crate::mc_dreamer::Journal::open(store).unwrap(),
        )
        .unwrap();
        dreamer.check_in_from("host", None).await.unwrap();
        launch.state.lock().unwrap().dreamer = Some(dreamer);
        (launch, mc)
    }
    #[tokio::test]
    async fn closing_a_launch_withdraws_the_dreamer_before_its_route_closes() {
        let bridge = Bridge::start(Arc::new(Health::default())).unwrap();
        let route = Arc::new(OwnershipRoute::default());
        let (launch, _) = declared_launch(&bridge, route.clone()).await;
        bridge.close_launch(&launch).await;
        let log = route.log.lock().unwrap().clone();
        assert_eq!(log, ["declare", "pending", "withdraw", "close"]);
    }
    #[tokio::test(start_paused = true)]
    async fn a_hung_mc_does_not_hold_launch_close_past_the_withdraw_budget() {
        let bridge = Bridge::start(Arc::new(Health::default())).unwrap();
        let route = Arc::new(OwnershipRoute {
            hang: true,
            ..Default::default()
        });
        let (launch, mc) = declared_launch(&bridge, route.clone()).await;
        let started = tokio::time::Instant::now();
        bridge.close_launch(&launch).await;
        let waited = started.elapsed();
        assert!(
            waited <= crate::mc_dreamer::WITHDRAW_BUDGET + Duration::from_millis(100),
            "close waited {waited:?}"
        );
        let log = route.log.lock().unwrap().clone();
        assert_eq!(log, ["declare", "pending", "withdraw", "close"]);
        assert!(!launch.admitted(&NativeSessionId("session-1".into())));
        assert_eq!(
            mc.diagnostics().snapshot()["last_failure"]["reason"],
            "dreamer_withdraw_failed"
        );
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
    fn mc_launch() -> MagicContextLaunch {
        MagicContextLaunch {
            host_runner: "/scratch/host-runner.js".into(),
            project_root: "/scratch/project".into(),
            connection_file: "/scratch/subc.json".into(),
            storage_dir: "/scratch/store".into(),
            config_path: "/scratch/mc.jsonc".into(),
        }
    }
    async fn prepare(lane: Lane, capabilities: Value) -> Value {
        let bridge = Bridge::start(Arc::new(Health::default())).unwrap();
        let launch = bridge.launch_with_magic_context(Some(mc_launch())).unwrap();
        launch.state.lock().unwrap().lane = lane;
        let mut request = body(lane);
        request["capabilities"] = capabilities;
        post(&bridge.url, &launch.token, "/bridge/v2/admit", request)
            .await
            .1
    }
    #[tokio::test]
    async fn pi_magic_context_binding_names_pi_and_requires_the_compaction_veto() {
        let prepared = prepare(Lane::Pi, Lane::Pi.admission_capabilities(false, true)).await;
        assert_eq!(prepared["decision"], "prepare");
        assert_eq!(prepared["magic_context"]["harness"], "pi");
        assert_eq!(prepared["magic_context"]["serializer_profile"], "pi");
        assert_eq!(prepared["magic_context"]["session"], "session_one");
        // Magic Context owns this launch's history, so a Pi bridge that would not cancel Pi's
        // own compaction is refused before any binding is handed out.
        let without_veto = prepare(Lane::Pi, Lane::Pi.capabilities(false)).await;
        assert_eq!(without_veto["decision"], "deny");
        assert!(without_veto["magic_context"].is_null());
    }
    #[tokio::test]
    async fn opencode_magic_context_binding_and_capabilities_are_unchanged() {
        for lane in [Lane::V1, Lane::V2] {
            assert_eq!(
                lane.admission_capabilities(false, true),
                lane.capabilities(false)
            );
        }
        let prepared = prepare(Lane::V1, Lane::V1.capabilities(false)).await;
        assert_eq!(prepared["decision"], "prepare");
        // The OpenCode 1 binding, byte for byte as it was before Pi had a Magic Context lane.
        assert_eq!(
            prepared["magic_context"].to_string(),
            json!({"enabled":true,"session":"session_one","harness":"opencode","project_root":"/scratch/project","host_runner":"/scratch/host-runner.js","storage_dir":"/scratch/store","config_path":"/scratch/mc.jsonc","subc":{"connection_file":"/scratch/subc.json"},"serializer_profile":"opencode-aisdk","observation":"answer"}).to_string()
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
