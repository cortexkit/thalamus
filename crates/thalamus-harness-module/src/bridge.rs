//! Authenticates plugin admission and allows model/tool steps only for the bound session.
//! A private launch admits only its bound session and forwards observations to the runner.
use crate::{health::Health, lanes::Runner, Error};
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
use subc_protocol::MAX_DELIVERED_FRAME_LEN;
use thalamus_harness::contract::{NativeSessionId, SessionHandle};
use thalamus_harness_opencode::runner::Admission;
use tokio::sync::{mpsc, oneshot};
type ResponseBody = http_body_util::combinators::BoxBody<Bytes, std::convert::Infallible>;

const LIMIT: usize = 1024 * 1024;

/// The `protocol_version` of the v2 bridge routes: admission, hooks, observations
/// and native tools (`/bridge/v2/...`).
pub const PROTOCOL_VERSION: u64 = 2;
/// The refusal for a plugin that speaks other bridge protocol versions than this
/// module, answered at admission so the host launch fails by name instead of the
/// first model step reaching a route the two sides read differently.
pub const BRIDGE_PROTOCOL_MISMATCH: &str = "bridge_protocol_mismatch";

/// Every protocol version this module speaks with its OpenCode plugin, under the names
/// the plugin declares them by at admission (`BRIDGE_PROTOCOLS` in
/// opencode-plugin/thalamus/transport.mjs): `bridge` for the v2 routes, `shim` for the
/// synchronous model-step shim and `window` for the asynchronous window transport.
pub fn bridge_protocols() -> Value {
    json!({
        "bridge": PROTOCOL_VERSION,
        "shim": shim::PROTOCOL_VERSION,
        "window": shim_v4::PROTOCOL_VERSION,
    })
}

/// The bridge path of a native tool call, whose body carries the call's arguments.
const NATIVE_EXECUTE: &str = "/bridge/v2/native-tools/execute";
/// Room kept for everything in a native tool call besides its arguments: the bridge's
/// own envelope, and the fields the module adds when it forwards the call to the tool
/// provider (the tool's name, call ids, catalog preset and the rest of that request).
const NATIVE_CALL_ENVELOPE_RESERVE: usize = 64 * 1024;
/// The largest native tool call body the bridge reads. The arguments go on to the tool
/// provider through the daemon, and its result comes back the same way, so a call is
/// sized to what the daemon delivers. Every other bridge path keeps [`LIMIT`].
pub(crate) const NATIVE_CALL_LIMIT: usize = MAX_DELIVERED_FRAME_LEN - NATIVE_CALL_ENVELOPE_RESERVE;

/// The request-body cap for bridge `path`.
fn body_limit(path: &str) -> usize {
    if path.starts_with("/bridge/v2/ui/") {
        crate::mc_ui::MAX_BYTES
    } else if path == NATIVE_EXECUTE {
        NATIVE_CALL_LIMIT
    } else {
        LIMIT
    }
}
#[derive(Default)]
struct LaunchState {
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
    /// The host's private session folder and the plan's root that stands for it in the
    /// host system text the shim freezes, so no model sees the folder.
    session_paths: Option<thalamus_harness_opencode::runner::host_text::SessionPaths>,
    /// The facts the plugin's local tool gate is pushed on the window's open and watch
    /// replies (see `tool_gate`).
    gate: tool_gate::GateState,
    /// Why the plugin's last admission on this launch was refused, when the refusal has
    /// a name the launch's own failure should carry.
    admission_refusal: Option<&'static str>,
    /// The runner's own `submit_result` definition for a `submit_tool` session
    /// (llm-runner §9.4). The catalog serves it beside the provider tools; the plugin
    /// answers its calls itself, so it never reaches the execute route.
    submit: Option<Value>,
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
impl Launch {
    pub(crate) fn held_calls(&self) -> Vec<cortexkit_role_llm_runner::run::HeldCall> {
        self.state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .native_tools
            .as_ref()
            .map(|lane| lane.held_calls())
            .unwrap_or_default()
    }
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
    /// Why the plugin's admission on this launch was refused, if it was refused for a
    /// named reason (today only [`BRIDGE_PROTOCOL_MISMATCH`]).
    pub fn admission_refusal(&self) -> Option<&'static str> {
        self.state
            .lock()
            .ok()
            .and_then(|state| state.admission_refusal)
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
    /// Names the host's private session folder and the plan's root: before the shim freezes
    /// OpenCode's own system text, it writes the root wherever that text names the folder.
    pub(crate) fn set_session_paths(
        &self,
        paths: thalamus_harness_opencode::runner::host_text::SessionPaths,
    ) {
        if let Ok(mut state) = self.state.lock() {
            state.session_paths = Some(paths);
        }
    }
    pub fn require_scope(&self, missing: bool) {
        if let Ok(mut state) = self.state.lock() {
            state.scope_missing = missing;
        }
    }
    /// Offers the runner's `submit_result` definition in this launch's catalog.
    pub(crate) fn set_submit(&self, submit: Option<Value>) {
        if let Ok(mut state) = self.state.lock() {
            state.submit = submit;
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
            state.gate.rebound();
        }
    }
}
struct State {
    runner: std::sync::RwLock<std::sync::Weak<crate::runner::Runner>>,
    launches: Mutex<BTreeMap<String, Arc<Mutex<LaunchState>>>>,
    health: Arc<Health>,
    observations: mpsc::Sender<(Runner, SessionHandle, Value)>,
    ui_routes: Arc<crate::mc_ui::route::Routes>,
    ui_workers: Option<Arc<crate::mc_ui::Workers>>,
    shim: Arc<shim::Shim>,
    shim_v4: Arc<shim_v4::Transport>,
}
pub struct Bridge {
    pub url: String,
    state: Arc<State>,
    stop: Option<oneshot::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}
impl Bridge {
    /// Stop admitting window work and wait for admitted ingests before sealing runs.
    pub async fn drain(&self) {
        self.state.shim_v4.drain().await;
    }

    /// Attach both managed-session lanes together: the system hook and the async window
    /// transport must address the same runner, including after a runner is reopened.
    pub(crate) fn set_runner(&self, runner: &Arc<crate::runner::Runner>) {
        *self.state.runner.write().unwrap_or_else(|p| p.into_inner()) = Arc::downgrade(runner);
        self.set_window_ingest(Arc::new(Arc::downgrade(runner)));
        self.set_step_hook(Arc::new(crate::runner::compaction::Steps(Arc::downgrade(
            runner,
        ))));
    }
    pub fn set_window_ingest(&self, ingest: Arc<dyn shim_v4::WindowIngest>) {
        self.state.shim_v4.set_ingest(ingest);
    }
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
    /// Serve on the test's runtime so its paused clock controls connection and
    /// handler deadlines together, rather than only the HTTP client's timers.
    #[cfg(test)]
    pub(crate) fn on_test_runtime(
        health: Arc<Health>,
        store: Option<Arc<cortexkit_store::SqliteStore>>,
    ) -> Result<Self, Error> {
        let routes = crate::mc_ui::route::Routes::configured(
            &crate::mc_ui::route::Config::default(),
            false,
        )?;
        Self::with_executor(
            health,
            routes,
            None,
            store,
            Some(tokio::runtime::Handle::current()),
        )
    }
    fn with_routes(
        health: Arc<Health>,
        ui_routes: Arc<crate::mc_ui::route::Routes>,
        ui: Option<Arc<crate::mc_ui::Workers>>,
        shim_store: Option<Arc<cortexkit_store::SqliteStore>>,
    ) -> Result<Self, Error> {
        Self::with_executor(health, ui_routes, ui, shim_store, None)
    }
    fn with_executor(
        health: Arc<Health>,
        ui_routes: Arc<crate::mc_ui::route::Routes>,
        ui: Option<Arc<crate::mc_ui::Workers>>,
        shim_store: Option<Arc<cortexkit_store::SqliteStore>>,
        executor: Option<tokio::runtime::Handle>,
    ) -> Result<Self, Error> {
        let listener = std::net::TcpListener::bind(("127.0.0.1", 0))?;
        listener.set_nonblocking(true)?;
        let url = format!("http://{}", listener.local_addr()?);
        let (observations, mut rx) = mpsc::channel::<(Runner, SessionHandle, Value)>(64);
        let state = Arc::new(State {
            runner: Default::default(),
            launches: Mutex::new(BTreeMap::new()),
            health,
            observations,
            ui_routes,
            ui_workers: ui,
            shim: Arc::new(shim::Shim::new(shim_store)),
            shim_v4: Arc::new(shim_v4::Transport::default()),
        });
        let (stop, stopped) = oneshot::channel();
        let shared = state.clone();
        let serve = async move {
            let Ok(listener) = tokio::net::TcpListener::from_std(listener) else {
                return;
            };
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
                // Native tools, UI routes and model steps use their own operation budgets.
                // A model step may wait for an updated compacted context, so the ordinary
                // two-second overall connection timeout must not cut it short. The header
                // read below still has its separate two-second timeout.
                    let native = state.launches.lock().ok().is_some_and(|launches| launches.values().any(|launch| launch.lock().ok().is_some_and(|s| s.native_tools.is_some() || s.ui_route.is_some() || s.runner_managed)));
                                     connections.spawn(async move {
                                        let service = service_fn(move |request| exchange(state.clone(), request));
                                         let mut builder = hyper::server::conn::http1::Builder::new();
                                         if native {
                                             builder.timer(hyper_util::rt::TokioTimer::new()).header_read_timeout(Duration::from_secs(2)).keep_alive(false);
                                         }
                                         let connection = builder.serve_connection(TokioIo::new(stream), service);
                                      // Request checks and body reads remain bounded in exchange.
                                      // Execution uses the selected tool's reply deadline and may take minutes.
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
        };
        let thread = if let Some(executor) = executor {
            executor.spawn(serve);
            None
        } else {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()?;
            Some(
                std::thread::Builder::new()
                    .name("harness-bridge".into())
                    .spawn(move || {
                        runtime.block_on(serve);
                    })?,
            )
        };
        Ok(Self {
            url,
            state,
            stop: Some(stop),
            thread,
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
            gate: tool_gate::GateState::new(),
            ..LaunchState::default()
        }));
        self.state
            .launches
            .lock()
            .map_err(|_| "bridge registry poisoned")?
            .insert(token.clone(), state.clone());
        Ok(Launch { state, token })
    }
    /// Route every runner-managed model step through the runner's step boundary.
    pub fn set_step_hook(&self, steps: Arc<dyn shim::StepHook>) {
        self.state.shim.set_steps(steps);
    }
    /// Whether runner-managed model steps go through a hook that enforces run limits.
    pub fn enforces_run_limits(&self) -> bool {
        self.state.shim.enforces_run_limits()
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
    if request.uri().path() == shim_v4::WATCH && request.method() == "GET" {
        let value = shim_v4::watch_query(request.uri().query().unwrap_or_default());
        return shim_v4::exchange(&state.shim_v4, &launch, shim_v4::WATCH, value)
            .await
            .map(BodyExt::boxed);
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
        Limited::new(request.into_body().take(), body_limit(&path)).collect(),
    )
    .await;
    let value: Value = match body {
        Ok(Ok(body)) => {
            let body = body.to_bytes();
            match serde_json::from_slice(&body) {
                Ok(value) => value,
                Err(_) => {
                    return response(StatusCode::BAD_REQUEST, json!({"error":"invalid_json"}))
                        .map(BodyExt::boxed)
                }
            }
        }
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
    if path.starts_with(shim_v4::PREFIX) {
        return shim_v4::exchange(&state.shim_v4, &launch, &path, value)
            .await
            .map(BodyExt::boxed);
    }
    if path == "/bridge/v2/routing" {
        return routing::exchange(&state, &launch, value)
            .await
            .map(BodyExt::boxed);
    }
    if path.starts_with("/bridge/v2/native-tools/") {
        return native_exchange(&state.shim_v4, &launch, &path, value)
            .await
            .map(BodyExt::boxed);
    }
    handle(&state, &launch, &path, value).map(BodyExt::boxed)
}

mod routing;
pub mod shim;
pub mod shim_v4;
pub mod tool_gate;
mod upload;

#[path = "bridge/ui.rs"]
mod ui;

/// What a native tool request may use once the launch has authorized it: the frozen
/// lane, the attached runner sink, and the runner session this launch serves.
struct NativeAdmission {
    lane: Arc<crate::native_tools::Lane>,
    sink: Option<(Runner, SessionHandle)>,
    runner_session: Option<String>,
}

/// The catalog of an active launch that offers the runner's `submit_result`: the
/// provider tools, when the session has any, and that definition after them. `None`
/// when the launch offers no `submit_result`, so the ordinary catalog answers.
fn submit_catalog(launch: &Mutex<LaunchState>) -> Option<Value> {
    let (lane, submit) = {
        let state = launch.lock().ok()?;
        if !state.active {
            return None;
        }
        (state.native_tools.clone(), state.submit.clone()?)
    };
    let mut catalog = lane
        .map(|lane| lane.catalog())
        .unwrap_or_else(crate::native_tools::empty_catalog);
    let mut tool = submit;
    tool["module_id"] = json!(crate::native_tools::RUNNER_TOOL_MODULE);
    tool["runner"] = json!(true);
    catalog["tools"].as_array_mut()?.push(tool);
    Some(catalog)
}

/// The launch's authorization for a native tool request, decided under one short hold
/// of the launch mutex. Execution calls it twice, before and after reading the runner's
/// lifetime facts, so each rule here is one predicate that covers both checks.
fn native_admission(
    launch: &Mutex<LaunchState>,
    path: &str,
    value: &Value,
) -> Result<NativeAdmission, Box<Response<Full<Bytes>>>> {
    let Ok(launch) = launch.lock() else {
        return Err(Box::new(response(
            StatusCode::SERVICE_UNAVAILABLE,
            json!({"error":"unavailable"}),
        )));
    };
    if !launch.active {
        return Err(Box::new(response(
            StatusCode::UNAUTHORIZED,
            json!({"error":"unauthorized"}),
        )));
    }
    if path != "/bridge/v2/native-tools/catalog"
        && (!launch.recorded || launch.session.as_deref() != value["session_id"].as_str())
    {
        return Err(Box::new(response(
            StatusCode::UNAUTHORIZED,
            json!({"error":"not_admitted"}),
        )));
    }
    let Some(lane) = launch.native_tools.clone() else {
        if launch.scope_missing && path == "/bridge/v2/native-tools/execute" {
            return Err(Box::new(response(
                StatusCode::OK,
                json!({"protocol_version":2,"request_id":value["request_id"],"result":{"outcome":"session_scope_missing"}}),
            )));
        }
        return Err(Box::new(response(
            StatusCode::NOT_FOUND,
            json!({"error":"lane_disabled"}),
        )));
    };
    Ok(NativeAdmission {
        lane,
        sink: launch.sink.clone(),
        runner_session: launch.runner_session_ref.clone(),
    })
}

async fn native_exchange(
    transport: &shim_v4::Transport,
    launch: &Mutex<LaunchState>,
    path: &str,
    value: Value,
) -> Response<Full<Bytes>> {
    if value["protocol_version"] != PROTOCOL_VERSION || !uuid(&value["request_id"]) {
        return response(StatusCode::BAD_REQUEST, json!({"error":"invalid_request"}));
    }
    if path == "/bridge/v2/native-tools/catalog" {
        if let Some(catalog) = submit_catalog(launch) {
            return response(
                StatusCode::OK,
                json!({"protocol_version":2,"request_id":value["request_id"],"catalog":catalog}),
            );
        }
    }
    let admitted = match native_admission(launch, path, &value) {
        Ok(admitted) => admitted,
        Err(refused) => return *refused,
    };
    let lane = admitted.lane.clone();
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
            if admitted.sink.is_none() {
                return response(
                    StatusCode::CONFLICT,
                    json!({"error":"session_not_attached"}),
                );
            }
            let admitted = match admitted.runner_session.as_deref() {
                // A launch without a runner session has no runner lifetime to check.
                None => admitted,
                Some(session_ref) => {
                    // The plugin decided this call from a pushed record that may be
                    // stale, so the runner's committed lifetime is read here: an ended
                    // or retired session never reaches its provider. The read holds
                    // only the store's connection, never the launch mutex, and both are
                    // released before the tool runs. A lifetime the runner cannot read
                    // refuses the call.
                    let native = value["session_id"].as_str().expect("admitted session");
                    let lifetime = transport.lifetime(session_ref);
                    let serving = lifetime
                        .as_ref()
                        .map(|lifetime| tool_gate::Serving::of(lifetime.as_ref(), native))
                        .unwrap_or(tool_gate::Serving::Unbound);
                    if serving != tool_gate::Serving::Live {
                        return response(
                            StatusCode::UNAUTHORIZED,
                            json!({"error":"session_not_served"}),
                        );
                    }
                    // A tool the owner's pending plan drops is refused even while the
                    // host, after a failed restart, still registers it.
                    let tool = value["tool"].as_str().expect("validated tool");
                    if lifetime.as_ref().is_ok_and(|lifetime| {
                        lifetime
                            .as_ref()
                            .is_some_and(|lifetime| lifetime.withheld.iter().any(|t| t == tool))
                    }) {
                        reply["result"] =
                            serde_json::to_value(crate::native_tools::Outcome::ProviderError {
                                code: "tool_not_selected".into(),
                                message: "the session's pending plan no longer offers this tool"
                                    .into(),
                                detail: Value::Null,
                            })
                            .expect("typed outcome");
                        return response(StatusCode::OK, reply);
                    }
                    // Take the lane and sink the launch holds now, after the lifetime
                    // read, so a revocation or rebind that landed during it is honoured.
                    match native_admission(launch, path, &value) {
                        Ok(current) => current,
                        Err(refused) => return *refused,
                    }
                }
            };
            let Some((runner, session)) = admitted.sink else {
                return response(
                    StatusCode::CONFLICT,
                    json!({"error":"session_not_attached"}),
                );
            };
            let call_key = value["call_id"].as_str().expect("validated id");
            let record = |module: &str, pin: &str| {
                admitted
                    .runner_session
                    .as_deref()
                    .map_or(Ok(()), |reference| {
                        transport
                            .record_call_dispatch(reference, call_key, module, pin)
                            .map_err(|_| ())
                    })
            };
            let outcome = admitted
                .lane
                .execute_identified(
                    runner,
                    session,
                    value["tool"].as_str().expect("validated tool"),
                    crate::native_tools::CallIdentity {
                        tool_call_id: value["tool_call_id"].as_str().unwrap_or(call_key),
                        call_key,
                        record: Some(&record),
                    },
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
    if path == "/bridge/v2/admit"
        && value["protocol_version"] != PROTOCOL_VERSION
        && uuid(&value["request_id"])
        && valid_id(&value["session_id"])
    {
        // A plugin built for another bridge protocol cannot read this module's replies,
        // so it is refused by name here and on the launch, never left to fail later.
        tracing::warn!(target: "bridge", reason = BRIDGE_PROTOCOL_MISMATCH,
            declared = %value["protocol_version"], expected = PROTOCOL_VERSION,
            "plugin admission refused: bridge protocol version differs from this module's");
        if let Ok(mut launch) = launch.lock() {
            if launch.active {
                launch.admission_refusal = Some(BRIDGE_PROTOCOL_MISMATCH);
            }
        }
        return response(
            StatusCode::BAD_REQUEST,
            json!({"error":BRIDGE_PROTOCOL_MISMATCH,"expected_protocols":bridge_protocols()}),
        );
    }
    if value["protocol_version"] != PROTOCOL_VERSION
        || !uuid(&value["request_id"])
        || !valid_id(&value["session_id"])
    {
        return invalid();
    }
    let mut reply = json!({"protocol_version":PROTOCOL_VERSION,"request_id":value["request_id"]});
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
            let capabilities = crate::lanes::capabilities(launch.native_tools.is_some());
            let protocols = bridge_protocols();
            if value["bridge_protocols"] != protocols {
                tracing::warn!(target: "bridge", reason = BRIDGE_PROTOCOL_MISMATCH,
                    declared = %value["bridge_protocols"], expected = %protocols,
                    "plugin admission refused: bridge protocol versions differ from this module's");
                launch.admission_refusal = Some(BRIDGE_PROTOCOL_MISMATCH);
                reply["decision"] = json!("deny");
                reply["reason"] = json!(BRIDGE_PROTOCOL_MISMATCH);
                reply["expected_protocols"] = protocols;
            } else if value["plugin_version"] != "0.1.0"
                || value["opencode_version"] != crate::lanes::VERSION
                || value["capabilities"] != capabilities
            {
                reply["decision"] = json!("deny");
                reply["reason"] = json!("unsupported_capabilities_or_version");
            } else {
                launch.session = Some(session.to_owned());
                launch.admission_refusal = None;
                if launch.runner_managed {
                    reply["runner_managed"] = json!(true);
                }
                launch.recorded = true;
                launch.gate.rebound();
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
        "/bridge/v2/observe" => {
            if !launch.recorded || launch.session.as_deref() != Some(session) {
                return response(StatusCode::UNAUTHORIZED, json!({"error":"not_admitted"}));
            }
            let Some(sequence) = value["sequence"].as_u64().filter(|s| *s > 0) else {
                return invalid();
            };
            if !value["hook"]
                .as_str()
                .is_some_and(|hook| crate::lanes::OBSERVE_HOOKS.contains(&hook))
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
        Some("experimental.chat.messages.transform") => {
            payload["message_ids"].as_array().is_some_and(|ids| {
                !ids.is_empty()
                    && ids.iter().all(valid_id)
                    && payload["message_count"].as_u64() == Some(ids.len() as u64)
            })
        }
        Some("tool.execute.before") => {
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
            "plugin_version":"0.1.0","bridge_protocols":bridge_protocols(),"opencode_version":"1.18.35","capabilities":{"model_send_gate":true,"tool_gate":true,"observe_hooks":["event","chat.message","tool.execute.after"],"native_tools":false}})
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
    async fn a_plugin_speaking_other_bridge_protocols_is_refused_by_name_at_admission() {
        let bridge = Bridge::start(Arc::new(Health::default())).unwrap();
        let launch = bridge.launch().unwrap();
        let mut newer_window = admit("ses_one");
        newer_window["bridge_protocols"]["window"] = json!(5);
        let mut undeclared = admit("ses_one");
        undeclared
            .as_object_mut()
            .unwrap()
            .remove("bridge_protocols");
        for body in [newer_window, undeclared] {
            let (status, reply) = post(&bridge.url, &launch.token, "/bridge/v2/admit", body).await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(reply["decision"], "deny", "{reply}");
            assert_eq!(reply["reason"], BRIDGE_PROTOCOL_MISMATCH, "{reply}");
            assert_eq!(reply["expected_protocols"], bridge_protocols());
            assert!(!launch.admitted(&NativeSessionId("ses_one".into())));
            assert_eq!(launch.admission_refusal(), Some(BRIDGE_PROTOCOL_MISMATCH));
        }
        // An admission envelope of another bridge version is named too, not just invalid.
        let mut older_bridge = admit("ses_one");
        older_bridge["protocol_version"] = json!(1);
        let (status, reply) =
            post(&bridge.url, &launch.token, "/bridge/v2/admit", older_bridge).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(reply["error"], BRIDGE_PROTOCOL_MISMATCH, "{reply}");
        assert!(!launch.admitted(&NativeSessionId("ses_one".into())));
        // The plugin that matches is admitted and clears the refusal.
        let (_, reply) = post(
            &bridge.url,
            &launch.token,
            "/bridge/v2/admit",
            admit("ses_one"),
        )
        .await;
        assert_eq!(reply["decision"], "allow", "{reply}");
        assert_eq!(launch.admission_refusal(), None);
    }
    /// The plugin shipped beside this module declares exactly the versions it expects;
    /// a bump on one side alone fails here, before either ships.
    #[test]
    fn the_shipped_plugin_declares_this_modules_bridge_protocols() {
        let output = std::process::Command::new("node")
            .current_dir(std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../.."))
            .args([
                "--input-type=module",
                "-e",
                "import { BRIDGE_PROTOCOLS } from './opencode-plugin/thalamus/transport.mjs'; \
                 process.stdout.write(JSON.stringify(BRIDGE_PROTOCOLS));",
            ])
            .output()
            .expect("node runs the plugin's transport module");
        assert!(output.status.success(), "{output:?}");
        let declared: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(declared, bridge_protocols());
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
    fn body(version: &str) -> Value {
        json!({"protocol_version":2,"request_id":"00000000-0000-4000-8000-000000000001","session_id":"session_one","plugin_version":"0.1.0","bridge_protocols":bridge_protocols(),"capabilities":crate::lanes::capabilities(false),"opencode_version":version})
    }
    #[tokio::test]
    async fn admission_version_and_observe_hooks_are_exact() {
        let bridge = Bridge::start(Arc::new(Health::default())).unwrap();
        let launch = bridge.launch().unwrap();
        // Another OpenCode release is refused before the pinned one is admitted.
        assert_eq!(
            post(
                &bridge.url,
                &launch.token,
                "/bridge/v2/admit",
                body("2.0.26")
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
                body(crate::lanes::VERSION)
            )
            .await
            .1["decision"],
            "allow"
        );
        for hook in crate::lanes::OBSERVE_HOOKS {
            assert_eq!(post(&bridge.url,&launch.token,"/bridge/v2/observe",json!({"protocol_version":2,"request_id":"00000000-0000-4000-8000-000000000003","session_id":"session_one","sequence":1,"hook":hook,"payload":{"event":{}}})).await.1["accepted"],true);
        }
    }
}
