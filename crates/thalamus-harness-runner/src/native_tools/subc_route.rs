//! Replies settle the request with the matching correlation ID; Push notifications
//! arrive independently. Dropping a waiting caller sends Cancel to the owner,
//! because abandoning a local future alone would leave its command running.
use super::*;
use cortexkit_role_tool_provider::{
    CALL_KEEPALIVE_CAPABILITY, CALL_YIELD_V1, HELD_RELEASE_V1, HELD_REPLY_V1,
    TOOL_RESULT_V1_CAPABILITY,
};
use std::{path::Path, sync::atomic::Ordering};
use subc_client_rs::{CatalogEntry, CatalogState};
use subc_protocol::{BindIdentity, ErrorBody, RouteTarget};
use tokio::time::timeout;

pub(super) async fn modules(provider: &SubcProvider) -> Result<Vec<String>, Outcome> {
    provider_modules(&provider.catalog().await?)
}

pub(super) async fn system_text_default_modules(
    provider: &SubcProvider,
) -> Result<Vec<String>, Outcome> {
    system_text_default_providers(&provider.catalog().await?)
}

pub(super) async fn modules_providing(
    provider: &SubcProvider,
    capability: &str,
) -> Result<Vec<String>, Outcome> {
    providers_of(&provider.catalog().await?, capability)
}

/// The catalog's modules that list `capability` in `capabilities.provides`.
pub(super) fn providers_of(catalog: &Value, capability: &str) -> Result<Vec<String>, Outcome> {
    let rows = catalog["modules"]
        .as_array()
        .ok_or_else(Outcome::unavailable)?;
    Ok(rows
        .iter()
        .filter(|row| advertises(row, capability))
        .filter_map(|row| row["module_id"].as_str().map(str::to_owned))
        .collect())
}

pub(crate) fn advertises(row: &Value, capability: &str) -> bool {
    row["capabilities"]["provides"]
        .as_array()
        .is_some_and(|provides| provides.iter().any(|token| token == capability))
}

pub(super) async fn execution_modes(
    provider: &SubcProvider,
) -> Result<Vec<(String, String, subc_protocol::manifest::ExecutionMode)>, Outcome> {
    Ok(declared_execution_modes(&provider.catalog().await?))
}

pub(crate) type CatalogSnapshot = Option<Result<Value, Outcome>>;

pub(super) fn kept_catalog(modules: Vec<CatalogEntry>) -> Value {
    // Newer daemons also list installed modules that aren't running; older ones omit
    // state and list only running modules. A module that is starting or restarting (its
    // drain during a restart or a replacement) is still present: dropping it would make
    // its tools and roles look gone for the seconds of every restart.
    project_catalog(modules.into_iter().filter(present))
}

fn present(module: &CatalogEntry) -> bool {
    matches!(
        &module.state,
        None | Some(CatalogState::Running | CatalogState::Starting | CatalogState::Restarting)
    )
}

/// The part of the daemon catalog the module reads: each module's id, the capabilities it
/// provides, its spawn identity, its role names, and tool names and execution modes.
/// Everything else in an entry, tool schemas above all, is dropped before the snapshot is
/// cached, so the cache holds a few kilobytes instead of every provider's parsed schemas.
/// Each entry is converted on its own, so only one module's schemas are parsed at a time.
pub(super) fn project_catalog(modules: impl IntoIterator<Item = impl serde::Serialize>) -> Value {
    let kept: Vec<Value> = modules
        .into_iter()
        .filter_map(|module| serde_json::to_value(module).ok())
        .map(|module| {
            let roles: Option<Vec<Value>> = module["roles"].as_array().map(|roles| {
                roles
                    .iter()
                    .map(|role| {
                        let tools: Vec<Value> = role["tools"]
                            .as_array()
                            .into_iter()
                            .flatten()
                            .map(|tool| {
                                json!({"name": tool["name"], "execution_mode": tool["execution_mode"]})
                            })
                            .collect();
                        json!({"role": role["role"], "tools": tools})
                    })
                    .collect()
            });
            // A module without a roles list keeps none, so `provider_modules` still
            // refuses such a catalog as it did on the whole entry.
            json!({
                "module_id": module["module_id"],
                "incarnation": module["incarnation"],
                "spawn": module["spawn"],
                "capabilities": {"provides": module["capabilities"]["provides"]},
                "roles": roles,
            })
        })
        .collect();
    json!({"modules": kept})
}

#[derive(Default)]
pub struct CatalogCache {
    watched: Mutex<Option<CatalogWatch>>,
}

struct CatalogWatch {
    generation: u64,
    watched: watch::Receiver<CatalogSnapshot>,
    late_results: HashMap<String, WatchedDeclaration>,
}

struct WatchedDeclaration {
    identity: Option<(String, u64)>,
    declaration: Arc<LateResultsDeclaration>,
}

impl CatalogWatch {
    fn new(generation: u64, watched: watch::Receiver<CatalogSnapshot>) -> Self {
        Self {
            generation,
            watched,
            late_results: HashMap::new(),
        }
    }
}

pub(crate) fn spawn_identity(row: &Value) -> Option<(&str, u64)> {
    Some((row["incarnation"].as_str()?, row["spawn"].as_u64()?))
}

impl CatalogCache {
    fn keepalive(&self, generation: u64, module_id: &str) -> bool {
        self.provides(generation, module_id, CALL_KEEPALIVE_CAPABILITY) == Some(true)
    }

    /// Whether the module declares `capability`, or `None` while the daemon's list of
    /// modules isn't here.
    fn provides(&self, generation: u64, module_id: &str, capability: &str) -> Option<bool> {
        let slot = self.watched.try_lock().ok()?;
        let watch = slot.as_ref().filter(|watch| {
            watch.generation == generation && watch.watched.has_changed().is_ok()
        })?;
        let snapshot = watch.watched.borrow();
        let Some(Ok(catalog)) = snapshot.as_ref() else {
            return None;
        };
        Some(catalog["modules"].as_array().is_some_and(|rows| {
            rows.iter()
                .any(|row| row["module_id"] == module_id && advertises(row, capability))
        }))
    }

    pub(super) fn tool_provider_listed(&self, generation: u64, module_id: &str) -> Option<bool> {
        // An idle feed must not wait for discovery or use a listing from a closed watch.
        let slot = self.watched.try_lock().ok()?;
        let watch = slot.as_ref()?;
        if watch.generation != generation || watch.watched.has_changed().is_err() {
            return None;
        }
        let snapshot = watch.watched.borrow();
        let catalog = snapshot.as_ref()?.as_ref().ok()?;
        let modules = provider_modules(catalog).ok()?;
        Some(modules.iter().any(|id| id == module_id))
    }

    pub(super) fn late_results_declaration(
        &self,
        generation: u64,
        module: &str,
    ) -> Option<Arc<LateResultsDeclaration>> {
        let mut slot = self.watched.try_lock().ok()?;
        let watch = slot.as_mut()?;
        let changed = watch.watched.has_changed().ok()?;
        if watch.generation != generation {
            return None;
        }
        let snapshot = if changed {
            watch.watched.borrow_and_update()
        } else {
            watch.watched.borrow()
        };
        let rows = snapshot.as_ref()?.as_ref().ok()?["modules"].as_array()?;
        if changed {
            // Without a spawn identity, even an identical listing could hide a restart.
            watch.late_results.retain(|module, entry| {
                entry.identity.as_ref().is_some_and(|(incarnation, spawn)| {
                    rows.iter().any(|row| {
                        row["module_id"] == module.as_str()
                            && spawn_identity(row) == Some((incarnation.as_str(), *spawn))
                    })
                })
            });
        }
        let row = rows.iter().find(|row| row["module_id"] == module)?;
        let identity = spawn_identity(row).map(|(incarnation, spawn)| (incarnation.into(), spawn));
        let entry = watch
            .late_results
            .entry(module.into())
            .or_insert_with(|| WatchedDeclaration {
                identity: identity.clone(),
                declaration: Arc::default(),
            });
        if entry.identity != identity {
            *entry = WatchedDeclaration {
                identity,
                declaration: Arc::default(),
            };
        }
        Some(entry.declaration.clone())
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub(super) fn watch_for_test(&self) -> watch::Sender<CatalogSnapshot> {
        let (updated, watched) = watch::channel(None);
        *self.watched.try_lock().unwrap() = Some(CatalogWatch::new(0, watched));
        updated
    }

    pub async fn read(&self, connection: &Path) -> Result<Value, Outcome> {
        self.read_generation(connection, 0).await
    }

    pub(super) async fn read_generation(
        &self,
        connection: &Path,
        generation: u64,
    ) -> Result<Value, Outcome> {
        timeout(Duration::from_millis(DISCOVERY_MS), async {
            let mut watched = self.watch_generation(connection, generation).await?;
            loop {
                if let Some(answer) = watched.borrow().clone() {
                    return answer;
                }
                watched
                    .changed()
                    .await
                    .map_err(|_| Outcome::unavailable())?;
            }
        })
        .await
        .map_err(|_| Outcome::unavailable())?
    }

    pub(crate) async fn watch_generation(
        &self,
        connection: &Path,
        generation: u64,
    ) -> Result<watch::Receiver<CatalogSnapshot>, Outcome> {
        timeout(Duration::from_millis(DISCOVERY_MS), async {
            let mut slot = self.watched.lock().await;
            if slot.as_ref().is_none_or(|watch| {
                watch.generation != generation || watch.watched.has_changed().is_err()
            }) {
                let consumer =
                    subc_client_rs::SubcConsumer::connect(connection, Default::default())
                        .await
                        .map_err(|_| Outcome::unavailable())?;
                let mut subscription = consumer.catalog_watch().await.map_err(call_failure)?;
                let (updated, watched) = watch::channel(None);
                tokio::spawn(async move {
                    loop {
                        let push = tokio::select! {
                            _ = updated.closed() => break,
                            push = subscription.next() => push,
                        };
                        match push {
                            Ok(Some(_)) => {
                                // The watch's first push covers the initial generation.
                                // Subsequent reads happen only when the daemon pushes again.
                                let answer = consumer
                                    .catalog_list()
                                    .await
                                    .map_err(call_failure)
                                    .map(|catalog| kept_catalog(catalog.modules));
                                let failed = answer.is_err();
                                updated.send_replace(Some(answer));
                                if failed {
                                    break;
                                }
                            }
                            _ => break,
                        }
                    }
                    consumer.close().await;
                });
                *slot = Some(CatalogWatch::new(generation, watched));
            }
            Ok(slot
                .as_ref()
                .expect("catalog watch installed")
                .watched
                .clone())
        })
        .await
        .map_err(|_| Outcome::unavailable())?
    }
}

/// The catalog's modules that list `system-text-default/v1` in `capabilities.provides`.
pub(super) fn system_text_default_providers(catalog: &Value) -> Result<Vec<String>, Outcome> {
    let rows = catalog["modules"]
        .as_array()
        .ok_or_else(Outcome::unavailable)?;
    Ok(rows
        .iter()
        .filter(|row| {
            row["capabilities"]["provides"]
                .as_array()
                .is_some_and(|provides| {
                    provides.iter().any(|token| {
                        token == cortexkit_role_llm_runner::SYSTEM_TEXT_DEFAULT_PROVIDER_CAPABILITY
                    })
                })
        })
        .filter_map(|row| row["module_id"].as_str().map(str::to_owned))
        .collect())
}

/// Each tool's execution mode as its module's `tool_provider` role declares it in the
/// catalog: `(module id, tool name, mode)`. A tool whose mode doesn't decode is left out,
/// so it counts as mutating.
pub(super) fn declared_execution_modes(
    catalog: &Value,
) -> Vec<(String, String, subc_protocol::manifest::ExecutionMode)> {
    let mut modes = Vec::new();
    for row in catalog["modules"].as_array().into_iter().flatten() {
        let Some(module) = row["module_id"].as_str() else {
            continue;
        };
        for role in row["roles"].as_array().into_iter().flatten() {
            if role["role"] != "tool_provider" {
                continue;
            }
            for tool in role["tools"].as_array().into_iter().flatten() {
                let (Some(name), Ok(mode)) = (
                    tool["name"].as_str(),
                    serde_json::from_value(tool["execution_mode"].clone()),
                ) else {
                    continue;
                };
                modes.push((module.to_owned(), name.to_owned(), mode));
            }
        }
    }
    modes
}

pub(super) fn provider_modules(catalog: &Value) -> Result<Vec<String>, Outcome> {
    let rows = catalog["modules"]
        .as_array()
        .ok_or_else(Outcome::unavailable)?;
    let mut modules = Vec::new();
    for row in rows {
        let roles = row["roles"].as_array().ok_or_else(Outcome::unavailable)?;
        if roles.iter().any(|role| role["role"] == "tool_provider") {
            modules.push(
                row["module_id"]
                    .as_str()
                    .ok_or_else(Outcome::unavailable)?
                    .to_owned(),
            );
        }
    }
    Ok(modules)
}

struct Transport {
    module_id: String,
    scope_epoch: u64,
    consumer: Arc<subc_client_rs::SubcConsumer>,
    handle: subc_client_rs::RouteHandle,
    closed: Arc<std::sync::atomic::AtomicBool>,
    /// Requests on this route that haven't settled yet ([`InFlight`]).
    in_flight: Arc<std::sync::atomic::AtomicUsize>,
    tool_result_v1: bool,
    harness_display: bool,
    call_keepalive: bool,
    questions: Option<super::questions::RouteQuestions>,
}

/// Counts one request on a route while it waits for its answer. A route's connection
/// closes once the route has ended and no request on it is still settling: closing it
/// earlier would settle such a request as a lost connection rather than with the
/// route's own end. Whichever comes last, the route's end or the last request
/// settling, closes it.
struct InFlight {
    consumer: Arc<subc_client_rs::SubcConsumer>,
    closed: Arc<std::sync::atomic::AtomicBool>,
    in_flight: Arc<std::sync::atomic::AtomicUsize>,
}
impl InFlight {
    fn start(transport: &Transport) -> Self {
        transport.in_flight.fetch_add(1, Ordering::SeqCst);
        Self {
            consumer: transport.consumer.clone(),
            closed: transport.closed.clone(),
            in_flight: transport.in_flight.clone(),
        }
    }
}
impl Drop for InFlight {
    fn drop(&mut self) {
        if self.in_flight.fetch_sub(1, Ordering::SeqCst) == 1 && self.closed.load(Ordering::SeqCst)
        {
            close_connection(self.consumer.clone());
        }
    }
}

/// Close a route's connection without waiting, on the current Tokio runtime. Outside a
/// runtime it does nothing; the connection then closes when its last holder drops it.
/// Closing twice is harmless.
fn close_connection(consumer: Arc<subc_client_rs::SubcConsumer>) {
    if let Ok(runtime) = tokio::runtime::Handle::try_current() {
        runtime.spawn(async move { consumer.close().await });
    }
}

struct CancelOnDrop(Option<oneshot::Sender<()>>);
impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if let Some(cancel) = self.0.take() {
            let _ = cancel.send(());
        }
    }
}

#[async_trait]
impl Route for Transport {
    fn scope_epoch(&self) -> Option<u64> {
        Some(self.scope_epoch)
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }
    async fn request(&self, body: Value, budget: Duration) -> Result<Value, Outcome> {
        self.request_body(body, budget, false, &mut Failure::default())
            .await
    }
    async fn request_tool(&self, body: Value, budget: Duration) -> Result<Value, Outcome> {
        self.request_body(body, budget, true, &mut Failure::default())
            .await
    }
    fn declares_tool_result_v1(&self) -> bool {
        self.tool_result_v1
    }
    fn call_keepalive(&self) -> bool {
        self.call_keepalive
    }
    fn pauses_reply_clock(&self) -> bool {
        self.questions.is_some()
    }
    async fn request_model_tool(
        &self,
        body: Value,
        budget: Duration,
    ) -> Result<super::ProviderReply, super::ToolFailure> {
        let mut failure = Failure::default();
        self.request_body(body, budget, true, &mut failure)
            .await
            .map(|body| super::ProviderReply::from_route(body, self.harness_display))
            .map_err(|outcome| {
                let lost = if failure.provider_refusal {
                    super::ToolFailure::refused(outcome)
                } else {
                    outcome.into()
                };
                lost.unsent(failure.unsent)
            })
    }
    async fn close(&self) {
        self.closed.store(true, Ordering::Release);
        let _ = self
            .consumer
            .close_handle(&self.handle, Default::default())
            .await;
        self.consumer.close().await;
    }
}

/// What a failed request's outcome alone doesn't say about it.
#[derive(Default)]
struct Failure {
    provider_refusal: bool,
    /// The route was gone before the request was written ([`route_was_gone`]).
    unsent: bool,
}

/// Whether `error` proves that a request was never written because its route had already
/// ended. The SDK reports a request the writer took, and whose reply was then lost, as an
/// unknown outcome instead. A request refused for itself, such as one too large to send, is
/// unsent too, but a new route would refuse it again, so it doesn't count here.
fn route_was_gone(error: &subc_client_rs::CallError, closed: bool) -> bool {
    match error {
        subc_client_rs::CallError::StaleRouteHandle(_) => true,
        error => {
            error.never_forwarded() == Some(true) && (closed || error.close_reason().is_some())
        }
    }
}

impl Transport {
    async fn request_body(
        &self,
        mut body: Value,
        budget: Duration,
        tool: bool,
        failure: &mut Failure,
    ) -> Result<Value, Outcome> {
        if self.is_closed() {
            failure.unsent = true;
            return Err(Outcome::unavailable_for(&self.module_id));
        }
        let _in_flight = InFlight::start(self);
        let (cancelled, cancellation) = oneshot::channel();
        let mut cancel_on_drop = CancelOnDrop(Some(cancelled));
        let consumer = self.consumer.clone();
        let handle = self.handle;
        let running = match (&self.questions, body["call_key"].as_str()) {
            (Some(route), Some(key)) if tool => Some(route.start(key)?),
            (Some(_), None) if tool => return Err(Outcome::unavailable()),
            _ => None,
        };
        if let Some(rules) = running.as_ref().and_then(|_| {
            let route = self.questions.as_ref()?;
            route.read_rules(body["call_key"].as_str()?)
        }) {
            body["read_rules"] = rules;
        }
        let question_clock = running.as_ref().map(|running| running.call.clone());
        let body = serde_json::to_vec(&body).map_err(|_| Outcome::unavailable())?;
        let (answer, waiting) = oneshot::channel();
        let progress = tool && self.call_keepalive;
        tokio::spawn(async move {
            // The caller enforces the hard deadline. Keep the request
            // registered long enough to send CANCEL when the deadline expires.
            let options = subc_client_rs::CallOptions {
                // Personal calls enforce their real clocks below. The SDK's last-resort
                // limit must leave room for several questions, each open up to 24 hours.
                timeout: if question_clock.is_some() {
                    budget + Duration::from_secs(365 * 24 * 60 * 60)
                } else if tool {
                    budget + Duration::from_secs(2)
                } else {
                    budget
                },
                ..Default::default()
            };
            if let Some(clock) = question_clock {
                let (cancel, frames, reply) =
                    consumer.request_cancellable_with_progress(&handle, body, false, options);
                tokio::pin!(reply);
                let received = tokio::select! {
                    biased;
                    result = &mut reply => Some(result),
                    _ = cancellation => None,
                    _ = super::questions::timed_out(&clock, budget, progress.then_some(frames)) => None,
                };
                let stop = received.is_none();
                let _ = answer
                    .send(received.map(|result| result.map(subc_client_rs::CallReply::into_body)));
                if stop {
                    let _ = timeout(Duration::from_secs(2), cancel.cancel()).await;
                }
                return;
            }
            if progress {
                let (cancel, frames, reply) =
                    consumer.request_cancellable_with_progress(&handle, body, false, options);
                tokio::pin!(reply);
                let received = tokio::select! {
                    biased;
                    result = &mut reply => Some(result),
                    _ = progress::silence(frames) => None,
                    _ = cancellation => None,
                };
                let stop = received.is_none();
                let _ = answer
                    .send(received.map(|result| result.map(subc_client_rs::CallReply::into_body)));
                if stop {
                    let _ = timeout(Duration::from_secs(2), cancel.cancel()).await;
                }
                return;
            }
            let (cancel, reply) = consumer.request_cancellable(&handle, body, options);
            tokio::pin!(reply);
            tokio::select! {
                result = &mut reply => {
                    let deadline = result.as_ref().err().is_some_and(|error| error.outcome_cause() == Some(subc_client_rs::consumer::OutcomeUnknownCause::Deadline));
                    let _ = answer.send(Some(result));
                    if deadline {
                        cancel.cancel().await;
                    }
                }
                _ = cancellation => { cancel.cancel().await; }
            }
        });
        let result = waiting.await.map_err(|_| {
            if tool {
                Outcome::unknown(
                    "provider_route_closed",
                    json!({"cause": "reply_channel_closed"}),
                )
            } else {
                Outcome::unavailable()
            }
        })?;
        cancel_on_drop.0.take();
        let Some(result) = result else {
            return Err(Outcome::unknown(
                "deadline_exceeded",
                json!({"cause":"deadline"}),
            ));
        };
        if result.as_ref().err().is_some_and(|error| {
            error.outcome_cause() == Some(subc_client_rs::consumer::OutcomeUnknownCause::RouteEnded)
        }) {
            self.closed.store(true, Ordering::Release);
        }
        let bytes = result
            .map_err(|error| {
                failure.provider_refusal = matches!(&error, subc_client_rs::CallError::Module(_))
                    && error.route_open_refusal().is_none()
                    && error.never_forwarded() != Some(true);
                failure.unsent = route_was_gone(&error, self.is_closed());
                call_failure(error)
            })
            .map_err(|outcome| match outcome {
                Outcome::DeadlineExceeded if tool => {
                    Outcome::unknown("deadline_exceeded", json!({"cause": "deadline"}))
                }
                other => other,
            })?;
        serde_json::from_slice(&bytes).map_err(|_| {
            if tool {
                Outcome::unknown(
                    "invalid_provider_reply",
                    json!({"cause": "undecodable_reply"}),
                )
            } else {
                Outcome::unavailable()
            }
        })
    }
}

fn call_failure(error: subc_client_rs::CallError) -> Outcome {
    if matches!(error.not_sent_cause(), Some(subc_client_rs::consumer::NotSentCause::DaemonRefusedBeforeForward { code }) if code == "module_reloading")
        && error.never_forwarded() == Some(true)
    {
        return Outcome::ProviderError {
            code: "module_reloading".into(),
            message: "the daemon refused the tool request before forwarding it".into(),
            detail: Value::Null,
        };
    }
    if error.outcome_cause() == Some(subc_client_rs::consumer::OutcomeUnknownCause::Deadline) {
        return Outcome::DeadlineExceeded;
    }
    if let Some(body) = error.route_open_refusal() {
        return provider_error(body);
    }
    match error {
        subc_client_rs::CallError::Module(body) => provider_error(&body),
        // GOODBYE, not an advisory route.closed JSON push, retires the SDK route.
        // Keep its typed error code; an unlabelled end still means unknown outcome,
        // never permission to retry an in-flight tool call.
        subc_client_rs::CallError::OutcomeUnknown(_) => Outcome::unknown_with_route_end(
            error.code().unwrap_or("provider_route_closed"),
            json!({"cause": if error.outcome_cause() == Some(subc_client_rs::consumer::OutcomeUnknownCause::RouteEnded) {
                "route_closed"
            } else {
                "transport"
            }}),
            error.close_reason().cloned(),
        ),
        _ => Outcome::unavailable(),
    }
}
fn provider_error(body: &ErrorBody) -> Outcome {
    Outcome::ProviderError {
        code: body.code.clone(),
        message: body.message.clone(),
        detail: body.detail.clone().unwrap_or(Value::Null),
    }
}

pub(super) const SESSION_CAPABILITIES: &[&str] =
    &[TOOL_RESULT_V1_CAPABILITY, HELD_REPLY_V1, CALL_YIELD_V1];
/// A session's call route to a provider whose frozen catalog declares `reply_custody`
/// (tool-provider §7.1) opts into it at bind, beside the session route's other opt-ins.
pub(super) const CUSTODY_CAPABILITIES: &[&str] = &[
    TOOL_RESULT_V1_CAPABILITY,
    HELD_REPLY_V1,
    CALL_YIELD_V1,
    cortexkit_role_tool_provider::reply_custody::CAPABILITY,
];
/// A route that asks a provider to let a held call go. Ordinary call routes don't opt in, so
/// what they declare stays as providers know it.
pub(super) const RELEASE_CAPABILITIES: &[&str] = &[
    TOOL_RESULT_V1_CAPABILITY,
    HELD_REPLY_V1,
    CALL_YIELD_V1,
    HELD_RELEASE_V1,
];
pub(super) const FORK_CAPABILITIES: &[&str] = &[TOOL_RESULT_V1_CAPABILITY];
const HARNESS_DISPLAY: &str = "harness-display/v1";

mod progress;
pub(super) const SILENCE: Duration =
    Duration::from_millis(cortexkit_role_tool_provider::KEEPALIVE_SILENCE_MS);

pub(super) async fn open(
    provider: &SubcProvider,
    module_id: &str,
    bind: Option<&BindIdentity>,
    scope: Option<&crate::management::SessionScope>,
    consumer_capabilities: &[&str],
) -> Result<OpenedRoute, super::RouteOpenError> {
    let scope = scope.ok_or(Outcome::SessionScopeMissing)?;
    let bind = bind.ok_or_else(|| Outcome::unavailable_for(module_id))?;
    let open_by = tokio::time::Instant::now() + Duration::from_millis(DISCOVERY_MS);
    let result = tokio::time::timeout_at(open_by, async {
        let consumer = Arc::new(
            subc_client_rs::SubcConsumer::connect(&provider.connection_file, Default::default())
                .await
                .map_err(|_| Outcome::unavailable_for(module_id))?,
        );
        let mut options = subc_client_rs::CallOptions {
            // Shorter than the whole attempt, so that an open the SDK keeps retrying ends
            // with the daemon's last refusal rather than with this attempt's own timeout.
            timeout: open_by
                .saturating_duration_since(tokio::time::Instant::now())
                .saturating_sub(REFUSAL_MARGIN),
            role_versions: Some(std::collections::BTreeMap::from([(
                "tool-provider".into(),
                "v1".into(),
            )])),
            ..Default::default()
        };
        for &capability in consumer_capabilities {
            options = options
                .with_consumer_capability(capability)
                .expect("static tool capability");
        }
        let questions = provider.questions.as_ref().map(|book| {
            // While the daemon's list isn't here, the member goes out: a provider that
            // doesn't know it passes over it, and one that does mustn't miss it.
            let follows_read_rules = provider.upgrade.catalog.provides(
                provider.upgrade.generation(),
                module_id,
                super::questions::READ_RULES,
            ) != Some(false);
            book.route(scope.scope_ref.clone(), follows_read_rules)
        });
        if let Some(questions) = &questions {
            for &capability in super::questions::CAPABILITIES {
                options = options
                    .with_consumer_capability(capability)
                    .expect("static personal tool capability");
            }
            questions.register(&options.reverse_requests);
        }
        let harness_display = questions.is_some() && bind.harness == crate::runner::host::PI;
        if harness_display {
            options = options
                .with_consumer_capability(HARNESS_DISPLAY)
                .expect("static personal Pi capability");
        }
        let generation = provider.upgrade.generation();
        let keepalive = consumer_capabilities != RELEASE_CAPABILITIES
            && provider.upgrade.catalog.keepalive(generation, module_id)
            && !provider.upgrade.cut_off(generation);
        if keepalive {
            options = options
                .with_consumer_capability(CALL_KEEPALIVE_CAPABILITY)
                .expect("static tool capability");
        }
        let handle = consumer
            .open_route_scoped(
                RouteTarget::ToolProvider {
                    module_id: module_id.into(),
                },
                bind.clone(),
                scope.selector(),
                options,
            )
            .await
            .map_err(call_failure)?;
        start(
            consumer,
            handle,
            module_id.to_owned(),
            scope.epoch,
            (
                consumer_capabilities.contains(&TOOL_RESULT_V1_CAPABILITY),
                harness_display,
            ),
            keepalive,
            questions,
        )
    })
    .await
    .unwrap_or_else(|_| Err(Outcome::unavailable_for(module_id)));
    result.map_err(|outcome| {
        waited_out(module_id, &outcome).unwrap_or_else(|| open_failure(module_id, outcome))
    })
}

/// The time an open attempt keeps back for the SDK to report why its retries failed.
const REFUSAL_MARGIN: Duration = Duration::from_millis(500);

/// A refusal the SDK retried until the attempt's time was up. Callers have always seen such
/// an attempt as a daemon that didn't answer in time, with no code, and still do. The
/// daemon's last refusal goes into the detail, for the log line of a call that waited.
fn waited_out(module_id: &str, outcome: &Outcome) -> Option<super::RouteOpenError> {
    let Outcome::ProviderError { code, detail, .. } = outcome else {
        return None;
    };
    if !subc_protocol::error_codes::is_retryable_route_open(code)
        || detail["expected_back"] == Value::Bool(false)
    {
        return None;
    }
    let mut detail = detail.as_object().cloned().unwrap_or_default();
    detail.insert("code".into(), json!(code));
    Some(super::RouteOpenError {
        outcome: Outcome::unavailable_for(module_id),
        refusal: Some(Box::new(super::RouteRefusal {
            code: None,
            detail: Value::Object(detail),
        })),
    })
}

fn open_failure(module_id: &str, outcome: Outcome) -> super::RouteOpenError {
    let refusal = match &outcome {
        Outcome::ProviderError { code, detail, .. } => Some(super::RouteRefusal {
            code: Some(code.clone()),
            detail: detail.clone(),
        }),
        Outcome::ProviderUnavailable { .. } => Some(super::RouteRefusal {
            code: None,
            detail: Value::Null,
        }),
        _ => None,
    };
    let outcome = match outcome {
        Outcome::ProviderError { ref code, .. } if !code.starts_with("scope_") => {
            Outcome::unavailable_for(module_id)
        }
        Outcome::ProviderUnavailable { .. } => Outcome::unavailable_for(module_id),
        other => other,
    };
    super::RouteOpenError {
        outcome,
        refusal: refusal.map(Box::new),
    }
}

fn start(
    consumer: Arc<subc_client_rs::SubcConsumer>,
    handle: subc_client_rs::RouteHandle,
    module_id: String,
    scope_epoch: u64,
    (tool_result_v1, harness_display): (bool, bool),
    call_keepalive: bool,
    questions: Option<super::questions::RouteQuestions>,
) -> Result<OpenedRoute, Outcome> {
    let mut events = consumer.push_events(&handle).map_err(call_failure)?;
    let (tx, pushes) = mpsc::channel(64);
    let closed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let ended = closed.clone();
    let in_flight = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let settling = in_flight.clone();
    // Weak, so that a route dropped without `close` still drops its consumer, whose
    // drop closes the connection.
    let connection = Arc::downgrade(&consumer);
    tokio::spawn(async move {
        while let Some(event) = events.recv().await {
            if let Ok(body) = serde_json::from_slice(&event.body) {
                // Notices are drained and discarded by the lane. Never let that
                // obsolete notice path delay requests or the SDK's route-end signal.
                let _ = tx.try_send(body);
            }
        }
        ended.store(true, Ordering::SeqCst);
        // The route has ended: the daemon closed it (its scope ended, say) or we did.
        // Every route has a consumer connection of its own, and a lane may hold an
        // ended route in its slot until the session's next call, which may never come.
        // The daemon caps a module's open connections, so close this one now, or, if a
        // request is still settling, when the last one settles ([`InFlight`]).
        if settling.load(Ordering::SeqCst) == 0 {
            if let Some(consumer) = connection.upgrade() {
                close_connection(consumer);
            }
        }
    });
    Ok(OpenedRoute {
        route: Arc::new(Transport {
            tool_result_v1,
            harness_display,
            call_keepalive,
            questions,
            module_id,
            scope_epoch,
            consumer,
            handle,
            closed,
            in_flight,
        }),
        pushes,
    })
}

#[cfg(test)]
mod open_failure_tests {
    use super::*;

    #[test]
    fn keepalive_requires_a_current_provider_declaration() {
        let catalog = CatalogCache::default();
        let watch = catalog.watch_for_test();
        assert!(!catalog.keepalive(0, "tools"));
        watch.send_replace(Some(Ok(json!({"modules":[{
            "module_id":"tools", "capabilities":{"provides":[CALL_KEEPALIVE_CAPABILITY]}
        }]}))));
        assert!(catalog.keepalive(0, "tools"));
        assert!(!catalog.keepalive(1, "tools"));
        assert!(!catalog.keepalive(0, "other"));
        drop(watch);
        assert!(!catalog.keepalive(0, "tools"));
    }

    #[test]
    fn an_open_refusal_keeps_the_daemon_code_and_detail_and_the_old_outcome() {
        for expected_back in [true, false] {
            let detail = json!({"expected_back":expected_back,"state":"restarting"});
            let failure = open_failure(
                "aft",
                Outcome::ProviderError {
                    code: "target_unavailable".into(),
                    message: "not connected".into(),
                    detail: detail.clone(),
                },
            );
            assert_eq!(failure.outcome, Outcome::unavailable_for("aft"));
            let refusal = failure.refusal.unwrap();
            assert_eq!(refusal.code.as_deref(), Some("target_unavailable"));
            assert_eq!(refusal.detail, detail);
            assert_eq!(refusal.away(), expected_back);
        }
    }

    #[test]
    fn an_open_retried_until_its_time_was_up_keeps_the_last_refusal_only_as_detail() {
        let refused = |code: &str, detail: Value| Outcome::ProviderError {
            code: code.into(),
            message: "not connected".into(),
            detail,
        };
        let failure = waited_out(
            "aft",
            &refused(
                "target_unavailable",
                json!({"expected_back":true,"state":"starting"}),
            ),
        )
        .unwrap();
        assert_eq!(failure.outcome, Outcome::unavailable_for("aft"));
        let refusal = failure.refusal.unwrap();
        assert!(refusal.code.is_none() && refusal.away());
        assert_eq!(
            refusal.detail,
            json!({"code":"target_unavailable","expected_back":true,"state":"starting"})
        );
        // The SDK returns these at once, so they stay the daemon's own refusals.
        for outcome in [
            refused("target_unavailable", json!({"expected_back":false})),
            refused("unknown_module", Value::Null),
        ] {
            assert!(waited_out("aft", &outcome).is_none());
        }
    }

    #[test]
    fn an_unreachable_daemon_is_away_but_local_scope_validation_is_not() {
        let failure = open_failure("aft", Outcome::unavailable());
        assert_eq!(failure.outcome, Outcome::unavailable_for("aft"));
        let refusal = failure.refusal.unwrap();
        assert!(refusal.code.is_none());
        assert!(refusal.away());
        let failure = open_failure("aft", Outcome::SessionScopeMissing);
        assert_eq!(failure.outcome, Outcome::SessionScopeMissing);
        assert!(failure.refusal.is_none());
    }
}
