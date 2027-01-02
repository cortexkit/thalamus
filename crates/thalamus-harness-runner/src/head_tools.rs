//! Plan tool calls from a host plugin that runs a session's tools in the module: the Pi
//! extension in a person's own Pi process, and the plugin in the module's OpenCode 2
//! server. Each session's tools are frozen
//! from the plan its runner record holds, on first use, and run through the provider that
//! serves them, under the session's scope.
use crate::bridge::shim_v4::Transport;
use crate::management::SharedLedger;
use crate::native_tools::{
    CallIdentity, Lane, LanePlan, NoticeTarget, OfferedTools, Outcome, Stop,
};
use crate::runner::in_force::RunHooks;
use crate::runner::post_tool::{CallHooks, Called, ResultHooks};
use crate::runner::{Runner, SessionRecord, HOST_TOOLS};
use cortexkit_role_tool_provider::{
    catalog::CatalogTool, withdraw::withdraw_reasons::PERSON_STOPPED,
};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// How long one `execute` or `wait` request waits for its call before answering
/// `{"pending": true}`, so the host asks again. A held call may run for many minutes
/// (until a person consents), and a single request held open that long is cut by the
/// host's own HTTP client: OpenCode 2's runtime (Bun) gives up on a fetch after 360 s,
/// and Node's (Pi's) after 300 s without a reply. Settable for tests.
static WAIT_SLICE_MS: AtomicU64 = AtomicU64::new(50_000);

/// How long a finished call's answer waits for the host to collect it, when the host
/// stopped asking (it was stopped or restarted), before it is dropped.
const UNCOLLECTED: Duration = Duration::from_secs(600);

/// Why a session's tool lane couldn't be opened at all. A call is answered for it with
/// [`tools_unavailable`], never this bare code.
const TOOL_CATALOG_UNAVAILABLE: &str = "tool_catalog_unavailable";

#[cfg(any(test, feature = "test-seams"))]
pub fn set_wait_slice_for_test(slice: Duration) {
    WAIT_SLICE_MS.store(slice.as_millis() as u64, Ordering::Relaxed);
}

#[cfg(any(test, feature = "test-seams"))]
thread_local! {
    static THREAD_WAIT_SLICE_MS: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
}

/// [`set_wait_slice_for_test`] for the calls of one test on a runtime of its own thread. Tests
/// that run beside it keep theirs.
#[cfg(any(test, feature = "test-seams"))]
pub fn set_thread_wait_slice_for_test(slice: Duration) {
    THREAD_WAIT_SLICE_MS.set(Some(slice.as_millis() as u64));
}

/// How long one request waits for its call.
fn wait_slice() -> Duration {
    #[cfg(any(test, feature = "test-seams"))]
    if let Some(slice) = THREAD_WAIT_SLICE_MS.get() {
        return Duration::from_millis(slice);
    }
    Duration::from_millis(WAIT_SLICE_MS.load(Ordering::Relaxed))
}

/// What a host asks of a plan tool call.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ToolOp {
    /// Start the call, and wait for it up to one slice.
    Execute,
    /// Wait again, up to one slice, for a call an earlier request left pending.
    Wait,
    /// Stop the call.
    Cancel,
}

/// Calls running in the module, by native session id and call key, each with the
/// answer it settles to.
type Running = Arc<Mutex<BTreeMap<(String, String), RunningCall>>>;

struct RunningCall {
    answer: tokio::sync::watch::Receiver<Option<Value>>,
    cancelled: Arc<Mutex<bool>>,
}

/// Forget call `key`'s answer in `running` after [`UNCOLLECTED`], unless the key names a
/// newer call by then. The wait runs on a task of its own that holds only the running
/// calls and the answer's sender. The task that ran the call ends once its answer is out,
/// and with it its hold on the runner (directly, through the transport and through the
/// notice target) and on the call's lane and its provider routes: a module instance that
/// stops is let go at once, not [`UNCOLLECTED`] after its last plan tool call, so its
/// store can be opened again in the same process.
fn forget_uncollected_call(
    running: Running,
    key: (String, String),
    settled: tokio::sync::watch::Sender<Option<Value>>,
) {
    tokio::spawn(async move {
        tokio::time::sleep(UNCOLLECTED).await;
        let mut running = running.lock().unwrap();
        if running
            .get(&key)
            .is_some_and(|current| current.answer.same_channel(&settled.subscribe()))
        {
            running.remove(&key);
        }
    });
}

/// The lane each call sent to its provider runs in, by native session id and the key the
/// provider was sent, while the call runs. A stop reaches the call through the lane that
/// holds it, even after a plan change replaced the session's lane.
type CallLanes = Arc<Mutex<BTreeMap<(String, String), Arc<Lane>>>>;

/// How often the lanes of sessions that ended are let go ([`HeadTools::let_go`]).
const LET_GO_EVERY: Duration = Duration::from_secs(60);

/// A session's lane, with the runner's reference for the session it was frozen for.
pub struct Frozen {
    reference: String,
    scope: crate::management::SessionScope,
    generation: u64,
    definitions: Option<Value>,
    pub lane: Arc<Lane>,
    /// For a lane frozen without a provider the daemon wouldn't open a route to
    /// ([`Lane::partial`]): when the lane is frozen again, which reads that provider's
    /// catalog again and gives the full lane once it answers.
    refreeze_at: Option<tokio::time::Instant>,
}

/// How long a lane frozen without a provider is used before the next call freezes it
/// again. Each freeze asks the daemon for the missing provider's catalog once, so a
/// provider that stays away costs one refused route open per this interval and session,
/// not one per call, and a provider that came back serves its tools within it.
pub const ABSENT_REFREEZE: Duration = Duration::from_secs(3);

impl Frozen {
    fn matches(&self, reference: &str, record: &SessionRecord) -> bool {
        self.reference == reference
            && Some(&self.scope) == record.launch.scope.as_ref()
            && self.generation == record.baseline.applied_generation
            && self.definitions.as_ref() == record.frozen.get(HOST_TOOLS)
            && self
                .refreeze_at
                .is_none_or(|at| tokio::time::Instant::now() < at)
    }
}

/// The committed surface has one registration for the provider of each offered tool.
fn offered_tools(record: &SessionRecord, definitions: &Value) -> Option<OfferedTools> {
    let mut offered = OfferedTools::new();
    for definition in definitions.as_array()? {
        let tool: CatalogTool = serde_json::from_value(definition.clone()).ok()?;
        let registration = record
            .registrations
            .iter()
            .find(|entry| entry.names.contains(&tool.name))?;
        offered
            .entry(registration.module_id.clone())
            .or_default()
            .push(tool);
    }
    Some(offered)
}

/// A call's place in [`CallLanes`], taken when the call is sent and given up when its
/// outcome is known.
pub(super) struct CallLane {
    lanes: CallLanes,
    key: (String, String),
    lane: Arc<Lane>,
}

impl Drop for CallLane {
    fn drop(&mut self) {
        let mut lanes = self.lanes.lock().unwrap_or_else(|p| p.into_inner());
        // A later call sent under the same key holds the place now.
        if lanes
            .get(&self.key)
            .is_some_and(|lane| Arc::ptr_eq(lane, &self.lane))
        {
            lanes.remove(&self.key);
        }
    }
}

pub struct HeadTools {
    pub runner: Arc<Runner>,
    transport: Arc<Transport>,
    ledger: SharedLedger,
    pub away: Arc<crate::absent::AwayClock>,
    /// The host whose sessions' keyed calls these are, when they have keys. A provider's
    /// notices about a call sent with no request of the host's behind it (a lost
    /// read-only call sent again when the module starts) go to the call's session on it.
    /// Without one, no call is taken up again at start: a host whose calls have no keys
    /// has none recorded.
    host: Option<Arc<dyn crate::runner::host::Host>>,
    /// Each session's lane, by native session id.
    pub lanes: Mutex<BTreeMap<String, Arc<Frozen>>>,
    /// Each session's tools' execution modes, by native session id, read from the daemon
    /// once for each lane ([`HeadTools::execution_mode`]).
    modes: Mutex<BTreeMap<String, Arc<durable::Modes>>>,
    running: Running,
    /// This instance's name in the call records it writes: a call another instance sent
    /// has no task waiting for it here, and its provider's direct answer went with that
    /// instance.
    incarnation: String,
    /// Keyed calls this instance waits on, by session reference and call key.
    keyed: durable::Keyed,
    /// The calls whose cancel came before them.
    cancelled_unseen: durable::CancelledUnseen,
    /// The module this process runs as, which carries its calls to their providers: the
    /// custodian a provider names on their late results.
    carrier: &'static str,
    pub calling: CallLanes,
    unnamed: notices::Unnamed,
    /// The harness served by a lane whose interrupting sends fence new calls.
    interrupts_fenced: std::sync::OnceLock<&'static str>,
    loops: loops::ToolLoops,
    restart_notices: Arc<Mutex<std::collections::BTreeSet<(String, String)>>>,
}

impl HeadTools {
    /// Plan tool calls for `host`'s sessions. With a host, the keyed calls an earlier run
    /// of the module sent and still waits for are taken up again at once
    /// ([`HeadTools::resume`]).
    pub fn new(
        runner: Arc<Runner>,
        transport: Arc<Transport>,
        ledger: SharedLedger,
        host: Option<Arc<dyn crate::runner::host::Host>>,
    ) -> Arc<Self> {
        let tools = Arc::new(Self {
            runner,
            transport,
            ledger,
            away: Arc::default(),
            host,
            lanes: Mutex::new(BTreeMap::new()),
            modes: Mutex::new(BTreeMap::new()),
            running: Arc::default(),
            incarnation: uuid::Uuid::new_v4().to_string(),
            keyed: Arc::default(),
            cancelled_unseen: Default::default(),
            carrier: crate::MODULE_ID,
            calling: Arc::default(),
            unnamed: Arc::default(),
            interrupts_fenced: std::sync::OnceLock::new(),
            loops: Default::default(),
            restart_notices: Default::default(),
        });
        tools.resume();
        tools.keep_letting_go();
        tools
    }

    /// Every [`LET_GO_EVERY`], let go of the lanes of sessions that ended, for as long as
    /// these tools are in use.
    fn keep_letting_go(self: &Arc<Self>) {
        if tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        let tools = Arc::downgrade(self);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(LET_GO_EVERY).await;
                let Some(tools) = tools.upgrade() else {
                    return;
                };
                if tools.runner.resume_after_restart() {
                    if let Some(host) = &tools.host {
                        tools.resume_notices(host);
                    }
                }
                tools.let_go().await;
            }
        });
    }

    pub fn fence_interrupts(&self, harness: &'static str) {
        let _ = self.interrupts_fenced.set(harness);
    }

    /// The answer to a newly claimed call of a turn that is being stopped, or `None` when the
    /// call may go on. Such a call never reaches its provider.
    ///
    /// Either the call sees the stop or the stop sees the call. A call is claimed before this
    /// check, and a stop is stored before the host is told of it. So a call that finds no stop
    /// here was claimed before the stop was stored, and the cancel that the host sends for it
    /// comes later still: it finds the claim and marks it cancelled, and the lane looks at
    /// that mark as it hands the call to its provider. A call that the host cancelled before
    /// its request arrived is claimed after the stop was stored, and finds it here.
    ///
    /// A host whose call gets no answer, because its provider or this module is away, ends the
    /// turn at once and sends the cancel, while its plugin may still repeat the call. The cancel
    /// then finds no call, and by the time of the repeat the turn's run has ended. So such a
    /// cancel is remembered ([`durable::CancelledUnseen`]).
    fn stopped_before_sent(&self, reference: &str) -> Option<Value> {
        self.interrupt_tool_answer(reference).or_else(|| {
            self.runner
                .current_run_stopping(reference)
                .then(checks::turn_stopped)
        })
    }

    /// The answer to a call that comes while an interrupting send's stop is unsettled, or
    /// `None` when no such stop is under way.
    pub fn interrupt_tool_answer(&self, reference: &str) -> Option<Value> {
        let harness = self.interrupts_fenced.get()?;
        match self.runner.pending_interrupt(reference, harness) {
            Ok(None) => None,
            Ok(Some(_)) => {
                let mut answer = checks::turn_stopped();
                answer["step_asks"] = json!("interrupt");
                Some(answer)
            }
            Err(_) => Some(json!({"accepted": false, "reason": "shim_unavailable"})),
        }
    }

    /// Forget and close the lane of every session the runner no longer serves: one it
    /// ended, expired or deleted, or one whose host now runs it under another session id.
    /// Closing a lane closes its routes to its providers and their push drains. A
    /// lane with a call still running stays until that call's outcome is known, so this
    /// never stops a call.
    pub async fn let_go(&self) {
        let frozen: Vec<(String, String)> = self
            .lanes
            .lock()
            .unwrap()
            .iter()
            .map(|(session, frozen)| (session.clone(), frozen.reference.clone()))
            .collect();
        for (session, reference) in frozen {
            let served = match self.runner.session(&reference) {
                Ok(Some(record)) => {
                    record.ended_reason.is_none()
                        && record.expired_at.is_none()
                        && record
                            .host
                            .as_ref()
                            .is_none_or(|host| host.native_id.0 == session)
                }
                Ok(None) => false,
                // The store can't say now; the next pass asks again.
                Err(_) => true,
            };
            if served {
                continue;
            }
            let lane = {
                let calling = self.calling.lock().unwrap();
                let mut lanes = self.lanes.lock().unwrap();
                let Some(frozen) = lanes.get(&session) else {
                    continue;
                };
                if calling.values().any(|lane| Arc::ptr_eq(lane, &frozen.lane)) {
                    continue;
                }
                self.modes.lock().unwrap().remove(&session);
                lanes.remove(&session).map(|frozen| frozen.lane.clone())
            };
            if let Some(lane) = lane {
                self.loops.forget(&reference);
                self.away.forget(&session);
                lane.close().await;
            }
        }
    }

    /// The runner's send path for session `reference`'s provider notices.
    pub fn notice_target(&self, reference: &str) -> NoticeTarget {
        NoticeTarget::Runner(Arc::new(notices::RunnerNotices {
            runner: self.runner.clone(),
            reference: reference.to_owned(),
            unnamed: self.unnamed.clone(),
        }))
    }

    /// Take `key`'s place in [`CallLanes`] for a call of session `session` sent in `lane`.
    pub(super) fn calling(&self, session: &str, key: &str, lane: &Arc<Lane>) -> CallLane {
        let key = (session.to_owned(), key.to_owned());
        self.calling
            .lock()
            .unwrap()
            .insert(key.clone(), lane.clone());
        CallLane {
            lanes: self.calling.clone(),
            key,
            lane: lane.clone(),
        }
    }

    /// Who is behind the host's cancel of a call. CortexKit stops the runs of the chats that
    /// it hosts, so the run's record says it. A person stops their own app themselves, and the
    /// app says so in its request.
    pub fn who_stops(&self, reference: &str, value: &Value) -> Stop {
        if self.runner.is_personal() {
            return Stop::by_person(value["reason"] == PERSON_STOPPED);
        }
        Stop::by_person(
            self.runner
                .is_stopped_by_person(reference, value["call_key"].as_str())
                .unwrap_or_else(|error| {
                    tracing::warn!(target: "head_tools", session = %reference, %error,
                    "couldn't read who stopped the run");
                    false
                }),
        )
    }

    /// Stop the call sent as `key` for session `session`, in the lane it was sent in. A
    /// call not running here has nothing to stop.
    pub(super) async fn cancel_running(&self, session: &str, key: &str, stop: Stop) {
        let lane = self
            .calling
            .lock()
            .unwrap()
            .get(&(session.to_owned(), key.to_owned()))
            .cloned();
        if let Some(lane) = lane {
            lane.cancel(key, stop).await;
        }
    }

    /// Forget `session`'s lane, so its next call freezes it again from the plan in effect:
    /// after a verified plan change, new tools run and dropped ones don't.
    pub fn forget(&self, session: &str) {
        // A call still running in the lane keeps it until the call ends ([`CallLanes`]).
        if let Some(frozen) = self.lanes.lock().unwrap().remove(session) {
            self.loops.forget(&frozen.reference);
        }
        self.modes.lock().unwrap().remove(session);
    }

    /// This instance's name in the call records it writes: a record naming another was
    /// sent by an earlier run of the module, and no lane here can stop that call.
    pub fn incarnation(&self) -> &str {
        &self.incarnation
    }

    /// Whether the call `value` names by its key was already sent: then every request for
    /// it is answered from its record, before any check of the session's runs or plan.
    pub fn recorded(&self, reference: &str, value: &Value) -> bool {
        value["call_key"]
            .as_str()
            .is_some_and(|key| matches!(self.runner.tool_call_record(reference, key), Ok(Some(_))))
    }

    /// The session's tool lane, frozen from its committed tool surface. A change to
    /// that surface or the session's scope replaces the lane for new calls only.
    async fn lane(
        &self,
        reference: &str,
        session: &str,
    ) -> Result<(Arc<Lane>, SessionRecord), &'static str> {
        self.lane_reading(reference, session, || {
            self.runner
                .session(reference)
                .map_err(|_| "shim_unavailable")?
                .ok_or("session_missing")
        })
        .await
    }

    pub async fn lane_reading(
        &self,
        reference: &str,
        session: &str,
        read: impl Fn() -> Result<SessionRecord, &'static str>,
    ) -> Result<(Arc<Lane>, SessionRecord), &'static str> {
        loop {
            let cached = {
                let mut lanes = self.lanes.lock().unwrap();
                self.clear_rescoped(&mut lanes, reference, session);
                lanes.get(session).cloned()
            };
            // Decoding the session and comparing its frozen tool definitions can both
            // be expensive. Neither should make other sessions wait on this map.
            let record = read()?;
            if let Some(frozen) = cached.as_ref().filter(|f| f.matches(reference, &record)) {
                let mut lanes = self.lanes.lock().unwrap();
                if !self.clear_rescoped(&mut lanes, reference, session)
                    && lanes
                        .get(session)
                        .is_some_and(|current| Arc::ptr_eq(current, frozen))
                {
                    return Ok((frozen.lane.clone(), record));
                }
                continue;
            }
            let provider = self.runner.plan_provider().ok_or("lane_disabled")?;
            let scope = record.launch.scope.clone().ok_or("lane_disabled")?;
            let definitions = record.frozen.get(HOST_TOOLS);
            let offered = definitions
                .map(|definitions| {
                    offered_tools(&record, definitions).ok_or_else(|| {
                        tracing::warn!(target: "head_tools", session,
                            "a committed tool has no provider registration; its calls are refused");
                        TOOL_CATALOG_UNAVAILABLE
                    })
                })
                .transpose()?;
            let frozen = Lane::freeze_recovering(
                provider,
                self.ledger.clone(),
                scope.clone(),
                LanePlan {
                    selections: &record.launch.selections,
                    offered: offered.as_ref(),
                    routes: crate::native_tools::tool_routes::frozen(&record.frozen).map_err(
                        |_| {
                            tracing::warn!(target: "head_tools", session,
                                "the session's frozen tool routes don't decode; its calls are refused");
                            TOOL_CATALOG_UNAVAILABLE
                        },
                    )?,
                },
                record.session_bind(),
                self.away.clone(),
                session,
            )
            .await;
            // The host may have installed a different surface while the lane opened.
            // Don't publish the lane unless it still matches the committed session.
            let current = read()?;
            if current.launch.scope.as_ref() != Some(&scope)
                || current.baseline.applied_generation != record.baseline.applied_generation
                || current.frozen.get(HOST_TOOLS) != definitions
            {
                continue;
            }
            let definitions = definitions.cloned();
            let mut lanes = self.lanes.lock().unwrap();
            if self.clear_rescoped(&mut lanes, reference, session)
                || match (cached.as_ref(), lanes.get(session)) {
                    (Some(before), Some(after)) => !Arc::ptr_eq(before, after),
                    (None, None) => false,
                    _ => true,
                }
            {
                // Another caller replaced the cached lane while we were reading. Let
                // its lane stand until we can check it against a fresh session record.
                continue;
            }
            let lane = frozen.map_err(|error| {
                // A provider the daemon wouldn't open a route to is left out of the lane
                // instead ([`Lane::absent_provider`]); this is a failure of the lane as a
                // whole.
                tracing::warn!(target: "head_tools", session, cause = %error.cause(),
                    "the session's tool lane could not be opened; its calls are refused");
                TOOL_CATALOG_UNAVAILABLE
            })?;
            if lane.partial() {
                tracing::info!(target: "head_tools", session,
                    "the session's tool lane opened without a provider that is unreachable; its other tools run");
            }
            let previous = lanes.insert(
                session.into(),
                Arc::new(Frozen {
                    reference: reference.to_owned(),
                    scope,
                    generation: record.baseline.applied_generation,
                    definitions,
                    refreeze_at: lane
                        .partial()
                        .then(|| tokio::time::Instant::now() + ABSENT_REFREEZE),
                    lane: lane.clone(),
                }),
            );
            if previous.is_some() {
                self.modes.lock().unwrap().remove(session);
            }
            return Ok((lane, current));
        }
    }

    fn clear_rescoped(
        &self,
        lanes: &mut BTreeMap<String, Arc<Frozen>>,
        reference: &str,
        session: &str,
    ) -> bool {
        if !self.runner.rescoped(reference) {
            return false;
        }
        // Calls already sent keep their old lane for cancellation.
        lanes.remove(session);
        self.modes.lock().unwrap().remove(session);
        true
    }

    /// One plan tool call: started, waited on again, or stopped. The runner's committed
    /// lifetime is read first, so an ended session never reaches its provider, and a tool
    /// dropped by a plan change the session's owner sent, accepted but not yet in effect,
    /// is refused. `_host` names the session on its host, as the host's endpoint knows it;
    /// provider notices about the call go through the runner's send path for `reference`
    /// instead ([`NoticeTarget::Runner`]), so a notice's sender, marks and delivery are a
    /// send's.
    ///
    /// The call runs in the module apart from the request that started it. Each `execute`
    /// or `wait` request answers within one slice ([`WAIT_SLICE_MS`]): the call's answer
    /// when it has settled, or `{"pending": true}`, and the host then asks again with
    /// `wait`. No request stays open longer than a slice, however long the call is held.
    pub async fn call(
        self: &Arc<Self>,
        host: NoticeTarget,
        reference: &str,
        session: &str,
        op: ToolOp,
        value: &Value,
    ) -> Result<Value, &'static str> {
        if op == ToolOp::Execute {
            // A tool call is the model's answer to its request.
            self.runner.model_request_answered(reference).await;
        }
        if op == ToolOp::Execute
            && value["call_id"]
                .as_str()
                .filter(Self::well_formed_id)
                .is_some()
        {
            if let Some(reply) = self.runner.structured_tool_call(reference, value).await? {
                return Ok(reply);
            }
        }
        self.call_after_structured_gate(host, reference, session, op, value, None)
            .await
    }

    /// Dispatch a call whose host already checked the structured lane. In particular,
    /// a call before the submit block must not be gated again by its arrival time.
    pub async fn call_after_structured_gate(
        self: &Arc<Self>,
        host: NoticeTarget,
        reference: &str,
        session: &str,
        op: ToolOp,
        value: &Value,
        slot: Option<crate::runner::ResultJoin>,
    ) -> Result<Value, &'static str> {
        let answer = self
            .provider_answer(host, reference, session, op, value, slot)
            .await
            .map(crate::tool_result::for_host)?;
        if op != ToolOp::Cancel && answer["pending"] != true {
            self.runner.model_choice_settled(reference).await;
        }
        Ok(answer)
    }

    async fn provider_answer(
        self: &Arc<Self>,
        _host: NoticeTarget,
        reference: &str,
        session: &str,
        op: ToolOp,
        value: &Value,
        slot: Option<crate::runner::ResultJoin>,
    ) -> Result<Value, &'static str> {
        if op != ToolOp::Wait {
            self.runner.check_move_write_code(reference)?;
        }
        let canonical = if let (ToolOp::Execute, Some(name)) = (op, value["tool"].as_str()) {
            if name.len() > 256 {
                return Err("invalid_request");
            }
            let plan = self
                .runner
                .plan_call_name(reference, name, value["call_key"].as_str())
                .map_err(|_| "shim_unavailable")?;
            (plan != name).then(|| {
                let mut call = value.clone();
                call["tool"] = Value::String(plan);
                call
            })
        } else {
            None
        };
        let value = canonical.as_ref().unwrap_or(value);
        let target = self.notice_target(reference);
        let call = value["call_id"]
            .as_str()
            .filter(Self::well_formed_id)
            .ok_or("invalid_request")?;
        // A call the host names by a durable key apart from the model's call id (a model
        // may reuse a call id) is recorded, and runs at most once whatever replies are
        // lost (`durable`). One without is known by its call id, in memory only.
        match value.get("call_key") {
            None | Some(Value::Null) => {}
            Some(key) => {
                let key = key
                    .as_str()
                    .filter(Self::well_formed_id)
                    .ok_or("invalid_request")?;
                return self
                    .keyed_call(
                        target,
                        reference,
                        session,
                        op,
                        call,
                        key,
                        value,
                        slot.as_ref(),
                    )
                    .await;
            }
        }
        let key = call;
        let running_key = (session.to_owned(), key.to_owned());
        match op {
            ToolOp::Cancel => {
                let _move_activity = self.begin_tool_write(reference)?;
                if let Some(call) = self.running.lock().unwrap().get(&running_key) {
                    *call.cancelled.lock().unwrap() = true;
                }
                // The host stopped waiting for the call, so no result of it follows.
                self.runner.plan_call_cancelled(reference, key);
                // The lane the call runs in knows it by its key; after a plan change that
                // is no longer the session's lane.
                self.cancel_running(session, key, self.who_stops(reference, value))
                    .await;
                return Ok(json!({"accepted": true}));
            }
            ToolOp::Wait => {
                let answer = self
                    .running
                    .lock()
                    .unwrap()
                    .get(&running_key)
                    .map(|call| call.answer.clone());
                return match answer {
                    Some(answer) => Ok(self.settle(running_key, answer).await),
                    None => Ok(json!({"accepted": false, "reason": "unknown_call"})),
                };
            }
            ToolOp::Execute => {}
        }
        // The call's key is claimed before anything below waits. A repeated `execute` of the
        // same call (the host asking again after its first request timed out) that arrives
        // while this one still freezes the lane or reads the session then finds the key and
        // waits on this call's answer, instead of running the call a second time.
        let move_activity = self.begin_tool_write(reference)?;
        let (settled, answer) = tokio::sync::watch::channel(None);
        let cancelled = Arc::new(Mutex::new(false));
        let already = {
            let mut running = self.running.lock().unwrap();
            match running.get(&running_key) {
                Some(already) => Some(already.answer.clone()),
                None => {
                    running.insert(
                        running_key.clone(),
                        RunningCall {
                            answer: answer.clone(),
                            cancelled: cancelled.clone(),
                        },
                    );
                    None
                }
            }
        };
        if let Some(already) = already {
            drop(move_activity);
            return Ok(self.settle(running_key, already).await);
        }
        if let Some(reply) = self.stopped_before_sent(reference) {
            self.unclaim(&running_key, &settled, &answer, reply.clone());
            return Ok(reply);
        }
        let (lane, tool, handle, hooks) = match self.admit(reference, session, value).await {
            Ok(Admitted::Run {
                lane,
                tool,
                handle,
                hooks,
            }) => (lane, tool, handle, hooks),
            Ok(Admitted::Answer(reply)) => {
                self.unclaim(&running_key, &settled, &answer, reply.clone());
                return Ok(reply);
            }
            Err(reason) => {
                self.unclaim(
                    &running_key,
                    &settled,
                    &answer,
                    json!({"accepted": false, "reason": reason}),
                );
                return Err(reason);
            }
        };
        let starting = checks::Unkeyed {
            target,
            reference: reference.to_owned(),
            session: session.to_owned(),
            key: key.to_owned(),
            args: value["args"].clone(),
            settled,
            answer: answer.clone(),
            cancelled,
            activity: move_activity,
        };
        match hooks.check(&tool) {
            true => {
                let loop_ticket = match self.begin_loop_call(reference, &tool, &starting.args, None)
                {
                    Ok(ticket) => ticket,
                    Err(reply) => {
                        self.unclaim(&running_key, &starting.settled, &answer, reply.clone());
                        return Ok(reply);
                    }
                };
                self.check_unkeyed(starting, lane, tool, handle, hooks, loop_ticket);
            }
            false => {
                let args = starting.args.clone();
                self.send_unkeyed(starting, lane, tool, handle, &hooks, args, None);
            }
        }
        Ok(self.settle(running_key, answer).await)
    }

    /// Send a claimed call that has no durable key with `args`. A call that can't go out is
    /// answered through its claim. `loop_ticket` is the call's place among the turn's repeated
    /// calls, when it was taken before.
    #[allow(clippy::too_many_arguments)]
    fn send_unkeyed(
        self: &Arc<Self>,
        starting: checks::Unkeyed,
        lane: Arc<Lane>,
        tool: String,
        handle: thalamus_harness::contract::SessionHandle,
        run_hooks: &RunHooks,
        args: Value,
        loop_ticket: Option<Option<loops::Ticket>>,
    ) {
        let running_key = starting.running_key();
        let not_sent = |reply: Value| {
            self.unclaim(&running_key, &starting.settled, &starting.answer, reply);
        };
        let (args, provider) = match lane.resolve_dispatch(&tool, &args) {
            Ok(dispatch) if !dispatch.choice.as_ref().is_some_and(|choice| choice.remote) => {
                (dispatch.args, dispatch.facts.module_id)
            }
            result => {
                let outcome = result.err().unwrap_or_else(|| Outcome::ProviderError {
                    code: "tool_route_requires_call_key".into(),
                    message: "This call needs a durable key to run on another computer.".into(),
                    detail: Value::Null,
                });
                return not_sent(json!({"result":outcome}));
            }
        };
        let loop_ticket = match loop_ticket {
            Some(ticket) => ticket,
            None => match self.begin_loop_call(&starting.reference, &tool, &args, None) {
                Ok(ticket) => ticket,
                Err(reply) => return not_sent(reply),
            },
        };
        let hooks = CallHooks::of(
            run_hooks,
            Called {
                step_id: &starting.key,
                tool: &tool,
                tool_call_id: &starting.key,
                call_key: &starting.key,
                result_ops: lane.result_ops(&tool),
            },
        );
        // Written before the call goes out: its provider may answer it on the late-results
        // feed, whose reader must know then that the result has hooks to pass.
        if let Some(hooks) = &hooks {
            let sent = (&*provider, &*starting.key);
            let noted =
                self.runner
                    .note_result_hooks(&starting.reference, &starting.key, sent, hooks);
            if noted.is_err() {
                return not_sent(json!({"accepted": false, "reason": "shim_unavailable"}));
            }
        }
        let hooks = ResultHooks::new(&self.runner, &starting.reference, hooks);
        let Some(dispatch_guard) = self.runner.admit_unkeyed_call() else {
            return not_sent(durable::cut_by_restart());
        };
        let transport = self.transport.clone();
        let running = self.running.clone();
        let runner = self.runner.clone();
        let checks::Unkeyed {
            target,
            reference,
            session,
            key,
            settled,
            cancelled,
            activity,
            ..
        } = starting;
        let calling = self.calling(&session, &key, &lane);
        // From here the call is out, and the session's next model request carries its
        // result, which decides how a queued send may go out (`runner::dispatched_calls`).
        runner.plan_call_dispatched(&reference, &key);
        tokio::spawn(async move {
            let (late_published, late_ready) = tokio::sync::watch::channel(false);
            let dispatch = |module: &str, pin: &str, _format, _epoch| {
                transport
                    .record_call_dispatch(&reference, &key, module, pin)
                    .map_err(|_| ())
            };
            let intake = lane
                .execute_identified(
                    target,
                    handle,
                    &tool,
                    CallIdentity {
                        step: None,
                        image_types: None,
                        tool_call_id: &key,
                        call_key: &key,
                        record: Some(&dispatch),
                        log: None,
                        cancelled: Some(&cancelled),
                        upgrade: Some(&runner.daemon_upgrade),
                        late_ready: Some(late_ready),
                        kept_restart: None,
                        dispatch: Some(&dispatch_guard),
                        cut: runner.cut_settings(&reference, Some(&key)),
                        hooks,
                    },
                    args,
                )
                .await;
            drop(calling);
            if matches!(intake.outcome, Outcome::Cancelled) {
                runner.plan_call_cancelled(&reference, &key);
            }
            let digest = intake.unnamed_digest();
            let mut result = match intake.outcome {
                Outcome::UpgradeCutoff => crate::runner::daemon_upgrade::unknown(),
                _ => intake.recorded(),
            };
            if let Some(ticket) = loop_ticket {
                let settings = runner.cut_settings(&reference, None);
                ticket.answered_within(&mut result, digest, |noted| settings.host_passes(noted));
            }
            // This token belongs to the call, not the host's execute/wait request or
            // the answer kept around in case the host has not collected it yet.
            drop(activity);
            let known = crate::runner::shutdown_tools::known(&result);
            let _ = settled.send(Some(json!({"result": result})));
            late_published.send_replace(true);
            // Make the answer available before the shutdown wait can report readiness.
            dispatch_guard.finished(known, false);
            // The host collects the answer with its next request; one it never asks for
            // again is dropped after a while, unless the key now names a newer call.
            forget_uncollected_call(running, running_key, settled);
        });
    }

    fn begin_tool_write(
        &self,
        reference: &str,
    ) -> Result<crate::agent_data::freeze::Activity, &'static str> {
        self.runner
            .move_activity_code(reference, crate::agent_data::freeze::Work::Tool)
    }

    fn well_formed_id(id: &&str) -> bool {
        !id.is_empty() && id.len() <= 256 && !id.chars().any(char::is_control)
    }

    pub async fn structured_at_step_limit(
        &self,
        reference: &str,
        value: &Value,
    ) -> Result<Option<Value>, &'static str> {
        if value["call_id"]
            .as_str()
            .filter(Self::well_formed_id)
            .is_none()
        {
            return Ok(None);
        }
        self.runner.structured_tool_call(reference, value).await
    }

    /// Wait up to one slice for a running call's answer: the answer, collected and
    /// forgotten, or `{"pending": true}`.
    async fn settle(
        &self,
        running_key: (String, String),
        mut answer: tokio::sync::watch::Receiver<Option<Value>>,
    ) -> Value {
        let slice = wait_slice();
        let settled = match tokio::time::timeout(slice, answer.wait_for(Option::is_some)).await {
            Err(_) => return json!({"pending": true}),
            Ok(Ok(value)) => value.clone().unwrap_or(Value::Null),
            // The call's task ended without an answer (it panicked): the call failed.
            Ok(Err(_)) => json!({"result": Outcome::Cancelled}),
        };
        let mut running = self.running.lock().unwrap();
        if running
            .get(&running_key)
            .is_some_and(|current| current.answer.same_channel(&answer))
        {
            running.remove(&running_key);
        }
        settled
    }

    /// The checks before a call starts: its lane, its tool and arguments, and a session
    /// still served whose pending plan still offers the tool. Answers what the call runs
    /// with, or the answer it gets instead.
    async fn admit(
        &self,
        reference: &str,
        session: &str,
        value: &Value,
    ) -> Result<Admitted, &'static str> {
        let (lane, record) = match self.lane(reference, session).await {
            Ok(found) => found,
            Err(TOOL_CATALOG_UNAVAILABLE) => {
                return Ok(Admitted::Answer(tools_unavailable(None)));
            }
            Err(reason) => return Err(reason),
        };
        let tool = value["tool"]
            .as_str()
            .filter(|tool| !tool.is_empty())
            .ok_or("invalid_request")?
            .to_owned();
        if !value["args"].is_object() {
            return Err("invalid_request");
        }
        if record.ended_reason.is_some() || record.expired_at.is_some() {
            return Err("session_not_served");
        }
        // A restart that keeps this session's host has begun, and the daemon is closing
        // the provider routes. A call sent now could reach a route that never delivers it,
        // and the next instance could then only answer that it may have run. A keyed call
        // is asked again by its host (`503 recovering`), so the next instance sends it,
        // once, on routes it can follow to the answer.
        if value["call_key"].as_str().is_some()
            && self.runner.restarting_with_held_session(reference)
        {
            return Err(crate::runner::steps::RECOVERING);
        }
        let (withheld, removed, mid_run_removed) = self
            .transport
            .lifetime(reference)
            .map_err(|_| "shim_unavailable")?
            .map(|lifetime| {
                (
                    lifetime.withheld,
                    lifetime.removed,
                    lifetime.mid_run_removed,
                )
            })
            .unwrap_or_default();
        if mid_run_removed.contains(&tool) {
            return Ok(Admitted::Answer(
                json!({"accepted": false, "code": "tool_not_selected",
                "reason": self.runner.applied_removal_text(&record, &tool)}),
            ));
        }
        // A tool a pending `notes_until_rebuild` change removes is still offered until the
        // change applies, so the prompt cache holds; its calls are refused from acceptance
        // on with the contract's removal sentence, which the model reads as the call's
        // error (`plan_notes`).
        if removed.contains(&tool) {
            let reason = record.change.pending.as_ref().map_or_else(
                || cortexkit_role_llm_runner::plan_notes::tool_removal(&tool),
                |pending| pending.removal_text(&tool),
            );
            return Ok(Admitted::Answer(json!({"accepted": false,
                "reason": reason})));
        }
        if withheld.contains(&tool) {
            return Ok(Admitted::Answer(json!({"result": Outcome::ProviderError {
                code: "tool_not_selected".into(),
                message: "the session's pending plan no longer offers this tool".into(),
                detail: Value::Null,
            }})));
        }
        let handle = record.host.clone().ok_or("session_missing")?;
        // A tool of a provider the lane froze without: the call waits for the provider,
        // which the host does by asking again, while the session may still wait on it.
        // A call without a durable key can't be asked again safely, and one past the
        // wait fails; both are told the tools are only unavailable for now.
        if let Some(module) = lane.absent_provider(&tool) {
            if value["call_key"].as_str().is_some() && self.away.waits(session, module) {
                return Err(crate::runner::steps::RECOVERING);
            }
            tracing::warn!(target: "head_tools", session, module,
                "a call's provider is unreachable and the call can't wait for it; it is refused");
            return Ok(Admitted::Answer(tools_unavailable(Some(module))));
        }
        let hooks = self
            .runner
            .run_hooks(reference, &record)
            .map_err(|_| "shim_unavailable")?;
        Ok(Admitted::Run {
            lane,
            tool,
            handle,
            hooks: Arc::new(hooks),
        })
    }

    /// Release the key a call claimed but never started. A request that came for the call
    /// meanwhile, waiting on `answer`, gets `reply`, the answer the starting request got;
    /// the key is then free for the host to try the call again.
    fn unclaim(
        &self,
        running_key: &(String, String),
        settled: &tokio::sync::watch::Sender<Option<Value>>,
        answer: &tokio::sync::watch::Receiver<Option<Value>>,
        reply: Value,
    ) {
        let _ = settled.send(Some(reply));
        let mut running = self.running.lock().unwrap();
        if running
            .get(running_key)
            .is_some_and(|current| current.answer.same_channel(answer))
        {
            running.remove(running_key);
        }
    }
}

/// The answer to a call that never ran because the tools it needs couldn't be read:
/// those of the provider `module`, or the session's whole tool lane when `None`. It is
/// the `call_not_run` failure the hosts show the model as its message, which says the
/// tools are only unavailable for now, so the model calls again later instead of
/// taking the failure as final.
pub fn tools_unavailable(module: Option<&str>) -> Value {
    let message = match module {
        Some(module) => {
            format!("Tools from {module} are temporarily unavailable; call again later.")
        }
        None => "The session's tools are temporarily unavailable; call again later.".to_owned(),
    };
    json!({"result": Outcome::ProviderError {
        code: "call_not_run".into(),
        message,
        detail: json!({"reason": TOOL_CATALOG_UNAVAILABLE, "provider": module}),
    }})
}

/// What [`HeadTools::admit`] found a call may do.
enum Admitted {
    /// Run `tool` in `lane`, for the session the host knows by `handle`.
    Run {
        lane: Arc<Lane>,
        tool: String,
        handle: thalamus_harness::contract::SessionHandle,
        /// The hooks of the run that makes the call.
        hooks: Arc<RunHooks>,
    },
    /// Don't run it: the host is answered this.
    Answer(Value),
}

mod checks;
pub(crate) use checks::CheckTime;
pub mod durable;
mod loops;
pub(crate) use durable::withdraw_retiring_calls;
pub(crate) use loops::NEVER_EXECUTED;
pub mod notices;
