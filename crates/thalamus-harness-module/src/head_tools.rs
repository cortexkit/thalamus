//! Plan tool calls from a host plugin that runs a session's tools in the module: the Pi
//! extension in a person's own Pi process, and the plugin in the module's OpenCode 2
//! server. Each session's tools are frozen
//! from the plan its runner record holds, on first use, and run through the provider that
//! serves them, under the session's scope.
use crate::bridge::shim_v4::Transport;
use crate::management::SharedLedger;
use crate::native_tools::{CallIdentity, Lane, NoticeTarget, Outcome};
use crate::runner::Runner;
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

#[cfg(test)]
pub(crate) fn set_wait_slice_for_test(slice: Duration) {
    WAIT_SLICE_MS.store(slice.as_millis() as u64, Ordering::Relaxed);
}

/// What a host asks of a plan tool call.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ToolOp {
    /// Start the call, and wait for it up to one slice.
    Execute,
    /// Wait again, up to one slice, for a call an earlier request left pending.
    Wait,
    /// Stop the call.
    Cancel,
}

/// Calls running in the module, by native session id and call key, each with the
/// answer it settles to.
type Running = Arc<Mutex<BTreeMap<(String, String), tokio::sync::watch::Receiver<Option<Value>>>>>;

/// The lane each call sent to its provider runs in, by native session id and the key the
/// provider was sent, while the call runs. A stop reaches the call through the lane that
/// holds it, even after a plan change replaced the session's lane.
type CallLanes = Arc<Mutex<BTreeMap<(String, String), Arc<Lane>>>>;

/// How often the lanes of sessions that ended are let go ([`HeadTools::let_go`]).
const LET_GO_EVERY: Duration = Duration::from_secs(60);

/// A session's lane, with the runner's reference for the session it was frozen for.
struct Frozen {
    reference: String,
    lane: Arc<Lane>,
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

pub(crate) struct HeadTools {
    runner: Arc<Runner>,
    transport: Arc<Transport>,
    ledger: SharedLedger,
    away: Arc<crate::absent::AwayClock>,
    /// The host whose sessions' keyed calls these are, when they have keys. A provider's
    /// notices about a call sent with no request of the host's behind it (a lost
    /// read-only call sent again when the module starts) go to the call's session on it.
    /// Without one, no call is taken up again at start: a host whose calls have no keys
    /// has none recorded.
    host: Option<Arc<dyn crate::runner::host::Host>>,
    /// Each session's lane, by native session id.
    lanes: Mutex<BTreeMap<String, Frozen>>,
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
    /// The module this process runs as, which carries its calls to their providers: the
    /// custodian a provider names on their late results.
    carrier: &'static str,
    calling: CallLanes,
    unnamed: notices::Unnamed,
    /// These tools themselves, for the tasks they start that must not keep them alive.
    me: std::sync::Weak<HeadTools>,
    /// Each session's keeper, which keeps the session's routes to its notice providers
    /// open, by session reference ([`keeper`]).
    keepers: keeper::Keepers,
    /// The modules the daemon lists as pushing session notices, as last read.
    notice_modules: keeper::NoticeModules,
}

impl HeadTools {
    /// Plan tool calls for `host`'s sessions. With a host, the keyed calls an earlier run
    /// of the module sent and still waits for are taken up again at once
    /// ([`HeadTools::resume`]), and each live session's routes to the providers that push
    /// it notices are opened ([`HeadTools::keep_at_start`]).
    pub(crate) fn new(
        runner: Arc<Runner>,
        transport: Arc<Transport>,
        ledger: SharedLedger,
        host: Option<Arc<dyn crate::runner::host::Host>>,
    ) -> Arc<Self> {
        let tools = Arc::new_cyclic(|me| Self {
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
            carrier: crate::MODULE_ID,
            calling: Arc::default(),
            unnamed: Arc::default(),
            me: me.clone(),
            keepers: Default::default(),
            notice_modules: Default::default(),
        });
        tools.resume();
        tools.keep_letting_go();
        tools.keep_at_start();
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
                tools.let_go().await;
            }
        });
    }

    /// Forget and close the lane of every session the runner no longer serves: one it
    /// ended, expired or deleted, or one whose host now runs it under another session id.
    /// Closing a lane closes its routes to its providers and their push forwarders. A
    /// lane with a call still running stays until that call's outcome is known, so this
    /// never stops a call. The session's keeper is told to look again, and stops.
    pub(crate) async fn let_go(&self) {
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
            self.look_again(&reference);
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
                lanes.remove(&session).map(|frozen| frozen.lane)
            };
            if let Some(lane) = lane {
                self.away.forget(&session);
                lane.close().await;
            }
        }
    }

    /// The runner's send path for session `reference`'s provider notices.
    pub(crate) fn notice_target(&self, reference: &str) -> NoticeTarget {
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

    /// Stop the call sent as `key` for session `session`, in the lane it was sent in. A
    /// call not running here has nothing to stop.
    pub(super) async fn cancel_running(&self, session: &str, key: &str) {
        let lane = self
            .calling
            .lock()
            .unwrap()
            .get(&(session.to_owned(), key.to_owned()))
            .cloned();
        if let Some(lane) = lane {
            lane.cancel(key).await;
        }
    }

    /// Forget `session`'s lane, so its next call freezes it again from the plan in effect:
    /// after a verified plan change, new tools run and dropped ones don't. The session's
    /// keeper reads the changed plan, and keeps the new lane's notice routes open or stops.
    pub(crate) fn forget(&self, session: &str) {
        // A call still running in the lane keeps it until the call ends ([`CallLanes`]).
        let forgotten = self.lanes.lock().unwrap().remove(session);
        self.modes.lock().unwrap().remove(session);
        if let Some(forgotten) = forgotten {
            self.keep(&forgotten.reference, keeper::Start::Wake);
        }
    }

    /// This instance's name in the call records it writes: a record naming another was
    /// sent by an earlier run of the module, and no lane here can stop that call.
    pub(crate) fn incarnation(&self) -> &str {
        &self.incarnation
    }

    /// Whether the call `value` names by its key was already sent: then every request for
    /// it is answered from its record, before any check of the session's runs or plan.
    pub(crate) fn recorded(&self, reference: &str, value: &Value) -> bool {
        value["call_key"]
            .as_str()
            .is_some_and(|key| matches!(self.runner.tool_call_record(reference, key), Ok(Some(_))))
    }

    /// The session's tool lane, frozen on first use from the plan its record holds. A lane
    /// a tool call freezes starts the session's keeper ([`keeper`]), which keeps the
    /// lane's routes to the providers that push notices open between calls.
    async fn lane(&self, reference: &str, session: &str) -> Result<Arc<Lane>, &'static str> {
        let (lane, frozen) = self.frozen_lane(reference, session).await?;
        if frozen {
            self.keep(reference, keeper::Start::Quiet);
        }
        Ok(lane)
    }

    /// The session's tool lane, frozen on first use from the plan its record holds, and
    /// whether this call froze it. A tool call and the session's keeper both take the lane
    /// from here, so they share it, and its one route to each provider.
    async fn frozen_lane(
        &self,
        reference: &str,
        session: &str,
    ) -> Result<(Arc<Lane>, bool), &'static str> {
        if let Some(frozen) = self.lanes.lock().unwrap().get(session) {
            return Ok((frozen.lane.clone(), false));
        }
        let record = self
            .runner
            .session(reference)
            .map_err(|_| "shim_unavailable")?
            .ok_or("session_missing")?;
        let provider = self.runner.plan_provider().ok_or("lane_disabled")?;
        let scope = record.launch.scope.clone().ok_or("lane_disabled")?;
        let lane = Lane::freeze_recovering(
            provider,
            self.ledger.clone(),
            scope,
            &record.launch.selections,
            record.session_bind(),
            self.away.clone(),
            session,
        )
        .await
        .map_err(|error| match error.away_module() {
            Some(module) if self.away.waits(session, module) => crate::runner::steps::RECOVERING,
            _ => "tool_catalog_unavailable",
        })?;
        let mut lanes = self.lanes.lock().unwrap();
        Ok(match lanes.entry(session.into()) {
            // Another request froze it meanwhile.
            std::collections::btree_map::Entry::Occupied(frozen) => {
                (frozen.get().lane.clone(), false)
            }
            std::collections::btree_map::Entry::Vacant(place) => {
                let frozen = place.insert(Frozen {
                    reference: reference.to_owned(),
                    lane,
                });
                (frozen.lane.clone(), true)
            }
        })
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
    pub(crate) async fn call(
        &self,
        _host: NoticeTarget,
        reference: &str,
        session: &str,
        op: ToolOp,
        value: &Value,
    ) -> Result<Value, &'static str> {
        let target = self.notice_target(reference);
        let well_formed =
            |id: &&str| !id.is_empty() && id.len() <= 256 && !id.chars().any(char::is_control);
        let call = value["call_id"]
            .as_str()
            .filter(well_formed)
            .ok_or("invalid_request")?;
        // A call the host names by a durable key apart from the model's call id (a model
        // may reuse a call id) is recorded, and runs at most once whatever replies are
        // lost (`durable`). One without is known by its call id, in memory only.
        match value.get("call_key") {
            None | Some(Value::Null) => {}
            Some(key) => {
                let key = key.as_str().filter(well_formed).ok_or("invalid_request")?;
                return self
                    .keyed_call(target, reference, session, op, call, key, value)
                    .await;
            }
        }
        let key = call;
        let running_key = (session.to_owned(), key.to_owned());
        match op {
            ToolOp::Cancel => {
                // The host stopped waiting for the call, so no result of it follows.
                self.runner.plan_call_cancelled(reference, key);
                // The lane the call runs in knows it by its key; after a plan change that
                // is no longer the session's lane.
                self.cancel_running(session, key).await;
                return Ok(json!({"accepted": true}));
            }
            ToolOp::Wait => {
                let answer = self.running.lock().unwrap().get(&running_key).cloned();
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
        let (settled, answer) = tokio::sync::watch::channel(None);
        let already = {
            let mut running = self.running.lock().unwrap();
            match running.get(&running_key) {
                Some(already) => Some(already.clone()),
                None => {
                    running.insert(running_key.clone(), answer.clone());
                    None
                }
            }
        };
        if let Some(already) = already {
            return Ok(self.settle(running_key, already).await);
        }
        let (lane, tool, handle) = match self.admit(reference, session, value).await {
            Ok(Admitted::Run { lane, tool, handle }) => (lane, tool, handle),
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
        let transport = self.transport.clone();
        let running = self.running.clone();
        let runner = self.runner.clone();
        let reference = reference.to_owned();
        let (call, key, args) = (call.to_owned(), key.to_owned(), value["args"].clone());
        let forget = running_key.clone();
        let calling = self.calling(session, &key, &lane);
        // From here the call is out, and the session's next model request carries its
        // result, which decides how a queued send may go out (`runner::dispatched_calls`).
        runner.plan_call_dispatched(&reference, &key);
        tokio::spawn(async move {
            let dispatch = |module: &str, pin: &str| {
                transport
                    .record_call_dispatch(&reference, &key, module, pin)
                    .map_err(|_| ())
            };
            let outcome = lane
                .execute_identified(
                    target,
                    handle,
                    &tool,
                    CallIdentity {
                        tool_call_id: &call,
                        call_key: &key,
                        record: Some(&dispatch),
                        log: None,
                    },
                    args,
                )
                .await;
            drop(calling);
            if matches!(outcome, Outcome::Cancelled) {
                runner.plan_call_cancelled(&reference, &key);
            }
            let _ = settled.send(Some(json!({"result": outcome})));
            // The host collects the answer with its next request; one it never asks for
            // again is dropped after a while, unless the key now names a newer call.
            tokio::time::sleep(UNCOLLECTED).await;
            let mut running = running.lock().unwrap();
            if running
                .get(&forget)
                .is_some_and(|current| current.same_channel(&settled.subscribe()))
            {
                running.remove(&forget);
            }
        });
        Ok(self.settle(running_key, answer).await)
    }

    /// Wait up to one slice for a running call's answer: the answer, collected and
    /// forgotten, or `{"pending": true}`.
    async fn settle(
        &self,
        running_key: (String, String),
        mut answer: tokio::sync::watch::Receiver<Option<Value>>,
    ) -> Value {
        let slice = Duration::from_millis(WAIT_SLICE_MS.load(Ordering::Relaxed));
        let settled = match tokio::time::timeout(slice, answer.wait_for(Option::is_some)).await {
            Err(_) => return json!({"pending": true}),
            Ok(Ok(value)) => value.clone().unwrap_or(Value::Null),
            // The call's task ended without an answer (it panicked): the call failed.
            Ok(Err(_)) => json!({"result": Outcome::Cancelled}),
        };
        let mut running = self.running.lock().unwrap();
        if running
            .get(&running_key)
            .is_some_and(|current| current.same_channel(&answer))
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
        let lane = self.lane(reference, session).await.map_err(|reason| {
            if reason == crate::runner::steps::RECOVERING && value["call_key"].as_str().is_none() {
                "tool_catalog_unavailable"
            } else {
                reason
            }
        })?;
        let tool = value["tool"]
            .as_str()
            .filter(|tool| !tool.is_empty() && tool.len() <= 256)
            .ok_or("invalid_request")?
            .to_owned();
        if !value["args"].is_object() {
            return Err("invalid_request");
        }
        let record = self
            .runner
            .session(reference)
            .map_err(|_| "shim_unavailable")?
            .ok_or("session_missing")?;
        if record.ended_reason.is_some() || record.expired_at.is_some() {
            return Err("session_not_served");
        }
        let (withheld, removed) = self
            .transport
            .lifetime(reference)
            .map_err(|_| "shim_unavailable")?
            .map(|lifetime| (lifetime.withheld, lifetime.removed))
            .unwrap_or_default();
        // A tool a pending `notes_until_rebuild` change removes is still offered until the
        // change applies, so the prompt cache holds; its calls are refused from acceptance
        // on with the contract's removal sentence, which the model reads as the call's
        // error (`plan_notes`).
        if removed.contains(&tool) {
            return Ok(Admitted::Answer(json!({"accepted": false,
                "reason": cortexkit_role_llm_runner::plan_notes::tool_removal(&tool)})));
        }
        if withheld.contains(&tool) {
            return Ok(Admitted::Answer(json!({"result": Outcome::ProviderError {
                code: "tool_not_selected".into(),
                message: "the session's pending plan no longer offers this tool".into(),
                detail: Value::Null,
            }})));
        }
        let handle = record.host.clone().ok_or("session_missing")?;
        Ok(Admitted::Run { lane, tool, handle })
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
            .is_some_and(|current| current.same_channel(answer))
        {
            running.remove(running_key);
        }
    }
}

/// What [`HeadTools::admit`] found a call may do.
enum Admitted {
    /// Run `tool` in `lane`, for the session the host knows by `handle`.
    Run {
        lane: Arc<Lane>,
        tool: String,
        handle: thalamus_harness::contract::SessionHandle,
    },
    /// Don't run it: the host is answered this.
    Answer(Value),
}

mod durable;
mod keeper;
mod notices;
#[cfg(test)]
mod tests;
