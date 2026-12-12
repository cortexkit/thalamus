//! Keyed plan tool calls. A call the host names by a durable key is recorded before it is
//! sent to its provider (`runner::store::tool_call_records`). A repeated `execute` reads
//! the recorded answer regardless of the current plan or catalog. If the outcome could
//! not be written, the running module can still answer from memory.
//!
//! A call an earlier run of the module sent lost its provider's direct answer with that
//! run. An accepted withdrawal resumes first. Otherwise a held call waits for its result
//! on the provider's late-results feed. A tool declared `pure` when sent may be sent
//! again under a new key. For any other unanswered dispatch, ask its provider to
//! withdraw it before waiting on the feed.
use super::*;
use crate::management::SessionScope;
use crate::native_tools::{
    bounded_late, deliver_late_notice, deliver_uncertain_notice, finish_withdrawal, late_waiter,
    read_late_once, request_withdraw, stored_late_result, withdraw_answer_body, withdraw_body,
    withdraw_once, withdraw_result, CallLog, HandedBack, LateSource, NoticeDone, OpenedRoute,
    Provider, RouteOpenError, RouteSource, RELAY_MARGIN_MS, WITHDRAW_BUDGET, WITHDRAW_GRACE,
};
use crate::runner::daemon_upgrade;
use crate::runner::store::tool_call_records::{AwaitedCall, CallState, ToolCallRecord};
use cortexkit_role_tool_provider::withdraw::{
    WithdrawAnswer, WithdrawArguments, WithdrawDecodeError,
};
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicBool, Ordering};
use subc_protocol::manifest::ExecutionMode;
use tokio::sync::watch;
use tokio::time::Instant;

/// What a call whose result was lost, and which may have run, is answered.
pub(crate) use crate::native_tools::OUTCOME_UNKNOWN_MESSAGE as LOST;
/// The reason a repeated call is refused when the host's history already holds its
/// result and its record no longer does.
pub(crate) const NO_LONGER_HELD: &str = "result_no_longer_held";
/// The reason a call is refused that names the key of another call.
pub(crate) const KEY_CONFLICT: &str = "call_key_conflict";

/// How long a lost read-only call waits for one read of its provider's late-results feed
/// before it is sent again: a result the provider kept for the earlier sending is used
/// instead.
const LATE_CHECK: Duration = Duration::from_secs(5);

/// Retry a failed outcome write briefly, never the provider call.
const OUTCOME_COMMIT_RETRY: Duration = Duration::from_millis(250);
const OUTCOME_COMMIT_ATTEMPTS: usize = 3;

async fn write_outcome<T>(
    key: &str,
    deadline: Instant,
    mut write: impl FnMut() -> Result<T, crate::Error>,
) -> Option<T> {
    for attempt in 1..=OUTCOME_COMMIT_ATTEMPTS {
        match write() {
            Ok(value) => return Some(value),
            Err(error) => {
                let next = Instant::now() + OUTCOME_COMMIT_RETRY;
                if attempt == OUTCOME_COMMIT_ATTEMPTS || next >= deadline {
                    tracing::warn!(target: "head_tools", %key, %error, attempt,
                        "a call outcome write kept failing; giving up on recording it");
                    break;
                }
                tokio::time::sleep_until(next).await;
            }
        }
    }
    None
}

/// How many times one request reads a call's record before it answers `pending`. A
/// request reads it again only when the record moved on while it waited.
const LOOKS: usize = 4;

struct Withdrawal<'a> {
    plans: &'a dyn Provider,
    bind: &'a subc_protocol::BindIdentity,
    scope: &'a SessionScope,
    provider: &'a str,
    key: &'a str,
    carrier: &'a str,
}

impl Withdrawal<'_> {
    async fn open(&self) -> Result<OpenedRoute, Outcome> {
        self.plans
            .open_detailed(self.provider, Some(self.bind), Some(self.scope))
            .await
            .map_err(RouteOpenError::withdraw_outcome)
    }

    fn arguments(&self) -> WithdrawArguments {
        WithdrawArguments::new(self.key).with_carrier(format!("reserved:{}", self.carrier))
    }
}

/// Deletion needs one attempt per provider-side key, not recovery's retries: no
/// result of either the call or the withdrawal will be taken by the retiring session.
pub(crate) async fn withdraw_retiring_calls(
    runner: &Runner,
    session: &SessionRecord,
    calls: &[AwaitedCall],
) {
    let Some(plans) = runner.plan_provider() else {
        return;
    };
    let bind = session.session_bind().identity;
    futures_util::future::join_all(calls.iter().map(|call| async {
        let Ok(scope) = serde_json::from_str(&call.scope) else {
            tracing::warn!(target: "head_tools", provider = %call.provider, call_key = %call.key,
                "a retiring call has no usable withdrawal scope");
            return;
        };
        let withdrawal = Withdrawal {
            plans: plans.as_ref(),
            bind: &bind,
            scope: &scope,
            provider: &call.provider,
            key: &call.key,
            carrier: &call.carrier,
        };
        // Include route opening and teardown in the existing per-request budget.
        let attempt = withdraw_once(
            None,
            withdrawal.open(),
            withdraw_body(withdrawal.arguments()),
        );
        let _ = tokio::time::timeout(WITHDRAW_BUDGET, attempt).await;
    }))
    .await;
}

/// The execution modes the daemon's catalog declares: `(module id, tool, mode)`.
pub(super) type Modes = Vec<(String, String, ExecutionMode)>;

/// Keyed calls this instance waits on, by session reference and call key.
pub(super) type Keyed = Arc<Mutex<BTreeMap<(String, String), KeyedEntry>>>;

/// A keyed call this instance waits on.
pub(super) struct KeyedEntry {
    /// Settles to the call's answer.
    answer: watch::Receiver<Option<Value>>,
    /// The call it is, so a request naming its key for another call is refused.
    fingerprint: Fingerprint,
    cancelled: Arc<Mutex<bool>>,
}

/// What a request for a recorded key must match to be the same call: its tool and the
/// digest of its arguments. The schema pin is not in the request; a call is only ever
/// sent again under the pin its record names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Fingerprint {
    tool: String,
    args_digest: String,
}

impl Fingerprint {
    fn of(value: &Value) -> Self {
        Self {
            tool: value["tool"].as_str().unwrap_or_default().to_owned(),
            args_digest: args_digest(&value["args"]),
        }
    }

    fn of_record(record: &ToolCallRecord) -> Self {
        Self {
            tool: record.tool.clone(),
            args_digest: record.args_digest.clone(),
        }
    }
}

/// The SHA-256, in hex, of `args` as canonical JSON: object members sorted by name, so
/// the same arguments give the same digest whatever order a host wrote them in.
pub(crate) fn args_digest(args: &Value) -> String {
    fn canonical(value: &Value, out: &mut Vec<u8>) {
        match value {
            Value::Object(members) => {
                let mut members: Vec<_> = members.iter().collect();
                members.sort_by(|a, b| a.0.cmp(b.0));
                out.push(b'{');
                for (at, (name, member)) in members.into_iter().enumerate() {
                    if at > 0 {
                        out.push(b',');
                    }
                    out.extend(serde_json::to_vec(name).expect("a name is JSON"));
                    out.push(b':');
                    canonical(member, out);
                }
                out.push(b'}');
            }
            Value::Array(items) => {
                out.push(b'[');
                for (at, item) in items.iter().enumerate() {
                    if at > 0 {
                        out.push(b',');
                    }
                    canonical(item, out);
                }
                out.push(b']');
            }
            other => out.extend(serde_json::to_vec(other).expect("a value is JSON")),
        }
    }
    let mut bytes = Vec::new();
    canonical(args, &mut bytes);
    format!("{:x}", Sha256::digest(bytes))
}

/// The answer of a call whose result was lost and which may have run.
fn lost() -> Value {
    json!({"result": {"outcome": "outcome_unknown", "code": "result_lost", "message": LOST}})
}

/// The answer of a call with no record that a restored store's repair found in a host
/// message the store lacked: it may have been sent before the restore.
fn sent_before_restore() -> Value {
    json!({"result": {"outcome": "outcome_unknown", "code": "store_restored", "message": LOST}})
}

/// The answer of a new call of a step a restart cut: it is never sent, so it never ran.
pub(super) fn cut_by_restart() -> Value {
    json!({"result": Outcome::ProviderError {
        code: "call_not_run".into(),
        message: "A restart cut the step that asked for this call before it was sent, so it did not run and is safe to repeat.".into(),
        detail: Value::Null,
    }})
}

/// What a call's record answers, or `None` while the call is still out.
fn answer_of(record: &ToolCallRecord) -> Option<Value> {
    match record.state {
        CallState::Done => {
            let mut outcome = record.outcome.clone().unwrap_or(Value::Null);
            if outcome["outcome"] == "outcome_unknown" {
                outcome["message"] = json!(LOST);
            }
            crate::native_tools::tool_routes::annotate(&mut outcome, record.remote_route());
            Some(json!({"result": outcome}))
        }
        CallState::Unknown => Some(lost()),
        CallState::Tombstone => Some(json!({"accepted": false, "reason": NO_LONGER_HELD})),
        CallState::Dispatched | CallState::Held => None,
    }
}

/// What call `key`'s record answers now, or `None` while it is still out or unreadable.
fn recorded_answer(runner: &Runner, reference: &str, key: &str) -> Option<Value> {
    runner
        .tool_call_record(reference, key)
        .ok()
        .flatten()
        .and_then(|record| answer_of(&record))
}

fn outcome_json(outcome: &Outcome) -> Value {
    serde_json::to_value(outcome).expect("an outcome is JSON")
}

/// Whether the call's tool was declared `pure` when the call was sent: then it may be
/// sent again after its result was lost. A tool declared nothing counts as mutating.
fn pure(record: &ToolCallRecord) -> bool {
    record.execution_mode.as_deref() == Some("pure")
}

/// The moment `at`, in milliseconds since the epoch, falls on the runtime's clock.
fn instant_at(at: u64) -> Instant {
    Instant::now() + Duration::from_millis(at.saturating_sub(crate::now().0))
}

/// A route the late-results feed of `provider` can be read through for the session
/// `reference`: the session's own, under its scope as it is now. A call's own result is
/// still told apart by the scope it was sent under.
fn late_source(
    runner: &Runner,
    reference: &str,
    provider: &str,
    sent_under: &SessionScope,
) -> Option<Arc<dyn LateSource>> {
    let plans = runner.plan_provider()?;
    let session = runner.session(reference).ok().flatten()?;
    let host = session.host.as_ref()?;
    let scope = session
        .launch
        .scope
        .clone()
        .unwrap_or_else(|| sent_under.clone());
    Some(Arc::new(RouteSource::opening(
        plans,
        provider,
        &host.native_id.0,
        Some(&session.session_bind()),
        scope,
    )))
}

/// How one wait for a keyed call's answer ended.
enum Settled {
    /// The call's answer.
    Answer(Value),
    /// Nothing yet.
    Pending,
    /// The call's task ended without an answer: its record says what became of it.
    Ended,
}

/// The call's record, as the lane running the call updates it.
#[derive(Clone)]
struct RecordLog {
    runner: Arc<Runner>,
    reference: String,
    key: String,
    incarnation: String,
    dispatches: u64,
    deadline: Instant,
    handed_back: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl CallLog for RecordLog {
    fn held(&self) {
        if let Err(error) = self.runner.tool_call_held(
            &self.reference,
            &self.key,
            &self.incarnation,
            self.dispatches,
        ) {
            tracing::warn!(target: "head_tools", key = %self.key, %error, "a held call's record was not updated");
        }
    }

    async fn withdrawal(&self, answer: &Value, outcome: Option<&Outcome>) {
        let outcome = outcome.map(outcome_json);
        write_outcome(&self.key, self.deadline + WITHDRAW_GRACE, || {
            if let Some(outcome) = &outcome {
                self.runner.settle_withdrawal(
                    &self.reference,
                    &self.key,
                    &self.incarnation,
                    self.dispatches,
                    answer,
                    outcome,
                )
            } else {
                self.runner.record_withdrawal(
                    &self.reference,
                    &self.key,
                    &self.incarnation,
                    self.dispatches,
                    answer,
                )
            }
        })
        .await;
    }

    fn late(&self, outcome: &Outcome) {
        if let Err(error) = self.runner.settle_tool_call(
            &self.reference,
            &self.key,
            &self.incarnation,
            self.dispatches,
            &outcome_json(outcome),
        ) {
            tracing::warn!(target: "head_tools", key = %self.key, %error, "a held call's late result was not recorded");
        }
    }

    async fn yielded(&self, call: &HandedBack, outcome: &Outcome) -> Option<NoticeDone> {
        let outcome = outcome_json(outcome);
        match write_outcome(&self.key, self.deadline, || {
            self.runner.settle_yielded_call(
                &self.reference,
                &self.key,
                &self.incarnation,
                self.dispatches,
                &outcome,
                call,
            )
        })
        .await
        {
            Some(true) => {
                self.handed_back.store(true, Ordering::Release);
                Some(noticed(
                    self.runner.clone(),
                    self.reference.clone(),
                    self.key.clone(),
                ))
            }
            // The notice may still be sent from memory, but is not owed by this record.
            _ => None,
        }
    }
}

/// What marks handed-back call `key`'s notice dealt with in its record.
fn noticed(runner: Arc<Runner>, reference: String, key: String) -> NoticeDone {
    Box::new(move || {
        if let Err(error) = runner.yielded_call_noticed(&reference, &key) {
            tracing::warn!(target: "head_tools", %key, %error, "a handed-back call's notice was not marked sent");
        }
    })
}

/// One sending of a keyed call to its provider.
struct Sending {
    dispatch: crate::runner::shutdown_tools::Dispatch,
    reference: String,
    key: String,
    /// The model's id for the call.
    call: String,
    /// The key the provider is sent.
    provider_key: String,
    incarnation: String,
    /// Which sending of the call this is.
    dispatches: u64,
    deadline: Instant,
    /// For a call sent again: the key it was last sent under, and the scope it was sent
    /// under. A result the provider stored for that sending before this one goes out is
    /// used instead.
    prior: Option<(String, SessionScope)>,
    cancelled: Arc<Mutex<bool>>,
    loop_ticket: Option<super::loops::Ticket>,
    remote: Option<(String, cortexkit_role_llm_runner::tool_routes::ToolRoute)>,
    pure: bool,
}

/// How sending a lost call again went.
enum Resend {
    /// Sent, or settled from a result its provider kept: the sender given carries its
    /// answer.
    Sent,
    /// Its record moved on meanwhile and says what the call's answer is.
    MovedOn,
    /// Its session's tools can't be reached now; it stays lost and is tried again by the
    /// next request for it.
    Later,
    /// It can't be sent as it was sent before; the sender is handed back.
    Impossible(watch::Sender<Option<Value>>),
}

#[derive(Clone, Copy)]
enum Recovery {
    Restart,
    Upgrade { late_results: bool },
}

impl Recovery {
    fn lose(
        self,
        runner: &Runner,
        reference: &str,
        record: &ToolCallRecord,
    ) -> Result<bool, crate::Error> {
        match self {
            Self::Restart => runner.lose_tool_call(
                reference,
                &record.call_key,
                &record.incarnation,
                record.dispatches,
            ),
            Self::Upgrade { .. } => runner.settle_tool_call(
                reference,
                &record.call_key,
                &record.incarnation,
                record.dispatches,
                &daemon_upgrade::unknown(),
            ),
        }
    }
}

impl HeadTools {
    /// One keyed plan tool call: started, waited on again, or stopped. Its record is read
    /// first, before any check of the session or its plan, so a call already sent is
    /// answered from its record whatever changed since.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn keyed_call(
        self: &Arc<Self>,
        target: NoticeTarget,
        reference: &str,
        session: &str,
        op: ToolOp,
        call: &str,
        key: &str,
        value: &Value,
    ) -> Result<Value, &'static str> {
        if op == ToolOp::Cancel {
            return self.keyed_cancel(reference, session, key).await;
        }
        let until = Instant::now() + Duration::from_millis(WAIT_SLICE_MS.load(Ordering::Relaxed));
        let asked = (op == ToolOp::Execute).then(|| Fingerprint::of(value));
        for _ in 0..LOOKS {
            let record = match self.runner.tool_call_record(reference, key) {
                Ok(record) => record,
                Err(_) => {
                    let map_key = (reference.to_owned(), key.to_owned());
                    let waiting = self.keyed.lock().unwrap().get(&map_key).map(|entry| {
                        if asked
                            .as_ref()
                            .is_some_and(|asked| *asked != entry.fingerprint)
                        {
                            Err(KEY_CONFLICT)
                        } else {
                            Ok(entry.answer.clone())
                        }
                    });
                    return match waiting {
                        Some(Ok(answer)) => Ok(self
                            .answer_of_wait(&map_key, answer, until)
                            .await
                            .unwrap_or_else(lost)),
                        Some(Err(reason)) => Err(reason),
                        None => Err("shim_unavailable"),
                    };
                }
            };
            let answer = match (record, &asked) {
                (None, Some(asked)) => {
                    self.start_keyed(
                        target.clone(),
                        reference,
                        session,
                        call,
                        key,
                        value,
                        asked,
                        until,
                    )
                    .await?
                }
                (None, None) => self.wait_unrecorded(reference, key, until).await,
                (Some(record), Some(asked)) if *asked != Fingerprint::of_record(&record) => {
                    return Err(KEY_CONFLICT)
                }
                (Some(record), _) => {
                    self.answer_recorded(target.clone(), reference, &record, until)
                        .await
                }
            };
            if let Some(answer) = answer {
                return Ok(answer);
            }
        }
        Ok(json!({"pending": true}))
    }

    /// A new key: the checks before a call starts, then the call's record, then the call.
    /// Answers `None` when another request recorded the key first, whose record then
    /// answers this one.
    #[allow(clippy::too_many_arguments)]
    async fn start_keyed(
        self: &Arc<Self>,
        target: NoticeTarget,
        reference: &str,
        session: &str,
        call: &str,
        key: &str,
        value: &Value,
        asked: &Fingerprint,
        until: Instant,
    ) -> Result<Option<Value>, &'static str> {
        let move_activity = self.begin_tool_write(reference)?;
        let map_key = (reference.to_owned(), key.to_owned());
        // The key is claimed before anything below waits, so a repeated `execute` that
        // comes while this one is still being checked waits on this call's answer.
        let (settled, answer, cancelled) = match self.claim(&map_key, asked.clone()) {
            Ok(claimed) => claimed,
            Err((_, claimed)) if claimed != *asked => return Err(KEY_CONFLICT),
            Err((already, _)) => {
                drop(move_activity);
                return Ok(self.answer_of_wait(&map_key, already, until).await);
            }
        };
        if let Some(reply) = self.interrupt_tool_answer(reference) {
            self.unclaim_keyed(&map_key, settled, &answer, Some(reply.clone()));
            return Ok(Some(reply));
        }
        // A call in a host message the store lacked when a restore's repair checked the
        // session may have been sent before the restore, whose record went with it: it is
        // answered that it may have run, and never sent.
        match self.runner.call_before_restore(reference, key) {
            Ok(false) => {}
            Ok(true) => {
                let reply = sent_before_restore();
                self.unclaim_keyed(&map_key, settled, &answer, Some(reply.clone()));
                return Ok(Some(reply));
            }
            Err(_) => {
                let reply = json!({"accepted": false, "reason": "shim_unavailable"});
                self.unclaim_keyed(&map_key, settled, &answer, Some(reply));
                return Err("shim_unavailable");
            }
        }
        let (lane, tool, handle) = match self.admit(reference, session, value).await {
            Ok(Admitted::Run { lane, tool, handle }) => (lane, tool, handle),
            Ok(Admitted::Answer(reply)) => {
                self.unclaim_keyed(&map_key, settled, &answer, Some(reply.clone()));
                return Ok(Some(reply));
            }
            Err(reason) => {
                let reply = (reason != crate::runner::steps::RECOVERING)
                    .then(|| json!({"accepted": false, "reason": reason}));
                self.unclaim_keyed(&map_key, settled, &answer, reply);
                return Err(reason);
            }
        };
        let crate::native_tools::tool_routes::Dispatch {
            facts,
            args,
            choice,
        } = match lane.resolve_dispatch(&tool, &value["args"]) {
            Ok(dispatch) => dispatch,
            Err(outcome) => {
                let reply = json!({"result": outcome});
                self.unclaim_keyed(&map_key, settled, &answer, Some(reply.clone()));
                return Ok(Some(reply));
            }
        };
        let mode = self.execution_mode(session, &facts.module_id, &tool).await;
        let pure_call = mode == Some(ExecutionMode::Pure);
        let step = key
            .strip_suffix(call)
            .and_then(|prefix| prefix.strip_suffix('/'));
        let loop_ticket = match self.begin_loop_call(reference, &tool, &args, step) {
            Ok(ticket) => ticket,
            Err(reply) => {
                self.unclaim_keyed(&map_key, settled, &answer, Some(reply.clone()));
                return Ok(Some(reply));
            }
        };
        let record = ToolCallRecord {
            call_key: key.to_owned(),
            tool_call_id: call.to_owned(),
            incarnation: self.incarnation.clone(),
            provider: facts.module_id.clone(),
            tool_route: choice,
            tool: tool.clone(),
            schema_pin: facts.schema_pin.clone(),
            args_digest: asked.args_digest.clone(),
            args: (pure_call || args != value["args"]).then(|| args.clone()),
            execution_mode: mode
                .and_then(|mode| serde_json::to_value(mode).ok())
                .and_then(|mode| mode.as_str().map(str::to_owned)),
            scope: serde_json::to_string(&facts.scope).expect("a scope is JSON"),
            deadline_at: crate::now().0 + facts.deadline_ms + RELAY_MARGIN_MS,
            state: CallState::Dispatched,
            outcome: None,
            provider_key: key.to_owned(),
            dispatches: 1,
            withdrawal: None,
        };
        // Pi's call key prefixes the reply id with the native session; OpenCode's
        // starts with the reply id itself. The restart exclusion set names replies.
        let reply = step.map(|step| {
            step.strip_prefix(session)
                .and_then(|tail| tail.strip_prefix('/'))
                .unwrap_or(step)
        });
        let dispatch = match self.runner.record_new_tool_call(reference, &record, reply) {
            Ok(crate::runner::NewCall::Recorded(dispatch)) => dispatch,
            Ok(crate::runner::NewCall::AlreadyRecorded) => {
                self.unclaim_keyed(&map_key, settled, &answer, None);
                return Ok(None);
            }
            Ok(crate::runner::NewCall::CutByRestart) => {
                let reply = cut_by_restart();
                self.unclaim_keyed(&map_key, settled, &answer, Some(reply.clone()));
                return Ok(Some(reply));
            }
            Err(_) => {
                let reply = json!({"accepted": false, "reason": "shim_unavailable"});
                self.unclaim_keyed(&map_key, settled, &answer, Some(reply));
                return Err("shim_unavailable");
            }
        };
        // The dispatched record now supplies the busy reason, even if nobody is waiting.
        drop(move_activity);
        self.send_keyed(
            target,
            Sending {
                dispatch,
                reference: reference.to_owned(),
                key: key.to_owned(),
                call: call.to_owned(),
                provider_key: key.to_owned(),
                incarnation: self.incarnation.clone(),
                dispatches: 1,
                deadline: instant_at(record.deadline_at - RELAY_MARGIN_MS),
                prior: None,
                cancelled,
                loop_ticket,
                remote: record
                    .remote_route()
                    .cloned()
                    .map(|route| (facts.module_id, route)),
                pure: pure_call,
            },
            lane,
            tool,
            handle,
            args,
            settled,
        );
        Ok(self.answer_of_wait(&map_key, answer, until).await)
    }

    /// A `wait` for a key with no record: the call is still being checked, or unknown.
    async fn wait_unrecorded(&self, reference: &str, key: &str, until: Instant) -> Option<Value> {
        let map_key = (reference.to_owned(), key.to_owned());
        let answer = self
            .keyed
            .lock()
            .unwrap()
            .get(&map_key)
            .map(|entry| entry.answer.clone());
        match answer {
            Some(answer) => self.answer_of_wait(&map_key, answer, until).await,
            None => Some(json!({"accepted": false, "reason": "unknown_call"})),
        }
    }

    /// A recorded call's answer: from its record, or, while it is out, from waiting on it
    /// up to `until`. `None` when the record moved on meanwhile.
    async fn answer_recorded(
        self: &Arc<Self>,
        target: NoticeTarget,
        reference: &str,
        record: &ToolCallRecord,
        until: Instant,
    ) -> Option<Value> {
        if let Some(answer) = answer_of(record) {
            return Some(answer);
        }
        let map_key = (reference.to_owned(), record.call_key.clone());
        let waiting = self
            .keyed
            .lock()
            .unwrap()
            .get(&map_key)
            .map(|entry| entry.answer.clone());
        if let Some(answer) = waiting {
            return self.answer_of_wait(&map_key, answer, until).await;
        }
        if record.incarnation == self.incarnation || record.withdrawal_retry_at().is_some() {
            // This instance sent the call and no longer waits on it here: the record is
            // a moment ahead of the wait being entered, or the task sending the call
            // ended without an outcome. The call is not taken up again before the module
            // restarts.
            return Some(if crate::now().0 >= record.deadline_at {
                lost()
            } else {
                json!({"pending": true})
            });
        }
        // An earlier run of the module sent the call, and startup left it alone while it
        // couldn't tell whether the host outlived the restart: a run the restart cut has
        // its unanswered calls settled by the cut's seal instead (`Runner::seal_restart_cut`).
        // A host asking for the call again did outlive it, so the call is taken up now as
        // startup took it up before restart resume: a read-only call is resent below, any
        // other is withdrawn from its provider here.
        if self.runner.resume_after_restart()
            && record.state == CallState::Dispatched
            && !pure(record)
        {
            let answer = self.take_up_inherited(reference.to_owned(), record.clone(), false)?;
            return self.answer_of_wait(&map_key, answer, until).await;
        }
        // An earlier run of the module sent the call, and its provider's direct answer
        // went with that run. One its provider never said it holds is lost: a read-only
        // one at once, any other once its answer is overdue, until when a result its
        // provider kept may still come on the late-results feed.
        let lost = record.state == CallState::Dispatched
            && (pure(record) || crate::now().0 >= record.deadline_at);
        if lost {
            return self.lost_call(Some(target), reference, record, until).await;
        }
        let answer = self.attach(reference, record);
        self.answer_of_wait(&map_key, answer, until).await
    }

    /// Wait up to `until` for a keyed call's answer: the answer, collected, or
    /// `{"pending": true}`; `None` when the call's task ended without one.
    async fn answer_of_wait(
        &self,
        map_key: &(String, String),
        answer: watch::Receiver<Option<Value>>,
        until: Instant,
    ) -> Option<Value> {
        match self.settle_keyed(map_key, answer, until).await {
            Settled::Answer(answer) => Some(answer),
            Settled::Pending => Some(json!({"pending": true})),
            Settled::Ended => None,
        }
    }

    /// Wait up to `until` for a keyed call's answer. A collected answer stays in memory
    /// for [`UNCOLLECTED`] in case its durable write failed.
    async fn settle_keyed(
        &self,
        map_key: &(String, String),
        mut answer: watch::Receiver<Option<Value>>,
        until: Instant,
    ) -> Settled {
        let settled = match tokio::time::timeout_at(until, answer.wait_for(Option::is_some)).await {
            Err(_) => return Settled::Pending,
            Ok(Ok(value)) => value.clone(),
            Ok(Err(_)) => None,
        };
        if settled.is_none() {
            self.release(map_key, &answer);
        }
        settled.map_or(Settled::Ended, Settled::Answer)
    }

    /// Release the key a call claimed but never sent: a request waiting on `answer` gets
    /// `reply`, or reads the key's record again when there is none.
    fn unclaim_keyed(
        &self,
        map_key: &(String, String),
        settled: watch::Sender<Option<Value>>,
        answer: &watch::Receiver<Option<Value>>,
        reply: Option<Value>,
    ) {
        if let Some(reply) = reply {
            let _ = settled.send(Some(reply));
        }
        drop(settled);
        self.release(map_key, answer);
    }

    /// Wait on a new channel for the call `map_key` names, unless this instance already
    /// waits on it: then that wait's answer is handed back instead. One instance never
    /// takes up one call twice at once.
    #[allow(clippy::type_complexity)]
    fn claim(
        &self,
        map_key: &(String, String),
        fingerprint: Fingerprint,
    ) -> Result<
        (
            watch::Sender<Option<Value>>,
            watch::Receiver<Option<Value>>,
            Arc<Mutex<bool>>,
        ),
        (watch::Receiver<Option<Value>>, Fingerprint),
    > {
        let mut keyed = self.keyed.lock().unwrap();
        if let Some(entry) = keyed.get(map_key) {
            return Err((entry.answer.clone(), entry.fingerprint.clone()));
        }
        let (settled, answer) = watch::channel(None);
        let cancelled = Arc::new(Mutex::new(false));
        keyed.insert(
            map_key.clone(),
            KeyedEntry {
                answer: answer.clone(),
                fingerprint,
                cancelled: cancelled.clone(),
            },
        );
        Ok((settled, answer, cancelled))
    }

    pub(super) fn keyed_answers_of(&self, reference: &str) -> Vec<watch::Receiver<Option<Value>>> {
        self.keyed
            .lock()
            .unwrap()
            .iter()
            .filter(|((found, _), _)| found == reference)
            .map(|(_, call)| call.answer.clone())
            .collect()
    }

    /// Stop waiting on `answer` for the call `map_key` names.
    fn release(&self, map_key: &(String, String), answer: &watch::Receiver<Option<Value>>) {
        let mut keyed = self.keyed.lock().unwrap();
        if keyed
            .get(map_key)
            .is_some_and(|entry| entry.answer.same_channel(answer))
        {
            keyed.remove(map_key);
        }
    }

    /// Forget `answer` as what this instance waits on for `map_key` once it has been
    /// settled for [`UNCOLLECTED`].
    fn forget_uncollected(
        &self,
        map_key: (String, String),
        mut answer: watch::Receiver<Option<Value>>,
    ) {
        let keyed = self.keyed.clone();
        tokio::spawn(async move {
            let _ = answer.wait_for(Option::is_some).await;
            tokio::time::sleep(UNCOLLECTED).await;
            let mut keyed = keyed.lock().unwrap();
            if keyed
                .get(&map_key)
                .is_some_and(|entry| entry.answer.same_channel(&answer))
            {
                keyed.remove(&map_key);
            }
        });
    }

    /// Send a keyed call to its provider apart from the request that asked for it. Try
    /// to record the outcome before publishing it to `settled`; if the write cannot
    /// finish, publish the in-memory outcome instead.
    #[allow(clippy::too_many_arguments)]
    fn send_keyed(
        self: &Arc<Self>,
        target: NoticeTarget,
        mut sending: Sending,
        lane: Arc<Lane>,
        tool: String,
        handle: thalamus_harness::contract::SessionHandle,
        args: Value,
        settled: watch::Sender<Option<Value>>,
    ) {
        let runner = self.runner.clone();
        let transport = self.transport.clone();
        let ledger = self.ledger.clone();
        let keyed = self.keyed.clone();
        let carrier = self.carrier;
        let tools = Arc::downgrade(self);
        let calling = self.calling(&handle.native_id.0, &sending.provider_key, &lane);
        // From here the call is out, and the session's next model request carries its
        // result, which decides how a queued send may go out (`runner::dispatched_calls`).
        runner.plan_call_dispatched(&sending.reference, &sending.key);
        tokio::spawn(async move {
            let loop_ticket = sending.loop_ticket.take();
            let sent = &sending;
            let prior_outcome = Mutex::new(None);
            let dispatch = |module: &str, pin: &str| -> Result<(), ()> {
                if let Some((prior_key, scope)) = &sent.prior {
                    if let Some(result) =
                        stored_late_result(&ledger, module, prior_key, scope, carrier)
                    {
                        // The provider kept the earlier sending's result after all: it is
                        // the call's outcome, and the call isn't sent again.
                        *prior_outcome.lock().unwrap() = Some(bounded_late(result));
                        return Err(());
                    }
                }
                transport
                    .record_call_dispatch(&sent.reference, &sent.key, module, pin)
                    .map_err(|_| ())
            };
            let log = Arc::new(RecordLog {
                runner: runner.clone(),
                reference: sent.reference.clone(),
                key: sent.key.clone(),
                incarnation: sent.incarnation.clone(),
                dispatches: sent.dispatches,
                deadline: sent.deadline,
                handed_back: Default::default(),
            });
            let late_ready = Arc::new(tokio::sync::Notify::new());
            let execute = async {
                let position = runner
                    .model_tool_position(&sent.reference, &sent.key, &sent.call)
                    .await;
                let step = |provider: &str| {
                    let position = position.as_ref()?;
                    let prefix = sent.key.strip_suffix(&sent.call)?;
                    let mut records = runner
                        .sibling_records(
                            &sent.reference,
                            position
                                .earlier
                                .iter()
                                .map(|call| format!("{prefix}{}", call.id)),
                        )
                        .ok()?
                        .into_iter();
                    let lifetime = transport.lifetime(&sent.reference).ok().flatten();
                    use crate::native_tools::step;
                    Some(step::for_provider(position, |call| {
                        step::head_sibling(provider, call, records.next().flatten(), || {
                            if lifetime.as_ref().is_some_and(|lifetime| {
                                lifetime.removed.contains(&call.name)
                                    || lifetime.withheld.contains(&call.name)
                            }) {
                                return None;
                            }
                            lane.resolve_dispatch(&call.name, &call.arguments)
                                .ok()
                                .map(|dispatch| dispatch.facts.module_id)
                        })
                    }))
                };
                let identity = CallIdentity {
                    tool_call_id: &sent.call,
                    call_key: &sent.provider_key,
                    record: Some(&dispatch),
                    step: Some(&step),
                    log: Some(log.clone()),
                    cancelled: Some(&sent.cancelled),
                    upgrade: Some(&runner.daemon_upgrade),
                    late_ready: Some(late_ready.clone()),
                };
                match &sent.remote {
                    Some((provider, route)) => {
                        lane.execute_routed(
                            target.clone(),
                            handle,
                            &tool,
                            identity,
                            args,
                            (provider, route),
                            sent.pure,
                        )
                        .await
                    }
                    None => {
                        lane.execute_identified(target.clone(), handle, &tool, identity, args)
                            .await
                    }
                }
            };
            let (outcome, publish_by) = tokio::select! {
                biased;
                outcome = execute => (outcome, None),
                Some(deadline) = sent.dispatch.shutdown_result() => (
                    Outcome::unknown("provider_route_closed", json!({"cause": "route_closed"})),
                    Some(deadline),
                ),
            };
            drop(calling);
            // A stored result found just before dispatch replaces the lane's refusal.
            // Keep it until recording the outcome and taking the provider's stored
            // late result can commit together.
            let outcome = prior_outcome.into_inner().unwrap().unwrap_or(outcome);
            if matches!(outcome, Outcome::UpgradeCutoff) {
                if let Some(tools) = tools.upgrade() {
                    tools
                        .take_up_after_upgrade(target, sent, &lane, settled)
                        .await;
                }
                return;
            }
            let publish_by = if matches!(outcome, Outcome::OutcomeUnknown { .. }) {
                if publish_by.is_none() && sent.dispatch.waits_for_shutdown_result() {
                    sent.dispatch.shutdown_result().await
                } else {
                    publish_by
                }
            } else {
                None
            };
            let mut outcome = outcome_json(&outcome);
            if let Some(ticket) = loop_ticket {
                // Include guidance in the outcome itself, so a replay gives the host
                // the same answer without rebuilding the in-memory streak.
                ticket.answered(&mut outcome);
            }
            let settle = if publish_by.is_some() {
                Runner::settle_shutdown_tool_call
            } else {
                Runner::settle_tool_call
            };
            let committed = write_outcome(&sent.key, publish_by.unwrap_or(sent.deadline), || {
                settle(
                    &runner,
                    &sent.reference,
                    &sent.key,
                    &sent.incarnation,
                    sent.dispatches,
                    &outcome,
                )
            })
            .await;
            let recorded = recorded_answer(&runner, &sent.reference, &sent.key);
            let known = recorded
                .as_ref()
                .is_some_and(|answer| crate::runner::shutdown_tools::known(&answer["result"]));
            let answer = recorded.unwrap_or_else(|| {
                if publish_by.is_some()
                    || (committed == Some(false)
                        && outcome["outcome"] == "outcome_unknown"
                        && runner.daemon_shutdown_fenced())
                {
                    // Don't send a result that failed to become durable. Shutdown
                    // sealing will treat the missing result as an unanswered call.
                    json!({"pending": true})
                } else if committed == Some(false) {
                    lost()
                } else {
                    crate::native_tools::tool_routes::annotate(
                        &mut outcome,
                        sent.remote.as_ref().map(|(_, route)| route),
                    );
                    json!({"result": outcome})
                }
            });
            if answer["result"]["outcome"] == "cancelled" {
                runner.plan_call_cancelled(&sent.reference, &sent.key);
            }
            let _ = settled.send(Some(answer));
            late_ready.notify_one();
            if let Some(deadline) = publish_by.filter(|_| committed == Some(true)) {
                runner
                    .wait_for_shutdown_result_journal(&sent.reference, &sent.key, deadline)
                    .await;
            }
            // Keep the answer briefly for a host that loses the reply even when no
            // durable copy could be written.
            let map_key = (sent.reference.clone(), sent.key.clone());
            sending
                .dispatch
                .finished(known, log.handed_back.load(Ordering::Acquire));
            tokio::time::sleep(UNCOLLECTED).await;
            let mut keyed = keyed.lock().unwrap();
            if keyed
                .get(&map_key)
                .is_some_and(|current| current.answer.same_channel(&settled.subscribe()))
            {
                keyed.remove(&map_key);
            }
        });
    }

    /// The original waiter owns this call through the reconnect. Unlike startup, it
    /// already owns the key and must pass the same answer channel to recovery.
    fn take_up_after_upgrade<'a>(
        self: &'a Arc<Self>,
        target: NoticeTarget,
        sent: &'a Sending,
        lane: &'a Lane,
        settled: watch::Sender<Option<Value>>,
    ) -> futures_util::future::BoxFuture<'a, ()> {
        Box::pin(async move {
            self.forget_uncollected(
                (sent.reference.clone(), sent.key.clone()),
                settled.subscribe(),
            );
            let record = loop {
                match self.runner.tool_call_record(&sent.reference, &sent.key) {
                    Ok(Some(record))
                        if record.state.open()
                            && record.incarnation == sent.incarnation
                            && record.dispatches == sent.dispatches =>
                    {
                        break record
                    }
                    Ok(record) => {
                        let answer = record
                            .as_ref()
                            .and_then(answer_of)
                            .unwrap_or_else(|| json!({"result": daemon_upgrade::unknown()}));
                        let _ = settled.send(Some(answer));
                        return;
                    }
                    Err(error) => {
                        let next = Instant::now() + OUTCOME_COMMIT_RETRY;
                        if next >= sent.deadline {
                            tracing::warn!(target: "head_tools", key = %sent.key, %error, "the deadline passed while reading an upgrade held call's record");
                            let _ =
                                settled.send(Some(json!({"result": daemon_upgrade::unknown()})));
                            return;
                        }
                        tokio::time::sleep_until(next).await;
                    }
                }
            };
            let upgrade = &self.runner.daemon_upgrade;
            let _held = upgrade.hold(
                &sent.reference,
                self.runner.active_run_id(&sent.reference),
                cortexkit_role_llm_runner::run::HeldCall::new(
                    &record.call_key,
                    &record.tool,
                    &record.provider,
                    daemon_upgrade::CAUSE,
                    crate::now().0,
                ),
                record.dispatches,
            );
            let recovery = Recovery::Upgrade {
                late_results: lane.has_late_results(&record.provider),
            };
            if !upgrade.wait_clear(sent.deadline).await {
                settle_recovered(
                    &self.runner,
                    &sent.reference,
                    &record,
                    &settled,
                    None,
                    recovery,
                )
                .await;
                if lane.has_late_results(&record.provider) {
                    watch_recovered_late(
                        &self.runner,
                        &self.ledger,
                        self.carrier,
                        &sent.reference,
                        &record,
                        target,
                        std::future::pending(),
                    );
                }
                return;
            }
            if record.withdrawal_retry_at().is_some() {
                self.resume_unanswered(sent.reference.clone(), record, settled, recovery)
                    .await;
            } else if record.state == CallState::Held {
                await_late(
                    self.runner.clone(),
                    self.ledger.clone(),
                    self.carrier,
                    sent.reference.clone(),
                    record,
                    settled,
                    recovery,
                    target,
                )
                .await;
            } else if pure(&record) {
                let taken_up = self
                    .resend_or_lose(
                        Some(target),
                        &sent.reference,
                        &record,
                        settled.clone(),
                        sent.cancelled.clone(),
                        recovery,
                    )
                    .await;
                if taken_up != Some(true) {
                    settle_recovered(
                        &self.runner,
                        &sent.reference,
                        &record,
                        &settled,
                        None,
                        recovery,
                    )
                    .await;
                }
            } else {
                self.resume_unanswered(sent.reference.clone(), record, settled, recovery)
                    .await;
            }
        })
    }

    /// Wait, apart from any request, for the result of a call an earlier run of the
    /// module sent ([`await_late`]). A request already waiting for it here is joined.
    fn attach(&self, reference: &str, record: &ToolCallRecord) -> watch::Receiver<Option<Value>> {
        let map_key = (reference.to_owned(), record.call_key.clone());
        let (settled, answer, _) = match self.claim(&map_key, Fingerprint::of_record(record)) {
            Ok(claimed) => claimed,
            Err((already, _)) => return already,
        };
        tokio::spawn(await_late(
            self.runner.clone(),
            self.ledger.clone(),
            self.carrier,
            reference.to_owned(),
            record.clone(),
            settled,
            Recovery::Restart,
            self.notice_target(reference),
        ));
        self.forget_uncollected(map_key, answer.clone());
        answer
    }

    /// Ask on the scope and provider key recorded at dispatch, not the session's
    /// current scope or plan. The module's route is stamped with the same carrier.
    async fn withdraw_inherited(
        &self,
        reference: &str,
        record: &ToolCallRecord,
        pending: &mut bool,
        log: &RecordLog,
    ) -> Option<Result<Value, String>> {
        let scope = serde_json::from_str::<SessionScope>(&record.scope).ok()?;
        let plans = self.runner.plan_provider()?;
        let session = self.runner.session(reference).ok().flatten()?;
        let bind = session.session_bind().identity;
        let withdrawal = Withdrawal {
            plans: plans.as_ref(),
            bind: &bind,
            scope: &scope,
            provider: &record.provider,
            key: &record.provider_key,
            carrier: self.carrier,
        };
        Some(
            request_withdraw(
                None,
                || withdrawal.open(),
                withdrawal.arguments(),
                pending,
                Some(log),
            )
            .await,
        )
    }

    async fn resume_unanswered(
        self: &Arc<Self>,
        reference: String,
        record: ToolCallRecord,
        settled: watch::Sender<Option<Value>>,
        recovery: Recovery,
    ) {
        let deadline = instant_at(record.deadline_at.saturating_sub(RELAY_MARGIN_MS));
        let until = instant_at(record.deadline_at);
        let log = RecordLog {
            runner: self.runner.clone(),
            reference: reference.clone(),
            key: record.call_key.clone(),
            incarnation: record.incarnation.clone(),
            dispatches: record.dispatches,
            deadline,
            handed_back: Default::default(),
        };
        let mut withdrawal = tokio::spawn({
            let (tools, reference, record, log) =
                (self.clone(), reference.clone(), record.clone(), log.clone());
            async move {
                let retry_at = record.withdrawal_retry_at();
                let mut pending = retry_at.is_some();
                if let Some(retry_at) = retry_at {
                    let wait = retry_at.saturating_sub(crate::now().0).min(60_000);
                    tokio::time::sleep(Duration::from_millis(wait)).await;
                }
                let reply = tools
                    .withdraw_inherited(&reference, &record, &mut pending, &log)
                    .await;
                (reply, pending)
            }
        });
        let (reply, pending) = match tokio::time::timeout_at(until, &mut withdrawal).await {
            Ok(result) => result.unwrap_or((None, false)),
            Err(_) => {
                let outcome =
                    Outcome::unknown("withdraw_unanswered", json!({"cause": "withdraw_deadline"}));
                let publish = if matches!(recovery, Recovery::Restart)
                    && record.state == CallState::Dispatched
                    && !pure(&record)
                {
                    None
                } else {
                    Some(&outcome)
                };
                settle_recovered(
                    &self.runner,
                    &reference,
                    &record,
                    &settled,
                    publish,
                    recovery,
                )
                .await;
                watch_recovered_late(
                    &self.runner,
                    &self.ledger,
                    self.carrier,
                    &reference,
                    &record,
                    self.notice_target(&reference),
                    async move {
                        if let Ok((Some(Ok(reply)), _)) = withdrawal.await {
                            if let Ok(Ok(outcome)) =
                                WithdrawAnswer::decode(withdraw_answer_body(&reply))
                                    .map(withdraw_result)
                            {
                                return outcome;
                            }
                        }
                        std::future::pending().await
                    },
                );
                return;
            }
        };
        if pending && matches!(recovery, Recovery::Restart) {
            if let Some(reply) = reply {
                let outcome = finish_withdrawal(reply, Some(&log), bounded_late).await;
                let answer = recorded_answer(&self.runner, &reference, &record.call_key)
                    .unwrap_or_else(|| json!({"result": outcome}));
                let _ = settled.send(Some(answer));
                if matches!(outcome, Outcome::OutcomeUnknown { .. }) {
                    watch_recovered_late(
                        &self.runner,
                        &self.ledger,
                        self.carrier,
                        &reference,
                        &record,
                        self.notice_target(&reference),
                        std::future::pending(),
                    );
                }
                return;
            }
        }
        let (runner, ledger, carrier) = (self.runner.clone(), self.ledger.clone(), self.carrier);
        let reply = reply.and_then(Result::ok);
        let answer = reply.as_ref().and_then(|body| {
            let decode_kind = match WithdrawAnswer::decode(withdraw_answer_body(body)) {
                Ok(WithdrawAnswer::Unclassified { .. }) => "unclassified",
                Err(WithdrawDecodeError::NotAnObject) => "not_an_object",
                Err(WithdrawDecodeError::MissingAnswer) => "missing_answer",
                Err(WithdrawDecodeError::BadMember { .. }) => "bad_member",
                Ok(answer) => return Some(answer),
            };
            tracing::warn!(target: "head_tools", provider = %record.provider,
                key = %record.call_key, reply_bytes = body.to_string().len(), decode_kind,
                "an inherited call's withdrawal returned an unreadable answer");
            None
        });
        let outcome = match answer.map(withdraw_result) {
            Some(Ok(outcome)) => Some(bounded_late(outcome)),
            Some(Err(WithdrawAnswer::Withdrawn | WithdrawAnswer::Refused { .. })) => {
                Some(Outcome::ProviderError {
                    code: "call_not_run".into(),
                    message:
                        "The call never reached its tool and did not run, so it is safe to repeat."
                            .into(),
                    detail: Value::Null,
                })
            }
            // The provider has no record now, not proof that the call never ran.
            Some(Err(WithdrawAnswer::UnknownCall)) => None,
            _ => {
                let target = self.notice_target(&reference);
                return await_late(
                    runner, ledger, carrier, reference, record, settled, recovery, target,
                )
                .await;
            }
        };
        settle_recovered(
            &runner,
            &reference,
            &record,
            &settled,
            outcome.as_ref(),
            recovery,
        )
        .await;
        if outcome.is_none() {
            watch_recovered_late(
                &self.runner,
                &self.ledger,
                self.carrier,
                &reference,
                &record,
                self.notice_target(&reference),
                std::future::pending(),
            );
        }
    }

    /// A call an earlier run of the module sent whose result was lost ([`Self::resend_or_lose`]),
    /// answered within `until`. `None` when its record moved on meanwhile.
    async fn lost_call(
        self: &Arc<Self>,
        target: Option<NoticeTarget>,
        reference: &str,
        record: &ToolCallRecord,
        until: Instant,
    ) -> Option<Value> {
        let map_key = (reference.to_owned(), record.call_key.clone());
        let (settled, answer, cancelled) =
            match self.claim(&map_key, Fingerprint::of_record(record)) {
                Ok(claimed) => claimed,
                Err((already, _)) => return self.answer_of_wait(&map_key, already, until).await,
            };
        let taken_up = self
            .resend_or_lose(
                target,
                reference,
                record,
                settled,
                cancelled,
                Recovery::Restart,
            )
            .await;
        if taken_up != Some(true) {
            self.release(&map_key, &answer);
        }
        match taken_up {
            Some(true) => {
                self.forget_uncollected(map_key.clone(), answer.clone());
                self.answer_of_wait(&map_key, answer, until).await
            }
            Some(false) => None,
            None => Some(json!({"pending": true})),
        }
    }

    /// A call an earlier run of the module sent whose result was lost: sent again when
    /// its tool was declared `pure` when it was sent and it can still be sent as it was
    /// then; otherwise recorded lost, so it is answered that it may have run and never
    /// sent again. The caller has claimed the call's key ([`Self::claim`]) for the wait
    /// `settled` answers. Answers whether `settled` carries the call's answer; when it
    /// doesn't, the record moved on meanwhile and says what the answer is. `None` when the
    /// call can't be sent again now but may be later.
    async fn resend_or_lose(
        self: &Arc<Self>,
        target: Option<NoticeTarget>,
        reference: &str,
        record: &ToolCallRecord,
        settled: watch::Sender<Option<Value>>,
        cancelled: Arc<Mutex<bool>>,
        recovery: Recovery,
    ) -> Option<bool> {
        let settled = if pure(record) {
            match self
                .resend(target, reference, record, settled, cancelled)
                .await
            {
                Resend::Sent => return Some(true),
                Resend::MovedOn => return Some(false),
                Resend::Later => return None,
                Resend::Impossible(settled) => settled,
            }
        } else {
            settled
        };
        match recovery.lose(&self.runner, reference, record) {
            Ok(true) => {
                let _ = settled.send(Some(match recovery {
                    Recovery::Restart => lost(),
                    Recovery::Upgrade { .. } => json!({"result": daemon_upgrade::unknown()}),
                }));
                Some(true)
            }
            _ => Some(false),
        }
    }

    /// Send a lost read-only call again, under the key [`ToolCallRecord::provider_key_for`]
    /// names, as it was sent before: the session still served, and its lane offering the
    /// tool from the same module under the same schema pin. A result the provider kept
    /// for the earlier sending, read from its late-results feed before the call goes out,
    /// is used instead. Provider notices about the call go to `target`, or to the
    /// session on this instance's host.
    async fn resend(
        self: &Arc<Self>,
        target: Option<NoticeTarget>,
        reference: &str,
        record: &ToolCallRecord,
        settled: watch::Sender<Option<Value>>,
        cancelled: Arc<Mutex<bool>>,
    ) -> Resend {
        let (Some(args), Ok(scope)) = (
            record.args.clone(),
            serde_json::from_str::<SessionScope>(&record.scope),
        ) else {
            return Resend::Impossible(settled);
        };
        let session = match self.runner.session(reference) {
            Ok(Some(session)) if session.ended_reason.is_none() && session.expired_at.is_none() => {
                session
            }
            _ => return Resend::Impossible(settled),
        };
        let Some(handle) = session.host.clone() else {
            return Resend::Impossible(settled);
        };
        if let Some(source) = late_source(&self.runner, reference, &record.provider, &scope) {
            read_late_once(&self.ledger, &record.provider, source, LATE_CHECK).await;
        }
        if let Some(result) = stored_late_result(
            &self.ledger,
            &record.provider,
            &record.provider_key,
            &scope,
            self.carrier,
        ) {
            let outcome = bounded_late(result);
            return match self.runner.settle_tool_call(
                reference,
                &record.call_key,
                &record.incarnation,
                record.dispatches,
                &outcome_json(&outcome),
            ) {
                Ok(true) => {
                    let _ =
                        settled.send(recorded_answer(&self.runner, reference, &record.call_key));
                    Resend::Sent
                }
                _ => Resend::MovedOn,
            };
        }
        let Ok((lane, _)) = self.lane(reference, &handle.native_id.0).await else {
            return Resend::Later;
        };
        let target = target.unwrap_or_else(|| self.notice_target(reference));
        let Some(facts) = lane.frozen_destination(
            &record.tool,
            &args,
            &record.provider,
            &record.schema_pin,
            record.remote_route(),
        ) else {
            return Resend::Impossible(settled);
        };
        let deadline_ms = facts.deadline_ms;
        // The caller already waits on the call here, so a request that reads the record
        // naming this instance finds the wait. Should the record have moved on, `settled`
        // is dropped unsent and the request reads the record again.
        let (provider_key, dispatch) = match self.runner.resend_tool_call(
            reference,
            &record.call_key,
            (&record.incarnation, record.dispatches),
            &self.incarnation,
            crate::now().0 + deadline_ms + RELAY_MARGIN_MS,
        ) {
            Ok(Some(attempt)) => attempt,
            _ => return Resend::MovedOn,
        };
        self.send_keyed(
            target,
            Sending {
                dispatch,
                reference: reference.to_owned(),
                key: record.call_key.clone(),
                call: record.tool_call_id.clone(),
                provider_key,
                incarnation: self.incarnation.clone(),
                dispatches: record.dispatches + 1,
                deadline: Instant::now() + Duration::from_millis(deadline_ms),
                prior: Some((record.provider_key.clone(), scope)),
                cancelled,
                loop_ticket: None,
                remote: record
                    .remote_route()
                    .cloned()
                    .map(|route| (record.provider.clone(), route)),
                pure: true,
            },
            lane,
            record.tool.clone(),
            handle,
            args,
            settled,
        );
        Resend::Sent
    }

    /// A `cancel` of a keyed call. Only a call this instance sent runs in its lane; one an
    /// earlier run of the module sent can't be reached any more, and its record waits on.
    async fn keyed_cancel(
        &self,
        reference: &str,
        session: &str,
        key: &str,
    ) -> Result<Value, &'static str> {
        let _move_activity = self.begin_tool_write(reference)?;
        let record = self
            .runner
            .tool_call_record(reference, key)
            .map_err(|_| "shim_unavailable")?;
        let claimed = self
            .keyed
            .lock()
            .unwrap()
            .get(&(reference.to_owned(), key.to_owned()))
            .map(|entry| {
                *entry.cancelled.lock().unwrap() = true;
            })
            .is_some();
        if record.is_none() && !claimed {
            return Ok(json!({"accepted": false, "reason": "unknown_call"}));
        }
        // The host stopped waiting for the call, so no result of it follows.
        self.runner.plan_call_cancelled(reference, key);
        let running_here = record
            .as_ref()
            .is_none_or(|record| record.state.open() && record.incarnation == self.incarnation);
        if running_here {
            // The lane the call runs in knows it by the key its provider was sent; after
            // a plan change that is no longer the session's lane.
            self.cancel_running(
                session,
                record.as_ref().map_or(key, |record| &record.provider_key),
            )
            .await;
        }
        Ok(json!({"accepted": true}))
    }

    /// The execution mode `module` declared for `tool` in the daemon's catalog, as read
    /// once for the session's lane: a call records it when it is sent, and only a call of
    /// a `pure` tool is ever sent again. `None` when the daemon declares none or can't be
    /// read, which counts as mutating. A failed read is not kept, so the next call asks
    /// the daemon again rather than counting every later call as mutating.
    async fn execution_mode(
        &self,
        session: &str,
        module: &str,
        tool: &str,
    ) -> Option<ExecutionMode> {
        let cached = self.modes.lock().unwrap().get(session).cloned();
        let modes = match cached {
            Some(modes) => modes,
            None => {
                let read = match self.runner.plan_provider() {
                    Some(plans) => plans.execution_modes().await.ok(),
                    None => None,
                };
                match read {
                    Some(read) => self
                        .modes
                        .lock()
                        .unwrap()
                        .entry(session.to_owned())
                        .or_insert_with(|| Arc::new(read))
                        .clone(),
                    None => Arc::new(Vec::new()),
                }
            }
        };
        modes
            .iter()
            .find(|(declared_module, declared_tool, _)| {
                declared_module == module && declared_tool == tool
            })
            .map(|(_, _, mode)| *mode)
    }

    /// Take up calls left open by an earlier run of the module. Resume pending
    /// withdrawals before taking up the original call. Otherwise a held call waits on
    /// the late-results feed; a lost read-only call may be resent. Other unanswered
    /// calls ask the provider to withdraw before falling back to the feed. Old tombstones go.
    pub(super) fn resume(self: &Arc<Self>) {
        let Some(host) = self.host.clone() else {
            return;
        };
        if tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        if let Err(error) = self.runner.prune_tool_call_tombstones() {
            tracing::warn!(target: "head_tools", %error, "old call records were not pruned");
        }
        let open = match self.runner.open_tool_calls() {
            Ok(open) => open,
            Err(error) => {
                tracing::warn!(target: "head_tools", %error, "open call records were not read");
                return;
            }
        };
        // Another host's call is that host's tools' to take up.
        let open: Vec<_> = open
            .into_iter()
            .filter(|(reference, record)| {
                record.incarnation != self.incarnation && self.runner.runs_on(reference, &host)
            })
            .collect();
        let mut providers: BTreeMap<String, Value> = BTreeMap::new();
        for (_, record) in &open {
            let counts = providers
                .entry(record.provider.clone())
                .or_insert_with(|| json!({"held":0,"dispatched_unanswered":0}));
            let state = if record.state == CallState::Held {
                "held"
            } else {
                "dispatched_unanswered"
            };
            counts[state] = json!(counts[state].as_u64().unwrap_or_default() + 1);
        }
        tracing::info!(target: "head_tools", calls = open.len(), providers = %json!(providers),
            "plan tool calls inherited from an earlier module instance");
        for (reference, record) in open {
            let pending = record.withdrawal_retry_at().is_some();
            // Until startup proves whether the preceding host survived, an unanswered
            // dispatch might belong to a cut run. A runner that seals that run fences
            // its dispatch in the store; an adopted host can ask for its key again.
            if self.runner.resume_after_restart()
                && record.state == CallState::Dispatched
                && !pending
            {
                continue;
            }
            if record.state == CallState::Dispatched || pending {
                self.take_up_inherited(reference, record, pending);
            } else {
                self.attach(&reference, &record);
            }
        }
        self.resume_notices(&host);
    }

    /// Take up `record`, an unanswered call an earlier run of the module sent (or whose
    /// withdrawal it left `pending`): resend it if it is read-only, otherwise ask its
    /// provider to withdraw it, and settle its record with the outcome. Answers the
    /// channel the outcome comes on, or `None` when this instance already waits on the
    /// call or the key couldn't be claimed.
    fn take_up_inherited(
        self: &Arc<Self>,
        reference: String,
        record: ToolCallRecord,
        pending: bool,
    ) -> Option<watch::Receiver<Option<Value>>> {
        let map_key = (reference.clone(), record.call_key.clone());
        let Ok((settled, answer, cancelled)) =
            self.claim(&map_key, Fingerprint::of_record(&record))
        else {
            return None;
        };
        self.forget_uncollected(map_key.clone(), answer.clone());
        let tools = self.clone();
        let waiting = answer.clone();
        tokio::spawn(async move {
            if !pending && pure(&record) {
                let taken_up = tools
                    .resend_or_lose(
                        None,
                        &reference,
                        &record,
                        settled,
                        cancelled,
                        Recovery::Restart,
                    )
                    .await;
                if taken_up != Some(true) {
                    tools.release(&map_key, &answer);
                }
            } else {
                tools
                    .resume_unanswered(reference, record, settled, Recovery::Restart)
                    .await;
            }
        });
        Some(waiting)
    }

    /// Wait again for the late result of every call an earlier run of the module handed
    /// back on the person's steer whose notice wasn't sent, and send it as that notice.
    /// This only reads the provider's late-results feed: no call is sent again.
    pub(super) fn resume_notices(&self, host: &Arc<dyn crate::runner::host::Host>) {
        let waiting = match self.runner.waiting_notices() {
            Ok(waiting) => waiting,
            Err(error) => {
                tracing::warn!(target: "head_tools", %error, "handed-back calls were not read");
                return;
            }
        };
        for waiting in waiting {
            if !self.runner.runs_on(&waiting.session_ref, host) {
                continue;
            }
            // A session that can no longer be reached is tried again at the next start;
            // a retired one's rows go with its other rows.
            let Some(source) = late_source(
                &self.runner,
                &waiting.session_ref,
                &waiting.call.provider,
                &waiting.call.scope,
            ) else {
                continue;
            };
            let target = self.notice_target(&waiting.session_ref);
            let done = noticed(
                self.runner.clone(),
                waiting.session_ref.clone(),
                waiting.call_key.clone(),
            );
            let ledger = self.ledger.clone();
            let key = (waiting.session_ref, waiting.call_key);
            let flights = self.restart_notices.clone();
            if self.runner.resume_after_restart()
                && !flights
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .insert(key.clone())
            {
                continue;
            }
            let deliver = deliver_late_notice(ledger, waiting.call, source, target, Some(done));
            tokio::spawn(async move {
                deliver.await;
                flights
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .remove(&key);
            });
        }
    }
}

/// Write the recovered answer before waking the waiter; a failed write must not send
/// another provider request or leave the host waiting without its answer.
async fn settle_recovered(
    runner: &Runner,
    reference: &str,
    record: &ToolCallRecord,
    settled: &watch::Sender<Option<Value>>,
    outcome: Option<&Outcome>,
    recovery: Recovery,
) {
    let outcome = outcome.map(outcome_json);
    let committed =
        write_outcome(
            &record.call_key,
            instant_at(record.deadline_at),
            || match &outcome {
                Some(outcome) => runner.settle_tool_call(
                    reference,
                    &record.call_key,
                    &record.incarnation,
                    record.dispatches,
                    outcome,
                ),
                None => recovery.lose(runner, reference, record),
            },
        )
        .await;
    let answer = recorded_answer(runner, reference, &record.call_key).unwrap_or_else(|| {
        match (committed, outcome) {
            (Some(false), _) | (_, None) => match recovery {
                Recovery::Restart => lost(),
                Recovery::Upgrade { .. } => json!({"result": daemon_upgrade::unknown()}),
            },
            (_, Some(outcome)) => json!({"result": outcome}),
        }
    });
    let _ = settled.send(Some(answer));
}

/// Wait for the late result of `record`'s call, which an earlier run of the module sent,
/// on its provider's late-results feed, under the scope the call was sent with, and
/// record it in the transaction that takes the feed's entries. A dispatched call of a
/// tool declared `pure` (safe to repeat) is still eligible for resend without a result
/// at its deadline. Otherwise publish unknown and watch for a late result separately.
#[allow(clippy::too_many_arguments)]
async fn await_late(
    runner: Arc<Runner>,
    ledger: SharedLedger,
    carrier: &'static str,
    reference: String,
    record: ToolCallRecord,
    settled: watch::Sender<Option<Value>>,
    recovery: Recovery,
    target: NoticeTarget,
) {
    // A held call's answer is its provider's terminal late entry, and the provider owns
    // when that comes (a person may take minutes to consent), so while the feed can be
    // read only a call still `dispatched` gives up at its deadline.
    let deadline = instant_at(record.deadline_at.saturating_sub(RELAY_MARGIN_MS));
    let lapses = (record.state == CallState::Dispatched).then_some(deadline);
    let overdue = async {
        match lapses {
            Some(lapses) => tokio::time::sleep_until(lapses).await,
            None => std::future::pending().await,
        }
    };
    tokio::pin!(overdue);
    let scope = serde_json::from_str::<SessionScope>(&record.scope).ok();
    let source = scope
        .as_ref()
        .and_then(|scope| late_source(&runner, &reference, &record.provider, scope));
    if scope.is_none() || source.is_none() {
        tracing::info!(target: "head_tools", session = %reference, provider = %record.provider,
            call_key = %record.call_key,
            reason = if scope.is_none() { "missing_scope" } else { "missing_source" },
            "an inherited call cannot attach to its provider's late-results feed");
    }
    let result = match (scope, source) {
        _ if matches!(
            recovery,
            Recovery::Upgrade {
                late_results: false
            }
        ) =>
        {
            None
        }
        (Some(scope), Some(source)) => {
            let waiter = late_waiter(&ledger, &record.provider, &record.provider_key, source);
            loop {
                if let Some(result) = stored_late_result(
                    &ledger,
                    &record.provider,
                    &record.provider_key,
                    &scope,
                    carrier,
                ) {
                    break Some(result);
                }
                tokio::select! {
                    _ = waiter.woken() => {}
                    _ = &mut overdue => break None,
                }
            }
        }
        // The feed can't be read for the session any more, so no answer can arrive, held
        // or not: the answer is lost at the deadline.
        _ if matches!(recovery, Recovery::Restart) => {
            tokio::time::sleep_until(deadline).await;
            None
        }
        _ => None,
    };
    if result.is_none()
        && matches!(recovery, Recovery::Restart)
        && record.state == CallState::Dispatched
        && pure(&record)
    {
        // The next request may send this explicitly read-only call under a fresh key.
        return;
    }
    let missing = result.is_none();
    let outcome = match result {
        Some(outcome) => Some(bounded_late(outcome)),
        None if record.state == CallState::Held && matches!(recovery, Recovery::Restart) => {
            Some(Outcome::unknown(
                "deadline_exceeded",
                json!({"cause": "late_feed_unavailable"}),
            ))
        }
        None => None,
    };
    settle_recovered(
        &runner,
        &reference,
        &record,
        &settled,
        outcome.as_ref(),
        recovery,
    )
    .await;
    if missing
        && !matches!(
            recovery,
            Recovery::Upgrade {
                late_results: false
            }
        )
    {
        watch_recovered_late(
            &runner,
            &ledger,
            carrier,
            &reference,
            &record,
            target,
            std::future::pending(),
        );
    }
}

fn watch_recovered_late(
    runner: &Runner,
    ledger: &SharedLedger,
    carrier: &str,
    reference: &str,
    record: &ToolCallRecord,
    target: NoticeTarget,
    withdrawal: impl std::future::Future<Output = Outcome> + Send + 'static,
) {
    let Ok(scope) = serde_json::from_str::<SessionScope>(&record.scope) else {
        return;
    };
    let source = late_source(runner, reference, &record.provider, &scope);
    let call = HandedBack {
        call: cortexkit_role_llm_runner::call_yield::YieldedCall::new(
            carrier,
            &record.provider_key,
        ),
        provider: record.provider.clone(),
        tool: record.tool.clone(),
        scope,
    };
    tokio::spawn(deliver_uncertain_notice(
        ledger.clone(),
        call,
        source,
        target,
        None,
        withdrawal,
    ));
}

#[cfg(test)]
mod outcome_commit_tests {
    use super::*;
    use crate::runner::plan::{HeadPlan, HeadPlanSource};
    use crate::runner::test_fakes::{FakeProvider, ProviderHandle};
    use crate::RunnerAssembly;

    const SESSION: &str = "outcome-commit-session";
    const KEY: &str = "message/call";

    struct Source;

    #[async_trait::async_trait]
    impl HeadPlanSource for Source {
        async fn plan(
            &self,
            _request: &crate::pi_head::OpenRequest,
        ) -> Result<HeadPlan, crate::runner::Refusal> {
            let plan = crate::pi_head::open::tests::head_plan(false, false, false);
            Ok(HeadPlan {
                plan: plan.as_object().unwrap().clone(),
                scope: SessionScope {
                    owner: subc_protocol::Principal::Reserved {
                        module_id: "core".into(),
                    },
                    scope_ref: "outcome-commit-test".into(),
                    epoch: 1,
                    project_id: None,
                },
            })
        }
    }

    struct Fixture {
        _dir: tempfile::TempDir,
        store: Arc<cortexkit_store::SqliteStore>,
        runner: Arc<Runner>,
        ledger: SharedLedger,
        host: Arc<dyn crate::runner::host::Host>,
        transport: Arc<Transport>,
        provider: Arc<FakeProvider>,
        reference: String,
        session_key: String,
    }

    impl Fixture {
        async fn new(mode: ExecutionMode) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let (store, ledger) = crate::tests::open(&dir.path().join("store.db"));
            let host = Arc::new(crate::pi_head::PiHeadHost::new(ledger.clone()).unwrap());
            let provider = FakeProvider::with_modules(&["aft", "prefrontal-core"]);
            *provider.execution_modes.lock().unwrap() = vec![("aft".into(), "bash".into(), mode)];
            provider.tool_replies.lock().unwrap().insert(
                ("aft".into(), "bash".into()),
                json!({"content": [{"type": "text", "text": "provider outcome"}]}),
            );
            let runner = Runner::pi_heads_with(
                store.clone(),
                crate::high_water::test_handle(&store),
                ledger.clone(),
                host.clone(),
                Some(Arc::new(ProviderHandle(provider.clone()))),
            )
            .unwrap();
            let request = serde_json::from_value(json!({
                "session_id": SESSION, "session_file": "/unused/session.jsonl",
                "cwd": "/project", "pi_version": "1.4.0",
                "model": {"provider": "test", "id": "test-model", "context_window": 1000,
                    "max_output_tokens": 200}
            }))
            .unwrap();
            let (reference, _) = runner.open_pi_head(&host, &Source, &request).await.unwrap();
            let session_key = runner.session(&reference).unwrap().unwrap().key;
            let transport = Arc::new(Transport::default());
            transport.set_ingest(runner.clone());
            Self {
                _dir: dir,
                store,
                runner,
                ledger,
                host,
                transport,
                provider,
                reference,
                session_key,
            }
        }

        fn tools(&self) -> Arc<HeadTools> {
            HeadTools::new(
                self.runner.clone(),
                self.transport.clone(),
                self.ledger.clone(),
                Some(self.host.clone()),
            )
        }

        async fn call(&self, tools: &Arc<HeadTools>, op: ToolOp) -> Value {
            tools
                .call(
                    NoticeTarget::Host(self.host.clone(), self.session_key.clone()),
                    &self.reference,
                    SESSION,
                    op,
                    &json!({"call_id": "call", "call_key": KEY, "tool": "bash",
                        "args": {"command": "echo example"}}),
                )
                .await
                .unwrap()
        }

        fn record(&self) -> ToolCallRecord {
            self.runner
                .tool_call_record(&self.reference, KEY)
                .unwrap()
                .unwrap()
        }

        fn sent_keys(&self) -> Vec<String> {
            self.provider
                .requests
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, body)| body["name"] == "bash")
                .map(|(_, body)| body["call_key"].as_str().unwrap().to_owned())
                .collect()
        }

        fn reject_outcome(&self) {
            self.store.with_conn_fenced(|tx| tx.execute_batch(
                "CREATE TRIGGER reject_outcome BEFORE UPDATE ON harness_runner_tool_call \
                 WHEN NEW.state='done' BEGIN SELECT RAISE(ABORT,'injected outcome commit failure'); END"
            )).unwrap();
        }

        fn allow_outcome(&self) {
            self.store
                .with_conn_fenced(|tx| tx.execute_batch("DROP TRIGGER reject_outcome"))
                .unwrap();
        }

        fn assert_completed(&self, answer: &Value, dispatches: u64) {
            assert_eq!(answer["result"]["outcome"], "completed", "{answer}");
            assert_eq!(
                answer["result"]["result"]["content"][0]["text"],
                "provider outcome"
            );
            let record = self.record();
            assert_eq!(
                (record.state, record.dispatches),
                (CallState::Done, dispatches)
            );
            assert_eq!(record.outcome.as_ref(), Some(&answer["result"]));
        }

        // A separate runtime owns every task of the earlier module instance. Dropping
        // it after a pending reply loses the in-memory outcome and its commit retry.
        fn stop_with_uncommitted_outcome(&self) {
            std::thread::scope(|scope| {
                scope
                    .spawn(|| {
                        let runtime = tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .start_paused(true)
                            .build()
                            .unwrap();
                        runtime.block_on(async {
                            let tools = self.tools();
                            let call = tokio::time::timeout(
                                Duration::from_millis(1),
                                self.call(&tools, ToolOp::Execute),
                            )
                            .await;
                            assert!(call.is_err() || call.unwrap() == json!({"pending": true}));
                            assert_eq!(self.record().state, CallState::Dispatched);
                            assert_eq!(self.sent_keys(), vec![KEY]);
                        });
                        drop(runtime);
                    })
                    .join()
                    .unwrap();
            });
        }
    }

    #[tokio::test]
    async fn resume_logs_inherited_held_and_unanswered_calls_by_provider() {
        let f = Fixture::new(ExecutionMode::Mutating).await;
        f.call(&f.tools(), ToolOp::Execute).await;
        let template = f.record();
        for (key, state) in [
            ("inherited-held", CallState::Held),
            ("inherited-dispatched", CallState::Dispatched),
        ] {
            let mut record = template.clone();
            record.call_key = key.into();
            record.provider_key = key.into();
            record.state = state;
            record.outcome = None;
            assert!(f.runner.record_tool_call(&f.reference, &record).unwrap());
            if state == CallState::Held {
                assert!(f
                    .runner
                    .tool_call_held(&f.reference, key, &record.incarnation, record.dispatches)
                    .unwrap());
            }
        }
        let log = crate::native_tools::test_log::Log::default();
        let _guard = log.enter();
        let _restarted = f.tools();
        let events = log.events("plan tool calls inherited from an earlier module instance");
        assert_eq!(events.len(), 1, "{events:?}");
        let providers: Value =
            serde_json::from_str(events[0]["providers"].as_str().unwrap()).unwrap();
        assert_eq!(
            providers,
            json!({"aft":{"held":1,"dispatched_unanswered":1}})
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_resumed_call_logs_a_missing_scope_or_source() {
        let f = Fixture::new(ExecutionMode::Mutating).await;
        f.call(&f.tools(), ToolOp::Execute).await;
        let mut template = f.record();
        template.state = CallState::Held;
        let log = crate::native_tools::test_log::Log::default();
        let _guard = log.enter();
        for (reference, scope, reason) in [
            (f.reference.clone(), "{}".to_owned(), "missing_scope"),
            (
                "unavailable-session".to_owned(),
                template.scope.clone(),
                "missing_source",
            ),
        ] {
            let mut record = template.clone();
            record.scope = scope;
            let (settled, _answer) = watch::channel(None);
            assert!(tokio::time::timeout(
                Duration::from_millis(1),
                await_late(
                    f.runner.clone(),
                    f.ledger.clone(),
                    crate::MODULE_ID,
                    reference.clone(),
                    record,
                    settled,
                    Recovery::Restart,
                    f.tools().notice_target(&reference),
                )
            )
            .await
            .is_err());
            let events =
                log.events("an inherited call cannot attach to its provider's late-results feed");
            let event = events
                .last()
                .expect("the missing attachment must be visible");
            assert_eq!(event["session"], reference);
            assert_eq!(event["provider"], "aft");
            assert_eq!(event["reason"], reason);
        }
        assert_eq!(
            log.events("an inherited call cannot attach to its provider's late-results feed")
                .len(),
            2
        );
    }

    #[tokio::test(start_paused = true)]
    async fn yielded_outcome_retries_the_paired_write_before_answering() {
        let f = Fixture::new(ExecutionMode::Mutating).await;
        let tools = f.tools();
        f.call(&tools, ToolOp::Execute).await;
        let mut record = f.record();
        let key = "message/yielded";
        record.call_key = key.into();
        record.provider_key = key.into();
        record.state = CallState::Dispatched;
        record.outcome = None;
        assert!(f.runner.record_tool_call(&f.reference, &record).unwrap());
        f.store
            .with_conn_fenced(|tx| {
                tx.execute_batch(
                    "CREATE TRIGGER reject_yield BEFORE INSERT ON harness_runner_yielded_call \
             BEGIN SELECT RAISE(ABORT,'injected yielded notice commit failure'); END",
                )
            })
            .unwrap();

        let handed_back = HandedBack {
            call: cortexkit_role_llm_runner::call_yield::YieldedCall::new(crate::MODULE_ID, key),
            provider: record.provider,
            scope: serde_json::from_str(&record.scope).unwrap(),
            tool: record.tool,
        };
        let log = RecordLog {
            runner: f.runner.clone(),
            reference: f.reference.clone(),
            key: key.into(),
            incarnation: record.incarnation,
            dispatches: record.dispatches,
            deadline: Instant::now() + Duration::from_secs(3),
            handed_back: Default::default(),
        };
        let interim = Outcome::Completed {
            result: json!({"content": []}),
        };
        let (started, writing) = tokio::sync::oneshot::channel();
        let commit = tokio::spawn(async move {
            let _ = started.send(());
            log.yielded(&handed_back, &interim).await
        });
        writing.await.unwrap();
        assert!(
            !commit.is_finished(),
            "the failed write must not expose the interim answer"
        );
        assert_eq!(
            f.runner
                .tool_call_record(&f.reference, key)
                .unwrap()
                .unwrap()
                .state,
            CallState::Dispatched
        );
        assert!(f.runner.waiting_notices().unwrap().is_empty());
        f.store
            .with_conn_fenced(|tx| tx.execute_batch("DROP TRIGGER reject_yield"))
            .unwrap();
        assert!(commit.await.unwrap().is_some());

        drop(tools);
        let _restarted = f.tools();
        let owed = f.runner.waiting_notices().unwrap();
        assert_eq!(
            owed.len(),
            1,
            "restart must find the notice even before the final result arrives"
        );
        assert_eq!(owed[0].call_key, key);
        assert_eq!(
            f.runner
                .tool_call_record(&f.reference, key)
                .unwrap()
                .unwrap()
                .state,
            CallState::Done
        );
    }

    #[tokio::test(start_paused = true)]
    async fn failed_outcome_commit_stays_pending_until_retry_commits() {
        let f = Fixture::new(ExecutionMode::Mutating).await;
        f.reject_outcome();
        let tools = f.tools();
        let call =
            tokio::time::timeout(Duration::from_millis(1), f.call(&tools, ToolOp::Execute)).await;
        assert!(call.is_err() || call.unwrap() == json!({"pending": true}));
        assert_eq!(f.record().state, CallState::Dispatched);
        assert!(f.record().outcome.is_none());
        assert_eq!(f.sent_keys(), vec![KEY]);
        f.allow_outcome();
        let answer = f.call(&tools, ToolOp::Wait).await;
        f.assert_completed(&answer, 1);
        assert_eq!(f.call(&f.tools(), ToolOp::Execute).await, answer);
        assert_eq!(f.sent_keys(), vec![KEY]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_permanently_failing_outcome_write_returns_the_in_memory_answer() {
        let f = Fixture::new(ExecutionMode::Mutating).await;
        f.reject_outcome();
        let tools = f.tools();
        let answer = tokio::time::timeout(Duration::from_secs(1), async {
            let mut op = ToolOp::Execute;
            loop {
                let reply = f.call(&tools, op).await;
                if reply["pending"] != true {
                    break reply;
                }
                op = ToolOp::Wait;
            }
        })
        .await
        .expect("the call kept waiting for its failed outcome write");
        assert_eq!(answer["result"]["outcome"], "completed", "{answer}");
        assert_eq!(
            answer["result"]["result"]["content"][0]["text"],
            "provider outcome"
        );
        assert_eq!(f.record().state, CallState::Dispatched);
        assert_eq!(f.call(&tools, ToolOp::Wait).await, answer);
        assert_eq!(f.sent_keys(), [KEY]);
    }

    struct ObserveNotice(tokio::sync::mpsc::UnboundedSender<crate::native_tools::ProviderNotice>);

    #[async_trait::async_trait]
    impl crate::native_tools::NoticeSender for ObserveNotice {
        async fn send(&self, _: &str, notice: &crate::native_tools::ProviderNotice) -> bool {
            self.0.send(notice.clone()).is_ok()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_acknowledged_late_entry_survives_the_unknown_write_and_reaches_the_session() {
        use cortexkit_role_tool_provider::late_results::LateEntry;

        let f = Fixture::new(ExecutionMode::Mutating).await;
        f.provider.late_results.lock().unwrap().insert("aft".into());
        let lost_reply = serde_json::from_value(
            json!({"outcome":"outcome_unknown", "code":"provider_route_closed"}),
        )
        .unwrap();
        f.provider
            .tool_errors
            .lock()
            .unwrap()
            .insert(("aft".into(), "bash".into()), [lost_reply].into());
        let scope = f
            .runner
            .session(&f.reference)
            .unwrap()
            .unwrap()
            .launch
            .scope
            .unwrap();
        let subc_protocol::Principal::Reserved { module_id } = scope.owner else {
            panic!("expected a reserved owner");
        };
        let entry = LateEntry::new(
            "result",
            format!("reserved:{module_id}"),
            scope.scope_ref,
            scope.epoch,
            format!("reserved:{}", crate::MODULE_ID),
            KEY,
            "precommitted",
            100,
        )
        .with_result(json!({"content":[{"type":"text", "text":"ACKNOWLEDGED RESULT"}]}));
        // The feed stores the page before acknowledging it. The provider need not send
        // the entry again: the only copy left is the one in the ledger.
        f.ledger
            .lock()
            .unwrap()
            .store_late_page(
                "aft",
                &[("precommitted".into(), KEY.into(), json!(entry).to_string())],
                "null",
                crate::now().0,
            )
            .unwrap();
        let tools = f.tools();
        let (sent, mut notices) = tokio::sync::mpsc::unbounded_channel();
        let target = NoticeTarget::Runner(Arc::new(ObserveNotice(sent)));
        let call = json!({"call_id":"call", "call_key":KEY, "tool":"bash", "args":{"command":"echo example"}});
        let mut op = ToolOp::Execute;
        let answer = loop {
            let answer = tools
                .keyed_call(
                    target.clone(),
                    &f.reference,
                    SESSION,
                    op,
                    "call",
                    KEY,
                    &call,
                )
                .await
                .unwrap();
            if answer["pending"] != true {
                break answer;
            }
            op = ToolOp::Wait;
        };
        assert_eq!(answer["result"]["outcome"], "outcome_unknown", "{answer}");
        assert_eq!(f.record().state, CallState::Done);
        assert!(f.runner.open_tool_calls().unwrap().is_empty());
        assert!(f.runner.waiting_notices().unwrap().is_empty());
        let notice = tokio::time::timeout(Duration::from_secs(1), notices.recv())
            .await
            .expect("the acknowledged late result did not reach the session")
            .unwrap();
        assert!(
            notice.text.contains("ACKNOWLEDGED RESULT"),
            "{}",
            notice.text
        );
        assert_eq!(f.call(&tools, ToolOp::Wait).await, answer);
        assert!(notices.try_recv().is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn failed_outcome_commit_then_stop_never_redispatches_mutating_call() {
        let f = Fixture::new(ExecutionMode::Mutating).await;
        f.reject_outcome();
        f.stop_with_uncommitted_outcome();
        f.allow_outcome();
        f.runner
            .set_tool_call_deadline_for_test(&f.reference, KEY, 0);
        // Recovery uses the original mode even if the provider changes its catalog.
        *f.provider.execution_modes.lock().unwrap() =
            vec![("aft".into(), "bash".into(), ExecutionMode::Pure)];
        let answer = f.call(&f.tools(), ToolOp::Execute).await;
        assert_eq!(answer["result"]["outcome"], "outcome_unknown", "{answer}");
        assert_eq!(answer["result"]["message"], LOST);
        assert_eq!(
            (f.record().state, f.record().dispatches),
            (CallState::Unknown, 1)
        );
        assert_eq!(f.call(&f.tools(), ToolOp::Execute).await, answer);
        assert_eq!(f.sent_keys(), vec![KEY]);
    }

    #[tokio::test(start_paused = true)]
    async fn failed_outcome_commit_then_stop_reruns_read_only_and_commits_before_answer() {
        let f = Fixture::new(ExecutionMode::Pure).await;
        f.reject_outcome();
        f.stop_with_uncommitted_outcome();
        let tools = f.tools();
        let call =
            tokio::time::timeout(Duration::from_millis(10), f.call(&tools, ToolOp::Execute)).await;
        assert!(call.is_err() || call.unwrap() == json!({"pending": true}));
        assert_eq!(
            (f.record().state, f.record().dispatches),
            (CallState::Dispatched, 2)
        );
        assert_eq!(
            f.sent_keys(),
            vec![KEY.to_owned(), format!("{KEY}#rerun-1")]
        );
        f.allow_outcome();
        let answer = f.call(&tools, ToolOp::Wait).await;
        f.assert_completed(&answer, 2);
        assert_eq!(f.call(&f.tools(), ToolOp::Execute).await, answer);
        assert_eq!(f.sent_keys().len(), 2);
    }
}
