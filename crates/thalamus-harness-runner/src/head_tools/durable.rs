//! Keyed plan tool calls. A call the host names by a durable key is recorded before it is
//! sent to its provider (`runner::store::tool_call_records`). A repeated `execute` reads
//! the recorded answer regardless of the current plan or catalog. If the outcome could
//! not be written, the running module can still answer from memory.
//!
//! A call an earlier run of the module sent lost its provider's direct answer with that
//! run. An accepted withdrawal resumes first. Otherwise a held call waits for its result
//! on the provider's late-results feed. A tool declared `pure` when sent may be sent
//! again under a new key. A kept host can wait on a declared feed for any other
//! unanswered dispatch instead of asking its provider to withdraw it.
use super::checks::{CheckedCall, HookTimes, Starting};
use super::*;
use crate::management::SessionScope;
use crate::native_tools::held_release::{list_held, HeldCall, HeldPlace};
use crate::native_tools::result_intake::{Format, Intake, Policy, TerminalReply};
use crate::native_tools::{
    deliver_late_notice, deliver_uncertain_notice, finish_withdrawal, late_waiter, read_late_once,
    release_late, request_withdraw, stored_late_result, withdraw_answer_body, withdraw_body,
    withdraw_once, withdraw_result, CallLog, HandedBack, LateSource, NoticeDone, OpenedRoute,
    Provider, RouteOpenError, RouteSource, RELAY_MARGIN_MS, WITHDRAW_BUDGET, WITHDRAW_GRACE,
};
use crate::runner::in_force::RunHooks;
use crate::runner::post_tool::{CallHooks, Called, ResultHooks, ResultKind};
use crate::runner::store::pre_tool::PreTool;
use crate::runner::store::tool_call_records::{AwaitedCall, CallState, ToolCallRecord};
use crate::runner::{daemon_upgrade, CallAnswer};
use cortexkit_role_tool_provider::withdraw::{
    WithdrawAnswer, WithdrawArguments, WithdrawDecodeError,
};
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicBool, Ordering};
use subc_protocol::manifest::ExecutionMode;
use tokio::sync::watch;
use tokio::time::Instant;

/// What a call whose result was lost, and which may have run, is answered.
pub use crate::native_tools::OUTCOME_UNKNOWN_MESSAGE as LOST;
/// The reason a repeated call is refused when the host's history already holds its
/// result and its record no longer does.
pub const NO_LONGER_HELD: &str = "result_no_longer_held";
/// The reason a call is refused that names the key of another call.
pub const KEY_CONFLICT: &str = "call_key_conflict";

/// How long a lost read-only call waits for one read of its provider's late-results feed
/// before it is sent again: a result the provider kept for the earlier sending is used
/// instead.
const LATE_CHECK: Duration = Duration::from_secs(5);
/// The pause before a provider that couldn't be asked is asked again.
const ASK_LATE_AGAIN: Duration = Duration::from_secs(5);

/// Retry a failed outcome write briefly, never the provider call.
const OUTCOME_COMMIT_RETRY: Duration = Duration::from_millis(250);
const OUTCOME_COMMIT_ATTEMPTS: usize = 3;

/// A live call can outlast the deadline saved for recovery. Give `write_outcome`
/// time for its two retries without extending a shutdown or repeating the call.
fn live_write_deadline(deadline: Instant) -> Instant {
    deadline.max(Instant::now() + OUTCOME_COMMIT_RETRY * OUTCOME_COMMIT_ATTEMPTS as u32)
}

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
    stop: Stop,
) {
    let Some(plans) = runner.plan_provider() else {
        return;
    };
    let bind = session.session_bind();
    futures_util::future::join_all(calls.iter().map(|call| async {
        let Ok(scope) = serde_json::from_str(&call.scope) else {
            tracing::warn!(target: "head_tools", provider = %call.provider, call_key = %call.key,
                "a retiring call has no usable withdrawal scope");
            return;
        };
        let withdrawal = Withdrawal {
            plans: plans.as_ref(),
            bind: bind.for_provider(&call.provider),
            scope: &scope,
            provider: &call.provider,
            key: &call.key,
            carrier: &call.carrier,
        };
        // Include route opening and teardown in the existing per-request budget.
        let attempt = withdraw_once(
            None,
            withdrawal.open(),
            withdraw_body(stop.explain(withdrawal.arguments())),
        );
        let _ = tokio::time::timeout(WITHDRAW_BUDGET, attempt).await;
    }))
    .await;
}

/// The execution modes the daemon's catalog declares: `(module id, tool, mode)`.
pub(super) type Modes = Vec<(String, String, ExecutionMode)>;

/// Keyed calls this instance waits on, by session reference and call key.
pub(super) type Keyed = Arc<Mutex<BTreeMap<(String, String), KeyedEntry>>>;

/// The cancels, by session reference and call key, that found no call: the host gave the call
/// up before this instance could take it. The call can still come, because a host's plugin
/// repeats one that got no answer; it is answered as stopped then and never sent. Only the
/// newest are kept.
#[derive(Default)]
pub(super) struct CancelledUnseen(Mutex<std::collections::VecDeque<(String, String)>>);

impl CancelledUnseen {
    const KEPT: usize = 512;

    fn add(&self, call: (String, String)) {
        let mut calls = self.0.lock().unwrap_or_else(|p| p.into_inner());
        if calls.contains(&call) {
            return;
        }
        if calls.len() == Self::KEPT {
            calls.pop_front();
        }
        calls.push_back(call);
    }

    fn has(&self, call: &(String, String)) -> bool {
        let calls = self.0.lock().unwrap_or_else(|p| p.into_inner());
        calls.contains(call)
    }
}

/// A keyed call this instance waits on.
pub(super) struct KeyedEntry {
    /// Settles to the call's answer.
    answer: watch::Receiver<Option<Value>>,
    /// The call it is, so a request naming its key for another call is refused.
    fingerprint: Fingerprint,
    cancelled: Arc<Mutex<bool>>,
    /// The members to add to the first live host reply, and never to a read of the record.
    display: Option<Value>,
    /// A window can close while the call is still settling.
    display_closed: bool,
    /// How long the call's hooks have been out.
    pub(super) hook_times: HookTimes,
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
pub fn args_digest(args: &Value) -> String {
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
    json!({"result": Outcome::cut_by_restart()})
}

/// What a call's record answers, or `None` while the call is still out.
fn answer_of(record: &ToolCallRecord) -> Option<Value> {
    match record.state {
        CallState::Done => {
            let mut outcome = record.outcome.clone().unwrap_or(Value::Null);
            if outcome["outcome"] == "outcome_unknown" {
                outcome["message"] = json!(crate::native_tools::unknown_message_of(&outcome));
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

/// Whether the call's tool was declared `pure` when the call was sent: then it may be
/// sent again after its result was lost. A tool declared nothing counts as mutating.
fn pure(record: &ToolCallRecord) -> bool {
    record.execution_mode.as_deref() == Some("pure")
}

/// The moment `at`, in milliseconds since the epoch, falls on the runtime's clock.
fn instant_at(at: u64) -> Instant {
    Instant::now() + Duration::from_millis(at.saturating_sub(crate::now().0))
}

/// A session-scoped route for the provider's feed. A kept host recovers its unanswered
/// call under the original scope. Other readers can use the current scope for the route
/// but still match the result against the scope recorded on the call.
fn late_source(
    runner: &Runner,
    reference: &str,
    provider: &str,
    sent_under: &SessionScope,
    use_sent_scope: bool,
) -> Option<Arc<dyn LateSource>> {
    let session = runner.session(reference).ok().flatten()?;
    late_source_of(runner, &session, provider, sent_under, use_sent_scope)
}

/// [`late_source`] for a session whose record was read already.
fn late_source_of(
    runner: &Runner,
    session: &SessionRecord,
    provider: &str,
    sent_under: &SessionScope,
    use_sent_scope: bool,
) -> Option<Arc<dyn LateSource>> {
    let plans = runner.plan_provider()?;
    let host = session.host.as_ref()?;
    let scope = session
        .launch
        .scope
        .as_ref()
        .filter(|scope| {
            !use_sent_scope
                && scope.scope_ref == sent_under.scope_ref
                && crate::module_identity::same_principal(&scope.owner, &sent_under.owner)
                && scope.epoch >= sent_under.epoch
        })
        .cloned()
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
    /// Nothing yet; `held` when the call's provider holds it.
    Pending { held: bool },
    /// The call's task ended without an answer: its record says what became of it.
    Ended,
}

/// The call's record, as the lane running the call updates it.
#[derive(Clone)]
pub struct RecordLog {
    pub runner: Arc<Runner>,
    pub reference: String,
    pub key: String,
    pub incarnation: String,
    pub dispatches: u64,
    pub deadline: Instant,
    pub handed_back: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl CallLog for RecordLog {
    fn held(&self, reason: &str, releasable: bool) {
        if let Err(error) = self.runner.hold_tool_call(
            &self.reference,
            &self.key,
            &self.incarnation,
            self.dispatches,
            Some((reason, releasable)),
        ) {
            tracing::warn!(target: "head_tools", key = %self.key, %error, "a held call's record was not updated");
        }
    }

    async fn withdrawal(&self, answer: &Value, outcome: Option<&Intake>) {
        let body = outcome.map(Intake::recorded);
        write_outcome(
            &self.key,
            live_write_deadline(self.deadline + WITHDRAW_GRACE),
            || {
                if let Some(body) = &body {
                    self.runner.settle_withdrawal(
                        &self.reference,
                        &self.key,
                        &self.incarnation,
                        self.dispatches,
                        answer,
                        CallAnswer {
                            outcome: body,
                            cut: outcome.and_then(|intake| intake.cut),
                            hooked: outcome.and_then(|intake| intake.hooked.as_ref()),
                        },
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
            },
        )
        .await;
    }

    fn late(&self, intake: &Intake) {
        if let Err(error) = self.runner.settle_tool_answer(
            &self.reference,
            &self.key,
            &self.incarnation,
            self.dispatches,
            CallAnswer {
                outcome: &intake.recorded(),
                cut: intake.cut,
                hooked: intake.hooked.as_ref(),
            },
        ) {
            tracing::warn!(target: "head_tools", key = %self.key, %error, "a held call's late result was not recorded");
        }
    }

    async fn yielded(&self, call: &HandedBack, intake: &Intake) -> Option<NoticeDone> {
        let outcome = intake.recorded();
        match write_outcome(&self.key, live_write_deadline(self.deadline), || {
            self.runner.settle_yielded_answer(
                &self.reference,
                &self.key,
                &self.incarnation,
                self.dispatches,
                CallAnswer {
                    outcome: &outcome,
                    cut: intake.cut,
                    hooked: intake.hooked.as_ref(),
                },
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
    prior: Option<PriorSending>,
    cancelled: Arc<Mutex<bool>>,
    loop_ticket: Option<super::loops::Ticket>,
    remote: Option<(String, cortexkit_role_llm_runner::tool_routes::ToolRoute)>,
    pure: bool,
    /// The hooks that the call's result passes.
    hooks: ResultHooks,
}

struct PriorSending {
    key: String,
    scope: SessionScope,
    format: Format,
    dispatch_epoch: Option<u64>,
    // Keep the earlier attempt registered until the last check before redispatch.
    _waiter: Option<crate::native_tools::LateWaiter>,
}

impl Sending {
    fn cut_settings(&self, runner: &Runner) -> crate::native_tools::result_intake::CutSettings {
        runner
            .cut_settings(&self.reference, Some(&self.key))
            .for_route(self.remote.as_ref().map(|(_, route)| route))
    }
}

/// Forget keyed call `map_key`'s answer after [`UNCOLLECTED`], unless the key names a
/// newer call by then. The wait runs on a task of its own that holds only the keyed calls
/// and the answer's sender. The task that sent the call ends once its answer is out, and
/// with it its hold on the runner (directly, through the transport, the call's record log
/// and its notice target) and on the call's lane and its provider routes: a module
/// instance that stops is let go at once, not [`UNCOLLECTED`] after its last plan tool
/// call, so its store can be opened again in the same process.
pub(super) fn forget_keyed_answer(
    keyed: Keyed,
    map_key: (String, String),
    settled: watch::Sender<Option<Value>>,
) {
    tokio::spawn(async move {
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

/// Whether a new call went out ([`HeadTools::send_new`]).
pub(super) enum Sent {
    Out,
    /// It wasn't sent. The host gets this answer, or the one another request's record holds.
    Not(Option<Value>),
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
pub enum Recovery {
    Restart,
    KeptHost,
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
            Self::KeptHost => runner.settle_kept_tool_call(reference, record, None),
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
    pub async fn keyed_call(
        self: &Arc<Self>,
        target: NoticeTarget,
        reference: &str,
        session: &str,
        op: ToolOp,
        call: &str,
        key: &str,
        value: &Value,
        slot: Option<&crate::runner::ResultJoin>,
    ) -> Result<Value, &'static str> {
        if op == ToolOp::Cancel {
            let stop = self.who_stops(reference, value);
            return self.keyed_cancel(reference, session, key, stop).await;
        }
        let until = Instant::now() + wait_slice();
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
                            .answer_on_watch(&map_key, answer, until, op == ToolOp::Wait)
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
                        slot,
                    )
                    .await?
                }
                (None, None) => self.wait_unrecorded(reference, key, until).await,
                (Some(record), Some(asked)) if *asked != Fingerprint::of_record(&record) => {
                    return Err(KEY_CONFLICT)
                }
                (Some(record), _) => {
                    self.answer_recorded(
                        target.clone(),
                        reference,
                        &record,
                        until,
                        op == ToolOp::Wait,
                    )
                    .await
                }
            };
            if let Some(answer) = answer {
                // Nothing of a call whose hooks are out is stored yet. The host is told to ask
                // for it again with its arguments, not to wait: another module instance then
                // starts the hooks again, where it would answer a bare wait `unknown_call`.
                if asked.is_some() && answer["pending"] == true && self.checking(reference, key) {
                    return Err(crate::runner::steps::RECOVERING);
                }
                return Ok(answer);
            }
        }
        Ok(json!({"pending": true}))
    }

    /// Whether the hooks of the call `key` names are out.
    fn checking(&self, reference: &str, key: &str) -> bool {
        let map_key = (reference.to_owned(), key.to_owned());
        let keyed = self.keyed.lock().unwrap();
        keyed
            .get(&map_key)
            .is_some_and(|entry| entry.hook_times.before.running())
    }

    /// A new key: the checks before a call starts, the plan's hooks for the call if it has
    /// any, then the call's record, then the call. Answers `None` when another request
    /// recorded the key first, whose record then answers this one.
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
        slot: Option<&crate::runner::ResultJoin>,
    ) -> Result<Option<Value>, &'static str> {
        let activity = self.begin_tool_write(reference)?;
        let map_key = (reference.to_owned(), key.to_owned());
        // The key is claimed before anything below waits, so a repeated `execute` that
        // comes while this one is still being checked waits on this call's answer.
        let (settled, answer, cancelled) = match self.claim(&map_key, asked.clone()) {
            Ok(claimed) => claimed,
            Err((_, claimed)) if claimed != *asked => return Err(KEY_CONFLICT),
            Err((already, _)) => {
                drop(activity);
                return Ok(self.answer_on_watch(&map_key, already, until, false).await);
            }
        };
        let stopped = self.stopped_before_sent(reference).or_else(|| {
            let cancelled = self.cancelled_unseen.has(&map_key);
            cancelled.then(checks::turn_stopped)
        });
        if let Some(reply) = stopped {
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
        let (lane, tool, handle, hooks) = match self.admit(reference, session, value).await {
            Ok(Admitted::Run {
                lane,
                tool,
                handle,
                hooks,
            }) => (lane, tool, handle, hooks),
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
        let hook_times = self
            .keyed
            .lock()
            .unwrap()
            .get(&map_key)
            .map(|entry| entry.hook_times.clone());
        // Taken before the call goes out, so that no hold of it is missed.
        let holds = self.runner.holds.subscribe();
        let starting = Starting {
            target,
            reference: reference.to_owned(),
            session: session.to_owned(),
            call: call.to_owned(),
            key: key.to_owned(),
            value: value.clone(),
            args_digest: asked.args_digest.clone(),
            slot: slot.cloned(),
            settled,
            answer: answer.clone(),
            cancelled,
            hook_times: hook_times.unwrap_or_default(),
            activity,
        };
        // A call of a step that a restart cut is refused below, so no provider is asked.
        // So is one of a tool that the lane doesn't offer.
        let check = hooks.check(&tool)
            && lane.offers(&tool)
            && !self.runner.cut_step(reference, starting.reply());
        if check {
            // The hooks may change the arguments, so a repetition is told by those the model
            // wrote. A call that ends its run for repeating is refused before any hook.
            let loop_ticket =
                match self.begin_loop_call(reference, &tool, &value["args"], starting.step()) {
                    Ok(ticket) => ticket,
                    Err(reply) => {
                        self.unclaim_keyed(
                            &map_key,
                            starting.settled,
                            &answer,
                            Some(reply.clone()),
                        );
                        return Ok(Some(reply));
                    }
                };
            self.check_keyed(starting, lane, tool, hooks, loop_ticket);
            return Ok(self.answer_of_new(&map_key, answer, until, holds).await);
        }
        let sent = self.send_new(starting, lane, tool, handle, &hooks, None);
        match sent.await? {
            Sent::Out => Ok(self.answer_of_new(&map_key, answer, until, holds).await),
            Sent::Not(reply) => Ok(reply),
        }
    }

    /// Record a claimed call and send it, with the arguments the model wrote or those its
    /// hooks left (`checked`). `run_hooks` are those of the run that makes the call, whose
    /// `post_tool` hooks its result will pass.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn send_new(
        self: &Arc<Self>,
        starting: Starting,
        lane: Arc<Lane>,
        tool: String,
        handle: thalamus_harness::contract::SessionHandle,
        run_hooks: &RunHooks,
        checked: Option<CheckedCall>,
    ) -> Result<Sent, &'static str> {
        let map_key = starting.map_key();
        let reference = starting.reference.as_str();
        let asked_args = &starting.value["args"];
        let input = checked
            .as_ref()
            .map_or(asked_args, |checked| &checked.input);
        let crate::native_tools::tool_routes::Dispatch {
            facts,
            args,
            choice,
        } = match lane.resolve_dispatch(&tool, input) {
            Ok(dispatch) => dispatch,
            Err(outcome) => {
                let reply = json!({"result": outcome});
                self.unclaim_keyed(
                    &map_key,
                    starting.settled,
                    &starting.answer,
                    Some(reply.clone()),
                );
                return Ok(Sent::Not(Some(reply)));
            }
        };
        // The plan's own catalog decides, since a manifest can't name the tools that depend on
        // the chat.
        let mode: Option<String> = match facts.execution_mode.clone() {
            Some(mode) => Some(mode.into()),
            None => self
                .execution_mode(&starting.session, &facts.module_id, &tool)
                .await
                .and_then(|mode| serde_json::to_value(mode).ok())
                .and_then(|mode| mode.as_str().map(str::to_owned)),
        };
        let pure_call = mode.as_deref() == Some("pure");
        let (changes, loop_ticket) = match checked {
            Some(checked) => (checked.changes, checked.loop_ticket),
            None => match self.begin_loop_call(reference, &tool, &args, starting.step()) {
                Ok(ticket) => (Vec::new(), ticket),
                Err(reply) => {
                    self.unclaim_keyed(
                        &map_key,
                        starting.settled,
                        &starting.answer,
                        Some(reply.clone()),
                    );
                    return Ok(Sent::Not(Some(reply)));
                }
            },
        };
        let hooks = CallHooks::of(
            run_hooks,
            Called {
                step_id: starting.reply().unwrap_or(&starting.call),
                tool: &tool,
                tool_call_id: &starting.call,
                call_key: &starting.key,
                result_ops: lane.result_ops(&tool),
            },
        );
        // The time that the hooks take after the tool answered belongs to the call.
        let deadline_ms =
            facts.deadline_ms + hooks.as_ref().map(CallHooks::budget_ms).unwrap_or_default();
        let record = ToolCallRecord {
            call_key: starting.key.clone(),
            tool_call_id: starting.call.clone(),
            incarnation: self.incarnation.clone(),
            provider: facts.module_id.clone(),
            tool_route: choice,
            tool: tool.clone(),
            schema_pin: facts.schema_pin.clone(),
            args_digest: starting.args_digest.clone(),
            args: (pure_call || args != *asked_args).then(|| args.clone()),
            execution_mode: mode,
            scope: serde_json::to_string(&facts.scope).expect("a scope is JSON"),
            deadline_at: crate::now().0 + deadline_ms + RELAY_MARGIN_MS,
            state: CallState::Dispatched,
            outcome: None,
            provider_key: starting.key.clone(),
            dispatches: 1,
            withdrawal: None,
            pre_tool: (!changes.is_empty()).then(|| PreTool {
                args: Some(args.clone()),
                changes,
                refused: None,
            }),
        };
        let dispatch = match self.runner.record_new_tool_call(
            reference,
            &record,
            // The restart exclusion set names replies.
            starting.reply(),
            starting.slot.as_ref(),
            hooks.as_ref(),
        ) {
            Ok(crate::runner::NewCall::Recorded(dispatch)) => dispatch,
            Ok(crate::runner::NewCall::AlreadyRecorded) => {
                self.unclaim_keyed(&map_key, starting.settled, &starting.answer, None);
                return Ok(Sent::Not(None));
            }
            Ok(crate::runner::NewCall::CutByRestart) => {
                let reply = cut_by_restart();
                self.unclaim_keyed(
                    &map_key,
                    starting.settled,
                    &starting.answer,
                    Some(reply.clone()),
                );
                return Ok(Sent::Not(Some(reply)));
            }
            Err(_) => {
                let reply = json!({"accepted": false, "reason": "shim_unavailable"});
                self.unclaim_keyed(&map_key, starting.settled, &starting.answer, Some(reply));
                return Err("shim_unavailable");
            }
        };
        // The dispatched record now supplies the busy reason, even if nobody is waiting.
        drop(starting.activity);
        let clock = Some(starting.hook_times.after.clone());
        let hooks = ResultHooks::with_clock(&self.runner, reference, hooks, clock);
        self.send_keyed(
            starting.target,
            Sending {
                dispatch,
                hooks,
                reference: starting.reference.clone(),
                key: starting.key.clone(),
                call: starting.call,
                provider_key: starting.key,
                incarnation: self.incarnation.clone(),
                dispatches: 1,
                deadline: instant_at(record.deadline_at - RELAY_MARGIN_MS),
                prior: None,
                cancelled: starting.cancelled,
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
            starting.settled,
        );
        Ok(Sent::Out)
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
        collecting: bool,
    ) -> Option<Value> {
        let map_key = (reference.to_owned(), record.call_key.clone());
        if let Some(answer) = answer_of(record) {
            // A wait can arrive between settlement on disk and delivery to the app.
            let live = collecting
                .then(|| {
                    self.keyed
                        .lock()
                        .unwrap()
                        .get(&map_key)
                        .filter(|entry| entry.display.is_some())
                        .map(|entry| entry.answer.clone())
                })
                .flatten();
            if let Some(live) = live {
                return self
                    .answer_of_wait(&map_key, live, until)
                    .await
                    .or(Some(answer));
            }
            return Some(answer);
        }
        let waiting = self
            .keyed
            .lock()
            .unwrap()
            .get(&map_key)
            .map(|entry| entry.answer.clone());
        if let Some(answer) = waiting {
            return self
                .answer_on_watch(&map_key, answer, until, collecting)
                .await;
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
        // A host asking for the call again did outlive it. Recover a non-Pure call
        // from the original provider's feed if it declares one; otherwise keep the
        // withdrawal fallback. Personal calls can't be resent: a new request could ask
        // again about an action the person already allowed or rejected.
        if (self.runner.resume_after_restart() || self.runner.is_personal())
            && record.state == CallState::Dispatched
            && (!pure(record) || self.runner.is_personal())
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
    /// `{"pending": true}`; `None` when the call's task ended without one. `held: true`
    /// beside `pending` says that the call waits for its provider's late result. The tool's
    /// own time limit no longer counts then, so the host must go on asking.
    async fn answer_of_wait(
        &self,
        map_key: &(String, String),
        answer: watch::Receiver<Option<Value>>,
        until: Instant,
    ) -> Option<Value> {
        self.answer_on_watch(map_key, answer, until, true).await
    }

    async fn answer_on_watch(
        &self,
        map_key: &(String, String),
        answer: watch::Receiver<Option<Value>>,
        until: Instant,
        collecting: bool,
    ) -> Option<Value> {
        // Subscribe before the check, so a hold in between is not missed.
        let holds = self.runner.holds.subscribe();
        let held = answer.borrow().is_none() && self.runner.call_is_held(&map_key.0, &map_key.1);
        self.answer_while(map_key, answer, until, holds, held, collecting)
            .await
    }

    /// [`Self::answer_of_wait`] for a call that this request sent. `holds` was taken before
    /// it went out, so nothing has to be read to know that it wasn't held yet.
    async fn answer_of_new(
        &self,
        map_key: &(String, String),
        answer: watch::Receiver<Option<Value>>,
        until: Instant,
        holds: watch::Receiver<u64>,
    ) -> Option<Value> {
        self.answer_while(map_key, answer, until, holds, false, true)
            .await
    }

    async fn answer_while(
        &self,
        map_key: &(String, String),
        answer: watch::Receiver<Option<Value>>,
        until: Instant,
        holds: watch::Receiver<u64>,
        held: bool,
        collecting: bool,
    ) -> Option<Value> {
        match self
            .settle_keyed(map_key, answer, until, holds, held, collecting)
            .await
        {
            Settled::Answer(answer) => Some(answer),
            Settled::Pending { held: true } => Some(json!({"pending": true, "held": true})),
            Settled::Pending { held: false } => Some(json!({"pending": true})),
            Settled::Ended => None,
        }
    }

    /// Wait up to `until` for a keyed call's answer, or until its provider holds it: the
    /// host learns at once that the call's time limit no longer counts. `held` says whether
    /// it already was when `holds` was taken. A collected answer stays in memory for
    /// [`UNCOLLECTED`] in case its durable write failed.
    async fn settle_keyed(
        &self,
        map_key: &(String, String),
        mut answer: watch::Receiver<Option<Value>>,
        until: Instant,
        mut holds: watch::Receiver<u64>,
        held: bool,
        collecting: bool,
    ) -> Settled {
        let (reference, key) = map_key;
        let mut settled = loop {
            tokio::select! {
                biased;
                settled = answer.wait_for(Option::is_some) => {
                    break settled.ok().and_then(|value| value.clone());
                }
                _ = tokio::time::sleep_until(until) => return Settled::Pending { held },
                Ok(()) = holds.changed(), if !held => {
                    if self.runner.call_is_held(reference, key) {
                        return Settled::Pending { held: true };
                    }
                }
            }
        };
        if settled.is_none() {
            self.release(map_key, &answer);
        }
        if let Some(reply) = settled.as_mut().filter(|_| collecting) {
            let display = self
                .keyed
                .lock()
                .unwrap()
                .get_mut(map_key)
                .filter(|entry| entry.answer.same_channel(&answer))
                .and_then(|entry| entry.display.take());
            if let Some(Value::Object(parts)) = display {
                for (name, part) in parts {
                    reply[name] = part;
                }
            }
        }
        settled.map_or(Settled::Ended, Settled::Answer)
    }

    /// Release the key a call claimed but never sent: a request waiting on `answer` gets
    /// `reply`, or reads the key's record again when there is none.
    pub(super) fn unclaim_keyed(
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
                display: None,
                display_closed: false,
                hook_times: HookTimes::default(),
            },
        );
        Ok((settled, answer, cancelled))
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

    /// Display goes away sooner than the in-memory fallback for a failed durable write.
    fn expire_display(keyed: Keyed, key: (String, String), answer: watch::Receiver<Option<Value>>) {
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(60)).await;
            if let Some(entry) = keyed
                .lock()
                .unwrap()
                .get_mut(&key)
                .filter(|entry| entry.answer.same_channel(&answer))
            {
                entry.display = None;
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
            // Filled by the check below, which runs while the lane is polled and can't wait
            // for the result's hooks.
            let prior_result = Mutex::new(None);
            let dispatch = |module: &str, pin: &str, format: Format, epoch| -> Result<(), ()> {
                if let Some(prior) = &sent.prior {
                    if let Some(result) = stored_late_result(
                        &ledger,
                        module,
                        &prior.key,
                        &prior.scope,
                        carrier,
                        prior.dispatch_epoch,
                    ) {
                        // The provider kept the earlier sending's result after all: it is
                        // the call's outcome, and the call isn't sent again.
                        *prior_result.lock().unwrap() = Some((result, prior.format));
                        return Err(());
                    }
                }
                runner
                    .record_result_dispatch(
                        &sent.reference,
                        &sent.key,
                        (module, pin),
                        (&sent.incarnation, sent.dispatches, &sent.provider_key),
                        format,
                        epoch,
                    )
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
            let (late_published, late_ready) = watch::channel(false);
            let kept_restart = || runner.restarting_with_held_session(&sent.reference);
            let execute = async {
                let session = runner.session(&sent.reference).ok().flatten();
                let position = match &session {
                    Some(session) => {
                        runner
                            .model_tool_position(&sent.reference, session, &sent.key, &sent.call)
                            .await
                    }
                    None => None,
                };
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
                    image_types: session
                        .as_ref()
                        .and_then(|session| runner.image_types(&sent.reference, session)),
                    log: Some(log.clone()),
                    cancelled: Some(&sent.cancelled),
                    upgrade: Some(&runner.daemon_upgrade),
                    late_ready: Some(late_ready),
                    kept_restart: Some(&kept_restart),
                    dispatch: Some(&sent.dispatch),
                    cut: sent.cut_settings(&runner),
                    hooks: sent.hooks.clone(),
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
                    Outcome::unknown("provider_route_closed", json!({"cause": "route_closed"})).into(),
                    Some(deadline),
                ),
            };
            // A stored result found just before dispatch replaces the lane's refusal.
            // Keep it until recording the outcome and taking the provider's stored
            // late result can commit together.
            let prior = prior_result.into_inner().unwrap();
            let mut intake = match prior {
                Some((result, format)) => {
                    let policy = Policy::with(format, sent.cut_settings(&runner));
                    result.settle(policy, &sent.hooks, ResultKind::Result).await
                }
                None => outcome,
            };
            drop(calling);
            let cut = intake.cut;
            if matches!(
                &intake.outcome,
                Outcome::OutcomeUnknown {
                    route_end: Some(subc_client_rs::consumer::RouteEndReason::Daemon(
                        subc_client_rs::RouteCloseReason::Restart,
                    )),
                    ..
                }
            ) && publish_by.is_none()
                && !sent.pure
                && !*sent.cancelled.lock().unwrap()
                && runner.restarting_with_held_session(&sent.reference)
                && runner
                    .tool_call_record(&sent.reference, &sent.key)
                    .is_ok_and(|record| {
                        record.is_some_and(|record| {
                            record.state == CallState::Dispatched
                                && record.incarnation == sent.incarnation
                                && record.dispatches == sent.dispatches
                                && record.withdrawal_retry_at().is_none()
                                && lane.has_late_results(&record.provider)
                        })
                    })
            {
                // Leave the dispatch for the rebound host. Don't wake the old late
                // notice task: the provider's entry still belongs to the tool call.
                let _ = settled.send(Some(json!({"pending": true})));
                return;
            }
            if matches!(intake.outcome, Outcome::UpgradeCutoff) {
                if let Some(tools) = tools.upgrade() {
                    tools
                        .take_up_after_upgrade(target, sent, &lane, settled)
                        .await;
                }
                return;
            }
            let publish_by = if matches!(intake.outcome, Outcome::OutcomeUnknown { .. }) {
                if publish_by.is_none() && sent.dispatch.waits_for_shutdown_result() {
                    sent.dispatch.shutdown_result().await
                } else {
                    publish_by
                }
            } else {
                None
            };
            let mut outcome = intake.recorded();
            if let Some(ticket) = loop_ticket {
                // Include guidance in the outcome itself, so a replay gives the host
                // the same answer without rebuilding the in-memory streak.
                let settings = runner.cut_settings(&sent.reference, None);
                let route = sent.remote.as_ref().map(|(_, route)| route);
                ticket.answered_within(&mut outcome, intake.unnamed_digest(), |noted| {
                    let mut shown = noted.clone();
                    crate::native_tools::tool_routes::annotate(&mut shown, route);
                    settings.host_passes(&shown)
                });
            }
            let settle = if publish_by.is_some() {
                Runner::settle_shutdown_tool_call
            } else {
                Runner::settle_tool_answer
            };
            let map_key = (sent.reference.clone(), sent.key.clone());
            let display_channel = intake.display.take().and_then(|display| {
                let mut keyed = keyed.lock().unwrap();
                let channel = settled.subscribe();
                let entry = keyed
                    .get_mut(&map_key)
                    .filter(|entry| !entry.display_closed && entry.answer.same_channel(&channel))?;
                entry.display = Some(display);
                Some(channel)
            });
            let committed = write_outcome(
                &sent.key,
                publish_by.unwrap_or_else(|| live_write_deadline(sent.deadline)),
                || {
                    settle(
                        &runner,
                        &sent.reference,
                        &sent.key,
                        &sent.incarnation,
                        sent.dispatches,
                        CallAnswer {
                            outcome: &outcome,
                            cut,
                            hooked: intake.hooked.as_ref(),
                        },
                    )
                },
            )
            .await;
            if sent.hooks.any() {
                if let Ok(Some(record)) = runner.tool_call_record(&sent.reference, &sent.key) {
                    release_late(&ledger, &record.provider);
                }
            }
            let recorded = recorded_answer(&runner, &sent.reference, &sent.key);
            if let Some(channel) = display_channel {
                if committed == Some(false) || committed.is_none() && recorded.is_some() {
                    if let Some(entry) = keyed
                        .lock()
                        .unwrap()
                        .get_mut(&map_key)
                        .filter(|entry| entry.answer.same_channel(&channel))
                    {
                        entry.display = None;
                    }
                } else {
                    Self::expire_display(keyed.clone(), map_key.clone(), channel);
                }
            }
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
            late_published.send_replace(true);
            if let Some(deadline) = publish_by.filter(|_| committed == Some(true)) {
                runner
                    .wait_for_shutdown_result_journal(&sent.reference, &sent.key, deadline)
                    .await;
            }
            // Keep the answer briefly for a host that loses the reply even when no
            // durable copy could be written.
            sending
                .dispatch
                .finished(known, log.handed_back.load(Ordering::Acquire));
            forget_keyed_answer(keyed, map_key, settled);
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
            let _held = self.runner.hold_for_upgrade(
                &sent.reference,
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
                    (&self.runner, &self.ledger),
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
                        (&self.runner, &self.ledger),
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
        let bind = session.session_bind();
        let withdrawal = Withdrawal {
            plans: plans.as_ref(),
            bind: bind.for_provider(&record.provider),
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
        let policy = Policy::with(
            self.runner.result_dispatch_format(&reference, &record),
            self.runner
                .cut_settings(&reference, Some(&record.call_key))
                .for_route(record.remote_route()),
        );
        let hooks = self.runner.result_hooks(&reference, &record.call_key);
        let mut deadline = instant_at(record.deadline_at.saturating_sub(RELAY_MARGIN_MS));
        let mut until = instant_at(record.deadline_at);
        if self.runner.is_personal() && matches!(recovery, Recovery::Restart) {
            // The original reply limit may have elapsed on the wall clock while the
            // personal route was paused. Give the new route time to read its outcome.
            deadline = deadline.max(Instant::now() + WITHDRAW_BUDGET);
            until = until.max(deadline + WITHDRAW_GRACE);
        }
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
                    Some(outcome.into())
                };
                settle_recovered(
                    (&self.runner, &self.ledger),
                    &reference,
                    &record,
                    &settled,
                    publish.as_ref(),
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
                let intake = finish_withdrawal(reply, Some(&log), policy, &hooks).await;
                release_late(&self.ledger, &record.provider);
                let answer = recorded_answer(&self.runner, &reference, &record.call_key)
                    .unwrap_or_else(|| json!({"result": intake.recorded()}));
                let _ = settled.send(Some(answer));
                if matches!(intake.outcome, Outcome::OutcomeUnknown { .. }) {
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
            Some(Ok(outcome)) => Some(outcome.settle(policy, &hooks, ResultKind::Result).await),
            Some(Err(WithdrawAnswer::Withdrawn | WithdrawAnswer::Refused { .. })) => Some(
                Outcome::ProviderError {
                    code: "call_not_run".into(),
                    message:
                        "The call never reached its tool and did not run, so it is safe to repeat."
                            .into(),
                    detail: Value::Null,
                }
                .into(),
            ),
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
            (&runner, &ledger),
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
                    Recovery::Restart | Recovery::KeptHost => lost(),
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
        let Ok(dispatch_epoch) = self.runner.late_dispatch_epoch(reference, record) else {
            return Resend::Later;
        };
        let prior_waiter = if let Some(source) =
            late_source(&self.runner, reference, &record.provider, &scope, false)
        {
            let check_by = Instant::now() + LATE_CHECK;
            let waiter = late_waiter(
                &self.ledger,
                &record.provider,
                &record.provider_key,
                source.clone(),
                &scope,
                dispatch_epoch,
                self.carrier,
            );
            read_late_once(&self.ledger, &record.provider, source, LATE_CHECK).await;
            if dispatch_epoch.is_none() {
                // The feed may finish reading through another chat before describe answers.
                // Keep this waiter registered long enough to take that answer.
                let _ = tokio::time::timeout_at(check_by, async {
                    while crate::native_tools::legacy_late_proof(
                        &self.ledger,
                        &record.provider,
                        &record.provider_key,
                        &scope,
                        self.carrier,
                    ) == crate::scope_epochs::LegacyScope::Pending
                    {
                        waiter.woken().await;
                    }
                })
                .await;
            }
            Some(waiter)
        } else {
            None
        };
        let prior_format = self.runner.result_dispatch_format(reference, record);
        let hooks = self.runner.result_hooks(reference, &record.call_key);
        if let Some(result) = stored_late_result(
            &self.ledger,
            &record.provider,
            &record.provider_key,
            &scope,
            self.carrier,
            dispatch_epoch,
        ) {
            let policy = Policy::with(
                prior_format,
                self.runner
                    .cut_settings(reference, Some(&record.call_key))
                    .for_route(record.remote_route()),
            );
            let intake = result.settle(policy, &hooks, ResultKind::Result).await;
            let committed = self.runner.settle_tool_answer(
                reference,
                &record.call_key,
                &record.incarnation,
                record.dispatches,
                CallAnswer {
                    outcome: &intake.recorded(),
                    cut: intake.cut,
                    hooked: intake.hooked.as_ref(),
                },
            );
            release_late(&self.ledger, &record.provider);
            return match committed {
                Ok(true) => {
                    let _ =
                        settled.send(recorded_answer(&self.runner, reference, &record.call_key));
                    Resend::Sent
                }
                _ => Resend::MovedOn,
            };
        }
        if dispatch_epoch.is_none()
            && !matches!(
                crate::native_tools::legacy_late_proof(
                    &self.ledger,
                    &record.provider,
                    &record.provider_key,
                    &scope,
                    self.carrier,
                ),
                crate::scope_epochs::LegacyScope::Confirmed(_)
            )
        {
            return Resend::Later;
        }
        let Ok((lane, _)) = self.lane(reference, &handle.native_id.0).await else {
            return Resend::Later;
        };
        // The call's provider was left out of the lane while the daemon couldn't reach it:
        // send the call again once the provider is back, not never.
        if lane.absent_provider(&record.tool).is_some() {
            return Resend::Later;
        }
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
        let deadline_ms = facts.deadline_ms + hooks.budget_ms();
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
                hooks,
                reference: reference.to_owned(),
                key: record.call_key.clone(),
                call: record.tool_call_id.clone(),
                provider_key,
                incarnation: self.incarnation.clone(),
                dispatches: record.dispatches + 1,
                deadline: Instant::now() + Duration::from_millis(deadline_ms),
                prior: Some(PriorSending {
                    key: record.provider_key.clone(),
                    scope,
                    format: prior_format,
                    dispatch_epoch,
                    _waiter: prior_waiter,
                }),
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

    /// Capture the last window's calls before another window can reopen the chat.
    pub fn cancel_personal_chat(
        self: &Arc<Self>,
        reference: String,
        session: String,
    ) -> impl std::future::Future<Output = ()> + Send + 'static {
        let mut keys = std::collections::BTreeSet::new();
        if self.runner.is_personal() {
            for ((name, key), entry) in self.keyed.lock().unwrap().iter_mut() {
                if name == &reference {
                    entry.display_closed = true;
                    entry.display = None;
                    keys.insert(key.clone());
                }
            }
            if let Ok(open) = self.runner.open_tool_calls_of(&reference) {
                keys.extend(open.into_iter().map(|record| record.call_key));
            }
        }
        let tools = self.clone();
        async move {
            futures_util::future::join_all(
                keys.iter()
                    .map(|key| tools.keyed_cancel(&reference, &session, key, Stop::Other)),
            )
            .await;
        }
    }

    /// A call from this instance is cancelled on its original route. The route of a call that
    /// an earlier instance sent is gone, so its provider is asked to withdraw it.
    async fn keyed_cancel(
        &self,
        reference: &str,
        session: &str,
        key: &str,
        stop: Stop,
    ) -> Result<Value, &'static str> {
        let _move_activity = self.begin_tool_write(reference)?;
        let record = self
            .runner
            .tool_call_record(reference, key)
            .map_err(|_| "shim_unavailable")?;
        let call = (reference.to_owned(), key.to_owned());
        if record.is_none() {
            // Before the look for a claim: a call that is claimed after that look finds this.
            // A claimed call can also be given up unsent and come once more.
            self.cancelled_unseen.add(call.clone());
        }
        let claimed = self
            .keyed
            .lock()
            .unwrap()
            .get_mut(&call)
            .map(|entry| {
                *entry.cancelled.lock().unwrap() = true;
                entry.display_closed = true;
                entry.display = None;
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
                stop,
            )
            .await;
        } else if let Some(record) = record.filter(|record| record.state.open()) {
            self.withdraw_inherited_call(reference, record, stop).await;
        }
        Ok(json!({"accepted": true}))
    }

    /// Ask the provider of a call that an earlier instance sent to withdraw it, once.
    pub async fn withdraw_inherited_call(
        &self,
        reference: &str,
        record: ToolCallRecord,
        stop: Stop,
    ) {
        let Some(session) = self.runner.session(reference).ok().flatten() else {
            return;
        };
        let call = AwaitedCall {
            key: record.provider_key,
            provider: record.provider,
            scope: record.scope,
            carrier: self.carrier.into(),
        };
        withdraw_retiring_calls(&self.runner, &session, &[call], stop).await;
    }

    /// The execution mode `module` declared for `tool` in the daemon's catalog, as read
    /// once for the session's lane, for a tool whose plan catalog names none: a call records
    /// it when it is sent, and only a call of a `pure` tool is ever sent again. `None` when the daemon declares none or can't be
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
    /// calls ask the provider to withdraw before falling back to the feed.
    pub fn resume(self: &Arc<Self>) {
        let Some(host) = self.host.clone() else {
            return;
        };
        if tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        // Take up live calls as part of endpoint setup so the host can reattach to
        // their waiters. This reads only dispatched and held calls; expiring closed
        // tombstones is independent housekeeping the module runs once after ready.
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
    /// withdrawal it left `pending`). A kept host can wait on a declared feed instead
    /// of asking the provider to withdraw. The key stays claimed until the task settles
    /// or releases it, so concurrent polls share one recovery task.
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
            if !pending && pure(&record) && !tools.runner.is_personal() {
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
            } else if !pending
                && record.state == CallState::Dispatched
                && (tools.runner.resume_after_restart() || tools.runner.is_personal())
                && tools.inherited_late_results(&reference, &record).await
            {
                let target = tools.notice_target(&reference);
                await_late(
                    tools.runner.clone(),
                    tools.ledger.clone(),
                    tools.carrier,
                    reference,
                    record,
                    settled,
                    Recovery::KeptHost,
                    target,
                )
                .await;
            } else {
                tools
                    .resume_unanswered(reference, record, settled, Recovery::Restart)
                    .await;
            }
        });
        Some(waiting)
    }

    /// Whether the provider of `record`'s call keeps late results. A withdrawal ends the call,
    /// so a provider that can't be asked yet (it is starting, say) is asked until the call's
    /// deadline is near.
    async fn inherited_late_results(&self, reference: &str, record: &ToolCallRecord) -> bool {
        let until = instant_at(record.deadline_at.saturating_sub(RELAY_MARGIN_MS));
        loop {
            if let Some(kept) = self.ask_late_results(reference, record).await {
                return kept;
            }
            let next = tokio::time::Instant::now() + ASK_LATE_AGAIN;
            if next >= until {
                return false;
            }
            tokio::time::sleep_until(next).await;
        }
    }

    async fn ask_late_results(&self, reference: &str, record: &ToolCallRecord) -> Option<bool> {
        let session = self.runner.session(reference).ok()?;
        let (Some(provider), Some(session), Ok(scope)) = (
            self.runner.plan_provider(),
            session,
            serde_json::from_str::<SessionScope>(&record.scope),
        ) else {
            return Some(false);
        };
        // A routed tool uses its owning selection's preset and parameters, but the
        // catalog request goes to the provider that actually received the call.
        let owner = if record.remote_route().is_some() {
            session
                .registrations
                .iter()
                .find(|registration| registration.names.contains(&record.tool))
                .map_or(record.provider.as_str(), |registration| {
                    &registration.module_id
                })
        } else {
            &record.provider
        };
        let request = session
            .launch
            .selections
            .iter()
            .find(|selection| selection.module_id == owner)
            .map(crate::native_tools::catalog_request)
            .unwrap_or_else(|| {
                cortexkit_role_tool_provider::catalog::CatalogRequest::new(Default::default())
            });
        crate::native_tools::catalog_has_late_results(
            &provider,
            &record.provider,
            session.session_bind().for_provider(&record.provider),
            &scope,
            request,
        )
        .await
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
            let session = self.runner.session(&waiting.session_ref).ok().flatten();
            let Some((session, source)) = session.and_then(|session| {
                let (provider, scope) = (&waiting.call.provider, &waiting.call.scope);
                let source = late_source_of(&self.runner, &session, provider, scope, false)?;
                Some((session, source))
            }) else {
                continue;
            };
            let target = self.notice_target(&waiting.session_ref);
            let done = noticed(
                self.runner.clone(),
                waiting.session_ref.clone(),
                waiting.call_key.clone(),
            );
            let ledger = self.ledger.clone();
            let hooks = self
                .runner
                .result_hooks(&waiting.session_ref, &waiting.call_key);
            let policy = Policy::with(
                waiting.format,
                self.runner
                    .notice_cut_settings(Some(&session), &waiting.call_key),
            );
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
            let deliver = deliver_late_notice(
                ledger,
                waiting.call,
                source,
                target,
                Some(done),
                policy,
                hooks,
            );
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

/// Write the recovered answer before waking the waiter. Return whether this task
/// committed it, rather than finding the answer already recorded by another task.
async fn settle_recovered(
    (runner, ledger): (&Runner, &SharedLedger),
    reference: &str,
    record: &ToolCallRecord,
    settled: &watch::Sender<Option<Value>>,
    outcome: Option<&Intake>,
    recovery: Recovery,
) -> bool {
    let body = outcome.map(Intake::recorded);
    let answer = body.as_ref().map(|body| CallAnswer {
        outcome: body,
        cut: outcome.and_then(|intake| intake.cut),
        hooked: outcome.and_then(|intake| intake.hooked.as_ref()),
    });
    let committed = write_outcome(
        &record.call_key,
        instant_at(record.deadline_at),
        || match answer {
            Some(outcome) if matches!(recovery, Recovery::KeptHost) => {
                runner.settle_kept_tool_call(reference, record, Some(outcome))
            }
            Some(outcome) => runner.settle_tool_answer(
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
    release_late(ledger, &record.provider);
    let recorded = recorded_answer(runner, reference, &record.call_key);
    if matches!(recovery, Recovery::KeptHost) {
        // A kept host can retry its wait. Never hand it an outcome that isn't durable.
        if let Some(answer) = recorded {
            let _ = settled.send(Some(answer));
        }
        return committed == Some(true);
    }
    let answer = recorded.unwrap_or_else(|| match (committed, body) {
        (Some(false), _) | (_, None) => match recovery {
            Recovery::Restart | Recovery::KeptHost => lost(),
            Recovery::Upgrade { .. } => json!({"result": daemon_upgrade::unknown()}),
        },
        (_, Some(outcome)) => json!({"result": outcome}),
    });
    let _ = settled.send(Some(answer));
    committed == Some(true)
}

/// Wait for the late result of `record`'s call, which an earlier run of the module sent,
/// on its provider's late-results feed, under the scope the call was sent with, and
/// record it in the transaction that takes the feed's entries. A dispatched call of a
/// tool declared `pure` (safe to repeat) is still eligible for resend without a result
/// at its deadline. Otherwise publish unknown and watch for a late result separately.
#[allow(clippy::too_many_arguments)]
pub async fn await_late(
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
    let kept = matches!(recovery, Recovery::KeptHost);
    let mut deadline = instant_at(if kept {
        record.deadline_at
    } else {
        record.deadline_at.saturating_sub(RELAY_MARGIN_MS)
    });
    if runner.is_personal() && (kept || matches!(recovery, Recovery::Restart)) {
        deadline = deadline.max(Instant::now() + LATE_CHECK);
    }
    let lapses = (record.state == CallState::Dispatched).then_some(deadline);
    let overdue = async {
        match lapses {
            Some(lapses) => tokio::time::sleep_until(lapses).await,
            None => std::future::pending().await,
        }
    };
    tokio::pin!(overdue);
    let scope = serde_json::from_str::<SessionScope>(&record.scope).ok();
    let dispatch_epoch = runner.late_dispatch_epoch(&reference, &record);
    let source = scope
        .as_ref()
        .and_then(|scope| late_source(&runner, &reference, &record.provider, scope, kept));
    if scope.is_none() || source.is_none() {
        tracing::info!(target: "head_tools", session = %reference, provider = %record.provider,
            call_key = %record.call_key,
            reason = if scope.is_none() { "missing_scope" } else { "missing_source" },
            "an inherited call cannot attach to its provider's late-results feed");
    }
    let stored = |scope: &SessionScope| {
        stored_late_result(
            &ledger,
            &record.provider,
            &record.provider_key,
            scope,
            carrier,
            *dispatch_epoch.as_ref().ok()?,
        )
    };
    let local = if kept {
        scope.as_ref().and_then(stored)
    } else {
        None
    };
    let result = match (scope, source) {
        _ if dispatch_epoch.is_err() => Some(TerminalReply::status(Outcome::unknown(
            "late_dispatch_proof_unavailable",
            Value::Null,
        ))),
        _ if local.is_some() => local,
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
            let exact = dispatch_epoch.as_ref().ok().copied().flatten();
            let waiter = late_waiter(
                &ledger,
                &record.provider,
                &record.provider_key,
                source,
                &scope,
                exact,
                carrier,
            );
            let _place = held_place(
                &runner, &ledger, &reference, &record, &scope, carrier, exact,
            );
            loop {
                if let Some(result) = stored(&scope) {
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
        _ if kept || matches!(recovery, Recovery::Restart) => {
            tokio::time::sleep_until(deadline).await;
            None
        }
        _ => None,
    };
    if result.is_none()
        && matches!(recovery, Recovery::Restart)
        && record.state == CallState::Dispatched
        && pure(&record)
        && !runner.is_personal()
    {
        // The next request may send this explicitly read-only call under a fresh key.
        return;
    }
    let missing = result.is_none();
    let outcome = match result {
        Some(outcome) => {
            let policy = Policy::with(
                runner.result_dispatch_format(&reference, &record),
                runner
                    .cut_settings(&reference, Some(&record.call_key))
                    .for_route(record.remote_route()),
            );
            let hooks = runner.result_hooks(&reference, &record.call_key);
            Some(outcome.settle(policy, &hooks, ResultKind::Result).await)
        }
        None if record.state == CallState::Held && matches!(recovery, Recovery::Restart) => Some(
            Outcome::unknown(
                "deadline_exceeded",
                json!({"cause": "late_feed_unavailable"}),
            )
            .into(),
        ),
        None => None,
    };
    let committed = settle_recovered(
        (&runner, &ledger),
        &reference,
        &record,
        &settled,
        outcome.as_ref(),
        recovery,
    )
    .await;
    if missing
        && (!kept || committed)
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

/// List a held call that an earlier wait left, so that a message can still let it go, when
/// the call was held as one that can be.
fn held_place(
    runner: &Runner,
    ledger: &SharedLedger,
    reference: &str,
    record: &ToolCallRecord,
    scope: &SessionScope,
    carrier: &str,
    dispatch_epoch: Option<u64>,
) -> Option<HeldPlace> {
    if !runner.held_call_is_releasable(reference, &record.call_key) {
        return None;
    }
    let session = runner.session(reference).ok().flatten()?;
    Some(list_held(
        &session.host.as_ref()?.id.0,
        HeldCall {
            provider: runner.plan_provider()?,
            ledger: ledger.clone(),
            module_id: record.provider.clone(),
            call_key: record.provider_key.clone(),
            bind: session
                .session_bind()
                .for_provider(&record.provider)
                .clone(),
            scope: scope.clone(),
            carrier: carrier.to_owned(),
            dispatch_epoch,
        },
    ))
}

fn watch_recovered_late(
    runner: &Runner,
    ledger: &SharedLedger,
    carrier: &str,
    reference: &str,
    record: &ToolCallRecord,
    target: NoticeTarget,
    withdrawal: impl std::future::Future<Output = TerminalReply> + Send + 'static,
) {
    let Ok(scope) = serde_json::from_str::<SessionScope>(&record.scope) else {
        return;
    };
    let Ok(dispatch_epoch) = runner.late_dispatch_epoch(reference, record) else {
        return;
    };
    let session = runner.session(reference).ok().flatten();
    let source = session
        .as_ref()
        .and_then(|session| late_source_of(runner, session, &record.provider, &scope, false));
    let call = HandedBack {
        call: cortexkit_role_llm_runner::call_yield::YieldedCall::new(
            carrier,
            &record.provider_key,
        ),
        provider: record.provider.clone(),
        tool: record.tool.clone(),
        scope,
        dispatch_epoch,
    };
    tokio::spawn(deliver_uncertain_notice(
        ledger.clone(),
        call,
        source,
        target,
        None,
        withdrawal,
        Policy::with(
            runner.result_dispatch_format(reference, record),
            runner.notice_cut_settings(session.as_ref(), &record.call_key),
        ),
        runner.result_hooks(reference, &record.call_key),
    ));
}
