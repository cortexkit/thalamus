//! Handing a waiting call back when the person writes (llm-runner `call_yield`,
//! tool-provider `call-yield/v1`) or a marked sender sends an urgent message (llm-runner
//! `notice_yield`), and the notice its later result becomes.
//!
//! A long tool call (a `work` wait, a consult, a room wait) would otherwise keep the
//! person's message, or the urgent one, out of the turn until the call ends. While
//! a call that can hand back waits on its provider, it is listed here under its session.
//! When either message arrives, the runner asks each listed call's provider to hand it
//! back (`tool.yield`), giving the reason. A person's pending steer also asks calls that
//! start before it lands. A provider that accepts answers the call within
//! five seconds, usually with a held reply marked `yielded`: the call then ends at once on
//! that reply's interim content, and the work carries on at the provider. Its real result
//! comes later on the provider's late-results feed and reaches the session as a notice
//! from the provider naming the call.
use super::*;
use cortexkit_role_llm_runner::call_yield::YieldedCall;
pub use cortexkit_role_tool_provider::call_yield::PERSON_MESSAGE;
use cortexkit_role_tool_provider::{
    call_yield::{YieldAnswer, YieldArguments},
    ops::TOOL_YIELD,
    CALL_YIELD_DEADLINE_MS, CALL_YIELD_TOOL_TAG, CALL_YIELD_V1,
};
use std::sync::atomic::{AtomicBool, Ordering};

/// The `tool.yield` reason for a hand-back a marked sender asked for with an urgent
/// message (llm-runner `notice_yield`). The provider contract's reasons are an open
/// vocabulary and name only `person_message`; the runner contract names this one.
pub const URGENT_NOTICE: &str = "urgent_notice";

/// A call that may be handed back, while its request waits on its provider.
struct Waiting {
    module_id: String,
    call_key: String,
    route: Arc<dyn Route>,
    /// Set when a yield is sent for the call, for either reason. No later message asks
    /// again, whichever reason it has, unless the call was `refused`, and only a call that
    /// was asked may end on a held reply marked `yielded`.
    asked: AtomicBool,
    /// The provider answered `not_yieldable`: it can't hand the call back right now. The next
    /// message may ask again, and so may [`ask_again`].
    refused: AtomicBool,
    /// What became of the yield sent for the call, for a stop that reaches the call
    /// while the provider may still hand it back ([`final_frame`]).
    ask: tokio::sync::watch::Sender<Ask>,
}

/// What became of the yield sent for a listed call.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Ask {
    /// No yield was sent for the call.
    Unasked,
    /// A yield for the call went out at this time; its answer hasn't come.
    Sent(tokio::time::Instant),
    /// The provider accepted the yield sent at this time, so the call's final frame is
    /// due within five seconds of it.
    Accepted(tokio::time::Instant),
    /// The yield was refused or went unanswered, or was never sent after all (the
    /// provider doesn't serve `tool.yield`): the call waits under its ordinary limits.
    Declined,
}

/// Listed calls by runner and session, each by call key. A process may run several
/// runners (tests do), each with its own provider, so the provider's address is part of
/// the key, as a feed's ledger is for [`late_feed`].
pub(super) type SessionKey = (usize, String);

#[derive(Default)]
pub(super) struct Registry {
    calls: HashMap<SessionKey, HashMap<String, Arc<Waiting>>>,
    /// Calls their providers hold ([`held_release`]).
    pub(super) held: HashMap<SessionKey, HashMap<String, Arc<held_release::HeldCall>>>,
    /// Held calls whose provider was asked to let them go since this module started. The
    /// key stays after the call has ended, so that a wait for it which starts anew, after
    /// a daemon upgrade say, asks no second time.
    released: HashSet<(SessionKey, String)>,
    /// Person steers by delivery id.
    steers: HashMap<SessionKey, HashMap<String, PersonSteer>>,
}

impl Registry {
    /// Whether a person's steer still waits to reach the session's run.
    pub(super) fn person_waits(&self, key: &SessionKey) -> bool {
        self.steers
            .get(key)
            .is_some_and(|steers| steers.values().any(|steer| steer.pending))
    }

    /// Whether the held call `call` may be asked for now: no message has asked for it yet.
    pub(super) fn claim_release(&mut self, key: &SessionKey, call: &str) -> bool {
        self.released.insert((key.clone(), call.to_owned()))
    }

    /// The provider never got the request: the next message may ask.
    pub(super) fn unclaim_release(&mut self, key: &SessionKey, call: &str) {
        self.released.remove(&(key.clone(), call.to_owned()));
    }
}

struct PersonSteer {
    run: String,
    pending: bool,
}

pub(super) fn registry() -> std::sync::MutexGuard<'static, Registry> {
    static CALLS: std::sync::OnceLock<std::sync::Mutex<Registry>> = std::sync::OnceLock::new();
    CALLS
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|p| p.into_inner())
}

pub(super) fn provider_key(provider: &Arc<dyn Provider>) -> usize {
    Arc::as_ptr(provider) as *const () as usize
}

/// A call's place in the list, for as long as its request waits. Dropping it takes the
/// call off the list.
pub(super) struct Listed {
    key: (usize, String),
    call: Arc<Waiting>,
}

impl Listed {
    /// Whether a yield was sent for the call.
    pub(super) fn asked(&self) -> bool {
        self.call.asked.load(Ordering::Acquire)
    }

    /// The call was stopped (its turn ended) while its request waits: take it off the
    /// list, so no later message asks it, and answer where the yield sent for it stands,
    /// `None` when none was. Both happen under the list's lock, as a message's ask does,
    /// so an ask either came first and is answered here, or never goes out.
    pub(super) fn stopped(&self) -> Option<tokio::sync::watch::Receiver<Ask>> {
        let mut registry = registry();
        if let Some(calls) = registry.calls.get_mut(&self.key) {
            if calls
                .get(&self.call.call_key)
                .is_some_and(|listed| Arc::ptr_eq(listed, &self.call))
            {
                calls.remove(&self.call.call_key);
            }
            if calls.is_empty() {
                registry.calls.remove(&self.key);
            }
        }
        self.asked().then(|| self.call.ask.subscribe())
    }
}

/// For a call stopped after a yield was sent for it ([`Listed::stopped`]), the reply that
/// ends its `request`, if the provider gives one before refusing the yield and within
/// the five seconds it has from the yield; `None` once the stop may end the call.
///
/// A stop ends the turn, never a handed-back call: the provider that accepts carries on
/// with the work and sends its result later, which must still reach the session as a
/// notice. Stopped at once, the call would be cancelled at its provider, and the
/// handed-back reply that answers the yield would find no request to end, so nothing
/// would be recorded to turn that later result into a notice.
pub(super) async fn final_frame<F: std::future::Future + Unpin>(
    mut ask: tokio::sync::watch::Receiver<Ask>,
    request: &mut F,
) -> Option<F::Output> {
    let sent = match *ask.borrow() {
        Ask::Sent(at) | Ask::Accepted(at) => at,
        Ask::Unasked | Ask::Declined => return None,
    };
    tokio::select! {
        biased;
        reply = request => Some(reply),
        _ = ask.wait_for(|ask| *ask == Ask::Declined) => None,
        _ = tokio::time::sleep_until(sent + Duration::from_millis(CALL_YIELD_DEADLINE_MS)) => None,
    }
}

impl Drop for Listed {
    fn drop(&mut self) {
        let mut registry = registry();
        if let Some(calls) = registry.calls.get_mut(&self.key) {
            if calls
                .get(&self.call.call_key)
                .is_some_and(|listed| Arc::ptr_eq(listed, &self.call))
            {
                calls.remove(&self.call.call_key);
            }
            if calls.is_empty() {
                registry.calls.remove(&self.key);
            }
        }
    }
}

/// List call `call_key` of session `session`, sent to `module_id` on `route`, until the
/// returned place is dropped.
pub(super) fn list(
    provider: &Arc<dyn Provider>,
    session: &str,
    module_id: &str,
    call_key: &str,
    route: Arc<dyn Route>,
) -> Listed {
    let key = (provider_key(provider), session.to_owned());
    let call = Arc::new(Waiting {
        module_id: module_id.to_owned(),
        call_key: call_key.to_owned(),
        route,
        asked: AtomicBool::new(false),
        refused: AtomicBool::new(false),
        ask: tokio::sync::watch::Sender::new(Ask::Unasked),
    });
    let asks = {
        let mut registry = registry();
        registry
            .calls
            .entry(key.clone())
            .or_default()
            .insert(call_key.to_owned(), call.clone());
        registry
            .person_waits(&key)
            .then(|| claim(std::iter::once(&call)))
    };
    if let Some(asks) = asks {
        let provider = provider.clone();
        let session = session.to_owned();
        tokio::spawn(async move {
            ask_waiting(&provider, asks, Some(&session), PERSON_MESSAGE, None, true).await;
        });
    }
    Listed { key, call }
}

/// Whether a call of `tool` can be handed back, by what was frozen with the session's
/// catalog: the tool carries the `call.yield/v1` tag, answers in `tool-result/v1` (so
/// its provider may hold it), and its provider settles calls later (`late_results`). The
/// provider's manifest is checked when a hand-back is asked for ([`hand_back`]).
pub(super) fn can_hand_back(tool: &CatalogTool, late_results: bool) -> bool {
    late_results
        && tool.result_format == Some(ResultFormat::ToolResultV1)
        && tool
            .capabilities
            .iter()
            .any(|tag| tag == CALL_YIELD_TOOL_TAG)
}

/// Whether a provider's reply is the held reply that answers a yield: `held: {reason:
/// "running", yielded: true}`.
pub(super) fn is_yielded_reply(reply: &Value) -> bool {
    reply["held"]["yielded"] == true && reply["held"]["reason"] == "running"
}

/// A yielded held reply as the call's result: its interim content, without the `held`
/// marker, which says only that the work goes on at the provider. A relay may wrap the
/// legacy body in `result`. In a negotiated body that field is provider data.
pub(super) fn interim(mut result: Value, bare: bool) -> Value {
    let wrapped = !bare && result.get("result").is_some_and(Value::is_object);
    let body = if wrapped {
        &mut result["result"]
    } else {
        &mut result
    };
    if let Some(object) = body.as_object_mut() {
        object.remove("held");
    }
    result
}

/// Ask the provider of every call of session `session` still waiting, and not asked
/// before or refused then, to hand it back now (`tool.yield`) for `reason`: `person_message` because the
/// person wrote, `urgent_notice` because a marked sender sent an urgent message. The asks
/// go out in parallel on a task of their own, so nothing waits on them: each provider has
/// five seconds to answer. A call whose provider accepts ends
/// on its own request once the provider answers it; one refused, unknown or unanswered
/// keeps waiting under its ordinary limits, and is never cancelled or sent again here. A
/// refused one is asked again ([`ask_again`]).
/// `provider` is the runner's tool provider, which the session's calls were sent through.
/// The returned task ends once every ask was answered or gave up.
pub fn hand_back(
    provider: &Arc<dyn Provider>,
    session: &str,
    reason: &'static str,
) -> tokio::task::JoinHandle<()> {
    message_hand_back(provider, session, reason, None)
}

/// Also ask calls listed later if this steer is still waiting to reach its run. Install
/// the inactive entry before checking the store so a receipt or run-end notification
/// can remove it during the check. Store reads don't hold the registry lock.
pub fn hand_back_for_person(
    provider: &Arc<dyn Provider>,
    session: &str,
    delivery: &str,
    run: String,
    still_pending: impl FnOnce() -> bool,
) -> tokio::task::JoinHandle<()> {
    let key = (provider_key(provider), session.to_owned());
    registry().steers.entry(key).or_default().insert(
        delivery.to_owned(),
        PersonSteer {
            run,
            pending: false,
        },
    );
    if still_pending() {
        message_hand_back(provider, session, PERSON_MESSAGE, Some(delivery))
    } else {
        settle_person_steer(provider, session, delivery);
        hand_back(provider, session, PERSON_MESSAGE)
    }
}

fn message_hand_back(
    provider: &Arc<dyn Provider>,
    session: &str,
    reason: &'static str,
    ready: Option<&str>,
) -> tokio::task::JoinHandle<()> {
    let key = (provider_key(provider), session.to_owned());
    let (calls, held) = {
        let mut registry = registry();
        if let Some(steer) = ready.and_then(|id| registry.steers.get_mut(&key)?.get_mut(id)) {
            steer.pending = true;
        }
        let calls = claim(
            registry
                .calls
                .get(&key)
                .into_iter()
                .flat_map(|calls| calls.values()),
        );
        // Only a message lets a held call go. A restart asks running calls alone.
        let held = if matches!(reason, PERSON_MESSAGE | URGENT_NOTICE) {
            held_release::claim_held(&mut registry, &key)
        } else {
            Vec::new()
        };
        (calls, held)
    };
    tracing::info!(target: "native_tools", session, reason, waiting = calls.len(), held = held.len(),
        "a message could hand back waiting calls");
    let provider = provider.clone();
    let session = session.to_owned();
    tokio::spawn(async move {
        let releases = held
            .into_iter()
            .map(|call| held_release::release(key.clone(), call, reason));
        futures_util::future::join(
            ask_waiting(&provider, calls, Some(&session), reason, None, false),
            futures_util::future::join_all(releases),
        )
        .await;
    })
}

pub fn settle_person_steer(provider: &Arc<dyn Provider>, session: &str, delivery: &str) {
    let key = (provider_key(provider), session.to_owned());
    let mut registry = registry();
    if let Some(steers) = registry.steers.get_mut(&key) {
        steers.remove(delivery);
        if steers.is_empty() {
            registry.steers.remove(&key);
        }
    }
}

pub fn end_person_steers_for_run(provider: &Arc<dyn Provider>, run: &str) {
    let owner = provider_key(provider);
    registry().steers.retain(|(provider, _), steers| {
        if *provider != owner {
            return true;
        }
        steers.retain(|_, steer| steer.run != run);
        !steers.is_empty()
    });
}

/// A daemon shutdown asks on the same live routes as a message does, across all of
/// this runner's sessions. Dropping the future stops waiting on the yield requests.
pub async fn hand_back_for_shutdown(provider: &Arc<dyn Provider>, deadline: tokio::time::Instant) {
    let owner = provider_key(provider);
    let calls = claim(
        registry()
            .calls
            .iter()
            .filter(|((provider, _), _)| *provider == owner)
            .flat_map(|(_, calls)| calls.values()),
    );
    ask_waiting(
        provider,
        calls,
        None,
        "daemon_shutdown",
        Some(deadline),
        false,
    )
    .await;
}

fn claim<'a>(calls: impl Iterator<Item = &'a Arc<Waiting>>) -> Vec<Arc<Waiting>> {
    calls
        .filter(|call| {
            let first = !call.asked.swap(true, Ordering::AcqRel);
            let again = call.refused.swap(false, Ordering::AcqRel);
            if first || again {
                call.ask
                    .send_replace(Ask::Sent(tokio::time::Instant::now()));
            }
            first || again
        })
        .cloned()
        .collect()
}

async fn ask_waiting(
    provider: &Arc<dyn Provider>,
    calls: Vec<Arc<Waiting>>,
    session: Option<&str>,
    reason: &'static str,
    deadline: Option<tokio::time::Instant>,
    listed_late: bool,
) {
    if calls.is_empty() {
        return;
    }
    // Only a provider whose manifest says it serves `tool.yield` is asked. A daemon
    // that can't say now leaves every call waiting, as a refused yield would.
    let serving = match provider.modules_providing(CALL_YIELD_V1).await {
        Ok(serving) => serving,
        Err(outcome) => {
            tracing::warn!(target: "native_tools", session, reason, ?outcome,
                    "no call was handed back: the daemon's catalog could not be read");
            for call in &calls {
                call.ask.send_replace(Ask::Declined);
            }
            return;
        }
    };
    let asks = calls
            .into_iter()
            .filter(|call| {
                let serves = serving.contains(&call.module_id);
                if !serves {
                    call.ask.send_replace(Ask::Declined);
                }
                serves
            })
            .map(|call| {
                async move {
                    let answer = if listed_late {
                        ask_new_call(&call, reason).await
                    } else {
                        ask(&call, reason, deadline).await
                    };
                    note_answer(&call, &answer);
                    tracing::info!(target: "native_tools", session, module_id = %call.module_id,
                        call_key = %call.call_key, reason, ?answer, "a waiting call was asked to hand back");
                    if let (Some(YieldAnswer::NotYieldable { .. }), Some(session), None) =
                        (&answer, session, deadline)
                    {
                        let key = (provider_key(provider), session.to_owned());
                        tokio::spawn(ask_again(key, call, reason));
                    }
                }
            });
    futures_util::future::join_all(asks).await;
}

fn note_answer(call: &Waiting, answer: &Option<YieldAnswer>) {
    call.ask.send_modify(|ask| {
        *ask = match (*ask, answer) {
            (Ask::Sent(at), Some(YieldAnswer::Accepted)) => Ask::Accepted(at),
            _ => Ask::Declined,
        }
    });
    let refused = matches!(answer, Some(YieldAnswer::NotYieldable { .. }));
    call.refused.store(refused, Ordering::Release);
}

/// Ask for a refused call again while the message still waits: a tool can refuse for a
/// moment only, and the message would otherwise wait until the call ends. The contract
/// allows one ask every two seconds; a tool that goes on refusing is asked ever more rarely.
async fn ask_again(key: SessionKey, call: Arc<Waiting>, reason: &'static str) {
    let mut pause = Duration::from_secs(2);
    loop {
        tokio::time::sleep(pause).await;
        pause = (pause * 2).min(Duration::from_secs(30));
        {
            // A message can't have reached the turn while one of its calls still waits, but
            // the person can have taken theirs back.
            let registry = registry();
            let waits = registry
                .calls
                .get(&key)
                .and_then(|calls| calls.get(&call.call_key))
                .is_some_and(|listed| Arc::ptr_eq(listed, &call));
            if !waits || (reason == PERSON_MESSAGE && !registry.person_waits(&key)) {
                return;
            }
            // Another message asks for the call since.
            if claim(std::iter::once(&call)).is_empty() {
                return;
            }
        }
        let answer = ask(&call, reason, None).await;
        note_answer(&call, &answer);
        if !matches!(answer, Some(YieldAnswer::NotYieldable { .. })) {
            tracing::info!(target: "native_tools", session = %key.1, module_id = %call.module_id,
                call_key = %call.call_key, reason, ?answer, "a call that couldn't be handed back was asked again");
            return;
        }
    }
}

/// The request is already handed to the route, but the yield can reach the provider
/// before it has registered the call. Retry only that answer, in the original budget.
async fn ask_new_call(call: &Waiting, reason: &str) -> Option<YieldAnswer> {
    let Ask::Sent(at) = *call.ask.borrow() else {
        return None;
    };
    let deadline = at + Duration::from_millis(CALL_YIELD_DEADLINE_MS);
    let mut answer = ask(call, reason, Some(deadline)).await;
    for delay_ms in [250, 500] {
        if !matches!(answer, Some(YieldAnswer::UnknownCall)) {
            break;
        }
        let next = tokio::time::Instant::now() + Duration::from_millis(delay_ms);
        if next >= deadline {
            break;
        }
        tokio::time::sleep_until(next).await;
        answer = ask(call, reason, Some(deadline)).await;
    }
    answer
}

/// Send one call's yield for `reason` and read the answer, within the five seconds a
/// provider has to answer it. `None` when it gave no answer this side can read.
async fn ask(
    call: &Waiting,
    reason: &str,
    deadline: Option<tokio::time::Instant>,
) -> Option<YieldAnswer> {
    let budget = Duration::from_millis(CALL_YIELD_DEADLINE_MS);
    let budget = deadline.map_or(budget, |deadline| {
        budget.min(deadline.saturating_duration_since(tokio::time::Instant::now()))
    });
    if budget.is_zero() {
        return None;
    }
    let body = json!({"name": TOOL_YIELD,
        "arguments": YieldArguments::new(&call.call_key, reason)});
    let answer = tokio::time::timeout(budget, call.route.request(body, budget))
        .await
        .ok()?
        .ok()?;
    read_answer(answer)
}

/// The answer is the reply's body; a relay may wrap it in `result`.
pub(super) fn read_answer(answer: Value) -> Option<YieldAnswer> {
    let answer = match answer.get("answer") {
        Some(_) => answer,
        None => answer.get("result").cloned().unwrap_or(answer),
    };
    serde_json::from_value(answer).ok()
}

/// A call handed back early for a message (the person's steer or a marked sender's urgent one),
/// with what its late result needs to reach the session as a notice. Stored with the call
/// ([`CallLog::yielded`]), so the result is still recognized after a restart.
#[derive(Clone, Debug)]
pub struct HandedBack {
    /// The call as the provider knows it: the module that sent it to the provider (its
    /// carrier) and the key the provider holds it under.
    pub call: YieldedCall,
    /// The provider module serving the call, which the notice is sent as.
    pub provider: String,
    pub tool: String,
    /// The session's scope the call was sent under: its late result must name it.
    pub scope: crate::management::SessionScope,
    /// The route that actually carried the dispatch, when recorded.
    pub dispatch_epoch: Option<u64>,
}

/// Marks a handed-back call's notice as dealt with in the call's record once it was stored.
pub type NoticeDone = Box<dyn FnOnce() + Send>;

/// Wait on the provider's late-results feed for handed-back call `call`'s terminal entry,
/// lending `source` to the feed meanwhile, and send it to the session through `target` as
/// a notice from the provider naming the call. Once the runner took the notice (stored it,
/// or held it already), mark it delivered and drop the stored entries. A refusal can be
/// temporary, so leave the notice owed and its content in the ledger for recovery.
pub(crate) async fn deliver_late_notice(
    ledger: SharedLedger,
    call: HandedBack,
    source: Arc<dyn LateSource>,
    target: NoticeTarget,
    done: Option<NoticeDone>,
    policy: Policy,
    hooks: ResultHooks,
) {
    let key = call.call.call_key.clone();
    let waiter = late_waiter(
        &ledger,
        &call.provider,
        &key,
        source,
        &call.scope,
        call.dispatch_epoch,
        &call.call.carrier,
    );
    let result = loop {
        if let Some(result) = stored_late_result(
            &ledger,
            &call.provider,
            &key,
            &call.scope,
            &call.call.carrier,
            call.dispatch_epoch,
        ) {
            break result;
        }
        waiter.woken().await;
    };
    drop(waiter);
    let result = result.into_notice(policy, &hooks).await;
    let notice = ProviderNotice {
        send_id: format!("call_yield:{key}"),
        text: handed_back_text(&call.tool, &key, result),
        wakes: true,
    };
    if target.send(&call.provider, &notice).await {
        super::unstored::forget_late(&ledger, &call.provider, &key);
        if let Some(done) = done {
            done();
        }
    } else {
        tracing::warn!(target: "native_tools", provider = %call.provider, call_key = %key,
            "a handed-back call's result was not sent: the runner refused its notice");
    }
}

/// An unknown answer settles the call, but a later provider result is still useful to
/// the session. Do not keep a feed route or a session alive indefinitely to get it.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn deliver_uncertain_notice(
    ledger: SharedLedger,
    call: HandedBack,
    source: Option<Arc<dyn LateSource>>,
    target: NoticeTarget,
    ready: Option<tokio::sync::watch::Receiver<bool>>,
    withdrawal: impl std::future::Future<Output = TerminalReply>,
    policy: Policy,
    hooks: ResultHooks,
) {
    const NOTICE_WINDOW: Duration = Duration::from_secs(300);
    let key = &call.call.call_key;
    let deliver = async {
        let mut ready = ready;
        let from_feed = async {
            let waiter = source.map(|source| {
                late_waiter(
                    &ledger,
                    &call.provider,
                    key,
                    source,
                    &call.scope,
                    call.dispatch_epoch,
                    &call.call.carrier,
                )
            });
            loop {
                if let Some(result) = stored_late_result(
                    &ledger,
                    &call.provider,
                    key,
                    &call.scope,
                    &call.call.carrier,
                    call.dispatch_epoch,
                ) {
                    return result;
                }
                if let Some(waiter) = &waiter {
                    waiter.woken().await;
                } else {
                    std::future::pending::<()>().await;
                }
            }
        };
        // If the old instance leaves the dispatch for restart recovery, the late
        // entry belongs to the rebound host's tool wait, not to this notice.
        let abandoned = async {
            if let Some(ready) = &mut ready {
                if ready.wait_for(|published| *published).await.is_err() {
                    return;
                }
            }
            std::future::pending::<()>().await;
        };
        let outcome = tokio::select! {
            outcome = from_feed => outcome,
            outcome = withdrawal => outcome,
            _ = abandoned => return,
        };
        if outcome.is_late_scope_mismatch() {
            // The original answer is already unknown. This entry adds no provider report.
            super::unstored::forget_late(&ledger, &call.provider, key);
            return;
        }
        if let Some(mut ready) = ready {
            if ready.wait_for(|published| *published).await.is_err() {
                return;
            }
        }
        let (_, body) = outcome.into_notice(policy, &hooks).await;
        let notice = ProviderNotice {
            send_id: format!("late_tool_result:{key}"),
            text: format!("[LATE TOOL RESULT]\nThe `{}` call {key} was answered as outcome_unknown. The provider later reported:\n\n{body}", call.tool),
            wakes: true,
        };
        if target.send(&call.provider, &notice).await {
            super::unstored::forget_late(&ledger, &call.provider, key);
        } else {
            tracing::warn!(target: "native_tools", provider = %call.provider, call_key = %key,
                "the session refused the late tool result notice");
        }
    };
    if tokio::time::timeout(NOTICE_WINDOW, deliver).await.is_err() {
        tracing::warn!(target: "native_tools", provider = %call.provider, call_key = %key,
            "the late tool result notice window ended; giving up");
    }
}

/// The notice text a handed-back call's late result reaches the model with. It names the
/// call and says the work went on, so the model doesn't start the same work again. The
/// reason the call was handed back is not kept with it, so the text says only that a new
/// message went in, which is true of either reason.
#[cfg(test)]
pub(crate) fn notice_text(tool: &str, call_key: &str, outcome: &Outcome) -> String {
    handed_back_text(tool, call_key, notice_content(outcome, false))
}

fn handed_back_text(tool: &str, call_key: &str, (failed, body): (bool, String)) -> String {
    let ending = if failed {
        "has now ended with an error:"
    } else {
        "has now finished; this is its result:"
    };
    format!(
        "<system-reminder>\n[HANDED-BACK CALL FINISHED]\nThe `{tool}` call {call_key} was handed \
         back early so a new message could go in. It kept running, and {ending}\n\n\
         {body}\n</system-reminder>"
    )
}

pub(super) fn notice_content(outcome: &Outcome, bare: bool) -> (bool, String) {
    match outcome {
        Outcome::Completed { result } if bare => tool_result::render_notice_body(result),
        Outcome::Completed { result } => tool_result::render_notice_result(result),
        Outcome::ProviderError { message, .. } => (true, message.clone()),
        other => (
            true,
            serde_json::to_string(other).unwrap_or_else(|_| "The call failed.".to_owned()),
        ),
    }
}

#[tokio::test]
async fn tool_result_late_notice_reads_negotiated_content_not_an_opaque_result_member() {
    let reply = json!({
        "content":[{"type":"text","text":"model text"}],
        "result":{"content":[{"type":"text","text":"not an envelope"}]},
        "output":"x".repeat(55_000),
    });
    assert_eq!(
        TerminalReply::payload(reply.clone())
            .into_notice(
                Policy {
                    cut: true,
                    format: Format::V1,
                    failed: None,
                    succeeded: None,
                    reserve: 0,
                    saving: None,
                },
                &ResultHooks::default(),
            )
            .await,
        (false, "model text".into())
    );
    assert_eq!(
        TerminalReply::payload(reply)
            .into_notice(
                Policy {
                    cut: false,
                    format: Format::V1,
                    failed: None,
                    succeeded: None,
                    reserve: 0,
                    saving: None,
                },
                &ResultHooks::default(),
            )
            .await,
        (false, "not an envelope".into())
    );
}
