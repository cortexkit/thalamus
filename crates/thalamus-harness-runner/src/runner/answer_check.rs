//! Check for an answer only at the end of a runner-owned model turn.
use super::{
    delivery, groups, host, store, Error, Refusal, RunRecord, Runner, SendRecord, SendState,
    SessionRecord, Value,
};
use crate::sqlite_integer::read_u64;
use cortexkit_role_llm_runner::answer_check::{AnswerCheck, HOST_CODE};
use cortexkit_role_llm_runner::capabilities::ANSWER_CHECK;
use cortexkit_role_llm_runner::finish::Finish;
use rusqlite::OptionalExtension;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeSet, VecDeque};
use std::sync::Mutex;
use thalamus_harness::ledger::RunModel;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Reminder {
    pub(super) send_id: String,
    after_reply: u64,
    at: u64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    output: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retry_stop: Option<RetryStop>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    failed_ordinal: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum RetryStop {
    Needed,
    Requested(String),
}

/// A run knows only answers made by the tool that it is tracked for.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Answered {
    tool: String,
    pub(super) replies: BTreeSet<String>,
}

impl Answered {
    /// Of a run that starts now. A plan change can take effect with this very start, and the
    /// run is then marked with the new plan's reply method ([`super::reply_method::for_start`]),
    /// so it has to be tracked for the new plan's check as well: its plain text counts as an
    /// answer no longer.
    pub(super) fn starting(session: &SessionRecord) -> Option<Box<Self>> {
        at_start(session).map(|check| {
            Box::new(Self {
                tool: check.tool.clone(),
                replies: BTreeSet::new(),
            })
        })
    }

    pub(super) fn landed(answered: &mut Option<Box<Self>>, session: &SessionRecord) {
        if at_start(session).map(|check| check.tool.as_str())
            != answered.as_ref().map(|tracked| tracked.tool.as_str())
        {
            *answered = Self::starting(session);
        }
    }

    /// Track `run`, which wasn't tracked, from here on: the session's plan has just changed
    /// under it. What came of its earlier calls of the tool isn't known any more, so each
    /// counts as an answer, and none may still be open. Returns whether it is tracked now.
    pub(super) fn from_here(
        tx: &store::Tx<'_>,
        session: &SessionRecord,
        run: &mut RunRecord,
    ) -> rusqlite::Result<bool> {
        let Some(check) = applicable(session).filter(|_| run.answered.is_none()) else {
            return Ok(false);
        };
        run.answered = tx
            .replies_with_calls_of(session, run, &check.tool)?
            .map(|replies| {
                Box::new(Self {
                    tool: check.tool.clone(),
                    replies,
                })
            });
        Ok(run.answered.is_some())
    }
}

/// Each harness's call key names the reply before the call id. Pi and Antigravity can also
/// put their native session name before the reply.
pub(in crate::runner) fn call_reply(harness: &str, key: &str, call: &str) -> Option<String> {
    if harness == host::ANTIGRAVITY && key.starts_with("g:") {
        return crate::neutral::antigravity::reply_of_call_key(key, call).map(str::to_owned);
    }
    let stem = key.strip_suffix(call)?.strip_suffix('/')?;
    match harness {
        host::PI | host::ANTIGRAVITY => Some(stem.rsplit('/').next()?.to_owned()),
        host::CLAUDE_CODE | host::OPENCODE2 => Some(stem.to_owned()),
        _ => None,
    }
}

struct RequestEvidence {
    reference: String,
    run: String,
    reply: String,
    users: AnswerCheckRequest,
}

/// A gateway identified the forwarded request by its native history bounds or,
/// for a rendered view that can omit entries, by the exact entry ids it sent.
#[derive(Clone, Debug)]
pub enum AnswerCheckRequest {
    Through { first: Option<String>, last: String },
    Entries(Vec<String>),
}

/// Requests whose bodies the gateway matched against the transcript. Losing this
/// evidence is safe: the check cannot run without it on a gateway route.
pub(super) struct Evidence(Mutex<VecDeque<RequestEvidence>>, String);

impl Default for Evidence {
    fn default() -> Self {
        Self(Mutex::default(), uuid::Uuid::new_v4().to_string())
    }
}

impl Evidence {
    fn seen(&self, reference: &str, run: &str, reply: &str) -> Option<AnswerCheckRequest> {
        self.0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .rev()
            .find(|entry| entry.reference == reference && entry.run == run && entry.reply == reply)
            .map(|entry| entry.users.clone())
    }

    fn reply_saw(
        &self,
        harness: &str,
        reference: &str,
        run: &str,
        prompt: (&str, u64),
        reply: (&str, u64),
        mut ordinal: impl FnMut(&str) -> rusqlite::Result<Option<u64>>,
    ) -> rusqlite::Result<Option<bool>> {
        Ok(match harness {
            host::OPENCODE2 | host::PI => Some(reply.1 > prompt.1),
            host::CLAUDE_CODE | host::ANTIGRAVITY => match self.seen(reference, run, reply.0) {
                Some(AnswerCheckRequest::Through { first, last }) => {
                    let Some(last) = ordinal(&last)? else {
                        return Ok(None);
                    };
                    let first = match first {
                        Some(mid) => {
                            let Some(at) = ordinal(&mid)? else {
                                return Ok(None);
                            };
                            at
                        }
                        None => 0,
                    };
                    Some((first..=last).contains(&prompt.1))
                }
                Some(AnswerCheckRequest::Entries(mids)) => {
                    Some(mids.iter().any(|mid| mid == prompt.0))
                }
                None => None,
            },
            _ => None,
        })
    }
}

#[cfg(test)]
tokio::task_local! { static TEST_DECLARATION: bool; }

/// Runs `test` on a runner that doesn't serve the reminder, as older versions do.
#[cfg(test)]
pub(super) async fn without_for_test<F: std::future::Future>(test: F) -> F::Output {
    TEST_DECLARATION.scope(false, test).await
}

pub(super) fn declared(harness: &str) -> bool {
    #[cfg(test)]
    if TEST_DECLARATION
        .try_with(|enabled| !enabled)
        .unwrap_or(false)
    {
        return false;
    }
    matches!(
        harness,
        host::OPENCODE2 | host::PI | host::CLAUDE_CODE | host::ANTIGRAVITY
    ) && super::groups_for_harness(harness).contains(&groups::CALL_YIELD)
}

#[cfg(test)]
mod tests;

pub(super) fn applicable(session: &SessionRecord) -> Option<&AnswerCheck> {
    usable(session, session.answer_check.as_ref()?)
}

/// The check of a run that starts now. A change that takes effect with the start leaves the
/// tools as they are, so the session's registrations hold for it, too.
pub(super) fn at_start(session: &SessionRecord) -> Option<&AnswerCheck> {
    match super::session_change::starts_with_the_run(session) {
        Some(change) => usable(session, change.answer_check.as_ref()?),
        None => applicable(session),
    }
}

fn usable<'a>(session: &SessionRecord, check: &'a AnswerCheck) -> Option<&'a AnswerCheck> {
    (super::declares_group(&session.harness, ANSWER_CHECK)
        && super::declares_group(&session.harness, groups::CALL_YIELD)
        && !session.launch.no_tools
        && session
            .registrations
            .iter()
            .any(|registration| registration.names.contains(&check.tool)))
    .then_some(check)
}

pub(super) fn host_parts(
    session: &SessionRecord,
    message: &Value,
) -> Result<Vec<cortexkit_role_llm_runner::read::HostPart>, Refusal> {
    use cortexkit_role_llm_runner::{display, read::HostPart};
    let codec = store::entry_codec::for_session(session)
        .map_err(|_| Refusal::transient("the reminder entry codec is unreadable"))?;
    let row = display::project_with_facts(
        codec.profile(),
        message,
        None,
        &display::ProjectionFacts::default(),
    )
    .map_err(|_| Refusal::transient("the reminder could not be projected"))?;
    Ok(row
        .parts
        .iter()
        .map(|part| HostPart::new(part.part()).with_host_code(HOST_CODE))
        .collect())
}

fn waiting_to_join(run: &RunRecord, sends: &[SendRecord]) -> bool {
    sends.iter().any(|send| {
        send.run_id == run.run_id
            && send.lineage == run.lineage
            && send.state == SendState::Accepted
            && send.delivery == "steer"
            && send.delivered.as_ref().is_none_or(|d| d.r#as == "pending")
    })
}

/// A reminder is admitted as a steer on the run, but its native delivery starts a
/// request on an idle host. Its delivery ID uses the ordinary start suffix for that reason.
fn make_send(
    reference: &str,
    run: &RunRecord,
    check: &AnswerCheck,
    now: u64,
    model: Option<RunModel>,
) -> SendRecord {
    let send_id = format!("answer-check:{}", uuid::Uuid::new_v4());
    SendRecord {
        delivery_id: format!("{}{reference}:{send_id}:start", super::DELIVERY_PREFIX),
        send_id,
        directives: None,
        sender: None,
        lineage: run.lineage.clone(),
        fields: Default::default(),
        delivery: "steer".into(),
        ordered: None,
        run_id: run.run_id.clone(),
        state: SendState::Accepted,
        delivered: None,
        first: false,
        accepted_at: now,
        reconcile_deadline_ms: None,
        host_wait: None,
        wait_for_account: false,
        refuses_limit: true,
        send_awaits: None,
        prompt: Some(check.text.clone()),
        prompt_bytes: None,
        changed_by: Vec::new(),
        client_message_id: None,
        route_decision_id: run.route_decision_id.clone(),
        requested_tier: None,
        temperature: None,
        persistent: run.persistent,
        agent_id: run.agent_id.clone(),
        structured_request: None,
        routing_checked: None,
        interrupt_target: None,
        interrupt_started: false,
        model,
        marks: Default::default(),
        redelivered: false,
        pi_replay: None,
        not_delivered: None,
        notice_maps: false,
        reminder: true,
    }
}

/// The landed send messages of `run`, as the id and place of each, newest first. The run names its
/// sends, and only a send says who wrote a message: Claude Code and Antigravity also store the
/// results of the turn's tools as messages of the user, hundreds in a long turn.
fn landed_messages(
    tx: &store::Tx<'_>,
    run: &RunRecord,
    mut include: impl FnMut(&store::records::SendFacts) -> bool,
) -> rusqlite::Result<Vec<(String, u64)>> {
    let mut messages = Vec::new();
    // A run read without its calls has no `steers` either; the store lists them.
    let steers = tx.run_steers(&run.run_id)?;
    for send in std::iter::once(&run.send_id).chain(&steers) {
        let Some((mid, facts)) = tx.landed_send(send)? else {
            continue;
        };
        if !include(&facts) {
            continue;
        }
        let entry = tx.entry_index_by_mid(&run.lineage, &mid)?;
        if let Some(entry) = entry.filter(|entry| entry.run_id.as_ref() == Some(&run.run_id)) {
            messages.push((mid, entry.ordinal));
        }
    }
    messages.sort_by_key(|(_, at)| std::cmp::Reverse(*at));
    messages.dedup();
    Ok(messages)
}

/// The run's landed sends among the messages of a request, and its newest messages up to the
/// first that is `stored`: a prompt can reach the gateway before intake has stored it.
fn carried<'a>(
    newest_first: impl IntoIterator<Item = &'a str>,
    mut landed: Vec<(String, u64)>,
    mut stored: impl FnMut(&str) -> rusqlite::Result<bool>,
) -> rusqlite::Result<Vec<String>> {
    let mut named = Vec::new();
    let mut newer = true;
    for mid in newest_first {
        if newer && !stored(mid)? {
            named.push(mid.to_owned());
            continue;
        }
        newer = false;
        if landed.is_empty() {
            break;
        }
        if let Some(at) = landed.iter().position(|(sent, _)| sent == mid) {
            named.push(landed.swap_remove(at).0);
        }
    }
    Ok(named)
}

fn person(session: &SessionRecord, facts: &store::records::SendFacts) -> bool {
    is_from_person(session, facts.sender.as_deref(), &facts.marks)
}

/// Whether a message is the person's own: sent for a person, and neither an automatic message
/// nor an agent's words.
pub(super) fn is_from_person(
    session: &SessionRecord,
    sender: Option<&str>,
    marks: &cortexkit_role_llm_runner::message_marks::MessageMarks,
) -> bool {
    !marks.notice
        && marks.speaks_for.is_none()
        && sender.is_some_and(|sender| sender_is_person(&session.senders, sender))
}

fn sender_is_person(
    senders: &[cortexkit_role_llm_runner::delivery_order::PlanSender],
    sender: &str,
) -> bool {
    let sender = delivery::sender_for_plan(senders, sender);
    let predecessor = cortexkit_role_llm_runner::sender_succession::predecessor(senders, sender)
        .map(|module| delivery::sender_for_plan(senders, module));
    senders.iter().any(|grant| {
        grant.person
            && (grant.module == sender
                || predecessor == Some(grant.module.as_str())
                || grant
                    .succeeds
                    .as_deref()
                    .is_some_and(|module| delivery::sender_for_plan(senders, module) == sender))
    })
}

impl RunRecord {
    /// The special spending and failure rules stop once the host has stored output.
    pub(super) fn reminder_open(&self, tx: &store::Tx<'_>) -> rusqlite::Result<bool> {
        let Some(reminder) = self.reminded.as_ref().filter(|reminder| !reminder.output) else {
            return Ok(false);
        };
        let last = tx
            .run_facts(&self.lineage, &self.run_id)?
            .and_then(|facts| facts.final_assistant);
        Ok(last.is_none_or(|last| last <= reminder.after_reply))
    }

    pub(super) fn complete_reminder_in(&mut self, tx: &mut store::Tx<'_>) -> rusqlite::Result<()> {
        let at = self
            .reminded
            .as_ref()
            .expect("only a reminder can fail here")
            .at;
        self.error = None;
        self.restart = None;
        super::restart::end(tx, self, at, "completed", None)
    }

    pub(super) fn retry_stop_pending(&self) -> bool {
        !self.cancel_requested
            && self
                .reminded
                .as_ref()
                .is_some_and(|mark| !mark.output && mark.retry_stop.is_some())
    }

    pub(super) fn retry_stop_requested(&self) -> bool {
        self.retry_stop_pending()
            && self
                .reminded
                .as_ref()
                .is_some_and(|mark| matches!(mark.retry_stop, Some(RetryStop::Requested(_))))
    }

    pub(super) fn reminder_retry_end(
        &self,
        host_over: bool,
    ) -> Option<(String, Option<cortexkit_role_llm_runner::run::RunError>)> {
        (host_over && self.retry_stop_requested()).then(|| ("completed".into(), None))
    }
}

pub(in crate::runner) fn not_delivered(
    send: &mut SendRecord,
    runs: &mut [RunRecord],
    events: &mut Vec<Value>,
    changed_runs: &mut BTreeSet<String>,
) {
    super::events::mark_not_delivered(
        send,
        cortexkit_role_llm_runner::send::REASON_HANDOVER_FAILED,
    );
    events.push(json!({"event": "delivered", "send_id": send.send_id, "as": "not_sent"}));
    if let Some(run) = runs
        .iter_mut()
        .find(|run| run.run_id == send.run_id && !run.terminal())
    {
        let cancelled = run.cancel_requested;
        run.state = if cancelled { "cancelled" } else { "completed" }.into();
        run.ended_at = run.reminded.as_ref().map(|reminder| reminder.at);
        changed_runs.insert(run.run_id.clone());
        events.push(json!({"event": "run_ended", "run_id": run.run_id, "state": run.state}));
    }
}

pub(super) fn cannot_deliver(
    send: &SendRecord,
    state: &thalamus_harness::ledger::ReceiptState,
) -> bool {
    use thalamus_harness::ledger::ReceiptState;
    send.reminder && matches!(state, ReceiptState::Accepted | ReceiptState::NotSent { .. })
}

/// Do not let an observation of the original idle boundary end the run before the
/// reminder's receipt is settled. A cancelled run still follows ordinary stop handling.
pub(super) fn delivering(run: &RunRecord, sends: &[SendRecord]) -> bool {
    !run.cancel_requested
        && run.reminded.as_ref().is_some_and(|reminder| {
            sends.iter().any(|send| {
                send.send_id == reminder.send_id
                    && send.state == SendState::Accepted
                    && send.delivered.is_none()
            })
        })
}

/// Even a reply that ended with an error may have shown text or called a tool.
/// After that output, the reminder must no longer hide a later failure of the run.
pub(super) fn note_output(
    runs: &mut [RunRecord],
    changed: &mut BTreeSet<String>,
    id: &str,
    ordinal: u64,
    rows: &[super::read::Row],
) {
    if let Some(reminder) = runs
        .iter_mut()
        .find(|run| run.run_id == id)
        .and_then(|run| run.reminded.as_mut())
        .filter(|reminder| !reminder.output && ordinal > reminder.after_reply)
    {
        if rows.iter().any(|row| {
            row.role == "assistant"
                && (!row.tool_calls.is_empty() || row.text.iter().any(|text| !text.is_empty()))
        }) {
            reminder.output = true;
            changed.insert(id.to_owned());
        }
    }
}

/// A host may store a failed reply before the observer can finish the run.
/// Keep that fact, not the reply's body, so a restart never retries the failure.
pub(super) fn note_stored_failure(
    tx: &store::Tx<'_>,
    run_id: &str,
    mid: &str,
    body: &Value,
) -> rusqlite::Result<()> {
    let Some(mut run) = tx.run_state::<RunRecord>(run_id)? else {
        return Ok(());
    };
    if run.state != "active" || run.cancel_requested || !run.reminder_open(tx)? {
        return Ok(());
    }
    let mark = run.reminded.as_mut().expect("an open reminder has a mark");
    let Some(at) = tx
        .entry_ordinal(&run.lineage, mid)?
        .filter(|at| *at > mark.after_reply)
    else {
        return Ok(());
    };
    let raw = serde_json::value::to_raw_value(body)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
    let rows = super::read::parse_indexed(vec![(mid.to_owned(), raw)]);
    let Some(reply) = rows.first() else {
        return Ok(());
    };
    if !reply.tool_calls.is_empty() || reply.text.iter().any(|text| !text.is_empty()) {
        mark.output = true;
    } else if super::read::outcome(&[reply], false, None).is_some_and(|(state, error)| {
        state == "error"
            && error.is_some_and(|error| {
                !storage_failure(&error.provider_code)
                    && !error.reason.as_deref().is_some_and(storage_failure)
            })
    }) {
        mark.failed_ordinal = Some(at);
    } else {
        return Ok(());
    }
    tx.put_run_state(run_id, &run)
}

impl Runner {
    /// Record the need to abort before asking the host. A restart can then finish
    /// the same decision without offering the reminder again.
    pub(super) fn schedule_reminder_retry_stop(
        &self,
        reference: &str,
        id: &str,
    ) -> Result<bool, Error> {
        self.store.write(reference, |tx| {
            let Some(mut run) = tx.run_state::<RunRecord>(id)? else {
                return Ok(false);
            };
            if run.state != "active" || run.cancel_requested || !run.reminder_open(tx)? {
                return Ok(false);
            }
            let mark = run.reminded.as_mut().expect("an open reminder has a mark");
            if mark.retry_stop.is_none() {
                mark.retry_stop = Some(RetryStop::Needed);
                tx.put_run_state(id, &run)?;
            }
            Ok(true)
        })
    }

    pub(super) async fn stop_busy_reminder_retry(
        &self,
        native: (&str, &SessionRecord, &thalamus_harness::contract::SessionId),
        guard: &mut Option<super::session_lock::SessionGuard>,
        state: host::HostState,
        runs: &[RunRecord],
        unreadable: &BTreeSet<String>,
    ) -> Result<bool, Error> {
        if state != host::HostState::Busy {
            return Ok(false);
        }
        let Some(run) = runs
            .iter()
            .find(|run| run.retry_stop_pending() && !unreadable.contains(&run.run_id))
        else {
            return Ok(false);
        };
        let (reference, session, native) = native;
        let id = &run.run_id;
        let requested = self.store.write(reference, |tx| {
            let Some(mut run) = tx.run_state::<RunRecord>(id)? else { return Ok(false) };
            if run.state != "active" || !run.retry_stop_pending() || !run.reminder_open(tx)? {
                return Ok(false);
            }
            let mark = run.reminded.as_mut().expect("a retry stop has a mark");
            if matches!(mark.retry_stop.as_ref(), Some(RetryStop::Requested(epoch)) if epoch == &self.answer_check_evidence.1) {
                return Ok(false);
            }
            mark.retry_stop = Some(RetryStop::Requested(self.answer_check_evidence.1.clone()));
            tx.put_run_state(id, &run)?;
            Ok(true)
        })?;
        if !requested {
            return Ok(true);
        }
        let host = self.host_for(session)?;
        let stopped = self
            .session_io_host(reference, guard, host.interrupt(&session.key, native))
            .await;
        if !matches!(stopped, Ok(Ok(()))) {
            // An unconfirmed abort doesn't make the run safe to end. Try again only
            // if the host still reports that the reminder is busy.
            self.store
                .write(reference, |tx| reset_retry_abort(tx, id))?;
        }
        self.wake.notify_one();
        stopped.map(|_| true)
    }

    /// The first native message that counts toward a reminded run's step limit.
    /// Some hosts start an idle prompt with a fresh native turn counter.
    pub fn reminder_run_start(
        &self,
        reference: &str,
        run: &RunRecord,
    ) -> Result<Option<String>, Error> {
        if run.reminded.is_none() {
            return Ok(None);
        }
        self.store.snapshot(reference, |tx| {
            Ok(tx
                .run_entry_window(&run.lineage, &run.run_id)?
                .into_iter()
                .find(|row| {
                    row.run_id.as_deref() == Some(run.run_id.as_str()) && row.origin == "host"
                })
                .map(|row| row.mid))
        })
    }

    /// Which messages of run `run_id` a request carries, given its message ids, newest first.
    /// A session plan can change which senders it marks `person` before the run ends. Keep
    /// the IDs independent of that flag, looking up only the few messages the run's sends wrote.
    pub fn answer_check_rendered<'a>(
        &self,
        reference: &str,
        run_id: &str,
        newest_first: impl IntoIterator<Item = &'a str>,
    ) -> Result<Option<AnswerCheckRequest>, Error> {
        self.store.snapshot(reference, |tx| {
            let Some(session) = tx.session::<SessionRecord>()? else {
                return Ok(None);
            };
            if applicable(&session).is_none() {
                return Ok(None);
            }
            let Some(run) = tx.run_state::<RunRecord>(run_id)? else {
                return Ok(None);
            };
            let landed = landed_messages(tx, &run, |_| true)?;
            let named = carried(newest_first, landed, |mid| {
                Ok(tx.entry_ordinal(&session.lineage, mid)?.is_some())
            })?;
            Ok(Some(AnswerCheckRequest::Entries(named)))
        })
    }

    /// Link the gateway's evidence to the native id of the response, not the ordinal
    /// at which the response happened to reach the transcript.
    pub fn answer_check_reply(
        &self,
        reference: &str,
        run: &str,
        reply: &str,
        users: AnswerCheckRequest,
    ) {
        let mut evidence = self
            .answer_check_evidence
            .0
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if evidence.len() == 2048 {
            evidence.pop_front();
        }
        evidence.push_back(RequestEvidence {
            reference: reference.into(),
            run: run.into(),
            reply: reply.into(),
            users,
        });
    }

    /// What the runner knows `reply` of run `run` saw.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn answer_check_seen_for_test(
        &self,
        reference: &str,
        run: &str,
        reply: &str,
    ) -> Option<AnswerCheckRequest> {
        self.answer_check_evidence.seen(reference, run, reply)
    }

    pub(super) fn reminder_failure(
        &self,
        reference: &str,
        run: &RunRecord,
        ending: &mut (String, Option<cortexkit_role_llm_runner::run::RunError>),
        host_over: bool,
    ) -> Result<Option<u64>, Error> {
        let Some(reminder) = run.reminded.as_ref() else {
            return Ok(None);
        };
        let terminal = ending.0.as_str();
        let error = ending.1.as_ref();
        let retry_ended = host_over
            && run.retry_stop_pending()
            && (terminal == "completed"
                || (terminal == "interrupted" && run.retry_stop_requested()));
        if run.cancel_requested
            || !(terminal == "error" || retry_ended)
            || error.is_some_and(|error| {
                storage_failure(&error.provider_code)
                    || error.reason.as_deref().is_some_and(storage_failure)
            })
        {
            return Ok(None);
        }
        let open = self.store.snapshot(reference, |tx| run.reminder_open(tx))?;
        if open {
            *ending = ("completed".into(), None);
        }
        Ok(open.then_some(reminder.at))
    }

    /// Read only the ending run's ordinal window. Its neighboring entries can hold call
    /// results, but only prompts and replies attributed to this run can qualify.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn check_answer(
        &self,
        reference: &str,
        session: &SessionRecord,
        run: &mut RunRecord,
        sends: &[SendRecord],
        host_state: host::HostState,
        blocked: bool,
        now: u64,
    ) -> Result<Option<SendRecord>, Error> {
        let Some(check) = applicable(session) else {
            return Ok(None);
        };
        if blocked
            || host_state != host::HostState::Idle
            || run.state != "completed"
            || run.cancel_requested
            || run.structured_request.is_some()
            || run.is_waiting_for_restart()
            || run.reminded.is_some()
            || !run.held_calls.is_empty()
            || session.awaiting_adopt
            || session.parked
        {
            return Ok(None);
        }
        if waiting_to_join(run, sends) {
            run.state = "active".into();
            return Ok(None);
        }
        let Some(answered) = run
            .answered
            .as_ref()
            .filter(|tracked| tracked.tool == check.tool)
        else {
            return Ok(None);
        };
        let boundary = self.store.snapshot(reference, |tx| {
            if tx.fork_of_child(&session.session)?.is_some()
                || tx.has_open_calls(&run.run_id)?
                || tx.has_unsettled_answer_calls(session, run)?
            {
                return Ok(None);
            }
            // The model didn't end by itself when its reply was cut, filtered or failed. Any
            // other reason, also an unknown one, is its own end.
            let facts = tx.run_facts(&run.lineage, &run.run_id)?;
            if let Some(Finish::Length | Finish::ContentFilter | Finish::Error) =
                facts.and_then(|facts| super::read::normalized_finish(session, &facts))
            {
                return Ok(None);
            }
            let Some(prompt) = landed_messages(tx, run, |facts| person(session, facts))?
                .into_iter()
                .next()
            else {
                return Ok(None);
            };
            let mut replies = tx.tx.prepare_cached(
                "SELECT mid,ordinal FROM harness_runner_entry INDEXED BY harness_runner_entry_run
                 WHERE session_ref=?1 AND lineage=?2 AND run_id=?3 AND origin='host'
                   AND role='assistant'
                 ORDER BY ordinal DESC",
            )?;
            let read = |r: &rusqlite::Row<'_>| Ok((r.get::<_, String>(0)?, read_u64(r, 1)?));
            let native_order = matches!(session.harness.as_str(), host::OPENCODE2 | host::PI);
            let mut seen = false;
            let mut last = None;
            for entry in replies.query_map((reference, &session.lineage, &run.run_id), read)? {
                let (mid, ordinal) = entry?;
                if run.kept_cut_reply(&mid) {
                    continue;
                }
                last.get_or_insert(ordinal);
                if native_order {
                    seen = ordinal > prompt.1;
                    break;
                }
                let Some(saw) = self.answer_check_evidence.reply_saw(
                    &session.harness,
                    reference,
                    &run.run_id,
                    (&prompt.0, prompt.1),
                    (&mid, ordinal),
                    |mid| tx.entry_ordinal(&session.lineage, mid),
                )?
                else {
                    return Ok(None);
                };
                if saw {
                    seen = true;
                    break;
                }
            }
            if seen {
                let mut reply = tx.tx.prepare_cached(
                    "SELECT ordinal FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2
                       AND mid=?3 AND run_id=?4 AND role='assistant' AND origin='host'",
                )?;
                for mid in &answered.replies {
                    if run.kept_cut_reply(mid) {
                        continue;
                    }
                    let Some(ordinal) = reply
                        .query_row((reference, &session.lineage, mid, &run.run_id), |r| {
                            read_u64(r, 0)
                        })
                        .optional()?
                    else {
                        continue;
                    };
                    if self.answer_check_evidence.reply_saw(
                        &session.harness,
                        reference,
                        &run.run_id,
                        (&prompt.0, prompt.1),
                        (mid, ordinal),
                        |mid| tx.entry_ordinal(&session.lineage, mid),
                    )? != Some(false)
                    {
                        return Ok(None);
                    }
                }
            }
            Ok(last.filter(|_| seen))
        })?;
        let Some(after_reply) = boundary else {
            return Ok(None);
        };
        let send = make_send(reference, run, check, now, run.model.clone());
        run.reminded = Some(Box::new(Reminder {
            send_id: send.send_id.clone(),
            after_reply,
            at: now,
            output: false,
            retry_stop: None,
            failed_ordinal: None,
        }));
        run.steers.push(send.send_id.clone());
        run.state = "active".into();
        Ok(Some(send))
    }
}

fn reset_retry_abort(tx: &store::Tx<'_>, id: &str) -> rusqlite::Result<()> {
    let Some(mut run) = tx.run_state::<RunRecord>(id)? else {
        return Ok(());
    };
    if run.state == "active" && run.retry_stop_pending() {
        let mark = run.reminded.as_mut().expect("a retry stop has a mark");
        if matches!(mark.retry_stop, Some(RetryStop::Requested(_))) {
            mark.retry_stop = Some(RetryStop::Needed);
            tx.put_run_state(id, &run)?;
        }
    }
    Ok(())
}

fn storage_failure(code: &str) -> bool {
    code.contains("store") || code.contains("storage")
}

/// A refused request or a stored failed step cannot become another reminder
/// attempt after the old host is unable to continue the turn.
pub(super) fn stored_reminder_failure(
    tx: &store::Tx<'_>,
    run: &RunRecord,
) -> rusqlite::Result<bool> {
    let refused = tx
        .step_refusal()?
        .is_some_and(|refusal| refusal.run_id == run.run_id && !storage_failure(&refusal.reason));
    Ok(refused
        || run.retry_stop_pending()
        || run
            .reminded
            .as_ref()
            .is_some_and(|mark| mark.failed_ordinal.is_some()))
}
