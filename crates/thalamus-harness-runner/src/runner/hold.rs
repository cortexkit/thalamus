//! A session hold stops the runner from starting work without stopping its current turn.
use super::*;
use cortexkit_role_llm_runner::{
    awaits::{AwaitParty, RunAwaits},
    run::RunReason,
};
use rusqlite::OptionalExtension;
use thalamus_harness::ledger::Receipt;

pub use cortexkit_role_llm_runner::ops::SESSION_HOLD as OP;
const NOT_OWNER: &str = "not_session_owner";
const NOT_FOUND: &str = "session_not_found";
const REASON: &str = "session_hold";

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub(crate) struct State {
    pub(super) on: bool,
    rev: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
    since_ms: u64,
}

impl State {
    pub(super) fn awaits(&self, since_ms: u64) -> RunAwaits {
        let mut wait = RunAwaits::new(AwaitParty::Person, since_ms.max(self.since_ms));
        wait.reason = Some(RunReason::from(
            self.reason.as_deref().unwrap_or(REASON).to_owned(),
        ));
        wait
    }
}

/// The wait of `run` while its chat is on hold, or `None` when the hold doesn't keep it: a
/// turn that runs goes on.
pub(super) fn run_wait(
    tx: &store::Tx<'_>,
    run: &read::RunMeta,
) -> rusqlite::Result<Option<RunAwaits>> {
    #[derive(serde::Deserialize)]
    struct Held {
        hold: Option<State>,
    }
    let paused = run.pause_wait().is_some();
    if run.terminal() || !(paused || run.state == "pending") {
        return Ok(None);
    }
    let Some(hold) = tx
        .session_projection::<Held>(&["$.hold", "$.harness"])?
        .and_then(|session| session.hold)
        .filter(|hold| hold.on)
    else {
        return Ok(None);
    };
    let Some(send) = tx.send::<SendRecord>(&run.send_id)? else {
        return Ok(None);
    };
    let waits = paused || waiting_send(&send, Some(run), handed_in(tx, &send)?);
    Ok(waits.then(|| hold.awaits(send.accepted_at)))
}

pub(super) fn waiting_run(run: &RunRecord) -> bool {
    run.is_waiting_for_restart() || run.is_spend_paused() || run.is_plan_paused()
}

pub(super) fn paused_in(tx: &store::Tx<'_>, run_id: &str) -> rusqlite::Result<bool> {
    Ok(tx
        .run_state::<RunRecord>(run_id)?
        .is_some_and(|run| waiting_run(&run)))
}

pub(super) fn waiting_send(send: &SendRecord, run: Option<&read::RunMeta>, handed: bool) -> bool {
    if send.state != SendState::Accepted
        || handed
        || send.delivered.as_ref().is_some_and(|d| d.is_delivered())
        || super::answer_notes::is_in_answer(send)
    {
        return false;
    }
    if send.delivery.is_empty() {
        return send.prompt.is_some()
            && send.ordered.as_ref().is_some_and(|order| {
                !order.withdraw_requested
                    && order
                        .modes
                        .contains(&cortexkit_role_llm_runner::delivery_order::Mode::IdleStart)
            });
    }
    // Once the adapter has accepted the prompt, its text lives in the receipt,
    // not in the send. It still waits if the receipt has not been handed over.
    run.is_some_and(|run| {
        (run.send_id == send.send_id && run.state == "pending")
            || (run.terminal() && run.send_id != send.send_id && send.delivery == "steer")
    })
}

pub(super) fn handed_in(tx: &store::Tx<'_>, send: &SendRecord) -> rusqlite::Result<bool> {
    tx.tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM harness_delivery WHERE id=?1 AND state IN ('handed_to_host','landed','outcome_unknown'))",
        [&send.delivery_id],
        |row| row.get(0),
    )
}

pub(super) fn in_store(tx: &store::Tx<'_>) -> rusqlite::Result<bool> {
    in_db(tx.tx, tx.session_ref)
}

pub(crate) fn in_db(tx: &rusqlite::Transaction<'_>, session_ref: &str) -> rusqlite::Result<bool> {
    tx.query_row(
        "SELECT coalesce(json_extract(record,'$.hold.on'),0) FROM harness_runner_session WHERE session_ref=?1",
        [session_ref],
        |row| row.get(0),
    ).optional().map(|on| on.unwrap_or(false))
}

/// The adapter may have had to wait after the runner chose this delivery. Read
/// the hold and the turn in the transaction that would give the host its receipt.
pub(super) fn handover_allowed(
    tx: &rusqlite::Transaction<'_>,
    receipt: &Receipt,
) -> rusqlite::Result<bool> {
    let rows = tx.prepare_cached(
        "SELECT s.session_ref, s.send_id, json_extract(chat.record,'$.hold.on') FROM harness_runner_send s
         JOIN harness_runner_session chat ON chat.session_ref=s.session_ref
         WHERE json_extract(s.record,'$.delivery_id')=?1 AND json_extract(chat.record,'$.hold.on') IS NOT NULL",
    )?.query_map([&receipt.request.delivery_id.0], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, bool>(2)?))
    })?.collect::<rusqlite::Result<Vec<_>>>()?;
    for (reference, id, held) in rows {
        let tx = store::Tx::detached(tx, &reference);
        let Some(send) = tx.send::<SendRecord>(&id)? else {
            continue;
        };
        if send.state == SendState::Expired {
            return Ok(false);
        }
        if !held {
            continue;
        }
        let Some(run) = tx.run_state::<RunRecord>(&send.run_id)? else {
            return Ok(false);
        };
        if run.send_id == id || waiting_run(&run) || run.terminal() {
            return Ok(false);
        }
        if run.state != "active"
            && !tx
                .send::<SendRecord>(&run.send_id)?
                .map_or(Ok(false), |send| handed_in(&tx, &send))?
        {
            return Ok(false);
        }
    }
    Ok(true)
}

impl Runner {
    pub(super) fn takes_session_holds(&self) -> bool {
        self.session_holds
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn set_session_holds(&self, on: bool) {
        self.session_holds
            .store(on, std::sync::atomic::Ordering::Relaxed);
    }

    /// Fast scheduler check; the ledger checks the same fact again at hand-over.
    pub fn held(&self, session_ref: &str) -> bool {
        self.store.session_held(session_ref)
    }

    pub(crate) fn remember_received_hold(&self, session_ref: &str, on: bool) {
        self.store.remember_session_hold(session_ref, on);
    }

    /// The watcher can defer host observation while a run waits, but the sender's
    /// deadlines still pass. Return the earliest one still to come.
    pub(super) fn expire_held_sends(&self, session_ref: &str) -> Result<Option<u64>, Error> {
        let now = self.now();
        let (due, next) = self
            .store
            .snapshot(session_ref, |tx| send_deadlines(tx, now))?;
        if due.is_empty() {
            return Ok(next);
        }
        self.store.write(session_ref, |tx| {
            if in_store(tx)? {
                expire_sends(tx, now)
            } else {
                Ok(None)
            }
        })
    }

    pub(super) async fn session_hold(
        &self,
        binding: &Binding,
        params: &Value,
    ) -> Result<Value, Refusal> {
        let request = params
            .as_object()
            .ok_or_else(|| "params".to_owned())
            .and_then(cortexkit_role_llm_runner::session_hold::check_request)
            .map_err(|field| Refusal::invalid(&field))?;
        let session_ref = binding.session_ref()?;
        let guard = self.lock(&session_ref).await;
        let _move_activity =
            self.move_activity(&session_ref, crate::agent_data::freeze::Work::Write)?;
        if !request.on && self.held(&session_ref) {
            let waking = self.store.snapshot(&session_ref, |tx| {
                Ok(tx.session::<SessionRecord>()?.is_some_and(|session| {
                    session.owner.admits(binding)
                        && session
                            .hold
                            .is_some_and(|hold| hold.on && hold.rev < request.rev)
                }))
            })?;
            if waking {
                // Settle a deadline that passed since the last sweep before allowing a retry.
                self.host_waiting(&session_ref, None)?;
            }
        }
        let now = self.now();
        let waits = self.waits_of(&session_ref);
        let result = self.store.write(&session_ref, |tx| {
            let Some(session) = tx.session::<SessionRecord>()? else {
                return Ok(Err(not_found()));
            };
            if !session.owner.admits(binding) {
                return Ok(Err(Refusal::new(
                    NOT_OWNER,
                    "only the session's owner may set a hold",
                    None,
                )));
            }
            if session.expired_at.is_some()
                || session.ended_reason.is_some()
                || session.released.is_some()
            {
                return Ok(Err(not_found()));
            }
            let was_on = session.hold.as_ref().is_some_and(|hold| hold.on);
            let (state, woke) = match session.hold {
                Some(held) if held.rev >= request.rev => (held, false),
                // Revision 0 reads: it never sets a hold, also not on a session without one.
                None if request.rev == 0 => (
                    State {
                        on: false,
                        rev: 0,
                        reason: None,
                        since_ms: now,
                    },
                    false,
                ),
                before => {
                    let active = before.filter(|hold| hold.on);
                    let woke = !request.on && active.is_some();
                    if let Some(hold) = active.as_ref().filter(|_| woke) {
                        expire_sends(tx, now)?;
                        stop_clock(tx, hold.since_ms, now)?;
                    }
                    let state = State {
                        on: request.on,
                        rev: request.rev,
                        reason: request.reason,
                        since_ms: active
                            .filter(|_| request.on)
                            .map_or(now, |hold| hold.since_ms),
                    };
                    tx.set_session_hold(&state)?;
                    (state, woke)
                }
            };
            let waiting = waiting_count(tx, &session.lineage)?;
            let told = if state.on != was_on {
                self.log_hold_in(tx, &session_ref, &waits)?
            } else {
                None
            };
            Ok(Ok((state, waiting, woke, told)))
        })??;
        let (state, waiting, woke, told) = result;
        if let Some(wait) = told {
            self.publish_wait_status(&session_ref, wait);
        }
        drop(guard);
        if woke {
            self.plan_looks.now(&session_ref);
            self.wake.notify_one();
            if let Some(runner) = self.self_ref.upgrade() {
                let _observation = tokio::spawn(async move { runner.observe(&session_ref).await });
                #[cfg(test)]
                tests::record_release_observation(_observation);
            }
        }
        let mut reply = json!({"on": state.on, "rev": state.rev, "waiting": waiting});
        if let Some(reason) = state.reason {
            reply["reason"] = json!(reason);
        }
        Ok(reply)
    }
}

fn send_deadlines(
    tx: &store::Tx<'_>,
    now: u64,
) -> rusqlite::Result<(Vec<SendRecord>, Option<u64>)> {
    let mut due = Vec::new();
    let mut next = None;
    for send in tx.live_sends::<SendRecord>()? {
        if send.state == SendState::Accepted {
            if let Some(at) = send
                .host_wait
                .as_ref()
                .map(host_wait::HostWait::ends_at)
                .filter(|at| *at > now)
            {
                next = Some(next.map_or(at, |earliest: u64| earliest.min(at)));
            }
        }
        let Some(at) = send
            .ordered
            .as_ref()
            .filter(|order| !order.withdraw_requested)
            .and_then(|order| order.expires_at_ms)
        else {
            continue;
        };
        if send.state != SendState::Accepted
            || send.delivered.as_ref().is_some_and(|d| d.is_delivered())
            || super::answer_notes::is_in_answer(&send)
            || handed_in(tx, &send)?
        {
            continue;
        }
        if now >= at {
            due.push(send);
        } else {
            next = Some(next.map_or(at, |earliest: u64| earliest.min(at)));
        }
    }
    Ok((due, next))
}

pub(super) fn expire_sends(tx: &mut store::Tx<'_>, now: u64) -> rusqlite::Result<Option<u64>> {
    let (due, next) = send_deadlines(tx, now)?;
    for mut send in due {
        send.state = SendState::Expired;
        send.prompt = None;
        tx.put_send(&send.send_id, &send)?;
        if let Some(mut run) = tx.run_state::<RunRecord>(&send.run_id)?.filter(|run| {
            run.send_id == send.send_id && run.state == "pending" && !waiting_run(run)
        }) {
            run.state = "retracted".into();
            run.ended_at = Some(now);
            tx.put_run_state(&run.run_id, &run)?;
        }
        tx.event(json!({"event": "send_expired", "send_id": send.send_id}));
    }
    Ok(next)
}

fn not_found() -> Refusal {
    Refusal::new(NOT_FOUND, "there is no such session", None)
}

fn waiting_count(tx: &store::Tx<'_>, lineage: &str) -> rusqlite::Result<u64> {
    let runs = tx.live_runs_on::<RunRecord>(lineage)?;
    let mut waiting = runs.iter().filter(|run| waiting_run(run)).count() as u64;
    for send in tx.live_sends_on::<SendRecord>(lineage)? {
        let run = tx.run_summary::<read::RunMeta>(&send.run_id)?;
        if !runs
            .iter()
            .any(|r| r.send_id == send.send_id && waiting_run(r))
            && waiting_send(&send, run.as_ref(), handed_in(tx, &send)?)
        {
            waiting += 1;
        }
    }
    Ok(waiting)
}

fn stop_clock(tx: &store::Tx<'_>, held_since: u64, now: u64) -> rusqlite::Result<()> {
    for mut run in tx.live_runs::<RunRecord>()? {
        if !waiting_run(&run) {
            continue;
        }
        if let Some(restart) = run.restart.as_mut() {
            if restart.exclude_hold_time(held_since, now) {
                tx.put_run_state(&run.run_id, &run)?;
            }
        }
    }
    Ok(())
}

pub(super) fn shift_since(since: &mut u64, held_since: u64, now: u64) {
    *since = since.saturating_add(now.saturating_sub((*since).max(held_since)));
}

#[cfg(test)]
mod tests;
