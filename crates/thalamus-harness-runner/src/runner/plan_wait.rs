//! A message that a person sends while their plan's limit is used up waits here, and goes to the
//! program once the limit is over (`wait_for_account` on the send).
//!
//! It has to wait before its program gets it: nobody can take a message back out of the program's
//! own history. So routing is asked first whether the limit closes every path of the chat's model
//! ([`crate::routing::PlanBlock`]). It gives out no account for that. The program's own first
//! request asks for the account, with what only its plugin knows, such as the account whose
//! prompt cache is still warm.
//!
//! The send says what it waits for in `send_awaits`, which is in the store, so a restart keeps the
//! wait. When it is looked at next is kept in memory: after a restart, that is at once.

use super::*;
use crate::routing::PlanBlock;
use cortexkit_role_llm_runner::{
    awaits::{AwaitParty, RunAwaits},
    errors::provider_codes,
    run::{RunError, RunReason},
    send::REASON_START_REFUSED,
};

/// The send's member that asks for the wait.
pub(super) const FIELD: &str = "wait_for_account";

/// Whether a send asks to wait until the plan's limit is over.
pub(super) fn requested(send: &Map<String, Value>) -> Result<bool, Refusal> {
    match send.get(FIELD) {
        None | Some(Value::Null) => Ok(false),
        Some(Value::Bool(waits)) => Ok(*waits),
        Some(_) => Err(Refusal::invalid(FIELD)),
    }
}

/// How long a wait goes without another look. A limit can be over before its time: the person
/// takes a saved reset, or another account comes free.
pub(super) const LOOK_MS: u64 = 60_000;
/// The next look when nobody could say whether the limit is over.
pub(super) const UNANSWERED_MS: u64 = 15_000;

/// When each waiting chat is looked at next, with the send that waits in it.
#[derive(Default)]
pub(super) struct Looks(Mutex<BTreeMap<String, (String, u64)>>);

impl Looks {
    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, (String, u64)>> {
        self.0.lock().unwrap_or_else(|p| p.into_inner())
    }

    pub(super) fn due(&self, session: &str, send_id: &str) -> Option<u64> {
        let looks = self.lock();
        let (waiting, due) = looks.get(session)?;
        (waiting == send_id).then_some(*due)
    }

    pub(super) fn schedule(&self, session: &str, id: &str, due: u64) {
        self.lock().insert(session.to_owned(), (id.to_owned(), due));
    }

    /// Look at the chat at once: another message came, or its plan changed.
    pub(super) fn now(&self, session: &str) {
        self.lock().remove(session);
    }

    pub(super) fn forget(&self, gone: impl Fn(&String) -> bool) {
        self.lock().retain(|session, _| !gone(session));
    }
}

pub(super) fn is_plan_wait(wait: &RunAwaits) -> bool {
    wait.reason == Some(RunReason::AccountLimit)
}

fn waits(send: &SendRecord) -> bool {
    send.send_awaits.as_deref().is_some_and(is_plan_wait)
}

/// The send that waits for the plan, if one of the session does.
fn waiting(tx: &store::Tx<'_>) -> rusqlite::Result<Option<SendRecord>> {
    for id in tx.send_wait_ids()? {
        if let Some(send) = tx.send::<SendRecord>(&id)?.filter(waits) {
            return Ok(Some(send));
        }
    }
    Ok(None)
}

/// `send` as it is stored now, when it still starts a run that hasn't begun.
fn unstarted(tx: &store::Tx<'_>, send: &SendRecord) -> rusqlite::Result<Option<SendRecord>> {
    let stored = tx.send::<SendRecord>(&send.send_id)?.filter(|stored| {
        stored.state == SendState::Accepted
            && stored.delivery_id == send.delivery_id
            && stored.delivered.is_none()
    });
    let Some(stored) = stored else {
        return Ok(None);
    };
    let run = tx.run_summary::<read::RunMeta>(&stored.run_id)?;
    Ok(run
        .is_some_and(|run| run.send_id == stored.send_id && run.state == "pending")
        .then_some(stored))
}

impl Runner {
    pub(super) fn takes_plan_waits(&self) -> bool {
        self.plan_waits.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn set_plan_waits(&self, on: bool) {
        self.plan_waits
            .store(on, std::sync::atomic::Ordering::Relaxed);
    }

    /// Whether `send` can't start its run yet, because it or a message before it waits for the
    /// plan and isn't to be looked at yet.
    pub(super) fn waits_for_plan(
        &self,
        session_ref: &str,
        send: &SendRecord,
    ) -> Result<bool, Error> {
        self.store.snapshot(session_ref, |tx| {
            let Some(waiting) = waiting(tx)? else {
                return Ok(false);
            };
            if waiting.send_id == send.send_id {
                let due = self.plan_looks.due(session_ref, &send.send_id);
                return Ok(due.is_some_and(|due| self.now() < due));
            }
            Ok(unstarted(tx, send)?.is_some())
        })
    }

    /// When the chat is looked at next, if all it has to do is to wait for its plan.
    pub(super) fn next_plan_look(
        &self,
        tx: &store::Tx<'_>,
        runs: &[RunRecord],
    ) -> rusqlite::Result<Option<u64>> {
        if self.plan_looks.lock().get(tx.session_ref).is_none()
            || runs.iter().any(|run| run.state != "pending")
        {
            return Ok(None);
        }
        let due = waiting(tx)?.and_then(|send| self.plan_looks.due(tx.session_ref, &send.send_id));
        Ok(due.filter(|due| *due > self.now()))
    }

    /// Whether the run that `send` starts can begin. When the plan's limit closes every path of
    /// its model, the send is stored as waiting for it and isn't handed over.
    pub(super) async fn plan_lets_start(
        &self,
        session_ref: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
        session: &SessionRecord,
        send: &SendRecord,
    ) -> Result<bool, Refusal> {
        if !send.wait_for_account {
            return Ok(true);
        }
        let routing = &self.store.routing;
        let relay = routing.read().unwrap_or_else(|p| p.into_inner()).clone();
        let model = send::asked_model(session, send.model.as_ref());
        let (Some(relay), Some((provider, model))) = (relay, model) else {
            return Ok(true);
        };
        let run = self.store.snapshot(session_ref, |tx| {
            tx.run_summary::<read::RunMeta>(&send.run_id)
        })?;
        if run.is_some_and(|run| run.send_id != send.send_id) {
            return Ok(true); // It joins a run under way.
        }
        if self.held(session_ref) {
            return Ok(false);
        }
        let key = (session_ref.to_owned(), send.run_id.clone());
        let Some(_asking) = self.route_preflight(key) else {
            return Ok(false);
        };
        let provider = provider_names::fleet_provider(&provider).to_owned();
        let answer = self
            .session_io(session_ref, guard, relay.plan_block(&provider, &model))
            .await?;
        let now = self.now();
        let mut look = None;
        let mut over = false;
        let starts = self.store.write(session_ref, |tx| {
            if super::hold::in_store(tx)? {
                return Ok(false);
            }
            let Some(mut stored) = unstarted(tx, send)? else {
                return Ok(false);
            };
            let before = stored.send_awaits.take().filter(|wait| is_plan_wait(wait));
            let (wait, after_ms) = match (answer, &before) {
                (PlanBlock::Unknown, Some(before)) => ((**before).clone(), UNANSWERED_MS),
                (PlanBlock::Open | PlanBlock::Unknown, _) => {
                    if before.is_some() {
                        tx.set_send_awaits(&send.send_id, None)?;
                    }
                    return Ok(true);
                }
                (
                    PlanBlock::Blocked {
                        retry_after_ms,
                        resets_at_ms,
                    },
                    before,
                ) => {
                    let since = before.as_ref().map_or(now, |wait| wait.since_ms);
                    let mut wait = RunAwaits::new(AwaitParty::Runner, since);
                    wait.reason = Some(RunReason::AccountLimit);
                    wait.next_ms = resets_at_ms.filter(|at| *at > now);
                    let after = retry_after_ms.unwrap_or(LOOK_MS);
                    (wait, after.clamp(1_000, LOOK_MS))
                }
            };
            let ordered = stored.ordered.as_ref();
            if ordered
                .and_then(|order| order.expires_at_ms)
                .is_some_and(|at| now >= at)
            {
                stored.state = SendState::Expired;
                stored.prompt = None;
                tx.put_send(&stored.send_id, &stored)?;
                if let Some(mut run) = tx.run::<RunRecord>(&stored.run_id)? {
                    run.state = "retracted".into();
                    run.ended_at = Some(now);
                    tx.put_run(&stored.run_id, &run)?;
                }
                tx.event(json!({"event": "send_expired", "send_id": stored.send_id}));
                return Ok(false);
            }
            over = now.saturating_sub(wait.since_ms) >= restart::MAX_CHAT_PAUSE_MS;
            if over {
                return Ok(false);
            }
            // Its host isn't what it waits for.
            if stored.host_wait.take().is_some() {
                tx.put_send(&stored.send_id, &stored)?;
            }
            tx.set_send_awaits(&stored.send_id, Some(&wait))?;
            look = Some(now.saturating_add(after_ms));
            Ok(false)
        })?;
        match look {
            Some(due) => self.plan_looks.schedule(session_ref, &send.send_id, due),
            None => self.plan_looks.now(session_ref),
        }
        if over {
            let error = RunError::new(
                "transient",
                "the message waited for the plan's limit for 14 days",
                provider_codes::ACCOUNT_LIMIT_EXHAUSTED,
            );
            self.end_run_before_delivery(session_ref, &send.run_id, REASON_START_REFUSED, error)?;
        }
        Ok(starts)
    }
}
