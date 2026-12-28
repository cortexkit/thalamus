//! An opted-in message waits here until the model has an account: either the plan's limit clears
//! or the person renews a sign-in (`wait_for_account` on the send).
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
    awaits::{AwaitAction, AwaitParty, AwaitPerson, RunAwaits},
    run::RunReason,
};

// The runner role crate has these names from 0.10.86 on.
pub(super) const FIELD: &str = "wait_for_account";
pub(super) const WAITING_SEND: &str = "waiting_send";

/// Whether a send asks to wait for an account.
pub(super) fn requested(send: &Map<String, Value>) -> Result<bool, Refusal> {
    match send.get(FIELD) {
        None => Ok(false),
        Some(Value::Bool(true)) => {
            if send
                .get("send_id")
                .and_then(Value::as_str)
                .is_none_or(str::is_empty)
            {
                return Err(Refusal::invalid("send_id"));
            }
            Ok(true)
        }
        Some(_) => Err(Refusal::invalid(FIELD)),
    }
}

/// How long a wait goes without another look. A limit can be over before its time: the person
/// takes a saved reset, or another account comes free.
pub(super) const LOOK_MS: u64 = 60_000;
/// The next look when routing or the vault could not say whether the wait is over.
pub(super) const UNANSWERED_MS: u64 = 15_000;

/// When each waiting chat is looked at next, with the send that waits in it.
#[derive(Default)]
pub(super) struct Looks {
    due: Mutex<BTreeMap<String, (String, u64)>>,
    accounts: std::sync::atomic::AtomicU64,
}

impl Looks {
    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, (String, u64)>> {
        self.due.lock().unwrap_or_else(|p| p.into_inner())
    }

    pub(super) fn due(&self, session: &str, send_id: &str) -> Option<u64> {
        let looks = self.lock();
        let (waiting, due) = looks.get(session)?;
        (waiting == send_id).then_some(*due)
    }

    pub(super) fn scheduled(&self, session: &str) -> Option<(String, u64)> {
        self.lock().get(session).cloned()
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

pub(super) fn is_account_wait(wait: &RunAwaits) -> bool {
    matches!(
        wait.reason,
        Some(RunReason::AccountLimit | RunReason::AuthRequired)
    )
}

fn waits(send: &SendRecord) -> bool {
    send.send_awaits.as_deref().is_some_and(is_account_wait)
}

/// The oldest send that waits for an account, if any.
pub(super) fn waiting(tx: &store::Tx<'_>) -> rusqlite::Result<Option<SendRecord>> {
    for id in tx.send_wait_ids()? {
        if let Some(send) = tx.send::<SendRecord>(&id)?.filter(waits) {
            return Ok(Some(send));
        }
    }
    Ok(None)
}

pub(super) fn waiting_head(tx: &store::Tx<'_>) -> rusqlite::Result<Option<Value>> {
    Ok(waiting(tx)?.and_then(|send| {
        let wait = send.send_awaits.as_deref()?;
        let mut awaits = json!(wait);
        super::causes::send_wait(&mut awaits, &send, false);
        Some(json!({
            "send_id": super::send_events::wire_id(&send),
            "since_ms": wait.since_ms,
            "awaits": awaits,
        }))
    }))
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
    if super::hold::handed_in(tx, &stored)? {
        return Ok(None);
    }
    let run = tx.run_summary::<read::RunMeta>(&stored.run_id)?;
    Ok(run
        .is_some_and(|run| run.send_id == stored.send_id && run.state == "pending")
        .then_some(stored))
}

impl Runner {
    /// Drop scheduled looks so a newly usable account needn't wait for the next timer.
    pub fn account_availability_changed(&self) {
        if !self.takes_plan_waits() {
            return;
        }
        self.plan_looks
            .accounts
            .fetch_add(1, std::sync::atomic::Ordering::Release);
        // The sweep also has its own timers. Mark these chats for a visit now rather than
        // waking a sweep that still thinks none of them is due.
        let due = std::mem::take(&mut *self.plan_looks.lock());
        for session in due.keys() {
            self.store.written.mark(session);
        }
        self.wake.notify_one();
    }

    pub fn account_availability_revision(&self) -> u64 {
        self.plan_looks
            .accounts
            .load(std::sync::atomic::Ordering::Acquire)
    }

    pub(super) fn check_plan_wait(&self, send: &Map<String, Value>) -> Result<(), Refusal> {
        if send.contains_key(FIELD) && !self.takes_plan_waits() {
            return Err(Refusal::invalid(FIELD));
        }
        requested(send).map(|_| ())
    }

    pub(super) fn takes_plan_waits(&self) -> bool {
        self.plan_waits.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn set_plan_waits(&self, on: bool) {
        self.plan_waits
            .store(on, std::sync::atomic::Ordering::Relaxed);
    }

    pub(super) fn wait_for_sign_in(
        &self,
        session_ref: &str,
        send: &SendRecord,
        on: Option<String>,
    ) -> Result<(), Error> {
        if self.stops_everything(session_ref) {
            return Ok(());
        }
        let now = self.now();
        let waiting = self.store.write(session_ref, |tx| {
            if super::hold::in_store(tx)? {
                return Ok(false);
            }
            let Some(mut stored) = unstarted(tx, send)? else {
                return Ok(false);
            };
            let since = stored
                .send_awaits
                .as_deref()
                .filter(|wait| is_account_wait(wait))
                .map_or(now, |wait| wait.since_ms);
            let mut wait = RunAwaits::new(AwaitParty::Person, since);
            wait.reason = Some(RunReason::AuthRequired);
            let mut person = AwaitPerson::new(AwaitAction::SignIn);
            person.on = on;
            wait.person = Some(person);
            if stored.host_wait.take().is_some() {
                tx.put_send(&stored.send_id, &stored)?;
            }
            tx.set_send_awaits(&stored.send_id, Some(&wait))?;
            Ok(true)
        })?;
        if waiting {
            self.plan_looks
                .schedule(session_ref, &send.send_id, now.saturating_add(LOOK_MS));
        }
        Ok(())
    }

    pub(super) fn keep_unverified_sign_in(
        &self,
        session_ref: &str,
        send: &SendRecord,
    ) -> Result<bool, Error> {
        let waiting = self.store.snapshot(session_ref, |tx| {
            Ok(unstarted(tx, send)?
                .and_then(|stored| stored.send_awaits)
                .is_some_and(|wait| wait.reason == Some(RunReason::AuthRequired)))
        })?;
        if waiting {
            self.plan_looks.schedule(
                session_ref,
                &send.send_id,
                self.now().saturating_add(UNANSWERED_MS),
            );
        }
        Ok(waiting)
    }

    pub(super) fn expire_account_send(
        &self,
        session_ref: &str,
        send: &SendRecord,
    ) -> Result<bool, Error> {
        let now = self.now();
        if !send.wait_for_account || account_deadline(send).is_none_or(|at| now < at) {
            return Ok(false);
        }
        self.store
            .write(session_ref, |tx| super::hold::expire_sends(tx, now))?;
        self.plan_looks.now(session_ref);
        self.wake.notify_one();
        Ok(true)
    }

    /// Whether `send` can't start its run yet, because it or a message before it waits for an
    /// account and isn't due for another look.
    pub(super) fn waits_for_account(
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
                let now = self.now();
                return Ok(due.is_some_and(|due| now < due)
                    && account_deadline(&waiting).is_none_or(|deadline| now < deadline));
            }
            Ok(unstarted(tx, send)?.is_some())
        })
    }

    /// When the chat is looked at next, if all it has to do is to wait for an account.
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
        let due = waiting(tx)?.and_then(|send| {
            let due = self.plan_looks.due(tx.session_ref, &send.send_id)?;
            Some(account_deadline(&send).map_or(due, |deadline| deadline.min(due)))
        });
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
        let effective = send::starting_model(session, send.model.as_ref());
        let model = send::asked_model(session, effective.as_ref());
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
        let revision = self.account_availability_revision();
        let answer = match (relay, model) {
            (Some(relay), Some((provider, model))) => {
                let provider = provider_names::fleet_provider(&provider);
                match self
                    .session_io(session_ref, guard, relay.plan_block(provider, &model))
                    .await
                {
                    Ok(answer) => answer,
                    Err(error) if super::io_phase::stale(&error) => {
                        self.wake.notify_one();
                        return Ok(false);
                    }
                    Err(error) => return Err(error.into()),
                }
            }
            _ => PlanBlock::Unknown,
        };
        if revision != self.account_availability_revision()
            || self.stops_everything(session_ref)
            || self.delivery_offer_in_flight(&send.delivery_id)
            || self.expire_account_send(session_ref, send)?
        {
            return Ok(false);
        }
        let now = self.now();
        let mut look = None;
        let starts = self.store.write(session_ref, |tx| {
            if super::hold::in_store(tx)? {
                return Ok(false);
            }
            let Some(mut stored) = unstarted(tx, send)? else {
                return Ok(false);
            };
            if stored.model != send.model {
                return Ok(false); // The chat changed models while routing was asked.
            }
            let before = stored
                .send_awaits
                .take()
                .filter(|wait| is_account_wait(wait));
            let (wait, after_ms) = match (answer, &before) {
                (PlanBlock::Unknown, Some(before))
                    if before.reason == Some(RunReason::AccountLimit) =>
                {
                    ((**before).clone(), UNANSWERED_MS)
                }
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
                    let after = retry_after_ms.unwrap_or_else(|| {
                        if wait.next_ms.is_some() {
                            LOOK_MS
                        } else {
                            UNANSWERED_MS.saturating_add(now.saturating_sub(since))
                        }
                    });
                    (wait, after.clamp(1_000, LOOK_MS))
                }
            };
            // Its host isn't what it waits for.
            if stored.host_wait.take().is_some() {
                tx.put_send(&stored.send_id, &stored)?;
            }
            tx.set_send_awaits(&stored.send_id, Some(&wait))?;
            let due = now.saturating_add(after_ms);
            look = Some(
                wait.next_ms
                    .filter(|next| *next > now)
                    .map_or(due, |next| next.min(due)),
            );
            Ok(false)
        })?;
        match look {
            Some(due) => self.plan_looks.schedule(session_ref, &send.send_id, due),
            None => self.plan_looks.now(session_ref),
        }
        Ok(starts)
    }
}

fn account_deadline(send: &SendRecord) -> Option<u64> {
    send.ordered.as_ref().and_then(|order| order.expires_at_ms)
}
