use super::spend_check::{
    BudgetDenial, Question, RoutingPause, SpendPause, SpendPauseRef, Stop, VerdictPause,
};
use super::spend_holds::unknown_hold_end;
use super::spend_wait::{self, UncheckedAsk};
use super::*;
use crate::routing::{
    BudgetAnswer, Choice, PlacedHold, Placement, Reasked, ReaskedChoice, Relay, RoutingSpendDenial,
    VERDICT_WAIT,
};
use cortexkit_role_budget::{SpendLimitReached, Verdict};
use std::collections::BTreeSet;
use std::sync::atomic::Ordering;

#[cfg(test)]
mod tests;

const FIRST_MS: u64 = 30_000;
const MAX_MS: u64 = 60_000;
/// While a card is open. The owner takes a question about it every two seconds.
const CARD_FIRST_MS: u64 = 3_000;
const CARD_MAX_MS: u64 = 15_000;

pub(super) struct Reasks {
    pub(super) process: String,
    in_flight: Arc<Mutex<BTreeSet<String>>>,
    watching_catalog: Arc<Mutex<BTreeSet<String>>>,
}

impl Default for Reasks {
    fn default() -> Self {
        Self {
            process: uuid::Uuid::new_v4().to_string(),
            in_flight: Default::default(),
            watching_catalog: Default::default(),
        }
    }
}

/// A claim is recorded before calling out; the task owns it until the answer is applied.
/// On process restart the call is gone and the new process may ask immediately.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct ReaskSchedule {
    pub(super) id: String,
    process: String,
    tick_ms: u64,
    delay_ms: u64,
    resets_seen: BTreeSet<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    selection_id: Option<String>,
}

impl ReaskSchedule {
    pub(super) fn new(runner: &Runner, now: u64) -> Self {
        Self {
            id: uuid::Uuid::new_v4().to_string(),
            process: runner.spend_reasks.process.clone(),
            tick_ms: now.saturating_add(FIRST_MS),
            delay_ms: FIRST_MS,
            resets_seen: BTreeSet::new(),
            selection_id: None,
        }
    }

    /// For a run stopped by `pause`, a limit. Nobody tells the runner that a person answered the
    /// card, so it asks about an open one at a pace of seconds.
    pub(super) fn of_limit(runner: &Runner, now: u64, pause: SpendPauseRef<'_>) -> Self {
        let first = match pause.approval_owner() {
            Some(_) => CARD_FIRST_MS,
            None => FIRST_MS,
        };
        Self {
            tick_ms: now.saturating_add(first),
            delay_ms: first,
            ..Self::new(runner, now)
        }
    }

    pub(super) fn unchecked(runner: &Runner, now: u64, session: &str) -> Self {
        Self {
            tick_ms: now.saturating_add(spend_wait::FIRST_MS + spend_wait::jitter(session)),
            delay_ms: spend_wait::FIRST_MS,
            ..Self::new(runner, now)
        }
    }

    pub(super) fn unsettled(runner: &Runner, now: u64, wait: &spend_wait::Unsettled) -> Self {
        Self {
            tick_ms: now.saturating_add(wait.retry_ms()),
            ..Self::new(runner, now)
        }
    }

    pub(super) fn claim_unsettled(&mut self, process: &str, now: u64, retry_ms: u64) {
        self.process = process.to_owned();
        self.tick_ms = now.saturating_add(retry_ms);
    }

    fn unfired_reset(&self, reset: Option<u64>) -> Option<u64> {
        reset.filter(|at| !self.resets_seen.contains(at))
    }

    pub(super) fn due(&self, process: &str, now: u64, reset: Option<u64>) -> u64 {
        if self.process != process {
            // The previous writer no longer owns the store, but its request can
            // still be queued remotely. Startup retries the claim with its existing
            // admission, verdict request, or interrupted continuation selection ID.
            return now;
        }
        self.tick_ms
            .min(self.unfired_reset(reset).unwrap_or(u64::MAX))
    }

    pub(super) fn unchecked_due(&self, process: &str, now: u64, unsettled: bool) -> u64 {
        if unsettled {
            self.tick_ms
        } else {
            self.due(process, now, None)
        }
    }

    /// `card`: a person can answer a card about this limit now.
    fn claim(&mut self, process: &str, now: u64, reset: Option<u64>, card: bool) {
        self.process = process.to_owned();
        if let Some(reset) = self.unfired_reset(reset).filter(|at| *at <= now) {
            self.resets_seen.insert(reset);
        }
        if self.tick_ms <= now {
            self.delay_ms = if card {
                // A person who answers at once looks on; one who comes back later waits a little.
                (self.delay_ms + self.delay_ms / 20).min(CARD_MAX_MS)
            } else {
                self.delay_ms.saturating_mul(2).min(MAX_MS)
            };
            self.tick_ms = now.saturating_add(self.delay_ms);
        }
    }

    pub(super) fn claim_unchecked(&mut self, process: &str, now: u64, session: &str) {
        self.process = process.to_owned();
        self.delay_ms = self.delay_ms.saturating_mul(2).min(spend_wait::MAX_MS);
        self.tick_ms = now
            .saturating_add((self.delay_ms + spend_wait::jitter(session)).min(spend_wait::MAX_MS));
    }
}

struct Flight(Arc<Mutex<BTreeSet<String>>>, String);

impl Drop for Flight {
    fn drop(&mut self) {
        self.0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&self.1);
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct ResumeGrant {
    denied_request: Option<String>,
    refusal: Value,
    pub(super) armed: bool,
    pub(super) request: Option<String>,
    kind: Grant,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Grant {
    Routing {
        choice: Choice,
        admission_id: String,
    },
    Verdict {
        ordinal: u64,
        question: Box<Question>,
    },
}

impl ResumeGrant {
    fn new(pause: SpendPauseRef<'_>, kind: Grant) -> Self {
        Self {
            denied_request: pause.plugin_request_id().map(str::to_owned),
            refusal: pause.refusal(),
            armed: false,
            request: None,
            kind,
        }
    }

    fn applicable(&self, request: Option<&str>, main: bool, plugin: bool) -> Result<bool, Stop> {
        if !self.armed
            || plugin
                && request
                    .zip(self.denied_request.as_deref())
                    .is_some_and(|(request, denied)| request == denied)
            || (!main && self.request.is_none())
        {
            return Err(Stop::Paused(self.refusal.clone()));
        }
        Ok(main
            && self
                .request
                .as_deref()
                .is_none_or(|bound| request == Some(bound)))
    }

    pub(super) fn bound_to(&self, request: &str) -> bool {
        self.armed && self.request.as_deref() == Some(request)
    }

    pub(super) fn permits_verdict(&self, request: &str, ordinal: u64, question: &Question) -> bool {
        self.bound_to(request)
            && matches!(&self.kind, Grant::Verdict { ordinal: allowed, question: grant }
                if *allowed == ordinal && grant.request_id() == question.request_id()
                    && grant.credential_id() == question.credential_id())
    }

    pub(super) fn permits_unheld(&self, step: &str, question: &Question) -> bool {
        self.refusal["routing_code"] == spend_wait::UNSETTLED
            && self.bound_to(step)
            && matches!(&self.kind, Grant::Verdict { question: allowed, .. } if allowed.as_ref() == question)
    }

    pub(super) fn is_unpriced(&self) -> bool {
        matches!(&self.kind, Grant::Verdict { question, .. } if question.is_unpriced())
    }
}

impl Runner {
    /// The watcher has already fenced this session. Only the claim needs the store;
    /// the provider call runs on a separate task, without the session lock.
    pub fn schedule_spend_reask(&self, session: &str) -> Result<Option<u64>, Error> {
        if self.restart_shutdown.load(Ordering::Acquire) {
            return Ok(None);
        }
        let Some(run) = self.admitted_run(session)? else {
            return Ok(None);
        };
        let Some(restart) = run.restart.as_ref() else {
            return Ok(None);
        };
        let Some(pause) = restart.spend_pause() else {
            return Ok(None);
        };
        let now = self.now();
        let process = &self.spend_reasks.process;
        let reset = pause.limit().map(|limit| limit.limit.resets_at_ms);
        let deadline = restart.unchecked_spend().and_then(|wait| wait.deadline_ms);
        if deadline.is_some_and(|deadline| deadline <= now) {
            self.expire_spend_check(session, &run.run_id, now)?;
            return Ok(None);
        }
        let due = restart.reask.as_ref().map_or(now, |schedule| match pause {
            SpendPause::Unchecked(wait) => {
                schedule.unchecked_due(process, now, wait.unsettled.is_some())
            }
            _ => schedule.due(process, now, reset),
        });
        let relay = self
            .store
            .routing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        if due > now {
            let due = due.min(deadline.unwrap_or(u64::MAX));
            if let (SpendPause::Unchecked(wait), Some(relay), Some(schedule)) =
                (pause, &relay, &restart.reask)
            {
                if wait.unsettled.is_none() {
                    self.wake_spend_reask_on_catalog(
                        relay,
                        session,
                        &run.run_id,
                        &schedule.id,
                        due - now,
                    );
                }
            }
            return Ok(Some(due));
        }
        let Some(relay) = relay else {
            return Ok(Some(
                now.saturating_add(FIRST_MS)
                    .min(deadline.unwrap_or(u64::MAX)),
            ));
        };
        let Some(runner) = self.self_ref.upgrade() else {
            return Ok(None);
        };
        let claimed = self.store.write(session, |tx| {
            let Some(mut current) = self.admitted_run_in(tx)? else {
                return Ok(None);
            };
            if current.run_id != run.run_id || current.cancel_requested {
                return Ok(None);
            }
            let Some(restart) = current.restart.as_mut() else {
                return Ok(None);
            };
            let Some(pause) = restart.spend_pause() else {
                return Ok(None);
            };
            let reset = pause.limit().map(|limit| limit.limit.resets_at_ms);
            let pause = pause.owned();
            let schedule = restart.reask.get_or_insert_with(|| {
                let mut schedule = ReaskSchedule::new(self, now);
                schedule.process.clear();
                Box::new(schedule)
            });
            let due = match &pause {
                SpendPause::Unchecked(wait) => {
                    schedule.unchecked_due(process, now, wait.unsettled.is_some())
                }
                _ => schedule.due(process, now, reset),
            };
            if due > now {
                return Ok(None);
            }
            let flights = &self.spend_reasks.in_flight;
            if !flights
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert(schedule.id.clone())
            {
                return Ok(None);
            }
            let flight = Flight(flights.clone(), schedule.id.clone());
            if let SpendPause::Unchecked(wait) = &pause {
                if let Some(unsettled) = &wait.unsettled {
                    schedule.claim_unsettled(process, now, unsettled.retry_ms());
                } else {
                    schedule.claim_unchecked(process, now, session);
                }
            } else {
                let card = pause.as_ref().approval_owner().is_some();
                schedule.claim(process, now, reset, card);
            }
            let selection_id = match &pause {
                SpendPause::Routing(pause) if pause.denial.question["mode"] == "continue" => Some(
                    schedule
                        .selection_id
                        .get_or_insert_with(|| uuid::Uuid::new_v4().to_string())
                        .clone(),
                ),
                _ => None,
            };
            tx.put_run_state(&current.run_id, &current)?;
            Ok(Some((flight, pause, selection_id)))
        })?;
        if let Some((flight, pause, selection_id)) = claimed {
            let session = session.to_owned();
            let weak = Arc::downgrade(&runner);
            let clock = runner.clock.clone();
            tokio::spawn(async move {
                let Some(check) = weak.upgrade() else {
                    return;
                };
                let Ok(Some(record)) = check.session(&session) else {
                    return;
                };
                if Box::pin(check.check_parent(&session, &record))
                    .await
                    .is_err()
                {
                    return;
                }
                drop(record);
                let result = if let Some((step, plugin)) = key_search(&run, &pause) {
                    use super::spend_check::other_key::Progress;
                    match check
                        .drive_key_search(
                            &relay,
                            &session,
                            &run.run_id,
                            step.ordinal(),
                            plugin,
                            tokio::time::Instant::now() + crate::routing::TIMEOUT,
                        )
                        .await
                    {
                        Ok(Progress::Ready { question, .. }) => {
                            Answer::Verdict(*question, step.ordinal(), None)
                        }
                        Ok(Progress::Wait(Some(wait))) => Answer::Unsettled(wait, None),
                        Ok(Progress::Denied(denial)) => {
                            Answer::Denied(SpendPause::Verdict(*denial))
                        }
                        Ok(Progress::End(error)) => Answer::Ended(error),
                        Ok(Progress::OwnerChanged) => Answer::OwnerChanged,
                        Ok(Progress::Wait(None) | Progress::Stopped) | Err(_) => Answer::Wait,
                    }
                } else {
                    drop(check);
                    ask(
                        &relay,
                        &session,
                        &run,
                        &pause,
                        selection_id.as_deref(),
                        &clock,
                    )
                    .await
                };
                if let Some(runner) = weak.upgrade() {
                    if let Err(error) =
                        runner.apply_spend_reask(&relay, &session, &run, &flight.1, result)
                    {
                        tracing::warn!(target: "budget", session, %error, "could not record the spend re-ask answer");
                    }
                    drop(flight);
                    runner.store.written.mark(&session);
                    runner.wake.notify_one();
                }
            });
        }
        // The outstanding call will wake the watcher. Keep a backstop in case it is
        // finishing while the watcher is updating its due set.
        Ok(Some(
            now.saturating_add(FIRST_MS)
                .min(deadline.unwrap_or(u64::MAX)),
        ))
    }

    pub(super) fn wake_spend_reask_on_catalog(
        &self,
        relay: &Relay,
        session: &str,
        run_id: &str,
        pause_id: &str,
        delay: u64,
    ) {
        let watching = &self.spend_reasks.watching_catalog;
        if !watching
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(pause_id.to_owned())
        {
            return;
        }
        let flight = Flight(watching.clone(), pause_id.to_owned());
        let mut ready = relay.watch_budget_ready();
        let (session, run_id) = (session.to_owned(), run_id.to_owned());
        let weak = self.self_ref.clone();
        tokio::spawn(async move {
            let ready = tokio::time::timeout(std::time::Duration::from_millis(delay), async {
                ready.changed().await.ok()?;
                tokio::time::sleep(std::time::Duration::from_millis(spend_wait::jitter(
                    &session,
                )))
                .await;
                Some(())
            })
            .await;
            if let (Ok(Some(())), Some(runner)) = (ready, weak.upgrade()) {
                let result = runner.store.write(&session, |tx| {
                    let Some(mut run) = tx
                        .run_state::<RunRecord>(&run_id)?
                        .filter(|run| !run.terminal())
                    else {
                        return Ok(());
                    };
                    if let Some(schedule) = run
                        .restart
                        .as_mut()
                        .and_then(|restart| {
                            if restart
                                .unchecked_spend()
                                .is_some_and(|wait| wait.unsettled.is_none())
                            {
                                restart.reask.as_deref_mut()
                            } else {
                                restart
                                    .preflight_spend
                                    .as_mut()
                                    .filter(|wait| wait.unsettled.is_none())
                                    .map(|wait| &mut wait.schedule)
                            }
                        })
                        .filter(|schedule| schedule.id == flight.1)
                    {
                        schedule.tick_ms = runner.now();
                        tx.put_run_state(&run_id, &run)?;
                    }
                    Ok(())
                });
                if let Err(error) = result {
                    tracing::warn!(target: "budget", %error, "could not wake a spend check after a catalog change");
                }
                drop(flight);
                runner.wake.notify_one();
            }
        });
    }

    /// A known retry time needs no catalog notification: readiness alone still
    /// cannot settle the sum the owner is missing.
    pub(super) fn wake_spend_preflight_at(&self, session: &str, pause_id: &str, delay: u64) {
        let watching = &self.spend_reasks.watching_catalog;
        if !watching
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(pause_id.to_owned())
        {
            return;
        }
        let flight = Flight(watching.clone(), pause_id.to_owned());
        let (weak, session) = (self.self_ref.clone(), session.to_owned());
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
            drop(flight);
            if let Some(runner) = weak.upgrade() {
                runner.store.written.mark(&session);
                runner.wake.notify_one();
            }
        });
    }

    fn apply_spend_reask(
        &self,
        relay: &Relay,
        session: &str,
        asked: &RunRecord,
        pause_id: &str,
        answer: Answer,
    ) -> Result<(), Error> {
        let now = self.now();
        if asked
            .restart
            .as_ref()
            .and_then(|restart| restart.unchecked_spend())
            .and_then(|wait| wait.deadline_ms)
            .is_some_and(|at| at <= now)
        {
            self.expire_spend_check(session, &asked.run_id, now)?;
        }
        let current = |tx: &store::Tx<'_>| -> rusqlite::Result<Option<RunRecord>> {
            Ok(self.admitted_run_in(tx)?.filter(|run| {
                run.run_id == asked.run_id
                    && !run.cancel_requested
                    && run.is_spend_paused()
                    && run
                        .restart
                        .as_ref()
                        .and_then(|restart| restart.reask.as_ref())
                        .is_some_and(|schedule| {
                            schedule.id == pause_id && schedule.process == self.spend_reasks.process
                        })
            }))
        };
        match answer {
            Answer::Wait => {}
            Answer::OwnerChanged => self.store.write(session, |tx| {
                if let Some(mut run) = current(tx)? {
                    Self::end_changed_budget_owner_in(tx, &mut run, now)?;
                }
                Ok(())
            })?,
            Answer::Unsettled(unsettled, checked) => self.store.write(session, |tx| {
                let Some(mut run) = current(tx)? else {
                    return Ok(());
                };
                let restart = run.restart.as_mut().expect("current pause");
                let Some(mut wait) = restart.unchecked_spend().cloned() else {
                    // A missing sum can't displace a limit or its open card.
                    return Ok(());
                };
                let first = wait.unsettled.is_none();
                if first {
                    if let (UncheckedAsk::Verdict { question, .. }, Some(checked)) =
                        (&mut wait.ask, checked)
                    {
                        *question = checked;
                    }
                }
                wait.observe_unsettled(now, unsettled);
                let retry = wait.unsettled.as_ref().expect("observed wait").retry_ms();
                restart
                    .reask
                    .as_mut()
                    .expect("claimed pause")
                    .claim_unsettled(&self.spend_reasks.process, now, retry);
                restart.update_spend_pause(SpendPause::Unchecked(wait));
                if first {
                    self.publish_spend_pause_in(tx, &run, None)?;
                } else {
                    tx.put_run_state(&run.run_id, &run)?;
                }
                Ok(())
            })?,
            Answer::None | Answer::RoutingNotReady(_) => self.store.write(session, |tx| {
                if let Some(mut run) = current(tx)? {
                    let settled = settle_selection_claim(&mut run);
                    if let Answer::RoutingNotReady(delay) = answer {
                        if let Some(schedule) = run
                            .restart
                            .as_mut()
                            .and_then(|restart| restart.reask.as_mut())
                        {
                            schedule.tick_ms = now.saturating_add(delay);
                        }
                    }
                    if settled || matches!(answer, Answer::RoutingNotReady(_)) {
                        tx.put_run_state(&run.run_id, &run)?;
                    }
                }
                Ok(())
            })?,
            Answer::Denied(pause) => self.store.write(session, |tx| {
                if let Some(mut run) = current(tx)? {
                    super::spend_check::other_key::clear_denied_search(&mut run, &pause);
                    if run.refuses_limit || super::spend_limit::declined(pause.as_ref().limit()) {
                        let pause = pause.as_ref();
                        return self.end_at_spend_limit_in(
                            tx,
                            &mut run,
                            pause.limit(),
                            pause.origin_causes(),
                        );
                    }
                    let selection_settled = settle_selection_claim(&mut run);
                    let restart = run.restart.as_mut().expect("current pause");
                    let previous = restart.spend_pause().expect("current pause");
                    if previous.refusal() != pause.as_ref().refusal() {
                        let detail = pause.as_ref().limit().cloned();
                        let card = pause.as_ref().approval_owner().is_some();
                        if previous.limit().is_none() || card && previous.approval_owner().is_none()
                        {
                            let schedule = ReaskSchedule::of_limit(self, now, pause.as_ref());
                            restart.reask = Some(Box::new(schedule));
                        }
                        restart.update_spend_pause(pause);
                        self.publish_spend_pause_in(tx, &run, detail)?;
                    } else if pause.as_ref().origin_causes() != previous.origin_causes()
                        || pause.as_ref().approval_owner() != previous.approval_owner()
                    {
                        restart.update_spend_pause(pause);
                        tx.put_run_state(&run.run_id, &run)?;
                    } else if selection_settled {
                        tx.put_run_state(&run.run_id, &run)?;
                    }
                } else {
                    self.take_back_unused_pause(tx, asked, &pause)?;
                }
                Ok(())
            })?,
            Answer::Ended(error) => self.store.write(session, |tx| {
                if let Some(mut run) = current(tx)? {
                    if error.provider_code == spend_wait::UNSETTLED {
                        run.restart = None;
                    }
                    run.error = Some(json!(error));
                    super::restart::end(tx, &mut run, now, "error", None)?;
                }
                Ok(())
            })?,
            Answer::Verdict(question, ordinal, placed) => {
                let goes_on = self.store.write(session, |tx| {
                    if let Some(mut run) = current(tx)? {
                        if let Some(hold) = &placed {
                            let old = run.budget_hold.as_ref().map(|old| old.hold_id.clone());
                            if let Some((checks, old)) = run.spend_checks.as_mut().zip(old) {
                                checks.replace_hold(&old, &hold.hold_id);
                            }
                            super::spend_holds::install_selection_hold(
                                tx,
                                &mut run,
                                Some(hold),
                                question.credential_id().unwrap_or_default(),
                            )?;
                        }
                        let grant = Grant::Verdict {
                            ordinal,
                            question: Box::new(question),
                        };
                        allow(&mut run, now, grant)?;
                        let request_is_open = self.held_steps.holds(&run.run_id);
                        if request_is_open {
                            let restart = run.restart.as_mut().expect("allowed pause");
                            restart.go_on_with_held_step();
                        }
                        tx.put_run_state(&run.run_id, &run)?;
                        return Ok(request_is_open);
                    } else if let Some(hold) = &placed {
                        tx.owe_budget_release(hold, asked.scope.as_ref())?;
                    }
                    Ok(false)
                })?;
                if goes_on {
                    self.publish_wait_status(session, None);
                }
            }
            Answer::Routing(choice) => {
                if let Some(hold) = choice.hold.as_ref().filter(|hold| {
                    self.takes_spend_check_waits() && asked.rejects_budget_owner(hold.owner())
                }) {
                    // Finish before taking the relay's admission-order guard: the terminal
                    // write takes that guard when it gives back the run's active admissions.
                    self.store.write(session, |tx| {
                        if let Some(mut run) =
                            current(tx)?.filter(|run| run.rejects_budget_owner(hold.owner()))
                        {
                            Self::end_changed_budget_owner_in(tx, &mut run, now)?;
                            tx.owe_budget_release(hold, asked.scope.as_ref())?;
                        }
                        Ok(())
                    })?;
                }
                relay.commit_reasked_choice(session, &asked.run_id, &choice, None, || {
                    self.store.write(session, |tx| {
                        if let Some(mut run) = current(tx)? {
                            super::spend_holds::install_selection_hold(
                                tx,
                                &mut run,
                                choice.hold.as_ref(),
                                &choice.choice().credential_id,
                            )?;
                            run.freeze_routed_limits(choice.limits);
                            allow(
                                &mut run,
                                now,
                                Grant::Routing {
                                    choice: choice.choice().clone(),
                                    admission_id: choice.id().into(),
                                },
                            )?;
                            let inserted = choice.store_start(tx.tx, now)?;
                            tx.put_run_state(&run.run_id, &run)?;
                            return Ok((true, inserted));
                        }
                        let run: Option<RunRecord> = tx.run_state(&asked.run_id)?;
                        let held = run.as_ref().and_then(|run| run.budget_hold.as_ref());
                        if let Some(hold) = choice
                            .hold
                            .as_ref()
                            .filter(|hold| held.is_none_or(|held| !held.same_reservation(hold)))
                        {
                            if run.is_some() {
                                tx.owe_unused_budget_release(hold, asked.scope.as_ref())?;
                            } else {
                                tx.owe_budget_release(hold, asked.scope.as_ref())?;
                            }
                        }
                        let inserted = if choice.is_held(tx.tx)? {
                            0
                        } else {
                            choice.store_late_finish(tx.tx, now, pause_id)?
                        };
                        Ok((false, inserted))
                    })
                })?;
            }
        }
        self.held_steps.wake();
        Ok(())
    }

    /// Bind an armed grant to the resumed main request. Claude Code supplies its
    /// messages digest as the request key; the sign-in plugins supply their request ID.
    /// Repeating the bound key keeps the same grant, until another logical step starts.
    pub(super) fn claim_spend_resume(
        &self,
        session: &str,
        run: &RunRecord,
        request: Option<&str>,
        main: bool,
        plugin: bool,
    ) -> Result<Option<Grant>, Stop> {
        if let Some(stop) = run.spend_stop() {
            return Err(stop);
        }
        let Some(grant) = run
            .restart
            .as_ref()
            .and_then(|restart| restart.spend_grant())
        else {
            return Ok(None);
        };
        let applicable = grant.applicable(request, main, plugin)?;
        if main && run.spend_request_is_old(request) {
            return Err(Stop::RunEnded);
        }
        if !applicable {
            return Ok(None);
        }
        if self.held(session) && run.is_waiting_for_restart() {
            return Err(Stop::Paused(grant.refusal.clone()));
        }
        let request = request.ok_or_else(|| Stop::Paused(grant.refusal.clone()))?;
        if grant.request.is_some() {
            return Ok(Some(grant.kind.clone()));
        }
        self.store
            .write(session, |tx| {
                let Some(mut current) = self.admitted_run_in(tx)? else {
                    return Ok(Err(Stop::RunEnded));
                };
                if current.run_id != run.run_id || current.cancel_requested {
                    return Ok(Err(Stop::RunEnded));
                }
                if let Some(stop) = current.spend_stop() {
                    return Ok(Err(stop));
                }
                let Some(grant) = current
                    .restart
                    .as_mut()
                    .and_then(|restart| restart.spend_grant_mut())
                else {
                    return Ok(Err(Stop::RunEnded));
                };
                if super::hold::in_store(tx)? {
                    return Ok(Err(Stop::Paused(grant.refusal.clone())));
                }
                match grant.applicable(Some(request), main, plugin) {
                    Err(stop) => return Ok(Err(stop)),
                    Ok(false) => return Ok(Ok(None)),
                    Ok(true) => {}
                }
                let kind = grant.kind.clone();
                if grant.request.is_none() {
                    if let Grant::Verdict { ordinal, question } = &kind {
                        current.alias_spend_step(*ordinal, question, request)?;
                    }
                    current
                        .restart
                        .as_mut()
                        .and_then(|restart| restart.spend_grant_mut())
                        .expect("claimed grant")
                        .request = Some(request.into());
                    tx.put_run_state(&current.run_id, &current)?;
                }
                Ok(Ok(Some(kind)))
            })
            .unwrap_or(Err(Stop::RunEnded))
    }

    /// Claim the resumed main-thread step for the digest of Claude Code's `messages`.
    /// `None` means perform normal checks. A verdict grant skips only the check for
    /// its ordinal and lease credential; the stored step is aliased even when the
    /// lease differs, so checking the new credential keeps the ordinal and estimate.
    pub fn claim_claude_spend_resume(
        &self,
        session: &str,
        run_id: &str,
        messages_digest: &str,
    ) -> Result<Option<Grant>, Stop> {
        let run = self
            .admitted_run(session)
            .ok()
            .flatten()
            .filter(|run| run.run_id == run_id && !run.cancel_requested)
            .ok_or(Stop::RunEnded)?;
        if let Some(stop) = run.spend_stop() {
            return Err(stop);
        }
        if run.spend_request_is_old(Some(messages_digest)) {
            return Err(Stop::RunEnded);
        }
        self.claim_spend_resume(session, &run, Some(messages_digest), true, false)
    }
}

fn settle_selection_claim(run: &mut RunRecord) -> bool {
    run.restart
        .as_mut()
        .and_then(|restart| restart.reask.as_mut())
        .and_then(|schedule| schedule.selection_id.take())
        .is_some()
}

fn allow(run: &mut RunRecord, now: u64, kind: Grant) -> rusqlite::Result<()> {
    let restart = run.restart.as_mut().expect("current pause");
    let pause = restart.spend_pause().expect("current pause");
    restart.allow_spend(now, ResumeGrant::new(pause, kind));
    // A routing answer begun before this pause must not win after the allow.
    let checks = run.spend_checks.get_or_insert_with(Default::default);
    checks.revision = checks
        .revision
        .checked_add(1)
        .ok_or(rusqlite::Error::InvalidQuery)?;
    Ok(())
}

enum Answer {
    None,
    Wait,
    RoutingNotReady(u64),
    OwnerChanged,
    Unsettled(spend_wait::Unsettled, Option<Box<Question>>),
    Denied(SpendPause),
    Ended(Box<cortexkit_role_llm_runner::run::RunError>),
    /// The allowed question, its step, and the hold that the owner has for the run now, when it
    /// isn't the one that the run names.
    Verdict(Question, u64, Option<PlacedHold>),
    Routing(Box<ReaskedChoice>),
}

/// Repeat the step's question, on the hold that the budget owner has for the run now.
#[allow(clippy::too_many_arguments)]
async fn ask_owner(
    relay: &Relay,
    session: &str,
    run: &RunRecord,
    original: &Question,
    ordinal: u64,
    plugin_request_id: &Option<String>,
    wait: Option<&super::spend_wait::UncheckedPause>,
    approval_owner: Option<&str>,
) -> Answer {
    let scope = run.scope.as_ref();
    let soon = || tokio::time::Instant::now() + VERDICT_WAIT;
    let mut question = original.clone();
    let known_wait = wait.and_then(|wait| wait.unsettled.as_ref());
    let mut other = known_wait.and_then(|wait| wait.replacement_hold.as_deref().cloned());
    let unsettled = known_wait.is_some();
    let hold_owner = other
        .as_ref()
        .or(run.budget_hold.as_ref())
        .map(PlacedHold::owner);
    if relay.takes_spend_check_waits()
        && hold_owner
            .zip(approval_owner)
            .is_some_and(|(hold, approval)| hold != approval)
    {
        return match relay.discover_budget_owner(soon()).await {
            Some(_) => Answer::OwnerChanged,
            None => Answer::Wait,
        };
    }
    if let Some(hold) = run.budget_hold.as_ref().filter(|_| !unsettled) {
        match relay
            .placed_hold(scope, &hold.admission_id, hold.owner(), soon())
            .await
        {
            Placement::Kept(kept) if kept.hold_id != hold.hold_id => {
                question = question.on_hold(&kept.hold_id);
                other = Some(kept);
            }
            Placement::Kept(_) | Placement::NotKept => {}
            Placement::NoAnswer => return Answer::Wait,
            Placement::OwnerChanged => return Answer::OwnerChanged,
        }
    }
    let owner = other
        .as_ref()
        .or(run.budget_hold.as_ref())
        .map(PlacedHold::owner)
        .or(approval_owner);
    let answer = relay
        .budget_verdict(
            scope,
            (session, &run.run_id),
            &question,
            owner,
            run.refuses_limit,
            soon(),
        )
        .await;
    let denied = |spend_limit, budget_verdict, owner| {
        Answer::Denied(SpendPause::Verdict(VerdictPause {
            spend_limit,
            budget_verdict,
            owner,
            ordinal,
            question: original.clone(),
            plugin_request_id: plugin_request_id.clone(),
        }))
    };
    match answer {
        BudgetAnswer::Verdict(
            Verdict::Allow {
                hold_id,
                hold_expires_at_ms,
            },
            owner,
        ) => {
            let placed = hold_id
                .filter(|_| run.budget_hold.is_none())
                .map(|hold_id| PlacedHold {
                    hold_id,
                    expires_at_ms: hold_expires_at_ms.unwrap_or_else(unknown_hold_end),
                    admission_id: question.request_id().to_owned(),
                    owner: Some(owner),
                    first_step: None,
                });
            Answer::Verdict(question, ordinal, placed.or(other))
        }
        BudgetAnswer::Verdict(Verdict::Refuse { limit, .. }, _) => {
            denied(SpendLimitReached::new(limit), BudgetDenial::Refuse, None)
        }
        BudgetAnswer::Verdict(Verdict::Pending { limit, card_id, .. }, owner) => denied(
            SpendLimitReached::new(limit).with_card_id(card_id),
            BudgetDenial::Pending,
            Some(owner),
        ),
        BudgetAnswer::Unsettled { retry_pause } => {
            let mut wait = spend_wait::Unsettled::owner(retry_pause);
            wait.replacement_hold = other.map(Box::new);
            Answer::Unsettled(wait, Some(Box::new(question)))
        }
        BudgetAnswer::GoOn if wait.is_some() && !unsettled => {
            Answer::Verdict(question, ordinal, other)
        }
        BudgetAnswer::GoOn if unsettled => Answer::Wait,
        BudgetAnswer::Wait => Answer::Wait,
        BudgetAnswer::OwnerChanged => Answer::OwnerChanged,
        BudgetAnswer::GoOn | BudgetAnswer::Verdict(..) => Answer::None,
    }
}

async fn ask(
    relay: &Arc<Relay>,
    session: &str,
    run: &RunRecord,
    pause: &SpendPause,
    selection_id: Option<&str>,
    clock: &Clock,
) -> Answer {
    let approval_owner = pause.as_ref().approval_owner();
    let (original, mut detail, plugin_request_id, unsettled) = match pause {
        SpendPause::Verdict(pause) => {
            return ask_owner(
                relay,
                session,
                run,
                &pause.question,
                pause.ordinal,
                &pause.plugin_request_id,
                None,
                approval_owner,
            )
            .await
        }
        SpendPause::Unchecked(pause) => match &pause.ask {
            UncheckedAsk::Verdict { ordinal, question } => {
                return ask_owner(
                    relay,
                    session,
                    run,
                    question,
                    *ordinal,
                    &pause.plugin_request_id,
                    Some(pause),
                    approval_owner,
                )
                .await
            }
            UncheckedAsk::Routing { question } => (
                question,
                None,
                &pause.plugin_request_id,
                pause.unsettled.as_ref(),
            ),
        },
        SpendPause::Routing(pause) => (
            &pause.denial.question,
            Some(pause.denial.clone()),
            &pause.plugin_request_id,
            None,
        ),
    };
    if relay.takes_spend_check_waits() && (approval_owner.is_some() || run.budget_hold.is_some()) {
        let Some(current) = relay
            .discover_budget_owner(tokio::time::Instant::now() + VERDICT_WAIT)
            .await
        else {
            return Answer::Wait;
        };
        if approval_owner.is_some_and(|owner| owner != current)
            || run
                .budget_hold
                .as_ref()
                .is_some_and(|hold| hold.owner() != current)
        {
            return Answer::OwnerChanged;
        }
    }
    let mut question = original.clone();
    if let Some(selection_id) = selection_id {
        question["selection_id"] = json!(selection_id);
    }
    let route = run.model.as_ref();
    let provider = original["provider"]
        .as_str()
        .or_else(|| route.map(|route| route.provider.as_str()))
        .unwrap_or_default();
    let model = original["model"]
        .as_str()
        .or_else(|| route.map(|route| route.model.as_str()))
        .unwrap_or_default();
    match relay
        .reask_spend_routing(
            session,
            &run.run_id,
            run.scope.as_ref(),
            (provider, model),
            question,
            unsettled,
            || clock(),
        )
        .await
    {
        Some(Reasked::Chosen(choice)) => Answer::Routing(choice),
        Some(Reasked::Ended(error)) => Answer::Ended(error),
        Some(Reasked::Denied(spend_limit, causes)) => {
            let owner = if spend_limit.card_id.is_some() {
                match run.budget_hold.as_ref().and_then(|hold| hold.owner.clone()) {
                    Some(owner) => Some(owner),
                    None if approval_owner.is_some() => approval_owner.map(str::to_owned),
                    None => {
                        relay
                            .discover_budget_owner(tokio::time::Instant::now() + VERDICT_WAIT)
                            .await
                    }
                }
            } else {
                None
            };
            let mut denial = detail.take().unwrap_or_else(|| RoutingSpendDenial {
                question: original.clone(),
                account_id: None,
                spend_limit: (*spend_limit).clone(),
                causes: Vec::new(),
            });
            if !causes.is_empty() || denial.spend_limit != *spend_limit {
                denial.causes = causes;
            }
            denial.spend_limit = *spend_limit;
            Answer::Denied(SpendPause::Routing(RoutingPause {
                denial,
                plugin_request_id: plugin_request_id.clone(),
                owner,
            }))
        }
        Some(Reasked::Wait) => Answer::Wait,
        Some(Reasked::NotReady(delay)) => Answer::RoutingNotReady(delay),
        Some(Reasked::Unsettled(wait)) => match pause {
            SpendPause::Unchecked(_) => Answer::Unsettled(wait, None),
            _ => Answer::Wait,
        },
        None => Answer::None,
    }
}

fn key_search<'a>(
    run: &'a RunRecord,
    pause: &'a SpendPause,
) -> Option<(&'a super::spend_check::other_key::Step, Option<&'a str>)> {
    let SpendPause::Unchecked(pause) = pause else {
        return None;
    };
    let UncheckedAsk::Verdict { ordinal, question } = &pause.ask else {
        return None;
    };
    let step = run.spend_checks.as_ref()?.other_key.as_deref()?;
    (step.ordinal() == *ordinal && step.original() == question.as_ref())
        .then_some((step, pause.plugin_request_id.as_deref()))
}
