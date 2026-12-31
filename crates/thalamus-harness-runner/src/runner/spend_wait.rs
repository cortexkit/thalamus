use super::{
    restart::Restart, spend_check::Question, spend_resume::ReaskSchedule, Error, RunRecord, Runner,
    SendRecord, SendState,
};
use cortexkit_role_llm_runner::awaits::{AwaitParty, RunAwaits};
use cortexkit_role_llm_runner::live::run_reasons;
use cortexkit_role_llm_runner::run::RunError;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::atomic::Ordering;
use std::{future::Future, time::Duration};
use tokio::time::{sleep_until, timeout_at, Instant};

mod held_step;
#[cfg(test)]
mod tests;

pub(super) use held_step::HeldSteps;

pub(crate) use cortexkit_role_routing::SPEND_CHECK_WAIT_CONSUMER as ROUTING_CAPABILITY;
// Used when editing opaque JSON without changing the saved routing question's other fields.
pub(crate) const ROUTING_CHOICE: &str = "choice";
pub(crate) use cortexkit_role_budget::{
    SPENDING_UNSETTLED as UNSETTLED, SPEND_CHECK_UNAVAILABLE as UNAVAILABLE,
};
pub(super) const REASON: &str = run_reasons::SPEND_CHECK;
const MESSAGE: &str = "spending limits cannot be checked right now";
const UNSETTLED_MESSAGE: &str = "earlier spending could not be checked in time";
pub(crate) const BOUND: Duration = cortexkit_role_budget::NEW_SPEND_CHECK_WAIT;
pub(crate) const BOUND_MS: u64 = BOUND.as_secs() * 1_000;
pub(super) const FIRST_MS: u64 = cortexkit_role_budget::FIRST_VERDICT_RETRY_PAUSE.as_secs() * 1_000;
pub(super) const MAX_MS: u64 = cortexkit_role_budget::MAX_VERDICT_RETRY_PAUSE.as_secs() * 1_000;

#[derive(Clone, PartialEq, Deserialize, Serialize)]
pub(crate) struct Unsettled {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    choice: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) replacement_hold: Option<Box<crate::routing::PlacedHold>>,
    retry_ms: u64,
}

impl std::fmt::Debug for Unsettled {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.debug_struct("Unsettled")
            .field("retry_ms", &self.retry_ms)
            .finish_non_exhaustive()
    }
}

impl Unsettled {
    pub(crate) fn owner(retry_pause: Duration) -> Self {
        Self {
            choice: None,
            replacement_hold: None,
            retry_ms: retry_pause.as_millis() as u64,
        }
    }

    pub(crate) fn routing(detail: &Value) -> Self {
        let mut wait = Self::owner(cortexkit_role_budget::spending_unsettled_retry_pause(
            detail["retry_after_ms"].as_i64(),
        ));
        wait.choice = serde_json::from_value::<cortexkit_role_routing::errors::SpendingChoice>(
            detail[ROUTING_CHOICE].clone(),
        )
        .ok()
        .map(|choice| choice.as_str().to_owned());
        wait
    }

    pub(crate) fn choice(&self) -> Option<&str> {
        self.choice.as_deref()
    }

    pub(crate) fn repeat(&self, mut question: Value) -> Option<Value> {
        question[ROUTING_CHOICE] = self.choice()?.into();
        Some(question)
    }

    pub(crate) fn retry_ms(&self) -> u64 {
        self.retry_ms
    }
}

pub(crate) fn invalid_choice(body: &Value) -> bool {
    body["code"] == "invalid_request" && body["detail"]["field"] == ROUTING_CHOICE
}

#[derive(Clone, Debug)]
pub(crate) struct RoutingWait {
    pub(crate) question: Value,
    pub(crate) unsettled: Option<Unsettled>,
}

impl RoutingWait {
    pub(crate) fn from_refusal(mut question: Value, body: &Value, enabled: bool) -> Option<Self> {
        let unsettled = match body["code"].as_str()? {
            UNAVAILABLE => None,
            UNSETTLED if enabled || question.get(ROUTING_CHOICE).is_some() => {
                Some(Unsettled::routing(&body["detail"]))
            }
            "invalid_request" if question.get(ROUTING_CHOICE).is_some() && invalid_choice(body) => {
                Some(Unsettled::routing(&Value::Null))
            }
            _ => return None,
        };
        question.as_object_mut()?.remove(ROUTING_CHOICE);
        Some(Self {
            question,
            unsettled,
        })
    }

    pub(crate) fn invalid(&self) -> bool {
        self.unsettled
            .as_ref()
            .is_some_and(|wait| wait.choice().is_none())
    }
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub struct UncheckedPause {
    pub(super) ask: UncheckedAsk,
    pub(super) plugin_request_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) deadline_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) unsettled: Option<Unsettled>,
}

impl UncheckedPause {
    pub(super) fn code(&self) -> &'static str {
        code(self.unsettled.is_some())
    }

    pub(super) fn reason(&self) -> &'static str {
        reason(self.unsettled.is_some())
    }

    pub(super) fn observe_unsettled(&mut self, now: u64, new: Unsettled) {
        if let Some(first) = &mut self.unsettled {
            first.retry_ms = new.retry_ms;
        } else {
            self.deadline_ms = Some(cortexkit_role_budget::spending_unsettled_deadline_ms(
                now,
                None,
                self.deadline_ms,
            ));
            self.unsettled = Some(new);
        }
    }
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum UncheckedAsk {
    Verdict {
        ordinal: u64,
        question: Box<Question>,
    },
    Routing {
        question: Value,
    },
}

/// A preflight has not given the prompt to the host. It must not be resumed
/// by injecting a replacement step: the ordinary send path still owns it.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct Preflight {
    pub(super) since_ms: u64,
    pub(super) question: Value,
    pub(super) schedule: ReaskSchedule,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) unsettled: Option<Unsettled>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) deadline_ms: Option<u64>,
}

impl Preflight {
    pub(super) fn deadline(&self) -> u64 {
        self.deadline_ms
            .unwrap_or_else(|| self.since_ms.saturating_add(BOUND_MS))
    }

    pub(super) fn awaits(&self) -> RunAwaits {
        let mut wait = RunAwaits::new(AwaitParty::Runner, self.since_ms);
        wait.reason = Some(reason(self.unsettled.is_some()).to_owned().into());
        wait.deadline_ms = Some(self.deadline());
        wait
    }
}

impl RunRecord {
    pub(super) fn preflight_spend(&self) -> Option<&Preflight> {
        self.restart.as_ref()?.preflight_spend.as_deref()
    }

    pub(super) fn rejects_budget_owner(&self, owner: &str) -> bool {
        self.budget_hold
            .as_ref()
            .is_some_and(|hold| hold.owner() != owner)
            || self
                .restart
                .as_ref()
                .and_then(|restart| restart.spend_pause())
                .and_then(|pause| pause.approval_owner())
                .is_some_and(|expected| expected != owner)
    }
}

pub(super) fn reason(unsettled: bool) -> &'static str {
    if unsettled {
        run_reasons::SPENDING_UNSETTLED
    } else {
        REASON
    }
}

pub(crate) fn code(unsettled: bool) -> &'static str {
    if unsettled {
        UNSETTLED
    } else {
        UNAVAILABLE
    }
}

pub(crate) fn is_wait_error(code: &str) -> bool {
    matches!(code, UNAVAILABLE | UNSETTLED)
}

pub(crate) fn unsettled_until(caller: Instant) -> Instant {
    caller.min(Instant::now() + cortexkit_role_budget::SPENDING_UNSETTLED_WAIT)
}

pub(crate) async fn after_unsettled(until: Instant, retry_ms: u64) -> Option<Instant> {
    sleep_until((Instant::now() + Duration::from_millis(retry_ms)).min(until)).await;
    let now = Instant::now();
    (now < until).then(|| (now + crate::routing::VERDICT_WAIT).min(until))
}

pub(crate) fn error(unsettled: bool) -> RunError {
    RunError::new(
        "transient",
        if unsettled {
            UNSETTLED_MESSAGE
        } else {
            MESSAGE
        },
        code(unsettled),
    )
}

pub(crate) fn refusal(unsettled: bool) -> super::Refusal {
    super::Refusal::new(
        code(unsettled),
        if unsettled {
            UNSETTLED_MESSAGE
        } else {
            MESSAGE
        },
        None,
    )
}

pub(super) fn jitter(key: &str) -> u64 {
    key.bytes()
        .fold(0_u64, |n, b| n.wrapping_mul(31).wrapping_add(u64::from(b)))
        % 200
}

impl Runner {
    pub(super) fn describe_spending_groups(&self, description: &mut Value) {
        use cortexkit_role_llm_runner::capabilities;
        if let Some(groups) = description["capabilities"].as_array_mut() {
            if self.takes_spending_unsettled() {
                groups.extend([
                    capabilities::SPEND_CHECK_WAIT.into(),
                    capabilities::SPENDING_UNSETTLED.into(),
                ]);
            }
            if self.takes_other_key_at_limit() {
                groups.push(capabilities::OTHER_KEY_AT_LIMIT.into());
            }
        }
    }

    pub(super) async fn budget_before_routing(
        &self,
        relay: &crate::routing::Relay,
        session: &str,
        run: &RunRecord,
        deadline: Instant,
    ) -> Result<bool, super::spend_check::Stop> {
        if !self.takes_spend_check_waits() {
            return Ok(false);
        }
        let hold = run
            .budget_hold
            .as_ref()
            .map(crate::routing::PlacedHold::owner);
        let approval = run
            .restart
            .as_ref()
            .and_then(|restart| restart.spend_pause())
            .and_then(|pause| pause.approval_owner());
        if hold.is_none() && approval.is_none() {
            return Ok(false);
        }
        match relay.discover_budget_owner(deadline).await {
            Some(owner)
                if hold
                    .into_iter()
                    .chain(approval)
                    .any(|expected| expected != owner) =>
            {
                if run.provisional_model_step().is_some() {
                    if let Some(stop) = self
                        .reject_model_before_request(
                            session,
                            run,
                            super::model_change::spend_failure_causes(None),
                        )
                        .await
                    {
                        return Err(stop);
                    }
                }
                Err(self.end_changed_budget_owner(session, &run.run_id, run.spend_revision()))
            }
            Some(_) => Ok(false),
            // Routing may still choose an account, but its lack of a reservation cannot
            // replace the existing hold before the next verdict reaches its owner.
            None => Ok(hold.is_some()),
        }
    }

    pub(super) fn end_changed_budget_owner(
        &self,
        session: &str,
        run_id: &str,
        revision: u64,
    ) -> super::spend_check::Stop {
        use super::spend_check::Stop;
        if let Err(error) = self.store.write(session, |tx| {
            if let Some(mut run) = self.admitted_run_in(tx)?.filter(|run| {
                run.run_id == run_id && !run.cancel_requested && run.spend_revision() == revision
            }) {
                Self::end_changed_budget_owner_in(tx, &mut run, self.now())?;
            }
            Ok(())
        }) {
            tracing::warn!(target: "budget", %error, "could not end the run after the budget owner changed");
        }
        self.held_steps.wake();
        Stop::RunEnded
    }

    pub(super) fn end_changed_budget_owner_in(
        tx: &mut super::store::Tx<'_>,
        run: &mut RunRecord,
        now: u64,
    ) -> rusqlite::Result<()> {
        if run.reminder_open(tx)? {
            return run.complete_reminder_in(tx);
        }
        run.error = Some(serde_json::json!(error(false)));
        run.restart = None;
        super::restart::end(tx, run, now, "error", None)
    }

    pub fn set_spend_check_waits(&self, on: bool) {
        self.spend_check_waits.store(on, Ordering::Relaxed);
        if let Some(relay) = self
            .store
            .routing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
        {
            relay.set_spend_check_waits(on);
        }
    }

    pub(super) fn takes_spend_check_waits(&self) -> bool {
        self.spend_check_waits.load(Ordering::Relaxed)
    }

    pub fn set_spending_unsettled(&self, on: bool) {
        self.spending_unsettled.store(on, Ordering::Relaxed);
        if let Some(relay) = self
            .store
            .routing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
        {
            relay.set_spending_unsettled(on);
        }
    }

    pub(crate) fn takes_spending_unsettled(&self) -> bool {
        self.takes_spend_check_waits() && self.spending_unsettled.load(Ordering::Relaxed)
    }

    /// Ask again with the same terms when `ask` returns `None`. A definitive
    /// answer ends the wait, as does the caller's deadline.
    pub async fn wait_for_spend_check<T, F: Future<Output = Option<T>>>(
        &self,
        key: &str,
        deadline: Instant,
        mut ask: impl FnMut(Instant) -> F,
    ) -> Option<T> {
        if Instant::now() >= deadline {
            return None;
        }
        let attempt = (Instant::now() + crate::routing::VERDICT_WAIT).min(deadline);
        match timeout_at(deadline, ask(attempt)).await.ok().flatten() {
            Some(answer) => Some(answer),
            None => self.retry_spend_check(key, deadline, ask).await,
        }
    }

    pub(crate) async fn retry_spend_check<T, F: Future<Output = Option<T>>>(
        &self,
        key: &str,
        deadline: Instant,
        mut ask: impl FnMut(Instant) -> F,
    ) -> Option<T> {
        if !self.takes_spend_check_waits() || Instant::now() >= deadline {
            return None;
        }
        let relay = self
            .store
            .routing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let mut ready = relay.as_ref().map(|relay| relay.watch_budget_ready());
        let mut delay = FIRST_MS;
        let offset = Duration::from_millis(jitter(key));
        while self.takes_spend_check_waits() && Instant::now() < deadline {
            let tick = (Instant::now()
                + (Duration::from_millis(delay) + offset).min(Duration::from_millis(MAX_MS)))
            .min(deadline);
            if let Some(ready) = ready.as_mut() {
                tokio::select! {
                    _ = sleep_until(tick) => {},
                    _ = ready.changed() => sleep_until((Instant::now() + offset).min(tick)).await,
                }
            } else {
                sleep_until(tick).await;
            }
            if !self.takes_spend_check_waits() || Instant::now() >= deadline {
                break;
            }
            let attempt = (Instant::now() + crate::routing::VERDICT_WAIT).min(deadline);
            if let Some(answer) = timeout_at(deadline, ask(attempt)).await.ok().flatten() {
                return Some(answer);
            }
            delay = delay.saturating_mul(2).min(MAX_MS);
        }
        None
    }

    pub(super) fn expire_spend_check(
        &self,
        session: &str,
        run_id: &str,
        now: u64,
    ) -> Result<(), Error> {
        self.store.write(session, |tx| {
            let Some(mut run) = tx.run_state::<RunRecord>(run_id)?.filter(|run| {
                !run.terminal()
                    && !run.cancel_requested
                    && run
                        .restart
                        .as_ref()
                        .and_then(|restart| restart.unchecked_spend())
                        .and_then(|wait| wait.deadline_ms)
                        .is_some_and(|at| at <= now)
            }) else {
                return Ok(());
            };
            run.error = Some(serde_json::json!(error(
                run.restart
                    .as_ref()
                    .and_then(|restart| restart.unchecked_spend())
                    .is_some_and(|wait| wait.unsettled.is_some()),
            )));
            run.restart = None;
            super::restart::end(tx, &mut run, now, "error", None)
        })?;
        self.held_steps.wake();
        Ok(())
    }

    /// Stop the run before its next step, as when nobody can say whether a limit applies.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn pause_spend_for_test(&self, session: &str, run_id: &str) {
        let pause = UncheckedPause {
            ask: UncheckedAsk::Routing {
                question: serde_json::json!({"provider":"anthropic","model":"opus"}),
            },
            deadline_ms: None,
            plugin_request_id: None,
            unsettled: None,
        };
        self.store
            .write(session, |tx| {
                let mut run = tx
                    .run_state::<RunRecord>(run_id)?
                    .expect("the run is stored");
                self.record_spend_denial_in(
                    tx,
                    &mut run,
                    super::spend_check::SpendPause::Unchecked(pause),
                )
            })
            .unwrap();
    }

    pub(super) fn pause_spend_preflight(
        &self,
        session: &str,
        run: &RunRecord,
        answer: RoutingWait,
    ) -> Result<(), Error> {
        let now = self.now();
        if answer.invalid() {
            return self.end_run_before_delivery(session, &run.run_id, UNSETTLED, error(true));
        }
        let wake = self.store.write(session, |tx| {
            let Some(mut current) = tx.run_state::<RunRecord>(&run.run_id)?.filter(|run| {
                run.state == "pending"
                    && !run.cancel_requested
                    && (run.restart.is_none() || run.preflight_spend().is_some())
            }) else {
                return Ok(None);
            };
            let Some(send) = tx
                .send::<SendRecord>(&current.send_id)?
                .filter(|send| send.state == SendState::Accepted && send.delivered.is_none())
            else {
                return Ok(None);
            };
            let mut wait = match current.preflight_spend() {
                Some(wait) => wait.clone(),
                None if send.send_awaits.is_none() => Preflight {
                    since_ms: now,
                    question: answer.question,
                    schedule: ReaskSchedule::unchecked(self, now, session),
                    unsettled: None,
                    deadline_ms: None,
                },
                _ => return Ok(None),
            };
            let publish = current.preflight_spend().is_none()
                || (wait.unsettled.is_none() && answer.unsettled.is_some());
            if let Some(new) = answer.unsettled {
                wait.schedule
                    .claim_unsettled(&self.spend_reasks.process, now, new.retry_ms());
                if let Some(first) = &mut wait.unsettled {
                    first.retry_ms = new.retry_ms();
                } else {
                    wait.deadline_ms = Some(cortexkit_role_budget::spending_unsettled_deadline_ms(
                        now,
                        None,
                        Some(wait.deadline()),
                    ));
                    wait.unsettled = Some(new);
                }
            }
            let awaits = wait.awaits();
            let wake = wait.unsettled.as_ref().map(|unsettled| {
                (
                    wait.schedule.id.clone(),
                    unsettled
                        .retry_ms()
                        .min(wait.deadline().saturating_sub(now)),
                )
            });
            current.restart = Some(Restart::before_delivery(wait));
            tx.put_run_state(&current.run_id, &current)?;
            if publish {
                tx.set_send_awaits(&send.send_id, Some(&awaits))?;
                tx.event(
                    serde_json::json!({"event": "run_status", "run_id": current.run_id,
                    "state": "active", "awaits": awaits, "deadline_ms": awaits.deadline_ms}),
                );
            }
            Ok(wake)
        })?;
        if let Some((id, delay)) = wake {
            self.wake_spend_preflight_at(session, &id, delay);
        }
        Ok(())
    }

    pub(super) fn claim_spend_preflight(
        &self,
        relay: &crate::routing::Relay,
        session: &str,
        run: &RunRecord,
        now: u64,
    ) -> Result<bool, Error> {
        let Some(wait) = run.preflight_spend() else {
            return Ok(true);
        };
        if now >= wait.deadline() {
            let unsettled = wait.unsettled.is_some();
            self.end_run_before_delivery(session, &run.run_id, code(unsettled), error(unsettled))?;
            return Ok(false);
        }
        let process = &self.spend_reasks.process;
        let due = wait
            .schedule
            .unchecked_due(process, now, wait.unsettled.is_some())
            .min(wait.deadline());
        if due > now {
            if wait.unsettled.is_none() {
                self.wake_spend_reask_on_catalog(
                    relay,
                    session,
                    &run.run_id,
                    &wait.schedule.id,
                    due - now,
                );
            } else {
                self.wake_spend_preflight_at(session, &wait.schedule.id, due - now);
            }
            return Ok(false);
        }
        self.store.write(session, |tx| {
            let Some(mut current) = tx
                .run_state::<RunRecord>(&run.run_id)?
                .filter(|run| run.state == "pending" && !run.cancel_requested)
            else {
                return Ok(false);
            };
            let Some(wait) = current
                .restart
                .as_mut()
                .and_then(|restart| restart.preflight_spend.as_mut())
            else {
                return Ok(false);
            };
            if let Some(unsettled) = &wait.unsettled {
                wait.schedule
                    .claim_unsettled(process, now, unsettled.retry_ms());
            } else {
                wait.schedule.claim_unchecked(process, now, session);
            }
            tx.put_run_state(&run.run_id, &current)?;
            Ok(true)
        })
    }

    pub(super) fn clear_spend_preflight(&self, session: &str, run_id: &str) -> Result<(), Error> {
        self.store.write(session, |tx| {
            let Some(mut run) = tx
                .run_state::<RunRecord>(run_id)?
                .filter(|run| run.preflight_spend().is_some() && !run.terminal())
            else {
                return Ok(());
            };
            run.restart = None;
            tx.set_send_awaits(&run.send_id, None)?;
            tx.put_run_state(&run.run_id, &run)?;
            tx.event(
                serde_json::json!({"event": "run_status", "run_id": run.run_id, "state": "active"}),
            );
            Ok(())
        })
    }
}
