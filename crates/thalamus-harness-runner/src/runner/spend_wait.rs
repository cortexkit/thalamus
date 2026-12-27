use super::{
    restart::Restart, spend_check::Question, spend_resume::ReaskSchedule, Error, RunRecord, Runner,
    SendRecord, SendState,
};
use cortexkit_role_llm_runner::awaits::{AwaitParty, RunAwaits};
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

// cortexkit-role-routing 0.10.18 adds the capability and retryable refusal.
pub(crate) const ROUTING_CAPABILITY: &str = "spend-check-wait/v1";
pub(crate) const UNAVAILABLE: &str = "spend_check_unavailable";
// cortexkit-role-llm-runner 0.10.94 adds the paused reason and describe group.
pub(super) const REASON: &str = "spend_check";
const MESSAGE: &str = "spending limits cannot be checked right now";
pub(crate) const BOUND_MS: u64 = 60_000;
pub(super) const FIRST_MS: u64 = 1_000;
pub(super) const MAX_MS: u64 = 15_000;

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub struct UncheckedPause {
    pub(super) ask: UncheckedAsk,
    pub(super) plugin_request_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) deadline_ms: Option<u64>,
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
}

impl Preflight {
    pub(super) fn deadline(&self) -> u64 {
        self.since_ms.saturating_add(BOUND_MS)
    }

    pub(super) fn awaits(&self) -> RunAwaits {
        let mut wait = RunAwaits::new(AwaitParty::Runner, self.since_ms);
        wait.reason = Some(REASON.to_owned().into());
        wait.deadline_ms = Some(self.deadline());
        wait
    }
}

impl RunRecord {
    pub(super) fn preflight_spend(&self) -> Option<&Preflight> {
        self.restart.as_ref()?.preflight_spend.as_deref()
    }
}

pub(super) fn error() -> RunError {
    RunError::new("transient", MESSAGE, UNAVAILABLE)
}

pub(super) fn refusal() -> super::Refusal {
    super::Refusal::new(UNAVAILABLE, MESSAGE, None)
}

pub(super) fn jitter(key: &str) -> u64 {
    key.bytes()
        .fold(0_u64, |n, b| n.wrapping_mul(31).wrapping_add(u64::from(b)))
        % 200
}

impl Runner {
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
            run.error = Some(serde_json::json!(error()));
            run.restart = None;
            super::restart::end(tx, &mut run, now, "error", None)
        })
    }

    pub(super) fn pause_spend_preflight(
        &self,
        session: &str,
        run: &RunRecord,
        question: Value,
    ) -> Result<(), Error> {
        let now = self.now();
        self.store.write(session, |tx| {
            let Some(mut current) = tx.run_state::<RunRecord>(&run.run_id)?.filter(|run| {
                run.state == "pending" && !run.cancel_requested && run.restart.is_none()
            }) else {
                return Ok(());
            };
            let Some(send) = tx
                .send::<SendRecord>(&current.send_id)?
                .filter(|send| send.state == SendState::Accepted && send.delivered.is_none())
            else {
                return Ok(());
            };
            if send.send_awaits.is_some() {
                return Ok(());
            }
            let wait = Preflight {
                since_ms: now,
                question,
                schedule: ReaskSchedule::unchecked(self, now, session),
            };
            let awaits = wait.awaits();
            tx.set_send_awaits(&send.send_id, Some(&awaits))?;
            current.restart = Some(Restart::before_delivery(wait));
            tx.put_run_state(&current.run_id, &current)?;
            tx.event(
                serde_json::json!({"event": "run_status", "run_id": current.run_id,
                "state": "active", "awaits": awaits, "deadline_ms": awaits.deadline_ms}),
            );
            Ok(())
        })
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
            self.end_run_before_delivery(session, &run.run_id, UNAVAILABLE, error())?;
            return Ok(false);
        }
        let process = &self.spend_reasks.process;
        let due = wait.schedule.due(process, now, None).min(wait.deadline());
        if due > now {
            self.wake_spend_reask_on_catalog(
                relay,
                session,
                &run.run_id,
                &wait.schedule.id,
                due - now,
            );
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
            wait.schedule.claim_unchecked(process, now, session);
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
