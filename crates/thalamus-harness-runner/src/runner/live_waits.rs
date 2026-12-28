//! What a run that hasn't ended waits for, as `run.status`, `session.head` and
//! `session.subscribe` all report it (llm-runner `run_awaits` and `held_calls`).
//!
//! A tool provider can hold a call: it answers at once that the result comes later, for
//! example once a person has approved it. The call's own record says so
//! (`store::tool_call_records`), so the list is the same after a restart, and every write
//! that changes it logs a status event beside the change.
use super::{read::RunMeta, store, Error, Runner};
use crate::routing::AccountWaitCauses;
use cortexkit_role_llm_runner::{
    awaits::{AwaitParty, RunAwaits},
    run::{HeldCall, RunReason, COMPACTION_WAIT_REPORT_AFTER_MS},
};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::time::Duration;

/// How a run that hasn't ended reads at one moment.
pub(super) struct LiveRun {
    pub paused: bool,
    pub reason: Option<RunReason>,
    pub awaits: Option<RunAwaits>,
    pub held_calls: Vec<HeldCall>,
    /// `awaits` is the chat's hold, not the run's own wait.
    pub chat_held: bool,
    pub retry_status: Option<u64>,
    pub account_causes: AccountWaitCauses,
}

/// Each run's wait on routing, its host or its compaction provider, and whether the run is
/// paused for it, by run id.
pub(super) type Waits = BTreeMap<String, VisibleWait>;

#[derive(Clone, Default)]
pub(super) struct VisibleWait {
    paused: bool,
    awaits: Option<RunAwaits>,
    retry_status: Option<u64>,
    account_causes: AccountWaitCauses,
}

impl RunMeta {
    pub(super) fn plan_pause(&self) -> Option<&super::plan_pause::PlanPause> {
        self.live_restart()?.plan_pause()
    }

    pub(super) fn pause_wait(&self) -> Option<RunAwaits> {
        self.live_restart()?.awaits()
    }

    pub(super) fn spend_limit(&self) -> Option<&cortexkit_role_budget::SpendLimitReached> {
        self.spend_pause()?.limit()
    }

    pub(super) fn spend_pause(&self) -> Option<super::spend_check::SpendPauseRef<'_>> {
        self.live_restart()?.spend_pause()
    }

    fn live_restart(&self) -> Option<&super::restart::Restart> {
        (!self.terminal()).then_some(self.restart.as_ref()?)
    }
}

/// The wait of a run whose calls `held` are held: the runner's own, since the first of them.
/// It has no end that the runner knows.
fn tool_wait(held: &[HeldCall]) -> Option<RunAwaits> {
    let since = held.iter().map(HeldCall::held_at_ms).min()?;
    let mut wait = RunAwaits::new(AwaitParty::Runner, since);
    wait.reason = Some(RunReason::ToolHeld);
    Some(wait)
}

impl LiveRun {
    /// `pause` is the wait the run's record itself holds: a restart or a spending limit.
    fn new(
        pause: Option<RunAwaits>,
        source: Option<&VisibleWait>,
        held_calls: Vec<HeldCall>,
    ) -> Self {
        if let Some(wait) = pause {
            return Self {
                paused: true,
                reason: wait.reason.clone(),
                awaits: Some(wait),
                held_calls,
                chat_held: false,
                retry_status: None,
                account_causes: AccountWaitCauses::default(),
            };
        }
        let VisibleWait {
            paused,
            awaits,
            retry_status,
            account_causes,
        } = source.cloned().unwrap_or_default();
        let awaits = awaits.or_else(|| tool_wait(&held_calls));
        let reason = awaits
            .as_ref()
            .and_then(|wait| wait.reason.clone())
            // A host's retry and a wait for routing's answer are named in `awaits` alone,
            // as readers of these runs have always seen them.
            .filter(|reason| {
                paused || matches!(reason, RunReason::ToolHeld | RunReason::CompactionWait)
            });
        Self {
            paused,
            reason,
            awaits,
            held_calls,
            chat_held: false,
            retry_status,
            account_causes,
        }
    }

    pub(super) fn deadline_ms(&self) -> Option<u64> {
        self.awaits.as_ref()?.deadline_ms
    }

    fn event(&self, run_id: &str) -> Value {
        let mut event = json!({"event": "run_status", "run_id": run_id,
            "state": if self.paused { "paused" } else { "active" }});
        if let Some(reason) = &self.reason {
            event["reason"] = json!(reason);
        }
        if let Some(deadline) = self.deadline_ms() {
            event["deadline_ms"] = json!(deadline);
        }
        if let Some(wait) = &self.awaits {
            event["awaits"] = json!(wait);
        }
        if !self.held_calls.is_empty() {
            event["held_calls"] = json!(self.held_calls);
        }
        event
    }
}

impl Runner {
    pub(super) fn live_run(&self, session_ref: &str, run: &RunMeta) -> Result<LiveRun, Error> {
        let waits = self.waits_of(session_ref);
        self.store.read(session_ref, |tx| {
            self.live_run_in(tx, session_ref, run, &waits)
        })
    }

    fn live_run_in(
        &self,
        tx: &store::Tx<'_>,
        session_ref: &str,
        run: &RunMeta,
        waits: &Waits,
    ) -> rusqlite::Result<LiveRun> {
        let mut live = LiveRun::new(
            run.pause_wait(),
            waits.get(&run.run_id),
            self.held_calls_in(tx, session_ref, &run.run_id)?,
        );
        if let Some(wait) = run
            .live_restart()
            .and_then(|restart| restart.preflight_spend.as_ref())
        {
            live.awaits = Some(wait.awaits());
        }
        // While the chat is on hold, that is what the run waits for. Its own reason stays:
        // it says why the run paused, and it counts again after the hold.
        if let Some(wait) = super::hold::run_wait(tx, run)? {
            live.awaits = Some(wait);
            live.chat_held = true;
        }
        Ok(live)
    }

    pub(super) fn waits_of(&self, session_ref: &str) -> Waits {
        let now = self.now();
        self.run_waits
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session_ref)
            .into_iter()
            .flatten()
            .map(|(run, sources)| {
                let (paused, awaits) = sources.visible(now);
                (
                    run.clone(),
                    VisibleWait {
                        paused,
                        awaits,
                        retry_status: sources.visible_retry_status(),
                        account_causes: sources.account_causes().clone(),
                    },
                )
            })
            .collect()
    }

    /// The calls that run `run_id` waits for: those its providers hold, and those that a
    /// daemon upgrade cut off and the runner is asking about again.
    fn held_calls_in(
        &self,
        tx: &store::Tx<'_>,
        session_ref: &str,
        run_id: &str,
    ) -> rusqlite::Result<Vec<HeldCall>> {
        let mut calls = self.daemon_upgrade.held_calls(session_ref, run_id);
        let mut newest = None;
        for row in tx.held_calls()? {
            let of_run = match &row.run_id {
                Some(run) => run == run_id,
                // The call was held before its run was kept with it. Only one run at a
                // time has calls out.
                None => {
                    if newest.is_none() {
                        newest = Some(self.admitted_run_in(tx)?.map(|run| run.run_id));
                    }
                    newest.as_ref().and_then(Option::as_deref) == Some(run_id)
                }
            };
            if of_run
                && calls
                    .iter()
                    .all(|call| call.call_key() != row.call.call_key())
            {
                calls.push(row.call);
            }
        }
        calls.sort_by(|a, b| (a.held_at_ms(), a.call_key()).cmp(&(b.held_at_ms(), b.call_key())));
        Ok(calls)
    }

    /// Change the session's call records. When that changes which calls its run waits for,
    /// the same write logs the run's new status, and the stream's readers are told to read
    /// the head again.
    pub(super) fn write_calls<T>(
        &self,
        session_ref: &str,
        change: impl FnOnce(&mut store::Tx<'_>) -> rusqlite::Result<T>,
    ) -> Result<T, Error> {
        let waits = self.waits_of(session_ref);
        let (changed, status) = self.store.write(session_ref, |tx| {
            let changed = change(tx)?;
            let status = if tx.held_changed.get() {
                self.log_status_in(tx, session_ref, &waits)?
            } else {
                None
            };
            Ok((changed, status))
        })?;
        if let Some(wait) = status {
            self.publish_wait_status(session_ref, wait);
        }
        Ok(changed)
    }

    /// Log how the session's running turn reads now, for a wait that isn't in the store.
    /// Answers the run's wait, or `None` when nothing was logged.
    pub(super) fn log_live_status(&self, session_ref: &str) -> Option<Option<RunAwaits>> {
        let waits = self.waits_of(session_ref);
        self.store
            .write(session_ref, |tx| {
                self.log_status_in(tx, session_ref, &waits)
            })
            .unwrap_or_else(|error| {
                tracing::warn!(target: "runner", session = session_ref, %error,
                    "a run's wait was not logged for the session's readers");
                None
            })
    }

    /// Log how the session's paused run reads now, in the write that put the chat on hold or
    /// took the hold off. A run that goes on during a hold isn't logged: nothing changed for it.
    pub(super) fn log_hold_in(
        &self,
        tx: &mut store::Tx<'_>,
        session_ref: &str,
        waits: &Waits,
    ) -> rusqlite::Result<Option<Option<RunAwaits>>> {
        match self.admitted_run_in(tx)? {
            Some(run) if super::hold::waiting_run(&run) => {
                self.log_status_in(tx, session_ref, waits)
            }
            _ => Ok(None),
        }
    }

    fn upgrade_holds_changed(&self, session_ref: &str) {
        if let Some(wait) = self.log_live_status(session_ref) {
            self.publish_wait_status(session_ref, wait);
        }
    }

    /// Answers the run's wait, or `None` when the session has no running turn to report.
    fn log_status_in(
        &self,
        tx: &mut store::Tx<'_>,
        session_ref: &str,
        waits: &Waits,
    ) -> rusqlite::Result<Option<Option<RunAwaits>>> {
        let Some(run) = self.admitted_run_in(tx)? else {
            return Ok(None);
        };
        let Some(run) = tx.run_summary::<RunMeta>(&run.run_id)? else {
            return Ok(None);
        };
        let now = self.live_run_in(tx, session_ref, &run, waits)?;
        tx.event(now.event(&run.run_id));
        Ok(Some(now.awaits))
    }

    /// Return the same wait for the display hint after commit. Persisting the status
    /// event alone doesn't tell a live reader to refresh the model choice.
    pub(super) fn log_model_choice_in(
        &self,
        tx: &mut store::Tx<'_>,
        session_ref: &str,
        run: Option<(&str, &Waits)>,
    ) -> rusqlite::Result<Option<Option<RunAwaits>>> {
        if let Some((run_id, waits)) = run {
            if let Some(run) = tx
                .run_summary::<RunMeta>(run_id)?
                .filter(|run| !run.terminal())
            {
                let now = self.live_run_in(tx, session_ref, &run, waits)?;
                tx.event(now.event(run_id));
                return Ok(Some(now.awaits));
            }
        }
        Ok(None)
    }

    /// The step in flight waits for its compaction provider's view until `deadline_ms`,
    /// and has for a second already. The answer ends the report when it is dropped.
    pub(super) fn report_ride_wait(
        &self,
        session_ref: &str,
        since_ms: u64,
        deadline_ms: u64,
    ) -> RideWait<'_> {
        let mut wait = RunAwaits::new(AwaitParty::Runner, since_ms);
        wait.reason = Some(RunReason::CompactionWait);
        wait.deadline_ms = Some(deadline_ms);
        let shown = self.ride_wait_changed(session_ref, Some(wait));
        RideWait {
            runner: self,
            session_ref: session_ref.to_owned(),
            shown,
        }
    }
}

/// How long a compaction provider may take to answer a step before the run is reported
/// waiting for it.
pub(super) const REPORT_AFTER: Duration = Duration::from_millis(COMPACTION_WAIT_REPORT_AFTER_MS);

/// A reported wait for a compaction provider's view ([`Runner::report_ride_wait`]).
pub(super) struct RideWait<'a> {
    runner: &'a Runner,
    session_ref: String,
    shown: bool,
}

impl Drop for RideWait<'_> {
    fn drop(&mut self) {
        if self.shown {
            self.runner.ride_wait_changed(&self.session_ref, None);
        }
    }
}

/// A call cut off by a daemon upgrade, listed among its run's held calls until dropped.
pub(crate) struct UpgradeHold<'a> {
    runner: &'a Runner,
    session_ref: String,
    held: Option<super::daemon_upgrade::Held<'a>>,
}

impl Runner {
    pub(crate) fn hold_for_upgrade(
        &self,
        session_ref: &str,
        call: HeldCall,
        dispatches: u64,
    ) -> UpgradeHold<'_> {
        let run = self.active_run_id(session_ref);
        let held = self.daemon_upgrade.hold(session_ref, run, call, dispatches);
        self.upgrade_holds_changed(session_ref);
        UpgradeHold {
            runner: self,
            session_ref: session_ref.to_owned(),
            held: Some(held),
        }
    }
}

impl Drop for UpgradeHold<'_> {
    fn drop(&mut self) {
        drop(self.held.take());
        self.runner.upgrade_holds_changed(&self.session_ref);
    }
}
