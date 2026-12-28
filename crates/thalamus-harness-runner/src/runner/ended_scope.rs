//! What the runner does when a session's scope epoch has ended
//! ([`crate::scope_epochs`]): its sessions follow the later epoch the daemon names, and a run
//! ends when there is none.

use super::{RunRecord, Runner};
use crate::{
    management::SessionScope,
    scope_epochs::{describes_chat, LiveRun, Sessions},
};
use cortexkit_role_llm_runner::{run::RunError, send::REASON_START_REFUSED};
use serde_json::json;
use subc_protocol::scope::ScopeStamp;

/// How a run ends whose scope has ended for good.
const CODE: &str = "scope_ended";
const MESSAGE: &str = "This chat's access has ended. Send a new message to go on.";

fn error() -> RunError {
    RunError::new("permanent", MESSAGE, CODE)
}

#[async_trait::async_trait]
impl Sessions for Runner {
    fn legacy_late_agent(&self, session: &str, scope: &SessionScope) -> Option<Option<String>> {
        let (root, agent) = self
            .store
            .snapshot(session, |tx| {
                tx.session_projection::<(Option<SessionScope>, Option<String>)>(&[
                    "$.launch.scope",
                    "$.launch.agent",
                ])
            })
            .ok()
            .flatten()?;
        let root = root?;
        (root.scope_ref == scope.scope_ref
            && crate::module_identity::same_principal(&root.owner, &scope.owner))
        .then_some(agent)
    }

    fn later(&self, refused: &SessionScope, stamp: &ScopeStamp) -> Option<SessionScope> {
        let later = super::newer_scope(Some(refused), Some(stamp))
            .filter(|later| later.epoch > refused.epoch)?;
        // A session only starts under a scope that names neither a flow nor a run, so a stamp
        // that names one stands for other work than the recorded scope did.
        if !describes_chat(stamp, None) {
            return None;
        }
        let sessions = match self.store.scope_sessions(refused) {
            Ok(sessions) => sessions,
            Err(error) => {
                tracing::warn!(target: "runner", scope_ref = %refused.scope_ref, %error,
                    "the sessions of a scope could not be read");
                return None;
            }
        };
        sessions
            .iter()
            .all(|session| describes_chat(stamp, session.agent.as_deref()))
            .then_some(later)
    }

    async fn follow(&self, later: &SessionScope, stamp: &ScopeStamp) {
        for session in self.store.scope_sessions(later).unwrap_or_default() {
            self.follow_live_epoch(&session.session_ref, later, stamp)
                .await;
        }
    }

    fn live_runs(&self, refused: &SessionScope) -> Vec<LiveRun> {
        let runs = self.store.scope_live_runs(refused).unwrap_or_else(|error| {
            tracing::warn!(target: "runner", scope_ref = %refused.scope_ref, %error,
                    "the live runs of a scope could not be read");
            Vec::new()
        });
        runs.into_iter()
            .filter(|run| run.scope.epoch <= refused.epoch)
            .map(|run| LiveRun {
                session: run.session_ref,
                run: run.run_id,
            })
            .collect()
    }

    async fn end_run(&self, refused: &SessionScope, run: &LiveRun) {
        match self
            .end_run_without_scope(refused, run, error(), REASON_START_REFUSED)
            .await
        {
            Ok(true) => {
                tracing::info!(target: "runner", session = %run.session, run_id = %run.run,
                    epoch = refused.epoch, "a run ended because its scope has ended");
            }
            Ok(false) => {}
            Err(refusal) => {
                tracing::warn!(target: "runner", session = %run.session, run_id = %run.run,
                    code = %refusal.code, reason = %refusal.message,
                    "a run whose scope has ended could not be ended");
            }
        }
    }
    async fn parent_timed_out(&self, refused: &SessionScope, run: &LiveRun) {
        let failure = super::billing_owner::Problem::Pending;
        if let Err(refusal) = self
            .end_run_without_scope(
                refused,
                run,
                failure.run_error(),
                cortexkit_role_llm_runner::send::REASON_SCOPE_PARENT_PENDING,
            )
            .await
        {
            tracing::warn!(target: "runner", session = %run.session, run_id = %run.run,
                code = %refusal.code, "could not end a run after the parent wait");
        }
    }

    async fn same_payer(&self, scope: &SessionScope, stamp: &ScopeStamp) -> bool {
        self.check_scope_payer(scope, stamp).await.unwrap_or(false)
    }
}

impl Runner {
    /// End the run, and stop its host's turn as `run.cancel` does. False when there is nothing
    /// to end: the run is over, is being cancelled or moved, or follows a later epoch by now.
    async fn end_run_without_scope(
        &self,
        refused: &SessionScope,
        run: &LiveRun,
        failure: RunError,
        reason: &str,
    ) -> Result<bool, super::Refusal> {
        let (reference, run_id) = (run.session.as_str(), run.run.as_str());
        let mut guard = Some(self.lock(reference).await);
        if self.store.cuts.gate.check(reference).is_err() {
            return Ok(false);
        }
        let Some(session) = self.session(reference)?.map(Box::new) else {
            return Ok(false);
        };
        let Some(record) = self
            .store
            .read(reference, |tx| tx.run::<RunRecord>(run_id))?
            .filter(|run| {
                !run.terminal()
                    && !run.cancel_requested
                    && run.lineage == session.lineage
                    && run
                        .scope
                        .as_ref()
                        .is_some_and(|scope| scope.epoch <= refused.epoch)
            })
        else {
            return Ok(false);
        };
        let waits = record.is_spend_paused() || record.is_waiting_for_restart();
        if record.state == "pending"
            && !waits
            && !self.pending_run_handed_over(reference, &record)?
        {
            self.end_run_before_delivery(reference, run_id, reason, failure)?;
            self.wake.notify_one();
            return Ok(true);
        }
        let native = session.host.as_ref().filter(|_| !waits);
        let move_activity = native
            .map(|_| self.move_activity(reference, crate::agent_data::freeze::Work::Write))
            .transpose()?;
        // A host this module has lost sight of is stopped once it is found again.
        let deferred = match native {
            Some(_) => self.stop_for_unknown_host(&session, run_id)?,
            None => None,
        };
        let now = self.now();
        let ended = self.store.write(reference, |tx| {
            let Some(mut run) = tx.run::<RunRecord>(run_id)?.filter(|run| !run.terminal()) else {
                return Ok(false);
            };
            if let Some(intent) = &deferred {
                tx.keep_deferred_interrupt(intent)?;
            }
            run.state = "error".into();
            run.reason = None;
            run.error = Some(json!(failure));
            run.ended_at = Some(now);
            if let Some(restart) = &mut run.restart {
                restart.resumed();
            }
            tx.put_run(run_id, &run)?;
            tx.event(json!({"event": "run_ended", "run_id": run_id, "state": "error"}));
            Ok(true)
        })?;
        if waits {
            self.publish_wait_status(reference, None);
        } else if deferred.is_some() {
            self.dispatched_calls.forget(reference);
        } else if let Some(host) = native.filter(|_| ended) {
            let interrupt = self.host_for(&session)?;
            let interrupt = interrupt.interrupt(&session.key, &host.id);
            // The host can need the session's lock to finish its turn.
            drop(guard.take());
            let _ = interrupt.await;
            drop(move_activity);
            guard = Some(self.lock(reference).await);
            self.observe_locked(reference, &mut guard).await;
        }
        self.wake.notify_one();
        Ok(ended)
    }
}
