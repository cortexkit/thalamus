//! A cached choice is not proof that the service still recognizes the parent.

use super::{matches_scope, verified, Problem, Refusal, Runner, SessionRecord};
use crate::runner::session_lock::SessionGuard;

impl SessionRecord {
    pub(in crate::runner) fn needs_parent(&self) -> bool {
        self.billing_owner
            .as_ref()
            .is_some_and(|owner| owner.billed_to_parent)
    }
}

impl Runner {
    /// Keep the gateway request open while the service verifies the parent.
    /// `ScopeEpochs` ends the turn on timeout, so the program need not retry a 503.
    pub(in crate::runner) async fn gateway_parent_ready(
        &self,
        reference: &str,
        session: &SessionRecord,
        run_id: &str,
    ) -> bool {
        loop {
            let check = self.check_parent(reference, session).await;
            if !matches!(self.admitted_run(reference), Ok(Some(run)) if run.run_id == run_id && !run.cancel_requested)
            {
                return false;
            }
            match check {
                Ok(()) => return true,
                Err(error)
                    if error.code == cortexkit_role_llm_runner::errors::BILLING_OWNER_CHANGED =>
                {
                    return false
                }
                Err(_) => tokio::time::sleep(std::time::Duration::from_secs(1)).await,
            }
        }
    }

    /// A refused open may be retried under a later epoch. That retry still carries
    /// the first question and any grant, so validate before handing out the epoch.
    pub(in crate::runner) async fn check_scope_payer(
        &self,
        scope: &super::SessionScope,
        stamp: &super::ScopeStamp,
    ) -> Result<bool, Refusal> {
        if !matches_scope(scope, stamp) {
            return Ok(false);
        }
        if self.mode == crate::runner::RunnerMode::Personal {
            return Ok(true);
        }
        let candidate = verified(stamp).map_err(Problem::refusal)?;
        let mut allowed = true;
        for item in self.store.scope_sessions(scope)? {
            let reference = &item.session_ref;
            let Some((stored, changed)) = self.store.snapshot(reference, |tx| {
                tx.session_projection::<(Option<super::BillingOwner>, Option<bool>)>(&[
                    "$.billing_owner",
                    "$.billing_owner_changed",
                ])
            })?
            else {
                return Ok(false);
            };
            if changed == Some(true) {
                allowed = false;
            } else if !super::BillingOwner::stays(stored.as_ref(), &candidate, true) {
                self.observe_billing_owner(reference, scope, &candidate)
                    .await?;
                allowed = false;
            }
        }
        Ok(allowed)
    }

    /// Ask without a session lock. Ordinary sessions don't need a service call.
    pub(in crate::runner) async fn check_parent(
        &self,
        reference: &str,
        session: &SessionRecord,
    ) -> Result<(), Refusal> {
        if self.mode == crate::runner::RunnerMode::Personal {
            return Ok(());
        }
        session.check_billing_start()?;
        if !session.needs_parent() {
            return Ok(());
        }
        let scope = session
            .launch
            .scope
            .as_ref()
            .ok_or_else(|| Problem::Changed.refusal())?;
        let answer = self
            .daemon_upgrade
            .scopes
            .described(&scope.owner, &scope.scope_ref)
            .await
            .map_err(|_| Problem::Pending.refusal())?;
        let stamp = answer
            .live
            .as_ref()
            .filter(|s| matches_scope(scope, s))
            .ok_or_else(|| {
                self.daemon_upgrade.scopes.start_waits_for_live(scope);
                if answer.owner_synced {
                    Problem::Ended.refusal()
                } else {
                    Problem::Pending.refusal()
                }
            })?;
        let candidate = verified(stamp).map_err(|why| {
            self.daemon_upgrade.scopes.start_waits_for_live(scope);
            why.refusal()
        })?;
        if session.check_owner(&candidate).is_err() {
            self.observe_billing_owner(reference, scope, &candidate)
                .await?;
            return Err(Problem::Changed.refusal());
        }
        if stamp.scope_epoch > scope.epoch {
            let later = crate::runner::newer_scope(Some(scope), Some(stamp))
                .ok_or_else(|| Problem::Pending.refusal())?;
            self.follow_live_epoch(reference, &later, stamp).await;
        }
        // A competing bind can have retired this session while the question was in flight.
        let current = self.store.snapshot(reference, |tx| {
            tx.session_projection::<(
                Option<super::BillingOwner>,
                Option<bool>,
                Option<super::SessionScope>,
            )>(&[
                "$.billing_owner",
                "$.billing_owner_changed",
                "$.launch.scope",
            ])
        })?;
        match current {
            Some((Some(owner), changed, Some(live)))
                if changed != Some(true)
                    && owner == candidate
                    && matches_scope(&live, stamp)
                    && live.epoch == stamp.scope_epoch =>
            {
                Ok(())
            }
            Some((_, Some(true), _)) => Err(Problem::Changed.refusal()),
            _ => Err(Problem::Pending.refusal()),
        }
    }

    pub(in crate::runner) async fn parent_allows_start(
        &self,
        reference: &str,
        session: &SessionRecord,
        guard: &mut Option<SessionGuard>,
    ) -> Result<bool, crate::Error> {
        if session.billing_owner_changed {
            return Ok(false);
        }
        if !session.needs_parent() {
            return Ok(true);
        }
        let check = self
            .session_io_host(reference, guard, self.check_parent(reference, session))
            .await?;
        Ok(check.is_ok())
    }
}
