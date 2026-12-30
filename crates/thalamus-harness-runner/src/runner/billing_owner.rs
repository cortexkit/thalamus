//! Spending follows the session's verified scope, not the route of a sender.
//! An agent a worker spends for is not the worker's own identity for tools or events.

use super::{Binding, Refusal, Runner, SessionRecord};
use crate::management::SessionScope;
use cortexkit_role_llm_runner::BillingOwner;
use subc_protocol::scope::{ParentState, ScopeStamp};

mod stop;
mod verify;

#[cfg(test)]
mod tests;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Problem {
    Pending,
    Ended,
    Changed,
}

fn verified(stamp: &ScopeStamp) -> Result<BillingOwner, Problem> {
    // Both names are absent while the service is checking a parent. Only a
    // linked stamp can establish that the parent really names neither.
    if stamp.billed_to_parent {
        match stamp.parent_state {
            Some(ParentState::Linked) => {}
            Some(ParentState::Ended) => return Err(Problem::Ended),
            Some(ParentState::Pending) | None => return Err(Problem::Pending),
        }
    }
    Ok(BillingOwner::from_stamp(
        stamp.attributes.agent_id.as_deref(),
        stamp.attributes.on_behalf_of_agent.as_deref(),
        stamp.project_id.as_deref(),
        stamp.billed_to_parent,
    ))
}

/// A present owner with no agent differs from a session recorded before this field existed.
pub(super) fn from_route(scope: Option<&SessionScope>, binding: &Binding) -> Option<BillingOwner> {
    let stamp = binding.stamp.as_ref()?;
    let scope = scope?;
    if !crate::module_identity::same_principal(&scope.owner, &stamp.owner)
        || scope.scope_ref != stamp.scope_ref
        || scope.epoch != stamp.scope_epoch
    {
        return None;
    }
    verified(stamp).ok()
}

impl SessionRecord {
    fn check_owner(&self, candidate: &BillingOwner) -> Result<(), Problem> {
        if self.billing_owner_changed
            || !BillingOwner::stays(self.billing_owner.as_ref(), candidate, true)
        {
            return Err(Problem::Changed);
        }
        Ok(())
    }

    pub(super) fn spending_attribution(&self) -> (Option<String>, Option<String>) {
        (
            self.spending_agent(),
            self.launch
                .scope
                .as_ref()
                .and_then(|scope| scope.project_id.clone()),
        )
    }

    pub(super) fn spending_agent(&self) -> Option<String> {
        self.launch.scope.as_ref()?;
        match &self.billing_owner {
            Some(owner) => owner.agent_id.clone(),
            None => self.launch.agent.clone(),
        }
    }

    pub(super) fn check_billing_start(&self) -> Result<(), Refusal> {
        if self.billing_owner_changed {
            return Err(Problem::Changed.refusal());
        }
        Ok(())
    }
}

pub(super) type Renewal = (SessionScope, BillingOwner);

pub(super) fn check_first_route(binding: &Binding) -> Result<(), Refusal> {
    if let Some(stamp) = binding.stamp.as_ref().filter(|s| s.billed_to_parent) {
        verified(stamp).map_err(Problem::refusal)?;
    }
    Ok(())
}

/// Use the admission read itself. Most owner calls need no lock, additional read or write.
pub(super) fn renewal(
    session: &super::store::Admission,
    binding: &Binding,
) -> Result<Option<Renewal>, Refusal> {
    if session.billing_owner_changed {
        return Ok(None);
    }
    let Some((scope, stamp)) = session
        .scope
        .as_ref()
        .zip(binding.stamp.as_ref())
        .filter(|(scope, stamp)| matches_scope(scope, stamp))
    else {
        return Ok(None);
    };
    let now = verified(stamp).map_err(Problem::refusal)?;
    Ok((session.billing_owner.as_ref() != Some(&now)).then(|| (scope.clone(), now)))
}

impl Runner {
    /// Once the parent link ends the service won't open another scoped route.
    /// Only the module that owned the child scope can settle its existing work
    /// without one. This narrows, never replaces, the usual per-method checks.
    pub(super) async fn check_unscoped_settlement(
        &self,
        binding: &Binding,
        method: &str,
    ) -> Result<(), Refusal> {
        use cortexkit_role_llm_runner::ops;
        if self.mode == super::RunnerMode::Personal
            || binding.stamp.is_some()
            || method == ops::ROLE_DESCRIBE
        {
            return Ok(());
        }
        let reference = binding.session_ref()?;
        let Some((billing, scope)) = self.store.snapshot(&reference, |tx| {
            tx.session_projection::<(Option<BillingOwner>, Option<SessionScope>)>(&[
                "$.billing_owner",
                "$.launch.scope",
            ])
        })?
        else {
            return Ok(());
        };
        let Some(billing) = billing.filter(|b| b.billed_to_parent) else {
            return Ok(());
        };
        // The absence of a stamp says nothing about the parent. Ask about the
        // session's own scope, never the reader's, outside any session lock.
        let pending = || Problem::Pending.refusal();
        let scope = scope.ok_or_else(pending)?;
        let stamp = self
            .daemon_upgrade
            .scopes
            .described(&scope.owner, &scope.scope_ref)
            .await
            .map_err(|_| pending())?
            .live
            .filter(|s| matches_scope(&scope, s))
            .ok_or_else(pending)?;
        match verified(&stamp) {
            Ok(candidate) => {
                if billing != candidate {
                    self.observe_billing_owner(&reference, &scope, &candidate)
                        .await?;
                }
                return Ok(());
            }
            Err(Problem::Ended) => {}
            Err(why) => return Err(why.refusal()),
        }
        if matches!(
            method,
            ops::RUN_RESULT | ops::SESSION_SEND_STATUS | ops::SESSION_RELEASE
        ) && binding
            .attested()
            .is_some_and(|caller| crate::module_identity::same_principal(caller, &scope.owner))
        {
            return Ok(());
        }
        Err(Refusal::not_owner(None))
    }

    /// Only the session owner's route can supply a replacement stamp. A sender's
    /// route can even name a different project and is never consulted here.
    pub(super) async fn check_billing_route(&self, binding: &Binding) -> Result<(), Refusal> {
        if self.mode == super::RunnerMode::Personal || binding.stamp.is_none() {
            return Ok(());
        }
        let reference = binding.session_ref()?;
        let Some(session) = self.store.snapshot(&reference, |tx| tx.admission())? else {
            return check_first_route(binding);
        };
        if session.owner.admits(binding) {
            if let Some((scope, candidate)) = renewal(&session, binding)? {
                self.observe_billing_owner(&reference, &scope, &candidate)
                    .await?;
            }
        }
        Ok(())
    }

    pub(super) async fn observe_billing_owner(
        &self,
        reference: &str,
        scope: &SessionScope,
        candidate: &BillingOwner,
    ) -> Result<(), Refusal> {
        let _guard = self.lock(reference).await;
        let Some(session) = self.session(reference)?.map(Box::new) else {
            return Ok(());
        };
        if session.launch.scope.as_ref() != Some(scope) || session.billing_owner_changed {
            return Ok(());
        }
        if session.check_owner(candidate).is_err() {
            return self.stop_changed_owner(reference, &session);
        }
        let mut next = session.clone();
        next.billing_owner = Some(candidate.clone());
        self.write_patch(
            reference,
            &super::record_patch::RecordPatch::between(&session, &next),
            |_, _| Ok(()),
        )?;
        Ok(())
    }
}

fn matches_scope(scope: &SessionScope, stamp: &ScopeStamp) -> bool {
    crate::module_identity::same_principal(&scope.owner, &stamp.owner)
        && scope.scope_ref == stamp.scope_ref
        && scope.epoch <= stamp.scope_epoch
}

impl super::RunRecord {
    pub(super) fn spending_attribution(&self) -> (Option<String>, Option<String>) {
        match &self.scope {
            Some(scope) => (self.agent_id.clone(), scope.project_id.clone()),
            None => (None, None),
        }
    }
}
