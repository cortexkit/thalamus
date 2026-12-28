//! Spending follows the session's verified scope, not the route of a sender.
//! An agent a worker spends for is not the worker's own identity for tools or events.

use super::{Binding, SessionRecord};
use crate::management::SessionScope;
use cortexkit_role_llm_runner::BillingOwner;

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
    // This service version cannot link a summary's spending to the chat it summarizes.
    Some(BillingOwner::from_stamp(
        stamp.attributes.agent_id.as_deref(),
        stamp.attributes.on_behalf_of_agent.as_deref(),
        stamp.project_id.as_deref(),
        false,
    ))
}

impl SessionRecord {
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

    pub(super) fn learn_billing_owner(&mut self, binding: &Binding) {
        if self.owner.admits(binding) {
            if let Some(owner) = from_route(self.launch.scope.as_ref(), binding) {
                self.billing_owner = Some(owner);
            }
        }
    }
}

impl super::RunRecord {
    pub(super) fn spending_attribution(&self) -> (Option<String>, Option<String>) {
        match &self.scope {
            Some(scope) => (self.agent_id.clone(), scope.project_id.clone()),
            None => (None, None),
        }
    }
}
