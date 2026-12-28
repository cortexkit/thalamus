//! Spending follows the session's verified scope, not the route of a sender.
//! An agent a worker spends for is not the worker's own identity for tools or events.

use super::{Binding, SessionRecord};
use crate::management::SessionScope;
use serde::{Deserialize, Serialize};

/// A present owner with no agent differs from a session recorded before this field existed.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Owner {
    agent_id: Option<String>,
    project_id: Option<String>,
}

impl Owner {
    pub(super) fn from_route(scope: Option<&SessionScope>, binding: &Binding) -> Option<Self> {
        let stamp = binding.stamp.as_ref()?;
        let scope = scope?;
        if !crate::module_identity::same_principal(&scope.owner, &stamp.owner)
            || scope.scope_ref != stamp.scope_ref
            || scope.epoch != stamp.scope_epoch
        {
            return None;
        }
        Some(Self {
            agent_id: stamp
                .attributes
                .agent_id
                .clone()
                .or_else(|| stamp.attributes.on_behalf_of_agent.clone()),
            project_id: stamp.project_id.clone(),
        })
    }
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
            if let Some(owner) = Owner::from_route(self.launch.scope.as_ref(), binding) {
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
