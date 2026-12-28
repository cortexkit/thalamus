//! Scope evidence for calls written before the runner saved exact dispatch epochs.
use super::{Described, ScopeEpochs, SessionScope};
use crate::module_identity::{self, PREFRONTAL_IDS};
use subc_protocol::{scope::ScopeStamp, Principal};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LegacyScope {
    #[default]
    Pending,
    Confirmed(u64),
    /// The scope is gone or its live stamp belongs to work other than this chat.
    Rejected,
}

/// A root chat's scope names neither a flow nor a run. A known agent must still match.
pub(crate) fn describes_chat(stamp: &ScopeStamp, agent: Option<&str>) -> bool {
    let who = &stamp.attributes;
    who.flow_id.is_none()
        && who.run_id.is_none()
        && agent.is_none_or(|agent| who.agent_id.as_deref() == Some(agent))
}

impl ScopeEpochs {
    pub(crate) async fn legacy_late_scope(
        &self,
        session: &str,
        scope: &SessionScope,
    ) -> LegacyScope {
        let Some(answer) = self.describe_legacy_owner(scope).await else {
            return LegacyScope::Pending;
        };
        if !answer.gone && answer.live.is_none() {
            return LegacyScope::Pending;
        }
        let Some(agent) = self
            .sessions()
            .and_then(|sessions| sessions.legacy_late_agent(session, scope))
        else {
            return LegacyScope::Pending;
        };
        if answer.gone {
            return LegacyScope::Rejected;
        }
        let Some(stamp) = answer.live else {
            return LegacyScope::Pending;
        };
        if stamp.scope_ref != scope.scope_ref
            || !module_identity::same_principal(&stamp.owner, &scope.owner)
        {
            return LegacyScope::Pending;
        }
        if !describes_chat(&stamp, agent.as_deref()) {
            return LegacyScope::Rejected;
        }
        if stamp.scope_epoch < scope.epoch {
            return LegacyScope::Pending;
        }
        LegacyScope::Confirmed(stamp.scope_epoch)
    }

    /// After an owner principal is renamed, its old name cannot speak for the new one.
    async fn describe_legacy_owner(&self, scope: &SessionScope) -> Option<Described> {
        if !module_identity::is_prefrontal(&scope.owner) {
            return self.described(&scope.owner, &scope.scope_ref).await.ok();
        }
        let [first, second] = PREFRONTAL_IDS.map(|name| Principal::Reserved {
            module_id: name.into(),
        });
        let (first, second) = tokio::join!(
            self.described(&first, &scope.scope_ref),
            self.described(&second, &scope.scope_ref),
        );
        let (first, second) = (first.ok()?, second.ok()?);
        match (first.owner_configured, second.owner_configured) {
            (true, false) => Some(first),
            (false, true) => Some(second),
            (false, false) if first.gone && second.gone => Some(first),
            _ => None,
        }
    }
}
