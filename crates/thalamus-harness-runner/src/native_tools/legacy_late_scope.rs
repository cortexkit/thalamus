//! Scope evidence belongs to a waiting legacy call, not to the provider's shared cursor.
use super::{
    late_address_matches, terminal_late_kind, FeedState, LateFeed, LateSource, Route, LATE_SLOW,
};
use crate::{management::SessionScope, module_identity, scope_epochs::LegacyScope};
use cortexkit_role_tool_provider::late_results::LateEntry;
use serde_json::Value;
use std::sync::Arc;
use subc_protocol::BindIdentity;
use tokio::time::Instant;

pub(super) struct LegacyWait {
    scope: SessionScope,
    carrier: String,
    custodian: String,
    bind: Option<BindIdentity>,
    proof: LegacyScope,
    pinned: bool,
    probing: bool,
    probe_after: Instant,
}

impl LegacyWait {
    pub(super) fn new(scope: &SessionScope, carrier: &str, source: &dyn LateSource) -> Self {
        Self {
            scope: scope.clone(),
            carrier: carrier.to_owned(),
            custodian: format!("reserved:{carrier}"),
            bind: source.bind_scope().map(|(bind, _)| bind.clone()),
            proof: LegacyScope::Pending,
            pinned: false,
            probing: false,
            probe_after: Instant::now(),
        }
    }

    fn same_scope(&self, scope: &SessionScope) -> bool {
        self.scope.scope_ref == scope.scope_ref
            && module_identity::same_principal(&self.scope.owner, &scope.owner)
    }

    pub(super) fn pending(&self) -> bool {
        self.proof == LegacyScope::Pending
    }
}

pub(super) fn waiter_id(key: &str) -> Option<u64> {
    key.strip_prefix("waiter:")?.parse().ok()
}

impl FeedState {
    pub(super) fn legacy_proof(
        &self,
        call_key: &str,
        scope: &SessionScope,
        carrier: &str,
    ) -> LegacyScope {
        self.waiters
            .values()
            .find_map(|wait| {
                let legacy = wait.legacy.as_ref()?;
                (wait.key == call_key
                    && legacy.scope.epoch == scope.epoch
                    && legacy.same_scope(scope)
                    && module_identity::same_module(&legacy.carrier, carrier)
                    && !legacy.pending())
                .then_some(legacy.proof)
            })
            .unwrap_or_default()
    }

    pub(super) fn pending_legacy(&self) -> bool {
        self.waiters
            .values()
            .any(|wait| wait.legacy.as_ref().is_some_and(LegacyWait::pending))
    }

    fn pending_source(&self, key: &str) -> Option<&LegacyWait> {
        waiter_id(key)
            .and_then(|id| self.waiters.get(&id)?.legacy.as_ref())
            .filter(|legacy| legacy.pending())
    }

    /// Give one pending chat a chance to confirm its scope first. Other pending opens go
    /// after regular sources, so a series of slow opens cannot starve unrelated chats.
    pub(super) fn prioritize_late_sources<T>(&self, sources: &mut Vec<(&String, T)>, now: Instant) {
        let first = sources
            .iter()
            .enumerate()
            .filter_map(|(index, (key, _))| {
                let legacy = self.pending_source(key)?;
                (!legacy.probing && now >= legacy.probe_after).then_some((!legacy.pinned, index))
            })
            .min()
            .map(|(_, index)| sources.remove(index));
        sources.sort_by_key(|(key, _)| {
            if self.pending_source(key).is_some() {
                2
            } else {
                u8::from(!key.starts_with("waiter:"))
            }
        });
        if let Some(first) = first {
            sources.insert(0, first);
        }
    }
}

impl LateFeed {
    pub(super) fn note_scope_open(&self, source: &dyn LateSource, route: &dyn Route) {
        let Some((bind, scope)) = source.bind_scope() else {
            return;
        };
        // The daemon-backed route retains the actual epoch if the requested scope was refused.
        let epoch = route.scope_epoch().unwrap_or(scope.epoch);
        for wait in self.state().waiters.values_mut() {
            let Some(legacy) = wait.legacy.as_mut().filter(|legacy| {
                legacy.bind.as_ref() == Some(bind)
                    && legacy.same_scope(scope)
                    && epoch >= legacy.scope.epoch
            }) else {
                continue;
            };
            if match legacy.proof {
                LegacyScope::Pending => true,
                LegacyScope::Confirmed(prior) => epoch > prior,
                LegacyScope::Rejected => false,
            } {
                legacy.proof = LegacyScope::Confirmed(epoch);
                // Its entry may already be on disk, including after a restart.
                wait.notify.notify_one();
            }
        }
    }

    pub(super) fn unconfirmed_wait(&self, entry: &Value) -> bool {
        let Some(key) = entry["call_key"].as_str() else {
            return false;
        };
        if !entry["kind"].as_str().is_some_and(terminal_late_kind) {
            return false;
        }
        let mut state = self.state();
        let mut pin = false;
        let mut decoded = None;
        for wait in state.waiters.values_mut().filter(|wait| wait.key == key) {
            let Some(legacy) = wait.legacy.as_mut().filter(|legacy| legacy.pending()) else {
                continue;
            };
            let entry = decoded
                .get_or_insert_with(|| serde_json::from_value::<LateEntry>(entry.clone()).ok());
            if entry
                .as_ref()
                .is_some_and(|entry| late_address_matches(entry, key, &legacy.custodian))
            {
                legacy.pinned = true;
                pin = true;
            }
        }
        pin
    }

    pub(super) fn probe_legacy_scope(self: &Arc<Self>, key: &str, source: Arc<dyn LateSource>) {
        let Some(id) = waiter_id(key) else { return };
        let scope = {
            let mut state = self.state();
            let Some(legacy) = state
                .waiters
                .get_mut(&id)
                .and_then(|wait| wait.legacy.as_mut())
            else {
                return;
            };
            if !legacy.pending() || legacy.probing || legacy.probe_after > Instant::now() {
                return;
            }
            legacy.probing = true;
            legacy.scope.clone()
        };
        let feed = self.clone();
        tokio::spawn(async move {
            // A describe may take its whole budget. The provider can still serve other chats.
            let proof = source.legacy_late_scope(&scope).await;
            let mut state = feed.state();
            let Some(wait) = state.waiters.get_mut(&id) else {
                return;
            };
            let Some(legacy) = wait.legacy.as_mut() else {
                return;
            };
            legacy.probing = false;
            legacy.probe_after = Instant::now() + LATE_SLOW;
            if legacy.pending() && proof != LegacyScope::Pending {
                legacy.proof = proof;
                wait.notify.notify_one();
            }
        });
    }
}
