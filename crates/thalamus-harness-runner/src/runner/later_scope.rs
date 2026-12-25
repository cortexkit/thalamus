//! A session's scope can end and come back under a later epoch: when a move to another
//! computer is given up, for example, or when the project's folders change. The daemon opens no
//! route under an epoch that has ended, so a session that kept the old one could reach neither
//! its tools nor an account. It takes the later epoch from every route that its owner opens for
//! it, reads and subscriptions included, and so do its runs that are under way. A route the
//! daemon refuses for its epoch brings the later one, too ([`crate::scope_epochs`]), so that a
//! chat doesn't wait for its owner's next call.

use super::{record_patch::RecordPatch, Binding, Refusal, RunRecord, Runner};
use crate::management::SessionScope;
use std::{
    collections::BTreeMap,
    sync::{Mutex, PoisonError},
};

/// By session, the later epoch of its scope that it hasn't recorded yet. One stays here while
/// the session is being moved, because nothing is written of it then.
#[derive(Default)]
pub(super) struct LaterScopes(Mutex<BTreeMap<String, SessionScope>>);

impl Runner {
    /// Remember the scope of the owner's route `binding` if it is a later epoch of `recorded`,
    /// the session's.
    pub(super) fn note_later_scope(
        &self,
        reference: &str,
        recorded: Option<&SessionScope>,
        binding: &Binding,
    ) {
        if let Some(scope) = super::newer_scope(recorded, binding.stamp.as_ref()) {
            self.later_scopes().insert(reference.to_owned(), scope);
        }
    }

    /// Take `later`, which the daemon says is live now, for the session.
    pub(super) async fn follow_live_epoch(&self, reference: &str, later: &SessionScope) {
        self.later_scopes()
            .entry(reference.to_owned())
            .and_modify(|noted| {
                if noted.epoch < later.epoch {
                    *noted = later.clone();
                }
            })
            .or_insert_with(|| later.clone());
        if let Err(refusal) = self.follow_later_scope(reference).await {
            tracing::warn!(target: "runner", session = reference, epoch = later.epoch,
                code = %refusal.code, reason = %refusal.message,
                "the session could not record its scope's later epoch");
        }
    }

    /// Record the noted later epoch for the session and its live runs. Called before an
    /// operation is answered, so that nothing it starts still uses the old one.
    pub(super) async fn follow_later_scope(&self, reference: &str) -> Result<(), Refusal> {
        if !self.later_scopes().contains_key(reference) {
            return Ok(());
        }
        let _guard = self.lock(reference).await;
        let Some(later) = self.later_scopes().get(reference).cloned() else {
            return Ok(());
        };
        if self.store.cuts.gate.check(reference).is_err() {
            return Ok(());
        }
        let is_later = |recorded: Option<&SessionScope>| {
            recorded.is_some_and(|recorded| {
                crate::module_identity::same_principal(&recorded.owner, &later.owner)
                    && recorded.scope_ref == later.scope_ref
                    && recorded.epoch <= later.epoch
                    && *recorded != later
            })
        };
        if let Some(read) = self.session(reference)?.map(Box::new) {
            let mut session = read.clone();
            if is_later(session.launch.scope.as_ref()) {
                session.launch.scope = Some(later.clone());
            }
            let runs = self
                .write_patch(
                    reference,
                    &RecordPatch::between(&read, &session),
                    |tx, _| {
                        let mut moved = 0;
                        for live in tx.live_runs::<RunRecord>()? {
                            let Some(mut run) = tx.run::<RunRecord>(&live.run_id)? else {
                                continue;
                            };
                            if is_later(run.scope.as_ref()) {
                                run.scope = Some(later.clone());
                                tx.put_run(&run.run_id, &run)?;
                                moved += 1;
                            }
                        }
                        Ok(moved)
                    },
                )?
                .map_or(0, |(_, runs)| runs);
            tracing::info!(target: "runner", session = reference, epoch = later.epoch, runs,
                "the session follows its scope's later epoch");
            self.rescope_lane(reference);
        }
        let mut noted = self.later_scopes();
        if noted.get(reference) == Some(&later) {
            noted.remove(reference);
        }
        Ok(())
    }

    fn later_scopes(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, SessionScope>> {
        let scopes = &self.later_scopes.0;
        scopes.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
