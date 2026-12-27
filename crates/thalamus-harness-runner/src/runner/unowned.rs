//! A message to a chat whose scope nobody has registered on this computer, as after a restore
//! that brought this module's data back but not those of the module that runs the chat.
//!
//! Such a chat can be read. A turn in it would get neither an account nor a tool, and would
//! end a minute later ([`super::ended_scope`]). So its message is refused at once, and stays
//! with whoever sent it.
//!
//! Only a chat that hasn't had a live scope since this process started is asked about. One
//! that had, and lost it, can be between two epochs, and a turn waits for the later one.

use super::{Binding, Refusal, Runner};
use crate::agent_data::freeze::RESTORING;
use serde_json::json;
use std::{
    collections::HashSet,
    sync::{Mutex, PoisonError},
};

/// The word an app words the refusal by, beside those of a chat that is being brought back
/// ([`crate::agent_data::freeze::Returning`]).
const REASON: &str = "needs_owner";
const MESSAGE: &str = "This chat can be read, but it can't go on yet, because Agent Coordination \
    on this computer doesn't know it. After a restore from a backup, Agent Coordination's data \
    must be restored on this computer, too.";

pub(super) fn not_registered() -> Refusal {
    Refusal::new(RESTORING, MESSAGE, Some(json!({"reason": REASON})))
}

/// The chats that had a live scope since this process started.
#[derive(Default)]
pub(super) struct Owned(Mutex<HashSet<String>>);

#[cfg(test)]
impl Owned {
    /// Nothing is known of any scope, as after a start of the module.
    pub(in crate::runner) fn forget(&self) {
        self.0.lock().unwrap().clear();
    }
}

impl Runner {
    /// Refuse a message that `binding` brings if the owner of the chat's scope has registered
    /// everything it knows with the running daemon, and this scope isn't among it. A daemon
    /// that gives no answer refuses nothing. The answer isn't kept unless the scope is live,
    /// because the next message can come after the owner's data are there.
    pub(super) async fn check_owned(&self, binding: &Binding) -> Result<(), Refusal> {
        let reference = binding.session_ref()?;
        let owned = || self.owned.0.lock().unwrap_or_else(PoisonError::into_inner);
        if owned().contains(&reference) {
            return Ok(());
        }
        let Some(session) = self.session(&reference)?.map(Box::new) else {
            return Ok(());
        };
        let Some(scope) = &session.launch.scope else {
            return Ok(());
        };
        // The daemon opens a route under a scope only while that is live.
        let brings_it = binding.stamp.as_ref().is_some_and(|stamp| {
            crate::module_identity::same_principal(&scope.owner, &stamp.owner)
                && scope.scope_ref == stamp.scope_ref
        });
        if !brings_it {
            // A turn that is under way has its own way with a scope that ends.
            if self.admitted_run(&reference)?.is_some() {
                return Ok(());
            }
            let scopes = &self.daemon_upgrade.scopes;
            match scopes.registered(&scope.owner, &scope.scope_ref).await {
                Some(true) => {}
                None => return Ok(()),
                Some(false) => {
                    tracing::info!(target: "runner", session = %reference, scope_ref = %scope.scope_ref,
                        "a message is refused: nobody has registered the chat's scope on this computer");
                    return Err(not_registered());
                }
            }
        }
        owned().insert(reference);
        Ok(())
    }
}
