//! Who learns which account a wait is about.
//!
//! `awaits.person.on` names an account of the person, often by its email address. Only the
//! session's owner, the modules its plan lists as readers and the person's own local tools
//! get it (llm-runner `app_readers.awaited_account`); every other caller who may read an
//! answer gets the wait without it. The rule is applied as answers, refusals and
//! subscription frames leave the runner, so it covers every wait, wherever it was made.

use super::*;
use cortexkit_role_llm_runner::{
    app_readers::{sees_awaited_account, ReadAdmission},
    awaits::RunAwaits,
};

/// Where an answer, a refusal's detail or a subscription frame carries a wait.
const WAITS: [&str; 7] = [
    // `run.status`, `run.result`, and a frame that carries the run's state beside its event.
    "/awaits",
    // The reply to a send, and its status.
    "/send_awaits",
    // `session.head`.
    "/last_run_state/awaits",
    "/waiting_send/awaits",
    // `session.subscribe`: the event of a frame.
    "/event/awaits",
    // The head in a refused `session.release`.
    "/head/last_run_state/awaits",
    "/head/waiting_send/awaits",
];

impl Runner {
    /// Omit details that the route cannot read. Look up the session only when an account
    /// is named in a wait and the reader's access to it must be checked.
    pub(super) fn filter_route_reply<'v>(
        &self,
        binding: &Binding,
        values: impl IntoIterator<Item = &'v mut Value>,
    ) -> Result<(), Refusal> {
        let mut sees = None;
        for value in values {
            super::spend_check::other_key::filter_exhausted(binding, value);
            #[cfg(test)]
            tests::name_an_account(value);
            for place in WAITS {
                let Some(wait) = value.pointer_mut(place) else {
                    continue;
                };
                if wait.pointer("/person/on").is_none() {
                    continue;
                }
                let sees = match sees {
                    Some(sees) => sees,
                    None => *sees.insert(self.sees_awaited_account(binding)?),
                };
                if sees {
                    continue;
                }
                // A wait that doesn't read as one is left out whole.
                *wait = serde_json::from_value::<RunAwaits>(wait.take())
                    .map_or(Value::Null, |wait| json!(wait.without_account()));
            }
        }
        Ok(())
    }

    fn sees_awaited_account(&self, binding: &Binding) -> Result<bool, Refusal> {
        // A local tool has no module id of its own.
        let local = matches!(binding.principal, Some(Principal::Direct));
        let module = match binding.attested() {
            Some(Principal::Reserved { module_id }) => module_id.as_str(),
            _ if local => "",
            _ => return Ok(false),
        };
        let reference = binding.session_ref()?;
        let Some(session) = self.store.snapshot(&reference, |tx| tx.admission())? else {
            return Ok(false);
        };
        let mut plan = serde_json::Map::new();
        let mut caller = module;
        if let Some(readers) = &session.readers {
            // The plan may name the caller by either of its two module ids.
            caller =
                crate::module_identity::matching_module(module, readers.iter().map(String::as_str));
            plan.insert("readers".into(), json!(readers));
        }
        let owner = if session.owner.admits(binding) {
            caller
        } else {
            // No module's id.
            "\0"
        };
        let facts = ReadAdmission::default().with_local_operator(local);
        sees_awaited_account(&plan, None, caller, owner, facts).map_err(Refusal::invalid)
    }
}

#[cfg(test)]
#[path = "tests_awaited_account.rs"]
mod tests;
