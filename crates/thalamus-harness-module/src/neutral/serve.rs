//! The ops a runner serves its session's compaction provider on the
//! `compaction-runner/v1` route: `session.entries`, `session.apply_view` and
//! `session.applied_view` (contract W5.4-W5.6).
//!
//! Rule ids such as W5.4 or RD2 name rules of the compaction contract; the `neutral`
//! module's doc says where they are defined.
//!
//! The route is bound to one session, and only that session's recorded provider is
//! admitted to it; the caller checks both before calling [`serve`]. Here a request is
//! decoded, answered from the session's entries and stored state, and refused by name
//! when it can't be.

use ck_contract_draft::ops;
use ck_contract_draft::read::{Entry, ReadRequest};
use ck_contract_draft::rules::ProviderRules;
use ck_contract_draft::view::{
    AppliedViewAnswer, AppliedViewRequest, ApplyViewAnswer, ApplyViewRequest,
};
use ck_contract_draft::wire::{params, Refusal};
use serde_json::Value;

use super::read::read;
use super::store::Stored;

/// What serving a request produced.
#[derive(Debug, PartialEq)]
pub struct Served {
    /// The answer body.
    pub answer: Value,
    /// The session's stored state changed (a view was accepted) and must be saved
    /// before the answer goes out.
    pub changed: bool,
}

/// Answer `method` with `params` for a session. `entries` gives the session's numbered
/// entries on the active path, in full; it is called only by ops that read them.
pub fn serve(
    method: &str,
    request: Value,
    entries: impl FnOnce() -> Result<Vec<Entry>, Refusal>,
    rules: &ProviderRules,
    stored: &mut Stored,
) -> Result<Served, Refusal> {
    let answer = |value: Value, changed| {
        Ok(Served {
            answer: value,
            changed,
        })
    };
    match method {
        ops::SESSION_ENTRIES => {
            let request: ReadRequest = params(request)?;
            let entries = entries()?;
            let page = read(&entries, stored.views.applied_name(), &request);
            answer(serde_json::to_value(page).map_err(internal)?, false)
        }
        ops::SESSION_APPLY_VIEW => {
            let ApplyViewRequest { view } = params(request)?;
            let entries = entries()?;
            let (reply, changed) = match stored.views.accept(view, &entries, rules) {
                Ok(()) => (ApplyViewAnswer::Accepted, true),
                Err(refusal) => (ApplyViewAnswer::Refused { refusal }, false),
            };
            answer(serde_json::to_value(reply).map_err(internal)?, changed)
        }
        ops::SESSION_APPLIED_VIEW => {
            let AppliedViewRequest {} = params(request)?;
            let reply = AppliedViewAnswer {
                view: stored.views.applied.clone(),
            };
            answer(serde_json::to_value(reply).map_err(internal)?, false)
        }
        other => Err(Refusal::unknown_method(other)),
    }
}

fn internal(error: serde_json::Error) -> Refusal {
    Refusal::new("internal", format!("answer doesn't encode: {error}"), None)
}

#[cfg(test)]
mod tests;
