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

use cortexkit_role_compaction::ops;
use cortexkit_role_compaction::read::{Entry, ReadRequest, Select};
use cortexkit_role_compaction::rules::ProviderRules;
use cortexkit_role_compaction::view::{
    AppliedViewAnswer, AppliedViewRequest, ApplyViewAnswer, ApplyViewRequest,
};
use cortexkit_role_compaction::wire::{params, Refusal};
use serde_json::Value;

use super::read::read;
use super::store::Stored;
use super::views::{Fit, WindowBase};

/// What serving a request produced.
#[derive(Debug, PartialEq)]
pub struct Served {
    /// The answer body.
    pub answer: Value,
    /// The session's stored state changed (a view was accepted) and must be saved
    /// before the answer goes out.
    pub changed: bool,
}

/// Answer `method` with `params` for a session. `entries` are the session's numbered
/// entries on the active path: its whole transcript when `window` is `None`, else the
/// window after `window`'s cut. `Ok(None)` when the window can't answer (a read of
/// entries before it, a view naming one), and nothing changed: answer again from the
/// whole transcript.
pub fn serve(
    method: &str,
    request: Value,
    entries: &[Entry],
    window: Option<&WindowBase>,
    rules: &ProviderRules,
    stored: &mut Stored,
) -> Result<Option<Served>, Refusal> {
    let answer = |value: Value, changed| {
        Ok(Some(Served {
            answer: value,
            changed,
        }))
    };
    match method {
        ops::SESSION_ENTRIES => {
            let request: ReadRequest = params(request)?;
            // A selector this runner doesn't know is refused before any read.
            if !matches!(
                request.select,
                Select::After { .. } | Select::Mids { .. } | Select::Tags { .. }
            ) {
                return Err(Refusal::invalid_params(
                    "select",
                    "this runner doesn't know that selector",
                ));
            }
            if let Some(base) = window {
                if !within(&request.select, entries, base) {
                    return Ok(None);
                }
            }
            let page = read(entries, stored.views.applied_name(), &request);
            answer(serde_json::to_value(page).map_err(internal)?, false)
        }
        ops::SESSION_APPLY_VIEW => {
            let request: ApplyViewRequest = params(request)?;
            let (reply, changed) = match stored.views.accept(request.view, entries, window, rules) {
                Ok(()) => (ApplyViewAnswer::Accepted, true),
                Err(Fit::Refused(refusal)) => (ApplyViewAnswer::Refused { refusal }, false),
                Err(Fit::Outside(_)) => return Ok(None),
            };
            answer(serde_json::to_value(reply).map_err(internal)?, changed)
        }
        ops::SESSION_APPLIED_VIEW => {
            let _: AppliedViewRequest = params(request)?;
            let reply = match stored.views.applied.clone() {
                Some(view) => AppliedViewAnswer::new().with_view(view),
                None => AppliedViewAnswer::new(),
            };
            answer(serde_json::to_value(reply).map_err(internal)?, false)
        }
        other => Err(Refusal::unknown_method(other)),
    }
}

/// Whether a read selecting `select` is answered by the window `entries` after `base`'s
/// cut alone: entries after an ordinal at or past the cut, messages all in the window,
/// or numbers all above the cut's checkpoint.
fn within(select: &Select, entries: &[Entry], base: &WindowBase) -> bool {
    match select {
        Select::After { after_ordinal, .. } => {
            after_ordinal.is_some_and(|after| after >= base.ordinal)
        }
        Select::Mids { mids } => mids
            .iter()
            .all(|mid| entries.iter().any(|entry| entry.mid == *mid)),
        Select::Tags { tags } => tags.iter().all(|tag| *tag > base.checkpoint),
        _ => false,
    }
}

fn internal(error: serde_json::Error) -> Refusal {
    Refusal::new("internal", format!("answer doesn't encode: {error}"), None)
}

#[cfg(test)]
mod tests;
