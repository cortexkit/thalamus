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

use super::counts::Counting;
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
    /// A view `session.apply_view` refused, for the runner's log: the refusal goes back to
    /// the provider in the answer only, so without this the runner's side never shows it.
    pub refused_view: Option<RefusedView>,
}

/// A view `session.apply_view` refused: its version, the refusal, and which policy members
/// it carried. Those members count toward its checksum only when present, so a provider
/// that drops or adds one between sealing and sending gets `bad_checksum`.
#[derive(Debug, PartialEq)]
pub struct RefusedView {
    pub version: u64,
    pub refusal: cortexkit_role_compaction::view::ViewRefusal,
    pub built_through: bool,
    pub new_signed: bool,
}

/// Answer `method` with `params` for a session. `caller` is the module the daemon attested
/// for the route, the session's provider: a view it hands over is recorded as applied by
/// it (W5.6). `entries` are the session's numbered entries on the active path: its whole
/// transcript when `window` is `None`, else the window after `window`'s cut. `counting`
/// counts the entries a page carries ([`read`]). `floor` is the session's signed floor as
/// a view's check takes it. `Ok(None)` when the window can't answer
/// (a read of entries before it, a view naming one), and nothing changed. The caller
/// can then read the history needed to answer.
#[allow(clippy::too_many_arguments)]
pub fn serve(
    caller: &str,
    method: &str,
    request: Value,
    entries: &[Entry],
    window: Option<&WindowBase>,
    rules: &ProviderRules,
    floor: cortexkit_compaction_view::rules::Floor<'_>,
    unknown_through: Option<&str>,
    stored: &mut Stored,
    counting: Option<&Counting<'_>>,
) -> Result<Option<Served>, Refusal> {
    let answer = |value: Value, changed| {
        Ok(Some(Served {
            answer: value,
            changed,
            refused_view: None,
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
            let request = super::read::within_page_limits(request);
            let page = read(
                entries,
                stored.views.applied_name(),
                &request,
                counting,
                stored.setup.entry_speaks_for,
            );
            answer(serde_json::to_value(page).map_err(internal)?, false)
        }
        ops::SESSION_APPLY_VIEW => {
            let request: ApplyViewRequest = params(request)?;
            let (version, built_through, new_signed) = (
                request.view.version,
                request.view.built_through.is_some(),
                request.view.new_signed.is_some(),
            );
            // A view must cut through the newest message whose part numbers can't be
            // placed, or later (`cut_before_numbers`), before any other check.
            let accepted = match super::views::cut_before_numbers(
                &request.view,
                entries,
                window,
                unknown_through,
            ) {
                Some(refusal) => Err(Fit::Refused(refusal)),
                None => super::views::Views::accept_shared(
                    &mut stored.views,
                    Some(caller),
                    request.view,
                    entries,
                    window,
                    rules,
                    floor,
                ),
            };
            let (reply, changed, refused_view) = match accepted {
                Ok(()) => (ApplyViewAnswer::Accepted, true, None),
                Err(Fit::Refused(refusal)) => {
                    let refused = RefusedView {
                        version,
                        refusal: refusal.clone(),
                        built_through,
                        new_signed,
                    };
                    (ApplyViewAnswer::Refused { refusal }, false, Some(refused))
                }
                Err(Fit::Outside(_)) => return Ok(None),
            };
            let mut served = answer(serde_json::to_value(reply).map_err(internal)?, changed)?;
            if let Some(served) = served.as_mut() {
                served.refused_view = refused_view;
            }
            Ok(served)
        }
        ops::SESSION_APPLIED_VIEW => {
            let _: AppliedViewRequest = params(request)?;
            let mut reply = AppliedViewAnswer::new();
            if let Some(view) = stored.views.applied.clone() {
                reply = reply.with_view(view);
                // Only with the view it names: a module never applied an absent view.
                if let Some(by) = &stored.views.applied_by {
                    reply = reply.with_applied_by(by.clone());
                }
            }
            answer(serde_json::to_value(reply).map_err(internal)?, false)
        }
        other => Err(Refusal::unknown_method(other)),
    }
}

/// A call's selector in a form a log line can carry: its kind and how much it names,
/// never the message ids or part numbers themselves.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Selection {
    /// `after`, `mids` or `tags` for a `session.entries` read, `view` for a
    /// `session.apply_view` call, `other` for anything else.
    pub kind: &'static str,
    /// How many messages or part numbers the read names.
    pub named: Option<usize>,
    /// Where an `after` read starts (`None` from the first entry) and the most entries
    /// it takes.
    pub after_ordinal: Option<u64>,
    pub limit: Option<u64>,
}

/// The [`Selection`] of a call of `method` with `request`.
pub fn selection(method: &str, request: &Value) -> Selection {
    if method == ops::SESSION_APPLY_VIEW {
        return Selection {
            kind: "view",
            ..Selection::default()
        };
    }
    let other = Selection {
        kind: "other",
        ..Selection::default()
    };
    if method != ops::SESSION_ENTRIES {
        return other;
    }
    let Ok(request) = params::<ReadRequest>(request.clone()) else {
        return other;
    };
    match request.select {
        Select::After {
            after_ordinal,
            limit,
        } => Selection {
            kind: "after",
            named: None,
            after_ordinal,
            limit,
        },
        Select::Mids { mids } => Selection {
            kind: "mids",
            named: Some(mids.len()),
            ..Selection::default()
        },
        Select::Tags { tags } => Selection {
            kind: "tags",
            named: Some(tags.len()),
            ..Selection::default()
        },
        _ => other,
    }
}

/// What a `session.entries` read the window can't answer needs from before the window's
/// cut, so the runner can read just that instead of the whole transcript.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Before {
    /// The messages the read names that the window doesn't hold, each once, in the
    /// order first named.
    Mids(Vec<String>),
    /// The part numbers the read names at or below the cut's checkpoint, each once,
    /// lowest first: numbers given before the window.
    Tags(Vec<u64>),
    /// The entries from this ordinal on, up to the cut, as many as the read's page
    /// takes before it is full ([`page_ends_within`]): from the cut's own entry, for a
    /// read of the newest summary's end and the window after it.
    From(u64),
}

/// What `request`, a `session.entries` read, needs from before the window `entries`
/// after `base`'s cut. A read from an ordinal before the cut needs the entries from
/// there on; one with neither a count nor a size to stop at needs all of them up to the
/// cut, which the caller weighs against reading the whole transcript. `None` when an
/// `after` read needs nothing before the window, or for an unknown selector, which
/// [`serve`] refuses.
pub fn before_window(
    request: &ReadRequest,
    entries: &[Entry],
    base: &WindowBase,
) -> Option<Before> {
    match &request.select {
        Select::After { after_ordinal, .. } => {
            let from = match after_ordinal {
                Some(after) => after.checked_add(1)?,
                None => 1,
            };
            (from <= base.ordinal).then_some(Before::From(from))
        }
        Select::Mids { mids } => {
            let mut named = Vec::new();
            for mid in mids {
                if !named.contains(mid) && !entries.iter().any(|entry| entry.mid == *mid) {
                    named.push(mid.clone());
                }
            }
            Some(Before::Mids(named))
        }
        Select::Tags { tags } => {
            let named: std::collections::BTreeSet<u64> = tags
                .iter()
                .copied()
                .filter(|tag| *tag <= base.checkpoint)
                .collect();
            Some(Before::Tags(named.into_iter().collect()))
        }
        _ => None,
    }
}

/// Whether an `after` read of `request` over `entries`, the session's entries from the
/// read's first on, in order, as far as they were read, fills its page before their
/// last: the read then stops inside them, so no entry after them changes its answer.
/// When it doesn't, the page may take more, and more must be read. Sizes are judged
/// without token counts or the agent an entry speaks for: either only makes each entry
/// larger, so a page that stops inside `entries` without them stops inside them with
/// them too.
pub fn page_ends_within(request: &ReadRequest, entries: &[Entry]) -> bool {
    read(entries, None, request, None, false).entries.len() < entries.len()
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
