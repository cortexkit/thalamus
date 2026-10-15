//! An assistant reply is hookable only when admission and durable delivery agree
//! that it belongs to the newest, completed provider request.

use std::collections::HashSet;

use thalamus_core::mid::cc_step_state::{CompletionState, LineageActor, SourceMessage};

use super::{completion, fence, ledger_error, unavailable, LaneInner, Stop};

pub(in crate::cc_step_lane) fn candidate<'a>(
    lane: &LaneInner,
    sources: &'a [SourceMessage],
    newly_admitted: &HashSet<String>,
) -> Result<Option<&'a str>, Stop> {
    let mut cache = lane
        .message_cache
        .lock()
        .map_err(|_| unavailable("message cache poisoned"))?;
    let mut newest = None;
    let mut new_assistants = Vec::new();
    for source in sources {
        let parsed = cache
            .parse(&source.ingest)
            .map_err(|error| fence(format!("source message: {error}")))?;
        if parsed.value["role"] == "assistant" {
            newest = Some(source.mid.as_str());
            if newly_admitted.contains(&source.mid) {
                new_assistants.push(source.mid.as_str());
            }
        }
    }
    Ok(match new_assistants.as_slice() {
        [mid] if Some(*mid) == newest => Some(*mid),
        _ => None,
    })
}

pub(in crate::cc_step_lane) fn produced_clean(
    actor: &LineageActor<'_>,
    ordinal: u64,
) -> Result<bool, Stop> {
    let Some(bound) = ordinal.checked_sub(1) else {
        return Ok(false);
    };
    let live = completion::live_request_ids();
    let rows = actor.completions().map_err(ledger_error)?;
    // An unresolved newer attempt blocks fallback. Exclude only terminal failures
    // known to have ended before headers, since they could not have produced a reply.
    let latest = rows
        .iter()
        .filter(|row| row.carried_through == bound)
        .filter(|row| !row.failed_before_headers || live.contains(&row.request_id))
        .max_by_key(|row| row.dispatch_seq);
    Ok(latest
        .is_some_and(|row| row.state == CompletionState::Clean && !live.contains(&row.request_id)))
}
