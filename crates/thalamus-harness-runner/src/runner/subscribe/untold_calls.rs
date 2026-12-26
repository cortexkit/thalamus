//! Calls whose arguments the host left out of their start, because they are too large for one
//! of its events (Pi's extension posts at most 512 KiB). Only the stored reply has them, so the
//! start waits for it, and with it what follows for the same call. The reply's later calls wait
//! too, because a reader pages through calls by their place among those it was told of. A call
//! whose reply is never stored is forgotten at the run's end.

use serde_json::{json, Value};

use crate::runner::store;

const UNTOLD: &str = "untold_calls";

/// Whether `event` has to wait for the reply that holds its call.
pub(super) fn holds(recorded: &Value, event: &Value) -> bool {
    let starts = event["type"] == "tool_started";
    starts && event["arguments_truncated"] == true
        || recorded[UNTOLD].as_array().is_some_and(|waiting| {
            starts
                || waiting
                    .iter()
                    .any(|kept| kept["event"]["tool_call_id"] == event["tool_call_id"])
        })
}

pub(super) fn hold(recorded: &mut Value, event: &Value, order: u64) {
    let kept = json!({"event": event, "order": order});
    match recorded[UNTOLD].as_array_mut() {
        Some(waiting) => waiting.push(kept),
        None => recorded[UNTOLD] = json!([kept]),
    }
}

/// The replies with waiting calls that are stored now.
pub(super) fn stored(tx: &store::Tx<'_>, state: &Value) -> rusqlite::Result<Vec<String>> {
    let mut stored = Vec::new();
    for (mid, recorded) in state["canonical_controls"]
        .as_object()
        .into_iter()
        .flatten()
    {
        if recorded[UNTOLD].is_array() && tx.message_assignment(mid)?.is_some() {
            stored.push(mid.clone());
        }
    }
    Ok(stored)
}

/// Tell what waited for `replies`, in the order the host sent it.
pub(super) fn release(tx: &mut store::Tx<'_>, replies: Vec<String>) -> rusqlite::Result<bool> {
    for mid in &replies {
        let (_, mut state) = tx.transport()?;
        let waiting = state["canonical_controls"][mid][UNTOLD].take();
        if let Some(recorded) = state["canonical_controls"][mid].as_object_mut() {
            recorded.remove(UNTOLD);
        }
        tx.put_transport(&state)?;
        for kept in waiting.as_array().into_iter().flatten() {
            let order = kept["order"].as_u64().unwrap_or(0);
            super::record_canonical(tx, crate::runner::host::PI, &kept["event"], None, order)?;
        }
    }
    Ok(!replies.is_empty())
}
