//! Serve facts kept for calls brought along by a switch, from active messages or legacy
//! display records.

use super::Beside;
use crate::runner::store::{
    kept_calls::{KeptCall, KeptCalls},
    Tx,
};
use cortexkit_role_llm_runner::display::DisplayRow;
use cortexkit_role_llm_runner::output_refs::Target;
use cortexkit_role_llm_runner::read::ToolCallAttribution;
use serde_json::Value;

/// Serve `calls`, the attribution of message `mid`, as the session they came from did.
pub(in crate::runner) fn attribute(
    tx: &Tx<'_>,
    mid: &str,
    calls: &mut [ToolCallAttribution],
) -> rusqlite::Result<()> {
    if calls.is_empty() {
        return Ok(());
    }
    let mut kept = tx.kept_calls(mid)?;
    for call in calls {
        if let Some(own) = kept.take(&call.tool_call_id) {
            *call = own.call;
        }
    }
    Ok(())
}

/// Serve the calls of `row`, the display row of message `mid`, as the session they came from did.
/// The caller has placed everything that is stored under this session's own keys.
pub(in crate::runner) fn display(
    tx: &Tx<'_>,
    mid: &str,
    row: &mut DisplayRow,
) -> rusqlite::Result<()> {
    if row.tool_calls_mut().next().is_none() {
        return Ok(());
    }
    let mut kept = tx.kept_calls(mid)?;
    for part in row.tool_calls_mut() {
        if let Some(own) = kept.take(&part.tool_call_id) {
            own.show(part);
        }
    }
    Ok(())
}

/// Say on `event`, the start or the finish of a brought call, what the session it came from
/// served: the key, and the time and the tool definition that belong to it. The host's own report
/// of the call only repeats the history that the change wrote for it.
pub(in crate::runner) fn announce(event: &mut Value, kept: &KeptCall) {
    let shown = kept.shown();
    let time = match event["type"].as_str() {
        Some("tool_started") => ("started_at", shown.started_at.map(Value::from)),
        _ => ("finished_at", shown.finished_at.map(Value::from)),
    };
    let text = |text: &Option<String>| text.as_deref().map(Value::from);
    let Some(event) = event.as_object_mut() else {
        return;
    };
    for (name, value) in [
        ("call_key", text(&kept.call.call_key)),
        ("call_carrier", text(&kept.call.call_carrier)),
        ("schema_pin", text(&shown.schema_pin)),
        time,
    ] {
        match value {
            Some(value) => event.insert(name.into(), value),
            None => event.remove(name),
        };
    }
}

/// Name the call `id` of message `mid`, which an output reference points to, as every read names
/// it when the call was brought here.
pub(in crate::runner) fn refer(
    tx: &Tx<'_>,
    mid: &str,
    id: &str,
    target: &mut Target,
) -> rusqlite::Result<()> {
    if let Some(kept) = tx.kept_calls(mid)?.take(id) {
        target.call_key = kept.call.call_key;
        target.provider = kept.call.dispatched_to.or(target.provider.take());
    }
    Ok(())
}

impl Beside {
    /// Keep the plan name and times of calls imported from another harness. Older facts
    /// without a name fall back to what this session can read from the message.
    pub(super) fn keep_times(&mut self, kept: KeptCalls) {
        if kept.is_empty() {
            return;
        }
        let mut own = std::mem::take(&mut self.tool_times);
        for kept in kept.into_calls() {
            let id = &kept.call.tool_call_id;
            let at = own.iter().position(|time| time.tool_call_id == *id);
            let name = at.and_then(|at| own.remove(at).name);
            if let Some(mut time) = kept.time {
                time.name = time.name.or(name);
                self.tool_times.push(time);
            }
            if let Some(reason) = kept.reason {
                self.cut_calls.entry(id.clone()).or_insert(reason);
            }
        }
        self.tool_times.append(&mut own);
    }
}
