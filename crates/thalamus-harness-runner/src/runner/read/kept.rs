//! The facts of calls that a change of harness brought along with the whole chat, leaving no older
//! messages behind in sealed files ([`KeptCall`]): taken here from the session that leaves, as it
//! serves them, and served here by the session that goes on.

use super::{display_tool_times, Beside, ReadOptions, RunAttribution, SessionRecord};
use crate::runner::store::{
    entries::Entry as Indexed,
    kept_calls::{KeptCall, KeptCalls, Shown},
    Tx,
};
use crate::runner::{Refusal, Runner};
use cortexkit_role_llm_runner::display::DisplayRow;
use cortexkit_role_llm_runner::history::HistoryEntry;
use cortexkit_role_llm_runner::output_refs::Target;
use cortexkit_role_llm_runner::read::ToolCallAttribution;
use serde_json::Value;

/// Name the runner that gave a call its key. A session leaves this runner's own name out, but in
/// the next session the call is one that came from elsewhere.
fn name_carrier(key: Option<&String>, carrier: &mut Option<String>) {
    if key.is_some() {
        carrier.get_or_insert_with(|| crate::MODULE_ID.to_owned());
    }
}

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

impl Runner {
    /// The calls of `message`, the served body of `entry`, with every fact that this session
    /// serves for them. They keep their place in the message.
    pub(in crate::runner) fn served_calls(
        &self,
        reference: &str,
        session: &SessionRecord,
        entry: &Indexed,
        message: &Value,
    ) -> Result<Vec<KeptCall>, Refusal> {
        let mid = entry.mid.as_str();
        let calls = self.store.snapshot(reference, |tx| {
            let keys = super::super::call_identity::CallKeys::of(session);
            super::super::call_identity::attribution_for_entry(tx, &keys, message, mid)
        })?;
        if calls.is_empty() {
            return Ok(Vec::new());
        }
        // Only a model's reply makes calls.
        let role = "assistant";
        let options = ReadOptions {
            display_facts: true,
            ..ReadOptions::default()
        };
        let run = entry.run_id.as_deref();
        let beside = self.beside(
            reference,
            session,
            entry.ordinal,
            mid,
            role,
            message,
            run,
            options,
        )?;
        let mut times = display_tool_times(beside.tool_times, &beside.cut_calls);
        let profile = crate::runner::store::entry_codec::for_session(session)
            .map_err(|_| Refusal::transient("this session's harness has no history projection"))?
            .profile();
        let mut shown = HistoryEntry::new(entry.ordinal, mid, entry.written_at, message.clone());
        shown.run = run.map(|run| RunAttribution {
            run_id: run.to_owned(),
            episode: "1".into(),
            is_final: false,
        });
        let mut row = self.display_row(reference, session, profile, role, &shown, None)?;
        let mut parts: Vec<_> = row.tool_calls_mut().collect();
        let kept = calls.into_iter().map(|mut call| {
            let id = call.tool_call_id.clone();
            let time = times.iter().position(|time| time.time.tool_call_id == id);
            let (mut time, reason) = match time.map(|at| times.remove(at)) {
                Some(time) => (Some(time.time), time.reason),
                None => (None, None),
            };
            let part = parts.iter().position(|part| part.tool_call_id == id);
            let shown = part.map(|at| Shown::of_part(parts.remove(at)));
            let of_time = time.as_ref().map(Shown::of_time).unwrap_or_default();
            name_carrier(call.call_key.as_ref(), &mut call.call_carrier);
            if let Some(time) = &mut time {
                name_carrier(time.call_key.as_ref(), &mut time.call_carrier);
                // The next harness can store the tool under another name.
                time.name = None;
            }
            KeptCall {
                call,
                time,
                reason,
                shown: shown.filter(|shown| *shown != of_time),
            }
        });
        Ok(kept.collect())
    }
}
