//! Canonical model-view entries rendered for managed model steps, with or without a
//! compaction provider, recorded for the published `llm-runner/v1` conformance kit
//! (`compaction_observation.model_inputs`). Plain steps keep their stored message
//! bytes; tag-only and compacted steps apply their renderer's part edits.
//!
//! Compiled only with the test-only `runner-crash-hooks` feature, and active only when
//! [`crate::runner::crash_hook::CRASH_DIR_ENV`] names an owner-only directory. A normal
//! build has none of this code.
//!
//! Stored messages retain their ordinal and message id. Setup-head replacements
//! name their CompactionMessage and range. This is the canonical renderer input,
//! not the provider's wire request, which OpenCode assembles afterwards. Applied
//! views remain unrecorded: compaction-provider views carry no CompactionMessage
//! id, so their replacement source cannot be expressed by ModelEntry. Missing
//! source attribution returns None instead of inventing an id.
use super::contract::message::CompactionMessage;
use cortexkit_role_llm_runner::read::{EntrySource, ModelEntry};
use serde_json::{json, Value};
use std::{collections::HashMap, io::Write, os::unix::fs::OpenOptionsExt, path::PathBuf};
use thalamus_runner_core::compaction::{Edit, Plan};

/// The file, in the crash directory, that holds one JSON line per recorded step.
pub(crate) const MODEL_INPUTS_FILE: &str = "runner-model-inputs.jsonl";

/// Record a canonical renderer plan, including steps with no head or edits.
pub(crate) fn record_step(
    session_ref: &str,
    entries: &[(u64, Value)],
    plan: &Plan,
    initial: Option<&CompactionMessage>,
) {
    if let Some(entries) = model_entries(entries, plan, initial) {
        record(session_ref, &entries);
    }
}

/// The model-view entries of one step: `entries` with `plan`'s part edits applied,
/// and each replacement range's messages sourced from `initial`. `None` when a
/// replacement has no CompactionMessage to name.
pub(crate) fn model_entries(
    entries: &[(u64, Value)],
    plan: &Plan,
    initial: Option<&CompactionMessage>,
) -> Option<Vec<ModelEntry>> {
    let mut replacements: Vec<(u64, u64, &str)> = Vec::new();
    let mut part_edits: HashMap<(&str, &str), Vec<&Edit>> = HashMap::new();
    for edit in &plan.edits {
        match edit {
            Edit::ReplaceRange { from, to, bytes } => replacements.push((*from, *to, bytes)),
            Edit::PrependTag { mid, part, .. }
            | Edit::RemovePart { mid, part }
            | Edit::ReplaceText { mid, part, .. }
            | Edit::ReplacePart { mid, part, .. } => {
                part_edits.entry((mid, part)).or_default().push(edit)
            }
        }
    }
    replacements.sort_by_key(|(from, to, _)| (*from, *to));
    let replaced = |from: u64, to: u64, bytes: &str| -> Option<Vec<ModelEntry>> {
        let initial = initial?;
        let messages: Vec<Value> = serde_json::from_str(bytes).ok()?;
        Some(
            messages
                .into_iter()
                .map(|message| {
                    ModelEntry::new(
                        EntrySource::Replacement {
                            compaction_id: initial.compaction_id.clone(),
                            version: initial.version,
                            from_ordinal: from,
                            to_ordinal: to,
                        },
                        message,
                    )
                })
                .collect(),
        )
    };
    let mut out = Vec::new();
    let end = entries.len() as u64;
    for ordinal in 0..=end {
        for (from, to, bytes) in replacements.iter().filter(|(from, _, _)| *from == ordinal) {
            out.extend(replaced(*from, *to, bytes)?);
        }
        let Some((_, message)) = entries.get(ordinal as usize) else {
            continue;
        };
        if replacements
            .iter()
            .any(|(from, to, _)| *from <= ordinal && ordinal < *to)
        {
            continue;
        }
        let mid = message["info"]["id"].as_str()?;
        out.push(ModelEntry::new(
            EntrySource::Message {
                ordinal,
                mid: mid.to_owned(),
            },
            edited(message, mid, &part_edits),
        ));
    }
    Some(out)
}

/// `message` with the plan's edits to its parts applied, as the shim applies them.
fn edited(message: &Value, mid: &str, edits: &HashMap<(&str, &str), Vec<&Edit>>) -> Value {
    let mut message = message.clone();
    let Some(parts) = message["parts"].as_array_mut() else {
        return message;
    };
    let mut kept = Vec::with_capacity(parts.len());
    for (index, mut part) in parts.drain(..).enumerate() {
        let key = index.to_string();
        let mut removed = false;
        for edit in edits.get(&(mid, key.as_str())).into_iter().flatten() {
            let field = if part["type"] == "tool" {
                "/state/output"
            } else {
                "/text"
            };
            match edit {
                Edit::PrependTag { text, .. } => {
                    if let Some(Value::String(current)) = part.pointer_mut(field) {
                        current.insert_str(0, text);
                    }
                }
                Edit::ReplaceText { text, .. } => {
                    if let Some(slot) = part.pointer_mut(field) {
                        *slot = json!(text);
                    }
                }
                Edit::ReplacePart { bytes, .. } => {
                    if let Ok(value) = serde_json::from_str(bytes) {
                        part = value;
                    }
                }
                Edit::RemovePart { .. } => removed = true,
                Edit::ReplaceRange { .. } => {}
            }
        }
        if !removed {
            kept.push(part);
        }
    }
    *parts = kept;
    message
}

/// Append one step's entries for `session_ref` to the crash directory's record.
/// Does nothing unless the directory is set and owner-only.
pub(crate) fn record(session_ref: &str, entries: &[ModelEntry]) {
    let Some(dir) = std::env::var_os(crate::runner::crash_hook::CRASH_DIR_ENV).map(PathBuf::from)
    else {
        return;
    };
    if !crate::runner::crash_hook::owner_only(&dir) {
        return;
    }
    let line = json!({"session_ref": session_ref, "entries": entries}).to_string();
    if let Ok(mut file) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .mode(0o600)
        .open(dir.join(MODEL_INPUTS_FILE))
    {
        let _ = writeln!(file, "{line}");
    }
}

/// Bind the shim's rendered window to durable native identities after ingestion.
/// A captured window may arrive before its messages have durable ordinals. Keep
/// it pending until a later ingestion batch assigns those ordinals, rather than
/// inventing source identities from a provider's wire request.
pub(crate) fn record_window_inputs<'a>(
    session_ref: &str,
    inputs: impl Iterator<Item = &'a Value>,
    mut ordinal: impl FnMut(&str) -> Option<u64>,
) {
    use std::collections::{BTreeMap, HashSet};
    use std::sync::{Mutex, OnceLock};
    let Some(dir) = std::env::var_os(crate::runner::crash_hook::CRASH_DIR_ENV).map(PathBuf::from)
    else {
        return;
    };
    if !crate::runner::crash_hook::owner_only(&dir) {
        return;
    }
    #[derive(Default)]
    struct Traces {
        pending: BTreeMap<(PathBuf, String, String), Value>,
        recorded: HashSet<(PathBuf, String, String)>,
    }
    static TRACES: OnceLock<Mutex<Traces>> = OnceLock::new();
    let mut traces = TRACES.get_or_init(Default::default).lock().unwrap();
    for input in inputs {
        if let Some(id) = input["id"].as_str() {
            let key = (dir.clone(), session_ref.to_owned(), id.to_owned());
            if !traces.recorded.contains(&key) {
                traces.pending.entry(key).or_insert_with(|| input.clone());
            }
        }
    }
    let mut ready = Vec::new();
    for (key, input) in &traces.pending {
        if key.0 != dir || key.1 != session_ref {
            continue;
        }
        let Some(messages) = input["messages"].as_array() else {
            continue;
        };
        let entries: Option<Vec<ModelEntry>> = messages
            .iter()
            .map(|message| {
                let mid = message["info"]["id"].as_str()?;
                Some(ModelEntry::new(
                    EntrySource::Message {
                        ordinal: ordinal(mid)?,
                        mid: mid.into(),
                    },
                    message.clone(),
                ))
            })
            .collect();
        if let Some(entries) = entries {
            record(session_ref, &entries);
            ready.push(key.clone());
        }
    }
    for key in ready {
        traces.pending.remove(&key);
        traces.recorded.insert(key);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compaction::contract::message::Range;

    #[test]
    fn a_step_records_the_head_then_each_entry_as_the_shim_renders_it() {
        let head = json!([{"info": {"role": "user"}, "parts": [{"type": "text", "text": "head"}]}]);
        let initial = CompactionMessage::new("c1", 3, Range::new(0, 0), vec![head[0].clone()]);
        let entries = vec![
            (
                0,
                json!({"info": {"id": "m0", "role": "user"}, "parts": [{"type": "text", "text": "hello"}]}),
            ),
            (
                1,
                json!({"info": {"id": "m1", "role": "assistant"}, "parts": [{"type": "tool", "state": {"output": "out"}}, {"type": "text", "text": "gone"}]}),
            ),
        ];
        let mut plan = Plan::default();
        plan.edits.push(Edit::ReplaceRange {
            from: 0,
            to: 0,
            bytes: head.to_string(),
        });
        plan.edits.push(Edit::PrependTag {
            mid: "m0".into(),
            part: "0".into(),
            text: "§1§ ".into(),
        });
        plan.edits.push(Edit::PrependTag {
            mid: "m1".into(),
            part: "0".into(),
            text: "§2§ ".into(),
        });
        plan.edits.push(Edit::RemovePart {
            mid: "m1".into(),
            part: "1".into(),
        });
        let got = model_entries(&entries, &plan, Some(&initial)).unwrap();
        assert_eq!(got.len(), 3);
        assert_eq!(
            got[0].source,
            EntrySource::Replacement {
                compaction_id: "c1".into(),
                version: 3,
                from_ordinal: 0,
                to_ordinal: 0
            }
        );
        assert_eq!(
            got[1].source,
            EntrySource::Message {
                ordinal: 0,
                mid: "m0".into()
            }
        );
        assert_eq!(got[1].message["parts"][0]["text"], "§1§ hello");
        assert_eq!(got[2].message["parts"][0]["state"]["output"], "§2§ out");
        assert_eq!(got[2].message["parts"].as_array().unwrap().len(), 1);
        // A replacement with no CompactionMessage to name is not recorded.
        assert!(model_entries(&entries, &plan, None).is_none());
    }
}
