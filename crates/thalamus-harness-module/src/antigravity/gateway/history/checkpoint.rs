//! A native checkpoint replaces the beginning of every later planner request.
//! The checkpoint's own step holds our answer. Only that step and the journal
//! it names can authorize removing the wrapper. Its prose is never model input.
use super::{parts, tail, Step};
use crate::antigravity::history::{self, Journal};
use serde_json::{json, Value};
use std::collections::HashSet;

const PREFIX: &str = "Thalamus keeps the conversation in its own view. [ck-view:";

fn marker(reference: &str, idx: i64, anchor: &Value) -> Result<String, String> {
    let digest = anchor["stepDigest"]
        .as_str()
        .ok_or("missing checkpoint anchor digest")?;
    Ok(format!("{PREFIX}{reference}:{idx}:{digest}]"))
}

/// A literal prompt is a planner request, even if it matches the checkpoint heading.
pub(super) fn answer(
    reference: &str,
    body: &Value,
    steps: &[Step],
) -> Result<Option<String>, String> {
    let last = steps.last().ok_or("the checkpoint has no anchor")?;
    let items = body["contents"]
        .as_array()
        .ok_or("the checkpoint has no items")?;
    let Some(text) = items
        .last()
        .and_then(|i| parts(i).last())
        .and_then(|p| p["text"].as_str())
    else {
        return Ok(None);
    };
    if items.len() < 2
        || steps
            .iter()
            .rev()
            .find(|s| s.body["kind"] == "prompt")
            .is_some_and(|s| parts(&s.body).iter().any(|p| p["text"] == text))
    {
        return Ok(None);
    }
    if !history::written(&last.body) {
        return Err("the checkpoint anchor is unfinished".into());
    }
    marker(reference, last.idx, &last.body).map(Some)
}

/// The step the marker in `text` names: the last one before the checkpoint.
fn anchor_index(reference: &str, text: &str) -> Result<i64, String> {
    let prefix = format!("{PREFIX}{reference}:");
    let (_, suffix) = text
        .rsplit_once(&prefix)
        .ok_or("the host summary has no marker for this session")?;
    let idx = suffix
        .split_once(':')
        .and_then(|(idx, _)| idx.parse::<i64>().ok())
        .filter(|idx| *idx >= 0 && *idx < i64::MAX - 1)
        .ok_or("the checkpoint index is invalid")?;
    Ok(idx)
}

/// Read only the interval between this view's cut, or the start of a chat without one, and
/// the verified checkpoint.
/// Reconstruct model-shaped items, not final results: the normal renderer still
/// applies the current view's inserts, drops, replacements and numbering once.
pub(in crate::antigravity) fn restore(
    reference: &str,
    journal: &Journal,
    items: &mut Vec<Value>,
    cut: Option<i64>,
    mut verify: impl FnMut(&[(i64, Value)]) -> Result<(), String>,
) -> Result<(), String> {
    let first = items.first().ok_or("missing checkpoint wrapper")?;
    let text = parts(first)
        .first()
        .and_then(|p| p["text"].as_str())
        .ok_or("missing checkpoint text")?;
    if first["role"] != "user"
        || parts(first).len() != 1
        || !text.starts_with("<CONTEXT_SUMMARY>")
        || !text.ends_with("</CONTEXT_SUMMARY>")
    {
        return Err("invalid checkpoint wrapper".into());
    }
    let suffix = tail::read(journal, tail::slots(items))?;
    if tail::literal_first(items, &suffix, cut.unwrap_or(-1)) {
        return Ok(());
    }
    let anchored = anchor_index(reference, text)?;
    let anchor = journal
        .point(anchored)?
        .ok_or("missing checkpoint anchor")?;
    let proof = marker(reference, anchored, &anchor)?;
    // The step after the anchor, or after what a restart left behind there.
    let (checkpoint, saved) = journal
        .page(anchored)?
        .into_iter()
        .next()
        .ok_or("missing checkpoint step")?;
    if !journal.all_left_out_between(anchored, checkpoint)? {
        return Err("missing checkpoint step".into());
    }
    verify(&[(anchored, anchor), (checkpoint, saved.clone())])?;
    if saved["kind"] != "checkpoint"
        || !history::written(&saved)
        || saved["parts"][0]["text"] != proof
        || !text.contains(&proof)
    {
        return Err("checkpoint marker does not match the stored step".into());
    }
    let mut before = Vec::new();
    // The agent can write a checkpoint before the session has any cut. Its request then
    // carries every message, so all of them go back.
    let mut after = cut.unwrap_or(-1);
    while after < anchored {
        let page = journal.sent_page(after)?;
        let pictured: HashSet<i64> = page
            .iter()
            .filter(|step| !step.pictures.is_empty())
            .map(|step| step.idx)
            .collect();
        let mut rows: Vec<_> = page.into_iter().map(|step| (step.idx, step.body)).collect();
        rows.retain(|(idx, _)| *idx < checkpoint);
        if rows.is_empty() {
            return Err("checkpoint history is incomplete".into());
        }
        verify(&rows)?;
        for (idx, mut body) in rows {
            if !history::written(&body) || !journal.all_left_out_between(after, idx)? {
                return Err("checkpoint history has a gap or unfinished step".into());
            }
            after = idx;
            if pictured.contains(&idx) {
                journal.add_sent_pictures(idx, &mut body)?;
            }
            append(&mut before, body)?;
        }
    }
    before.extend(items.drain(1..));
    if before.is_empty() {
        return Err("no message survives the checkpoint".into());
    }
    *items = before;
    Ok(())
}

#[cfg(test)]
mod tests;

/// What the agent answers in its requests for a call that ended with its stopped turn.
const STOPPED_CALL: &str = "Tool execution was canceled";

fn append(items: &mut Vec<Value>, mut body: Value) -> Result<(), String> {
    if history::thrown_away(&body) {
        return Ok(());
    }
    let answered_nothing = crate::neutral::antigravity::answered_nothing(&body).is_some();
    let mut content = body["parts"].take();
    let parts = content.as_array_mut().ok_or("stored step has no parts")?;
    match body["kind"].as_str() {
        Some("prompt" | "model") => {
            for part in parts {
                if let Some(call) = part.get_mut("functionCall").and_then(Value::as_object_mut) {
                    call.remove("id");
                }
            }
            items.push(json!({"role":body["role"],"parts":content}));
        }
        Some("tool") => {
            // A call that ended with its stopped turn is stored without a result, and so is one
            // whose tool answered nothing.
            let unanswered = parts.is_empty();
            let mut result = if answered_nothing {
                json!({"functionResponse":{"name":body["toolName"], "response":{"output":""}}})
            } else if unanswered {
                json!({"functionResponse":{
                    "name":body["toolName"], "response":{"error":STOPPED_CALL}}})
            } else {
                parts
                    .pop()
                    .filter(|_| parts.is_empty())
                    .ok_or("invalid stored tool response")?
            };
            let response = result
                .get_mut("functionResponse")
                .and_then(Value::as_object_mut)
                .ok_or("missing stored response")?;
            response.remove("id");
            if items.last().is_some_and(super::is_results) {
                items.last_mut().unwrap()["parts"]
                    .as_array_mut()
                    .unwrap()
                    .push(result);
            } else {
                items.push(json!({"role":"user","parts":[result]}));
            }
        }
        Some("checkpoint" | "other") => {}
        _ => return Err("unrecognized journal step at checkpoint".into()),
    }
    Ok(())
}
