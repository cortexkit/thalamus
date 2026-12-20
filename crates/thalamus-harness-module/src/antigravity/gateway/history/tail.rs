//! A long conversation reaches the planner as a suffix. Work back from the journal
//! tip, then let the ordinary forward matcher verify every item against its step.
use super::{is_notice, is_results, pair, parts, Known, Pairing, Step};
use crate::antigravity::history::{self, Journal};
use serde_json::Value;

pub(super) fn digest(items: &[Value]) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    let mut hash = Sha256::new();
    serde_json::to_writer(&mut hash, items).expect("JSON values serialize");
    hash.finalize().into()
}

fn sent(step: &Step) -> bool {
    matches!(
        step.body["kind"].as_str(),
        Some("prompt" | "model" | "tool")
    )
}

/// A single request item may contain several separate tool steps.
pub(super) fn slots(items: &[Value]) -> usize {
    items
        .iter()
        .map(|item| {
            if is_results(item) {
                parts(item).len()
            } else {
                1
            }
        })
        .sum()
}

pub(in crate::antigravity) fn read(journal: &Journal, slots: usize) -> Result<Vec<Step>, String> {
    let mut before = i64::MAX;
    let mut steps = Vec::new();
    let mut count = 0;
    // Include the predecessor so a real prompt saying Continue wins over padding.
    // Bound even a journal filled with steps that never enter a model request.
    while count <= slots && steps.len() < slots.saturating_mul(2) + history::PAGE {
        let rows = journal.before(before, -1)?;
        let full = rows.len() == history::PAGE;
        for (idx, body) in rows {
            before = idx;
            let step = Step { idx, body };
            count += usize::from(sent(&step));
            steps.push(step);
        }
        if !full {
            break;
        }
    }
    steps.reverse();
    Ok(steps)
}

/// The agent may already be writing the reply to the current request.
/// Its in-progress reply is not a request item. A resume notice is a request item
/// but not a stored prompt. Verify its shape in both directions.
pub(super) fn align(items: &[Value], steps: &[Step], cut: i64) -> Result<Option<Pairing>, String> {
    let mut stored = steps
        .iter()
        .enumerate()
        .rev()
        .filter(|(_, s)| sent(s))
        .peekable();
    if stored
        .peek()
        .is_some_and(|(_, s)| s.body["kind"] == "model" && !history::written(&s.body))
    {
        stored.next();
    }
    let Some((_, newest)) = stored.peek().copied() else {
        return Ok(None);
    };
    let mut start = steps.len();
    let mut padding = false;
    for (pos, item) in items.iter().enumerate().rev() {
        if is_notice(item)
            && !stored.peek().is_some_and(|(_, s)| {
                s.body["kind"] == "prompt" && super::paired_parts(item, "prompt", &s.body).is_ok()
            })
        {
            continue;
        }
        // On a clipped request starting with a model step the agent inserts a
        // bare user "Continue". Never classify it by text alone: its predecessor
        // must be a non-prompt already covered by the applied cut.
        if pos == 0
            && items.get(1).is_some_and(|next| next["role"] == "model")
            && item == &serde_json::json!({"role":"user","parts":[{"text":"Continue"}]})
            && stored
                .peek()
                .is_some_and(|(_, s)| s.idx <= cut && s.body["kind"] != "prompt")
        {
            padding = true;
            continue;
        }
        let width = if is_results(item) {
            parts(item).len()
        } else {
            1
        };
        for _ in 0..width {
            let Some((at, _)) = stored.next() else {
                return Ok(None);
            };
            start = at;
        }
    }
    let Some(first) = steps.get(start) else {
        return Ok(None);
    };
    if first.idx > cut + 1 {
        return Err("the agent left out steps after the applied cut".into());
    }
    let Some(mut found) = pair(&items[usize::from(padding)..], &steps[start..])? else {
        return Ok(None);
    };
    if found.known.iter().rev().find_map(Known::last_idx) != Some(newest.idx) {
        return Err("the request does not end at the newest stored step".into());
    }
    if padding {
        found.known.insert(0, Known::Padding);
    }
    Ok(Some(found))
}
