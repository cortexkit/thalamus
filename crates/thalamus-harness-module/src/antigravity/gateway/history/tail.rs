//! A long conversation reaches the planner as a suffix. Work back from the journal
//! tip, then let the ordinary forward matcher verify every item against its step.
use super::{is_notice, is_results, pair, parts, passes_over, Known, Pairing, Step};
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
    read_pages(slots, |before| journal.sent_before(before, -1))
}

fn read_pages(
    slots: usize,
    mut page: impl FnMut(i64) -> Result<Vec<history::Sent>, String>,
) -> Result<Vec<Step>, String> {
    let mut before = i64::MAX;
    let mut steps = Vec::new();
    let mut count = 0;
    // Include the predecessor so a real prompt saying Continue wins over padding.
    // Bound even a journal filled with steps that never enter a model request.
    while count <= slots && steps.len() < slots.saturating_mul(2) + history::PAGE {
        let rows = page(before)?;
        let full = rows.len() == history::PAGE;
        for step in rows.into_iter().map(Step::from) {
            before = step.idx;
            count += usize::from(sent(&step) && !history::thrown_away(&step.body));
            steps.push(step);
        }
        if !full {
            break;
        }
    }
    steps.reverse();
    Ok(steps)
}

#[test]
fn answer_check_reads_as_many_steps_in_short_and_long_chats() {
    // Both histories have the same number of unread steps at their tail.
    let read = |size| {
        let items = vec![serde_json::json!({"role":"user","parts":[{"text":"question"}]}); size];
        let suffix = super::answer_check_suffix(&items);
        let mut read = 0;
        // The journal can also hold steps that are not model request items.
        let stored = (size as i64) * 10;
        let steps = read_pages(slots(suffix), |before| {
            let end = before.min(stored);
            let start = (end - history::PAGE as i64).max(0);
            read += end - start;
            Ok((start..end)
                .rev()
                .map(|idx| history::Sent {
                    idx,
                    body: serde_json::json!({"id":idx.to_string(),"kind":"prompt"}),
                    pictures: Vec::new(),
                })
                .collect())
        })
        .unwrap();
        assert_eq!(steps.len(), read as usize);
        read
    };
    let short = read(20);
    assert!(short > 0);
    assert_eq!(short, read(20_000));
}

/// The agent may already be writing the reply to the current request.
/// Its in-progress reply is not a request item, and neither is a reply it threw away. A
/// resume notice is a request item but not a stored prompt. Verify its shape in both
/// directions.
fn bounds(items: &[Value], steps: &[Step], cut: i64) -> Option<(usize, bool, i64)> {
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
    let last = items.last()?;
    while stored.next_if(|(_, s)| passes_over(last, s)).is_some() {}
    let (_, newest) = stored.peek().copied()?;
    let mut start = steps.len();
    let mut padding = false;
    for (pos, item) in items.iter().enumerate().rev() {
        while stored.next_if(|(_, s)| passes_over(item, s)).is_some() {}
        if is_notice(item)
            && !stored.peek().is_some_and(|(_, s)| {
                s.body["kind"] == "prompt" && super::paired_parts(item, "prompt", s).is_ok()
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
            let (at, _) = stored.next()?;
            start = at;
        }
    }
    (start < steps.len()).then_some((start, padding, newest.idx))
}

/// A later user prompt can quote the agent's entire `<CONTEXT_SUMMARY>` item.
/// Compare the first item only with the stored step that `bounds` pairs it with.
pub(super) fn literal_first(items: &[Value], steps: &[Step], cut: i64) -> bool {
    bounds(items, steps, cut).is_some_and(|(start, padding, _)| {
        !padding
            && steps[start].body["kind"] == "prompt"
            && steps[start].body["parts"] == items[0]["parts"]
    })
}

/// What each of `items` is, when they end at the newest stored step. It doesn't matter what the
/// agent left out before them.
pub(super) fn align_newest(items: &[Value], steps: &[Step]) -> Result<Option<Vec<Known>>, String> {
    let Some((start, padding, newest)) = bounds(items, steps, i64::MAX) else {
        return Ok(None);
    };
    let Some(mut found) = pair(&items[usize::from(padding)..], &steps[start..])? else {
        return Ok(None);
    };
    if found.known.iter().rev().find_map(Known::last_idx) != Some(newest) {
        return Ok(None);
    }
    if padding {
        found.known.insert(0, Known::Padding);
    }
    Ok(Some(found.known))
}

pub(super) fn align(items: &[Value], steps: &[Step], cut: i64) -> Result<Option<Pairing>, String> {
    let Some((start, padding, newest)) = bounds(items, steps, cut) else {
        return Ok(None);
    };
    // Between the cut and the first item only steps may stand that the agent never sends.
    // The ones a restart left behind aren't in `steps`: when `steps` reach back to the cut,
    // a gap can only be such steps.
    let between = steps[..start].iter().filter(|s| s.idx > cut);
    let reaches_cut = steps[0].idx <= cut;
    let gap = usize::try_from(steps[start].idx - cut - 1).unwrap_or(0);
    if between
        .clone()
        .any(|s| sent(s) && !history::thrown_away(&s.body))
        || (!reaches_cut && gap > between.clone().count())
    {
        return Err("the agent left out steps after the applied cut".into());
    }
    let Some(mut found) = pair(&items[usize::from(padding)..], &steps[start..])? else {
        return Ok(None);
    };
    if found.known.iter().rev().find_map(Known::last_idx) != Some(newest) {
        return Err("the request does not end at the newest stored step".into());
    }
    // A view that cuts right before a reply the agent threw away keeps that reply. The request
    // carries it as little as the ones further on.
    found.unsent.extend(between.map(|step| step.mid()));
    if padding {
        found.known.insert(0, Known::Padding);
    }
    Ok(Some(found))
}
