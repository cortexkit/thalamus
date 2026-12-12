//! Which stored assistant items OpenCode 2.4.2 never replays from a cut reply.

use serde_json::Value;

/// Whether the host's replay rule for a cut reply applies. Streaming rows also
/// satisfy this predicate; callers must establish finality separately.
pub(crate) fn cut(row: &Value) -> bool {
    row["type"] == "assistant" && (!row["error"].is_null() || row["finish"].is_null())
}

/// Whether a cut reply is final without anything stored after it. OpenCode 2.4.3 sets
/// an assistant message's `error` only when the step fails, after every call in it has
/// ended, and writes nothing to that message afterwards: a retry or continuation goes
/// into a new message. A call still streaming or running means the step hasn't failed
/// yet, or the message was abandoned and OpenCode closes the call at the next turn, so
/// the row can still change.
pub(crate) fn failed_and_settled(row: &Value) -> bool {
    row["type"] == "assistant"
        && !row["error"].is_null()
        && super::array(&row["content"]).iter().all(|item| {
            item["type"] != "tool"
                || matches!(
                    item["state"]["status"].as_str(),
                    Some("completed" | "error")
                )
        })
}

/// A later row proves that the cut reply is history, not the current streaming reply.
pub(crate) fn settled_cut(row: &Value, has_later_row: bool) -> bool {
    cut(row) && (has_later_row || failed_and_settled(row))
}

/// One decision per stored item, in content order. IDs in the neutral entry
/// are positions in this array, even when an empty text item isn't mapped.
pub(crate) fn replay_omissions(row: &Value) -> Vec<bool> {
    let items = super::array(&row["content"]);
    if !cut(row) {
        return vec![false; items.len()];
    }
    let end = if !row["error"].is_null() && row["error"]["type"] != "aborted" {
        // Only a locally executed call anchors the prefix of a failed reply.
        items
            .iter()
            .rposition(|item| item["type"] == "tool" && item["executed"] != true && ran(item))
            .map_or(0, |index| index + 1)
    } else {
        items.len()
    };
    let mut omitted = vec![true; items.len()];
    let mut keeps_reasoning = false;
    for (index, item) in items[..end].iter().enumerate().rev() {
        let keep = match item["type"].as_str() {
            Some("tool") => {
                let state = &item["state"];
                let keep = ran(item)
                    || (state["status"] == "error"
                        && state["error"]["type"]
                            .as_str()
                            .is_some_and(|kind| kind.starts_with("tool.input")));
                keeps_reasoning |= keep;
                keep
            }
            Some("text") => {
                let keep = !item["text"]
                    .as_str()
                    .unwrap_or_default()
                    .chars()
                    .all(js_space);
                keeps_reasoning |= keep;
                keep
            }
            Some("reasoning") => keeps_reasoning,
            _ => true,
        };
        omitted[index] = !keep;
    }
    omitted
}

pub(crate) fn ran(item: &Value) -> bool {
    !item["time"]["ran"].is_null() || item["state"]["status"] == "completed"
}

// JavaScript's trim includes the byte-order mark and excludes U+0085.
fn js_space(ch: char) -> bool {
    (ch.is_whitespace() && ch != '\u{0085}') || ch == '\u{feff}'
}

#[cfg(test)]
mod tests;
