use serde_json::{json, Value};
use thalamus_harness::ledger::delivery_text_sha256;

/// A private-use mark that keeps a prompt from being read as a host command.
pub const MARK: char = '\u{E000}';

/// Take the one [`MARK`] placed before a command-like prompt off `entry`, a Pi journal entry: a user
/// message's first text (its string content, or its first text part) loses a mark at its
/// start. Every other entry, and every other text, is left as it is. Answers whether the
/// entry changed.
pub fn unmark_entry(entry: &mut Value) -> bool {
    if entry["type"] != "message" || entry["message"]["role"] != "user" {
        return false;
    }
    let text = match entry["message"].get_mut("content") {
        Some(Value::String(text)) => text,
        Some(Value::Array(parts)) => match parts
            .iter_mut()
            .find(|part| part["type"] == "text")
            .and_then(|part| part.get_mut("text"))
        {
            Some(Value::String(text)) => text,
            _ => return false,
        },
        _ => return false,
    };
    if !text.starts_with(MARK) {
        return false;
    }
    text.replace_range(..MARK.len_utf8(), "");
    true
}

/// Whether a user message Pi stored (or lists in its queue) with text `stored` is the
/// message it was given as `given`. For a prompt that carries images, Pi stores its text
/// followed by a blank line and one note per image it converted, resized or left out, each
/// on a line of its own (`[Image: original WxH, displayed at ...]`, `[Image converted from
/// ...]`, `[Image omitted: ...]`; `AgentSession._normalizePromptImages` in
/// pi-coding-agent 1.6.0, for prompts and for queued messages alike).
pub fn stored_as(stored: &str, given: &str) -> bool {
    stored == given
        || stored
            .strip_prefix(given)
            .and_then(|rest| rest.strip_prefix("\n\n"))
            .is_some_and(|notes| {
                !notes.is_empty()
                    && notes
                        .split('\n')
                        .all(|line| line.starts_with("[Image") && line.ends_with(']'))
            })
}

/// A Pi user message as its sender wrote it. For a prompt with images, Pi stores its text
/// followed by a blank line and one note per image it converted, resized or left out
/// ([`stored_as`]). Those notes tell the model how the image it sees maps to the
/// original; they aren't the person's words, so a read shows the message without them.
/// `sent` answers the digest ([`delivery_text_sha256`]) of the text of the delivery that wrote
/// the message, which tells where the sender's words end: a sender's own last paragraph can look
/// like a note, and only what Pi added after the sent text is taken off. The digest is enough,
/// and it is all that is kept: a landed delivery's text is erased within seconds. A message
/// whose delivery can't be found is shown as stored. `None` when the entry has nothing to take
/// off.
pub fn without_image_notes(entry: &Value, sent: impl FnOnce() -> Option<String>) -> Option<Value> {
    if entry["type"] != "message" || entry["message"]["role"] != "user" {
        return None;
    }
    let blocks = entry["message"]["content"].as_array()?;
    if !blocks.iter().any(|block| block["type"] == "image") {
        return None;
    }
    let sent = sent()?;
    let mut out = entry.clone();
    for block in out["message"]["content"].as_array_mut()? {
        if block["type"] != "text" {
            continue;
        }
        let Some(text) = block["text"].as_str() else {
            continue;
        };
        // Pi's notes are one paragraph, the last.
        let Some((words, _)) = text.rsplit_once("\n\n") else {
            continue;
        };
        if stored_as(text, words) && delivery_text_sha256(words) == sent {
            block["text"] = json!(words);
            return Some(out);
        }
    }
    None
}

/// Take the empty text blocks of `entry`, a Pi user message holding an image, out of
/// `served`, the form of it a read serves, whose content still has a block for each of
/// `entry`'s. Pi starts every prompt's content with a text block, so photos sent without
/// words carry an empty one, which is nobody's words. The extension keeps it out of the
/// journal (`head/input.ts`); this covers a message stored by an extension that didn't, and
/// one whose text was nothing but Pi's own image notes ([`without_image_notes`]). Answers
/// whether anything was taken out.
pub fn drop_empty_text(entry: &Value, served: &mut Value) -> bool {
    if !holds_empty_text(entry) {
        return false;
    }
    let Some(blocks) = entry["message"]["content"].as_array() else {
        return false;
    };
    let Some(shown) = served["message"]["content"].as_array_mut() else {
        return false;
    };
    if shown.len() != blocks.len() {
        return false;
    }
    let mut blocks = blocks.iter();
    shown.retain(|_| !blocks.next().is_some_and(is_empty_text));
    true
}

/// Whether `entry` is a Pi user message with an image and an empty text block.
pub fn holds_empty_text(entry: &Value) -> bool {
    entry["type"] == "message"
        && entry["message"]["role"] == "user"
        && entry["message"]["content"]
            .as_array()
            .is_some_and(|blocks| {
                blocks.iter().any(|block| block["type"] == "image")
                    && blocks.iter().any(is_empty_text)
            })
}

fn is_empty_text(block: &Value) -> bool {
    block["type"] == "text" && block["text"] == ""
}

pub fn tool_position(
    mid: &str,
    call: &str,
    row: &Value,
) -> Option<crate::runner::host::ToolPosition> {
    use crate::runner::{
        call_identity::pi_calls,
        host::{ModelToolCall, ToolPosition},
    };

    if row["message"]["role"] != "assistant" {
        return None;
    }
    ToolPosition::find(
        mid,
        call,
        pi_calls(row)
            .map(|block| ModelToolCall {
                id: block["id"].as_str().unwrap_or_default().to_owned(),
                name: block["name"].as_str().unwrap_or_default().to_owned(),
                arguments: block["arguments"].clone(),
                refused: false,
            })
            .collect(),
    )
}

pub fn empty_abort(entry: &Value) -> bool {
    let message = &entry["message"];
    message["role"] == "assistant"
        && message["stopReason"] == "aborted"
        && message["content"].as_array().is_some_and(Vec::is_empty)
}
