//! Recognising the harness's own conversation-compaction request.
//!
//! The harness periodically asks the provider to summarise a conversation so it can
//! replace its local history with that summary. That request travels the same endpoint
//! as an ordinary turn and carries the same conversation, but it is not a turn: nobody
//! said anything, and the reply is consumed by the harness rather than shown to anyone.
//!
//! Treating it as a turn corrupts durable state twice over. The prompt rides as an extra
//! block on the last message, so that message's identity changes and its stable id is
//! reissued; and rewriting the request means the summary gets built from our projection
//! of the conversation instead of the harness's own history. Both are silent.
//!
//! So recognition is required simply to leave the request alone, whether or not anything
//! is ever done with it beyond that.
//!
//! # Matching
//!
//! There is no marker to match. The compact identifier the harness uses internally never
//! reaches the request: not a header, not a metadata field, nothing in the body
//! distinguishes it. What remains is the instruction text itself, so that is what this
//! matches, with two consequences worth stating plainly.
//!
//! The text can change when the harness changes. A miss costs one ordinary compaction and
//! the state perturbation described above; a false positive would treat a person's actual
//! question as a compaction request. Those are not comparable, so matching is deliberately
//! narrow and anything unrecognised is simply a turn.
//!
//! The instruction is also not the whole message and not its first part. It is appended
//! after whatever the last message already contained, so anything that inspects only the
//! first part of the message will never match a real request.

use serde_json::Value;

/// Opening of the harness's compaction instruction.
///
/// Matched from the start of a text part rather than searched for anywhere, so that a
/// conversation which happens to quote it — a discussion of this very mechanism, for
/// instance — is not mistaken for a compaction request.
const COMPACT_PROMPT_PREFIX: &str = "CRITICAL: Respond with TEXT ONLY. Do NOT call any tools.";

/// Closing reminder of the same instruction.
///
/// Required in addition to the opening because the two bracket the entire instruction:
/// a message that opens this way but never closes it is not the request we mean, and
/// requiring both makes an accidental match substantially less likely than either alone.
const COMPACT_PROMPT_TRAILER: &str = "REMINDER: Do NOT call any tools.";

/// Whether this request is the harness asking for a summary of its own conversation.
///
/// Answers `false` for anything it does not positively recognise, including malformed
/// bodies, so an unfamiliar shape is treated as an ordinary turn rather than as a
/// compaction request.
pub fn is_compaction_request(body: &Value) -> bool {
    let Some(messages) = body
        .as_object()
        .and_then(|body| body.get("messages"))
        .and_then(Value::as_array)
    else {
        return false;
    };

    let Some(last) = newest_authored_message(messages) else {
        return false;
    };

    match last.get("content") {
        // The instruction arrives as one part among several, so every text part is a
        // candidate. Checking only the first would miss every real request, since the
        // instruction follows the content the message already had.
        Some(Value::Array(parts)) => parts.iter().any(|part| {
            part.as_object()
                .filter(|part| part.get("type").and_then(Value::as_str) == Some("text"))
                .and_then(|part| part.get("text"))
                .and_then(Value::as_str)
                .is_some_and(is_compact_instruction)
        }),
        // A message whose content is plain text has nothing appended to it, but the shape
        // is legal and cheap to accept.
        Some(Value::String(text)) => is_compact_instruction(text),
        _ => false,
    }
}

/// The instruction text from a request already recognised as a summary request.
///
/// Two summary requests in the same conversation differ in this text and in how much
/// conversation preceded them, so it is the part worth naming a reply by.
pub fn compaction_prompt_bytes(body: &Value) -> Option<Vec<u8>> {
    let messages = body.as_object()?.get("messages")?.as_array()?;
    let content = newest_authored_message(messages)?.get("content")?;

    match content {
        Value::Array(parts) => parts.iter().find_map(|part| {
            part.as_object()
                .filter(|part| part.get("type").and_then(Value::as_str) == Some("text"))
                .and_then(|part| part.get("text"))
                .and_then(Value::as_str)
                .filter(|text| is_compact_instruction(text))
                .map(|text| text.as_bytes().to_vec())
        }),
        Value::String(text) if is_compact_instruction(text) => Some(text.as_bytes().to_vec()),
        _ => None,
    }
}

/// Return the source message array with only the recognized compaction addition
/// removed. Adjacent authored text, tool results, reasoning and later system
/// reminders remain in their original order and shape.
pub fn strip_compaction_addition(body: &Value) -> Option<Vec<Value>> {
    let messages = body.as_object()?.get("messages")?.as_array()?;
    let authored_index = messages
        .iter()
        .rposition(|message| message.get("role").and_then(Value::as_str) != Some("system"))?;
    let authored = messages.get(authored_index)?;
    if authored.get("role").and_then(Value::as_str) != Some("user") {
        return None;
    }

    let mut stripped = messages.clone();
    match authored.get("content")? {
        Value::String(text) if is_compact_instruction(text) => {
            stripped.remove(authored_index);
        }
        Value::Array(parts) => {
            let retained = parts
                .iter()
                .filter(|part| {
                    !part
                        .as_object()
                        .filter(|part| part.get("type").and_then(Value::as_str) == Some("text"))
                        .and_then(|part| part.get("text"))
                        .and_then(Value::as_str)
                        .is_some_and(is_compact_instruction)
                })
                .cloned()
                .collect::<Vec<_>>();
            if retained.len() == parts.len() {
                return None;
            }
            if retained.is_empty() {
                stripped.remove(authored_index);
            } else {
                stripped[authored_index]["content"] = Value::Array(retained);
            }
        }
        _ => return None,
    }
    Some(stripped)
}

/// Whether one piece of text is the compaction instruction.
fn is_compact_instruction(text: &str) -> bool {
    text.starts_with(COMPACT_PROMPT_PREFIX) && text.contains(COMPACT_PROMPT_TRAILER)
}

/// The newest message the conversation itself authored, ignoring any reminders the
/// harness appended after it.
///
/// The instruction is appended to whatever the conversation already ended with, so only
/// the newest authored message can carry it; finding the text earlier means the
/// conversation discussed it, which is not the same thing. But the harness also appends
/// its own system reminders after that message, listing available tools and skills, and
/// those arrive whenever their content changes rather than on any fixed turn. Reading
/// the array's final element therefore finds a reminder rather than the request on some
/// turns and not others, which is indistinguishable from the harness not having asked.
fn newest_authored_message(messages: &[Value]) -> Option<&Value> {
    let last = messages
        .iter()
        .rposition(|message| message.get("role").and_then(Value::as_str) != Some("system"))?;
    let message = messages.get(last)?;
    (message.get("role").and_then(Value::as_str) == Some("user")).then_some(message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// The instruction as the harness sends it, abbreviated in the middle.
    fn compact_instruction() -> String {
        format!("{COMPACT_PROMPT_PREFIX}\n\nYour task is to create a detailed summary of the conversation so far.\n\n{COMPACT_PROMPT_TRAILER}")
    }

    /// The exact shape observed on the wire: the instruction appended to a message that
    /// already held a tool result, leaving it the second part rather than the first.
    #[test]
    fn the_instruction_is_recognised_as_a_later_part_of_the_last_message() {
        let body = json!({
            "messages": [
                {"role": "user", "content": "read the file"},
                {"role": "assistant", "content": [{"type": "tool_use", "id": "t1", "name": "Read", "input": {}}]},
                {"role": "user", "content": [
                    {"type": "tool_result", "tool_use_id": "t1", "content": "file contents"},
                    {"type": "text", "text": compact_instruction()}
                ]}
            ]
        });
        assert!(
            is_compaction_request(&body),
            "the instruction is the second part of the message, which is where it always arrives"
        );
    }

    /// The harness appends its own reminders after the message it is asking about, so on
    /// some turns the request is not the array's final element. Reading the last element
    /// misses these, and a missed request is forwarded upstream and recorded as a turn:
    /// the exact corruption the bypass exists to prevent.
    #[test]
    fn the_instruction_is_recognised_behind_a_trailing_reminder() {
        let body = json!({
            "messages": [
                {"role": "user", "content": "summarise this"},
                {"role": "assistant", "content": [{"type": "text", "text": "a reply"}]},
                {"role": "user", "content": [
                    {"type": "text", "text": "the turn's own content"},
                    {"type": "text", "text": compact_instruction()}
                ]},
                {"role": "system", "content": "<system-reminder>\nAvailable agent types\n</system-reminder>"}
            ]
        });
        assert!(
            is_compaction_request(&body),
            "a reminder appended after the request must not hide it"
        );
        assert_eq!(
            compaction_prompt_bytes(&body),
            Some(compact_instruction().into_bytes()),
            "the reply is named by the instruction, so it must be found in the same place"
        );
    }

    /// Skipping trailing reminders must not reach back into earlier turns. A conversation
    /// that merely discussed the instruction is an ordinary turn, and answering it locally
    /// would replace a real answer with a canned summary.
    #[test]
    fn an_instruction_in_an_earlier_turn_is_not_a_request() {
        let body = json!({
            "messages": [
                {"role": "user", "content": [{"type": "text", "text": compact_instruction()}]},
                {"role": "assistant", "content": [{"type": "text", "text": "a summary"}]},
                {"role": "user", "content": "what did that mean?"},
                {"role": "system", "content": "<system-reminder>\nAvailable skills\n</system-reminder>"}
            ]
        });
        assert!(
            !is_compaction_request(&body),
            "only the newest authored message can carry the request"
        );
    }

    /// The same conversation one turn earlier, without the instruction, must read as an
    /// ordinary turn. Paired with the case above this is the distinction the whole module
    /// exists to draw.
    #[test]
    fn the_same_conversation_without_the_instruction_is_an_ordinary_turn() {
        let body = json!({
            "messages": [
                {"role": "user", "content": "read the file"},
                {"role": "assistant", "content": [{"type": "tool_use", "id": "t1", "name": "Read", "input": {}}]},
                {"role": "user", "content": [
                    {"type": "tool_result", "tool_use_id": "t1", "content": "file contents"}
                ]}
            ]
        });
        assert!(!is_compaction_request(&body));
    }

    /// A conversation that quotes the instruction is still a conversation.
    ///
    /// Someone discussing this mechanism will reproduce the text verbatim, and answering
    /// their question with a summary would be far worse than failing to recognise a real
    /// compaction request.
    #[test]
    fn quoting_the_instruction_in_conversation_does_not_match() {
        let quoted = format!(
            "Why does the harness send this?\n\n{}",
            compact_instruction()
        );
        let body = json!({
            "messages": [{"role": "user", "content": [{"type": "text", "text": quoted}]}]
        });
        assert!(
            !is_compaction_request(&body),
            "the instruction must begin the text, not merely appear in it"
        );
    }

    /// The instruction only counts on the message being sent now.
    #[test]
    fn the_instruction_earlier_in_the_conversation_does_not_match() {
        let body = json!({
            "messages": [
                {"role": "user", "content": [{"type": "text", "text": compact_instruction()}]},
                {"role": "assistant", "content": "Here is the summary."},
                {"role": "user", "content": "thanks, now what?"}
            ]
        });
        assert!(!is_compaction_request(&body));
    }

    /// Both halves of the instruction are required.
    #[test]
    fn half_the_instruction_does_not_match() {
        for text in [
            COMPACT_PROMPT_PREFIX.to_string(),
            format!("{COMPACT_PROMPT_PREFIX}\n\nsomething else entirely"),
            format!("Do the thing.\n\n{COMPACT_PROMPT_TRAILER}"),
        ] {
            let body = json!({
                "messages": [{"role": "user", "content": [{"type": "text", "text": text}]}]
            });
            assert!(
                !is_compaction_request(&body),
                "matched on a partial instruction: {text:.60}"
            );
        }
    }

    /// Only the person's side of the conversation carries the instruction.
    #[test]
    fn an_assistant_message_carrying_the_text_does_not_match() {
        let body = json!({
            "messages": [
                {"role": "user", "content": "hello"},
                {"role": "assistant", "content": [{"type": "text", "text": compact_instruction()}]}
            ]
        });
        assert!(!is_compaction_request(&body));
    }

    /// Shapes that are not conversations at all are ordinary requests, not compaction ones.
    #[test]
    fn malformed_and_empty_bodies_are_ordinary_requests() {
        for body in [
            json!({}),
            json!({"messages": null}),
            json!({"messages": []}),
            json!({"messages": "not an array"}),
            json!({"messages": [{"role": "user"}]}),
            json!({"messages": [{"role": "user", "content": null}]}),
            json!({"messages": [{"content": [{"type": "text", "text": compact_instruction()}]}]}),
        ] {
            assert!(
                !is_compaction_request(&body),
                "an unrecognised shape must read as an ordinary request: {body}"
            );
        }
    }

    /// A text part that is not marked as text cannot supply the instruction.
    #[test]
    fn the_instruction_must_arrive_in_a_text_part() {
        let body = json!({
            "messages": [{"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": "t1", "content": compact_instruction()}
            ]}]
        });
        assert!(!is_compaction_request(&body));
    }

    #[test]
    fn d5_compaction_detector_preserves_adjacent_source() {
        let instruction = compact_instruction();
        for positive in [
            json!({"messages":[{"role":"user","content":instruction.clone()}]}),
            json!({"messages":[{"role":"user","content":[{"type":"text","text":instruction.clone()}]}]}),
            json!({"messages":[
                {"role":"user","content":[
                    {"type":"tool_use","id":"u1","name":"probe","input":{"n":1}},
                    {"type":"text","text":instruction.clone()},
                    {"type":"thinking","thinking":"keep","signature":"sig"},
                    {"type":"text","text":"authored"},
                    {"type":"tool_result","tool_use_id":"u1","content":"result"}
                ]},
                {"role":"system","content":"reminder"}
            ]}),
        ] {
            assert!(is_compaction_request(&positive));
            assert!(strip_compaction_addition(&positive).is_some());
        }

        let mixed = json!({"messages":[
            {"role":"user","content":[
                {"type":"tool_use","id":"u1","name":"probe","input":{"n":1}},
                {"type":"text","text":instruction},
                {"type":"thinking","thinking":"keep","signature":"sig"},
                {"type":"text","text":"authored"},
                {"type":"tool_result","tool_use_id":"u1","content":"result"}
            ]},
            {"role":"system","content":"reminder"}
        ]});
        let stripped = strip_compaction_addition(&mixed).unwrap();
        assert_eq!(stripped.len(), 2);
        let retained = stripped[0]["content"].as_array().unwrap();
        assert_eq!(retained.len(), 4);
        assert_eq!(retained[0]["type"], "tool_use");
        assert_eq!(retained[1]["type"], "thinking");
        assert_eq!(retained[2]["text"], "authored");
        assert_eq!(retained[3]["type"], "tool_result");
        assert_eq!(stripped[1]["content"], "reminder");

        for negative in [
            json!({"messages":[{"role":"user","content":COMPACT_PROMPT_PREFIX}]}),
            json!({"messages":[{"role":"user","content":format!("quoted {COMPACT_PROMPT_PREFIX} {COMPACT_PROMPT_TRAILER}")}]}),
            json!({"messages":[{"role":"user","content":[{"type":"tool_result","tool_use_id":"u1","content":compact_instruction()}]}]}),
        ] {
            assert!(!is_compaction_request(&negative));
            assert!(strip_compaction_addition(&negative).is_none());
        }
    }
}
