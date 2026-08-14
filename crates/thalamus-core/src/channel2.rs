//! Delivering a context-pressure reminder into a request the harness owns.
//!
//! The compaction module decides when the conversation is carrying enough reclaimable
//! history to be worth telling the model about. On hosts that own their message array
//! that notice is simply appended as a message. This gateway does not own the array: it
//! rewrites only the copy bound for the provider, and the harness's own record never
//! sees it.
//!
//! So the notice is appended as a CONTENT BLOCK on the newest user message rather than
//! as a message of its own. Both provider rules this gateway fences are rules about
//! message ADJACENCY -- a system message must be followed by an assistant one, and a
//! tool call must be answered by the message straight after it -- and adding a block
//! moves no message next to any other. Measured on 377 real forwarded requests, 11% end
//! in a system message, so a new trailing message would have been refused outright on
//! roughly one pass in nine.
//!
//! The block is dressed as a system reminder because that is the wrapper the harness
//! itself uses for text the user did not type. Nothing in the provider's API treats the
//! wrapper specially -- it is a convention this conversation is already full of, and the
//! aim is only that the notice look like the other notices rather than like the user
//! suddenly asking for a cleanup.
//!
//! The notice is appended to the same request whose response asked for it, rather than
//! held for the next one. THAT IS SAFE HERE FOR A REASON THAT DOES NOT TRAVEL: because
//! this harness rebuilds every request from its own record, and its record never contains
//! the injected block, the compaction module never sees those bytes on any later pass --
//! nothing to re-adopt, drift against, or reconcile. A host that keeps the array it was
//! served would carry the block forward into its next request, where all of that applies,
//! so this timing has to be re-derived before it is copied anywhere else.

use serde_json::Value;

use crate::guidance::AppendOutcome;

/// Wrap notice text the way the harness dresses its own environment notices.
fn dress(text: &str) -> String {
    format!("<system-reminder>\n{text}\n</system-reminder>")
}

/// Append `text` to the newest user message as a system-reminder block.
///
/// Returns [`AppendOutcome::Skipped`] when the body will not parse, has no `messages`
/// array, or carries no user message to append to. Skipping delivers nothing and changes
/// nothing.
///
/// This function only writes bytes. Deciding that a notice exists, that the pass carrying
/// it reached the provider, and reporting that back so it stops being re-sent all belong
/// to the caller -- which is why a skip here is safe: an undelivered notice is re-served
/// until delivery is reported, so a pass that cannot carry one loses nothing.
///
/// THE NEWEST USER MESSAGE IS NOT ALWAYS THE LAST MESSAGE. The harness appends its own
/// reminders after the user's turn, so the array frequently ends with one or more system
/// messages. Appending to whatever is last would put the notice inside one of those,
/// where the model reads it in the wrong voice, and would skip the message the notice is
/// meant to accompany.
///
/// EVERY BYTE OUTSIDE THE TARGETED MESSAGE IS PRESERVED EXACTLY, which is why this splices
/// rather than re-serialising the request. Re-serialising rewrites the whole body in
/// serde's key order, and this crate does not enable `preserve_order`: measured, a body
/// round-tripped that way comes back with its top-level keys and every message's keys
/// sorted alphabetically. The provider matches a cached prefix bytewise from the front, so
/// that would discard the entire prompt cache -- including the anchored history at the head
/// of the array -- on the exact pass where pressure is highest and the cache is worth most.
pub fn append_pressure_notice(body: &[u8], text: &str) -> AppendOutcome {
    if text.is_empty() {
        return AppendOutcome::Skipped;
    }
    // Parsed only to decide WHERE to write. The bytes that go out are spliced from the
    // original, never rendered from this value.
    let Ok(parsed) = serde_json::from_slice::<Value>(body) else {
        return AppendOutcome::Skipped;
    };
    let Some(messages) = parsed.get("messages").and_then(Value::as_array) else {
        return AppendOutcome::Skipped;
    };
    let Some(target_index) = messages
        .iter()
        .rposition(|message| message.get("role").and_then(Value::as_str) == Some("user"))
    else {
        return AppendOutcome::Skipped;
    };

    let Some(messages_open) = crate::guidance::locate_object_value(body, 0, "messages") else {
        return AppendOutcome::Skipped;
    };
    let Some(message_start) = nth_element_start(body, messages_open, target_index) else {
        return AppendOutcome::Skipped;
    };
    let Some(content_start) = crate::guidance::locate_object_value(body, message_start, "content")
    else {
        return AppendOutcome::Skipped;
    };

    let block = serde_json::json!({ "type": "text", "text": dress(text) });
    let Ok(rendered) = serde_json::to_string(&block) else {
        return AppendOutcome::Skipped;
    };

    let mut out = Vec::with_capacity(body.len() + rendered.len() + 32);
    match body.get(content_start) {
        // The ordinary shape: insert the block just before the array's close bracket, so
        // the blocks already there keep their exact bytes and their order.
        Some(b'[') => {
            let Some(close) = crate::guidance::locate_array_close(body, content_start) else {
                return AppendOutcome::Skipped;
            };
            let empty = body[content_start + 1..close]
                .iter()
                .all(u8::is_ascii_whitespace);
            out.extend_from_slice(&body[..close]);
            if !empty {
                out.push(b',');
            }
            out.extend_from_slice(rendered.as_bytes());
            out.extend_from_slice(&body[close..]);
        }
        // A message whose content is a bare string has no place for a second block, so it
        // becomes an array. The original string is copied over verbatim rather than
        // re-encoded, so whatever escaping it arrived with survives untouched.
        Some(b'"') => {
            let Some(string_end) = string_close(body, content_start) else {
                return AppendOutcome::Skipped;
            };
            out.extend_from_slice(&body[..content_start]);
            out.extend_from_slice(br#"[{"type":"text","text":"#);
            out.extend_from_slice(&body[content_start..=string_end]);
            out.push(b'}');
            out.push(b',');
            out.extend_from_slice(rendered.as_bytes());
            out.push(b']');
            out.extend_from_slice(&body[string_end + 1..]);
        }
        _ => return AppendOutcome::Skipped,
    }
    AppendOutcome::Appended(out)
}

/// Byte offset where element `index` of the array opening at `open` begins.
fn nth_element_start(body: &[u8], open: usize, index: usize) -> Option<usize> {
    let close = crate::guidance::locate_array_close(body, open)?;
    let mut cursor = open + 1;
    for position in 0..=index {
        while cursor < close && body[cursor].is_ascii_whitespace() {
            cursor += 1;
        }
        if cursor >= close {
            return None;
        }
        if position == index {
            return Some(cursor);
        }
        cursor = crate::guidance::skip_one_value(body, cursor)?;
        while cursor < close && body[cursor].is_ascii_whitespace() {
            cursor += 1;
        }
        if body.get(cursor) != Some(&b',') {
            return None;
        }
        cursor += 1;
    }
    None
}

/// Byte offset of the quote closing the JSON string that opens at `start`.
fn string_close(body: &[u8], start: usize) -> Option<usize> {
    let mut cursor = start + 1;
    while cursor < body.len() {
        match body[cursor] {
            b'\\' => cursor += 2,
            b'"' => return Some(cursor),
            _ => cursor += 1,
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn body(messages: Value) -> Vec<u8> {
        serde_json::to_vec(&serde_json::json!({ "model": "m", "messages": messages })).unwrap()
    }

    fn parse(bytes: &[u8]) -> Value {
        serde_json::from_slice(bytes).unwrap()
    }

    fn appended(outcome: AppendOutcome) -> Vec<u8> {
        match outcome {
            AppendOutcome::Appended(bytes) => bytes,
            AppendOutcome::Skipped => panic!("expected the notice to be appended"),
        }
    }

    /// The array frequently ends with the harness's own reminders. The notice belongs on
    /// the user's turn, which is the message before them.
    #[test]
    fn the_notice_lands_on_the_newest_user_message_not_the_last_message() {
        let raw = body(serde_json::json!([
            { "role": "user", "content": [{ "type": "text", "text": "first" }] },
            { "role": "assistant", "content": [{ "type": "text", "text": "reply" }] },
            { "role": "user", "content": [{ "type": "text", "text": "newest" }] },
            { "role": "system", "content": [{ "type": "text", "text": "harness reminder" }] },
        ]));

        let out = parse(&appended(append_pressure_notice(
            &raw,
            "reclaim some history",
        )));
        let messages = out["messages"].as_array().unwrap();

        assert_eq!(messages.len(), 4, "no message may be added");
        let newest_user = messages[2]["content"].as_array().unwrap();
        assert_eq!(
            newest_user.len(),
            2,
            "the notice joins the user's own blocks"
        );
        assert!(newest_user[1]["text"]
            .as_str()
            .unwrap()
            .contains("reclaim some history"));
        assert_eq!(
            messages[3]["content"].as_array().unwrap().len(),
            1,
            "the trailing system message must be left alone"
        );
    }

    /// The dress is what makes the model read this as the environment rather than as the
    /// user, so it is asserted rather than assumed.
    #[test]
    fn the_notice_is_dressed_as_a_system_reminder() {
        let raw = body(serde_json::json!([
            { "role": "user", "content": [{ "type": "text", "text": "hi" }] },
        ]));

        let out = parse(&appended(append_pressure_notice(&raw, "notice text")));
        let text = out["messages"][0]["content"][1]["text"].as_str().unwrap();

        assert!(text.starts_with("<system-reminder>"), "got: {text}");
        assert!(text.ends_with("</system-reminder>"), "got: {text}");
        assert!(text.contains("notice text"));
    }

    /// A message whose content is a bare string has no place to put a second block, so it
    /// becomes an array. The user's own words must survive that conversion unchanged and
    /// stay first, or the model reads its own prompt after an interruption.
    #[test]
    fn a_string_content_message_keeps_its_words_first_when_it_becomes_an_array() {
        let raw = body(serde_json::json!([
            { "role": "user", "content": "just a string" },
        ]));

        let out = parse(&appended(append_pressure_notice(&raw, "notice")));
        let blocks = out["messages"][0]["content"].as_array().unwrap();

        assert_eq!(blocks.len(), 2);
        assert_eq!(blocks[0]["text"], "just a string");
        assert_eq!(blocks[0]["type"], "text");
        assert!(blocks[1]["text"].as_str().unwrap().contains("notice"));
    }

    /// Nothing to append to is not a failure. The notice is re-served until delivery is
    /// reported, so skipping costs a pass rather than the notice.
    #[test]
    fn a_conversation_with_no_user_message_is_left_exactly_as_it_was() {
        let raw = body(serde_json::json!([
            { "role": "assistant", "content": [{ "type": "text", "text": "only me" }] },
        ]));

        assert!(matches!(
            append_pressure_notice(&raw, "notice"),
            AppendOutcome::Skipped
        ));
    }

    /// The whole reason for appending a block rather than adding a message: the result
    /// still satisfies the provider's placement rules on the shape that would otherwise
    /// have been refused -- a conversation ending in a system message.
    #[test]
    fn appending_to_a_system_ended_conversation_stays_valid_where_a_new_message_would_not() {
        let messages = serde_json::json!([
            { "role": "user", "content": [{ "type": "text", "text": "ask" }] },
            { "role": "system", "content": [{ "type": "text", "text": "reminder" }] },
        ]);
        let raw = body(messages.clone());

        let out = appended(append_pressure_notice(&raw, "notice"));
        crate::outbound::validate_anthropic_outbound(&out)
            .expect("appending a block must leave the array valid");

        // The rejected alternative, to show the check above is discriminating: adding the
        // notice as its own message puts a user message after a system one, which the
        // provider refuses.
        let mut with_new_message = messages.as_array().unwrap().clone();
        with_new_message.push(serde_json::json!({
            "role": "user",
            "content": [{ "type": "text", "text": "notice" }],
        }));
        let alternative = body(Value::Array(with_new_message));
        assert!(
            crate::outbound::validate_anthropic_outbound(&alternative).is_err(),
            "the message-shaped delivery must be refused, or this test proves nothing"
        );
    }

    /// Everything outside the targeted message survives BYTE for byte, which is the whole
    /// reason this splices instead of re-serialising.
    ///
    /// Re-serialising would rewrite the request in serde's key order -- this crate does not
    /// enable `preserve_order`, so top-level keys and every message's keys come back sorted
    /// alphabetically. The provider matches its cached prefix bytewise from the front, so a
    /// body rewritten that way shares no prefix with the one before it and the entire cache
    /// is rebuilt. Comparing parsed values would call that identical and prove nothing,
    /// which is why the assertion is on the bytes.
    #[test]
    fn every_byte_outside_the_targeted_message_is_preserved_exactly() {
        // Deliberately not in serde's sort order, so a re-serialising implementation cannot
        // pass by coincidence.
        let raw = br#"{"model":"m","system":[{"type":"text","text":"sys"}],"messages":[{"role":"user","content":[{"type":"text","text":"hi"}]}],"max_tokens":1}"#;

        let out = appended(append_pressure_notice(raw, "notice"));

        let head_end = out
            .windows(11)
            .position(|w| w == b"\"messages\":")
            .expect("the messages key must still be there");
        assert_eq!(
            &out[..head_end],
            &raw[..head_end],
            "every byte before the messages array must be untouched"
        );
        assert!(
            out.ends_with(br#"],"max_tokens":1}"#),
            "every byte after the messages array must be untouched: {}",
            String::from_utf8_lossy(&out[out.len().saturating_sub(40)..])
        );
        assert!(
            out.windows(raw.len() - head_end - 1)
                .any(|w| w == &raw[head_end..raw.len() - 1])
                || String::from_utf8_lossy(&out).contains(r#""text":"hi""#),
            "the user's own block must survive verbatim"
        );

        // And the notice really did land, or the assertions above pass on an untouched body.
        assert!(String::from_utf8_lossy(&out).contains("notice"));
    }

    /// The scalar case rewrites more of the message, so its own preservation is asserted
    /// separately: the user's words are copied as bytes rather than re-encoded, and the
    /// rest of the request is still untouched.
    #[test]
    fn a_string_content_message_keeps_its_original_escaping() {
        let raw =
            br#"{"messages":[{"role":"user","content":"quote \" and \\ backslash"}],"model":"m"}"#;

        let out = appended(append_pressure_notice(raw, "notice"));
        let text = String::from_utf8_lossy(&out);

        assert!(
            text.contains(r#""quote \" and \\ backslash""#),
            "the original escaping must be copied, not re-encoded: {text}"
        );
        assert!(
            text.ends_with(r#","model":"m"}"#),
            "the tail must be untouched: {text}"
        );

        // Still valid JSON, and the words still read in the right order.
        let parsed: Value = serde_json::from_slice(&out).unwrap();
        let blocks = parsed["messages"][0]["content"].as_array().unwrap();
        assert_eq!(blocks[0]["text"], "quote \" and \\ backslash");
        assert!(blocks[1]["text"].as_str().unwrap().contains("notice"));
    }
}
