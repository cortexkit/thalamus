//! A person's text kept away from Claude Code's own commands, both ways.
//!
//! Claude Code 2.1.318 runs a stdin prompt or steer that starts with `/` as one of its own
//! commands (`/clear` clears the conversation, `/model` switches the model, `/cost` prints
//! the spend) and never asks the model; no launch option or stdin member turns that off.
//! So a person's text never reaches Claude Code starting with `/`: the host writes it with
//! one [`MARK`] in front ([`to_claude_code`]), and every reader of what Claude Code made of
//! it takes that one mark off again. The gateway does it in each model request
//! ([`marked_literal`]), and the session-file reader in every message it reads
//! ([`restore_message`]). The model and every reader then see exactly the text sent.
//!
//! Claude Code places a prompt as a user message's first text (its string content, or its
//! first `text` block), so the mark stands at the start of it. It places a steer inside
//! its own reminder text, so the mark stands right after [`STEER_WRAPPER`]. Those two
//! places are the only ones a mark is ever taken from: tool results, the model's own
//! messages and the plan's system text are never touched. Text that already starts with
//! the mark or with the wrapper line gets one more mark in front, so taking exactly one
//! off always gives back the text sent, whatever it was.
use cortexkit_role_llm_runner::attribution::host_frames::{
    CLAUDE_CODE_MID_TURN, CLAUDE_CODE_MID_TURN_HEAD, CLAUDE_CODE_MID_TURN_TAIL,
    CLAUDE_CODE_MID_TURN_TAIL_FOLLOWED,
};
use cortexkit_role_llm_runner::attribution::HostFrame;
use serde_json::Value;
use std::borrow::Cow;

use crate::claude_code::journal::image_note::{block_of, Block};

/// The escape mark put before command-like text: U+E000, the first of Unicode's
/// private-use characters. A send that already starts with this mark gets another
/// one so the reader can remove exactly one without losing any of the send's text.
// Crate split compatibility: use the runner's command mark when Claude Code is a crate.
pub use crate::runner::store::entry_codec::pi_delivery::MARK;

/// The line Claude Code 2.1.318 puts before a steer's text when it hands the steer to the
/// model mid-turn, in exactly this wording. Nothing else in the release's messages starts
/// with it. `real_claude_code_takes_a_slash_send_as_plain_user_text` proves the wording,
/// so a Claude Code update has to pass that test again.
pub const STEER_WRAPPER: &str = CLAUDE_CODE_MID_TURN_HEAD;

/// The text Claude Code puts after a steer's words when it hands the steer to the model
/// mid-turn. Together with [`STEER_WRAPPER`] it surrounds the words in one text part.
/// `real_claude_code_each_senders_send_starts_a_row_naming_it` proves the wording.
pub const STEER_TAIL: &str = CLAUDE_CODE_MID_TURN_TAIL;

/// The words between the host's exact wrapper and tail, after the mark has been removed
/// by [`restore_message`]. Only the carrier of a single mid-turn send is eligible.
pub fn steer_words(message: &Value) -> Option<&str> {
    steer_parts(message).map(|(_, _, words)| words)
}

fn text_of(block: &Value) -> Option<&str> {
    match block_of(block) {
        Block::Text(text) => Some(text),
        _ => None,
    }
}

fn framed_words(text: &str) -> Option<&str> {
    let words = text.strip_prefix(STEER_WRAPPER)?.strip_suffix(STEER_TAIL)?;
    (!words.is_empty()).then_some(words)
}

/// Claude Code 2.1.332 puts a mid-turn message into the user message that carries the
/// step's tool results, after all of them. Skip those results
/// without looking inside them: a tool's output is never a person's steer.
fn after_results(blocks: &[Value]) -> Option<(usize, &[Value])> {
    let part = blocks
        .iter()
        .position(|block| block["type"] != "tool_result")?;
    (part != 0).then(|| (part, &blocks[part..]))
}

fn steer_parts(message: &Value) -> Option<(usize, &str, &str)> {
    let (part, text) = match (message["role"].as_str(), &message["content"]) {
        (Some("system"), Value::String(text)) => (0, text.as_str()),
        (Some("system"), Value::Array(blocks)) if blocks.len() == 1 => (0, text_of(&blocks[0])?),
        (Some("user"), Value::Array(blocks)) => {
            // The host frame identifies one text part, so a batch of sends gets no frame.
            let (part, remaining) = after_results(blocks)?;
            let [last] = remaining else {
                return None;
            };
            (part, text_of(last)?)
        }
        _ => return None,
    };
    Some((part, text, framed_words(text)?))
}

/// Multiple sends still belong to the running turn. Claude Code may add one LF at
/// the seam between two texts.
pub(crate) fn is_merged_steer(message: &Value) -> bool {
    if message["role"] != "user" {
        return false;
    }
    message["content"].as_array().is_some_and(|blocks| {
        after_results(blocks).is_some_and(|(_, texts)| {
            texts.iter().enumerate().all(|(at, block)| {
                text_of(block).is_some_and(|text| {
                    framed_words(text).is_some()
                        || (at + 1 < texts.len()
                            && text.strip_suffix('\n').and_then(framed_words).is_some())
                })
            })
        })
    })
}

/// A candidate only: the runner still has to match the send that landed here.
pub(crate) fn steer_frame(message: &Value) -> Option<(&str, HostFrame)> {
    let (part, text, words) = steer_parts(message)?;
    let fact = HostFrame::verified(u32::try_from(part).ok()?, CLAUDE_CODE_MID_TURN, text)?;
    Some((words, fact))
}

/// Read-side candidates, not delivery proof. Check each trailing part separately
/// so a broken wrapper cannot hide another send on the same tool-result message.
pub(crate) fn steer_frames(message: &Value) -> Vec<(&str, HostFrame)> {
    if message["role"] != "user" {
        return steer_frame(message).into_iter().collect();
    }
    let Some((start, blocks)) = message["content"].as_array().and_then(|b| after_results(b)) else {
        return Vec::new();
    };
    blocks
        .iter()
        .enumerate()
        .filter_map(|(i, block)| {
            let text = text_of(block)?;
            let framed = text.strip_prefix(STEER_WRAPPER)?;
            let words = if i + 1 < blocks.len() {
                framed.strip_suffix(CLAUDE_CODE_MID_TURN_TAIL_FOLLOWED)
            } else {
                None
            }
            .or_else(|| framed.strip_suffix(STEER_TAIL))?;
            if words.is_empty() {
                return None;
            }
            let frame =
                HostFrame::verified(u32::try_from(start + i).ok()?, CLAUDE_CODE_MID_TURN, text)?;
            Some((words, frame))
        })
        .collect()
}

/// The text to write to Claude Code for a person's prompt or steer `text`: with one
/// [`MARK`] in front when it starts with `/`, with the mark itself, or with
/// [`STEER_WRAPPER`], and as sent otherwise.
pub fn to_claude_code(text: &str) -> Cow<'_, str> {
    if text.starts_with('/') || text.starts_with(MARK) || text.starts_with(STEER_WRAPPER) {
        Cow::Owned(format!("{MARK}{text}"))
    } else {
        Cow::Borrowed(text)
    }
}

/// Where the one mark to take off starts in `text`, the first text of a message of
/// `role` read from Claude Code: at the start of a user message's text (a prompt), or
/// right after [`STEER_WRAPPER`] at the start of any message's text but the model's (a
/// steer). `None` when no mark stands at either place.
fn mark_offset(role: &str, text: &str) -> Option<usize> {
    if role == "assistant" {
        return None;
    }
    if role == "user" && text.starts_with(MARK) {
        return Some(0);
    }
    text.strip_prefix(STEER_WRAPPER)?
        .starts_with(MARK)
        .then_some(STEER_WRAPPER.len())
}

/// Take the mark [`to_claude_code`] added off `message`, a Messages API message read from
/// Claude Code: its first text (its string content, or its first `text` block's text)
/// loses the one mark [`mark_offset`] finds. Any other message is left as it is. Answers
/// whether the message changed.
pub fn restore_message(message: &mut Value) -> bool {
    let role = message["role"].as_str().unwrap_or_default().to_owned();
    let text = match message.get_mut("content") {
        Some(Value::String(text)) => text,
        Some(Value::Array(blocks)) => {
            let Some(Value::String(text)) = blocks
                .iter_mut()
                .find(|block| block["type"] == "text")
                .and_then(|block| block.get_mut("text"))
            else {
                return false;
            };
            text
        }
        _ => return false,
    };
    let Some(at) = mark_offset(&role, text) else {
        return false;
    };
    text.replace_range(at..at + MARK.len_utf8(), "");
    true
}

/// Where the mark to take off sits in the JSON string literal `literal` (its bytes, quotes
/// included), the first text of a message of `role`: the byte range, within the literal,
/// of the one mark [`mark_offset`] finds in the decoded text, however the literal writes
/// it (as itself or as a `\uE000` escape). `None` when there is none. The gateway removes
/// exactly those bytes, so every other byte of the request goes on as Claude Code wrote
/// it.
pub fn marked_literal(role: &str, literal: &[u8]) -> Option<std::ops::Range<usize>> {
    let text: String = serde_json::from_slice(literal).ok()?;
    let at = mark_offset(role, &text)?;
    let mut raw = 1;
    let mut decoded = 0;
    while decoded < at {
        let (character, len) = decode_one(literal.get(raw..)?)?;
        raw += len;
        decoded += character.len_utf8();
    }
    let (character, len) = decode_one(literal.get(raw..)?)?;
    (decoded == at && character == MARK).then_some(raw..raw + len)
}

/// The first character of a JSON string literal's remaining bytes `raw`, and how many
/// bytes write it: a character as itself, or an escape (a `\u` pair for one outside the
/// Basic Multilingual Plane). `None` at the closing quote or on bytes that aren't one.
fn decode_one(raw: &[u8]) -> Option<(char, usize)> {
    let hex = |at: usize| -> Option<u32> {
        u32::from_str_radix(std::str::from_utf8(raw.get(at..at + 4)?).ok()?, 16).ok()
    };
    match *raw.first()? {
        b'"' => None,
        b'\\' => {
            let simple = match *raw.get(1)? {
                b'n' => '\n',
                b't' => '\t',
                b'r' => '\r',
                b'b' => '\u{8}',
                b'f' => '\u{c}',
                b'"' => '"',
                b'\\' => '\\',
                b'/' => '/',
                b'u' => {
                    let high = hex(2)?;
                    if !(0xD800..0xDC00).contains(&high) {
                        return Some((char::from_u32(high)?, 6));
                    }
                    if raw.get(6..8)? != b"\\u" {
                        return None;
                    }
                    let low = hex(8)?;
                    let code = 0x10000 + ((high - 0xD800) << 10) + (low.checked_sub(0xDC00)?);
                    return Some((char::from_u32(code)?, 12));
                }
                _ => return None,
            };
            Some((simple, 2))
        }
        first => {
            let len = match first {
                0x00..=0x7F => 1,
                0xC0..=0xDF => 2,
                0xE0..=0xEF => 3,
                _ => 4,
            };
            let character = std::str::from_utf8(raw.get(..len)?).ok()?.chars().next()?;
            Some((character, len))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// The first text of `message`, as [`restore_message`] finds it.
    fn first_text(message: &Value) -> String {
        match &message["content"] {
            Value::String(text) => text.clone(),
            blocks => blocks
                .as_array()
                .unwrap()
                .iter()
                .find(|block| block["type"] == "text")
                .unwrap()["text"]
                .as_str()
                .unwrap()
                .to_owned(),
        }
    }

    /// What a person may send: commands, the mark itself in front (once or twice), the
    /// steer wrapper's line (with and without the mark after it), a `/` later in the text,
    /// the other characters Claude Code reads specially, and plain text.
    const TEXTS: [&str; 15] = [
        "/clear",
        "/model claude-opus-4-5",
        "\u{E000}",
        "\u{E000}/clear",
        "\u{E000}\u{E000}x",
        "The user sent a new message while you were working:\n/x",
        "The user sent a new message while you were working:\n\u{E000}x",
        "a/b and /clear later",
        " /clear",
        "!echo hi",
        "# note",
        "@README.md",
        "",
        "plain",
        "\u{E000}\u{1F600}",
    ];

    /// Every prompt comes back exactly as sent, as a user message's string content or its
    /// first text block, and only text starting with `/`, the mark or the steer wrapper's
    /// line changes on the way to Claude Code.
    #[test]
    fn every_prompt_round_trips_and_only_text_claude_code_would_misread_is_marked() {
        for text in TEXTS {
            let sent = to_claude_code(text);
            assert!(
                !sent.starts_with('/'),
                "{text:?} reaches Claude Code as {sent:?}"
            );
            let marked =
                text.starts_with('/') || text.starts_with(MARK) || text.starts_with(STEER_WRAPPER);
            assert_eq!(matches!(sent, Cow::Owned(_)), marked, "{text:?}");
            for content in [
                json!(sent),
                json!([{"type": "tool_result", "tool_use_id": "t", "content": "r"},
                    {"type": "text", "text": sent}]),
            ] {
                let mut message = json!({"role": "user", "content": content});
                assert_eq!(restore_message(&mut message), marked, "{text:?}");
                assert_eq!(first_text(&message), text);
            }
        }
    }

    /// Every steer comes back exactly as sent from inside Claude Code's wrapper, in a
    /// system message or beside a tool result, whatever follows it in the wrapper.
    #[test]
    fn every_steer_round_trips_from_inside_claude_codes_wrapper() {
        for text in TEXTS {
            let wrapped = |steer: &str| {
                format!("{STEER_WRAPPER}{steer}\n\nThis is how Claude Code surfaces messages")
            };
            for role in ["system", "user"] {
                let mut message = json!({"role": role, "content": [
                    {"type": "text", "text": wrapped(&to_claude_code(text))}]});
                restore_message(&mut message);
                assert_eq!(first_text(&message), wrapped(text), "{role}: {text:?}");
            }
        }
    }

    /// Only a message's first text is restored, and only at the two places: never a later
    /// text block, a tool result, the model's own text, a system message's leading mark, or
    /// a mark elsewhere in the text.
    #[test]
    fn only_the_first_text_at_its_two_places_is_restored() {
        let marked = format!("{MARK}/clear");
        let steer = format!("{STEER_WRAPPER}{MARK}/clear");
        let mut later = json!({"role": "user", "content": [
            {"type": "tool_result", "tool_use_id": "t", "content": [{"type": "text", "text": marked}]},
            {"type": "text", "text": marked},
            {"type": "text", "text": marked},
        ]});
        assert!(restore_message(&mut later));
        assert_eq!(later["content"][0]["content"][0]["text"], marked);
        assert_eq!(later["content"][1]["text"], "/clear");
        assert_eq!(later["content"][2]["text"], marked);
        for (role, text) in [
            ("assistant", &marked),
            ("assistant", &steer),
            ("system", &marked),
            ("user", &format!("x{MARK}/clear")),
            ("user", &format!("x{STEER_WRAPPER}{MARK}/clear")),
        ] {
            let mut other = json!({"role": role, "content": [{"type": "text", "text": text}]});
            assert!(!restore_message(&mut other), "{role}: {text:?}");
            assert_eq!(other["content"][0]["text"], *text);
        }
    }

    /// The gateway finds the mark however the literal writes it, at the start of a user
    /// message's text or after the steer wrapper's line, and finds the same mark the
    /// session-file reader takes off.
    #[test]
    fn the_mark_is_found_in_a_literal_as_itself_or_escaped() {
        let raw = serde_json::to_vec(&format!("{MARK}/clear")).unwrap();
        assert_eq!(marked_literal("user", &raw), Some(1..4));
        assert_eq!(marked_literal("system", &raw), None);
        assert_eq!(marked_literal("user", br#""\ue000/clear""#), Some(1..7));
        assert_eq!(marked_literal("user", br#""\uE000/clear""#), Some(1..7));
        assert_eq!(marked_literal("user", br#""/clear""#), None);
        assert_eq!(marked_literal("user", br#""\ue001""#), None);
        assert_eq!(marked_literal("user", br#""""#), None);
        assert_eq!(marked_literal("user", b"12"), None);
        let steer = br#""The user sent a new message while you were working:\n\ue000/clear\n""#;
        assert_eq!(marked_literal("system", steer), Some(54..60));
        let escaped =
            br#""The user sent a new message while you were working\u003a\n\ue000/clear""#;
        assert_eq!(marked_literal("user", escaped), Some(59..65));
        assert_eq!(marked_literal("assistant", steer), None);
        for text in TEXTS {
            for literal in [
                serde_json::to_vec(&*to_claude_code(text)).unwrap(),
                serde_json::to_vec(&format!("{STEER_WRAPPER}{}", to_claude_code(text))).unwrap(),
            ] {
                for role in ["user", "system"] {
                    let mut message = json!({"role": role, "content": serde_json::from_slice::<Value>(&literal).unwrap()});
                    restore_message(&mut message);
                    let mut cut = literal.clone();
                    if let Some(range) = marked_literal(role, &literal) {
                        cut.drain(range);
                    }
                    assert_eq!(
                        serde_json::from_slice::<Value>(&cut).unwrap(),
                        message["content"],
                        "{role}: {text:?}"
                    );
                }
            }
        }
    }

    /// Claude Code's mid-turn message for one steer gives the steer's words, as sent; any
    /// other message, or one that differs from Claude Code's wording by a character, gives
    /// none.
    #[test]
    fn a_steers_words_come_only_from_claude_codes_exact_mid_turn_message() {
        let wrapped = |words: &str| format!("{STEER_WRAPPER}{words}{STEER_TAIL}");
        let as_blocks =
            json!({"role": "system", "content": [{"type": "text", "text": wrapped("go on")}]});
        assert_eq!(steer_words(&as_blocks), Some("go on"));
        let as_string = json!({"role": "system", "content": wrapped("two\nlines")});
        assert_eq!(steer_words(&as_string), Some("two\nlines"));
        for other in [
            json!({"role": "user", "content": wrapped("go on")}),
            json!({"role": "system", "content": wrapped("")}),
            json!({"role": "system", "content": format!("{}go on{STEER_TAIL}", &STEER_WRAPPER[1..])}),
            json!({"role": "system", "content": format!("{STEER_WRAPPER}go on{}", &STEER_TAIL[..STEER_TAIL.len() - 1])}),
            json!({"role": "system", "content": [{"type": "text", "text": wrapped("a")},
                {"type": "text", "text": "more"}]}),
            json!({"role": "system", "content": [{"type": "text", "text": wrapped("a"),
                "citations": []}]}),
        ] {
            assert_eq!(steer_words(&other), None, "{other}");
        }
        assert!(STEER_TAIL.contains("mid-turn \u{2014} within the running turn"));
    }

    #[test]
    fn a_steer_frame_names_the_text_part_in_either_carrier() {
        let text = json!({"type": "text", "text": format!("{STEER_WRAPPER}go on{STEER_TAIL}"),
            "cache_control": {"type": "ephemeral"}});
        let result = |id| json!({"type": "tool_result", "tool_use_id": id, "content": "hi"});
        let old = json!({"role": "system", "content": [text]});
        let new = json!({"role": "user", "content": [result("a"), result("b"), text]});
        for (message, part) in [(old, 0), (new, 2)] {
            assert_eq!(steer_words(&message), Some("go on"));
            let (words, fact) = steer_frame(&message).expect("the steer must have a frame");
            assert_eq!(words, "go on");
            assert_eq!(serde_json::to_value(fact).unwrap()["part"], part);
        }
    }

    #[test]
    fn lookalikes_and_multi_send_carriers_have_no_frame() {
        let text = json!({"type": "text", "text": format!("{STEER_WRAPPER}one{STEER_TAIL}")});
        let text_with_lf =
            json!({"type": "text", "text": format!("{STEER_WRAPPER}two{STEER_TAIL}\n")});
        let result = json!({"type": "tool_result", "tool_use_id": "a", "content": [text]});
        for message in [
            json!({"role": "user", "content": [text]}),
            json!({"role": "assistant", "content": [result, text]}),
            json!({"role": "user", "content": [result]}),
            json!({"role": "user", "content": [text, result]}),
            json!({"role": "user", "content": [result, text, text]}),
            json!({"role": "user", "content": [result, text_with_lf, text]}),
        ] {
            assert_eq!(steer_words(&message), None, "{message}");
            assert!(steer_frame(&message).is_none(), "{message}");
        }
    }
}
