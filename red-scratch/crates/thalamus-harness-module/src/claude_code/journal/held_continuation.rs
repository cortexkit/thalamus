//! The words Claude Code 2.1.318 adds after an answer a run's output cap cut, and the rule
//! that takes them out of what the model and readers see on the turns after.
//!
//! When an answer stops at `max_tokens`, Claude Code asks the model to go on with a user
//! message of its own holding [`CONTINUATION`]. A run held to an output cap ends at the cap
//! instead: the gateway holds that request and stops the turn
//! (`gateway::continues_cut_answer`), so Claude Code also writes its interrupt row. On the
//! next turn Claude Code merges both into the person's prompt, in front of it:
//! `CONTINUATION` and `[Request interrupted by user]`, each with the line feed its merge
//! adds, then the prompt's text. The model would read an instruction the run never gave
//! and a stop the person never made, and readers would show both as the person's words.
//!
//! On a session whose host-text rules are at least [`SINCE`], the gateway takes that pair
//! out of every model request it forwards and the session-file reader out of every message
//! it reads, both by [`plan`], so the model and every reader see the same messages, and
//! every later request sends the same bytes. A pair is taken only when all of these hold:
//!
//! - two adjacent whole text blocks of a user message ([`image_note::TEXT_MEMBERS`]), the
//!   first exactly `CONTINUATION` and a line feed, the second exactly the interrupt marker
//!   and a line feed. The continuation can be in either form [`is_continuation`] accepts;
//! - a text block follows them: the person's prompt, which the merge put after them.
//!
//! A continuation Claude Code sends on its own (an answer cut at `max_tokens` with no cap
//! holding the run) ends its request without a marker after it, and a real stop's marker has
//! no continuation before it: neither is touched.
use super::host_parts::INTERRUPTED_MARKER;
use super::image_note::{self, Block};
use serde_json::Value;

/// The text Claude Code 2.1.318 sends, as the last text block of a user message of its
/// own, to ask the model to go on after an answer stopped at `max_tokens`. Read from its
/// requests (`real_claude_code_ends_a_run_cut_at_its_output_cap_without_going_on` proves
/// it again on the real binary).
pub const CONTINUATION: &str = "Output token limit hit. Resume directly \u{2014} no apology, no recap of what you were doing. Pick up mid-thought if that is where the cut happened. Break remaining work into smaller pieces.";

/// Whether `text` is [`CONTINUATION`] as Claude Code sends it in a model request: bare
/// (through 2.1.330) or, from 2.1.331, wrapped in a system reminder, exactly. Its session
/// file holds the bare text in both versions.
pub fn is_continuation(text: &str) -> bool {
    text == CONTINUATION
        || text
            .strip_prefix("<system-reminder>\n")
            .and_then(|rest| rest.strip_suffix("\n</system-reminder>"))
            == Some(CONTINUATION)
}

/// The host-text rules version (`runner::host::Launch::host_text_rules`) from which a
/// Claude Code session's held continuations are taken out. A session recorded with an
/// earlier version, or with none, keeps them.
pub const SINCE: u32 = 2;

/// Whether a session recorded with host-text rules `rules` (0 when it was recorded with
/// none) has its held continuations taken out. The host and every reader of the session's
/// history decide by this one call.
pub fn applies(rules: u32) -> bool {
    rules >= SINCE
}

/// The positions of the blocks that go among `blocks`, a user message's blocks in order:
/// each pair of a held continuation and the interrupt marker after it, merged in front of
/// a person's prompt.
pub fn plan(blocks: &[Block<'_>]) -> Vec<usize> {
    let mut removed = Vec::new();
    let mut at = 0;
    while at + 2 < blocks.len() {
        let pair = matches!(
            (&blocks[at], &blocks[at + 1], &blocks[at + 2]),
            (Block::Text(first), Block::Text(second), Block::Text(_))
                if first.strip_suffix('\n').is_some_and(is_continuation)
                    && second.strip_suffix('\n') == Some(INTERRUPTED_MARKER)
        );
        if pair {
            removed.extend([at, at + 1]);
            at += 2;
        } else {
            at += 1;
        }
    }
    removed
}

/// Take the held continuations out of `message`, a Messages API message read from Claude
/// Code's session file, by [`plan`]. The pair always has the prompt's text after it, which
/// carries any cache marker of the message, so none moves. Answers whether the message
/// changed.
pub fn strip_message(message: &mut Value) -> bool {
    if message["role"] != "user" {
        return false;
    }
    let Some(blocks) = message.get_mut("content").and_then(Value::as_array_mut) else {
        return false;
    };
    let removed = {
        let kinds: Vec<Block<'_>> = blocks.iter().map(image_note::block_of).collect();
        plan(&kinds)
    };
    for &at in removed.iter().rev() {
        blocks.remove(at);
    }
    !removed.is_empty()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn text(text: &str) -> Value {
        json!({"type": "text", "text": text})
    }

    fn line(text: &str) -> String {
        format!("{text}\n")
    }

    #[test]
    fn the_wrapped_output_cap_continuation_must_match_exactly() {
        assert!(is_continuation(CONTINUATION));
        assert!(is_continuation(&format!(
            "<system-reminder>\n{CONTINUATION}\n</system-reminder>"
        )));
        for near in [
            format!("<system-reminder>\n {CONTINUATION}\n</system-reminder>"),
            format!("<system-reminder>{CONTINUATION}\n</system-reminder>"),
            format!("<system-reminder>\n{CONTINUATION}</system-reminder>"),
            "<system-reminder>\nand next?\n</system-reminder>".to_owned(),
        ] {
            assert!(!is_continuation(&near), "{near}");
        }
    }

    #[test]
    fn a_wrapped_held_continuation_and_its_interrupt_are_removed_together() {
        let wrapped = format!("<system-reminder>\n{CONTINUATION}\n</system-reminder>\n");
        let interrupted = line(INTERRUPTED_MARKER);
        assert_eq!(
            plan(&[
                Block::Text(&wrapped),
                Block::Text(&interrupted),
                Block::Text("and next?")
            ]),
            [0, 1]
        );
    }

    /// The turn after a held continuation, as a real 2.1.318 sends its user message: the
    /// pair goes and the prompt stays, with its cache marker.
    #[test]
    fn a_held_continuation_and_its_interrupt_go_and_the_prompt_stays() {
        let mut message = json!({"role": "user", "content": [
            text(&line(CONTINUATION)),
            text(&line(INTERRUPTED_MARKER)),
            {"type": "text", "text": "and next?", "cache_control": {"type": "ephemeral"}},
        ]});
        assert!(strip_message(&mut message));
        assert_eq!(
            message,
            json!({"role": "user", "content": [
                {"type": "text", "text": "and next?", "cache_control": {"type": "ephemeral"}}]})
        );
    }

    /// Nothing but the exact pair in front of a prompt goes: a real stop's marker alone, a
    /// continuation Claude Code sends on its own, either half alone, the pair in the other
    /// order, a near miss by one character, the pair with no prompt after it, a block with
    /// other members, and the pair in a message that isn't the person's.
    #[test]
    fn nothing_but_the_exact_pair_before_a_prompt_goes() {
        let untouched = [
            json!([text(&line(INTERRUPTED_MARKER)), text("go on")]),
            json!([text(CONTINUATION)]),
            json!([text(&line(CONTINUATION)), text("go on")]),
            json!([
                text(&line(INTERRUPTED_MARKER)),
                text(&line(CONTINUATION)),
                text("go on")
            ]),
            json!([
                text(&line(&format!("{CONTINUATION} "))),
                text(&line(INTERRUPTED_MARKER)),
                text("go on")
            ]),
            json!([text(&line(CONTINUATION)), text(&line(INTERRUPTED_MARKER))]),
            json!([text(CONTINUATION), text(INTERRUPTED_MARKER), text("go on")]),
            json!([text(&line(CONTINUATION)), text(&line(INTERRUPTED_MARKER)),
                {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": "AA=="}}]),
            json!([{"type": "text", "text": line(CONTINUATION), "citations": []},
                text(&line(INTERRUPTED_MARKER)), text("go on")]),
        ];
        for content in untouched {
            let mut message = json!({"role": "user", "content": content});
            let before = message.clone();
            assert!(!strip_message(&mut message), "{before}");
            assert_eq!(message, before);
        }
        let mut answer = json!({"role": "assistant", "content": [text(&line(CONTINUATION)),
            text(&line(INTERRUPTED_MARKER)), text("go on")]});
        assert!(!strip_message(&mut answer));
    }

    /// The rule holds from its version on: an older session keeps the pair.
    #[test]
    fn only_sessions_from_its_version_on_take_the_pair_out() {
        assert_eq!(SINCE, 2);
        assert!(!applies(0));
        assert!(!applies(1));
        assert!(applies(2));
        assert!(applies(3));
    }
}
