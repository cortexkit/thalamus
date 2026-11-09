//! A steer on Claude Code, as apps read it.
//!
//! Claude Code 2.1.318 hands the model a steer that joins a running turn as a `role:
//! system` message of its own: [`STEER_WRAPPER`], the steer's words, then [`STEER_TAIL`]
//! (`claude_code::stream::prompt_text::steer_words`). The session's history holds that
//! message as Claude Code sent it, so its entry is a system message with no sender. The
//! reads apps use (`session.read` pages, `session.history` entries and display rows) serve
//! such an entry as the sender's own message instead, when it is tied to the send: the
//! delivery of a send that joined the run (`step`) landed at that entry, and its text is
//! exactly the words. The entry is then `role: user`, with that send's sender,
//! `client_message_id` and `send_id`, and its display row has one part, `"0"`, holding the
//! words alone. Claude Code's wrapper stays out of the row: the stored message is one block
//! under the one part key `"0"`, and splitting it would need part keys no stored message
//! has.
//!
//! Nothing else changes: the stored message, its compaction entry (`session.entries`), its
//! digests, its id and ordinal, and the requests the model gets stay as Claude Code wrote
//! them. A wrapper no recorded steer matches stays a system message.
//!
//! [`STEER_WRAPPER`]: crate::claude_code::stream::prompt_text::STEER_WRAPPER
//! [`STEER_TAIL`]: crate::claude_code::stream::prompt_text::STEER_TAIL
use super::store::records::SendFacts;
use super::{Refusal, Runner, SessionRecord};
use cortexkit_role_llm_runner::display::{DisplayPart, DisplayRow, TextPart};
use serde_json::Value;

/// A steer's message as apps read it: the steer's words and the facts of the send that
/// wrote them.
pub(super) struct SteerRow {
    pub words: String,
    pub facts: SendFacts,
}

impl Runner {
    /// Entry `mid` of `session`, whose role the index recorded as `role` and whose message
    /// reads as `message`, as a steer's message apps read ([`SteerRow`]), or `None` when it
    /// isn't one: on any host but Claude Code, for any message but Claude Code's mid-turn
    /// message for one steer, and when no send that joined the run landed at it with
    /// exactly its words.
    pub(super) fn steer_row(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        role: &str,
        mid: &str,
        message: &Value,
    ) -> Result<Option<SteerRow>, Refusal> {
        if session.harness != crate::claude_code::HARNESS || role != "system" {
            return Ok(None);
        }
        let Some(words) = crate::claude_code::stream::prompt_text::steer_words(message) else {
            return Ok(None);
        };
        let facts = self
            .store
            .snapshot(session_ref, |tx| tx.message_send_facts(mid))?;
        let joined = facts.delivered_as.as_deref()
            == Some(cortexkit_role_llm_runner::send::delivered_as::STEP);
        Ok(
            (joined && facts.sender.is_some() && facts.text.as_deref() == Some(words)).then(|| {
                SteerRow {
                    words: words.to_owned(),
                    facts,
                }
            }),
        )
    }
}

/// `row`, the display row projected from a steer's stored message, as apps read it: a
/// user row of one text part `"0"` holding the steer's words alone.
pub(super) fn project(row: &mut DisplayRow, steer: &SteerRow) {
    row.role = "user".to_owned();
    row.parts = vec![DisplayPart::Text(TextPart::new("0", steer.words.clone()))];
    row.text = steer.words.clone();
}
