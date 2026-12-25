//! Reasoning of a reply that its served message doesn't hold: the llm-runner contract's display
//! fact `display_reasoning`. There are two kinds:
//!
//! - Antigravity's agent stores a reply's thinking in the reply's step, but outside its parts. The
//!   served body leaves it out and stays as it is: its digest is the step's identity, and its
//!   parts are named by their places.
//! - A change of harness leaves out reasoning that has no signature usable in the new session. The
//!   runner keeps it beside the moved message
//!   ([`super::store::moved_messages::Beside::left_out`]).
//!
//! The words are never sent to a model, and never leave as anything but reasoning: a provider can
//! suspend an account that sends a model's thinking back as plain text.
//!
//! While the message is in use, only people's apps get them:
//!
//! - on a `session.read` entry that asks for display facts, as the member [`FIELD`];
//! - on a display row, as reasoning parts in their places;
//! - live, on Antigravity, as `reasoning_delta` events of the part [`PART`].
//!
//! They are in no other answer about such a message, and take no message number. A move package
//! and a sealed message have them as ordinary reasoning without a signature. The compaction
//! provider reads that of a sealed message in `session.entries`, as it does all reasoning.
use super::store::moved_messages::Beside;
use super::{Refusal, Runner};
use cortexkit_role_llm_runner::display::{self, DisplayPart, DisplayRow, ProjectionFacts};
use cortexkit_role_llm_runner::read::DisplayReasoning;
use cortexkit_role_llm_runner::serializer_profile::GEMINI_STEPS;
use serde_json::Value;

/// The part that Antigravity's thinking is shown under, live and stored. The body's own parts are
/// numbered.
pub const PART: &str = "thought";

/// How the name of a block starts that a change of harness left out of its message. Its place in
/// the list follows.
const LEFT_OUT: &str = "left_out:";

/// The member of a read entry, beside its `message`.
pub const FIELD: &str = "display_reasoning";

/// The name of the block at `place` among those that a change of harness left out of a message.
pub(super) fn left_out(place: usize) -> String {
    format!("{LEFT_OUT}{place}")
}

/// Whether `part` names a block that stands beside its message. No harness has such a name for a
/// part that it stores.
pub(super) fn is_beside(part: &str) -> bool {
    part == PART || part.starts_with(LEFT_OUT)
}

impl Runner {
    /// Whether readers get reasoning from beside a message. A test can turn it off, to compare
    /// every other answer with what it is without.
    pub fn serves_thinking(&self) -> bool {
        #[cfg(any(test, feature = "test-seams"))]
        if let Some(on) = *self
            .thinking_for_test
            .lock()
            .unwrap_or_else(|p| p.into_inner())
        {
            return on;
        }
        true
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub fn serve_thinking_for_test(&self, on: bool) {
        *self
            .thinking_for_test
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some(on);
    }

    /// The reasoning that stands beside the message with body `message`. `moved` is what the
    /// runner keeps beside a message that came from another harness.
    pub(super) fn reasoning_beside(
        &self,
        session_ref: &str,
        message: &Value,
        moved: Option<&Beside>,
    ) -> Result<Vec<DisplayReasoning>, Refusal> {
        if !self.serves_thinking() {
            return Ok(Vec::new());
        }
        if let Some(moved) = moved {
            return Ok(moved.left_out.clone());
        }
        if message["kind"] != "model" || !super::read::gemini_body(message) {
            return Ok(Vec::new());
        }
        // A store that can't be read refuses the read. Without the thinking, a message could be
        // sealed for good as if it had none.
        let thinking = self.store.snapshot(session_ref, |tx| {
            let Some(reader) = tx.recorded_reader()? else {
                return Ok(None);
            };
            reader
                .thinking(message)
                .map_err(rusqlite::Error::InvalidParameterName)
        })?;
        // The agent's thinking comes before everything else in its step.
        let thinking = thinking.map(|text| DisplayReasoning::new(PART, 0, text));
        Ok(thinking.into_iter().collect())
    }
}

/// Put `blocks` into `row`, the projection of `message`, where the contract places them. The
/// row's other parts and its text stay as they are.
pub(super) fn show(
    row: &mut DisplayRow,
    profile: &str,
    message: &Value,
    blocks: &[DisplayReasoning],
) -> Result<(), Refusal> {
    if blocks.is_empty() {
        return Ok(());
    }
    let profile = match profile {
        crate::compaction::GEMINI_SERIALIZER_PROFILE => GEMINI_STEPS,
        profile => profile,
    };
    // Only the order counts, so the calls' arguments and results are cut to nothing.
    let limits = display::Limits::new(0, 0, 0);
    let facts = ProjectionFacts::default().with_display_reasoning(blocks);
    let placed = display::project_with_facts(profile, message, Some(&limits), &facts)
        .map_err(|_| Refusal::transient("host display projection unavailable"))?;
    let mut own = std::mem::take(&mut row.parts).into_iter();
    for part in placed.parts {
        if is_beside(part.part()) {
            row.parts.push(part);
        } else {
            row.parts.extend(own.next());
        }
    }
    row.parts.extend(own);
    Ok(())
}

/// Take the blocks from beside the message out of `row`. Answers whether it had any.
pub(super) fn hide(row: &mut DisplayRow) -> bool {
    let shown = row.parts.len();
    row.parts
        .retain(|part| !matches!(part, DisplayPart::Reasoning(text) if is_beside(&text.part)));
    row.parts.len() < shown
}
