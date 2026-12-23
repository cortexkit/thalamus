//! The model's thinking on Antigravity, which its agent stores in the same step as the reply.
//!
//! The served body of a step leaves the thinking out, and stays as it is: its digest is the
//! step's identity, and its parts are named by their places. So the thinking is read apart
//! from the body and served beside it, only to people's apps:
//!
//! - on a `session.read` entry that asks for display facts, as the member [`FIELD`];
//! - on a display row, as a reasoning part named [`PART`] before the others;
//! - live, as `reasoning_delta` events of the same part.
//!
//! It is in no other answer, takes no message number and is never sent to the model.
use super::{Refusal, Runner};
use cortexkit_role_llm_runner::display::{DisplayPart, DisplayRow, TextPart};
use serde::Serialize;
use serde_json::Value;

/// Whether readers get the thinking. Off until the llm-runner contract allows the extra
/// member of a read entry and the extra part of a display row. While it is off the live
/// events carry none either: words that disappear once their step is stored would read as a
/// fault.
pub const SERVED: bool = false;

/// The part the thinking is shown under, live and stored. The body's own parts are numbered.
pub const PART: &str = "thought";

/// The member of a read entry, beside its `message`: a list of [`DisplayReasoning`]. The
/// entry's field has the same name.
pub const FIELD: &str = "display_reasoning";

/// Reasoning the stored message lacks and readers show with it.
#[derive(Serialize)]
pub(super) struct DisplayReasoning {
    /// The part its live words had; never one of the stored message's parts.
    part: &'static str,
    /// The place among the stored parts of the one it stood in front of.
    before: u32,
    text: String,
}

impl DisplayReasoning {
    /// An Antigravity step's thinking, which comes before everything else in the step.
    pub fn thinking(text: String) -> Self {
        Self {
            part: PART,
            before: 0,
            text,
        }
    }
}

impl Runner {
    pub fn serves_thinking(&self) -> bool {
        #[cfg(any(test, feature = "test-seams"))]
        if let Some(on) = *self
            .thinking_for_test
            .lock()
            .unwrap_or_else(|p| p.into_inner())
        {
            return on;
        }
        SERVED
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub fn serve_thinking_for_test(&self, on: bool) {
        *self
            .thinking_for_test
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some(on);
    }

    /// The thinking stored with the step whose body is `message`; `None` for a step without
    /// any, on every other harness, and while it isn't served.
    pub(super) fn thinking_of(
        &self,
        session_ref: &str,
        message: &Value,
    ) -> Result<Option<String>, Refusal> {
        if !self.serves_thinking()
            || message["kind"] != "model"
            || !super::read::gemini_body(message)
        {
            return Ok(None);
        }
        Ok(self.store.snapshot(session_ref, |tx| {
            tx.content_reader()?
                .thinking(message)
                .map_err(rusqlite::Error::InvalidParameterName)
        })?)
    }
}

/// Put `text` before the other parts of `row`. The row's own text stays the answer alone.
pub(super) fn show(row: &mut DisplayRow, text: String) {
    row.parts
        .insert(0, DisplayPart::Reasoning(TextPart::new(PART, text)));
}
