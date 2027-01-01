//! The words of a step whose reply is stored already while its tools still run.
use cortexkit_role_llm_runner::display::DisplayPart;

use super::*;
use crate::runner::block_order;

/// Marks words that were taken from a stored reply. Live words of a reply that was stored since the
/// reader attached are left out of its first page, and these aren't.
const STORED: &str = "_stored";

/// Whether `event` has the mark, which readers don't get.
pub(super) fn was_stored(event: &mut Value) -> bool {
    let event = event.as_object_mut();
    event.and_then(|event| event.remove(STORED)).is_some()
}

impl Runner {
    /// The text and reasoning of message `mid` as live words, one for each part; none when the
    /// message isn't a stored reply. A reader that attaches during the step has no other way to
    /// learn them from the stream: the live parts of a reply go once it is stored.
    pub(super) fn stored_words(&self, session: &str, mid: &str) -> Result<Vec<Value>, Error> {
        let ((harness, cleaning), rows) = self.store.entries_unlocked(session, |tx| {
            let Some(session) = tx.session::<SessionGlance>()? else {
                return Ok(((String::new(), None), Vec::new()));
            };
            let rows = tx.entry_indexes_by_mid(&session.lineage, &[mid])?;
            let replies = tx.replies()?;
            let cleaning = rows.first().map(|row| replies.at(row.ordinal));
            Ok(((session.harness, cleaning), rows))
        })?;
        let reply = rows.first().filter(|row| row.role == "assistant");
        let (Some(reply), Some(cleaning)) = (reply, cleaning) else {
            return Ok(Vec::new());
        };
        let codec = store::entry_codec::for_harness(&harness)?;
        let raw: Value = serde_json::from_str(&reply.raw)?;
        let served = store::harness_content::served_message(codec.profile(), cleaning, &raw)?;
        let row = block_order::project(codec.profile(), &served, None)?;
        Ok(row
            .parts
            .into_iter()
            .filter_map(|part| {
                let (kind, part, words) = match part {
                    DisplayPart::Text(text) => ("text_delta", text.part, text.text),
                    DisplayPart::Reasoning(text) => ("reasoning_delta", text.part, text.text),
                    _ => return None,
                };
                let frame =
                    json!({"type": kind, "mid": mid, "part": part, "delta": words, STORED: true});
                (!words.is_empty()).then_some(frame)
            })
            .collect())
    }
}
