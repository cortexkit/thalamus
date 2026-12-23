//! Closed messages as the rows of a sealed file, and back.
//!
//! The rows are made and read by `broca-neutral`, the one converter that Model Runner and this
//! crate share, so that a message never depends on which program stored it. What is here says how
//! a closed message goes through it: its results stay where the harness has them, and no
//! provider's signature is kept, because a closed message is never sent to a model again.

#[cfg(test)]
mod tests;

use broca_neutral::{convert, restore, Options, Results, Row, Signatures, Unstored};
use cortexkit_role_compaction::part::PartBody;
use serde_json::Value;

use crate::{unsupported, ArchiveError, ClosedMessage};

/// A closed message in the form in which a file gives it back: parts have the ids of their
/// blocks, and what no reader misses is taken away. Normalizing twice changes nothing.
pub fn normalize(message: ClosedMessage) -> Result<ClosedMessage, ArchiveError> {
    if message.tag_base.is_none() {
        // The shared form allows it for a chat without numbers and then counts by itself. Here
        // that would give an old message a number that no model ever saw.
        return Err(unsupported(
            message.entry.ordinal,
            "a closed message says no part number before it",
        ));
    }
    let mut message = broca_neutral::normalize(message, &Signatures::Drop)?;
    mark_provider_calls(&mut message);
    Ok(message)
}

/// The rows of a page, one for each message under its own number. The page must end on a whole
/// tool turn. `tag_before` is the highest `§N§` number of any message before it. A message that
/// the rows can't hold in full is refused by its number.
pub(crate) fn encode(page: Vec<ClosedMessage>, tag_before: u64) -> Result<Vec<Row>, ArchiveError> {
    let page = page.into_iter().map(normalize);
    let page = page.collect::<Result<Vec<_>, _>>()?;
    let Some(first) = page.first().map(|message| message.entry.ordinal) else {
        return Ok(Vec::new());
    };
    let options = Options {
        first,
        tag_before,
        results: Results::Inline,
        signatures: Signatures::Drop,
        unstored: Unstored::Refuse,
    };
    Ok(convert(page, options)?.rows)
}

/// The messages of `rows`, which must start at the first row of a tool turn and end at the last
/// row of one.
pub(crate) fn decode(rows: &[Row]) -> Result<Vec<ClosedMessage>, ArchiveError> {
    let mut messages = restore(rows)?;
    messages.iter_mut().for_each(mark_provider_calls);
    Ok(messages)
}

/// Say beside each call that the model provider ran itself that it did. The runner contract
/// promises it for every closed row (`sealed_history.provider_executed`). The shared form takes it
/// off, because the call's part says it too.
fn mark_provider_calls(message: &mut ClosedMessage) {
    let calls = message
        .entry
        .parts
        .iter()
        .filter_map(|part| match &part.body {
            PartBody::Tool(tool) => Some(tool.provider_executed),
            _ => None,
        });
    // One item for each call, in order.
    let times = message.facts.get_mut("tool_times");
    let times = times.and_then(Value::as_array_mut).into_iter().flatten();
    for (time, by_provider) in times.zip(calls) {
        if by_provider {
            time["provider_executed"] = Value::Bool(true);
        }
    }
}
