//! One identity projection for attribution, call pages, display rows and live events.
use super::*;
use cortexkit_role_llm_runner::read::ToolCallAttribution;

/// The durable key of an OpenCode 2 tool call, once it was handed to execution:
/// `<message id>/<call id>`. OpenCode 2 keeps no id of its own for a call: a tool item's
/// `id` is the model's call id, which a model may reuse in a later step, so the key
/// names the assistant message too. The OpenCode 2 plugin sends the same key when it
/// runs the call in the module, so the dispatch record and every projection agree.
pub(crate) fn opencode2_key(message: &Value, item: &Value) -> Option<String> {
    let handed = matches!(
        item["state"]["status"].as_str(),
        Some("running" | "completed" | "error")
    );
    let message = message["id"].as_str().filter(|id| !id.is_empty())?;
    let call = item["id"].as_str().filter(|id| !id.is_empty())?;
    handed.then(|| format!("{message}/{call}"))
}

/// An OpenCode 2 message's tool items, in the order the model sees them.
fn opencode2_tools(message: &Value) -> impl Iterator<Item = &Value> {
    message["content"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|item| item["type"] == "tool")
}

/// Pending arguments are not prepared yet. Once OpenCode hands the durable part
/// to execution, its id names that call independently of a reused model callID.
pub(super) fn key(part: &Value) -> Option<&str> {
    matches!(
        part["state"]["status"].as_str(),
        Some("running" | "completed" | "error")
    )
    .then(|| part["id"].as_str().filter(|key| !key.is_empty()))
    .flatten()
}

pub(super) fn attribution(
    tx: &store::Tx<'_>,
    message: &Value,
) -> rusqlite::Result<Vec<ToolCallAttribution>> {
    if message["content"].is_array() {
        return opencode2_tools(message)
            .filter_map(|item| item["id"].as_str().map(|id| (item, id)))
            .map(|(item, id)| {
                let mut call = ToolCallAttribution::new(id);
                if let Some(key) = opencode2_key(message, item) {
                    if let Some((module, _)) = tx.call_dispatch(&key)? {
                        call.dispatched_to = Some(module);
                        call.indeterminate = item["state"]["status"] == "running";
                    }
                    call.call_key = Some(key);
                }
                Ok(call)
            })
            .collect();
    }
    message["parts"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|part| part["type"] == "tool")
        .filter_map(|part| part["callID"].as_str().map(|id| (part, id)))
        .map(|(part, id)| {
            let mut call = ToolCallAttribution::new(id);
            if let Some(key) = key(part) {
                call.call_key = Some(key.into());
                if let Some((module, _)) = tx.call_dispatch(key)? {
                    call.dispatched_to = Some(module);
                    call.indeterminate = part["state"]["status"] == "running";
                }
            }
            Ok(call)
        })
        .collect()
}

pub(super) fn display(
    tx: &store::Tx<'_>,
    message: &Value,
    row: &mut cortexkit_role_llm_runner::display::DisplayRow,
) -> rusqlite::Result<()> {
    if message["content"].is_array() {
        let shown = row.parts.iter_mut().filter_map(|part| match part {
            cortexkit_role_llm_runner::display::DisplayPart::ToolCall(call) => Some(call),
            _ => None,
        });
        for (item, call) in opencode2_tools(message).zip(shown) {
            // A call no tool answered says why, as its tool time does.
            if let Some(why) = super::read::opencode2_unanswered(item) {
                call.unanswered = Some(why.to_owned());
            }
            call.call_key = opencode2_key(message, item);
            call.schema_pin = call
                .call_key
                .as_deref()
                .map(|key| tx.call_dispatch(key))
                .transpose()?
                .flatten()
                .map(|(_, pin)| pin);
        }
        return Ok(());
    }
    let parts = message["parts"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|part| part["type"] == "tool");
    let shown = row.parts.iter_mut().filter_map(|part| match part {
        cortexkit_role_llm_runner::display::DisplayPart::ToolCall(call) => Some(call),
        _ => None,
    });
    for (part, call) in parts.zip(shown) {
        call.call_key = key(part).map(str::to_owned);
        call.schema_pin = call
            .call_key
            .as_deref()
            .map(|key| tx.call_dispatch(key))
            .transpose()?
            .flatten()
            .map(|(_, pin)| pin);
    }
    Ok(())
}
