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

/// Whether `message` is a Pi journal entry: an id and type at the top level, and the
/// RFC 3339 `timestamp` Pi writes on every entry (an OpenCode 2 row has `time` instead).
pub(crate) fn is_pi_entry(message: &Value) -> bool {
    message.get("info").is_none() && message["type"].is_string() && message["timestamp"].is_string()
}

/// A Pi assistant entry's tool calls (its `toolCall` content blocks), in the order the
/// model wrote them.
pub(crate) fn pi_calls(entry: &Value) -> impl Iterator<Item = &Value> {
    entry["message"]["content"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|block| block["type"] == "toolCall")
}

/// The durable key of a Pi tool call: `<assistant entry id>/<call id>`, the same shape as
/// OpenCode 2's and for the same reason: the call id is the model's, which a model may
/// reuse in a later step, and the entry id tells the two apart. Pi hands every call of a
/// reply that stopped to use tools to execution once that reply is stored, so such a
/// reply's calls have keys and any other reply's calls (cut off before Pi ran them) have
/// none.
pub(crate) fn pi_key(entry: &Value, call: &str) -> Option<String> {
    let entry_id = entry["id"].as_str().filter(|id| !id.is_empty())?;
    (entry["message"]["stopReason"] == "toolUse" && !call.is_empty())
        .then(|| format!("{entry_id}/{call}"))
}

/// Where a Pi call was dispatched and the schema pin it ran under. The extension names a
/// plan tool call by its key when it runs it in the module, and the dispatch is recorded
/// under that key; an older extension named it by the call id alone, so a call it ran is
/// found under that id.
pub(crate) fn pi_dispatch(
    tx: &store::Tx<'_>,
    key: &str,
    call: &str,
) -> rusqlite::Result<Option<(String, String)>> {
    match tx.call_dispatch(key)? {
        Some(found) => Ok(Some(found)),
        None => tx.call_dispatch(call),
    }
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

pub(super) fn attribution_for_entry(
    tx: &store::Tx<'_>,
    message: &Value,
    mid: &str,
) -> rusqlite::Result<Vec<ToolCallAttribution>> {
    if message["role"] == "assistant"
        && message.get("id").is_none()
        && message["content"]
            .as_array()
            .is_some_and(|blocks| blocks.iter().any(|block| block["type"] == "tool_use"))
    {
        return Ok(message["content"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|block| block["type"] == "tool_use")
            .filter_map(|block| block["id"].as_str())
            .map(|id| {
                let mut call = ToolCallAttribution::new(id);
                call.call_key = Some(format!("{mid}/{id}"));
                call
            })
            .collect());
    }
    attribution(tx, message)
}

pub(super) fn attribution(
    tx: &store::Tx<'_>,
    message: &Value,
) -> rusqlite::Result<Vec<ToolCallAttribution>> {
    if is_pi_entry(message) {
        let mid = message["id"].as_str().unwrap_or_default();
        return pi_calls(message)
            .filter_map(|block| block["id"].as_str())
            .map(|id| {
                let mut call = ToolCallAttribution::new(id);
                if let Some(key) = pi_key(message, id) {
                    if let Some((module, _)) = pi_dispatch(tx, &key, id)? {
                        call.dispatched_to = Some(module);
                        // Pi stores a call's result as an entry of its own, so the reply
                        // holding the call can't say whether it was answered. A call the
                        // runner still holds as running has no answer yet.
                        call.indeterminate = tx.live_tool(mid, id)?.is_some();
                    }
                    call.call_key = Some(key);
                }
                Ok(call)
            })
            .collect();
    }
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
    if is_pi_entry(message) {
        for (block, call) in pi_calls(message).zip(row.tool_calls_mut()) {
            let Some(id) = block["id"].as_str() else {
                continue;
            };
            call.call_key = pi_key(message, id);
            call.schema_pin = match &call.call_key {
                Some(key) => pi_dispatch(tx, key, id)?.map(|(_, pin)| pin),
                None => None,
            };
        }
        return Ok(());
    }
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
