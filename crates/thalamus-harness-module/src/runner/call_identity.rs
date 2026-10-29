//! One identity projection for attribution, call pages, display rows and live events.
use super::*;
use cortexkit_role_llm_runner::read::ToolCallAttribution;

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
