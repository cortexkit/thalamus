//! Answers for Codex's approval and question requests while the harness has no path to ask
//! the person. Every request is refused in a form Codex reports to the model as denied, and
//! nothing is ever approved or granted. Each request is answered as soon as it is read,
//! because Codex holds the turn until a request is answered: with no reply the app-server
//! waits indefinitely (measured, `harness-step3-codex.md` §3.3).
use crate::protocol::ReverseKind;
use serde_json::{json, Value};

/// The text the model receives as the answer to each question it asks the person
/// (`item/tool/requestUserInput`). Approval replies have no free-text field in Codex 0.144.0:
/// a declined command or file change reaches the model as Codex's own "rejected by user",
/// and a declined MCP elicitation as "user rejected MCP tool call".
pub const REFUSAL_REASON: &str = "Refused: this session cannot ask the person for approvals or answers yet, so nothing was approved. Continue without it.";

/// The reply to one reverse request: `decline` for command and file-change approvals and MCP
/// elicitations, an empty turn-scoped grant for a permissions request, and `REFUSAL_REASON` as
/// the answer to every question. `params` is the request's parameters, used for question ids.
pub fn refusal(kind: &ReverseKind, params: &Value) -> Value {
    match kind {
        ReverseKind::CommandApproval | ReverseKind::FileApproval => {
            json!({"decision": "decline"})
        }
        ReverseKind::PermissionsApproval => json!({"permissions": {}, "scope": "turn"}),
        ReverseKind::McpElicitation => json!({"action": "decline", "content": null, "_meta": null}),
        ReverseKind::UserInput => {
            let answers: serde_json::Map<String, Value> = params["questions"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|question| question["id"].as_str())
                .map(|id| (id.to_owned(), json!({"answers": [REFUSAL_REASON]})))
                .collect();
            json!({ "answers": answers })
        }
    }
}

#[cfg(test)]
mod tests;
