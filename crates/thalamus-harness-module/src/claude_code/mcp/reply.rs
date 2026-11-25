//! What Claude Code is answered for a plan tool call: the lane's reply in MCP's result
//! shape, and how long the call may run. Both follow the OpenCode 2 plugin and the Pi
//! extension (`toolResult` and `deadline` in opencode2-plugin/thalamus/index.ts,
//! `piResult` and `deadline` in pi-extension/thalamus/head/tools.ts), so the model reads
//! a plan tool's result the same way on every host.
use crate::native_tools::{Outcome, OUTCOME_UNKNOWN_MESSAGE};
use serde_json::{json, Value};
use std::time::Duration;

/// How long a call whose tool declares no bound may run.
const UNDECLARED_CALL_MS: u64 = 10 * 60_000;
/// Added to every bound, so a tool's own limit, which the lane enforces, ends the call
/// first and its own answer is the one the model reads.
const REPLY_MARGIN_MS: u64 = 30_000;

/// How long the call of `tool` with `args` may run: its declared limit (`reply.max_ms`),
/// or for a tool that holds a call as long as an argument asks (`reply.hold_argument`),
/// that hold and its grace, never past the limit.
pub(super) fn bound(tool: &Value, args: &Value) -> Duration {
    let reply = &tool["reply"];
    let Some(max) = reply["max_ms"].as_u64() else {
        return Duration::from_millis(UNDECLARED_CALL_MS + REPLY_MARGIN_MS);
    };
    let hold = &reply["hold_argument"];
    if !hold.is_object() {
        return Duration::from_millis(max.saturating_add(REPLY_MARGIN_MS));
    }
    let asked = hold["name"]
        .as_str()
        .and_then(|name| args[name].as_u64())
        .filter(|ms| *ms >= 1);
    let held = asked.or(hold["default_ms"].as_u64()).unwrap_or(max);
    let grace = hold["grace_ms"].as_u64().unwrap_or(0);
    Duration::from_millis(
        held.saturating_add(grace)
            .min(max)
            .saturating_add(REPLY_MARGIN_MS),
    )
}

/// A call that ended without a result: the model reads `text` as its error.
pub(super) fn refusal(text: &str) -> Value {
    json!({"content": [{"type": "text", "text": text}], "isError": true})
}

/// A keyed call whose outcome the server could not retrieve from the lane.
pub(super) fn lost_lane(cause: &str) -> Value {
    json!({"result": Outcome::unknown("result_lost", json!({"cause": cause}))})
}

/// The lane's settled `answer` to a call of `tool`, as MCP's tool result.
pub(super) fn result(answer: &Value, tool: &Value) -> Value {
    if answer["accepted"] == false {
        return refusal(answer["reason"].as_str().unwrap_or("tool_refused"));
    }
    outcome_result(&answer["result"], tool["module_id"].as_str())
}

/// A settled outcome as MCP's tool result, also used to measure a recorded reply's text.
pub(crate) fn outcome_result(outcome: &Value, provider: Option<&str>) -> Value {
    match outcome["outcome"].as_str() {
        Some("completed") => completed(&outcome["result"]),
        Some("outcome_unknown") => {
            let mut outcome = outcome.clone();
            outcome["message"] = json!(OUTCOME_UNKNOWN_MESSAGE);
            refusal(&outcome.to_string())
        }
        Some("provider_unavailable") => {
            let provider = provider
                .or(outcome["provider"].as_str())
                .unwrap_or("unknown");
            refusal(&format!("provider_unavailable: {provider}"))
        }
        Some(_) => refusal(&outcome.to_string()),
        None => refusal(&json!({"outcome": "invalid_reply"}).to_string()),
    }
}

/// A provider's result: text and images in order, and its structured content as given.
fn completed(result: &Value) -> Value {
    let mut answer = completed_content(result);
    if result["isError"] == true {
        answer["isError"] = json!(true);
    }
    answer
}

fn completed_content(result: &Value) -> Value {
    if let Some(text) = result.as_str() {
        return json!({"content": [{"type": "text", "text": text}]});
    }
    if let Some(text) = result["output"].as_str() {
        return json!({"content": [{"type": "text", "text": text}]});
    }
    if let Some(parts) = result["content"].as_array() {
        let content: Vec<Value> = parts
            .iter()
            .filter_map(|part| match part["type"].as_str() {
                Some("text") => part["text"]
                    .as_str()
                    .map(|text| json!({"type": "text", "text": text})),
                Some("image") => match (part["data"].as_str(), part["mimeType"].as_str()) {
                    (Some(data), Some(mime)) => {
                        Some(json!({"type": "image", "data": data, "mimeType": mime}))
                    }
                    _ => None,
                },
                _ => None,
            })
            .collect();
        let mut answer = json!({"content": content});
        if let Some(structured) = result.get("structuredContent") {
            answer["structuredContent"] = structured.clone();
        }
        return answer;
    }
    json!({"content": [{"type": "text", "text": result.to_string()}]})
}
