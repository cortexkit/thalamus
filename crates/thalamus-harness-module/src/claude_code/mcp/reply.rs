//! What Claude Code is answered for a plan tool call: the lane's reply in MCP's result
//! shape, and how long the call may run. Both follow the OpenCode 2 plugin and the Pi
//! extension (`toolResult` and `deadline` in opencode2-plugin/thalamus/index.ts,
//! `piResult` and `deadline` in pi-extension/thalamus/head/tools.ts), so the model reads
//! a plan tool's result the same way on every host.
use crate::native_tools::Outcome;
use serde_json::{json, Value};
use std::time::Duration;

/// Only the runner knows whether this tool provider sends keepalives. The MCP guard must
/// accommodate the longest possible wait, not cut a healthy call short.
const UNDECLARED_CALL_MS: u64 = cortexkit_role_tool_provider::catalog::REPLY_MAX_MS;
/// Added to every bound, so a tool's own limit, which the runner enforces, ends the call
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

// Crate split compatibility: use the runner codec when Claude Code is a crate.
pub(super) use crate::runner::store::entry_codec::anthropic_formats::refusal;

/// A keyed call whose outcome the server could not retrieve from the lane.
pub(super) fn lost_lane(cause: &str) -> Value {
    json!({"result": Outcome::unknown("result_lost", json!({"cause": cause}))})
}

/// The lane's settled `answer` to a call of `tool`, as MCP's tool result.
pub(crate) fn result(answer: &Value, tool: &Value) -> Value {
    if answer["accepted"] == false {
        let mut result = refusal(answer["reason"].as_str().unwrap_or("tool_refused"));
        if let Some(code) = answer["code"].as_str() {
            result["_meta"] = json!({"code": code});
        }
        return result;
    }
    outcome_result(&answer["result"], tool["module_id"].as_str())
}

use crate::runner::store::entry_codec::anthropic_formats::outcome_result;
