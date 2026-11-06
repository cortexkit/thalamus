//! Claude Code 2.1.318's stream-json control, both ways: the lines the host writes to a
//! session's stdin, and the events it reads from its stdout.
//!
//! Measured on 2.1.318 (`.cortexkit/internal-docs/investigations/claude-code-2.1.318-
//! spike.md` §4, and the host's own captures): a prompt is one `user` line, and the
//! `uuid` it carries becomes the uuid of the conversation row Claude Code writes for it;
//! Claude Code then reports that prompt's progress as `command_lifecycle` events under
//! the same uuid (`queued`, `started` when the model loop takes it, then `completed` or
//! `cancelled`). A line sent while a turn runs is folded into that turn (a steer). Every
//! turn opens with `system`/`init` and closes with `result`; a `control_request` with
//! subtype `interrupt` stops the running turn.
use crate::runner::host::TurnEnding;
use serde_json::{json, Value};

/// The stdin line delivering `text` as a prompt under `uuid`.
pub fn prompt_line(uuid: &str, text: &str) -> String {
    json!({
        "type": "user",
        "message": {"role": "user", "content": text},
        "parent_tool_use_id": null,
        "session_id": "",
        "uuid": uuid,
    })
    .to_string()
}

/// The stdin line asking Claude Code to stop its running turn.
pub fn interrupt_line(request: &str) -> String {
    json!({"type": "control_request", "request_id": request, "request": {"subtype": "interrupt"}})
        .to_string()
}

/// How far Claude Code got with a prompt (`command_lifecycle.state`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Progress {
    Queued,
    Started,
    Completed,
    Cancelled,
}

/// One stdout event, as far as the host acts on it.
#[derive(Clone, Debug, PartialEq)]
pub enum Event {
    /// A turn opened (`system`/`init`).
    TurnStarted,
    /// A turn closed (`result`), and how.
    TurnEnded(TurnEnding),
    /// The prompt delivered under `uuid` moved on.
    Prompt { uuid: String, progress: Progress },
    /// The model's answer or a tool's result, which Claude Code writes to its session
    /// file as it reports them here.
    Message,
    /// Anything else: control replies, hook events, status lines.
    Other,
}

/// The event a stdout line holds; `None` for a line that isn't JSON.
pub fn event(line: &str) -> Option<Event> {
    let value: Value = serde_json::from_str(line).ok()?;
    Some(match value["type"].as_str() {
        Some("system") if value["subtype"] == "init" => Event::TurnStarted,
        Some("result") => Event::TurnEnded(ending(&value)),
        Some("command_lifecycle") => {
            let progress = match value["state"].as_str() {
                Some("queued") => Progress::Queued,
                Some("started") => Progress::Started,
                Some("completed") => Progress::Completed,
                Some("cancelled") => Progress::Cancelled,
                _ => return Some(Event::Other),
            };
            match value["command_uuid"].as_str() {
                Some(uuid) => Event::Prompt {
                    uuid: uuid.to_owned(),
                    progress,
                },
                None => Event::Other,
            }
        }
        Some("assistant" | "user") => Event::Message,
        _ => Event::Other,
    })
}

/// How a `result` event says its turn ended. `success` without an error is a turn that
/// ran to its answer; a `terminal_reason` starting `aborted` (`aborted_streaming` when
/// the interrupt came while the model was answering, `aborted_tools` while a tool ran) is
/// one that was stopped; anything else failed, with Claude Code's reason as its code.
pub fn ending(result: &Value) -> TurnEnding {
    let subtype = result["subtype"].as_str().unwrap_or_default();
    let reason = result["terminal_reason"].as_str().unwrap_or_default();
    if subtype == "success" && result["is_error"] != true {
        return TurnEnding::Completed;
    }
    if reason.starts_with("aborted") {
        return TurnEnding::Interrupted;
    }
    let code = if reason.is_empty() { subtype } else { reason };
    let message = result["result"]
        .as_str()
        .filter(|text| !text.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| format!("Claude Code ended the turn: {subtype} ({reason})"));
    TurnEnding::Failed(Box::new(cortexkit_role_llm_runner::run::RunError::new(
        "provider",
        message,
        if code.is_empty() { "error" } else { code },
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_prompt_line_carries_its_uuid_and_text() {
        let line: Value = serde_json::from_str(&prompt_line("u-1", "hi \"there\"")).unwrap();
        assert_eq!(line["type"], "user");
        assert_eq!(line["uuid"], "u-1");
        assert_eq!(
            line["message"],
            json!({"role": "user", "content": "hi \"there\""})
        );
        let line: Value = serde_json::from_str(&interrupt_line("int-1")).unwrap();
        assert_eq!(line["request"]["subtype"], "interrupt");
    }

    /// The `result` events 2.1.318 printed in the host's captures: a finished turn and an
    /// interrupted one.
    #[test]
    fn results_map_to_turn_endings() {
        let done = json!({"type": "result", "subtype": "success", "is_error": false,
            "terminal_reason": "completed", "stop_reason": "end_turn"});
        assert_eq!(ending(&done), TurnEnding::Completed);
        let stopped = json!({"type": "result", "subtype": "error_during_execution",
            "is_error": true, "terminal_reason": "aborted_streaming", "stop_reason": null});
        assert_eq!(ending(&stopped), TurnEnding::Interrupted);
        let failed = json!({"type": "result", "subtype": "error_max_turns", "is_error": true,
            "terminal_reason": "max_turns", "result": ""});
        let TurnEnding::Failed(error) = ending(&failed) else {
            panic!("a failed turn");
        };
        assert_eq!(error.provider_code, "max_turns");
        assert_eq!(error.class, "provider");
    }

    #[test]
    fn stdout_lines_become_events() {
        assert_eq!(
            event(r#"{"type":"system","subtype":"init","session_id":"s"}"#),
            Some(Event::TurnStarted)
        );
        assert_eq!(
            event(r#"{"type":"command_lifecycle","command_uuid":"u","state":"started"}"#),
            Some(Event::Prompt {
                uuid: "u".into(),
                progress: Progress::Started
            })
        );
        assert_eq!(
            event(r#"{"type":"assistant","message":{"content":[]}}"#),
            Some(Event::Message)
        );
        assert_eq!(
            event(r#"{"type":"control_response","response":{}}"#),
            Some(Event::Other)
        );
        assert_eq!(event("not json"), None);
    }
}
