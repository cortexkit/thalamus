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

pub mod prompt_text;

/// The stdin line delivering `text` as a prompt under `uuid`. The text goes as
/// [`prompt_text::to_claude_code`] writes it, so Claude Code never takes a person's text
/// for one of its own commands.
pub fn prompt_line(uuid: &str, text: &str) -> String {
    json!({
        "type": "user",
        "message": {"role": "user", "content": prompt_text::to_claude_code(text)},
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
/// one that was stopped; anything else failed. A turn that failed on an API error gets
/// the class the runner contract gives that error ([`api_error`]); any other failure keeps
/// class `provider` with Claude Code's reason as its code.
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
    if let Some(error) = api_error(result, &message) {
        return TurnEnding::Failed(Box::new(error));
    }
    TurnEnding::Failed(Box::new(cortexkit_role_llm_runner::run::RunError::new(
        "provider",
        message,
        if code.is_empty() { "error" } else { code },
    )))
}

/// The run error of a turn that ended on an API error, read from the structured fields
/// Claude Code puts on its `result` (never from the message text): the HTTP status
/// (`api_error_status`), or for a request that got no answer, the typed kind
/// (`api_error`). The class tells a reader what a retry means: `transient` may clear by
/// itself, `auth_required` needs a sign-in, and `permanent` fails the same way until
/// something changes. The provider code is the
/// contract's own where it names one, else Claude Code's own name for the failure (the
/// names its `api_retry` events use); its finer kind, when it gives one, is kept as the
/// detail code. `None` when the turn didn't end on an API error. The wait the provider
/// asked for isn't on the `result`: the host adds it from the gateway's view of the
/// refusal.
fn api_error(result: &Value, message: &str) -> Option<cortexkit_role_llm_runner::run::RunError> {
    use cortexkit_role_llm_runner::errors::provider_codes as codes;
    let reason = result["terminal_reason"].as_str().unwrap_or_default();
    let kind = result["api_error"].as_str().filter(|kind| !kind.is_empty());
    let Some(status) = result["api_error_status"]
        .as_u64()
        .and_then(|status| u16::try_from(status).ok())
    else {
        // No answer came: Claude Code couldn't reach the gateway, or the answer stopped.
        let kind = kind.filter(|kind| {
            matches!(
                *kind,
                "connection_failed" | "no_response" | "stream_idle_timeout"
            )
        })?;
        return Some(cortexkit_role_llm_runner::run::RunError::new(
            "transient",
            message,
            kind,
        ));
    };
    let (class, code) = match status {
        429 => ("transient", "rate_limit"),
        529 => ("transient", "overloaded"),
        408 => ("transient", codes::RESPONSE_DEADLINE),
        500..=599 => ("transient", "server_error"),
        401 | 403 => ("auth_required", "authentication_failed"),
        400 if reason == "prompt_too_long" => ("permanent", codes::CONTEXT_OVERFLOW),
        400..=499 => ("permanent", "invalid_request"),
        _ => ("provider", "api_error"),
    };
    let mut error = cortexkit_role_llm_runner::run::RunError::new(class, message, code);
    error.status = Some(status);
    error.provider_detail_code = kind
        .or_else(|| {
            result["api_error_code"]
                .as_str()
                .filter(|code| !code.is_empty())
        })
        .or_else(|| (!reason.is_empty()).then_some(reason))
        .map(str::to_owned);
    Some(error)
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
        // A text Claude Code would take for one of its commands goes with the mark in
        // front.
        let line: Value = serde_json::from_str(&prompt_line("u-2", "/clear")).unwrap();
        assert_eq!(line["message"]["content"], "\u{E000}/clear");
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

    /// A turn that ended on an API error gets the runner contract's class from the status
    /// Claude Code reports on its `result`, never from its message: here every message
    /// names the wrong cause. The status and Claude Code's finer kind come along.
    #[test]
    fn api_errors_take_the_contract_class_from_their_status() {
        let failed = |fields: Value| {
            let mut result = json!({"type": "result", "subtype": "success", "is_error": true,
                "terminal_reason": "api_error", "stop_reason": "stop_sequence",
                "result": "API Error: Request rejected (429) · overloaded, sign in again"});
            for (name, value) in fields.as_object().unwrap() {
                result[name] = value.clone();
            }
            match ending(&result) {
                TurnEnding::Failed(error) => *error,
                other => panic!("a failed turn, not {other:?}"),
            }
        };
        for (status, class, code) in [
            (429, "transient", "rate_limit"),
            (529, "transient", "overloaded"),
            (500, "transient", "server_error"),
            (503, "transient", "server_error"),
            (408, "transient", "response_deadline"),
            (401, "auth_required", "authentication_failed"),
            (403, "auth_required", "authentication_failed"),
            (400, "permanent", "invalid_request"),
            (404, "permanent", "invalid_request"),
        ] {
            let error = failed(json!({"api_error_status": status}));
            assert_eq!(
                (error.class.as_str(), error.provider_code.as_str()),
                (class, code),
                "status {status}"
            );
            assert_eq!(error.status, Some(status));
            assert_eq!(error.provider_detail_code.as_deref(), Some("api_error"));
            assert_eq!(error.retry_after_secs, None);
            assert!(error.message.starts_with("API Error"), "{}", error.message);
        }
        // A prompt longer than the model's window is the contract's context overflow.
        let long = failed(json!({"api_error_status": 400, "terminal_reason": "prompt_too_long"}));
        assert_eq!(
            (long.class.as_str(), long.provider_code.as_str()),
            ("permanent", "context_overflow")
        );
        assert_eq!(
            long.provider_detail_code.as_deref(),
            Some("prompt_too_long")
        );
        // Claude Code's typed kind, or else the server's own code, is the finer detail.
        let spent = failed(
            json!({"api_error_status": 429, "api_error": "usage_limit_reached",
            "api_error_code": "rate_limited"}),
        );
        assert_eq!(spent.class, "transient");
        assert_eq!(
            spent.provider_detail_code.as_deref(),
            Some("usage_limit_reached")
        );
        let coded = failed(json!({"api_error_status": 400, "api_error_code": "bad_tool"}));
        assert_eq!(coded.provider_detail_code.as_deref(), Some("bad_tool"));
        // No answer came at all: a passing failure, named by Claude Code's kind.
        let unanswered = failed(json!({"api_error": "no_response"}));
        assert_eq!(
            (unanswered.class.as_str(), unanswered.provider_code.as_str()),
            ("transient", "no_response")
        );
        assert_eq!(unanswered.status, None);
        // Without a status or a kind it knows, the turn's failure stays as it was.
        let other = failed(json!({"api_error": "pdf_too_large"}));
        assert_eq!(
            (other.class.as_str(), other.provider_code.as_str()),
            ("provider", "api_error")
        );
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
