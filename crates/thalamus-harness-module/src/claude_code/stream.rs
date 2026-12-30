//! Claude Code 2.1.318's stream-json control, both ways: the lines the host writes to a
//! session's stdin, and the events it reads from its stdout.
//!
//! In measurements on 2.1.318, a prompt is one `user` line, and the
//! `uuid` it carries becomes the uuid of the conversation row Claude Code writes for it;
//! Claude Code then reports that prompt's progress as `command_lifecycle` events under
//! the same uuid (`queued`, `started` when the model loop takes it, then `completed` or
//! `cancelled`). A line sent while a turn runs is folded into that turn (a steer). Every
//! turn opens with `system`/`init` and closes with `result`; a `control_request` with
//! subtype `interrupt` stops the running turn.
use crate::runner::host::TurnEnding;
use crate::runner::host_retry::{RetryEvent, RetryScheduled, RetryTime};
use serde_json::{json, Value};

pub mod prompt_text;

/// The stdin line delivering `text` as a prompt under `uuid`, with `media`, the blocks of
/// the files its send attached ([`media_block`]), after it. The text goes as
/// [`prompt_text::to_claude_code`] writes it, so Claude Code never takes a person's text
/// for one of its own commands. A prompt with no files goes as a string, as it always
/// did; one with files goes as a block list: its text as the first block (left out when
/// the send has none), then each file's block in the order the send named them.
pub fn prompt_line(uuid: &str, text: &str, media: &[Value]) -> String {
    let content = if media.is_empty() {
        json!(prompt_text::to_claude_code(text))
    } else {
        let text = (!text.is_empty())
            .then(|| json!({"type": "text", "text": prompt_text::to_claude_code(text)}));
        Value::Array(text.into_iter().chain(media.iter().cloned()).collect())
    };
    json!({
        "type": "user",
        "message": {"role": "user", "content": content},
        "parent_tool_use_id": null,
        "session_id": "",
        "uuid": uuid,
    })
    .to_string()
}

/// The image types a prompt carries to Claude Code as `image` blocks. Claude Code 2.1.318
/// passes these on as sent when they are no larger than 2000 pixels a side (it shrinks a
/// larger one), and the models it runs take them.
pub const IMAGE_TYPES: &[&str] = &["image/png", "image/jpeg", "image/webp"];

/// The file types a prompt carries to Claude Code as `document` blocks.
pub const DOCUMENT_TYPES: &[&str] = &["application/pdf"];

/// The Messages API block type a file of type `mime` goes to Claude Code in: `image` for
/// [`IMAGE_TYPES`], `document` for [`DOCUMENT_TYPES`]. `None` for any other type: Claude
/// Code passes a block it doesn't know on unchecked and the provider refuses the request,
/// so such a file is refused before it is sent.
pub fn media_kind(mime: &str) -> Option<&'static str> {
    if IMAGE_TYPES.contains(&mime) {
        Some("image")
    } else if DOCUMENT_TYPES.contains(&mime) {
        Some("document")
    } else {
        None
    }
}

/// The block a file of type `mime` goes to Claude Code in ([`media_kind`]), its bytes
/// inline as base64. `None` for a type Claude Code isn't sent.
pub fn media_block(mime: &str, bytes: &[u8]) -> Option<Value> {
    use base64::Engine;
    Some(json!({
        "type": media_kind(mime)?,
        "source": {
            "type": "base64",
            "media_type": mime,
            "data": base64::engine::general_purpose::STANDARD.encode(bytes),
        },
    }))
}

/// The stdin line asking Claude Code to stop its running turn.
pub fn interrupt_line(request: &str) -> String {
    json!({"type": "control_request", "request_id": request, "request": {"subtype": "interrupt"}})
        .to_string()
}

/// The stdin line running `command`, one of Claude Code's own commands (a line starting
/// with `/`), under `uuid`. Written as it is: only the host ever writes a command, and a
/// person's text goes through [`prompt_line`], which keeps it from being taken for one.
pub fn command_line(uuid: &str, command: &str) -> String {
    json!({
        "type": "user",
        "message": {"role": "user", "content": command},
        "parent_tool_use_id": null,
        "session_id": "",
        "uuid": uuid,
    })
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
    Some(event_value(&value))
}

pub(crate) fn record(line: &str) -> Option<(Event, Option<RetryEvent>)> {
    let value: Value = serde_json::from_str(line).ok()?;
    let retry = if value["type"] == "system" && value["subtype"] == "api_retry" {
        #[cfg(test)]
        crate::runner::host_retry::tests::record("claude-code-event", &value);
        (|| {
            Some(RetryEvent::Scheduled(RetryScheduled {
                when: RetryTime::After(value["retry_delay_ms"].as_u64()?),
                attempt: value["attempt"].as_u64()?.try_into().ok()?,
                reason: RetryScheduled::reason(
                    value["error_status"].as_u64(),
                    value["error"].as_str(),
                ),
                status: value["error_status"].as_u64(),
            }))
        })()
    } else {
        None
    };
    Some((event_value(&value), retry))
}

fn event_value(value: &Value) -> Event {
    match value["type"].as_str() {
        Some("system") if value["subtype"] == "init" => Event::TurnStarted,
        Some("result") => Event::TurnEnded(ending(value)),
        Some("command_lifecycle") => {
            let progress = match value["state"].as_str() {
                Some("queued") => Progress::Queued,
                Some("started") => Progress::Started,
                Some("completed") => Progress::Completed,
                Some("cancelled") => Progress::Cancelled,
                _ => return Event::Other,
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
    }
}

/// How a `result` event says its turn ended. `success` without an error or a refusal
/// is a turn that ran to its answer; a `terminal_reason` starting `aborted` (`aborted_streaming` when
/// the interrupt came while the model was answering, `aborted_tools` while a tool ran) is
/// one that was stopped; anything else failed. A turn that failed on an API error gets
/// the class the runner contract gives that error ([`api_error`]); any other failure keeps
/// class `provider` with Claude Code's reason as its code.
pub fn ending(result: &Value) -> TurnEnding {
    let subtype = result["subtype"].as_str().unwrap_or_default();
    let reason = result["terminal_reason"].as_str().unwrap_or_default();
    // A refusal followed by a successful continuation has `end_turn` here. Do not
    // judge by an earlier assistant frame or change Claude Code's fallback behavior.
    let refused =
        crate::neutral::content_refusal::anthropic_terminal_refusal(result["stop_reason"].as_str());
    if subtype == "success" && result["is_error"] != true && !refused {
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
    if reason == BLOCKING_LIMIT {
        let mut error = cortexkit_role_llm_runner::run::RunError::new(
            "permanent",
            message,
            cortexkit_role_llm_runner::errors::provider_codes::CONTEXT_OVERFLOW,
        );
        error.provider_detail_code = Some(BLOCKING_LIMIT.to_owned());
        return TurnEnding::Failed(Box::new(error));
    }
    if refused {
        let mut error = cortexkit_role_llm_runner::run::RunError::new(
            "permanent",
            message,
            cortexkit_role_llm_runner::errors::provider_codes::CONTENT_FILTER,
        );
        error.provider_detail_code = Some("refusal".into());
        return TurnEnding::Failed(Box::new(error));
    }
    TurnEnding::Failed(Box::new(cortexkit_role_llm_runner::run::RunError::new(
        "provider",
        message,
        if code.is_empty() { "error" } else { code },
    )))
}

/// The `terminal_reason` Claude Code 2.1.318 ends a turn with when its own context guard
/// refuses the next request without sending it, the context it counts from its last
/// response's usage being over the model's window: it writes a `<synthetic>` answer
/// "Prompt is too long", as
/// `real_claude_code_ends_a_run_its_context_guard_refuses_as_context_overflow` shows on
/// the real binary. Like a provider's own `prompt_too_long`, it is the contract's context
/// overflow.
const BLOCKING_LIMIT: &str = "blocking_limit";

/// Whether Claude Code can only have written `line`, read as `event`, after a model request.
/// It answers some of its own commands without one, and refuses a request that it takes for
/// too long ([`BLOCKING_LIMIT`]). It announces that refusal with a `<synthetic>` answer. The
/// turn's end after it says whether it was one.
pub fn needs_a_request(event: &Event, line: &str) -> bool {
    let value = || serde_json::from_str::<Value>(line).unwrap_or_default();
    match event {
        Event::Message => {
            let value = value();
            value["type"] == "assistant" && value["message"]["model"] != "<synthetic>"
        }
        Event::TurnEnded(TurnEnding::Failed(error))
            if error.provider_detail_code.as_deref() == Some(BLOCKING_LIMIT) =>
        {
            false
        }
        Event::TurnEnded(_) => value().get("local_command").is_none(),
        _ => false,
    }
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
    let detail = kind
        .or_else(|| {
            result["api_error_code"]
                .as_str()
                .filter(|code| !code.is_empty())
        })
        .or_else(|| (!reason.is_empty()).then_some(reason))
        .map(str::to_owned);
    Some(crate::runner::read::provider_status_error(
        status,
        message.to_owned(),
        detail,
        Some(reason),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An answer that no request at the gateway led to comes from a model that Claude Code asked
    /// past the gateway. Its own refusal of a long request comes from no model.
    #[test]
    fn claude_codes_own_length_refusal_needs_no_model_request() {
        let needs = |line: Value| {
            let line = line.to_string();
            let (event, _) = record(&line).unwrap();
            needs_a_request(&event, &line)
        };
        let answer = |model: &str| {
            json!({"type": "assistant", "message": {"role": "assistant", "model": model,
                "content": [{"type": "text", "text": "Prompt is too long"}]}})
        };
        let end = |reason: &str| {
            json!({"type": "result", "subtype": "success", "is_error": true,
                "terminal_reason": reason, "result": "Prompt is too long"})
        };
        assert!(!needs(answer("<synthetic>")));
        assert!(!needs(end(BLOCKING_LIMIT)));
        assert!(needs(answer("claude-opus-5-6")));
        assert!(needs(end("model_error")));
        assert!(needs(end("completed")));
    }

    #[test]
    fn a_prompt_line_carries_its_uuid_and_text() {
        let line: Value = serde_json::from_str(&prompt_line("u-1", "hi \"there\"", &[])).unwrap();
        assert_eq!(line["type"], "user");
        assert_eq!(line["uuid"], "u-1");
        assert_eq!(
            line["message"],
            json!({"role": "user", "content": "hi \"there\""})
        );
        // A text Claude Code would take for one of its commands goes with the mark in
        // front.
        let line: Value = serde_json::from_str(&prompt_line("u-2", "/clear", &[])).unwrap();
        assert_eq!(line["message"]["content"], "\u{E000}/clear");
        let line: Value = serde_json::from_str(&interrupt_line("int-1")).unwrap();
        assert_eq!(line["request"]["subtype"], "interrupt");
    }

    /// A prompt with files goes as its text block, marked as a string prompt would be, then
    /// one block per file in the send's order, each file's bytes as base64; a prompt with
    /// files and no text is the files' blocks alone. Only the image and document types
    /// Claude Code carries have a block.
    #[test]
    fn a_prompt_with_files_carries_a_block_per_file_after_its_text() {
        let png = media_block("image/png", b"png bytes").unwrap();
        assert_eq!(
            png,
            json!({"type": "image", "source": {"type": "base64",
                "media_type": "image/png", "data": "cG5nIGJ5dGVz"}})
        );
        let pdf = media_block("application/pdf", b"%PDF").unwrap();
        assert_eq!(
            pdf,
            json!({"type": "document", "source": {"type": "base64",
                "media_type": "application/pdf", "data": "JVBERg=="}})
        );
        for mime in ["image/jpeg", "image/webp"] {
            assert_eq!(media_block(mime, b"x").unwrap()["type"], "image", "{mime}");
        }
        for mime in [
            "image/gif",
            "image/bmp",
            "audio/wav",
            "application/zip",
            "text/plain",
        ] {
            assert_eq!(media_block(mime, b"x"), None, "{mime}");
        }
        let line: Value = serde_json::from_str(&prompt_line(
            "u-3",
            "/look at these",
            &[png.clone(), pdf.clone()],
        ))
        .unwrap();
        assert_eq!(line["uuid"], "u-3");
        assert_eq!(
            line["message"],
            json!({"role": "user", "content": [
                {"type": "text", "text": "\u{E000}/look at these"}, png, pdf]})
        );
        let line: Value =
            serde_json::from_str(&prompt_line("u-4", "", std::slice::from_ref(&png))).unwrap();
        assert_eq!(line["message"]["content"], json!([png]));
    }

    #[test]
    fn claude_code_content_refusal_requires_the_terminal_stop_reason() {
        let text = "Stand-in declined.";
        let result = json!({"type":"result", "subtype":"success", "is_error":false,
            "stop_reason":"refusal", "result":text});
        let TurnEnding::Failed(error) = ending(&result) else {
            panic!("a terminal refusal did not fail the run");
        };
        assert_eq!(error.class, "permanent");
        assert_eq!(error.provider_code, "content_filter");
        assert_eq!(error.message, text);
        assert_eq!(error.provider_detail_code.as_deref(), Some("refusal"));

        let mut continued = result;
        continued["stop_reason"] = "end_turn".into();
        continued["result"] = "Cyber safeguards flagged this message.".into();
        assert_eq!(ending(&continued), TurnEnding::Completed);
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
        use cortexkit_role_llm_runner::errors::provider_codes as codes;
        for (status, class, code) in [
            (429, "transient", codes::PROVIDER_ERROR),
            (529, "transient", codes::PROVIDER_ERROR),
            (500, "transient", codes::PROVIDER_ERROR),
            (503, "transient", codes::PROVIDER_ERROR),
            (408, "transient", codes::RESPONSE_DEADLINE),
            (401, "auth_required", codes::PROVIDER_ERROR),
            (403, "auth_required", codes::PROVIDER_ERROR),
            (400, "permanent", codes::PROVIDER_ERROR),
            (404, "permanent", codes::PROVIDER_ERROR),
            (302, "provider", codes::PROVIDER_ERROR),
        ] {
            let error = failed(json!({"api_error_status": status}));
            assert_eq!(
                (error.class.as_str(), error.provider_code.as_str()),
                (class, code),
                "status {status}"
            );
            assert_eq!(error.status, Some(status));
            assert!(codes::CODES.contains(&error.provider_code.as_str()));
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
        assert!(codes::CODES.contains(&long.provider_code.as_str()));
        assert_eq!(
            long.provider_detail_code.as_deref(),
            Some("prompt_too_long")
        );
        // Claude Code's own context guard refused the request unsent: also the context
        // overflow, whatever subtype the result carries.
        for subtype in ["success", "error_during_execution"] {
            let mut guarded = json!({"type": "result", "subtype": subtype, "is_error": true,
                "terminal_reason": "blocking_limit", "result": "Prompt is too long"});
            if subtype != "success" {
                guarded.as_object_mut().unwrap().remove("is_error");
            }
            let TurnEnding::Failed(error) = ending(&guarded) else {
                panic!("a failed turn");
            };
            assert_eq!(
                (error.class.as_str(), error.provider_code.as_str()),
                ("permanent", "context_overflow")
            );
            assert_eq!(
                error.provider_detail_code.as_deref(),
                Some("blocking_limit")
            );
            assert_eq!(error.message, "Prompt is too long");
            assert_eq!(error.status, None);
        }
        let no_detail = failed(json!({"api_error_status": 503, "terminal_reason": ""}));
        assert_eq!(no_detail.provider_detail_code, None);
        assert_eq!(no_detail.provider_code, codes::PROVIDER_ERROR);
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
