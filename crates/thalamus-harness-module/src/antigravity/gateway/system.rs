//! The plan in effect's system text, in each request the agent sends.
//!
//! The agent reads its custom agent file once, at `session/new`, and keeps that text with
//! the conversation: every later request of the session carries it inside the agent's own
//! system text, between Google's wrapper sections and before the `<mcp_servers>` section
//! naming the plan's tools. A plan change that changes the system text therefore can't
//! reach the agent itself. The gateway puts it in each request instead: it replaces the
//! text the session started with, byte for byte, by the plan in effect's text, and leaves
//! every other byte of the system text as the agent wrote it. A request whose system text
//! doesn't hold the start text exactly once is refused, never guessed at.

use serde_json::Value;

/// The reason a run ends with when one of its requests was refused because its system
/// text couldn't be rendered from the plan in effect.
pub const PLAN_RENDER_FAILED: &str = "plan_render_failed";

/// The status the gateway answers such a request with.
pub const REFUSAL_STATUS: &str = "PLAN_RENDER_FAILED";

/// The error such a run ends with, as the runner's own refused step reads
/// (`step_refused` with the reason [`PLAN_RENDER_FAILED`]): the agent doesn't end a turn
/// whose request was refused, so the gateway ends it with this error.
pub fn run_error() -> cortexkit_role_llm_runner::run::RunError {
    cortexkit_role_llm_runner::run::RunError::new(
        "runner",
        format!("the model step was refused: {PLAN_RENDER_FAILED}"),
        "step_refused",
    )
    .with_reason(PLAN_RENDER_FAILED.to_owned())
}

/// Render `applied`, the plan in effect's system text, into `body`'s `systemInstruction`
/// in place of `start`, the text the session started with. Leaves the body untouched when
/// the two are the same. Answers why it couldn't, without changing the body.
pub fn render(body: &mut Value, start: &str, applied: &str) -> Result<(), String> {
    if start == applied {
        return Ok(());
    }
    if start.is_empty() {
        return Err(
            "the session started with no plan text, so the system text has none to replace"
                .to_owned(),
        );
    }
    let Some(parts) = body
        .get_mut("systemInstruction")
        .and_then(|instruction| instruction.get_mut("parts"))
        .and_then(Value::as_array_mut)
    else {
        return Err("the request has no system text".to_owned());
    };
    let found: usize = parts
        .iter()
        .filter_map(|part| part["text"].as_str())
        .map(|text| text.matches(start).count())
        .sum();
    if found != 1 {
        return Err(format!(
            "the request's system text holds the session's start text {found} times, not once"
        ));
    }
    for part in parts.iter_mut() {
        if let Some(text) = part.get_mut("text") {
            if let Some(rendered) = text.as_str().filter(|text| text.contains(start)) {
                *text = Value::String(rendered.replacen(start, applied, 1));
                break;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn request(system: &str) -> Value {
        json!({
            "contents": [{"role": "user", "parts": [{"text": "<USER_REQUEST>hi</USER_REQUEST>"}]}],
            "systemInstruction": {"role": "user", "parts": [{"text": system}]},
            "tools": [{"functionDeclarations": [{"name": "mcp_thalamus_echo"}]}],
        })
    }

    const WRAPPED: &str = "<System Prompt>\nStart text A.\n</System Prompt>\n<mcp_servers>\n# thalamus\nEager:\necho\n</mcp_servers>";

    #[test]
    fn the_applied_text_replaces_only_the_start_text() {
        let mut body = request(WRAPPED);
        let before = body.clone();
        render(&mut body, "Start text A.", "Applied text B.\nSecond line.").unwrap();
        assert_eq!(
            body["systemInstruction"]["parts"][0]["text"],
            "<System Prompt>\nApplied text B.\nSecond line.\n</System Prompt>\n<mcp_servers>\n# thalamus\nEager:\necho\n</mcp_servers>"
        );
        assert_eq!(body["contents"], before["contents"]);
        assert_eq!(body["tools"], before["tools"]);
    }

    #[test]
    fn an_unchanged_text_leaves_the_bytes_alone() {
        let mut body = request(WRAPPED);
        let before = body.to_string();
        render(&mut body, "Start text A.", "Start text A.").unwrap();
        assert_eq!(body.to_string(), before);
        // Even a request without the start text: nothing is rendered, so nothing is refused.
        let mut other = request("Some other text");
        render(&mut other, "Start text A.", "Start text A.").unwrap();
    }

    #[test]
    fn a_missing_or_repeated_start_text_is_refused_unchanged() {
        for system in [
            "<System Prompt>\nStart text a.\n</System Prompt>",
            "<System Prompt>\nStart text A.\nStart text A.\n</System Prompt>",
        ] {
            let mut body = request(system);
            let before = body.clone();
            assert!(render(&mut body, "Start text A.", "Applied text B.").is_err());
            assert_eq!(body, before);
        }
        let mut body = json!({"contents": []});
        assert!(render(&mut body, "Start text A.", "Applied text B.").is_err());
        let mut body = request(WRAPPED);
        assert!(render(&mut body, "", "Applied text B.").is_err());
    }
}
