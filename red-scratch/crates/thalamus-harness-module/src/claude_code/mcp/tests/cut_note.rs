//! The runner's cut note as the MCP server hands a cut answer to Claude Code and to
//! Antigravity's agent, which take the same MCP result: the note starts its own line
//! however the hosts join the text parts.
use crate::claude_code::mcp::reply;
use crate::native_tools::{claude_code_failed_results, cut_reply_for_test};
use cortexkit_role_llm_runner::tool_result_limit::cut_note;
use serde_json::{json, Value};

/// The MCP result for the runner's cut of `reply`, and the cut's note.
pub(crate) fn mcp_result(
    reply: Value,
    host: Option<crate::native_tools::HostFailedResults>,
) -> (Value, String) {
    let (outcome, cut) = cut_reply_for_test(reply, host, None);
    let note = cut_note(&cut.expect("the reply is cut"));
    let answer = json!({"accepted": true, "result": outcome});
    (
        reply::result(&answer, &json!({"module_id": "prefrontal-core"})),
        note,
    )
}

/// The result's text parts joined with `joiner`.
pub(crate) fn joined(result: &Value, joiner: &str) -> String {
    result["content"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|part| part["text"].as_str())
        .collect::<Vec<_>>()
        .join(joiner)
}

#[test]
fn claude_code_reads_the_cut_note_on_its_own_line() {
    let host = Some(claude_code_failed_results());
    // A successful result keeps the shared limits. Claude Code receives the kept text
    // and the note as two parts; the note part starts with its own line break.
    let kept = "x".repeat(51_200);
    let (result, note) = mcp_result(
        json!({"content": [{"type": "text", "text": format!("{kept}y")}]}),
        host,
    );
    assert_eq!(joined(&result, ""), format!("{kept}\n{note}"));

    // A failed result is cut to Claude Code's own limit. Claude Code joins its parts
    // with `\n`: the note then follows a blank line, and the whole fits exactly.
    let (result, note) = mcp_result(
        json!({"content": [{"type": "text", "text": "a".repeat(20_000)}],
            "isError": true, "errorCode": "tool_failed"}),
        host,
    );
    assert_eq!(result["isError"], true);
    let text = joined(&result, "\n");
    let kept = text.split('\n').next().unwrap();
    assert_eq!(text, format!("{kept}\n\n{note}"));
    assert_eq!(text.encode_utf16().count(), 11_024);
}
