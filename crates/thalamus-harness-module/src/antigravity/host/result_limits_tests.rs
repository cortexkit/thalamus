use super::{AntigravityHost, Config, Host};
use crate::claude_code::host::ClaudeCodeHost;
use crate::claude_code::mcp::{reply, tests::cut_note::joined};
use crate::native_tools::{cut_reply_for_test, Outcome};
use cortexkit_role_llm_runner::tool_result_limit::{cut_note, ResultCut};
use serde_json::{json, Value};

fn intake(body: Value) -> (Value, Option<ResultCut>) {
    let temp = tempfile::tempdir().unwrap();
    let (_, ledger) = crate::tests::open(&temp.path().join("store.db"));
    let host = AntigravityHost::new(
        ledger,
        Config {
            executable: Default::default(),
            version: crate::antigravity::PINNED_VERSION.into(),
            gateway: true,
        },
        temp.path(),
    );
    intake_for_host(body, &*host)
}

fn intake_for_host(body: Value, host: &dyn Host) -> (Value, Option<ResultCut>) {
    let (outcome, cut) = cut_reply_for_test(body, host.failed_results(), host.successful_results());
    (completed(outcome), cut)
}

fn completed(outcome: Outcome) -> Value {
    match outcome {
        Outcome::Completed { result } => result,
        other => panic!("expected a completed tool call, got {other:?}"),
    }
}

fn text_part(text: impl Into<String>) -> Value {
    json!({"type":"text", "text":text.into()})
}

fn text_body(text: impl Into<String>) -> Value {
    json!({"content":[text_part(text)]})
}

fn rendered(result: &Value) -> String {
    let answer = json!({"accepted":true, "result":{"outcome":"completed", "result":result}});
    joined(&reply::result(&answer, &Value::Null), "\n")
}

#[test]
fn antigravity_failed_text_is_cut_to_49115_bytes() {
    let mut body = text_body("x".repeat(49_115));
    body["isError"] = json!(true);
    body["errorCode"] = json!("tool_failed");
    assert_eq!(intake(body.clone()), (body.clone(), None));

    body["content"][0] = text_part("x".repeat(49_116));
    let (result, cut) = intake(body);
    assert_eq!(cut, Some(ResultCut::new(0, 71)));
    assert_eq!(result["isError"], true);
    assert_eq!(result["errorCode"], "tool_failed");
    let note = "[The runner cut this result: 0 more lines (71 bytes) were left out.]";
    assert_eq!(
        rendered(&result),
        format!("{}\n\n{note}", "x".repeat(49_045))
    );
    assert_eq!(rendered(&result).len(), 49_115);
}

#[test]
fn antigravity_success_at_10240_rendered_bytes_is_unchanged() {
    let mut body = json!({"content":[text_part("a".repeat(5_120)), text_part("b".repeat(5_119))]});
    assert_eq!(rendered(&body).len(), 10_240);
    assert_eq!(intake(body.clone()), (body.clone(), None));
    body["content"][1] = text_part("b".repeat(5_120));
    assert_eq!(intake(body).1, Some(ResultCut::new(0, 71)));
}

#[test]
fn antigravity_success_at_10241_rendered_bytes_is_cut() {
    let first = "a".repeat(5_120);
    let body =
        json!({"content":[text_part(&first), text_part("b".repeat(5_120))], "isError":false});
    assert_eq!(rendered(&body).len(), 10_241);
    let (result, cut) = intake(body);
    assert_eq!(cut, Some(ResultCut::new(0, 71)));
    assert_eq!(result["isError"], false);
    let note = "[The runner cut this result: 0 more lines (71 bytes) were left out.]";
    assert_eq!(
        result["content"],
        json!([
            text_part(first),
            text_part("b".repeat(5_049)),
            text_part(format!("\n{note}"))
        ])
    );
    assert_eq!(rendered(&result).len(), 10_240);
}

#[test]
fn antigravity_success_cut_keeps_multibyte_characters_whole() {
    let prefix = "x".repeat(10_168);
    let body = format!("{prefix}界{}", "y".repeat(150));
    // At 10,169 bytes, the largest prefix that fits the note, the cut is inside 界.
    assert!(!body.is_char_boundary(10_169));
    let (result, cut) = intake(text_body(body));
    let facts = ResultCut::new(0, 153);
    assert_eq!(cut, Some(facts));
    assert_eq!(
        rendered(&result),
        format!("{prefix}\n\n{}", cut_note(&facts))
    );
    assert_eq!(rendered(&result).len(), 10_239);
}

#[test]
fn antigravity_success_cut_keeps_crlf_together() {
    let tail = "y".repeat(200);
    // The complete first line fits with the note; the one-byte-longer line doesn't.
    for (len, kept_whole, bytes_omitted) in [(10_170, true, 200), (10_171, false, 202)] {
        let prefix = "x".repeat(len);
        let (result, cut) = intake(text_body(format!("{prefix}\r\n{tail}")));
        let facts = ResultCut::new(1, bytes_omitted);
        assert_eq!(cut, Some(facts));
        let line_breaks = if kept_whole { "\r\n\n" } else { "\n\n" };
        assert_eq!(
            rendered(&result),
            format!("{prefix}{line_breaks}{}", cut_note(&facts))
        );
        assert_eq!(rendered(&result).len(), 10_240);
    }
}

#[test]
fn antigravity_success_with_an_image_keeps_shared_limits() {
    let mut body = json!({"content":[text_part("x".repeat(20_480)),
        {"type":"image", "mimeType":"image/png", "data":"AA==", "width":1, "height":1}]});
    assert_eq!(intake(body.clone()), (body.clone(), None));
    body["content"].as_array_mut().unwrap().pop();
    assert_eq!(intake(body).1, Some(ResultCut::new(0, 10_313)));
}

#[test]
fn claude_code_success_at_10241_bytes_is_unchanged() {
    let temp = tempfile::tempdir().unwrap();
    let (_, ledger) = crate::tests::open(&temp.path().join("store.db"));
    let host = ClaudeCodeHost::new(
        ledger,
        crate::claude_code::Config {
            executable: Default::default(),
            version: crate::claude_code::process::PINNED_VERSION.into(),
            plugin: None,
            fork_tools: false,
        },
        temp.path(),
    );
    let body = text_body("x".repeat(10_241));
    assert_eq!(intake_for_host(body.clone(), &*host), (body.clone(), None));
    assert_eq!(intake(body).1, Some(ResultCut::new(0, 71)));
}
