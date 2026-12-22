//! Claude Code's own limit for failed results (llm-runner §11.3.1), on real Claude Code.
//! Claude Code shortens a failed result made only of text past 11,024 UTF-16 units,
//! keeping its head and tail around its own marker. With the runner's cut on, the runner
//! fits such a result, and a refusal as Claude Code receives it, to that limit first, so
//! the model reads the result whole with the runner's one note. The control case runs
//! with the cut off and shows that Claude Code still shortens a failed result one unit
//! past the limit, so a Claude Code release that moves the limit fails here.
use super::pages::{calls_echo, received, says};
use super::*;
use crate::native_tools::Outcome;
use crate::runner::test_fakes::{
    long_answers, model_tool_result_bytes, model_tool_results, record_cut_pages,
};
use cortexkit_role_llm_runner::tool_result_limit::{cut_note, ResultCut, REFUSAL_TOO_LONG};

/// Claude Code's limit for failed results made only of text, in UTF-16 code units.
const LIMIT: usize = 11_024;

/// The marker Claude Code puts in a failed result it shortens.
const CLAUDE_CODE_MARKER: &str = "characters truncated";

fn utf16(text: &str) -> usize {
    text.encode_utf16().count()
}

/// What the plan's `echo` tool answers: a reply, or a refusal from its provider.
enum Answer {
    Reply(Value),
    /// A reply that isn't in `tool-result/v1`.
    Legacy(Value),
    Refusal(Outcome),
}

/// Run one turn in which the model calls `echo`, answered with `answer`, and return the
/// `tool_result` block of the model request that carried it. A second turn after a
/// module restart must send the model the same block. Each stage's reader pages are
/// recorded for the cut sample sets as `claude-code-<case>-<stage>`.
async fn delivered(case: &str, answer: Answer, cut: bool) -> Value {
    delivered_and_saved(case, answer, cut).await.0
}

/// [`delivered`], with the session's display history after the restart.
async fn delivered_and_saved(case: &str, answer: Answer, cut: bool) -> (Value, Value) {
    let mut rig = Rig::start(&format!("cc-error-limit-{case}")).await;
    let key = ("prefrontal-core".to_owned(), "echo".to_owned());
    if !matches!(answer, Answer::Legacy(_)) {
        rig.provider
            .result_formats
            .lock()
            .unwrap()
            .insert(key.clone(), "tool-result/v1".into());
    }
    let failed = match &answer {
        Answer::Reply(body) | Answer::Legacy(body) => body["isError"] == true,
        Answer::Refusal(_) => true,
    };
    match answer {
        Answer::Reply(body) | Answer::Legacy(body) => {
            rig.provider.tool_replies.lock().unwrap().insert(key, body);
        }
        Answer::Refusal(outcome) => {
            rig.provider
                .tool_refusals
                .lock()
                .unwrap()
                .insert(key, [outcome].into());
        }
    }
    let binding = rig.binding(&format!("cc-error-limit-{case}"));
    let mut first: Option<Value> = None;
    for stage in ["first", "restart"] {
        if stage == "restart" {
            rig.restart().await;
        }
        rig.runner.set_tool_result_cut_for_test(cut);
        let routed = rig.route_through_gateway().await;
        let mut send = json!({"send_id": stage, "model": model(), "prompt": "Reply with done."});
        if stage == "first" {
            send["plan"] = plan();
            send["prompt"] = json!("Call echo.");
            routed.answer([calls_echo(
                "msg_tool",
                Some("Calling echo."),
                "toolu_limit",
                json!({"text": "hello"}),
            )]);
        }
        routed.answer([says(&format!("msg_{stage}"), "Done.")]);
        let status = rig.turn(&binding, send).await;
        assert_eq!(status["state"], "completed", "{case} {stage}: {status}");
        let last = received(&routed).pop().expect("no model request");
        let results = model_tool_results(&json!({ "body": last }), true);
        let [result] = results.as_slice() else {
            panic!("{case} {stage}: expected one tool result: {results:?}");
        };
        assert_eq!(
            result["is_error"] == true,
            failed,
            "{case} {stage}: {result}"
        );
        record_cut_pages(
            &rig.runner,
            &binding,
            &format!("claude-code-{case}-{stage}"),
            cut,
        )
        .await;
        match &first {
            None => first = Some(result.clone()),
            Some(first) => assert_eq!(
                model_tool_result_bytes(result),
                model_tool_result_bytes(first),
                "{case}: the restart changed what the model reads"
            ),
        }
    }
    let saved = rig
        .call(&binding, "session.history", json!({"form": "display"}))
        .await;
    (first.unwrap(), saved)
}

/// The text Claude Code handed the model as the failed result.
fn text_of(case: &str, result: &Value) -> String {
    result["content"]
        .as_str()
        .unwrap_or_else(|| panic!("{case}: the failed result is not one text: {result}"))
        .to_owned()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.353 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_reads_a_failed_result_cut_to_its_own_limit_whole() {
    real_claude_version();
    // One line each, so the runner's cut falls at a character and fills the limit.
    for size in [LIMIT + 1, 20_000] {
        let case = format!("failed-{size}");
        let body = json!({"content": [{"type": "text", "text": "a".repeat(size)}],
            "isError": true, "errorCode": "echo_failed"});
        let text = text_of(&case, &delivered(&case, Answer::Reply(body), true).await);
        assert!(!text.contains(CLAUDE_CODE_MARKER), "{case}: {text}");
        assert_eq!(utf16(&text), LIMIT, "{case}");
        // Claude Code joins the kept text and the note part with `\n`; the note part
        // starts its own line with its own `\n`.
        let kept = text.split('\n').next().unwrap().len();
        let note = cut_note(&ResultCut::new(0, size - kept));
        assert_eq!(text, format!("{}\n\n{note}", "a".repeat(kept)), "{case}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.353 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_still_shortens_a_failed_result_one_unit_past_its_limit() {
    real_claude_version();
    for (size, shortened) in [(LIMIT, false), (LIMIT + 1, true)] {
        let case = format!("failed-{size}");
        let body = json!({"content": [{"type": "text", "text": "a".repeat(size)}],
            "isError": true, "errorCode": "echo_failed"});
        let text = text_of(&case, &delivered(&case, Answer::Reply(body), false).await);
        assert_eq!(
            text.contains(CLAUDE_CODE_MARKER),
            shortened,
            "{case}: {text}"
        );
        if !shortened {
            assert_eq!(text, "a".repeat(size), "{case}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.353 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_reads_a_refusal_cut_to_its_own_limit_whole() {
    real_claude_version();
    // Quotes, a control character and line ends: Claude Code receives the refusal as
    // JSON, where each line takes twice its own length.
    let line = "ab\"c\u{7}d\n";
    let message = line.repeat(3_000);
    let refusal = Outcome::ProviderError {
        code: "echo_refused".into(),
        message: message.clone(),
        detail: json!({"raw": "tab\there"}),
    };
    let text = text_of(
        "refusal",
        &delivered("refusal", Answer::Refusal(refusal), true).await,
    );
    assert!(!text.contains(CLAUDE_CODE_MARKER), "{text}");
    assert!(utf16(&text) <= LIMIT, "{}", utf16(&text));
    // A line more would not have fitted: the cut kept as much as Claude Code passes on.
    assert!(utf16(&text) + 2 * line.len() > LIMIT, "{}", utf16(&text));
    let shown: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(shown["outcome"], "provider_error", "{shown}");
    assert_eq!(shown["code"], "echo_refused", "{shown}");
    assert_eq!(shown["detail"], json!({"raw": "tab\there"}), "{shown}");
    let shown = shown["message"].as_str().unwrap();
    let at = shown.find("[The runner cut this result:").unwrap();
    let (kept, note) = shown.split_at(at);
    assert!(
        kept.ends_with('\n') && message.starts_with(kept),
        "{kept:?}"
    );
    let lines = |text: &str| cortexkit_role_tool_provider::result::text_lines(text);
    let omitted = ResultCut::new(lines(&message) - lines(kept), message.len() - kept.len());
    assert_eq!(note, cut_note(&omitted));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.353 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_reads_a_refusal_no_cut_fits_as_the_fixed_text() {
    real_claude_version();
    // A detail longer than the limit leaves no room for any cut of the message.
    let message = "\u{1}".repeat(3_000);
    let refusal = Outcome::ProviderError {
        code: "echo_refused".into(),
        message: message.clone(),
        detail: json!({"blob": "d".repeat(12_000)}),
    };
    let text = text_of(
        "fallback",
        &delivered("fallback", Answer::Refusal(refusal), true).await,
    );
    assert!(!text.contains(CLAUDE_CODE_MARKER), "{text}");
    assert!(utf16(&text) <= LIMIT, "{}", utf16(&text));
    let shown: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(shown["code"], "echo_refused", "{shown}");
    assert_eq!(shown["detail"], Value::Null, "{shown}");
    let all = ResultCut::new(1, message.len());
    assert_eq!(
        shown["message"],
        format!("{REFUSAL_TOO_LONG}\n{}", cut_note(&all))
    );
}

/// A long result is cut once: the text the host saved and the text in each later model
/// request are the same, also after a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.354 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_saves_the_cut_result_it_sends_and_keeps_it_after_a_restart() {
    real_claude_version();
    for long in long_answers() {
        let answer = match &long.answer {
            Ok(reply) => Answer::Legacy(reply.clone()),
            Err(refusal) => Answer::Refusal(refusal.clone()),
        };
        let (sent, saved) =
            delivered_and_saved(&format!("saved-{}", long.name), answer, true).await;
        assert!(
            !sent.to_string().contains(CLAUDE_CODE_MARKER),
            "{}",
            long.name
        );
        long.check(&saved, &sent);
    }
}
