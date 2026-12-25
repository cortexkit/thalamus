use super::*;
use crate::bridge::shim_v4::{RowKind, StepEnding, StepFacts, StepTiming};
use crate::runner::{host, store::entry_codec};

fn open_code(model: &str, text: &str, marker: bool, input: u64) -> (Value, EntryFacts) {
    let mut row = json!({
        "type": "assistant", "id": "msg_a", "model": {"providerID": "test", "id": model},
        "error": {"type": "aborted"}, "time": {"created": 1, "completed": 2},
        "content": [{"type": "text", "text": text}],
        "tokens": {"input": input, "output": 0, "reasoning": 0, "cache": {"read": 0, "write": 0}}
    });
    if marker {
        row["time"]["firstToken"] = json!(1);
    }
    let facts = entry_codec::for_harness(host::OPENCODE2)
        .unwrap()
        .decode(&row)
        .run_facts;
    (row, facts)
}

fn pi(model: &str, text: &str, marker: bool, input: u64) -> (Value, EntryFacts) {
    let mut row = json!({"type": "message", "id": "msg_a", "timestamp": "2026-01-01T00:00:00Z",
        "message": {"role": "assistant", "provider": "test", "model": model, "timestamp": 1,
        "stopReason": "aborted", "content": [{"type": "text", "text": text}],
        "usage": {"input": input, "output": 0, "cacheRead": 0, "cacheWrite": 0}}});
    if marker {
        row["message"]["responseId"] = json!("response_a");
    }
    let facts = entry_codec::for_harness(host::PI)
        .unwrap()
        .decode(&row)
        .run_facts;
    (row, facts)
}

fn claude(model: &str, text: &str, marker: bool, input: u64) -> (Value, EntryFacts) {
    let row = json!({"role": "assistant", "content": [{"type": "text", "text": text}]});
    let mut facts = entry_codec::for_harness(host::CLAUDE_CODE)
        .unwrap()
        .decode(&row)
        .run_facts;
    crate::runner::window_ingest::fill_step_facts(
        &mut facts,
        &StepFacts {
            mid: "msg_a".into(),
            provider: "anthropic".into(),
            model: model.into(),
            step_timing: Some(StepTiming {
                started_at_ms: 1,
                finished_at_ms: 2,
                ending: StepEnding::Interrupted,
            }),
            input_tokens: Some(input),
            output_tokens: Some(0),
            reply_marker: marker,
            row_kind: Some(RowKind::Normal),
            ..Default::default()
        },
    );
    (row, facts)
}

fn request() -> rusqlite::Result<Option<Request>> {
    Ok(Some(Request {
        previous: 12,
        cache_read: true,
        appended: 2,
    }))
}

fn stopped_branches(harness: &str, codec: fn(&str, &str, bool, u64) -> (Value, EntryFacts)) {
    let (row, facts) = codec("unknown", "", false, 0);
    assert!(facts.step && !facts.completed_step);
    let before = finalize(harness, &row, &facts, None, || {
        panic!("a pre-reply stop has no estimate")
    })
    .unwrap();
    assert!(!before.reply_began);
    assert_eq!(before.estimated(), None);
    assert_eq!(before.counts(), Reported::default());

    let (row, facts) = codec("unknown", "", true, 0);
    let marker = finalize(harness, &row, &facts, None, request).unwrap();
    assert!(marker.reply_began);
    assert_eq!(
        (marker.counts().input, marker.counts().cache_read),
        (Some(2), Some(12))
    );
    assert_eq!(marker.counts().output, None);

    let (row, facts) = codec("unknown", "", false, 7);
    let reported = finalize(harness, &row, &facts, None, || Ok(None)).unwrap();
    assert!(reported.reply_began);
    assert_eq!(reported.counts().input, Some(7));
    assert_eq!(reported.counts().output, None);
    assert_eq!(reported.estimated(), None);

    let (row, facts) = codec("unknown", "é🙂é🙂é", false, 0);
    let without_history = finalize(harness, &row, &facts, None, || Ok(None)).unwrap();
    assert!(without_history.reply_began);
    assert_eq!(without_history.counts().output, Some(2));
    assert_eq!(without_history.counts().input, None);
    assert_eq!(
        without_history.estimated(),
        Some(vec!["output_tokens".into()])
    );
    let with_history = finalize(harness, &row, &facts, None, || {
        Ok(Some(Request {
            previous: 12,
            cache_read: false,
            appended: 2,
        }))
    })
    .unwrap();
    assert_eq!(
        (
            with_history.counts().input,
            with_history.counts().cache_read
        ),
        (Some(14), None)
    );

    let (row, facts) = codec("gpt-5.5", "hello world", false, 0);
    let exact = finalize(harness, &row, &facts, None, || Ok(None)).unwrap();
    let (row, facts) = codec("unknown", "hello world", false, 0);
    let fallback = finalize(harness, &row, &facts, None, || Ok(None)).unwrap();
    assert_eq!(exact.counts().output, Some(2));
    assert_eq!(fallback.counts().output, Some(3));
}

#[test]
fn stopped_usage_opencode2_codec() {
    stopped_branches(host::OPENCODE2, open_code);
    let (mut row, _) = open_code("unknown", "abcdefgh", true, 0);
    row["tokens"]["reasoning"] = json!(1);
    let facts = entry_codec::for_harness(host::OPENCODE2)
        .unwrap()
        .decode(&row)
        .run_facts;
    let stopped = finalize(host::OPENCODE2, &row, &facts, None, || Ok(None)).unwrap();
    assert_eq!(
        (stopped.counts().output, stopped.counts().reasoning),
        (Some(2), Some(1))
    );
    assert_eq!(stopped.estimated(), Some(vec!["output_tokens".into()]));
}

#[test]
fn stopped_usage_pi_codec() {
    stopped_branches(host::PI, pi);
}

#[test]
fn stopped_usage_pi_discards_only_anthropic_native_provisional_output() {
    let (mut row, _) = pi("unknown", "abcdefgh", true, 11);
    row["message"]["usage"]["output"] = json!(1);
    for (api, output, estimated) in [
        ("anthropic-messages", 2, true),
        ("openai-responses", 1, false),
    ] {
        row["message"]["api"] = json!(api);
        let facts = entry_codec::for_harness(host::PI)
            .unwrap()
            .decode(&row)
            .run_facts;
        let usage = finalize(host::PI, &row, &facts, None, || Ok(None)).unwrap();
        assert_eq!(
            (usage.counts().input, usage.counts().output),
            (Some(11), Some(output)),
            "{api}"
        );
        assert_eq!(
            usage.estimated(),
            estimated.then(|| vec!["output_tokens".into()]),
            "{api}"
        );
    }
}

#[test]
fn stopped_usage_claude_prefers_delta_output_and_bounds_estimated_reasoning() {
    let (mut row, mut facts) = claude("unknown", "abcdefgh", true, 11);
    row["content"]
        .as_array_mut()
        .unwrap()
        .push(json!({"type":"thinking","thinking":"abcdefgh"}));
    facts.usage.output_tokens = Some(1);
    for (output, expected_output, expected_reasoning, estimated) in [
        (None, 4, Some(2), vec!["output_tokens", "reasoning_tokens"]),
        (Some(1), 1, Some(1), vec!["reasoning_tokens"]),
        (Some(0), 0, None, vec![]),
    ] {
        facts.gateway_usage = Some(Reported {
            input: Some(11),
            output,
            ..Reported::default()
        });
        let usage = finalize(host::CLAUDE_CODE, &row, &facts, None, || Ok(None)).unwrap();
        assert_eq!(
            (usage.counts().output, usage.counts().reasoning),
            (Some(expected_output), expected_reasoning)
        );
        assert_eq!(usage.estimated().as_deref().unwrap_or(&[]), &estimated);
        // The provider's own report says nothing of reasoning, so the estimate has to say
        // how it is counted: a payer row with reasoning alone is refused.
        let row: Value = serde_json::from_str(&usage.payer_json()).unwrap();
        assert_eq!(
            row["usage"]["reasoning_tokens"].as_u64(),
            expected_reasoning,
            "{row}"
        );
        if expected_reasoning.is_some() {
            assert_eq!(row["reasoning_included_in_output"], true, "{row}");
        }
    }
}

/// A report that gives reasoning without saying whether its output counts it.
#[test]
fn stopped_usage_leaves_out_reasoning_that_nobody_says_how_to_count() {
    let (row, facts) = open_code("unknown", "", true, 11);
    let report = Reported {
        input: Some(11),
        output: Some(3),
        reasoning: Some(2),
        ..Reported::default()
    };
    let usage = finalize(host::OPENCODE2, &row, &facts, Some(&report), || Ok(None)).unwrap();
    let row: Value = serde_json::from_str(&usage.payer_json()).unwrap();
    assert_eq!(
        row["usage"],
        json!({"input_tokens": 11, "output_tokens": 3})
    );
}

/// The report gives the output and says nothing of reasoning, which the stored reply has.
#[test]
fn stopped_usage_says_how_reasoning_from_the_stored_reply_is_counted() {
    let (row, mut facts) = open_code("unknown", "", true, 11);
    facts.usage.reasoning_tokens = Some(2);
    let report = Reported {
        input: Some(11),
        output: Some(3),
        ..Reported::default()
    };
    let usage = finalize(host::OPENCODE2, &row, &facts, Some(&report), || Ok(None)).unwrap();
    let row: Value = serde_json::from_str(&usage.payer_json()).unwrap();
    assert_eq!(row["usage"]["reasoning_tokens"], 2, "{row}");
    assert_eq!(row["reasoning_included_in_output"], true, "{row}");
}

#[test]
fn stopped_usage_claude_code_codec() {
    stopped_branches(host::CLAUDE_CODE, claude);
}

#[test]
fn stopped_usage_reports_take_precedence_per_counter() {
    let (row, mut facts) = claude("unknown", "text", true, 77);
    facts.gateway_usage = Some(Reported {
        input: Some(11),
        cache_write: Some(7),
        cache_write_5m: Some(0),
        cache_write_1h: Some(7),
        ..Default::default()
    });
    let plugin = Reported {
        input: Some(5),
        output: Some(0),
        ..Default::default()
    };
    let stopped = finalize(host::CLAUDE_CODE, &row, &facts, Some(&plugin), || Ok(None)).unwrap();
    assert_eq!(stopped.counts().input, Some(5));
    assert_eq!(stopped.counts().output, Some(0));
    assert_eq!(stopped.counts().cache_write, Some(7));
    assert_eq!(stopped.counts().cache_write_5m, Some(0));
    assert_eq!(stopped.counts().cache_write_1h, Some(7));
    assert_eq!(stopped.estimated(), None);
    let decoded: Value = serde_json::from_str(&stopped.payer_json()).unwrap();
    assert_eq!(
        decoded,
        json!({"usage": {"input_tokens": 5, "output_tokens": 0, "cache_write_tokens": 7},
        "cache_write_5m_tokens": 0, "cache_write_1h_tokens": 7})
    );
}

#[test]
fn stopped_usage_ignores_hidden_reasoning_and_counts_visible_text_and_tool_input() {
    let (_, mut facts) = claude("unknown", "", false, 0);
    let row = json!({"role":"assistant", "content":[
        {"type":"redacted_thinking","data":"must not count"},
        {"type":"thinking","thinking":"1234","signature":"must not count"},
        {"type":"text","text":"1234"},
        {"type":"tool_use","id":"must not count","name":"must not count","input":{"a":1}}
    ]});
    let usage = finalize(host::CLAUDE_CODE, &row, &facts, None, || Ok(None)).unwrap();
    assert_eq!(
        (usage.counts().output, usage.counts().reasoning),
        (Some(4), Some(1))
    );
    facts.stopped = Some(usage);
    let mut totals = RunUsage::new();
    record(&mut totals, &facts);
    assert!(totals.consistent());
    assert_eq!((totals.steps, totals.stopped_steps), (0, Some(1)));
    assert_eq!(
        totals.estimated,
        Some(vec!["output_tokens".into(), "reasoning_tokens".into()])
    );
}
