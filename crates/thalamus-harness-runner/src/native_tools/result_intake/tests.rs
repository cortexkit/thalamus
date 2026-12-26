use super::*;
use limit::REFUSAL_TOO_LONG;
use std::cell::Cell;

#[test]
fn output_wins_only_in_a_legacy_reply_and_program_data_changes_nothing() {
    for mode in [Format::Legacy, Format::V1] {
        for cut in [false, true] {
            for failed in [false, true] {
                for n in [0, 11, 51_200, 51_201, 65_536, 65_537] {
                    let mut previous = None;
                    for size in [None, Some(12), Some(60_000), Some(128_000)] {
                        let text = "l".repeat(n);
                        let mut reply = json!({"output":text,"content":[{"type":"text","text":"negotiated"}],"isError":failed});
                        if failed {
                            if cut && mode == Format::V1 {
                                assert!(matches!(
                                    policy(cut, mode).payload(reply.clone()).outcome,
                                    Outcome::OutcomeUnknown { .. }
                                ));
                            }
                            reply["errorCode"] = json!("tool_failed");
                        }
                        if let Some(n) = size {
                            reply["structuredContent"] = json!({"program_marker":"x".repeat(n)});
                        }
                        let intake = policy(cut, mode).payload(reply.clone());
                        let served = crate::tool_result::for_host(json!({"result":intake.outcome}));
                        assert!(!served.to_string().contains("program_marker"));
                        let observed = json!([served, intake.cut]);
                        if let Some(old) = previous.as_ref() {
                            assert!(old == &observed);
                        } else {
                            previous = Some(observed);
                        }
                        if mode == Format::Legacy && !cut && n > 65_536 {
                            assert_eq!(served["result"]["detail"]["bytes"], n);
                            continue;
                        }
                        let stored = completed(intake.outcome);
                        assert!(stored.get("structuredContent") == reply.get("structuredContent"));
                        let shown = &served["result"]["result"];
                        assert_eq!(shown["isError"] == true, failed);
                        if mode == Format::V1 {
                            assert_eq!(shown["content"], reply["content"]);
                            assert!(shown.get("output").is_none() && intake.cut.is_none());
                        } else if cut && n > 51_200 {
                            assert_eq!(intake.cut, Some(ResultCut::new(0, n - 51_200)));
                            assert_eq!(shown["content"][0]["text"], text[..51_200]);
                            assert!(shown.get("output").is_none());
                        } else {
                            assert_eq!(shown["output"], text);
                            assert!(shown.get("content").is_none() && intake.cut.is_none());
                        }
                    }
                }
            }
        }
    }
}

#[test]
fn program_data_changes_neither_the_stored_reply_nor_what_a_host_or_notice_shows() {
    use crate::tool_result::{for_host, provider_bytes, render_notice_body};
    use cortexkit_role_tool_provider::result::NO_MODEL_FACING_CONTENT;
    for (n, kind) in [
        (0, "empty"),
        (0, "missing"),
        (0, "wrong"),
        (0, "bad_part"),
        (0, "unsupported"),
        (0, "image"),
        (0, "legacy_image"),
        (11, "text"),
        (51_200, "text"),
        (51_201, "text"),
        (65_536, "text"),
        (65_537, "text"),
        (2000, "lines"),
        (2001, "lines"),
    ] {
        for error in [None, Some(false), Some(true)] {
            let mut first = None;
            let mut result = match kind {
                "text" => json!({"content":[{"type":"text","text":"x".repeat(n)}]}),
                "lines" => json!({"content":[{"type":"text","text":"a\r\n".repeat(n)}]}),
                "empty" => json!({"content":[]}),
                "missing" => json!({}),
                "wrong" => json!({"content":{}}),
                "bad_part" => json!({"content":[{"type":"text","text":4}]}),
                "unsupported" => {
                    json!({"content":[{"type":"text","text":"prefix"},{"type":"unknown"}]})
                }
                "image" => {
                    json!({"content":[{"type":"image","mimeType":"image/png","data":"AA==","height":1,"width":1}]})
                }
                "legacy_image" => {
                    json!({"content":[{"type":"image","mimeType":"image/png","data":"AA=="}]})
                }
                _ => unreachable!(),
            };
            if let Some(flag) = error {
                result["isError"] = json!(flag);
            }
            for size in [None, Some(1), Some(60_000), Some(131_072)] {
                if let Some(bytes) = size {
                    result["structuredContent"] = json!({"synthetic_code_only":"q".repeat(bytes)});
                }
                let expected_bytes = if kind == "lines" { n * 3 } else { n };
                assert_eq!(provider_bytes(&result), expected_bytes);
                let original = serde_json::to_vec(&result).unwrap();
                let intake = policy(false, Format::Legacy).payload(result.clone());
                let stored = json!({"result":intake.outcome});
                let render = for_host(stored.clone());
                let late = render_notice_body(&result);
                if n > 65_536 {
                    assert_eq!(render["result"]["code"], "tool_result_too_large");
                } else {
                    assert_eq!(
                        serde_json::to_vec(&stored["result"]["result"]).unwrap(),
                        original
                    );
                    let host = &render["result"]["result"];
                    if matches!(kind, "missing" | "bad_part" | "wrong" | "unsupported") {
                        assert_eq!(host["isError"], true);
                        assert_eq!(late, (true, NO_MODEL_FACING_CONTENT.into()));
                    } else {
                        assert_eq!(host["content"], result["content"]);
                        assert_eq!(host["isError"] == true, error == Some(true));
                    }
                }
                assert_eq!(serde_json::to_vec(&result).unwrap(), original);
                let visible = json!([render, late]);
                assert!(!visible.to_string().contains("synthetic_code_only"));
                if let Some(ref old) = first {
                    assert!(old == &visible, "{kind} {n} variant changed");
                } else {
                    first = Some(visible);
                }
            }
        }
    }
}

fn policy(cut: bool, format: Format) -> Policy {
    Policy {
        cut,
        format,
        failed: None,
        succeeded: None,
        reserve: 0,
        saving: None,
    }
}

fn completed(outcome: Outcome) -> Value {
    match outcome {
        Outcome::Completed { result } => result,
        other => panic!("expected a completed result, got {other:?}"),
    }
}

#[test]
fn legacy_tool_result_keeps_the_old_inclusive_byte_limit_and_refusal_text() {
    let off = policy(false, Format::Legacy);
    let within =
        json!({"output": "é".repeat(32_768), "content":[{"type":"text","text":"ignored"}]});
    assert_eq!(completed(off.payload(within.clone()).outcome), within);
    let oversized = off.payload(json!(format!("{}!", "é".repeat(32_768))));
    assert_eq!(oversized.cut, None);
    assert_eq!(
        json!(oversized.outcome),
        json!({
            "outcome":"provider_error", "code":"tool_result_too_large",
            "message":"The tool ran, but its output exceeded 64 KiB and was discarded. The call must not be repeated just to see the output.",
            "detail":{"reason":"tool_result_too_large","bytes":65_537,"limit":65_536}
        })
    );
    let refusal = |size| Outcome::ProviderError {
        code: "refused".into(),
        message: "x".repeat(size),
        detail: json!({"raw":true}),
    };
    assert_eq!(
        off.failure(refusal(65_536), true, "call").outcome,
        refusal(65_536)
    );
    assert_eq!(
        json!(off.failure(refusal(65_537), true, "call").outcome),
        json!({
            "outcome":"provider_error", "code":"refused", "detail":{"raw":true},
            "message":"The tool call was refused, and the refusal's message exceeded 64 KiB and was discarded. The call must not be repeated just to see the message."
        })
    );
}

#[test]
fn legacy_tool_result_cut_keeps_error_and_other_members() {
    let body = json!({
        "content":[{"type":"text","text":"x".repeat(51_201)}],
        "structuredContent":{"keep":"data"},
        "result":{"content":[{"type":"text","text":"not an envelope"}]},
        "isError":true,
        "errorCode":"tool_failed",
        "future":{"keep":true},
    });
    let intake = policy(true, Format::Legacy).payload(body.clone());
    assert_eq!(intake.cut, Some(ResultCut::new(0, 1)));
    let result = completed(intake.outcome);
    assert_eq!(result["isError"], true);
    assert_eq!(result["errorCode"], body["errorCode"]);
    assert_eq!(result["structuredContent"], body["structuredContent"]);
    assert_eq!(result["result"], body["result"]);
    assert_eq!(result["future"], body["future"]);
    assert_eq!(result["content"][0]["text"].as_str().unwrap().len(), 51_200);
    assert_eq!(
        result["content"][1]["text"],
        "\n[The runner cut this result: 0 more lines (1 byte) were left out.]"
    );
}

fn legacy_byte_limits() -> Policy {
    use std::sync::LazyLock;

    static SUCCESS: LazyLock<HostErrorLimit> =
        LazyLock::new(|| HostErrorLimit::new(limit::HostUnit::Utf8Bytes, 10_240, "\n"));
    static FAILURE: LazyLock<HostErrorLimit> =
        LazyLock::new(|| HostErrorLimit::new(limit::HostUnit::Utf8Bytes, 49_115, "\n"));
    Policy {
        failed: Some(HostFailedResults {
            limit: &FAILURE,
            refusal_text: claude_code_refusal_text,
        }),
        succeeded: Some(&SUCCESS),
        ..policy(true, Format::Legacy)
    }
}

#[test]
fn legacy_host_success_cuts_a_string_above_the_inclusive_byte_limit() {
    let host = legacy_byte_limits();
    let within = "é".repeat(5_120);
    let intake = host.payload(json!(within));
    assert_eq!(intake.cut, None);
    assert_eq!(completed(intake.outcome), json!(within));

    let body = json!(format!("{within}!"));
    let off = Policy {
        cut: false,
        ..host.clone()
    }
    .payload(body.clone());
    assert_eq!(off.cut, None);
    assert_eq!(completed(off.outcome), body);

    let intake = host.payload(body);
    assert_eq!(intake.cut, Some(ResultCut::new(0, 71)));
    let rendered = claude_code_text(&completed(intake.outcome));
    assert_eq!(rendered.len(), 10_240);
    assert_eq!(
        rendered,
        format!(
            "{}\n\n[The runner cut this result: 0 more lines (71 bytes) were left out.]",
            "é".repeat(5_085)
        )
    );
}

#[test]
fn legacy_host_failure_uses_its_byte_limit_instead_of_the_success_limit() {
    let host = legacy_byte_limits();
    // Only the output's text counts, not the JSON around it.
    let mut body = json!({"isError":true,"output":"x".repeat(49_115)});
    let intake = host.payload(body.clone());
    assert_eq!(intake.cut, None);
    assert_eq!(completed(intake.outcome), body);

    body["output"] = json!("x".repeat(49_116));
    let intake = host.payload(body);
    assert_eq!(intake.cut, Some(ResultCut::new(0, 71)));
    let result = completed(intake.outcome);
    assert_eq!(result["isError"], true);
    assert!(result.get("output").is_none());
    let rendered = claude_code_text(&result);
    assert_eq!(rendered.len(), 49_115);
    assert!(rendered.starts_with(&"x".repeat(49_045)));
}

#[test]
fn legacy_host_failure_cuts_content_and_preserves_metadata() {
    let host = claude_code(Format::Legacy);
    let text = "é".repeat(12_000);
    let body = json!({
        "_meta":{"keep":true},
        "a":1.0,
        "content":[{"type":"text","text":text}],
        "errorCode":"tool_failed",
        "isError":true,
        "structuredContent":{"keep":"x".repeat(60_000)},
    });
    let mut success = body.clone();
    success["isError"] = json!(false);
    let intake = host.payload(success.clone());
    assert_eq!(intake.cut, None);
    assert_eq!(completed(intake.outcome), success);

    let intake = host.payload(body.clone());
    let cut = intake.cut.expect("the failed result is cut");
    let result = completed(intake.outcome);
    for key in ["_meta", "a", "errorCode", "isError", "structuredContent"] {
        assert_eq!(result[key], body[key], "{key}");
    }
    let rendered = claude_code_text(&result);
    let kept = rendered.split('\n').next().unwrap();
    assert!(text.starts_with(kept));
    assert_eq!(cut, ResultCut::new(0, text.len() - kept.len()));
    assert_eq!(rendered, format!("{kept}\n\n{}", limit::cut_note(&cut)));
    assert_eq!(utf16(&rendered), 11_024);
}

#[test]
fn tool_result_dispatch_requires_both_declarations_not_the_shape() {
    // Only a negotiated reply ignores an `output` string, whatever else it looks like.
    let body = json!({"content":[{"type":"text","text":"x"}], "output":"y".repeat(51_201),
        "structuredContent":{"blob":"x".repeat(60_000)}});
    let unknown = ResultFormat::from("future/v2".to_owned());
    for bind in [false, true] {
        for (catalog, v1) in [
            (None, false),
            (Some(&unknown), false),
            (Some(&ResultFormat::ToolResultV1), bind),
        ] {
            let intake = policy(true, Format::negotiated(bind, catalog)).payload(body.clone());
            assert_eq!(intake.cut, (!v1).then(|| ResultCut::new(0, 1)));
            let result = completed(intake.outcome);
            assert_eq!(result["structuredContent"], body["structuredContent"]);
            assert!(result.get("output").is_none());
            if v1 {
                assert_eq!(result["content"], body["content"]);
            } else {
                assert_eq!(result["content"][0]["text"], "y".repeat(51_200));
            }
        }
    }
}

#[test]
fn validated_tool_result_cuts_before_rendering_but_never_measures_its_own_note() {
    let v1 = policy(true, Format::V1);
    let body = json!({
        "content":[{"type":"text","text":"x".repeat(51_201)}, {"type":"image","mimeType":"image/png","data":"AA==","width":1,"height":1}],
        "output":"legacy precedence", "result":{"content":[{"type":"text","text":"not an envelope"}]},
        "structuredContent":{"keep":"data"}, "isError":true, "errorCode":"tool_failed",
    });
    let intake = v1.payload(body.clone());
    let result = completed(intake.outcome);
    assert_eq!(intake.cut, Some(ResultCut::new(0, 1)));
    assert_eq!(
        result["content"],
        json!([
            {"type":"text","text":"x".repeat(51_200)}, body["content"][1],
            {"type":"text","text":"\n[The runner cut this result: 0 more lines (1 byte) were left out.]"}
        ])
    );
    assert_eq!(result["structuredContent"], body["structuredContent"]);
    assert_eq!(result["result"], body["result"]);
    assert_eq!(result["isError"], true);
    assert_eq!(result["errorCode"], "tool_failed");
    assert!(result.get("output").is_none());

    // The transport bound is applied to the original reply, not the note added to it.
    let mut near = json!({"content":[{"type":"text","text":"x".repeat(51_201)}], "structuredContent":{"blob":""}});
    let space = result::MAX_RESULT_BYTES - serde_json::to_vec(&near).unwrap().len() - 1;
    near["structuredContent"]["blob"] = json!("b".repeat(space));
    let intake = v1.payload(near);
    assert_eq!(intake.cut, Some(ResultCut::new(0, 1)));
    assert!(
        serde_json::to_vec(&completed(intake.outcome))
            .unwrap()
            .len()
            > result::MAX_RESULT_BYTES
    );
}

#[test]
fn invalid_negotiated_tool_result_is_unknown_while_opaque_data_stays_data() {
    for body in [
        json!({"content":[]}),
        json!({"content":[{"type":"text","text":"x"}], "isError":true}),
        json!({"content":[{"type":"text","text":"x"}], "held":{"reason":"running"}, "isError":true, "errorCode":"bad"}),
        json!({"content":[{"type":"image","mimeType":"image/png","data":"not base64","width":1,"height":1}]}),
        json!({"content":[{"type":"text","text":"x"}], "structuredContent":{"blob":"x".repeat(result::MAX_RESULT_BYTES)}}),
    ] {
        let invalid = TerminalReply::payload(body.clone()).without_hooks(policy(true, Format::V1));
        assert_eq!(invalid.cut, None);
        assert_eq!(json!(invalid.outcome)["code"], "invalid_provider_reply");
        assert!(matches!(
            TerminalReply::payload(body)
                .without_hooks(policy(true, Format::Legacy))
                .outcome,
            Outcome::Completed { .. }
        ));
    }
}

#[test]
fn tool_result_intake_keeps_inclusive_line_and_byte_boundaries() {
    let v1 = policy(true, Format::V1);
    let crlf_lines = "x\r\n".repeat(2_000);
    for (input, kept, omitted, note) in [
        ("x".repeat(51_200), None, None, ""),
        (crlf_lines.clone(), None, None, ""),
        (
            format!("{crlf_lines}y"),
            Some(crlf_lines),
            Some(ResultCut::new(1, 1)),
            "[The runner cut this result: 1 more line (1 byte) was left out.]",
        ),
        (
            format!("{}é", "x".repeat(51_199)),
            Some("x".repeat(51_199)),
            Some(ResultCut::new(0, 2)),
            "\n[The runner cut this result: 0 more lines (2 bytes) were left out.]",
        ),
        (
            format!("{}\r\n", "x".repeat(51_199)),
            Some("x".repeat(51_199)),
            Some(ResultCut::new(0, 2)),
            "\n[The runner cut this result: 0 more lines (2 bytes) were left out.]",
        ),
    ] {
        let body = json!({"content":[{"type":"text","text":input}]});
        let intake = v1.payload(body.clone());
        assert_eq!(intake.cut, omitted);
        let expected = kept.map_or(
            body,
            |text| json!({"content":[{"type":"text","text":text},{"type":"text","text":note}]}),
        );
        assert_eq!(completed(intake.outcome), expected);
    }
}

#[test]
fn tool_result_intake_keeps_a_provider_note_and_images_but_drops_later_unknown_parts() {
    let note_like = "[The runner cut this result: 9 more lines (999 bytes) were left out.]";
    let unknown = json!({"type":"future"}); // 17 bytes of canonical JSON.
    let image = json!({"type":"image","mimeType":"image/png","data":"AA==","width":1,"height":1});
    let prefix = "x".repeat(51_200 - note_like.len() - 17);
    let provider_note = json!({"type":"text","text":note_like});
    let text = json!({"type":"text","text":prefix});
    let body = json!({"content":[provider_note, unknown, text, unknown, image]});
    let intake = policy(true, Format::V1).payload(body);
    assert_eq!(intake.cut, Some(ResultCut::new(1, 17)));
    assert_eq!(
        completed(intake.outcome),
        json!({"content":[provider_note, unknown, text, image,
            {"type":"text","text":"\n[The runner cut this result: 1 more line (17 bytes) was left out.]"}]})
    );
}

#[test]
fn tool_result_controls_are_not_cut_and_only_provider_errors_are_refusals() {
    let on = policy(true, Format::Legacy);
    let body = json!({"code":"a_data_field","message":"data",
        "content":[{"type":"text","text":"x".repeat(51_201)}]});
    let data = TerminalReply::payload(body).without_hooks(on.clone());
    assert!(data.cut.is_some());
    assert!(matches!(data.outcome, Outcome::Completed { .. }));
    let status = TerminalReply::status(Outcome::Completed {
        result: json!("x".repeat(65_537)),
    });
    assert_eq!(status.without_hooks(on.clone()).cut, None);
    let refusal = Outcome::ProviderError {
        code: "own_code".into(),
        message: "x".repeat(51_201),
        detail: Value::Null,
    };
    let synthetic = on.failure(refusal.clone(), false, "call");
    assert_eq!(synthetic.cut, None);
    assert_eq!(synthetic.outcome, refusal);
    let provider = on.failure(refusal, true, "call");
    assert_eq!(provider.cut, Some(ResultCut::new(0, 1)));
    let result = json!(provider.outcome);
    assert_eq!(result["code"], "own_code");
    assert_eq!(
        result["message"],
        format!(
            "{}\n[The runner cut this result: 0 more lines (1 byte) were left out.]",
            "x".repeat(51_200)
        )
    );
}

#[test]
fn negotiated_tool_result_without_a_cut_ignores_only_conflicting_output() {
    let mut body =
        json!({"content":[{"type":"text","text":"small"}], "result":{"data":1}, "future":null});
    let expected = body.clone();
    body["output"] = json!("x".repeat(55_000));
    let intake = policy(true, Format::V1).payload(body.clone());
    assert_eq!(intake.cut, None);
    assert_eq!(completed(intake.outcome), expected);
    assert_eq!(
        completed(policy(false, Format::V1).payload(body).outcome),
        expected
    );
}

#[tokio::test]
async fn withdrawal_tool_result_cuts_only_a_retained_payload() {
    let on = policy(true, Format::Legacy);
    let hooks = Default::default();
    let retained = super::super::finish_withdrawal(
        Ok(json!({"result": {
            "answer":"completed", "result_retained":true,
            "result":{"code":"data","content":[{"type":"text","text":"x".repeat(51_201)}]}
        }})),
        None,
        on.clone(),
        &hooks,
    )
    .await;
    assert!(matches!(retained.outcome, Outcome::Completed { .. }));
    assert!(retained.cut.is_some());

    let without_result = super::super::finish_withdrawal(
        Ok(json!({
            "answer":"completed", "result_retained":false, "outcome":"succeeded"
        })),
        None,
        policy(true, Format::V1),
        &hooks,
    )
    .await;
    assert_eq!(without_result.cut, None);
    assert_eq!(
        completed(without_result.outcome)["content"][0]["text"],
        "The provider retained only the call outcome: succeeded."
    );

    let withdrawn =
        super::super::finish_withdrawal(Ok(json!({"answer":"withdrawn"})), None, on, &hooks).await;
    assert_eq!(withdrawn.cut, None);
    assert_eq!(withdrawn.outcome, Outcome::Cancelled);
}

/// The runner's cut with Claude Code's own limit for failed results.
fn claude_code(format: Format) -> Policy {
    Policy {
        cut: true,
        format,
        failed: Some(claude_code_failed_results()),
        succeeded: None,
        reserve: 0,
        saving: None,
    }
}

/// The text Claude Code receives for a completed reply: its MCP result's text parts,
/// joined as Claude Code joins them, with one `\n`.
fn claude_code_text(result: &Value) -> String {
    let rendered = crate::runner::store::entry_codec::anthropic_formats::outcome_result(
        &json!({"outcome":"completed","result":result}),
        None,
    );
    rendered["content"]
        .as_array()
        .unwrap()
        .iter()
        .map(|part| part["text"].as_str().unwrap())
        .collect::<Vec<_>>()
        .join("\n")
}

fn utf16(text: &str) -> usize {
    text.encode_utf16().count()
}

#[test]
fn claude_code_failed_text_results_are_cut_to_its_limit_and_successes_keep_the_shared_limits() {
    let host = claude_code(Format::V1);
    // One line, so the cut falls at a character and fills the limit exactly.
    for size in [11_025, 20_000] {
        let body = json!({"content":[{"type":"text","text":"a".repeat(size)}],
            "isError":true, "errorCode":"tool_failed"});
        let intake = host.payload(body);
        let cut = intake
            .cut
            .expect("a failed result over Claude Code's limit is cut");
        let result = completed(intake.outcome);
        assert_eq!(result["isError"], true);
        assert_eq!(result["errorCode"], "tool_failed");
        let kept = size - cut.bytes_omitted;
        assert_eq!(cut, ResultCut::new(0, size - kept));
        // The note starts its own line inside its part, after Claude Code's own joiner.
        assert_eq!(
            result["content"],
            json!([{"type":"text","text":"a".repeat(kept)},
                {"type":"text","text":format!("\n{}", limit::cut_note(&cut))}])
        );
        assert_eq!(utf16(&claude_code_text(&result)), 11_024, "{size}");
    }

    // A failed result at the limit, and a successful one past it, are left whole.
    for (size, error) in [(11_024, true), (20_000, false), (51_200, false)] {
        let mut body = json!({"content":[{"type":"text","text":"a".repeat(size)}]});
        if error {
            body["isError"] = json!(true);
            body["errorCode"] = json!("tool_failed");
        }
        let intake = host.payload(body.clone());
        assert_eq!(intake.cut, None, "{size} {error}");
        assert_eq!(completed(intake.outcome), body);
    }
}

/// Lines a model reads as `ab"c<BEL>d`: 7 UTF-16 units each, 14 once Claude Code's MCP
/// server writes the refusal as JSON.
const ESCAPED_LINE: &str = "ab\"c\u{7}d\n";

#[test]
fn claude_code_refusal_is_cut_to_its_limit_as_claude_code_receives_it() {
    let message = ESCAPED_LINE.repeat(3_000);
    let refusal = Outcome::ProviderError {
        code: "own_code".into(),
        message: message.clone(),
        detail: json!({"raw":"tab\there"}),
    };
    assert_eq!(
        utf16(&claude_code_refusal_text(&Outcome::ProviderError {
            code: "own_code".into(),
            message: ESCAPED_LINE.into(),
            detail: Value::Null,
        })) - utf16(&claude_code_refusal_text(&Outcome::ProviderError {
            code: "own_code".into(),
            message: String::new(),
            detail: Value::Null,
        })),
        14
    );
    let intake = claude_code(Format::V1).failure(refusal.clone(), true, "call");
    let cut = intake.cut.expect("the refusal is cut");
    let Outcome::ProviderError {
        code,
        message: shown,
        detail,
    } = &intake.outcome
    else {
        panic!("a refusal stays a refusal: {:?}", intake.outcome);
    };
    assert_eq!(code, "own_code");
    assert_eq!(detail, &json!({"raw":"tab\there"}));
    let kept = &message[..message.len() - cut.bytes_omitted];
    assert!(kept.ends_with('\n'));
    assert_eq!(
        cut.lines_omitted,
        result::text_lines(&message) - result::text_lines(kept)
    );
    // The kept text already ends a line, so the note follows it directly.
    assert_eq!(shown, &format!("{kept}{}", limit::cut_note(&cut)));
    assert!(utf16(&claude_code_refusal_text(&intake.outcome)) <= 11_024);

    // Keeping one more line would take Claude Code past its limit.
    let longer = &message[..kept.len() + ESCAPED_LINE.len()];
    let one_more = Outcome::ProviderError {
        code: code.clone(),
        message: format!(
            "{longer}{}",
            limit::cut_note(&ResultCut::new(
                cut.lines_omitted - 1,
                cut.bytes_omitted - ESCAPED_LINE.len()
            ))
        ),
        detail: detail.clone(),
    };
    assert!(utf16(&claude_code_refusal_text(&one_more)) > 11_024);

    // A refusal Claude Code passes whole is left alone.
    let short = Outcome::ProviderError {
        code: "own_code".into(),
        message: ESCAPED_LINE.repeat(10),
        detail: Value::Null,
    };
    let intake = claude_code(Format::V1).failure(short.clone(), true, "call");
    assert_eq!(intake.cut, None);
    assert_eq!(intake.outcome, short);
}

#[test]
fn claude_code_refusal_keeps_the_last_fitting_line_before_a_heavily_escaped_tail() {
    let kept = ESCAPED_LINE.repeat(700);
    // The control characters in the next line inflate the rendered length far more
    // than those in the prefix. Estimating from the whole message cuts too much.
    let next = "\u{1}".repeat(4_000);
    let refusal = |message| Outcome::ProviderError {
        code: "own_code".into(),
        message,
        detail: json!({"raw":"tab\there"}),
    };
    let all = refusal(format!("{kept}{next}\nlast"));
    let one_more = refusal(format!(
        "{kept}{next}\n{}",
        limit::cut_note(&ResultCut::new(1, 4))
    ));
    assert!(utf16(&claude_code_refusal_text(&one_more)) > 11_024);

    let cut = ResultCut::new(2, 4_005);
    let expected = refusal(format!("{kept}{}", limit::cut_note(&cut)));
    assert!(utf16(&claude_code_refusal_text(&expected)) <= 11_024);
    let intake = claude_code(Format::V1).failure(all, true, "call");
    assert_eq!(intake.cut, Some(cut));
    assert_eq!(intake.outcome, expected);
}

#[test]
fn a_refusal_no_cut_fits_is_replaced_and_keeps_its_code() {
    let limit: &'static HostErrorLimit = Box::leak(Box::new(HostErrorLimit::new(
        limit::HostUnit::Utf16CodeUnits,
        300,
        "\n",
    )));
    let host = Policy {
        cut: true,
        format: Format::V1,
        failed: Some(HostFailedResults {
            limit,
            refusal_text: claude_code_refusal_text,
        }),
        succeeded: None,
        reserve: 0,
        saving: None,
    };
    // The detail alone leaves no room for any message, even the note by itself.
    let message = "\u{1}".repeat(3_000);
    let refusal = Outcome::ProviderError {
        code: "own_code".into(),
        message: message.clone(),
        detail: json!({"blob":"d".repeat(400)}),
    };
    let intake = host.failure(refusal, true, "call");
    let all = ResultCut::new(1, 3_000);
    assert_eq!(intake.cut, Some(all));
    assert!(utf16(&claude_code_refusal_text(&intake.outcome)) <= 300);
    assert_eq!(
        intake.outcome,
        Outcome::ProviderError {
            code: "own_code".into(),
            message: format!("{REFUSAL_TOO_LONG}\n{}", limit::cut_note(&all)),
            detail: Value::Null,
        }
    );

    // The same message without the detail fits as a cut of its own.
    let intake = host.failure(
        Outcome::ProviderError {
            code: "own_code".into(),
            message,
            detail: Value::Null,
        },
        true,
        "call",
    );
    let Outcome::ProviderError { message: shown, .. } = &intake.outcome else {
        panic!("{:?}", intake.outcome);
    };
    assert!(!shown.starts_with(REFUSAL_TOO_LONG), "{shown:?}");
    assert!(utf16(&claude_code_refusal_text(&intake.outcome)) <= 300);
}

#[test]
fn the_rendered_fit_bounds_its_probes_when_the_envelope_cannot_fit() {
    const MAX_RENDERS: usize = 9;
    let limit = HostErrorLimit::new(limit::HostUnit::Utf16CodeUnits, 200, "\n");
    let renders = Cell::new(0);
    let mut message = "x".repeat(1_000);
    // A host whose text never fits, whatever the message holds.
    let (cut, final_rendering_fits) =
        limit::cut_refusal_for_host_rendered_checked(&mut message, &limit, |text| {
            renders.set(renders.get() + 1);
            format!("{}{text}", "e".repeat(500))
        });
    assert!(!final_rendering_fits);
    let all = ResultCut::new(1, 1_000);
    assert_eq!(cut, Some(all));
    assert_eq!(
        message,
        format!("{REFUSAL_TOO_LONG}\n{}", limit::cut_note(&all))
    );
    assert!(renders.get() <= MAX_RENDERS, "{}", renders.get());
}

#[test]
fn an_unknown_part_is_refused_only_in_a_legacy_reply() {
    use cortexkit_role_tool_provider::result::NO_MODEL_FACING_CONTENT;
    let body = json!({"content":[{"type":"text","text":"kept"},{"type":"future","data":"x"}]});
    let recorded = |format| policy(true, format).payload(body.clone()).recorded();
    let shown = |recorded: &Value| {
        crate::tool_result::for_host(json!({"result":recorded}))["result"].clone()
    };
    // The record keeps the provider's whole reply either way. A negotiated one is stored
    // with its format, so an answer read back after a restart is not refused.
    let negotiated = recorded(Format::V1);
    assert_eq!(negotiated["result"], body);
    assert_eq!(
        shown(&negotiated),
        json!({"outcome":"completed","result":body})
    );
    assert!(!crate::tool_result::reads_as_failed(&negotiated));
    let legacy = recorded(Format::Legacy);
    assert_eq!(legacy, json!({"outcome":"completed","result":body}));
    assert_eq!(
        shown(&legacy)["result"]["content"][0]["text"],
        NO_MODEL_FACING_CONTENT
    );
    assert!(crate::tool_result::reads_as_failed(&legacy));
    // A reply that both rules read alike is recorded without a format.
    let plain = json!({"content":[{"type":"text","text":"kept"}]});
    assert_eq!(
        policy(true, Format::V1).payload(plain.clone()).recorded(),
        json!({"outcome":"completed","result":plain})
    );
}

#[test]
fn legacy_text_beside_an_image_without_a_size_is_cut_and_the_image_is_kept() {
    let image =
        json!({"type":"image","mimeType":"image/png","data":"AA==","note":"provider's own"});
    let sized = json!({"type":"image","mimeType":"image/png","data":"AAA=","width":1,"height":1});
    let text = |text: String| json!({"type":"text","text":text});
    let fits = json!({"content":[text("x".repeat(51_200)), image]});
    let intake = policy(true, Format::Legacy).payload(fits.clone());
    assert_eq!(intake.cut, None);
    assert_eq!(completed(intake.outcome), fits);

    let over = json!({"isError":true,"content":[
        image, text("x".repeat(51_200)), sized, text("late".into()), image
    ]});
    // Claude Code's own limit is known only for results made only of text.
    for policy in [policy(true, Format::Legacy), claude_code(Format::Legacy)] {
        let intake = policy.payload(over.clone());
        assert_eq!(intake.cut, Some(ResultCut::new(1, 4)));
        assert_eq!(
            completed(intake.outcome),
            json!({"isError":true,"content":[
                image, text("x".repeat(51_200)), sized, image,
                text("\n[The runner cut this result: 1 more line (4 bytes) was left out.]".into())
            ]})
        );
    }
}

#[test]
fn a_call_on_another_computer_leaves_room_for_the_line_naming_it() {
    use crate::native_tools::tool_routes::annotate;
    let route = ToolRoute::new("computer", "work\"station");
    let settings = CutSettings {
        cut: true,
        failed: Some(claude_code_failed_results()),
        succeeded: None,
        reserve: 0,
        saving: None,
    };
    let policy = Policy::with(Format::Legacy, settings.clone().for_route(Some(&route)));
    for size in [10_900, 11_010, 11_024, 20_000] {
        let intake = policy.payload(json!({"isError":true,"output":"a".repeat(size)}));
        let mut shown = intake.recorded();
        annotate(&mut shown, Some(&route));
        assert!(settings.host_passes(&shown), "{size}");
        let text = claude_code_text(&shown["result"]);
        assert!(text.ends_with("Ran on work\"station."), "{size}");
        assert_eq!(text.contains("[The runner cut"), size > 11_000, "{size}");
    }
    let refusal = Outcome::ProviderError {
        code: "denied".into(),
        message: "a".repeat(20_000),
        detail: Value::Null,
    };
    let Outcome::ProviderError {
        code,
        mut message,
        detail,
    } = policy.failure(refusal, true, "call").outcome
    else {
        panic!("a refusal stays a refusal")
    };
    message.push_str(&format!(" {}", ToolRoutes::ran_on_text(&route.value)));
    let refusal = json!(Outcome::ProviderError {
        code,
        message,
        detail
    });
    assert!(settings.host_passes(&refusal));
}

#[test]
fn naming_the_computer_a_call_ran_on_never_shows_program_data() {
    use crate::native_tools::tool_routes::annotate;
    use cortexkit_role_tool_provider::result::NO_MODEL_FACING_CONTENT;
    let route = ToolRoute::new("computer", "workstation");
    for reply in [
        json!({"structuredContent":{"secret":"program"}}),
        json!({"content":{},"structuredContent":{"secret":"program"}}),
        json!({"content":[{"type":"text"}],"structuredContent":{"secret":"program"}}),
    ] {
        let mut outcome = json!({"outcome":"completed","result":reply});
        annotate(&mut outcome, Some(&route));
        assert_eq!(
            crate::tool_result::for_host(json!({"result":outcome}))["result"]["result"],
            json!({"isError":true,"content":[
                {"type":"text","text":NO_MODEL_FACING_CONTENT},
                {"type":"text","text":"Ran on workstation."}
            ]})
        );
    }
}

#[test]
fn a_host_limit_is_known_only_for_text() {
    let settings = CutSettings {
        cut: true,
        failed: Some(claude_code_failed_results()),
        succeeded: None,
        reserve: 0,
        saving: None,
    };
    let failed = |content: Value| {
        settings.host_passes(
            &json!({"outcome":"completed","result":{"isError":true,"content":content}}),
        )
    };
    let text = |size: usize| json!({"type":"text","text":"a".repeat(size)});
    // Claude Code puts one line feed between two text parts.
    assert!(failed(json!([text(11_000), text(23)])));
    assert!(!failed(json!([text(11_000), text(24)])));
    let image = json!({"type":"image","mimeType":"image/png","data":"AA=="});
    assert!(failed(json!([text(20_000), image])));
    assert!(
        settings.host_passes(&json!({"outcome":"completed","result":{"content":[text(20_000)]}}))
    );
}

mod saved;
