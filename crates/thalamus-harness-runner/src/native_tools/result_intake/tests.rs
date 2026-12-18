use super::*;

fn policy(cut: bool, format: Format) -> Policy {
    Policy { cut, format }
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
    assert_eq!(off.failure(refusal(65_536), true).outcome, refusal(65_536));
    assert_eq!(
        json!(off.failure(refusal(65_537), true).outcome),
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
    assert_eq!(intake.cut, Some(ResultCut::new(0, 204)));
    let result = completed(intake.outcome);
    assert_eq!(result["isError"], true);
    assert_eq!(result["errorCode"], body["errorCode"]);
    assert_eq!(result["structuredContent"], body["structuredContent"]);
    assert_eq!(result["result"], body["result"]);
    assert_eq!(result["future"], body["future"]);
    assert_eq!(result["content"][0]["text"].as_str().unwrap().len(), 51_200);
    assert_eq!(
        result["content"][1]["text"],
        "[The runner cut this result: 0 more lines (204 bytes) were left out.]"
    );
}

#[test]
fn tool_result_dispatch_requires_both_declarations_not_the_shape() {
    let body = json!({"content":[{"type":"text","text":"x"}], "structuredContent":{"blob":"x".repeat(60_000)}});
    let unknown = ResultFormat::from("future/v2".to_owned());
    for bind in [false, true] {
        for (catalog, v1) in [
            (None, false),
            (Some(&unknown), false),
            (Some(&ResultFormat::ToolResultV1), bind),
        ] {
            let intake = policy(true, Format::negotiated(bind, catalog)).payload(body.clone());
            let output = completed(intake.outcome);
            if v1 {
                assert_eq!(intake.cut, None);
                assert_eq!(output, body);
            } else {
                assert!(intake.cut.is_some());
                assert_eq!(output["content"][0]["text"].as_str().unwrap().len(), 51_200);
                assert_eq!(output["structuredContent"], body["structuredContent"]);
                assert!(output.get("output").is_none());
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
            {"type":"text","text":"[The runner cut this result: 0 more lines (1 bytes) were left out.]"}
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
        let invalid = TerminalReply::Payload(body.clone()).intake(policy(true, Format::V1));
        assert_eq!(invalid.cut, None);
        assert_eq!(json!(invalid.outcome)["code"], "invalid_provider_reply");
        assert!(matches!(
            TerminalReply::Payload(body)
                .intake(policy(true, Format::Legacy))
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
            "[The runner cut this result: 1 more line (1 bytes) was left out.]",
        ),
        (
            format!("{}é", "x".repeat(51_199)),
            Some("x".repeat(51_199)),
            Some(ResultCut::new(0, 2)),
            "[The runner cut this result: 0 more lines (2 bytes) were left out.]",
        ),
        (
            format!("{}\r\n", "x".repeat(51_199)),
            Some("x".repeat(51_199)),
            Some(ResultCut::new(0, 2)),
            "[The runner cut this result: 0 more lines (2 bytes) were left out.]",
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
            {"type":"text","text":"[The runner cut this result: 1 more line (17 bytes) was left out.]"}]})
    );
}

#[test]
fn tool_result_controls_are_not_cut_and_only_provider_errors_are_refusals() {
    let on = policy(true, Format::Legacy);
    let body = json!({"code":"a_data_field","message":"x".repeat(51_201)});
    let data = TerminalReply::Payload(body).intake(on);
    assert!(data.cut.is_some());
    assert!(matches!(data.outcome, Outcome::Completed { .. }));
    let status = TerminalReply::Status(Outcome::Completed {
        result: json!("x".repeat(65_537)),
    });
    assert_eq!(status.intake(on).cut, None);
    let refusal = Outcome::ProviderError {
        code: "own_code".into(),
        message: "x".repeat(51_201),
        detail: Value::Null,
    };
    let synthetic = on.failure(refusal.clone(), false);
    assert_eq!(synthetic.cut, None);
    assert_eq!(synthetic.outcome, refusal);
    let provider = on.failure(refusal, true);
    assert_eq!(provider.cut, Some(ResultCut::new(0, 1)));
    let result = json!(provider.outcome);
    assert_eq!(result["code"], "own_code");
    assert_eq!(
        result["message"],
        format!(
            "{}\n[The runner cut this result: 0 more lines (1 bytes) were left out.]",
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
        completed(policy(false, Format::V1).payload(body.clone()).outcome),
        body
    );
}

#[tokio::test]
async fn withdrawal_tool_result_cuts_only_a_retained_payload() {
    let on = Some(policy(true, Format::Legacy));
    let retained = super::super::finish_withdrawal(
        Ok(json!({"result": {
            "answer":"completed", "result_retained":true,
            "result":{"code":"data","message":"x".repeat(51_201)}
        }})),
        None,
        on,
    )
    .await;
    assert!(matches!(retained.outcome, Outcome::Completed { .. }));
    assert!(retained.cut.is_some());

    let without_result = super::super::finish_withdrawal(
        Ok(json!({
            "answer":"completed", "result_retained":false, "outcome":"succeeded"
        })),
        None,
        Some(policy(true, Format::V1)),
    )
    .await;
    assert_eq!(without_result.cut, None);
    assert_eq!(
        completed(without_result.outcome)["content"][0]["text"],
        "The provider retained only the call outcome: succeeded."
    );

    let withdrawn =
        super::super::finish_withdrawal(Ok(json!({"answer":"withdrawn"})), None, on).await;
    assert_eq!(withdrawn.cut, None);
    assert_eq!(withdrawn.outcome, Outcome::Cancelled);
}
