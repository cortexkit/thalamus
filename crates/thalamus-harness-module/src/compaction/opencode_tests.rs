use super::*;
use serde_json::json;

fn entries() -> Vec<(u64, Value)> {
    vec![
        (
            0,
            json!({"info":{"id":"u1","role":"user","model":{"providerID":"anthropic","modelID":"m"}},"parts":[{"type":"text","text":"hello"}]}),
        ),
        (
            1,
            json!({"info":{"id":"a1","role":"assistant","finish":"stop","time":{"completed":2},"tokens":{"input":10,"output":3,"cache":{"read":4,"write":1}}},"parts":[{"type":"reasoning","text":"t","metadata":{"anthropic":{"signature":"s"}}},{"type":"text","text":"reply"},{"type":"tool","state":{"status":"completed","input":{},"output":"out"}}]}),
        ),
        (
            2,
            json!({"info":{"id":"u2","role":"user"},"parts":[{"type":"text","text":""}]}),
        ),
    ]
}

#[test]
fn only_text_and_finished_tool_output_are_tagged_and_signed_reasoning_is_recognised() {
    let parts = entries()[1].1["parts"].as_array().unwrap().clone();
    assert!(taggable(&parts[0]).is_none());
    assert_eq!(taggable(&parts[1]).unwrap().1, "reply");
    assert_eq!(taggable(&parts[2]).unwrap().1, "out");
    assert!(taggable(&json!({"type":"text","text":""})).is_none());
    let transcript = transcript(&entries());
    assert!(OpenCode.is_signed_reasoning(&transcript[1].parts[0]));
    assert!(!OpenCode.is_text(&transcript[1].parts[0]));
    assert!(transcript[0].completed_turn && transcript[1].completed_turn);
    assert!(!transcript[2].completed_turn);
    assert_eq!(
        model_of(&entries()),
        Some(("anthropic".into(), "anthropic/m".into()))
    );
    assert_eq!(last_usage(&entries()), Some((10, 4, 1, 3)));
}

#[test]
fn markers_are_not_transcript_messages() {
    assert!(marker(
        &json!({"info":{"id":"c","role":"user"},"parts":[{"type":"compaction","auto":false}]})
    ));
    assert!(marker(
        &json!({"info":{"id":"s","role":"assistant","summary":true},"parts":[]})
    ));
    assert!(!marker(&entries()[0].1));
    assert!(!finished(
        &json!({"info":{"id":"a","role":"assistant","time":{}},"parts":[]})
    ));
}

#[test]
fn overflow_limit_is_taken_only_from_the_providers_own_text() {
    let error = |message: &str, body: &str| json!({"info":{"role":"assistant","error":{"name":"ContextOverflowError","data":{"message":message,"responseBody":body}}}});
    assert_eq!(
        overflow(&error(
            "prompt is too long: 210,000 tokens > 200000 maximum",
            ""
        )),
        Some(Overflow {
            limit: Some(200_000)
        })
    );
    assert_eq!(
        overflow(&error(
            "bad request",
            "This model's maximum context length is 128000 tokens. However"
        )),
        Some(Overflow {
            limit: Some(128_000)
        })
    );
    assert_eq!(
        overflow(&error("request too large", "")),
        Some(Overflow { limit: None })
    );
    assert_eq!(
        overflow(&json!({"info":{"role":"assistant","error":{"name":"APIError"}}})),
        None
    );
}

#[test]
fn render_maps_ranges_tags_and_marker_to_shim_edits() {
    let transcript = transcript(&entries());
    let head =
        json!([{"info":{"role":"user"},"parts":[{"type":"text","text":"summary"}]}]).to_string();
    let plan = Plan {
        edits: vec![
            Edit::ReplaceRange {
                from: 0,
                to: 2,
                bytes: head.clone(),
            },
            Edit::PrependTag {
                mid: "a1".into(),
                part: "2".into(),
                text: "§3§ ".into(),
            },
        ]
        .into(),
    };
    let edits = render(&plan, &transcript, None).unwrap();
    let ShimEdit::Replace {
        from_mid,
        through_mid,
        messages,
    } = &edits[0]
    else {
        panic!("{edits:?}")
    };
    assert_eq!((from_mid.as_str(), through_mid.as_str()), ("u1", "a1"));
    let id = messages[0]["info"]["id"].as_str().unwrap().to_owned();
    assert!(id.starts_with("msg_ckmc"));
    // The same content gets the same id on every step.
    assert_eq!(
        render(&plan, &transcript, None).unwrap()[0],
        edits[0],
        "provider-authored ids must be stable"
    );
    assert_eq!(
        edits[1],
        ShimEdit::Prepend {
            mid: "a1".into(),
            part: 2,
            text: "§3§ ".into(),
            field: Field::Output
        }
    );
    let marker = WrittenMarker {
        through_ordinal: 1,
        compaction_mid: "c".into(),
        summary_mid: "s".into(),
        tail_mid: Some("u2".into()),
    };
    let edits = render(&plan, &transcript, Some(&marker)).unwrap();
    assert!(
        matches!(&edits[0], ShimEdit::Insert { anchor_mid, position: InsertPosition::Before, messages } if anchor_mid == "u2" && messages[0]["info"]["id"] == json!(id))
    );
    assert_eq!(
        edits.last().unwrap(),
        &ShimEdit::Drop {
            from_mid: "c".into(),
            through_mid: "s".into()
        }
    );
}

#[test]
fn estimate_counts_replacements_instead_of_the_ranges_they_cover() {
    let all = estimate(&entries(), &Plan::default());
    let head = json!([{"info":{"role":"user"},"parts":[{"type":"text","text":"s"}]}]).to_string();
    let plan = Plan {
        edits: vec![Edit::ReplaceRange {
            from: 0,
            to: 2,
            bytes: head,
        }]
        .into(),
    };
    assert!(estimate(&entries(), &plan) < all);
}

#[test]
fn a_reading_counts_cached_tokens_and_an_all_zero_row_is_no_reading() {
    let assistant = |id: &str, input: u64, read: u64, write: u64| json!({"info":{"id":id,"role":"assistant","tokens":{"input":input,"output":5,"reasoning":0,"cache":{"read":read,"write":write}}},"parts":[]});
    let mut entries = entries();
    // OpenCode stores `input` without the cached part: the request is all three counts.
    entries.push((3, assistant("a2", 20, 880, 100)));
    assert_eq!(measured_input(&entries, 0), Some((3, 1000)));
    // An aborted step's all-zero row is skipped; the earlier reading stands.
    entries.push((4, assistant("a3", 0, 0, 0)));
    assert_eq!(measured_input(&entries, 0), Some((3, 1000)));
    assert_eq!(last_usage(&entries), Some((20, 880, 100, 5)));
    // Nothing at or after the requested ordinal: no reading.
    assert_eq!(measured_input(&entries, 4), None);
    assert_eq!(measured_input(&entries, 3), Some((3, 1000)));
}
