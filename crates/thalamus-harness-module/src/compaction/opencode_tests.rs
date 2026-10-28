use super::*;
use crate::bridge::shim::InsertPosition;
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

pub(super) fn tool_result_tag_edits(output: Value, attachments: Value) -> Vec<ShimEdit> {
    use crate::compaction::source::FullSlice;
    use thalamus_runner_core::{
        compaction::{Engine, SignedPolicy, SourceStep, TagRender},
        computed::{AnchorSource, Basis, Numbering},
    };
    const SESSION: &str = "992d99dfe214d0107bfedf618402a35c";
    let dir = tempfile::tempdir().unwrap();
    let (store, _) = crate::tests::open(&dir.path().join("store.db"));
    let engine = Engine::open(
        store.clone(),
        crate::high_water::test_handle(&store),
        SESSION,
    )
    .unwrap();
    let entries = vec![(
        0,
        json!({"info":{"id":"a1","role":"assistant","time":{"completed":1}},"parts":[
            {"id":"tool","type":"tool","state":{"status":"completed","output":output,"attachments":attachments}},
            {"id":"after","type":"text","text":"after"}
        ]}),
    )];
    let source = FullSlice::new(entries.clone());
    let numbering = Numbering::compute(
        Basis::new(
            SESSION,
            "lineage",
            AnchorSource::Stored {
                checkpoint: 0,
                cut: None,
            },
        ),
        &stream(&entries, &[]),
    )
    .unwrap();
    let plan = engine
        .prepare_initial_from(
            SourceStep {
                lineage: "lineage",
                source: &source,
                tags: TagRender::Render(&numbering),
                provider: "test",
                harness: &OpenCode,
                signed_policy: SignedPolicy::StripCompletedOrDefer,
                revert_below: 0,
            },
            Plan::default(),
        )
        .unwrap();
    // These standalone vectors include painted prefixes. The production renderer
    // leaves prefix painting to the window, so use the complete reference edits.
    reference_render(&plan, &transcript(&entries, &[]), None)
        .unwrap()
        .into_iter()
        .map(|edit| serde_json::from_value(serde_json::to_value(edit).unwrap()).unwrap())
        .collect()
}

fn after_tag(number: u64) -> ShimEdit {
    ShimEdit::Prepend {
        mid: "a1".into(),
        part: 1,
        text: format!("§{number}§ "),
        field: Field::Text,
    }
}

fn tool_label(text: &str) -> ShimEdit {
    ShimEdit::ReplaceText {
        mid: "a1".into(),
        part: 0,
        text: text.into(),
        field: Field::Output,
    }
}

#[test]
fn media_labels_are_forwarded_without_window_prefixes() {
    use cortexkit_role_llm_runner::tags;

    let transcript = transcript(&entries(), &[]);
    for (text, expected) in [
        (tags::image_label(13), "[image]"),
        (tags::media_label(13), "[media]"),
        (tags::dropped_placeholder(13), "[dropped §13§]"),
        ("§13§ literal output".into(), "§13§ literal output"),
        ("§13§ [image] extra".into(), "§13§ [image] extra"),
    ] {
        let plan = Plan {
            edits: vec![Edit::ReplaceText {
                mid: "a1".into(),
                part: "2".into(),
                text,
            }]
            .into(),
        };
        assert_eq!(
            render(&plan, &transcript, None).unwrap(),
            vec![ShimEdit::ReplaceText {
                mid: "a1".into(),
                part: 2,
                text: expected.into(),
                field: Field::Output,
            }]
        );
    }
}

#[test]
fn opencode_tool_result_numbers_first_non_empty_text() {
    // OpenCode stores one output string, not a list of text blocks. Its attachments
    // and all lines of output still consume only one number together.
    assert_eq!(
        tool_result_tag_edits(
            json!("first\nlater"),
            json!([{"mime":"image/png"},{"mime":"application/pdf"}])
        ),
        vec![
            ShimEdit::Prepend {
                mid: "a1".into(),
                part: 0,
                text: "§1§ ".into(),
                field: Field::Output
            },
            after_tag(2)
        ]
    );
}

#[test]
fn opencode_tool_result_ignores_empty_text() {
    assert_eq!(
        tool_result_tag_edits(json!(""), json!([{"mime":"image/png"}])),
        vec![tool_label("§1§ [image]"), after_tag(2)]
    );
}

#[test]
fn opencode_tool_result_images_only_label() {
    assert_eq!(
        tool_result_tag_edits(
            Value::Null,
            json!([{"mime":"image/png"},{"mime":"image/jpeg"}])
        ),
        vec![tool_label("§1§ [image]"), after_tag(2)]
    );
}

#[test]
fn opencode_tool_result_other_media_label() {
    for attachments in [
        json!([{"mime":"application/pdf"}]),
        json!([{"mime":"audio/wav"}]),
        json!([{"mime":"image/png"},{"mime":"text/plain"}]),
    ] {
        assert_eq!(
            tool_result_tag_edits(json!(""), attachments),
            vec![tool_label("§1§ [media]"), after_tag(2)]
        );
    }
}

#[test]
fn opencode_tool_result_without_text_or_media_is_uncounted() {
    for output in [json!(""), Value::Null, json!({"structured":42})] {
        assert_eq!(tool_result_tag_edits(output, json!([])), vec![after_tag(1)]);
    }
}

#[test]
fn only_text_and_finished_tool_output_count_and_signed_reasoning_is_recognised() {
    use cortexkit_role_llm_runner::tags::PartKind as Kind;
    let parts = entries()[1].1["parts"].as_array().unwrap().clone();
    assert_eq!(
        content("assistant", &parts[0]),
        Content::Other(Kind::Reasoning)
    );
    assert_eq!(
        content("assistant", &parts[1]),
        Content::AssistantText("reply".into())
    );
    assert_eq!(
        content("assistant", &parts[2]),
        Content::ToolResultText("out".into())
    );
    assert_eq!(
        content("user", &json!({"type":"text","text":"hi"})),
        Content::UserText("hi".into())
    );
    assert_eq!(
        content(
            "assistant",
            &json!({"type":"tool","state":{"status":"completed","output":"","attachments":[{"mime":"image/png","url":"data:"}]}})
        ),
        Content::ToolResultImageOnly
    );
    assert_eq!(
        content(
            "assistant",
            &json!({"type":"tool","state":{"status":"running"}})
        ),
        Content::Other(Kind::ToolCall)
    );
    let transcript = transcript(&entries(), &[]);
    assert!(OpenCode.is_signed_reasoning(&transcript[1].parts[0]));
    // The empty user text counts nowhere; the reply and the tool output count.
    let numbered: Vec<_> = stream(&entries(), &[])
        .iter()
        .filter(|part| cortexkit_role_llm_runner::tags::counts(part.kind))
        .map(|part| (part.id.mid.clone(), part.id.part.clone()))
        .collect();
    assert_eq!(
        numbered,
        [
            ("u1".to_owned(), "0".to_owned()),
            ("a1".to_owned(), "1".to_owned()),
            ("a1".to_owned(), "2".to_owned())
        ]
    );
    // `a1` reported `stop` while holding a tool call, so OpenCode's loop runs on and the
    // user message after it joins that run: no turn has completed yet.
    assert!(transcript.iter().all(|entry| !entry.completed_turn));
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
fn logical_marker_pair_is_unique_and_between_same_millisecond_messages() {
    let created = 123;
    let stock_id = |counter| format!("msg_{:012x}{}", created * 0x1000 + counter, "A".repeat(14));
    let cut_id = stock_id(2);
    let user = json!({"info":{"id":cut_id,"agent":"build","model":{"providerID":"p","modelID":"m"},"time":{"created":created}}});
    let pathed = json!({"info":{"path":{"cwd":"/private-test","root":"/private-test"}}});
    let tail = json!({"info":{"id":stock_id(3),"time":{"created":created}}});
    let (mut marker, mut summary) = marker_pair_of(
        &user,
        &pathed,
        "session",
        Some(tail["info"]["id"].as_str().unwrap()),
        9999,
    )
    .unwrap();
    let original = (marker.clone(), summary.clone());
    place_marker_pair_at_cut(&mut marker, &mut summary, &user, "lineage-1", Some(&tail)).unwrap();
    let marker_id = marker["info"]["id"].as_str().unwrap();
    let summary_id = summary["info"]["id"].as_str().unwrap();
    assert!(cut_id.as_str() < marker_id && marker_id < summary_id);
    for counter in 3..0x1000 {
        assert!(summary_id < stock_id(counter).as_str());
    }
    assert!(marker_id.contains('!') && summary_id.contains('!'));
    assert_eq!(marker["info"]["time"]["created"], created);
    assert_eq!(summary["info"]["time"]["created"], created);
    assert_eq!(summary["info"]["parentID"], marker["info"]["id"]);
    assert_eq!(marker["parts"][0]["messageID"], marker["info"]["id"]);
    assert_eq!(summary["parts"][0]["messageID"], summary["info"]["id"]);
    assert!(marker["parts"][0].get("tail_start_id").is_none());
    let (mut other, mut other_summary) = original;
    place_marker_pair_at_cut(
        &mut other,
        &mut other_summary,
        &user,
        "lineage-2",
        Some(&tail),
    )
    .unwrap();
    assert_ne!(marker["info"]["id"], other["info"]["id"]);
    assert_ne!(summary["info"]["id"], other_summary["info"]["id"]);
    assert!(super::marker(&marker) && super::marker(&summary));
    // The runner's own pair is never a counted message (llm-runner §4.8).
    assert!(!super::counted(&marker) && !super::counted(&summary));
}

/// llm-runner §4.8 for OpenCode 1: only a finished compaction summary and a message whose
/// every part is a compaction part are uncounted. A standalone marker, a real message
/// that also carries a compaction part, counts; so does a summary not yet finished.
#[test]
fn counted_messages_follow_the_opencode_counting_rule() {
    let row = |info: Value, parts: Value| json!({"info": info, "parts": parts});
    let text = json!([{"type":"text","text":"hi"}]);
    let compaction = json!([{"type":"compaction"}]);
    for (case, value, counts) in [
        ("user", row(json!({"role":"user"}), text.clone()), true),
        (
            "finished summary",
            row(
                json!({"role":"assistant","summary":true,"finish":"stop"}),
                text.clone(),
            ),
            false,
        ),
        (
            "summary as 1",
            row(
                json!({"role":"assistant","summary":1,"finish":"stop"}),
                text.clone(),
            ),
            false,
        ),
        (
            "unfinished summary",
            row(json!({"role":"assistant","summary":true}), text.clone()),
            true,
        ),
        (
            "summary that stopped otherwise",
            row(
                json!({"role":"assistant","summary":true,"finish":"length"}),
                text.clone(),
            ),
            true,
        ),
        (
            "compaction only",
            row(json!({"role":"user"}), compaction.clone()),
            false,
        ),
        (
            "standalone marker",
            row(
                json!({"role":"user"}),
                json!([{"type":"text","text":"x"},{"type":"compaction"}]),
            ),
            true,
        ),
        ("no parts", row(json!({"role":"user"}), json!([])), true),
    ] {
        assert_eq!(super::counted(&value), counts, "{case}");
    }
}

#[test]
fn logical_marker_rejects_an_out_of_order_imported_tail_and_bad_pair_references() {
    let user = json!({"info":{"id":"msg_00000007b002AAAAAAAAAAAAAA","agent":"build","model":{"providerID":"p","modelID":"m"},"time":{"created":123}}});
    let pathed = json!({"info":{"path":{"cwd":"/private-test","root":"/private-test"}}});
    let (mut marker, mut summary) = marker_pair_of(&user, &pathed, "session", None, 9999).unwrap();
    let original = (marker.clone(), summary.clone());
    let earlier = json!({"info":{"id":"msg_imported","time":{"created":122}}});
    assert_eq!(
        place_marker_pair_at_cut(&mut marker, &mut summary, &user, "lineage", Some(&earlier)),
        Err("cut_marker_order")
    );
    assert_eq!((marker.clone(), summary.clone()), original);
    summary["parts"][0]["messageID"] = json!("another-message");
    assert_eq!(
        place_marker_pair_at_cut(&mut marker, &mut summary, &user, "lineage", None),
        Err("marker_pair_identity")
    );
}

#[test]
fn logical_marker_storage_keeps_cut_time_in_column_and_json() {
    let root = crate::tests::scratch::scratch("logical-marker-time");
    let database = root.join("native-fixture.db");
    let conn = rusqlite::Connection::open(&database).unwrap();
    conn.execute_batch("CREATE TABLE message(id TEXT PRIMARY KEY,session_id TEXT,time_created INTEGER,time_updated INTEGER,data TEXT);
        CREATE TABLE part(id TEXT PRIMARY KEY,message_id TEXT,session_id TEXT,time_created INTEGER,time_updated INTEGER,data TEXT);").unwrap();
    let user = json!({"info":{"id":"msg_00000007b002AAAAAAAAAAAAAA","agent":"build","model":{"providerID":"p","modelID":"m"},"time":{"created":123}}});
    let pathed = json!({"info":{"path":{"cwd":"/private-test","root":"/private-test"}}});
    let (mut marker, mut summary) = marker_pair_of(&user, &pathed, "session", None, 9999).unwrap();
    place_marker_pair_at_cut(&mut marker, &mut summary, &user, "lineage", None).unwrap();
    store_messages(&database, &[marker.clone(), summary.clone()]).unwrap();
    for message in [&marker, &summary] {
        let (created, data): (u64, String) = conn
            .query_row(
                "SELECT time_created,data FROM message WHERE id=?1",
                [message["info"]["id"].as_str().unwrap()],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(created, 123);
        assert_eq!(
            serde_json::from_str::<Value>(&data).unwrap()["time"]["created"],
            123
        );
    }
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
    let transcript = transcript(&entries(), &[]);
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
    let ShimEdit::Replace { from, to, messages } = &edits[0] else {
        panic!("{edits:?}")
    };
    assert_eq!((*from, *to), (0, 2));
    let id = messages[0]["info"]["id"].as_str().unwrap().to_owned();
    assert!(id.starts_with("msg_ckmc"));
    // The same content gets the same id on every step.
    assert_eq!(
        render(&plan, &transcript, None).unwrap()[0],
        edits[0],
        "provider-authored ids must be stable"
    );
    assert_eq!(edits.len(), 1, "tags belong to the shim");
    let marker = WrittenMarker {
        through_ordinal: 1,
        compaction_mid: "c".into(),
        summary_mid: "s".into(),
        tail_mid: Some("u2".into()),
    };
    let edits = render(&plan, &transcript, Some(&marker)).unwrap();
    assert!(
        matches!(&edits[0], ShimEdit::Replace { from: 0, to: 2, messages } if messages[0]["info"]["id"] == json!(id))
    );
    assert_eq!(edits.len(), 1, "native markers belong to the shim");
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
    let assistant = |id: &str, input: u64, read: u64, write: u64, output: u64| json!({"info":{"id":id,"role":"assistant","tokens":{"input":input,"output":output,"reasoning":0,"cache":{"read":read,"write":write}}},"parts":[]});
    let mut entries = entries();
    // OpenCode stores `input` without the cached part: the request is all three counts.
    entries.push((3, assistant("a2", 20, 880, 100, 5)));
    assert_eq!(measured_input(&entries, 0), Some((3, 1000)));
    // Input estimation can retain an older reading; notice usage is response-specific.
    entries.push((4, assistant("a3", 0, 0, 0, 0)));
    assert_eq!(measured_input(&entries, 0), Some((3, 1000)));
    assert_eq!(last_usage(&entries), None);
    // Nothing at or after the requested ordinal: no reading.
    assert_eq!(measured_input(&entries, 4), None);
    assert_eq!(measured_input(&entries, 3), Some((3, 1000)));
}

#[derive(Debug, serde::Serialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum LegacyEdit {
    Insert {
        anchor_mid: String,
        position: InsertPosition,
        messages: Vec<Value>,
    },
    Replace {
        from_mid: String,
        through_mid: String,
        messages: Vec<Value>,
    },
    Drop {
        from_mid: String,
        through_mid: String,
    },
    Prepend {
        mid: String,
        part: u32,
        text: String,
        field: Field,
    },
    RemovePart {
        mid: String,
        part: u32,
    },
    ReplaceText {
        mid: String,
        part: u32,
        text: String,
        field: Field,
    },
    ReplacePart {
        mid: String,
        part: u32,
        value: Value,
    },
}

/// The old renderer is an independent oracle. Normalization below moves its marker
/// and tag work to the shim without changing replacement bodies or part edits.
fn reference_render(
    plan: &Plan,
    entries: &[Transcript],
    marker: Option<&WrittenMarker>,
) -> Result<Vec<LegacyEdit>, &'static str> {
    use LegacyEdit as ShimEdit;
    let at = |ordinal: u64| thalamus_runner_core::compaction::plan::entry_at(entries, ordinal);
    let part_of = |mid: &str, key: &str| -> Option<(u32, Value)> {
        let entry = entries.iter().rev().find(|e| e.mid == mid)?;
        let index: u32 = key.parse().ok()?;
        let part = entry.parts.get(index as usize)?;
        Some((index, serde_json::from_str(&part.bytes).ok()?))
    };
    let hidden = |ordinal: u64| marker.is_some_and(|m| ordinal <= m.through_ordinal);
    let front = || -> Option<(String, InsertPosition)> {
        let marker = marker?;
        Some(match &marker.tail_mid {
            Some(tail) => (tail.clone(), InsertPosition::Before),
            None => (marker.summary_mid.clone(), InsertPosition::After),
        })
    };
    let mut out = Vec::new();
    for edit in &plan.edits {
        match edit {
            Edit::ReplaceRange { from, to, bytes } => {
                let messages = authored(*from, *to, bytes)?;
                let insert = |anchor: String, position| ShimEdit::Insert {
                    anchor_mid: anchor,
                    position,
                    messages: messages.clone(),
                };
                if from < to {
                    if hidden(to - 1) {
                        let (anchor, position) = front().ok_or("marker_anchor")?;
                        out.push(insert(anchor, position));
                    } else {
                        let first = at(*from).ok_or("range_start")?;
                        let last = at(to - 1).ok_or("range_end")?;
                        out.push(ShimEdit::Replace {
                            from_mid: first.mid.clone(),
                            through_mid: last.mid.clone(),
                            messages,
                        });
                    }
                } else if messages.is_empty() {
                    continue;
                } else if let Some(entry) = at(*to).filter(|_| !hidden(*to)) {
                    out.push(insert(entry.mid.clone(), InsertPosition::Before));
                } else if let Some((anchor, position)) = front().filter(|_| hidden(*to)) {
                    out.push(insert(anchor, position));
                } else if let Some(last) = entries.last().filter(|e| e.ordinal + 1 == *to) {
                    out.push(insert(last.mid.clone(), InsertPosition::After));
                } else {
                    return Err("insert_anchor");
                }
            }
            Edit::PrependTag { mid, part, text } => {
                let (index, value) = part_of(mid, part).ok_or("tag_part")?;
                out.push(ShimEdit::Prepend {
                    mid: mid.clone(),
                    part: index,
                    text: text.clone(),
                    field: field(&value),
                });
            }
            Edit::RemovePart { mid, part } => {
                let (index, _) = part_of(mid, part).ok_or("remove_part")?;
                out.push(ShimEdit::RemovePart {
                    mid: mid.clone(),
                    part: index,
                });
            }
            Edit::ReplaceText { mid, part, text } => {
                let (index, value) = part_of(mid, part).ok_or("replace_text")?;
                out.push(ShimEdit::ReplaceText {
                    mid: mid.clone(),
                    part: index,
                    text: text.clone(),
                    field: field(&value),
                });
            }
            Edit::ReplacePart { mid, part, bytes } => {
                let (index, _) = part_of(mid, part).ok_or("replace_part")?;
                let value: Value = serde_json::from_str(bytes).map_err(|_| "replace_part_json")?;
                if !value.is_object() {
                    return Err("replace_part_json");
                }
                out.push(ShimEdit::ReplacePart {
                    mid: mid.clone(),
                    part: index,
                    value,
                });
            }
        }
    }
    if let Some(marker) = marker {
        out.push(ShimEdit::Drop {
            from_mid: marker.compaction_mid.clone(),
            through_mid: marker.summary_mid.clone(),
        });
    }
    Ok(out)
}

fn normalized_reference(
    plan: &Plan,
    entries: &[Transcript],
    marker: Option<&WrittenMarker>,
) -> Result<Vec<ShimEdit>, &'static str> {
    let mut out = Vec::new();
    for edit in &plan.edits {
        if matches!(edit, Edit::PrependTag { .. }) {
            continue;
        }
        let one = Plan {
            edits: vec![edit.clone()].into(),
        };
        for legacy in reference_render(&one, entries, marker)? {
            match legacy {
                LegacyEdit::Drop { .. } | LegacyEdit::Prepend { .. } => {}
                LegacyEdit::Replace { messages, .. } | LegacyEdit::Insert { messages, .. } => {
                    let Edit::ReplaceRange { from, to, .. } = edit else {
                        unreachable!()
                    };
                    let mut messages = messages;
                    if *to == from + 1 && messages.len() == 1 {
                        let mid = &entries
                            .iter()
                            .find(|entry| entry.ordinal == *from)
                            .unwrap()
                            .mid;
                        messages[0]["info"]["id"] = json!(mid);
                        for part in messages[0]["parts"].as_array_mut().unwrap() {
                            if part.is_object() {
                                part["messageID"] = json!(mid);
                            }
                        }
                    }
                    if let Some(first) = marker.and_then(|marker| {
                        entries
                            .iter()
                            .find(|entry| entry.ordinal == marker.through_ordinal + 1)
                    }) {
                        if *from <= first.ordinal
                            && first.ordinal < *to
                            && !messages
                                .iter()
                                .any(|message| message["info"]["id"] == first.mid)
                        {
                            return Err("first_mid_removed_requires_cut");
                        }
                    }
                    out.push(ShimEdit::Replace {
                        from: *from,
                        to: *to,
                        messages,
                    });
                }
                part => out.push(
                    serde_json::from_value(serde_json::to_value(part).unwrap())
                        .map_err(|_| "part_edit")?,
                ),
            }
        }
    }
    Ok(out)
}

/// Messages that exercise every estimator and renderer branch: multibyte text,
/// one-byte texts whose separately rounded sizes would differ from the rounded sum,
/// serialized tool input, reasoning, a file URL, an unknown part type, and a send the
/// runner delivered with a tool result.
fn varied() -> Vec<(u64, Value)> {
    let messages = vec![
        json!({"info": {"id": "u0", "role": "user"}, "parts": [{"type": "text", "text": "héllo wörld"}]}),
        json!({"info": {"id": "a1", "role": "assistant", "finish": "tool-calls"}, "parts": [
            {"type": "text", "text": "a"},
            {"type": "tool", "state": {"status": "completed", "input": {"filePath": "/ä", "n": 1}, "output": "out"}},
            {"type": "reasoning", "text": "think", "metadata": {"anthropic": {"signature": "s"}}}]}),
        json!({"info": {"id": "a2", "role": "assistant"}, "parts": [{"type": "text", "text": "b"}, {"type": "text", "text": "c"}]}),
        json!({"info": {"id": "u3", "role": "user", "thalamus_delivery": {"mode": "tool_result"}}, "parts": [{"type": "text", "text": "ride"}]}),
        json!({"info": {"id": "a4", "role": "assistant", "finish": "stop"}, "parts": [
            {"type": "file", "url": "file:///x.png"}, {"type": "step-start"},
            {"type": "tool", "state": {"status": "running", "input": {"q": "日本"}}}]}),
        json!({"info": {"id": "u5", "role": "user"}, "parts": [{"type": "text", "text": "d"}]}),
    ];
    messages
        .into_iter()
        .enumerate()
        .map(|(n, m)| (n as u64, m))
        .collect()
}

/// Every kind of plan edit, valid or not, aimed at present, missing, covered and
/// non-canonical parts.
fn edit_pool() -> Vec<Edit> {
    let replacement = |text: &str| {
        json!([{"info": {"role": "user"}, "parts": [{"type": "text", "text": text}]}]).to_string()
    };
    let mut pool = vec![
        Edit::ReplaceRange {
            from: 0,
            to: 1,
            bytes: replacement("sümmary"),
        },
        Edit::ReplaceRange {
            from: 1,
            to: 3,
            bytes: replacement("x"),
        },
        Edit::ReplaceRange {
            from: 2,
            to: 4,
            bytes: "[]".into(),
        },
        Edit::ReplaceRange {
            from: 3,
            to: 3,
            bytes: replacement("inserted"),
        },
        Edit::ReplaceRange {
            from: 5,
            to: 9,
            bytes: replacement("past the end"),
        },
        Edit::ReplaceRange {
            from: 4,
            to: 2,
            bytes: "not json".into(),
        },
        Edit::ReplaceRange {
            from: 6,
            to: 6,
            bytes: replacement("after the last"),
        },
    ];
    for (mid, parts) in [
        ("u0", 1),
        ("a1", 3),
        ("a2", 2),
        ("u3", 1),
        ("a4", 3),
        ("u5", 1),
        ("gone", 1),
    ] {
        for part in 0..=parts {
            let key = part.to_string();
            pool.push(Edit::PrependTag {
                mid: mid.into(),
                part: key.clone(),
                text: format!("§{part}§ "),
            });
            pool.push(Edit::RemovePart {
                mid: mid.into(),
                part: key.clone(),
            });
            pool.push(Edit::ReplaceText {
                mid: mid.into(),
                part: key.clone(),
                text: "ü".repeat(part + 1),
            });
            pool.push(Edit::ReplacePart {
                mid: mid.into(),
                part: key.clone(),
                bytes: json!({"type": "text", "text": "rp"}).to_string(),
            });
        }
        pool.push(Edit::ReplacePart {
            mid: mid.into(),
            part: "0".into(),
            bytes: "not json".into(),
        });
        pool.push(Edit::RemovePart {
            mid: mid.into(),
            part: "00".into(),
        });
        pool.push(Edit::ReplaceText {
            mid: mid.into(),
            part: "+1".into(),
            text: "plus".into(),
        });
    }
    pool
}

/// Deterministic plans drawn from [`edit_pool`]: varied sizes, orders and repeats.
fn plans() -> Vec<Plan> {
    let pool = edit_pool();
    let mut seed = 0x2545_f491_4f6c_dd1du64;
    let mut next = move || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    let mut plans = vec![Plan::default()];
    for _ in 0..600 {
        let mut plan = Plan::default();
        for _ in 0..(next() % 9) {
            plan.edits
                .push(pool[(next() % pool.len() as u64) as usize].clone());
        }
        plans.push(plan);
    }
    plans
}

#[test]
fn the_composed_estimate_equals_the_full_estimate_for_every_plan() {
    let entries = varied();
    let chars: Vec<u64> = entries
        .iter()
        .map(|(_, m)| message_facts(m).chars)
        .collect();
    let total: u64 = chars.iter().sum();
    let count = entries.len() as u64;
    for plan in plans() {
        let composed = estimate_with::<std::convert::Infallible>(
            &plan,
            count,
            total,
            |from, to| Ok(chars[from as usize..to as usize].iter().sum()),
            |mid, key| {
                Ok(entries
                    .iter()
                    .find(|(_, m)| m["info"]["id"] == mid)
                    .and_then(|(ordinal, m)| {
                        let index: usize = key.parse().ok()?;
                        (index.to_string() == key).then_some(())?;
                        part_shapes(m)
                            .get(index)
                            .map(|(_, chars)| (*ordinal, *chars))
                    }))
            },
        )
        .unwrap();
        assert_eq!(composed, estimate(&entries, &plan), "{plan:?}");
    }
}

#[test]
fn lookup_rendering_equals_the_full_renderer_for_every_plan_and_marker() {
    let entries = varied();
    let transcript = transcript(&entries, &[]);
    let shapes: std::collections::BTreeMap<String, (u64, PartShapes)> = entries
        .iter()
        .map(|(ordinal, m)| {
            (
                m["info"]["id"].as_str().unwrap().to_owned(),
                (*ordinal, part_shapes(m)),
            )
        })
        .collect();
    struct Shapes<'a> {
        mids: Vec<String>,
        shapes: &'a std::collections::BTreeMap<String, (u64, PartShapes)>,
    }
    impl RenderLookup for Shapes<'_> {
        type Error = ();
        fn first(&self) -> Result<Option<(u64, String)>, ()> {
            Ok(None)
        }
        fn mid_at(&self, ordinal: u64) -> Result<Option<String>, ()> {
            Ok(self.mids.get(ordinal as usize).cloned())
        }
        fn last(&self) -> Result<Option<(u64, String)>, ()> {
            Ok(self
                .mids
                .last()
                .map(|mid| (self.mids.len() as u64 - 1, mid.clone())))
        }
        fn part(&self, mid: &str, key: &str) -> Result<Option<(u32, bool)>, ()> {
            let Ok(index) = key.parse::<u32>() else {
                return Ok(None);
            };
            Ok(self
                .shapes
                .get(mid)
                .and_then(|(_, parts)| parts.get(index as usize).map(|(tool, _)| (index, *tool))))
        }
    }
    let lookup = Shapes {
        mids: transcript.iter().map(|e| e.mid.clone()).collect(),
        shapes: &shapes,
    };
    let markers = [
        None,
        Some(WrittenMarker {
            through_ordinal: 1,
            compaction_mid: "c".into(),
            summary_mid: "s".into(),
            tail_mid: Some("a2".into()),
        }),
        Some(WrittenMarker {
            through_ordinal: 5,
            compaction_mid: "c".into(),
            summary_mid: "s".into(),
            tail_mid: None,
        }),
    ];
    for plan in plans() {
        for marker in &markers {
            let expected = normalized_reference(&plan, &transcript, marker.as_ref());
            assert_eq!(
                render(&plan, &transcript, marker.as_ref()),
                expected,
                "{plan:?}"
            );
            assert_eq!(
                render_with(&plan, &lookup, marker.as_ref()).unwrap(),
                expected,
                "{plan:?}"
            );
        }
    }
}

#[test]
fn single_message_facts_answer_as_the_slice_functions_do() {
    let mut entries = varied();
    entries.push((6, json!({"info": {"id": "a6", "role": "assistant", "error": {"name": "ContextOverflowError", "data": {"message": "context window of 1,000 tokens"}},
        "tokens": {"input": 7, "output": 1, "reasoning": 0, "cache": {"read": 2, "write": 0}}}, "parts": []})));
    entries.push((7, json!({"info": {"id": "u7", "role": "user", "agent": "build", "model": {"providerID": "p", "modelID": "m"}, "path": {"cwd": "/"}}, "parts": []})));
    entries.push((8, json!({"info": {"id": "a8", "role": "assistant", "finish": "stop", "tokens": {"input": 5, "cache": {"read": 0, "write": 0}}}, "parts": []})));
    for (ordinal, message) in &entries {
        let one = [(*ordinal, message.clone())];
        let facts = message_facts(message);
        assert_eq!(facts.chars.div_ceil(4), estimate(&one, &Plan::default()));
        assert_eq!(facts.model, model_of(&one));
        assert_eq!(
            facts.reading,
            measured_input(&one, 0).map(|(_, tokens)| tokens)
        );
        assert_eq!(
            facts.usage.filter(|_| facts.reading.is_some()),
            last_usage(&one)
        );
        assert_eq!(facts.overflow, overflow(message));
        let alone = transcript(&one, &[]);
        assert_eq!(facts.settled, alone[0].completed_turn);
    }
}

/// A send delivered with a tool result is stored after the host's rows but read by the
/// model inside the tool result carrying it: it renders, and is numbered, right after
/// that tool result and before the model's text that followed the result.
#[test]
fn a_delivered_send_is_numbered_where_it_renders_not_where_it_is_stored() {
    let entries = vec![
        (
            0,
            json!({"info":{"id":"u1","role":"user"},"parts":[{"type":"text","text":"go"}]}),
        ),
        (
            1,
            json!({"info":{"id":"a1","role":"assistant"},"parts":[{"type":"tool","id":"prt_call","callID":"call_1","state":{"status":"completed","output":"out"}},{"type":"text","text":"after the tool"}]}),
        ),
        (
            2,
            json!({"info":{"id":"send","role":"user","thalamus_delivery":{"send_id":"s","mode":"tool_result","call_key":"prt_call"}},"parts":[{"type":"text","text":"steer"}]}),
        ),
    ];
    let numbering = thalamus_runner_core::computed::Numbering::compute(
        thalamus_runner_core::computed::Basis::new(
            "session",
            "lineage",
            thalamus_runner_core::computed::AnchorSource::Stored {
                checkpoint: 0,
                cut: None,
            },
        ),
        &stream(&entries, &[]),
    )
    .unwrap();
    assert_eq!(numbering.number_of("u1", "0"), Some(1));
    assert_eq!(numbering.number_of("a1", "0"), Some(2));
    assert_eq!(numbering.number_of("send", "0"), Some(3));
    assert_eq!(numbering.number_of("a1", "1"), Some(4));
}

#[test]
fn exposure_cleans_only_the_model_text_a_tag_rendering_run_wrote() {
    let reply = json!({"info":{"id":"a","role":"assistant"},"parts":[{"type":"text","text":"§4§ answer"},{"type":"tool","state":{"status":"completed","input":{"q":"§2§"},"output":"§3§ raw"}}]});
    let cleaned = exposed(&reply, true).unwrap();
    assert_eq!(cleaned["parts"][0]["text"], "answer");
    assert_eq!(
        cleaned["parts"][1], reply["parts"][1],
        "tool output and arguments stay"
    );
    assert!(
        exposed(&reply, false).is_none(),
        "an untagged run's text stays as written"
    );
    let user = json!({"info":{"id":"u","role":"user"},"parts":[{"type":"text","text":"§4§ mine"}]});
    assert!(exposed(&user, true).is_none(), "user text is never cleaned");
}

/// A failed call's result text is what OpenCode sends the model for it: the output it
/// produced before an interruption when its metadata records one, else its error. A
/// call still pending or running counts nowhere.
#[test]
fn a_failed_call_counts_by_the_text_opencode_sends_for_it() {
    use cortexkit_role_llm_runner::tags::PartKind as Kind;
    let failed =
        json!({"type":"tool","state":{"status":"error","input":{},"error":"no such file"}});
    assert_eq!(
        content("assistant", &failed),
        Content::ToolResultText("no such file".into())
    );
    let interrupted = json!({"type":"tool","state":{"status":"error","input":{},"error":"aborted",
        "metadata":{"interrupted":true,"output":"partial"}}});
    assert_eq!(
        content("assistant", &interrupted),
        Content::ToolResultText("partial".into())
    );
    for status in ["pending", "running"] {
        assert_eq!(
            content(
                "assistant",
                &json!({"type":"tool","state":{"status":status,"input":{}}})
            ),
            Content::Other(Kind::ToolCall),
            "{status}"
        );
    }
}
