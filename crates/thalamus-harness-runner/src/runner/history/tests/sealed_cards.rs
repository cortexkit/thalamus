use super::*;
use crate::runner::read::{
    sealed::{Call, Original, Page, PAGE},
    ReadOptions,
};

fn archived(reference: &str) -> Page {
    let call = |id: &str, key: &str, carrier: &str, pin: Option<&str>| Call {
        id: id.into(),
        name: "echo".into(),
        original: (!key.is_empty()).then(|| Original {
            key: key.into(),
            carrier: carrier.into(),
            provider: pin.map(|_| "fixture-provider".into()),
            pin: pin.map(String::from),
        }),
    };
    Page {
        reference: reference.to_owned(),
        sealed_through: 8,
        rows: BTreeMap::from([
            (
                3,
                (
                    "step-2".into(),
                    vec![
                        call("a", "old-a", crate::MODULE_ID, Some("schema-a")),
                        call("b", "old-b", "broca", Some("schema-b")),
                    ],
                ),
            ),
            (4, ("step-3".into(), vec![])),
            (5, ("step-4".into(), vec![])),
            (
                6,
                (
                    "step-5".into(),
                    vec![
                        call("a", "old-a-reused", crate::MODULE_ID, None),
                        call("b", "", "", None),
                    ],
                ),
            ),
            (7, ("step-6".into(), vec![])),
            (8, ("step-7".into(), vec![])),
        ]),
    }
}

#[tokio::test]
async fn sealed_tool_cards_follow_their_original_group() {
    let f = seeded(2).await;
    let reference = owner().session_ref().unwrap();
    let mut session = f.runner.session(&reference).unwrap().unwrap();
    session.harness = crate::runner::host::ANTIGRAVITY.into();
    let profile = crate::compaction::GEMINI_SERIALIZER_PROFILE;
    let claim = |id: &str| json!({"functionCall":{"id":id,"name":"mcp_thalamus_echo","args":{"test":true}}});
    for (n, result) in [
        (3, None),
        (4, Some("b")),
        (5, Some("a")),
        (6, None),
        (7, Some("a")),
        (8, Some("b")),
    ] {
        let mid = format!("step-{}", n - 1);
        let (role, kind, who, parts) = if let Some(id) = result {
            (
                "tool",
                "tool",
                "user",
                json!([{"functionResponse":{"id":id,"name":"mcp_thalamus_echo","response":{"output":format!("result {n}")}}}]),
            )
        } else {
            (
                "assistant",
                "model",
                "model",
                json!([claim("a"), claim("b")]),
            )
        };
        let original = json!({"id":mid,"kind":kind,"role":who,"status":3,"stepDigest":"untouched","createdAt":1,"finishedAt":2,"parts":parts});
        let raw = original.to_string();
        let seal = store::harness_content::entry_digest(&original);
        f.runner
            .store
            .write(&reference, |tx| {
                tx.put_session(&session, 1)?;
                tx.append_entries_as(
                    profile,
                    &session.lineage,
                    &[EntryInput {
                        mid: &mid,
                        raw: &raw,
                        written_at: n,
                        role,
                        parent_mid: None,
                        origin: "host",
                        host_semantic_digest: &seal,
                        entry_digest: &seal,
                        run_id: None,
                        delivered_as: None,
                        anchor_mid: None,
                        tag_rendered: false,
                    }],
                    SourceCheckpoint::default(),
                )
            })
            .unwrap();
    }
    let get = |n, media| {
        f.runner.page(
            &reference,
            &session,
            ReadMode::Range { from_ordinal: n },
            1,
            1 << 20,
            media,
            ReadOptions {
                display_facts: true,
                ..Default::default()
            },
        )
    };
    let control: Value = serde_json::from_str(&get(3, MediaMode::Inline).await.unwrap()).unwrap();
    assert_eq!(
        control["messages"][0]["tool_calls"][0]["call_key"],
        "step-2/a"
    );
    PAGE.scope(archived(&reference), async {
        let mut sample = vec![];
        for n in [3, 6] {
            let expected = archived(&reference);
            let group = &expected.rows[&n].1;
            for media in [
                MediaMode::Inline,
                MediaMode::Descriptors,
                MediaMode::MediaRefs,
                MediaMode::Blocks,
            ] {
                let ans: Value = serde_json::from_str(&get(n, media).await.unwrap()).unwrap();
                let msg = &ans["messages"][0];
                assert_eq!(msg["tool_calls"].as_array().unwrap().len(), 2);
                assert_eq!(msg["tool_times"].as_array().unwrap().len(), 2);
                for (i, c) in group.iter().enumerate() {
                    let fact = c.original.as_ref();
                    let key = fact.map(|x| x.key.as_str());
                    let carrier = fact
                        .filter(|x| x.carrier != crate::MODULE_ID)
                        .map(|x| x.carrier.as_str());
                    for kind in ["tool_calls", "tool_times"] {
                        assert_eq!(msg[kind][i]["call_key"].as_str(), key);
                        assert_eq!(msg[kind][i]["call_carrier"].as_str(), carrier);
                    }
                    assert_eq!(msg["tool_times"][i]["name"], "echo");
                    assert_eq!(
                        msg["tool_times"][i]["schema_pin"].as_str(),
                        fact.and_then(|x| x.pin.as_deref())
                    );
                    assert_eq!(
                        msg["tool_calls"][i]["dispatched_to"].as_str(),
                        fact.and_then(|x| x.provider.as_deref())
                    );
                }
                if media == MediaMode::Inline {
                    sample.push(ans);
                }
            }
            let page = history(&f, json!({"form":"display","from_ordinal":n,"limit":3}))
                .await
                .unwrap();
            let mut display: DisplayPage = serde_json::from_value(page.clone()).unwrap();
            assert_eq!(display.messages.len(), 3);
            let calls: Vec<_> = display.messages[0].row.tool_calls_mut().collect();
            assert_eq!(calls.len(), 2);
            for (call, known) in calls.iter().zip(group) {
                let fact = known.original.as_ref();
                assert_eq!(call.name, "echo");
                assert_eq!(call.call_key.as_deref(), fact.map(|x| x.key.as_str()));
                assert_eq!(
                    call.schema_pin.as_deref(),
                    fact.and_then(|x| x.pin.as_deref())
                );
                assert_eq!(
                    call.call_carrier.as_deref(),
                    fact.filter(|x| x.carrier != crate::MODULE_ID)
                        .map(|x| x.carrier.as_str())
                );
            }
            for (i, result) in display.messages.iter().enumerate().skip(1) {
                assert!(serde_json::to_string(&result.row)
                    .unwrap()
                    .contains(&format!("result {}", n + i as u64)));
            }
            sample.push(page);
        }
        if let Some(path) = std::env::var_os("PRIVATE_READER_SAMPLE") {
            std::fs::write(path, serde_json::to_vec_pretty(&sample).unwrap()).unwrap();
        }
    })
    .await;
    let tail = Page {
        reference: reference.clone(),
        sealed_through: 2,
        rows: BTreeMap::new(),
    };
    let after: Value =
        serde_json::from_str(&PAGE.scope(tail, get(3, MediaMode::Inline)).await.unwrap()).unwrap();
    assert_eq!(after["messages"], control["messages"]);
    for i in 0..6 {
        let mut wrong = archived(&reference);
        let row = wrong.rows.get_mut(&3).unwrap();
        match i {
            0 => wrong.reference = "another".into(),
            1 => row.0 = "step-5".into(),
            2 => row.1.swap(0, 1),
            3 => row.1.clear(),
            4 => {
                wrong.rows.remove(&3);
            }
            _ => wrong.sealed_through = 2,
        };
        assert!(
            PAGE.scope(wrong, get(3, MediaMode::Inline)).await.is_err(),
            "accepted mismatched archived group {i}"
        );
    }
    for missing in [3, 4, 5] {
        let mut page = archived(&reference);
        page.rows.remove(&missing);
        let answer = PAGE
            .scope(
                page,
                history(&f, json!({"form":"display","from_ordinal":3,"limit":3})),
            )
            .await;
        assert!(
            answer.is_err(),
            "accepted a display page missing archived row {missing}"
        );
    }
}
