//! Durable references use the writing step's numbers, not a reader's current view.
use super::*;
use cortexkit_role_llm_runner::output_refs as wire;

async fn setup() -> (Fixture, SessionRecord) {
    let f = fixture();
    f.store
        .migrate(
            thalamus_runner_core::NAMESPACE,
            thalamus_runner_core::MIGRATIONS,
        )
        .unwrap();
    f.call(&owner(), "session.send", send("input", "start"))
        .await
        .unwrap();
    let key = owner().session_ref().unwrap();
    let mut session = f.runner.session(&key).unwrap().unwrap();
    session.render_tags = true;
    f.runner
        .store
        .write(&key, |tx| tx.put_session(&session, 1_000_000))
        .unwrap();
    (f, session)
}

fn insert(tx: &store::Tx<'_>, session: &SessionRecord, message: &Value) -> rusqlite::Result<()> {
    let raw = message.to_string();
    tx.ingest_window(
        session,
        &[store::window::WindowInput {
            entry: store::transcript::NewEntry {
                raw: &raw,
                written_at: 1_000_000,
                run_id: None,
                delivered_as: None,
                tag_rendered: false,
            },
            tags: &[],
        }],
        None,
    )?;
    Ok(())
}

fn output() -> Value {
    json!({"info":{"id":"source","role":"assistant","time":{"created":1_000_001,"completed":1_000_002}},"parts":[{"id":"source-part","type":"tool","tool":"read","callID":"source-call","state":{"status":"completed","input":{},"output":"fixed output"}}]})
}

fn reply(text: &str) -> Value {
    json!({"info":{"id":"reply","role":"assistant","time":{"created":1_000_003,"completed":1_000_004}},"parts":[{"id":"reply-text","type":"text","text":text}]})
}

fn capture(f: &Fixture, session: &SessionRecord) -> String {
    let reference = owner().session_ref().unwrap();
    f.runner
        .store
        .write(&reference, |tx| {
            insert(tx, session, &output())?;
            tx.capture_output_ref_request(session, "source")?;
            let request = tx.output_ref_request("")?.unwrap();
            Ok(request
                .numbers
                .iter()
                .find(|(_, (mid, _))| mid == "source")
                .unwrap()
                .0
                .to_string())
        })
        .unwrap()
}

fn sets(f: &Fixture, mid: &str) -> Vec<wire::Descriptor> {
    f.runner
        .store
        .snapshot(&owner().session_ref().unwrap(), |tx| {
            tx.output_ref_descriptors(mid)
        })
        .unwrap()
}

#[tokio::test]
async fn resolve_at_step_keeps_writing_numbering_and_never_later() {
    let (f, session) = setup().await;
    let number = capture(&f, &session);
    let key = owner().session_ref().unwrap();
    f.runner
        .store
        .write(&key, |tx| tx.bind_output_ref_request("reply"))
        .unwrap();
    // A newer render has a different anchor before the old response is stored.
    f.runner
        .store
        .write(&key, |tx| {
            tx.cut_numbering_anchor(100)?;
            tx.capture_output_ref_request(&session, "source")?;
            let message = reply(&format!("$$tc({number})"));
            insert(tx, &session, &message)?;
            super::super::output_refs::record(tx, &session, &message)
        })
        .unwrap();
    let descriptor = sets(&f, "reply").pop().unwrap();
    let records = f
        .runner
        .store
        .snapshot(&key, |tx| tx.output_ref_records(&descriptor.set_id))
        .unwrap()
        .unwrap();
    assert_eq!(
        records[0].state, "resolved",
        "resolve_at_step used later numbering instead of the writing step"
    );
    assert_eq!(records[0].tag.as_deref(), Some(number.as_str()));
    assert_eq!(records[0].call_key.as_deref(), Some("source-part"));
    assert!(descriptor.check(&records));
    let served = f
        .runner
        .output_refs(
            &owner(),
            "session.output_ref_read",
            &json!({"ref_id":records[0].ref_id,"offset":0,"length":100}),
        )
        .unwrap();
    assert_eq!(
        served,
        json!({"data":"Zml4ZWQgb3V0cHV0","size":12,"format":"text"})
    );
    f.runner
        .store
        .write(&key, |tx| {
            tx.cut_numbering_anchor(200)?;
            tx.capture_output_ref_request(&session, "reply")
        })
        .unwrap();
    assert_eq!(
        f.runner
            .store
            .snapshot(&key, |tx| tx.output_ref_records(&descriptor.set_id))
            .unwrap()
            .unwrap(),
        records
    );
}

#[tokio::test]
async fn a_held_snapshot_keeps_its_call_key_and_placeholder() {
    let (f, _) = setup().await;
    let target = wire::Target::text("0", b"held placeholder".to_vec())
        .with_tool("held-call", "read", "provider")
        .held();
    let mut resolution = wire::Resolution::new();
    resolution.reply("$$tc(7)", &BTreeMap::from([(7, target)]), &mut || {
        "held-ref".into()
    });
    let descriptor =
        wire::Descriptor::new("held-set", "held-message", "rich-ui/1", &resolution.records);
    let key = owner().session_ref().unwrap();
    f.runner
        .store
        .write(&key, |tx| tx.put_output_ref_set(&descriptor, &resolution))
        .unwrap();
    let mut late = resolution.clone();
    late.records[0].state = "resolved".into();
    late.snapshots.clear();
    let late_descriptor =
        wire::Descriptor::new("held-set", "held-message", "rich-ui/1", &late.records);
    f.runner
        .store
        .write(&key, |tx| tx.put_output_ref_set(&late_descriptor, &late))
        .unwrap();
    let record = f
        .runner
        .store
        .snapshot(&key, |tx| tx.output_ref_record("held-ref"))
        .unwrap()
        .unwrap();
    assert_eq!(record.state, "held");
    assert_eq!(record.call_key.as_deref(), Some("held-call"));
    assert_eq!(
        f.runner
            .output_refs(
                &owner(),
                "session.output_ref_read",
                &json!({"ref_id":"held-ref","offset":0,"length":100})
            )
            .unwrap()["data"],
        "aGVsZCBwbGFjZWhvbGRlcg=="
    );
}

#[tokio::test]
async fn foreign_reference_is_unknown_before_content_lookup() {
    let (f, _) = setup().await;
    let mut resolution = wire::Resolution::new();
    resolution.reply(
        "$$tc(1)",
        &BTreeMap::from([(
            1,
            wire::Target::text("0", b"secret".to_vec()).with_tool("call", "read", "provider"),
        )]),
        &mut || "foreign-ref".into(),
    );
    let descriptor = wire::Descriptor::new(
        "foreign-set",
        "foreign-mid",
        "rich-ui/1",
        &resolution.records,
    );
    f.runner
        .store
        .write("another-session", |tx| {
            tx.put_output_ref_set(&descriptor, &resolution)
        })
        .unwrap();
    // Any attempted content lookup now fails, making the admission ordering observable.
    f.store
        .with_conn_fenced(|tx| tx.execute_batch("DROP TABLE harness_runner_output_ref_content"))
        .unwrap();
    for (method, params) in [
        ("session.output_refs", json!({"set_id":"foreign-set"})),
        (
            "session.output_ref_read",
            json!({"ref_id":"foreign-ref","offset":0,"length":0}),
        ),
    ] {
        assert_eq!(
            f.runner
                .output_refs(&owner(), method, &params)
                .unwrap_err()
                .code,
            "unknown_ref"
        );
    }
}

#[tokio::test]
async fn rewind_removes_sets_with_their_message() {
    let (f, session) = setup().await;
    let number = capture(&f, &session);
    let key = owner().session_ref().unwrap();
    let before = f
        .runner
        .store
        .snapshot(&key, |tx| tx.full_entry_snapshot(&session.lineage))
        .unwrap()
        .entries
        .into_iter()
        .map(|entry| serde_json::from_str(&entry.raw).unwrap())
        .collect();
    f.runner
        .store
        .write(&key, |tx| {
            let message = reply(&format!("$$tc({number})"));
            insert(tx, &session, &message)?;
            super::super::output_refs::record(tx, &session, &message)
        })
        .unwrap();
    let descriptor = sets(&f, "reply").pop().unwrap();
    lineage::resync(&f, before).await;
    assert_eq!(
        f.runner
            .output_refs(
                &owner(),
                "session.output_refs",
                &json!({"set_id":descriptor.set_id})
            )
            .unwrap_err()
            .code,
        "unknown_ref"
    );
}

#[tokio::test]
async fn published_output_ref_records_and_descriptor_are_served_unchanged() {
    let (f, _) = setup().await;
    let vector: Value =
        serde_json::from_str(cortexkit_role_llm_runner::vectors::file("output-refs.json").unwrap())
            .unwrap();
    let mut resolution = wire::Resolution::new();
    resolution.records = serde_json::from_value(vector["records"].clone()).unwrap();
    resolution.snapshots.insert(
        resolution.records[0].sha256.clone().unwrap(),
        b"output".to_vec(),
    );
    let descriptor: wire::Descriptor =
        serde_json::from_value(vector["descriptor"].clone()).unwrap();
    f.runner
        .store
        .write(&owner().session_ref().unwrap(), |tx| {
            tx.put_output_ref_set(&descriptor, &resolution)
        })
        .unwrap();
    assert_eq!(
        f.runner
            .output_refs(&owner(), "session.output_refs", &json!({"set_id":"set-1"}))
            .unwrap()["records"],
        vector["records"]
    );
    assert_eq!(
        f.runner
            .output_refs(&owner(), "session.output_ref_read", &vector["read"])
            .unwrap(),
        vector["read_reply"]
    );
    let mut row = cortexkit_role_llm_runner::display::DisplayRow::new("assistant", vec![]);
    f.runner
        .store
        .snapshot(&owner().session_ref().unwrap(), |tx| {
            super::super::output_refs::display(tx, "mid-1", &mut row)
        })
        .unwrap();
    assert_eq!(json!(row)["output_refs"], vector["descriptor"]);
}

#[tokio::test]
async fn plan_call_slots_freeze_before_the_message_finishes() {
    let (f, mut session) = setup().await;
    session.plan_identity = Some("slot-plan".into());
    let number = capture(&f, &session);
    let key = owner().session_ref().unwrap();
    let mut live = reply("streaming text");
    live["info"]["time"]
        .as_object_mut()
        .unwrap()
        .remove("completed");
    live["parts"].as_array_mut().unwrap().push(json!({"id":"show-call","type":"tool","tool":"show_ui","callID":"model-id","state":{"status":"running","input":{"data":format!("extra $$tc({number})"),"program":format!("export const x = $$tc({number})\nexport const y = \"$$tc({number})\""),"other":format!("$$tc({number})")}}}));
    let catalog: super::super::output_refs::Catalog = BTreeMap::from([(
        "show_ui".into(),
        vec![
            wire::ReferenceSlot::new("data", "token"),
            wire::ReferenceSlot::new("program", "source:rich-ui/1"),
        ],
    )]);
    f.runner
        .store
        .write(&key, |tx| {
            tx.put_output_ref_catalog(
                session.plan_identity.as_deref().unwrap_or_default(),
                &catalog,
            )?;
            super::super::output_refs::record(tx, &session, &live)
        })
        .unwrap();
    let call = sets(&f, "reply").pop().unwrap();
    assert_eq!(call.call_key.as_deref(), Some("show-call"));
    let records = f
        .runner
        .store
        .snapshot(&key, |tx| tx.output_ref_records(&call.set_id))
        .unwrap()
        .unwrap();
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].reason.as_deref(), Some("not_a_reference"));
    assert_eq!(records[1].state, "resolved");
    assert!(
        sets(&f, "reply").iter().all(|d| d.call_key.is_some()),
        "streaming text must not get a message set"
    );
    live["info"]["time"]["completed"] = json!(1_000_004);
    live["parts"][1]["state"]["status"] = json!("completed");
    live["parts"][1]["state"]["output"] = json!("shown");
    live["parts"][0]["text"] = json!(format!("$$tc({number})"));
    f.runner
        .store
        .write(&key, |tx| {
            tx.cut_numbering_anchor(100)?;
            tx.capture_output_ref_request(&session, "source")?;
            insert(tx, &session, &live)?;
            super::super::output_refs::record(tx, &session, &live)
        })
        .unwrap();
    assert_eq!(sets(&f, "reply").len(), 2);
    assert_eq!(
        f.runner
            .store
            .snapshot(&key, |tx| tx.output_ref_records(&call.set_id))
            .unwrap()
            .unwrap(),
        records
    );
}

#[tokio::test]
async fn an_image_only_tool_output_reads_the_stored_image_bytes() {
    let (f, session) = setup().await;
    let key = owner().session_ref().unwrap();
    let mut source = output();
    source["parts"][0]["state"]["output"] = json!("");
    source["parts"][0]["state"]["attachments"] =
        json!([{"type":"file","mime":"image/png","url":"data:image/png;base64,aW1hZ2U="}]);
    f.runner
        .store
        .write(&key, |tx| {
            insert(tx, &session, &source)?;
            tx.capture_output_ref_request(&session, "source")?;
            let request = tx.output_ref_request("")?.unwrap();
            let number = request
                .numbers
                .iter()
                .find(|(_, (mid, _))| mid == "source")
                .unwrap()
                .0;
            let message = reply(&format!("$$tc({number})"));
            insert(tx, &session, &message)?;
            super::super::output_refs::record(tx, &session, &message)
        })
        .unwrap();
    let descriptor = sets(&f, "reply").pop().unwrap();
    let record = f
        .runner
        .store
        .snapshot(&key, |tx| tx.output_ref_records(&descriptor.set_id))
        .unwrap()
        .unwrap()
        .remove(0);
    assert_eq!(record.format.as_deref(), Some("image"));
    assert_eq!(record.part.as_deref(), Some("0"));
    assert_eq!(
        f.runner
            .output_refs(
                &owner(),
                "session.output_ref_read",
                &json!({"ref_id":record.ref_id,"offset":0,"length":100})
            )
            .unwrap(),
        json!({"data":"aW1hZ2U=","size":5,"format":"image","mime":"image/png"})
    );
}

#[tokio::test]
async fn repeated_snapshots_count_toward_the_set_budget_even_when_deduplicated() {
    let (f, session) = setup().await;
    let key = owner().session_ref().unwrap();
    let mut source = output();
    source["parts"][0]["state"]["output"] = json!("x".repeat(wire::MAX_SNAPSHOT_BYTES));
    f.runner
        .store
        .write(&key, |tx| {
            insert(tx, &session, &source)?;
            tx.capture_output_ref_request(&session, "source")?;
            let request = tx.output_ref_request("")?.unwrap();
            let number = request
                .numbers
                .iter()
                .find(|(_, (mid, _))| mid == "source")
                .unwrap()
                .0;
            let message = reply(&format!("$$tc({number}) ").repeat(5));
            insert(tx, &session, &message)?;
            super::super::output_refs::record(tx, &session, &message)
        })
        .unwrap();
    let descriptor = sets(&f, "reply").pop().unwrap();
    let records = f
        .runner
        .store
        .snapshot(&key, |tx| tx.output_ref_records(&descriptor.set_id))
        .unwrap()
        .unwrap();
    assert_eq!(records.len(), 5);
    assert!(records[..4].iter().all(|record| record.state == "resolved"));
    assert_eq!(records[4].state, "too_large");
    assert_eq!(records[4].bytes, Some(wire::MAX_SNAPSHOT_BYTES as u64));
    assert_eq!(records[4].sha256, records[0].sha256);
    assert_eq!(
        f.runner
            .output_refs(
                &owner(),
                "session.output_ref_read",
                &json!({"ref_id":records[4].ref_id,"offset":0,"length":0})
            )
            .unwrap_err()
            .code,
        "unknown_ref"
    );
    let retained: i64 = f
        .store
        .with_conn(|connection| {
            connection.query_row(
                "SELECT COUNT(*) FROM harness_runner_output_ref_content WHERE session_ref=?1",
                [&key],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert_eq!(retained, 1, "identical snapshots are kept once per session");
}

#[tokio::test]
async fn raw_snapshot_bytes_and_read_bounds_survive_a_cut() {
    use base64::Engine;
    for text in ["stored-output-marker", "\"stored-output-marker\" §7§\nraw"] {
        let (f, session) = setup().await;
        let key = owner().session_ref().unwrap();
        let mut source = output();
        source["parts"][0]["state"]["output"] = json!(text);
        f.runner
            .store
            .write(&key, |tx| {
                insert(tx, &session, &source)?;
                tx.capture_output_ref_request(&session, "source")?;
                let request = tx.output_ref_request("")?.unwrap();
                let number = request
                    .numbers
                    .iter()
                    .find(|(_, (mid, _))| mid == "source")
                    .unwrap()
                    .0;
                let message = reply(&format!("$$tc({number})"));
                insert(tx, &session, &message)?;
                super::super::output_refs::record(tx, &session, &message)
            })
            .unwrap();
        let descriptor = sets(&f, "reply").pop().unwrap();
        let records = f
            .runner
            .store
            .snapshot(&key, |tx| tx.output_ref_records(&descriptor.set_id))
            .unwrap()
            .unwrap();
        let request = json!({"ref_id":records[0].ref_id,"offset":0,"length":wire::MAX_READ_BYTES});
        let before = f
            .runner
            .output_refs(&owner(), "session.output_ref_read", &request)
            .unwrap();
        assert_eq!(
            base64::engine::general_purpose::STANDARD
                .decode(before["data"].as_str().unwrap())
                .unwrap(),
            text.as_bytes()
        );
        f.runner
            .store
            .write(&key, |tx| {
                let first = tx.message_assignment("reply")?.unwrap().ordinal;
                tx.advance_window(
                    &session.lineage,
                    &store::window::WindowCut {
                        first_ordinal: first,
                        mid: "cut-marker".into(),
                        summary_mid: "cut-summary".into(),
                        first_mid: "reply".into(),
                        digest: "cut-digest".into(),
                        marker_written_at: None,
                        head: None,
                        fold_seed: None,
                    },
                )?;
                assert!(tx.entry_by_mid(&session.lineage, "source")?.is_none());
                Ok(())
            })
            .unwrap();
        assert_eq!(
            f.runner
                .output_refs(&owner(), "session.output_ref_read", &request)
                .unwrap(),
            before
        );
        assert_eq!(
            f.runner
                .store
                .snapshot(&key, |tx| tx.output_ref_records(&descriptor.set_id))
                .unwrap()
                .unwrap(),
            records
        );
        for (offset, length, field) in [
            (text.len() as u64 + 1, 0, "offset"),
            (0, wire::MAX_READ_BYTES + 1, "length"),
        ] {
            let error = f
                .runner
                .output_refs(
                    &owner(),
                    "session.output_ref_read",
                    &json!({"ref_id":records[0].ref_id,"offset":offset,"length":length}),
                )
                .unwrap_err();
            assert_eq!(error.code, "invalid_params");
            assert_eq!(error.detail.unwrap()["field"], field);
        }
        for (offset, length) in [(0, 0), (text.len() as u64, 1)] {
            let metadata = f
                .runner
                .output_refs(
                    &owner(),
                    "session.output_ref_read",
                    &json!({"ref_id":records[0].ref_id,"offset":offset,"length":length}),
                )
                .unwrap();
            assert_eq!(metadata["data"], "");
            assert_eq!(metadata["size"], text.len());
        }
    }
}
