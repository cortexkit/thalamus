//! Frozen facts exported for calls, including facts the source never recorded.
use crate::runner::export::call_row;
use serde_json::json;
use serde_json::Value;
use subc_protocol::BindIdentity;

#[test]
fn call_rows_preserve_absence_and_only_the_eight_import_members() {
    let mut seen = Default::default();
    let served = json!({"tool_call_id": "host-id", "call_key": "message/tool",
        "started_at": 12, "extra": "not an import fact"});
    assert_eq!(
        call_row("exported-message", &served, &mut seen),
        Some(json!({"mid": "exported-message", "tool_call_id": "host-id",
            "call_key": "message/tool", "started_at": 12}))
    );
    let served = json!({"tool_call_id": "id", "call_key": "message/finished",
        "call_carrier": "thalamus-pi", "schema_pin": "pin", "started_at": 1,
        "finished_at": 2, "unanswered": "step_limit"});
    assert_eq!(
        call_row("exported-message", &served, &mut seen),
        Some(json!({"mid": "exported-message", "tool_call_id": "id",
            "call_key": "message/finished", "call_carrier": "thalamus-pi",
            "schema_pin": "pin", "started_at": 1, "finished_at": 2,
            "unanswered": "step_limit"}))
    );
}

#[test]
fn call_rows_are_unique_by_effective_carrier_and_key() {
    let mut seen = Default::default();
    let own = json!({"call_key": "same", "tool_call_id": "own-id"});
    let explicit = json!({"call_key": "same", "tool_call_id": "explicit-id", "call_carrier": "thalamus-harness"});
    let imported =
        json!({"call_key": "same", "tool_call_id": "imported-id", "call_carrier": "thalamus-pi"});
    assert_eq!(
        call_row("own-mid", &own, &mut seen),
        Some(json!({"mid": "own-mid", "tool_call_id": "own-id", "call_key": "same"}))
    );
    assert_eq!(call_row("other-mid", &explicit, &mut seen), None);
    assert_eq!(
        call_row("imported-mid", &imported, &mut seen),
        Some(
            json!({"mid": "imported-mid", "tool_call_id": "imported-id", "call_key": "same", "call_carrier": "thalamus-pi"})
        )
    );
    assert_eq!(call_row("own-mid", &own, &mut seen), None);
    assert_eq!(call_row("imported-mid", &imported, &mut seen), None);
}

#[tokio::test]
async fn exported_session_calls_keep_pins_unanswered_running_and_only_held_identities() {
    use crate::runner::stand_in::{fixture, owner};
    use crate::runner::store::entries::{EntryInput, SourceCheckpoint};
    use cortexkit_role_llm_runner::read::{MediaMode, ReadMode};

    let f = fixture();
    let mut binding = owner();
    binding.identity = BindIdentity::new(crate::runner::host::OPENCODE2, "export-call-facts");
    let reference = binding.session_ref().unwrap();
    crate::runner::export::tests::idle_session(&f, &binding).await;
    let mut session = f.runner.session(&reference).unwrap().unwrap();
    session
        .imported_calls
        .push(crate::runner::call_identity::ImportedCalls {
            carrier: "thalamus-pi".into(),
            through: None,
            keys: [("facts/pinned".to_owned(), "original-key".to_owned())].into(),
        });
    let native = json!({"id": "facts", "type": "assistant", "content": [
        {"type": "tool", "id": "pinned", "name": "bash",
         "time": {"ran": 10, "completed": 20}, "state": {"status": "completed"}},
        {"type": "tool", "id": "old", "name": "bash", "state": {"status": "completed"}},
        {"type": "tool", "id": "limit", "name": "bash", "state": {"status": "error",
         "error": {"message": crate::opencode2::endpoint::NOT_EXECUTED_AT_STEP_LIMIT}}},
        {"type": "tool", "id": "running", "name": "bash", "time": {"ran": 40},
         "state": {"status": "running"}}
    ]});
    let raw = native.to_string();
    let mut discarded = native.clone();
    discarded["id"] = json!("discarded-facts");
    let discarded = discarded.to_string();
    let input = EntryInput {
        mid: "facts",
        raw: &raw,
        written_at: 999,
        role: "assistant",
        parent_mid: None,
        origin: "host",
        host_semantic_digest: "facts",
        entry_digest: "facts",
        run_id: None,
        delivered_as: None,
        anchor_mid: None,
        tag_rendered: false,
    };
    f.runner
        .store
        .write(&reference, |tx| {
            tx.put_session(&session, 1)?;
            tx.record_call_dispatch("facts/pinned", "aft", "tp1:bash:frozen")?;
            tx.append_entries_as(
                crate::compaction::serializer_profile(crate::runner::host::OPENCODE2).unwrap(),
                &session.lineage,
                std::slice::from_ref(&input),
                SourceCheckpoint::default(),
            )?;
            // A call in another history line must never leak into this export.
            tx.create_lineage("discarded")?;
            tx.append_entries_as(
                crate::compaction::serializer_profile(crate::runner::host::OPENCODE2).unwrap(),
                "discarded",
                &[EntryInput {
                    mid: "discarded-facts",
                    raw: &discarded,
                    ..input.clone()
                }],
                SourceCheckpoint::default(),
            )?;
            Ok(())
        })
        .unwrap();

    let calls = f.runner.export_calls(&reference, &session).await.unwrap();
    assert_eq!(
        calls,
        vec![
            json!({"mid": "facts", "tool_call_id": "pinned", "call_key": "original-key", "call_carrier": "thalamus-pi",
            "schema_pin": "tp1:bash:frozen", "started_at": 10, "finished_at": 20}),
            json!({"mid": "facts", "tool_call_id": "old", "call_key": "facts/old"}),
            json!({"mid": "facts", "tool_call_id": "limit", "call_key": "facts/limit", "unanswered": "not_executed"}),
            json!({"mid": "facts", "tool_call_id": "running", "call_key": "facts/running", "started_at": 40}),
        ]
    );
    let page = f
        .runner
        .page(
            &reference,
            &session,
            ReadMode::Range { from_ordinal: 0 },
            100,
            1_000_000,
            MediaMode::Inline,
            crate::runner::read::ReadOptions {
                display_facts: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let page: Value = serde_json::from_str(&page).unwrap();
    let served: Vec<Value> = page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|message| {
            message["tool_times"]
                .as_array()
                .into_iter()
                .flatten()
                .map(move |time| (message, time))
        })
        .map(|(message, time)| {
            let mut row = time.as_object().unwrap().clone();
            row.insert("mid".into(), message["mid"].clone());
            Value::Object(row)
        })
        .collect();
    assert_eq!(calls, served, "export differs from served tool_times");
    let keys = crate::runner::call_identity::CallKeys::of(&session);
    let held = f
        .runner
        .store
        .snapshot(&reference, |tx| {
            keys.of_message(&crate::runner::call_identity::index_of(tx), &native)
        })
        .unwrap();
    for (call, (_, keyed)) in calls.iter().zip(held) {
        let keyed = keyed.unwrap();
        assert_eq!(call["call_key"], keyed.key);
        assert_eq!(
            call.get("call_carrier"),
            keyed.carrier.as_ref().map(|c| json!(c)).as_ref()
        );
    }
}
