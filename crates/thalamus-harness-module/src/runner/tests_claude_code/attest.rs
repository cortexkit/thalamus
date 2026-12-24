//! Claude Code citations use the shared runner's historical request records, not a
//! fresh numbering of the session file. No Claude Code executable runs in these tests.
use super::*;
use crate::neutral::store::CompactionStore;
use crate::neutral::views::{Rendered, Shown};
use serde_json::json;
use store::tool_call_records::{CallState, ToolCallRecord};

const KEY: &str = "msg_citing/toolu_citation";

async fn seeded() -> (Rig, CompactionStore, String) {
    let user = says("user", "the person's citation");
    let rig = Rig::new(&format!(
        "{}\n{}\n",
        json!({"type": "user", "message": user}),
        request("citation-request", None, 0, &[&user]),
    ))
    .await;
    own_fact_turn(&rig, &user);
    rig.catch_up().await;
    crate::runner::test_providers::attach_to_runner(
        &rig.runner,
        &rig._f.store,
        &Arc::new(crate::runner::test_providers::Mc::default()),
    );
    let page = rig.call("session.read", json!({})).await;
    let mid = page["messages"][0]["mid"].as_str().unwrap().to_owned();
    let numbers = CompactionStore::open(rig._f.store.clone()).unwrap();
    numbers
        .record_numbers(&rig.reference(), 1_000, &[(7, mid.clone(), "0".into())])
        .unwrap();
    let mut stored = numbers.load(&rig.reference()).unwrap();
    stored.requests.push(Rendered {
        at_ms: 1_000,
        view: None,
        shown: Some(Shown::new(vec![7], 7)),
        estimate: None,
    });
    numbers.put(&rig.reference(), &stored).unwrap();
    let record = ToolCallRecord {
        tool_route: None,
        call_key: KEY.into(),
        tool_call_id: "toolu_citation".into(),
        incarnation: "incarnation".into(),
        provider: "prefrontal-core".into(),
        tool: "echo".into(),
        schema_pin: "pin".into(),
        args_digest: "digest".into(),
        args: None,
        execution_mode: None,
        scope: "{}".into(),
        deadline_at: 60_000,
        state: CallState::Dispatched,
        outcome: None,
        provider_key: KEY.into(),
        dispatches: 1,
        withdrawal: None,
        pre_tool: None,
    };
    rig.runner
        .store
        .write(&rig.reference(), |tx| tx.record_tool_call(&record, 1_500))
        .unwrap();
    (rig, numbers, mid)
}

#[tokio::test]
async fn claude_code_tag_read_uses_the_citing_requests_number_and_stored_part() {
    let (rig, numbers, mid) = seeded().await;
    // A later view reuses the number. It cannot change an already made citation.
    numbers
        .record_numbers(&rig.reference(), 2_000, &[(7, "later".into(), "0".into())])
        .unwrap();
    let answer = rig
        .call("session.read", json!({"tag": 7, "call_key": KEY}))
        .await;
    assert_eq!(answer["entry"]["mid"], mid, "{answer}");
    assert_eq!(
        answer["entry"]["message"]["content"],
        "the person's citation"
    );
    assert_eq!(answer["part"], 0);
    let _: cortexkit_role_llm_runner::read::TagReadAnswer = serde_json::from_value(answer).unwrap();
}

#[tokio::test]
async fn claude_code_tag_read_refuses_unseen_numbers_unknown_calls_and_nonowners() {
    let (rig, _, _) = seeded().await;
    for (key, tag, code) in [
        (KEY, 6, errors::UNKNOWN_TAG),
        ("msg_foreign/toolu_foreign", 7, errors::UNKNOWN_CALL),
    ] {
        let body = json!({"method": "session.read", "params": {"tag": tag, "call_key": key}});
        let refusal = rig
            .runner
            .dispatch(&rig.binding, body.to_string().as_bytes())
            .await
            .unwrap_err();
        assert_eq!(refusal.code, code, "{refusal:?}");
    }
    let mut reader = rig.binding.clone();
    reader.principal = Some(Principal::Reserved {
        module_id: "other-reader".into(),
    });
    let refusal = rig
        .runner
        .dispatch(
            &reader,
            json!({"method": "session.read", "params": {"tag": 7, "call_key": KEY}})
                .to_string()
                .as_bytes(),
        )
        .await
        .unwrap_err();
    assert_eq!(refusal.code, errors::SCOPE_OWNER_MISMATCH);
}

#[tokio::test]
async fn claude_code_tag_read_never_invents_a_number_for_an_unnumbered_request() {
    let (rig, numbers, _) = seeded().await;
    // The historical call predates numbered rendering. A later read can number the
    // same stored message, but that cannot make the earlier request show the number.
    rig.runner
        .store
        .write(&rig.reference(), |tx| {
            tx.record_tool_call(
                &ToolCallRecord {
                    tool_route: None,
                    call_key: "msg_before/toolu_before".into(),
                    tool_call_id: "toolu_before".into(),
                    ..tx.tool_call_record(KEY)?.unwrap()
                },
                500,
            )
        })
        .unwrap();
    let mut stored = numbers.load(&rig.reference()).unwrap();
    stored.requests.clear();
    numbers.put(&rig.reference(), &stored).unwrap();
    let refused = rig.runner.dispatch(&rig.binding,
        json!({"method": "session.read", "params": {"tag": 7, "call_key": "msg_before/toolu_before"}})
            .to_string().as_bytes()).await.unwrap_err();
    assert_eq!(refused.code, errors::UNKNOWN_TAG, "{refused:?}");
}

#[test]
fn claude_code_message_marks_admit_kept_and_relayed_notices_only_for_the_scope_owner() {
    let owner = stand_in::owner();
    for body in [
        json!({"notice": true, "speaks_for": {"agent_id": "agent-a", "name": "Ada"}}),
        json!({"notice": true, "keep": true}),
    ] {
        let marks = crate::runner::send::message_marks(
            &owner,
            GROUPS_CLAUDE_CODE,
            body.as_object().unwrap(),
        )
        .unwrap();
        assert_eq!(serde_json::to_value(marks).unwrap(), body);
        let refused = crate::runner::send::message_marks(
            &stand_in::binding_as("aft"),
            GROUPS_CLAUDE_CODE,
            body.as_object().unwrap(),
        )
        .unwrap_err();
        assert_eq!(refused.code, errors::INVALID_PARAMS);
    }
}

/// The session file holds only bytes; the exact send receipt supplies attribution on
/// every reader surface, including the entry returned for a citation.
#[tokio::test]
async fn claude_code_message_marks_follow_the_send_receipt_on_reads_history_and_tags() {
    use thalamus_harness::contract::{DeliveryId, MessageId};
    use thalamus_harness::ledger::{HostDeliveryMetadata, Timestamp};
    let (rig, _, mid) = seeded().await;
    let template_ref = stand_in::owner().session_ref().unwrap();
    let mut send: SendRecord = rig
        ._f
        .runner
        .store
        .snapshot(&template_ref, |tx| Ok(tx.sends::<SendRecord>()?.remove(0)))
        .unwrap();
    let delivery = {
        let mut ledger = rig._f.ledger.lock().unwrap();
        let mut delivery = ledger
            .record(&DeliveryId(send.delivery_id.clone()))
            .unwrap()
            .unwrap()
            .request;
        delivery.delivery_id = DeliveryId("attest-notice-delivery".into());
        delivery.session = rig.handle.clone();
        delivery.text = "the person's citation".into();
        ledger.accept(delivery.clone(), Timestamp(1_000)).unwrap();
        ledger
            .bind_host_metadata(
                &delivery.delivery_id,
                HostDeliveryMetadata {
                    encoding: "claude-code-v1".into(),
                    message_id: MessageId(mid),
                    part_id: "0".into(),
                },
            )
            .unwrap();
        delivery
    };
    let marks = json!({"notice": true, "keep": true,
        "speaks_for": {"agent_id": "agent-a", "name": "Ada"}});
    send.delivery_id = delivery.delivery_id.0;
    send.send_id = "attest-notice".into();
    send.marks = serde_json::from_value(marks.clone()).unwrap();
    send.client_message_id = Some("client-notice-1".into());
    rig.runner
        .store
        .write(&rig.reference(), |tx| tx.put_send(&send.send_id, &send))
        .unwrap();
    let plain = rig.call("session.read", json!({})).await;
    let facts = rig
        .call("session.read", json!({"include_display_facts": true}))
        .await;
    let raw = rig.call("session.history", json!({})).await;
    let display = rig
        .call("session.history", json!({"form": "display"}))
        .await;
    let tag = rig
        .call("session.read", json!({"tag": 7, "call_key": KEY}))
        .await;
    for surface in [
        &facts["messages"][0],
        &raw["messages"][0],
        &display["messages"][0]["row"],
        &tag["entry"],
    ] {
        for key in ["notice", "keep", "speaks_for"] {
            assert_eq!(surface[key], marks[key], "{surface}");
        }
        assert_eq!(surface["sender"], "prefrontal-core", "{surface}");
    }
    for key in [
        "notice",
        "keep",
        "speaks_for",
        "sender",
        "client_message_id",
    ] {
        assert!(plain["messages"][0].get(key).is_none(), "{plain}");
    }
    assert_eq!(tag["entry"], facts["messages"][0]);
    assert_eq!(tag["entry"]["client_message_id"], "client-notice-1");
    assert_eq!(
        facts["messages"][0]["message"],
        plain["messages"][0]["message"]
    );
    assert_eq!(facts["history_version"], plain["history_version"]);
}

#[tokio::test]
async fn claude_code_tag_read_names_unknown_number_stretches_in_its_refusal() {
    use crate::runner::store::number_unknown::{Cause, Kind};
    let (rig, _, mid) = seeded().await;
    let session = rig.runner.session(&rig.reference()).unwrap().unwrap();
    rig.runner
        .store
        .write(&rig.reference(), |tx| {
            let ordinal = tx.entry_ordinal(&session.lineage, &mid)?.unwrap();
            tx.fix_numbers_unknown(
                &session.lineage,
                Kind::Down,
                ordinal,
                ordinal,
                0,
                12,
                Some(&mid),
                Cause::CountMissed,
            )
        })
        .unwrap()
        .expect("the stretch is fixed");
    let refusal = rig
        .runner
        .dispatch(
            &rig.binding,
            json!({"method": "session.read", "params": {"tag": 8, "call_key": KEY}})
                .to_string()
                .as_bytes(),
        )
        .await
        .unwrap_err();
    assert_eq!(refusal.code, errors::UNKNOWN_TAG);
    assert_eq!(refusal.detail, Some(json!({"cause": "numbers_unknown"})));
}
