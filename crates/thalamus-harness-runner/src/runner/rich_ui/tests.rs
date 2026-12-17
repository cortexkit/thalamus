use super::*;
use crate::runner::{
    stand_in::{fixture, owner, Fixture},
    tests::{send, worker_plan},
    RunRecord, SendRecord,
};
use serde_json::json;
use thalamus_harness::{
    contract::{DeliveryId, LandedVia, MessageId},
    ledger::{LandedEvidence, ReceiptState, Timestamp},
};

fn stamp(digit: char) -> Value {
    json!({"dialect": "1.0", "catalog_digest": digit.to_string().repeat(64)})
}

fn set_stamp(f: &Fixture, value: Value) {
    let mut stamps = f.provider.rich_ui.lock().unwrap();
    stamps.clear();
    if !value.is_null() {
        stamps.insert("prefrontal-core".into(), value);
    }
}

fn session(f: &Fixture) -> SessionRecord {
    f.runner
        .session(&owner().session_ref().unwrap())
        .unwrap()
        .unwrap()
}

fn run(f: &Fixture, id: &str) -> RunRecord {
    f.runner
        .store
        .read(&owner().session_ref().unwrap(), |tx| tx.run(id))
        .unwrap()
        .unwrap()
}

fn value(stamp: Option<RichUiStamp>) -> Value {
    serde_json::to_value(stamp).unwrap()
}

async fn start(f: &Fixture, id: &str, plan: Option<Value>) -> String {
    let mut params = send("hello", id);
    if let Some(plan) = plan {
        params["plan"] = plan;
    }
    let reply = f.call(&owner(), "session.send", params).await.unwrap();
    f.handover_finished(&owner().session_ref().unwrap()).await;
    reply["run_id"].as_str().unwrap().into()
}

async fn admitted() -> (Fixture, String) {
    let f = fixture();
    set_stamp(&f, stamp('a'));
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "Persona".into());
    let first = start(&f, "first", Some(worker_plan())).await;
    f.observe(&owner().session_ref().unwrap()).await;
    assert_eq!(value(run(&f, &first).rich_ui), stamp('a'));
    (f, first)
}

async fn finish(f: &Fixture) {
    f.host.answer(&f.host.only(), "answer");
    f.observe(&owner().session_ref().unwrap()).await;
}

#[tokio::test]
async fn rich_ui_no_mid_run_apply_wire_is_unchanged() {
    let mut replies = Vec::new();
    for stamp_value in [stamp('a'), Value::Null] {
        let f = fixture();
        set_stamp(&f, stamp_value);
        f.provider
            .texts
            .lock()
            .unwrap()
            .insert("prefrontal-core".into(), "Persona".into());
        let id = start(&f, "first", Some(worker_plan())).await;
        f.observe(&owner().session_ref().unwrap()).await;
        finish(&f).await;
        // The run and incarnation are allocated by the fixture. Substitute just those
        // identifiers, leaving the bytes and member ordering of every reply intact.
        let session = session(&f);
        let incarnation = session.incarnation();
        let normalize = |wire: &str| {
            wire.replace(&id, "synthetic-run")
                .replace(&incarnation, "synthetic-incarnation")
        };
        for (method, params) in [
            ("session.head", json!({})),
            (
                "session.history",
                json!({"form": "display", "from_ordinal": 1, "limit": 100}),
            ),
            (
                "session.read",
                json!({"from_ordinal": 1, "limit": 100, "include_rich_ui": true}),
            ),
            ("session.read", json!({"from_ordinal": 1, "limit": 100})),
        ] {
            let body = json!({"method": method, "params": params}).to_string();
            let bytes = f.runner.dispatch(&owner(), body.as_bytes()).await.unwrap();
            replies.push(normalize(&bytes));
        }
        let mut sub = f
            .runner
            .subscribe(&owner(), &json!({"from": "start"}))
            .await
            .unwrap();
        let wire = f
            .runner
            .poll(&mut sub)
            .unwrap()
            .into_iter()
            .find(|frame| frame["event"]["type"] == "run_started")
            .unwrap();
        replies.push(normalize(&wire.to_string()));
    }
    let vectors = include_str!("../fixtures/no-mid-run-rich-ui.jsonl");
    assert_eq!(replies, vectors.lines().collect::<Vec<_>>());
}

async fn refresh(f: &Fixture, generation: u64, next: Value, text: &str) {
    refresh_plan(f, generation, next, text, worker_plan()).await;
}

async fn refresh_plan(f: &Fixture, generation: u64, next: Value, text: &str, plan: Value) {
    set_stamp(f, next);
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), text.into());
    f.provider.tool_descriptions.lock().unwrap().insert(
        ("aft".into(), "read".into()),
        format!("read generation {generation}"),
    );
    let mut params = json!({
        "plan": plan, "generation": generation, "policy": "notes_until_rebuild"
    });
    let joined = {
        let texts = f.provider.texts.lock().unwrap();
        ["prefrontal-core", "aft"]
            .iter()
            .filter_map(|provider| texts.get(*provider))
            .filter(|text| !text.is_empty())
            .map(String::as_str)
            .collect::<Vec<_>>()
            .join("\n\n")
    };
    let next_system = (!joined.is_empty()).then_some(joined);
    if session(f).launch.bootstrap.system != next_system {
        params["system_note"] = json!("The persona was updated.");
    }
    let reply = f.call(&owner(), "session.refresh", params).await.unwrap();
    assert_eq!(reply["applies_from_next_run"], false, "{reply}");
    assert!(session(f).change.pending.as_ref().unwrap().tools_changed);
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn reply_method_pending_plan_does_not_lend_its_method_with_its_rich_ui_stamp() {
    use crate::runner::tests_reply_method::method_plan;

    if !crate::runner::declare_reply_method() {
        return;
    }
    let f = fixture();
    set_stamp(&f, stamp('a'));
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "Persona".into());
    start(&f, "first", Some(method_plan(worker_plan(), Some("say")))).await;
    f.observe(&owner().session_ref().unwrap()).await;
    refresh_plan(
        &f,
        1,
        stamp('b'),
        "Persona",
        method_plan(worker_plan(), Some("text")),
    )
    .await;
    finish(&f).await;
    let next = start(&f, "while-pending", None).await;
    f.observe(&owner().session_ref().unwrap()).await;
    assert_started(&f, &next, stamp('b'));
    let started = f
        .runner
        .event_log(&owner().session_ref().unwrap())
        .into_iter()
        .find(|e| e["event"] == "run_started" && e["run_id"] == next)
        .unwrap();
    assert_eq!(started["reply_method"], "say", "{started}");
    assert_eq!(
        session(&f).change.pending.as_ref().unwrap().reply_method,
        Some(crate::runner::reply_method::ReplyMethod::Text)
    );
}

fn assert_started(f: &Fixture, id: &str, expected: Value) {
    assert_eq!(value(run(f, id).rich_ui), expected, "run record");
    let events = f.runner.event_log(&owner().session_ref().unwrap());
    let event = events
        .iter()
        .find(|e| e["event"] == "run_started" && e["run_id"] == id)
        .unwrap();
    assert_eq!(
        event.get("rich_ui").cloned().unwrap_or(Value::Null),
        expected,
        "run_started"
    );
}

async fn assert_served(f: &Fixture, id: &str, expected: Value) {
    let head = f.call(&owner(), "session.head", json!({})).await.unwrap();
    assert_eq!(head["last_run_state"]["run_id"], id, "{head}");
    assert_eq!(
        head.get("last_run_rich_ui").cloned().unwrap_or(Value::Null),
        expected
    );
    let read = f
        .call(
            &owner(),
            "session.read",
            json!({"from_ordinal": 1, "limit": 100,
        "include_rich_ui": true}),
        )
        .await
        .unwrap();
    let reply = read["messages"]
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .find(|e| e["role"] == "assistant")
        .unwrap_or_else(|| panic!("no reply served: {read}"));
    assert_eq!(
        reply.get("rich_ui").cloned().unwrap_or(Value::Null),
        expected
    );
}

fn assert_pending_untouched(f: &Fixture, before: &SessionRecord) {
    let after = session(f);
    assert_eq!(after.baseline, before.baseline);
    assert_eq!(after.change, before.change);
    assert_eq!(after.launch, before.launch);
    assert_eq!(after.baseline.applied_generation, 0);
    assert!(!f
        .runner
        .event_log(&owner().session_ref().unwrap())
        .iter()
        .any(|e| e["event"] == "plan_applied"));
}

#[tokio::test]
async fn rich_ui_same_item_text_promotes_pending_stamp_durably_at_run_start() {
    let (mut f, first) = admitted().await;
    refresh(&f, 1, stamp('b'), "Persona").await;
    let before = session(&f);
    assert_eq!(value(of_frozen(&before.frozen)), stamp('a'));
    assert_started(&f, &first, stamp('a'));
    finish(&f).await;
    assert_served(&f, &first, stamp('a')).await;

    // A parked delivery exposes the provisional record without starting a run.
    *f.host.park_next_delivery.lock().unwrap() = true;
    let next = start(&f, "next", None).await;
    assert_eq!(run(&f, &next).state, "pending");
    assert_eq!(
        value(run(&f, &next).rich_ui),
        stamp('b'),
        "provisional run record"
    );
    assert_eq!(
        value(of_frozen(&session(&f).frozen)),
        stamp('a'),
        "not durable before landing"
    );
    let send_id = run(&f, &next).send_id;
    let send = f
        .runner
        .store
        .read(&owner().session_ref().unwrap(), |tx| {
            tx.send::<SendRecord>(&send_id)
        })
        .unwrap()
        .unwrap();
    let delivery = DeliveryId(send.delivery_id);
    let mid = f
        .ledger
        .lock()
        .unwrap()
        .record(&delivery)
        .unwrap()
        .unwrap()
        .host_metadata
        .unwrap()
        .message_id
        .0;
    let native = f.host.only();
    f.host
        .sessions
        .lock()
        .unwrap()
        .get_mut(&native)
        .unwrap()
        .rows
        .push(json!({
            "id": mid, "type": "user", "time": {"created": 2_000_000}, "text": "hello"
        }));
    f.host
        .sessions
        .lock()
        .unwrap()
        .get_mut(&native)
        .unwrap()
        .busy = true;
    f.ledger
        .lock()
        .unwrap()
        .transition(
            &delivery,
            ReceiptState::Landed {
                via: LandedVia::Native,
                evidence: LandedEvidence::HostHistory {
                    message_id: MessageId(mid),
                },
            },
            Timestamp(2_000_000),
        )
        .unwrap();
    f.observe(&owner().session_ref().unwrap()).await;
    assert_started(&f, &next, stamp('b'));
    assert_eq!(value(of_frozen(&session(&f).frozen)), stamp('b'));
    assert_pending_untouched(&f, &before);
    finish(&f).await;
    assert_served(&f, &next, stamp('b')).await;
    assert_started(&f, &first, stamp('a'));

    // A later pending answer with different text cannot undo the durable promotion.
    refresh(&f, 2, stamp('c'), "Different persona").await;
    f.restart();
    let after_restart = start(&f, "after-restart", None).await;
    f.observe(&owner().session_ref().unwrap()).await;
    assert_started(&f, &after_restart, stamp('b'));
    assert_eq!(session(&f).baseline.applied_generation, 0);
    finish(&f).await;
    f.call(
        &owner(),
        "session.flush_prefix",
        json!({"send_id": "flush"}),
    )
    .await
    .unwrap();
    let applied = start(&f, "applied", None).await;
    f.observe(&owner().session_ref().unwrap()).await;
    assert_started(&f, &applied, stamp('c'));
    assert_eq!(session(&f).baseline.applied_generation, 2);
}

#[tokio::test]
async fn rich_ui_changed_item_text_waits_until_plan_applies() {
    let (f, _) = admitted().await;
    refresh(&f, 1, stamp('c'), "Different persona").await;
    finish(&f).await;
    let next = start(&f, "next", None).await;
    f.observe(&owner().session_ref().unwrap()).await;
    assert_started(&f, &next, stamp('a'));
    finish(&f).await;
    f.call(
        &owner(),
        "session.flush_prefix",
        json!({"send_id": "flush"}),
    )
    .await
    .unwrap();
    let applied = start(&f, "applied", None).await;
    f.observe(&owner().session_ref().unwrap()).await;
    assert_started(&f, &applied, stamp('c'));
}

#[tokio::test]
async fn rich_ui_same_item_text_can_remove_pending_stamp() {
    let (f, _) = admitted().await;
    refresh(&f, 1, Value::Null, "Persona").await;
    finish(&f).await;
    let next = start(&f, "next", None).await;
    f.observe(&owner().session_ref().unwrap()).await;
    assert_started(&f, &next, Value::Null);
    assert_eq!(of_frozen(&session(&f).frozen), None);
    finish(&f).await;
    assert_served(&f, &next, Value::Null).await;
}

#[tokio::test]
async fn rich_ui_matching_item_promotes_despite_unrelated_changed_system_text() {
    let (f, _) = admitted().await;
    finish(&f).await;
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("aft".into(), "New unrelated text".into());
    refresh(&f, 1, stamp('b'), "Persona").await;
    let before = session(&f);
    assert_ne!(
        before.launch.bootstrap.system.as_deref(),
        before
            .change
            .pending
            .as_ref()
            .unwrap()
            .system
            .as_deref()
            .map(String::as_str)
    );
    let next = start(&f, "next", None).await;
    f.observe(&owner().session_ref().unwrap()).await;
    assert_started(&f, &next, stamp('b'));
    assert_pending_untouched(&f, &before);
}

#[tokio::test]
async fn rich_ui_person_stamp_promotion_rolls_back_with_its_run_start() {
    let (f, _) = admitted().await;
    refresh(&f, 1, stamp('b'), "Persona").await;
    let mut record = session(&f);
    let before = serde_json::to_value(&record).unwrap();
    let result = f.runner.store.write(&owner().session_ref().unwrap(), |tx| {
        record_start(tx, &mut record, 2_000_000)?;
        tx.event(run_started(
            "rolled-back",
            of_frozen(&record.frozen).as_ref(),
        ));
        Err::<(), _>(rusqlite::Error::InvalidQuery)
    });
    assert!(result.is_err());
    assert_eq!(serde_json::to_value(session(&f)).unwrap(), before);
    assert!(!f
        .runner
        .event_log(&owner().session_ref().unwrap())
        .iter()
        .any(|e| e["run_id"] == "rolled-back"));
}

#[tokio::test]
async fn rich_ui_person_started_run_promotes_pending_stamp_in_its_transaction() {
    let (f, _) = admitted().await;
    finish(&f).await;
    refresh(&f, 1, stamp('b'), "Persona").await;
    let reference = owner().session_ref().unwrap();
    let mut record = session(&f);
    record.head = true;
    record.hosted_since = None;
    f.runner
        .store
        .write(&reference, |tx| tx.put_session(&record, 1_000_000))
        .unwrap();
    let native = f.host.only();
    {
        let mut sessions = f.host.sessions.lock().unwrap();
        let host = sessions.get_mut(&native).unwrap();
        host.rows.push(json!({"id": "person-turn", "type": "user",
            "time": {"created": 2_000_000}, "text": "typed in the host"}));
        host.busy = true;
    }
    f.observe(&reference).await;
    let event = f
        .runner
        .event_log(&reference)
        .into_iter()
        .rfind(|e| e["event"] == "run_started")
        .unwrap();
    let id = event["run_id"].as_str().unwrap();
    assert_ne!(run(&f, id).send_id, "first");
    assert_started(&f, id, stamp('b'));
    assert_eq!(value(of_frozen(&session(&f).frozen)), stamp('b'));
    assert_pending_untouched(&f, &record);
    finish(&f).await;
    assert_served(&f, id, stamp('b')).await;
}

#[tokio::test]
async fn rich_ui_conflicting_effective_item_stamps_do_not_promote() {
    let f = fixture();
    f.provider.rich_ui.lock().unwrap().extend([
        ("prefrontal-core".into(), stamp('a')),
        ("aft".into(), stamp('a')),
    ]);
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("aft".into(), "Original tools text".into());
    start(&f, "first", Some(worker_plan())).await;
    f.observe(&owner().session_ref().unwrap()).await;
    finish(&f).await;
    // The new plan agrees on B, but its changed aft answer is not yet in force.
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("aft".into(), "Different tools text".into());
    refresh(&f, 1, stamp('b'), "").await;
    let before = session(&f);
    let next = start(&f, "next", None).await;
    f.observe(&owner().session_ref().unwrap()).await;
    assert_started(&f, &next, stamp('a'));
    assert_eq!(session(&f).frozen, before.frozen);
}

#[tokio::test]
async fn rich_ui_promotion_requires_unique_full_item_identity_and_text_bytes() {
    let (f, _) = admitted().await;
    refresh(&f, 1, stamp('b'), "Persona").await;
    let original = session(&f);
    let mut effective = answers(&original).unwrap();
    let item = effective
        .iter()
        .find(|a| a.provider == "prefrontal-core")
        .unwrap()
        .clone();
    let pending = original.change.pending.as_ref().unwrap();
    let pending_index = pending
        .rich_ui_answers
        .iter()
        .position(|a| a.provider == item.provider)
        .unwrap();

    for field in [
        "provider",
        "preset",
        "params",
        "kind",
        "text",
        "duplicate-pending",
        "duplicate-effective",
        "missing-pending",
        "missing-effective",
        "missing-text",
        "stale-plan",
        "stale-generation",
    ] {
        let mut record = original.clone();
        let incoming = &mut record.change.pending.as_mut().unwrap().rich_ui_answers;
        match field {
            "provider" => incoming[pending_index].provider = "another-provider".into(),
            "preset" => incoming[pending_index].preset = Some("another-preset".into()),
            "params" => {
                incoming[pending_index]
                    .params
                    .insert("role".into(), json!("reviewer"));
            }
            "kind" => incoming[pending_index].item = "another-kind".into(),
            "text" => incoming[pending_index].text_digest = Some("different".into()),
            "duplicate-pending" => incoming.push(incoming[pending_index].clone()),
            "duplicate-effective" => {
                effective.push(item.clone());
                freeze_answers(
                    record.frozen.make_mut(),
                    &effective,
                    record.plan_identity.as_deref(),
                    record.baseline.applied_generation,
                );
                effective.pop();
            }
            "missing-pending" => incoming.clear(),
            "missing-effective" => {
                record.frozen.make_mut().remove(ANSWERS_FIELD);
            }
            "missing-text" => incoming[pending_index].text_digest = None,
            "stale-plan" => record.plan_identity = Some("another-plan".into()),
            "stale-generation" => record.baseline.applied_generation += 1,
            _ => unreachable!(),
        }
        assert_eq!(value(for_start(&record)), stamp('a'), "{field}");
        let before = record.clone();
        assert!(!promote(&mut record), "{field}");
        assert_eq!(
            serde_json::to_value(record).unwrap(),
            serde_json::to_value(before).unwrap(),
            "{field}"
        );
    }

    // An unrelated answer changing text must not block the matching stamped item.
    let mut record = original;
    let other = record
        .change
        .pending
        .as_mut()
        .unwrap()
        .rich_ui_answers
        .iter_mut()
        .find(|a| a.provider == "aft")
        .unwrap();
    other.text_digest = Some("different".into());
    assert_eq!(value(for_start(&record)), stamp('b'));
    let before = record.clone();
    assert!(promote(&mut record));
    let frozen = record.frozen.clone();
    record.frozen = before.frozen.clone();
    assert_eq!(
        serde_json::to_value(&record).unwrap(),
        serde_json::to_value(before).unwrap(),
        "only frozen fields move"
    );
    record.frozen = frozen;
    let after = record.clone();
    assert!(
        !promote(&mut record),
        "same stamp must not cause another write"
    );
    assert_eq!(
        serde_json::to_value(record).unwrap(),
        serde_json::to_value(after).unwrap()
    );
}

#[tokio::test]
async fn rich_ui_legacy_records_decode_without_per_item_metadata() {
    let (f, _) = admitted().await;
    refresh(&f, 1, stamp('b'), "Persona").await;
    let mut wire = serde_json::to_value(session(&f)).unwrap();
    wire["frozen"]
        .as_object_mut()
        .unwrap()
        .remove(ANSWERS_FIELD);
    wire["change"]["pending"]
        .as_object_mut()
        .unwrap()
        .remove("rich_ui_answers");
    let mut record: SessionRecord = serde_json::from_value(wire).unwrap();
    assert!(record
        .change
        .pending
        .as_ref()
        .unwrap()
        .rich_ui_answers
        .is_empty());
    assert_eq!(value(for_start(&record)), stamp('a'));
    assert!(!promote(&mut record));
}

#[test]
fn rich_ui_text_digest_hashes_only_the_answer_bytes() {
    let item = super::super::plan::PlanItem {
        routes: None,
        provider: "provider".into(),
        preset: None,
        params: Map::new(),
        optional: false,
        output_refs: false,
    };
    let answer = Answer::new(&item, Some("abc"), None);
    assert_eq!(
        answer.text_digest.as_deref(),
        Some("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad")
    );
    assert_ne!(
        answer.text_digest,
        Answer::new(&item, Some("abc\n"), None).text_digest
    );
    let mut changed = item;
    changed.params.insert("role".into(), json!("reviewer"));
    assert_eq!(
        answer.text_digest,
        Answer::new(
            &changed,
            Some("abc"),
            Some(serde_json::from_value(stamp('b')).unwrap())
        )
        .text_digest
    );
}
