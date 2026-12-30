//! Retiring a session's lifetime, and which runners take a send's `retention`.
use crate::runner::stand_in::{fixture, owner};
use crate::runner::tests::*;
use crate::runner::*;
use crate::runner_assembly::UpgradeAssembly;
use crate::sqlite_integer::read_u64;
#[cfg(feature = "test-support")]
use crate::RunnerAssembly;
use crate::StoreAssembly;
use cortexkit_role_llm_runner::capabilities as groups;
use cortexkit_role_llm_runner::errors;
use cortexkit_role_llm_runner::ops;
use serde_json::json;
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Arc;

#[path = "tests_retention/bounded_erase.rs"]
mod bounded_erase;
#[path = "tests_retention/withdrawals.rs"]
mod withdrawals;

#[tokio::test]
async fn retirement_forgets_the_sessions_last_routing_admission() {
    use crate::routing::{
        tests::{flush_starts, stored_admissions, Fake},
        Relay,
    };

    let f = fixture();
    f.call(&owner(), "session.send", send("hello there", "first"))
        .await
        .unwrap();
    let reference = owner().session_ref().unwrap();
    let relay = Relay::open(Fake::new(), f.store.clone(), None).unwrap();
    f.runner.set_routing(relay.clone());
    let _ = relay
        .account_for(&reference, "r", "anthropic", "opus", None, || 100)
        .await;
    assert!(relay.latest_admission(&reference).is_some());
    flush_starts(&relay);
    assert_eq!(stored_admissions(&f.store, &reference).len(), 1);

    let mut session = f.runner.session(&reference).unwrap().unwrap();
    f.runner.retire(&reference, &mut session, 1_000).unwrap();
    assert!(stored_admissions(&f.store, &reference).is_empty());
    assert!(
        relay.latest_admission(&reference).is_none(),
        "a retired session cannot supply a fork account"
    );
}

/// Two callers that both read the session before either expired it (the sweep, and a
/// send that arrived meanwhile) retire its lifetime once. The second finds the cleanup
/// the first started, inside its own removal transaction, and leaves the session as the
/// first retired it instead of retiring it again.
#[tokio::test]
async fn a_lifetime_two_callers_both_saw_live_is_retired_once() {
    let f = fixture();
    f.call(&owner(), "session.send", send("hello there", "first"))
        .await
        .unwrap();
    f.host.answer(&f.host.only(), "general kenobi");
    f.call(&owner(), "session.read", json!({})).await.unwrap();
    let key = owner().session_ref().unwrap();
    let live = f.runner.session(&key).unwrap().unwrap();
    let mut first = live.clone();
    f.runner.retire(&key, &mut first, 1_000).unwrap();
    let retired = f.runner.session(&key).unwrap().unwrap();
    assert_eq!(retired.expired_at, Some(1_000));
    let mut second = live.clone();
    f.runner
        .retire(&key, &mut second, 2_000)
        .expect("the second retirement failed");
    let after = f.runner.session(&key).unwrap().unwrap();
    assert_eq!(
        serde_json::to_value(&after).unwrap(),
        serde_json::to_value(&retired).unwrap(),
        "the lifetime was retired a second time"
    );
}

#[tokio::test]
async fn retiring_a_session_erases_its_pending_plan_record() {
    let f = fixture();
    let mut first = send("hello", "first");
    first["plan"] = worker_plan();
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "Original system text".into());
    f.call(&owner(), "session.send", first).await.unwrap();
    let reference = owner().session_ref().unwrap();
    f.handover_finished(&reference).await;
    f.host.answer(&f.host.only(), "done");
    f.observe(&reference).await;
    f.provider.texts.lock().unwrap().insert(
        "prefrontal-core".into(),
        "Pending private system text".into(),
    );
    let mut refresh = worker_plan();
    refresh["system_text_items"][0]["params"]["role"] = json!("reviewer");
    f.call(
        &owner(),
        "session.refresh",
        json!({"plan": refresh, "policy": "notes_until_rebuild", "generation": 1,
            "system_note": "Private plan note"}),
    )
    .await
    .unwrap();

    let mut session = f.runner.session(&reference).unwrap().unwrap();
    let pending = session.change.pending.as_ref().unwrap();
    assert!(pending
        .system
        .as_ref()
        .unwrap()
        .contains("Pending private system text"));
    assert_eq!(pending.system_note.as_deref(), Some("Private plan note"));
    f.runner
        .retire(&reference, &mut session, f.runner.now())
        .unwrap();

    let (record, _, _) = stored(&f.runner, &owner());
    assert!(
        record.unwrap().get("change").is_none(),
        "pending plan remains in the stored session"
    );
}

/// Two chats with a plan, of which the first is deleted. The second one's first message lies
/// on a history line that has been replaced, as an undo leaves it.
async fn chat_with_a_replaced_line() -> (Fixture, String, SessionRecord) {
    let f = fixture();
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "system text".into());
    let mut deleted = owner();
    deleted.identity.session = "deleted-before".into();
    for binding in [&deleted, &owner()] {
        let mut first = send("hello", "first");
        first["plan"] = worker_plan();
        f.call(binding, "session.send", first).await.unwrap();
        f.handover_finished(&binding.session_ref().unwrap()).await;
    }
    // The first deletion in a store installs the fences that every later one runs under.
    let other = deleted.session_ref().unwrap();
    let mut session = f.runner.session(&other).unwrap().unwrap();
    f.runner.retire(&other, &mut session, 1_000).unwrap();

    let reference = owner().session_ref().unwrap();
    let mut session = f.runner.session(&reference).unwrap().unwrap();
    session.lineage_generation += 1;
    session.lineage = crate::runner::lineage::lineage_id(&reference, session.lineage_generation);
    f.runner
        .store
        .write(&reference, |tx| tx.put_session(&session, 1_000))
        .unwrap();
    (f, reference, session)
}

/// Open a copy of the store with its removal journal, as a restart does, and say whether the
/// chat is deleted there and another removal is accepted.
fn deleted_after_reopening(f: &Fixture, reference: &str) -> (bool, bool) {
    let copy = tempfile::tempdir().unwrap();
    let descriptor = |folder: &std::path::Path| -> cortexkit_store::StorageDescriptor {
        let ack = crate::tests::ack(&folder.join("store.db"));
        serde_json::from_value(ack.storage.unwrap()).unwrap()
    };
    let journal = |folder| cortexkit_store::RemovalJournal::path(&descriptor(folder)).unwrap();
    rusqlite::Connection::open(f._dir.path().join("store.db"))
        .unwrap()
        .execute(
            "VACUUM INTO ?1",
            [copy.path().join("store.db").to_str().unwrap()],
        )
        .unwrap();
    std::fs::create_dir_all(journal(copy.path()).parent().unwrap()).unwrap();
    std::fs::copy(journal(f._dir.path()), journal(copy.path())).unwrap();
    let descriptor = descriptor(copy.path());
    let reopened = crate::removals::open(&descriptor).unwrap();
    let expired = reopened
        .with_read(|conn| {
            conn.query_row(
                "SELECT json_extract(record,'$.expired_at') IS NOT NULL
                 FROM harness_runner_session WHERE session_ref=?1",
                [reference],
                |row| row.get(0),
            )
        })
        .unwrap();
    let accepts = reopened
        .remove(
            crate::removals::HEAD_BACKUP_STREAM,
            ["stream".to_owned()],
            |_, _| Ok(()),
        )
        .is_ok();
    (expired, accepts)
}

#[tokio::test]
async fn a_chat_with_a_replaced_line_is_deleted_after_another_chat() {
    let (f, reference, mut session) = chat_with_a_replaced_line().await;
    let deleted = f.runner.retire(&reference, &mut session, 2_000);
    assert_eq!(deleted_after_reopening(&f, &reference), (true, true));
    deleted.unwrap();
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(session.expired_at, Some(2_000));
}

/// A message to a deleted chat begins it anew under the same name. That one is deleted, too.
#[tokio::test]
async fn a_chat_that_began_again_is_deleted_again() {
    let f = fixture();
    // The first life has to be gone whole before the second one begins, and without a Spending
    // Tracker the host's copy waits for no reader.
    let catalog = f.runner.watch_tracker_catalog_for_test();
    catalog.send_replace((0, crate::runner::billing::TrackerInstallation::Absent));
    let reference = owner().session_ref().unwrap();
    for (words, at) in [("first life", 1_000), ("second life", 2_000)] {
        f.call(&owner(), "session.send", send(words, words))
            .await
            .unwrap();
        f.handover_finished(&reference).await;
        let mut session = f.runner.session(&reference).unwrap().unwrap();
        assert_eq!(session.expired_at, None);
        f.runner.retire(&reference, &mut session, at).unwrap();
        assert_eq!(deleted_after_reopening(&f, &reference), (true, true));
    }
    let sends = f
        .runner
        .store
        .read(&reference, |tx| tx.sends::<SendRecord>());
    let sends = sends.unwrap();
    assert_eq!(sends.len(), 2);
    assert!(sends.iter().all(|send| send.prompt.is_none()));
}

#[tokio::test]
async fn reopening_finishes_the_journaled_deletion_of_a_chat_with_a_replaced_line() {
    let (f, reference, session) = chat_with_a_replaced_line().await;
    let ids = [
        reference.clone(),
        session.lineage.clone(),
        "2000".into(),
        "expired".into(),
    ];
    let failed = f
        .store
        .remove(crate::removals::RUNNER_SESSION, ids, |_, _| {
            Err::<(), _>(rusqlite::Error::InvalidQuery)
        });
    assert!(failed.is_err());
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(session.expired_at, None, "the erase was rolled back");
    assert_eq!(deleted_after_reopening(&f, &reference), (true, true));
}

#[tokio::test]
async fn retiring_a_session_erases_its_delivery_receipts() {
    use thalamus_harness::ledger::{Receipt, ReceiptState, Timestamp};

    let f = fixture();
    f.call(&owner(), "session.send", send("private prompt", "first"))
        .await
        .unwrap();
    let reference = owner().session_ref().unwrap();
    f.handover_finished(&reference).await;
    f.host.answer(&f.host.only(), "done");
    f.observe(&reference).await;
    let mut session = f.runner.session(&reference).unwrap().unwrap();
    let host = session.host.as_ref().unwrap().id.0.clone();
    let conn = rusqlite::Connection::open(f._dir.path().join("store.db")).unwrap();
    let rows = || {
        let mut statement = conn
            .prepare("SELECT receipt FROM harness_delivery WHERE session=?1")
            .unwrap();
        statement
            .query_map([&host], |r| r.get::<_, String>(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
    };
    let original = rows().pop().unwrap();
    let receipt: Receipt = serde_json::from_str(&original).unwrap();
    assert!(matches!(receipt.state, ReceiptState::Landed { .. }));
    assert_eq!(receipt.request.text, "private prompt");
    assert_eq!(receipt.request.text_sha256, None);
    assert_eq!(f.runner.store.scrub_landed_receipt_text().unwrap(), 1);
    let compacted: Receipt = serde_json::from_str(&rows().pop().unwrap()).unwrap();
    assert!(compacted.request.text.is_empty());
    assert_eq!(
        compacted.request.text_sha256.as_deref(),
        Some("6fe06b970bb77bb96bee521acbebf7e932c2bbc684494ad299a7e1851347fc8e")
    );

    // A previous host handle can disappear during relaunch. The delivery is still
    // recognizable by the runner's ID, and a late admission must not bring it back.
    let mut delayed = receipt.request.clone();
    delayed.delivery_id.0.push_str(":delayed");
    delayed.session.0 = "previous-host-handle".into();
    f.ledger
        .lock()
        .unwrap()
        .accept(delayed.clone(), Timestamp(1))
        .unwrap();

    f.runner
        .retire(&reference, &mut session, f.runner.now())
        .unwrap();
    let tombstone = rows().pop().unwrap();
    eprintln!(
        "Receipt JSON per delivery: {} bytes active, {} bytes retired",
        original.len(),
        tombstone.len()
    );
    let retired: Receipt = serde_json::from_str(&tombstone).unwrap();
    assert!(
        retired.request.text.is_empty(),
        "delivery receipt text remains after retirement"
    );
    assert_eq!(retired.request.delivery_id, receipt.request.delivery_id);
    assert_eq!(retired.request.text_sha256, None);
    assert_eq!(retired.state, receipt.state);
    assert_eq!(retired.host_metadata, receipt.host_metadata);

    let mut ledger = f.ledger.lock().unwrap();
    let past = ledger.record(&delayed.delivery_id).unwrap().unwrap();
    assert!(past.request.text.is_empty());
    assert!(matches!(past.state, ReceiptState::NotSent { .. }));
    assert!(ledger.accept(delayed, Timestamp(2)).is_err());
    let replay = ledger.accept(past.request, Timestamp(2)).unwrap();
    assert!(!replay.created);
    assert!(matches!(replay.receipt.state, ReceiptState::NotSent { .. }));
}

#[tokio::test]
async fn sweep_converts_landed_text_in_batches_and_preserves_delivery_identity() {
    use rusqlite::params;
    use thalamus_harness::contract::DeliveryId;
    use thalamus_harness::ledger::{LedgerError, LedgerRefusal, Timestamp};

    const WORDS: &str = "\0e\u{301}\n";
    const DIGEST: &str = "adfab595722a614b23b81a5aef7706c4e55505bdc0875778bc116def6dfb2482";
    let f = fixture();
    let mut conn = rusqlite::Connection::open(f._dir.path().join("store.db")).unwrap();
    let states = ["accepted", "handed_to_host", "not_sent", "outcome_unknown"];
    let tx = conn.transaction().unwrap();
    let insert = |id: &str, state: Value, text: &str| {
        let receipt = json!({
            "request": {"delivery_id": id, "session": "scratch", "class": "queue",
                        "origin": "person", "text": text, "caller": {"caller":"core"},
                        "hold_limit": null, "unrecognized": "keep me"},
            "state": state, "accepted_at":0, "hold_deadline":100, "updated_at":1,
        });
        tx.execute(
            "INSERT INTO harness_delivery VALUES (?1,'scratch',?2,?3,'core',?1)",
            params![id, state["state"].as_str().unwrap(), receipt.to_string()],
        )
        .unwrap();
    };
    let landed = json!({"state":"landed", "via":"native",
        "evidence":{"evidence":"host_history", "message_id":"entry"}});
    for i in 0..201 {
        insert(&format!("legacy-{i:04}"), landed.clone(), WORDS);
    }
    insert("empty", landed, "");
    for state in states {
        insert(
            state,
            json!({"state":state,"reason":{"reason":"no_longer_current"}}),
            WORDS,
        );
    }
    tx.commit().unwrap();

    let body = |id: &str| -> Value {
        let raw: String = conn
            .query_row(
                "SELECT receipt FROM harness_delivery WHERE id=?1",
                [id],
                |r| r.get(0),
            )
            .unwrap();
        serde_json::from_str(&raw).unwrap()
    };
    f.runner.sweep().await;
    assert_eq!(body("legacy-0000")["request"]["text_sha256"], DIGEST);
    assert_eq!(body("legacy-0199")["request"]["text"], "");
    assert_eq!(body("legacy-0200")["request"]["text"], WORDS);
    f.runner.sweep().await;
    assert_eq!(f.runner.store.scrub_landed_receipt_text().unwrap(), 0);
    let converted = body("legacy-0200");
    assert_eq!(converted["request"]["text"], "");
    assert_eq!(converted["request"]["text_sha256"], DIGEST);
    assert_eq!(converted["request"]["unrecognized"], "keep me");
    assert_eq!(converted["updated_at"], 1);
    assert!(body("empty")["request"].get("text_sha256").is_none());
    for state in states {
        let unchanged = body(state);
        assert_eq!(unchanged["state"]["state"], state);
        assert_eq!(unchanged["request"]["text"], WORDS);
        assert!(unchanged["request"].get("text_sha256").is_none());
    }

    let mut ledger = f.ledger.lock().unwrap();
    let stored = ledger
        .record(&DeliveryId("legacy-0200".into()))
        .unwrap()
        .unwrap();
    let mut retry = stored.request.clone();
    retry.text = WORDS.into();
    retry.text_sha256 = None;
    let admitted = ledger.accept(retry.clone(), Timestamp(2)).unwrap();
    assert!(!admitted.created);
    assert_eq!(admitted.receipt, stored);
    retry.text = "different words".into();
    assert!(matches!(
        ledger.accept(retry, Timestamp(3)),
        Err(LedgerError::Refused(LedgerRefusal::DeliveryIdTextMismatch))
    ));
}

#[tokio::test]
async fn sweep_keeps_landed_text_until_the_accepted_sends_run_ends() {
    let f = fixture();
    let conn = rusqlite::Connection::open(f._dir.path().join("store.db")).unwrap();
    conn.execute_batch(
        r#"INSERT INTO harness_delivery VALUES ('delivery','scratch','landed',
              '{"request":{"text":"still needed"},"state":{"state":"landed"}}','test','delivery');
           INSERT INTO harness_runner_send (session_ref, send_id, seq, record)
              VALUES ('scratch','send',1,'{"delivery_id":"delivery","state":"accepted","run_id":"run"}');"#,
    )
    .unwrap();
    let words = || -> String {
        conn.query_row(
            "SELECT json_extract(receipt,'$.request.text') FROM harness_delivery WHERE id='delivery'",
            [],
            |row| row.get(0),
        )
        .unwrap()
    };

    f.runner.sweep().await;
    assert_eq!(words(), "still needed", "the run record is missing");
    conn.execute(
        r#"INSERT INTO harness_runner_run (session_ref,run_id,seq,record)
           VALUES ('scratch','run',1,'{"state":"pending"}')"#,
        [],
    )
    .unwrap();
    for state in ["pending", "active", "completed"] {
        conn.execute(
            "UPDATE harness_runner_run SET record=json_set(record,'$.state',?1) WHERE run_id='run'",
            [state],
        )
        .unwrap();
        f.runner.sweep().await;
        assert_eq!(
            words(),
            if state == "completed" {
                ""
            } else {
                "still needed"
            },
            "{state}"
        );
    }
}

/// The receipt worklist runs on every sweep. Each statement must find a receipt's sends
/// through the delivery index, never by scanning every send once per receipt.
#[tokio::test]
async fn the_receipt_worklist_searches_sends_by_index() {
    use crate::runner::store::retention::{LANDED_TEXT_CONVERT, LANDED_TEXT_WORKLIST};

    let f = fixture();
    let conn = rusqlite::Connection::open(f._dir.path().join("store.db")).unwrap();
    for statement in [LANDED_TEXT_WORKLIST, LANDED_TEXT_CONVERT] {
        let mut explain = conn
            .prepare(&format!("EXPLAIN QUERY PLAN {statement}"))
            .unwrap();
        let nulls = vec![None::<String>; explain.parameter_count()];
        let plan = explain
            .query_map(rusqlite::params_from_iter(nulls), |row| {
                row.get::<_, String>(3)
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert!(
            plan.iter()
                .any(|step| step.starts_with("SEARCH s USING INDEX harness_send_notice_delivery")),
            "{plan:#?}"
        );
        assert!(
            !plan.iter().any(|step| step.starts_with("SCAN s")),
            "{plan:#?}"
        );
    }
}

/// A send to a Pi head carrying `retention`.
fn retained() -> Value {
    json!({"send_id": "kept", "prompt": "hello", "retention": 3600})
}

/// Asserts `answer` is the refusal llm-runner §9.1 gives a runner without the `retention`
/// group: "A runner without the group refuses any retention as `invalid_params {field:
/// \"retention\"}`, never ignores it. Refusals write nothing."
fn refused_by_name(answer: Result<Value, Refusal>) {
    let refused = answer.expect_err("Pi accepted a send carrying retention");
    assert_eq!(refused.code, errors::INVALID_PARAMS, "{refused:?}");
    assert_eq!(
        refused.detail,
        Some(json!({"field": "retention"})),
        "{refused:?}"
    );
}

/// What the runner stored for `binding`'s session: its record, sends and runs.
fn stored(runner: &Runner, binding: &Binding) -> (Option<Value>, Vec<Value>, Vec<Value>) {
    runner
        .store
        .read(&binding.session_ref().unwrap(), |tx| {
            Ok((tx.session()?, tx.sends()?, tx.runs()?))
        })
        .unwrap()
}

/// Extending retention to Pi workers must not change listed heads: a send to an adopted
/// head carrying `retention` is refused before anything is done for the send. Its
/// prompt never reaches the plan's `pre_user` hook (Magic Context here), and no send
/// record or run is stored. The same send without the member is then accepted under the
/// same key, passing the hook once: the head takes sends, and the refusal left no record
/// behind that the key would replay or clash with.
#[tokio::test]
async fn a_pi_head_refuses_a_sends_retention_before_anything_is_done_for_it() {
    use crate::pi_head::open::tests as pi;
    let f = pi::fixture();
    let mc = Arc::new(crate::runner::test_providers::Mc::default());
    pi::subscribe_pre_user(&f, &mc);
    let core = pi::adopted_head(&f, "pi-retention").await;
    let runner = pi::runner(&f);
    runner
        .intake_ended_for_test(&core.session_ref().unwrap())
        .await;
    // The owner's first call records who pays for the chat, whatever it asks.
    pi::call_as(&runner, &core, "session.head", json!({}))
        .await
        .unwrap();
    let before = stored(&runner, &core);
    refused_by_name(pi::call_as(&runner, &core, "session.send", retained()).await);
    let hooked = mc.calls_to("transform.hook");
    assert!(
        hooked.is_empty(),
        "the refused send's prompt passed the pre_user hook: {hooked:?}"
    );
    let after = stored(&runner, &core);
    assert_eq!(after, before, "the refused send wrote");
    assert!(
        after.1.is_empty(),
        "a send record was stored: {:?}",
        after.1
    );
    assert!(after.2.is_empty(), "a run was stored: {:?}", after.2);
    pi::call_as(
        &runner,
        &core,
        "session.send",
        json!({"send_id": "kept", "prompt": "hello"}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("the send without retention was refused: {refusal:?}"));
    assert_eq!(mc.calls_to("transform.hook").len(), 1);
    drop(runner.send_gate(&core.session_ref().unwrap()).await);
    let (_, sends, runs) = stored(&runner, &core);
    assert_eq!((sends.len(), runs.len()), (1, 1), "{sends:?} {runs:?}");
}

/// OpenCode 2 declares `retention`, so a send carrying it is accepted there and its
/// retention is frozen on the session it creates.
#[tokio::test]
async fn an_opencode2_session_takes_a_sends_retention() {
    assert!(GROUPS_OPENCODE2.contains(&groups::RETENTION));
    let f = fixture();
    let mut sent = send("hello", "kept");
    sent["retention"] = json!(3600);
    f.call(&owner(), "session.send", sent)
        .await
        .unwrap_or_else(|refusal| panic!("OpenCode 2 refused retention: {refusal:?}"));
    let key = owner().session_ref().unwrap();
    let session = f.runner.session(&key).unwrap().unwrap();
    assert_eq!(session.retention, Some(3600));
    let sends: Vec<Value> = f.runner.store.read(&key, |tx| tx.sends()).unwrap();
    assert_eq!(sends.len(), 1, "{sends:?}");
}

/// Retirement erases per-session records of tool times and in-flight work. Delayed
/// writes, such as a tool provider answering after retirement, must not recreate them.
#[tokio::test]
async fn retiring_a_session_erases_refusals_report_acks_and_deferred_interrupts() {
    let f = fixture();
    f.call(
        &owner(),
        "session.send",
        send("hello", "retire-restart-records"),
    )
    .await
    .unwrap();
    f.host.answer(&f.host.only(), "done");
    let reference = owner().session_ref().unwrap();
    f.observe(&reference).await;
    let conn = rusqlite::Connection::open(f._dir.path().join("store.db")).unwrap();
    let inserts = [
        ("harness_runner_step_refusals", "INSERT INTO harness_runner_step_refusals(session_ref,run_id,reason,stored_at) VALUES (?1,'r','plan_stale',1)"),
        ("harness_runner_report_acks", "INSERT INTO harness_runner_report_acks(session_ref,key,restore_epoch,stored_at) VALUES (?1,'k',NULL,1)"),
        ("harness_runner_run_request_facts", "INSERT INTO harness_runner_run_request_facts(session_ref,run_id,first_request_seen,final_step,stored_at) VALUES (?1,'r',1,1,1)"),
        ("harness_runner_deferred_interrupts", "INSERT INTO harness_runner_deferred_interrupts(session_ref,run_id,intent) VALUES (?1,'r','{}')"),
        ("harness_runner_call_times", "INSERT INTO harness_runner_call_times(session_ref,call_key,dispatched_at,answered_at) VALUES (?1,'e1/call',1,2)"),
    ];
    for (_, insert) in inserts {
        conn.execute(insert, [&reference]).unwrap();
    }
    let mut session = f.runner.session(&reference).unwrap().unwrap();
    f.runner
        .retire(&reference, &mut session, f.runner.now())
        .unwrap();
    for (table, insert) in inserts {
        let left: u64 = conn
            .query_row(
                &format!("SELECT COUNT(*) FROM {table} WHERE session_ref=?1"),
                [&reference],
                |r| read_u64(r, 0),
            )
            .unwrap();
        assert_eq!(left, 0, "retired session rows remain in {table}");
        let error = conn
            .execute(insert, [&reference])
            .expect_err("a late writer entered a retired session");
        assert!(
            error.to_string().contains("retired session writer"),
            "{table}: {error}"
        );
    }
}

#[tokio::test]
async fn opening_a_retired_store_fences_tables_created_when_the_squash_finishes() {
    let f = fixture();
    f.call(&owner(), "session.send", send("hello", "late-table"))
        .await
        .unwrap();
    f.host.answer(&f.host.only(), "done");
    let reference = owner().session_ref().unwrap();
    f.observe(&reference).await;
    let mut session = f.runner.session(&reference).unwrap().unwrap();
    f.runner
        .retire(&reference, &mut session, f.runner.now())
        .unwrap();
    f.store.with_conn_fenced(|tx| {
        // A store that already had retention fences is missing the module's chain and
        // one of the tables that chain installs. Its fences must cover the new table too.
        tx.execute_batch("DROP TABLE harness_runner_run_request_facts; DELETE FROM cortexkit_schema_version WHERE namespace='thalamus';")?;
        let existing: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='trigger' AND name LIKE 'retention_%')", [], |row| row.get(0))?;
        assert!(existing);
        let retired: bool = tx.query_row("SELECT retired FROM runner_retention WHERE session=?1", [&reference], |row| row.get(0))?;
        assert!(retired);
        Ok(())
    }).unwrap();
    let _opened = store::Store::open(f.store.clone()).unwrap();
    let conn = rusqlite::Connection::open(f._dir.path().join("store.db")).unwrap();
    let error = conn.execute("INSERT INTO harness_runner_run_request_facts(session_ref,run_id,first_request_seen,final_step,stored_at) VALUES (?1,'run',1,1,1)", [&reference])
        .expect_err("a late-created table accepted a write for a retired session");
    assert!(
        error.to_string().contains("retired session writer"),
        "{error}"
    );
}

/// The stand-in billing reader has already consumed every published done record.
struct ReadEverything;

#[async_trait::async_trait]
impl crate::compaction::client::Transport for ReadEverything {
    async fn request(
        &self,
        _body: Vec<u8>,
        _budget: std::time::Duration,
    ) -> Result<Vec<u8>, crate::compaction::client::Error> {
        Ok(serde_json::to_vec(&json!({"result":{"watermark_ms":u64::MAX}})).unwrap())
    }
}

async fn expired_with_delete_pause() -> (
    crate::runner::stand_in::Fixture,
    String,
    String,
    tokio::sync::oneshot::Receiver<()>,
    tokio::sync::oneshot::Sender<()>,
) {
    let mut f = fixture();
    f.call(
        &owner(),
        "session.send",
        send("hello", "expire-at-recovery"),
    )
    .await
    .unwrap();
    f.handover_finished(&owner().session_ref().unwrap()).await;
    f.observe(&owner().session_ref().unwrap()).await;
    f.host.answer(&f.host.only(), "done");
    let reference = owner().session_ref().unwrap();
    f.observe(&reference).await;
    let mut session = f.runner.session(&reference).unwrap().unwrap();
    let lineage = session.lineage.clone();
    let server = f._dir.path().join("opencode2-server");
    std::fs::create_dir_all(server.join("data/opencode")).unwrap();
    session.content = Some(store::harness_content::ContentLocator::Opencode2 {
        server: server.to_string_lossy().into_owned(),
        session: session.host.as_ref().unwrap().native_id.0.clone(),
    });
    session.retention = Some(1);
    session.last_activity = f.runner.now() - 1_001;
    f.runner
        .store
        .write(&reference, |tx| tx.put_session(&session, f.runner.now()))
        .unwrap();
    f.restart();
    f.runner
        .enable_billing(f._dir.path(), Some(Arc::new(ReadEverything)))
        .unwrap();
    let (started, entered) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    *f.host.pause_next_delete.lock().unwrap() = Some((started, resumed));
    (f, reference, lineage, entered, resume)
}

#[tokio::test]
async fn expired_start_recovery_releases_the_session_lock_while_native_delete_waits() {
    let (f, reference, lineage, entered, resume) = expired_with_delete_pause().await;
    let recovery = tokio::spawn(f.runner.background_recovery());
    tokio::time::timeout(std::time::Duration::from_secs(2), entered)
        .await
        .expect("expiry never reached native delete")
        .unwrap();
    let available = tokio::time::timeout(
        std::time::Duration::from_millis(200),
        f.runner.lock(&reference),
    )
    .await
    .map(drop)
    .is_ok();
    resume.send(()).unwrap();
    recovery.await.unwrap();
    assert!(available, "native deletion held the expired session's lock");
    assert!(f.runner.cleanup_complete(&reference, &lineage).unwrap());
    assert!(f
        .runner
        .store
        .read(&reference, |tx| tx.tombstone_host_deleted(&lineage))
        .unwrap());
    assert!(f.host.session(|s| s.deleted));
}

#[tokio::test]
async fn expiry_does_not_commit_a_delete_receipt_for_a_session_changed_during_native_io() {
    let (f, reference, lineage, entered, resume) = expired_with_delete_pause().await;
    let recovery = tokio::spawn(f.runner.background_recovery());
    tokio::time::timeout(std::time::Duration::from_secs(2), entered)
        .await
        .expect("expiry never reached native delete")
        .unwrap();
    let guard = tokio::time::timeout(std::time::Duration::from_secs(1), f.runner.lock(&reference))
        .await
        .expect("delete held the session lock");
    let mut fresh = f.runner.session(&reference).unwrap().unwrap();
    fresh.lineage = format!("{lineage}-fresh");
    fresh.lineage_no += 1;
    fresh.expired_at = None;
    fresh.ended_reason = None;
    fresh.retention = None;
    f.runner
        .store
        .write(&reference, |tx| tx.put_session(&fresh, f.runner.now()))
        .unwrap();
    drop(guard);
    resume.send(()).unwrap();
    recovery.await.unwrap();
    let current = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(current.lineage, fresh.lineage);
    assert_eq!(current.expired_at, None, "the changed session was retired");
    assert!(
        !f.runner
            .store
            .read(&reference, |tx| tx.tombstone_host_deleted(&lineage))
            .unwrap(),
        "the stale host answer committed a deletion receipt"
    );
    let conn = rusqlite::Connection::open(f._dir.path().join("store.db")).unwrap();
    let tombstoned: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM harness_runner_tombstone WHERE session_ref=?1 AND lineage=?2)", rusqlite::params![reference, fresh.lineage], |r| r.get(0)).unwrap();
    assert!(
        !tombstoned,
        "cleanup wrote a tombstone for the changed lifetime"
    );
}

fn session_policy(keep: Value, archive: u32, backup: bool, dumps: bool) -> Value {
    json!({"keep":keep,"archive_after_days":archive,"backup":backup,"request_dumps":dumps})
}

#[tokio::test]
async fn session_retention_validates_before_admission_and_rejects_undeclared_routes() {
    let f = fixture();
    let binding = owner();
    let good = session_policy(json!({"days":7}), 1, false, false);
    for (policy, field) in [
        (Value::Null, "retention_policy"),
        (
            session_policy(json!({"days":366}), 0, false, false),
            "retention_policy.keep.days",
        ),
        (
            session_policy(json!({"days":7}), 7, false, false),
            "retention_policy.archive_after_days",
        ),
        (
            session_policy(json!("none"), 0, true, false),
            "retention_policy.backup",
        ),
        (
            json!({"keep":"forever","typo":true}),
            "retention_policy.typo",
        ),
    ] {
        let mut request = send("hello", "bad");
        request["retention_policy"] = policy;
        let refused = f
            .call(&binding, ops::SESSION_SEND, request)
            .await
            .unwrap_err();
        assert_eq!(refused.code, errors::INVALID_PARAMS);
        assert_eq!(refused.detail.unwrap()["field"], field);
    }
    let mut request = send("hello", "mixed");
    request["retention_policy"] = good.clone();
    request["retention"] = json!(60);
    let error = f
        .call(&binding, ops::SESSION_SEND, request)
        .await
        .unwrap_err();
    assert_eq!(error.detail.unwrap()["field"], "retention_policy");
    assert!(f.host.launches.lock().unwrap().is_empty());
    assert!(f
        .runner
        .session(&binding.session_ref().unwrap())
        .unwrap()
        .is_none());
    // Every shipped harness declares `session_retention`. A harness name the runner has no
    // capability list for gets the general list, which leaves that group out.
    const UNLISTED: &str = "unlisted";
    let undeclared = crate::runner::stand_in::fixture_for(UNLISTED);
    let mut binding = binding;
    binding.identity.harness = UNLISTED.into();
    let mut request = send("hello", "undeclared");
    request["retention_policy"] = good;
    let error = undeclared
        .call(&binding, ops::SESSION_SEND, request)
        .await
        .unwrap_err();
    assert_eq!(error.detail.unwrap()["field"], "retention_policy");
    assert!(undeclared
        .call(&binding, ops::SESSION_RELEASE, json!({}))
        .await
        .is_err());
}

#[tokio::test]
async fn session_retention_release_waits_for_run_and_reader_and_survives_a_restart() {
    use std::sync::atomic::Ordering::SeqCst;
    let mut f = fixture();
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    let policy = session_policy(json!({"days":7}), 0, false, false);
    let mut first = send("probe transcript", "first");
    first["retention_policy"] = policy.clone();
    let accepted = f
        .call(&binding, ops::SESSION_SEND, first.clone())
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    let head = f
        .call(&binding, ops::SESSION_HEAD, json!({}))
        .await
        .unwrap();
    assert_eq!(head["retention_policy"], policy);
    assert_eq!(head["retention_state"], json!({"source":"starter"}));
    let nonowner = crate::runner::stand_in::binding_as("aft");
    let not_owner = f
        .call(&nonowner, ops::SESSION_RELEASE, json!({}))
        .await
        .unwrap_err();
    assert_eq!(not_owner.code, errors::SCOPE_OWNER_MISMATCH);
    let mut conflict = send("another turn", "conflict");
    conflict["retention_policy"] = session_policy(json!("forever"), 0, false, false);
    let conflict = f
        .call(&binding, ops::SESSION_SEND, conflict)
        .await
        .unwrap_err();
    assert_eq!(conflict.code, errors::RETENTION_CONFLICT);
    assert_eq!(conflict.detail.as_ref().unwrap()["frozen"], policy);

    let pending = f
        .call(&binding, ops::SESSION_RELEASE, json!({}))
        .await
        .unwrap();
    assert_eq!(pending, json!({"state":"pending"}));
    let released_head = f
        .call(&binding, ops::SESSION_HEAD, json!({}))
        .await
        .unwrap();
    assert_eq!(released_head["last_run_state"], head["last_run_state"]);
    assert_eq!(
        released_head["released"],
        json!({"at_ms":f.runner.now(),"delete_after_ms":f.runner.now()})
    );
    let rejected = f
        .call(
            &binding,
            ops::SESSION_SEND,
            send("not admitted", "after-release"),
        )
        .await
        .unwrap_err();
    assert_eq!(rejected.code, errors::SESSION_RELEASED);
    assert_eq!(
        rejected.detail.as_ref().unwrap()["delete_after_ms"],
        released_head["released"]["delete_after_ms"]
    );

    f.host.retirement_reader_ready.store(false, SeqCst);
    f.restart();
    assert_eq!(
        f.call(&binding, ops::SESSION_RELEASE, json!({}))
            .await
            .unwrap(),
        pending
    );
    f.host
        .answer(&f.host.only(), "retained until the reader leaves");
    f.observe(&reference).await;
    f.runner.sweep().await;
    let history = f
        .call(&binding, ops::SESSION_READ, json!({}))
        .await
        .unwrap();
    assert!(history
        .to_string()
        .contains("retained until the reader leaves"));
    assert_eq!(
        f.call(&binding, ops::SESSION_RELEASE, json!({}))
            .await
            .unwrap(),
        pending
    );

    f.host.retirement_reader_ready.store(true, SeqCst);
    f.clock.fetch_add(61_000, SeqCst);
    f.runner.sweep().await;
    assert!(f.host.session(|host| host.deleted && host.rows.is_empty()));
    let absent = f
        .call(&binding, ops::SESSION_RELEASE, json!({}))
        .await
        .unwrap();
    assert_eq!(absent, json!({"state":"absent"}));
    assert_eq!(
        f.call(&binding, ops::SESSION_HEAD, json!({}))
            .await
            .unwrap_err()
            .code,
        errors::UNKNOWN_SESSION
    );

    f.call(&binding, ops::SESSION_SEND, send("new incarnation", "new"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    let recreated = f
        .call(&binding, ops::SESSION_HEAD, json!({}))
        .await
        .unwrap();
    assert_ne!(recreated["incarnation"], head["incarnation"]);

    let idle = fixture();
    let run = idle
        .call(&binding, ops::SESSION_SEND, send("completed turn", "idle"))
        .await
        .unwrap();
    idle.handover_finished(&reference).await;
    idle.host.answer(&idle.host.only(), "done");
    let ended = settle(&idle.runner, &binding, &run["run_id"], 3).await;
    assert_eq!(ended["state"], "completed");
    let deleted = idle
        .call(&binding, ops::SESSION_RELEASE, json!({}))
        .await
        .unwrap();
    assert_eq!(deleted, json!({"state":"deleted"}));

    if let Some(path) = std::env::var_os("THALAMUS_RECORD_SESSION_RETENTION") {
        let path = std::path::PathBuf::from(path);
        std::fs::create_dir_all(&path).unwrap();
        let record = |name: &str, body: &Value| {
            let bytes = serde_json::to_string_pretty(body).unwrap() + "\n";
            std::fs::write(path.join(format!("{name}.json")), bytes).unwrap();
        };
        record(
            "role-describe-opencode2",
            &f.call(&binding, ops::ROLE_DESCRIBE, json!({}))
                .await
                .unwrap(),
        );
        let cc = crate::runner::stand_in::fixture_for(crate::runner::host::CLAUDE_CODE);
        let mut cc_binding = binding.clone();
        cc_binding.identity.harness = crate::runner::host::CLAUDE_CODE.into();
        record(
            "role-describe-claude-code",
            &cc.call(&cc_binding, ops::ROLE_DESCRIBE, json!({}))
                .await
                .unwrap(),
        );
        for (name, value) in [
            ("first-send", accepted),
            ("first-send-request", first),
            ("head", head),
            ("head-released", released_head),
            ("release-pending", pending),
            ("release-deleted", deleted),
            ("release-absent", absent),
            ("retention-conflict", json!(conflict)),
            ("session-released", json!(rejected)),
            ("scope-owner-mismatch", json!(not_owner)),
        ] {
            record(name, &value);
        }
    }
}

#[tokio::test]
async fn session_retention_runner_policy_is_replaced_once_by_the_owner() {
    let f = fixture();
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    let mut first = send("hello", "first");
    let mut plan = worker_plan();
    plan["senders"] = json!([{"module":"aft"}]);
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "plan text".into());
    first["plan"] = plan;
    f.call(&binding, ops::SESSION_SEND, first).await.unwrap();
    f.handover_finished(&reference).await;
    let head = f
        .call(&binding, ops::SESSION_HEAD, json!({}))
        .await
        .unwrap();
    assert_eq!(head["retention_policy"]["keep"], "forever");
    assert_eq!(head["retention_state"], json!({"source":"runner"}));
    let mut next = send("queued turn", "next");
    next["retention_policy"] = session_policy(json!({"days":7}), 3, false, true);
    let nonowner = crate::runner::stand_in::binding_as("aft");
    assert_eq!(
        f.call(&nonowner, ops::SESSION_SEND, next.clone())
            .await
            .unwrap_err()
            .code,
        errors::SCOPE_OWNER_MISMATCH
    );
    f.call(&binding, ops::SESSION_SEND, next.clone())
        .await
        .unwrap();
    let head = f
        .call(&binding, ops::SESSION_HEAD, json!({}))
        .await
        .unwrap();
    assert_eq!(head["retention_policy"], next["retention_policy"]);
    assert_eq!(
        head["retention_state"],
        json!({"source":"starter","request_dumps_unsupported":true})
    );
    next["send_id"] = json!("same-policy");
    f.call(&binding, ops::SESSION_SEND, next).await.unwrap();
}

#[tokio::test]
async fn session_retention_backup_true_is_accepted_for_a_streamed_agent_head() {
    let f = fixture();
    let mut binding = owner();
    let mut first = send("agent prompt", "first");
    let policy = session_policy(json!("forever"), 0, true, false);
    first["retention_policy"] = policy.clone();
    let stamp = binding.stamp.as_mut().unwrap();
    stamp.owner_authorized = true;
    stamp.attributes.agent_id = Some("retention-agent".into());
    f.call(&binding, ops::SESSION_SEND, first).await.unwrap();
    let reference = binding.session_ref().unwrap();
    f.handover_finished(&reference).await;
    let record = f.runner.session(&reference).unwrap().unwrap();
    assert!(crate::agent_streams::is_agent_head(&record));
    let head = f
        .call(&binding, ops::SESSION_HEAD, json!({}))
        .await
        .unwrap();
    assert_eq!(head["retention_policy"], policy);
}

#[test]
fn session_retention_deadlines_ignore_archive_and_anchor_none_at_run_end() {
    use crate::runner::retention::{deadline, FrozenPolicy};
    use cortexkit_role_llm_runner::session_retention::{Keep, Released, RetentionPolicy};
    let policy =
        |keep, archive| FrozenPolicy::starter(RetentionPolicy::new(keep, archive, false, false));
    assert_eq!(
        deadline(Some(2), None, None, 100, || unreachable!()).map(|d| d.at),
        Some(2_100)
    );
    assert_eq!(
        deadline(
            None,
            Some(&policy(Keep::days(7), 3)),
            None,
            100,
            || unreachable!()
        )
        .map(|d| d.at),
        Some(604_800_100)
    );
    assert_eq!(
        deadline(None, Some(&policy(Keep::none(), 0)), None, 100, || Some(
            222
        ))
        .map(|d| d.at),
        Some(300_222)
    );
    assert_eq!(
        deadline(
            None,
            Some(&policy(Keep::forever(), 9)),
            None,
            100,
            || unreachable!()
        )
        .map(|d| d.at),
        None
    );
    assert_eq!(
        deadline(
            None,
            Some(&policy(Keep::forever(), 0)),
            Some(Released::new(222, 222)),
            333,
            || unreachable!()
        )
        .map(|d| d.at),
        Some(333)
    );
}

#[tokio::test]
async fn session_retention_tombstone_completes_release_while_host_cleanup_retries() {
    use std::sync::atomic::Ordering::SeqCst;
    let f = fixture();
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    let run = f
        .call(
            &binding,
            ops::SESSION_SEND,
            send("retained by the host", "first"),
        )
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.host.answer(&f.host.only(), "done");
    assert_eq!(
        settle(&f.runner, &binding, &run["run_id"], 3).await["state"],
        "completed"
    );

    f.host.fail_retirement_delete.store(true, SeqCst);
    assert_eq!(
        f.call(&binding, ops::SESSION_RELEASE, json!({}))
            .await
            .unwrap(),
        json!({"state":"deleted"})
    );
    assert_eq!(
        f.call(&binding, ops::SESSION_RELEASE, json!({}))
            .await
            .unwrap(),
        json!({"state":"absent"})
    );
    assert_eq!(
        f.call(&binding, ops::SESSION_HEAD, json!({}))
            .await
            .unwrap_err()
            .code,
        errors::UNKNOWN_SESSION
    );
    assert!(f
        .host
        .session(|host| !host.deleted && !host.rows.is_empty()));
    f.clock.fetch_add(24 * 60 * 60 * 1000, SeqCst);
    assert_eq!(f.runner.billing_health_reason(), None);
    f.clock.fetch_add(1, SeqCst);
    assert!(f
        .runner
        .billing_health_reason()
        .unwrap()
        .contains("host copy"));

    f.host.fail_retirement_delete.store(false, SeqCst);
    f.runner.sweep().await;
    assert!(f.host.session(|host| host.deleted && host.rows.is_empty()));
    assert_eq!(f.runner.billing_health_reason(), None);
}

const TEST_DAY_MS: u64 = 86_400_000;

fn clock_file_in_child(test_name: &str) -> Option<std::path::PathBuf> {
    use crate::runner::retention::TEST_CLOCK_FILE_ENV;

    const CHILD: &str = "THALAMUS_RETENTION_CLOCK_TEST_CHILD";
    if std::env::var_os(CHILD).is_some() {
        return Some(std::env::var_os(TEST_CLOCK_FILE_ENV).unwrap().into());
    }
    // Set the clock path in a child so parallel tests in this process cannot see it.
    let dir = tempfile::tempdir().unwrap();
    let (_, test_name) = test_name.split_once("::").unwrap();
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test_name])
        .env(CHILD, "1")
        .env(TEST_CLOCK_FILE_ENV, dir.path().join("retention-clock"))
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    None
}

macro_rules! retention_clock_file {
    ($name:ident) => {
        clock_file_in_child(concat!(module_path!(), "::", stringify!($name)))
    };
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn a_retention_advance_does_not_hide_another_sessions_adopted_host_turn() {
    use crate::runner::tests::fakes::ProviderHandle;

    let Some(path) =
        retention_clock_file!(a_retention_advance_does_not_hide_another_sessions_adopted_host_turn)
    else {
        return;
    };

    let mut f = fixture();
    f.runner = Runner::with_hosts(
        f.store.clone(),
        crate::high_water::test_handle(&f.store),
        f.ledger.clone(),
        f.runner.hosts.clone(),
        Some(Arc::new(ProviderHandle(f.provider.clone()))),
    )
    .unwrap();
    f.host.serve(&f.runner);
    let retained = owner();
    let reply = start_policy_turn(&f, &retained, json!("none"), 0, "retained").await;
    complete_policy_turn(&f, &retained, &reply).await;
    let reference = retained.session_ref().unwrap();
    let at_ms = crate::now().0 + 1;
    std::fs::write(
        &path,
        json!({"offset_ms":TEST_DAY_MS,"sequence":1,"session_ref":reference,
            "timeline":{reference:[{"at_ms":at_ms,"offset_ms":TEST_DAY_MS}]}})
        .to_string(),
    )
    .unwrap();
    wait_retention_advance(&f, &path, 1).await;
    assert_policy_session_gone(&f, &retained).await;

    let mut adopted = owner();
    adopted.identity = subc_protocol::BindIdentity::new(crate::runner::host::OPENCODE2, "adopted");
    adopted.set_folder("/tmp/project");
    let reference = adopted.session_ref().unwrap();
    let earliest = crate::now().0;
    f.call(
        &adopted,
        HOST_START_EXTENSION,
        json!({"send_id":"start", "plan":worker_plan(),
            "model":{"provider":"anthropic", "model":"claude-opus-5-5"}}),
    )
    .await
    .unwrap();
    f.call(
        &adopted,
        ops::SESSION_ADOPT,
        json!({"send_id":"adopt", "plan":worker_plan()}),
    )
    .await
    .unwrap();
    let hosted_since = f.runner.session(&reference).unwrap().unwrap().hosted_since;
    let host_created = crate::now().0;
    f.host.push(json!({"id":"person-turn", "type":"user",
        "time":{"created":host_created}, "text":"typed in the host"}));
    f.observe(&reference).await;
    assert!(
        f.runner
            .event_log(&reference)
            .iter()
            .any(|event| event["event"] == "run_started"),
        "host turn stamped {host_created} did not start a run (hosted_since: {hosted_since:?})"
    );
    assert!((earliest..=host_created).contains(&hosted_since.unwrap()));
}

#[tokio::test]
async fn the_daemon_runner_obeys_a_session_scoped_retention_clock_only_with_test_support() {
    use crate::runner::retention::Deadline;

    let Some(path) = retention_clock_file!(
        the_daemon_runner_obeys_a_session_scoped_retention_clock_only_with_test_support
    ) else {
        return;
    };

    let dir = tempfile::tempdir().unwrap();
    let (store, ledger) = crate::tests::open(&dir.path().join("store.db"));
    let high_water = crate::high_water::test_handle(&store);
    let runner = Runner::with_upgrade(
        store,
        high_water,
        ledger,
        BTreeMap::new(),
        None,
        Arc::default(),
        crate::runner::RunnerMode::Managed,
    )
    .unwrap();
    let at_ms = crate::now().0;
    std::fs::write(
        &path,
        json!({"offset_ms":TEST_DAY_MS,"sequence":1,"session_ref":"addressed",
            "timeline":{"addressed":[{"at_ms":at_ms,"offset_ms":TEST_DAY_MS}]}})
        .to_string(),
    )
    .unwrap();
    let deadline = Deadline::after(at_ms - 1, TEST_DAY_MS / 2);
    assert_eq!(
        runner.expiry_for("addressed", "lineage", Some(deadline)),
        cfg!(feature = "test-support").then_some(deadline.at)
    );
    assert_eq!(runner.expiry_for("other", "lineage", Some(deadline)), None);
    let observed = runner.now();
    assert!((at_ms..=crate::now().0).contains(&observed));
    runner.sweep().await;
    assert_eq!(
        path.with_extension("applied").exists(),
        cfg!(feature = "test-support")
    );
}

#[cfg(feature = "test-support")]
fn request_retention_advance(
    f: &Fixture,
    path: &std::path::Path,
    binding: &Binding,
    by: u64,
) -> u64 {
    use std::sync::atomic::Ordering::SeqCst;
    let session_ref = binding.session_ref().unwrap();
    let previous = std::fs::read(path)
        .ok()
        .and_then(|raw| serde_json::from_slice::<Value>(&raw).ok())
        .unwrap_or(Value::Null);
    let sequence = previous["sequence"].as_u64().unwrap_or(0) + 1;
    let offset = previous["offset_ms"].as_u64().unwrap_or(0) + by;
    let mut advances = previous["timeline"][&session_ref]
        .as_array()
        .cloned()
        .unwrap_or_default();
    let at_ms = f.clock.fetch_add(1, SeqCst) + 1;
    advances.push(json!({"at_ms":at_ms,"offset_ms":offset}));
    std::fs::write(
        path,
        json!({"offset_ms":offset,"sequence":sequence,"session_ref":session_ref,
        "timeline":{session_ref:advances}})
        .to_string(),
    )
    .unwrap();
    sequence
}

#[cfg(feature = "test-support")]
async fn wait_retention_advance(f: &Fixture, path: &std::path::Path, sequence: u64) {
    f.runner.sweep().await;
    assert_eq!(
        std::fs::read_to_string(path.with_extension("applied")).unwrap(),
        sequence.to_string()
    );
}

#[cfg(feature = "test-support")]
async fn start_policy_turn(
    f: &Fixture,
    binding: &Binding,
    keep: Value,
    archive: u32,
    id: &str,
) -> Value {
    let mut request = send(id, id);
    request["retention_policy"] = session_policy(keep, archive, false, false);
    let reply = f.call(binding, ops::SESSION_SEND, request).await.unwrap();
    f.handover_finished(&binding.session_ref().unwrap()).await;
    reply
}

#[cfg(feature = "test-support")]
async fn complete_policy_turn(f: &Fixture, binding: &Binding, reply: &Value) {
    f.host.answer(&f.host.only(), "done");
    assert_eq!(
        settle(&f.runner, binding, &reply["run_id"], 3).await["state"],
        "completed"
    );
}

#[cfg(feature = "test-support")]
async fn assert_policy_session_gone(f: &Fixture, binding: &Binding) {
    for method in [ops::SESSION_HEAD, ops::SESSION_READ] {
        assert_eq!(
            f.call(binding, method, json!({})).await.unwrap_err().code,
            errors::UNKNOWN_SESSION
        );
    }
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn session_retention_clock_waits_for_due_none_fallback_and_reader() {
    use std::sync::atomic::Ordering::SeqCst;
    let Some(path) =
        retention_clock_file!(session_retention_clock_waits_for_due_none_fallback_and_reader)
    else {
        return;
    };
    let f = fixture();
    let binding = owner();
    let reply = start_policy_turn(&f, &binding, json!("none"), 0, "held").await;
    complete_policy_turn(&f, &binding, &reply).await;
    f.runner.sweep().await;
    let sequence = request_retention_advance(&f, &path, &binding, 300_001);
    // Moving the clock alone leaves a live, readable record until the watcher runs.
    assert_eq!(
        f.call(&binding, ops::SESSION_HEAD, json!({}))
            .await
            .unwrap()["last_run_state"]["state"],
        "completed"
    );
    f.host.retirement_reader_ready.store(false, SeqCst);
    f.runner.sweep().await;
    assert!(!path.with_extension("applied").exists());
    f.call(&binding, ops::SESSION_READ, json!({}))
        .await
        .unwrap();
    f.host.retirement_reader_ready.store(true, SeqCst);
    wait_retention_advance(&f, &path, sequence).await;
    assert_policy_session_gone(&f, &binding).await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn session_retention_clock_preserves_archive_then_finishes_days_expiry() {
    let Some(path) =
        retention_clock_file!(session_retention_clock_preserves_archive_then_finishes_days_expiry)
    else {
        return;
    };
    let f = fixture();
    let binding = owner();
    let reply = start_policy_turn(&f, &binding, json!({"days":2}), 1, "archived").await;
    complete_policy_turn(&f, &binding, &reply).await;
    let params = json!({"from_ordinal":0});
    let before = f
        .call(&binding, ops::SESSION_READ, params.clone())
        .await
        .unwrap();
    let sequence = request_retention_advance(&f, &path, &binding, TEST_DAY_MS);
    wait_retention_advance(&f, &path, sequence).await;
    assert_eq!(
        f.call(&binding, ops::SESSION_READ, params).await.unwrap(),
        before
    );
    let sequence = request_retention_advance(&f, &path, &binding, TEST_DAY_MS + 1);
    wait_retention_advance(&f, &path, sequence).await;
    assert_policy_session_gone(&f, &binding).await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn session_retention_clock_defers_active_and_queued_then_counts_from_run_end() {
    let Some(path) = retention_clock_file!(
        session_retention_clock_defers_active_and_queued_then_counts_from_run_end
    ) else {
        return;
    };
    let f = fixture();
    let binding = owner();
    let keep = json!({"days":1});
    let held = start_policy_turn(&f, &binding, keep.clone(), 0, "held").await;
    let queued = start_policy_turn(&f, &binding, keep, 0, "queued").await;
    assert_eq!(queued["state"], "pending");
    let sequence = request_retention_advance(&f, &path, &binding, TEST_DAY_MS + 1);
    wait_retention_advance(&f, &path, sequence).await;
    assert_eq!(
        f.call(&binding, ops::SESSION_HEAD, json!({}))
            .await
            .unwrap()["retention_policy"]["keep"],
        json!({"days":1})
    );
    complete_policy_turn(&f, &binding, &held).await;
    let queued_run = tokio::time::timeout(std::time::Duration::from_secs(3), async {
        loop {
            f.runner.sweep().await;
            let head = f
                .call(&binding, ops::SESSION_HEAD, json!({}))
                .await
                .unwrap();
            let run_id = &head["last_run_state"]["run_id"];
            if run_id.is_string() && run_id != &held["run_id"] {
                break run_id.clone();
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the queued send did not start after the held run finished");
    complete_policy_turn(&f, &binding, &json!({"run_id":queued_run})).await;
    let sequence = request_retention_advance(&f, &path, &binding, TEST_DAY_MS / 2);
    wait_retention_advance(&f, &path, sequence).await;
    assert_eq!(
        f.call(&binding, ops::SESSION_HEAD, json!({}))
            .await
            .unwrap()["last_run_state"]["state"],
        "completed"
    );
    let sequence = request_retention_advance(&f, &path, &binding, TEST_DAY_MS / 2 + 1);
    wait_retention_advance(&f, &path, sequence).await;
    assert_policy_session_gone(&f, &binding).await;
}
