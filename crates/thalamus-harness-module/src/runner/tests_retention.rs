//! Retiring a session's lifetime, and which runners take a send's `retention`.
use super::*;
use crate::runner::stand_in::{fixture, owner};

#[path = "tests_retention/withdrawals.rs"]
mod withdrawals;

#[tokio::test]
async fn retirement_forgets_the_sessions_last_routing_admission() {
    let f = fixture();
    f.call(&owner(), "session.send", send("hello there", "first"))
        .await
        .unwrap();
    let reference = owner().session_ref().unwrap();
    let relay = crate::routing::Relay::new(crate::routing::tests::Fake::new());
    f.runner.set_routing(relay.clone());
    let _ = relay
        .account_for(&reference, "r", "anthropic", "opus", None, || 100)
        .await;
    assert!(relay.latest_admission(&reference).is_some());

    let mut session = f.runner.session(&reference).unwrap().unwrap();
    f.runner.retire(&reference, &mut session, 1_000).unwrap();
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
                |r| r.get(0),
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
async fn opening_a_retired_store_fences_tables_created_by_late_migration_chains() {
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
        // A previous build had already retired a session and installed its fences,
        // but had no migration chain for this table.
        tx.execute_batch("DROP TABLE harness_runner_run_request_facts; DELETE FROM cortexkit_schema_version WHERE namespace='runner_run_request_facts';")?;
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
