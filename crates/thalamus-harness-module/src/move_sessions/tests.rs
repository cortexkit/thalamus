//! `move-sessions` on stores laid out as the module lays them out: a session's rows are
//! copied under its new reference, only the members naming the session change, and every
//! refusal leaves the target as it was.
use super::*;
use crate::sqlite_integer::read_u64;
use crate::StoreAssembly;
use rusqlite::params;
use serde_json::json;

const SESSION: &str = "0190f2c4-pi-session";

/// A store at `path` with every table a start creates for the ledger, the runner, its
/// compaction and session events, closed as a clean stop closes it.
fn store_at(path: &Path) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let (store, ledger) = crate::tests::open(path);
    // A first start records the display rules it serves under.
    crate::runner::store::Store::open(store.clone())
        .unwrap()
        .raise_history_for_display_rules(1)
        .unwrap();
    crate::neutral::store::CompactionStore::open(store.clone()).unwrap();
    crate::session_events::store::Bodies::open(store.clone()).unwrap();
    let high_water = ledger.lock().unwrap().high_water().unwrap();
    high_water.close().unwrap();
    drop(high_water);
    drop(ledger);
    drop(store);
}

struct Stores {
    _root: tempfile::TempDir,
    from: PathBuf,
    to: PathBuf,
    from_ref: String,
    to_ref: String,
}

fn args(stores: &Stores, dry_run: bool) -> Args {
    Args {
        from: stores.from.clone(),
        to: stores.to.clone(),
        runner_from: "thalamus-pi".into(),
        harness: "pi".into(),
        sessions: vec![SESSION.into()],
        dry_run,
    }
}

/// A part of the session record, stored apart from it by its digest.
fn part() -> (String, String) {
    let json = json!({"plan": {"tools": ["read"]}}).to_string();
    (sha256(json.as_bytes()), json)
}

/// The session's event body naming it, as the publisher stores it.
fn body(reference: &str) -> String {
    format!(
        r#"{{"v":1,"event":"turn_started","session_ref":"{reference}","harness":"pi","seq":1,"turn":"t1"}}"#
    )
}

/// A source store holding one Pi head the old runner hosted, never adopted, with a
/// part, two entries, a send, two event batches, a published event, a finished tool call
/// whose key contains the old reference's text, its dispatch record and its receipt; and
/// an empty target store.
fn stores(owner: &str) -> Stores {
    let root = tempfile::tempdir().unwrap();
    let from = root.path().join("thalamus-pi/store.db");
    let to = root.path().join("thalamus-harness/store.db");
    store_at(&from);
    store_at(&to);
    let from_ref = session_ref("thalamus-pi", "pi", SESSION);
    let to_ref = session_ref(crate::MODULE_ID, "pi", SESSION);
    let (digest, json) = part();
    let record = json!({
        "harness": "pi", "project_root": "/work", "session": SESSION, "lineage": "lin_1",
        "lineage_no": 1, "history_version": 3, "lineage_generation": 0, "render_seq": 4,
        "owner": {"principal": {"kind": "reserved", "module_id": owner}, "scope_owner": null},
        "key": format!("runner:{from_ref}:1"),
        "launch": {"session_ref": from_ref, "project_root": "/work"},
        "frozen": {"$part": digest},
        "baseline": {}, "admission_send_id": "", "last_activity": 1,
    });
    let conn = Connection::open(&from).unwrap();
    conn.execute(
        "INSERT INTO harness_runner_session(session_ref,record,updated_at) VALUES (?1,?2,7)",
        params![from_ref, record.to_string()],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO harness_runner_session_part(digest,json) VALUES (?1,?2)",
        params![digest, json],
    )
    .unwrap();
    conn.execute("INSERT INTO runner_retention VALUES (?1,0,0)", [&from_ref])
        .unwrap();
    for (mid, ordinal, at) in [("e1", 1, 100), ("e2", 2, 200)] {
        conn.execute(
            "INSERT INTO harness_runner_message_index(session_ref,mid,ordinal,written_at) VALUES (?1,?2,?3,?4)",
            params![from_ref, mid, ordinal, at],
        )
        .unwrap();
    }
    conn.execute(
        "INSERT INTO harness_runner_send(session_ref,send_id,seq,record) VALUES (?1,'send-1',1,?2)",
        params![
            from_ref,
            json!({"delivery_id": format!("{from_ref}:d1")}).to_string()
        ],
    )
    .unwrap();
    for wal in [1, 2] {
        conn.execute(
            "INSERT INTO harness_runner_event(session_ref,wal_seq,sub_index,event) VALUES (?1,?2,0,?3)",
            params![from_ref, wal, json!({"event": {"type": "tool_started", "mid": "e2",
                "tool_call_id": "toolu_1", "call_key": "e2/toolu_1"}}).to_string()],
        )
        .unwrap();
    }
    let published = body(&from_ref);
    conn.execute(
        "INSERT INTO harness_event_body(event_key,event_name,body,digest,session_ref,agent,scope,retained_at,published_at) \
         VALUES (?1,'turn_started',?2,?3,?4,NULL,NULL,5,6)",
        params![format!("{from_ref}:turn_started:1"), published, sha256(published.as_bytes()), from_ref],
    )
    .unwrap();
    insert_call(&conn, &from_ref, &planted(&from_ref), "done");
    conn.execute(
        "INSERT INTO harness_runner_call_dispatch(session_ref,call_key,module_id,schema_pin) VALUES (?1,'e2/toolu_1','aft','tp1:read:abc:1')",
        [&from_ref],
    )
    .unwrap();
    let receipt = json!({"state": {"state": "landed"}});
    conn.execute(
        "INSERT INTO harness_delivery(id,session,state,receipt,caller_namespace,caller_id) VALUES (?1,?2,'landed',?3,'core',?1)",
        params![format!("{from_ref}:d1"), SESSION, receipt.to_string()],
    )
    .unwrap();
    Stores {
        _root: root,
        from,
        to,
        from_ref,
        to_ref,
    }
}

/// A call key that contains the old reference's text, as no key minted here does: the
/// move must copy it byte for byte, never rewrite the reference wherever it appears.
fn planted(from_ref: &str) -> String {
    format!("{from_ref}/toolu_planted")
}

fn insert_call(conn: &Connection, session_ref: &str, key: &str, state: &str) {
    conn.execute(
        "INSERT INTO harness_runner_tool_call(session_ref,call_key,tool_call_id,incarnation,provider,tool,schema_pin,args_digest,args,execution_mode,scope,deadline_at,state,outcome,provider_key,dispatches,withdrawal,changed_at) \
         VALUES (?1,?2,'toolu_planted','inc','aft','read','tp1:read:abc:1','d',NULL,NULL,'{}',1,?3,NULL,'pk',1,NULL,1)",
        params![session_ref, key, state],
    )
    .unwrap();
}

fn read(path: &Path) -> Connection {
    Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap()
}

fn clock(path: &Path, family: &str) -> u64 {
    read(path)
        .query_row(
            "SELECT value FROM high_water_clock WHERE family=?1",
            [family],
            |row| read_u64(row, 0),
        )
        .unwrap()
}

/// Every row the target holds for `reference`, by table.
fn held(path: &Path, reference: &str) -> BTreeMap<String, usize> {
    let conn = read(path);
    let mut rows = BTreeMap::new();
    for table in tables_of(&conn).unwrap() {
        let columns = columns_of(&conn, &table).unwrap();
        let column = if table == "runner_retention" {
            "session"
        } else if columns.iter().any(|c| c == "session_ref") {
            "session_ref"
        } else {
            continue;
        };
        let n = count(&conn, &table, column, reference).unwrap();
        if n > 0 {
            rows.insert(table, n);
        }
    }
    rows
}

#[tokio::test(flavor = "multi_thread")]
async fn moved_send_notice_sequences_continue_without_reusing_message_ids() {
    use crate::runner::{
        stand_in::{fixture, owner},
        store::Store,
        RunRecord, SendRecord, SessionRecord,
    };
    let stores = stores("thalamus-pi");
    let f = fixture();
    let reference = owner().session_ref().unwrap();
    f.call(
        &owner(),
        "session.send",
        json!({"prompt":"Synthetic move prompt","send_id":"move-send","model":{"provider":"anthropic","model":"claude-opus-5"}}),
    )
    .await
    .unwrap();
    f.handover_finished(&reference).await;
    let template = Store::open(f.store.clone()).unwrap();
    let (session, mut send, mut run): (SessionRecord, SendRecord, RunRecord) = template
        .read(&reference, |tx| {
            let send: SendRecord = tx
                .send(&json!(["prefrontal-core", "move-send"]).to_string())?
                .unwrap();
            Ok((
                tx.session()?.unwrap(),
                send.clone(),
                tx.run(&send.run_id)?.unwrap(),
            ))
        })
        .unwrap();
    let mut session = serde_json::to_value(session).unwrap();
    session["harness"] = json!("pi");
    session["session"] = json!(SESSION);
    session["launch"]["session_ref"] = json!(stores.from_ref);
    send.sender = Some("aft".into());
    send.send_id = json!(["aft", "move-send"]).to_string();
    send.delivery_id = "unadmitted-move-delivery".into();
    send.run_id = "move-run".into();
    send.delivered = None;
    run.run_id = send.run_id.clone();
    run.send_id = send.send_id.clone();
    run.state = "pending".into();
    {
        let conn = Connection::open(&stores.from).unwrap();
        conn.execute(
            "UPDATE harness_runner_session SET record=?2 WHERE session_ref=?1",
            params![stores.from_ref, session.to_string()],
        )
        .unwrap();
        conn.execute("DELETE FROM harness_runner_send", []).unwrap();
        conn.execute_batch(
            "DELETE FROM harness_send_notice_position;
            DELETE FROM harness_send_notice_sequence;
            DELETE FROM harness_fact_outbox; DELETE FROM harness_fact_metrics;",
        )
        .unwrap();
    }
    {
        let (db, ledger) = crate::tests::open(&stores.from);
        let store = Store::open(db.clone()).unwrap();
        store
            .write(&stores.from_ref, |tx| {
                tx.put_send(&send.send_id, &send)?;
                tx.put_run(&run.run_id, &run)
            })
            .unwrap();
        for state in [
            "active",
            "completed",
            "pending",
            "active",
            "completed",
            "pending",
        ] {
            run.state = state.into();
            store
                .write(&stores.from_ref, |tx| tx.put_run(&run.run_id, &run))
                .unwrap();
        }
        assert_eq!(
            db.with_read(|c| c.query_row(
                "SELECT seq FROM harness_send_notice_sequence WHERE session_ref=?1",
                [&stores.from_ref],
                |r| read_u64(r, 0)
            ))
            .unwrap(),
            7
        );
        ledger
            .lock()
            .unwrap()
            .high_water()
            .unwrap()
            .close()
            .unwrap();
    }
    move_sessions(&args(&stores, false)).unwrap();
    let (db, ledger) = crate::tests::open(&stores.to);
    let store = Store::open(db.clone()).unwrap();
    run.state = "active".into();
    store
        .write(&stores.to_ref, |tx| tx.put_run(&run.run_id, &run))
        .unwrap();
    let (seq,id,body): (u64,String,String) = db.with_read(|c|c.query_row(
        "SELECT p.seq,o.event_id,o.body FROM harness_send_notice_sequence p CROSS JOIN harness_fact_outbox o WHERE p.session_ref=?1 AND o.event_name='send_state.aft'",
        [&stores.to_ref], |r|Ok((read_u64(r, 0)?,r.get(1)?,r.get(2)?)))).unwrap();
    assert_eq!(seq, 8);
    assert_eq!(id, format!("aft:{}:move-send:8", stores.to_ref));
    let body: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(body["seq"], 8);
    assert_eq!(body["send_id"], "move-send");
    assert_eq!(body["state"], "active");
    ledger
        .lock()
        .unwrap()
        .high_water()
        .unwrap()
        .close()
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn offline_move_leaves_the_session_ref_stream_at_the_source() {
    let stores = stores("thalamus-pi");
    let source = Connection::open(&stores.from).unwrap();
    let position = serde_json::to_string(&crate::agent_streams::cursor::Position::file()).unwrap();
    source
        .execute(
            "INSERT INTO harness_runner_move_stream
         (session_ref, container, harness, native_session, host_version, stream_end,
          hash_state, position, unconfirmed, cloud_end, covered, updated_at_ms, first_fill_end)
         VALUES (?1, ?1, 'pi', ?2, 'test', 224, 'hash', ?3, '[]', 224, 1, 7, 224)",
            params![stores.from_ref, SESSION, position],
        )
        .unwrap();
    source.execute(
        "INSERT INTO harness_runner_move_stream_id (session_ref, record_id, bytes, digest, put_at)
         VALUES (?1, 'record', 20, 'digest', 224)",
        [&stores.from_ref],
    ).unwrap();
    drop(source);
    let source_bytes = std::fs::read(&stores.from).unwrap();

    let report = move_sessions(&args(&stores, false)).unwrap();
    let [moved] = report.sessions.as_slice() else {
        panic!("expected one moved session")
    };
    assert_eq!(moved.to_ref, stores.to_ref);
    assert_ne!(moved.to_ref, moved.from_ref);
    let target = read(&stores.to);
    for table in [
        "harness_runner_move_stream",
        "harness_runner_move_stream_id",
    ] {
        let rows: u64 = target
            .query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                read_u64(row, 0)
            })
            .unwrap();
        assert_eq!(rows, 0, "{table} was copied to the destination");
    }
    assert_eq!(std::fs::read(&stores.from).unwrap(), source_bytes);
}

#[tokio::test(flavor = "multi_thread")]
async fn block_order_move_keeps_holes_only_on_the_source_runner() {
    let stores = stores("thalamus-pi");
    let source = Connection::open(&stores.from).unwrap();
    source
        .execute(
            "INSERT INTO thalamus_block_order VALUES (?1,'reply','[0,2]','[]')",
            [&stores.from_ref],
        )
        .unwrap();
    drop(source);
    let report = move_sessions(&args(&stores, false)).unwrap();
    assert_eq!(report.sessions.len(), 1);
    let source_count: u32 = read(&stores.from)
        .query_row(
            "SELECT count(*) FROM thalamus_block_order WHERE session_ref=?1",
            [&stores.from_ref],
            |row| row.get(0),
        )
        .unwrap();
    let target_count: u32 = read(&stores.to)
        .query_row("SELECT count(*) FROM thalamus_block_order", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!((source_count, target_count), (1, 0));
    assert_eq!(
        thalamus_harness_runner::runner_snapshot::snapshot_treatment("thalamus_block_order"),
        Some(thalamus_harness_runner::move_sessions::SnapshotTreatment::Local)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_moved_session_keeps_its_rows_under_its_new_reference() {
    let stores = stores("thalamus-pi");
    let source_bytes = std::fs::read(&stores.from).unwrap();
    let before: BTreeMap<&str, u64> = [
        "runner_lineage",
        "runner_renders",
        "runner_event_log",
        "session_event",
    ]
    .into_iter()
    .map(|family| (family, clock(&stores.to, family)))
    .collect();
    let report = move_sessions(&args(&stores, false)).unwrap();
    let moved = &report.sessions[0];
    assert_eq!(
        (moved.from_ref.as_str(), moved.to_ref.as_str()),
        (stores.from_ref.as_str(), stores.to_ref.as_str())
    );
    assert_eq!(
        moved.through,
        Some(Through {
            mid: "e2".into(),
            ordinal: 2,
            written_at: 200
        })
    );
    // Every row the source held for the session, and nothing under the old reference.
    let mut expected = moved.rows.clone();
    expected.remove("harness_delivery");
    assert_eq!(held(&stores.to, &stores.to_ref), expected);
    assert!(held(&stores.to, &stores.from_ref).is_empty());
    assert_eq!(
        std::fs::read(&stores.from).unwrap(),
        source_bytes,
        "the source is only read"
    );

    let target = read(&stores.to);
    let record: Value = serde_json::from_str(
        &target
            .query_row(
                "SELECT record FROM harness_runner_session WHERE session_ref=?1",
                [&stores.to_ref],
                |row| row.get::<_, String>(0),
            )
            .unwrap(),
    )
    .unwrap();
    assert_eq!(record["launch"]["session_ref"], stores.to_ref.as_str());
    assert_eq!(
        record["owner"]["principal"],
        json!({"kind": "reserved", "module_id": "thalamus-harness"}),
        "a head the old runner owned until adopted is this module's"
    );
    assert_eq!(
        record["imported_calls"],
        json!([{"carrier": "thalamus-pi", "through": {"mid": "e2", "ordinal": 2, "written_at": 200}}])
    );
    // Every other member as it was, the host key naming the old reference included.
    assert_eq!(record["key"], format!("runner:{}:1", stores.from_ref));
    assert_eq!(record["history_version"], 3);
    let (digest, json) = part();
    assert_eq!(
        target
            .query_row(
                "SELECT json FROM harness_runner_session_part WHERE digest=?1",
                [&digest],
                |row| row.get::<_, String>(0)
            )
            .unwrap(),
        json
    );

    // The event body names the new reference, and nothing else in it changed.
    let (key, published, published_digest): (String, String, String) = target
        .query_row(
            "SELECT event_key, body, digest FROM harness_event_body WHERE session_ref=?1",
            [&stores.to_ref],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(published, body(&stores.to_ref));
    assert_eq!(published_digest, sha256(published.as_bytes()));
    assert_eq!(key, format!("{}:turn_started:1", stores.to_ref));

    // Call keys, send records and delivery ids are copied byte for byte.
    let planted_key: String = target
        .query_row(
            "SELECT call_key FROM harness_runner_tool_call WHERE session_ref=?1",
            [&stores.to_ref],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(planted_key, planted(&stores.from_ref));
    let send: String = target
        .query_row(
            "SELECT record FROM harness_runner_send WHERE session_ref=?1",
            [&stores.to_ref],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        send,
        json!({"delivery_id": format!("{}:d1", stores.from_ref)}).to_string()
    );
    let delivery: String = target
        .query_row(
            "SELECT id FROM harness_delivery WHERE session=?1",
            [SESSION],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(delivery, format!("{}:d1", stores.from_ref));

    // The target's restore check counts what the moved rows hold: the record's lineage
    // number, generation and history version, its render sequence, and its WAL high-water.
    let after = |family| clock(&stores.to, family) - before[family];
    assert_eq!(after("runner_lineage"), 1 + 3);
    assert_eq!(after("runner_renders"), 4);
    assert_eq!(after("runner_event_log"), 2);
    assert_eq!(after("session_event"), 0);
    // And the target opens again cleanly, as the module's next start opens it.
    let (store, ledger) = crate::tests::open(&stores.to);
    let high_water = ledger.lock().unwrap().high_water().unwrap();
    assert!(
        !high_water.report().is_warning(),
        "{:?}",
        high_water.report()
    );
    high_water.close().unwrap();
    drop((store, ledger, high_water));
}

#[tokio::test(flavor = "multi_thread")]
async fn moving_a_pruned_event_log_admits_the_same_wal_high_water() {
    let intact = stores("thalamus-pi");
    let pruned = stores("thalamus-pi");
    let source = Connection::open(&pruned.from).unwrap();
    source
        .execute(
            "DELETE FROM harness_runner_event WHERE session_ref=?1 AND wal_seq<2",
            [&pruned.from_ref],
        )
        .unwrap();
    drop(source);

    let admit = |s: &Stores| {
        let before = clock(&s.to, "runner_event_log");
        let report = move_sessions(&args(s, false)).unwrap();
        (
            clock(&s.to, "runner_event_log") - before,
            report.sessions[0].rows["harness_runner_event"],
        )
    };
    assert_eq!(admit(&intact), (2, 2));
    assert_eq!(admit(&pruned), (2, 1));
}

/// The live store records the storage namespace the daemon's descriptor names for this
/// module (`default`), not the module id the test stores use: the move opens the target
/// under the namespace it records, and refuses a store another module owns.
#[tokio::test(flavor = "multi_thread")]
async fn the_target_is_opened_under_the_owner_it_records() {
    let live = stores("prefrontal-core");
    Connection::open(&live.to)
        .unwrap()
        .execute("UPDATE cortexkit_owner SET storage_namespace='default'", [])
        .unwrap();
    // The live store's removals journal records the same owner as the store. This one
    // was written under the test's owner, so it goes, and the open writes a new one.
    std::fs::remove_dir_all(live.to.parent().unwrap().join("removals")).unwrap();
    move_sessions(&args(&live, false)).unwrap();
    let moved: i64 = read(&live.to)
        .query_row(
            "SELECT count(*) FROM harness_runner_session WHERE session_ref=?1",
            [&live.to_ref],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(moved, 1);
    let foreign = stores("prefrontal-core");
    Connection::open(&foreign.to)
        .unwrap()
        .execute("UPDATE cortexkit_owner SET module_id='another-module'", [])
        .unwrap();
    let error = move_sessions(&args(&foreign, false))
        .unwrap_err()
        .to_string();
    assert!(error.contains("belongs to another-module"), "{error}");
}

/// An owner other than the old runner, such as core once it adopted the head, stays.
#[tokio::test(flavor = "multi_thread")]
async fn an_adopted_heads_owner_stays() {
    let stores = stores("prefrontal-core");
    move_sessions(&args(&stores, false)).unwrap();
    let record: Value = serde_json::from_str(
        &read(&stores.to)
            .query_row(
                "SELECT record FROM harness_runner_session WHERE session_ref=?1",
                [&stores.to_ref],
                |row| row.get::<_, String>(0),
            )
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        record["owner"]["principal"],
        json!({"kind": "reserved", "module_id": "prefrontal-core"})
    );
}

/// Every refusal names its cause and leaves the target as it was.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_move_changes_nothing() {
    let refused = |prepare: &dyn Fn(&Stores), expected: &str| {
        let stores = stores("thalamus-pi");
        prepare(&stores);
        let before = held(&stores.to, &stores.to_ref);
        let lineage = clock(&stores.to, "runner_lineage");
        let error = move_sessions(&args(&stores, false))
            .unwrap_err()
            .to_string();
        assert!(error.contains(expected), "{error}");
        assert_eq!(held(&stores.to, &stores.to_ref), before, "{expected}");
        assert_eq!(clock(&stores.to, "runner_lineage"), lineage, "{expected}");
    };
    // The target already holds the session under its new reference.
    refused(
        &|stores| {
            Connection::open(&stores.to)
                .unwrap()
                .execute(
                    "INSERT INTO harness_runner_message_index(session_ref,mid,ordinal,written_at) VALUES (?1,'x',1,1)",
                    [&stores.to_ref],
                )
                .unwrap();
        },
        "already holds",
    );
    // A call still out: its late result would go to the old runner.
    for state in ["dispatched", "held"] {
        refused(
            &|stores| {
                insert_call(
                    &Connection::open(&stores.from).unwrap(),
                    &stores.from_ref,
                    "e2/toolu_9",
                    state,
                )
            },
            "still dispatched or held: e2/toolu_9",
        );
    }
    // A target served under other display rules than the source.
    refused(
        &|stores| {
            Connection::open(&stores.to)
                .unwrap()
                .execute("UPDATE harness_runner_display_rules SET applied=0", [])
                .unwrap();
        },
        "display rules",
    );
    // Scenario copies must retain their billing boundary on this shared server.
    refused(
        &|stores| {
            Connection::open(&stores.from).unwrap().execute(
                "INSERT INTO harness_runner_scenario_copy(native,session_ref,imported_through_seq,copied_at_ms,caller_principal) VALUES ('ses_copy',?1,47,1,?2)",
                rusqlite::params![stores.from_ref, serde_json::to_string(&subc_protocol::Principal::Direct).unwrap()],
            ).unwrap();
        },
        "a scenario copy whose billing boundary belongs to this shared OpenCode 2 server",
    );
    // A table the command doesn't know, holding a row for the session.
    refused(
        &|stores| {
            let conn = Connection::open(&stores.from).unwrap();
            conn.execute(
                "CREATE TABLE runner_unknown (session_ref TEXT NOT NULL)",
                [],
            )
            .unwrap();
            conn.execute("INSERT INTO runner_unknown VALUES (?1)", [&stores.from_ref])
                .unwrap();
        },
        "runner_unknown holds 1 rows for it",
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pending_import_in_the_target_refuses_an_offline_move() {
    let stores = stores("thalamus-pi");
    Connection::open(&stores.to)
        .unwrap()
        .execute(
            "INSERT INTO harness_runner_pending_import(session_ref,snapshot) VALUES (?1,?2)",
            params![stores.to_ref, &b"pending snapshot"[..]],
        )
        .unwrap();
    let before = held(&stores.to, &stores.to_ref);
    for dry_run in [false, true] {
        let error = move_sessions(&args(&stores, dry_run)).unwrap_err();
        assert!(
            error.to_string().contains("a pending computer import"),
            "{error}"
        );
        assert_eq!(held(&stores.to, &stores.to_ref), before);
        let staged: Vec<u8> = read(&stores.to)
            .query_row(
                "SELECT snapshot FROM harness_runner_pending_import WHERE session_ref=?1",
                [&stores.to_ref],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(staged, b"pending snapshot");
    }
}

/// A source store kept since before llm-runner 0.8, as thalamus-pi's is, still records the
/// retired `runner_contract` chain and its empty table. That is an older build's chain,
/// so the move goes ahead, while a newer version of it is still refused.
#[tokio::test(flavor = "multi_thread")]
async fn a_chain_an_older_build_retired_does_not_stop_the_move() {
    let stores = stores("thalamus-pi");
    let conn = Connection::open(&stores.from).unwrap();
    conn.execute_batch(
        "CREATE TABLE harness_runner_pre_0_8 (session_ref TEXT PRIMARY KEY NOT NULL) WITHOUT ROWID;
         INSERT INTO cortexkit_schema_version (namespace, version, applied_at_unix) VALUES ('runner_contract', 1, 1793715660);",
    )
    .unwrap();
    let report = move_sessions(&args(&stores, true)).unwrap();
    assert_eq!(report.sessions[0].rows["harness_runner_session"], 1);
    conn.execute(
        "UPDATE cortexkit_schema_version SET version=2 WHERE namespace='runner_contract'",
        [],
    )
    .unwrap();
    let error = move_sessions(&args(&stores, true)).unwrap_err().to_string();
    assert!(error.contains("runner_contract version 2"), "{error}");
}

/// A dry run reports what would move and writes nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_dry_run_writes_nothing() {
    let stores = stores("thalamus-pi");
    let target = std::fs::read(&stores.to).unwrap();
    let report = move_sessions(&args(&stores, true)).unwrap();
    assert!(report.dry_run);
    assert_eq!(report.sessions[0].rows["harness_runner_session"], 1);
    assert_eq!(report.sessions[0].rows["harness_event_body"], 1);
    assert_eq!(std::fs::read(&stores.to).unwrap(), target);
}

/// The JSON rewrites touch only the members naming the session.
#[test]
fn only_the_named_members_are_rewritten() {
    let (from, to) = ("a".repeat(32), "b".repeat(32));
    // A body whose other members hold the old reference's text keeps them.
    let body = format!(r#"{{"session_ref":"{from}","turn":"{from}","seq":1}}"#);
    assert_eq!(
        moved_event_body(&body, &from, &to).unwrap(),
        format!(r#"{{"session_ref":"{to}","turn":"{from}","seq":1}}"#)
    );
    // A step hint names no session.
    assert_eq!(
        moved_event_body(r#"{"run_id":"r"}"#, &from, &to).unwrap(),
        r#"{"run_id":"r"}"#
    );
    assert!(moved_event_body(&format!(r#"{{"session_ref":"{to}"}}"#), &from, &to).is_err());
    let record = json!({"launch": {"session_ref": from, "model": from},
        "owner": {"principal": {"kind": "reserved", "module_id": "thalamus-pi"}}});
    let moved: Value = serde_json::from_str(
        &moved_record(&record.to_string(), &from, &to, "thalamus-pi", None).unwrap(),
    )
    .unwrap();
    assert_eq!(moved["launch"], json!({"session_ref": to, "model": from}));
    assert!(
        moved.get("imported_calls").is_none(),
        "a session with no entries imports no calls"
    );
    assert!(moved_record(&record.to_string(), &to, &from, "thalamus-pi", None).is_err());
}

#[test]
fn the_command_line_is_closed() {
    let parsed = |words: &[&str]| parse(words.iter().map(OsString::from).collect());
    let full = [
        "--from",
        "/a/store.db",
        "--to",
        "/b/store.db",
        "--runner-from",
        "thalamus-pi",
        "--session",
        "s1",
        "--session",
        "s2",
        "--dry-run",
    ];
    assert_eq!(
        parsed(&full).unwrap(),
        Args {
            from: "/a/store.db".into(),
            to: "/b/store.db".into(),
            runner_from: "thalamus-pi".into(),
            harness: "pi".into(),
            sessions: vec!["s1".into(), "s2".into()],
            dry_run: true,
        }
    );
    for (words, named) in [
        (
            &["--from", "/a", "--to", "/b", "--session", "s"][..],
            "--runner-from",
        ),
        (
            &["--from", "/a", "--to", "/b", "--runner-from", "thalamus-pi"][..],
            "--session",
        ),
        (
            &[
                "--from",
                "/a",
                "--to",
                "/b",
                "--runner-from",
                "thalamus-harness",
                "--session",
                "s",
            ][..],
            "this module",
        ),
        (
            &[
                "--from",
                "/a",
                "--to",
                "/b",
                "--runner-from",
                "x",
                "--session",
                "s",
                "--session",
                "s",
            ][..],
            "twice",
        ),
        (&["--from", "/a", "--bad"][..], "--bad"),
    ] {
        let error = parsed(words).unwrap_err();
        assert!(error.contains(named), "{words:?}: {error}");
    }
}

/// Both move paths classify every runner store table except the store's ownership and
/// lease tables. Compare the registry against the committed baseline and a fresh
/// store, so a new runner table fails here until it has a treatment for each move.
#[tokio::test(flavor = "multi_thread")]
async fn every_session_keyed_table_is_classified() {
    let mut tables: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let baseline = Connection::open_in_memory().unwrap();
    baseline
        .execute_batch(
            &std::fs::read_to_string(
                Path::new(env!("CARGO_MANIFEST_DIR")).join(crate::tests::SCHEMA_BASELINE),
            )
            .unwrap(),
        )
        .unwrap();
    let root = tempfile::tempdir().unwrap();
    let fresh = root.path().join("thalamus-harness/store.db");
    std::fs::create_dir_all(fresh.parent().unwrap()).unwrap();
    let schema = crate::tests::started_schema(&fresh);
    let started = Connection::open_in_memory().unwrap();
    for (kind, _, sql) in &schema {
        if kind == "table" {
            started.execute_batch(sql).unwrap();
        }
    }
    for conn in [&baseline, &started] {
        for table in tables_of(conn).unwrap() {
            tables.insert(table.clone(), columns_of(conn, &table).unwrap());
        }
    }
    assert!(tables.contains_key("harness_runner_session"), "{tables:?}");
    let unclassified: Vec<&String> = tables
        .keys()
        // The SQLite store layer owns these two tables; neither runner move opens
        // them as session data.
        .filter(|table| !matches!(table.as_str(), "cortexkit_owner" | "cortexkit_fence"))
        .filter(|table| {
            treatment(table).is_none()
                || crate::runner_snapshot::snapshot_treatment(table).is_none()
        })
        .collect();
    assert!(
        unclassified.is_empty(),
        "tables without a treatment for both move paths: {unclassified:?}"
    );
    // Every table the list names is one a store has: a misspelled name would leave the
    // real table unclassified.
    let unknown: Vec<&str> = TABLES
        .iter()
        .map(|(name, _, _, _)| *name)
        .filter(|name| !tables.contains_key(*name))
        .collect();
    assert!(
        unknown.is_empty(),
        "classified tables no store has: {unknown:?}"
    );
    // Session content is moved, or the command refuses the session. Routing grants,
    // held-step facts under the source's budget holds, session-ref stream offsets
    // and discards, restore eligibility and fetch provenance, and gaps in the live block order
    // belong to the source.
    for (table, columns) in &tables {
        if columns.iter().any(|column| column == "session_ref") {
            if matches!(
                table.as_str(),
                "harness_runner_routing_admissions"
                    | "harness_runner_held_step"
                    | "harness_runner_stopped_step"
                    | "harness_runner_move_stream"
                    | "harness_runner_move_stream_id"
                    | "harness_runner_journal_position"
                    | "harness_runner_restored_session"
                    | "harness_runner_fetched"
                    | "harness_runner_stream_discard"
                    | "harness_runner_fragment_delete"
                    | "harness_runner_stream_version"
                    | "harness_runner_head_backup"
                    | "thalamus_block_order"
            ) {
                assert!(matches!(treatment(table), Some(Treatment::NotMoved(_))));
                continue;
            }
            assert!(
                matches!(
                    treatment(table),
                    Some(
                        Treatment::SessionRef
                            | Treatment::SessionRecord
                            | Treatment::EventBodies
                            | Treatment::ByTrigger
                            | Treatment::Refused(_)
                    )
                ),
                "{table} is keyed by session_ref but its rows are neither moved nor refused"
            );
        }
    }
}
