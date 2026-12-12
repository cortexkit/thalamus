use super::*;
use crate::{RunnerAssembly, StoreAssembly};
use cortexkit_role_llm_runner::errors;
use rusqlite::{params, Connection};
use std::sync::Arc;
use subc_protocol::BindIdentity;

const TABLES: [&str; 4] = [
    "harness_runner_entry",
    "harness_runner_message_index",
    "harness_runner_run",
    "harness_runner_call",
];

fn synthetic_owner(messages: i64) -> Binding {
    let mut binding = owner();
    binding.identity = BindIdentity::new(
        crate::runner::host::OPENCODE2,
        format!("retirement-{messages}"),
    );
    binding
}

async fn seeded(messages: i64) -> (stand_in::Fixture, String, SessionRecord) {
    let f = fixture();
    let binding = synthetic_owner(messages);
    f.call(&binding, "session.send", send("synthetic prompt", "first"))
        .await
        .unwrap();
    let reference = binding.session_ref().unwrap();
    f.handover_finished(&reference).await;
    f.host.answer(&f.host.only(), "synthetic reply");
    f.observe(&reference).await;
    let session = f.runner.session(&reference).unwrap().unwrap();
    f.store.with_conn_fenced(|tx| {
        let lineage = "synthetic-history";
        tx.execute_batch("CREATE TEMP TABLE retirement_fixture_ids(n INTEGER PRIMARY KEY);")?;
        tx.execute("INSERT INTO retirement_fixture_ids
                    WITH RECURSIVE seq(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM seq WHERE n<?1)
                    SELECT n FROM seq", [messages])?;
        tx.execute("INSERT INTO harness_runner_run(session_ref,run_id,seq,record)
                    SELECT ?1,'synthetic-run-'||n,n+100,json_object('lineage',?2)
                    FROM retirement_fixture_ids WHERE n%100=1", params![reference, lineage])?;
        tx.execute("INSERT INTO harness_runner_call
                    SELECT ?1,'synthetic-run-'||n,0,'synthetic-message-'||n,0,'synthetic-call-'||n,'done','{}'
                    FROM retirement_fixture_ids WHERE n%100=1", [&reference])?;
        tx.execute("INSERT INTO harness_runner_entry
                    (session_ref,lineage,ordinal,mid,written_at,role,origin,host_semantic_digest,
                     entry_digest,run_id,tag_rendered,raw_bytes,raw)
                    SELECT ?1,?2,n-1,'synthetic-message-'||n,1,'assistant','host','digest','digest',
                           'synthetic-run-'||(n-(n-1)%100),0,256,hex(zeroblob(128))
                    FROM retirement_fixture_ids", params![reference, lineage])?;
        tx.execute("INSERT INTO harness_runner_lineage(session_ref,lineage,entry_count,host_count,projection_through)
                    VALUES (?1,?2,?3,?3,?3)", params![reference, lineage, messages])?;
        tx.execute("INSERT INTO harness_runner_window(session_ref,lineage,row_count) VALUES (?1,?2,?3)",
                   params![reference, lineage, messages])?;
        tx.execute("INSERT INTO harness_runner_message_index
                    SELECT ?1,'synthetic-message-'||n,n+100,1 FROM retirement_fixture_ids", [&reference])?;
        tx.execute_batch("DROP TABLE retirement_fixture_ids")?;
        Ok(())
    }).unwrap();
    (f, reference, session)
}

fn conn(f: &stand_in::Fixture) -> Connection {
    Connection::open(f._dir.path().join("store.db")).unwrap()
}

fn remaining(conn: &Connection, reference: &str) -> Vec<u64> {
    TABLES
        .iter()
        .map(|table| {
            conn.query_row(
                &format!("SELECT count(*) FROM {table} WHERE session_ref=?1"),
                [reference],
                |r| read_u64(r, 0),
            )
            .unwrap()
        })
        .collect()
}

fn begin(f: &stand_in::Fixture, reference: &str, session: &mut SessionRecord) {
    f.runner
        .retire_with_calls(reference, session, f.runner.now(), &[], false)
        .unwrap();
}

fn step(f: &stand_in::Fixture, reference: &str) -> bool {
    f.runner
        .store
        .write(reference, |tx| tx.erase_content_step())
        .unwrap()
}

#[tokio::test]
async fn bounded_erase_caps_each_transaction_on_a_150k_message_session() {
    let (f, reference, mut session) = seeded(150_000).await;
    let delivery = format!("{DELIVERY_PREFIX}{reference}:synthetic-");
    f.store
        .with_conn_fenced(|tx| {
            tx.execute_batch(
                "CREATE TEMP TABLE retirement_send_ids(n INTEGER PRIMARY KEY);
            INSERT INTO retirement_send_ids
            WITH RECURSIVE seq(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM seq WHERE n<3000)
            SELECT n FROM seq;",
            )?;
            let sends = tx.execute(
                "INSERT INTO harness_runner_send
            SELECT ?1,'synthetic-send-'||n,n+100,
                   json_set(record,'$.send_id','synthetic-send-'||n,'$.delivery_id',?2||n)
            FROM retirement_send_ids CROSS JOIN
                 (SELECT record FROM harness_runner_send WHERE session_ref=?1 ORDER BY seq LIMIT 1)",
                params![reference, delivery],
            )?;
            assert_eq!(sends, 3_000);
            let receipts = tx.execute(
                "INSERT INTO harness_delivery
            SELECT ?1||n,session,state,json_set(receipt,'$.request.delivery_id',?1||n),
                   caller_namespace,caller_id||'-synthetic-'||n
            FROM retirement_send_ids CROSS JOIN (SELECT * FROM harness_delivery LIMIT 1)",
                [&delivery],
            )?;
            assert_eq!(receipts, 3_000);
            tx.execute_batch("DROP TABLE retirement_send_ids")?;
            Ok(())
        })
        .unwrap();
    let conn = conn(&f);
    conn.execute_batch("CREATE TABLE retirement_erase_count(n INTEGER); INSERT INTO retirement_erase_count VALUES (0);").unwrap();
    for (i, table) in TABLES.iter().enumerate() {
        conn.execute_batch(&format!(
            "CREATE TRIGGER count_retirement_{i} AFTER DELETE ON {table} BEGIN
                 UPDATE retirement_erase_count SET n=n+1;
             END;"
        ))
        .unwrap();
    }
    let take_count = || {
        let count = conn
            .query_row("SELECT n FROM retirement_erase_count", [], |r| {
                read_u64(r, 0)
            })
            .unwrap();
        conn.execute("UPDATE retirement_erase_count SET n=0", [])
            .unwrap();
        count
    };
    let first = store::WriteWatch::new(&reference);
    begin(&f, &reference, &mut session);
    let first_call = first.longest();
    assert!(!first_call.is_zero());
    drop(first);
    let mut total = take_count();
    assert_eq!(total, 0, "the tombstone transaction erased content rows");
    let mut max = 0;
    let mut steps = 0_usize;
    let batches = store::WriteWatch::new(&reference);
    store::Store::open(f.store.clone()).expect("store must open after the tombstone");
    loop {
        let done = step(&f, &reference);
        steps += 1;
        let count = take_count();
        max = max.max(count);
        total += count;
        assert!(count <= 512, "one transaction erased {count} content rows");
        if steps == 1 || steps.is_multiple_of(64) || done {
            store::Store::open(f.store.clone()).unwrap_or_else(|error| {
                panic!("store cannot open after erase step {steps}: {error}")
            });
        }
        if done {
            break;
        }
        assert!(count > 0);
    }
    assert_eq!(remaining(&conn, &reference), vec![0; TABLES.len()]);
    assert!(total >= 303_000);
    eprintln!(
        "total erased: {total}; maximum rows per transaction: {max}; first writer call with 3,000 sends and deliveries: {first_call:?}; longest batch writer call: {:?}",
        batches.longest()
    );
}

#[tokio::test]
async fn bounded_erase_resumes_on_sweep_after_stopping_at_the_tombstone() {
    let (mut f, reference, mut session) = seeded(800).await;
    let conn = conn(&f);
    let indexed = remaining(&conn, &reference)[1];
    begin(&f, &reference, &mut session);
    assert_eq!(
        remaining(&conn, &reference)[1],
        indexed,
        "the erase had already run"
    );
    assert_fenced(&f.runner, &conn, &synthetic_owner(800)).await;

    f.restart();
    f.runner.sweep().await;
    assert_eq!(remaining(&conn, &reference), vec![0; TABLES.len()]);
    assert!(!f
        .runner
        .store
        .read(&reference, |tx| tx.content_erase_pending())
        .unwrap());
}

#[tokio::test]
async fn bounded_erase_part_erased_store_opens_and_stays_fenced_on_rollback_chains() {
    use crate::routing::{
        tests::{flush_starts, stored_admissions, Fake},
        Relay,
    };

    let (f, reference, mut session) = seeded(1_200).await;
    let relay = Relay::open(Fake::new(), f.store.clone(), None).unwrap();
    f.runner.set_routing(relay.clone());
    let _ = relay
        .account_for(&reference, "r", "anthropic", "opus", None, || 100)
        .await;
    flush_starts(&relay);
    assert_eq!(stored_admissions(&f.store, &reference).len(), 1);
    let conn = conn(&f);
    conn.execute(
        "INSERT INTO harness_runner_upload(session_ref,upload_id,mime,size,sha256) VALUES (?1,'unfinished','image/png',4,'digest')",
        [&reference],
    ).unwrap();
    conn.execute(
        "INSERT INTO harness_runner_upload_chunk VALUES (?1,'unfinished',0,x'01020304')",
        [&reference],
    )
    .unwrap();
    begin(&f, &reference, &mut session);
    assert!(stored_admissions(&f.store, &reference).is_empty());
    assert!(
        !step(&f, &reference),
        "retirement did not leave a partial erase"
    );
    let partial = remaining(&conn, &reference);
    assert!(partial[0] > 0 && partial[0] < 1_200);

    let snapshot = tempfile::tempdir().unwrap();
    let path = snapshot.path().join("store.db");
    conn.execute("VACUUM INTO ?1", [path.to_str().unwrap()])
        .unwrap();
    std::fs::create_dir(snapshot.path().join("removals")).unwrap();
    std::fs::copy(
        f._dir.path().join("removals/journal"),
        snapshot.path().join("removals/journal"),
    )
    .unwrap();
    let descriptor = serde_json::from_value(crate::tests::ack(&path).storage.unwrap()).unwrap();
    let old = Arc::new(
        cortexkit_store::open_sqlite_with_removals(
            &descriptor,
            cortexkit_store::SqliteOpenOptions::default(),
            &crate::removals::REMOVALS,
        )
        .unwrap(),
    );
    // Apply just the previously shipped binary's chains, without the new open-time
    // erasure drain. Every one of these chains must still open at its old version.
    let rollback = [
        "thalamus",
        "thalamus_agent_data",
        "thalamus_high_water",
        "thalamus_ledger",
        "thalamus_legacy_discard",
        "thalamus_media_boundary",
        "thalamus_routing_admissions",
        "thalamus_stream_discard",
    ];
    for namespace in rollback {
        let (_, chain) = crate::store_schema::CHAINS
            .iter()
            .find(|(name, _)| *name == namespace)
            .unwrap();
        assert_eq!(chain.last().unwrap().version, 1);
        thalamus_high_water::restore_install::apply(&old, namespace, chain).unwrap();
    }
    let rollback_conn = Connection::open(&path).unwrap();
    assert_eq!(remaining(&rollback_conn, &reference), partial);
    let ledger = thalamus_harness::ledger::Ledger::open(
        old.clone(),
        thalamus_harness::ledger::HoldLimit(60_000),
    )
    .unwrap();
    let old_runner = Runner::with_hosts(
        old.clone(),
        crate::high_water::test_handle(&old),
        Arc::new(std::sync::Mutex::new(ledger)),
        f.runner.hosts.clone(),
        None,
    )
    .unwrap();
    assert_fenced(&old_runner, &rollback_conn, &synthetic_owner(1_200)).await;
    let old_relay = Relay::open(Fake::new(), old.clone(), None).unwrap();
    assert!(old_relay.latest_admission(&reference).is_none());
    assert!(stored_admissions(&old, &reference).is_empty());
    old_relay
        .drain(tokio::time::Instant::now() + std::time::Duration::from_secs(2))
        .await;
    drop(old_relay);
    let chunk_left = rollback_conn.query_row(
        "SELECT count(*) FROM harness_runner_upload_chunk WHERE session_ref=?1 AND upload_id='unfinished'",
        [&reference],
        |r| r.get::<_, i64>(0),
    ).unwrap();
    assert_eq!(
        chunk_left, 1,
        "rollback startup did not preserve the pending chunk"
    );
    // The old sweep can complete all three cleanup components. Its admission must
    // still be unable to re-enable a writer for this session reference.
    rollback_conn
        .execute(
            "UPDATE harness_runner_cleanup SET compaction=0,shim=0,host=0 WHERE session_ref=?1",
            [&reference],
        )
        .unwrap();
    let activation = old
        .with_conn_fenced(|tx| store::retention_fence::activate(tx, &reference))
        .unwrap_err();
    assert!(
        activation
            .to_string()
            .contains("retired session erasure pending"),
        "{activation}"
    );
    drop(old_runner);
    drop(rollback_conn);
    drop(old);

    crate::tests::await_lease(&path, std::time::Duration::from_secs(5));
    let new = crate::removals::open(&descriptor).unwrap();
    assert_eq!(
        remaining(&Connection::open(path).unwrap(), &reference),
        vec![0; TABLES.len()]
    );
    drop(new);
}

async fn assert_fenced(runner: &Runner, conn: &Connection, binding: &Binding) {
    let read = runner
        .dispatch(binding, br#"{"method":"session.read","params":{}}"#)
        .await
        .unwrap_err();
    assert_eq!(read.code, errors::EXPIRED);
    let write = conn
        .execute(
            "INSERT INTO harness_runner_message_index VALUES (?1,'late',1,1)",
            [binding.session_ref().unwrap()],
        )
        .unwrap_err();
    assert!(
        write.to_string().contains("retired session writer"),
        "{write}"
    );
}
