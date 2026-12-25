use super::*;
use rusqlite::trace::{TraceEvent, TraceEventCodes};
use rusqlite::{Connection, Transaction};
use std::cell::Cell;

fn previous_store() -> Connection {
    let db = Connection::open_in_memory().unwrap();
    for (name, chain) in crate::store_schema::CHAINS {
        if name != "thalamus_idle_checks" {
            for migration in chain {
                db.execute_batch(migration.statements).unwrap();
            }
        }
    }
    db
}

fn upgrade(db: &Connection) {
    let (_, chain) = crate::store_schema::CHAINS
        .into_iter()
        .find(|(name, _)| *name == "thalamus_idle_checks")
        .unwrap();
    for migration in chain {
        db.execute_batch(migration.statements).unwrap();
    }
}

fn settle_rows(tx: &Transaction<'_>, range: std::ops::Range<i64>) -> rusqlite::Result<()> {
    for i in range {
        tx.execute(
            "INSERT INTO harness_runner_run(session_ref,run_id,seq,record,summary)
             VALUES ('s',?1,?1,'{}','{\"state\":\"completed\"}')",
            [i],
        )?;
        let delivery = match i % 4 {
            0 => json!({"as":"turn","ref":"run"}),
            1 => json!({"as":"step","ref":"mid","call_key":"call"}),
            2 => json!({"as":"not_sent"}),
            _ => json!({"as":"unknown"}),
        };
        let record = json!({"state":"accepted","delivered":delivery});
        tx.execute(
            "INSERT INTO harness_runner_send VALUES ('s',?1,?1,?2)",
            params![i, record.to_string()],
        )?;
        tx.execute(
            "INSERT INTO harness_runner_call VALUES ('s',?1,0,'mid',0,'id','succeeded','{}')",
            [i],
        )?;
    }
    Ok(())
}

#[test]
fn idle_check_cost_skips_settled_history() {
    thread_local! { static STEPS: Cell<i32> = const { Cell::new(0) }; }
    fn count(event: TraceEvent<'_>) {
        if let TraceEvent::Profile(stmt, _) = event {
            STEPS.set(STEPS.get() + stmt.get_status(rusqlite::StatementStatus::VmStep));
        }
    }
    let mut db = previous_store();
    upgrade(&db);
    db.trace_v2(TraceEventCodes::SQLITE_TRACE_PROFILE, Some(count))
        .unwrap();
    let tx = db.transaction().unwrap();
    let cost = |range| {
        settle_rows(&tx, range).unwrap();
        // SQLite counts instructions over a statement's lifetime, including cache hits.
        tx.flush_prepared_statement_cache();
        let reader = Tx::detached(&tx, "s");
        STEPS.set(0);
        assert!(reader.runs_settled().unwrap());
        let runs = STEPS.replace(0);
        assert!(!reader.has_unsettled_sends().unwrap());
        let sends = STEPS.replace(0);
        assert!(reader.pending_call_mids().unwrap().is_empty());
        [runs, sends, STEPS.get()]
    };
    let short = cost(0..4);
    let long = cost(4..4_000);
    eprintln!("Idle checks [runs, sends, calls]: 4 rows {short:?}, 4000 rows {long:?}");
    assert!(short.into_iter().all(|steps| steps > 0));
    assert_eq!(long, short);
}

#[test]
fn idle_checks_keep_old_lineages_unknown_states_and_bad_receipts_visible() -> rusqlite::Result<()> {
    let mut db = previous_store();
    db.execute_batch(r#"
        INSERT INTO harness_runner_run(session_ref,run_id,seq,record,summary)
          VALUES ('s','r',1,'{}','{"state":"active","lineage":"older"}');
        INSERT INTO harness_runner_send VALUES ('s','send',1,'{"state":"accepted","lineage":"older"}');
        INSERT INTO harness_runner_call VALUES ('s','r',0,'wait',0,'p','pending','{}'),
          ('s','r',1,'uncertain',0,'u','indeterminate','{}');"#)?;
    upgrade(&db);
    let tx = db.transaction()?;
    let reader = Tx::detached(&tx, "s");
    assert!(!reader.runs_settled()?);
    assert!(reader.has_unsettled_sends()?);
    assert_eq!(reader.pending_call_mids()?, ["wait"]);
    for (summary, settled) in [
        (None, false),
        (Some("{}"), false),
        (Some(r#"{"state":"paused"}"#), false),
        (Some(r#"{"state":"error","held_calls":["key"]}"#), false),
        (Some(r#"{"state":"error","held_calls":[]}"#), true),
    ] {
        tx.execute("UPDATE harness_runner_run SET summary=?1", [summary])?;
        assert_eq!(reader.runs_settled()?, settled, "{summary:?}");
    }
    for (receipt, blocked) in [
        (json!({"as":"pending"}), true),
        (json!({"as":"future"}), true),
        (json!({"as":"turn","ref":"r"}), false),
        (json!({"as":"step","ref":"m","call_key":"c"}), false),
        (json!({"as":"unknown"}), false),
        (json!({"as":"not_sent"}), false),
        (json!("{\"as\":\"turn\"}"), true),
        (Value::Null, true),
    ] {
        let record = json!({"lineage":"older","state":"accepted","delivered":receipt});
        tx.execute(
            "UPDATE harness_runner_send SET record=?1",
            [record.to_string()],
        )?;
        assert_eq!(reader.has_unsettled_sends()?, blocked, "{receipt}");
        let excluded = BTreeSet::from(["send"]);
        assert!(!reader.has_unsettled_sends_except(&excluded)?);
        tx.execute(
            "UPDATE harness_runner_send SET record=json_set(record,'$.reconcile_deadline_ms',1)",
            [],
        )?;
        assert!(reader.has_unsettled_sends_except(&excluded)?);
    }
    for malformed in [
        r#"{"as":"step","ref":5}"#,
        r#"{"as":"turn","call_key":{}}"#,
        r#"{"as":"turn","as":"pending"}"#,
        r#"{"as":"turn","call_carrier":false}"#,
    ] {
        let record = format!(r#"{{"state":"accepted","delivered":{malformed}}}"#);
        tx.execute("UPDATE harness_runner_send SET record=?1", [record])?;
        assert!(reader.has_unsettled_sends().is_err(), "{malformed}");
    }
    Ok(())
}
