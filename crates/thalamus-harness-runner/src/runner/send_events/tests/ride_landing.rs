use super::*;
use crate::runner::{delivery::idle_start, request_rides::RequestCarrier};
use cortexkit_role_llm_runner::delivery_order::Mode;
use rusqlite::trace::{TraceEvent, TraceEventCodes};
use std::cell::Cell;

const SESSION: &str = "synthetic-session";
const RUN: &str = "synthetic-run";
const OLD_STEERS: &[&str] = &["zeta", "é", "a\0b", "alpha"];

#[derive(Clone, Copy, Default, Debug, Eq, PartialEq)]
struct Statements {
    steer_insert: usize,
    notice_send_read: usize,
}

thread_local! {
    static STATEMENTS: Cell<Statements> = Cell::new(Statements::default());
}

fn trace(event: TraceEvent<'_>) {
    if let TraceEvent::Profile(statement, _) = event {
        let sql = statement.sql();
        let mut count = STATEMENTS.get();
        if sql.starts_with("INSERT OR IGNORE INTO harness_runner_run_steer") {
            count.steer_insert += 1;
        }
        if sql.starts_with("SELECT json_extract(record,'$.sender')")
            || sql.starts_with("SELECT record FROM harness_runner_send WHERE")
        {
            count.notice_send_read += 1;
        }
        STATEMENTS.set(count);
    }
}

async fn land() -> (Fixture, Statements) {
    let f = fixture();
    let session: SessionRecord = serde_json::from_value(json!({
        "harness": "opencode2", "session": "s1", "lineage": "line", "lineage_no": 1,
        "owner": { "principal": owner().principal.unwrap() }, "key": "synthetic-key",
        "project_root": "/synthetic", "launch": {
            "session_ref": SESSION, "project_root": "/synthetic", "open_id": uuid::Uuid::nil()
        }, "baseline": Baseline::default(), "admission_send_id": "first", "last_activity": 1,
        "head": true
    }))
    .unwrap();
    let run: RunRecord = serde_json::from_value(json!({
        "run_id": RUN, "lineage": session.lineage, "send_id": "first", "state": "active",
        "steers": [OLD_STEERS[0], OLD_STEERS[1], OLD_STEERS[0], OLD_STEERS[2], OLD_STEERS[3]],
        "call_cursors": { "synthetic-cursor": 5 }
    }))
    .unwrap();
    let send: SendRecord = serde_json::from_value(json!({
        "send_id": "landing", "sender": "aft", "lineage": session.lineage, "fields": {},
        "run_id": RUN, "delivery_id": "delivery-landing", "delivery": "", "state": "accepted",
        "first": false, "accepted_at": 2, "prompt": "Synthetic ride text"
    }))
    .unwrap();
    let mut waiting = send.clone();
    let mut ordered = idle_start("aft".into());
    ordered.modes = vec![Mode::ToolResult];
    waiting.ordered = Some(ordered);
    waiting.run_id = "provisional".into();

    f.runner
        .store
        .write(SESSION, |tx| {
            tx.put_session(&session, 1)?;
            tx.put_run(RUN, &run)?;
            for id in OLD_STEERS {
                let mut past = send.clone();
                past.send_id = (*id).into();
                past.delivery_id = format!("delivery-{id}");
                past.delivered = Some(Delivered::new("step").with_ref("past-call"));
                past.delivery = "tool_result".into();
                tx.put_send(id, &past)?;
            }
            tx.put_send(&waiting.send_id, &waiting)
        })
        .unwrap();
    assert_eq!(
        f.runner
            .store
            .read(SESSION, |tx| tx.run_steers(RUN))
            .unwrap(),
        OLD_STEERS
    );

    f.store
        .with_conn_fenced(|tx| {
            // A missing historical projection is repaired by the run write; an old
            // gap in steer positions is numbered from zero on full replacement.
            tx.execute(
                "DELETE FROM harness_send_notice_position WHERE send_id='alpha'",
                [],
            )?;
            tx.execute("UPDATE harness_runner_run_steer SET seq=seq*2+10", [])?;
            Ok(())
        })
        .unwrap();
    flush(&f, &Capture::default()).await;
    let trace = |function| {
        f.store
            .with_conn_mut(|conn| conn.trace_v2(TraceEventCodes::SQLITE_TRACE_PROFILE, function))
            .unwrap();
    };
    STATEMENTS.set(Statements::default());
    trace(Some(self::trace));
    f.runner
        .land_request_rides_on(
            SESSION,
            None,
            Some(&RequestCarrier {
                mid: "assistant".into(),
                part: 0,
                call_key: "assistant/tool".into(),
                result: ("assistant".into(), 0),
            }),
        )
        .await
        .unwrap();
    trace(None);
    (f, STATEMENTS.get())
}

#[tokio::test]
async fn ride_landing_batches_steer_inserts_and_notice_send_reads() {
    let (_, statements) = land().await;
    assert_eq!(
        statements,
        Statements {
            steer_insert: 1,
            notice_send_read: OLD_STEERS.len() + 1,
        }
    );
}

#[tokio::test]
async fn ride_landing_preserves_rows_and_repairs_a_missing_notice_before_publishing() {
    let (f, _) = land().await;
    let bus = Capture::default();
    let rows = pending(&f);
    assert_eq!(rows.len(), 2);
    for (notice, (send_id, seq)) in rows.iter().zip([("alpha", 6), ("landing", 7)]) {
        assert_eq!(
            notice.body,
            json!({
                "v": 1, "session_ref": SESSION, "send_id": send_id, "seq": seq, "state": "active"
            })
            .to_string()
        );
    }
    assert_eq!(
        f.runner
            .store
            .read(SESSION, |tx| tx.run_steers(RUN))
            .unwrap(),
        OLD_STEERS
            .iter()
            .copied()
            .chain(["landing"])
            .collect::<Vec<_>>()
    );
    let events = f.runner.store.events_after(SESSION, None, 10).unwrap();
    assert_eq!(events.len(), 2);
    flush(&f, &bus).await;
    let published = bus.0.lock().unwrap();
    assert_eq!(*published, rows);

    // Hash raw row values and the ordered bus frames so writer implementations
    // can be compared on identical synthetic input.
    let snapshot = f.store.with_read(|conn| {
        let mut hash = Sha256::new();
        for sql in [
            "SELECT json_array(session_ref,record,updated_at) FROM harness_runner_session",
            "SELECT json_array(session,generation,retired) FROM runner_retention",
            "SELECT json_array(digest,json) FROM harness_runner_session_part ORDER BY digest",
            "SELECT json_array(session_ref,send_id,seq,record) FROM harness_runner_send ORDER BY seq",
            "SELECT json_array(session_ref,run_id,seq,record,summary) FROM harness_runner_run ORDER BY seq",
            "SELECT json_array(session_ref,run_id,seq,send_id) FROM harness_runner_run_steer ORDER BY seq",
            "SELECT json_array(session_ref,run_id,cursor,offset) FROM harness_runner_call_cursor ORDER BY cursor",
            "SELECT json_array(session_ref,wal_seq,sub_index,event) FROM harness_runner_event ORDER BY wal_seq,sub_index",
            "SELECT json_array(session_ref,send_id,projection) FROM harness_send_notice_position ORDER BY send_id",
            "SELECT json_array(session_ref,seq) FROM harness_send_notice_sequence",
            "SELECT json_array(seq,event_name,event_id,body,published) FROM harness_fact_outbox ORDER BY seq",
            "SELECT json_array(event_name,pending,dropped) FROM harness_fact_metrics ORDER BY event_name",
        ] {
            hash.update(sql);
            let mut query = conn.prepare(sql)?;
            for row in query.query_map([], |row| row.get::<_, String>(0))? {
                hash.update(row?);
                hash.update(b"\n");
            }
        }
        for notice in published.iter() {
            hash.update(encode(&(&notice.event_name, &notice.event_key, &notice.body, notice.headers()))?);
        }
        Ok(format!("{:x}", hash.finalize()))
    }).unwrap();
    println!("ride landing store and publication snapshot: {snapshot}");
}
