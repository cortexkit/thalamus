use super::*;
use crate::runner::{delivery::idle_start, request_rides::RequestCarrier};
use cortexkit_role_llm_runner::delivery_order::Mode;
use rusqlite::trace::{TraceEvent, TraceEventCodes};
use std::cell::Cell;
use thalamus_harness::{
    contract::{DeliveryClass, DeliveryOrigin, SessionId},
    ledger::{DeliveryCaller, DeliveryRequest},
};

const SESSION: &str = "synthetic-session";
const RUN: &str = "synthetic-run";
const SENDER: &str = "aft:";
const OLD_STEERS: &[&str] = &["zeta", "é", "a\0b", "alpha"];

#[derive(Clone, Copy, Default, Debug, Eq, PartialEq)]
struct Statements {
    steer_insert: usize,
    notice_send_read: usize,
    run_write: usize,
    call_rewrites: usize,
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
        if sql.starts_with("INSERT INTO harness_runner_run(session_ref") {
            count.run_write += 1;
        }
        if sql.starts_with("DELETE FROM harness_runner_call WHERE") {
            count.call_rewrites += 1;
        }
        STATEMENTS.set(count);
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Case {
    Plain,
    ManySteers,
    MissingPosition,
    MissingOnBothSides,
    BaselineChange,
    ReceiptAdmission,
    RunChange,
    ReceiptChange,
    MismatchedRun,
    MismatchedWithQuestion,
    OpenQuestion,
}

fn admit_receipt(f: &Fixture) {
    let request = DeliveryRequest {
        delivery_id: DeliveryId("delivery-alpha".into()),
        session: SessionId("s1".into()),
        class: DeliveryClass::Steer,
        origin: DeliveryOrigin::SystemNotice,
        text: "Earlier steer".into(),
        text_sha256: None,
        template: None,
        caller: DeliveryCaller::Core,
        hold_limit: None,
        model: None,
    };
    f.store
        .with_conn_fenced(|tx| {
            assert!(
                f.ledger
                    .lock()
                    .unwrap()
                    .accept_in_transaction(tx, request, Timestamp(1))
                    .unwrap()
                    .created
            );
            Ok(())
        })
        .unwrap();
}

async fn land(case: Case) -> (Fixture, Statements) {
    let f = fixture();
    let mut session: SessionRecord = serde_json::from_value(json!({
        "harness": "opencode2", "session": "s1", "lineage": "line", "lineage_no": 1,
        "owner": { "principal": owner().principal.unwrap() }, "key": "synthetic-key",
        "project_root": "/synthetic", "launch": {
            "session_ref": SESSION, "project_root": "/synthetic", "open_id": uuid::Uuid::nil()
        }, "baseline": Baseline::default(), "admission_send_id": "first", "last_activity": 1,
        "head": true
    }))
    .unwrap();
    let mut prior = match case {
        Case::Plain => Vec::new(),
        Case::ManySteers => (0..256).map(|i| format!("earlier-{i:03}")).collect(),
        _ => OLD_STEERS
            .iter()
            .map(|id| (*id).into())
            .collect::<Vec<String>>(),
    };
    let mut run: RunRecord = serde_json::from_value(json!({
        "run_id": RUN, "lineage": session.lineage, "send_id": "first",
        "state": if matches!(case, Case::RunChange | Case::MismatchedRun | Case::MismatchedWithQuestion) { "pending" } else { "active" },
        "steers": prior, "calls": if case == Case::ManySteers { vec![
            cortexkit_role_llm_runner::tool_calls::RunToolCall::new("read", "read", json!({"path":"synthetic"}), "completed", 2)
        ] } else { Vec::new() },
        "call_cursors": { "synthetic-cursor": 5 }
    }))
    .unwrap();
    if case == Case::OpenQuestion {
        run.calls = (0..1500)
            .map(|i| {
                cortexkit_role_llm_runner::tool_calls::RunToolCall::new(
                    format!("read-{i}"),
                    "read",
                    json!({"path":"synthetic"}),
                    "completed",
                    2,
                )
            })
            .collect();
    }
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
    if matches!(case, Case::MissingPosition | Case::MissingOnBothSides) {
        run.steers.insert(2, prior[0].clone());
    }
    if case == Case::ReceiptChange {
        admit_receipt(&f);
    }

    f.runner
        .store
        .write(SESSION, |tx| {
            tx.put_session(&session, 1)?;
            if case != Case::Plain {
                tx.put_run(RUN, &run)?;
            }
            for id in &prior {
                let mut past = send.clone();
                past.send_id = id.clone();
                past.delivery_id = format!("delivery-{id}");
                past.delivered = Some(Delivered::new("step").with_ref("past-call"));
                past.delivery = "tool_result".into();
                past.first = case == Case::BaselineChange && id == "alpha";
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
        prior
    );

    f.store
        .with_conn_fenced(|tx| {
            if matches!(case, Case::MissingPosition | Case::MissingOnBothSides) {
                tx.execute(
                    "DELETE FROM harness_send_notice_position WHERE send_id='alpha'",
                    [],
                )?;
                tx.execute("UPDATE harness_runner_run_steer SET seq=seq*2+10", [])?;
            }
            if case == Case::MissingOnBothSides {
                tx.execute(
                    "DELETE FROM harness_send_notice_position WHERE send_id='zeta'",
                    [],
                )?;
            }
            if matches!(case, Case::MismatchedRun | Case::MismatchedWithQuestion) {
                tx.execute(
                    "UPDATE harness_runner_run SET record=json_set(record,'$.state','active')",
                    [],
                )?;
            }
            if matches!(case, Case::OpenQuestion | Case::MismatchedWithQuestion) {
                tx.execute(
                    "UPDATE harness_runner_run SET summary=json_set(summary,'$.open_account_questions',json(?1))",
                    [json!({"ask":{"module":"router","repeat_after_ms":123}}).to_string()],
                )?;
            }
            Ok(())
        })
        .unwrap();
    let publisher = crate::fact_events::Publisher::open(f.store.clone(), "send_state.aft").unwrap();
    while publisher.flush_batch(&Capture::default()).await {}
    if case == Case::BaselineChange {
        session.baseline.accepted_generation = 2;
        f.runner
            .store
            .write(SESSION, |tx| tx.put_session(&session, 2))
            .unwrap();
    }
    if case == Case::ReceiptAdmission {
        admit_receipt(&f);
    }
    assert!(pending(&f).is_empty());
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
    let statements = STATEMENTS.get();
    if case == Case::RunChange {
        let mut run: RunRecord = f
            .runner
            .store
            .read(SESSION, |tx| tx.run(RUN))
            .unwrap()
            .unwrap();
        run.state = "active".into();
        f.runner
            .store
            .write(SESSION, |tx| tx.put_run(RUN, &run))
            .unwrap();
    }
    if case == Case::ReceiptChange {
        f.ledger
            .lock()
            .unwrap()
            .transition(
                &DeliveryId("delivery-alpha".into()),
                ReceiptState::HandedToHost,
                Timestamp(2),
            )
            .unwrap();
    }
    if case != Case::Plain {
        prior.push("landing".into());
    }
    assert_eq!(
        f.runner
            .store
            .read(SESSION, |tx| tx.run_steers(RUN))
            .unwrap(),
        prior
    );
    (f, statements)
}

#[tokio::test]
async fn ride_landing_reprojects_only_the_landing_and_the_missing_position() {
    let (_, statements) = land(Case::MissingPosition).await;
    assert_eq!(
        statements,
        Statements {
            steer_insert: 1,
            notice_send_read: 2,
            run_write: 0,
            call_rewrites: 0,
        }
    );
}

#[tokio::test]
async fn ride_landing_keeps_open_account_questions_without_rewriting_past_calls() {
    let (f, statements) = land(Case::OpenQuestion).await;
    assert_eq!(statements.call_rewrites, 0, "{statements:?}");
    assert_eq!(statements.run_write, 0);
    assert_eq!(statements.steer_insert, 1);
    let summary: Value = f
        .runner
        .store
        .read(SESSION, |tx| tx.run_summary(RUN))
        .unwrap()
        .unwrap();
    assert_eq!(
        summary["open_account_questions"],
        json!({"ask":{"module":"router","repeat_after_ms":123}})
    );
}

#[tokio::test]
async fn ride_landing_still_repairs_a_stale_state_beside_an_open_question() {
    let (f, statements) = land(Case::MismatchedWithQuestion).await;
    assert_eq!(statements.run_write, 1);
    let summary: Value = f
        .runner
        .store
        .read(SESSION, |tx| tx.run_summary(RUN))
        .unwrap()
        .unwrap();
    assert_eq!(summary["state"], "active");
    assert_eq!(
        summary["open_account_questions"],
        json!({"ask":{"module":"router","repeat_after_ms":123}})
    );
}

async fn assert_snapshot(case: Case, expected: &[(&str, u64, &str)], base: (&str, &str)) {
    let (f, _) = land(case).await;
    let bus = Capture::default();
    let rows = pending(&f);
    assert_eq!(rows.len(), expected.len());
    for (notice, (send_id, seq, state)) in rows.iter().zip(expected) {
        assert_eq!(
            notice.body,
            json!({
                "v": 1, "session_ref": SESSION, "send_id": send_id, "seq": seq, "state": state
            })
            .to_string()
        );
    }
    let events = f.runner.store.events_after(SESSION, None, 10).unwrap();
    assert_eq!(events.len(), 2);
    flush(&f, &bus).await;
    let published = bus.0.lock().unwrap();
    assert_eq!(*published, rows);

    // Keep the raw event/outbox bytes and cursor positions. Compare steer membership
    // in order, not the physical positions a full replacement used to renumber.
    let snapshot = f.store.with_read(|conn| {
        let mut hash = Sha256::new();
        for sql in [
            "SELECT json_array(session_ref,record,updated_at) FROM harness_runner_session",
            "SELECT json_array(session,generation,retired) FROM runner_retention",
            "SELECT json_array(digest,json) FROM harness_runner_session_part ORDER BY digest",
            "SELECT json_array(session_ref,send_id,seq,record) FROM harness_runner_send ORDER BY seq",
            "SELECT json_array(session_ref,run_id,seq,record,summary) FROM harness_runner_run ORDER BY seq",
            "SELECT json_array(session_ref,run_id,send_id) FROM harness_runner_run_steer ORDER BY seq",
            "SELECT json_array(session_ref,run_id,slot,record) FROM harness_runner_call ORDER BY slot",
            "SELECT json_array(session_ref,run_id,cursor,offset) FROM harness_runner_call_cursor ORDER BY cursor",
            "SELECT json_array(session_ref,wal_seq,sub_index,event) FROM harness_runner_event ORDER BY wal_seq,sub_index",
            "SELECT json_array(session_ref,send_id,projection) FROM harness_send_notice_position ORDER BY send_id",
            "SELECT json_array(session_ref,seq) FROM harness_send_notice_sequence",
            "SELECT json_array(seq,event_name,event_id,body,published) FROM harness_fact_outbox ORDER BY seq",
            "SELECT json_array(event_name,pending,dropped) FROM harness_fact_metrics ORDER BY event_name",
        ] {
            hash.update(sql);
            let without_sender = sql.replace(
                "event_id",
                &format!("replace(event_id,'{SENDER}{SESSION}:','{SESSION}:')"),
            );
            let mut query = conn.prepare(&without_sender)?;
            for row in query.query_map([], |row| row.get::<_, String>(0))? {
                hash.update(row?);
                hash.update(b"\n");
            }
        }
        Ok(format!("{:x}", hash.finalize()))
    }).unwrap();
    let mut frames = Sha256::new();
    for notice in published.iter() {
        let id = notice.event_key.strip_prefix(SENDER).unwrap();
        assert!(id.starts_with(SESSION));
        let notice = Notice {
            event_key: id.to_owned(),
            ..notice.clone()
        };
        frames.update(
            encode(&(
                &notice.event_name,
                &notice.event_key,
                &notice.body,
                notice.headers(),
            ))
            .unwrap(),
        );
    }
    let frames = format!("{:x}", frames.finalize());
    assert_eq!(
        (snapshot.as_str(), frames.as_str()),
        base,
        "raw rows and ordered bus frames"
    );
}

// The hashes are older than the sender in a notice's id (llm-runner contract 0.10.92), so the
// sender is checked apart and left out of them. The bus hashes were recorded with the full run
// rewrite, using the same fixtures. The row hashes were recorded again when a landing stopped
// naming its call as the receipt's message.
#[tokio::test]
async fn ride_landing_preserves_plain_landing_bytes() {
    assert_snapshot(
        Case::Plain,
        &[("landing", 2, "finished")],
        (
            "4aadc6f4a54e892f783eb7f60e42862ca18572da6f6fe09fb9e06f4bae8a0fb3",
            "9f613cce78b8a295e4842b90fa6a235a2d8d7d76b0acf35d29ea37a1470818d0",
        ),
    )
    .await;
}

#[tokio::test]
async fn ride_landing_preserves_bytes_with_many_earlier_steers() {
    assert_snapshot(
        Case::ManySteers,
        &[("landing", 258, "active")],
        (
            "ec076538d901de8b3f1430f0041b8fb6942fb02fbee75c1cc475ad178260db64",
            "fc46de1beebf37c0d66aa8a7b44b966277ced33504ca35d1c615ff8a7c7c8efe",
        ),
    )
    .await;
}

#[tokio::test]
async fn ride_landing_preserves_rows_and_repairs_a_missing_notice_before_publishing() {
    assert_snapshot(
        Case::MissingPosition,
        &[("alpha", 6, "active"), ("landing", 7, "active")],
        (
            "3c1ca4ee39d1a2c0f8195e7811b257fe48bcd32b4fdccfc234ca3b2fc422898f",
            "bb277ef7c8f4051eac27fd42dd31cfc095edc7b89b63cb9d467bcca01dd10dd7",
        ),
    )
    .await;
}

#[tokio::test]
async fn ride_landing_sorts_multiple_repairs_with_the_landing() {
    assert_snapshot(
        Case::MissingOnBothSides,
        &[
            ("alpha", 6, "active"),
            ("landing", 7, "active"),
            ("zeta", 8, "active"),
        ],
        (
            "d28a7309005f82f1613f3603693f901c55b5bd7396954389b4cea847229215a8",
            "5379d80f223067b1368d6ce5f01a59799c9b92bf8fc05b6822a54ee3d32d172f",
        ),
    )
    .await;
}

#[tokio::test]
async fn ride_landing_repairs_a_present_position_after_a_baseline_change() {
    assert_snapshot(
        Case::BaselineChange,
        &[("alpha", 6, "active"), ("landing", 7, "active")],
        (
            "7f43c816315332c38404925dec62adf9030f4a821311b67f2886dec99b6ae4ba",
            "bb277ef7c8f4051eac27fd42dd31cfc095edc7b89b63cb9d467bcca01dd10dd7",
        ),
    )
    .await;
}

#[tokio::test]
async fn ride_landing_repairs_a_present_position_after_receipt_admission() {
    assert_snapshot(
        Case::ReceiptAdmission,
        &[("alpha", 6, "active"), ("landing", 7, "active")],
        (
            "7a38854444248f32481e0483de1fe02392b9864a2635a9f40af20eaa1e329f0b",
            "bb277ef7c8f4051eac27fd42dd31cfc095edc7b89b63cb9d467bcca01dd10dd7",
        ),
    )
    .await;
}

#[tokio::test]
async fn ride_landing_preserves_run_state_change_bytes() {
    assert_snapshot(
        Case::RunChange,
        &[
            ("landing", 6, "pending"),
            ("a\0b", 7, "active"),
            ("alpha", 8, "active"),
            ("landing", 9, "active"),
            ("zeta", 10, "active"),
            ("é", 11, "active"),
        ],
        (
            "154fa1072fcdd682e30b52a6898822775644efa250d3af844eca26381fa2a186",
            "d198d5325e4f1fd4be03f6a8068c9ba900e7031b5a1c6c53612241b9280618af",
        ),
    )
    .await;
}

#[tokio::test]
async fn ride_landing_preserves_receipt_change_bytes() {
    assert_snapshot(
        Case::ReceiptChange,
        &[("landing", 6, "active"), ("alpha", 7, "active")],
        (
            "bf5de3af2f95028086bff4b6c5d91bbe0737a20a0fa61898edb052055a2209a1",
            "731fdafd0860ab5eedfc669447422613cc0ecf473c747c6a591d1638cb17b726",
        ),
    )
    .await;
}

#[tokio::test]
async fn ride_landing_reprojects_a_run_with_a_mismatched_summary() {
    assert_snapshot(
        Case::MismatchedRun,
        &[
            ("a\0b", 6, "active"),
            ("alpha", 7, "active"),
            ("landing", 8, "active"),
            ("zeta", 9, "active"),
            ("é", 10, "active"),
        ],
        (
            "c9e41362ff1c5ff7da0932a305c660bb801c076faa60769bb9c71d5ebe8747b4",
            "3d0a9a879e973ddc87815e0672001ad6f435d9bc6f1ddae3edeaa53df28d810d",
        ),
    )
    .await;
}
