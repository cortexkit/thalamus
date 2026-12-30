use super::*;
use crate::runner::{stand_in, test_turn_notices};
use rusqlite::{types::ValueRef, Connection};
use thalamus_harness::{
    contract::HarnessIdentity,
    session_events::{Harness, SessionRef},
};

pub(super) fn rows(conn: &Connection, sql: &str) -> rusqlite::Result<Vec<Value>> {
    let mut statement = conn.prepare(sql)?;
    let names: Vec<_> = statement.column_names().map(str::to_owned).collect();
    let rows = statement.query_map([], |row| {
        let mut object = serde_json::Map::new();
        for (index, name) in names.iter().enumerate() {
            let value = match row.get_ref(index)? {
                ValueRef::Null => Value::Null,
                ValueRef::Integer(value) => json!(value),
                ValueRef::Text(value) => json!(std::str::from_utf8(value).unwrap()),
                other => panic!("unexpected SQLite type for {name}: {other:?}"),
            };
            object.insert(name.clone(), value);
        }
        Ok(Value::Object(object))
    })?;
    rows.collect()
}

#[tokio::test]
async fn payer_runs_sample_records_head_and_worker_rows_with_their_turn_events() {
    let f = stand_in::fixture();
    let owner = stand_in::owner();
    f.call(
        &owner,
        "session.send",
        json!({"prompt":"synthetic", "send_id":"sample"}),
    )
    .await
    .unwrap();
    let base = f
        .runner
        .session(&owner.session_ref().unwrap())
        .unwrap()
        .unwrap();
    let rig = rig();
    let mut turns = Vec::new();

    for (role, harness, event_harness, identity, native) in [
        (
            "head",
            "pi",
            Harness::Pi,
            HarnessIdentity::Pi,
            "sample-head",
        ),
        (
            "worker",
            "opencode2",
            Harness::Opencode2,
            HarnessIdentity::Opencode2,
            "ses_sample_worker",
        ),
    ] {
        let mut session = base.clone();
        session.head_scope = role == "head";
        session.session = format!("sample-{role}");
        session.harness = harness.into();
        let host = session.host.as_mut().unwrap();
        host.host.harness = identity;
        host.native_id.0 = native.into();
        let reference = SessionRef::of(crate::MODULE_ID, event_harness, &session.session);
        let reference = reference.as_str();
        let run = format!("run_sample_{role}");
        let mid = format!("entry_sample_{role}");
        let attempt = format!("sample-{role}-attempt");
        let response = format!("msg_{attempt}");
        let mut report = primary(
            &attempt,
            if session.head_scope { 1 } else { 2 },
            "completed",
            Some(json!({
                "input": 128, "output": 256, "cache_read": 65536, "cache_write": 24576,
                "cache_write_5m": 8192, "cache_write_1h": 16384,
            })),
        );
        report["provider_response_id"] = json!(response);
        rig.store
            .write(reference, |tx| tx.put_session(&session, 1_000))
            .unwrap();

        let row = if session.head_scope {
            let mut row = pi_row(&response);
            row["id"] = json!(mid);
            row["message"]["stopReason"] = json!("stop");
            row["message"]["usage"] =
                json!({"input":128,"output":256,"cacheRead":65536,"cacheWrite":24576});
            row
        } else {
            rig.report(
                reference,
                primary(
                    "sample-worker-first-send",
                    1,
                    "failed",
                    Some(json!({"input":96,"output":16,"cache_read":8192,"cache_write":0})),
                ),
            );
            rig.report(reference, report.clone());
            let mut row = opencode2_row(128, 256);
            row["tokens"]["cache"] = json!({"read":65536,"write":24576});
            row["id"] = json!(mid);
            row["type"] = json!("assistant");
            row["finish"] = json!("stop");
            row["time"] = json!({"created":10,"completed":20});
            row["model"] = json!({"providerID":"anthropic","id":"claude-opus-5-5"});
            row["provider_response_id"] = json!(response);
            row
        };
        rig.store
            .write(reference, |tx| {
                tx.count_step(&session.lineage, 0, &mid, &run, &row.to_string())
            })
            .unwrap();
        if session.head_scope {
            // Pi's report arrived after the reply, with no spend hold to resolve the run.
            rig.report(reference, report);
        }

        let events = test_turn_notices(
            &session,
            &[
                json!({"event":"run_started", "run_id":run}),
                json!({"event":"run_ended", "run_id":run, "state":"completed"}),
            ],
            1,
            1_000,
        );
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].event_name, "turn_started");
        assert_eq!(events[1].event_name, "turn_ended");
        let event_bodies: Vec<Value> = events
            .iter()
            .map(|event| serde_json::from_str(&event.body).unwrap())
            .collect();
        assert_eq!(event_bodies[0]["session_ref"], reference);
        assert_eq!(event_bodies[0]["turn_id"], event_bodies[1]["turn_id"]);
        let headers: Vec<_> = events.iter().map(|event| event.headers()).collect();
        assert!(headers.iter().all(|headers| headers["run_id"] == run));
        turns.push(json!({"role":role, "run_id":run, "events":event_bodies, "headers":headers}));
    }

    assert_eq!(rig.store.payer_drain(&rig.payer).unwrap(), 3);
    let (sessions, mut records) = rig
        .payer_db
        .with_read(|conn| {
            Ok((
                rows(conn, "SELECT * FROM payer_session ORDER BY session")?,
                rows(conn, "SELECT * FROM payer_record ORDER BY seq")?,
            ))
        })
        .unwrap();
    for (index, count) in [(0, 1), (1, 2)] {
        for row in &records[index..index + count] {
            assert_eq!(
                row["run_id"], turns[index]["run_id"],
                "attempt {}",
                row["attempt_id"]
            );
            assert_eq!(row["turn_id"], turns[index]["events"][0]["turn_id"]);
            if row["request_kind"] == "main" {
                let usage: Value =
                    serde_json::from_str(row["usage_json"].as_str().unwrap()).unwrap();
                assert_eq!(
                    usage,
                    json!({"cache_write_5m_tokens":8192,"cache_write_1h_tokens":16384})
                );
            }
        }
    }
    for column in super::paid_credits_sample::LATER_COLUMNS {
        for row in &mut records {
            let value = row.as_object_mut().unwrap().remove(column);
            assert_eq!(value, Some(Value::Null), "{column}");
        }
    }
    let sample = json!({"payer_session":sessions, "payer_record":records, "turns":turns});
    let bytes = serde_json::to_string_pretty(&sample).unwrap() + "\n";
    if let Some(output) = std::env::var_os("THALAMUS_PAYER_RUNS_SAMPLE") {
        std::fs::write(output, bytes).unwrap();
    } else {
        assert_eq!(
            bytes,
            include_str!("../../../../test-vectors/payer-runs-v1.1/payer-turns.json")
        );
    }
}
