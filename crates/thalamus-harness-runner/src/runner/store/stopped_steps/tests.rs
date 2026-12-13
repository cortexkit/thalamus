use super::*;
use crate::bridge::shim_v4::{StepEnding, StepTiming};
use crate::payer::{
    report::{Read, Row},
    Payer,
};
use crate::StoreAssembly;
use serde_json::{json, Value};
use std::sync::Arc;

fn rig() -> (tempfile::TempDir, super::super::Store) {
    let dir = tempfile::tempdir().unwrap();
    let (db, _) = crate::tests::open(&dir.path().join("store.db"));
    let store = super::super::Store::open(db).unwrap();
    let (payer, high_water) =
        crate::payer::store::open(&crate::payer::store::path(dir.path())).unwrap();
    *store.payer.write().unwrap() = Some(Arc::new(Payer::with(
        payer,
        high_water,
        None,
        Box::new(|| 1_000),
        Default::default(),
    )));
    store
        .write("session", |tx| {
            tx.put_session(
                &json!({"harness":"claude-code", "session":"s",
        "host":{"native_id":"00000000-0000-4000-8000-000000000001"}}),
                1,
            )
        })
        .unwrap();
    (dir, store)
}

fn report(attempt: &str, request_id: Option<&str>, response_id: &str) -> Report {
    let Read::Billing(report) = Report::read(&json!({
        "kind":"billing","attempt_id":attempt,"request_kind":"primary","provider":"anthropic",
        "model":"unknown","credential_id":"example","outcome":"cut","status":200,
        "provider_request_id":request_id,"provider_response_id":response_id,
        "usage":{"input":13,"cache_write":7,"cache_write_5m":0,"cache_write_1h":7}
    })) else {
        panic!("cut report was refused")
    };
    *report
}

fn stopped(
    tx: &Tx<'_>,
    request_id: Option<&str>,
    response_id: &str,
    gateway: Option<crate::payer::report::Usage>,
) -> rusqlite::Result<()> {
    let row = json!({"role":"assistant","content":[{"type":"text","text":"abcdefgh"}]});
    let step = RecordedStep {
        lineage: "line",
        ordinal: 1,
        run_id: "run",
        mid: response_id,
        row: &row,
        facts: &EntryFacts {
            step: true,
            errored: true,
            assistant: true,
            reply_marker: true,
            host_request_id: request_id.map(str::to_owned),
            host_message_id: Some(response_id.into()),
            provider: "anthropic".into(),
            model: "unknown".into(),
            gateway_usage: gateway,
            step_timing: Some(StepTiming {
                started_at_ms: 10,
                finished_at_ms: 20,
                ending: StepEnding::Interrupted,
            }),
            ..EntryFacts::none()
        },
    };
    tx.count_step_facts(&step)?;
    let facts = tx.with_stopped_facts(step.mid, step.facts.clone())?;
    assert_eq!(
        crate::runner::step_events::step_key(
            "claude-code",
            &RecordedStep {
                facts: &facts,
                ..step
            },
            true
        )
        .unwrap(),
        request_id.unwrap_or(response_id)
    );
    Ok(())
}

fn outbox(store: &super::super::Store) -> Vec<Row> {
    store
        .read("session", |tx| tx.payer_outbox(10))
        .unwrap()
        .into_iter()
        .map(|(_, row)| row)
        .collect()
}

#[test]
fn stopped_usage_claude_cut_matches_the_immutable_payer_row_in_both_arrival_orders() {
    for (report_first, request_id) in [(true, Some("req_1")), (false, None)] {
        let (_dir, store) = rig();
        let report = report("attempt", request_id, "msg_1");
        if report_first {
            store
                .write("session", |tx| tx.take_billing(&report, 1_000, None))
                .unwrap();
            assert!(outbox(&store).is_empty());
        }
        store
            .write("session", |tx| {
                stopped(
                    tx,
                    request_id,
                    "msg_1",
                    (!report_first).then(|| report.total().unwrap()),
                )
            })
            .unwrap();
        if !report_first {
            assert!(outbox(&store).is_empty());
            store
                .write("session", |tx| tx.take_billing(&report, 1_001, None))
                .unwrap();
        }
        let rows = outbox(&store);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].request_kind, "main");
        assert_eq!(rows[0].step_ref.as_deref(), request_id.or(Some("msg_1")));
        let payer: Value = serde_json::from_str(rows[0].usage_json.as_deref().unwrap()).unwrap();
        assert_eq!(
            payer["usage"],
            json!({"input_tokens":13,"output_tokens":2,"cache_write_tokens":7})
        );
        assert_eq!(payer["estimated"], json!(["output_tokens"]));
        assert_eq!(
            (
                payer["cache_write_5m_tokens"].as_u64(),
                payer["cache_write_1h_tokens"].as_u64()
            ),
            (Some(0), Some(7))
        );
        let totals = store
            .read("session", |tx| tx.session_usage())
            .unwrap()
            .unwrap()
            .totals;
        assert_eq!(
            (totals.steps, totals.stopped_steps, totals.output_tokens),
            (0, Some(1), Some(2))
        );
        assert!(totals.consistent());
        let label = if report_first {
            "report-first"
        } else {
            "entry-first"
        };
        println!(
            "STOPPED_RECONCILIATION_SAMPLE {label} {}",
            json!({"payer_row":rows[0], "session_usage":totals})
        );
    }
}

#[test]
fn stopped_usage_claude_cut_without_a_native_entry_flushes_reported_usage_only() {
    let (_dir, store) = rig();
    let report = report("attempt", Some("req_1"), "msg_1");
    store
        .write("session", |tx| tx.take_billing(&report, 1_000, None))
        .unwrap();
    store
        .write("session", |tx| tx.payer_flush(Some(999)))
        .unwrap();
    assert!(outbox(&store).is_empty());
    // `payer_flush` takes the deadline cutoff, not the current time.
    store
        .write("session", |tx| tx.payer_flush(Some(1_000)))
        .unwrap();
    let rows = outbox(&store);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].request_kind, "failed_before_row");
    assert_eq!(rows[0].step_ref, None);
    let payer: Value = serde_json::from_str(rows[0].usage_json.as_deref().unwrap()).unwrap();
    assert_eq!(
        payer["usage"],
        json!({"input_tokens":13,"cache_write_tokens":7})
    );
    assert!(payer.get("estimated").is_none());
    println!(
        "STOPPED_RECONCILIATION_SAMPLE unmatched {}",
        json!({"payer_row":rows[0]})
    );
    assert!(store
        .read("session", |tx| tx.session_usage())
        .unwrap()
        .is_none());
}

#[test]
fn stopped_usage_persists_inputs_and_retains_only_a_hold_for_the_last_billable_stop() {
    use super::entries::{EntryInput, SourceCheckpoint};
    let (_dir, store) = rig();
    let before = json!({"id":"a", "type":"assistant", "time":{"created":1,"completed":2},
        "content":[{"type":"text","text":"abcd"}], "model":{"providerID":"test","id":"unknown"},
        "tokens":{"input":10,"output":1,"cache":{"read":20,"write":3}}});
    let prompt = json!({"id":"b","type":"user","time":{"created":3},"content":[{"type":"text","text":"abcdabcd"}]});
    let mut cut = before.clone();
    cut["id"] = json!("c");
    cut["error"] = json!({"type":"aborted"});
    cut["tokens"] = json!({});
    let mut no_reply = cut.clone();
    no_reply["id"] = json!("d");
    no_reply["content"] = json!([]);
    let append = |tx: &Tx<'_>, row: &Value, run_id: &str| {
        tx.append_entries(
            "line",
            &[EntryInput {
                mid: row["id"].as_str().unwrap(),
                raw: &row.to_string(),
                written_at: 4,
                role: row["type"].as_str().unwrap(),
                parent_mid: None,
                origin: "host",
                host_semantic_digest: "semantic",
                entry_digest: "content",
                run_id: Some(run_id),
                delivered_as: None,
                anchor_mid: None,
                tag_rendered: false,
            }],
            SourceCheckpoint::default(),
        )
    };
    let release = |tx: &Tx<'_>, hold: &str| {
        tx.owe_terminal_budget_release(
            "run",
            &json!({"lineage":"line",
        "budget_hold":{"hold_id":hold,"expires_at_ms":100,"admission_id":"admission"}}),
        )
    };
    store
        .write("session", |tx| {
            tx.put_session(
                &json!({"harness":"opencode2","session":"s","host":{"native_id":"s"}}),
                1,
            )?;
            tx.create_lineage("line")?;
            append(tx, &before, "earlier")?;
            append(tx, &prompt, "run")?;
            append(tx, &cut, "run")?;
            release(tx, "keep")?;
            Ok(())
        })
        .unwrap();
    assert!(store.next_budget_release().unwrap().is_none());
    let first = store
        .read("session", |tx| tx.run_facts("line", "run"))
        .unwrap()
        .unwrap()
        .usage;
    assert_eq!((first.steps, first.stopped_steps), (0, Some(1)));
    assert_eq!(
        (
            first.input_tokens,
            first.cached_input_tokens,
            first.output_tokens
        ),
        (Some(3), Some(33), Some(1))
    );
    assert!(first.consistent());
    let rebuilt = store
        .write("session", |tx| {
            tx.reproject_runs("line", ["run"])?;
            tx.run_facts("line", "run")
        })
        .unwrap()
        .unwrap()
        .usage;
    assert_eq!(rebuilt, first);
    store
        .write("session", |tx| {
            append(tx, &no_reply, "run")?;
            release(tx, "release")
        })
        .unwrap();
    assert_eq!(
        store.next_budget_release().unwrap().unwrap().hold_id,
        "release"
    );
}

/// A reply the provider refused part-way, whose stored entry already reports every counter,
/// is no stopped step: the transcript supplies its usage as for a completed step, so its
/// main billing row carries none of its own.
#[test]
fn a_refused_reply_whose_entry_reports_its_usage_records_no_stopped_step() {
    use super::entries::{EntryInput, SourceCheckpoint};
    let (_dir, store) = rig();
    let prompt = json!({"id":"b","type":"user","time":{"created":3},"content":[{"type":"text","text":"go"}]});
    let refused = json!({"id":"r", "type":"assistant", "time":{"created":4,"completed":5,"firstToken":4},
        "finish":"content-filter", "error":{"type":"provider.content-filter","message":"blocked"},
        "content":[{"type":"text","text":"I cannot answer the request."}],
        "model":{"providerID":"anthropic","id":"claude-opus-5-5"},
        "tokens":{"input":11,"output":17,"cache":{"read":5,"write":222}}});
    store
        .write("session", |tx| {
            tx.put_session(
                &json!({"harness":"opencode2","session":"s","host":{"native_id":"s"}}),
                1,
            )?;
            tx.create_lineage("line")?;
            for row in [&prompt, &refused] {
                tx.append_entries(
                    "line",
                    &[EntryInput {
                        mid: row["id"].as_str().unwrap(),
                        raw: &row.to_string(),
                        written_at: 6,
                        role: row["type"].as_str().unwrap(),
                        parent_mid: None,
                        origin: "host",
                        host_semantic_digest: "semantic",
                        entry_digest: "content",
                        run_id: Some("run"),
                        delivered_as: None,
                        anchor_mid: None,
                        tag_rendered: false,
                    }],
                    SourceCheckpoint::default(),
                )?;
            }
            Ok(())
        })
        .unwrap();
    let records: i64 = store
        .read("session", |tx| {
            tx.tx.query_row(
                "SELECT count(*) FROM harness_runner_stopped_step WHERE session_ref='session'",
                [],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert_eq!(
        records, 0,
        "the transcript supplies the refused reply's usage"
    );
}
