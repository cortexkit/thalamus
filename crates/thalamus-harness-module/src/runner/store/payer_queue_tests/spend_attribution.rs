use super::*;
use crate::payer::report::kinds;
use serde_json::json;
use serde_json::Value;

impl Rig {
    fn spend_run(&self, run_id: &str, placement: Option<&str>, state: &str) {
        self.store
            .write("reference", |tx| {
                let mut run: crate::runner::RunRecord = serde_json::from_value(json!({
                    "run_id": run_id, "lineage": "line", "send_id": "", "state": state,
                }))
                .unwrap();
                run.budget_hold = placement.map(|admission_id| crate::routing::PlacedHold {
                    admission_id: admission_id.into(),
                    hold_id: format!("hold-{admission_id}"),
                    expires_at_ms: 10_000_000,
                    owner: None,
                    first_step: None,
                });
                tx.put_run_state(run_id, &run)
            })
            .unwrap();
    }

    fn spend_step(&self, run_id: &str, mid: &str, row: Value) {
        self.store
            .write("reference", |tx| {
                tx.count_step("line", 0, mid, run_id, &row.to_string())
            })
            .unwrap();
    }

    fn admissions(&self) -> std::collections::BTreeMap<String, Option<String>> {
        self.outbox()
            .into_iter()
            .map(|row| (row.attempt_id, row.admission_id))
            .collect()
    }
}

fn step(harness: &str, mid: &str, response: &str) -> Value {
    if harness == "pi" {
        let mut row = pi_row(response);
        row["id"] = json!(mid);
        row["message"]["stopReason"] = json!("stop");
        row
    } else {
        let mut row = opencode2_row(5, 6);
        row["id"] = json!(mid);
        row["type"] = json!("assistant");
        row["finish"] = json!("stop");
        row["time"] = json!({"created":10,"completed":20});
        row["model"] = json!({"providerID":"anthropic","id":"claude-opus-5-5"});
        row["provider_response_id"] = json!(response);
        row
    }
}

fn report(id: &str) -> Value {
    let mut report = primary(id, 1, "completed", Some(json!({"input":5,"output":6})));
    report["admission_id"] = json!("plugin-supplied");
    report["step_token"] = json!("not-a-claude-report");
    report
}

#[test]
fn payer_queued_reports_use_each_steps_own_admission_for_pi_and_opencode() {
    for harness in ["pi", "opencode2"] {
        let rig = rig();
        rig.session("reference", harness, "native");
        for (run, placement, id) in [
            ("run-a", Some("placement-a"), "early-a"),
            ("run-b", Some("placement-b"), "early-b"),
            ("run-c", None, "holdless"),
        ] {
            rig.spend_run(run, placement, "active");
            rig.report("reference", report(id));
            rig.spend_step(run, id, step(harness, id, &format!("msg_{id}")));
            rig.spend_run(run, placement, "interrupted");
        }
        let admissions = rig.admissions();
        assert_eq!(
            admissions["early-a"].as_deref(),
            Some("placement-a"),
            "{harness}"
        );
        assert_eq!(
            admissions["early-b"].as_deref(),
            Some("placement-b"),
            "{harness}"
        );
        assert_eq!(admissions["holdless"], None);
    }
}

#[test]
fn payer_pi_reversed_late_reports_keep_their_own_ended_runs_admission() {
    let rig = rig();
    rig.session("reference", "pi", "native");
    for (run, placement, id) in [("run-a", "placement-a", "a"), ("run-b", "placement-b", "b")] {
        rig.spend_run(run, Some(placement), "active");
        rig.spend_step(run, id, step("pi", id, &format!("msg_{id}")));
        rig.spend_run(run, Some(placement), "interrupted");
    }
    assert!(rig.outbox().is_empty());
    rig.report("reference", report("b"));
    rig.report("reference", report("a"));
    let admissions = rig.admissions();
    assert_eq!(admissions["a"].as_deref(), Some("placement-a"));
    assert_eq!(admissions["b"].as_deref(), Some("placement-b"));
}

#[test]
fn payer_opencode_late_refusal_uses_held_step_but_other_leftovers_do_not() {
    let rig = rig();
    rig.session("reference", "opencode2", "native");
    rig.spend_run("run-a", Some("placement-a"), "active");
    let mut errored = step("opencode2", "refusal", "msg_refusal");
    errored["finish"] = json!("error");
    rig.spend_step("run-a", "refusal", errored);
    rig.spend_step(
        "run-a",
        "ordinary",
        step("opencode2", "ordinary", "msg_ordinary"),
    );
    rig.spend_run("run-a", Some("placement-a"), "interrupted");

    let mut refusal = report("refusal");
    refusal["fallback"] = json!({"role":"refused","host_request_id":"stored-refusal"});
    rig.report("reference", refusal);
    rig.report("reference", report("ordinary"));
    assert_eq!(rig.queued("reference"), ["ordinary"]);
    rig.store
        .write("reference", |tx| tx.payer_flush(None))
        .unwrap();
    let admissions = rig.admissions();
    assert_eq!(admissions["refusal"].as_deref(), Some("placement-a"));
    assert_eq!(admissions["ordinary"], None);
}

#[test]
fn payer_rows_attribute_claude_gateway_attempts_but_never_plugin_run_ids() {
    let rig = rig();
    let reference = "0123456789abcdef0123456789abcdef";
    rig.session(reference, "claude-code", "native");
    let mut untrusted = report("plugin");
    untrusted["run_id"] = json!("forged-run");
    untrusted["turn_id"] = json!("forged-turn");
    rig.report(reference, untrusted);

    for (id, outcome) in [("refused", "failed"), ("stored", "completed")] {
        let report = primary(id, 1, outcome, Some(json!({"input":5,"output":6})));
        let Read::Billing(report) = Report::read(&report) else {
            panic!("expected a billing report")
        };
        rig.store
            .write(reference, |tx| {
                tx.take_billing(&report, 1000, Some("run_original"))
            })
            .unwrap();
    }
    let rows = rig.outbox();
    assert_eq!(rows.len(), 3);
    assert_eq!(
        (rows[0].run_id.as_deref(), rows[0].turn_id.as_deref()),
        (None, None)
    );
    assert_eq!(rows[1].request_kind, kinds::FAILED_BEFORE_ROW);
    assert_eq!(rows[2].request_kind, kinds::MAIN);
    for row in &rows[1..] {
        assert_eq!(row.run_id.as_deref(), Some("run_original"));
        assert_eq!(row.turn_id, rows[1].turn_id);
        assert_eq!(row.admission_id, None);
    }
    assert!(rows[1].turn_id.is_some());
}
