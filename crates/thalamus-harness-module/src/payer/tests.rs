//! The payer store's own rules: the report's reading, the `usage_json` shape, the
//! matching decisions, the incarnation a restore rewrites, and deletion against
//! Astrocyte's watermark. See the payer store section of `docs/data-model.md`.
use crate::payer::matching::{self, Decision, End, Queued, RowCounts};
use crate::payer::report::{self, kinds, Read, Report, Row};
use crate::payer::Known;
use crate::payer::*;
use crate::sqlite_integer::{read_optional_u64, read_u64};
use cortexkit_store::SqliteStore;
use serde_json::json;
use serde_json::Value;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use thalamus_high_water::HighWater;

fn read(value: Value) -> Report {
    match Report::read(&value) {
        Read::Billing(report) => *report,
        other => panic!("not a billing report: {other:?}"),
    }
}

fn with_usage(id: &str, usage: Value) -> Report {
    let mut value = report::stand_in(id, "primary", "completed");
    value["usage"] = usage;
    read(value)
}

fn usage_of(report: &Report) -> Value {
    serde_json::from_str(&report::usage_json(report)).unwrap()
}

fn assert_main_split(usage: Value, expected: &str) {
    let report = with_usage("synthetic-cache-split", usage);
    for harness in ["opencode", "pi"] {
        let row = Row::main(
            &report,
            harness,
            "synthetic-session",
            Some("synthetic-step".into()),
        );
        assert_eq!(row.usage_json.as_deref(), Some(expected), "{harness}");
        let parsed: Value = serde_json::from_str(row.usage_json.as_deref().unwrap()).unwrap();
        let object = parsed.as_object().unwrap();
        assert_eq!(object.len(), 2);
        assert!(object["cache_write_5m_tokens"].as_u64().is_some());
        assert!(object["cache_write_1h_tokens"].as_u64().is_some());
    }
}

#[test]
fn main_cache_split_is_exactly_the_two_reported_parts() {
    assert_main_split(
        json!({"input": 123, "output": 45, "cache_read": 600, "cache_write": 700,
            "cache_write_5m": 300, "cache_write_1h": 400, "reasoning": 20,
            "reasoning_included_in_output": true}),
        r#"{"cache_write_1h_tokens":400,"cache_write_5m_tokens":300}"#,
    );
    assert_main_split(
        json!({"cache_write_5m": 300, "cache_write_1h": 400}),
        r#"{"cache_write_1h_tokens":400,"cache_write_5m_tokens":300}"#,
    );
}

#[test]
fn main_cache_split_leaves_missing_parts_null() {
    for usage in [
        json!({"cache_write": 700}),
        json!({"cache_write_5m": 300}),
        json!({"cache_write_1h": 400}),
        json!({"cache_write": 700, "cache_write_5m": 300}),
        json!({"cache_write": 700, "cache_write_1h": 400}),
        json!({"cache_write_5m": -1, "cache_write_1h": 400}),
        json!({"cache_write_5m": 300, "cache_write_1h": 1.5}),
    ] {
        let report = with_usage("synthetic-incomplete-split", usage.clone());
        for harness in ["opencode", "pi"] {
            assert_eq!(
                Row::main(&report, harness, "synthetic-session", None).usage_json,
                None,
                "{harness}: {usage}"
            );
        }
    }
}

#[test]
fn main_cache_split_keeps_reported_zero_parts() {
    assert_main_split(
        json!({"cache_write": 400, "cache_write_5m": 0, "cache_write_1h": 400}),
        r#"{"cache_write_1h_tokens":400,"cache_write_5m_tokens":0}"#,
    );
    assert_main_split(
        json!({"cache_write": 300, "cache_write_5m": 300, "cache_write_1h": 0}),
        r#"{"cache_write_1h_tokens":0,"cache_write_5m_tokens":300}"#,
    );
}

#[test]
fn main_cache_split_keeps_disagreeing_parts_and_warns_with_the_counts() {
    use std::collections::BTreeMap;

    type Events = Vec<(tracing::Level, BTreeMap<String, String>)>;
    #[derive(Clone, Default)]
    struct Logs(Arc<Mutex<Events>>);
    impl crate::test_tracing::Capture for Logs {
        fn event(&self, event: &tracing::Event<'_>) {
            if event.metadata().target() != "payer" {
                return;
            }
            struct Fields(BTreeMap<String, String>);
            impl tracing::field::Visit for Fields {
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    self.0.insert(field.name().into(), format!("{value:?}"));
                }
                fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                    self.0.insert(field.name().into(), value.into());
                }
            }
            let mut fields = Fields(BTreeMap::new());
            event.record(&mut fields);
            self.0
                .lock()
                .unwrap()
                .push((*event.metadata().level(), fields.0));
        }
    }

    let logs = Logs::default();
    let _capture = crate::test_tracing::enter(logs.clone());
    let report = with_usage(
        "synthetic-disagreeing-split",
        json!({"cache_write": 900, "cache_write_5m": 300, "cache_write_1h": 400}),
    );
    let row = Row::main(&report, "opencode", "synthetic-disagreeing-session", None);
    assert_eq!(
        row.usage_json.as_deref(),
        Some(r#"{"cache_write_1h_tokens":400,"cache_write_5m_tokens":300}"#)
    );
    let events = logs.0.lock().unwrap();
    assert_eq!(events.len(), 1, "one warning for the inconsistent report");
    let (level, fields) = &events[0];
    assert_eq!(*level, tracing::Level::WARN);
    assert_eq!(fields["session"], "synthetic-disagreeing-session");
    assert_eq!(fields["attempt_id"], "synthetic-disagreeing-split");
    assert_eq!(fields["cache_write"], "900");
    assert_eq!(fields["cache_write_5m"], "300");
    assert_eq!(fields["cache_write_1h"], "400");
    assert_eq!(
        fields.len(),
        6,
        "only identifiers, counts and the message are logged"
    );
}

#[test]
fn main_cache_split_does_not_change_claude_code_rows() {
    let report = with_usage(
        "synthetic-claude-split",
        json!({"cache_write_5m": 300, "cache_write_1h": 400}),
    );
    assert_eq!(
        Row::main(
            &report,
            "claude-code",
            "synthetic-session",
            Some("synthetic-request".into())
        )
        .usage_json,
        None
    );
}

#[test]
fn main_cache_split_does_not_change_row_less_bytes() {
    let mut report = with_usage(
        "synthetic-keep-warm",
        json!({"input": 1, "output": 2, "cache_read": 3, "cache_write": 7,
            "cache_write_5m": 3, "cache_write_1h": 4, "reasoning": 5,
            "reasoning_included_in_output": true}),
    );
    report.request_kind = "keep_warm".into();
    let row = Row::row_less(&report, "opencode", "synthetic-session", kinds::KEEP_WARM);
    assert_eq!(
        row.usage_json.as_deref(),
        Some(
            r#"{"cache_write_1h_tokens":4,"cache_write_5m_tokens":3,"reasoning_included_in_output":true,"usage":{"cache_write_tokens":7,"cached_input_tokens":3,"input_tokens":1,"output_tokens":2,"reasoning_tokens":5}}"#
        )
    );
}

#[test]
fn a_billing_report_is_read_and_its_cache_facts_are_ignored() {
    let mut value = report::stand_in("a1", "primary", "completed");
    // Not the `cache` member. Extra members this reader doesn't know stay ignored.
    value["cache_ttl_ms"] = json!(300_000);
    value["warming"] = json!({"on": true});
    value["cache_implicit"] = json!(false);
    let report = read(value);
    assert_eq!(
        report.cache, None,
        "unknown cache members are not cache facts"
    );
    assert_eq!(report.attempt_id, "a1");
    assert_eq!(report.credential_id, "cred-1");
    assert_eq!(report.account_id.as_deref(), Some("acct-1"));
    assert_eq!(report.attempt, 1);
    assert_eq!(
        report.charge_basis.as_deref(),
        Some("subscription_included")
    );
    let row = Row::main(&report, "opencode", "ses_1", Some("msg_1".into()));
    assert_eq!(row.auth_selection, "cred-1");
    assert_eq!(row.account_ref.as_deref(), Some("acct-1"));
    assert_eq!(row.request_kind, kinds::MAIN);
    assert_eq!(
        row.usage_json, None,
        "a main row's usage is the transcript's"
    );
}

#[test]
fn a_billing_report_reads_cache_facts_that_check() {
    let mut value = report::stand_in("a1", "primary", "completed");
    value["cache"] = json!({
        "ttl_ms": 300_000,
        "warming": {"on": false, "stop_reason": "cost-cap"}
    });
    let report = read(value);
    assert_eq!(
        report.cache,
        Some(
            cortexkit_role_llm_runner::cache::Report::explicit(300_000).with_warming(
                cortexkit_role_llm_runner::cache::Warming::stopped("cost-cap")
            )
        )
    );
    let mut implicit = report::stand_in("a2", "primary", "completed");
    implicit["cache"] = json!({"implicit": true});
    assert_eq!(
        read(implicit).cache,
        Some(cortexkit_role_llm_runner::cache::Report::implicit())
    );
}

#[test]
fn a_billing_report_decodes_a_valid_cache_chain() {
    use cortexkit_role_llm_runner::cache::Chain;

    for (chain, expected) in [
        (json!({"continued": true}), Chain::continued()),
        (
            json!({"continued": false, "reason": "a_later_reason"}),
            Chain::sent_in_full("a_later_reason"),
        ),
    ] {
        let mut value = report::stand_in("a1", "primary", "completed");
        value["cache"] = json!({"chain": chain});
        let decoded = read(value);
        assert_eq!(decoded.cache_chain, Some(expected));
        assert_eq!(decoded.cache, None, "no other cache facts were reported");
    }
}

#[test]
fn an_unusable_cache_drops_only_the_cache_facts() {
    let mut bad = report::stand_in("a1", "primary", "completed");
    bad["usage"] = json!({"input": 4, "output": 5, "cache_read": 6});
    bad["cache"] = json!({"ttl_ms": 300_000, "implicit": true, "chain": {"continued": true}});
    let mut good = bad.clone();
    good.as_object_mut().unwrap().remove("cache");
    let bad = read(bad);
    let good = read(good);
    assert_eq!(bad.cache, None);
    assert_eq!(bad.cache_chain, None);
    assert_eq!(bad.usage, good.usage);
    assert_eq!(report::usage_json(&bad), report::usage_json(&good));
    assert_eq!(
        Row::main(&bad, "opencode", "ses_1", Some("msg_1".into())),
        Row::main(&good, "opencode", "ses_1", Some("msg_1".into()))
    );
    let mut unknown = report::stand_in("a2", "generate", "completed");
    unknown["usage"] = json!({"input": 1});
    unknown["cache"] = json!({"ttl_ms": 1, "extra": true});
    let unknown = read(unknown);
    assert_eq!(unknown.cache, None);
    assert_eq!(unknown.usage.as_ref().unwrap().input, Some(1));
    assert_eq!(
        report::usage_json(&unknown),
        r#"{"usage":{"input_tokens":1}}"#
    );

    let mut positional = report::stand_in("a3", "primary", "completed");
    positional["cache"] = json!([300_000, null, null, {"continued": true}]);
    let positional = read(positional);
    assert_eq!(positional.cache, None);
    assert_eq!(positional.cache_chain, None);
}

#[test]
fn a_report_without_cache_reads_as_before() {
    let report = read(report::stand_in("a1", "primary", "completed"));
    assert_eq!(report.cache, None);
    assert_eq!(report::usage_json(&report), r#"{"usage":{}}"#);
}

#[test]
fn other_reports_the_early_part_and_malformed_ones_are_told_apart() {
    assert_eq!(
        Report::read(&json!({"kind": "cache_touch"})),
        Read::NotBilling
    );
    assert_eq!(
        Report::read(&json!({"outcome": "served"})),
        Read::NotBilling
    );
    let mut early = report::stand_in("a1", "primary", "completed");
    early.as_object_mut().unwrap().remove("outcome");
    early["cache_ttl_ms"] = json!(300_000);
    assert_eq!(Report::read(&early), Read::Early);
    let mut nameless = report::stand_in("a1", "primary", "completed");
    nameless.as_object_mut().unwrap().remove("credential_id");
    assert_eq!(Report::read(&nameless), Read::Malformed("credential_id"));
    let mut basis = report::stand_in("a1", "primary", "completed");
    basis["charge_basis"] = json!("free");
    assert_eq!(
        read(basis).charge_basis,
        None,
        "an unknown basis is unknown"
    );
}

#[test]
fn usage_maps_onto_the_bill_attempts_counts() {
    let report = with_usage(
        "a1",
        json!({"input": 10, "output": 20, "cache_read": 30, "cache_write": 40}),
    );
    assert_eq!(
        usage_of(&report),
        json!({"usage": {"input_tokens": 10, "output_tokens": 20,
            "cached_input_tokens": 30, "cache_write_tokens": 40}})
    );
    // A count the provider didn't report stays out; it never becomes 0.
    let sparse = with_usage("a2", json!({"output": 5}));
    assert_eq!(usage_of(&sparse), json!({"usage": {"output_tokens": 5}}));
}

#[test]
fn the_cache_write_split_sums_to_its_total_or_is_left_out() {
    let split = with_usage(
        "a1",
        json!({"input": 1, "cache_write_5m": 3, "cache_write_1h": 4}),
    );
    assert_eq!(
        usage_of(&split),
        json!({"usage": {"input_tokens": 1, "cache_write_tokens": 7},
            "cache_write_5m_tokens": 3, "cache_write_1h_tokens": 4}),
        "splits alone give the total"
    );
    let both = with_usage(
        "a2",
        json!({"cache_write": 7, "cache_write_5m": 3, "cache_write_1h": 4}),
    );
    assert_eq!(
        usage_of(&both),
        json!({"usage": {"cache_write_tokens": 7},
            "cache_write_5m_tokens": 3, "cache_write_1h_tokens": 4})
    );
    let wrong = with_usage(
        "a3",
        json!({"cache_write": 9, "cache_write_5m": 3, "cache_write_1h": 4}),
    );
    assert_eq!(
        usage_of(&wrong),
        json!({"usage": {"cache_write_tokens": 9}}),
        "a split that doesn't add up is left out, the total kept"
    );
}

#[test]
fn reasoning_goes_out_only_with_the_flag_the_report_states() {
    let flagged = with_usage(
        "a1",
        json!({"output": 20, "reasoning": 0, "reasoning_included_in_output": true}),
    );
    assert_eq!(
        usage_of(&flagged),
        json!({"usage": {"output_tokens": 20, "reasoning_tokens": 0},
            "reasoning_included_in_output": true}),
        "a reported 0 still carries the flag"
    );
    let unflagged = with_usage("a2", json!({"output": 20, "reasoning": 6}));
    assert_eq!(
        usage_of(&unflagged),
        json!({"usage": {"output_tokens": 20}}),
        "reasoning without the flag is left out, never guessed"
    );
    let flag_alone = with_usage(
        "a3",
        json!({"output": 20, "reasoning_included_in_output": false}),
    );
    assert_eq!(
        usage_of(&flag_alone),
        json!({"usage": {"output_tokens": 20}}),
        "the flag goes only beside reasoning"
    );
}

#[test]
fn a_fallback_lists_each_model_in_the_providers_order() {
    let mut value = report::stand_in("a1", "generate", "completed");
    value["usage_by_model"] = json!([
        {"model_used": "gpt-5.5", "usage": {"input": 5, "output": 0, "reasoning": 2,
            "reasoning_included_in_output": true}},
        {"model_used": "gpt-5.4", "usage": {"input": 5, "output": 9,
            "cache_write_5m": 1, "cache_write_1h": 2}},
    ]);
    let report = read(value);
    assert_eq!(
        usage_of(&report),
        json!({"usage_by_model": [
            {"model_used": "gpt-5.5", "usage": {"input_tokens": 5, "output_tokens": 0,
                "reasoning_tokens": 2}},
            {"model_used": "gpt-5.4", "usage": {"input_tokens": 5, "output_tokens": 9,
                "cache_write_tokens": 3}, "cache_write_5m_tokens": 1, "cache_write_1h_tokens": 2},
        ], "reasoning_included_in_output": true})
    );
    // Matched against a row, a fallback counts as the sum of its models.
    let total = report.total().unwrap();
    assert_eq!(
        (total.input, total.output, total.cache_write),
        (Some(10), Some(9), Some(3))
    );
}

#[test]
fn a_row_less_request_without_counts_is_a_failed_call_of_unknown_usage() {
    let mut value = report::stand_in("a1", "keep_warm", "failed");
    value["status"] = json!(429);
    let report = read(value);
    let row = Row::row_less(&report, "opencode", "ses_1", kinds::KEEP_WARM);
    assert_eq!(row.request_kind, kinds::FAILED_BEFORE_ROW);
    assert_eq!(row.usage_json.as_deref(), Some(r#"{"usage":{}}"#));
    assert_eq!(row.step_ref, None);
    let counted = with_usage("a2", json!({"input": 3}));
    let row = Row::row_less(&counted, "opencode", "ses_1", kinds::TITLE);
    assert_eq!(row.request_kind, kinds::TITLE);
    assert_eq!(
        row.usage_json.as_deref(),
        Some(r#"{"usage":{"input_tokens":3}}"#)
    );
}

#[test]
fn each_plugin_kind_has_its_row_kind() {
    let kind = |name: &str| read(report::stand_in("a", name, "completed")).class();
    assert_eq!(kind("primary"), Some(report::Class::Primary));
    assert_eq!(kind("title"), Some(report::Class::RowLess(kinds::TITLE)));
    assert_eq!(
        kind("compaction"),
        Some(report::Class::RowLess(kinds::COMPACTION_HOOK))
    );
    assert_eq!(
        kind("generate"),
        Some(report::Class::RowLess(kinds::GENERATE))
    );
    assert_eq!(
        kind("keep_warm"),
        Some(report::Class::RowLess(kinds::KEEP_WARM))
    );
    assert_eq!(kind("prime"), Some(report::Class::RowLess(kinds::PRIME)));
    assert_eq!(kind("summary"), None);
}

fn queued(group: i64, arrival: i64, report: Report) -> Queued {
    Queued {
        arrival,
        group,
        received_at_ms: 0,
        harness: "opencode".into(),
        session: "ses_1".into(),
        report,
    }
}

fn counts(input: u64, output: u64) -> RowCounts {
    RowCounts {
        input,
        output,
        ..RowCounts::default()
    }
}

#[test]
fn a_row_takes_the_oldest_group_that_agrees_on_every_count_it_gives() {
    let groups = matching::groups(vec![
        queued(
            2,
            2,
            with_usage(
                "b",
                json!({"input": 7, "output": 8, "reasoning_included_in_output": false}),
            ),
        ),
        queued(
            1,
            1,
            with_usage(
                "a",
                json!({"input": 5, "output": 6, "reasoning_included_in_output": false}),
            ),
        ),
    ]);
    assert_eq!(groups[0][0].report.attempt_id, "a", "oldest group first");
    assert_eq!(
        matching::on_row(&groups, &counts(5, 6), None, false),
        Decision::Matched {
            group: 1,
            report: 0,
            agreeing: 1,
            leftovers: vec![]
        }
    );
    assert_eq!(
        matching::on_row(&groups, &counts(7, 8), None, false),
        Decision::Matched {
            group: 2,
            report: 0,
            agreeing: 1,
            leftovers: vec![1]
        },
        "a group older than the row's is a leftover"
    );
    assert_eq!(
        matching::on_row(&groups, &counts(5, 9), None, false),
        Decision::Mismatch { group: 1 },
        "no agreeing group: the oldest goes out unmatched"
    );
}

#[test]
fn opencode_a_failed_refusal_retry_does_not_own_the_refused_reply() {
    let refused = read(
        serde_json::from_str(include_str!(
            "../../../thalamus-harness-module/tests/fixtures/payer-refusal-2.18/oc2/refused-no-retry/01-refused-attempt.json"
        ))
        .unwrap(),
    );
    let failed = read(
        serde_json::from_str(include_str!(
            "../../../thalamus-harness-module/tests/fixtures/payer-refusal-2.18/oc2/refused-no-retry/02-failed-retry.json"
        ))
        .unwrap(),
    );
    let groups = matching::groups(vec![queued(1, 1, refused), queued(1, 2, failed)]);
    let row = RowCounts::opencode2(&json!({"model": {"id": "claude-opus-5-5"}, "tokens": {
        "input": 11, "output": 17, "cache": {"read": 5, "write": 222}, "reasoning": 0
    }}));
    assert_eq!(
        matching::on_row(&groups, &row, None, true),
        Decision::Matched {
            group: 1,
            report: 0,
            agreeing: 1,
            leftovers: vec![],
        },
        "the refused source report, not the failed retry, supplies the stored reply"
    );
    let rows = matching::group_rows(&groups[0], 0, End::Matched("msg_refused_reply"));
    assert_eq!(rows[0].request_kind, kinds::MAIN);
    assert_eq!(rows[0].model, "claude-opus-5-5");
    assert_eq!(rows[0].step_ref.as_deref(), Some("msg_refused_reply"));
    assert_eq!(rows[0].usage_json, None);
    assert_eq!(rows[1].request_kind, kinds::FAILED_BEFORE_ROW);
    assert_eq!(rows[1].model, "claude-opus-4-8");
    assert_eq!(rows[1].step_ref, None);
    assert_eq!(rows[1].usage_json.as_deref(), Some(report::NO_COUNTS));
}

#[test]
fn opencode_joins_the_credited_serving_model_even_when_the_row_names_the_requested_model() {
    let refused = read(
        serde_json::from_str(include_str!(
            "../../../thalamus-harness-module/tests/fixtures/payer-refusal-2.18/oc2/credited-retry/01-refused-attempt.json"
        ))
        .unwrap(),
    );
    let credited = read(
        serde_json::from_str(include_str!(
            "../../../thalamus-harness-module/tests/fixtures/payer-refusal-2.18/oc2/credited-retry/02-credited-retry.json"
        ))
        .unwrap(),
    );
    let groups = matching::groups(vec![queued(1, 1, refused), queued(1, 2, credited)]);
    let row = RowCounts::opencode2(&json!({"model": {"id": "claude-opus-5-5"}, "tokens": {
        "input": 9, "output": 29, "cache": {"read": 277, "write": 0}, "reasoning": 0
    }}));
    assert_eq!(
        matching::on_row(&groups, &row, None, false),
        Decision::Matched {
            group: 1,
            report: 1,
            agreeing: 1,
            leftovers: vec![]
        }
    );
    let rows = matching::group_rows(&groups[0], 1, End::Matched("msg_credited_reply"));
    assert_eq!(rows[0].request_kind, kinds::RESEND_FIRST_ATTEMPT);
    assert_eq!(rows[0].model, "claude-opus-5-5");
    assert_eq!(rows[1].request_kind, kinds::MAIN);
    assert_eq!(rows[1].model, "claude-opus-4-8");
    assert_eq!(rows[1].step_ref.as_deref(), Some("msg_credited_reply"));
}

#[test]
fn opencode_ties_use_the_response_id_before_the_latest_attempt() {
    let mut first = with_usage("first", json!({"input": 5, "output": 6}));
    first.provider_response_id = Some("msg_first".into());
    let mut last = with_usage("last", json!({"input": 5, "output": 6}));
    last.provider_response_id = Some("msg_last".into());
    last.attempt = 2;
    let groups = matching::groups(vec![queued(1, 1, first), queued(1, 2, last)]);
    let expected = |report| Decision::Matched {
        group: 1,
        report,
        agreeing: 2,
        leftovers: vec![],
    };
    assert_eq!(
        matching::on_row(&groups, &counts(5, 6), Some("msg_first"), false),
        expected(0)
    );
    assert_eq!(
        matching::on_row(&groups, &counts(5, 6), None, false),
        expected(1)
    );
    assert_eq!(
        matching::on_row(&groups, &counts(5, 7), Some("msg_first"), false),
        Decision::Mismatch { group: 1 }
    );
}

#[test]
fn a_zero_count_row_matches_only_a_lone_group() {
    let one = matching::groups(vec![queued(1, 1, with_usage("a", json!({"input": 5})))]);
    assert_eq!(
        matching::on_row(&one, &RowCounts::default(), None, false),
        Decision::Matched {
            group: 1,
            report: 0,
            agreeing: 0,
            leftovers: vec![]
        }
    );
    let two = matching::groups(vec![
        queued(1, 1, with_usage("a", json!({"input": 5}))),
        queued(2, 2, with_usage("b", json!({"input": 6}))),
    ]);
    assert_eq!(
        matching::on_row(&two, &RowCounts::default(), None, false),
        Decision::Nothing
    );
    assert_eq!(
        matching::on_row(&[], &counts(1, 1), None, false),
        Decision::Nothing
    );
}

#[test]
fn an_unmatched_final_carries_no_usage_and_earlier_attempts_are_resends() {
    let group = vec![
        queued(1, 1, with_usage("first", json!({"input": 5, "output": 1}))),
        queued(1, 2, with_usage("second", json!({"input": 5, "output": 6}))),
    ];
    let rows = matching::group_rows(&group, 1, End::Unmatched);
    assert_eq!(rows[0].request_kind, kinds::RESEND_FIRST_ATTEMPT);
    assert!(rows[0].usage_json.is_some());
    assert_eq!(rows[1].request_kind, kinds::MAIN);
    assert_eq!(
        (rows[1].step_ref.as_deref(), rows[1].usage_json.as_deref()),
        (None, None)
    );
    let matched = matching::group_rows(&group, 1, End::Matched("msg_9"));
    assert_eq!(matched[1].step_ref.as_deref(), Some("msg_9"));
}

#[test]
fn a_leftover_is_main_only_when_it_completed() {
    let completed = vec![queued(1, 1, with_usage("a", json!({"input": 5})))];
    let rows = matching::group_rows(&completed, 0, End::Leftover);
    assert_eq!(
        (rows[0].request_kind.as_str(), rows[0].step_ref.as_deref()),
        (kinds::MAIN, None)
    );
    let mut aborted = report::stand_in("b", "primary", "aborted");
    aborted["usage"] = json!({"input": 5});
    let rows = matching::group_rows(&[queued(1, 1, read(aborted))], 0, End::Leftover);
    assert_eq!(rows[0].request_kind, kinds::FAILED_BEFORE_ROW);
    assert_eq!(
        rows[0].usage_json.as_deref(),
        Some(r#"{"usage":{"input_tokens":5}}"#)
    );
}

fn payer_in(dir: &std::path::Path) -> (Arc<SqliteStore>, Arc<HighWater>) {
    store::open(&store::path(dir)).unwrap()
}

fn row(id: &str, session: &str) -> Row {
    Row::main(
        &read(report::stand_in(id, "primary", "completed")),
        "opencode",
        session,
        Some(format!("msg_{id}")),
    )
}

/// The contract's tables exist exactly as it states them, and the store is created with
/// its schema version and an incarnation.
#[test]
fn the_payer_store_is_created_with_schema_two_and_an_incarnation() {
    let dir = tempfile::tempdir().unwrap();
    let (db, high_water) = payer_in(dir.path());
    let incarnation = store::incarnation(&db).unwrap();
    assert_eq!(incarnation.len(), 32);
    let version: String = db
        .with_read(|c| {
            c.query_row(
                "SELECT value FROM payer_meta WHERE key='schema_version'",
                [],
                |r| r.get(0),
            )
        })
        .unwrap();
    assert_eq!(version, "2");
    assert_eq!(
        store::insert(&db, &high_water, &[row("a", "ses_1"), row("a", "ses_1")], 7).unwrap(),
        store::Inserted {
            new: 1,
            reused: Vec::new()
        },
        "a row is never written twice, and the same request offered again is no reuse"
    );
    let mut other_reply = row("a", "ses_1");
    other_reply.provider_response_id = Some("another reply".into());
    let offered = [row("a", "ses_2"), other_reply];
    let inserted = store::insert(&db, &high_water, &offered, 8).unwrap();
    assert_eq!(inserted.new, 0);
    assert_eq!(
        inserted
            .reused
            .iter()
            .map(|r| (r.stored_session.as_str(), r.session.as_str()))
            .collect::<Vec<_>>(),
        [("ses_1", "ses_2"), ("ses_1", "ses_1")],
        "another session's request, and another reply of the same session, each under \
         an id already written"
    );
    let stored: (i64, String, Option<String>, i64) = db
        .with_read(|c| {
            c.query_row(
                "SELECT seq, request_kind, step_ref, recorded_at_ms FROM payer_record",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
        })
        .unwrap();
    assert_eq!(stored, (1, "main".into(), Some("msg_a".into()), 7));
    high_water.close().unwrap();
    drop((db, high_water));
    let (db, _high_water) = payer_in(dir.path());
    assert_eq!(
        store::incarnation(&db).unwrap(),
        incarnation,
        "a clean reopen keeps the incarnation"
    );
}

#[test]
fn payer_schema_two_migrates_schema_one_and_records_the_held_row_sample() {
    let dir = tempfile::tempdir().unwrap();
    let path = store::path(dir.path());
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let old = cortexkit_store::open_sqlite(&cortexkit_store::StorageDescriptor {
        module_id: crate::MODULE_ID.into(),
        storage_namespace: format!("{}-payer", crate::MODULE_ID),
        isolation: cortexkit_store::Isolation::Module,
        backend: cortexkit_store::StorageBackend::Sqlite {
            path: path.to_string_lossy().into_owned(),
        },
    })
    .unwrap();
    old.migrate(store::NAMESPACE, &store::MIGRATIONS[..1])
        .unwrap();
    old.with_conn_fenced(|tx| {
        tx.execute_batch(include_str!(
            "../../../thalamus-harness-module/test-vectors/payer-schema-v2/schema-one-row.sql"
        ))
    })
    .unwrap();
    let incarnation = store::incarnation(&old).unwrap();
    drop(old);

    let (db, high_water) = payer_in(dir.path());
    assert_eq!(store::incarnation(&db).unwrap(), incarnation);
    let mut held = row("held", "ses_1");
    held.charge_basis = Some("metered_api".into());
    held.admission_id = Some("placement-for-hold".into());
    assert_eq!(store::insert(&db, &high_water, &[held], 23).unwrap().new, 1);
    let sample = db.with_read(|conn| {
        let version: String = conn.query_row("SELECT value FROM payer_meta WHERE key='schema_version'", [], |r| r.get(0))?;
        let mut query = conn.prepare("SELECT seq, attempt_id, harness, session, request_kind, step_ref,
            recorded_at_ms, provider, model, charge_basis, auth_selection, account_ref, outcome,
            provider_request_id, provider_response_id, usage_json, admission_id FROM payer_record ORDER BY seq")?;
        let rows = query.query_map([], |r| {
            let mut item = serde_json::Map::new();
            for (index, key) in r.as_ref().column_names().enumerate() {
                let value = if key == "seq" || key == "recorded_at_ms" {
                    json!(r.get::<_, i64>(index)?)
                } else {
                    json!(r.get::<_, Option<String>>(index)?)
                };
                item.insert(key.to_owned(), value);
            }
            Ok(Value::Object(item))
        })?.collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(json!({"schema_version":version, "payer_record":rows}))
    }).unwrap();
    assert_eq!(
        sample,
        serde_json::from_str::<Value>(include_str!(
            "../../../thalamus-harness-module/test-vectors/payer-schema-v2/payer-records.json"
        ))
        .unwrap()
    );
}

#[test]
fn payer_runs_columns_allow_previous_payer_chain_to_open_and_insert() {
    let dir = tempfile::tempdir().unwrap();
    let (db, high_water) = payer_in(dir.path());
    let mut attributed = row("new", "ses_1");
    attributed.run_id = Some("run_sample".into());
    attributed.turn_id = Some("11111111111111111111111111111111".into());
    assert_eq!(
        store::insert(&db, &high_water, &[attributed], 7)
            .unwrap()
            .new,
        1
    );
    high_water.close().unwrap();
    drop((high_water, db));

    let path = store::path(dir.path());
    let previous = cortexkit_store::open_sqlite(&cortexkit_store::StorageDescriptor {
        module_id: crate::MODULE_ID.into(),
        storage_namespace: format!("{}-payer", crate::MODULE_ID),
        isolation: cortexkit_store::Isolation::Module,
        backend: cortexkit_store::StorageBackend::Sqlite {
            path: path.to_string_lossy().into_owned(),
        },
    })
    .unwrap();
    let chain = previous.migrate("payer", &store::MIGRATIONS[..2]).unwrap();
    assert_eq!(chain.recorded, 2);
    assert!(!chain.store_ahead());
    previous
        .with_conn_fenced(|tx| {
            tx.execute(
                "INSERT INTO payer_record(attempt_id,harness,session,request_kind,step_ref,
                recorded_at_ms,provider,model,charge_basis,auth_selection,account_ref,
                outcome,provider_request_id,provider_response_id,usage_json,admission_id)
             VALUES ('old','opencode','ses_1','main','msg_old',8,'anthropic','model',NULL,
                'vault',NULL,'completed',NULL,NULL,NULL,NULL)",
                [],
            )?;
            Ok(())
        })
        .unwrap();

    previous
        .with_read(|conn| {
            let version: String = conn.query_row(
                "SELECT value FROM payer_meta WHERE key='schema_version'",
                [],
                |r| r.get(0),
            )?;
            assert_eq!(version, "2");
            let mut query =
                conn.prepare("SELECT attempt_id,run_id,turn_id FROM payer_record ORDER BY seq")?;
            let rows = query
                .query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, Option<String>>(1)?,
                        r.get::<_, Option<String>>(2)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert_eq!(rows.len(), 2);
            assert_eq!(rows[0].0, "new");
            assert_eq!(rows[0].1.as_deref(), Some("run_sample"));
            assert_eq!(rows[0].2, Some("11111111111111111111111111111111".into()));
            assert_eq!(rows[1], ("old".to_owned(), None, None));
            Ok(())
        })
        .unwrap();
}

#[test]
fn opening_payer_store_discards_retired_bus_rows_only_and_is_idempotent() {
    let dir = tempfile::tempdir().unwrap();
    let incarnation = {
        let (db, high_water) = payer_in(dir.path());
        store::declare(&db, "opencode", "ses_1", Some("owner"), 1).unwrap();
        store::insert(&db, &high_water, &[row("a", "ses_1")], 2).unwrap();
        // Seed the copies an older publisher could have left, including acknowledged
        // rows. Routing copies in the same table must survive the payer cleanup.
        db.with_conn_fenced(|tx| {
            tx.execute_batch(
                "INSERT INTO harness_fact_outbox(event_name,event_id,body,published,published_at_ms)
                 VALUES ('payer_row','pending-payer','{}',0,NULL),
                        ('payer_row','acked-payer','',1,3),
                        ('route_fact','pending-route','{\"op\":\"route.account_observe\"}',0,NULL),
                        ('route_fact','acked-route','',1,3);",
            )
        })
        .unwrap();
        let incarnation = store::incarnation(&db).unwrap();
        high_water.close().unwrap();
        incarnation
    };
    for _ in 0..2 {
        let (db, high_water) = payer_in(dir.path());
        let queued = db
            .with_read(|conn| {
                let mut statement = conn.prepare(
                    "SELECT event_name,event_id,body,published,published_at_ms
                     FROM harness_fact_outbox ORDER BY seq",
                )?;
                let rows = statement
                    .query_map([], |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, String>(1)?,
                            r.get::<_, String>(2)?,
                            read_u64(r, 3)?,
                            read_optional_u64(r, 4)?,
                        ))
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>();
                rows
            })
            .unwrap();
        assert_eq!(
            queued,
            vec![
                (
                    "route_fact".into(),
                    "pending-route".into(),
                    r#"{"op":"route.account_observe"}"#.into(),
                    0,
                    None,
                ),
                (
                    "route_fact".into(),
                    "acked-route".into(),
                    "".into(),
                    1,
                    Some(3)
                ),
            ],
            "only the retired payer bus copies are deleted on open"
        );
        assert_eq!(count(&db, "payer_record"), 1);
        assert_eq!(count(&db, "payer_session"), 1);
        assert_eq!(store::incarnation(&db).unwrap(), incarnation);
        assert_eq!(
            store::insert(&db, &high_water, &[row("a", "ses_1")], 4)
                .unwrap()
                .new,
            0,
            "cleanup keeps the original payer row"
        );
        high_water.close().unwrap();
    }
}

/// A restore of an older copy of the payer store gives it a new incarnation, so
/// Astrocyte reads it again from the lowest `seq`, and numbers past the rows the copy
/// lost.
#[test]
fn a_restored_older_copy_gets_a_new_incarnation() {
    let dir = tempfile::tempdir().unwrap();
    let path = store::path(dir.path());
    let copy = dir.path().join("copy.db");
    let first = {
        let (db, high_water) = payer_in(dir.path());
        store::insert(&db, &high_water, &[row("a", "ses_1")], 1).unwrap();
        high_water.close().unwrap();
        let source = rusqlite::Connection::open(&path).unwrap();
        let mut target = rusqlite::Connection::open(&copy).unwrap();
        rusqlite::backup::Backup::new(&source, &mut target)
            .unwrap()
            .run_to_completion(i32::MAX, std::time::Duration::ZERO, None)
            .unwrap();
        store::incarnation(&db).unwrap()
    };
    {
        let (db, high_water) = payer_in(dir.path());
        let rows: Vec<Row> = (0..5).map(|n| row(&format!("b{n}"), "ses_1")).collect();
        store::insert(&db, &high_water, &rows, 2).unwrap();
        high_water.close().unwrap();
    }
    // Put the older copy back in place, as a restore does.
    for leftover in ["payer.db-wal", "payer.db-shm"] {
        let _ = std::fs::remove_file(path.with_file_name(leftover));
    }
    std::fs::write(&path, std::fs::read(&copy).unwrap()).unwrap();
    let (db, high_water) = payer_in(dir.path());
    assert!(high_water.report().scrubbed, "{:?}", high_water.report());
    let restored = store::incarnation(&db).unwrap();
    assert_ne!(restored, first, "the restored copy has a new incarnation");
    store::insert(&db, &high_water, &[row("c", "ses_1")], 3).unwrap();
    let seq: i64 = db
        .with_read(|c| {
            c.query_row(
                "SELECT seq FROM payer_record WHERE attempt_id='c'",
                [],
                |r| r.get(0),
            )
        })
        .unwrap();
    assert!(
        seq > 6,
        "the next row's number is past every number handed out: {seq}"
    );
}

fn count(db: &SqliteStore, table: &str) -> i64 {
    db.with_read(|c| c.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0)))
        .unwrap()
}

/// A finished session's rows go once Astrocyte's watermark is at least their write time
/// plus the grace period, and its declaration with its last row; a live session's rows
/// stay whatever the watermark.
#[test]
fn rows_of_done_sessions_go_only_once_the_watermark_passes_them() {
    let dir = tempfile::tempdir().unwrap();
    let (db, high_water) = payer_in(dir.path());
    store::declare(&db, "opencode", "ses_done", Some("astrocyte-test"), 500).unwrap();
    store::declare(&db, "opencode", "ses_live", None, 500).unwrap();
    let mut attributed = row("a", "ses_done");
    attributed.run_id = Some("run_retired".into());
    attributed.turn_id = Some("22222222222222222222222222222222".into());
    store::insert(&db, &high_water, &[attributed], 1_000).unwrap();
    store::insert(&db, &high_water, &[row("b", "ses_done")], 2_000).unwrap();
    store::insert(&db, &high_water, &[row("c", "ses_live")], 1_000).unwrap();
    let done = |harness: &str, session: &str| harness == "opencode" && session == "ses_done";
    assert_eq!(store::delete_read(&db, 1_000 + 59_999, done).unwrap(), 0);
    assert_eq!(count(&db, "payer_record"), 3);
    assert_eq!(store::delete_read(&db, 1_000 + 60_000, done).unwrap(), 1);
    assert_eq!(count(&db, "payer_record"), 2);
    assert_eq!(
        count(&db, "payer_session"),
        2,
        "the declaration stays while a row does"
    );
    assert_eq!(store::delete_read(&db, u64::MAX / 2, done).unwrap(), 1);
    assert_eq!(
        count(&db, "payer_record"),
        1,
        "the live session's row stays"
    );
    assert_eq!(
        count(&db, "payer_session"),
        1,
        "the finished session's declaration goes with its last row"
    );
}

#[test]
fn a_done_declaration_without_rows_waits_for_its_own_grace_period() {
    let dir = tempfile::tempdir().unwrap();
    let (db, high_water) = payer_in(dir.path());
    let done = |_: &str, _: &str| true;
    store::declare(&db, "opencode", "empty", None, 0).unwrap();
    store::declare(&db, "opencode", "newer", None, 500).unwrap();
    store::insert(&db, &high_water, &[row("a", "newer")], 0).unwrap();

    assert_eq!(
        store::delete_read(&db, store::GRACE_MS - 1, done).unwrap(),
        0
    );
    assert_eq!(count(&db, "payer_session"), 2);
    assert_eq!(count(&db, "payer_record"), 1);
    assert_eq!(store::delete_read(&db, store::GRACE_MS, done).unwrap(), 1);
    assert_eq!(
        store::sessions(&db).unwrap(),
        [("opencode".to_owned(), "newer".to_owned())]
    );
    assert_eq!(
        store::delete_read(&db, store::GRACE_MS + 500, done).unwrap(),
        0
    );
    assert_eq!(count(&db, "payer_session"), 0);
}

#[test]
fn a_noop_payer_sweep_never_uses_the_writer() {
    use rusqlite::trace::{TraceEvent, TraceEventCodes};
    use std::cell::Cell;

    thread_local! {
        static WRITER_STATEMENTS: Cell<usize> = const { Cell::new(0) };
    }
    fn trace(event: TraceEvent<'_>) {
        if matches!(event, TraceEvent::Profile(..)) {
            WRITER_STATEMENTS.set(WRITER_STATEMENTS.get() + 1);
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let (db, high_water) = payer_in(dir.path());
    store::insert(&db, &high_water, &[row("a", "ses_done")], 1_000).unwrap();
    db.with_conn_mut(|conn| conn.trace_v2(TraceEventCodes::SQLITE_TRACE_PROFILE, Some(trace)))
        .unwrap();

    let done = |_: &str, _: &str| true;
    WRITER_STATEMENTS.set(0);
    assert_eq!(
        store::delete_read(&db, store::GRACE_MS + 999, done).unwrap(),
        0
    );
    assert_eq!(WRITER_STATEMENTS.get(), 0);
    assert_eq!(
        store::delete_read(&db, store::GRACE_MS + 1_000, done).unwrap(),
        1
    );
    assert!(WRITER_STATEMENTS.get() > 0, "the writer trace is installed");
}

/// Astrocyte answering `watermark.get` with whatever `answer` holds.
struct Astrocyte {
    answer: std::sync::Mutex<Value>,
}

#[async_trait::async_trait]
impl crate::compaction::client::Transport for Astrocyte {
    async fn request(
        &self,
        _body: Vec<u8>,
        _budget: Duration,
    ) -> Result<Vec<u8>, crate::compaction::client::Error> {
        Ok(serde_json::to_vec(&json!({"result": *self.answer.lock().unwrap()})).unwrap())
    }
}

#[tokio::test]
#[ignore = "times sweeps of a large payer store; run alone with --nocapture"]
async fn payer_sweep_cost_at_300k_records() {
    const SESSIONS: i64 = 2_842;
    const RECORDS: i64 = 298_661;
    const LIVE: i64 = 42;
    const WRITTEN_AT: u64 = 1_000_000;
    let dir = tempfile::tempdir().unwrap();
    let (db, high_water) = payer_in(dir.path());
    let astrocyte = Arc::new(Astrocyte {
        answer: Mutex::new(json!({"watermark_ms": WRITTEN_AT - 1})),
    });
    let payer = Arc::new(Payer::with(
        db.clone(),
        high_water,
        Some(astrocyte.clone()),
        Box::new(|| WRITTEN_AT),
        Default::default(),
    ));
    let harness = |n| match n {
        0..=2530 => "opencode",
        2531..=2750 => "claude-code",
        _ => "pi",
    };
    db.with_conn_fenced(|tx| {
        let mut declare = tx.prepare("INSERT INTO payer_session VALUES (?1, ?2, ?3, ?4)")?;
        let mut insert = tx.prepare(
            "INSERT INTO payer_record(attempt_id, harness, session, request_kind, step_ref,
             recorded_at_ms, provider, model, charge_basis, auth_selection, account_ref,
             outcome, provider_request_id, provider_response_id, usage_json)
             VALUES (?1, ?2, ?3, 'main', ?4, ?5, 'example-provider', 'example-model',
             'subscription', 'credential', 'example-account-reference', 'ok', ?1, ?1, ?6)",
        )?;
        let usage = json!({
            "input_tokens": 2400, "output_tokens": 200, "cache_read_input_tokens": 2100,
            "cache_creation_input_tokens": 0, "reasoning_output_tokens": 90,
        })
        .to_string();
        for n in 0..SESSIONS {
            let session = format!("ses-{n:032x}");
            let harness = harness(n);
            payer.sessions.lock().unwrap().insert(
                format!("ref-{n}"),
                Known {
                    harness,
                    session: session.clone(),
                    owner: None,
                    done: n >= LIVE,
                    declared: true,
                },
            );
            declare.execute(rusqlite::params![
                harness,
                session,
                crate::MODULE_ID,
                WRITTEN_AT as i64
            ])?;
        }
        for n in 0..RECORDS {
            let session = n % SESSIONS;
            insert.execute(rusqlite::params![
                format!("req-{n:032x}"),
                harness(session),
                format!("ses-{session:032x}"),
                format!("step-{n:024x}"),
                WRITTEN_AT as i64,
                usage,
            ])?;
        }
        Ok(())
    })
    .unwrap();

    for (label, watermark, expected) in [
        ("behind", WRITTEN_AT - 1, 0),
        (
            "past",
            WRITTEN_AT + store::GRACE_MS + 1,
            RECORDS - (RECORDS / SESSIONS) * LIVE - (RECORDS % SESSIONS).min(LIVE),
        ),
    ] {
        *astrocyte.answer.lock().unwrap() = json!({"watermark_ms": watermark});
        payer.forget_watermark().await;
        let started = std::time::Instant::now();
        let deleted = payer.sweep().await.unwrap();
        eprintln!(
            "payer sweep watermark {label}: {:?} ({deleted} rows deleted)",
            started.elapsed()
        );
        assert_eq!(deleted as i64, expected);
    }
}

/// The sweep deletes only sessions the runner says are done (or no longer records), and
/// only past the watermark Astrocyte answers.
#[tokio::test]
async fn the_sweep_asks_astrocyte_and_keeps_live_sessions() {
    let dir = tempfile::tempdir().unwrap();
    let (db, high_water) = payer_in(dir.path());
    let astrocyte = Arc::new(Astrocyte {
        answer: std::sync::Mutex::new(json!({"watermark_ms": null})),
    });
    let payer = Arc::new(Payer::with(
        db.clone(),
        high_water,
        Some(astrocyte.clone()),
        Box::new(|| 0),
        [CLAUDE_CODE].into(),
    ));
    let live = json!({"harness": "opencode2", "host": {"native_id": "ses_live"},
        "owner": {"principal": "direct"}});
    let mut ended = json!({"harness": "opencode2", "host": {"native_id": "ses_done"},
        "owner": {"principal": "direct"}});
    payer.observe("live", &live);
    payer.observe("done", &ended);
    ended["ended_reason"] = json!("deleted");
    payer.observe("done", &ended);
    let mut ended_alias = live;
    ended_alias["expired_at"] = json!(1);
    payer.observe("ended_alias_of_live", &ended_alias);
    payer
        .insert(&[
            row("a", "ses_live"),
            row("b", "ses_done"),
            row("c", "ses_gone"),
        ])
        .unwrap();
    assert_eq!(
        payer.sweep().await.unwrap(),
        0,
        "no watermark, nothing goes"
    );
    *astrocyte.answer.lock().unwrap() = json!({"watermark_ms": 60_000});
    payer.forget_watermark().await;
    assert_eq!(payer.sweep().await.unwrap(), 2);
    let left: Vec<String> = db
        .with_read(|c| {
            c.prepare("SELECT session FROM payer_record")?
                .query_map([], |r| r.get(0))?
                .collect()
        })
        .unwrap();
    assert_eq!(left, ["ses_live"]);
}

#[tokio::test(start_paused = true)]
async fn tracker_retention_payer_rows_follow_the_clock_only_when_tracker_is_absent() {
    use crate::runner::billing::TrackerInstallation::{Absent, Installed, Unknown};
    use std::sync::atomic::{AtomicU64, Ordering::SeqCst};

    let rig = crate::runner::stand_in::fixture();
    let catalog = rig.runner.watch_tracker_catalog_for_test();
    let dir = tempfile::tempdir().unwrap();
    let (db, high_water) = payer_in(dir.path());
    let now = Arc::new(AtomicU64::new(1_000));
    let clock = now.clone();
    let payer = Arc::new(Payer::with(
        db.clone(),
        high_water,
        Some(Arc::new(Astrocyte {
            answer: Mutex::new(json!({})),
        })),
        Box::new(move || clock.load(SeqCst)),
        ["opencode"].into(),
    ));
    for (session, ended) in [("ses_done", true), ("ses_live", false)] {
        payer.observe(
            session,
            &json!({"harness":"opencode2", "host":{"native_id":session},
            "owner":{"principal":"direct"}}),
        );
        if ended {
            payer.observe(
                session,
                &json!({"harness":"opencode2", "host":{"native_id":session},
                "owner":{"principal":"direct"}, "ended_reason":"deleted"}),
            );
        }
    }
    payer
        .insert(&[row("a", "ses_done"), row("b", "ses_live")])
        .unwrap();

    catalog.send_replace((0, Absent));
    now.store(1_000 + store::GRACE_MS - 1, SeqCst);
    assert_eq!(payer.sweep_for_runner(&rig.runner).await.unwrap(), 0);
    now.store(1_000 + store::GRACE_MS, SeqCst);
    for installation in [Installed, Unknown] {
        catalog.send_replace((0, installation));
        assert_eq!(payer.sweep_for_runner(&rig.runner).await.unwrap(), 0);
    }
    catalog.send_replace((0, Absent));
    assert_eq!(
        payer.sweep_for_runner(&rig.runner).await.unwrap(),
        1,
        "an old payer row needs no watermark without a Tracker"
    );
    for table in ["payer_record", "payer_session"] {
        let left: Vec<String> = db
            .with_read(|conn| {
                conn.prepare(&format!("SELECT session FROM {table}"))?
                    .query_map([], |row| row.get(0))?
                    .collect()
            })
            .unwrap();
        assert_eq!(left, ["ses_live"], "{table}");
    }
}

#[test]
fn payer_sweep_yields_while_the_blocking_pool_is_occupied() {
    use std::{future::Future, sync::mpsc, task};

    let dir = tempfile::tempdir().unwrap();
    let payer = Payer::open(
        dir.path(),
        Some(Arc::new(Astrocyte {
            answer: Mutex::new(json!({"watermark_ms": u64::MAX})),
        })),
    )
    .unwrap();
    payer.insert(&[row("a", "ses_gone")]).unwrap();

    tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_time()
        .build()
        .unwrap()
        .block_on(async {
            // Hold the only blocking slot across a poll. Inline SQLite would finish
            // the sweep even though a blocking task cannot run yet.
            let (release, held) = mpsc::channel::<()>();
            let (started, ready) = tokio::sync::oneshot::channel();
            let worker = tokio::task::spawn_blocking(move || {
                started.send(()).unwrap();
                let _ = held.recv();
            });
            ready.await.unwrap();

            let mut sweep = std::pin::pin!(payer.sweep());
            let polled = sweep
                .as_mut()
                .poll(&mut task::Context::from_waker(task::Waker::noop()));
            drop(release);
            worker.await.unwrap();
            assert!(polled.is_pending(), "the sweep ran SQLite inline");
            assert_eq!(sweep.await.unwrap(), 1);
        });
}

#[test]
fn declaring_pi_only_does_not_declare_claude_code_or_rename_its_feed() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("user.jsonc");
    std::fs::write(&path, r#"{"payer":{"declare":["pi"]}}"#).unwrap();
    let settings = crate::settings::read(&path).unwrap();
    let payer = Payer::open_declaring(
        dir.path(),
        None,
        settings
            .payer
            .declare
            .into_iter()
            .map(|host| host.feed())
            .collect(),
    )
    .unwrap();
    let record = |harness| json!({"harness":harness,"host":{"native_id":"native"},"owner":{"principal":"direct"}});
    payer.observe("claude-session", &record("claude-code"));
    payer.observe("pi-session", &record("pi"));
    assert!(!payer.declared("claude-code", "native"));
    assert!(payer.declared("pi", "native"));
    assert_eq!(feed_name("claude-code"), Some("claude-code"));
}

#[test]
fn gpt_6_luna_reasoning_usage_matches_opencode_2_2_3_counts() {
    let row = RowCounts::opencode2(&json!({"tokens": {
        "input": 12195, "output": 195, "reasoning": 468,
        "cache": {"read": 44544, "write": 0},
    }}));
    let report = with_usage(
        "luna",
        json!({
            "input": 12195, "output": 663, "reasoning": 468, "cache_read": 44544,
            "reasoning_included_in_output": true,
        }),
    );
    assert!(matching::agrees(&report, &row));
    assert!(!matching::agrees(
        &report,
        &RowCounts { output: 196, ..row }
    ));
    assert!(!matching::agrees(
        &report,
        &RowCounts {
            reasoning: 467,
            ..row
        }
    ));
}

#[test]
fn included_output_matches_a_clamped_row_only_up_to_its_reasoning() {
    let row = RowCounts {
        input: 10,
        output: 0,
        reasoning: 468,
        ..RowCounts::default()
    };
    for output in [0, 400, 468] {
        assert!(matching::agrees(
            &with_usage(
                "clamped",
                json!({
                    "input": 10, "output": output, "reasoning": 468, "reasoning_included_in_output": true,
                })
            ),
            &row
        ));
    }
    assert!(!matching::agrees(
        &with_usage(
            "too-much",
            json!({
                "input": 10, "output": 469, "reasoning": 468, "reasoning_included_in_output": true,
            })
        ),
        &row
    ));
    assert!(!matching::agrees(
        &with_usage(
            "excluded",
            json!({
                "input": 10, "output": 400, "reasoning_included_in_output": false,
            })
        ),
        &row
    ));
    assert!(matching::agrees(
        &with_usage(
            "excluded-zero",
            json!({
                "input": 10, "output": 0, "reasoning_included_in_output": false,
            })
        ),
        &row
    ));
}

#[test]
fn an_absent_reasoning_flag_leaves_only_output_unchecked() {
    let row = RowCounts {
        input: 10,
        output: 195,
        reasoning: 468,
        ..RowCounts::default()
    };
    let report = with_usage(
        "unflagged",
        json!({"input": 10, "output": 999, "reasoning": 468}),
    );
    assert!(matching::agrees(&report, &row));
    assert!(!matching::agrees(
        &report,
        &RowCounts {
            reasoning: 467,
            ..row
        }
    ));
    assert!(!matching::agrees(&report, &RowCounts { input: 11, ..row }));
}

#[test]
fn input_totals_match_while_reported_cache_counts_are_checked_separately() {
    let row = RowCounts {
        input: 100,
        cache_read: 20,
        cache_write: 5,
        ..RowCounts::default()
    };
    assert!(matching::agrees(
        &with_usage("implicit-write", json!({"input": 105, "cache_read": 20})),
        &row
    ));
    assert!(matching::agrees(
        &with_usage(
            "iteration-sum",
            json!({
                "input": 100, "cache_read": 20, "cache_write_5m": 2, "cache_write_1h": 3,
            })
        ),
        &row
    ));
    assert!(!matching::agrees(
        &with_usage(
            "explicit-zero-write",
            json!({
                "input": 105, "cache_read": 20, "cache_write": 0,
            })
        ),
        &row
    ));
    assert!(!matching::agrees(
        &with_usage(
            "wrong-cache-read",
            json!({
                "input": 106, "cache_read": 19,
            })
        ),
        &row
    ));
    assert!(!matching::agrees(
        &with_usage(
            "wrong-total",
            json!({
                "input": 100, "cache_read": 20,
            })
        ),
        &row
    ));
}

#[test]
fn a_report_giving_no_input_count_leaves_the_input_side_unchecked() {
    let row = RowCounts {
        input: 100,
        output: 195,
        reasoning: 468,
        cache_read: 20,
        ..RowCounts::default()
    };
    let report = with_usage(
        "output-only",
        json!({"output": 663, "reasoning": 468, "reasoning_included_in_output": true}),
    );
    assert!(matching::agrees(&report, &row));
    assert!(!matching::agrees(
        &report,
        &RowCounts {
            reasoning: 467,
            ..row
        }
    ));
}

#[test]
fn fallback_output_uses_only_a_unanimous_explicit_reasoning_flag() {
    let mut value = report::stand_in("fallback", "primary", "completed");
    value["usage_by_model"] = json!([
        {"model_used": "first", "usage": {"input": 1, "output": 4, "reasoning": 2, "reasoning_included_in_output": true}},
        {"model_used": "second", "usage": {"input": 2, "output": 5, "reasoning": 3, "reasoning_included_in_output": true}},
    ]);
    let row = RowCounts {
        input: 3,
        output: 4,
        reasoning: 5,
        ..RowCounts::default()
    };
    let report = read(value.clone());
    assert_eq!(
        report.total().unwrap().reasoning_included_in_output,
        Some(true)
    );
    assert!(matching::agrees(&report, &row));
    assert!(!matching::agrees(&report, &RowCounts { output: 9, ..row }));
    value["usage_by_model"][1]["usage"]["reasoning_included_in_output"] = json!(false);
    let mixed = read(value.clone());
    assert_eq!(mixed.total().unwrap().reasoning_included_in_output, None);
    assert!(matching::agrees(&mixed, &RowCounts { output: 999, ..row }));
    value["usage_by_model"][1]["usage"]
        .as_object_mut()
        .unwrap()
        .remove("reasoning_included_in_output");
    let missing = read(value);
    assert_eq!(missing.total().unwrap().reasoning_included_in_output, None);
    assert!(matching::agrees(
        &missing,
        &RowCounts { output: 999, ..row }
    ));
}
