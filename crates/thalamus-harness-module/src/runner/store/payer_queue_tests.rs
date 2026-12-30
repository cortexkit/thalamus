//! The payer queue in the runner store: sessions declared by the write that records them,
//! OpenCode 2 and Pi reports matched to their stored rows, and leftovers going out.
use crate::payer::report::stand_in;
use crate::payer::report::Read;
use crate::payer::report::Report;
use crate::payer::report::Row;
use crate::payer::Payer;
use crate::runner::store::Store;
use crate::sqlite_integer::read_u64;
use crate::StoreAssembly;
use rusqlite::params;
use serde_json::json;
use serde_json::Value;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;

#[path = "payer_queue_tests/paid_credits_sample.rs"]
mod paid_credits_sample;
#[path = "payer_queue_tests/runs_sample.rs"]
mod runs_sample;
#[path = "payer_queue_tests/spend_attribution.rs"]
mod spend_attribution;

struct Rig {
    _dir: tempfile::TempDir,
    store: Store,
    payer: Arc<Payer>,
    clock: Arc<AtomicU64>,
    /// The payer store's file and restore check, for a payer opened again over them.
    payer_db: Arc<cortexkit_store::SqliteStore>,
    high_water: Arc<thalamus_high_water::HighWater>,
}

/// Every host's sessions declared.
const ALL: &[&str] = &["claude-code", "opencode", "pi"];

fn rig() -> Rig {
    rig_declaring(ALL)
}

/// A rig whose payer declares only the hosts `declare` names.
fn rig_declaring(declare: &[&'static str]) -> Rig {
    let dir = tempfile::tempdir().unwrap();
    let (db, _ledger) = crate::tests::open(&dir.path().join("store.db"));
    let store = Store::open(db).unwrap();
    let (payer_db, high_water) =
        crate::payer::store::open(&crate::payer::store::path(dir.path())).unwrap();
    let clock = Arc::new(AtomicU64::new(1_000));
    let mut rig = Rig {
        _dir: dir,
        store,
        payer: Arc::new(Payer::with(
            payer_db.clone(),
            high_water.clone(),
            None,
            Box::new(|| 0),
            Default::default(),
        )),
        clock,
        payer_db,
        high_water,
    };
    rig.start(declare);
    rig
}

impl Rig {
    /// Open the payer again declaring `declare`, as a start does: it takes over the store,
    /// and every session already recorded is taken in, as `Runner::enable_payer` does.
    fn start(&mut self, declare: &[&'static str]) {
        let now = self.clock.clone();
        self.payer = Arc::new(Payer::with(
            self.payer_db.clone(),
            self.high_water.clone(),
            None,
            Box::new(move || now.load(Ordering::SeqCst)),
            declare.iter().copied().collect(),
        ));
        for (reference, record) in self.store.read("", |tx| tx.payer_records()).unwrap() {
            self.payer.observe(&reference, &record);
        }
        *self.store.payer.write().unwrap() = Some(self.payer.clone());
    }
}

fn record(harness: &str, native: Option<&str>, owner: &str) -> Value {
    json!({
        "harness": harness,
        "session": "s",
        "host": native.map(|id| json!({"native_id": id})),
        "owner": {"principal": {"kind": "reserved", "module_id": owner}},
    })
}

impl Rig {
    fn session(&self, reference: &str, harness: &str, native: &str) {
        self.store
            .write(reference, |tx| {
                tx.put_session(&record(harness, Some(native), "astrocyte-test"), 1)
            })
            .unwrap();
    }

    fn fork(&self, parent: &str, child: &str) -> String {
        let fork: crate::runner::fork::ForkRecord = serde_json::from_value(json!({
            "fork_id": "fork_test", "session_ref": parent, "child": child,
            "principal": "reserved:caller", "head": "ses_head",
            "base": {"surface": {}, "digest": "0".repeat(64), "parts": {},
                "newest": null, "marker": null, "model": {}},
            "prepared_at_ms": 1, "active_at_ms": 1, "owner_principal": "astrocyte-test",
        }))
        .unwrap();
        self.store
            .write(parent, |tx| tx.put_fork(&fork.fork_id, child, &fork))
            .unwrap();
        self.payer.observe_fork(&fork);
        child.to_owned()
    }

    fn fork_answer(&self, child: &str, rows: &[Value]) {
        self.store
            .write(child, |tx| tx.payer_on_fork_rows(rows, None))
            .unwrap();
    }

    fn report(&self, reference: &str, report: Value) {
        let report = match Report::read(&report) {
            Read::Billing(report) => report,
            other => panic!("{other:?}"),
        };
        let now = self.clock.load(Ordering::SeqCst);
        self.store
            .write(reference, |tx| tx.take_billing(&report, now, None))
            .unwrap();
    }

    fn stored(&self, reference: &str, mid: &str, row: Value) {
        self.store
            .write(reference, |tx| tx.payer_on_step(mid, &row, None))
            .unwrap();
    }

    /// The rows decided so far, in the order they were decided.
    fn outbox(&self) -> Vec<Row> {
        self.store
            .read("", |tx| tx.payer_outbox(1_000))
            .unwrap()
            .into_iter()
            .map(|(_, row)| row)
            .collect()
    }

    fn queued(&self, reference: &str) -> Vec<String> {
        let mut ids: Vec<String> = self
            .store
            .read(reference, |tx| tx.payer_queued())
            .unwrap()
            .into_iter()
            .map(|item| item.report.attempt_id)
            .collect();
        ids.sort();
        ids
    }

    fn declared(&self) -> Vec<(String, String, Option<String>)> {
        self.payer
            .store()
            .with_read(|c| {
                c.prepare(
                    "SELECT harness, session, owner_principal FROM payer_session ORDER BY session",
                )?
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
                .collect()
            })
            .unwrap()
    }
}

/// A `primary` report carrying `usage`, its attempt `attempt`, ended `outcome`.
fn primary(id: &str, attempt: u64, outcome: &str, usage: Option<Value>) -> Value {
    let mut report = stand_in(id, "primary", outcome);
    report["attempt"] = json!(attempt);
    if let Some(usage) = usage {
        report["usage"] = usage;
    }
    report
}

/// A stored OpenCode 2 assistant row with these counts.
fn opencode2_row(input: u64, output: u64) -> Value {
    json!({"role": "assistant", "tokens": {"input": input, "output": output, "reasoning": 0,
        "cache": {"read": 0, "write": 0}}})
}

#[test]
fn a_queued_report_with_cache_chain_still_decodes_on_rollback() {
    use crate::payer::report::{ModelUsage, Usage};
    use cortexkit_role_llm_runner::cache::Warming;
    use serde::Deserialize;

    // The old outer report tolerated new members, but the nested cache did not.
    #[derive(Debug, Deserialize, PartialEq)]
    struct PreviousReport {
        attempt_id: String,
        request_kind: String,
        credential_id: String,
        account_id: Option<String>,
        provider: String,
        model: String,
        provider_request_id: Option<String>,
        provider_response_id: Option<String>,
        user_message_id: Option<String>,
        status: Option<u64>,
        outcome: String,
        usage: Option<Usage>,
        usage_by_model: Option<Vec<ModelUsage>>,
        attempt: u64,
        charge_basis: Option<String>,
        cache: Option<PreviousCache>,
    }

    #[derive(Debug, Deserialize, PartialEq)]
    #[serde(deny_unknown_fields)]
    struct PreviousCache {
        ttl_ms: Option<u64>,
        implicit: Option<bool>,
        warming: Option<Warming>,
    }

    let rig = rig();
    rig.session("reference", "opencode2", "session");
    let mut report = primary(
        "attempt-without-chain",
        1,
        "completed",
        Some(json!({"input": 12})),
    );
    let old_cache = json!({"ttl_ms": 300_000, "warming": {"on": true}});
    report["cache"] = old_cache.clone();
    rig.report("reference", report.clone());

    report["attempt_id"] = json!("attempt-with-chain");
    let chain = json!({"continued": false, "reason": "expired"});
    report["cache"]["chain"] = chain.clone();
    report["fallback"] = json!({"host_request_id": "host-request", "role": "refused"});
    rig.report("reference", report);

    let queued = |attempt_id: &str| -> String {
        rig.store.read("reference", |tx| {
            tx.tx.query_row(
                "SELECT report FROM harness_runner_payer_report WHERE session_ref=?1 AND attempt_id=?2",
                params!["reference", attempt_id],
                |row| row.get(0),
            )
        }).unwrap()
    };
    let raw = queued("attempt-with-chain");
    let previous: PreviousReport = serde_json::from_str(&raw).unwrap();
    let mut expected: PreviousReport =
        serde_json::from_str(&queued("attempt-without-chain")).unwrap();
    expected.attempt_id = "attempt-with-chain".into();
    assert_eq!(previous, expected);
    let stored: Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(stored["cache"], old_cache);
    assert_eq!(stored["cache_chain"], chain);
    assert_eq!(
        stored["fallback"],
        json!({"host_request_id": "host-request", "refused": true})
    );
}

#[test]
fn payer_cache_split_vectors_are_recorded_through_the_real_intake() {
    use rusqlite::types::ValueRef;
    use sha2::{Digest, Sha256};

    let rig = rig();
    let root = std::path::Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../thalamus-harness-module"
    ))
    .join("test-vectors/payer-cache-split-v1");
    let rewrite = std::env::var_os("THALAMUS_WRITE_PAYER_CACHE_SPLIT_VECTORS").is_some();
    let mut sums = String::new();
    for (index, (name, suffix, parts, expected)) in [
        (
            "split.json",
            "split",
            json!({"cache_write_5m": 8192, "cache_write_1h": 16384}),
            Some(r#"{"cache_write_1h_tokens":16384,"cache_write_5m_tokens":8192}"#),
        ),
        ("total-only.json", "total-only", json!({}), None),
        (
            "one-part-only.json",
            "one-part-only",
            json!({"cache_write_5m": 8192}),
            None,
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let reference = format!("synthetic-runner-{suffix}");
        let session = format!("ses_synthetic_{suffix}");
        let attempt = format!("synthetic-attempt-{suffix}");
        let step = format!("msg_synthetic_{suffix}");
        rig.clock.store((index as u64 + 1) * 1000, Ordering::SeqCst);
        rig.session(&reference, "opencode2", &session);
        let mut usage = json!({"input": 128, "output": 256, "cache_read": 65536,
            "cache_write": 24576});
        usage
            .as_object_mut()
            .unwrap()
            .extend(parts.as_object().unwrap().clone());
        let mut report = primary(&attempt, 1, "completed", Some(usage));
        report["credential_id"] = json!("synthetic-vault-anthropic-subscription");
        report["account_id"] = json!("synthetic-anthropic-account");
        report["user_message_id"] = json!(format!("synthetic-user-{suffix}"));
        rig.report(&reference, report);
        assert_eq!(
            rig.queued(&reference).as_slice(),
            std::slice::from_ref(&attempt)
        );
        let mut transcript = opencode2_row(128, 256);
        transcript["tokens"]["cache"] = json!({"read": 65536, "write": 24576});
        rig.stored(&reference, &step, transcript);
        assert!(rig.queued(&reference).is_empty());
        assert_eq!(rig.store.payer_drain(&rig.payer).unwrap(), 1);

        // Read every stored column, not the in-memory row. Check the nullable columns
        // added since this sample was published, then compare its original projection.
        let mut stored = rig
            .payer_db
            .with_read(|conn| {
                let mut query = conn.prepare("SELECT * FROM payer_record WHERE attempt_id=?1")?;
                let columns: Vec<String> = query.column_names().map(str::to_owned).collect();
                query.query_row([&attempt], |row| {
                    let mut object = serde_json::Map::new();
                    for (index, name) in columns.iter().enumerate() {
                        let value = match row.get_ref(index)? {
                            ValueRef::Null => Value::Null,
                            ValueRef::Integer(value) => json!(value),
                            ValueRef::Text(value) => json!(std::str::from_utf8(value).unwrap()),
                            other => panic!("unexpected payer column type: {name}: {other:?}"),
                        };
                        object.insert(name.clone(), value);
                    }
                    Ok(Value::Object(object))
                })
            })
            .unwrap();
        assert_eq!(stored["request_kind"], "main");
        assert_eq!(stored["step_ref"], step);
        assert_eq!(stored["usage_json"], json!(expected));
        for column in ["admission_id", "run_id", "turn_id"]
            .into_iter()
            .chain(paid_credits_sample::LATER_COLUMNS)
        {
            assert_eq!(
                stored.as_object_mut().unwrap().remove(column),
                Some(Value::Null)
            );
        }
        let bytes = serde_json::to_vec_pretty(&stored).unwrap();
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(&bytes)));
        if rewrite {
            std::fs::create_dir_all(&root).unwrap();
            std::fs::write(root.join(name), &bytes).unwrap();
        } else {
            assert_eq!(std::fs::read(root.join(name)).unwrap(), bytes, "{name}");
        }
    }
    if rewrite {
        std::fs::write(root.join("SHA256SUMS"), sums).unwrap();
    } else {
        assert_eq!(
            std::fs::read_to_string(root.join("SHA256SUMS")).unwrap(),
            sums
        );
    }
}

fn kinds_of(rows: &[Row]) -> Vec<(String, String, Option<String>)> {
    rows.iter()
        .map(|row| {
            (
                row.attempt_id.clone(),
                row.request_kind.clone(),
                row.step_ref.clone(),
            )
        })
        .collect()
}

fn owned(rows: &[(&str, &str, Option<&str>)]) -> Vec<(String, String, Option<String>)> {
    rows.iter()
        .map(|(a, k, s)| (a.to_string(), k.to_string(), s.map(str::to_owned)))
        .collect()
}

/// The declaration is written before the write that records the session with its host
/// session returns, so it exists before the session's first request can go out; a record with
/// no host session yet declares nothing, and an adoption moves the owner.
#[test]
fn a_session_is_declared_in_the_write_that_records_it() {
    let rig = rig();
    rig.store
        .write("oc", |tx| {
            tx.put_session(&record("opencode2", None, "astrocyte-test"), 1)
        })
        .unwrap();
    assert_eq!(rig.declared(), [], "no host session yet, nothing to name");
    rig.session("oc", "opencode2", "ses_1");
    assert_eq!(
        rig.declared(),
        [(
            "opencode".into(),
            "ses_1".into(),
            Some("astrocyte-test".into())
        )],
        "declared, under the feed's host name, before any request of it"
    );
    rig.store
        .write("oc", |tx| {
            tx.put_session(&record("opencode2", Some("ses_1"), "adopter"), 2)
        })
        .unwrap();
    assert_eq!(
        rig.declared(),
        [("opencode".into(), "ses_1".into(), Some("adopter".into()))]
    );
    // A Claude Code session and a Pi head are declared the same way.
    rig.session("cc", "claude-code", "6f1c2a4e-0000-4000-8000-000000000001");
    rig.session("pi", "pi", "pi-session-1");
    let mut hosts: Vec<String> = rig.declared().into_iter().map(|(h, _, _)| h).collect();
    hosts.sort();
    assert_eq!(hosts, ["claude-code", "opencode", "pi"]);
}

/// A write that is rolled back changes nothing the payer store knows: neither who owns a
/// session nor whether it ended. The same change takes effect once a write of it commits.
#[test]
fn a_rolled_back_write_leaves_the_known_session_and_its_declaration() {
    let rig = rig();
    rig.session("oc", "opencode2", "ses_1");
    let adopted = record("opencode2", Some("ses_1"), "adopter");
    let mut ended = adopted.clone();
    ended["expired_at"] = json!(2);
    for refused in [&adopted, &ended] {
        let failed = rig.store.write("oc", |tx| {
            tx.put_session(refused, 2)?;
            Err::<(), _>(rusqlite::Error::InvalidQuery)
        });
        assert!(failed.is_err());
        let known = rig.payer.known("oc").unwrap();
        assert_eq!(known.owner.as_deref(), Some("astrocyte-test"));
        assert!(!known.done, "a live session's rows could be deleted");
        assert_eq!(
            rig.declared(),
            [(
                "opencode".into(),
                "ses_1".into(),
                Some("astrocyte-test".into())
            )]
        );
    }
    rig.store
        .write("oc", |tx| tx.put_session(&adopted, 3))
        .unwrap();
    assert_eq!(
        rig.payer.known("oc").unwrap().owner.as_deref(),
        Some("adopter")
    );
    assert_eq!(
        rig.declared(),
        [("opencode".into(), "ses_1".into(), Some("adopter".into()))]
    );
}

/// A removal ends its session for the payer store when it commits, and not when its erase
/// fails.
#[test]
fn a_removal_ends_the_known_session_only_when_it_commits() {
    let rig = rig();
    let remove = |reference: &str, fails: bool| {
        rig.store.remove(
            reference,
            crate::removals::RUNNER_SESSION,
            vec![reference.to_owned()],
            |tx| {
                let mut ended = record("opencode2", Some(reference), "astrocyte-test");
                ended["expired_at"] = json!(2);
                tx.put_session(&ended, 2)?;
                if fails {
                    return Err(rusqlite::Error::InvalidQuery);
                }
                Ok(())
            },
        )
    };
    rig.session("removed", "opencode2", "removed");
    rig.session("kept", "opencode2", "kept");
    remove("removed", false).unwrap();
    assert!(rig.payer.known("removed").unwrap().done);
    assert!(remove("kept", true).is_err());
    assert!(!rig.payer.known("kept").unwrap().done);
}

/// Sessions the runner recorded before the payer store opened are declared at start.
#[test]
fn sessions_recorded_before_the_store_opened_are_declared_at_start() {
    let rig = rig();
    *rig.store.payer.write().unwrap() = None;
    rig.session("oc", "opencode2", "ses_1");
    rig.store
        .write("gone", |tx| {
            let mut ended = record("opencode2", Some("ses_2"), "astrocyte-test");
            ended["ended_reason"] = json!("deleted");
            tx.put_session(&ended, 1)
        })
        .unwrap();
    assert_eq!(rig.declared(), []);
    for (reference, record) in rig.store.read("", |tx| tx.payer_records()).unwrap() {
        rig.payer.observe(&reference, &record);
    }
    assert_eq!(
        rig.declared(),
        [(
            "opencode".into(),
            "ses_1".into(),
            Some("astrocyte-test".into())
        )],
        "a finished session is not declared again"
    );
    assert!(rig.payer.known("gone").unwrap().done);
}

/// A stored row takes the queued report whose usage agrees, and its `step_ref` is the
/// row's message id; a row-less kind goes out at once and never enters the queue.
#[test]
fn an_opencode2_row_takes_the_report_whose_usage_agrees() {
    let rig = rig();
    rig.session("oc", "opencode2", "ses_1");
    rig.report(
        "oc",
        primary("p1", 1, "completed", Some(json!({"input": 5, "output": 6}))),
    );
    let mut title = stand_in("t1", "title", "completed");
    title["usage"] = json!({"input": 2, "output": 3});
    rig.report("oc", title);
    assert_eq!(rig.queued("oc"), ["p1"], "a title report is never queued");
    rig.stored("oc", "msg_1", opencode2_row(5, 6));
    assert_eq!(rig.queued("oc"), Vec::<String>::new());
    let rows = rig.outbox();
    assert_eq!(
        kinds_of(&rows),
        owned(&[("t1", "title", None), ("p1", "main", Some("msg_1"))])
    );
    assert_eq!(rows[1].harness, "opencode");
    assert_eq!(rows[1].session, "ses_1");
    assert_eq!(rows[1].usage_json, None);
    assert_eq!(
        rows[0].usage_json.as_deref(),
        Some(r#"{"usage":{"input_tokens":2,"output_tokens":3}}"#)
    );
}

/// A sign-in plugin's own charge basis is stored as the plugin sent it, through the
/// runner's intake and the payer store. Only the rows Thalamus makes itself (Claude Code's
/// gateway and every fork's) go without one.
#[tokio::test]
async fn a_plugin_reported_charge_basis_is_stored_as_sent() {
    let rig = rig();
    rig.session("oc", "opencode2", "ses_1");
    let mut report = primary("p1", 1, "completed", Some(json!({"input": 5, "output": 6})));
    report["charge_basis"] = json!("subscription_included");
    rig.report("oc", report);
    rig.stored("oc", "msg_1", opencode2_row(5, 6));
    assert_eq!(rig.store.payer_drain(&rig.payer).unwrap(), 1);
    let row = crate::runner::stopped_usage_samples::payer_row(&rig.payer, "p1", "main").await;
    assert_eq!(row["harness"], "opencode");
    assert_eq!(row["step_ref"], "msg_1");
    assert_eq!(row["charge_basis"], "subscription_included");
    // With THALAMUS_PAYER_NO_CHARGE_BASIS_SAMPLES set, the row is written there whole, as
    // the sample of a plugin-reported row.
    if let Some(dir) = std::env::var_os("THALAMUS_PAYER_NO_CHARGE_BASIS_SAMPLES") {
        crate::runner::stopped_usage_samples::write_sample(dir, "plugin-reported-main.json", &row);
    }
}

/// A row no queued report agrees with sends the oldest report out unmatched, with
/// neither `step_ref` nor usage, and the mismatch is counted.
#[test]
fn a_mismatched_row_sends_the_oldest_report_out_unmatched() {
    let rig = rig();
    rig.session("oc", "opencode2", "ses_1");
    rig.report(
        "oc",
        primary(
            "p1",
            1,
            "completed",
            Some(json!({"input": 5, "output": 6, "reasoning_included_in_output": false})),
        ),
    );
    rig.report(
        "oc",
        primary(
            "p2",
            1,
            "completed",
            Some(json!({"input": 7, "output": 8, "reasoning_included_in_output": false})),
        ),
    );
    rig.stored("oc", "msg_1", opencode2_row(5, 99));
    assert_eq!(kinds_of(&rig.outbox()), owned(&[("p1", "main", None)]));
    assert_eq!(rig.outbox()[0].usage_json, None);
    assert_eq!(rig.queued("oc"), ["p2"]);
    assert_eq!(rig.payer.mismatches(), 1);
}

/// The leftover rule. An aborted request that never got a row sits ahead of two requests
/// that did: each real row must still take its own report, and the aborted one goes out
/// as a failed request. Without leftovers going out, the aborted report would be matched
/// to the first row and every later match shifted by one.
#[test]
fn an_aborted_request_ahead_of_two_real_rows_leaves_both_matched() {
    let rig = rig();
    rig.session("oc", "opencode2", "ses_1");
    rig.report("oc", primary("aborted", 1, "aborted", None));
    rig.report(
        "oc",
        primary("p1", 1, "completed", Some(json!({"input": 5, "output": 6}))),
    );
    rig.report(
        "oc",
        primary("p2", 1, "completed", Some(json!({"input": 7, "output": 8}))),
    );
    rig.stored("oc", "msg_1", opencode2_row(5, 6));
    rig.stored("oc", "msg_2", opencode2_row(7, 8));
    assert_eq!(
        kinds_of(&rig.outbox()),
        owned(&[
            ("aborted", "failed_before_row", None),
            ("p1", "main", Some("msg_1")),
            ("p2", "main", Some("msg_2")),
        ])
    );
    assert_eq!(
        rig.outbox()[0].usage_json.as_deref(),
        Some(r#"{"usage":{}}"#)
    );
    assert_eq!(rig.payer.mismatches(), 0);
}

/// A row with no counts (a failed or stopped step) matches only when one request is
/// queued.
#[test]
fn a_zero_count_row_matches_only_a_lone_report() {
    let rig = rig();
    rig.session("oc", "opencode2", "ses_1");
    rig.report("oc", primary("p1", 1, "failed", None));
    rig.report("oc", primary("p2", 1, "failed", None));
    rig.stored("oc", "msg_1", opencode2_row(0, 0));
    assert_eq!(rig.outbox(), []);
    assert_eq!(rig.queued("oc"), ["p1", "p2"]);
    let lone = self::rig();
    lone.session("oc", "opencode2", "ses_1");
    lone.report("oc", primary("p1", 1, "failed", None));
    lone.stored("oc", "msg_1", opencode2_row(0, 0));
    assert_eq!(
        kinds_of(&lone.outbox()),
        owned(&[("p1", "main", Some("msg_1"))])
    );
}

/// A retried request is one group: its last attempt is the row's, the earlier one a
/// resend with its own usage.
#[test]
fn a_retried_request_is_one_group_its_first_attempt_a_resend() {
    let rig = rig();
    rig.session("oc", "opencode2", "ses_1");
    rig.report(
        "oc",
        primary("first", 1, "failed", Some(json!({"input": 5}))),
    );
    rig.report(
        "oc",
        primary(
            "second",
            2,
            "completed",
            Some(json!({"input": 5, "output": 6})),
        ),
    );
    rig.stored("oc", "msg_1", opencode2_row(5, 6));
    let rows = rig.outbox();
    assert_eq!(
        kinds_of(&rows),
        owned(&[
            ("first", "resend_first_attempt", None),
            ("second", "main", Some("msg_1")),
        ])
    );
    assert_eq!(
        rows[0].usage_json.as_deref(),
        Some(r#"{"usage":{"input_tokens":5}}"#)
    );
}

/// A Pi entry as Pi stores an assistant reply, with the provider's response id.
fn pi_row(response: &str) -> Value {
    json!({"type": "message", "id": "e1", "timestamp": "2026-11-10T00:00:00.000Z",
        "message": {"role": "assistant", "provider": "anthropic", "model": "claude-opus-5-5",
            "responseId": response, "usage": {"input": 5, "output": 6}}})
}

fn pi_step_ref(row: &Value) -> String {
    crate::runner::step_events::harness_step_ref(crate::runner::host::PI, row, "e1").unwrap()
}

fn credited_refusal_reports(host: &str) -> [Value; 3] {
    let dir = std::path::Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../thalamus-harness-module"
    ))
    .join("tests/fixtures/payer-refusal-2.18")
    .join(host)
    .join("credited-retry");
    [
        "01-refused-attempt.json",
        "02-credited-retry.json",
        "03-round-step.json",
    ]
    .map(|file| serde_json::from_slice(&std::fs::read(dir.join(file)).unwrap()).unwrap())
}

fn credited_refusal_transcript(host: &str) -> (String, Vec<(String, Value)>) {
    refusal_transcript(
        crate::tests::payer_refusal::NEXT_RELEASE,
        host,
        "credited-retry",
    )
}

/// The host session id and the assistant replies, with the keys their rows are stored
/// under, of one real-host capture published for `shape`.
fn refusal_transcript(
    shape: crate::tests::payer_refusal::Shape,
    host: &str,
    case: &str,
) -> (String, Vec<(String, Value)>) {
    let path = shape.pinned().join(host).join(format!("{case}.json"));
    let capture: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let native = capture["payer_record"][0]["session"]
        .as_str()
        .unwrap()
        .to_owned();
    let replies = if host == "oc2" {
        capture["session_message"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["type"] == "assistant")
            .map(|row| (row["id"].as_str().unwrap().to_owned(), row["data"].clone()))
            .collect()
    } else {
        capture["journal"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["message"]["role"] == "assistant")
            .map(|row| (pi_step_ref(row), row.clone()))
            .collect()
    };
    (native, replies)
}

fn assert_credited_refusal_replay(host: &str, harness: &str, order: [usize; 3], interleaved: bool) {
    let (native, replies) = credited_refusal_transcript(host);
    let [(retry_key, retry_reply), (round_key, round_reply)] = replies.try_into().unwrap();
    let reports = credited_refusal_reports(host);
    let rig = rig();
    let session = "credited-refusal";
    rig.session(session, harness, &native);
    let retry_reply_after = if interleaved { 0 } else { 1 };
    for (index, attempt) in order.into_iter().enumerate() {
        rig.report(session, reports[attempt].clone());
        if index == retry_reply_after {
            rig.stored(session, &retry_key, retry_reply.clone());
        }
    }
    rig.stored(session, &round_key, round_reply);
    rig.store.write(session, |tx| tx.payer_flush(None)).unwrap();

    let rows = rig.outbox();
    let attempt_id = |index: usize| reports[index]["attempt_id"].as_str().unwrap();
    let refused = (attempt_id(0), "resend_first_attempt", None);
    let retry = (attempt_id(1), "main", Some(retry_key.as_str()));
    let round = (attempt_id(2), "main", Some(round_key.as_str()));
    let expected = if interleaved && host == "pi" {
        [retry, round, refused]
    } else if interleaved {
        [retry, refused, round]
    } else {
        [refused, retry, round]
    };
    assert_eq!(kinds_of(&rows), owned(&expected), "{host}, order={order:?}");
    for row in &rows {
        assert_eq!(row.provider, "anthropic");
        if row.attempt_id == attempt_id(0) {
            assert_eq!(row.model, "claude-opus-5-5");
            let usage: Value = serde_json::from_str(row.usage_json.as_deref().unwrap()).unwrap();
            assert_eq!(
                usage,
                json!({"usage": {"input_tokens": 11, "output_tokens": 17,
                    "cached_input_tokens": 5, "cache_write_tokens": 222}})
            );
        } else {
            assert_eq!(row.model, "claude-opus-4-8");
            assert_eq!(row.usage_json, None);
        }
    }
    assert!(rig.queued(session).is_empty());
    assert_eq!(rig.payer.mismatches(), 0);

    if interleaved && host == "oc2" {
        use crate::tests::payer_refusal::{self, INTERLEAVED_CASE, NEXT_RELEASE};

        assert_eq!(rig.store.payer_drain(&rig.payer).unwrap(), 3);
        let capture = json!({"payer_record": payer_refusal::read_payer_rows(&rig.payer, &native)});
        if std::env::var_os("THALAMUS_PAYER_REFUSAL_SAMPLES").is_some() {
            payer_refusal::record(NEXT_RELEASE, host, INTERLEAVED_CASE, &capture, &[]);
        } else {
            let file = NEXT_RELEASE
                .pinned()
                .join(host)
                .join(format!("{INTERLEAVED_CASE}.json"));
            let pinned: Value = serde_json::from_slice(&std::fs::read(file).unwrap()).unwrap();
            assert_eq!(capture, pinned);
        }
    }
}

#[test]
fn opencode_credited_refusal_groups_queued_reports_in_either_order() {
    for order in [[0, 1, 2], [1, 0, 2]] {
        assert_credited_refusal_replay("oc2", "opencode2", order, false);
    }
}

#[test]
fn pi_credited_refusal_groups_queued_reports_in_either_order() {
    for order in [[0, 1, 2], [1, 0, 2]] {
        assert_credited_refusal_replay("pi", "pi", order, false);
    }
}

#[test]
fn opencode_credited_refusal_keeps_usage_when_the_retry_joined_first() {
    assert_credited_refusal_replay("oc2", "opencode2", [1, 0, 2], true);
}

#[test]
fn pi_credited_refusal_keeps_usage_when_the_retry_joined_first() {
    assert_credited_refusal_replay("pi", "pi", [1, 0, 2], true);
}

#[test]
fn opencode_a_late_refusal_counts_each_send_once() {
    use crate::tests::payer_refusal::{read_payer_rows, NEXT_RELEASE};

    for (case, retry_file, total, kind) in [
        (
            "credited-retry",
            "02-credited-retry.json",
            [20, 46, 282, 222],
            "resend_first_attempt",
        ),
        (
            "refused-no-retry",
            "02-failed-retry.json",
            [11, 17, 5, 222],
            "main",
        ),
    ] {
        let host = "oc2";
        let (native, replies) = refusal_transcript(NEXT_RELEASE, host, case);
        let (key, reply) = &replies[0];
        let dir = NEXT_RELEASE.inputs(host, case);
        let [refused, retry]: [Value; 2] = ["01-refused-attempt.json", retry_file]
            .map(|file| serde_json::from_slice(&std::fs::read(dir.join(file)).unwrap()).unwrap());
        let rig = rig();
        let session = "late-refusal";
        rig.session(session, "opencode2", &native);
        rig.report(session, retry);
        rig.stored(session, key, reply.clone());
        rig.report(session, refused.clone());
        rig.store.write(session, |tx| tx.payer_flush(None)).unwrap();
        assert_eq!(rig.store.payer_drain(&rig.payer).unwrap(), 2, "{case}");

        let rows = read_payer_rows(&rig.payer, &native);
        let tokens = &reply["tokens"];
        let mut billed = [
            tokens["input"].as_u64().unwrap(),
            tokens["output"].as_u64().unwrap(),
            tokens["cache"]["read"].as_u64().unwrap(),
            tokens["cache"]["write"].as_u64().unwrap(),
        ];
        for row in &rows {
            if let Some(usage_json) = row["usage_json"].as_str() {
                let usage: Value = serde_json::from_str(usage_json).unwrap();
                for (sum, field) in billed.iter_mut().zip([
                    "input_tokens",
                    "output_tokens",
                    "cached_input_tokens",
                    "cache_write_tokens",
                ]) {
                    *sum += usage["usage"][field].as_u64().unwrap_or(0);
                }
            }
        }
        assert_eq!(billed, total, "{case}: transcript plus payer usage");

        let refused_row = rows
            .iter()
            .find(|row| row["attempt_id"] == refused["attempt_id"])
            .unwrap();
        assert_eq!(refused_row["request_kind"], kind, "{case}");
        assert_eq!(
            refused_row["step_ref"].as_str(),
            (kind == "main").then_some(key.as_str()),
            "{case}"
        );
    }
}

#[test]
fn opencode_late_refusal_lookup_is_bounded_and_expires() {
    let rig = rig();
    let session = "oc";
    rig.session(session, "opencode2", "ses_1");
    for i in 1..=9 {
        rig.clock.store(1_000 + i, Ordering::SeqCst);
        let mut row = opencode2_row(i, 1);
        row["finish"] = json!("content-filter");
        rig.stored(session, &format!("msg_{i}"), row);
    }
    rig.stored(session, "normal", opencode2_row(10, 1));

    let waiting = || {
        rig.store
            .read(session, |tx| {
                tx.tx.query_row(
                    "SELECT COUNT(*) FROM harness_runner_payer_awaiting WHERE session_ref=?1",
                    [session],
                    |row| row.get::<_, i64>(0),
                )
            })
            .unwrap()
    };
    assert_eq!(waiting(), 8);
    // Drop the second row at the quiet-window boundary; the first was already evicted.
    rig.clock
        .store(1_002 + crate::payer::WAIT_MS, Ordering::SeqCst);
    rig.store
        .write(session, |tx| tx.payer_flush(Some(1_002)))
        .unwrap();
    assert_eq!(waiting(), 7);

    for (id, input) in [("evicted", 1), ("expired", 2), ("match", 9), ("normal", 10)] {
        let mut report = primary(
            id,
            1,
            "completed",
            Some(json!({"input": input, "output": 1})),
        );
        report["fallback"] = json!({"host_request_id": id, "role": "refused"});
        rig.report(session, report);
    }
    assert_eq!(
        kinds_of(&rig.outbox()),
        owned(&[("match", "main", Some("msg_9"))])
    );
    assert_eq!(rig.queued(session), ["evicted", "expired", "normal"]);
    assert_eq!(waiting(), 6);
}

/// Anthropic Auth 2.18.0 reports a refused send before it sends the retry, and a retry
/// that fails before any response reports at once, so the two reports can reach the
/// module in either order. 2.18.0's reports carry no `fallback` member: the retry
/// (attempt 2) arriving first starts a request group of its own, and the refused send
/// (attempt 1) starts another. The host stores the refusal as its reply.
///
/// What is recorded: the refused send is the `main` row of the stored refusal, whose
/// transcript row holds its counts, and the failed retry is a `failed_before_row` with
/// unknown usage, as it reported none. On OpenCode the retry goes out as a leftover when
/// the refusal's row takes the newer group; on Pi it waits for the flush.
#[test]
fn a_2_18_0_failed_retry_reported_before_its_refusal_keeps_the_refusals_usage() {
    use crate::tests::payer_refusal::RELEASED_2_18_0;

    for (host, harness) in [("oc2", "opencode2"), ("pi", "pi")] {
        let dir = RELEASED_2_18_0.inputs(host, "refused-no-retry");
        let [refused, failed]: [Value; 2] = ["01-refused-attempt.json", "02-failed-retry.json"]
            .map(|file| serde_json::from_slice(&std::fs::read(dir.join(file)).unwrap()).unwrap());
        assert!(refused.get("fallback").is_none() && failed.get("fallback").is_none());
        assert_eq!(
            (refused["attempt"].clone(), failed["attempt"].clone()),
            (json!(1), json!(2))
        );
        let (native, replies) = refusal_transcript(RELEASED_2_18_0, host, "refused-no-retry");
        let [(key, reply)] = replies.try_into().unwrap();
        let rig = rig();
        let session = "failed-retry-first";
        rig.session(session, harness, &native);
        rig.report(session, failed.clone());
        rig.report(session, refused.clone());
        rig.stored(session, &key, reply);
        rig.store.write(session, |tx| tx.payer_flush(None)).unwrap();

        let rows = rig.outbox();
        let refused_row = (
            refused["attempt_id"].as_str().unwrap(),
            "main",
            Some(key.as_str()),
        );
        let failed_row = (
            failed["attempt_id"].as_str().unwrap(),
            "failed_before_row",
            None,
        );
        let expected = if host == "pi" {
            [refused_row, failed_row]
        } else {
            [failed_row, refused_row]
        };
        assert_eq!(kinds_of(&rows), owned(&expected), "{host}");
        for row in &rows {
            assert_eq!(row.provider, "anthropic", "{host}");
            if row.attempt_id == refused["attempt_id"] {
                assert_eq!(
                    (row.model.as_str(), row.outcome.as_deref()),
                    ("claude-opus-5-5", Some("completed")),
                    "{host}"
                );
                // The transcript row the refusal became supplies its counts.
                assert_eq!(row.usage_json, None, "{host}");
            } else {
                assert_eq!(
                    (row.model.as_str(), row.outcome.as_deref()),
                    ("claude-opus-4-8", Some("failed")),
                    "{host}"
                );
                assert_eq!(row.usage_json.as_deref(), Some(r#"{"usage":{}}"#), "{host}");
            }
        }
        assert!(rig.queued(session).is_empty(), "{host}");
        assert_eq!(rig.payer.mismatches(), 0, "{host}");
    }
}

#[test]
fn opencode_a_late_refusal_cannot_take_a_normal_reply_with_identical_counts() {
    let (native, replies) = credited_refusal_transcript("oc2");
    let [(retry_key, retry_reply), (round_key, mut round_reply)] = replies.try_into().unwrap();
    let [refused, retry, mut round] = credited_refusal_reports("oc2");
    let rig = rig();
    let session = "credited-refusal";
    rig.session(session, "opencode2", &native);
    rig.report(session, retry.clone());
    rig.stored(session, &retry_key, retry_reply);
    rig.report(session, refused.clone());
    round["usage"] = refused["usage"].clone();
    rig.report(session, round.clone());
    assert_eq!(round_reply["finish"], "stop");
    round_reply["tokens"] = json!({"input": 11, "output": 17, "reasoning": 0,
        "cache": {"read": 5, "write": 222}});
    rig.stored(session, &round_key, round_reply);
    rig.store.write(session, |tx| tx.payer_flush(None)).unwrap();

    let rows = rig.outbox();
    assert_eq!(
        kinds_of(&rows),
        owned(&[
            (
                retry["attempt_id"].as_str().unwrap(),
                "main",
                Some(&retry_key)
            ),
            (
                refused["attempt_id"].as_str().unwrap(),
                "resend_first_attempt",
                None
            ),
            (
                round["attempt_id"].as_str().unwrap(),
                "main",
                Some(&round_key)
            ),
        ])
    );
    assert_eq!(rows[1].model, "claude-opus-5-5");
    let usage: Value = serde_json::from_str(rows[1].usage_json.as_deref().unwrap()).unwrap();
    assert_eq!(
        usage,
        json!({"usage": {"input_tokens": 11, "output_tokens": 17,
            "cached_input_tokens": 5, "cache_write_tokens": 222}})
    );
}

#[test]
fn opencode_a_zero_count_normal_reply_cannot_take_a_refused_report() {
    let rig = rig();
    rig.session("oc", "opencode2", "ses_1");
    let mut report = primary(
        "refused",
        1,
        "completed",
        Some(json!({"input": 0, "output": 0})),
    );
    report["fallback"] = json!({"host_request_id": "host-request", "role": "refused"});
    rig.report("oc", report);
    let mut row = opencode2_row(0, 0);
    row["finish"] = json!("stop");
    rig.stored("oc", "msg_1", row);
    rig.store.write("oc", |tx| tx.payer_flush(None)).unwrap();

    let rows = rig.outbox();
    assert_eq!(
        kinds_of(&rows),
        owned(&[("refused", "resend_first_attempt", None)])
    );
    assert_eq!(
        rows[0].usage_json.as_deref(),
        Some(r#"{"usage":{"input_tokens":0,"output_tokens":0}}"#)
    );
}

#[test]
fn a_balance_refusal_keeps_its_own_key_before_or_after_the_successful_reply() {
    for harness in ["pi", "opencode2"] {
        for order in [[0, 1, 2], [1, 0, 2], [1, 2, 0]] {
            let rig = rig();
            rig.session("chat", harness, "synthetic");
            let mut first = json!({"kind":"billing","attempt_id":"attempt-a","request_kind":"primary",
                "credential_id":"key-a","account_id":"a","provider":"deepseek","model":"example",
                "outcome":"failed","status":402,"billing_exhausted":true});
            let mut second = json!({"kind":"billing","attempt_id":"attempt-b","request_kind":"primary",
                "credential_id":"key-b","account_id":"b","provider":"deepseek","model":"example",
                "outcome":"completed","status":200,"usage":{"input":5,"output":6}});
            let (mid, reply) = if harness == "pi" {
                second["provider_response_id"] = json!("msg_b");
                let mut reply = pi_row("msg_b");
                reply["message"]["provider"] = json!("deepseek");
                reply["message"]["model"] = json!("example");
                ("e1", reply)
            } else {
                first["attempt"] = json!(1);
                second["attempt"] = json!(2);
                ("msg_b", opencode2_row(5, 6))
            };
            for event in order {
                match event {
                    0 => rig.report("chat", first.clone()),
                    1 => rig.report("chat", second.clone()),
                    _ => rig.stored("chat", mid, reply.clone()),
                }
            }
            let mut rows = rig.outbox();
            rows.sort_by(|a, b| a.attempt_id.cmp(&b.attempt_id));
            assert_eq!(rows.len(), 2, "{harness} {order:?}: {rows:?}");
            assert_eq!(rows[0].auth_selection, "key-a");
            assert_eq!(rows[0].request_kind, "failed_before_row");
            assert!(rows[0].step_ref.is_none());
            assert_eq!(rows[1].auth_selection, "key-b");
            assert_eq!(rows[1].request_kind, "main");
            assert_eq!(
                rows[1].step_ref,
                Some(if harness == "pi" {
                    pi_step_ref(&reply)
                } else {
                    mid.into()
                })
            );
            assert!(rig.queued("chat").is_empty());
        }
    }
}

/// On Pi the report and its row are tied by the provider's response id, whichever comes
/// first. A report that comes after its row still gets the row's key.
#[test]
fn a_pi_report_matches_its_row_in_either_order() {
    let rig = rig();
    rig.session("pi", "pi", "pi-session-1");
    // The row first: it waits for its report.
    let late = pi_row("msg_late");
    rig.stored("pi", "e1", late.clone());
    assert_eq!(rig.outbox(), []);
    let mut report = primary("late", 1, "completed", None);
    report["provider_response_id"] = json!("msg_late");
    rig.report("pi", report);
    let key = pi_step_ref(&late);
    assert_eq!(
        kinds_of(&rig.outbox()),
        owned(&[("late", "main", Some(key.as_str()))])
    );
    // The report first: the row takes it when it is stored, never by order.
    let mut early = primary("early", 1, "completed", None);
    early["provider_response_id"] = json!("msg_early");
    rig.report("pi", early);
    let mut other = primary("other", 1, "completed", None);
    other["provider_response_id"] = json!("msg_other");
    rig.report("pi", other);
    let row = pi_row("msg_early");
    rig.stored("pi", "e1", row.clone());
    let rows = rig.outbox();
    assert_eq!(rows[1].attempt_id, "early");
    assert_eq!(rows[1].step_ref, Some(pi_step_ref(&row)));
    assert_eq!(rig.queued("pi"), ["other"]);
}

/// Reports still waiting after the readers' quiet window, and every report of a session
/// whose lifetime is retired, go out as leftovers.
#[test]
fn overdue_and_retired_reports_go_out_as_leftovers() {
    let rig = rig();
    rig.session("oc", "opencode2", "ses_1");
    rig.report(
        "oc",
        primary("old", 1, "completed", Some(json!({"input": 1}))),
    );
    rig.clock.store(5_000, Ordering::SeqCst);
    rig.report("oc", primary("new", 1, "cut", Some(json!({"input": 2}))));
    rig.store
        .write("oc", |tx| tx.payer_flush(Some(1_000)))
        .unwrap();
    assert_eq!(kinds_of(&rig.outbox()), owned(&[("old", "main", None)]));
    assert_eq!(rig.queued("oc"), ["new"]);
    rig.store
        .write("oc", |tx| tx.erase_session_tables())
        .unwrap();
    assert_eq!(
        kinds_of(&rig.outbox()),
        owned(&[("old", "main", None), ("new", "failed_before_row", None)])
    );
    assert_eq!(rig.queued("oc"), Vec::<String>::new());
}

/// A chat moves to another computer while a request of it still waits for its step. This
/// computer made the request and bills it, also after a restart, and nobody else waits for it.
#[test]
fn a_chat_that_moved_away_is_still_billed_here_and_holds_up_no_other() {
    let mut rig = rig();
    for reference in ["moved", "other"] {
        rig.session(reference, "opencode2", reference);
        rig.report(reference, primary(reference, 1, "completed", None));
    }
    rig.stored("moved", "waits", opencode2_row(1, 1));
    let db = rig.store.cuts.db.clone();
    db.with_conn_fenced(|tx| {
        tx.execute_batch(
            "INSERT INTO runner_move_cut VALUES ('cut','[]','released');
             INSERT INTO runner_move_freeze VALUES ('moved','cut','s','moved');",
        )
    })
    .unwrap();
    rig.store = Store::open(db).unwrap();
    rig.start(ALL);
    let write = rig.store.write("moved", |tx| tx.payer_flush(None));
    assert!(write.is_err(), "the chat isn't closed");

    rig.store.payer_settle_due(2_000).unwrap();
    let billed = kinds_of(&rig.outbox());
    let kind = |id| (id, "main", None);
    assert_eq!(billed, owned(&[kind("moved"), kind("other")]));
    assert!(rig.queued("moved").is_empty());
    assert!(rig.due(2_000).is_empty());
}

impl Rig {
    /// Record a run of `reference` in `state` that began at `started_at`, or move it to
    /// `state`.
    fn run(&self, reference: &str, run: &str, state: &str, started_at: u64) {
        let summary = json!({"state": state, "started_at": started_at, "lineage": "l"});
        self.store
            .write(reference, |tx| {
                tx.tx.execute(
                    "INSERT OR REPLACE INTO harness_runner_run(session_ref,run_id,seq,record,summary)
                     VALUES(?1,?2,1,'{}',?3)",
                    rusqlite::params![reference, run, summary.to_string()],
                )?;
                Ok(())
            })
            .unwrap();
    }

    /// The sessions a payer round would write to, with `cutoff` as its age limit.
    fn due(&self, cutoff: u64) -> Vec<String> {
        self.store.read("", |tx| tx.payer_due(cutoff)).unwrap()
    }
}

/// A request whose run is still under way is not given up for its age. OpenCode 2 stores
/// a reply as finished only when the reply's tool calls have ended, so a reply that ends
/// in a long tool call gets its row long after the wait; given up before that, its call
/// is billed with no payer. The request takes its row when the row comes, a session
/// waiting only on such a request is not written to at each round, and once the run has
/// ended age decides again. A request from before the run is given up as before.
#[test]
fn a_request_of_a_run_under_way_is_not_given_up_for_its_age() {
    let rig = rig();
    rig.session("oc", "opencode2", "ses_1");
    rig.report(
        "oc",
        primary("earlier", 1, "completed", Some(json!({"input": 1}))),
    );
    rig.run("oc", "run_1", "active", 2_000);
    rig.clock.store(3_000, Ordering::SeqCst);
    rig.report(
        "oc",
        primary(
            "in_run",
            1,
            "completed",
            Some(json!({"input": 5, "output": 6})),
        ),
    );
    // Both reports are past the age limit; only the one from before the run goes out.
    assert_eq!(rig.due(10_000), ["oc"]);
    rig.store
        .write("oc", |tx| tx.payer_flush(Some(10_000)))
        .unwrap();
    assert_eq!(kinds_of(&rig.outbox()), owned(&[("earlier", "main", None)]));
    assert_eq!(rig.queued("oc"), ["in_run"]);
    assert_eq!(rig.due(10_000), Vec::<String>::new());
    // The reply is stored when its tool call ends, and the request takes it.
    rig.stored("oc", "msg_1", opencode2_row(5, 6));
    assert_eq!(
        kinds_of(&rig.outbox()),
        owned(&[("earlier", "main", None), ("in_run", "main", Some("msg_1"))])
    );
    // A request whose row never comes is given up once its run has ended.
    rig.report("oc", primary("lost", 1, "cut", Some(json!({"input": 9}))));
    assert_eq!(rig.due(10_000), Vec::<String>::new());
    rig.run("oc", "run_1", "completed", 2_000);
    assert_eq!(rig.due(10_000), ["oc"]);
    rig.store
        .write("oc", |tx| tx.payer_flush(Some(10_000)))
        .unwrap();
    assert_eq!(rig.queued("oc"), Vec::<String>::new());
    assert_eq!(
        kinds_of(&rig.outbox())[2],
        ("lost".to_owned(), "failed_before_row".to_owned(), None)
    );
}

/// The gateway's report names the transcript entry by its `request-id`; a request the
/// provider refused is a failed call with no counts.
#[test]
fn a_claude_code_report_names_its_request_id() {
    let rig = rig();
    rig.session("cc", "claude-code", "6f1c2a4e-0000-4000-8000-000000000001");
    let mut answered = primary("ok", 1, "completed", None);
    answered["provider_request_id"] = json!("req_011");
    answered.as_object_mut().unwrap().remove("charge_basis");
    rig.report("cc", answered);
    let mut refused = primary("refused", 1, "failed", None);
    refused["status"] = json!(429);
    rig.report("cc", refused);
    let rows = rig.outbox();
    assert_eq!(
        kinds_of(&rows),
        owned(&[
            ("ok", "main", Some("req_011")),
            ("refused", "failed_before_row", None),
        ])
    );
    assert_eq!(rows[0].harness, "claude-code");
    assert_eq!(rows[0].session, "6f1c2a4e-0000-4000-8000-000000000001");
    assert_eq!(rows[0].charge_basis, None);
    assert_eq!(rows[1].usage_json.as_deref(), Some(r#"{"usage":{}}"#));
}

/// An upstream that drops the `request-id` header still leaves a joinable row: the step
/// key is the reply's message id, and the request-id column stays empty. The header wins
/// when both are there.
#[test]
fn a_claude_code_report_without_a_request_id_names_its_message_id() {
    let rig = rig();
    rig.session("cc", "claude-code", "6f1c2a4e-0000-4000-8000-000000000001");
    let mut bare = primary("bare", 1, "completed", None);
    bare.as_object_mut().unwrap().remove("provider_request_id");
    bare["provider_response_id"] = json!("msg_01bare");
    rig.report("cc", bare);
    let mut both = primary("both", 1, "completed", None);
    both["provider_request_id"] = json!("req_012");
    both["provider_response_id"] = json!("msg_01both");
    rig.report("cc", both);
    let rows = rig.outbox();
    assert_eq!(
        kinds_of(&rows),
        owned(&[
            ("bare", "main", Some("msg_01bare")),
            ("both", "main", Some("req_012")),
        ])
    );
    assert_eq!(rows[0].provider_request_id, None);
    assert_eq!(rows[0].provider_response_id.as_deref(), Some("msg_01bare"));
}

/// The rows the payer store holds: attempt, kind, step key, host and session.
fn written(rig: &Rig) -> Vec<(String, String, Option<String>, String, String)> {
    rig.payer
        .store()
        .with_read(|c| {
            c.prepare(
                "SELECT attempt_id, request_kind, step_ref, harness, session FROM payer_record ORDER BY seq",
            )?
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)))?
            .collect()
        })
        .unwrap()
}

/// A host the configuration doesn't declare (`payer.declare`) gets no `payer_session` row,
/// so Astrocyte never holds its calls waiting for payer rows, but the reports that do come
/// from it are matched and written as payer rows all the same.
#[test]
fn an_undeclared_host_writes_its_rows_but_no_declaration() {
    let rig = rig_declaring(&["claude-code"]);
    rig.session("oc", "opencode2", "ses_1");
    rig.session("cc", "claude-code", "6f1c2a4e-0000-4000-8000-000000000001");
    let hosts =
        |rig: &Rig| -> Vec<String> { rig.declared().into_iter().map(|(h, _, _)| h).collect() };
    assert_eq!(hosts(&rig), ["claude-code"], "only the declared host");
    rig.report(
        "oc",
        primary("p1", 1, "completed", Some(json!({"input": 5, "output": 6}))),
    );
    rig.stored("oc", "msg_1", opencode2_row(5, 6));
    let mut title = stand_in("t1", "title", "completed");
    title["usage"] = json!({"input": 2});
    rig.report("oc", title);
    assert_eq!(rig.store.payer_drain(&rig.payer).unwrap(), 2);
    assert_eq!(
        written(&rig),
        [
            (
                "p1".into(),
                "main".into(),
                Some("msg_1".into()),
                "opencode".into(),
                "ses_1".into()
            ),
            (
                "t1".into(),
                "title".into(),
                None,
                "opencode".into(),
                "ses_1".into()
            ),
        ],
        "its rows are written all the same"
    );
    assert_eq!(rig.outbox(), [], "the outbox is empty once written");
    assert_eq!(hosts(&rig), ["claude-code"], "and still no declaration");
}

/// A host added to `payer.declare` has its live sessions declared at the start that adds
/// it, by the same pass that declares existing sessions; a finished session is not
/// declared, and a session recorded later is declared in the write that records it.
#[test]
fn adding_a_host_declares_its_live_sessions_at_the_start_that_adds_it() {
    let mut rig = rig_declaring(&["claude-code"]);
    rig.session("oc", "opencode2", "ses_1");
    rig.store
        .write("gone", |tx| {
            let mut ended = record("opencode2", Some("ses_2"), "astrocyte-test");
            ended["ended_reason"] = json!("deleted");
            tx.put_session(&ended, 1)
        })
        .unwrap();
    rig.session("pi", "pi", "pi-session-1");
    assert_eq!(rig.declared(), []);
    rig.start(&["claude-code", "opencode"]);
    assert_eq!(
        rig.declared(),
        [(
            "opencode".into(),
            "ses_1".into(),
            Some("astrocyte-test".into())
        )],
        "the live OpenCode 2 session is declared at start, the Pi head still isn't"
    );
    rig.session("later", "opencode2", "ses_3");
    let sessions: Vec<String> = rig.declared().into_iter().map(|(_, s, _)| s).collect();
    assert_eq!(sessions, ["ses_1", "ses_3"]);
}

#[test]
fn a_fork_primary_joins_its_childs_stored_answer() {
    use crate::runner::fork::{AskRecord, Flight, ForkRecord};
    let rig = rig();
    rig.session("head", "opencode2", "ses_head");
    let child_ref = rig.fork("head", "ses_child");
    assert!(rig.declared().contains(&(
        "opencode".into(),
        "ses_child".into(),
        Some("astrocyte-test".into())
    )));
    rig.report(
        &child_ref,
        primary(
            "fork-attempt",
            1,
            "completed",
            Some(json!({"input": 10, "output": 5})),
        ),
    );
    assert_eq!(rig.queued(&child_ref), ["fork-attempt"]);
    let fork: ForkRecord = rig
        .store
        .read("head", |tx| tx.fork("fork_test"))
        .unwrap()
        .unwrap();
    let ask: AskRecord = serde_json::from_value(json!({
        "question":"side", "attempts":1,
        "flight":{"attempt":1,"run_id":"side-run","question_mid":"side","steps":1,
            "budget_hold":{"hold_id":"fork-hold","expires_at_ms":2000000,"admission_id":"fork-admission"}},
    })).unwrap();
    let flight = Flight::of(
        &fork,
        "side",
        ask.flight.as_ref().unwrap(),
        json!({}),
        json!({}),
    );
    rig.store
        .write("head", |tx| tx.put_fork_ask(&fork.fork_id, "side", &ask))
        .unwrap();
    let mut row = opencode2_row(10, 5);
    row["type"] = json!("assistant");
    row["id"] = json!("msg_child_answer");
    rig.store
        .write(&child_ref, |tx| {
            tx.payer_on_fork_rows(&[row], Some(&flight))
        })
        .unwrap();
    let rows = rig.outbox();
    assert_eq!(
        kinds_of(&rows),
        owned(&[("fork-attempt", "main", Some("msg_child_answer"))])
    );
    assert_eq!(rows[0].session, "ses_child");
    assert_eq!(rows[0].harness, "opencode");
    assert_eq!(rows[0].admission_id.as_deref(), Some("fork-admission"));
    assert!(rows[0].run_id.is_none());
    assert!(rig.queued(&child_ref).is_empty());
}

#[test]
fn an_undeclared_parent_does_not_declare_its_fork_but_records_its_spend() {
    let rig = rig_declaring(&["claude-code"]);
    rig.session("head", "opencode2", "ses_head");
    let child_ref = rig.fork("head", "ses_child");
    assert!(rig.declared().is_empty());
    rig.report(&child_ref, stand_in("warm-child", "keep_warm", "completed"));
    let rows = rig.outbox();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].session, "ses_child");
    assert_eq!(rows[0].harness, "opencode");
}

#[test]
fn a_fork_without_a_stored_answer_records_a_failed_request() {
    let rig = rig();
    rig.session("head", "opencode2", "ses_head");
    let child_ref = rig.fork("head", "ses_child");
    rig.report(&child_ref, primary("fork-failed", 1, "failed", None));
    rig.fork_answer(&child_ref, &[]);
    assert_eq!(
        kinds_of(&rig.outbox()),
        owned(&[("fork-failed", "failed_before_row", None)])
    );
    assert!(rig.queued(&child_ref).is_empty());
}

#[test]
fn replaying_an_outbox_entry_already_in_payer_is_idempotent() {
    let rig = rig();
    rig.session("head", "opencode2", "ses_head");
    rig.report(
        "head",
        stand_in("restored-attempt", "keep_warm", "completed"),
    );
    let rows = rig.outbox();
    assert_eq!(rows.len(), 1);
    assert_eq!(rig.payer.insert(&rows).unwrap(), 1);
    assert_eq!(rig.store.payer_drain(&rig.payer).unwrap(), 0);
    assert!(rig.outbox().is_empty());
    let count: u64 = rig
        .payer
        .store()
        .with_read(|c| {
            c.query_row(
                "SELECT COUNT(*) FROM payer_record WHERE attempt_id='restored-attempt'",
                [],
                |r| read_u64(r, 0),
            )
        })
        .unwrap();
    assert_eq!(count, 1);
    assert_eq!(
        rig.payer.attempt_ids_reused(),
        0,
        "the same request written again is a replay, not a reused id"
    );
}

/// A reporter whose attempt ids start again (a counter that restarts with its process,
/// say) offers an id a second time for another session's request. The first row stays,
/// the second request gets none, and health counts it: nothing else would show that a
/// request lost its billing row.
#[test]
fn an_attempt_id_offered_for_another_request_is_counted_and_not_written() {
    let rig = rig();
    rig.session("head", "opencode2", "ses_head");
    rig.report("head", stand_in("attempt-1", "keep_warm", "completed"));
    let first = rig.outbox();
    assert_eq!(rig.payer.insert(&first).unwrap(), 1);
    let mut second = first.clone();
    second[0].session = "ses_other".into();
    assert_eq!(rig.payer.insert(&second).unwrap(), 0);
    assert_eq!(rig.payer.attempt_ids_reused(), 1);
    assert_eq!(rig.payer.health_detail()["attempt_ids_reused"], 1);
    let stored: (u64, String) = rig
        .payer
        .store()
        .with_read(|c| {
            c.query_row(
                "SELECT COUNT(*), MAX(session) FROM payer_record WHERE attempt_id='attempt-1'",
                [],
                |r| Ok((read_u64(r, 0)?, r.get(1)?)),
            )
        })
        .unwrap();
    assert_eq!(stored.0, 1, "a row is never written over");
    assert_ne!(stored.1, "ses_other", "the first request keeps its row");
}

#[test]
fn payer_mismatches_are_visible_in_health_without_degrading_it() {
    let rig = rig();
    let fixture = crate::runner::stand_in::fixture();
    *fixture.runner.store.payer.write().unwrap() = Some(rig.payer.clone());
    let health = crate::health::Health::default();
    health.storage(None);
    health.connected(true);
    health.runner(&fixture.runner);
    assert_eq!(
        health.report().2["payer"],
        json!({
            "usage_mismatches": 0, "last_usage_mismatch_at_ms": null,
            "attempt_ids_reused": 0, "last_attempt_id_reused_at_ms": null,
            "steps_without_cache": {"no_report_yet": 0, "report_without_cache": 0},
        })
    );
    rig.session("head", "opencode2", "ses_head");
    for (id, at) in [("mismatch-one", 2_000), ("mismatch-two", 3_000)] {
        rig.clock.store(at, Ordering::SeqCst);
        rig.report(
            "head",
            primary(id, 1, "completed", Some(json!({"input": 10}))),
        );
        rig.stored("head", id, opencode2_row(20, 5));
    }
    let (status, reason, detail) = health.report();
    assert_eq!(status, subc_protocol::session::HealthStatus::Ok);
    assert_eq!(reason, None);
    assert_eq!(
        detail["payer"],
        json!({
            "usage_mismatches": 2, "last_usage_mismatch_at_ms": 3_000,
            "attempt_ids_reused": 0, "last_attempt_id_reused_at_ms": null,
            "steps_without_cache": {"no_report_yet": 0, "report_without_cache": 0},
        })
    );
}

/// A warm the Claude Code gateway sends (`claude_code::gateway::payer::warm`) is its own
/// payer row on the session's native Claude Code id, with no step to join. Its `usage_json`
/// holds the token counts Astrocyte prices; a warm the provider answered from cache
/// records those cached tokens as `cached_input_tokens`.
#[test]
fn a_claude_code_warm_is_its_own_payer_row() {
    const NATIVE: &str = "6f1c2a4e-0000-4000-8000-000000000001";
    let rig = rig();
    rig.session("cc", "claude-code", NATIVE);
    // The members `payer::warm` writes for a warm the provider answered.
    rig.report(
        "cc",
        json!({
            "kind": "billing", "attempt_id": "warm-1", "request_kind": "keep_warm",
            "credential_id": "cred-1", "account_id": "acct-1", "provider": "anthropic",
            "model": "claude-opus-5-5", "status": 200, "attempt": 1, "outcome": "completed",
            "provider_request_id": "req_warm1",
            "usage": {"input": 3, "output": 0, "cache_read": 100_000, "cache_write": 0},
            "cache": {"ttl_ms": 3_600_000, "warming": {"on": true}},
        }),
    );
    assert_eq!(rig.store.payer_drain(&rig.payer).unwrap(), 1);
    let row: Value = rig
        .payer
        .store()
        .with_read(|c| {
            c.query_row(
                "SELECT json_object('attempt_id', attempt_id, 'seq', seq,
                     'incarnation', (SELECT value FROM payer_meta WHERE key = 'incarnation'),
                     'harness', harness, 'session', session,
                     'request_kind', request_kind, 'step_ref', step_ref,
                     'recorded_at_ms', recorded_at_ms, 'provider', provider, 'model', model,
                     'charge_basis', charge_basis, 'auth_selection', auth_selection,
                     'account_ref', account_ref, 'outcome', outcome,
                     'provider_request_id', provider_request_id,
                     'provider_response_id', provider_response_id, 'usage_json', usage_json)
                 FROM payer_record",
                [],
                |r| r.get::<_, String>(0),
            )
        })
        .map(|text| serde_json::from_str(&text).unwrap())
        .unwrap();
    assert_eq!(row["harness"], "claude-code");
    assert_eq!(row["session"], NATIVE);
    assert_eq!(row["request_kind"], "keep_warm");
    assert_eq!(row["step_ref"], Value::Null);
    let usage: Value = serde_json::from_str(row["usage_json"].as_str().unwrap()).unwrap();
    assert_eq!(usage["usage"]["cached_input_tokens"], 100_000);
    assert_eq!(usage["usage"]["input_tokens"], 3);
    // Astrocyte decodes this row from a recorded sample.
    if let Some(path) = std::env::var_os("THALAMUS_RECORD_KEEP_WARM_PAYER_ROW") {
        let bytes = serde_json::to_string_pretty(&row).unwrap() + "\n";
        std::fs::write(path, bytes).unwrap();
    }
}
