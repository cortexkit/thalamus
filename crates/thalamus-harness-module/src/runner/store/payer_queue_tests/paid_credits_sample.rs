use super::{runs_sample::rows, *};

fn bill(id: &str, choice_marked: bool, plugin_repeats: bool, kind: &str, outcome: &str) -> Report {
    let mut wire = json!({
        "kind":"billing", "attempt_id":id, "request_kind":kind,
        "credential_id":"chatgpt:openai:example", "account_id":"example-plan",
        "provider":"openai", "model":"example-model", "outcome":outcome,
        "attempt":1, "charge_basis":"subscription_included",
        "usage":{"input":13,"output":2},
        "provider_paid_credits":false,
    });
    if choice_marked && plugin_repeats {
        wire["paid_credits"] = json!(true);
    }
    let Read::Billing(report) = Report::read(&wire) else {
        panic!("expected a billing report");
    };
    *report
}

fn record_rows(store: &cortexkit_store::SqliteStore) -> Vec<Value> {
    store
        .with_read(|conn| rows(conn, "SELECT * FROM payer_record ORDER BY seq"))
        .unwrap()
}

#[test]
fn payer_paid_credits_off_leaves_the_schema_and_rows_unchanged() {
    let snapshot = |echoes| {
        let rig = rig();
        rig.session("head", "opencode2", "synthetic-head");
        let bill = bill("same-attempt", true, echoes, "primary", "completed");
        let row = Row::main(
            &bill,
            "opencode",
            "synthetic-head",
            Some("synthetic-entry".into()),
        );
        assert_eq!(rig.payer.insert(&[row]).unwrap(), 1);
        let schema = rig
            .payer_db
            .with_read(|conn| rows(conn, "SELECT name, sql FROM sqlite_schema ORDER BY name"))
            .unwrap();
        assert!(schema.iter().all(|obj| !obj["sql"]
            .as_str()
            .unwrap_or_default()
            .contains("paid_credits")));
        assert!(schema
            .iter()
            .all(|obj| !obj["sql"].as_str().unwrap_or_default().contains("sign_in_")));
        (schema, record_rows(&rig.payer_db))
    };
    assert_eq!(snapshot(true), snapshot(false));
}

#[test]
fn payer_paid_credits_records_attempts() {
    let dir = tempfile::tempdir().unwrap();
    let (main_db, _ledger) = crate::tests::open(&dir.path().join("store.db"));
    let open_payer = || {
        Arc::new(
            Payer::open_paid_credits_for_test(
                dir.path(),
                Box::new(|| 1_000),
                ALL.iter().copied().collect(),
            )
            .unwrap(),
        )
    };
    let open_runner = |payer: &Arc<Payer>| {
        let store = Store::open(main_db.clone()).unwrap();
        *store.payer.write().unwrap() = Some(payer.clone());
        store
    };
    let mut payer = open_payer();
    let store = open_runner(&payer);
    store
        .write("head", |tx| {
            tx.put_session(
                &record("opencode2", Some("synthetic-head"), "synthetic-owner"),
                1,
            )
        })
        .unwrap();

    // Both initial attempts used the same choice. A routing renewal on the same
    // login removed the mark before the third attempt. A later marked attempt was cut.
    for (id, marked, echoes, outcome) in [
        ("01-marked", true, true, "failed"),
        ("02-sent-again", true, true, "completed"),
        ("03-renewed-unmarked", false, true, "completed"),
        ("04-stopped", true, true, "cut"),
        ("05-legacy-plugin", true, false, "completed"),
    ] {
        let report = bill(id, marked, echoes, "primary", outcome);
        let mut row = if outcome == "completed" {
            Row::main(
                &report,
                "opencode",
                "synthetic-head",
                Some(format!("entry-{id}")),
            )
        } else {
            Row::row_less(&report, "opencode", "synthetic-head", "failed_before_row")
        };
        // On OpenCode only the stored reply's own row names the admission.
        if outcome == "completed" {
            row.admission_id = Some("synthetic-admission".into());
        }
        assert_eq!(payer.insert(&[row]).unwrap(), 1);
    }

    // The restart happens after a plugin report was queued but before its reply was
    // matched. The payer row must keep the mark that was serialized in the report.
    let mut report = bill("06-after-restart", true, true, "primary", "completed");
    report.provider_response_id = Some("synthetic-response".into());
    store
        .write("head", |tx| tx.take_billing(&report, 1_000, None))
        .unwrap();
    drop(store);
    payer.close().unwrap();
    drop(payer);
    payer = open_payer();
    let store = open_runner(&payer);
    for (session, value) in store.read("", |tx| tx.payer_records()).unwrap() {
        payer.observe(&session, &value);
    }
    let mut reply = opencode2_row(13, 2);
    reply["provider_response_id"] = json!("synthetic-response");
    store
        .write("head", |tx| {
            tx.payer_on_step("synthetic-reply", &reply, None)
        })
        .unwrap();
    assert_eq!(store.payer_drain(&payer).unwrap(), 1);

    let on_the_key = |mut report: Report| {
        report.credential_id = "apikey:openai:example".into();
        report.provider = "openai-platform".into();
        report.account_id = None;
        report.charge_basis = Some("metered_api".into());
        report
    };
    let mut question = bill("07-side-question", true, true, "primary", "completed");
    question.admission_id = Some("synthetic-fork-admission".into());
    let mut row = Row::row_less(&question, "opencode", "synthetic-child", "fork_answer");
    row.admission_id.clone_from(&question.admission_id);
    assert_eq!(payer.insert(&[row]).unwrap(), 1);

    // The marked login was refused, and the same step went out again on a key. The same
    // happened to a side question. Each attempt names what it was sent on.
    for (id, session, admission) in [
        ("08-login-refused", "synthetic-head", "synthetic-admission"),
        (
            "10-side-question-login-refused",
            "synthetic-child",
            "synthetic-second-fork-admission",
        ),
    ] {
        let report = bill(id, true, true, "primary", "failed");
        let mut row = Row::row_less(&report, "opencode", session, "failed_before_row");
        if session == "synthetic-child" {
            row.admission_id = Some(admission.into());
        }
        assert_eq!(payer.insert(&[row]).unwrap(), 1);
        let mut row = if session == "synthetic-head" {
            let report = on_the_key(bill("09-on-a-key", false, true, "primary", "completed"));
            Row::main(
                &report,
                "opencode",
                session,
                Some("entry-09-on-a-key".into()),
            )
        } else {
            let id = "11-side-question-on-a-key";
            let report = on_the_key(bill(id, false, true, "primary", "completed"));
            Row::row_less(&report, "opencode", session, "fork_answer")
        };
        row.admission_id = Some(admission.into());
        assert_eq!(payer.insert(&[row]).unwrap(), 1);
    }

    let mut records = record_rows(payer.store());
    // This older recording has no sign-in evidence. Assert that explicitly
    // before comparing its original columns to the published fixture.
    for row in &mut records {
        for field in ["sign_in_provider", "sign_in_method"] {
            assert_eq!(
                row.as_object_mut().unwrap().remove(field),
                Some(Value::Null)
            );
        }
    }
    assert_eq!(
        records
            .iter()
            .map(|record| record["paid_credits"].as_i64())
            .collect::<Vec<_>>(),
        [
            Some(1),
            Some(1),
            None,
            Some(1),
            None,
            Some(1),
            Some(1),
            Some(1),
            None,
            Some(1),
            None
        ]
    );
    assert!(records
        .iter()
        .all(|record| record["provider_paid_credits"].is_null()));
    let schema_version: String = payer
        .store()
        .with_read(|conn| {
            conn.query_row(
                "SELECT value FROM payer_meta WHERE key='schema_version'",
                [],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert_eq!(schema_version, "2");
    crate::payer::store::declare(
        payer.store(),
        "opencode",
        "synthetic-child",
        Some("synthetic-owner"),
        1,
    )
    .unwrap();
    let sessions = payer
        .store()
        .with_read(|conn| rows(conn, "SELECT * FROM payer_session ORDER BY session"))
        .unwrap();
    let sample = json!({"schema_version": schema_version, "payer_session": sessions, "payer_record": records});
    let recorded = serde_json::to_string_pretty(&sample).unwrap() + "\n";
    let folder =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("test-vectors/payer-paid-credits-v1");
    if let Some(output) = std::env::var_os("THALAMUS_PAYER_PAID_CREDITS_SAMPLE_DIR") {
        let folder = if output == "1" {
            folder
        } else {
            std::path::PathBuf::from(&output)
        };
        std::fs::create_dir_all(&folder).unwrap();
        std::fs::write(folder.join("payer-records.json"), recorded).unwrap();
        // The store itself, for a reader that opens one. It isn't kept in the repository.
        if output != "1" {
            let copy = folder.join("payer.db");
            payer
                .store()
                .with_conn(|conn| {
                    conn.execute("VACUUM INTO ?1", [copy.to_str().unwrap()])
                        .map(drop)
                })
                .unwrap();
        }
    } else {
        assert_eq!(
            recorded,
            std::fs::read_to_string(folder.join("payer-records.json")).unwrap()
        );
    }
}

#[test]
fn payer_sign_in_records_only_the_selected_credential_and_keeps_the_first_attempt() {
    let dir = tempfile::tempdir().unwrap();
    let open = || {
        Payer::open_paid_credits_for_test(
            dir.path(),
            Box::new(|| 1_000),
            ALL.iter().copied().collect(),
        )
        .unwrap()
    };
    let payer = open();
    for session in ["synthetic-head", "synthetic-child"] {
        crate::payer::store::declare(
            payer.store(),
            "opencode",
            session,
            Some("synthetic-owner"),
            1,
        )
        .unwrap();
    }
    let mut choice = crate::routing::Choice {
        account_id: "example-plan".into(),
        credential_id: "chatgpt:openai:example".into(),
        paid_credits: true,
        provider: Some("openai".into()),
        method: Some("chatgpt".into()),
    };
    let mut attempts = Vec::new();
    for (id, provider, method, credential) in [
        (
            "both",
            Some("openai"),
            Some("chatgpt"),
            "chatgpt:openai:example",
        ),
        (
            "provider-only",
            Some("openai"),
            None,
            "chatgpt:openai:example",
        ),
        ("neither", None, None, "chatgpt:openai:example"),
        (
            "older-name",
            Some("openai"),
            Some("chatgpt"),
            "legacy-plan-example",
        ),
        (
            "fork",
            Some("openai"),
            Some("chatgpt"),
            "legacy-plan-example",
        ),
    ] {
        choice.credential_id = credential.into();
        choice.provider = provider.map(str::to_owned);
        choice.method = method.map(str::to_owned);
        let mut report = bill(id, true, true, "primary", "completed");
        report.credential_id = credential.into();
        let mut row = if id == "fork" {
            Row::row_less(&report, "opencode", "synthetic-child", "fork_answer")
        } else {
            Row::main(
                &report,
                "opencode",
                "synthetic-head",
                Some(format!("entry-{id}")),
            )
        };
        row.record_sign_in(&choice);
        attempts.push(row);
    }
    let mut mismatch = attempts[2].clone();
    mismatch.record_sign_in(&choice);
    assert!(mismatch.sign_in.is_none());
    choice.method = Some("gateway".into());
    assert!(choice.plan_sign_in().is_none());
    assert_eq!(payer.insert(&attempts).unwrap(), 5);
    payer.close().unwrap();
    drop(payer);

    let payer = open();
    attempts[0].sign_in = None;
    assert_eq!(payer.insert(&attempts).unwrap(), 0);
    let records = record_rows(payer.store());
    assert_eq!(records.len(), 5);
    for (i, row) in records.iter().enumerate() {
        assert_eq!(row["paid_credits"], 1);
        assert_eq!(
            row["sign_in_provider"].as_str(),
            (i != 2).then_some("openai")
        );
        assert_eq!(
            row["sign_in_method"].as_str(),
            matches!(i, 0 | 3 | 4).then_some("chatgpt")
        );
        if i < 4 {
            assert_eq!(row["request_kind"], "main");
            assert!(row["usage_json"].is_null());
        } else {
            assert_eq!(row["request_kind"], "fork_answer");
            assert!(row["usage_json"].is_string());
        }
    }
    if let Some(output) = std::env::var_os("THALAMUS_PAYER_SIGN_IN_SAMPLE_DIR") {
        let folder = std::path::PathBuf::from(output);
        std::fs::create_dir_all(&folder).unwrap();
        std::fs::write(
            folder.join("payer-records.json"),
            serde_json::to_vec_pretty(&records).unwrap(),
        )
        .unwrap();
        payer
            .store()
            .with_conn(|conn| {
                conn.execute(
                    "VACUUM INTO ?1",
                    [folder.join("payer.db").to_str().unwrap()],
                )
                .map(drop)
            })
            .unwrap();
    }
}

/// The row carries what the plugin's report names of its login, on a reply and on a
/// request without one, and a choice of the runner's never replaces it.
#[test]
fn payer_sign_in_is_read_from_the_plugins_own_billing_reports() {
    let reports: std::collections::BTreeMap<String, Value> = serde_json::from_str(include_str!(
        "../../../../test-vectors/payer-sign-in-reports-v1/billing-wire.json"
    ))
    .unwrap();
    assert_eq!(reports.len(), 6);
    let choice = |credential: &Value, account: &Value| crate::routing::Choice {
        account_id: account.as_str().unwrap().into(),
        credential_id: credential.as_str().unwrap().into(),
        paid_credits: false,
        provider: Some("anthropic".into()),
        method: Some("oauth".into()),
    };
    let read = |wire: &Value| match Report::read(wire) {
        Read::Billing(report) => *report,
        other => panic!("{other:?}: {wire}"),
    };
    for (name, wire) in &reports {
        let report = read(wire);
        let named = |row: &Row| serde_json::to_value(&row.sign_in).unwrap();
        for mut row in [
            Row::main(&report, "opencode", "synthetic-head", None),
            Row::row_less(&report, "opencode", "synthetic-head", "keep_warm"),
        ] {
            assert_eq!(named(&row), wire["sign_in"], "{name}");
            row.record_sign_in(&choice(&wire["credential_id"], &wire["account_id"]));
            if wire["sign_in"].is_object() {
                assert_eq!(named(&row), wire["sign_in"], "{name}");
            }
        }
    }
    // What can't be used is left out, and the bill itself is still taken.
    let mut wire = reports["vault-original"].clone();
    for (sign_in, kept) in [
        (json!("oauth"), Value::Null),
        (json!({}), Value::Null),
        (json!({"provider": 7, "auth_method": ""}), Value::Null),
        (
            json!({"provider": "x".repeat(257), "auth_method": "oauth", "later": true}),
            json!({"auth_method": "oauth"}),
        ),
    ] {
        wire["sign_in"] = sign_in;
        assert_eq!(serde_json::to_value(read(&wire).sign_in).unwrap(), kept);
    }
}
