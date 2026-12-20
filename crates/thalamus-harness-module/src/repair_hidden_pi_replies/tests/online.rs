use super::*;

const SEALED_ORDINAL: u64 = SEALED as u64 + 1;

pub(super) async fn apply(f: &Fixture, runner: &Arc<Runner>, ordinals: &[u64]) -> Value {
    json!(runner
        .repair_hidden_pi_replies(f.key.clone(), ordinals.to_vec(), true)
        .await
        .unwrap())
}

#[test]
fn repair_hidden_pi_online_cli_requires_one_mode_and_explicit_ordinals() {
    let parse = |args: &[&str]| super::parse(args.iter().copied().map(OsString::from).collect());
    assert!(parse(&["--connection", "daemon.json", "--session", "chat"]).is_err());
    assert!(parse(&[
        "--data",
        "db",
        "--connection",
        "daemon.json",
        "--session",
        "chat",
        "--ordinal",
        "1"
    ])
    .is_err());
    assert!(parse(&["--data", "db", "--session", "chat", "--ordinal", "1"]).is_err());
    let Command::Online {
        connection,
        request,
    } = parse(&[
        "--connection",
        "daemon.json",
        "--session",
        "chat",
        "--ordinal",
        "2",
        "--ordinal",
        "3",
    ])
    .unwrap()
    else {
        panic!("expected a call to the running module");
    };
    assert_eq!(connection, PathBuf::from("daemon.json"));
    assert_eq!(
        json!(request),
        json!({"session_ref":"chat","ordinals":[2,3],"apply":false})
    );
}

#[test]
fn repair_hidden_pi_online_rejects_an_implicit_or_unbounded_selection() {
    let body = |params| json!({"method":OPERATION,"params":params}).to_string();
    for params in [
        json!({"session_ref":"chat"}),
        json!({"session_ref":"chat","ordinals":[]}),
        json!({"session_ref":"chat","ordinals":[2,2]}),
        json!({"session_ref":"chat","ordinals":[0]}),
        json!({"session_ref":"chat","ordinals":[u64::MAX]}),
        json!({"session_ref":"chat","ordinals":(1..=257).collect::<Vec<_>>()}),
    ] {
        assert_eq!(
            decode(body(params).as_bytes()).err().unwrap().code,
            "invalid_params"
        );
    }
    assert!(
        !decode(body(json!({"session_ref":"chat","ordinals":[2]})).as_bytes())
            .unwrap()
            .apply
    );
}

#[tokio::test]
async fn repair_hidden_pi_online_check_does_not_take_the_writer() {
    let (f, rig) = Fixture::new().await;
    f.hide_old();
    let (runner, _) = f.live_runner(&rig);
    let before = runner.store_for_test().write_transactions();
    let report = json!(runner
        .repair_hidden_pi_replies(f.key.clone(), vec![SEALED_ORDINAL, OLD_ORDINAL], false)
        .await
        .unwrap());
    assert_eq!(report["eligible"], json!([OLD_ORDINAL]));
    assert_eq!(report["already_hidden"], json!([SEALED_ORDINAL]));
    assert_eq!(report["repaired"], json!([]));
    assert_eq!(report["part_rows_to_remove"], 2);
    assert_eq!(report["part_rows_removed"], 0);
    assert_eq!(report["writer_hold_ms"], 0.0);
    assert_eq!(runner.store_for_test().write_transactions(), before);
    assert_eq!(f.inspect().report().ordinals, [OLD_ORDINAL]);
    assert_eq!(
        runner.session(&f.key).unwrap().unwrap().history_version,
        VERSION
    );
}

#[tokio::test]
async fn repair_hidden_pi_online_applies_only_the_explicit_selection() {
    let (f, rig) = Fixture::with_second_stale(true).await;
    f.hide_old();
    let before_journal = std::fs::read(&f.journal).unwrap();
    assert_eq!(f.inspect().report().ordinals, [OLD_ORDINAL, SEALED_ORDINAL]);
    let (runner, _) = f.live_runner(&rig);
    let report = apply(&f, &runner, &[OLD_ORDINAL]).await;
    assert_eq!(report["repaired"], json!([OLD_ORDINAL]));
    assert_eq!(report["history_before"], VERSION);
    assert_eq!(report["history_after"], VERSION + 1);
    assert_eq!(
        runner
            .store_for_test()
            .read(&f.key, |tx| tx.entry_by_mid(&f.line, &mid(OLD)))
            .unwrap()
            .unwrap()
            .raw,
        hidden(&f.original[OLD]).to_string()
    );
    assert_eq!(
        f.inspect().report().ordinals,
        [SEALED_ORDINAL],
        "an unlisted stale row changed"
    );
    assert_eq!(std::fs::read(&f.journal).unwrap(), before_journal);

    let again = apply(&f, &runner, &[OLD_ORDINAL]).await;
    assert_eq!(again["already_hidden"], json!([OLD_ORDINAL]));
    assert_eq!(again["repaired"], json!([]));
    assert_eq!(again["history_after"], VERSION + 1);
}

#[tokio::test]
async fn repair_hidden_pi_online_a_blocked_ordinal_refuses_every_write() {
    let (f, rig) = Fixture::with_second_stale(true).await;
    f.hide_old();
    f.sql("UPDATE harness_runner_entry SET host_semantic_digest='unrelated' WHERE ordinal=3");
    let (runner, _) = f.live_runner(&rig);
    let before = runner.store_for_test().write_transactions();
    let error = runner
        .repair_hidden_pi_replies(f.key.clone(), vec![OLD_ORDINAL, SEALED_ORDINAL, 999], true)
        .await
        .unwrap_err();
    assert_eq!(error.code, "repair_blocked");
    let report = error.detail.unwrap();
    assert_eq!(
        report["blocked"],
        json!([
            {"ordinal":SEALED_ORDINAL,"reason":"stored digests do not match the pre-hide reply"},
            {"ordinal":999,"reason":"ordinal is not indexed on the current line"},
        ])
    );
    assert_eq!(report["eligible"], json!([OLD_ORDINAL]));
    assert_eq!(report["repaired"], json!([]));
    assert_eq!(runner.store_for_test().write_transactions(), before);
    assert_eq!(f.inspect().report().ordinals, [OLD_ORDINAL]);
    assert_eq!(f.count("harness_runner_entry_part"), 2);
    assert_eq!(
        runner.session(&f.key).unwrap().unwrap().history_version,
        VERSION
    );
}

#[tokio::test]
async fn repair_hidden_pi_online_wakes_a_waiting_display_reader() {
    let (f, rig) = Fixture::new().await;
    f.hide_old();
    let (runner, _) = f.live_runner(&rig);
    let mut binding = thalamus_harness_runner::runner::stand_in::owner();
    binding.identity.harness = "pi".into();
    assert_eq!(binding.session_ref().unwrap(), f.key);
    let mut subscription = runner
        .subscribe(&binding, &json!({"from":"live"}))
        .await
        .unwrap();
    let mut next = std::pin::pin!(runner.next_events(&mut subscription));
    assert!(futures_util::poll!(&mut next).is_pending());
    apply(&f, &runner, &[OLD_ORDINAL]).await;
    let events = tokio::time::timeout(Duration::from_secs(2), next)
        .await
        .expect("repair did not wake the display reader")
        .unwrap();
    assert_eq!(events[0]["event"]["type"], "display_gap");
}

#[tokio::test]
async fn repair_hidden_pi_online_keeps_issued_part_numbers_reserved() {
    let (f, rig) = Fixture::new().await;
    f.hide_old();
    assert_eq!(f.count("runner_part_number"), 2);
    let (runner, _) = f.live_runner(&rig);
    let report = apply(&f, &runner, &[OLD_ORDINAL]).await;
    assert_eq!(report["part_rows_removed"], 2);
    assert_eq!(f.count("harness_runner_entry_part"), 0);
    assert_eq!(
        f.count("runner_part_number"),
        2,
        "repair released issued part numbers"
    );
}

#[tokio::test]
async fn repair_hidden_pi_online_writer_is_short_and_does_not_quick_check_the_store() {
    let (f, rig) = Fixture::new().await;
    f.hide_old();
    // Install a NULL before making the column NOT NULL so quick_check has an
    // unrelated fault to report without making the repair's tables unreadable.
    f.sql(
        "CREATE TABLE unrelated_fixture (n INTEGER);
         INSERT INTO unrelated_fixture VALUES (NULL);
         PRAGMA writable_schema=ON;
         UPDATE sqlite_schema SET sql='CREATE TABLE unrelated_fixture (n INTEGER NOT NULL)'
           WHERE name='unrelated_fixture';
         PRAGMA writable_schema=OFF;",
    );
    let quick_check: String = open_read_only(&f.path())
        .unwrap()
        .query_row("PRAGMA quick_check", [], |r| r.get(0))
        .unwrap();
    assert_eq!(quick_check, "NULL value in unrelated_fixture.n");
    let (runner, _) = f.live_runner(&rig);
    let report = apply(&f, &runner, &[OLD_ORDINAL]).await;
    let held = report["writer_hold_ms"].as_f64().unwrap();
    assert!(held > 0.0 && held < 250.0, "writer held for {held:.3} ms");
    eprintln!("hidden Pi reply repair writer hold: {held:.3} ms");
}
