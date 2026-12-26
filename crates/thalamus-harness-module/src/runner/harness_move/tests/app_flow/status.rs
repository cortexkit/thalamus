use super::*;

const STATUS: &str = "runner_head_status:synthetic-agent:1797860000000";

async fn waiting() -> (Fixture, Binding, String, String) {
    waiting_from("prefrontal").await
}

async fn waiting_from(sender: &str) -> (Fixture, Binding, String, String) {
    let (f, mut owner, request) = app_source(false).await;
    let reference = request.session_ref;
    let mut head = f.runner.session(&reference).unwrap().unwrap();
    head.head_scope = true;
    // The stand-in does not render views. Admit an ordinary pending send first,
    // then restore the moved head's provider before freezing the source.
    head.compaction = None;
    f.runner
        .store
        .write(&reference, |tx| tx.put_session(&head, f.runner.now()))
        .unwrap();
    owner = caller(&owner, sender);
    let stamp = owner.stamp.as_mut().unwrap();
    stamp.kind = subc_protocol::scope::ScopeKind::Head;
    stamp.attributes.agent_id = Some("synthetic-agent".into());
    let response = f
        .call(
            &owner,
            "session.send",
            json!({
                "send_id": STATUS, "notice": true, "prompt": "Synthetic internal status",
                "delivery": ["tool_result"], "dedupe_key": "status"
            }),
        )
        .await
        .unwrap();
    assert_eq!(response["state"], "pending", "{response}");
    let key = response["submission_id"].as_str().unwrap().to_string();
    let mut head = f.runner.session(&reference).unwrap().unwrap();
    head.compaction = Some(fake_compaction());
    f.runner
        .store
        .write(&reference, |tx| tx.put_session(&head, f.runner.now()))
        .unwrap();
    let send = saved(&f, &reference, &key);
    assert_eq!(send["agent_id"], "synthetic-agent");
    assert_eq!(send["sender"], sender);
    assert_eq!(send["ordered"]["modes"], json!(["tool_result"]));
    assert_eq!(send["marks"]["notice"], true);
    assert!(head.head_scope);
    owner.stamp = None;
    (f, owner, reference, key)
}

fn saved(f: &Fixture, reference: &str, key: &str) -> Value {
    f.runner
        .store
        .read(reference, |tx| tx.send::<Value>(key))
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn app_harness_move_freeze_retracts_only_unused_status() {
    let (mut f, owner, reference, key) = waiting().await;
    assert_eq!(saved(&f, &reference, &key)["state"], "accepted");
    freeze(&f, &owner, false, "").await;
    let result = saved(&f, &reference, &key);
    assert_eq!(result["state"], "retracted");
    assert!(result.get("prompt").is_none());
    restart(&mut f);
    freeze(&f, &owner, false, "").await;
    let error = f
        .call(&owner, "session.send_status", json!({"send_id":STATUS}))
        .await
        .unwrap_err();
    assert_eq!(error.code, "send_retracted");
    let events: i64 = f.store.with_read(|db| db.query_row(
        "SELECT count(*) FROM harness_runner_event WHERE session_ref=?1
         AND json_extract(event,'$.event')='retracted' AND json_extract(event,'$.submission_id')=?2",
        [&reference, &key], |r| r.get(0)
    )).unwrap();
    assert_eq!(events, 1);
}

#[tokio::test]
async fn freeze_status_rejects_the_former_owner_alias() {
    require_exact_sender("prefrontal", "prefrontal-core").await;
}

#[tokio::test]
async fn freeze_status_rejects_the_current_owner_alias_for_an_old_notice() {
    require_exact_sender("prefrontal-core", "prefrontal").await;
}

async fn require_exact_sender(sender: &str, alias: &str) {
    let (f, owner, reference, key) = waiting_from(sender).await;
    let other = caller(&owner, alias);
    let before = saved(&f, &reference, &key);
    let reply = freeze(&f, &other, true, "").await;
    assert_eq!(reply["blocker"]["code"], "send_queued");
    assert_eq!(saved(&f, &reference, &key), before);
    freeze(&f, &owner, false, "").await;
    assert_eq!(saved(&f, &reference, &key)["state"], "retracted");
}

#[tokio::test]
async fn app_harness_move_freeze_rechecks_an_existing_status_hold() {
    let (mut f, owner, reference, key) = waiting().await;
    let mut scoped = owner.clone();
    scoped.set_folder(f._dir.path());
    // Only the Fonso's own route takes its waiting status back.
    scoped.stamp.as_mut().unwrap().attributes.agent_id = Some("another-agent".into());
    let answer = freeze(&f, &scoped, true, "").await;
    assert_eq!(answer["blocker"]["code"], "send_queued");
    let cut = f
        .store
        .with_read(|tx| state::hold_at_source(tx, &reference))
        .unwrap()
        .unwrap();
    restart(&mut f);
    freeze(&f, &owner, false, "").await;
    assert_eq!(saved(&f, &reference, &key)["state"], "retracted");
    assert_eq!(
        f.store
            .with_read(|tx| state::hold_at_source(tx, &reference))
            .unwrap(),
        Some(cut)
    );
}

#[tokio::test]
async fn app_harness_move_freeze_status_and_hold_rollback_together() {
    let (f, owner, reference, key) = waiting().await;
    f.store
        .with_conn_fenced(|tx| {
            tx.execute_batch(
                "CREATE TRIGGER reject_status_event BEFORE INSERT ON harness_runner_event
         WHEN json_extract(NEW.event,'$.event')='retracted'
         BEGIN SELECT RAISE(ABORT,'no event'); END;",
            )
        })
        .unwrap();
    assert!(call(&f, &owner, FREEZE, json!({}), "").await.is_err());
    assert_eq!(saved(&f, &reference, &key)["state"], "accepted");
    assert!(f
        .store
        .with_read(|tx| state::hold_at_source(tx, &reference))
        .unwrap()
        .is_none());
    f.store
        .with_conn_fenced(|tx| tx.execute_batch("DROP TRIGGER reject_status_event"))
        .unwrap();
    freeze(&f, &owner, false, "").await;
}

#[tokio::test]
async fn app_harness_move_freeze_status_never_consumes_other_or_uncertain_work() {
    let (f, owner, reference, key) = waiting().await;
    let waiting = saved(&f, &reference, &key);
    let (run, delivery): (String, String) = f
        .store
        .with_read(|db| {
            db.query_row(
                "SELECT json_extract(record,'$.run_id'),json_extract(record,'$.delivery_id')
         FROM harness_runner_send WHERE session_ref=?1 ORDER BY seq LIMIT 1",
                [&reference],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
        })
        .unwrap();
    assert!(f
        .runner
        .store
        .read(&reference, |tx| tx.delivery_receipt(&delivery))
        .unwrap()
        .is_some());
    assert!(f
        .runner
        .store
        .read(&reference, |tx| tx.run_summary::<Value>(&run))
        .unwrap()
        .is_some());
    for (field, value) in [
        ("/ordered/staged", json!(true)),
        ("/ordered/offered", json!(true)),
        ("/ordered/withdraw_requested", json!(true)),
        ("/ordered/tool_result_passed", json!(true)),
        ("/ordered/dedupe_key", json!("other")),
        ("/ordered/modes", json!(["tool_result", "idle_start"])),
        ("/ordered/sender", json!("other")),
        ("/sender", json!("other")),
        ("/agent_id", json!("another-agent")),
        ("/marks/notice", json!(false)),
        ("/run_id", json!(run)),
        ("/delivery_id", json!(delivery)),
    ] {
        let mut changed = waiting.clone();
        *changed.pointer_mut(field).unwrap() = value;
        f.runner
            .store
            .write(&reference, |tx| tx.put_send(&key, &changed))
            .unwrap();
        let before = saved(&f, &reference, &key);
        let reply = freeze(&f, &owner, true, "").await;
        assert_eq!(reply["blocker"]["code"], "send_queued", "{field}");
        assert_eq!(before, saved(&f, &reference, &key), "{field}");
    }
    f.runner
        .store
        .write(&reference, |tx| tx.put_send(&key, &waiting))
        .unwrap();
    freeze(&f, &owner, false, "").await;
}
