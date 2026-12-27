//! A plugin's report queue: applied once, acknowledged, discarded when made against a store
//! since restored, and waited for by a session's recovery only when its plugin said it
//! keeps one.
use crate::runner::stand_in::{fixture, owner};
use crate::runner::tests::send;
use crate::runner::Runner;
use crate::RunnerAssembly;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// A runner with no host over the store at `path`, opened as a start opens it.
fn runner_at(
    path: &std::path::Path,
) -> (Arc<Runner>, std::sync::Weak<cortexkit_store::SqliteStore>) {
    let (store, ledger) = crate::tests::open(path);
    let high_water = ledger.lock().unwrap().high_water().unwrap();
    let weak = Arc::downgrade(&store);
    let runner = Runner::with_hosts(store, high_water, ledger, BTreeMap::new(), None).unwrap();
    (runner, weak)
}

/// Wait until the first start over a store has let it go.
async fn released(store: std::sync::Weak<cortexkit_store::SqliteStore>) {
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while store.strong_count() > 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "the first start still holds the store"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A queued step refusal for step `step` of run `r`, made against the store `token` names.
fn refusal(step: u64, token: &str) -> Value {
    json!({"kind": "refused", "key": {"run_id": "r", "step": step, "attempt": 0},
        "store_epoch": token, "reason": "thalamus_unavailable"})
}

/// Drain `entries` for session `session`, counting the reports durably accepted.
async fn drain(runner: &Runner, session: &str, entries: &[Value], applied: &AtomicU32) -> Value {
    let before = runner.outbox.applied.lock().unwrap().len();
    let reply = runner
        .drain_outbox(session, entries, |_| async { Ok(()) })
        .await;
    let after = runner.outbox.applied.lock().unwrap().len();
    applied.fetch_add((after - before) as u32, Ordering::SeqCst);
    reply
}

/// A session whose plugin said it keeps a report queue is recovered only once the plugin
/// has sent its queue to this instance, and a queue sent again applies nothing twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_declared_plugins_session_is_recovered_only_after_its_queue_drains() {
    let f = fixture();
    f.call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    let reference = owner().session_ref().unwrap();
    f.runner.declare_outbox(&reference, true);
    let recovery = tokio::spawn({
        let runner = f.runner.clone();
        async move { runner.recover().await }
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        !recovery.is_finished(),
        "the session was recovered before its plugin's queue drained"
    );
    let token = f.runner.store_epoch_token();
    let applied = AtomicU32::new(0);
    let entries = [refusal(1, &token), refusal(2, &token)];
    let acks = drain(&f.runner, &reference, &entries, &applied).await;
    assert_eq!(acks, json!({"acks": [{"acked": true}, {"acked": true}]}));
    tokio::time::timeout(Duration::from_secs(10), recovery)
        .await
        .expect("the session's recovery went on once its queue drained")
        .unwrap()
        .unwrap();
    // The plugin lost the acknowledgement and sends the same queue again.
    let acks = drain(&f.runner, &reference, &entries, &applied).await;
    assert_eq!(acks, json!({"acks": [{"acked": true}, {"acked": true}]}));
    assert_eq!(applied.load(Ordering::SeqCst), 2, "a report applied twice");
}

/// The process that kept the queue ended with the last module instance and this one started a
/// new host. Nobody can hand the queue over before the session goes on, so its recovery
/// doesn't wait. The new process's plugin then finds the old queue: a refusal in it belongs
/// to a turn that is gone and doesn't end the run that went on, while one made since does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_hosts_session_is_recovered_without_the_old_ones_queue() {
    let f = fixture();
    f.call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    let reference = owner().session_ref().unwrap();
    f.handover_finished(&reference).await;
    f.runner.declare_outbox(&reference, true);
    *f.host.plugin_since_ms.lock().unwrap() = Some(1_000);
    tokio::time::timeout(Duration::from_secs(10), f.runner.recover())
        .await
        .expect("recovery waited for a queue whose keeper is gone")
        .unwrap();
    assert!(
        f.runner.awaits_outbox(&reference),
        "the new plugin still hands the queue over before anything else"
    );
    let run = f
        .runner
        .store
        .read(&reference, |tx| tx.live_runs::<crate::runner::RunRecord>())
        .unwrap()
        .pop()
        .expect("the run is still open")
        .run_id;
    let token = f.runner.store_epoch_token();
    let made = |step: u64, at: u64| {
        let mut entry = refusal(step, &token);
        entry["key"]["run_id"] = json!(run);
        entry["made_at_ms"] = json!(at);
        entry
    };
    let recorded = || {
        f.runner
            .store
            .read(&reference, |tx| tx.step_refusal())
            .unwrap()
            .map(|refusal| refusal.run_id)
    };
    let applied = AtomicU32::new(0);
    let acks = drain(&f.runner, &reference, &[made(1, 999)], &applied).await;
    assert_eq!(acks, json!({"acks": [{"discarded": true}]}));
    assert_eq!(recorded(), None, "a gone turn's refusal reached the run");
    assert!(!f.runner.awaits_outbox(&reference));
    let acks = drain(&f.runner, &reference, &[made(2, 1_000)], &applied).await;
    assert_eq!(acks, json!({"acks": [{"acked": true}]}));
    assert_eq!(recorded(), Some(run.clone()));
}

/// A plugin that never said it keeps a report queue (an older plugin, or a rolled-back
/// one) is served as before: its session's recovery doesn't wait for a queue.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_undeclared_plugins_session_is_recovered_without_waiting() {
    let f = fixture();
    f.call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    let reference = owner().session_ref().unwrap();
    // Said once, then not: a plugin rolled back to one without a queue.
    f.runner.declare_outbox(&reference, true);
    f.runner.declare_outbox(&reference, false);
    tokio::time::timeout(Duration::from_secs(10), f.runner.recover())
        .await
        .expect("an undeclared plugin's session waited for a queue")
        .unwrap();
}

/// A surviving OpenCode 2 turn need not ask for another model step before recovery:
/// its missing or empty durable report queue already proves there is nothing to drain.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_opencode2_session_without_queued_reports_does_not_wait() {
    for empty_file in [false, true] {
        let f = fixture();
        f.call(&owner(), "session.send", send("hello", "first"))
            .await
            .unwrap();
        let reference = owner().session_ref().unwrap();
        let server = tempfile::tempdir().unwrap();
        let queue = server.path().join("state/thalamus-outbox/ses_1.jsonl");
        if empty_file {
            std::fs::create_dir_all(queue.parent().unwrap()).unwrap();
            std::fs::write(&queue, "").unwrap();
        }
        f.runner
            .store
            .write(&reference, |tx| {
                let mut record: crate::runner::SessionRecord = tx.session()?.unwrap();
                record.content = Some(
                    crate::runner::store::harness_content::ContentLocator::Opencode2 {
                        session: "ses_1".into(),
                        server: server.path().to_string_lossy().into_owned(),
                    },
                );
                tx.put_session(&record, 1)
            })
            .unwrap();
        f.runner.declare_outbox(&reference, true);
        tokio::time::timeout(
            Duration::from_secs(2),
            f.runner.await_outbox(&reference, Duration::from_secs(60)),
        )
        .await
        .expect("an absent or empty report queue held up recovery");
        assert!(
            !f.runner.awaits_outbox(&reference),
            "the empty queue remained fenced after recovery checked it"
        );
    }
}

/// A non-empty per-session file still fences recovery until the plugin's report is
/// applied. Its native session name uses the same escaping as encodeURIComponent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_nonempty_opencode2_report_file_keeps_the_recovery_fence() {
    let f = fixture();
    f.call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    let reference = owner().session_ref().unwrap();
    let server = tempfile::tempdir().unwrap();
    let queue = server
        .path()
        .join("state/thalamus-outbox/ses_1%2F%20%C3%A9.jsonl");
    std::fs::create_dir_all(queue.parent().unwrap()).unwrap();
    let entry = refusal(1, &f.runner.store_epoch_token());
    std::fs::write(&queue, format!("{entry}\n")).unwrap();
    f.runner
        .store
        .write(&reference, |tx| {
            let mut record: crate::runner::SessionRecord = tx.session()?.unwrap();
            record.content = Some(
                crate::runner::store::harness_content::ContentLocator::Opencode2 {
                    session: "ses_1/ é".into(),
                    server: server.path().to_string_lossy().into_owned(),
                },
            );
            tx.put_session(&record, 1)
        })
        .unwrap();
    f.runner.declare_outbox(&reference, true);
    let waiting = tokio::spawn({
        let runner = f.runner.clone();
        let reference = reference.clone();
        async move {
            runner
                .await_outbox(&reference, Duration::from_secs(60))
                .await
        }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !waiting.is_finished(),
        "a non-empty report file was ignored"
    );
    let applied = AtomicU32::new(0);
    drain(&f.runner, &reference, &[entry], &applied).await;
    tokio::time::timeout(Duration::from_secs(2), waiting)
        .await
        .expect("the acknowledged report left recovery waiting")
        .unwrap();
    assert_eq!(applied.load(Ordering::SeqCst), 1);
}

/// A report queued against a store since restored is acknowledged as discarded and never
/// applied, while one made against the store in use is applied. The token a plugin keeps
/// with its reports is the same across an ordinary restart and changes with a restore.
#[tokio::test]
async fn a_report_queued_before_a_restore_is_discarded_and_an_ordinary_restart_keeps_the_token() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.db");
    let (runner, store) = runner_at(&path);
    let first = runner.store_epoch_token();
    drop(runner);
    released(store).await;
    let (runner, store) = runner_at(&path);
    assert_eq!(
        runner.store_epoch_token(),
        first,
        "an ordinary restart changed the token"
    );
    drop(runner);
    released(store).await;
    std::fs::remove_file(thalamus_high_water::sidecar_path(&path)).unwrap();
    let (runner, _) = runner_at(&path);
    let restored = runner.store_epoch_token();
    assert_ne!(restored, first, "a restore kept the token");
    let applied = AtomicU32::new(0);
    let acks = drain(
        &runner,
        "s",
        &[refusal(1, &first), refusal(2, &restored)],
        &applied,
    )
    .await;
    assert_eq!(
        acks,
        json!({"acks": [{"discarded": true}, {"acked": true}]})
    );
    assert_eq!(applied.load(Ordering::SeqCst), 1);
}

/// A session with no run left when this instance recovers it has nothing a queued report
/// could change: it is recovered at once, though its plugin declared a queue, and the queue
/// is applied when the plugin next asks.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_idle_declared_plugins_session_is_recovered_at_once() {
    let f = fixture();
    f.call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    let reference = owner().session_ref().unwrap();
    f.handover_finished(&reference).await;
    f.host.answer(&f.host.only(), "answer");
    f.observe(&reference).await;
    assert!(!f.runner.has_live_run(&reference), "the run didn't end");
    f.runner.declare_outbox(&reference, true);
    tokio::time::timeout(Duration::from_secs(10), f.runner.recover())
        .await
        .expect("an idle session waited for its plugin's queue")
        .unwrap();
}

/// A queued step refusal is recorded against the run it names and no other. One naming a
/// run that has ended leaves the session's next run alone, and so does one that names no
/// run but was queued before that next run started; one naming the live run ends it with
/// the reason.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_queued_refusal_is_recorded_against_the_run_it_names_only() {
    let f = fixture();
    let owner = owner();
    f.call(&owner, "session.send", send("hello", "first"))
        .await
        .unwrap();
    let reference = owner.session_ref().unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let first = f.runner.active_run_id(&reference).expect("the first run");
    let queued_at = f.runner.now();
    f.host.answer(&f.host.only(), "answer");
    f.observe(&reference).await;
    f.clock.fetch_add(1_000, Ordering::SeqCst);
    f.call(&owner, "session.send", send("again", "second"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let second = f.runner.active_run_id(&reference).expect("the next run");
    assert_ne!(first, second);
    let refusal = |run: &str, made_at: u64| {
        json!({"kind": "refused", "key": {"run_id": run, "step": 1, "attempt": 0},
            "made_at_ms": made_at, "reason": "thalamus_unavailable"})
    };
    for entry in [refusal(&first, queued_at), refusal("", queued_at)] {
        f.runner.refuse_queued_step(&reference, &entry).unwrap();
        assert_eq!(
            f.runner.step_refusal(&reference),
            None,
            "the next run counted {entry} as its own"
        );
    }
    f.runner
        .refuse_queued_step(&reference, &refusal(&second, f.runner.now()))
        .unwrap();
    let recorded = f.runner.step_refusal(&reference).expect("the refusal");
    assert_eq!(
        (recorded.run_id.as_str(), recorded.reason.as_str()),
        (second.as_str(), "thalamus_unavailable")
    );
}

#[tokio::test(start_paused = true)]
async fn queued_media_refusal_ends_the_pending_run_but_never_its_successor() {
    use crate::runner::RunRecord;

    let f = fixture();
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    *f.host.park_next_delivery.lock().unwrap() = true;
    let first = f
        .call(&binding, "session.send", send("hello", "first"))
        .await
        .unwrap()["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    f.handover_finished(&reference).await;

    let read = |run: &str| {
        f.runner
            .store
            .read(&reference, |tx| tx.run_state::<RunRecord>(run))
            .unwrap()
            .unwrap()
    };
    let drain = |entry| async {
        f.runner
            .drain_outbox(&reference, &[entry], |report| {
                let result = f.runner.refuse_queued_step(&reference, &report);
                async move { result }
            })
            .await
    };
    let refusal = |run: &str, step: u64| {
        json!({
            "kind":"refused", "key":{"run_id":run,"step":step,"attempt":0},
            "store_epoch":f.runner.store_epoch_token(), "made_at_ms":f.runner.now(),
            "reason":"media_too_large", "detail":"count",
        })
    };
    assert_eq!(
        f.runner.media_request_run_id(&reference).as_deref(),
        Some(first.as_str())
    );
    assert!(read(&first).started_at.is_none());
    assert_eq!(
        drain(refusal("", 1)).await["acks"][0]["refused"],
        "invalid_request"
    );
    assert_eq!(read(&first).state, "pending");
    assert_eq!(
        drain(refusal(&first, 1)).await,
        json!({"acks":[{"acked":true}]})
    );
    let ended = read(&first);
    assert_eq!(ended.state, "error");
    assert_eq!(
        ended.error.unwrap()["detail"],
        json!({"limit":"count","causes":[
            {"code":"too_much_attached","group":"limit","module":"llm-runner","started":"unknown"}
        ]})
    );

    *f.host.park_next_delivery.lock().unwrap() = true;
    let second = f
        .call(&binding, "session.send", send("again", "successor"))
        .await
        .unwrap()["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    f.handover_finished(&reference).await;
    assert_ne!(first, second);
    assert_eq!(
        drain(refusal(&first, 2)).await,
        json!({"acks":[{"acked":true}]})
    );
    assert_eq!(read(&second).state, "pending");
    assert_eq!(read(&first).ended_at, ended.ended_at);
}

#[tokio::test]
async fn an_item_media_refusal_has_no_invented_count_detail() {
    use crate::runner::RunRecord;

    let f = fixture();
    let binding = owner();
    f.call(&binding, "session.send", send("hello", "admit"))
        .await
        .unwrap();
    let reference = binding.session_ref().unwrap();
    let run = f.runner.seed_held_media_run(&reference);
    f.runner
        .refuse_queued_step(
            &reference,
            &json!({"reason":"media_too_large", "key":{"run_id":run}}),
        )
        .unwrap();
    let ended = f
        .runner
        .store
        .read(&reference, |tx| tx.run_state::<RunRecord>(&run))
        .unwrap()
        .unwrap();
    assert_eq!(ended.state, "error");
    let error = ended.error.unwrap();
    assert_eq!(error["provider_code"], "media_limit_exceeded");
    assert_eq!(
        error["detail"],
        json!({"causes":[
            {"code":"too_much_attached","group":"limit","module":"llm-runner","started":"unknown"}
        ]}),
        "{error}"
    );
}

/// A step's render report and its refusal share run, step and attempt, and are still two
/// reports: the one acknowledged first never stands in for the other.
#[tokio::test]
async fn a_steps_render_report_and_its_refusal_are_two_reports() {
    let dir = tempfile::tempdir().unwrap();
    let (runner, _) = runner_at(&dir.path().join("store.db"));
    let token = runner.store_epoch_token();
    let rendered = json!({"kind": "rendered", "key": {"run_id": "r", "step": 1, "attempt": 0},
        "store_epoch": token, "elapsed_ms": 3});
    let applied = AtomicU32::new(0);
    drain(&runner, "s", &[rendered], &applied).await;
    let acks = drain(&runner, "s", &[refusal(1, &token)], &applied).await;
    assert_eq!(acks, json!({"acks": [{"acked": true}]}));
    assert_eq!(
        applied.load(Ordering::SeqCst),
        2,
        "the refusal was taken for the render report"
    );
}

/// A refused step remains the reason for its named run's end after a new runner opens
/// the same store, even when the host can report only that it went idle.
#[tokio::test]
async fn a_step_refusal_survives_a_runner_restart() {
    let mut f = fixture();
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    f.call(&binding, "session.send", send("hello", "refused"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let run_id = f.runner.active_run_id(&reference).unwrap();
    f.runner.refuse_step(&reference, "plan_stale");
    f.restart();
    f.host.stop_turn(&f.host.only());
    f.observe(&reference).await;
    assert_refused_run(&f.runner, &reference, &run_id, "plan_stale");
    assert_eq!(f.runner.step_refusal(&reference), None);
}

fn assert_refused_run(runner: &Runner, reference: &str, run_id: &str, reason: &str) {
    let run = runner
        .store
        .read(reference, |tx| tx.run::<crate::runner::RunRecord>(run_id))
        .unwrap()
        .unwrap();
    assert_eq!(run.state, "error", "{run:?}");
    let error = run.error.unwrap();
    assert_eq!(error["provider_code"], "step_refused", "{error}");
    assert_eq!(error["reason"], reason, "{error}");
}

#[tokio::test]
async fn a_queued_step_refusal_survives_a_restart_and_a_lost_ack() {
    let mut f = fixture();
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    f.call(&binding, "session.send", send("hello", "queued-refusal"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let run_id = f.runner.active_run_id(&reference).unwrap();
    let entry = json!({"kind":"refused", "key":{"run_id":run_id,"step":1,"attempt":0},
        "reason":"thalamus_unavailable", "store_epoch":f.runner.store_epoch_token()});
    let reply = f
        .runner
        .drain_outbox(&reference, std::slice::from_ref(&entry), |_| async {
            panic!("refusals must commit with their acknowledgement")
        })
        .await;
    assert_eq!(reply, json!({"acks":[{"acked":true}]}));
    assert_eq!(f.runner.outbox.applied.lock().unwrap().len(), 1);
    f.restart();
    let reply = f
        .runner
        .drain_outbox(&reference, &[entry], |_| async {
            panic!("an acknowledged refusal must not apply again")
        })
        .await;
    assert_eq!(reply, json!({"acks":[{"acked":true}]}));
    assert!(
        f.runner.outbox.applied.lock().unwrap().is_empty(),
        "the retry applied again"
    );
    f.host.stop_turn(&f.host.only());
    f.observe(&reference).await;
    assert_refused_run(&f.runner, &reference, &run_id, "thalamus_unavailable");
    assert_eq!(f.runner.step_refusal(&reference), None);
}

#[tokio::test]
async fn a_failed_refusal_ack_write_accepts_neither_the_refusal_nor_its_ack() {
    let f = fixture();
    let reference = owner().session_ref().unwrap();
    f.call(&owner(), "session.send", send("hello", "failed-ack"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let run_id = f.runner.active_run_id(&reference).unwrap();
    let entry = json!({"kind":"refused", "key":{"run_id":run_id,"step":1,"attempt":0}, "reason":"plan_stale"});
    let conn = rusqlite::Connection::open(f._dir.path().join("store.db")).unwrap();
    conn.execute_batch("CREATE TRIGGER refuse_ack BEFORE INSERT ON harness_runner_report_acks BEGIN SELECT RAISE(ABORT,'fixture rejects acknowledgement'); END;").unwrap();
    let reply = f
        .runner
        .drain_outbox(&reference, std::slice::from_ref(&entry), |_| async {
            Ok(())
        })
        .await;
    assert_eq!(
        reply,
        json!({"acks":[{"refused":"shim_unavailable"}]}),
        "a failed commit must not be acknowledged"
    );
    assert_eq!(
        f.runner.step_refusal(&reference),
        None,
        "the refusal escaped its failed acknowledgement transaction"
    );
    conn.execute_batch("DROP TRIGGER refuse_ack;").unwrap();
    let reply = f
        .runner
        .drain_outbox(&reference, &[entry], |_| async { Ok(()) })
        .await;
    assert_eq!(reply, json!({"acks":[{"acked":true}]}));
    assert_eq!(f.runner.step_refusal(&reference).unwrap().run_id, run_id);
}

#[tokio::test]
async fn a_refusals_deletion_and_its_run_end_commit_together() {
    let f = fixture();
    let reference = owner().session_ref().unwrap();
    f.call(&owner(), "session.send", send("hello", "atomic-end"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let run_id = f.runner.active_run_id(&reference).unwrap();
    f.runner.refuse_step(&reference, "plan_stale");
    f.host.stop_turn(&f.host.only());
    let conn = rusqlite::Connection::open(f._dir.path().join("store.db")).unwrap();
    conn.execute_batch("CREATE TRIGGER refuse_delete BEFORE DELETE ON harness_runner_step_refusals BEGIN SELECT RAISE(ABORT,'fixture rejects refusal deletion'); END;").unwrap();
    f.observe(&reference).await;
    let run = f
        .runner
        .store
        .read(&reference, |tx| tx.run::<crate::runner::RunRecord>(&run_id))
        .unwrap()
        .unwrap();
    assert_eq!(
        run.state, "active",
        "the end committed without consuming its refusal"
    );
    assert!(f.runner.step_refusal(&reference).is_some());
    conn.execute_batch("DROP TRIGGER refuse_delete;").unwrap();
    f.observe(&reference).await;
    assert_refused_run(&f.runner, &reference, &run_id, "plan_stale");
    assert!(f.runner.step_refusal(&reference).is_none());
}

/// A lost reply must not turn a long queue's earliest reports into cache misses.
#[tokio::test]
async fn forty_reports_are_applied_once_until_the_plugin_drops_them() {
    let f = fixture();
    let session = "forty-report-session";
    let entries: Vec<Value> = (0..40)
        .map(|step| json!({"kind":"rendered", "key":{"run_id":"r","step":step,"attempt":0}}))
        .collect();
    let applied = AtomicU32::new(0);
    for _ in 0..2 {
        let reply = f
            .runner
            .drain_outbox(session, &entries, |_| async {
                applied.fetch_add(1, Ordering::SeqCst);
                Ok(())
            })
            .await;
        assert_eq!(reply["acks"].as_array().unwrap().len(), 40);
        assert!(reply["acks"]
            .as_array()
            .unwrap()
            .iter()
            .all(|ack| ack["acked"] == true));
    }
    assert_eq!(
        applied.load(Ordering::SeqCst),
        40,
        "the lost reply caused duplicate report application"
    );
    let count = || {
        f.store
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT COUNT(*) FROM harness_runner_report_acks WHERE session_ref=?1",
                    [session],
                    |r| r.get::<_, u32>(0),
                )
            })
            .unwrap()
    };
    assert_eq!(
        count(),
        40,
        "every still-queued report needs its acknowledgement"
    );
    f.runner
        .drain_outbox("another-session", &entries[..1], |_| async { Ok(()) })
        .await;
    f.runner
        .drain_outbox(session, &[], |_| async {
            panic!("an empty queue has nothing to apply")
        })
        .await;
    assert_eq!(
        count(),
        0,
        "a drain without the old queue must prune its acknowledgements"
    );
    assert!(
        f.runner
            .store
            .read("another-session", |tx| tx
                .report_acked(&super::key(&entries[0]).unwrap(), None))
            .unwrap(),
        "pruning one session touched another"
    );
}

#[tokio::test]
async fn an_acknowledgement_from_another_restore_epoch_does_not_count() {
    let f = fixture();
    let entry = json!({"kind":"rendered", "key":{"run_id":"r","step":1,"attempt":0}});
    let key = super::key(&entry).unwrap();
    f.runner
        .store
        .write("s", |tx| tx.keep_report_ack(&key, Some("older-epoch"), 1))
        .unwrap();
    let applied = AtomicU32::new(0);
    let reply = f
        .runner
        .drain_outbox("s", &[entry], |_| async {
            applied.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
        .await;
    assert_eq!(reply, json!({"acks":[{"acked":true}]}));
    assert_eq!(applied.load(Ordering::SeqCst), 1);
}
