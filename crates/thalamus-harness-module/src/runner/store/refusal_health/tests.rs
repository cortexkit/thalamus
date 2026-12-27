use crate::health::Health;
use crate::runner::stand_in::{fixture, owner, Fixture};
use crate::runner::store::refusal_health::Index;
use crate::runner::store::refusal_health::Session;
use crate::runner::tests::send;
use crate::runner::{Binding, RunRecord, StepRefusal};
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use subc_protocol::session::HealthStatus;

async fn refused(f: &Fixture, binding: &Binding, id: &str, reason: &str) -> String {
    let reference = binding.session_ref().unwrap();
    let sent = f
        .call(binding, "session.send", send("try a step", id))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    f.runner.refuse_step(&reference, reason);
    let session = f.runner.session(&reference).unwrap().unwrap();
    f.host.stop_turn(&session.host.unwrap().id.0);
    f.observe(&reference).await;
    let run_id = sent["run_id"].as_str().unwrap();
    let status = f
        .call(binding, "run.status", json!({"run_id":run_id}))
        .await
        .unwrap();
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(status["error"]["provider_code"], "step_refused", "{status}");
    assert_eq!(status["error"]["reason"], reason, "{status}");
    run_id.to_owned()
}

fn health(f: &Fixture) -> Health {
    let health = Health::default();
    health.storage(None);
    health.connected(true);
    health.runner(&f.runner);
    health
}

#[tokio::test]
async fn three_refused_runs_degrade_health_and_a_completed_run_clears_it() {
    let f = fixture();
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    let health = health(&f);
    let logs = Logs::default();
    let _capture = crate::test_tracing::enter(logs.clone());
    for n in 1..=3 {
        refused(&f, &binding, &format!("refusal-{n}"), "plan_stale").await;
        let (status, reason, metrics) = health.report();
        if n < 3 {
            assert_eq!(metrics["sessions_refusing_steps"], 0);
            assert_eq!(status, HealthStatus::Ok);
            assert!(reason.is_none());
            assert!(logs.0.lock().unwrap().is_empty());
        } else {
            assert_eq!(
                metrics["sessions_refusing_steps"], 1,
                "three refused runs must count the session"
            );
            assert_eq!(status, HealthStatus::Degraded);
            assert_eq!(
                reason.as_deref(),
                Some("1 sessions cannot take a model step (plan_stale)")
            );
            assert_eq!(metrics["components"]["refusing_steps"]["ready"], false);
        }
    }
    refused(&f, &binding, "still-refused", "plan_stale").await;
    f.observe(&reference).await;
    let sent = f
        .call(&binding, "session.send", send("try again", "good"))
        .await
        .unwrap();
    // Starting a run is not evidence of recovery: only its ending clears the count.
    assert_eq!(f.runner.refusing_steps_health().0, 1);
    f.handover_finished(&reference).await;
    f.host.answer(&f.host.only(), "done");
    f.observe(&reference).await;
    let status = f
        .call(&binding, "run.status", json!({"run_id":sent["run_id"]}))
        .await
        .unwrap();
    assert_eq!(status["state"], "completed");
    let (status, reason, metrics) = health.report();
    assert_eq!(metrics["sessions_refusing_steps"], 0);
    assert_eq!(status, HealthStatus::Ok);
    assert!(reason.is_none());

    let session = f.runner.session(&reference).unwrap().unwrap();
    let logs = logs.0.lock().unwrap();
    assert_eq!(
        logs.len(),
        2,
        "one entry and one exit, not a line per run: {logs:?}"
    );
    assert_eq!(logs[0].0, tracing::Level::WARN);
    assert_eq!(logs[1].0, tracing::Level::INFO);
    for (_, fields) in logs.iter() {
        assert_eq!(fields["session"], reference);
        assert_eq!(
            fields["host_session"],
            session.host.as_ref().unwrap().native_id.0
        );
        assert_eq!(fields["harness"], session.harness);
        assert_eq!(fields["reason"], "plan_stale");
    }
}

#[tokio::test]
async fn different_refusal_reasons_do_not_form_a_streak() {
    let f = fixture();
    for (n, reason) in [
        "plan_stale",
        "thalamus_unavailable",
        "plan_stale",
        "plan_stale",
    ]
    .iter()
    .enumerate()
    {
        refused(&f, &owner(), &format!("mixed-{n}"), reason).await;
        assert_eq!(f.runner.refusing_steps_health(), (0, None));
    }
    refused(&f, &owner(), "third-same", "plan_stale").await;
    assert_eq!(f.runner.refusing_steps_health().0, 1);
}

#[tokio::test]
async fn refusing_steps_count_survives_restart_without_relogging_entry() {
    let mut f = fixture();
    for n in 0..3 {
        refused(&f, &owner(), &format!("restart-{n}"), "plan_stale").await;
    }
    let logs = Logs::default();
    let _capture = crate::test_tracing::enter(logs.clone());
    f.restart();
    let (status, reason, metrics) = health(&f).report();
    assert_eq!(status, HealthStatus::Degraded);
    assert_eq!(metrics["sessions_refusing_steps"], 1);
    assert!(reason.unwrap().contains("plan_stale"));
    assert!(logs.0.lock().unwrap().is_empty());
    refused(&f, &owner(), "after-restart", "plan_stale").await;
    assert!(logs.0.lock().unwrap().is_empty());
}

#[tokio::test]
async fn refusing_steps_excludes_expired_released_and_rolled_back_endings() {
    let f = fixture();
    let reference = owner().session_ref().unwrap();
    for n in 0..3 {
        refused(&f, &owner(), &format!("lifetime-{n}"), "plan_stale").await;
    }
    let mut session = f.runner.session(&reference).unwrap().unwrap();
    session.expired_at = Some(f.runner.now());
    let rolled_back = f.runner.store.write(&reference, |tx| {
        let mut run: RunRecord = tx.run_summaries()?.pop().unwrap();
        run.state = "completed".into();
        run.error = None;
        tx.put_run_state(&run.run_id, &run)?;
        Err::<(), _>(rusqlite::Error::InvalidQuery)
    });
    assert!(rolled_back.is_err());
    assert_eq!(f.runner.refusing_steps_health().0, 1);
    // A snapshot needs no store connection, even while its writer is held.
    f.store
        .with_conn_fenced(|_| {
            assert_eq!(f.runner.refusing_steps_health().0, 1);
            Ok(())
        })
        .unwrap();
    f.runner
        .store
        .write(&reference, |tx| tx.put_session(&session, f.runner.now()))
        .unwrap();
    assert_eq!(f.runner.refusing_steps_health().0, 0);
    session.expired_at = None;
    f.runner
        .store
        .write(&reference, |tx| tx.put_session(&session, f.runner.now()))
        .unwrap();
    assert_eq!(f.runner.refusing_steps_health().0, 1);
    session.ended_reason = Some("released".into());
    f.runner
        .store
        .write(&reference, |tx| tx.put_session(&session, f.runner.now()))
        .unwrap();
    assert_eq!(f.runner.refusing_steps_health().0, 0);
    session.ended_reason = None;
    f.runner
        .store
        .write(&reference, |tx| tx.put_session(&session, f.runner.now()))
        .unwrap();
    assert_eq!(f.runner.refusing_steps_health().0, 1);
    f.runner
        .retire(&reference, &mut session, f.runner.now())
        .unwrap();
    assert_eq!(f.runner.refusing_steps_health().0, 0);
}

#[tokio::test]
async fn refusal_health_recognizes_pre_request_errors_and_preserves_other_reasons() {
    let mut f = fixture();
    let reference = owner().session_ref().unwrap();
    let mut runs = Vec::new();
    for n in 0..3 {
        runs.push(refused(&f, &owner(), &format!("encoding-{n}"), "plan_stale").await);
    }
    for code in ["compaction_unavailable", "host_relaunch_failed"] {
        f.runner
            .store
            .write(&reference, |tx| {
                for id in &runs {
                    let mut run: RunRecord = tx.run(id)?.unwrap();
                    run.run_id = format!("{id}-{code}");
                    run.error =
                        Some(json!({"class":code,"provider_code":code,"message":"not sent"}));
                    tx.put_run_state(&run.run_id, &run)?;
                }
                Ok(())
            })
            .unwrap();
        f.restart();
        let health = health(&f);
        assert_eq!(
            health.report_with_cause().1,
            Some(crate::causes::HarnessCause::StepsRefused { chats: Some(1) })
        );
        health.observation(Some("another degraded component".into()));
        let (status, detail, metrics) = health.report();
        assert_eq!(status, HealthStatus::Degraded);
        assert_eq!(detail.as_deref(), Some("another degraded component"));
        assert_eq!(
            health.report_with_cause().1,
            Some(crate::causes::HarnessCause::EventsNotKept)
        );
        assert_eq!(metrics["sessions_refusing_steps"], 1);
        assert_eq!(
            metrics["components"]["refusing_steps"]["reason"],
            format!("1 sessions cannot take a model step ({code})")
        );
    }
    assert_eq!(
        StepRefusal::ending_reason("error", &json!({"provider_code":"provider_failure"})),
        None
    );
    assert_eq!(
        StepRefusal::ending_reason("error", &json!({"provider_code":"step_refused"})),
        None
    );
    for state in ["completed", "cancelled", "interrupted", "pending", "active"] {
        assert_eq!(
            StepRefusal::ending_reason(
                state,
                &json!({"provider_code":"step_refused","reason":"plan_stale"})
            ),
            None
        );
    }
}

#[tokio::test]
async fn an_older_run_completing_after_three_newer_refusals_clears_the_streak() {
    let mut f = fixture();
    let reference = owner().session_ref().unwrap();
    let sent = f
        .call(
            &owner(),
            "session.send",
            send("older running turn", "older"),
        )
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let older_id = sent["run_id"].as_str().unwrap();
    f.runner
        .store
        .write(&reference, |tx| {
            let older: RunRecord = tx.run(older_id)?.unwrap();
            assert_eq!(older.state, "active");
            for n in 0..3 {
                let mut newer = older.clone();
                newer.run_id = format!("newer-refused-{n}");
                newer.state = "error".into();
                newer.error = Some(json!({"provider_code":"step_refused","reason":"plan_stale"}));
                newer.ended_at = Some(f.runner.now());
                tx.put_run_state(&newer.run_id, &newer)?;
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(f.runner.refusing_steps_health().0, 1);
    f.clock.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    f.runner
        .store
        .write(&reference, |tx| {
            let mut older: RunRecord = tx.run(older_id)?.unwrap();
            older.state = "completed".into();
            older.ended_at = Some(f.runner.now());
            tx.put_run_state(older_id, &older)
        })
        .unwrap();
    assert_eq!(f.runner.refusing_steps_health(), (0, None));
    // Updating diagnostics on an old refusal is not a new ending.
    f.runner
        .store
        .write(&reference, |tx| {
            let mut ended: RunRecord = tx.run("newer-refused-2")?.unwrap();
            ended.end_detail = Some(json!({"diagnostic":"updated"}));
            tx.put_run_state(&ended.run_id, &ended)
        })
        .unwrap();
    assert_eq!(f.runner.refusing_steps_health(), (0, None));
    f.restart();
    assert_eq!(f.runner.refusing_steps_health(), (0, None));
}

/// The tally is worked out inside the store write that moves a session or ends a run. A
/// session record that names no harness still commits, and is not counted.
#[tokio::test]
async fn a_session_record_without_a_harness_never_fails_its_write() {
    let f = fixture();
    let store = &f.runner.store;
    store
        .write("no-harness", |tx| {
            tx.put_session(&json!({"lineage": "first"}), 1)
        })
        .unwrap();
    // A move to another history line is one of the writes that reads the tally.
    store
        .write("no-harness", |tx| {
            tx.put_session(&json!({"lineage": "second"}), 2)
        })
        .unwrap();
    assert_eq!(f.runner.refusing_steps_health(), (0, None));
}

/// At start the tally reads each session's newest endings from the store. An ending whose
/// stored error is not a JSON object is read as an ending that was no refusal; it never
/// keeps the store from opening.
#[tokio::test]
async fn an_ending_whose_error_is_not_an_object_is_read_as_no_refusal() {
    let mut f = fixture();
    let reference = owner().session_ref().unwrap();
    let run = refused(&f, &owner(), "odd-error", "plan_stale").await;
    f.runner
        .store
        .write(&reference, |tx| {
            let mut ended: RunRecord = tx.run(&run)?.unwrap();
            ended.error = Some(json!("a bare string"));
            tx.put_run_state(&ended.run_id, &ended)
        })
        .unwrap();
    f.restart();
    assert_eq!(f.runner.refusing_steps_health(), (0, None));
}

#[test]
fn refusal_health_names_the_most_common_reason_with_a_deterministic_tie() {
    let mut index = Index::default();
    for (reference, reason) in [
        ("one", "z_reason"),
        ("two", "plan_stale"),
        ("three", "z_reason"),
    ] {
        index.insert(
            reference,
            Session {
                harness: "pi".into(),
                native: reference.into(),
                reason: Some(reason.into()),
                streak: 3,
                ..Session::default()
            },
        );
    }
    assert_eq!(
        index.snapshot(),
        (
            3,
            Some("3 sessions cannot take a model step (z_reason)".into())
        )
    );
    index.update("one", None);
    assert_eq!(
        index.snapshot(),
        (
            2,
            Some("2 sessions cannot take a model step (plan_stale)".into())
        )
    );
}

type LogEvents = Vec<(tracing::Level, BTreeMap<String, String>)>;

#[derive(Clone, Default)]
struct Logs(Arc<Mutex<LogEvents>>);

impl crate::test_tracing::Capture for Logs {
    fn event(&self, event: &tracing::Event<'_>) {
        struct Fields(BTreeMap<String, String>);
        impl tracing::field::Visit for Fields {
            fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                self.0.insert(field.name().into(), value.into());
            }
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0.insert(field.name().into(), format!("{value:?}"));
            }
        }
        let mut fields = Fields(BTreeMap::new());
        event.record(&mut fields);
        if fields.0.get("message").is_some_and(|message| {
            matches!(
                message.as_str(),
                "session cannot take a model step"
                    | "session no longer repeatedly blocked before a model step"
            )
        }) {
            self.0
                .lock()
                .unwrap()
                .push((*event.metadata().level(), fields.0));
        }
    }
}
