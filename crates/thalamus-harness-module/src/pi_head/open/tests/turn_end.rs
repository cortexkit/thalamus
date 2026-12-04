use super::*;
use thalamus_harness::ledger::ReceiptState;

fn failed_attempt(id: &str, at: u64, message: &str) -> Value {
    pi_entry(
        id,
        at,
        json!({"role":"assistant", "content":[], "stopReason":"error",
        "provider":"test", "model":"pi-model", "timestamp":at, "errorMessage":message}),
    )
}

async fn retry_wait(f: &Fixture) -> Handed {
    let handed = handed_send(f).await;
    f.pi.emit(json!({"type":"agent_start"}));
    f.pi.until_busy(Some(true)).await;
    store_entries(
        f,
        &handed.key,
        &[
            pi_user("retry-user", 10, "hello"),
            failed_attempt("first-failure", 20, "529: first failure"),
        ],
    )
    .await;
    f.pi.emit(
        json!({"type":"auto_retry_start", "attempt":1, "maxAttempts":1,
        "delayMs":2000, "errorMessage":"529: first failure"}),
    );
    // Pi isn't streaming during backoff. The state reply must not retire the turn.
    f.pi.state.lock().unwrap().streaming = false;
    f.pi.rpc.get_state().await.unwrap();
    Box::pin(f.endpoint.runner.host_reported(&handed.key)).await;
    handed
}

#[tokio::test]
async fn pi_retry_exhaustion_ends_with_the_last_error() {
    let f = fixture();
    let handed = retry_wait(&f).await;
    let runner = runner(&f);
    let status = call_as(
        &runner,
        &handed.core,
        "run.status",
        json!({"run_id":handed.run}),
    )
    .await
    .unwrap();
    assert_eq!(status["state"], "active", "{status}");
    f.pi.emit(json!({"type":"agent_start"}));
    store_entries(
        &f,
        &handed.key,
        &[failed_attempt("last-failure", 30, "503: final failure")],
    )
    .await;
    f.pi.emit(json!({"type":"auto_retry_end", "success":false, "attempt":1, "finalError":"503: final failure"}));
    f.pi.emit(json!({"type":"agent_settled", "aborted":false}));
    f.pi.rpc.get_state().await.unwrap();
    Box::pin(f.endpoint.take_in(&handed.key, false))
        .await
        .unwrap();
    let end = run_end(&runner, &handed.core, &json!(handed.run)).await;
    assert_eq!(end["state"], "error", "{end}");
    assert_eq!(end["error"]["status"], 503, "{end}");
    // The retry wait ended with the run: an ended run carries only its ending wait
    // (nobody acts on a final provider failure), never Pi's retry countdown.
    assert_eq!(end["awaits"]["party"], "nobody", "{end}");
}

#[tokio::test]
async fn pi_retry_abort_without_an_aborted_reply_ends_interrupted() {
    let f = fixture();
    let handed = retry_wait(&f).await;
    let runner = runner(&f);
    f.pi.emit(json!({"type":"auto_retry_end", "success":false, "attempt":1, "finalError":"Retry cancelled"}));
    f.pi.emit(json!({"type":"agent_settled", "aborted":true}));
    f.pi.rpc.get_state().await.unwrap();
    Box::pin(f.endpoint.take_in(&handed.key, false))
        .await
        .unwrap();
    let end = run_end(&runner, &handed.core, &json!(handed.run)).await;
    assert_eq!(end["state"], "interrupted", "{end}");
    assert_eq!(end["reason"], "host_interrupted", "{end}");
    assert!(end.get("error").is_none(), "{end}");
    assert!(end.get("awaits").is_none(), "{end}");
}

async fn held_steers(count: usize) -> (Fixture, String, crate::runner::Binding, String) {
    let f = fixture();
    let handed = handed_send(&f).await;
    f.pi.emit(json!({"type":"agent_start"}));
    f.pi.until_busy(Some(true)).await;
    store_entries(&f, &handed.key, &[pi_user("first-user", 10, "hello")]).await;
    for index in 0..count {
        call_as(&f.endpoint.runner, &handed.core, "session.send", json!({
            "send_id":format!("held-{index}"), "prompt":format!("held text {index}"), "delivery":"steer"
        })).await.unwrap();
        given_to_pi(&f, index + 2).await;
    }
    (f, handed.key, handed.core, handed.run)
}

async fn settle(f: &Fixture, key: &str) {
    store_entries(f, key, &[pi_reply("first-reply", 20)]).await;
    f.pi.emit(json!({"type":"agent_settled"}));
    f.pi.until_busy(Some(false)).await;
    f.endpoint.runner.host_reported(key).await;
}

#[tokio::test]
async fn two_steers_held_at_a_normal_turn_end_start_one_ordered_successor() {
    let (f, key, core, old_run) = held_steers(2).await;
    // Real Pi sets its busy state before acknowledging a successful prompt. Hold
    // the stand-in's acknowledgement until its start event has set that state too.
    f.pi.state.lock().unwrap().hold = Some("prompt");
    settle(&f, &key).await;
    let given = given_to_pi(&f, 5).await;
    let commands = f.pi.commands.lock().unwrap().clone();
    for command in commands
        .iter()
        .filter(|command| command["type"] == "prompt" || command["type"] == "steer")
    {
        assert!(
            command.get("images").is_none(),
            "a text-only replay changed shape: {command}"
        );
    }
    assert_eq!(
        &given[3..],
        &[
            ("prompt".into(), "held text 0".into()),
            ("steer".into(), "held text 1".into())
        ]
    );
    f.pi.emit(json!({"type":"agent_start"}));
    f.pi.until_busy(Some(true)).await;
    f.pi.release_held().await;
    f.pi.state.lock().unwrap().queued.clear();
    store_entries(
        &f,
        &key,
        &[
            pi_user("held-first", 30, "held text 0"),
            pi_user("held-second", 40, "held text 1"),
        ],
    )
    .await;
    let first = call_as(
        &f.endpoint.runner,
        &core,
        "session.send_status",
        json!({"send_id":"held-0"}),
    )
    .await
    .unwrap();
    let second = call_as(
        &f.endpoint.runner,
        &core,
        "session.send_status",
        json!({"send_id":"held-1"}),
    )
    .await
    .unwrap();
    assert_ne!(first["run_id"], json!(old_run));
    assert_eq!(first["run_id"], second["run_id"]);
    assert_eq!(first["delivered"]["as"], "turn");
    assert_eq!(second["delivered"]["as"], "step");
    let runs = f.endpoint.host.runs_for_test(&key);
    assert!(
        runs.iter()
            .find(|run| run.run_id == old_run)
            .unwrap()
            .steers
            .is_empty(),
        "{runs:?}"
    );
}

#[tokio::test]
async fn a_clear_that_lists_an_unaccounted_message_never_replays_the_steer() {
    let (f, key, _, _) = held_steers(1).await;
    f.pi.state
        .lock()
        .unwrap()
        .queued
        .push("unaccounted message".into());
    settle(&f, &key).await;
    let receipts = receipts_with(&f, "held text 0");
    assert_eq!(receipts.len(), 1);
    assert_eq!(receipts[0].state, ReceiptState::OutcomeUnknown);
    assert_eq!(
        given_to_pi(&f, 2).await.len(),
        2,
        "an unverified clear was replayed"
    );
}

#[tokio::test]
async fn draining_leaves_a_held_steer_in_pi_instead_of_starting_a_replay() {
    let (f, key, _, _) = held_steers(1).await;
    f.endpoint.host.close_steer_replays();
    settle(&f, &key).await;
    assert_eq!(f.pi.state.lock().unwrap().queued.len(), 1);
    assert!(!f.pi.kinds().iter().any(|kind| kind == "clear_queue"));
    assert_eq!(given_to_pi(&f, 2).await.len(), 2);
}
