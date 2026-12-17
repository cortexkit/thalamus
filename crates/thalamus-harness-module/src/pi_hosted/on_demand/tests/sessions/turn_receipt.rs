//! A hosted Pi: the first send, which admits the session and starts its Pi, gets a turn
//! receipt. Once its run R has started, `session.send_status` and a repeated
//! `session.send` answer `delivered: {as: "turn", ref: R}`, while R runs and after it
//! ended, also when Pi finished the whole turn before the runner first read it.
use super::*;

fn assert_turn(reply: &Value, state: &str, run: &Value, what: &str) {
    assert_eq!(reply["state"], state, "{what}: {reply}");
    assert_eq!(reply["run_id"], *run, "{what}: {reply}");
    assert_eq!(reply["delivered"]["as"], "turn", "{what}: {reply}");
    assert_eq!(reply["delivered"]["ref"], *run, "{what}: {reply}");
}

async fn repeated(rig: &SessionRig, send: &Value) -> Value {
    open_tests::call_as(&rig.runner, &rig.binding, "session.send", send.clone())
        .await
        .unwrap()
}

/// The first send `delivery` on a fresh hosted Pi, whose turn Pi finishes before the
/// runner reads it when `at_once`.
async fn first_send(delivery: Option<Value>, at_once: bool) {
    let rig = SessionRig::new();
    let mut send = json!({"send_id": "first", "prompt": "first prompt", "tools": []});
    if let Some(delivery) = delivery {
        send["delivery"] = delivery;
    }
    let (generation, pid, _) = rig.attach_send(rig.send(send.clone(), None), None).await;
    tokio::time::timeout(WAIT, async {
        while !rig.rpc(&generation, pid).contains("\"type\":\"prompt\"") {
            rig.runner.host_reported(&rig.reference).await;
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    if !at_once {
        rig.journal_prompt(&generation, false).await;
        let started = rig.status("first").await;
        let run = started["run_id"].clone();
        assert!(run.is_string(), "{started}");
        assert_turn(&started, "active", &run, "send_status while the run runs");
        let again = repeated(&rig, &send).await;
        assert_turn(
            &again,
            "active",
            &run,
            "a repeated session.send while the run runs",
        );
    }
    rig.journal_prompt(&generation, true).await;
    let after = rig.status("first").await;
    let run = after["run_id"].clone();
    assert!(run.is_string(), "{after}");
    let ended = open_tests::run_end(&rig.runner, &rig.binding, &run).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    let after = rig.status("first").await;
    assert_turn(&after, "finished", &run, "send_status after the run ended");
    let again = repeated(&rig, &send).await;
    assert_turn(
        &again,
        "finished",
        &run,
        "a repeated session.send after the run ended",
    );
    rig.close().await;
}

#[tokio::test]
async fn a_first_send_to_a_hosted_pi_gets_a_turn_receipt_for_its_run() {
    for delivery in [None, Some(json!("queue")), Some(json!(["idle_start"]))] {
        first_send(delivery, false).await;
    }
}

#[tokio::test]
async fn a_hosted_pi_turn_that_ended_before_the_runner_read_it_keeps_its_turn_receipt() {
    for delivery in [None, Some(json!(["idle_start"]))] {
        first_send(delivery, true).await;
    }
}
