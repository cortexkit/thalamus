//! A send that starts its own turn at once gets a turn receipt. Once its run R has
//! started, `session.send_status` and a repeated `session.send` answer
//! `delivered: {as: "turn", ref: R}`, while R runs and after it ended. That holds for a
//! first send that admits the session, an idle legacy queue, interrupt or absent delivery,
//! and an idle `delivery` list that starts with `idle_start`. The first `session.send` reply is
//! given before the host has the prompt, so it carries no receipt yet: the receipt only
//! moves forward, from none to `turn`.
use super::{owner, send, Fixture};
use serde_json::{json, Value};
use std::sync::atomic::Ordering;
use thalamus_harness::{
    contract::{DeliveryId, LandedVia},
    ledger::{LandedEvidence, ReceiptState, Timestamp},
};

/// The deliveries a send can name and still start its own turn on an idle session.
fn immediate_starts() -> [(&'static str, Option<Value>); 5] {
    [
        ("absent", None),
        ("legacy-queue", Some(json!("queue"))),
        // With no turn running there is nothing to interrupt, so it starts its own turn.
        ("legacy-interrupt", Some(json!("interrupt"))),
        ("idle-start-list", Some(json!(["idle_start"]))),
        (
            "steer-then-idle-start-list",
            Some(json!(["steer", "idle_start"])),
        ),
    ]
}

/// One handler call and its answer, as a reader sample keeps it.
struct Step {
    name: &'static str,
    method: &'static str,
    params: Value,
    reply: Value,
}

async fn call(
    f: &Fixture,
    steps: &mut Vec<Step>,
    name: &'static str,
    method: &'static str,
    params: Value,
) -> Value {
    let reply = f.call(&owner(), method, params.clone()).await.unwrap();
    steps.push(Step {
        name,
        method,
        params,
        reply: reply.clone(),
    });
    reply
}

fn assert_turn(reply: &Value, state: &str, run: &Value, what: &str) {
    assert_eq!(reply["state"], state, "{what}: {reply}");
    assert_eq!(reply["run_id"], *run, "{what}: {reply}");
    assert_eq!(reply["delivered"]["as"], "turn", "{what}: {reply}");
    assert_eq!(reply["delivered"]["ref"], *run, "{what}: {reply}");
}

/// A turn that ran and ended on `f`, so the session is idle for the next send.
async fn an_earlier_turn(f: &Fixture) {
    let key = owner().session_ref().unwrap();
    f.call(&owner(), "session.send", send("earlier", "earlier"))
        .await
        .unwrap();
    f.handover_finished(&key).await;
    f.observe(&key).await;
    f.host.answer(&f.host.only(), "earlier answer");
    f.observe(&key).await;
    let earlier = f
        .call(
            &owner(),
            "session.send_status",
            json!({"send_id": "earlier"}),
        )
        .await
        .unwrap();
    assert_eq!(earlier["state"], "finished", "{earlier}");
}

/// How the host's turn for the send goes before the runner first looks at it.
#[derive(Clone, Copy, PartialEq)]
enum Turn {
    /// The turn is still running when the runner looks.
    Running,
    /// The host has already answered and ended the turn.
    AnsweredAtOnce,
    /// The host failed the turn without a reply.
    FailedAtOnce,
}

/// Send `delivery` (on a fresh session when `first`, else after an earlier turn), and
/// check its receipt while its run runs (unless the turn ended at once) and after it ended.
/// Returns the handler calls made.
async fn turn_receipt(first: bool, delivery: Option<Value>, turn: Turn) -> Vec<Step> {
    let f = super::fixture();
    let key = owner().session_ref().unwrap();
    if !first {
        an_earlier_turn(&f).await;
    }
    let mut steps = Vec::new();
    let mut request = send("start a turn", "starter");
    if let Some(delivery) = delivery {
        request["delivery"] = delivery;
    }
    let sent = call(&f, &mut steps, "send", "session.send", request.clone()).await;
    assert_eq!(sent["state"], "pending", "{sent}");
    assert!(
        sent.get("delivered").is_none(),
        "answered before the host had it: {sent}"
    );
    f.handover_finished(&key).await;
    match turn {
        Turn::Running => {}
        Turn::AnsweredAtOnce => f.host.answer(&f.host.only(), "a quick answer"),
        Turn::FailedAtOnce => {
            *f.host.failed_turn.lock().unwrap() = Some(json!({
                "type": "provider.rate-limit", "message": "The usage limit has been reached",
                "status": 429
            }));
            f.host.stop_turn(&f.host.only());
        }
    }
    f.observe(&key).await;
    let status = call(
        &f,
        &mut steps,
        "send_status_started",
        "session.send_status",
        json!({"send_id": "starter"}),
    )
    .await;
    let run = status["run_id"].clone();
    assert!(run.is_string(), "{status}");
    let started = if turn == Turn::Running {
        "active"
    } else {
        "finished"
    };
    assert_turn(&status, started, &run, "send_status once the run started");
    let again = call(
        &f,
        &mut steps,
        "send_repeated_started",
        "session.send",
        request.clone(),
    )
    .await;
    assert_turn(
        &again,
        started,
        &run,
        "a repeated session.send once the run started",
    );
    if turn == Turn::Running {
        f.host.answer(&f.host.only(), "the answer");
        f.observe(&key).await;
    }
    let ended = call(
        &f,
        &mut steps,
        "send_status_ended",
        "session.send_status",
        json!({"send_id": "starter"}),
    )
    .await;
    assert_turn(&ended, "finished", &run, "send_status after the run ended");
    let again = call(
        &f,
        &mut steps,
        "send_repeated_ended",
        "session.send",
        request,
    )
    .await;
    assert_turn(
        &again,
        "finished",
        &run,
        "a repeated session.send after the run ended",
    );
    let status = f
        .call(&owner(), "run.status", json!({"run_id": run}))
        .await
        .unwrap();
    let expected = if turn == Turn::FailedAtOnce {
        "error"
    } else {
        "completed"
    };
    assert_eq!(status["state"], expected, "{status}");
    steps
}

#[tokio::test]
async fn a_first_send_gets_a_turn_receipt_for_its_run() {
    for (name, delivery) in immediate_starts() {
        eprintln!("first send, delivery {name}");
        let steps = turn_receipt(true, delivery, Turn::Running).await;
        if name == "absent" {
            record(
                "first-send.json",
                "A first send that admits the session (no delivery).",
                &steps,
            );
        }
    }
}

#[tokio::test]
async fn an_idle_send_gets_a_turn_receipt_for_its_run() {
    for (name, delivery) in immediate_starts() {
        eprintln!("idle send, delivery {name}");
        let steps = turn_receipt(false, delivery, Turn::Running).await;
        match name {
            "legacy-queue" => record(
                "legacy-queue-on-idle.json",
                "A legacy `delivery: \"queue\"` send on an idle session.",
                &steps,
            ),
            "legacy-interrupt" => record(
                "legacy-interrupt-on-idle.json",
                "A legacy `delivery: \"interrupt\"` send on an idle session.",
                &steps,
            ),
            "idle-start-list" => record(
                "idle-delivery-list-idle-start.json",
                "A `delivery: [\"idle_start\"]` send on an idle session.",
                &steps,
            ),
            _ => {}
        }
    }
}

/// A turn the host ends before the runner first looks at it, answered or failed, still
/// gives its send the turn receipt.
#[tokio::test]
async fn a_turn_that_ended_before_the_runner_looked_keeps_its_turn_receipt() {
    for turn in [Turn::AnsweredAtOnce, Turn::FailedAtOnce] {
        for first in [true, false] {
            for (_, delivery) in immediate_starts() {
                turn_receipt(first, delivery, turn).await;
            }
        }
    }
}

/// The runner refused the run's first model step before it saw the prompt land, and the
/// host failed the turn for it. Once the host's history shows the prompt landed, the send
/// has its turn receipt, naming the run that ended.
#[tokio::test]
async fn a_run_refused_before_its_landing_was_seen_gets_its_turn_receipt_once_it_lands() {
    let f = super::fixture();
    let key = owner().session_ref().unwrap();
    // The host stores the prompt and starts its turn, but its landing isn't confirmed yet.
    *f.host.hold_next_handoff.lock().unwrap() = true;
    let sent = f
        .call(&owner(), "session.send", send("refused at once", "refused"))
        .await
        .unwrap();
    let run = sent["run_id"].clone();
    f.handover_finished(&key).await;
    f.runner.refuse_step(&key, "a_test_refusal");
    *f.host.failed_turn.lock().unwrap() =
        Some(json!({"type": "unknown", "message": "a_test_refusal"}));
    f.host.stop_turn(&f.host.only());
    f.observe(&key).await;
    let before = f
        .call(
            &owner(),
            "session.send_status",
            json!({"send_id": "refused"}),
        )
        .await
        .unwrap();
    // Nothing confirms the prompt reached the host yet, so there is no receipt.
    assert!(before.get("delivered").is_none(), "{before}");

    let stored = json!(["prefrontal-core", "refused"]).to_string();
    let record: crate::runner::SendRecord = f
        .runner
        .store
        .read(&key, |tx| tx.send(&stored))
        .unwrap()
        .unwrap();
    let id = DeliveryId(record.delivery_id);
    let message = f
        .ledger
        .lock()
        .unwrap()
        .record(&id)
        .unwrap()
        .unwrap()
        .host_metadata
        .unwrap()
        .message_id;
    let now = f.clock.load(Ordering::SeqCst);
    f.ledger
        .lock()
        .unwrap()
        .transition(
            &id,
            ReceiptState::Landed {
                via: LandedVia::Native,
                evidence: LandedEvidence::HostHistory {
                    message_id: message,
                },
            },
            Timestamp(now),
        )
        .unwrap();
    f.observe(&key).await;
    let status = f
        .call(
            &owner(),
            "session.send_status",
            json!({"send_id": "refused"}),
        )
        .await
        .unwrap();
    let ended = f
        .call(&owner(), "run.status", json!({"run_id": run}))
        .await
        .unwrap();
    assert_eq!(ended["state"], "error", "{ended}");
    assert_eq!(ended["error"]["provider_code"], "step_refused", "{ended}");
    assert_turn(
        &status,
        "finished",
        &run,
        "send_status once the landing is seen",
    );
}

/// Write `steps` as the reader sample `name` when the recording job names its folder.
fn record(name: &str, about: &str, steps: &[Step]) {
    let Some(directory) = std::env::var_os("THALAMUS_TURN_RECEIPT_SAMPLES") else {
        return;
    };
    let directory = std::path::PathBuf::from(directory);
    std::fs::create_dir_all(&directory).unwrap();
    let body = json!({
        "about": about,
        "steps": steps.iter().map(|step| json!({
            "step": step.name, "method": step.method, "params": step.params, "reply": step.reply,
        })).collect::<Vec<_>>(),
    });
    let mut text = serde_json::to_string_pretty(&body).unwrap();
    text.push('\n');
    std::fs::write(directory.join(name), text).unwrap();
}
