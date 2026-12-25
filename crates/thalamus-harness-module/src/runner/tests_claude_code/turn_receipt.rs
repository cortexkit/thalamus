//! Claude Code, played through the module's host: a send that starts its own turn at once
//! gets a turn receipt. Once its run R has started, `session.send_status` and a repeated
//! `session.send` answer `delivered: {as: "turn", ref: R}`, while R runs and after it
//! ended, also when Claude Code finished the whole turn before the runner first read it.
use super::live::played;
use super::*;
use serde_json::json;
use thalamus_harness::ledger::ReceiptState;

/// The deliveries an idle send can name and still start its own turn at once.
fn immediate_starts() -> [(&'static str, Option<Value>); 4] {
    [
        ("absent", None),
        ("queue", Some(json!("queue"))),
        ("list", Some(json!(["idle_start"]))),
        ("steer-list", Some(json!(["steer", "idle_start"]))),
    ]
}

fn assert_turn(reply: &Value, state: &str, run: &Value, what: &str) {
    assert_eq!(reply["state"], state, "{what}: {reply}");
    assert_eq!(reply["run_id"], *run, "{what}: {reply}");
    assert_eq!(reply["delivered"]["as"], "turn", "{what}: {reply}");
    assert_eq!(reply["delivered"]["ref"], *run, "{what}: {reply}");
}

impl Rig {
    /// Send `body`, as a caller does again after a `transient` refusal while the host
    /// starts. Answers the first reply.
    async fn sent(&self, body: &Value) -> Value {
        let request =
            serde_json::to_vec(&json!({"method": "session.send", "params": body})).unwrap();
        for _ in 0..5 {
            match self.runner.dispatch(&self.binding, &request).await {
                Ok(reply) => return serde_json::from_str(&reply).unwrap(),
                Err(refusal) if refusal.code == "transient" => continue,
                Err(refusal) => panic!("session.send: {refusal:?}"),
            }
        }
        panic!("session.send stayed transient");
    }

    /// The stdin uuid the delivery of `text` went under, once the runner handed it over.
    async fn handed_uuid(&self, text: &str) -> String {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let receipts = self
                ._f
                .ledger
                .lock()
                .unwrap()
                .session_receipts(&self.handle)
                .unwrap();
            if let Some(receipt) = receipts.iter().find(|receipt| {
                receipt.request.text == text && receipt.state != ReceiptState::Accepted
            }) {
                let uuid = crate::claude_code::host::delivery_uuid(&receipt.request.delivery_id);
                // The receipt moves on a moment before the host knows the prompt, and what
                // the played process says of a prompt that the host doesn't know is lost.
                self.handover_finished().await;
                return uuid;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "{text:?} was never handed over"
            );
            self.call("session.head", json!({})).await;
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }

    /// `send_status` of `starter` once `done` holds for it.
    async fn starter_status(&self, what: &str, done: impl Fn(&Value) -> bool) -> Value {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
        loop {
            self.catch_up().await;
            let status = self
                .call("session.send_status", json!({"send_id": "starter"}))
                .await;
            if done(&status) {
                return status;
            }
            assert!(tokio::time::Instant::now() < deadline, "{what}: {status}");
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    }

    /// The played process answered request `id` (`mid`) and ended the turn of stdin `uuid`.
    fn answered(&self, uuid: &str, id: &str, mid: &str) {
        let mut answer: Value = serde_json::from_str(&facts_row(
            mid,
            json!([{"type": "text", "text": "answered"}]),
            5,
            "end_turn",
            10,
            2,
        ))
        .unwrap();
        answer["requestRef"] = json!(id);
        self.append(&[answer.to_string()]);
        self.stdout(
            json!({"type": "result", "subtype": "success", "is_error": false,
            "terminal_reason": "completed"}),
        );
        self.stdout(
            json!({"type": "command_lifecycle", "state": "completed", "command_uuid": uuid}),
        );
    }
}

/// Send `delivery` on an idle played session, and check its receipt while its run runs
/// (unless `at_once`, where Claude Code ends the turn before the runner reads it) and
/// after the run ended.
async fn turn_receipt(name: &str, delivery: Option<Value>, at_once: bool) {
    let rig = played(name).await;
    let mut body = json!({"prompt": "start a turn", "send_id": "starter"});
    if let Some(delivery) = delivery {
        body["delivery"] = delivery;
    }
    let reply = rig.sent(&body).await;
    assert_eq!(reply["state"], "pending", "{reply}");
    assert!(reply.get("delivered").is_none(), "{reply}");
    let uuid = rig.handed_uuid("start a turn").await;
    rig.took(&uuid, &says("user", "start a turn"), "starter-request");
    if at_once {
        rig.answered(&uuid, "starter-request", "msg_answer");
    } else {
        let started = rig
            .starter_status("the run never started", |status| {
                status["delivered"].is_object()
            })
            .await;
        let run = started["run_id"].clone();
        assert_turn(&started, "active", &run, "send_status while the run runs");
        let again = rig.sent(&body).await;
        assert_turn(
            &again,
            "active",
            &run,
            "a repeated session.send while the run runs",
        );
        rig.answered(&uuid, "starter-request", "msg_answer");
    }
    let ended = rig
        .starter_status("the run never ended", |status| {
            status["state"] == "finished"
        })
        .await;
    let run = ended["run_id"].clone();
    assert!(run.is_string(), "{ended}");
    assert_turn(&ended, "finished", &run, "send_status after the run ended");
    let again = rig.sent(&body).await;
    assert_turn(
        &again,
        "finished",
        &run,
        "a repeated session.send after the run ended",
    );
    let status = rig.call("run.status", json!({"run_id": run})).await;
    assert_eq!(status["state"], "completed", "{status}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_idle_send_gets_a_turn_receipt_for_its_run() {
    for (name, delivery) in immediate_starts() {
        turn_receipt(&format!("cc-turn-receipt-{name}"), delivery, false).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_turn_that_ended_before_the_runner_read_it_keeps_its_turn_receipt() {
    for (name, delivery) in immediate_starts() {
        turn_receipt(&format!("cc-turn-receipt-at-once-{name}"), delivery, true).await;
    }
}
