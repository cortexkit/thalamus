//! Antigravity: a send that starts its own turn at once gets a turn receipt. Once its run
//! R has started, `session.send_status` and a repeated `session.send` answer
//! `delivered: {as: "turn", ref: R}`, also after R ended. The stand-in upstream answers
//! at once, so these turns end about as soon as they start.
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_hold_wins_a_delayed_handover_then_wakes_one_turn() {
    use crate::runner::host::{AdmissionPause, ADMISSION_PAUSES};

    let rig = Rig::new();
    let module = rig.start().await;
    let binding = rig.binding();
    let reference = binding.session_ref().unwrap();
    module.runner.set_session_holds(true);
    let id = json!(["prefrontal-core", "hold-race"]).to_string();
    let delivery_id = format!(
        "{}{}:1:{}:start",
        crate::runner::DELIVERY_PREFIX,
        reference,
        crate::runner::send::short(&id)
    );
    let pause = Arc::new(AdmissionPause::default());
    ADMISSION_PAUSES
        .lock()
        .unwrap()
        .insert(delivery_id, pause.clone());
    let marker = "HOLD_RACE_ANTIGRAVITY";
    let send = module
        .call(
            &binding,
            "session.send",
            json!({
                "send_id":"hold-race", "prompt":marker, "plan":plan(),
                "model":{"provider":"google","model":AGENT_MODEL}
            }),
        )
        .await;
    tokio::time::timeout(Duration::from_secs(30), pause.reached.notified())
        .await
        .unwrap();
    assert_eq!(
        module
            .call(&binding, "session.hold", json!({"on":true,"rev":1}))
            .await["waiting"],
        1
    );
    pause.go.notify_one();
    module.runner.handover_finished_for_test(&reference).await;
    // The agent also names a new chat, by a request without tools that holds the message too.
    let count = || {
        planners_from(&rig, 0)
            .iter()
            .filter(|request| request.to_string().contains(marker))
            .count()
    };
    assert_eq!(count(), 0);
    let status = module
        .call(
            &binding,
            "session.send_status",
            json!({"send_id":"hold-race"}),
        )
        .await;
    assert_eq!(status["send_awaits"]["reason"], "session_hold", "{status}");
    module
        .call(&binding, "session.hold", json!({"on":false,"rev":2}))
        .await;
    let status = settle(&module.runner, &binding, &send["run_id"], 45).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(count(), 1);
    module.stop().await;
}

fn assert_turn(reply: &Value, state: &str, run: &Value, what: &str) {
    assert_eq!(reply["state"], state, "{what}: {reply}");
    assert_eq!(reply["run_id"], *run, "{what}: {reply}");
    assert_eq!(reply["delivered"]["as"], "turn", "{what}: {reply}");
    assert_eq!(reply["delivered"]["ref"], *run, "{what}: {reply}");
}

/// Send `send` and follow it until its run ended, then check its receipt.
async fn ended_with_a_turn_receipt(module: &Module, binding: &crate::runner::Binding, send: Value) {
    let id = send["send_id"].clone();
    let run = module.start_run_with(binding, send.clone()).await;
    let status = crate::runner::tests::settle(&module.runner, binding, &run, 45).await;
    assert_eq!(status["state"], "completed", "{status}");
    let after = module
        .call(binding, "session.send_status", json!({"send_id": id}))
        .await;
    assert_turn(&after, "finished", &run, "send_status after the run ended");
    let again = module.call(binding, "session.send", send).await;
    assert_turn(
        &again,
        "finished",
        &run,
        "a repeated session.send after the run ended",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_immediate_starts_get_a_turn_receipt() {
    let rig = Rig::new();
    let module = rig.start().await;
    let binding = rig.binding();
    let model = json!({"provider": "google", "model": AGENT_MODEL});
    // The first send admits the session and starts its turn.
    ended_with_a_turn_receipt(
        &module,
        &binding,
        json!({"send_id": "first", "prompt": "first prompt", "model": model, "plan": plan()}),
    )
    .await;
    // Later sends on the idle session: absent delivery, a legacy queue, and a
    // delivery list that starts the next turn.
    for (id, delivery) in [
        ("absent", None),
        ("legacy-queue", Some(json!("queue"))),
        ("idle-start-list", Some(json!(["idle_start"]))),
    ] {
        let mut send = json!({"send_id": id, "prompt": format!("{id} prompt"), "model": model});
        if let Some(delivery) = delivery {
            send["delivery"] = delivery;
        }
        ended_with_a_turn_receipt(&module, &binding, send).await;
    }
    module.stop().await;
}
