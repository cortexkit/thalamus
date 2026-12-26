use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_hold_wins_a_delayed_handover_then_wakes_one_turn() {
    use crate::runner::host::{AdmissionPause, ADMISSION_PAUSES};

    let rig = Rig::start("real-opencode2-hold-handover").await;
    let binding = rig.binding("hold-handover");
    let reference = binding.session_ref().unwrap();
    rig.runner.set_session_holds(true);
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
    let marker = "HOLD_RACE_OPENCODE";
    let send = rig
        .call(
            &binding,
            "session.send",
            json!({"send_id":"hold-race","prompt":marker,"model":model()}),
        )
        .await;
    tokio::time::timeout(std::time::Duration::from_secs(30), pause.reached.notified())
        .await
        .unwrap();
    assert_eq!(
        rig.call(&binding, "session.hold", json!({"on":true,"rev":1}))
            .await["waiting"],
        1
    );
    pause.go.notify_one();
    rig.runner.handover_finished_for_test(&reference).await;
    let count = || {
        rig.captures()
            .iter()
            .filter(|request| request.to_string().contains(marker))
            .count()
    };
    assert_eq!(count(), 0);
    let status = rig
        .call(
            &binding,
            "session.send_status",
            json!({"send_id":"hold-race"}),
        )
        .await;
    assert_eq!(status["send_awaits"]["reason"], "session_hold", "{status}");
    rig.call(&binding, "session.hold", json!({"on":false,"rev":2}))
        .await;
    let status = settle(&rig.runner, &binding, &send["run_id"], 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(count(), 1);
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_first_send_answers_pending_then_runs_the_turn() {
    let rig = Rig::start("real-opencode2-send-early").await;
    let binding = rig.binding("send-early");
    let request = serde_json::to_vec(&json!({"method": "session.send", "params": {
        "prompt": "Say hello.", "send_id": "send-early", "model": model()
    }}))
    .unwrap();
    let started = std::time::Instant::now();
    let text = Box::pin(rig.runner.dispatch(&binding, &request))
        .await
        .unwrap();
    let reply_ms = started.elapsed().as_millis();
    let reply: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(reply["state"], "pending", "{text}");
    assert!(reply["run_id"].is_string(), "{text}");
    assert!(reply.get("delivered").is_none(), "{text}");
    if let Some(dir) = std::env::var_os("THALAMUS_SEND_EARLY_RECORD_DIR") {
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            std::path::Path::new(&dir).join("01-opencode2-send-reply.json"),
            &text,
        )
        .unwrap();
    }
    let status = settle(&rig.runner, &binding, &reply["run_id"], 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    let delivered = rig
        .call(
            &binding,
            "session.send_status",
            json!({"send_id": "send-early"}),
        )
        .await;
    assert_eq!(delivered["run_id"], reply["run_id"]);
    assert_eq!(delivered["delivered"]["as"], "turn", "{delivered}");
    eprintln!(
        "OPENCODE2_SEND_EARLY reply_ms={reply_ms} total_ms={} first_reply={text}",
        started.elapsed().as_millis()
    );
    rig.running.shutdown().await;
}
