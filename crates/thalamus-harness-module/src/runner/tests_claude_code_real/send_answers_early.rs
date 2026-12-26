use super::*;
use crate::claude_code::host::{DeliverPause, DELIVER_PAUSES, PAUSED_PASSES};
use crate::runner::host::{AdmissionPause, ADMISSION_PAUSES};
use std::time::{Duration, Instant};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_hold_wins_a_delayed_handover_then_wakes_one_turn() {
    let rig = Rig::start("real-claude-code-hold-handover").await;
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
    let marker = "HOLD_RACE_CLAUDE";
    let send = rig
        .call(
            &binding,
            "session.send",
            json!({"send_id":"hold-race","prompt":marker,"model":model(),"plan":plan()}),
        )
        .await;
    tokio::time::timeout(Duration::from_secs(30), pause.reached.notified())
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
        rig.requests()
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
    rig.host.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_first_send_answers_pending_before_cold_start_then_runs_the_turn() {
    let rig = Rig::start("real-claude-code-send-early").await;
    rig.watcher.abort();
    let binding = rig.binding("send-early");
    let reference = binding.session_ref().unwrap();
    // Isolate the first hand-over from the journal follower's independent passes
    // while measuring the process start that happens after acceptance.
    PAUSED_PASSES.lock().unwrap().insert(reference.clone());
    let send_id = json!(["prefrontal-core", "send-early"]).to_string();
    let delivery_id = format!(
        "{}{}:1:{}:start",
        crate::runner::DELIVERY_PREFIX,
        reference,
        crate::runner::send::short(&send_id)
    );
    let before_start = Arc::new(AdmissionPause::default());
    ADMISSION_PAUSES
        .lock()
        .unwrap()
        .insert(delivery_id, before_start.clone());
    let before_write = Arc::new(DeliverPause {
        reached: tokio::sync::Semaphore::new(0),
        go: tokio::sync::Semaphore::new(0),
    });
    DELIVER_PAUSES
        .lock()
        .unwrap()
        .insert(reference.clone(), before_write.clone());
    let request = serde_json::to_vec(&json!({"method": "session.send", "params": {
        "prompt": "Say hello.", "send_id": "send-early", "model": model(), "plan": plan()
    }}))
    .unwrap();
    let started = Instant::now();
    let text = tokio::time::timeout(
        Duration::from_secs(30),
        Box::pin(rig.runner.dispatch(&binding, &request)),
    )
    .await
    .expect("first send waited for the held cold start")
    .unwrap();
    let reply_ms = started.elapsed().as_millis();
    let reply: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(reply["state"], "pending", "{text}");
    assert!(reply["run_id"].is_string(), "{text}");
    assert!(reply.get("delivered").is_none(), "{text}");
    if let Some(dir) = std::env::var_os("THALAMUS_SEND_EARLY_RECORD_DIR") {
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            Path::new(&dir).join("03-claude-code-send-reply.json"),
            &text,
        )
        .unwrap();
    }
    tokio::time::timeout(Duration::from_secs(10), before_start.reached.notified())
        .await
        .unwrap();
    assert_eq!(
        rig.host.process_starts(&reference),
        0,
        "the reply precedes starting Claude Code"
    );
    let cold = Instant::now();
    before_start.go.notify_one();
    tokio::time::timeout(Duration::from_secs(60), before_write.reached.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let cold_handover_ready_ms = cold.elapsed().as_millis();
    assert_eq!(rig.host.process_starts(&reference), 1);
    PAUSED_PASSES.lock().unwrap().remove(&reference);
    before_write.go.add_permits(1);
    rig.wait_started(&binding, "send-early").await;
    let cold_to_first_model_ms = cold.elapsed().as_millis();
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
    eprintln!("CLAUDE_CODE_SEND_EARLY reply_ms={reply_ms} cold_handover_ready_ms={cold_handover_ready_ms} cold_to_first_model_ms={cold_to_first_model_ms} total_ms={} first_reply={text}", started.elapsed().as_millis());
    rig.host.shutdown().await;
}
