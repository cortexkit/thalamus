use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.2 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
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
