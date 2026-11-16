use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_first_send_answers_pending_then_runs_the_turn() {
    let rig = rig().await;
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    rig.adopt(&runner, false).await;
    let request = serde_json::to_vec(&json!({"method": "session.send", "params": {
        "send_id": "send-early", "prompt": "HOSTED_SEND_EARLY",
        "model": {"provider": "probe", "model": "probe"}
    }}))
    .unwrap();
    let started = Instant::now();
    let text = Box::pin(runner.dispatch(&core, &request)).await.unwrap();
    let reply_ms = started.elapsed().as_millis();
    let reply: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(reply["state"], "pending", "{text}");
    assert!(reply["run_id"].is_string(), "{text}");
    assert!(reply.get("delivered").is_none(), "{text}");
    if let Some(dir) = std::env::var_os("THALAMUS_SEND_EARLY_RECORD_DIR") {
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(Path::new(&dir).join("02-pi-send-reply.json"), &text).unwrap();
    }
    let status = open_tests::run_end(&runner, &core, &reply["run_id"]).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert!(open_tests::captures(rig.mock.1)
        .iter()
        .any(|capture| capture["body"].to_string().contains("HOSTED_SEND_EARLY")));
    stored(&rig.session_file, "HOSTED_SEND_EARLY", &rig.stderr).await;
    eprintln!(
        "PI_SEND_EARLY reply_ms={reply_ms} total_ms={} first_reply={text}",
        started.elapsed().as_millis()
    );
    hosted.shutdown().await;
}
