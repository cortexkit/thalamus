use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_first_send_answers_pending_then_runs_the_turn() {
    first_send("steer").await;
    first_send("queue").await;
}

async fn first_send(delivery: &str) {
    let rig = rig().await;
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    rig.adopt(&runner, false).await;
    let reference = core.session_ref().unwrap();
    let host = open_tests::host(&rig.f);
    let key = runner.session(&reference).unwrap().unwrap().key;
    let native = thalamus_harness::contract::SessionId(rig.session.clone());
    let ready_by = Instant::now() + Duration::from_secs(10);
    // Attaching and adopting do not wait for the initial history intake. Only an
    // idle session with no inherited run exercises a send that starts its own run.
    loop {
        let head = open_tests::call_as(&runner, &core, "session.head", json!({}))
            .await
            .unwrap();
        let state = host.state(&key, &native).await.unwrap().0;
        if state == crate::runner::host::HostState::Idle
            && !runner.intake_running(&reference)
            && !runner.has_live_run(&reference)
        {
            break;
        }
        assert!(
            Instant::now() < ready_by,
            "the hosted Pi fixture never became idle: state={state:?} intake={} live_run={} head={head}",
            runner.intake_running(&reference),
            runner.has_live_run(&reference)
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // Pi normalizes a legacy queue to idle_start, which waits for a quiet host
    // before starting a turn. An idle steer instead records its own run immediately.
    // Both answer before their host hand-over.
    let request = serde_json::to_vec(&json!({"method": "session.send", "params": {
        "send_id": "send-early", "prompt": "HOSTED_SEND_EARLY",
        "delivery": delivery,
        "model": {"provider": "probe", "model": "probe"}
    }}))
    .unwrap();
    let started = Instant::now();
    let text = Box::pin(runner.dispatch(&core, &request)).await.unwrap();
    let reply_ms = started.elapsed().as_millis();
    let reply: Value = serde_json::from_str(&text).unwrap();
    if delivery == "queue" {
        if let Some(path) = std::env::var_os("THALAMUS_SEND_ORDERED_RECORD_PATH") {
            std::fs::write(path, &text).unwrap();
        }
    }
    assert_eq!(reply["state"], "pending", "{text}");
    if delivery == "steer" {
        assert!(reply["run_id"].is_string(), "{text}");
    } else {
        assert!(reply.get("run_id").is_none(), "{text}");
    }
    assert!(reply.get("delivered").is_none(), "{text}");
    // Pi doesn't declare `retract`, so its pending replies name no submission (llm-runner §9).
    assert!(reply.get("submission_id").is_none(), "{text}");
    if let Some(dir) =
        std::env::var_os("THALAMUS_SEND_EARLY_RECORD_DIR").filter(|_| delivery == "steer")
    {
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(Path::new(&dir).join("02-pi-send-reply.json"), &text).unwrap();
    }
    let deadline = Instant::now() + Duration::from_secs(30);
    let delivered = loop {
        let status = open_tests::call_as(
            &runner,
            &core,
            "session.send_status",
            json!({"send_id": "send-early"}),
        )
        .await
        .unwrap();
        if status["delivered"]["as"] == "turn" {
            break status;
        }
        assert!(Instant::now() < deadline, "send never landed: {status}");
        open_tests::call_as(&runner, &core, "session.head", json!({}))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let status = open_tests::run_end(&runner, &core, &delivered["run_id"]).await;
    assert_eq!(status["state"], "completed", "{status}");
    if delivery == "steer" {
        assert_eq!(delivered["run_id"], reply["run_id"]);
    }
    assert_eq!(delivered["delivered"]["as"], "turn", "{delivered}");
    assert!(open_tests::captures(rig.mock.1)
        .iter()
        .any(|capture| capture["body"].to_string().contains("HOSTED_SEND_EARLY")));
    stored(&rig.session_file, "HOSTED_SEND_EARLY", &rig.stderr).await;
    eprintln!(
        "PI_SEND_EARLY delivery={delivery} reply_ms={reply_ms} total_ms={} first_reply={text}",
        started.elapsed().as_millis()
    );
    hosted.shutdown().await;
}
