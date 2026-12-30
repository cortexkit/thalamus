use super::*;
use tokio::time::Instant;

/// A restart waits for the step that runs and holds the one after it. The tool runs once, the
/// model is asked once for each step, and the next module sends the request that was held.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs the pinned Claude Code in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_a_restart_waits_for_the_running_step() {
    let mut rig = Rig::start("claude-code-restart-waits").await;
    rig.runner.set_resume_after_restart(true);
    let _gateway = rig.through_gateway().await;
    let binding = rig.binding("cc-restart-waits");
    let tool = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(tool.clone());
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "[[script:cc-echo]] call echo please", "send_id": "one",
                "model": model(), "plan": plan()}),
        )
        .await;
    let deadline = Instant::now() + std::time::Duration::from_secs(60);
    while rig.echo_keys().is_empty() {
        assert!(Instant::now() < deadline, "the tool was never called");
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    rig.runner.begin_restart_pause();
    let limit = |ms| Instant::now() + std::time::Duration::from_millis(ms);
    let open = rig.runner.finish_open_steps(limit(500), |_| ()).await;
    assert_eq!(open.len(), 1, "{open:?}");
    assert!(open[0].tool, "{open:?}");

    tool.add_permits(1);
    let open = rig.runner.finish_open_steps(limit(30_000), |_| ()).await;
    assert_eq!(open, []);
    assert_eq!(
        rig.requests().len(),
        1,
        "the next step went out before the restart"
    );

    rig.watcher.abort();
    rig.runner.shutdown().await.unwrap();
    rig.reopen().await;
    let _gateway = rig.through_gateway().await;
    rig.runner.set_resume_after_restart(true);
    rig.runner.background_recovery().await;
    let status = settle(&rig.runner, &binding, &run, 60).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(rig.requests().len(), 2, "a step was sent twice");
    assert_eq!(rig.echo_keys().len(), 1, "the tool ran twice");
}
