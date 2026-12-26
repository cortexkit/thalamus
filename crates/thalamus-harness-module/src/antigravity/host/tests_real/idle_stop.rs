//! A chat whose agent was stopped because the chat stood idle for long.
use super::*;

/// How long the next message may wait longer than usual because its agent was stopped.
const START_WAIT: Duration = Duration::from_secs(3);
const STEPS: i64 = 20_000;

/// Send `words` and answer how long it took until the model was asked.
async fn asked_after(
    rig: &Rig,
    module: &Module,
    binding: &crate::runner::Binding,
    words: &str,
) -> Duration {
    let asked = || {
        let requests = rig.requests();
        requests
            .iter()
            .any(|request| request["contents"].to_string().contains(words))
    };
    let sent = std::time::Instant::now();
    let run = module.start_run(binding, words, words).await;
    while !asked() {
        assert!(
            sent.elapsed() < Duration::from_secs(90),
            "{words} never reached the model"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let waited = sent.elapsed();
    let ended = settle(&module.runner, binding, &run, 90).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    waited
}

/// A chat of 20,000 stored steps reads the same while its agent is stopped, no read starts the
/// agent, and the next message waits for it only shortly. The same after a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_a_long_idle_chat_goes_on_soon_after_its_agent_stopped() {
    let rig = Rig::new();
    let binding = rig.binding();
    let reference = binding.session_ref().unwrap();
    let module = rig.start().await;
    asked_after(&rig, &module, &binding, "WORDS-FIRST").await;
    let session = module.host.open_session(&reference).unwrap();
    let file = history::path(&process::home(&session.folder), session.native);
    let decoder = module.host.decoder().await.unwrap().1.clone();
    drop(session);
    module.stop().await;
    kept_steps::fill_with(&file, &decoder, STEPS, 160);

    let mut module = rig.start().await;
    module.runner.background_recovery().await;
    // The agent makes its own checkpoint in the first message after the steps were added.
    asked_after(&rig, &module, &binding, "WORDS-SETTLE").await;
    let read = async |module: &Module| {
        let read = json!({"limit": 20, "media": "blocks"});
        let history = module.call(&binding, "session.history", read).await;
        history["messages"].clone()
    };
    let (mut running, mut stopped) = (Vec::new(), Vec::new());
    // Two rounds without a restart of the module and two with one. The shorter wait of each
    // pair counts, since a busy computer can hold up any one of them.
    for round in 0..4 {
        running.push(asked_after(&rig, &module, &binding, &format!("WORDS-RUNNING-{round}")).await);
        let before = read(&module).await;
        module.runner.idle_for_long(&reference).await;
        assert!(module.host.running_processes().is_empty());
        assert_eq!(read(&module).await, before);
        assert!(
            module.host.running_processes().is_empty(),
            "a read started the agent"
        );
        if round >= 2 {
            module.stop().await;
            module = rig.start().await;
            module.runner.background_recovery().await;
            assert!(
                module.host.running_processes().is_empty(),
                "a restart started the agent of an idle chat"
            );
            assert_eq!(read(&module).await, before);
        }
        stopped.push(asked_after(&rig, &module, &binding, &format!("WORDS-STOPPED-{round}")).await);
    }
    eprintln!("send to model request, {STEPS} steps: running {running:?}, stopped {stopped:?}");
    for (running, stopped) in running.chunks(2).zip(stopped.chunks(2)) {
        let shorter = |waits: &[Duration]| *waits.iter().min().unwrap();
        assert!(
            shorter(stopped) < shorter(running) + START_WAIT,
            "running {running:?}, stopped {stopped:?}"
        );
    }
    module.stop().await;
}
