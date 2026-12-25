//! A chat goes on when the agent is updated, and when the update is taken back.
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs two pinned Antigravity releases in THALAMUS_ANTIGRAVITY_BIN and THALAMUS_ANTIGRAVITY_OTHER_BIN, the module image and python3"]
async fn real_antigravity_a_chat_goes_on_under_another_release_and_back() {
    let mut rig = Rig::new();
    let first = (rig.config.executable.clone(), rig.config.version.clone());
    let other = (
        PathBuf::from(
            std::env::var_os("THALAMUS_ANTIGRAVITY_OTHER_BIN")
                .expect("set THALAMUS_ANTIGRAVITY_OTHER_BIN to the other pinned executable"),
        )
        .canonicalize()
        .unwrap(),
        std::env::var("THALAMUS_ANTIGRAVITY_OTHER_VERSION").unwrap(),
    );
    assert_ne!(first.1, other.1);
    let binding = rig.binding();
    let mut stored: Vec<Value> = Vec::new();
    for (n, (executable, version)) in [first.clone(), other, first].into_iter().enumerate() {
        (rig.config.executable, rig.config.version) = (executable, version.clone());
        let module = rig.start().await;
        module.runner.background_recovery().await;
        let run = module
            .start_run(
                &binding,
                &format!("turn-{n}"),
                &format!("ANTIGRAVITY_STREAMED_TOOL: echo number {n}."),
            )
            .await;
        let ended = settle(&module.runner, &binding, &run, 60).await;
        assert_eq!(ended["state"], "completed", "{version}: {ended}");
        let read = module.call(&binding, "session.read", json!({})).await;
        let messages = read["messages"].as_array().unwrap().clone();
        assert!(
            messages.len() >= stored.len() + 4,
            "{version}: {}",
            messages.len()
        );
        assert_eq!(messages[..stored.len()], stored[..], "{version}");
        stored = messages;
        module.stop().await;
    }
}
