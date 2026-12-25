use super::steers::PROMPT;
use super::*;
use crate::runner::{
    tests_message_hooks_real::{
        a_hook_is_taken_away_during_a_run, a_word_that_a_module_took_out_is_nowhere, log_to_a_file,
        nobody_is_asked,
    },
    tests_pre_tool_real::Chat,
};

fn chat<'a>(
    rig: &'a Rig,
    module: &'a Module,
    owner: &'a crate::runner::Binding,
    requests: &'a dyn Fn() -> Vec<Value>,
) -> Chat<'a> {
    Chat {
        runner: &module.runner,
        store: &rig.store,
        provider: &rig.provider,
        owner,
        plan: plan(),
        model: json!({"provider": "google", "model": AGENT_MODEL}),
        prompt: PROMPT,
        tool: ("prefrontal-core", "echo", "text"),
        requests,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_a_word_that_a_module_took_out_is_nowhere() {
    let log = log_to_a_file();
    let rig = Rig::new();
    let module = rig.start().await;
    let binding = rig.binding();
    let folders = [rig.root.clone(), log.folder()];
    // The agent keeps a chat's steps in a database of its own.
    let own = |file: &std::path::Path| {
        file.to_string_lossy().contains("conversations") && file.to_string_lossy().contains(".db")
    };
    let requests = || rig.requests();
    let chat = chat(&rig, &module, &binding, &requests);
    a_word_that_a_module_took_out_is_nowhere(chat, &folders, &own).await;
    module.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_a_hook_taken_away_during_a_run_is_not_asked_after_a_restart() {
    let rig = Rig::new();
    let module = rig.start().await;
    let binding = rig.binding();
    let requests = || rig.requests();
    let mc = a_hook_is_taken_away_during_a_run(chat(&rig, &module, &binding, &requests)).await;
    module.stop().await;
    let module = rig.start().await;
    module.runner.background_recovery().await;
    nobody_is_asked(chat(&rig, &module, &binding, &requests), mc).await;
    module.stop().await;
}
