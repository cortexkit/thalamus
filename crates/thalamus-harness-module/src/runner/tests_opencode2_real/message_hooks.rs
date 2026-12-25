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
    owner: &'a crate::runner::Binding,
    requests: &'a dyn Fn() -> Vec<Value>,
) -> Chat<'a> {
    Chat {
        runner: &rig.runner,
        store: &rig.store,
        provider: &rig.provider,
        owner,
        plan: plan(&["aft", "prefrontal-core"]),
        model: model(),
        prompt: "EACH_TOOL Please run the sample command.",
        tool: ("aft", "bash", "command"),
        requests,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_word_that_a_module_took_out_is_nowhere() {
    let log = log_to_a_file();
    let rig = Rig::start("real-opencode2-message-hooks").await;
    let binding = rig.binding("ses_messagehooks001");
    let folders = [rig.root.clone(), log.folder()];
    // The server keeps the chats in its database.
    let own = |file: &std::path::Path| {
        let name = file.file_name().unwrap().to_string_lossy().into_owned();
        name.starts_with("opencode") && name.contains(".db")
    };
    let requests = || rig.captures();
    let chat = chat(&rig, &binding, &requests);
    a_word_that_a_module_took_out_is_nowhere(chat, &folders, &own).await;
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_hook_taken_away_during_a_run_is_not_asked_after_a_restart() {
    let mut rig = Rig::start("real-opencode2-hook-taken-away").await;
    let binding = rig.binding("ses_messagehooks002");
    let mc = a_hook_is_taken_away_during_a_run(chat(&rig, &binding, &|| rig.captures())).await;
    rig.restart().await;
    nobody_is_asked(chat(&rig, &binding, &|| rig.captures()), mc).await;
    rig.running.shutdown().await;
}
