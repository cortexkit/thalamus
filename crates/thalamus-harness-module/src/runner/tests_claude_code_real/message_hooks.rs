use super::{model, plan, Rig};
use crate::runner::{
    tests_message_hooks_real::{
        a_hook_is_taken_away_during_a_run, a_word_that_a_module_took_out_is_nowhere, log_to_a_file,
        nobody_is_asked,
    },
    tests_pre_tool_real::Chat,
};
use serde_json::{json, Value};

async fn start(label: &str) -> Rig {
    let script = json!({"hooked-call": [
        {"text": "Calling echo", "tools": [{"name": "mcp__thalamus__echo",
            "input": {"text": "sample text"}}]},
        {"text": "Done."},
    ]});
    Rig::start_with(label, None, &script).await
}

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
        plan: plan(),
        model: model(),
        prompt: "[[script:hooked-call]] Please echo the sample text.",
        tool: ("prefrontal-core", "echo", "text"),
        requests,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.354 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_a_word_that_a_module_took_out_is_nowhere() {
    let log = log_to_a_file();
    let rig = start("real-claude-code-message-hooks").await;
    let _gateway = rig.through_gateway().await;
    let binding = rig.binding("cc-message-hooks");
    let folders = [rig.root.clone(), log.folder()];
    // Claude Code keeps each chat in a file of JSON lines.
    let own = |file: &std::path::Path| {
        file.extension().is_some_and(|ending| ending == "jsonl")
            && file.components().any(|part| part.as_os_str() == "projects")
    };
    let requests = || rig.requests();
    let chat = chat(&rig, &binding, &requests);
    a_word_that_a_module_took_out_is_nowhere(chat, &folders, &own).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.354 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_a_hook_taken_away_during_a_run_is_not_asked_after_a_restart() {
    let mut rig = start("real-claude-code-hook-taken-away").await;
    let gateway = rig.through_gateway().await;
    let binding = rig.binding("cc-hook-taken-away");
    let mc = a_hook_is_taken_away_during_a_run(chat(&rig, &binding, &|| rig.requests())).await;
    drop(gateway);
    rig.reopen().await;
    let _gateway = rig.through_gateway().await;
    rig.runner.background_recovery().await;
    nobody_is_asked(chat(&rig, &binding, &|| rig.requests()), mc).await;
}
