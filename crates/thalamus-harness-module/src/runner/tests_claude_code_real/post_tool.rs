use super::{model, plan, Rig};
use crate::runner::{
    tests_post_tool_real::a_secret_across_the_cut_is_hidden, tests_pre_tool_real::Chat,
    tests_saved_output_real::the_note_names_the_file_with_the_whole_text,
};
use serde_json::json;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.354 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_a_secret_across_the_cut_is_hidden() {
    let script = json!({"hooked-call": [
        {"text": "Calling echo", "tools": [{"name": "mcp__thalamus__echo",
            "input": {"text": "sample text"}}]},
        {"text": "Done."},
    ]});
    let rig = Rig::start_with("real-claude-code-post-tool", None, &script).await;
    let _gateway = rig.through_gateway().await;
    let binding = rig.binding("cc-post-tool");
    a_secret_across_the_cut_is_hidden(Chat {
        runner: &rig.runner,
        store: &rig.store,
        provider: &rig.provider,
        owner: &binding,
        plan: plan(),
        model: model(),
        prompt: "[[script:hooked-call]] Please echo the sample text.",
        tool: ("prefrontal-core", "echo", "text"),
        requests: &|| rig.requests(),
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.354 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_the_note_names_the_file_with_the_whole_text() {
    let script = json!({"long-answer": [
        {"text": "Calling echo", "tools": [{"name": "mcp__thalamus__echo",
            "input": {"text": "sample text"}}]},
        {"text": "Done."},
    ]});
    let rig = Rig::start_with("real-claude-code-saved-output", None, &script).await;
    let _gateway = rig.through_gateway().await;
    let binding = rig.binding("cc-saved-output");
    the_note_names_the_file_with_the_whole_text(Chat {
        runner: &rig.runner,
        store: &rig.store,
        provider: &rig.provider,
        owner: &binding,
        plan: plan(),
        model: model(),
        prompt: "[[script:long-answer]] Please echo the sample text.",
        tool: ("prefrontal-core", "echo", "text"),
        requests: &|| rig.requests(),
    })
    .await;
}
