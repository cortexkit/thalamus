use super::steers::PROMPT;
use super::*;
use crate::runner::{
    tests_post_tool_real::a_secret_across_the_cut_is_hidden, tests_pre_tool_real::Chat,
    tests_saved_output_real::the_note_names_the_file_with_the_whole_text,
};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_a_secret_across_the_cut_is_hidden() {
    let rig = Rig::new();
    let module = rig.start().await;
    let binding = rig.binding();
    a_secret_across_the_cut_is_hidden(Chat {
        runner: &module.runner,
        store: &rig.store,
        provider: &rig.provider,
        owner: &binding,
        plan: plan(),
        model: json!({"provider": "google", "model": AGENT_MODEL}),
        prompt: PROMPT,
        tool: ("prefrontal-core", "echo", "text"),
        requests: &|| rig.requests(),
    })
    .await;
    module.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_the_note_names_the_file_with_the_whole_text() {
    let rig = Rig::new();
    let module = rig.start().await;
    let binding = rig.binding();
    the_note_names_the_file_with_the_whole_text(Chat {
        runner: &module.runner,
        store: &rig.store,
        provider: &rig.provider,
        owner: &binding,
        plan: plan(),
        model: json!({"provider": "google", "model": AGENT_MODEL}),
        prompt: PROMPT,
        tool: ("prefrontal-core", "echo", "text"),
        requests: &|| rig.requests(),
    })
    .await;
    module.stop().await;
}
