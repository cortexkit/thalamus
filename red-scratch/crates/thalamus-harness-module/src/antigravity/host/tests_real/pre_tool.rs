use super::steers::PROMPT;
use super::*;
use crate::runner::tests_pre_tool_real::{a_denied_and_a_rewritten_call, Chat};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_a_denied_and_a_rewritten_tool_call() {
    let rig = Rig::new();
    let module = rig.start().await;
    let binding = rig.binding();
    a_denied_and_a_rewritten_call(Chat {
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
