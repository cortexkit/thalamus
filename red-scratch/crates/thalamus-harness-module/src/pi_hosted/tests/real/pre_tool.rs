use super::*;
use crate::runner::tests_pre_tool_real::{a_denied_and_a_rewritten_call, Chat};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs --features test-support, real Pi (PI_BIN), Node and python3"]
async fn real_pi_a_denied_and_a_rewritten_tool_call() {
    let rig = rig_with_commit("012345678".into()).await;
    let provider = open_tests::provider(&rig.f);
    provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "PROBE_RESULT"}]}),
    );
    let (hosted, owner) = super::on_demand::start_sessions(&rig);
    let runner = open_tests::runner(&rig.f);
    a_denied_and_a_rewritten_call(Chat {
        runner: &runner,
        store: &open_tests::sqlite(&rig.f),
        provider: &provider,
        owner: &owner,
        plan: open_tests::head_plan(false, false, false),
        model: json!({"provider": "probe", "model": "probe"}),
        prompt: "TOOL_TURN Please run the sample command.",
        tool: ("aft", "bash", "command"),
        requests: &|| open_tests::captures(rig.mock.1),
    })
    .await;
    hosted.shutdown().await;
}
