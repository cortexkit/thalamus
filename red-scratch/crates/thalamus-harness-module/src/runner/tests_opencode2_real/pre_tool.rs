use super::*;
use crate::runner::tests_pre_tool_real::{a_denied_and_a_rewritten_call, Chat};

/// Records the published sample when the recording job names its folder.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_denied_and_a_rewritten_tool_call() {
    let rig = Rig::start("real-opencode2-pre-tool").await;
    let binding = rig.binding("ses_pretool0000001");
    let mut plan = plan(&["aft", "prefrontal-core"]);
    plan["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "PROBE_RESULT"}]}),
    );
    a_denied_and_a_rewritten_call(Chat {
        runner: &rig.runner,
        store: &rig.store,
        provider: &rig.provider,
        owner: &binding,
        plan,
        model: model(),
        prompt: "EACH_TOOL Please run the sample command.",
        tool: ("aft", "bash", "command"),
        requests: &|| rig.captures(),
    })
    .await;
    rig.running.shutdown().await;
}
