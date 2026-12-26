use super::*;
use crate::runner::{
    tests_post_tool_real::a_secret_across_the_cut_is_hidden, tests_pre_tool_real::Chat,
    tests_saved_output_real::the_note_names_the_file_with_the_whole_text,
};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_secret_across_the_cut_is_hidden() {
    let rig = Rig::start("real-opencode2-post-tool").await;
    let binding = rig.binding("ses_posttool000001");
    a_secret_across_the_cut_is_hidden(Chat {
        runner: &rig.runner,
        store: &rig.store,
        provider: &rig.provider,
        owner: &binding,
        plan: plan(&["aft", "prefrontal-core"]),
        model: model(),
        prompt: "EACH_TOOL Please run the sample command.",
        tool: ("aft", "bash", "command"),
        requests: &|| rig.captures(),
    })
    .await;
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_the_note_names_the_file_with_the_whole_text() {
    let rig = Rig::start("real-opencode2-saved-output").await;
    let binding = rig.binding("ses_savedoutput0001");
    the_note_names_the_file_with_the_whole_text(Chat {
        runner: &rig.runner,
        store: &rig.store,
        provider: &rig.provider,
        owner: &binding,
        plan: plan(&["aft", "prefrontal-core"]),
        model: model(),
        prompt: "EACH_TOOL Please run the sample command.",
        tool: ("aft", "bash", "command"),
        requests: &|| rig.captures(),
    })
    .await;
    rig.running.shutdown().await;
}
