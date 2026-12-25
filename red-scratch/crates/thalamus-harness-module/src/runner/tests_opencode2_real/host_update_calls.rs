//! A tool call still running when a planned update's wait for the turns is over.

use super::*;
use crate::runner::tests_call_yield::{bash_call_key, waiting_bash, yielding};

/// The provider hands the call back: its interim result is in the resumed step, and the
/// command is not started again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode in THALAMUS_OPENCODE2_BIN and THALAMUS_TEST_HOLDER_IMAGE; loopback stand-in model"]
async fn real_opencode2_a_host_update_hands_back_a_running_call() {
    replaced_during_a_call(true).await;
}

/// The provider doesn't hand the call back: the resumed step says that it may have run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode in THALAMUS_OPENCODE2_BIN and THALAMUS_TEST_HOLDER_IMAGE; loopback stand-in model"]
async fn real_opencode2_a_host_update_tells_the_model_that_a_running_call_may_have_run() {
    replaced_during_a_call(false).await;
}

async fn replaced_during_a_call(handed_back: bool) {
    let rig = Rig::start("real-opencode2-host-update-call").await;
    let gate = waiting_bash(&rig.provider);
    if !handed_back {
        rig.provider.call_yield.lock().unwrap().clear();
    }
    let binding = rig.binding("ses_update_call");
    let run = started(
        &rig,
        &binding,
        json!({"prompt": "TOOL_TURN, then wait on the worker.", "send_id": "update-call",
            "model": model(), "plan": yielding(plan(&["aft", "prefrontal-core"]))}),
    )
    .await;
    let key = bash_call_key(&rig.provider).await;
    let old = rig.running.server_pid().await.unwrap();
    // The wait for running turns is over at once.
    rig.runner.begin_host_drain(
        crate::opencode2::held::HOST_ID,
        crate::runner::held_ends::HeldHost::Opencode2,
        "test".into(),
        std::time::Duration::ZERO,
    );
    let status = settle(&rig.runner, &binding, &run, 90).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_ne!(new_server(&rig, old).await, old);

    let asked = rig.provider.requests.lock().unwrap().clone();
    let sent = |name: &str| {
        asked
            .iter()
            .filter(|(module, body)| module == "aft" && body["name"] == name)
            .count()
    };
    assert_eq!(sent("bash"), 1, "the command was sent again: {asked:?}");
    assert_eq!(sent("tool.yield"), usize::from(handed_back), "{asked:?}");
    if handed_back {
        assert!(
            asked.iter().any(|(_, body)| *body
                == json!({"name": "tool.yield",
                    "arguments": {"call_key": key, "reason": "runner_restart"}})),
            "{asked:?}"
        );
    }
    let last = rig.captures().pop().unwrap()["body"]["messages"].to_string();
    let result = if handed_back {
        "HANDED_BACK_INTERIM"
    } else {
        "this call may have run; check its effects before repeating it"
    };
    assert!(
        last.contains(result),
        "the resumed step doesn't show the call's result: {last}"
    );
    gate.add_permits(16);
    rig.running.shutdown().await;
}
