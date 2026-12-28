use super::{echo_call_reply, model, named_reply, plan, received, refusal, settle, Rig};
use crate::claude_code::process::earlier_launch;
use serde_json::json;
use std::time::Duration;
use thalamus_harness::process_identity::proven_gone;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Linux, THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_plan_pause_resumes_the_request_after_a_tool() {
    let rig = Rig::start("cc-plan-pause").await;
    let routed = rig.route_through_gateway().await;
    rig.runner.set_plan_pauses(true);
    let mut owner = rig.binding("plan-pause");
    owner.stamp.as_mut().unwrap().kind = subc_protocol::scope::ScopeKind::Head;
    let session = owner.session_ref().unwrap();
    let reset = (rig.runner.now() / 1000 + 300).to_string();
    routed.answer([
        echo_call_reply("msg_plan_tool", "toolu_plan_echo"),
        refusal(
            429,
            "rate_limit_error",
            &[
                ("anthropic-ratelimit-unified-status", "rejected"),
                (
                    "anthropic-ratelimit-unified-representative-claim",
                    "five_hour",
                ),
                ("anthropic-ratelimit-unified-reset", &reset),
            ],
        ),
    ]);
    let mut chosen = model();
    chosen["variant"] = json!("xhigh");
    let params = json!({"send_id":"plan-wait","prompt":"Call echo and report the result.","model":chosen,"plan":plan()});
    let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let run = rig.start_run(&owner, params).await;
    let native = rig
        .runner
        .session(&session)
        .unwrap()
        .unwrap()
        .host
        .unwrap()
        .native_id
        .0;
    let folder = rig.root.join("claude-code/sessions").join(native);
    let process = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if let Some(process) = earlier_launch(&folder).unwrap() {
                break process;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("Claude Code wasn't started");
    gate.add_permits(1);

    let paused = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let status = rig.call(&owner, "run.status", json!({"run_id":run})).await;
            if status["state"] != "active" {
                break status;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("Claude Code did not report the refusal");
    assert_eq!(paused["state"], "paused", "{paused}");
    assert_eq!(paused["reason"], "account_limit");
    tokio::time::timeout(Duration::from_secs(30), async {
        while !proven_gone(&process) {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("the paused Claude Code generation stayed alive");
    let refused = received(&routed);
    assert_eq!(refused.len(), 2, "{refused:?}");
    assert!(refused[1]["messages"].to_string().contains("echo: hi"));

    routed.answer([named_reply(
        "msg_plan_resumed",
        "The tool finished and so did this answer.",
    )]);
    rig.runner.advance_clock_for_test(301_000);
    rig.runner.sweep().await;
    let done = settle(&rig.runner, &owner, &run, 60).await;
    assert_eq!(done["state"], "completed", "{done}");
    let requests = received(&routed);
    assert_eq!(requests.len(), 3, "{requests:?}");
    assert_eq!(requests[2]["messages"], refused[1]["messages"]);
    assert_eq!(requests[2]["output_config"]["effort"], "xhigh");
    assert_ne!(earlier_launch(&folder).unwrap().as_ref(), Some(&process));
    let page = rig
        .call(&owner, "session.read", json!({}))
        .await
        .to_string();
    assert!(!page.contains("API Error"), "{page}");
    assert_eq!(
        page.matches("The tool finished and so did this answer.")
            .count(),
        1,
        "{page}"
    );
}
