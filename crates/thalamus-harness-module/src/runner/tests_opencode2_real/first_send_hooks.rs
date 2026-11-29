// These cases need a working Windows token reader: the bridge currently treats
// its inherited Win32 handle as a Unix file descriptor.
#![cfg(not(windows))]

use super::*;
use crate::runner::test_providers::Mc;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.2 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_first_send_runs_pre_user_before_the_provider_request() {
    let mc = Arc::new(Mc::default());
    let subscription = json!({"hook": "pre_user", "ops": ["prepend"],
        "on_unavailable": "refuse", "budget_ms": 1500});
    *mc.declaration.lock().unwrap() = Some(json!({"subscriptions": [subscription.clone()]}));
    *mc.hook_answer.lock().unwrap() = Some(json!({"answer": "ops", "ops": [
        {"op": "prepend", "block": 0, "text": "FIRST_SEND_HOOK: "}
    ]}));
    let rig = Rig::start_with("real-opencode2-first-send-hook", Some(mc.clone())).await;
    let binding = rig.binding("ses_first_send_hook");
    let mut plan = plan(&[]);
    plan["step_transform_items"] = json!([{"provider": "magic-context", "params": {},
        "subscriptions": [subscription]}]);
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "FIRST_SEND_PROMPT", "send_id": "first", "model": model(),
                "plan": plan}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let captures = rig.captures();
    let first = captures.first().expect("the model received no request");
    let transformed = first["body"]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|message| message["role"] == "user")
        .any(|message| {
            message["content"]
                .to_string()
                .contains("FIRST_SEND_HOOK: FIRST_SEND_PROMPT")
        });
    assert!(
        transformed,
        "the first provider request missed the transformed prompt: {captures:?}"
    );
    let hooks = mc.calls_to("transform.hook");
    assert_eq!(
        hooks.len(),
        1,
        "the plugin must not repeat the runner's hook"
    );
    assert_eq!(hooks[0]["harness"], crate::opencode2::HARNESS);
    assert_eq!(hooks[0]["session"], "ses_first_send_hook");
    rig.running.shutdown().await;
}
