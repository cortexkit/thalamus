//! Per-op tests of the `llm-runner/v1` surface, and the bindings and plans the runner's
//! other test files share. Tests that run sessions drive them on the OpenCode 2 stand-in
//! host in `stand_in`, or on a host the test builds for what it checks.
use crate as hm;
#[path = "tests_admission.rs"]
mod admission;
#[path = "tests_attachments.rs"]
mod attachments;
#[path = "tests_body_reads.rs"]
mod body_reads;
#[path = "tests_compaction.rs"]
mod compaction_notices;
#[path = "tests_036.rs"]
mod contract_036;
#[path = "tests_event_log.rs"]
mod event_log;
#[path = "../../tests/support/runner_fakes.rs"]
pub(crate) mod fakes;
#[path = "fixtures/pi/contract_tests.rs"]
mod pi_fixtures;
#[path = "tests_recovery.rs"]
mod recovery;
#[path = "tests_retention.rs"]
mod retention_tests;
#[path = "tests_session_change.rs"]
mod session_change;
#[path = "tests_subscribe.rs"]
mod subscribe;
#[path = "tests_user_commands.rs"]
mod user_commands;
use super::*;
use subc_protocol::scope::ScopeKind;

fn principal(module: &str) -> Principal {
    Principal::Reserved {
        module_id: module.into(),
    }
}

pub(super) fn binding_as(module: &str) -> Binding {
    let mut binding = Binding {
        identity: BindIdentity::new("opencode", "s1"),
        principal: Some(principal(module)),
        stamp: Some(ScopeStamp::new(
            principal("prefrontal-core"),
            "agent-scope",
            1,
            ScopeKind::Worker,
        )),
        role_versions: None,
    };
    binding.set_folder("/tmp/project");
    binding
}
pub(super) fn owner() -> Binding {
    binding_as("prefrontal-core")
}

pub(crate) fn send(prompt: &str, send_id: &str) -> Value {
    json!({"prompt": prompt, "send_id": send_id, "model": {"provider": "anthropic", "model": "claude-opus-5"}})
}

#[test]
fn describe_declares_exactly_the_served_groups_and_the_delete_extension() {
    let value = describe();
    let decoded: cortexkit_role_llm_runner::describe::RoleDescribe =
        serde_json::from_value(value.clone()).unwrap();
    cortexkit_role_llm_runner::describe::check_describe(&value)
        .expect("describe fails the consumer check");
    assert_eq!(decoded.capabilities, GROUPS);
    assert_eq!(
        decoded.delivery_order_modes,
        Some(vec![
            "tool_result".into(),
            "steer".into(),
            "idle_start".into()
        ])
    );
    // llm-runner 0.8 removed the `tags` group, and this build calls no compaction
    // provider, so it declares neither (a plan naming one is refused at admission).
    assert!(!decoded.declares("compaction") && !decoded.declares("tags"));
    assert!(decoded.declares("structured_output"));
    assert!(decoded.declares("session_change"));
    assert!(decoded.declares("call_identity"));
    assert!(decoded.declares("step_events"));
    assert_eq!(
        decoded.step_events,
        Some(cortexkit_role_llm_runner::step_events::StepEvents::new(
            "per_completed_step",
            "harness"
        ))
    );
    for absent in ["input_token_cap", "model_view", "dispatch_attribution"] {
        assert!(!decoded.declares(absent), "{absent} declared");
    }
    assert_eq!(
        decoded.session_capabilities_from.as_deref(),
        Some("admission")
    );
    assert_eq!(decoded.steer_receipt(), "confirm");
    assert_eq!(value["extensions"], json!(["harness.host_start"]));
    assert_eq!(value["step_hooks"], json!(["pre_user"]));
    // Every op listed is one this module answers, and every op a declared group needs
    // is listed.
    for (group, ops) in cortexkit_role_llm_runner::capabilities::GROUPS {
        if decoded.declares(group) {
            for op in *ops {
                assert!(OPS.contains(op), "{group} needs {op}");
            }
        }
    }
}

#[path = "tests_media_refs.rs"]
mod media_refs_reads;
#[path = "tests_output_refs.rs"]
mod output_references;

pub(super) fn worker_plan() -> Value {
    let text = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/fetch-plan-v1/broca-worker.json"
    ))
    .unwrap();
    serde_json::from_str(&text).unwrap()
}

/// Wait up to `seconds` for `run_id` to reach a terminal state, reading it the way a
/// consumer does.
pub(super) async fn settle(
    runner: &Runner,
    binding: &Binding,
    run_id: &Value,
    seconds: u64,
) -> Value {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(seconds);
    loop {
        let body = json!({"method": "run.status", "params": {"run_id": run_id}}).to_string();
        let status: Value =
            serde_json::from_str(&runner.dispatch(binding, body.as_bytes()).await.unwrap())
                .unwrap();
        if !matches!(status["state"].as_str(), Some("active" | "paused")) {
            return status;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "run {run_id} did not end: {status}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
}
