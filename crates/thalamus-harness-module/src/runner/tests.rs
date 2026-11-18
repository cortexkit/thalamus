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
#[path = "tests_dispatched_reads.rs"]
mod dispatched_reads;
#[path = "tests_event_log.rs"]
mod event_log;
#[path = "../../tests/support/runner_fakes.rs"]
pub(crate) mod fakes;
#[path = "tests_held_withdrawn.rs"]
mod held_ends_withdrawn;
#[path = "tests_held_hosts.rs"]
mod held_hosts;
#[path = "tests_host_start.rs"]
mod host_start_tests;
#[path = "tests_no_surface.rs"]
mod no_surface;
#[path = "tests_not_delivered.rs"]
mod not_delivered_tests;
#[path = "fixtures/pi/contract_tests.rs"]
mod pi_fixtures;
#[path = "tests_plan_notes.rs"]
mod plan_notes_tests;
#[path = "tests_plan_view.rs"]
mod plan_view_tests;
#[path = "tests_prefrontal_aliases.rs"]
mod prefrontal_aliases;
#[path = "tests_projections.rs"]
mod projections;
#[path = "tests_promote.rs"]
mod promote_tests;
#[path = "tests_recovery.rs"]
mod recovery;
#[path = "tests_retention.rs"]
mod retention_tests;
#[path = "tests_rollback_floor.rs"]
mod rollback_floor;
#[path = "tests_send_answers_early.rs"]
mod send_answers_early;
#[path = "tests_send_host_reads.rs"]
mod send_host_reads;
#[path = "tests_send_not_delivered_vectors.rs"]
mod send_not_delivered_vectors;
#[path = "tests_send_pre_user.rs"]
mod send_pre_user;
#[path = "tests_send_unknown_vectors.rs"]
mod send_unknown_vectors;
#[path = "tests_session_change.rs"]
mod session_change;
#[path = "tests_session_class.rs"]
mod session_class_tests;
#[path = "tests_signed_floor.rs"]
mod signed_floor_runner;
#[path = "tests_statement_seq.rs"]
mod statement_seq_runner;
#[path = "tests_subscribe.rs"]
mod subscribe;
#[path = "tests_undo.rs"]
mod undo;
#[path = "tests_user_commands.rs"]
mod user_commands;
#[path = "tests_window_events.rs"]
mod window_events;
use super::*;

pub(crate) use super::stand_in::{fixture, owner, Fixture};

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
    assert!(!decoded.declares("structured_output"));
    assert!(decoded.declares("session_change"));
    assert!(decoded.declares("call_identity"));
    // Step hints are published only for the harnesses whose own describe declares them
    // (OpenCode 2 and Pi, `step_events::publishes`); this fallback list serves no host
    // that publishes them, so it declares neither the group nor its policy.
    assert!(!decoded.declares("step_events"));
    assert_eq!(decoded.step_events, None);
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
#[path = "tests_moved_rows.rs"]
mod moved_rows;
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
