//! The module's pinned `role.describe` reply, and core's fetch-plan v1 vectors (copied
//! byte for byte from prefrontal-core's `fetch_plan_v1_vectors.rs` fixtures into
//! `tests/fixtures/fetch-plan-v1/`) decoded as plans.
use serde_json::{json, Value};
use thalamus_harness_module as hm;

use hm::runner::plan::PlanSpec;

const FIXTURES: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/fetch-plan-v1");

fn fixture(name: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(format!("{FIXTURES}/{name}.json")).unwrap())
        .unwrap()
}

// These are recorded plans, checked here without their providers so that only the
// composition's own shape is verified. Every item in them names its preset.
#[test]
fn fetch_plan_vectors_decode_and_their_composition_digests_recompute() {
    for name in ["broca-worker", "broca-head", "broca-reader"] {
        let plan = fixture(name);
        let spec = PlanSpec::decode(
            plan.as_object().unwrap(),
            false,
            thalamus_harness_module::runner::GROUPS,
        )
        .unwrap_or_else(|refusal| panic!("{name}: {refusal:?}"));
        assert_eq!(
            spec.composition_digest, plan["composition_digest"],
            "{name}"
        );
        assert_eq!(
            cortexkit_role_tool_provider::catalog::composition_digest(&plan["composition"])
                .unwrap(),
            plan["composition_digest"].as_str().unwrap(),
            "{name}"
        );
    }
    // The first sends carry the plan vectors themselves.
    assert_eq!(
        fixture("broca-worker-first-send")["plan"],
        fixture("broca-worker")
    );
    assert_eq!(
        fixture("broca-head-first-send")["plan"],
        fixture("broca-head")
    );
    // The compaction plan's digest still recomputes, but it is refused while this runner
    // declares no `compaction` group.
    let compaction = fixture("text-only-and-hook-only");
    assert_eq!(
        cortexkit_role_tool_provider::catalog::composition_digest(&compaction["composition"])
            .unwrap(),
        compaction["composition_digest"].as_str().unwrap()
    );
    let refusal = PlanSpec::decode(
        compaction.as_object().unwrap(),
        false,
        thalamus_harness_module::runner::GROUPS,
    )
    .unwrap_err();
    assert_eq!(
        refusal.detail,
        Some(json!({"field": "plan.compaction_item"}))
    );
}

#[test]
fn role_describe_reply_is_pinned() {
    assert_eq!(
        hm::runner::describe(),
        json!({
            "majors": [{"version": "llm-runner/v1", "ops": [
                "session.output_refs", "session.output_ref_read", "role.describe", "session.baseline", "session.send", "session.send_status", "send.status", "session.read", "session.history", "session.outline", "session.head", "run.result", "run.status", "run.cancel", "session.retract", "session.subscribe", "run.tool_calls", "session.user_command", "session.user_command_status", "session.upload_begin", "session.upload_append", "session.upload_status", "session.upload_commit", "session.media_read", "session.adopt", "session.refresh", "session.refresh_policy", "session.flush_prefix"
            ], "stability": "alpha"}],
            "implementation_version": env!("CARGO_PKG_VERSION"),
            "capabilities": ["output_refs", "app_readers", "sender_succession", "read_display_facts", "call_identity", "transcript_reads", "host_history", "history_display", "client_message_id", "run_ops", "run_status", "held_calls", "run_cancel", "run_cancel_by_interrupt", "queue", "steer", "interrupt", "retract", "streaming", "live_events", "run_cause", "subscribe_lanes", "session_outline", "plans", "system_text_default", "retention", "delivery_order", "send_status", "run_tool_calls", "run_usage", "turn_directives", "interrupt_reason", "user_commands", "attachments", "adopt", "session_usage", "head_sender", "session_change", "refresh_relaunch", "rich_ui_stamp", "finish_reason", "message_senders", "message_marks", "serves", "agent-data/v1", "harness_move", "ordered_hook_phases", "causes"],
            "harness_move": {"format": "harness-move/v1", "exports": [], "imports": [], "within": [
                {"from": "opencode2", "to": "claude-code"},
                {"from": "claude-code", "to": "opencode2"},
                {"from": "opencode2", "to": "antigravity"},
                {"from": "claude-code", "to": "antigravity"}
            ]},
            "delivery_order_modes": ["tool_result", "steer", "idle_start"],
            "session_capabilities_from": "admission",
            "max_bytes": {"default": 1048576, "maximum": 3145728},
            "steer_receipt": "confirm",
            "retention": {"max_seconds": 31536000, "delete_within_ms": 300000},
            "extensions": ["harness.host_start"],
            "step_hooks": ["pre_user", "pre_tool", "post_tool"]
        })
    );
}

/// The documentation lists the base descriptions in order, then the common rules
/// that the running module adds for each harness.
#[test]
fn role_describe_documentation_lists_actual_ops_and_groups() {
    let documentation = include_str!("../../../docs/harness-llm-runner.md");
    // The backticked names in `column` of the row whose first cell is `name`. Splitting a
    // row on `|` gives an empty string first, then the name, then one cell per module.
    let cell = |name: &str, column: usize| -> Vec<String> {
        let prefix = format!("| {name} |");
        documentation
            .lines()
            .find(|line| line.starts_with(&prefix))
            .expect("describe table row missing")
            .split('|')
            .nth(column)
            .unwrap()
            .split('`')
            .enumerate()
            .filter(|(index, _)| index % 2 == 1)
            .map(|(_, name)| name.to_owned())
            .collect()
    };
    let strings = |value: &Value| {
        value
            .as_array()
            .unwrap()
            .iter()
            .map(|name| name.as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    for (module, column, describe) in [
        ("opencode2", 2, hm::runner::describe_opencode2()),
        ("pi", 3, hm::runner::describe_pi()),
    ] {
        assert_eq!(
            cell("ops", column),
            strings(&describe["majors"][0]["ops"]),
            "documented {module} ops differ from its role.describe"
        );
        assert_eq!(
            cell("capabilities", column),
            strings(&describe["capabilities"]),
            "documented {module} capability groups differ from its role.describe"
        );
    }
    // Antigravity's are in the text below the table, with what a configuration adds.
    let start = documentation
        .find("Antigravity sessions declare less.")
        .unwrap();
    let text = &documentation[start..];
    let text = &text[..text.find("With `app_readers`").unwrap()];
    let (ops, capabilities) = text.split_once("capabilities are").unwrap();
    let named = |text: &str| -> std::collections::BTreeSet<String> {
        text.split('`')
            .skip(1)
            .step_by(2)
            .map(str::to_owned)
            .collect()
    };
    let describe = hm::runner::delivery_describe_for("antigravity", true);
    let describe = serde_json::to_value(describe).unwrap();
    let declared = |value: &Value| {
        strings(value)
            .into_iter()
            .collect::<std::collections::BTreeSet<_>>()
    };
    assert_eq!(named(ops), declared(&describe["majors"][0]["ops"]));
    let mut documented = named(capabilities);
    documented.extend(cell("Spending groups on Claude Code and Antigravity", 2));
    assert_eq!(documented, declared(&describe["capabilities"]));

    let extra_ops = cell("Additional operation", 2);
    let extra_groups = cell("Additional capabilities", 2);
    let vectors = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("test-vectors/thalamus-new-rules-describe-v2");
    for (harness, base) in [
        ("opencode2", hm::runner::describe_opencode2()),
        ("pi", hm::runner::describe_pi()),
        ("claude-code", hm::runner::describe_claude_code()),
        ("antigravity", describe),
    ] {
        let recorded: Value = serde_json::from_slice(
            &std::fs::read(vectors.join(format!("{harness}.json"))).unwrap(),
        )
        .unwrap();
        let mut ops = strings(&base["majors"][0]["ops"]);
        ops.retain(|name| name != "session.outline");
        ops.extend(extra_ops.iter().cloned());
        assert_eq!(strings(&recorded["majors"][0]["ops"]), ops, "{harness}");
        let mut capabilities = strings(&base["capabilities"]);
        // The published descriptions predate these groups.
        let later = [
            "causes",
            "answer_check",
            "head_backup",
            "run_cause",
            "subscribe_lanes",
            "session_outline",
        ];
        capabilities.retain(|name| !later.contains(&name.as_str()));
        capabilities.extend(extra_groups.iter().cloned());
        assert_eq!(
            strings(&recorded["capabilities"]),
            capabilities,
            "{harness}"
        );
    }
}
