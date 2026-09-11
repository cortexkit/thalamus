//! Scope extraction regressions built from trimmed Claude Code request shapes.
//!
//! The bodies preserve only the system-surface placement, role, and content-block
//! representation that select identity scope. Conversation text and local paths are
//! replaced so these fixtures are safe to keep in source control.

use thalamus_core::identity::{extract_identity, project_root_from_system, AgentClass};

fn fixture(name: &str) -> serde_json::Value {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(name);
    let bytes =
        std::fs::read(&path).unwrap_or_else(|error| panic!("read {}: {error}", path.display()));
    serde_json::from_slice(&bytes)
        .unwrap_or_else(|error| panic!("parse {}: {error}", path.display()))
}

#[test]
fn native_message_system_and_legacy_top_level_system_both_supply_scope() {
    assert_eq!(
        project_root_from_system(&fixture("native_in_array_scope.json")).as_deref(),
        Some("/workspace/native-project")
    );
    assert_eq!(
        project_root_from_system(&fixture("native_in_array_scope_string.json")).as_deref(),
        Some("/workspace/native-string-project")
    );
    assert_eq!(
        project_root_from_system(&fixture("legacy_top_level_scope.json")).as_deref(),
        Some("/workspace/legacy-project")
    );
}

#[test]
fn conflicting_native_system_roots_are_ambiguous_not_first_match_wins() {
    assert_eq!(
        project_root_from_system(&fixture("conflicting_native_scopes.json")),
        None
    );
}

#[test]
fn user_text_tool_inputs_and_tool_results_cannot_spoof_scope() {
    assert_eq!(
        project_root_from_system(&fixture("missing_scope_with_spoofs.json")),
        None
    );
}

#[test]
fn native_subagent_scope_keeps_the_valid_subagent_identity() {
    let headers = [
        ("x-claude-code-session-id", "fixture-session"),
        ("x-claude-code-agent-id", "a4668d5e43e7bd62d"),
    ];
    let identity = extract_identity(headers, &fixture("native_subagent_scope.json")).unwrap();

    assert_eq!(
        identity.agent,
        AgentClass::Subagent("a4668d5e43e7bd62d".to_string())
    );
    assert_eq!(
        identity.project_root.as_deref(),
        Some("/workspace/subagent-project")
    );
}

#[test]
fn malformed_native_directives_do_not_leave_a_usable_scope() {
    for bad in ["", "relative/project"] {
        let body = serde_json::json!({
            "system": "Primary working directory: /workspace/valid",
            "messages": [{"role": "system", "content": format!("Working directory: {bad}")}]
        });
        assert_eq!(project_root_from_system(&body), None);
    }
}
