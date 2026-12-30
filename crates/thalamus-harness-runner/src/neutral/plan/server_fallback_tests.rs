use crate::neutral::reply_text::PLAN_VERSION;
use cortexkit_role_compaction::read::Entry;
use cortexkit_role_compaction::rules::{ProviderRules, RuleBreak, SignedParts};
use cortexkit_role_compaction::view::{Edit, EditOp, View, ViewRefusal};
use serde_json::{json, Value};

use crate::neutral::plan::{host_plan, HostPlan};
use crate::neutral::views::{Fit, Views};
use crate::neutral::{number, opencode2, Known};
use crate::runner::signed_floor::Floor;

const MID: &str = "msg_1d08c92ef001CBqZN67Lz42Umx";
const VECTORS: &str = concat!(
    concat!(env!("CARGO_MANIFEST_DIR"), "/../thalamus-harness-module"),
    "/../../opencode2-plugin/thalamus/test/vectors/server-fallback-plans.json"
);

fn transcript() -> Vec<Entry> {
    let row: Value = serde_json::from_str(include_str!(concat!(
        concat!(env!("CARGO_MANIFEST_DIR"), "/../thalamus-harness-module"),
        "/test-vectors/server-fallback-stored-v1/opencode2-stored-message.json"
    )))
    .unwrap();
    let rows = vec![
        json!({"id":"before", "type":"user", "time":{"created":1}, "text":"Before the fallback reply."}),
        row,
        json!({"id":"after", "type":"user", "time":{"created":2}, "text":"Continue."}),
        json!({"id":"answer", "type":"assistant", "time":{"created":3}, "content":[{"type":"text", "text":"Done."}]}),
    ];
    opencode2::entries(&rows, 1, &Known::default()).unwrap()
}

fn rules() -> ProviderRules {
    let rules = cortexkit_compaction_view::rules::defaults("claude-fable-5-2");
    assert_eq!(rules.signed_parts, SignedParts::Bound);
    rules
}

fn dropping(parts: &[&str]) -> View {
    View::seal(
        1,
        parts
            .iter()
            .map(|part| {
                Edit::new(
                    1,
                    EditOp::Drop {
                        mid: MID.into(),
                        part: Some((*part).into()),
                    },
                )
            })
            .collect(),
    )
}

fn stripping() -> View {
    View::seal_with_policy(
        1,
        vec![Edit::new(
            1,
            EditOp::Drop {
                mid: "before".into(),
                part: Some("text".into()),
            },
        )],
        Some("before".into()),
        Some("strip".into()),
    )
}

fn input_edit(entries: &[Entry]) -> View {
    let tool = &entries[1].parts[3];
    View::seal(
        1,
        vec![Edit::new(
            1,
            EditOp::Replace {
                mid: MID.into(),
                part: "3".into(),
                field: "input.path".into(),
                value: json!("[compacted path]"),
                expect: tool.digest.clone(),
            },
        )],
    )
}

fn input_strip(entries: &[Entry]) -> View {
    View::seal_with_policy(
        1,
        input_edit(entries).edits,
        Some("before".into()),
        Some("strip".into()),
    )
}

fn accepted_plan(entries: &[Entry], view: View) -> HostPlan {
    let mut views = Views::default();
    views
        .accept(
            view,
            entries,
            None,
            &rules(),
            cortexkit_compaction_view::rules::Floor::none(),
        )
        .unwrap();
    assert_eq!(
        views.at_step_boundary(
            entries,
            None,
            &rules(),
            cortexkit_compaction_view::rules::Floor::none()
        ),
        None
    );
    assert!(views.applied.is_some());
    host_plan(
        entries,
        views.applied.as_ref(),
        views.applied_plan_version(),
        None,
        &rules(),
        None,
    )
    .unwrap()
}

fn assert_drop(plan: &HostPlan, expected: &[&str]) {
    assert_eq!(plan.drop.get(MID).cloned().unwrap_or_default(), expected);
    let value = serde_json::to_value(plan).unwrap();
    let reply = value["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["mid"] == MID)
        .unwrap();
    let kept: Vec<_> = reply["parts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|part| part["id"].as_str().unwrap())
        .collect();
    let expected_kept: Vec<_> = ["0", "1", "2", "3", "4"]
        .into_iter()
        .filter(|part| !expected.contains(part))
        .collect();
    assert_eq!(kept, expected_kept);
}

fn assert_refused(view: View, invalid: &str) {
    assert_eq!(
        Views::default().accept(
            view,
            &transcript(),
            None,
            &rules(),
            cortexkit_compaction_view::rules::Floor::none()
        ),
        Err(Fit::Refused(ViewRefusal::Rule(
            RuleBreak::SignedPartInvalid {
                mid: MID.into(),
                part: invalid.into()
            }
        )))
    );
}

/// With no edits, both markers and genuine thinking stay in content order. This
/// preserves the boundary signature and the thinking/signature required for replay.
#[test]
fn server_fallback_untouched_view_keeps_all_parts() {
    let entries = transcript();
    assert_drop(&accepted_plan(&entries, View::seal(1, vec![])), &[]);
    assert_drop(
        &host_plan(&entries, None, PLAN_VERSION, None, &rules(), None).unwrap(),
        &[],
    );
}

/// A whole-reply reasoning drop removes boundary, thinking and usage together,
/// leaving text and tool. Boundary and thinking gone together is safe according
/// to the fixture README: missing boundary state costs a prompt-cache rebuild.
#[test]
fn server_fallback_whole_reply_reasoning_drop_is_accepted() {
    assert_drop(
        &accepted_plan(&transcript(), dropping(&["0", "1", "4"])),
        &["0", "1", "4"],
    );
}

/// Dropping only the boundary is accepted with the later signed thinking kept.
/// Boundary gone with thinking kept is not established as safe with the provider.
#[test]
fn server_fallback_boundary_only_drop_is_accepted() {
    assert_drop(&accepted_plan(&transcript(), dropping(&["0"])), &["0"]);
}

/// Dropping only genuine thinking is checked against the later signed usage.
/// Thinking gone with boundary kept is not established as safe with the provider.
#[test]
fn server_fallback_thinking_only_drop_is_refused() {
    assert_refused(dropping(&["1"]), "4");
}

/// The trailing usage marker can be removed without changing earlier signed parts.
/// Usage part gone is safe: the fixture README says the plugin strips it on every send.
#[test]
fn server_fallback_usage_only_drop_is_accepted() {
    assert_drop(&accepted_plan(&transcript(), dropping(&["4"])), &["4"]);
}

/// An earlier edit plus new_signed:strip retires all three signed reasoning parts
/// newer than built_through, not a text-only remnant of either marker. Boundary
/// and thinking gone together is safe according to the fixture README.
#[test]
fn server_fallback_new_signed_strip_drops_all_three_reasoning_parts() {
    assert_drop(&accepted_plan(&transcript(), stripping()), &["0", "1", "4"]);
}

/// Being newer than built_through does not by itself retire signed reasoning:
/// new_signed:strip leaves an unaffected reply intact, preserving replay state.
#[test]
fn server_fallback_new_signed_strip_keeps_unaffected_newer_reasoning() {
    let view = View::seal_with_policy(1, vec![], Some("before".into()), Some("strip".into()));
    assert_drop(&accepted_plan(&transcript(), view), &[]);
}

/// A signed floor through this reply retires all three signed reasoning parts.
/// Boundary and thinking gone together is safe according to the fixture README;
/// usage is safe to drop because the plugin strips it on every send anyway.
#[test]
fn server_fallback_signed_floor_drops_all_three_reasoning_parts() {
    let floor = Floor {
        through_mid: MID.into(),
        through_ordinal: 2,
        tools_digest: "fixture-tools".into(),
        signed_parts: None,
    };
    let plan = host_plan(
        &transcript(),
        None,
        PLAN_VERSION,
        None,
        &rules(),
        Some(&floor),
    )
    .unwrap();
    assert_drop(&plan, &["0", "1", "4"]);
}

/// Editing the tool input leaves the earlier boundary and thinking alone but is
/// checked against the usage marker after the call. Dropping usage alongside the
/// edit is safe: the fixture README says the plugin strips it on every send.
#[test]
fn server_fallback_tool_input_edit_is_checked_against_later_usage() {
    let entries = transcript();
    assert_refused(input_edit(&entries), "4");
    let mut edits = input_edit(&entries).edits;
    edits.extend(dropping(&["4"]).edits);
    assert_drop(&accepted_plan(&entries, View::seal(1, edits)), &["4"]);
    assert_drop(&accepted_plan(&entries, input_strip(&entries)), &["4"]);
}

/// The plugin consumes these exact plans from the Rust view check/planner, so its
/// rendering tests cannot accidentally use hand-written drop masks that no checked
/// view produces. Unnumbered and numbered keeps separate byte preservation from tags.
#[test]
fn server_fallback_render_plans_match_plugin_vectors() {
    let entries = transcript();
    let floor = Floor {
        through_mid: MID.into(),
        through_ordinal: 2,
        tools_digest: "fixture-tools".into(),
        signed_parts: None,
    };
    let mut edits = input_edit(&entries).edits;
    edits.extend(dropping(&["4"]).edits);
    let mut cases = vec![
        json!({"name":"untouched", "plan":accepted_plan(&entries, View::seal(1, vec![]))}),
        json!({"name":"boundary_only_drop", "plan":accepted_plan(&entries, dropping(&["0"]))}),
        json!({"name":"whole_reasoning_drop", "plan":accepted_plan(&entries, dropping(&["0", "1", "4"]))}),
        json!({"name":"usage_only_drop", "plan":accepted_plan(&entries, dropping(&["4"]))}),
        json!({"name":"new_signed_strip", "plan":accepted_plan(&entries, stripping())}),
        json!({"name":"new_signed_strip_untouched", "plan":accepted_plan(&entries, View::seal_with_policy(1, vec![], Some("before".into()), Some("strip".into())))}),
        json!({"name":"signed_floor", "plan":host_plan(&entries, None, PLAN_VERSION, None, &rules(), Some(&floor)).unwrap()}),
        json!({"name":"tool_input_edit_usage_drop", "plan":accepted_plan(&entries, View::seal(1, edits))}),
        json!({"name":"tool_input_edit_strip", "plan":accepted_plan(&entries, input_strip(&entries))}),
    ];
    let mut numbered = entries.clone();
    number(0, &mut numbered);
    cases.push(json!({"name":"numbered", "plan":accepted_plan(&numbered, View::seal(1, vec![]))}));
    let expected = json!({"cases":cases});
    if std::env::var_os("THALAMUS_WRITE_SERVER_FALLBACK_PLANS").is_some() {
        std::fs::write(
            VECTORS,
            format!("{}\n", serde_json::to_string_pretty(&expected).unwrap()),
        )
        .unwrap();
    }
    let recorded: Value = serde_json::from_str(&std::fs::read_to_string(VECTORS).unwrap()).unwrap();
    assert_eq!(recorded, expected);
}
