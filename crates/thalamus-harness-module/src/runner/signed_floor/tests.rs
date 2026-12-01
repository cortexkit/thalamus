use super::*;
use cortexkit_role_compaction::part::{Part, PartBody, ToolPart, ToolStatus};
use cortexkit_role_compaction::read::Role;

fn set(tools: Value) -> ToolSet {
    ToolSet::of(&tools)
}

fn nothing(_: &str) -> bool {
    false
}

#[test]
fn the_digest_ignores_tool_order_schema_key_order_and_number_spelling() {
    let one = set(json!([
        {"name": "read", "description": "Read a file.", "input_schema": {"type": "object", "properties": {"n": {"maximum": 10}}}},
        {"name": "write", "description": "Write a file.", "input_schema": {"type": "object"}, "cache_control": {"type": "ephemeral"}},
    ]));
    let reordered = set(json!([
        {"input_schema": {"type": "object"}, "description": "Write a file.", "name": "write"},
        {"name": "read", "description": "Read a file.", "input_schema": {"properties": {"n": {"maximum": 10.0}}, "type": "object"}},
    ]));
    assert_eq!(one.digest(), reordered.digest());
    assert!(!moves_on_change(&one, &reordered, nothing));
    assert!(one.digest().len() > 32, "{}", one.digest());
}

#[test]
fn an_edit_a_removal_a_rename_or_a_plain_addition_moves_the_floor() {
    let before = set(json!([
        {"name": "read", "description": "Read a file.", "input_schema": {"type": "object"}},
        {"name": "write", "description": "Write a file.", "input_schema": {"type": "object"}},
    ]));
    for after in [
        // A description edited.
        json!([
            {"name": "read", "description": "Read a whole file.", "input_schema": {"type": "object"}},
            {"name": "write", "description": "Write a file.", "input_schema": {"type": "object"}},
        ]),
        // A schema edited.
        json!([
            {"name": "read", "description": "Read a file.", "input_schema": {"type": "object", "required": ["path"]}},
            {"name": "write", "description": "Write a file.", "input_schema": {"type": "object"}},
        ]),
        // A tool removed.
        json!([{"name": "read", "description": "Read a file.", "input_schema": {"type": "object"}}]),
        // A tool renamed.
        json!([
            {"name": "read", "description": "Read a file.", "input_schema": {"type": "object"}},
            {"name": "put", "description": "Write a file.", "input_schema": {"type": "object"}},
        ]),
        // A tool added that the model is offered at once.
        json!([
            {"name": "read", "description": "Read a file.", "input_schema": {"type": "object"}},
            {"name": "write", "description": "Write a file.", "input_schema": {"type": "object"}},
            {"name": "list", "description": "List a folder.", "input_schema": {"type": "object"}},
        ]),
    ] {
        let after = set(after);
        assert_ne!(before.digest(), after.digest());
        assert!(moves_on_change(&before, &after, nothing), "{after:?}");
    }
}

#[test]
fn only_an_unreferenced_deferred_addition_keeps_the_floor() {
    let before = set(json!([
        {"name": "read", "description": "Read a file.", "input_schema": {"type": "object"}},
    ]));
    let after = set(json!([
        {"name": "read", "description": "Read a file.", "input_schema": {"type": "object"}},
        {"name": "search", "description": "Search.", "input_schema": {"type": "object"}, "defer_loading": true},
    ]));
    assert_ne!(before.digest(), after.digest());
    assert!(!moves_on_change(&before, &after, nothing));
    // Something the model is sent names it: the addition counts.
    let system = "Use search when a file can't be found.";
    assert!(moves_on_change(&before, &after, |name| system.contains(name)));
    // A plan's definitions are offered as written, never deferred, by every host here:
    // the same addition, read as a plan's, counts.
    let plan_before = ToolSet::of_plan(&json!([
        {"name": "read", "description": "Read a file.", "input_schema": {"type": "object"}},
    ]));
    let plan_after = ToolSet::of_plan(&json!([
        {"name": "read", "description": "Read a file.", "input_schema": {"type": "object"}},
        {"name": "search", "description": "Search.", "input_schema": {"type": "object"}, "defer_loading": true},
    ]));
    assert!(moves_on_change(&plan_before, &plan_after, nothing));
    // Taking a deferred tool away counts like any removal.
    assert!(moves_on_change(&after, &before, nothing));
    // Marking a tool deferred alone changes no identity.
    let deferred = set(json!([
        {"name": "read", "description": "Read a file.", "input_schema": {"type": "object"}, "defer_loading": true},
    ]));
    assert_eq!(before.digest(), deferred.digest());
    assert!(!moves_on_change(&before, &deferred, nothing));
}

fn thinking(id: &str) -> Part {
    Part::new(
        id,
        PartBody::Reasoning {
            text: Some(format!("thought {id}").into()),
            text_bytes: None,
        },
    )
    .with_seal(Seal::Signed)
}

fn text(id: &str) -> Part {
    Part::new(
        id,
        PartBody::Text {
            text: format!("text {id}").into(),
        },
    )
}

fn tool(id: &str) -> Part {
    Part::new(
        id,
        PartBody::Tool(
            ToolPart::new(id, "read", json!({}), ToolStatus::Completed).with_output("done"),
        ),
    )
}

fn transcript() -> Vec<Entry> {
    vec![
        Entry::new(1, "u1", Role::User, 0, vec![text("text")]),
        Entry::new(2, "a1", Role::Assistant, 0, vec![thinking("0"), text("1")]),
        Entry::new(3, "u2", Role::User, 0, vec![text("text")]),
        Entry::new(4, "a2", Role::Assistant, 0, vec![thinking("0"), tool("1")]),
        Entry::new(5, "u3", Role::User, 0, vec![text("text")]),
        Entry::new(6, "a3", Role::Assistant, 0, vec![thinking("0"), text("1")]),
    ]
}

fn dropped(edits: &[Edit]) -> Vec<(String, String)> {
    drop_map(edits)
        .into_iter()
        .flat_map(|(mid, parts)| parts.into_iter().map(move |part| (mid.clone(), part)))
        .collect()
}

#[test]
fn a_floor_drops_every_signed_part_through_its_entry_and_none_after() {
    let entries = transcript();
    let drops = drop_edits(&entries, "u3", &[], false);
    assert_eq!(
        dropped(&drops),
        [("a1".into(), "0".into()), ("a2".into(), "0".into())]
    );
    assert!(drops.iter().all(|edit| edit.since == 0));
    // Planned through the view library, the request keeps everything else.
    let plan = cortexkit_compaction_view::render::plan(&entries, &drops).unwrap();
    let kept: Vec<(String, Vec<String>)> = plan
        .items
        .iter()
        .filter_map(|item| match item {
            cortexkit_compaction_view::render::PlanItem::Entry { mid, parts, .. } => Some((
                mid.clone(),
                parts.iter().map(|part| part.id.clone()).collect(),
            )),
            _ => None,
        })
        .collect();
    assert_eq!(
        kept,
        [
            ("u1".to_owned(), vec!["text".to_owned()]),
            ("a1".into(), vec!["1".into()]),
            ("u2".into(), vec!["text".into()]),
            ("a2".into(), vec!["1".into()]),
            ("u3".into(), vec!["text".into()]),
            ("a3".into(), vec!["0".into(), "1".into()]),
        ]
    );
    // The same entries and floor give the same drops every time.
    assert_eq!(drops, drop_edits(&entries, "u3", &[], false));
}

#[test]
fn a_floor_whose_entry_the_entries_dont_hold_covers_nothing() {
    let entries = transcript();
    // A window that starts after the floor's entry holds nothing it covers.
    assert!(drop_edits(&entries[4..], "u3", &[], false).is_empty());
    assert!(drop_edits(&entries, "gone", &[], false).is_empty());
}

#[test]
fn a_part_a_view_already_edits_is_left_to_that_edit() {
    let entries = transcript();
    let view = [Edit::new(
        3,
        EditOp::Drop {
            mid: "a1".into(),
            part: Some("0".into()),
        },
    )];
    assert_eq!(
        dropped(&drop_edits(&entries, "u3", &view, false)),
        [("a2".into(), "0".into())]
    );
}

#[test]
fn the_entry_a_request_ends_on_keeps_its_only_part() {
    // The floor's entry is the newest one, and holds nothing but signed reasoning: the
    // request must still end on it (PR6), so its part stays.
    let mut entries = transcript();
    entries.push(Entry::new(7, "a4", Role::Assistant, 0, vec![thinking("0")]));
    let drops = drop_edits(&entries, "a4", &[], false);
    assert_eq!(
        dropped(&drops),
        [
            ("a1".into(), "0".into()),
            ("a2".into(), "0".into()),
            ("a3".into(), "0".into())
        ]
    );
    cortexkit_compaction_view::render::plan(&entries, &drops).unwrap();
}

#[test]
fn only_bound_models_record_or_strip() {
    assert!(binds(Some("claude-fable-5-2"), None));
    assert!(binds(Some("claude-mythos-5-2"), None));
    assert!(binds(Some("claude-opus-5-5"), None));
    assert!(binds(None, None));
    assert!(!binds(Some("gpt-6.1-sol"), None));
    assert!(strips_under(&cortexkit_compaction_view::rules::defaults(
        "claude-fable-5-2"
    )));
    assert!(!strips_under(&cortexkit_compaction_view::rules::defaults(
        "gemini-3.8-flash"
    )));
}

#[test]
fn a_stored_offer_compares_as_the_set_it_was_made_from() {
    let offered = set(json!([
        {"name": "read", "description": "Read a file.", "input_schema": {"type": "object"}},
        {"name": "search", "description": "Search.", "input_schema": {"type": "object"}, "defer_loading": true},
    ]));
    let kept = ToolSet::from_stored(&offered.stored());
    assert!(kept.same_offer(&offered));
    // Reordered: the same offer.
    let reordered = set(json!([
        {"name": "search", "description": "Search.", "input_schema": {"type": "object"}, "defer_loading": true},
        {"name": "read", "description": "Read a file.", "input_schema": {"type": "object"}},
    ]));
    assert!(kept.same_offer(&reordered));
    // The deferred tool now offered at once: another offer, though no tool changed.
    let loaded = set(json!([
        {"name": "read", "description": "Read a file.", "input_schema": {"type": "object"}},
        {"name": "search", "description": "Search.", "input_schema": {"type": "object"}},
    ]));
    assert!(!kept.same_offer(&loaded));
    assert!(!moves_on_change(&kept, &loaded, nothing));
    // A tool taken away moves the floor, compared against the stored form.
    let fewer = set(json!([
        {"name": "read", "description": "Read a file.", "input_schema": {"type": "object"}},
    ]));
    assert!(moves_on_change(&kept, &fewer, nothing));
}

#[test]
fn the_contract_names_the_floor_by_its_entry_id() {
    let floor = Floor {
        through_mid: "u3".into(),
        through_ordinal: 5,
        tools_digest: "sha256:x".into(),
        signed_parts: None,
    };
    assert_eq!(floor.contract().through, "u3");
}
