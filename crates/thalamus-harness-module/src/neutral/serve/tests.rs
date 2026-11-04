use cortexkit_role_compaction::read::Entry;
use cortexkit_role_compaction::setup::ModelRef;
use cortexkit_role_compaction::view::{Edit, EditOp, View};
use cortexkit_role_compaction::wire::codes;
use serde_json::json;

use super::{serve, Served};
use crate::neutral::setup::rules;
use crate::neutral::store::Stored;
use crate::neutral::views::WindowBase;
use crate::neutral::{number, opencode1, Known};

fn entries() -> Vec<Entry> {
    let messages = vec![
        json!({"info": {"id": "u1", "role": "user", "time": {"created": 1}},
               "parts": [{"id": "q1", "type": "text", "text": "hello"}]}),
        json!({"info": {"id": "a1", "role": "assistant", "time": {"created": 2}, "finish": "stop"},
               "parts": [{"id": "r1", "type": "text", "text": "hi"}]}),
    ];
    let mut entries = opencode1::entries(&messages, 1, &Known::default()).unwrap();
    number(0, &mut entries);
    entries
}

fn opus_rules() -> cortexkit_role_compaction::rules::ProviderRules {
    rules(&ModelRef::new("anthropic", "claude-opus-5-5"))
}

fn drop_question(version: u64) -> View {
    View::seal(
        version,
        vec![Edit::new(
            version,
            EditOp::Drop {
                mid: "u1".into(),
                part: None,
            },
        )],
    )
}

#[test]
fn an_accepted_view_waits_for_the_next_step_and_a_refused_one_changes_nothing() {
    let mut stored = Stored::default();
    let rules = opus_rules();
    let call = |stored: &mut Stored, view: &View| {
        serve(
            "session.apply_view",
            json!({"view": view}),
            &entries(),
            None,
            &rules,
            stored,
        )
        .unwrap()
        .expect("the whole transcript answers")
    };
    let accepted = call(&mut stored, &drop_question(2));
    assert_eq!(
        accepted,
        Served {
            answer: json!({"answer": "accepted"}),
            changed: true
        }
    );
    assert_eq!(stored.views.pending, Some(drop_question(2)));
    assert_eq!(
        stored.views.applied, None,
        "it applies from the next step boundary"
    );

    let before = stored.clone();
    let stale = call(&mut stored, &drop_question(2));
    assert_eq!(stale.answer["answer"], "refused");
    assert_eq!(stale.answer["refusal"]["code"], "stale_version");
    assert!(!stale.changed);
    let unknown = View::seal(
        3,
        vec![Edit::new(
            3,
            EditOp::Drop {
                mid: "gone".into(),
                part: None,
            },
        )],
    );
    let refused = call(&mut stored, &unknown);
    assert_eq!(refused.answer["refusal"]["code"], "unknown_message");
    assert_eq!(stored, before, "a refused view changes nothing");
}

#[test]
fn the_applied_view_and_entries_are_read_back() {
    let mut stored = Stored::default();
    stored.views.applied = Some(drop_question(1));
    let rules = opus_rules();
    let applied = serve(
        "session.applied_view",
        json!({}),
        &[],
        None,
        &rules,
        &mut stored,
    )
    .unwrap()
    .unwrap();
    assert_eq!(applied.answer, json!({"view": drop_question(1)}));

    let page = serve(
        "session.entries",
        json!({"select": {"by": "after"}, "detail": "full"}),
        &entries(),
        None,
        &rules,
        &mut stored,
    )
    .unwrap()
    .unwrap();
    assert_eq!(page.answer["entries"].as_array().unwrap().len(), 2);
    assert_eq!(page.answer["head"]["newest"]["mid"], "a1");
    assert_eq!(page.answer["head"]["applied_view"]["version"], 1);
}

/// A window (the entries after a cut) answers a read inside it; a read reaching before
/// it, and a view naming a message before it, answer nothing, and change nothing, so the
/// caller asks again with the whole transcript.
#[test]
fn a_window_answers_only_what_lies_inside_it() {
    let mut stored = Stored::default();
    let rules = opus_rules();
    let all = entries();
    let window = &all[1..];
    let base = WindowBase {
        through: "u1".into(),
        ordinal: 1,
        checkpoint: all[0].parts[0].tag.unwrap(),
    };
    let read = |select: serde_json::Value, stored: &mut Stored| {
        serve(
            "session.entries",
            json!({"select": select, "detail": "full"}),
            window,
            Some(&base),
            &rules,
            stored,
        )
        .unwrap()
    };
    let inside = read(json!({"by": "after", "after_ordinal": 1}), &mut stored).unwrap();
    assert_eq!(inside.answer["entries"][0]["mid"], "a1");
    assert!(
        read(json!({"by": "after"}), &mut stored).is_none(),
        "a read from the start"
    );
    assert!(read(json!({"by": "mids", "mids": ["u1"]}), &mut stored).is_none());
    assert!(read(json!({"by": "mids", "mids": ["a1"]}), &mut stored).is_some());

    let before = stored.clone();
    let outside = serve(
        "session.apply_view",
        json!({"view": drop_question(2)}),
        window,
        Some(&base),
        &rules,
        &mut stored,
    )
    .unwrap();
    assert!(outside.is_none(), "a view naming u1, before the window");
    assert_eq!(stored, before);
}

#[test]
fn bad_requests_and_unknown_methods_are_refused_by_name() {
    let mut stored = Stored::default();
    let rules = opus_rules();
    let bad = serve(
        "session.entries",
        json!({"detail": "full"}),
        &entries(),
        None,
        &rules,
        &mut stored,
    )
    .unwrap_err();
    assert_eq!(bad.code, codes::INVALID_PARAMS);
    let unknown = serve(
        "session.read",
        json!({}),
        &entries(),
        None,
        &rules,
        &mut stored,
    )
    .unwrap_err();
    assert_eq!(unknown.code, codes::UNKNOWN_METHOD);
}
