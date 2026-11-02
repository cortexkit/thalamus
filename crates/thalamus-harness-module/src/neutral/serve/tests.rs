use std::cell::Cell;

use ck_contract_draft::read::Entry;
use ck_contract_draft::setup::ModelRef;
use ck_contract_draft::view::{Edit, EditOp, View};
use ck_contract_draft::wire::{codes, Refusal};
use serde_json::json;

use super::{serve, Served};
use crate::neutral::setup::rules;
use crate::neutral::store::Stored;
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

fn opus_rules() -> ck_contract_draft::rules::ProviderRules {
    rules(&ModelRef {
        provider: "anthropic".into(),
        model: "claude-opus-5-5".into(),
        variant: None,
        service_tier: None,
    })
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
            || Ok(entries()),
            &rules,
            stored,
        )
        .unwrap()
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
        || panic!("no read needed"),
        &rules,
        &mut stored,
    )
    .unwrap();
    assert_eq!(applied.answer, json!({"view": drop_question(1)}));

    let page = serve(
        "session.entries",
        json!({"select": {"by": "after"}, "detail": "full"}),
        || Ok(entries()),
        &rules,
        &mut stored,
    )
    .unwrap();
    assert_eq!(page.answer["entries"].as_array().unwrap().len(), 2);
    assert_eq!(page.answer["head"]["newest"]["mid"], "a1");
    assert_eq!(page.answer["head"]["applied_view"]["version"], 1);
}

#[test]
fn bad_requests_unknown_methods_and_unreadable_transcripts_are_refused_by_name() {
    let mut stored = Stored::default();
    let rules = opus_rules();
    let read = Cell::new(false);
    let reads = || {
        read.set(true);
        Ok(entries())
    };
    let bad = serve(
        "session.entries",
        json!({"detail": "full"}),
        reads,
        &rules,
        &mut stored,
    )
    .unwrap_err();
    assert_eq!(bad.code, codes::INVALID_PARAMS);
    assert!(!read.get(), "a bad request reads nothing");
    let unknown = serve(
        "session.read",
        json!({}),
        || Ok(entries()),
        &rules,
        &mut stored,
    )
    .unwrap_err();
    assert_eq!(unknown.code, codes::UNKNOWN_METHOD);
    let unreadable = serve(
        "session.entries",
        json!({"select": {"by": "after"}, "detail": "compact"}),
        || Err(Refusal::new("transcript_unreadable", "gone", None)),
        &rules,
        &mut stored,
    )
    .unwrap_err();
    assert_eq!(unreadable.code, "transcript_unreadable");
}
