use ck_contract_draft::read::Entry;
use ck_contract_draft::rules::{EditCost, ProviderRules, RuleBreak, SignedParts};
use ck_contract_draft::view::{Edit, EditOp, View, ViewRefusal};
use serde_json::json;

use super::Views;
use crate::neutral::{opencode1, Known};

fn rules(signed_parts: SignedParts) -> ProviderRules {
    ProviderRules {
        signed_parts,
        history_edit_cost: EditCost::Suffix,
    }
}

/// A person's question, a reply with signed thinking, and a second question.
fn entries() -> Vec<Entry> {
    let messages = vec![
        json!({"info": {"id": "u1", "role": "user", "time": {"created": 1}},
               "parts": [{"id": "t1", "type": "text", "text": "first"}]}),
        json!({"info": {"id": "a1", "role": "assistant", "time": {"created": 2}, "finish": "stop"},
               "parts": [{"id": "r1", "type": "reasoning", "text": "thinking",
                          "metadata": {"anthropic": {"signature": "sig"}}},
                         {"id": "t2", "type": "text", "text": "answer"}]}),
        json!({"info": {"id": "u2", "role": "user", "time": {"created": 3}},
               "parts": [{"id": "t3", "type": "text", "text": "second"}]}),
    ];
    opencode1::entries(&messages, 1, &Known::default()).unwrap()
}

fn drop(since: u64, mid: &str, part: &str) -> Edit {
    Edit::new(
        since,
        EditOp::Drop {
            mid: mid.into(),
            part: Some(part.into()),
        },
    )
}

#[test]
fn an_accepted_view_waits_for_the_next_step_boundary() {
    let entries = entries();
    let mut views = Views::default();
    let view = View::seal(1, vec![drop(1, "u2", "t3")]);
    views
        .accept(view.clone(), &entries, &rules(SignedParts::None))
        .unwrap();
    assert_eq!(
        views.applied, None,
        "a view never applies in the middle of a step"
    );
    assert_eq!(
        views.at_step_boundary(&entries, &rules(SignedParts::None)),
        None
    );
    assert_eq!(views.applied_name(), Some(view.applied()));
    assert_eq!(views.pending, None);
}

#[test]
fn a_tampered_or_older_view_is_refused_and_changes_nothing() {
    let entries = entries();
    let rules = rules(SignedParts::None);
    let mut views = Views::default();
    let mut tampered = View::seal(1, vec![drop(1, "u2", "t3")]);
    tampered.version = 2;
    assert_eq!(
        views.accept(tampered, &entries, &rules),
        Err(ViewRefusal::BadChecksum)
    );
    views
        .accept(View::seal(2, vec![]), &entries, &rules)
        .unwrap();
    assert_eq!(
        views.accept(View::seal(2, vec![]), &entries, &rules),
        Err(ViewRefusal::StaleVersion {
            version: 2,
            latest: 2
        })
    );
    assert_eq!(views.pending.as_ref().map(|view| view.version), Some(2));
}

#[test]
fn an_edit_backdated_to_an_applied_version_is_refused() {
    let entries = entries();
    let rules = rules(SignedParts::None);
    let mut views = Views::default();
    views
        .accept(View::seal(1, vec![drop(1, "u1", "t1")]), &entries, &rules)
        .unwrap();
    views.at_step_boundary(&entries, &rules);
    // Version 1 never held this edit, so it can't claim to have come with it.
    let backdated = View::seal(2, vec![drop(1, "u1", "t1"), drop(1, "u2", "t3")]);
    assert_eq!(
        views.accept(backdated, &entries, &rules),
        Err(ViewRefusal::BadSince)
    );
}

#[test]
fn a_view_naming_what_the_transcript_lacks_or_breaking_signed_thinking_is_refused() {
    let entries = entries();
    let mut views = Views::default();
    assert_eq!(
        views.accept(
            View::seal(1, vec![drop(1, "gone", "p")]),
            &entries,
            &rules(SignedParts::None)
        ),
        Err(ViewRefusal::UnknownMessage { mid: "gone".into() })
    );
    // Dropping the question the signed reply answered changes the history that
    // thinking was signed after, while the reply stays.
    assert_eq!(
        views.accept(
            View::seal(1, vec![drop(1, "u1", "t1")]),
            &entries,
            &rules(SignedParts::Bound)
        ),
        Err(ViewRefusal::Rule(RuleBreak::SignedPartInvalid {
            mid: "a1".into(),
            part: "r1".into()
        }))
    );
    assert_eq!(views, Views::default());
}

#[test]
fn a_pending_view_that_no_longer_fits_at_the_boundary_is_dropped_and_reported() {
    let entries = entries();
    let rules = rules(SignedParts::None);
    let mut views = Views::default();
    views
        .accept(View::seal(1, vec![]), &entries, &rules)
        .unwrap();
    views.at_step_boundary(&entries, &rules);
    views
        .accept(View::seal(2, vec![drop(2, "u2", "t3")]), &entries, &rules)
        .unwrap();
    // A revert removed the second question before the next step.
    let reverted = &entries[..2];
    assert_eq!(
        views.at_step_boundary(reverted, &rules),
        Some((2, ViewRefusal::UnknownMessage { mid: "u2".into() }))
    );
    assert_eq!(views.applied.as_ref().map(|view| view.version), Some(1));
    assert_eq!(views.pending, None);
}
