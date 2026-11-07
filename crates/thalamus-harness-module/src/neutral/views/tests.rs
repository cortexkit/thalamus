use cortexkit_role_compaction::read::Entry;
use cortexkit_role_compaction::rules::{EditCost, ProviderRules, RuleBreak, SignedParts};
use cortexkit_role_compaction::view::{Edit, EditOp, View, ViewRefusal};
use serde_json::json;

use super::{Fit, Views};
use crate::neutral::{opencode1, Known};

fn rules(signed_parts: SignedParts) -> ProviderRules {
    ProviderRules::new(signed_parts, EditCost::Suffix)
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
        .accept(view.clone(), &entries, None, &rules(SignedParts::None))
        .unwrap();
    assert_eq!(
        views.applied, None,
        "a view never applies in the middle of a step"
    );
    assert_eq!(
        views.at_step_boundary(&entries, None, &rules(SignedParts::None)),
        None
    );
    assert_eq!(views.applied_name(), Some(view.applied()));
    assert_eq!(views.pending, None);
}

/// Builds before plan versions were recorded rendered every view at plan version 2, so a
/// view they applied renders at version 2 until the next view applies, which records
/// the library's own version. The stored form of older views reads as it did, and a
/// session with no view renders at the library's version.
#[test]
fn a_view_renders_at_the_plan_version_it_was_first_rendered_at() {
    use cortexkit_compaction_view::PLAN_VERSION;
    let entries = entries();
    let rules = rules(SignedParts::None);
    assert_eq!(Views::default().applied_plan_version(), PLAN_VERSION);
    let first = View::seal(1, vec![drop(1, "u2", "t3")]);
    let mut older: Views = serde_json::from_value(json!({"applied": first})).unwrap();
    assert_eq!(older.applied_plan_version(), super::UNRECORDED_PLAN_VERSION);
    assert_eq!(older.applied_plan_version(), 2);
    let next = View::seal(2, vec![drop(1, "u2", "t3"), drop(2, "u1", "t1")]);
    older.accept(next, &entries, None, &rules).unwrap();
    assert_eq!(
        older.applied_plan_version(),
        2,
        "a view waiting for the boundary isn't rendered yet"
    );
    assert_eq!(older.at_step_boundary(&entries, None, &rules), None);
    assert_eq!(older.applied_plan_version(), PLAN_VERSION);
    let stored = serde_json::to_value(&older).unwrap();
    assert_eq!(stored["plan_version"], PLAN_VERSION);
    let read: Views = serde_json::from_value(stored).unwrap();
    assert_eq!(
        read.applied_plan_version(),
        PLAN_VERSION,
        "the recorded version survives a restart"
    );
}

/// A view keeps the host lowering rules it was first served under. Builds that didn't
/// record them served every view, and every session without one, under epoch 1, so such
/// a view and a session with no view stay there; the next view to apply records the
/// current epoch, which survives a restart.
#[test]
fn a_view_is_served_under_the_render_epoch_it_was_first_served_under() {
    use super::{RENDER_EPOCH, UNRECORDED_RENDER_EPOCH};
    let entries = entries();
    let rules = rules(SignedParts::None);
    assert_eq!(UNRECORDED_RENDER_EPOCH, 1);
    const { assert!(RENDER_EPOCH > UNRECORDED_RENDER_EPOCH) };
    assert_eq!(
        Views::default().applied_render_epoch(),
        UNRECORDED_RENDER_EPOCH,
        "a session with no view keeps the rules its requests went out under"
    );
    let first = View::seal(1, vec![drop(1, "u2", "t3")]);
    let mut older: Views =
        serde_json::from_value(json!({"applied": first, "plan_version": 2})).unwrap();
    assert_eq!(older.applied_render_epoch(), UNRECORDED_RENDER_EPOCH);
    // Unchanged state is stored as it was: no epoch is written for an older view.
    assert!(serde_json::to_value(&older)
        .unwrap()
        .get("render_epoch")
        .is_none());
    let next = View::seal(2, vec![drop(1, "u2", "t3"), drop(2, "u1", "t1")]);
    older.accept(next, &entries, None, &rules).unwrap();
    assert_eq!(
        older.applied_render_epoch(),
        UNRECORDED_RENDER_EPOCH,
        "a view waiting for the boundary isn't served yet"
    );
    assert_eq!(older.at_step_boundary(&entries, None, &rules), None);
    assert_eq!(older.applied_render_epoch(), RENDER_EPOCH);
    let stored = serde_json::to_value(&older).unwrap();
    assert_eq!(stored["render_epoch"], RENDER_EPOCH);
    let read: Views = serde_json::from_value(stored).unwrap();
    assert_eq!(
        read.applied_render_epoch(),
        RENDER_EPOCH,
        "the recorded epoch survives a restart"
    );
}

#[test]
fn a_tampered_or_older_view_is_refused_and_changes_nothing() {
    let entries = entries();
    let rules = rules(SignedParts::None);
    let mut views = Views::default();
    let mut tampered = View::seal(1, vec![drop(1, "u2", "t3")]);
    tampered.version = 2;
    assert_eq!(
        views.accept(tampered, &entries, None, &rules),
        Err(Fit::Refused(ViewRefusal::BadChecksum))
    );
    views
        .accept(View::seal(2, vec![]), &entries, None, &rules)
        .unwrap();
    assert_eq!(
        views.accept(View::seal(2, vec![]), &entries, None, &rules),
        Err(Fit::Refused(ViewRefusal::StaleVersion {
            version: 2,
            latest: 2
        }))
    );
    assert_eq!(views.pending.as_ref().map(|view| view.version), Some(2));
}

#[test]
fn an_edit_backdated_to_an_applied_version_is_refused() {
    let entries = entries();
    let rules = rules(SignedParts::None);
    let mut views = Views::default();
    views
        .accept(
            View::seal(1, vec![drop(1, "u1", "t1")]),
            &entries,
            None,
            &rules,
        )
        .unwrap();
    views.at_step_boundary(&entries, None, &rules);
    // Version 1 never held this edit, so it can't claim to have come with it.
    let backdated = View::seal(2, vec![drop(1, "u1", "t1"), drop(1, "u2", "t3")]);
    assert_eq!(
        views.accept(backdated, &entries, None, &rules),
        Err(Fit::Refused(ViewRefusal::BadSince))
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
            None,
            &rules(SignedParts::None)
        ),
        Err(Fit::Refused(ViewRefusal::UnknownMessage {
            mid: "gone".into()
        }))
    );
    // Dropping the question the signed reply answered changes the history that
    // thinking was signed after, while the reply stays.
    assert_eq!(
        views.accept(
            View::seal(1, vec![drop(1, "u1", "t1")]),
            &entries,
            None,
            &rules(SignedParts::Bound)
        ),
        Err(Fit::Refused(ViewRefusal::Rule(
            RuleBreak::SignedPartInvalid {
                mid: "a1".into(),
                part: "r1".into()
            }
        )))
    );
    assert_eq!(views, Views::default());
}

#[test]
fn a_pending_view_that_no_longer_fits_at_the_boundary_is_dropped_and_reported() {
    let entries = entries();
    let rules = rules(SignedParts::None);
    let mut views = Views::default();
    views
        .accept(View::seal(1, vec![]), &entries, None, &rules)
        .unwrap();
    views.at_step_boundary(&entries, None, &rules);
    views
        .accept(
            View::seal(2, vec![drop(2, "u2", "t3")]),
            &entries,
            None,
            &rules,
        )
        .unwrap();
    // A revert removed the second question before the next step.
    let reverted = &entries[..2];
    assert_eq!(
        views.at_step_boundary(reverted, None, &rules),
        Some((2, ViewRefusal::UnknownMessage { mid: "u2".into() }))
    );
    assert_eq!(views.applied.as_ref().map(|view| view.version), Some(1));
    assert_eq!(views.pending, None);
}

/// Over a window, the view's own cut at the window's base is left out (the window
/// starts after it) and a later cut inside the window still applies; a view naming a
/// message before the window answers `Outside` and changes nothing, and a pending one
/// waits at the boundary instead of being refused. The base moves to a newly applied
/// cut, and its checkpoint is the highest number up to it.
#[test]
fn a_window_checks_views_over_what_it_holds_and_moves_with_the_cut() {
    let entries = entries();
    let rules = rules(SignedParts::None);
    let base = super::WindowBase {
        through: entries[0].mid.clone(),
        ordinal: entries[0].ordinal,
        checkpoint: 1,
    };
    let window = &entries[1..];
    let cut = |version: u64, through: &str| {
        Edit::new(
            version,
            EditOp::Cut {
                through: through.into(),
            },
        )
    };
    let mut views = Views::default();
    views
        .accept(
            View::seal(1, vec![cut(1, &base.through)]),
            window,
            Some(&base),
            &rules,
        )
        .unwrap();
    assert_eq!(views.at_step_boundary(window, Some(&base), &rules), None);
    views.rebase(window, Some(&base));
    assert_eq!(
        views.base.as_ref(),
        Some(&base),
        "a window read after the applied cut is that cut's window"
    );
    views.base = None;
    views.rebase(&entries, None);
    assert_eq!(
        views.base.as_ref().map(|base| base.through.as_str()),
        Some(entries[0].mid.as_str())
    );

    let before = views.clone();
    assert_eq!(
        views.accept(
            View::seal(2, vec![cut(2, &base.through), drop(2, &base.through, "t1")]),
            window,
            Some(&base),
            &rules
        ),
        Err(Fit::Outside(base.through.clone()))
    );
    assert_eq!(views, before);

    let later = &window[0].mid;
    views
        .accept(
            View::seal(2, vec![cut(2, later)]),
            window,
            Some(&base),
            &rules,
        )
        .unwrap();
    assert_eq!(views.at_step_boundary(window, Some(&base), &rules), None);
    views.rebase(window, Some(&base));
    let moved = views.base.clone().expect("the new cut is in the window");
    assert_eq!(moved.through, *later);
    assert_eq!(moved.ordinal, window[0].ordinal);
    let highest = window[0]
        .parts
        .iter()
        .filter_map(|part| part.tag)
        .max()
        .unwrap_or(1);
    assert_eq!(moved.checkpoint, highest.max(1));

    views.pending = Some(View::seal(
        3,
        vec![cut(3, later), drop(3, &entries[0].mid, "t1")],
    ));
    let after = &window[1..];
    assert_eq!(views.at_step_boundary(after, Some(&moved), &rules), None);
    assert!(
        views.pending.is_some(),
        "a view naming a message before the window waits"
    );
}

/// A moved session read as a window from its move's cut gets exactly the numbers its
/// whole transcript gives it, so switching to window reads renumbers nothing; and a
/// marker at the move's cut records the provider's checkpoint, never the positional
/// numbers of the moved history, which no request shows.
#[test]
fn a_moved_window_keeps_the_whole_transcripts_numbers_and_marker_checkpoint() {
    let mut rows = Vec::new();
    for n in 0..6 {
        rows.push(
            json!({"info": {"id": format!("u{n}"), "role": "user", "time": {"created": 2 * n + 1}},
            "parts": [{"id": format!("t{n}"), "type": "text", "text": "question"},
                      {"id": format!("x{n}"), "type": "text", "text": "more"}]}),
        );
        rows.push(json!({"info": {"id": format!("a{n}"), "role": "assistant", "time": {"created": 2 * n + 2}, "finish": "stop"},
            "parts": [{"id": format!("r{n}"), "type": "text", "text": "answer"}]}));
    }
    let moved = super::Moved {
        through: "a2".into(),
        checkpoint: 3,
    };
    let mut whole = opencode1::entries(&rows, 1, &Known::default()).unwrap();
    crate::neutral::number_session(&mut whole, Some(&moved));
    assert!(
        whole[..6]
            .iter()
            .flat_map(|entry| entry.parts.iter().filter_map(|part| part.tag))
            .max()
            > Some(moved.checkpoint),
        "the moved history's positional numbers run past the provider's checkpoint"
    );
    assert_eq!(
        super::checkpoint_through(&whole, "a2", None, Some(&moved)),
        Some(3),
        "a marker at the move's cut records the provider's checkpoint"
    );
    let base = super::WindowBase {
        through: moved.through.clone(),
        ordinal: whole[5].ordinal,
        checkpoint: moved.checkpoint,
    };
    let mut window = opencode1::entries(&rows[6..], base.ordinal + 1, &Known::default()).unwrap();
    crate::neutral::number(base.checkpoint, &mut window);
    assert_eq!(window, whole[6..].to_vec());
    assert_eq!(
        super::checkpoint_through(&window, "a4", Some(&base), Some(&moved)),
        super::checkpoint_through(&whole, "a4", None, Some(&moved)),
        "a later cut's checkpoint is the same either way"
    );
}
