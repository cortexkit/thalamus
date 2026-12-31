use cortexkit_role_compaction::read::Entry;
use cortexkit_role_compaction::rules::{EditCost, ProviderRules, RuleBreak, SignedParts};
use cortexkit_role_compaction::view::{Edit, EditOp, View, ViewRefusal};
use serde_json::{json, Value};

use super::{Fit, Views};
use crate::neutral::{opencode2, Known};

fn rules(signed_parts: SignedParts) -> ProviderRules {
    ProviderRules::new(signed_parts, EditCost::Suffix)
}

#[test]
fn a_cutless_import_installs_once_without_a_move_and_accepts_later_cutless_views() {
    let entries = entries();
    let view = View::seal(1, vec![]);
    let rules = rules(SignedParts::None);
    let floor = cortexkit_compaction_view::rules::Floor::none();
    let mut views = Views {
        waiting_moved_view: Some(crate::moved_view::Waiting {
            view: view.clone(),
            tag_checkpoint: 54,
        }),
        ..Views::default()
    };
    let before = views.clone();
    let unknown = View::seal(1, vec![drop(1, "missing", "text")]);
    assert!(matches!(
        views.install_imported(unknown, 50, &entries, None, &rules, floor),
        Err(super::InstallRefusal::Refused(
            ViewRefusal::UnknownMessage { .. }
        ))
    ));
    assert_eq!(views, before);

    views
        .install_imported(view.clone(), 50, &entries, None, &rules, floor)
        .unwrap();
    assert_eq!(views.import_tag_floor, Some(50));
    assert_eq!(views.applied, Some(view.clone()));
    assert_eq!(views.pending, None);
    assert_eq!(views.moved, None);
    assert_eq!(views.base, None);
    assert_eq!(views.waiting_moved_view, None);
    assert_eq!(
        views.install_imported(view, 60, &entries, None, &rules, floor),
        Err(super::InstallRefusal::HasView)
    );
    assert_eq!(views.import_tag_floor, Some(50));

    let later = View::seal(2, vec![]);
    views
        .accept(later.clone(), &entries, None, &rules, floor)
        .unwrap();
    assert_eq!(views.at_step_boundary(&entries, None, &rules, floor), None);
    assert_eq!(views.applied, Some(later));
}

#[test]
fn an_import_with_a_cut_uses_the_moved_checks_and_keeps_the_import_floor() {
    let mut entries = entries();
    crate::neutral::number(50, &mut entries);
    let cut = super::WindowBase {
        through: "a1".into(),
        ordinal: 2,
        checkpoint: 52,
    };
    let rules = rules(SignedParts::None);
    let floor = cortexkit_compaction_view::rules::Floor::none();
    let view = View::seal(
        1,
        vec![Edit::new(
            1,
            EditOp::Cut {
                through: cut.through.clone(),
            },
        )],
    );
    let mut moved = Views::default();
    moved
        .install_moved(view.clone(), 52, &entries[2..], Some(&cut), &rules, floor)
        .unwrap();
    let mut imported = Views::default();
    imported
        .install_imported(view, 50, &entries[2..], Some(&cut), &rules, floor)
        .unwrap();
    assert_eq!(imported.import_tag_floor, Some(50));
    assert_eq!(imported.base.as_ref(), Some(&cut));
    moved.import_tag_floor = Some(50);
    assert_eq!(imported, moved);
}

/// A person's question, a reply with signed thinking, a second question and its answer.
/// The transcript ends on that answer, so a view may drop the second question: the view
/// library refuses a view that removes the turn the transcript ends on (the compaction
/// contract's rule PR6).
fn entries() -> Vec<Entry> {
    let messages = vec![
        json!({"id": "u1", "type": "user", "time": {"created": 1}, "text": "first"}),
        json!({"id": "a1", "type": "assistant", "time": {"created": 2},
               "content": [{"type": "reasoning", "text": "thinking", "native": {"signature": "sig"}},
                           {"type": "text", "text": "answer"}]}),
        json!({"id": "u2", "type": "user", "time": {"created": 3}, "text": "second"}),
        json!({"id": "a2", "type": "assistant", "time": {"created": 4},
               "content": [{"type": "text", "text": "second answer"}]}),
    ];
    opencode2::entries(&messages, 1, &Known::default()).unwrap()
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
fn applied_v4_view_replays_pre_pin_bytes_despite_a_new_catalog_fact() {
    use cortexkit_role_compaction::part::{Part, PartBody, Seal};

    let mut entries = entries();
    entries[1].parts.push(
        Part::new(
            "encrypted",
            PartBody::Reasoning {
                text: None,
                text_bytes: None,
            },
        )
        .with_seal(Seal::Encrypted),
    );
    let view = View::seal_with_policy(
        1,
        vec![drop(1, "u1", "text")],
        Some("u1".into()),
        Some("strip".into()),
    );
    let stored = json!({"applied": view, "plan_version": 4});
    let views: Views = serde_json::from_value(stored).unwrap();
    let current = crate::neutral::setup::rules("claude-opus-5-5", Some(false));
    let rules = views.rendering_rules("claude-opus-5-5", &current);
    let plan = crate::neutral::plan::host_plan(
        &entries,
        views.applied.as_ref(),
        views.applied_plan_version(),
        None,
        &rules,
        None,
    )
    .unwrap();
    assert_eq!(plan.drop.get("a1").unwrap(), &["0"]);
    let bytes = serde_json::to_vec(&plan).unwrap();
    // Recorded from the runner's version 4 renderer with the previous library pin.
    let before = concat!(
        r#"{"items":[{"item":"entry","ordinal":2,"mid":"a1","parts":[{"id":"1","prefix":false},{"id":"encrypted","prefix":false}]},"#,
        r#"{"item":"entry","ordinal":3,"mid":"u2","parts":[{"id":"text","prefix":false}]},"#,
        r#"{"item":"entry","ordinal":4,"mid":"a2","parts":[{"id":"0","prefix":false}]}],"#,
        r#""drop":{"a1":["0"]},"through":"a2","last_tag":0}"#,
    );
    assert_eq!(bytes, before.as_bytes());
}

#[test]
fn an_accepted_view_waits_for_the_next_step_boundary() {
    let entries = entries();
    let mut views = Views::default();
    let view = View::seal(1, vec![drop(1, "u2", "text")]);
    views
        .accept(
            view.clone(),
            &entries,
            None,
            &rules(SignedParts::None),
            cortexkit_compaction_view::rules::Floor::none(),
        )
        .unwrap();
    assert_eq!(
        views.applied, None,
        "a view never applies in the middle of a step"
    );
    assert_eq!(
        views.at_step_boundary(
            &entries,
            None,
            &rules(SignedParts::None),
            cortexkit_compaction_view::rules::Floor::none()
        ),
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
    use crate::neutral::reply_text::PLAN_VERSION;
    let entries = entries();
    let rules = rules(SignedParts::None);
    assert_eq!(Views::default().applied_plan_version(), PLAN_VERSION);
    let first = View::seal(1, vec![drop(1, "u2", "text")]);
    let mut older: Views = serde_json::from_value(json!({"applied": first})).unwrap();
    assert_eq!(older.applied_plan_version(), super::UNRECORDED_PLAN_VERSION);
    assert_eq!(older.applied_plan_version(), 2);
    let next = View::seal(2, vec![drop(1, "u2", "text"), drop(2, "u1", "text")]);
    older
        .accept(
            next,
            &entries,
            None,
            &rules,
            cortexkit_compaction_view::rules::Floor::none(),
        )
        .unwrap();
    assert_eq!(
        older.applied_plan_version(),
        2,
        "a view waiting for the boundary isn't rendered yet"
    );
    assert_eq!(
        older.at_step_boundary(
            &entries,
            None,
            &rules,
            cortexkit_compaction_view::rules::Floor::none()
        ),
        None
    );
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
    let first = View::seal(1, vec![drop(1, "u2", "text")]);
    let mut older: Views =
        serde_json::from_value(json!({"applied": first, "plan_version": 2})).unwrap();
    assert_eq!(older.applied_render_epoch(), UNRECORDED_RENDER_EPOCH);
    // Unchanged state is stored as it was: no epoch is written for an older view.
    assert!(serde_json::to_value(&older)
        .unwrap()
        .get("render_epoch")
        .is_none());
    let next = View::seal(2, vec![drop(1, "u2", "text"), drop(2, "u1", "text")]);
    older
        .accept(
            next,
            &entries,
            None,
            &rules,
            cortexkit_compaction_view::rules::Floor::none(),
        )
        .unwrap();
    assert_eq!(
        older.applied_render_epoch(),
        UNRECORDED_RENDER_EPOCH,
        "a view waiting for the boundary isn't served yet"
    );
    assert_eq!(
        older.at_step_boundary(
            &entries,
            None,
            &rules,
            cortexkit_compaction_view::rules::Floor::none()
        ),
        None
    );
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
    let mut tampered = View::seal(1, vec![drop(1, "u2", "text")]);
    tampered.version = 2;
    assert_eq!(
        views.accept(
            tampered,
            &entries,
            None,
            &rules,
            cortexkit_compaction_view::rules::Floor::none()
        ),
        Err(Fit::Refused(ViewRefusal::BadChecksum))
    );
    views
        .accept(
            View::seal(2, vec![]),
            &entries,
            None,
            &rules,
            cortexkit_compaction_view::rules::Floor::none(),
        )
        .unwrap();
    assert_eq!(
        views.accept(
            View::seal(2, vec![]),
            &entries,
            None,
            &rules,
            cortexkit_compaction_view::rules::Floor::none()
        ),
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
            View::seal(1, vec![drop(1, "u1", "text")]),
            &entries,
            None,
            &rules,
            cortexkit_compaction_view::rules::Floor::none(),
        )
        .unwrap();
    views.at_step_boundary(
        &entries,
        None,
        &rules,
        cortexkit_compaction_view::rules::Floor::none(),
    );
    // Version 1 never held this edit, so it can't claim to have come with it.
    let backdated = View::seal(2, vec![drop(1, "u1", "text"), drop(1, "u2", "text")]);
    assert_eq!(
        views.accept(
            backdated,
            &entries,
            None,
            &rules,
            cortexkit_compaction_view::rules::Floor::none()
        ),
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
            &rules(SignedParts::None),
            cortexkit_compaction_view::rules::Floor::none()
        ),
        Err(Fit::Refused(ViewRefusal::UnknownMessage {
            mid: "gone".into()
        }))
    );
    // Dropping the question the signed reply answered changes the history that
    // thinking was signed after, while the reply stays.
    assert_eq!(
        views.accept(
            View::seal(1, vec![drop(1, "u1", "text")]),
            &entries,
            None,
            &rules(SignedParts::Bound),
            cortexkit_compaction_view::rules::Floor::none()
        ),
        Err(Fit::Refused(ViewRefusal::Rule(
            RuleBreak::SignedPartInvalid {
                mid: "a1".into(),
                part: "0".into()
            }
        )))
    );
    assert_eq!(views, Views::default());
}

/// A view whose edits invalidate signed thinking is refused unless it says `new_signed:
/// "strip"` (W6.1) and the thinking is in an entry strictly after its `built_through`
/// message on the active path: then it is accepted, and the request leaves that thinking
/// out. Mid tool loop a reply lands after the provider built its view, signed against the
/// history before the view's edits; without this every such view was refused. Every other
/// case keeps refusing: no anchor, an anchor at or after the signed entry, an anchor no
/// longer in the transcript, or a value other than `strip`.
#[test]
fn a_view_may_leave_out_newer_signed_thinking_only_when_it_says_strip_and_names_an_older_anchor() {
    let entries = entries();
    let bound = rules(SignedParts::Bound);
    // Dropping the first question invalidates the thinking of the reply after it.
    let edits = vec![drop(1, "u1", "text")];
    let view = |built_through: Option<&str>, new_signed: Option<&str>| {
        View::seal_with_policy(
            1,
            edits.clone(),
            built_through.map(str::to_owned),
            new_signed.map(str::to_owned),
        )
    };
    let invalid = Err(Fit::Refused(ViewRefusal::Rule(
        RuleBreak::SignedPartInvalid {
            mid: "a1".into(),
            part: "0".into(),
        },
    )));
    for (what, refused) in [
        ("no policy", view(None, None)),
        ("strip without an anchor", view(None, Some("strip"))),
        (
            "an anchor at the signed reply",
            view(Some("a1"), Some("strip")),
        ),
        ("an anchor after it", view(Some("u2"), Some("strip"))),
        (
            "an anchor a revert removed",
            view(Some("gone"), Some("strip")),
        ),
        ("an unknown value", view(Some("u1"), Some("drop"))),
    ] {
        let mut views = Views::default();
        assert_eq!(
            views.accept(
                refused,
                &entries,
                None,
                &bound,
                cortexkit_compaction_view::rules::Floor::none()
            ),
            invalid,
            "{what}"
        );
        assert_eq!(views, Views::default(), "{what}");
    }

    let stripping = view(Some("u1"), Some("strip"));
    let mut views = Views::default();
    views
        .accept(
            stripping.clone(),
            &entries,
            None,
            &bound,
            cortexkit_compaction_view::rules::Floor::none(),
        )
        .unwrap();
    assert_eq!(
        views.at_step_boundary(
            &entries,
            None,
            &bound,
            cortexkit_compaction_view::rules::Floor::none()
        ),
        None
    );
    assert_eq!(
        views.applied,
        Some(stripping.clone()),
        "the stored view is the provider's own, with no drop of its own added"
    );

    // Each request leaves the invalidated thinking out, and only that.
    let plan = crate::neutral::plan::host_plan(
        &entries,
        views.applied.as_ref(),
        views.applied_plan_version(),
        None,
        &bound,
        None,
    )
    .unwrap();
    assert_eq!(
        plan.drop.get("a1").map(Vec::as_slice),
        Some(&["0".to_owned()][..]),
        "{:?}",
        plan.drop
    );
    // Under rules that bind no signature, nothing is invalid and nothing more is left out.
    let unbound = crate::neutral::plan::host_plan(
        &entries,
        views.applied.as_ref(),
        views.applied_plan_version(),
        None,
        &rules(SignedParts::None),
        None,
    )
    .unwrap();
    assert_eq!(unbound.drop.get("a1"), None);
}

/// A `strip` view whose strip no longer holds (its anchor is gone) is refused with the
/// library's reason rather than rendered from its edits, which would send a signature the
/// model provider rejects. A view without the permission still plans from its edits alone,
/// as it always has; its signed parts were checked when it arrived.
#[test]
fn an_applied_view_whose_strip_no_longer_holds_is_refused() {
    let entries = entries();
    let rules = rules(SignedParts::Bound);
    let edits = vec![drop(1, "u1", "text")];
    let edits_only = crate::neutral::plan::host_plan(
        &entries,
        Some(&View::seal(1, edits.clone())),
        crate::neutral::reply_text::PLAN_VERSION,
        None,
        &rules,
        None,
    )
    .unwrap();
    assert_eq!(
        edits_only.drop.get("a1"),
        None,
        "a view without the permission"
    );
    let anchorless = View::seal_with_policy(1, edits, Some("gone".into()), Some("strip".into()));
    let refused = crate::neutral::plan::host_plan(
        &entries,
        Some(&anchorless),
        crate::neutral::reply_text::PLAN_VERSION,
        None,
        &rules,
        None,
    );
    assert!(
        matches!(
            refused,
            Err(ViewRefusal::Rule(RuleBreak::SignedPartInvalid { .. }))
        ),
        "{refused:?}"
    );
}

/// A view's checksum covers its `built_through` and `new_signed` (W7): one whose policy
/// differs from what its checksum was computed over is refused, and changes nothing.
#[test]
fn a_view_whose_policy_its_checksum_doesnt_cover_is_refused() {
    let entries = entries();
    let rules = rules(SignedParts::Bound);
    let mut added = View::seal(1, vec![drop(1, "u1", "text")]);
    added.built_through = Some("u1".into());
    added.new_signed = Some("strip".into());
    let mut changed = View::seal_with_policy(
        1,
        vec![drop(1, "u1", "text")],
        Some("u1".into()),
        Some("strip".into()),
    );
    changed.built_through = Some("a1".into());
    for tampered in [added, changed] {
        let mut views = Views::default();
        assert_eq!(
            views.accept(
                tampered,
                &entries,
                None,
                &rules,
                cortexkit_compaction_view::rules::Floor::none()
            ),
            Err(Fit::Refused(ViewRefusal::BadChecksum))
        );
        assert_eq!(views, Views::default());
    }
}

/// This runner's Setup opts in to anchored views (`view_anchor`), so a provider that
/// seals for the latest Setup (`View::seal_for_setup`, as Magic Context does) puts
/// `built_through` and `new_signed` in the view and its checksum. Such a view verifies
/// and applies with both members, and each request leaves out the newer signed thinking
/// its edits invalidate. Without the opt-in the provider seals the same view without
/// them, and the runner has to refuse it for the signed part its edits invalidate.
#[test]
fn a_view_sealed_for_this_runners_setup_keeps_its_anchor_and_applies() {
    let entries = entries();
    let model = cortexkit_role_compaction::setup::ModelRef::new("anthropic", "claude-opus-5-5");
    let setup = crate::neutral::setup::request(
        &crate::neutral::setup::Session {
            preset: "head",
            model: &model,
            preserved_reasoning: None,
            context_window: 1_000_000,
            output_reserve: 32_000,
            detects_cache_expiry: false,
            detects_account_change: false,
            child_harness: None,
            host_can_compact: false,
            signed_floor: None,
        },
        None,
        None,
        42,
    );
    // Dropping the first question invalidates the signed thinking of the reply after it.
    let view = View::seal_for_setup(
        &setup,
        1,
        vec![drop(1, "u1", "text")],
        Some("u1".into()),
        Some("strip".into()),
    );
    let mut views = Views::default();
    views
        .accept(
            view.clone(),
            &entries,
            None,
            &setup.rules,
            cortexkit_compaction_view::rules::Floor::none(),
        )
        .unwrap_or_else(|refused| panic!("the view sealed for this Setup: {refused:?}"));
    assert_eq!(
        views.at_step_boundary(
            &entries,
            None,
            &setup.rules,
            cortexkit_compaction_view::rules::Floor::none()
        ),
        None
    );
    assert_eq!(views.applied, Some(view.clone()));
    assert_eq!(
        (view.built_through.as_deref(), view.new_signed.as_deref()),
        (Some("u1"), Some("strip"))
    );
    assert!(view.verify());
    let plan = crate::neutral::plan::host_plan(
        &entries,
        views.applied.as_ref(),
        views.applied_plan_version(),
        None,
        &setup.rules,
        None,
    )
    .unwrap();
    assert_eq!(
        plan.drop.get("a1").map(Vec::as_slice),
        Some(&["0".to_owned()][..]),
        "{:?}",
        plan.drop
    );
    // The flag goes out on the wire as `true`.
    assert_eq!(serde_json::to_value(&setup).unwrap()["view_anchor"], true);
}

/// The module that handed a view over goes with it from pending to applied, and leaves
/// with it: a refused pending view, or an applied view that stopped fitting, takes its
/// module along. A view accepted without one (a moved session's first view) records none.
#[test]
fn the_module_that_handed_a_view_over_follows_the_view() {
    let entries = entries();
    let rules = rules(SignedParts::None);
    let mut views = Views::default();
    views
        .accept_from(
            Some("magic-context"),
            View::seal(1, vec![]),
            &entries,
            None,
            &rules,
            cortexkit_compaction_view::rules::Floor::none(),
        )
        .unwrap();
    assert_eq!(views.pending_by.as_deref(), Some("magic-context"));
    assert_eq!(views.applied_by, None, "not applied before the boundary");
    views.at_step_boundary(
        &entries,
        None,
        &rules,
        cortexkit_compaction_view::rules::Floor::none(),
    );
    assert_eq!(views.applied_by.as_deref(), Some("magic-context"));
    assert_eq!(views.pending_by, None);

    views
        .accept_from(
            Some("magic-context"),
            View::seal(2, vec![drop(2, "u2", "text")]),
            &entries,
            None,
            &rules,
            cortexkit_compaction_view::rules::Floor::none(),
        )
        .unwrap();
    // A revert removed the second question before the next step.
    assert!(views
        .at_step_boundary(
            &entries[..2],
            None,
            &rules,
            cortexkit_compaction_view::rules::Floor::none()
        )
        .is_some());
    assert_eq!(
        views.pending_by, None,
        "the refused view took its module along"
    );
    assert_eq!(views.applied_by.as_deref(), Some("magic-context"));

    views
        .accept_unchecked_from(Some("magic-context"), View::seal(3, vec![]))
        .unwrap();
    views
        .accept(
            View::seal(4, vec![]),
            &entries,
            None,
            &rules,
            cortexkit_compaction_view::rules::Floor::none(),
        )
        .unwrap();
    assert_eq!(
        views.pending_by, None,
        "a newer view without a module replaced it"
    );
    views.at_step_boundary(
        &entries,
        None,
        &rules,
        cortexkit_compaction_view::rules::Floor::none(),
    );
    assert_eq!(views.applied_by, None);

    views.applied_by = Some("magic-context".into());
    assert_eq!(views.take_applied().map(|view| view.version), Some(4));
    assert_eq!(views.applied_by, None);
}

#[test]
fn a_pending_view_that_no_longer_fits_at_the_boundary_is_dropped_and_reported() {
    let entries = entries();
    let rules = rules(SignedParts::None);
    let mut views = Views::default();
    views
        .accept(
            View::seal(1, vec![]),
            &entries,
            None,
            &rules,
            cortexkit_compaction_view::rules::Floor::none(),
        )
        .unwrap();
    views.at_step_boundary(
        &entries,
        None,
        &rules,
        cortexkit_compaction_view::rules::Floor::none(),
    );
    views
        .accept(
            View::seal(2, vec![drop(2, "u2", "text")]),
            &entries,
            None,
            &rules,
            cortexkit_compaction_view::rules::Floor::none(),
        )
        .unwrap();
    // A revert removed the second question before the next step.
    let reverted = &entries[..2];
    assert_eq!(
        views.at_step_boundary(
            reverted,
            None,
            &rules,
            cortexkit_compaction_view::rules::Floor::none()
        ),
        Some((2, ViewRefusal::UnknownMessage { mid: "u2".into() }))
    );
    assert_eq!(views.applied.as_ref().map(|view| view.version), Some(1));
    assert_eq!(views.pending, None);
}

/// The view library's own vectors for the compaction contract's rule PR6, which says a
/// view never removes the turn the request ends on, copied unchanged into
/// `final_turn_cases.json`. Each case's view goes through [`Views::accept`], as a
/// `session.apply_view` or a ride's answer does. A view the library plans is kept for the
/// next step boundary. A view it refuses gets the library's own refusal, in the wire
/// form the provider reads, and leaves the views as they were. The refusals are compared
/// as JSON, so this test also builds against a library without the rule and fails there.
#[test]
fn the_view_librarys_final_turn_vectors_are_what_accepting_a_view_answers() {
    let file: Value = serde_json::from_str(include_str!("final_turn_cases.json")).unwrap();
    let cases = file["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 7);
    let rules = rules(SignedParts::None);
    let mut refused = 0;
    for case in cases {
        let name = case["name"].as_str().unwrap();
        let input = &case["input"];
        let entries: Vec<Entry> = serde_json::from_value(input["entries"].clone()).unwrap();
        let edits: Vec<Edit> = serde_json::from_value(input["edits"].clone()).unwrap();
        let view = View::seal(1, edits);
        let mut views = Views::default();
        let answer = views.accept(
            view.clone(),
            &entries,
            None,
            &rules,
            cortexkit_compaction_view::rules::Floor::none(),
        );
        match case["output"].get("refused") {
            Some(refusal) => {
                let Err(Fit::Refused(got)) = answer else {
                    panic!("{name}: expected the refusal {refusal}, got {answer:?}");
                };
                assert_eq!(serde_json::to_value(&got).unwrap(), *refusal, "{name}");
                assert_eq!(
                    views,
                    Views::default(),
                    "{name}: a refused view changes nothing"
                );
                refused += 1;
            }
            None => {
                assert_eq!(answer, Ok(()), "{name}");
                assert_eq!(views.pending, Some(view), "{name}");
            }
        }
        // The copy still agrees with the library the module is built with.
        assert_eq!(
            cortexkit_compaction_view::vectors::call("plan", input.clone()),
            case["output"],
            "{name}"
        );
    }
    assert_eq!(refused, 4);
}

/// A pending view is checked against rule PR6 again at the step boundary. Here a revert
/// removed the answer that ended the transcript after the view was accepted, so the
/// view's drop of the second question would now leave the request ending on the model's
/// earlier reply. The view is dropped and reported as `final_turn_removed`, and the view
/// already applied stays.
#[test]
fn a_pending_view_that_would_remove_the_final_turn_after_a_revert_is_refused_at_the_boundary() {
    let entries = entries();
    let rules = rules(SignedParts::None);
    let mut views = Views::default();
    views
        .accept(
            View::seal(1, vec![]),
            &entries,
            None,
            &rules,
            cortexkit_compaction_view::rules::Floor::none(),
        )
        .unwrap();
    views.at_step_boundary(
        &entries,
        None,
        &rules,
        cortexkit_compaction_view::rules::Floor::none(),
    );
    views
        .accept(
            View::seal(2, vec![drop(2, "u2", "text")]),
            &entries,
            None,
            &rules,
            cortexkit_compaction_view::rules::Floor::none(),
        )
        .unwrap();
    let reverted = &entries[..3];
    let (version, refusal) = views
        .at_step_boundary(
            reverted,
            None,
            &rules,
            cortexkit_compaction_view::rules::Floor::none(),
        )
        .expect("the pending view is refused");
    assert_eq!(version, 2);
    assert_eq!(
        serde_json::to_value(&refusal).unwrap(),
        json!({"code": "rule", "rule": "final_turn_removed", "index": 0})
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
            cortexkit_compaction_view::rules::Floor::none(),
        )
        .unwrap();
    assert_eq!(
        views.at_step_boundary(
            window,
            Some(&base),
            &rules,
            cortexkit_compaction_view::rules::Floor::none()
        ),
        None
    );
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
            View::seal(
                2,
                vec![cut(2, &base.through), drop(2, &base.through, "text")]
            ),
            window,
            Some(&base),
            &rules,
            cortexkit_compaction_view::rules::Floor::none()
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
            cortexkit_compaction_view::rules::Floor::none(),
        )
        .unwrap();
    assert_eq!(
        views.at_step_boundary(
            window,
            Some(&base),
            &rules,
            cortexkit_compaction_view::rules::Floor::none()
        ),
        None
    );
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
        vec![cut(3, later), drop(3, &entries[0].mid, "text")],
    ));
    let after = &window[1..];
    assert_eq!(
        views.at_step_boundary(
            after,
            Some(&moved),
            &rules,
            cortexkit_compaction_view::rules::Floor::none()
        ),
        None
    );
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
            json!({"id": format!("u{n}"), "type": "user", "time": {"created": 2 * n + 1},
            "skills": [{"text": "question"}], "text": "more"}),
        );
        rows.push(
            json!({"id": format!("a{n}"), "type": "assistant", "time": {"created": 2 * n + 2},
            "content": [{"type": "text", "text": "answer"}]}),
        );
    }
    let moved = super::Moved {
        through: "a2".into(),
        checkpoint: 3,
    };
    let mut whole = opencode2::entries(&rows, 1, &Known::default()).unwrap();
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
    let mut window = opencode2::entries(&rows[6..], base.ordinal + 1, &Known::default()).unwrap();
    crate::neutral::number(base.checkpoint, &mut window);
    assert_eq!(window, whole[6..].to_vec());
    assert_eq!(
        super::checkpoint_through(&window, "a4", Some(&base), Some(&moved)),
        super::checkpoint_through(&whole, "a4", None, Some(&moved)),
        "a later cut's checkpoint is the same either way"
    );
}

/// After a switch the first view waits for the chat's first message, which can take days. The
/// provider can hand over the next view before that.
#[test]
fn a_view_handed_over_before_the_first_one_is_installed_follows_it() {
    let entries = entries();
    let rules = rules(SignedParts::None);
    let floor = cortexkit_compaction_view::rules::Floor::none();
    let cut = |version, through: &str| {
        let through = through.into();
        View::seal(version, vec![Edit::new(version, EditOp::Cut { through })])
    };
    let moved = Views::seeded_move(super::Moved {
        through: "a1".into(),
        checkpoint: 40,
    });
    for (next, refused) in [("a1", false), ("u1", true)] {
        let mut views = moved.clone();
        views
            .accept_unchecked_from(Some("magic-context"), cut(2, next))
            .unwrap();
        let first = || cut(1, "a1");
        // A first view that can't be installed leaves both as they were.
        let before = views.clone();
        views
            .install_moved(first(), 39, &entries, None, &rules, floor)
            .unwrap_err();
        assert_eq!(views, before);

        views
            .install_moved(first(), 42, &entries, None, &rules, floor)
            .unwrap();
        assert_eq!(views.applied, Some(first()));
        assert_eq!(views.pending, Some(cut(2, next)));
        let answer = views.at_step_boundary(&entries, None, &rules, floor);
        assert_eq!(answer.is_some(), refused, "{answer:?}");
        let version = if refused { 1 } else { 2 };
        assert_eq!(views.applied.as_ref().unwrap().version, version);
        assert_eq!(views.pending, None);
        views
            .install_moved(first(), 42, &entries, None, &rules, floor)
            .unwrap_err();
    }
}

#[test]
fn harness_move_seeded_view_checks_cut_and_checkpoint_before_installing() {
    let entries = entries();
    let rules = rules(SignedParts::None);
    let mut views = Views::seeded_move(super::Moved {
        through: "a1".into(),
        checkpoint: 40,
    });
    let cut = |through: &str| {
        View::seal(
            1,
            vec![Edit::new(
                1,
                EditOp::Cut {
                    through: through.into(),
                },
            )],
        )
    };
    let floor = cortexkit_compaction_view::rules::Floor::none();
    assert!(matches!(
        views.install_moved(cut("u1"), 40, &entries, None, &rules, floor),
        Err(super::InstallRefusal::Refused(
            ViewRefusal::CutBeforeMove { .. }
        ))
    ));
    assert!(matches!(
        views.install_moved(cut("a1"), 39, &entries, None, &rules, floor),
        Err(super::InstallRefusal::CheckpointBeforeMove {
            checkpoint: 39,
            floor: 40
        })
    ));
    assert!(views.applied.is_none());
    views
        .install_moved(cut("a1"), 42, &entries, None, &rules, floor)
        .unwrap();
    assert_eq!(views.moved.as_ref().unwrap().checkpoint, 42);
    assert_eq!(views.applied.as_ref().unwrap().version, 1);
    assert!(matches!(
        views.install_moved(cut("a1"), 42, &entries, None, &rules, floor),
        Err(super::InstallRefusal::HasView)
    ));
}

/// Rule MV7: a session moved here from another host takes only views that cut through
/// its move's own cut or a later entry. A view with no cut, or with a cut before the
/// move's, is refused as `cut_before_move`, whether handed over or
/// checked at the step boundary, and the view in force stays applied. Over a window after
/// the move's cut, an earlier cut is checked over the whole transcript. A session that
/// didn't move takes a view with no cut.
#[test]
fn a_moved_session_refuses_a_view_that_cuts_before_its_move_and_keeps_its_own() {
    let entries = entries();
    let rules = rules(SignedParts::None);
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
        .install_moved(
            View::seal(1, vec![cut(1, "a1")]),
            40,
            &entries,
            None,
            &rules,
            cortexkit_compaction_view::rules::Floor::none(),
        )
        .unwrap();
    let moved = views.moved.clone().unwrap();
    let in_force = views.clone();

    let no_cut = View::seal(2, vec![drop(2, "u2", "text")]);
    let earlier = View::seal(2, vec![cut(2, "u1")]);
    let refusal = ViewRefusal::CutBeforeMove {
        moved_through: "a1".into(),
    };
    assert_eq!(super::CUT_BEFORE_MOVE_REFUSAL(&moved), refusal);
    for view in [&no_cut, &earlier] {
        assert_eq!(
            views.accept(
                view.clone(),
                &entries,
                None,
                &rules,
                cortexkit_compaction_view::rules::Floor::none()
            ),
            Err(Fit::Refused(refusal.clone())),
            "{view:?}"
        );
        assert_eq!(views, in_force, "a refused view changed the views");
    }
    assert_eq!(
        views.accept_unchecked_from(Some("magic-context"), no_cut.clone()),
        Err(refusal.clone())
    );

    // A view whose cut couldn't be placed when it arrived is refused at the boundary.
    views
        .accept_unchecked_from(Some("magic-context"), earlier.clone())
        .unwrap();
    assert_eq!(
        views.at_step_boundary(
            &entries,
            None,
            &rules,
            cortexkit_compaction_view::rules::Floor::none()
        ),
        Some((2, refusal))
    );
    assert_eq!(views.applied, in_force.applied, "the view in force stays");
    assert_eq!(views.pending, None);

    // Over the window after the move's cut, an earlier cut is outside it.
    let base = super::WindowBase {
        through: "a1".into(),
        ordinal: entries[1].ordinal,
        checkpoint: 40,
    };
    assert_eq!(
        views.accept(
            earlier.clone(),
            &entries[2..],
            Some(&base),
            &rules,
            cortexkit_compaction_view::rules::Floor::none()
        ),
        Err(Fit::Outside("u1".into()))
    );

    // Through the move's cut, carried unchanged, then moved on to a later entry: both
    // apply.
    for (version, edit) in [(3, cut(1, "a1")), (4, cut(4, "u2"))] {
        views
            .accept(
                View::seal(version, vec![edit]),
                &entries,
                None,
                &rules,
                cortexkit_compaction_view::rules::Floor::none(),
            )
            .unwrap();
        assert_eq!(
            views.at_step_boundary(
                &entries,
                None,
                &rules,
                cortexkit_compaction_view::rules::Floor::none()
            ),
            None
        );
        assert_eq!(
            views.applied.as_ref().map(|view| view.version),
            Some(version)
        );
    }

    let mut unmoved = Views::default();
    unmoved
        .accept(
            no_cut.clone(),
            &entries,
            None,
            &rules,
            cortexkit_compaction_view::rules::Floor::none(),
        )
        .expect("a session that didn't move takes a view with no cut");
}

#[test]
fn render_epoch_two_survives_until_a_new_view_applies() {
    let entries = entries();
    let rules = rules(SignedParts::None);
    let first = View::seal(1, vec![drop(1, "u2", "text")]);
    let mut views: Views =
        serde_json::from_value(json!({"applied":first,"plan_version":4,"render_epoch":2})).unwrap();
    assert_eq!(views.applied_render_epoch(), 2);
    let next = View::seal(2, vec![drop(1, "u2", "text"), drop(2, "u1", "text")]);
    views
        .accept(
            next,
            &entries,
            None,
            &rules,
            cortexkit_compaction_view::rules::Floor::none(),
        )
        .unwrap();
    assert_eq!(views.applied_render_epoch(), 2);
    assert_eq!(
        views.at_step_boundary(
            &entries,
            None,
            &rules,
            cortexkit_compaction_view::rules::Floor::none()
        ),
        None
    );
    assert_eq!(views.applied_render_epoch(), super::RENDER_EPOCH);
    let read: Views = serde_json::from_value(serde_json::to_value(&views).unwrap()).unwrap();
    assert_eq!(read.applied_render_epoch(), super::RENDER_EPOCH);
}

#[test]
fn view_handover_uses_the_library_attachment_id_check() {
    let rows = vec![
        json!({"id":"a","type":"assistant","time":{"created":1},"content":[
            {"type":"tool","id":"call","name":"read","state":{"status":"completed","input":{},"content":[
                {"type":"text","text":"first"}, {"type":"image","mimeType":"image/png","data":"AA=="},
                {"type":"text","text":"last"}, {"type":"image","mimeType":"image/png","data":"BB=="}
            ]}}
        ]}),
    ];
    let entries = opencode2::entries(&rows, 1, &Known::default()).unwrap();
    let part = &entries[0].parts[0];
    for (ids, valid) in [
        (json!(["3"]), true),
        (json!(["2"]), false),
        (json!(["99"]), false),
        (json!(["3", "3"]), false),
    ] {
        let view = View::seal(
            1,
            vec![Edit::new(
                1,
                EditOp::Replace {
                    mid: "a".into(),
                    part: part.id.clone(),
                    field: "attachments".into(),
                    value: ids.clone(),
                    expect: part.digest.clone(),
                },
            )],
        );
        let mut views = std::sync::Arc::new(Views::default());
        let accepted = Views::accept_shared(
            &mut views,
            Some("provider"),
            view,
            &entries,
            None,
            &rules(SignedParts::None),
            cortexkit_compaction_view::rules::Floor::none(),
        );
        if valid {
            assert_eq!(accepted, Ok(()), "{ids}");
        } else {
            assert_eq!(
                accepted,
                Err(Fit::Refused(ViewRefusal::BadField {
                    mid: "a".into(),
                    part: part.id.clone(),
                    field: "attachments".into()
                })),
                "{ids}"
            );
        }
    }
}

/// A chat's replies up to one number lost every section sign when they were sent, and go out
/// like that for good. The ones after it keep their own.
#[test]
fn a_reply_keeps_its_section_signs_from_one_number_on() {
    use super::{numbered_reply, Lowering, RENDER_EPOCH};
    let shown = |tag, signs_above| {
        let lowering = Lowering {
            epoch: RENDER_EPOCH,
            signs_above,
        };
        numbered_reply(tag, "§4§ See § 433 BGB.", lowering)
    };
    assert_eq!(shown(5, None), "§5§ See  433 BGB.");
    assert_eq!(shown(5, Some(5)), "§5§ See  433 BGB.");
    assert_eq!(shown(6, Some(5)), "§6§ See § 433 BGB.");
}

/// What a model wrote after being shown §4§, and how it goes out numbered 5: by the rules
/// before `RENDER_EPOCH_OWN_BYTES`, then by those from it on.
#[test]
fn a_reply_with_its_own_number_keeps_the_models_white_space() {
    use super::{numbered_reply, RENDER_EPOCH_HOST_NOTES, RENDER_EPOCH_OWN_BYTES};
    let under = |epoch| super::Lowering {
        epoch,
        signs_above: None,
    };
    for (written, before, now) in [
        ("§5§", "§5§ ", "§5§"),
        ("§5§ ", "§5§ ", "§5§ "),
        ("§5§ Tides", "§5§ Tides", "§5§ Tides"),
        ("§5§ Tides\n", "§5§ Tides", "§5§ Tides\n"),
        ("§5§\n\nTides", "§5§ Tides", "§5§\n\nTides"),
        // Cleaning removes more than white space, or the number is another one.
        ("§5§ Tides §3§", "§5§ Tides", "§5§ Tides"),
        ("§5§ §5§ Tides", "§5§ Tides", "§5§ Tides"),
        ("§6§ Tides\n", "§5§ Tides", "§5§ Tides"),
        ("§55§ Tides", "§5§ Tides", "§5§ Tides"),
        ("Tides\n", "§5§ Tides", "§5§ Tides"),
        ("", "§5§ ", "§5§ "),
    ] {
        assert_eq!(
            numbered_reply(5, written, under(RENDER_EPOCH_HOST_NOTES)),
            before,
            "{written:?}"
        );
        assert_eq!(
            numbered_reply(5, written, under(RENDER_EPOCH_OWN_BYTES)),
            now,
            "{written:?}"
        );
    }
}
