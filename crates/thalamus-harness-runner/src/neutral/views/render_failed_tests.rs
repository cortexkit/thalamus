//! A view a host couldn't render (compaction contract W6.6a): the fallback recorded beside
//! the applied view moves one way only (none, a skip of one part's replaces, no view),
//! every plan of that version renders by it, and each move owes the provider one report
//! in the shape of what is served from then on.

use crate::neutral::reply_text::PLAN_VERSION;
use cortexkit_compaction_view::rules::Floor;
use cortexkit_role_compaction::read::Entry;
use cortexkit_role_compaction::rules::{EditCost, ProviderRules, SignedParts};
use cortexkit_role_compaction::view::{Edit, EditOp, View, ViewRefusal};
use serde_json::json;

use super::{FailedAt, RenderFallback, Views, WindowBase};
use crate::neutral::plan::host_plan;
use crate::neutral::{number, opencode2, Known};

fn rules() -> ProviderRules {
    ProviderRules::new(SignedParts::None, EditCost::Suffix)
}

/// A question, a reply that read a file (tool part `1` of `a1`), thanks and an answer.
/// `question` is the first question's text.
fn entries_asking(question: &str) -> Vec<Entry> {
    let messages = vec![
        json!({"id": "u1", "type": "user", "time": {"created": 1}, "text": question}),
        json!({"id": "a1", "type": "assistant", "time": {"created": 2},
               "content": [
                   {"type": "text", "text": "reading"},
                   {"type": "tool", "id": "call-1", "name": "read", "state": {
                       "status": "completed", "input": {"path": "a"},
                       "content": [{"type": "text", "text": "file body"}]}}]}),
        json!({"id": "u2", "type": "user", "time": {"created": 3}, "text": "thanks"}),
        json!({"id": "a2", "type": "assistant", "time": {"created": 4},
               "content": [{"type": "text", "text": "done"}]}),
    ];
    let mut entries = opencode2::entries(&messages, 1, &Known::default()).unwrap();
    number(0, &mut entries);
    entries
}

fn entries() -> Vec<Entry> {
    entries_asking("read the file")
}

fn replace(entries: &[Entry], mid: &str, part: &str, field: &str, value: &str) -> Edit {
    let expect = entries
        .iter()
        .find(|entry| entry.mid == mid)
        .and_then(|entry| entry.parts.iter().find(|p| p.id == part))
        .unwrap()
        .digest
        .clone();
    Edit::new(
        7,
        EditOp::Replace {
            mid: mid.into(),
            part: part.into(),
            field: field.into(),
            value: json!(value),
            expect,
        },
    )
}

/// The question replaced, and the read's output and its `path` argument replaced: two
/// replaces of one part.
fn edits(entries: &[Entry]) -> Vec<Edit> {
    vec![
        replace(entries, "a1", "1", "output", "[file read]"),
        replace(entries, "u1", "text", "text", "a question"),
        replace(entries, "a1", "1", "input.path", "[path]"),
    ]
}

/// View 7 applied over [`entries`].
fn applied() -> Views {
    let entries = entries();
    Views {
        applied: Some(View::seal(7, edits(&entries))),
        plan_version: Some(PLAN_VERSION),
        ..Default::default()
    }
}

fn at(mid: Option<&str>, part: Option<&str>, field: Option<&str>) -> FailedAt {
    FailedAt {
        mid: mid.map(str::to_owned),
        part: part.map(str::to_owned),
        field: field.map(str::to_owned),
    }
}

fn failed(views: &mut Views, version: u64, at: &FailedAt) -> Option<super::FallbackMove> {
    views.render_failed(version, at, &entries(), None, &rules(), Floor::none())
}

fn plan_of(view: Option<&View>) -> crate::neutral::plan::HostPlan {
    host_plan(&entries(), view, PLAN_VERSION, None, &rules(), None).unwrap()
}

#[test]
fn a_failed_replace_skips_every_replace_of_its_part_and_reports_the_part() {
    let mut views = applied();
    let moved = failed(
        &mut views,
        7,
        &at(Some("a1"), Some("1"), Some("attachments")),
    )
    .expect("the fallback moves");
    let skip = RenderFallback::Skip {
        version: 7,
        mid: "a1".into(),
        part: "1".into(),
    };
    assert_eq!(moved.fallback, skip);
    assert_eq!(
        moved.report,
        ViewRefusal::render_failed_edit("a1", "1", Some("attachments".into())),
        "the report names the part served without its replaces, and the field the host gave"
    );
    assert_eq!(views.fallback(), Some(&skip));
    // The view itself is kept as handed over: its version, checksum and edits.
    assert_eq!(views.applied, applied().applied);
    assert!(views.rendered().is_some(), "a skip still renders the view");
}

/// The plan of a view skipping a part is the plan of the same view with that part's
/// replaces taken out by hand, both its `output` and its `input.path`, and not the plan of
/// the whole view.
#[test]
fn a_skip_plans_as_the_view_without_that_parts_replaces() {
    let mut views = applied();
    failed(&mut views, 7, &at(Some("a1"), Some("1"), Some("output"))).unwrap();
    let served = views.served().expect("a skip serves the view");
    let entries = entries();
    let by_hand = View::seal(
        7,
        vec![replace(&entries, "u1", "text", "text", "a question")],
    );
    assert_eq!(plan_of(Some(&served)), plan_of(Some(&by_hand)));
    assert_ne!(
        plan_of(Some(&served)),
        plan_of(views.applied.as_ref()),
        "the skip changes the plan"
    );
    assert_eq!(served.version, 7);
}

#[test]
fn a_failure_under_a_skip_moves_to_no_view_and_reports_again_without_a_part() {
    let mut views = applied();
    failed(&mut views, 7, &at(Some("a1"), Some("1"), None)).unwrap();
    // Another part of the same version fails: no second skip, no view at all.
    let moved = failed(&mut views, 7, &at(Some("u1"), Some("text"), Some("text")))
        .expect("the fallback moves again");
    assert_eq!(moved.fallback, RenderFallback::NoView { version: 7 });
    assert_eq!(
        moved.report,
        ViewRefusal::render_failed_message("u1"),
        "no view is served, so the report names the message alone"
    );
    assert!(views.served().is_none());
    assert!(views.rendered().is_none());
    // No view is final for the version: nothing moves, nothing more is owed.
    assert_eq!(
        failed(&mut views, 7, &at(Some("a1"), Some("1"), None)),
        None
    );
    assert_eq!(failed(&mut views, 7, &FailedAt::default()), None);
    assert_eq!(
        views.fallback(),
        Some(&RenderFallback::NoView { version: 7 })
    );
}

/// A first failure naming a part the view doesn't replace, a message alone, or nothing
/// renders no view at once, and its one report never names a part.
#[test]
fn a_failure_naming_no_replaced_part_renders_no_view_at_once() {
    for (location, report) in [
        // The view replaces nothing of `u2`'s text.
        (
            at(Some("u2"), Some("text"), Some("text")),
            ViewRefusal::render_failed_message("u2"),
        ),
        (
            at(Some("a1"), None, None),
            ViewRefusal::render_failed_message("a1"),
        ),
        (FailedAt::default(), ViewRefusal::render_failed()),
    ] {
        let mut views = applied();
        let moved = failed(&mut views, 7, &location).expect("the fallback moves");
        assert_eq!(moved.fallback, RenderFallback::NoView { version: 7 });
        assert_eq!(moved.report, report, "{location:?}");
        assert!(views.served().is_none());
    }
}

/// The view without the failing part's replaces must still apply to the history and keep
/// the session's rules: here the question changed since the view was built, so the
/// question's own replace no longer applies, and the version renders no view.
#[test]
fn a_skip_that_no_longer_applies_renders_no_view() {
    let mut views = applied();
    let changed = entries_asking("a different question");
    let moved = views
        .render_failed(
            7,
            &at(Some("a1"), Some("1"), Some("output")),
            &changed,
            None,
            &rules(),
            Floor::none(),
        )
        .expect("the fallback moves");
    assert_eq!(moved.fallback, RenderFallback::NoView { version: 7 });
    assert_eq!(moved.report, ViewRefusal::render_failed_message("a1"));
}

#[test]
fn a_report_about_a_version_no_longer_applied_changes_nothing() {
    let mut views = applied();
    assert_eq!(
        failed(&mut views, 6, &at(Some("a1"), Some("1"), None)),
        None
    );
    assert_eq!(views, applied());
    let mut none = Views::default();
    assert_eq!(failed(&mut none, 7, &FailedAt::default()), None);
}

/// A newer view applying at a step boundary renders whole, and a record left naming an
/// older version holds nothing for the newer one.
#[test]
fn a_new_applied_version_starts_with_no_fallback() {
    let mut views = applied();
    failed(&mut views, 7, &at(Some("a1"), Some("1"), None)).unwrap();
    let entries = entries();
    let newer = View::seal(8, edits(&entries));
    views
        .accept(newer.clone(), &entries, None, &rules(), Floor::none())
        .unwrap();
    assert_eq!(
        views.at_step_boundary(&entries, None, &rules(), Floor::none()),
        None
    );
    assert_eq!(views.applied.as_ref().map(|view| view.version), Some(8));
    assert_eq!(views.render_fallback, None);
    assert_eq!(views.served().as_deref(), Some(&newer));

    // A record a build that didn't clear it left beside a newer view.
    views.render_fallback = Some(RenderFallback::NoView { version: 7 });
    assert_eq!(views.fallback(), None);
    assert_eq!(views.served().as_deref(), Some(&newer));
}

/// Moving to no view drops the window the view's cut gave the session, as a dropped view
/// does: reads start after that cut, and the next step renders the whole history.
#[test]
fn no_view_drops_the_window() {
    let mut views = applied();
    views.base = Some(WindowBase {
        through: "u1".into(),
        ordinal: 1,
        checkpoint: 1,
    });
    failed(&mut views, 7, &FailedAt::default()).unwrap();
    assert_eq!(views.base, None);
    assert_eq!(views.anchor.as_deref(), Some("u1"));
    views.rebase(&entries(), None);
    assert_eq!(views.base, None, "a view rendering nothing gives no window");
}

/// The record is stored in the views' row as a member a build that doesn't know it
/// ignores (the views carry no `deny_unknown_fields`): a skip and no view, as stored.
#[test]
fn the_fallback_is_stored_as_an_optional_member_of_the_views() {
    let mut views = applied();
    failed(&mut views, 7, &at(Some("a1"), Some("1"), None)).unwrap();
    let stored = serde_json::to_value(&views).unwrap();
    assert_eq!(
        stored["render_fallback"],
        json!({"served": "skip", "version": 7, "mid": "a1", "part": "1"})
    );
    let read: Views = serde_json::from_value(stored).unwrap();
    assert_eq!(read, views);
    failed(&mut views, 7, &FailedAt::default()).unwrap();
    assert_eq!(
        serde_json::to_value(&views).unwrap()["render_fallback"],
        json!({"served": "no_view", "version": 7})
    );
    // Views without the member store exactly what they stored before.
    assert!(serde_json::to_value(applied())
        .unwrap()
        .get("render_fallback")
        .is_none());
}

/// Views as the runner stores them after a skip, recorded in
/// `test-vectors/render-failed-v1/stored-views-skip.json` for a build that predates the
/// record to read (`THALAMUS_WRITE_RENDER_FAILED_SAMPLES=1` writes it).
#[test]
fn the_recorded_stored_views_are_what_the_runner_stores() {
    let mut views = applied();
    // The published record describes an applied version 4 view, which still replays
    // using the rules it was first served with.
    views.plan_version = Some(4);
    failed(&mut views, 7, &at(Some("a1"), Some("1"), None)).unwrap();
    let path = std::path::Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../thalamus-harness-module"
    ))
    .join("test-vectors/render-failed-v1/stored-views-skip.json");
    let text = format!("{}\n", serde_json::to_string_pretty(&views).unwrap());
    if std::env::var_os("THALAMUS_WRITE_RENDER_FAILED_SAMPLES").is_some() {
        std::fs::write(&path, &text).unwrap();
    } else {
        assert_eq!(std::fs::read_to_string(&path).unwrap(), text);
    }
    let read: Views = serde_json::from_str(&text).unwrap();
    assert_eq!(read, views);
}
