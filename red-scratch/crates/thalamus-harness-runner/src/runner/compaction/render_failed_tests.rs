//! A host's report that it couldn't render the session's view, as its route answers it:
//! the fallback moves, the next step renders by it, and a report that can move nothing
//! more answers `retry: false`.

use cortexkit_compaction_view::render::PlanItem;
use serde_json::{json, Value};

use super::rig::{mid, surface, Rig, Shape};

/// A session whose applied view summarises and cuts its history, with the window the
/// cut gives it, and that view's version.
async fn viewed(shape: Shape) -> (Rig, u64) {
    let (system, tools) = surface();
    let mut rig = Rig::new(shape, shape.turns(0, 12, 1, 1_000)).await;
    rig.index_with_host_digests(&[]);
    rig.set_up(&system, &tools).await;
    rig.hand_over(6).await;
    let step = rig.step(&system, &tools).await;
    assert!(
        rig.stored().views.base.is_some(),
        "the view's cut gives a window"
    );
    (rig, step.view_version.expect("the view applies"))
}

fn entry_mids(items: &[PlanItem]) -> Vec<&str> {
    items
        .iter()
        .filter_map(|item| match item {
            PlanItem::Entry { mid, .. } => Some(mid.as_str()),
            PlanItem::Insert { .. } => None,
        })
        .collect()
}

/// The view inserts and cuts, which are never skipped: a failure renders no view at once.
/// The next step renders the whole history, with no summary, under the same view version,
/// and a second report moves nothing.
async fn a_failed_render_renders_the_next_step_with_no_view(shape: Shape) -> Vec<Value> {
    let (mut rig, version) = viewed(shape).await;
    let (system, tools) = surface();
    let before = rig.step(&system, &tools).await;
    assert!(before
        .plan
        .items
        .iter()
        .any(|item| matches!(item, PlanItem::Insert { .. })));
    assert!(!entry_mids(&before.plan.items).contains(&mid(0).as_str()));

    let request = json!({"view_version": version, "edit": {"mid": mid(20)}});
    let answer = rig
        .runner
        .render_failed_answer(&rig.key, &request)
        .await
        .unwrap();
    assert_eq!(answer, json!({"accepted": true, "retry": true}));
    assert!(
        rig.stored().views.base.is_none(),
        "the window went with the view"
    );

    let after = rig.step(&system, &tools).await;
    assert_eq!(
        after.view_version,
        Some(version),
        "the version stays applied"
    );
    assert!(after
        .plan
        .items
        .iter()
        .all(|item| matches!(item, PlanItem::Entry { .. })));
    assert_eq!(
        entry_mids(&after.plan.items).first(),
        Some(&mid(0).as_str())
    );

    let again = json!({"view_version": version});
    let repeated = rig
        .runner
        .render_failed_answer(&rig.key, &again)
        .await
        .unwrap();
    assert_eq!(repeated, json!({"accepted": true, "retry": false}));
    let stale = json!({"view_version": version - 1, "edit": {"mid": mid(20), "part": "0"}});
    assert_eq!(
        rig.runner
            .render_failed_answer(&rig.key, &stale)
            .await
            .unwrap(),
        json!({"accepted": true, "retry": false}),
        "a report about a version no longer applied changes nothing"
    );
    vec![
        json!({"request": request, "answer": answer}),
        json!({"request": again, "answer": repeated}),
    ]
}

#[tokio::test]
async fn opencode2_a_failed_render_renders_the_next_step_with_no_view() {
    let answers = a_failed_render_renders_the_next_step_with_no_view(Shape::Opencode2).await;
    // The answers of the hosts' route, for Magic Context and the hosts' own tests.
    let path = std::path::Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../thalamus-harness-module"
    ))
    .join("test-vectors/render-failed-v1/route-answers.json");
    let text = format!("{}\n", serde_json::to_string_pretty(&answers).unwrap());
    if std::env::var_os("THALAMUS_WRITE_RENDER_FAILED_SAMPLES").is_some() {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, &text).unwrap();
    } else {
        assert_eq!(std::fs::read_to_string(&path).unwrap(), text);
    }
}

#[tokio::test]
async fn pi_a_failed_render_renders_the_next_step_with_no_view() {
    a_failed_render_renders_the_next_step_with_no_view(Shape::Pi).await;
}

/// A body that isn't one of the report's shapes is refused before anything moves.
#[test]
fn a_malformed_report_is_refused() {
    for body in [
        json!({}),
        json!({"view_version": "7"}),
        json!({"view_version": 7, "edit": "m"}),
        json!({"view_version": 7, "edit": {"part": "p"}}),
        json!({"view_version": 7, "edit": {"mid": ""}}),
        json!({"view_version": 7, "edit": {"mid": "m", "part": 3}}),
    ] {
        assert_eq!(
            super::render_failed_report(&body),
            Err("invalid_request"),
            "{body}"
        );
    }
    let (version, at) = super::render_failed_report(
        &json!({"view_version": 7, "edit": {"mid": "m", "field": "f"}}),
    )
    .unwrap();
    assert_eq!(version, 7);
    assert_eq!(
        (at.mid.as_deref(), at.part, at.field),
        (Some("m"), None, None),
        "a field without its part narrows nothing"
    );
}
