//! A refused compaction marker is read by id before the runner asks again.
use std::sync::atomic::Ordering;
use std::sync::Arc;

use super::rig::{surface, Rig, Shape};
use crate::logging::tests::Lines;

/// A managed OpenCode-shaped session with an applied view whose cut needs a marker.
/// Applying the pending view directly keeps the step from racing the ask under test.
async fn cut_rig() -> Rig {
    let shape = Shape::Opencode2;
    let (system, tools) = surface();
    let mut rig = Rig::new(shape, shape.turns(0, 12, 1, 1_000)).await;
    rig.index_with_host_digests(&[]);
    rig.set_up(&system, &tools).await;
    rig.hand_over(6).await;
    let mut stored = rig.stored();
    let views = Arc::make_mut(&mut stored.views);
    views.applied = views.pending.take();
    assert!(views.applied.is_some(), "the provider handed over no view");
    rig.compaction()
        .sessions
        .store_for_test()
        .put(&rig.key, &stored)
        .unwrap();
    rig
}

async fn notice_pass(rig: &Rig) {
    rig.runner
        .compaction_notice_pass(&rig.key, true)
        .await
        .unwrap();
}

#[tokio::test]
async fn a_refused_failed_marker_is_read_by_id_and_asked_again_under_a_new_id() {
    let rig = cut_rig().await;
    rig.host.accepts_markers.store(true, Ordering::Relaxed);
    rig.host
        .marker_refusals
        .lock()
        .unwrap()
        .insert("marker-1".into(), true);

    notice_pass(&rig).await;

    assert_eq!(
        *rig.host.marker_asks.lock().unwrap(),
        ["marker-1", "marker-2"],
        "the pass did not replace the refused failed id and ask again at once"
    );
    assert_eq!(
        *rig.host.marker_failure_checks.lock().unwrap(),
        ["marker-1"]
    );
    assert_eq!(
        rig.stored()
            .views
            .marker
            .as_ref()
            .map(|marker| marker.id.as_str()),
        Some("marker-2")
    );
}

#[tokio::test]
async fn an_other_marker_refusal_logs_and_waits_for_the_normal_retry() {
    let rig = cut_rig().await;
    rig.host.accepts_markers.store(true, Ordering::Relaxed);
    rig.host
        .marker_refusals
        .lock()
        .unwrap()
        .insert("marker-1".into(), false);
    let (logs, _capture) =
        Lines::of(&["the host didn't take a compaction marker; asked again later"]);

    notice_pass(&rig).await;

    assert_eq!(*rig.host.marker_asks.lock().unwrap(), ["marker-1"]);
    assert_eq!(
        *rig.host.marker_failure_checks.lock().unwrap(),
        ["marker-1"],
        "the runner should distinguish this refusal from a failed marker"
    );
    let logged = logs.taken();
    assert_eq!(logged.len(), 1, "{logged:?}");
    assert_eq!(logged[0].target, "runner");
    assert!(logged[0].fields["error"].contains("another reason"));
    assert_eq!(
        rig.stored()
            .views
            .marker
            .as_ref()
            .map(|marker| marker.id.as_str()),
        Some("marker-1"),
        "an ordinary refusal must not renew the id"
    );

    rig.advance(10 * 60_000 - 1);
    notice_pass(&rig).await;
    assert_eq!(
        *rig.host.marker_asks.lock().unwrap(),
        ["marker-1"],
        "the ordinary retry came early"
    );
    rig.advance(1);
    notice_pass(&rig).await;
    assert_eq!(
        *rig.host.marker_asks.lock().unwrap(),
        ["marker-1", "marker-1"],
        "the normal retry did not reuse the same id"
    );
}

#[tokio::test]
async fn a_successful_marker_ask_does_not_read_the_marker_by_id() {
    let rig = cut_rig().await;
    rig.host.accepts_markers.store(true, Ordering::Relaxed);

    notice_pass(&rig).await;

    assert_eq!(*rig.host.marker_asks.lock().unwrap(), ["marker-1"]);
    assert!(
        rig.host.marker_failure_checks.lock().unwrap().is_empty(),
        "a successful ask caused a by-id failed-marker read"
    );
}
