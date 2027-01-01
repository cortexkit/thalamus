//! An undo can leave the provider's view starting before the runner's kept window.
//! The earlier cut reopens only its suffix, keeping whole-read numbering and render
//! bytes. A view that keeps an edit of an entry at or before its own cut is dropped and
//! refused `edit_before_cut`: the runner never reads history before the window to check
//! it.

use std::sync::Arc;
use std::time::Duration;

use cortexkit_role_compaction::rules::{EditCost, ProviderRules, SignedParts};
use cortexkit_role_compaction::view::{Edit, EditOp, View};

use super::number_reads_tests::{entries, mids, params, same_bytes, whole};
use super::rig::{mid, surface, Rig, Shape};
use crate::logging::tests::Lines;

fn cut(through: usize) -> View {
    View::seal(
        2,
        vec![Edit::new(
            2,
            EditOp::Cut {
                through: mid(through),
            },
        )],
    )
}

async fn undone(shape: Shape, earlier: bool) -> Rig {
    let (system, tools) = surface();
    let mut rig = Rig::new(shape, shape.turns(0, 12, 1, 1_000)).await;
    rig.index_with_host_digests(&[]);
    rig.set_up(&system, &tools).await;
    rig.hand_over(6).await;
    rig.step(&system, &tools).await;
    let mut stored = rig.stored();
    let views = Arc::make_mut(&mut stored.views);
    if earlier {
        // The host undid the newer cut; the provider restored an earlier cut, but
        // the runner still holds the window from its newest marker.
        rig.host.rows.lock().unwrap().truncate(18);
        views.applied = Some(cut(4));
        views.pending = None;
    } else {
        let through = views.base.as_ref().unwrap().through.clone();
        views.applied = Some(View::seal(
            2,
            vec![
                Edit::new(2, EditOp::Cut { through }),
                Edit::new(
                    2,
                    EditOp::Drop {
                        mid: mid(1),
                        part: None,
                    },
                ),
            ],
        ));
    }
    rig.compaction()
        .sessions
        .store_for_test()
        .put(&rig.key, &stored)
        .unwrap();
    rig.restart();
    rig
}

async fn equal_to_whole(shape: Shape) {
    let rig = undone(shape, true).await;
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    let all = entries(&rig).await;
    let stored = rig.stored();
    let view = stored.views.applied.as_ref().unwrap();
    let rules = ProviderRules::new(SignedParts::None, EditCost::Suffix);
    let expected = crate::neutral::plan::host_plan(
        &all,
        Some(view),
        stored.views.applied_plan_version(),
        None,
        &rules,
        None,
    )
    .unwrap();
    let selected = params(mids(&[&mid(rig.next() - 1)]), true);
    let expected_answer = whole(&rig, &selected).await;
    let before = rig.host.reads();
    let read = rig
        .runner
        .compaction_read(&rig.key, &session, super::Read::Window(None))
        .await
        .unwrap();
    let cost = rig.host.reads();
    assert_eq!(
        cost.0 - before.0,
        0,
        "a view listed the session from its start"
    );
    assert_eq!(
        cost.1 - before.1,
        13,
        "only the suffix after row 4 is listed"
    );
    assert_eq!(cost.2 - before.2, 1, "only the earlier cut is read by id");
    assert_eq!(read.entries, all[5..]);
    let actual = crate::neutral::plan::host_plan(
        &read.entries,
        Some(view),
        stored.views.applied_plan_version(),
        read.window.as_ref(),
        &rules,
        None,
    )
    .unwrap();
    assert_eq!(
        serde_json::to_vec(&actual).unwrap(),
        serde_json::to_vec(&expected).unwrap()
    );
    let answer = rig
        .runner
        .compaction_serve(&rig.provider, "session.entries", selected)
        .await
        .unwrap();
    same_bytes(
        "outside-window view provider answer",
        &answer,
        &expected_answer,
    );
    assert_eq!(
        rig.host.reads().0,
        before.0,
        "a read listed the session from its start"
    );
}

#[tokio::test]
async fn opencode2_undo_view_reopens_only_its_earlier_cut_window() {
    equal_to_whole(Shape::Opencode2).await;
}
#[tokio::test]
async fn pi_undo_view_reopens_only_its_earlier_cut_window() {
    equal_to_whole(Shape::Pi).await;
}
#[tokio::test]
async fn claude_code_undo_view_reopens_only_its_earlier_cut_window() {
    equal_to_whole(Shape::ClaudeCode).await;
}

/// An applied view that drops an entry before its own cut is dropped, refused
/// `edit_before_cut` naming that edit and entry, and the read answers from its window,
/// which reads keep starting at, without listing the session from its start.
async fn pre_cut_edit_is_refused(shape: Shape) {
    let rig = undone(shape, false).await;
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    let base = rig.stored().views.base.clone().unwrap();
    let before = rig.host.reads();
    let (lines, _guard) =
        Lines::of(&["refused a compaction view; the provider's next notice says why"]);
    let read = rig
        .runner
        .compaction_read(&rig.key, &session, super::Read::Window(None))
        .await
        .unwrap();
    assert_eq!(
        rig.host.reads().0 - before.0,
        0,
        "a read listed the session from its start"
    );
    assert_eq!(read.window.as_ref(), Some(&base));
    let stored = rig.stored();
    assert!(stored.views.applied.is_none());
    assert_eq!(stored.views.anchor.as_deref(), Some(base.through.as_str()));
    let logs = lines.taken();
    assert_eq!(logs.len(), 1, "{logs:?}");
    assert_eq!(
        logs[0].fields["refusal"],
        format!(
            "{:?}",
            crate::neutral::views::edit_before_cut_refusal(1, &mid(1))
        )
    );
}

#[tokio::test]
async fn opencode2_pre_cut_edit_is_refused_without_a_whole_read() {
    pre_cut_edit_is_refused(Shape::Opencode2).await;
}
#[tokio::test]
async fn pi_pre_cut_edit_is_refused_without_a_whole_read() {
    pre_cut_edit_is_refused(Shape::Pi).await;
}
#[tokio::test]
async fn claude_code_pre_cut_edit_is_refused_without_a_whole_read() {
    pre_cut_edit_is_refused(Shape::ClaudeCode).await;
}

#[tokio::test]
async fn a_view_cut_missing_from_the_index_refuses_without_a_whole_read() {
    let mut rig = undone(Shape::Opencode2, true).await;
    let mut stored = rig.stored();
    Arc::make_mut(&mut stored.views).applied = Some(cut(999));
    rig.compaction()
        .sessions
        .store_for_test()
        .put(&rig.key, &stored)
        .unwrap();
    rig.restart();
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    let before = rig.host.reads();
    let (lines, _guard) =
        Lines::of(&["a read before the window was refused without reading the whole transcript"]);
    let refusal = rig
        .runner
        .compaction_entries(&rig.key, &session)
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "transient");
    assert_eq!(refusal.detail.unwrap()["cause"], "index_mismatch");
    assert_eq!(rig.host.reads(), before);
    let logs = lines.taken();
    assert_eq!(logs.len(), 1, "one refusal: {logs:?}");
}

#[tokio::test]
async fn an_earlier_view_cut_waits_for_its_stored_numbers_then_refuses() {
    let rig = undone(Shape::Pi, true).await;
    rig.runner.number_fills().gate.allow(Some(0));
    *rig.runner.number_fills().wait.lock().unwrap() = Some(Duration::from_millis(30));
    rig.runner
        .store
        .write(&rig.key, |tx| tx.refill_numbers_through(5))
        .unwrap();
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    let before = rig.host.reads();
    let refusal = rig
        .runner
        .compaction_entries(&rig.key, &session)
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "transient");
    assert_eq!(refusal.detail.unwrap()["cause"], "index_filling");
    assert_eq!(rig.host.reads().0, before.0);
}

#[tokio::test]
async fn an_earlier_view_cut_with_changed_host_bytes_refuses_without_a_whole_read() {
    let rig = undone(Shape::Opencode2, true).await;
    rig.host.rows.lock().unwrap()[4]["text"] = serde_json::json!("changed after intake");
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    let before = rig.host.reads();
    let refusal = rig
        .runner
        .compaction_entries(&rig.key, &session)
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "transient");
    assert_eq!(refusal.detail.unwrap()["cause"], "index_mismatch");
    assert_eq!(rig.host.reads().0, before.0);
}

#[tokio::test]
async fn an_earlier_view_cut_with_wrong_stored_numbers_refuses_without_a_whole_read() {
    let rig = undone(Shape::Opencode2, true).await;
    rig.runner.number_fills().gate.allow(Some(0));
    *rig.runner.number_fills().wait.lock().unwrap() = Some(Duration::from_millis(30));
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    rig.runner
        .store
        .write(&rig.key, |tx| {
            tx.seed_message_numbers(&session.lineage, &[(mid(4), Some((1, 999)))], true)
        })
        .unwrap();
    let before = rig.host.reads();
    let refusal = rig
        .runner
        .compaction_entries(&rig.key, &session)
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "transient");
    assert_eq!(refusal.detail.unwrap()["cause"], "index_filling");
    assert_eq!(rig.host.reads().0, before.0);
}

#[tokio::test]
async fn a_pending_undo_view_reopens_its_earlier_cut_for_the_next_model_request() {
    let rig = undone(Shape::Pi, true).await;
    let all = entries(&rig).await;
    let mut stored = rig.stored();
    let views = Arc::make_mut(&mut stored.views);
    views.pending = views.applied.take();
    let expected = crate::neutral::plan::host_plan(
        &all,
        views.pending.as_ref(),
        crate::neutral::reply_text::PLAN_VERSION,
        None,
        &ProviderRules::new(SignedParts::None, EditCost::Suffix),
        None,
    )
    .unwrap();
    rig.compaction()
        .sessions
        .store_for_test()
        .put(&rig.key, &stored)
        .unwrap();
    let (system, tools) = surface();
    let mut rig = rig;
    let step = rig.step(&system, &tools).await;
    assert_eq!(
        serde_json::to_vec(&step.plan).unwrap(),
        serde_json::to_vec(&expected).unwrap()
    );
}

/// A chat that changed its program, or was imported, has no measured request here yet. Its first
/// one still holds what the view keeps, and a spending limit has to hear of that.
#[tokio::test]
async fn a_history_that_no_provider_measured_here_counts_as_its_request_will_hold_it() {
    let (system, tools) = surface();
    let mut rig = Rig::new(Shape::Opencode2, Shape::Opencode2.turns(0, 12, 1, 1_000)).await;
    rig.index_with_host_digests(&[]);
    let size = async |rig: &Rig, run| {
        let of = (run, "send");
        let size = rig.runner.request_size(&rig.key, of, "anthropic", "model");
        size.await.unwrap().tokens
    };
    let whole = size(&rig, "first").await;
    let words: usize = rig
        .host
        .rows
        .lock()
        .unwrap()
        .iter()
        .map(|row| row.to_string().len())
        .sum();
    let words = u64::try_from(words / 4).unwrap();
    assert!(
        (words / 2..words * 3 / 2).contains(&whole),
        "{whole} of {words}"
    );
    // It is read once for each run.
    let reads = rig.host.reads();
    assert_eq!(size(&rig, "first").await, whole);
    assert_eq!(rig.host.reads(), reads);

    rig.set_up(&system, &tools).await;
    rig.hand_over(6).await;
    rig.step(&system, &tools).await;
    let cut = size(&rig, "second").await;
    assert!(cut < whole * 2 / 3, "{cut} of {whole}");
}
