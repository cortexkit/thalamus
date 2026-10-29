//! What compaction reads from the stored transcript, counted at the entry store's
//! body-row extraction. Observation still compares the host's whole history on every
//! call, so each test first measures one observation that finds nothing new and
//! counts only what a compaction operation reads beyond it. Every test asserts the
//! operation's real result before its counters.
use super::super::store::entries::{
    take_visited, take_visits, EntryInput, SourceCheckpoint, Visits,
};
use super::compaction_tests::{hosted, Hosted};
use super::*;
use crate::bridge::shim::Edit as ShimEdit;
use crate::compaction::{
    contract::{
        lineage::MessageRef,
        view::{CompactionView, PartEdit, ViewRange},
    },
    service::StepOutcome,
};

const COUNT: usize = 2_000;

/// Store real-shaped assistant entries up to `count`, with the same rows on the host.
/// Sizes repeat 60 × 512 B, 30 × 4 KiB, 9 × 32 KiB and 1 × 600 KB per hundred.
fn seed(f: &Fixture, count: usize) {
    let key = owner().session_ref().unwrap();
    let session = f.runner.session(&key).unwrap().unwrap();
    f.runner
        .store
        .write(&key, |tx| {
            let start = tx.entry_catalog(&session.lineage)?.entry_count as usize;
            let mut rows = Vec::with_capacity(100);
            for ordinal in start..count {
                let mid = format!("seed-{ordinal}");
                let text = "x".repeat(match ordinal % 100 {
                    0..=59 => 512,
                    60..=89 => 4096,
                    90..=98 => 32768,
                    _ => 600_000,
                });
                let raw = json!({"info":{"id":mid,"role":"assistant","time":{"created":ordinal,"completed":ordinal},"finish":"stop","providerID":"anthropic","modelID":"claude-opus-5","tokens":{"input":ordinal % 7,"output":1,"reasoning":0,"cache":{"read":0,"write":0}}},"parts":[{"id":format!("part-{ordinal}"),"type":"text","text":text}]}).to_string();
                rows.push((ordinal, mid, raw));
                if rows.len() < 100 && ordinal + 1 < count { continue; }
                let inputs: Vec<_> = rows.iter().map(|(ordinal, mid, raw)| EntryInput {
                        mid,
                        raw,
                        written_at: *ordinal as u64,
                        role: "assistant",
                        parent_mid: None,
                        origin: "host",
                        host_semantic_digest: "seed",
                        entry_digest: "seed",
                        run_id: None,
                        delivered_as: None,
                        anchor_mid: None,
                        tag_rendered: false,
                    }).collect();
                tx.append_entries(
                    &session.lineage,
                    &inputs,
                    SourceCheckpoint::default(),
                )?;
                for (_, _, raw) in &rows { f.host.push_raw(raw); }
                rows.clear();
            }
            assert_eq!(tx.entry_catalog(&session.lineage)?.entry_count as usize, count);
            Ok(())
        })
        .unwrap();
}

/// A seeded session whose compaction has caught up: every entry tagged and announced.
async fn seeded(count: usize) -> Hosted {
    let h = hosted();
    h.admit().await;
    h.read().await;
    seed(&h.f, count);
    h.f.observe(&h.session_ref()).await;
    h.compaction()
        .limits(&h.session_ref(), Some(1_000_000_000), Some(4096));
    h
}

/// One observation that finds nothing new: what every step pays before compaction.
async fn observation(h: &Hosted) -> Visits {
    take_visits();
    h.f.observe(&h.session_ref()).await;
    let visits = take_visits();
    assert_eq!(
        visits.written_rows, 0,
        "a repeated observation wrote entries"
    );
    visits
}

/// What `visits` read beyond `before`, as `(body rows, rebuild rows)`.
fn beyond(visits: &Visits, before: &Visits) -> (usize, usize) {
    (
        visits.body_rows - before.body_rows,
        visits.rebuild_rows - before.rebuild_rows,
    )
}

fn sent(outcome: StepOutcome) -> Vec<ShimEdit> {
    let StepOutcome::Send(rendered) = outcome else {
        panic!("step refused: {outcome:?}")
    };
    rendered.edits
}

async fn assert_tag(h: &Hosted, ordinal: usize, mid: &str) {
    let lineage =
        h.f.runner
            .session(&h.session_ref())
            .unwrap()
            .unwrap()
            .lineage;
    let page =
        h.f.call(
            &owner(),
            "session.read",
            json!({"lineage_id":lineage,"from_ordinal":ordinal,"limit":1,"max_bytes":4_000_000}),
        )
        .await
        .unwrap();
    assert_eq!(page["messages"][0]["mid"], mid);
    assert_eq!(page["messages"][0]["tags"][0]["part"], "0");
    assert!(page["messages"][0]["tags"][0]["tag"].is_string(), "{page}");
}

fn append(h: &Hosted, mid: &str) {
    h.f.host.push_raw(&json!({"info":{"id":mid,"role":"assistant","time":{"created":30001,"completed":30001},"finish":"stop","tokens":{"input":5,"output":1,"reasoning":0,"cache":{"read":0,"write":0}}},"parts":[{"id":format!("{mid}-part"),"type":"text","text":"new entry"}]}).to_string());
}

/// The same step answered from the complete list, for comparison with the store-backed
/// answer just given: the edits, and everything compaction recorded about the step.
async fn reference_step(h: &Hosted) -> (Vec<ShimEdit>, Value) {
    h.f.runner
        .full_slice_compaction
        .store(true, Ordering::SeqCst);
    let edits = sent(h.step().await);
    h.f.runner
        .full_slice_compaction
        .store(false, Ordering::SeqCst);
    (edits, h.compaction().state_for_test(&h.session_ref()))
}

#[tokio::test]
async fn warm_step_reads_only_suffix_and_view_witnesses() {
    let h = seeded(COUNT).await;
    let key = h.session_ref();
    // The first step after open builds its plan from every entry; from then on the
    // cached plan is extended.
    let cold = sent(h.step().await);
    assert_tag(&h, COUNT - 1, "seed-1999").await;
    let noop = observation(&h).await;
    let edits = sent(h.step().await);
    assert_eq!(edits, cold, "an unchanged lineage rendered differently");
    let unchanged = take_visits();
    assert_eq!(
        beyond(&unchanged, &noop),
        (0, 0),
        "an unchanged step read transcript bodies: {unchanged:?} beyond {noop:?}"
    );
    // One appended entry: the step reads it and nothing else.
    append(&h, "cost-new");
    h.f.observe(&key).await;
    let noop = observation(&h).await;
    let edits = sent(h.step().await);
    let warm = take_visits();
    assert_tag(&h, COUNT, "cost-new").await;
    let state = h.compaction().state_for_test(&key);
    assert_eq!(state["sent"]["entries"], COUNT + 1);
    assert_eq!(
        beyond(&warm, &noop),
        (1, 0),
        "the warm step read more than its suffix: {warm:?} beyond {noop:?}"
    );
    assert_eq!(warm.written_rows, 0);
    // Exactly what reading every entry gives: the same edits and the same estimate.
    let (reference, reference_state) = reference_step(&h).await;
    assert_eq!(edits, reference);
    assert_eq!(state, reference_state);
    take_visits();
    // A view over most of the lineage, with one part edit inside its kept tail: intake
    // reads only the message ending its coverage and the edited message.
    let page =
        h.f.call(
            &owner(),
            "session.read",
            json!({"from_ordinal": COUNT - 12, "limit": 12}),
        )
        .await
        .unwrap();
    let mid = |ordinal: usize| {
        page["messages"][ordinal - (COUNT - 12)]["mid"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let view = CompactionView::new(
        key.clone(),
        7,
        page["lineage_id"].as_str().unwrap(),
        MessageRef {
            ordinal: (COUNT - 6) as u64,
            mid: mid(COUNT - 6),
        },
        vec![
            ViewRange::replace(
                0,
                (COUNT - 10) as u64,
                json!([{"info": {"role": "user"}, "parts": [{"type": "text", "text": "summary"}]}])
                    .to_string(),
            ),
            ViewRange::keep_with_edits(
                (COUNT - 10) as u64,
                (COUNT - 5) as u64,
                vec![PartEdit::replace(
                    (COUNT - 7) as u64,
                    mid(COUNT - 7),
                    "0",
                    json!({"type": "text", "text": "short"}).to_string(),
                )],
            ),
        ],
    );
    take_visits();
    assert_eq!(h.deliver(&view).await, 1);
    let mut visited = take_visited();
    let intake = take_visits();
    assert_eq!(
        h.compaction()
            .engine(&key)
            .unwrap()
            .applied_view()
            .map(|view| view.view_version),
        Some(7)
    );
    visited.sort_unstable();
    visited.dedup();
    assert_eq!(
        visited,
        (0..=COUNT as u64).collect::<Vec<_>>(),
        "off-step view preparation read beyond the retained window: {intake:?}"
    );
    assert_eq!(intake.rebuild_rows, COUNT + 1);
    // The watch push prepares a new view before the next request. A step reuses
    // that prepared plan, and subsequently reads only newly appended entries.
    let noop = observation(&h).await;
    sent(h.step().await);
    let applied = take_visits();
    assert_eq!(beyond(&applied, &noop).1, 0);
    append(&h, "cost-later");
    h.f.observe(&key).await;
    let noop = observation(&h).await;
    let edits = sent(h.step().await);
    let warm = take_visits();
    assert!(matches!(&edits[0], ShimEdit::Replace { to, .. } if *to == (COUNT - 10) as u64));
    assert!(edits.len() <= 16, "{edits:?}");
    assert_tag(&h, COUNT + 1, "cost-later").await;
    assert_eq!(
        beyond(&warm, &noop),
        (1, 0),
        "a step under the view read more than its suffix: {warm:?} beyond {noop:?}"
    );
    let (reference, reference_state) = reference_step(&h).await;
    assert_eq!(edits, reference);
    assert_eq!(h.compaction().state_for_test(&key), reference_state);
}

#[tokio::test]
async fn observation_tags_and_announces_only_new_entries() {
    let h = seeded(COUNT).await;
    let key = h.session_ref();
    sent(h.step().await);
    let noop = observation(&h).await;
    append(&h, "cost-new");
    let notices = h.bus.notices.lock().unwrap().len();
    h.f.observe(&key).await;
    let caught_up = take_visits();
    let page =
        h.f.call(
            &owner(),
            "session.read",
            json!({"from_ordinal": COUNT, "limit": 1}),
        )
        .await
        .unwrap();
    assert!(page["messages"][0]["tags"][0]["tag"].is_string(), "{page}");
    let notice = h.bus.notices.lock().unwrap().last().cloned().unwrap();
    assert_eq!(h.bus.notices.lock().unwrap().len(), notices + 1);
    assert_eq!(notice.through_ordinal, COUNT as u64);
    // Ingestion observes the newest answer once; tag catch-up reads that new entry.
    assert_eq!(caught_up.written_rows, 1);
    assert_eq!(
        (caught_up.body_rows, caught_up.rebuild_rows),
        (noop.body_rows + 1, noop.rebuild_rows),
        "catch-up read more than the new entry: {caught_up:?} beyond {noop:?}"
    );
}

#[tokio::test]
async fn cold_paths_rebuild_every_entry_deliberately() {
    let mut h = seeded(COUNT).await;
    let key = h.session_ref();
    let noop = observation(&h).await;
    let first = sent(h.step().await);
    let cold = take_visits();
    assert_tag(&h, COUNT - 1, "seed-1999").await;
    assert_eq!(beyond(&cold, &noop).1, COUNT, "{cold:?}");
    // A restart loses the cached plan: its first step rebuilds, renders exactly what
    // it rendered before, and the next one is warm again.
    h.restart();
    let noop = observation(&h).await;
    let restarted = sent(h.step().await);
    let cold = take_visits();
    assert_eq!(restarted, first);
    assert_eq!(beyond(&cold, &noop).1, COUNT, "{cold:?}");
    let noop = observation(&h).await;
    sent(h.step().await);
    assert_eq!(beyond(&take_visits(), &noop), (0, 0));
    // A host edit moves the session to a new lineage, whose first step rebuilds too.
    {
        let mut hosts = h.f.host.sessions.lock().unwrap();
        let s = hosts.values_mut().next().unwrap();
        let at = s.rows.len() - 1;
        let mut row: Value = serde_json::from_str(&s.rows[at]).unwrap();
        row["parts"][0]["text"] = json!("edited");
        s.rows[at] = row.to_string();
    }
    h.f.observe(&key).await;
    let noop = observation(&h).await;
    sent(h.step().await);
    let cold = take_visits();
    assert_tag(&h, COUNT - 1, "seed-1999").await;
    assert_eq!(beyond(&cold, &noop).1, COUNT, "{cold:?}");
}

#[tokio::test]
async fn crash_cut_recovery_reads_no_compaction_history() {
    let mut h = seeded(COUNT).await;
    let key = h.session_ref();
    sent(h.step().await);
    let before =
        h.f.call(
            &owner(),
            "session.read",
            json!({"from_ordinal": 0, "limit": 3}),
        )
        .await
        .unwrap();
    // A quiescent session stays parked through startup recovery, which reads nothing.
    // Its crash tail is reconciled when it is first needed: that reads the newest
    // answer and the retained source once, never comparing every transcript body
    // with host history or rebuilding entry projections.
    forget_hosts(&h.f.host);
    h.restart();
    take_visits();
    h.f.runner.recover().await.unwrap();
    let startup = take_visits();
    assert_eq!(
        (startup.body_rows, startup.rebuild_rows),
        (0, 0),
        "startup recovery read a quiescent session: {startup:?}"
    );
    h.f.runner.awaken(&key).await.unwrap();
    let plain = take_visits();
    assert!(
        plain.body_rows <= COUNT + 1 && plain.rebuild_rows == 0,
        "recovery without a cut read beyond its observation and numbering: {plain:?}"
    );
    // A never-dispatched call is cut on a new lineage. Rewriting the lineage reads it
    // once and the observation once more; compaction reads one entry for its notice,
    // and the numbering of the new lineage reads each body once.
    let parent =
        h.f.host
            .session(|s| serde_json::from_str::<Value>(&s.rows[0]).unwrap()["info"]["id"].clone());
    h.f.host.push_raw(&json!({"info":{"id":"msg_cut","role":"assistant","parentID":parent,"finish":"tool-calls","time":{"created":12,"completed":13}},"parts":[{"id":"prt_cut","type":"tool","callID":"never_dispatched","tool":"read","state":{"status":"pending","input":{}}}]}).to_string());
    h.f.observe(&key).await;
    forget_hosts(&h.f.host);
    h.restart();
    take_visits();
    h.f.runner.recover().await.unwrap();
    let cut = take_visits();
    let after =
        h.f.call(
            &owner(),
            "session.read",
            json!({"from_ordinal": 0, "limit": 3}),
        )
        .await
        .unwrap();
    assert_ne!(
        after["lineage_id"],
        before["lineage_id"],
        "{}",
        h.f.runner.recovery_status()
    );
    assert_eq!(after["messages"][0]["tags"], before["messages"][0]["tags"]);
    assert_eq!(after["messages"][2]["tags"], before["messages"][2]["tags"]);
    let notice = h.bus.notices.lock().unwrap().last().cloned().unwrap();
    assert_eq!(notice.lineage_id, after["lineage_id"].as_str().unwrap());
    assert_eq!(
        notice.descends_from.map(|d| d.through_ordinal),
        Some(COUNT as u64 - 1)
    );
    eprintln!("ENTRY_COST crash_cut rows={} {cut:?}", COUNT + 1);
    assert!(cut.rebuild_rows <= (COUNT + 1) + COUNT, "{cut:?}");
    assert_eq!(cut.rebuild_rows, COUNT + 1, "{cut:?}");
    // The numbering's read covers the notice's entry too, so nothing beyond it.
    assert!(
        cut.body_rows <= 2 * cut.rebuild_rows,
        "compaction read history after the cut beyond its numbering: {cut:?}"
    );
}

/// Render and estimate `plan` through a freshly opened store-backed source, counting
/// what that reads, and compare both with the complete-list answers.
fn render_and_estimate(h: &Hosted, plan: &thalamus_runner_core::compaction::Plan) -> Visits {
    use crate::compaction::source::{EntrySource, FullSlice};
    let key = h.session_ref();
    let session = h.f.runner.session(&key).unwrap().unwrap();
    take_visits();
    let (edits, estimate) = {
        let source = h.f.runner.compaction_source(&key, &session).unwrap();
        (
            source.render(plan, None).unwrap().unwrap(),
            source.estimate(plan).unwrap(),
        )
    };
    let visits = take_visits();
    let page =
        h.f.runner
            .store
            .snapshot(&key, |tx| tx.full_entry_snapshot(&session.lineage))
            .unwrap();
    let reference = FullSlice::new(
        page.entries
            .iter()
            .map(|e| (e.ordinal, serde_json::from_str(&e.raw).unwrap()))
            .collect(),
    );
    assert_eq!(edits, reference.render(plan, None).unwrap().unwrap());
    assert_eq!(estimate, reference.estimate(plan).unwrap());
    take_visits();
    visits
}

#[tokio::test]
async fn rendering_and_estimating_edits_of_old_messages_read_no_bodies_across_restart() {
    use thalamus_runner_core::compaction::{Edit, Plan};
    let mut h = seeded(COUNT).await;
    sent(h.step().await);
    // Edits naming messages far behind the newest entry: a tag, a replaced text, a
    // removed part, a replaced part and a covered range, plus a part key the message
    // lacks and a message the lineage lacks.
    let mut plan = Plan::default();
    for edit in [
        Edit::ReplaceRange {
            from: 0,
            to: 3,
            bytes: json!([{"info": {"role": "user"}, "parts": [{"type": "text", "text": "s"}]}])
                .to_string(),
        },
        Edit::PrependTag {
            mid: "seed-5".into(),
            part: "0".into(),
            text: "§5§ ".into(),
        },
        Edit::ReplaceText {
            mid: "seed-50".into(),
            part: "0".into(),
            text: "short".into(),
        },
        Edit::RemovePart {
            mid: "seed-99".into(),
            part: "0".into(),
        },
        Edit::ReplacePart {
            mid: "seed-500".into(),
            part: "0".into(),
            bytes: json!({"type": "text", "text": "replaced"}).to_string(),
        },
        Edit::RemovePart {
            mid: "seed-700".into(),
            part: "3".into(),
        },
        Edit::ReplaceText {
            mid: "not-in-lineage".into(),
            part: "0".into(),
            text: "x".into(),
        },
    ] {
        plan.edits.push(edit);
    }
    // The unknown part key makes the renderer refuse, so render the plan without it
    // and estimate both.
    let mut renderable = plan.clone();
    renderable
        .edits
        .retain(|e| !matches!(e, Edit::RemovePart { part, .. } if part == "3"));
    renderable
        .edits
        .retain(|e| !matches!(e, Edit::ReplaceText { mid, .. } if mid == "not-in-lineage"));
    let before = render_and_estimate(&h, &renderable);
    assert_eq!(
        (before.body_rows, before.rebuild_rows),
        (0, 0),
        "rendering edits of old messages read their bodies: {before:?}"
    );
    // After a restart nothing is held in memory: the shapes still come from the store.
    h.restart();
    let after = render_and_estimate(&h, &renderable);
    assert_eq!(
        (after.body_rows, after.rebuild_rows),
        (0, 0),
        "after a restart, rendering edits of old messages read their bodies: {after:?}"
    );
    // The estimate also ignores parts and messages the lineage lacks, without reading.
    let key = h.session_ref();
    let session = h.f.runner.session(&key).unwrap().unwrap();
    take_visits();
    let estimate = {
        h.f.runner
            .compaction_source(&key, &session)
            .unwrap()
            .estimate(&plan)
            .unwrap()
    };
    assert_eq!(take_visits().body_rows, 0);
    assert!(estimate > 0);
}
