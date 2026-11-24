//! Work on the runner's hot paths that must not grow with a session's record, its
//! history or the number of sessions the store holds. Each test counts the work (whole
//! session records decoded, store rows read, sessions visited) on a small and a large
//! case, and states what the count was before the path was narrowed.
use super::tests_sweep_cost::{large_change, session_decodes, session_decodes_async};
use super::*;

/// A session of its own per test, so counters keyed by session never mix tests.
fn owner_named(name: &str) -> Binding {
    let mut owner = stand_in::owner();
    owner.identity = BindIdentity::new(crate::opencode2::HARNESS, name.to_owned());
    owner
}

/// A session with one finished turn.
async fn settled(rig: &stand_in::Fixture, owner: &Binding) -> String {
    rig.call(owner, "session.send", tests::send("hello", "first"))
        .await
        .unwrap();
    let reference = owner.session_ref().unwrap();
    rig.handover_finished(&reference).await;
    rig.observe(&reference).await;
    reference
}

/// Give the session's record a pending plan change of about 380 KB, as a head's record
/// carries.
fn enlarge(rig: &stand_in::Fixture, reference: &str) -> usize {
    let mut session = rig.runner.session(reference).unwrap().unwrap();
    large_change(&mut session, 24);
    rig.runner
        .store
        .write(reference, |tx| tx.put_session(&session, rig.runner.now()))
        .unwrap();
    serde_json::to_string(&session).unwrap().len()
}

fn live_text(delta: &str) -> crate::bridge::shim_v4::EventBatch {
    crate::bridge::shim_v4::EventBatch {
        batch: vec![json!({"kind": "display", "event": {
            "type": "text", "mid": "live-1", "part": "p1", "delta": delta}})],
        gap: false,
    }
}

/// Live text streams as many small batches, each handled under the session lock. A
/// batch reads only the few members of the session record it needs, so it costs the
/// same on a session whose record carries a large pending plan change as on a small
/// one. Before, every batch decoded the whole record: one decode of about 426 KB here.
#[tokio::test]
async fn a_live_text_batch_reads_no_whole_session_record() {
    let rig = stand_in::fixture();
    let reference = settled(&rig, &owner_named("costs-live-text")).await;
    rig.runner
        .ingest_events(&reference, live_text("a"))
        .await
        .unwrap();
    let (small, small_records, small_bytes) =
        session_decodes_async(rig.runner.ingest_events(&reference, live_text("b"))).await;
    small.unwrap();
    let size = enlarge(&rig, &reference);
    assert!(size > 300_000, "the record is large: {size} bytes");
    let (large, records, bytes) =
        session_decodes_async(rig.runner.ingest_events(&reference, live_text("c"))).await;
    large.unwrap();
    assert_eq!(
        (small_records, records),
        (0, 0),
        "whole session records decoded per batch"
    );
    assert_eq!(bytes, small_bytes, "session bytes decoded per batch");
}

/// Every write of a run rebuilds the notices of the run's sends inside the store's
/// writer. That reads the session's harness and baseline and the run without its calls,
/// never the whole session record. Before, each such write decoded the whole record: one
/// decode of about 426 KB here.
#[tokio::test]
async fn a_run_write_reads_no_whole_session_record_for_its_send_notices() {
    let rig = stand_in::fixture();
    let reference = settled(&rig, &owner_named("costs-run-write")).await;
    let run_id = rig
        .runner
        .store
        .snapshot(&reference, |tx| {
            Ok(tx.runs::<RunRecord>()?.pop().unwrap().run_id)
        })
        .unwrap();
    let rewrite = || {
        rig.runner
            .store
            .write(&reference, |tx| {
                let run: RunRecord = tx.run(&run_id)?.unwrap();
                tx.put_run(&run_id, &run)
            })
            .unwrap()
    };
    let ((), small_records, small_bytes) = session_decodes(rewrite);
    enlarge(&rig, &reference);
    let ((), records, bytes) = session_decodes(rewrite);
    assert_eq!(
        (small_records, records),
        (0, 0),
        "whole session records decoded per run write"
    );
    assert_eq!(bytes, small_bytes, "session bytes decoded per run write");
}

/// `step_asks` is asked for every settled tool call. It reads the live sends first and
/// then single members of the session record, never the whole record, so its cost does
/// not follow the record's size. Before, one call decoded the whole record twice.
#[tokio::test]
async fn step_asks_reads_no_whole_session_record() {
    use crate::runner::compaction::rig::{surface, Rig, Shape};
    let shape = Shape::Opencode2;
    let (system, tools) = surface();
    let mut rig = Rig::new(shape, shape.turns(0, 6, 3, 1_000)).await;
    rig.index();
    rig.step(&system, &tools).await;
    let (small, small_records, small_bytes) = session_decodes(|| rig.runner.step_asks(&rig.key));
    let mut session = rig.runner.session(&rig.key).unwrap().unwrap();
    large_change(&mut session, 24);
    let now = rig.runner.now();
    rig.runner
        .store
        .write(&rig.key, |tx| tx.put_session(&session, now))
        .unwrap();
    let (large, records, bytes) = session_decodes(|| rig.runner.step_asks(&rig.key));
    assert_eq!(large, small, "the answer is the same");
    assert_eq!(
        (small_records, records),
        (0, 0),
        "whole session records decoded per step_asks"
    );
    assert_eq!(bytes, small_bytes, "session bytes decoded per step_asks");
}
