//! Work on the runner's hot paths that must not grow with a session's record, its
//! history or the number of sessions the store holds. Each test counts the work (whole
//! session records decoded, store rows read, sessions visited) on a small and a large
//! case, and states what the count was before the path was narrowed.
use super::tests_sweep_cost::{large_change, session_decodes, session_decodes_async};
use super::*;

/// A session of its own per test, so counters keyed by session never mix tests.
fn owner_named(name: &str) -> Binding {
    let mut owner = stand_in::owner();
    owner.identity = BindIdentity::new(crate::runner::host::OPENCODE2, name.to_owned());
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

/// A session with `turns` finished turns.
async fn with_turns(rig: &stand_in::Fixture, owner: &Binding, turns: usize) -> String {
    let reference = owner.session_ref().unwrap();
    for n in 0..turns {
        rig.call(
            owner,
            "session.send",
            tests::send("hello", &format!("send-{n}")),
        )
        .await
        .unwrap();
        rig.handover_finished(&reference).await;
        rig.observe(&reference).await;
        rig.host.answer(&rig.host.only(), "done");
        rig.observe(&reference).await;
    }
    reference
}

/// What one start's recovery of a session with `turns` finished turns decoded: sends,
/// runs and calls.
async fn recovery_cost(turns: usize) -> [u64; 3] {
    let mut rig = stand_in::fixture();
    with_turns(
        &rig,
        &owner_named(&format!("costs-recovery-{turns}")),
        turns,
    )
    .await;
    rig.restart();
    let _ = store::records::take_cost();
    rig.runner.recover().await.unwrap();
    store::records::take_cost().decoded
}

/// Startup recovery writes a `resume` event naming the session's unhanded sends and
/// indeterminate calls. Those lists are read in SQL before the write, and whether the
/// session is quiescent is checked in SQL too, so recovering a session decodes no send,
/// run or call however long its history. Before, a session with 20 finished turns
/// decoded 20 sends and 80 runs (four per run), one send and one run per turn of them
/// inside the `resume` write, which holds the store's writer.
#[tokio::test]
async fn startup_recovery_decodes_no_send_or_run_for_its_resume_event() {
    let short = recovery_cost(2).await;
    let long = recovery_cost(20).await;
    println!("recovery decodes [sends, runs, calls]: 2 turns {short:?}, 20 turns {long:?}");
    assert_eq!(long, short, "sends, runs and calls decoded");
}

/// The `resume` event's lists are what decoding every send and run would find: the sends
/// still holding their prompt, which no host has taken, and the calls left
/// `indeterminate`, in run order, from any run of any state.
#[tokio::test]
async fn the_resume_lists_match_the_decoded_records() {
    let rig = stand_in::fixture();
    let owner = owner_named("costs-resume-lists");
    let reference = with_turns(&rig, &owner, 3).await;
    let decoded = |tx: &store::Tx<'_>| -> rusqlite::Result<(Vec<String>, Vec<String>)> {
        let sends: Vec<SendRecord> = tx.sends()?;
        let runs: Vec<RunRecord> = tx.runs()?;
        Ok((
            sends
                .iter()
                .filter(|send| send.prompt.is_some())
                .map(|send| send.send_id.clone())
                .collect(),
            runs.iter()
                .flat_map(|run| &run.calls)
                .filter(|call| call.outcome == "indeterminate")
                .map(|call| call.tool_call_id.clone())
                .collect(),
        ))
    };
    rig.runner
        .store
        .write(&reference, |tx| {
            let runs: Vec<RunRecord> = tx.runs()?;
            for (n, mut run) in runs.into_iter().enumerate() {
                for (slot, outcome) in ["indeterminate", "succeeded", "indeterminate"]
                    .into_iter()
                    .enumerate()
                {
                    run.calls
                        .push(cortexkit_role_llm_runner::tool_calls::RunToolCall::new(
                            format!("call-{n}-{slot}").as_str(),
                            "read",
                            json!({}),
                            outcome,
                            0,
                        ));
                }
                tx.put_run(&run.run_id.clone(), &run)?;
            }
            let mut sends: Vec<SendRecord> = tx.sends()?;
            let mut send = sends.remove(1);
            send.prompt = Some("kept".into());
            send.delivered = None;
            tx.put_send(&send.send_id.clone(), &send)
        })
        .unwrap();
    let (expected, found) = rig
        .runner
        .store
        .snapshot(&reference, |tx| Ok((decoded(tx)?, tx.resume_lists()?)))
        .unwrap();
    assert_eq!(expected.0.len(), 1, "{expected:?}");
    assert_eq!(expected.1.len(), 6, "{expected:?}");
    assert_eq!(found, expected);
}

/// What the shutdown seal decoded for a session with `turns` finished turns: sends,
/// runs and calls.
async fn seal_cost(turns: usize) -> [u64; 3] {
    let rig = stand_in::fixture();
    with_turns(&rig, &owner_named(&format!("costs-seal-{turns}")), turns).await;
    let _ = store::records::take_cost();
    rig.runner.shutdown().await.unwrap();
    store::records::take_cost().decoded
}

/// The shutdown seal reads only the current lineage's live runs, and a run with its
/// calls only when it seals it, and checks quiescence in SQL. Before, a session with 20
/// finished turns decoded 80 runs, four per turn, and one with 2 turns 8.
#[tokio::test]
async fn the_shutdown_seal_decodes_no_finished_run() {
    let short = seal_cost(2).await;
    let long = seal_cost(20).await;
    println!("seal decodes [sends, runs, calls]: 2 turns {short:?}, 20 turns {long:?}");
    assert_eq!(long, short, "sends, runs and calls decoded");
}

#[tokio::test]
async fn ending_a_held_host_with_an_active_run_decodes_no_finished_turns() {
    async fn end_cost(turns: usize) -> [u64; 3] {
        let rig = stand_in::fixture();
        rig.runner.set_resume_after_restart(true);
        let owner = owner_named(&format!("costs-held-{turns}"));
        let reference = with_turns(&rig, &owner, turns).await;
        let sent = rig
            .call(&owner, "session.send", tests::send("last", "last"))
            .await
            .unwrap();
        rig.handover_finished(&reference).await;
        rig.observe(&reference).await;
        let _ = store::records::take_cost();
        rig.runner
            .end_held_runs(
                &held_ends::HeldHost::Opencode2,
                held_ends::HOST_GONE_AT_START,
            )
            .await
            .unwrap();
        let cost = store::records::take_cost().decoded;
        let run = rig
            .runner
            .store
            .snapshot(&reference, |tx| {
                tx.run::<RunRecord>(sent["run_id"].as_str().unwrap())
            })
            .unwrap()
            .unwrap();
        assert!(run.is_waiting_for_restart());
        cost
    }
    let short = end_cost(2).await;
    let long = end_cost(20).await;
    assert_eq!(long, short, "sends, runs and calls decoded");
}

/// Expire a session and finish its cleanup; answers the expired session.
async fn expired_and_cleaned(rig: &stand_in::Fixture, owner: &Binding) -> String {
    let reference = with_turns(rig, owner, 1).await;
    let mut session = rig.runner.session(&reference).unwrap().unwrap();
    session.retention = Some(30);
    rig.runner
        .store
        .write(&reference, |tx| tx.put_session(&session, 1_000_000))
        .unwrap();
    rig.runner.sweep().await;
    rig.clock.store(
        session.last_activity + 30_000,
        std::sync::atomic::Ordering::SeqCst,
    );
    for _ in 0..5 {
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        rig.runner.sweep().await;
    }
    let expired = rig.runner.session(&reference).unwrap().unwrap();
    assert!(expired.expired_at.is_some(), "the session expired");
    // The stand-in has no Astrocyte, so the host's part of the cleanup stays pending:
    // settle every cleanup receipt, as a finished cleanup leaves them.
    rig.runner
        .store
        .write(&reference, |tx| {
            for component in ["compaction", "shim", "host"] {
                tx.cleanup_done(&expired.lineage, component)?;
            }
            Ok(())
        })
        .unwrap();
    for _ in 0..3 {
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        rig.runner.sweep().await;
    }
    assert!(rig
        .runner
        .cleanup_complete(&reference, &expired.lineage)
        .unwrap());
    reference
}

/// An expired session whose cleanup finished has nothing left to do, so the watcher's
/// backstop passes no longer list or visit it: the work of a pass doesn't grow with
/// every session ever expired. Before, such a session was visited by every pass, 3
/// times in 180 seconds, each visit taking its send gate and lock and decoding its
/// record twice.
#[tokio::test(start_paused = true)]
async fn an_expired_session_whose_cleanup_finished_is_not_visited_again() {
    let rig = stand_in::fixture();
    let reference = expired_and_cleaned(&rig, &owner_named("costs-expired-visits")).await;
    let visits = || {
        rig.runner
            .sweep_sets
            .lock()
            .unwrap()
            .visits
            .get(&reference)
            .copied()
            .unwrap_or(0)
    };
    // A task of the turn or of its cleanup can still ask for one last visit. The time
    // here is simulated, so such a task may run only now.
    for _ in 0..60 {
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        rig.runner.sweep().await;
    }
    let before = visits();
    for _ in 0..180 {
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        rig.runner.sweep().await;
    }
    assert!(!rig
        .runner
        .store
        .session_refs()
        .unwrap()
        .contains(&reference));
    assert_eq!(visits() - before, 0, "visits in 180 seconds");
}

/// Once a session is no longer listed for visits, the watcher's next pass drops its
/// session lock, send gate and change signal, as nothing holds them: the maps don't
/// keep an entry for every session ever touched. Before, all three stayed for the life
/// of the process.
#[tokio::test(start_paused = true)]
async fn the_entries_of_an_expired_cleaned_session_are_dropped() {
    let rig = stand_in::fixture();
    let reference = expired_and_cleaned(&rig, &owner_named("costs-expired-entries")).await;
    let living = settled(&rig, &owner_named("costs-living-entries")).await;
    for session in [&reference, &living] {
        rig.runner.record_answered_output(session, &json!({}));
        rig.runner.note_pi_move_version(session, "native", "1.12.0");
    }
    for _ in 0..61 {
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        rig.runner.sweep().await;
    }
    let lock = rig.runner.locks.lock().unwrap().contains_key(&reference);
    let gate = rig
        .runner
        .send_gates
        .lock()
        .unwrap()
        .contains_key(&reference);
    let signal = rig.runner.store.has_signal(&reference);
    assert_eq!(
        (lock, gate, signal),
        (false, false, false),
        "lock, send gate, signal kept"
    );
    let caps = rig.runner.answered_output_caps.lock().unwrap();
    let versions = rig.runner.pi_move_versions.lock().unwrap();
    for (session, kept) in [(&reference, false), (&living, true)] {
        assert_eq!(caps.contains_key(session), kept);
        assert_eq!(versions.contains_key(session), kept);
    }
}
