use crate::runner::agent_data::*;
use crate::{
    agent_streams::{door::Door, producer::FileHosts, stand_in::StandInDoor, Pacing},
    runner::{
        host::Host as _,
        stand_in::{fixture, owner, Fixture},
        store::harness_content::ContentLocator,
        tests::send,
    },
};
use cortexkit_role_agent_data::errors::RefusalCode;
use serde_json::json;
use std::sync::Arc;

#[cfg(test)]
mod backup;
#[cfg(test)]
mod export_recovery;
#[cfg(test)]
mod fences;
#[cfg(test)]
mod held_elsewhere;
#[cfg(test)]
mod registered_names;

const CUT: &str = "0123456789abcdef0123456789abcdef";

#[tokio::test]
async fn file_move_uses_installed_version_only_without_current_native_evidence() {
    use crate::runner::program_refusal::NoProgram;
    let f = crate::runner::stand_in::fixture_for(crate::runner::host::PI);
    let path = f._dir.path().join("native.jsonl");
    let mut head = Head {
        session_ref: "file-move-head".into(),
        harness: crate::runner::host::PI.into(),
        native: "current".into(),
        source: agent_streams::sources::Source::File { path: path.clone() },
        project_root: String::new(),
        last_activity: 0,
    };
    f.runner
        .note_pi_move_version(&head.session_ref, "old-session", "1.7.0");
    let missing = f.runner.file_move_version(&head).await.unwrap_err();
    assert_eq!(
        missing
            .participant_failed_detail()
            .unwrap()
            .unwrap()
            .reason
            .as_deref(),
        Some("source_host_version_unknown")
    );
    *f.host.move_version.lock().unwrap() = Err(NoProgram::NoAnswer("probe timed out".into()));
    assert_eq!(
        f.runner.file_move_version(&head).await.unwrap_err().code,
        RefusalCode::Unavailable
    );
    *f.host.move_version.lock().unwrap() = Ok(Some("1.12.0".into()));
    assert_eq!(
        f.runner.file_move_version(&head).await.unwrap().as_deref(),
        Some("1.12.0")
    );
    for version in [
        "1.6.2", "1.7.0", "1.8.0", "1.9.0", "1.9.1", "1.10.0", "1.11.0", "1.12.0",
    ] {
        f.runner
            .note_pi_move_version(&head.session_ref, &head.native, version);
        assert_eq!(
            f.runner.file_move_version(&head).await.unwrap().as_deref(),
            Some(version)
        );
    }

    head.harness = crate::runner::host::CLAUDE_CODE.into();
    std::fs::write(
        &path,
        concat!(
            "{\"sessionId\":\"current\",\"version\":\"2.1.331\"}\n",
            "{\"sessionId\":\"current\",\"version\":\"2.1.332\"}\n",
            "{\"sessionId\":\"old-session\",\"version\":\"2.1.331\"}\n",
            "{\"sessionId\":\"current\",\"version\":\"2.1.331\"}",
        ),
    )
    .unwrap();
    assert_eq!(
        f.runner.file_move_version(&head).await.unwrap().as_deref(),
        Some("2.1.332")
    );
    std::fs::write(
        &path,
        "{\"sessionId\":\"current\",\"version\":\"2.1.335\"}\n",
    )
    .unwrap();
    assert_eq!(
        f.runner.file_move_version(&head).await.unwrap().as_deref(),
        Some("2.1.335")
    );
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::runner) enum GateEdge {
    PrepareWaiting,
    PrepareChecked,
    WriterWaiting,
}

type Hook = (GateEdge, Box<dyn FnOnce()>);
thread_local! {
    static GATE_EDGE: std::cell::RefCell<Option<Hook>> = const { std::cell::RefCell::new(None) };
}

pub(in crate::runner) fn at_gate_edge(edge: GateEdge) {
    let hook = GATE_EDGE.with_borrow_mut(|hook| {
        hook.as_ref()
            .is_some_and(|(at, _)| *at == edge)
            .then(|| hook.take())
            .flatten()
    });
    if let Some((_, run)) = hook {
        run();
    }
}

fn on_gate_edge(edge: GateEdge, run: impl FnOnce() + 'static) {
    GATE_EDGE.with_borrow_mut(|hook| assert!(hook.replace((edge, Box::new(run))).is_none()));
}

pub fn request(op: &str, refs: &[Ref]) -> Request {
    let params = if op == "busy" {
        json!({"refs":refs})
    } else {
        json!({"refs":refs,"cutId":CUT})
    };
    Request::decode(&format!("agent_data.{op}"), &params).unwrap()
}

fn prepare_request(reference: &Ref) -> CutRequest {
    let Request::Prepare(request) = request("prepare", std::slice::from_ref(reference)) else {
        unreachable!("prepare request")
    };
    request
}

pub fn freeze_opencode2_head(runner: &Runner, session_ref: &str) {
    runner
        .freeze_move_sessions(
            &prepare_request(&Ref::new("opencode2-session", session_ref)),
            None,
        )
        .unwrap();
}

/// Recovery of a session a move still freezes reads and tries nothing: it fails at once
/// as `session_moving` and stays pending, so it resumes only once the move ends. The log
/// says so once at debug, not as a warning on every retry.
#[tokio::test]
async fn recovery_of_a_session_a_move_freezes_waits_for_the_move() {
    let (f, _, frozen) = idle().await;
    freeze_opencode2_head(&f.runner, &frozen.r#ref);
    let error = f.runner.recover_session(&frozen.r#ref).await.unwrap_err();
    assert_eq!(error.to_string(), "session_moving");
}

/// Nothing is written of a session while it is being moved. The later epoch that its owner's
/// route carries meanwhile counts as soon as the move was given up, whoever asks next.
#[tokio::test]
async fn a_later_epoch_that_came_during_a_move_counts_once_the_move_was_given_up() {
    let (f, owner, reference) = idle().await;
    let epoch = || {
        let session = f.runner.session(&reference.r#ref).unwrap().unwrap();
        session.launch.scope.unwrap().epoch
    };
    let before = epoch();
    freeze_opencode2_head(&f.runner, &reference.r#ref);
    let mut later = owner.clone();
    later.stamp.as_mut().unwrap().scope_epoch = before + 1;
    f.call(&later, "session.head", json!({})).await.unwrap();
    assert_eq!(epoch(), before);
    cut(&f.runner, "abort", &reference).await.unwrap();
    f.call(&owner, "session.head", json!({})).await.unwrap();
    assert_eq!(epoch(), before + 1);
}

/// A store found after a machine crash is repaired at the open: every session's counters
/// are raised, a session a move freezes included. The open neither fails on the move's
/// write fences nor leaves them lifted, and the frozen session's own repair waits for its
/// recovery after the move ends.
#[tokio::test]
async fn a_restore_repair_at_the_open_passes_a_frozen_session_and_keeps_its_fences() {
    let (f, _, frozen) = idle().await;
    freeze_opencode2_head(&f.runner, &frozen.r#ref);
    crate::high_water::test_handle(&f.store);
    let path: String = f
        .store
        .with_read(|c| {
            c.query_row(
                "SELECT file FROM pragma_database_list WHERE name='main'",
                [],
                |r| r.get(0),
            )
        })
        .unwrap();
    let path = std::path::PathBuf::from(path);
    let render = || -> i64 {
        f.store
            .with_read(|c| {
                c.query_row(
                    "SELECT COALESCE(json_extract(record,'$.render_seq'),0) FROM harness_runner_session WHERE session_ref=?1",
                    [&frozen.r#ref],
                    |r| r.get(0),
                )
            })
            .unwrap()
    };
    let before = render();
    let mut rebooted =
        thalamus_high_water::Config::new(crate::MODULE_ID, &path, crate::high_water::FAMILIES);
    rebooted.boot = Some("another-boot".into());
    let handle = thalamus_high_water::check(&f.store, &rebooted)
        .unwrap()
        .finish(f.store.clone(), crate::high_water::repair)
        .unwrap_or_else(|error| panic!("the open failed on the frozen session: {error}"));
    assert!(handle.report().scrubbed, "{:?}", handle.report());
    assert!(
        render() > before,
        "the frozen session's counters weren't raised"
    );

    let fenced = f
        .store
        .with_conn_fenced(|tx| {
            tx.execute(
                "UPDATE harness_runner_session SET record=record WHERE session_ref=?1",
                [&frozen.r#ref],
            )
            .map(drop)
        })
        .unwrap_err();
    assert!(
        fenced.to_string().contains("session_moving"),
        "the move's fence is gone after the repair: {fenced}"
    );

    crate::high_water::runner_state::settle_lost_sessions(
        &f.store,
        &handle,
        &mut crate::high_water::Transition(&f.runner),
    )
    .unwrap_or_else(|error| panic!("settling the restored sessions failed: {error:?}"));
    assert!(
        f.runner.restore_waits(&frozen.r#ref),
        "the frozen session's repair didn't wait for the move"
    );
}

#[tokio::test]
async fn shutdown_seals_runs_after_a_frozen_move_source() {
    let (f, _, frozen) = idle().await;
    f.runner.set_resume_after_restart(true);
    freeze_opencode2_head(&f.runner, &frozen.r#ref);
    // Shutdown visits session references in sorted order. The running chat
    // must come after the frozen one to catch a premature return.
    let (running, reference) = (0..1000)
        .find_map(|i| {
            let mut running = owner();
            running.identity.session = format!("shutdown-{i}");
            let reference = running.session_ref().unwrap();
            (reference > frozen.r#ref).then_some((running, reference))
        })
        .unwrap();
    let sent = f
        .call(&running, ops::SESSION_SEND, send("Keep running", "running"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let waiting = || {
        f.runner
            .store
            .snapshot(&reference, |tx| {
                let run = tx
                    .run::<crate::runner::RunRecord>(sent["run_id"].as_str().unwrap())?
                    .unwrap();
                assert_eq!(run.state, "active");
                Ok(run.is_waiting_for_restart())
            })
            .unwrap()
    };
    assert!(!waiting());
    f.runner.shutdown().await.unwrap();
    assert!(waiting());
    assert_eq!(
        f.runner.check_move_write(&frozen.r#ref).unwrap_err().code,
        "session_moving"
    );
}

#[tokio::test]
async fn an_ended_private_host_does_not_block_startup_after_a_chat_left() {
    use crate::runner::{held_ends::HOST_GONE_AT_START, store::sealed_moves};
    let (f, _, frozen) = idle().await;
    let reference = frozen.r#ref.as_str();
    let record = f.runner.session(reference).unwrap().unwrap();
    let generation = &record.host.as_ref().unwrap().host.id.0;
    assert!(!record.parked);
    let held = f
        .runner
        .store
        .cuts
        .gate
        .reserve("departed", &[reference])
        .ok()
        .unwrap();
    f.runner
        .store
        .cuts
        .db
        .with_conn_fenced(|tx| {
            sealed_moves::begin(tx, "departed", "the-switch", reference)?;
            sealed_moves::mark_left(tx, "departed", 1)
        })
        .unwrap();
    assert!(f.runner.has_left(reference));
    let settle = async || {
        f.runner
            .park_exited_generation(
                reference,
                &record.key,
                generation,
                HOST_GONE_AT_START,
                &Default::default(),
            )
            .await
    };
    settle().await.unwrap();
    let left = f.runner.session(reference).unwrap().unwrap();
    assert!(!left.parked);
    assert_eq!(&left.host.unwrap().host.id.0, generation);
    assert!(f.runner.check_move_write(reference).is_err());
    drop(held);
    settle().await.unwrap();
    assert!(f.runner.session(reference).unwrap().unwrap().parked);
}

#[tokio::test]
async fn frozen_receipts_do_not_hold_up_other_chats() {
    let (f, _, frozen) = idle().await;
    // The stand-in gives the host a separate delivery name. The freeze
    // must cover that name, as it does on the real host.
    let mut record = f.runner.session(&frozen.r#ref).unwrap().unwrap();
    let Some(ContentLocator::Pi { session, .. }) = &mut record.content else {
        panic!("expected the idle fixture's file locator");
    };
    *session = record.host.as_ref().unwrap().id.0.clone();
    f.runner
        .store
        .write(&frozen.r#ref, |tx| tx.put_session(&record, f.runner.now()))
        .unwrap();
    f.store.with_conn_fenced(|tx| {
        tx.execute("INSERT INTO harness_delivery SELECT 'other-id','other-session',state,receipt,'other','other' FROM harness_delivery LIMIT 1", [])?;
        Ok(())
    }).unwrap();
    freeze_opencode2_head(&f.runner, &frozen.r#ref);
    assert!(f.store.with_read(|conn| conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM harness_delivery d JOIN runner_move_freeze f ON d.session=f.native_session WHERE f.session_ref=?1)",
        [&frozen.r#ref], |row| row.get::<_, bool>(0))).unwrap());
    assert_eq!(f.runner.store.scrub_landed_receipt_text().unwrap(), 1);
    let other: String = f.store.with_read(|conn| conn.query_row(
        "SELECT json_extract(receipt,'$.request.text') FROM harness_delivery WHERE id='other-id'", [], |row| row.get(0))).unwrap();
    assert_eq!(other, "");
    assert_eq!(f.runner.store.scrub_landed_receipt_text().unwrap(), 0);
    cut(&f.runner, "abort", &frozen).await.unwrap();
    assert_eq!(f.runner.store.scrub_landed_receipt_text().unwrap(), 1);
}

#[tokio::test]
async fn an_idle_frozen_session_does_not_block_ending_the_shared_server() {
    use crate::runner::held_ends::{HeldHost, PLUGIN_REPLACED};

    let (f, _, frozen) = idle().await;
    f.runner.set_resume_after_restart(false);
    freeze_opencode2_head(&f.runner, &frozen.r#ref);
    let mut running = owner();
    running.identity.session = "other-head".into();
    let reference = running.session_ref().unwrap();
    assert_ne!(reference, frozen.r#ref);
    let sent = f
        .call(&running, ops::SESSION_SEND, send("Keep running", "running"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let run_id = sent["run_id"].as_str().unwrap();
    let status = async || {
        f.call(&running, ops::RUN_STATUS, json!({"run_id": run_id}))
            .await
            .unwrap()
    };
    assert_eq!(status().await["state"], "active");

    let ended = f
        .runner
        .end_held_runs(&HeldHost::Opencode2, PLUGIN_REPLACED)
        .await
        .unwrap_or_else(|error| panic!("the shared server hand-off failed: {error}"));
    assert_eq!(ended, [run_id]);
    let ended_status = status().await;
    assert_eq!(ended_status["state"], "interrupted");
    assert_eq!(ended_status["reason"], PLUGIN_REPLACED);
    assert_eq!(
        f.runner.check_move_write(&frozen.r#ref).unwrap_err().code,
        "session_moving"
    );
}

/// A frozen session refuses the write that releases its held message bodies, so the
/// watcher's sweep leaves them until the freeze lifts. It doesn't come back to the session on
/// every tick to try again (a committed harness move keeps its source frozen for good).
#[tokio::test]
async fn the_sweep_does_not_revisit_a_frozen_session_to_release_its_bodies() {
    let (f, _, frozen) = idle().await;
    freeze_opencode2_head(&f.runner, &frozen.r#ref);
    let visits = || {
        f.runner
            .sweep_sets
            .lock()
            .unwrap()
            .visits
            .get(frozen.r#ref.as_str())
            .copied()
            .unwrap_or(0)
    };
    f.runner.sweep().await;
    let first = visits();
    for _ in 0..3 {
        f.runner.sweep().await;
    }
    assert!(
        visits() <= first + 1,
        "the frozen session was visited on every tick: {first} then {}",
        visits()
    );
}

#[tokio::test]
async fn writer_first_prepare_sees_committed_work_and_other_activity_stays_open() {
    let (f, _, reference) = idle().await;
    let (holding, held) = std::sync::mpsc::channel();
    let (unblock, blocked) = std::sync::mpsc::channel();
    let (waiting, waited) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        let runner = &f.runner;
        let key = reference.r#ref.as_str();
        let write = scope.spawn(move || {
            runner.store.write(key, |tx| {
                let mut sends: Vec<crate::runner::SendRecord> = tx.sends()?;
                assert_eq!(sends.len(), 1);
                let mut send = sends.pop().expect("the fixture sent one prompt");
                send.state = crate::runner::SendState::Accepted;
                send.delivered = None;
                holding.send(()).unwrap();
                blocked.recv().unwrap();
                tx.put_send(&send.send_id, &send)
            })
        });
        held.recv().unwrap();

        let req = prepare_request(&reference);
        let prepare = scope.spawn(move || {
            on_gate_edge(GateEdge::PrepareWaiting, move || waiting.send(()).unwrap());
            runner.freeze_move_sessions(&req, None)
        });
        waited.recv().unwrap();
        // A separate session can enter and leave while SQLite's writer is occupied.
        drop(runner.move_activity("unrelated", Work::Write).unwrap());
        unblock.send(()).unwrap();
        write.join().unwrap().unwrap();
        let refused = prepare.join().unwrap().unwrap_err();
        assert_eq!(refused.code.as_str(), "busy");
        assert_eq!(
            refused.detail.unwrap()["refs"][0]["reason_code"],
            "send_queued"
        );
        assert!(!runner.store.cuts.gate.has_freezes());
    });
}

#[tokio::test]
async fn prepare_first_refuses_a_queued_writer_before_its_callback_runs() {
    let (f, _, reference) = idle().await;
    let (holding, held) = std::sync::mpsc::channel();
    let (unblock, blocked) = std::sync::mpsc::channel();
    let (waiting, waited) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        let runner = &f.runner;
        let req = prepare_request(&reference);
        let prepare = scope.spawn(move || {
            on_gate_edge(GateEdge::PrepareChecked, move || {
                holding.send(()).unwrap();
                blocked.recv().unwrap();
            });
            runner.freeze_move_sessions(&req, None)
        });
        held.recv().unwrap();
        assert!(
            runner.check_move_write(&reference.r#ref).is_ok(),
            "admission is not frozen yet"
        );
        let key = reference.r#ref.as_str();
        let write = scope.spawn(move || {
            on_gate_edge(GateEdge::WriterWaiting, move || waiting.send(()).unwrap());
            runner
                .store
                .write::<()>(key, |_| panic!("a queued writer ran after prepare"))
        });
        waited.recv().unwrap();
        unblock.send(()).unwrap();
        prepare.join().unwrap().unwrap();
        assert_eq!(
            Refusal::from(write.join().unwrap().unwrap_err()).code,
            "session_moving"
        );
    });
}

#[tokio::test]
async fn a_rolled_back_freeze_reopens_admission() {
    let (f, _, reference) = idle().await;
    f.store
        .with_conn_fenced(|tx| {
            tx.execute_batch(
                "CREATE TRIGGER test_fail_freeze BEFORE INSERT ON runner_move_freeze
         BEGIN SELECT RAISE(ABORT, 'no freeze row'); END;",
            )
        })
        .unwrap();
    let refusal = f
        .runner
        .freeze_move_sessions(&prepare_request(&reference), None)
        .unwrap_err();
    assert_eq!(refusal.code.as_str(), "unavailable");
    assert!(!f.runner.store.cuts.gate.has_freezes());
    assert_eq!(
        cut(&f.runner, "status", &reference).await.unwrap(),
        json!({"step":"none"})
    );
    f.runner.store.write(&reference.r#ref, |_| Ok(())).unwrap();
}

#[tokio::test]
async fn an_open_idle_watch_does_not_block_prepare() {
    let (f, binding, reference) = idle_export().await;
    let _producer = stream(&f, &Arc::new(StandInDoor::new()), &reference).await;
    let mut watch = f
        .runner
        .subscribe(&binding, &json!({"from":"start"}))
        .await
        .unwrap();
    while !f.runner.poll(&mut watch).unwrap().is_empty() {}
    let mut waiting = Box::pin(f.runner.next_events(&mut watch));
    assert!(futures_util::poll!(&mut waiting).is_pending());
    assert_eq!(
        cut(&f.runner, "prepare", &reference).await.unwrap()["items"][0]["frozen"],
        true
    );
    assert!(futures_util::poll!(&mut waiting).is_pending());
    cut(&f.runner, "abort", &reference).await.unwrap();
}

/// What a program writes as it ends belongs into the cut. After it, the copy that stays here
/// has to stay as the cut says, or the chat can't be moved back to it.
#[tokio::test]
async fn an_idle_chats_own_process_ends_before_its_history_is_cut() {
    let (f, binding, reference) = idle_export().await;
    // An agent's chat, whose process otherwise stays for half an hour.
    *f.host.idle_heads.lock().unwrap() = Some(std::time::Duration::from_secs(1_800));
    let mut record = f.runner.session(&reference.r#ref).unwrap().unwrap();
    record.head = true;
    f.runner
        .store
        .write(&reference.r#ref, |tx| {
            tx.put_session(&record, f.runner.now())
        })
        .unwrap();
    let _producer = stream(&f, &Arc::new(StandInDoor::new()), &reference).await;
    let own = vec![reference.r#ref.clone()];
    assert_eq!(f.host.running_processes(), own);
    let (host, running) = (f.host.clone(), Arc::new(std::sync::Mutex::new(None)));
    let at_cut = running.clone();
    on_gate_edge(GateEdge::PrepareWaiting, move || {
        *at_cut.lock().unwrap() = Some(host.running_processes());
    });
    cut(&f.runner, "prepare", &reference).await.unwrap();
    assert_eq!(*running.lock().unwrap(), Some(Vec::new()));

    // A move that was given up leaves a chat whose next message starts the process again.
    cut(&f.runner, "abort", &reference).await.unwrap();
    f.call(&binding, ops::SESSION_SEND, send("Second turn", "second"))
        .await
        .unwrap();
    f.handover_finished(&reference.r#ref).await;
    assert_eq!(f.host.running_processes(), own);
}

/// Who moves a chat hears soon that somebody else is at work on it, and the chat stays as it was.
#[tokio::test]
async fn a_move_doesnt_wait_without_an_end_for_who_works_on_the_chat() {
    let (f, _, reference) = idle_export().await;
    *f.host.idle_heads.lock().unwrap() = Some(std::time::Duration::from_secs(1_800));
    let _producer = stream(&f, &Arc::new(StandInDoor::new()), &reference).await;
    let own = vec![reference.r#ref.clone()];

    let work = f.runner.lock(&reference.r#ref).await;
    tokio::time::pause();
    let refused = cut(&f.runner, "prepare", &reference).await.unwrap_err();
    tokio::time::resume();
    assert_eq!(refused.code.as_str(), "unavailable");
    assert!(!f.runner.store.cuts.gate.has_freezes());
    assert_eq!(f.host.running_processes(), own);

    drop(work);
    cut(&f.runner, "prepare", &reference).await.unwrap();
    assert!(f.host.running_processes().is_empty());
}

async fn start() -> (Fixture, Binding, Ref) {
    let (f, binding, reference, _) = start_with_receipt().await;
    (f, binding, reference)
}

async fn start_with_receipt() -> (Fixture, Binding, Ref, Value) {
    let f = fixture();
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    let receipt = Box::pin(f.call(&binding, ops::SESSION_SEND, send("First turn", "first")))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    let mut record = f.runner.session(&reference).unwrap().unwrap();
    record.launch.agent = Some("move-test-head".into());
    f.runner
        .store
        .write(&reference, |tx| tx.put_session(&record, f.runner.now()))
        .unwrap();
    (
        f,
        binding,
        Ref::new("opencode2-session", reference),
        receipt,
    )
}

#[tokio::test]
async fn busy_names_the_active_runs_wire_id() {
    let (f, binding, reference, receipt) = start_with_receipt().await;
    let busy = cut(&f.runner, "busy", &reference).await.unwrap();
    let entry = &busy["refs"][0];
    assert_eq!(entry["reason_code"], "run_active");
    assert_eq!(entry["detail"]["run_id"], receipt["run_id"]);
    assert!(entry["detail"]["run_id"].is_string());
    let status = f
        .call(
            &binding,
            ops::RUN_STATUS,
            json!({"run_id":entry["detail"]["run_id"]}),
        )
        .await
        .unwrap();
    assert_eq!(status["state"], "active");
}

async fn idle() -> (Fixture, Binding, Ref) {
    let (f, binding, reference) = start().await;
    f.host.answer(&f.host.only(), "Hello");
    f.observe(&reference.r#ref).await;
    let file = f._dir.path().join("stream-test.jsonl");
    std::fs::write(&file, b"{\"a\":1}\n").unwrap();
    let mut record = f.runner.session(&reference.r#ref).unwrap().unwrap();
    record.content = Some(ContentLocator::Pi {
        file,
        session: record.session.clone(),
    });
    f.runner
        .store
        .write(&reference.r#ref, |tx| {
            tx.put_session(&record, f.runner.now())
        })
        .unwrap();
    (f, binding, reference)
}

pub async fn idle_export() -> (Fixture, Binding, Ref) {
    let (f, binding, reference) = idle().await;
    // The stand-in host doesn't resolve output references after the turn.
    f.runner
        .store
        .write(&reference.r#ref, |tx| {
            for (mid, _) in tx.owed_output_refs()? {
                tx.finish_output_ref_request(&mid)?;
            }
            Ok(())
        })
        .unwrap();
    (f, binding, reference)
}

pub async fn stream(
    f: &Fixture,
    door: &Arc<StandInDoor>,
    reference: &Ref,
) -> agent_streams::Producer {
    let producer = start_stream(f, door.clone());
    wait_for_first_fill(f, &producer, reference).await;
    producer
}

fn start_stream(
    f: &Fixture,
    door: Arc<dyn agent_streams::door::Transport>,
) -> agent_streams::Producer {
    start_stream_with(f, door, Arc::new(FileHosts("fixture".into())))
}

fn start_stream_with(
    f: &Fixture,
    door: Arc<dyn agent_streams::door::Transport>,
    hosts: Arc<dyn producer::Hosts>,
) -> agent_streams::Producer {
    let producer = producer::spawn(producer::Parts {
        store: f.store.clone(),
        door,
        heads: Arc::new(producer::RunnerHeads::new(f.store.clone(), &f.runner)),
        hosts,
        pacing: Pacing::default(),
        restored: false,
        naming: agent_streams::ContainerNaming::SessionRef,
        stops: Arc::new(|_| {}),
    })
    .unwrap();
    f.runner.set_move_cover(producer.cover.clone());
    producer
}

async fn wait_for_first_fill(f: &Fixture, producer: &agent_streams::Producer, reference: &Ref) {
    let record = f.runner.session(&reference.r#ref).unwrap().unwrap();
    let head = producer::head_of(&reference.r#ref, &record).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            match producer.cover.session(head.clone()).await {
                Ok(_) => break,
                Err(error) if error.code == producer::STREAM_NOT_READY => {
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
                Err(error) => panic!("the fixture's first fill stopped: {error}"),
            }
        }
    })
    .await
    .expect("the fixture's first fill did not finish");
}

pub async fn cut(runner: &Runner, op: &str, reference: &Ref) -> Result<Value, ErrorBody> {
    runner
        .agent_data(request(op, std::slice::from_ref(reference)))
        .await
}

pub async fn assert_send_refused(f: &Fixture, binding: &Binding) {
    let refusal = Box::pin(f.call(
        binding,
        ops::SESSION_SEND,
        send("Cannot be written", "frozen"),
    ))
    .await
    .unwrap_err();
    assert_eq!(
        json!(refusal),
        json!({
            "code": "session_moving",
            "message": "This agent is being moved between computers or between harnesses. Try again when the move is complete.",
            "detail": {"cutId": CUT,"causes":[{
                "code":"chat_moving","group":"wait","module":"llm-runner","started":"no"
            }]},
        }),
    );
}

#[tokio::test]
async fn backup_restore_thaws_a_chat_and_it_can_make_a_new_move() {
    let (mut f, binding, reference) = idle_export().await;
    let door = Arc::new(StandInDoor::uploading());
    let producer = stream(&f, &door, &reference).await;
    cut(&f.runner, "prepare", &reference).await.unwrap();
    cut(&f.runner, "export", &reference).await.unwrap();
    assert_send_refused(&f, &binding).await;
    drop(producer);
    let now = f.runner.now();
    super::super::from_backup::end_open_work(&f.store, now).unwrap();
    super::super::from_backup::end_open_moves_except(
        &f.store,
        f._dir.path(),
        now,
        &Default::default(),
    )
    .unwrap();
    f.restart();
    f.runner.check_move_write(&reference.r#ref).unwrap();
    // The test journal backs the move stream, not the stand-in's live message intake.
    let mut record = f.runner.session(&reference.r#ref).unwrap().unwrap();
    let journal = record.content.take();
    f.runner
        .store
        .write(&reference.r#ref, |tx| tx.put_session(&record, now))
        .unwrap();
    f.store
        .with_conn_fenced(|tx| {
            tx.execute(
                "DELETE FROM harness_runner_content_source WHERE session_ref=?1",
                [&reference.r#ref],
            )
        })
        .unwrap();
    // The chat's agent lives here, so residence doesn't hold it back after the restore.
    f.call(
        &binding,
        ops::SESSION_SEND,
        send("After restore", "after-restore"),
    )
    .await
    .unwrap();
    f.handover_finished(&reference.r#ref).await;
    f.host.answer(&f.host.only(), "Hello again");
    f.observe(&reference.r#ref).await;
    let mut record = f.runner.session(&reference.r#ref).unwrap().unwrap();
    record.content = journal;
    f.runner
        .store
        .write(&reference.r#ref, |tx| {
            tx.put_session(&record, f.runner.now())?;
            for (mid, _) in tx.owed_output_refs()? {
                tx.finish_output_ref_request(&mid)?;
            }
            Ok(())
        })
        .unwrap();
    let _producer = stream(&f, &door, &reference).await;
    let params = json!({"cutId":"fedcba9876543210fedcba9876543210", "refs":[reference]});
    for op in ["prepare", "export"] {
        let req = Request::decode(&format!("agent_data.{op}"), &params).unwrap();
        assert_eq!(
            f.runner.agent_data(req).await.unwrap()["items"][0]["sessionRef"],
            reference.r#ref
        );
    }
}

#[tokio::test]
async fn release_turns_the_freeze_into_a_durable_hidden_tombstone() {
    let (mut f, binding, reference) = idle_export().await;
    let door = Arc::new(StandInDoor::uploading());
    let producer = stream(&f, &door, &reference).await;
    let holder = "14".repeat(16);
    let request = Request::decode(
        "agent_data.release",
        &json!({"cutId":CUT,"refs":[reference],"holder":"receiver-author","holderBox":holder}),
    )
    .unwrap();
    let error = f.runner.agent_data(request.clone()).await.unwrap_err();
    assert_eq!(error.code, RefusalCode::CutUnknown);
    cut(&f.runner, "prepare", &reference).await.unwrap();
    let exported = cut(&f.runner, "export", &reference).await.unwrap();
    door.seal_for_move(
        CUT,
        &reference.r#ref,
        exported["items"][0]["endOffset"].as_u64().unwrap(),
    );
    let busy = Request::decode("agent_data.busy", &json!({"refs":[reference]})).unwrap();
    assert_eq!(
        f.runner.agent_data(busy.clone()).await.unwrap()["refs"][0]["state"],
        "busy",
        "a frozen chat is still on its way"
    );
    assert_eq!(
        f.runner.agent_data(request.clone()).await.unwrap(),
        json!({"enforced":true})
    );
    let idle = json!({"refs":[{"state":"idle"}]});
    assert_eq!(f.runner.agent_data(busy.clone()).await.unwrap(), idle);
    drop(producer);
    f.restart();
    assert_eq!(
        f.runner.agent_data(busy).await.unwrap(),
        idle,
        "the copy that stayed here isn't in use, so the chat can come back"
    );
    assert_eq!(
        cut(&f.runner, "status", &reference).await.unwrap(),
        json!({"step":"released"})
    );
    assert_eq!(
        f.runner.agent_data(request).await.unwrap(),
        json!({"enforced":true})
    );
    let refusal = Box::pin(f.call(
        &binding,
        ops::SESSION_SEND,
        send("Cannot be written", "frozen"),
    ))
    .await
    .unwrap_err();
    assert_eq!(
        refusal.code,
        cortexkit_role_llm_runner::errors::SESSION_HELD_ELSEWHERE
    );
    assert_eq!(refusal.detail, Some(json!({"holder":holder})));
    assert!(!f
        .runner
        .store
        .session_refs()
        .unwrap()
        .contains(&reference.r#ref));
    let sql = f
        .store
        .with_conn_fenced(|tx| {
            tx.execute(
                "UPDATE harness_runner_session SET record=record WHERE session_ref=?1",
                [&reference.r#ref],
            )
        })
        .unwrap_err();
    assert!(sql.to_string().contains("session_held_elsewhere"), "{sql}");
    assert!(Journal(f.store.clone())
        .suspended()
        .unwrap()
        .contains(&reference.r#ref));
}

#[tokio::test]
async fn diverged_uses_only_the_named_cut_and_durable_closed_position() {
    use crate::agent_data::receive::{Receiver, TestInventory};
    let (f, _, reference) = idle_export().await;
    let door = Arc::new(StandInDoor::uploading());
    let _producer = stream(&f, &door, &reference).await;
    cut(&f.runner, "prepare", &reference).await.unwrap();
    let exported = cut(&f.runner, "export", &reference).await.unwrap();
    let end = exported["items"][0]["endOffset"].as_u64().unwrap();
    f.runner
        .agent_data(
            Request::decode(
                "agent_data.release",
                &json!({"cutId":CUT,"refs":[reference],"archive":"20".repeat(16)}),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    f.runner.set_move_receiver(Receiver::new(
        f._dir.path(),
        door.clone(),
        Arc::new(TestInventory {
            roots: Vec::new(),
            resolves: "the-project",
        }),
        None,
    ));
    let incoming = "21".repeat(16);
    let diverged = Request::decode(
        "agent_data.diverged",
        &json!({"cutId":incoming,"refs":[reference]}),
    )
    .unwrap();
    assert_eq!(
        f.runner
            .agent_data(diverged.clone())
            .await
            .unwrap_err()
            .code,
        RefusalCode::CutNotReady
    );
    door.seal_for_move(&incoming, &reference.r#ref, end);
    assert_eq!(
        f.runner.agent_data(diverged.clone()).await.unwrap(),
        json!({"refs":[{"state":"at_cut"}]})
    );
    door.misreport_cut_digest(&incoming, &reference.r#ref);
    assert_eq!(
        f.runner.agent_data(diverged.clone()).await.unwrap(),
        json!({"refs":[{"state":"advanced"}]})
    );
    let extended = Door::new(door.clone())
        .admit(&reference.r#ref, end, b"new remote bytes")
        .await
        .unwrap()
        .durable_offset;
    door.seal_for_move(&incoming, &reference.r#ref, extended);
    assert_eq!(
        f.runner.agent_data(diverged).await.unwrap(),
        json!({"refs":[{"state":"at_cut"}]})
    );
}

#[tokio::test]
async fn a_closed_copy_rebuild_unlocks_during_stop_and_refuses_a_changed_target() {
    let (f, _, reference) = idle_export().await;
    let key = reference.r#ref.as_str();
    let (reached, stopping) = tokio::sync::oneshot::channel();
    let (resume, paused) = tokio::sync::oneshot::channel();
    *f.host.pause_next_stop.lock().unwrap() = Some((reached, paused));

    let stop = f.runner.stop_closed_for_rebuild(key, true);
    tokio::pin!(stop);
    tokio::select! {
        result = &mut stop => panic!("the native stop was not reached: {result:?}"),
        reached = stopping => reached.unwrap(),
    }
    let access = f.runner.lock(key);
    tokio::pin!(access);
    let std::task::Poll::Ready(guard) = futures_util::poll!(&mut access) else {
        panic!("the closed copy's lock was held during native stop");
    };
    f.runner
        .store
        .write(key, |tx| tx.set_parking_flags(true, false))
        .unwrap();
    drop(guard);
    resume.send(()).unwrap();
    let refusal = stop.await.unwrap_err();
    assert_eq!(refusal.code, RefusalCode::Unavailable);
    assert_eq!(
        refusal.message,
        "the closed copy changed during native stop; repeat activate"
    );
}

/// The OpenCode 2 server on the computer that closed a copy: it still holds the closed
/// native session, so a reopen finds it and nothing is imported into it.
struct ClosedServer(String);

#[async_trait::async_trait]
impl crate::agent_data::receive::Server for ClosedServer {
    async fn version(&self) -> Result<String, ErrorBody> {
        Ok("2.4.3".into())
    }

    async fn session_info(&self, native: &str) -> Result<Option<Value>, ErrorBody> {
        assert_eq!(native, self.0);
        Ok(Some(json!({"id": native})))
    }

    async fn import(&self, _: std::fs::File, _: u64) -> Result<Value, ErrorBody> {
        panic!("a reopened copy is never imported again")
    }

    async fn remove(&self, _: &str) -> Result<(), ErrorBody> {
        panic!("a reopened copy is never removed")
    }

    async fn messages(
        &self,
        _: &str,
        _: Option<&str>,
    ) -> Result<(Vec<Box<serde_json::value::RawValue>>, Option<String>), ErrorBody> {
        panic!("a reopened copy is never read back")
    }
}

struct ClosedHost(Arc<ClosedServer>);

#[async_trait::async_trait]
impl crate::agent_data::receive::Host for ClosedHost {
    async fn connect(&self) -> Result<crate::agent_data::receive::Connected, ErrorBody> {
        Ok(crate::agent_data::receive::Connected::OpenCode(
            self.0.clone(),
        ))
    }
}

/// The stream's view of that server: the session's info and the version it runs.
struct ServerHosts;

#[async_trait::async_trait]
impl producer::Hosts for ServerHosts {
    async fn session_info(&self, _server: &str, native: &str) -> Result<Option<Vec<u8>>, String> {
        Ok(Some(json!({"id": native}).to_string().into_bytes()))
    }

    async fn version(&self, _: &Head) -> Option<String> {
        Some("2.4.3".into())
    }
}

#[tokio::test]
async fn a_restore_on_the_computer_that_wrote_the_archive_reopens_its_closed_copy() {
    restore_where_the_archive_was_written(false).await;
}

/// An agent in a project without folders works in the folder that Prefrontal keeps for it.
/// Nobody approved that one, and its chat comes back all the same.
#[tokio::test]
async fn a_restore_reopens_the_chat_of_an_agent_whose_project_has_no_folders() {
    restore_where_the_archive_was_written(true).await;
}

async fn restore_where_the_archive_was_written(own_folder: bool) {
    use crate::agent_data::receive::{test_root, Receiver, TestInventory, TestWithoutFolders};
    use crate::agent_streams::{cursor::Cursors, ContainerNaming};
    let (f, _, reference) = idle_export().await;
    let key = reference.r#ref.as_str();
    let home = std::fs::canonicalize(f._dir.path()).unwrap();
    let project = home.join(if own_folder {
        "prefrontal/agents/agent-1/workspace"
    } else {
        "project"
    });
    std::fs::create_dir_all(&project).unwrap();
    std::fs::write(project.join("notes.md"), "kept").unwrap();
    let data = home.join("thalamus-harness");
    std::fs::create_dir(&data).unwrap();
    let registry: Arc<dyn crate::agent_data::receive::Registry> = if own_folder {
        Arc::new(TestWithoutFolders)
    } else {
        Arc::new(TestInventory {
            roots: vec![test_root(&project, "bound")],
            resolves: "the-project",
        })
    };
    // The session lives on an OpenCode 2 server, whose runner state names its agent and
    // host version as every real move's does.
    let server = f._dir.path().join("opencode-server");
    let database = crate::agent_streams::sources::opencode2_database(server.to_str().unwrap());
    std::fs::create_dir_all(database.parent().unwrap()).unwrap();
    rusqlite::Connection::open(&database)
        .unwrap()
        .execute_batch(
            "CREATE TABLE session_message (id TEXT PRIMARY KEY, session_id TEXT NOT NULL,
               type TEXT NOT NULL, seq INTEGER NOT NULL, time_created INTEGER NOT NULL,
               time_updated INTEGER NOT NULL, data TEXT NOT NULL);
             CREATE TABLE session_part (message_id TEXT NOT NULL, session_id TEXT NOT NULL,
               ordinal INTEGER NOT NULL, type TEXT NOT NULL, call_id TEXT,
               time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL, data TEXT NOT NULL,
               PRIMARY KEY(message_id, ordinal));
             CREATE TABLE blob_ref (session_id TEXT NOT NULL, message_id TEXT NOT NULL,
               hash TEXT NOT NULL, seq INTEGER NOT NULL, PRIMARY KEY(session_id, message_id, hash));
             CREATE TABLE blob (hash TEXT PRIMARY KEY, mime TEXT NOT NULL, bytes INTEGER NOT NULL,
               width INTEGER, height INTEGER, data BLOB NOT NULL, time_created INTEGER NOT NULL);",
        )
        .unwrap();
    let mut record = f.runner.session(key).unwrap().unwrap();
    record.launch.agent = Some("agent-1".into());
    record.content = Some(ContentLocator::Opencode2 {
        session: record.session.clone(),
        server: server.to_str().unwrap().into(),
    });
    record.project_root = project.to_str().unwrap().into();
    f.runner
        .store
        .write(key, |tx| tx.put_session(&record, f.runner.now()))
        .unwrap();
    let door = Arc::new(StandInDoor::uploading());
    let producer = start_stream_with(&f, door.clone(), Arc::new(ServerHosts));
    wait_for_first_fill(&f, &producer, &reference).await;
    cut(&f.runner, "prepare", &reference).await.unwrap();
    let exported = cut(&f.runner, "export", &reference).await.unwrap();
    let end = exported["items"][0]["endOffset"].as_u64().unwrap();
    // The archive is sealed under this cut, which `release` closes the local copy with.
    f.runner
        .agent_data(
            Request::decode(
                "agent_data.release",
                &json!({"cutId":CUT,"refs":[reference],"archive":"20".repeat(16)}),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    drop(producer);
    let cursors = Cursors::for_naming(f.store.clone(), ContainerNaming::SessionRef).unwrap();
    let closed_cursor = cursors
        .load(key)
        .unwrap()
        .expect("the closed copy's cursor");
    f.runner.set_move_receiver(Receiver::new(
        &data,
        door.clone(),
        registry,
        Some(Arc::new(ClosedHost(Arc::new(ClosedServer(
            record.session.clone(),
        ))))),
    ));
    let restore = "22".repeat(16);
    door.seal_for_move(&restore, key, end);
    let step = |op: &str, source: Option<&str>| {
        let mut params = json!({"cutId":restore,"refs":[reference]});
        if let Some(source) = source {
            params["sourceCutId"] = json!(source);
        }
        Request::decode(&format!("agent_data.{op}"), &params).unwrap()
    };
    assert_eq!(
        f.runner.agent_data(step("diverged", None)).await.unwrap(),
        json!({"refs":[{"state":"at_cut"}]})
    );
    // Only the copy closed under the archive's own cut is reopened.
    let other = "23".repeat(16);
    f.runner
        .agent_data(step("import", Some(&other)))
        .await
        .unwrap_err();
    assert!(f
        .store
        .with_read(|conn| cuts::is_closed(conn, key))
        .unwrap());
    let payload_reads = door.cut_payload_reads();
    let imported = f
        .runner
        .agent_data(step("import", Some(CUT)))
        .await
        .unwrap();
    assert_eq!(imported["items"][0]["endOffset"], end);
    // The computer lost power while the chat was away. The start after it put off the repair of
    // the closed copy, and the mark keeps every chat that has it from moving.
    let marked = |count: i64| {
        let sql = "SELECT COUNT(*) FROM high_water_affected WHERE owner='runner' AND subject=?1";
        let found: i64 = f
            .store
            .with_read(|conn| conn.query_row(sql, [key], |row| row.get(0)))
            .unwrap();
        assert_eq!(found, count);
        assert_eq!(f.runner.restore_waits(key), count == 1);
    };
    f.store
        .with_conn_fenced(|tx| {
            tx.execute_batch(
                "CREATE TABLE IF NOT EXISTS high_water_affected (owner TEXT NOT NULL,
                 subject TEXT NOT NULL, generation INTEGER NOT NULL, PRIMARY KEY(owner,subject))",
            )?;
            tx.execute(
                "INSERT INTO high_water_affected VALUES ('runner',?1,6)",
                [key],
            )
        })
        .unwrap();
    let lost = crate::high_water::runner_state::LostSession {
        session: key.to_owned(),
        generation: 6,
        tag_floor: 0,
        notice_seq_floor: 0,
    };
    f.runner.restore_lost(&lost).unwrap();
    marked(1);
    let offline = database.with_extension("offline");
    std::fs::rename(&database, &offline).unwrap();
    let refused = f
        .runner
        .agent_data(step("activate", Some(CUT)))
        .await
        .unwrap_err();
    assert_eq!(refused.code, RefusalCode::Unavailable);
    assert!(f
        .store
        .with_read(|conn| cuts::is_closed(conn, key))
        .unwrap());
    std::fs::rename(offline, database).unwrap();
    // The module started since the chat went away. That start left the closed copy alone.
    f.runner.recover().await.unwrap();
    f.runner.recovery_ready(key).unwrap();
    assert_eq!(
        f.runner
            .agent_data(step("activate", Some(CUT)))
            .await
            .unwrap(),
        json!({})
    );
    // Its host doesn't have the chat either, until a recovery hands it over.
    assert_eq!(
        f.runner.recovery_ready(key).unwrap_err().code,
        cortexkit_role_llm_runner::errors::TRANSIENT
    );
    assert_eq!(
        door.cut_payload_reads(),
        payload_reads,
        "the restore downloaded the archive instead of reopening the closed copy"
    );
    let status = |cut: &str| {
        f.runner.agent_data(
            Request::decode(
                "agent_data.status",
                &json!({"cutId":cut,"refs":[reference]}),
            )
            .unwrap(),
        )
    };
    assert_eq!(status(&restore).await.unwrap(), json!({"step":"activated"}));
    assert_eq!(status(CUT).await.unwrap(), json!({"step":"released"}));
    marked(0);
    assert!(!f
        .store
        .with_read(|conn| cuts::is_closed(conn, key))
        .unwrap());
    assert_eq!(cursors.load(key).unwrap().unwrap(), closed_cursor);
    f.runner.check_move_write(key).unwrap();
    let back = f.runner.session(key).unwrap().unwrap();
    assert_eq!(back.project_root, project.to_str().unwrap());
    let kept = std::fs::read_to_string(project.join("notes.md")).unwrap();
    assert_eq!(kept, "kept");
}

#[tokio::test]
async fn freeze_backstops_runner_ledger_compaction_shim_and_tag_writers() {
    let (f, binding, reference) = idle_export().await;
    let door = Arc::new(StandInDoor::new());
    let _producer = stream(&f, &door, &reference).await;
    cut(&f.runner, "prepare", &reference).await.unwrap();
    let record = f.runner.session(&reference.r#ref).unwrap().unwrap();
    let runner_writer = f.runner.store.write(&reference.r#ref, |_| Ok(()));
    assert_eq!(
        Refusal::from(runner_writer.unwrap_err()).code,
        "session_moving"
    );
    for (table, key, addressed_as) in [
        ("harness_delivery", "session", &record.session),
        ("harness_adapter_checkpoint", "session", &record.session),
        ("harness_shim_cursor", "session", &record.session),
        ("runner_compaction_session", "session_ref", &reference.r#ref),
        ("harness_runner_window_tag", "session_ref", &reference.r#ref),
        ("harness_runner_tool_call", "session_ref", &reference.r#ref),
    ] {
        assert_ne!(addressed_as, "");
        // A bypass writer need not have an existing row. Its attempted first insert
        // must be blocked by the move fence, not by a later table constraint.
        let attempted = f.store.with_conn_fenced(|tx| {
            tx.execute(
                &format!("INSERT INTO {table} ({key}) VALUES (?1)"),
                [addressed_as],
            )
        });
        assert!(
            attempted
                .unwrap_err()
                .to_string()
                .contains("session_moving"),
            "{table}"
        );
    }
    let view = br#"{"method":"session.apply_view","params":{}}"#;
    assert_eq!(
        Box::pin(f.runner.dispatch(&binding, view))
            .await
            .unwrap_err()
            .code,
        "session_moving"
    );
    std::fs::remove_file(f._dir.path().join("stream-test.jsonl")).unwrap();
    let restorer = agent_streams::Restorer::new(f.store.clone(), door, &f.runner, None)
        .unwrap()
        .with_move_cursors(f.store.clone())
        .unwrap();
    let refused = restorer
        .run(agent_streams::RestoreRequest {
            dry_run: false,
            sessions: Some(vec![reference.r#ref.clone()]),
        })
        .await
        .unwrap();
    assert_eq!(refused["sessions"][0]["refused"]["code"], "session_moving");
    cut(&f.runner, "abort", &reference).await.unwrap();
    f.store
        .with_conn_fenced(|tx| {
            tx.execute(
                "INSERT INTO harness_shim_cursor (session) VALUES (?1)",
                [&record.session],
            )
        })
        .map(drop)
        .unwrap_or_else(|error| {
            let error = error.to_string();
            assert!(!error.contains("session_moving"), "still fenced: {error}");
        });
}

#[tokio::test]
async fn busy_names_compaction_and_tool_requests_in_flight() {
    let (f, _, reference) = idle().await;
    for (work, code) in [
        (Work::Compaction, "compaction_wait"),
        (Work::Tool, "tool_call_in_flight"),
    ] {
        let activity = f.runner.move_activity(&reference.r#ref, work).unwrap();
        let busy = cut(&f.runner, "busy", &reference).await.unwrap();
        assert_eq!(busy["refs"][0]["reason_code"], code);
        assert!(busy["refs"][0].get("detail").is_none());
        drop(activity);
    }
    assert_eq!(
        cut(&f.runner, "busy", &reference).await.unwrap(),
        json!({"refs":[{"state":"idle"}]})
    );
}

#[tokio::test]
async fn busy_and_prepare_distinguish_a_user_command_from_its_policy() {
    let (f, _, reference) = idle().await;
    f.runner
        .store
        .write(&reference.r#ref, |tx| tx.reset_user_commands(true))
        .unwrap();
    assert_eq!(
        cut(&f.runner, "busy", &reference).await.unwrap(),
        json!({"refs":[{"state":"idle"}]})
    );
    f.store.with_conn_fenced(|tx| {
        tx.execute("INSERT INTO harness_runner_user_command VALUES (?1,'invoke:pending','call','{}',NULL)", [&reference.r#ref])
    }).unwrap();
    let busy = cut(&f.runner, "busy", &reference).await.unwrap();
    assert_eq!(busy["refs"][0]["reason_code"], "command_pending");
    let error = cut(&f.runner, "prepare", &reference).await.unwrap_err();
    assert_eq!(error.code, RefusalCode::Busy);
    assert_eq!(
        error.detail.unwrap()["refs"][0]["reason_code"],
        "command_pending"
    );
    f.runner.check_move_write(&reference.r#ref).unwrap();
}

#[tokio::test]
async fn prepare_appends_runner_state_to_the_session_ref_only_after_its_first_fill() {
    let (f, _, reference) = idle_export().await;
    let door = Arc::new(StandInDoor::new());
    door.stall("session.cover");
    let producer = start_stream(&f, door.clone());
    let named = agent_streams::cursor::Cursors::for_naming(
        f.store.clone(),
        agent_streams::ContainerNaming::SessionRef,
    )
    .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while door.held() == 0 {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the first fill did not reach cover");
    let first = named.load(&reference.r#ref).unwrap().unwrap();
    assert!(first.end > 0);
    assert_eq!(first.first_fill_end, None);

    let record = f.runner.session(&reference.r#ref).unwrap().unwrap();
    let head = producer::head_of(&reference.r#ref, &record).unwrap();
    let snapshot = f.runner.move_snapshot_for_test(&reference.r#ref);
    let admits = door.records(&reference.r#ref);
    let refused = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        producer.cover.runner_state(head, CUT, None, snapshot),
    )
    .await
    .expect("the runner-state write waited for the unfinished fill rather than refusing")
    .expect_err("the runner-state write accepted an unfinished first fill");
    assert_eq!(refused.code, "unavailable");
    assert_eq!(
        refused.message,
        "the session-ref stream is not ready for export"
    );
    assert_eq!(door.records(&reference.r#ref), admits);

    door.release("session.cover");
    wait_for_first_fill(&f, &producer, &reference).await;
    let prepared: PrepareReply =
        serde_json::from_value(cut(&f.runner, "prepare", &reference).await.unwrap()).unwrap();
    let [item] = prepared.items.as_slice() else {
        panic!("expected one prepared item")
    };
    assert_eq!(item.session_ref, reference.r#ref);
    let snapshot = f.runner.move_snapshot_for_test(&reference.r#ref);
    let cursor = named.load(&reference.r#ref).unwrap().unwrap();
    assert_eq!(cursor.container, item.session_ref);
    assert_eq!(cursor.first_fill_end, Some(first.end));
    // Prepare's end is the end of its runner-state frame, the last bytes written.
    assert_eq!(cursor.end, item.end_offset);
    assert_eq!(door.records(&reference.r#ref).last().unwrap().1, cursor.end);
    assert_state_frame(&door, &reference, item.end_offset, &snapshot);
    let exported = cut(&f.runner, "export", &reference).await.unwrap();
    assert_eq!(exported["items"][0]["endOffset"], item.end_offset);
    assert_eq!(door.records(&reference.r#ref).last().unwrap().1, cursor.end);
    assert!(door
        .records(&agent_streams::container_ref(&reference.r#ref))
        .is_empty());
}

#[tokio::test]
async fn export_confirms_prepares_end_and_replays_without_touching_engram() {
    let (mut f, _, reference) = idle_export().await;
    let door = Arc::new(StandInDoor::new());
    let producer = stream(&f, &door, &reference).await;
    let prepared: PrepareReply =
        serde_json::from_value(cut(&f.runner, "prepare", &reference).await.unwrap()).unwrap();
    let expected = f.runner.move_snapshot_for_test(&reference.r#ref);
    assert_eq!(f.runner.move_snapshot_for_test(&reference.r#ref), expected);
    let engram_calls = || {
        [
            "session.admit",
            "session.cover",
            "session.digest",
            "session.offsets",
        ]
        .map(|method| door.calls(method))
    };
    let before = engram_calls();

    let first = cut(&f.runner, "export", &reference).await.unwrap();
    assert_eq!(
        first,
        json!({"items":[{"sessionRef":reference.r#ref,"endOffset":prepared.items[0].end_offset}]})
    );
    assert_eq!(engram_calls(), before);
    assert_state_frame(&door, &reference, prepared.items[0].end_offset, &expected);

    drop(producer);
    f.restart();
    assert_eq!(
        cut(&f.runner, "status", &reference).await.unwrap(),
        json!({"step":"exported"})
    );
    assert_eq!(cut(&f.runner, "export", &reference).await.unwrap(), first);
    let different = f
        .runner
        .agent_data(request("export", &[]))
        .await
        .unwrap_err();
    assert_eq!(different.code, RefusalCode::IdReused);
    assert_state_frame(&door, &reference, prepared.items[0].end_offset, &expected);
}

#[tokio::test]
async fn export_refuses_a_cut_without_its_own_freeze() {
    let (f, _, reference) = idle_export().await;
    let door = Arc::new(StandInDoor::new());
    let _producer = stream(&f, &door, &reference).await;
    let error = cut(&f.runner, "export", &reference).await.unwrap_err();
    assert_eq!(error.code, RefusalCode::CutUnknown);
    cut(&f.runner, "prepare", &reference).await.unwrap();
    let admits = door.calls("session.admit");
    f.store
        .with_conn_fenced(|tx| {
            tx.execute(
                "DELETE FROM runner_move_freeze WHERE session_ref=?1",
                [&reference.r#ref],
            )
        })
        .unwrap();
    let error = cut(&f.runner, "export", &reference).await.unwrap_err();
    assert_eq!(error.code, RefusalCode::InvalidState);
    assert!(error.message.contains("is not frozen by this cut"));
    assert_eq!(door.calls("session.admit"), admits);
}

#[tokio::test]
async fn an_unfinished_runner_state_frame_keeps_the_freeze_until_it_is_finished() {
    let (mut f, binding, reference) = idle_export().await;
    let door = Arc::new(StandInDoor::new());
    let producer = stream(&f, &door, &reference).await;
    cut(&f.runner, "prepare", &reference).await.unwrap();
    // Stand in for a prepare whose caller went away while the producer was still writing
    // the frame: the freeze and the journaled frame survive, the prepare reply does not.
    let journal = Journal(f.store.clone());
    let (_, digest) = journal.written(CUT, &reference.r#ref).unwrap().unwrap();
    let digest = digest.expect("prepare recorded the frame's digest");
    f.store
        .with_conn_fenced(|tx| {
            tx.execute(
                "DELETE FROM runner_move_reply WHERE cut_id=?1 AND op='agent_data.prepare'",
                [CUT],
            )?;
            tx.execute("UPDATE runner_move_cut SET step='none' WHERE cut_id=?1", [CUT])?;
            tx.execute(
                "UPDATE runner_move_reply SET reply='null' WHERE cut_id=?1 AND op LIKE 'internal.runner_state:%'",
                [CUT],
            )
        })
        .unwrap();
    assert!(journal.unfinished(CUT, &reference.r#ref).unwrap());

    let cuts = &f.runner.store.cuts;
    let error = cuts
        .finish_abort(
            &request("abort", std::slice::from_ref(&reference)),
            &json!({}),
            0,
        )
        .unwrap_err();
    assert_eq!(
        data::value(error),
        json!({
            "code": "unavailable",
            "message": "this cut's runner-state frame is still being written; retry the request"
        })
    );
    // A refused prepare must not thaw either: harness bytes cannot follow a partial frame.
    cuts.cancel_prepare(CUT, 0).unwrap();
    assert_eq!(cuts.status(CUT).unwrap(), Step::None);
    assert!(journal.unfinished(CUT, &reference.r#ref).unwrap());
    assert_send_refused(&f, &binding).await;

    drop(producer);
    f.restart();
    assert_send_refused(&f, &binding).await;
    journal.covered(CUT, &reference.r#ref, &digest).unwrap();
    assert_eq!(
        cut(&f.runner, "abort", &reference).await.unwrap(),
        json!({})
    );
    f.runner.check_move_write(&reference.r#ref).unwrap();
}

#[tokio::test]
async fn prepare_preserves_snapshot_refusal_reasons() {
    for (sql, reason) in [
        ("UPDATE harness_runner_send SET record=json_set(record,'$.ordered.tool_result',json('{}')) WHERE session_ref=?1", "invalid_runner_state"),
        ("INSERT INTO harness_runner_resync VALUES (?1,'{}')", "resync_pending"),
        ("INSERT INTO future_runner_rows VALUES (?1)", "unclassified_runner_table"),
    ] {
        let (f, _, reference) = idle_export().await;
        f.store.with_conn_fenced(|tx| {
            tx.execute_batch("CREATE TABLE future_runner_rows(session_ref TEXT PRIMARY KEY NOT NULL)")?;
            assert_ne!(tx.execute(sql, [&reference.r#ref])?, 0);
            Ok(())
        }).unwrap();
        let door = Arc::new(StandInDoor::new());
        let _producer = stream(&f, &door, &reference).await;
        let admits = door.calls("session.admit");
        let error = cut(&f.runner, "prepare", &reference).await.unwrap_err();
        assert_eq!(error.code, RefusalCode::ParticipantFailed);
        assert_eq!(error.participant_failed_detail().unwrap().unwrap().reason.as_deref(), Some(reason));
        assert_eq!(door.calls("session.admit"), admits);
        assert_eq!(cut(&f.runner, "status", &reference).await.unwrap(), json!({"step":"none"}));
        f.runner.check_move_write(&reference.r#ref).unwrap();
    }
}

/// A cut carries the harness's own messages. A chat that changed its harness has older ones in
/// sealed files alone, so it is refused before anything is frozen; one whose own messages are
/// sealed as well has them all in the harness, and moves.
#[tokio::test]
async fn a_chat_with_messages_in_sealed_files_alone_doesnt_move() {
    for (first, moves) in [(1, true), (4, false)] {
        let (f, _, reference) = idle_export().await;
        f.runner
            .store
            .write(&reference.r#ref, |tx| {
                tx.start_closed_part("part_of_a_chat", first, 0, &[], 1)
            })
            .unwrap();
        let door = Arc::new(StandInDoor::new());
        let _producer = stream(&f, &door, &reference).await;
        let prepared = cut(&f.runner, "prepare", &reference).await;
        assert_eq!(prepared.is_ok(), moves, "{first}: {prepared:?}");
        if let Err(error) = prepared {
            let detail = error.participant_failed_detail().unwrap().unwrap();
            assert_eq!(detail.reason.as_deref(), Some("sealed_history_not_carried"));
            f.runner.check_move_write(&reference.r#ref).unwrap();
        }
    }
}

/// An OpenCode 2 host for `describe`: a server that may be running, and an executable
/// whose probe counts its runs.
struct OpenCodeVersions {
    running: std::sync::Mutex<Option<String>>,
    probe: Result<String, ()>,
    probes: std::sync::atomic::AtomicUsize,
}

impl OpenCodeVersions {
    fn new(probe: Result<&str, ()>) -> Arc<Self> {
        Arc::new(Self {
            running: Default::default(),
            probe: probe.map(str::to_owned),
            probes: Default::default(),
        })
    }

    fn probes(&self) -> usize {
        self.probes.load(std::sync::atomic::Ordering::SeqCst)
    }
}

#[async_trait::async_trait]
impl crate::agent_data::receive::Host for OpenCodeVersions {
    async fn connect(&self) -> Result<crate::agent_data::receive::Connected, ErrorBody> {
        Err(data::unavailable("describe never connects"))
    }

    async fn running_version(&self) -> Result<Option<String>, ErrorBody> {
        Ok(self.running.lock().unwrap().clone())
    }

    async fn probe_version(&self) -> Result<String, ErrorBody> {
        self.probes
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.probe
            .clone()
            .map_err(|()| data::unavailable("the probe failed"))
    }
}

/// Give `f` a move receiver with the OpenCode 2 host `opencode` and, from `files`, the
/// Pi and Claude Code hosts enabled on this computer.
fn describe_with(
    f: &Fixture,
    opencode: Option<Arc<OpenCodeVersions>>,
    files: &[crate::agent_data::receive::Kind],
) {
    use crate::agent_data::receive::{FileHost, Kind, Receiver, TestInventory};
    let file_host = |kind| {
        files.contains(&kind).then(|| FileHost::Fixture {
            kind,
            root: f._dir.path().to_owned(),
            version: if kind == Kind::Pi { "1.8.0" } else { "2.1.335" }.into(),
        })
    };
    f.runner.set_move_receiver(
        Receiver::new(
            f._dir.path(),
            Arc::new(StandInDoor::new()),
            Arc::new(TestInventory {
                roots: Vec::new(),
                resolves: "the-project",
            }),
            opencode.map(|host| host as Arc<dyn crate::agent_data::receive::Host>),
        )
        .with_file_hosts(file_host(Kind::Pi), file_host(Kind::ClaudeCode)),
    );
}

async fn describe(f: &Fixture) -> Result<Value, ErrorBody> {
    f.runner
        .agent_data(Request::decode("agent_data.describe", &json!({})).unwrap())
        .await
}

#[tokio::test]
async fn describe_declares_archive_release_and_no_externally_shipped_data() {
    let f = fixture();
    let reply = describe(&f).await.unwrap();
    assert_eq!(reply["archive"], true);
    assert_eq!(reply["external"], false);
}

#[tokio::test]
async fn describe_names_the_formats_this_build_writes_and_reads_only_those() {
    use crate::agent_data::receive::{read_formats, Kind};
    let f = fixture();
    let opencode = OpenCodeVersions::new(Ok("2.4.3"));
    describe_with(&f, Some(opencode.clone()), &[Kind::Pi, Kind::ClaudeCode]);
    let formats = |opencode: &str| {
        let reads = [
            read_formats(Kind::ClaudeCode, "2.1.335"),
            vec![opencode.to_owned()],
            read_formats(Kind::Pi, "1.8.0"),
        ]
        .concat();
        json!({
            "writes": {
                "claude-code-session": "claude-code/2.1.335/1",
                "opencode2-session": opencode,
                "pi-session": "pi/1.8.0/1",
            },
            "reads": reads,
        })
    };
    // With no server running, the host answers for the presently configured executable.
    for _ in 0..2 {
        let reply = describe(&f).await.unwrap();
        assert_eq!(
            reply["ref_kinds"],
            json!(["opencode2-session", "pi-session", "claude-code-session"])
        );
        assert_eq!(reply["formats"], formats("opencode2/2.4.3/1"));
    }
    assert_eq!(opencode.probes(), 2);
    // A running server answers for the version it runs.
    *opencode.running.lock().unwrap() = Some("2.4.2".into());
    let reply = describe(&f).await.unwrap();
    assert_eq!(reply["formats"], formats("opencode2/2.4.2/1"));
    assert_eq!(opencode.probes(), 2);
}

#[tokio::test]
async fn describe_leaves_out_every_ref_kind_whose_host_is_not_enabled_here() {
    use crate::agent_data::receive::{read_formats, Kind};
    let only_pi = fixture();
    describe_with(&only_pi, None, &[Kind::Pi]);
    let reply = describe(&only_pi).await.unwrap();
    assert_eq!(reply["ref_kinds"], json!(["pi-session"]));
    assert_eq!(
        reply["formats"],
        json!({
            "writes": {"pi-session": "pi/1.8.0/1"},
            "reads": read_formats(Kind::Pi, "1.8.0"),
        })
    );

    let opencode_and_claude = fixture();
    describe_with(
        &opencode_and_claude,
        Some(OpenCodeVersions::new(Ok("2.4.3"))),
        &[Kind::ClaudeCode],
    );
    let reply = describe(&opencode_and_claude).await.unwrap();
    assert_eq!(
        reply["ref_kinds"],
        json!(["opencode2-session", "claude-code-session"])
    );
    assert_eq!(
        reply["formats"]["writes"],
        json!({"claude-code-session": "claude-code/2.1.335/1", "opencode2-session": "opencode2/2.4.3/1"})
    );

    let none = fixture();
    describe_with(&none, None, &[]);
    let reply = describe(&none).await.unwrap();
    assert_eq!(reply["ref_kinds"], json!([]));
    assert_eq!(reply["formats"], json!({"writes": {}, "reads": []}));
}

/// Entorhinal asks this module before each move, also of an agent whose chat isn't here. A
/// harness that isn't installed must not stop the others.
#[tokio::test]
async fn describe_leaves_out_a_harness_whose_version_is_unknown_and_names_the_others() {
    use crate::agent_data::receive::Kind;
    let f = fixture();
    let opencode = OpenCodeVersions::new(Err(()));
    describe_with(&f, Some(opencode.clone()), &[Kind::ClaudeCode]);
    for probes in [1, 2] {
        let reply = describe(&f).await.unwrap();
        assert_eq!(reply["ref_kinds"], json!(["claude-code-session"]));
        assert_eq!(
            reply["formats"]["writes"],
            json!({"claude-code-session": "claude-code/2.1.335/1"})
        );
        // A failed probe is not remembered, so a program installed since is named.
        assert_eq!(opencode.probes(), probes);
    }
    let nothing = fixture();
    describe_with(&nothing, Some(OpenCodeVersions::new(Err(()))), &[]);
    let reply = describe(&nothing).await.unwrap();
    assert_eq!(reply["ref_kinds"], json!([]));
    assert_eq!(reply["formats"], json!({"writes": {}, "reads": []}));
}

#[tokio::test]
async fn a_cut_sealed_at_prepares_values_carries_the_frozen_runner_state() {
    let (f, _, reference) = idle_export().await;
    let door = Arc::new(StandInDoor::uploading());
    let _producer = stream(&f, &door, &reference).await;
    let prepared: PrepareReply =
        serde_json::from_value(cut(&f.runner, "prepare", &reference).await.unwrap()).unwrap();
    let item = &prepared.items[0];
    // The conversation's recorded harness version and the stream's frame version.
    assert_eq!(item.format, "opencode2/fixture/1");
    let expected = f.runner.move_snapshot_for_test(&reference.r#ref);
    let at_end = Door::new(door.clone())
        .digest(&reference.r#ref, Some(item.end_offset))
        .await
        .unwrap();
    assert_eq!(at_end.digest, item.digest);
    assert_state_frame(&door, &reference, item.end_offset, &expected);
    door.seal_for_move(CUT, &reference.r#ref, item.end_offset);
    let received = crate::agent_data::receive::sealed_runner_state(
        door.clone(),
        CUT,
        &reference.r#ref,
        f._dir.path(),
        crate::agent_data::receive::Kind::Pi,
    )
    .await
    .unwrap();
    assert_eq!(received, expected);
}

#[tokio::test]
async fn a_prepare_retried_after_a_lost_reply_returns_the_same_values_and_writes_nothing() {
    let (mut f, _, reference) = idle_export().await;
    let door = Arc::new(StandInDoor::uploading());
    let producer = stream(&f, &door, &reference).await;
    let first = cut(&f.runner, "prepare", &reference).await.unwrap();
    let end = first["items"][0]["endOffset"].as_u64().unwrap();
    let expected = f.runner.move_snapshot_for_test(&reference.r#ref);
    assert_state_frame(&door, &reference, end, &expected);
    let written = door.stream(&reference.r#ref);
    let admits = door.calls("session.admit");
    // A crash after the frame was covered but before the reply was recorded leaves the
    // freeze and the journaled frame, with the cut still at step 'none'.
    f.store
        .with_conn_fenced(|tx| {
            tx.execute(
                "DELETE FROM runner_move_reply WHERE cut_id=?1 AND op='agent_data.prepare'",
                [CUT],
            )?;
            tx.execute(
                "UPDATE runner_move_cut SET step='none' WHERE cut_id=?1",
                [CUT],
            )
        })
        .unwrap();
    drop(producer);
    f.restart();
    // The journaled frame suspends the stream's harness writes, so the restarted
    // producer is not waited on for another fill.
    let _producer = start_stream(&f, door.clone());
    assert_eq!(cut(&f.runner, "prepare", &reference).await.unwrap(), first);
    assert_eq!(door.calls("session.admit"), admits);
    assert_eq!(door.stream(&reference.r#ref), written);
    assert_state_frame(&door, &reference, end, &expected);
}

#[tokio::test]
async fn abort_after_prepare_leaves_a_state_frame_that_the_next_move_supersedes() {
    let (f, _, reference) = idle_export().await;
    let door = Arc::new(StandInDoor::uploading());
    let _producer = stream(&f, &door, &reference).await;
    cut(&f.runner, "prepare", &reference).await.unwrap();
    let aborted = f.runner.move_snapshot_for_test(&reference.r#ref);
    assert_eq!(
        cut(&f.runner, "abort", &reference).await.unwrap(),
        json!({})
    );

    // Change only the runner's rows, so the next frame directly follows the aborted one.
    let mut record = f.runner.session(&reference.r#ref).unwrap().unwrap();
    record.change.notes.push(
        serde_json::from_value(json!({
            "generation": 2, "run_id": "later-run", "after": "user", "form":"turn_system",
            "route": "openai", "at_ms": 7, "texts": ["kept by the runner only"]
        }))
        .unwrap(),
    );
    f.runner
        .store
        .write(&reference.r#ref, |tx| {
            tx.put_session(&record, f.runner.now())
        })
        .unwrap();
    let newest = f.runner.move_snapshot_for_test(&reference.r#ref);
    assert_ne!(newest, aborted);

    let next = "fedcba9876543210fedcba9876543210";
    let params = json!({"cutId": next, "refs": [reference]});
    let prepared = f
        .runner
        .agent_data(Request::decode("agent_data.prepare", &params).unwrap())
        .await
        .unwrap();
    let end = prepared["items"][0]["endOffset"].as_u64().unwrap();
    let states = runner_state_frames(&door, &reference);
    let [old, new] = states.as_slice() else {
        panic!("expected the aborted and the new runner_state frames")
    };
    assert_eq!(old.payload, aborted);
    assert_eq!((new.end(), &new.payload), (end, &newest));

    door.seal_for_move(next, &reference.r#ref, end);
    let received = crate::agent_data::receive::sealed_runner_state(
        door.clone(),
        next,
        &reference.r#ref,
        f._dir.path(),
        crate::agent_data::receive::Kind::Pi,
    )
    .await
    .unwrap();
    assert_eq!(received, newest);
}

fn runner_state_frames(
    door: &StandInDoor,
    reference: &Ref,
) -> Vec<crate::agent_streams::frame::Frame> {
    use crate::agent_streams::frame::{Decoder, Kind};
    let (floor, bytes) = door.stream(&producer::move_container(&reference.r#ref));
    let mut decoder = Decoder::new(floor);
    let frames = decoder.feed(&bytes).unwrap();
    decoder.finish().unwrap();
    frames
        .into_iter()
        .filter(|frame| frame.kind == Kind::RunnerState)
        .collect()
}

/// The stream holds exactly one runner_state frame, it ends at `end` and carries
/// `expected`, and it was admitted in chunks no larger than Engram accepts.
fn assert_state_frame(door: &StandInDoor, reference: &Ref, end: u64, expected: &[u8]) {
    use crate::agent_streams::door::PAYLOAD_CAP;
    let frames = runner_state_frames(door, reference);
    let [frame] = frames.as_slice() else {
        panic!("expected one runner_state frame, found {}", frames.len())
    };
    assert_eq!(frame.end(), end);
    assert_eq!(frame.payload, expected);
    let start = frame.start;
    assert!(door
        .records(&producer::move_container(&reference.r#ref))
        .into_iter()
        .filter(|(from, _)| *from >= start)
        .all(|(from, to)| to - from <= PAYLOAD_CAP as u64));
}

#[tokio::test]
async fn prepare_refuses_active_run_and_queued_send_without_freezing() {
    let (f, binding, reference) = start().await;
    let busy = cut(&f.runner, "busy", &reference).await.unwrap();
    assert_eq!(busy["refs"][0]["reason_code"], "run_active");
    let refused = cut(&f.runner, "prepare", &reference).await.unwrap_err();
    assert_eq!(refused.code.as_str(), "busy");
    assert_eq!(refused.detail.unwrap()["refs"][0]["ref"], reference.r#ref);
    assert!(!f.runner.store.cuts.gate.has_freezes());
    f.host.answer(&f.host.only(), "Settled");
    f.observe(&reference.r#ref).await;

    // At acceptance an ordered send has no run. Hold the send there so observation
    // cannot turn the queued send into a pending run before we ask about it.
    let (started, entered) = tokio::sync::oneshot::channel();
    let runner = f.runner.clone();
    let enqueue = tokio::spawn(crate::runner::send::SEND_RECORDED_BARRIER.scope(
        std::cell::RefCell::new(Some(started)),
        async move {
            let mut queued = send("Waiting in the queue", "queued");
            queued["delivery"] = json!(["idle_start"]);
            Box::pin(runner.send(&binding, queued)).await
        },
    ));
    tokio::time::timeout(Duration::from_secs(2), entered)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        cut(&f.runner, "busy", &reference).await.unwrap()["refs"][0]["reason_code"],
        "send_queued"
    );
    let refused = cut(&f.runner, "prepare", &reference).await.unwrap_err();
    assert_eq!(
        refused.detail.unwrap()["refs"][0]["reason_code"],
        "send_queued"
    );
    assert!(!f.runner.store.cuts.gate.has_freezes());
    enqueue.abort();
    assert!(enqueue.await.unwrap_err().is_cancelled());
}

/// A note of the time of day waits in an idle chat for its next turn. The move drops it, and its
/// sender hears why. One without a time after which it's worth nothing holds the chat.
#[tokio::test]
async fn a_note_that_may_expire_does_not_keep_an_idle_chat_from_moving() {
    for expires in [true, false] {
        let (f, binding, reference) = idle_export().await;
        let _producer = stream(&f, &Arc::new(StandInDoor::new()), &reference).await;
        let mut note = json!({"prompt": "Now: Sun 14:52", "send_id": "clock", "notice": true,
            "delivery": ["tool_result"]});
        if expires {
            note["expires_at_ms"] = json!(f.runner.now() + 1_800_000);
        }
        f.call(&binding, ops::SESSION_SEND, note).await.unwrap();
        f.observe(&reference.r#ref).await;
        let status = || {
            let asked = json!({"send_id": "clock"});
            f.call(&binding, ops::SESSION_SEND_STATUS, asked)
        };
        assert_eq!(status().await.unwrap()["state"], "pending");

        let busy = cut(&f.runner, "busy", &reference).await.unwrap();
        let prepared = cut(&f.runner, "prepare", &reference).await;
        if expires {
            assert_eq!(busy["refs"][0]["state"], "idle", "{busy}");
            assert_eq!(prepared.unwrap()["items"][0]["frozen"], true);
            cut(&f.runner, "export", &reference).await.unwrap();
            let status = status().await.unwrap();
            assert_eq!(status["state"], "not_delivered", "{status}");
            assert_eq!(status["reason"], "session_moved", "{status}");
        } else {
            assert_eq!(busy["refs"][0]["reason_code"], "send_queued");
            assert_eq!(prepared.unwrap_err().code.as_str(), "busy");
            assert_eq!(status().await.unwrap()["state"], "pending");
        }
    }
}

#[tokio::test]
async fn a_refused_end_check_reopens_but_a_lost_reply_keeps_the_pending_freeze() {
    let (mut f, binding, reference) = idle_export().await;
    let door = Arc::new(StandInDoor::new());
    let producer = stream(&f, &door, &reference).await;
    door.refuse_next("session.offsets", "unavailable", json!({}));
    let refusal = cut(&f.runner, "prepare", &reference).await.unwrap_err();
    assert_eq!(refusal.code.as_str(), "unavailable");
    assert!(!f.runner.store.cuts.gate.has_freezes());
    assert_eq!(
        cut(&f.runner, "status", &reference).await.unwrap(),
        json!({"step":"none"})
    );

    door.stall("session.offsets");
    let runner = f.runner.clone();
    let req = request("prepare", std::slice::from_ref(&reference));
    let work = tokio::spawn(async move { runner.agent_data(req).await });
    tokio::time::timeout(Duration::from_secs(5), async {
        while door.held() == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    work.abort();
    assert!(work.await.unwrap_err().is_cancelled());
    drop(producer);
    f.restart();
    assert_send_refused(&f, &binding).await;
    assert_eq!(
        cut(&f.runner, "status", &reference).await.unwrap(),
        json!({"step":"none"})
    );
    door.release("session.offsets");
    let _producer = stream(&f, &door, &reference).await;
    assert_eq!(
        cut(&f.runner, "prepare", &reference).await.unwrap()["items"][0]["frozen"],
        true
    );
}

/// Engram hands a sealed stream to the other computer itself. So a move waits neither for a
/// cloud copy that lags behind nor, on a computer without cloud backup, for one that never
/// comes: not the first time, and not when the agent leaves again later.
#[tokio::test]
async fn a_move_waits_for_no_cloud_copy() {
    for backup in [true, false] {
        let (f, _, reference) = idle_export().await;
        let door = Arc::new(match backup {
            true => StandInDoor::new(),
            false => StandInDoor::without_backup(),
        });
        let _producer = stream(&f, &door, &reference).await;
        let covers = door.calls("session.cover");
        for turn in 0..3 {
            let params = json!({"cutId": format!("{:032x}", turn + 1), "refs": [reference]});
            let ask = |op| f.runner.agent_data(Request::decode(op, &params).unwrap());
            let prepared = ask("agent_data.prepare").await;
            let prepared: PrepareReply = serde_json::from_value(prepared.unwrap()).unwrap();
            let end = prepared.items[0].end_offset;
            let engram = Door::new(door.clone() as Arc<dyn agent_streams::door::Transport>);
            let offsets = engram.offsets(&reference.r#ref).await.unwrap();
            assert_eq!(offsets.durable_offset, end, "backup {backup}, move {turn}");
            assert!(offsets.cloud_offset < end, "backup {backup}, move {turn}");
            let exported = ask("agent_data.export").await.unwrap();
            assert_eq!(exported["items"][0]["endOffset"], end);
            ask("agent_data.abort").await.unwrap();
        }
        assert_eq!(door.calls("session.cover"), covers, "backup {backup}");
    }
}
