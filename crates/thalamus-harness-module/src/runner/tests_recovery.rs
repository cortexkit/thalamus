//! What a module restart's recovery and a closed route leave behind.
use crate::runner::stand_in::{fixture, owner, Fixture};
use crate::runner::tests::*;
use crate::runner::*;
use crate::RunnerAssembly;
use cortexkit_role_llm_runner::run::interrupt_reasons::HOST_EXITED;
use cortexkit_role_llm_runner::run::interrupt_reasons::RUNNER_SHUTDOWN;
use serde_json::json;
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Arc;

fn request_frame(channel: u16, corr: u64, body: Value) -> subc_protocol::Frame {
    subc_protocol::Frame::build(
        subc_protocol::FrameType::Request,
        subc_protocol::Flags::new(false, subc_protocol::Priority::Interactive, false),
        channel,
        if channel == 0 { 0 } else { 7 },
        corr,
        serde_json::to_vec(&body).unwrap(),
    )
    .unwrap()
}

/// On a module hosting Pi heads, a compaction provider's `session.entries` over the wire reaches
/// the compaction route's own admission, as on OpenCode 2. The wire used to check the op
/// against Pi's llm-runner op list first and refused it `invalid_params {field: method}`,
/// so the provider could never read a Pi head.
#[tokio::test]
async fn a_pi_heads_module_serves_the_compaction_provider_route_over_the_wire() {
    use subc_protocol::FrameType;
    use subc_transport::write_frame;
    let dir = tempfile::tempdir().unwrap();
    let (store, ledger) = crate::tests::open(&dir.path().join("pi.db"));
    let host = Arc::new(crate::pi_head::PiHeadHost::new(ledger.clone()).unwrap());
    let runner = Runner::with_hosts_and_clock(
        store.clone(),
        crate::high_water::test_handle(&store),
        ledger,
        BTreeMap::from([("pi".into(), host as Arc<dyn host::Host>)]),
        None,
        Arc::new(|| 1_000_000),
    )
    .unwrap();
    let (mut module, mut daemon) = tokio::io::duplex(16_384);
    let (tx, mut rx) = tokio::sync::mpsc::channel(16);
    let control = tokio::spawn(async move {
        crate::wire::serve_with_runner(
            &mut module,
            &tx,
            Arc::new(crate::health::Health::default()),
            None,
            Some(runner),
        )
        .await
    });
    write_frame(
        &mut daemon,
        &request_frame(
            0,
            1,
            json!({"op":"route.bind","route_channel":7,"epoch":7,
                "target":{"kind":"management_surface","module_id":"thalamus-harness"},
                "identity":{"harness":"pi","session":"pi-head"},
                "principal":{"kind":"reserved","module_id":"magic-context"},
                "role_versions":{"compaction-runner":"v1"}}),
        ),
    )
    .await
    .unwrap();
    let bound = rx.recv().await.unwrap();
    assert_eq!(
        bound.header.ty,
        FrameType::Response,
        "route.bind was refused"
    );
    write_frame(
        &mut daemon,
        &request_frame(7, 2, json!({"method":"session.entries","params":{}})),
    )
    .await
    .unwrap();
    let answer = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
        .await
        .expect("no answer to session.entries")
        .unwrap();
    let body: Value = serde_json::from_slice(&answer.body).unwrap();
    assert_ne!(
        (body["code"].as_str(), body["detail"]["field"].as_str()),
        (Some("invalid_params"), Some("method")),
        "the Pi heads wire refused the compaction op itself: {body}"
    );
    drop(daemon);
    let _ = control.await;
}

/// A prompt handed over before a restart and never stored may still be held by the host
/// to run later, as OpenCode 2 parks prompts in a session's inbox. Recovery asks the host
/// to withdraw it before counting it as not sent, so it never runs after all; while the
/// host can't be asked, the send stays unresolved. Once withdrawn, the prompt provably
/// never ran and can't run any more, so its send, whose run hasn't started, stays queued
/// and goes to the relaunched host: the host ends up with it exactly once.
#[tokio::test]
async fn recovery_withdraws_an_unstored_prompt_the_host_still_holds() {
    let mut f = fixture();
    *f.host.park_next_delivery.lock().unwrap() = true;
    f.call(&owner(), "session.send", send("parked", "handoff"))
        .await
        .unwrap();
    let key = owner().session_ref().unwrap();
    f.handover_finished(&key).await;
    let sends: Vec<SendRecord> = f.runner.store.read(&key, |tx| tx.sends()).unwrap();
    let handed = sends[0].delivery_id.clone();
    let receipt = |f: &Fixture| {
        f.ledger
            .lock()
            .unwrap()
            .record(&thalamus_harness::contract::DeliveryId(handed.clone()))
            .unwrap()
            .unwrap()
    };
    let message = receipt(&f).host_metadata.unwrap().message_id.0;
    assert!(f.host.parked.lock().unwrap().contains(&message));
    *f.host.fail_withdraw.lock().unwrap() = true;
    f.host.forget();
    f.restart();
    let _ = f.runner.recover().await;
    assert_eq!(
        receipt(&f).state,
        thalamus_harness::ledger::ReceiptState::OutcomeUnknown,
        "a prompt the host may still run is not counted as not sent"
    );
    assert!(f.host.parked.lock().unwrap().contains(&message));

    *f.host.fail_withdraw.lock().unwrap() = false;
    f.host.forget();
    f.restart();
    f.runner.recover().await.unwrap();
    assert!(
        f.host.parked.lock().unwrap().is_empty(),
        "the held prompt was withdrawn"
    );
    assert_eq!(
        receipt(&f).state,
        thalamus_harness::ledger::ReceiptState::NotSent {
            reason: thalamus_harness::ledger::NotSentReason::HostExitedBeforeLanding
        }
    );
    let runs: Vec<RunRecord> = f.runner.store.read(&key, |tx| tx.runs()).unwrap();
    assert_ne!(runs[0].state, "interrupted");
    f.observe(&key).await;
    f.observe(&key).await;
    let sends: Vec<SendRecord> = f.runner.store.read(&key, |tx| tx.sends()).unwrap();
    assert_ne!(sends[0].delivery_id, handed);
    assert_eq!(
        sends[0].delivered.as_ref().map(|d| d.r#as.as_str()),
        Some("turn")
    );
    let stored: std::collections::BTreeSet<String> = f
        .host
        .sessions
        .lock()
        .unwrap()
        .values()
        .flat_map(|session| session.rows.iter())
        .filter(|row| row["type"] == "user" && row["text"] == "parked")
        .map(|row| row["id"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(stored.len(), 1, "the host got the prompt once");
}

/// A route that closes ends the `session.subscribe` streams opened on it. A stream on a
/// quiet session sends nothing, so without that it held its place until the module
/// restarted, and every app or core restart left more behind until the module refused
/// every new request `bounded runner queue full`.
#[tokio::test]
async fn a_closed_route_ends_its_subscriptions() {
    use subc_protocol::FrameType;
    use subc_transport::write_frame;
    let f = fixture();
    let core = owner();
    f.call(&core, "session.send", send("hello", "first"))
        .await
        .unwrap();
    let session_ref = core.session_ref().unwrap();
    let (mut module, mut daemon) = tokio::io::duplex(1 << 20);
    let (tx, mut rx) = tokio::sync::mpsc::channel(256);
    let runner = f.runner.clone();
    let control = tokio::spawn(async move {
        crate::wire::serve_with_runner(
            &mut module,
            &tx,
            Arc::new(crate::health::Health::default()),
            None,
            Some(runner),
        )
        .await
    });
    let bind = |channel: u16| {
        json!({"op":"route.bind","route_channel":channel,"epoch":7,
            "target":{"kind":"management_surface","module_id":"thalamus-harness"},
            "identity":core.identity, "principal":core.principal, "scope":core.stamp})
    };
    write_frame(&mut daemon, &request_frame(0, 1, bind(7)))
        .await
        .unwrap();
    assert_eq!(rx.recv().await.unwrap().header.ty, FrameType::Response);
    const STREAMS: u64 = 40;
    for corr in 0..STREAMS {
        write_frame(
            &mut daemon,
            &request_frame(
                7,
                100 + corr,
                json!({"method":"session.subscribe","params":{"from":"live"}}),
            ),
        )
        .await
        .unwrap();
    }
    let listening = || {
        f.runner
            .live_events
            .lock()
            .unwrap()
            .get(&session_ref)
            .map_or(0, |state| state.subscribers())
    };
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while listening() < STREAMS as usize {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the subscriptions did not open");
    let closed = subc_protocol::Frame::build(
        FrameType::Push,
        subc_protocol::Flags::new(false, subc_protocol::Priority::Interactive, false),
        0,
        0,
        2,
        serde_json::to_vec(&json!({"op":"route.closed","channels":[7]})).unwrap(),
    )
    .unwrap();
    write_frame(&mut daemon, &closed).await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while listening() > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{} subscriptions outlived their route", listening()));
    // A request on a new route is served, not refused for a full queue.
    write_frame(&mut daemon, &request_frame(0, 3, bind(8)))
        .await
        .unwrap();
    let head = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let frame = rx.recv().await.unwrap();
            if frame.header.channel == 8 {
                return frame;
            }
            if frame.header.channel == 0 && frame.header.corr == 3 {
                write_frame(
                    &mut daemon,
                    &request_frame(8, 4, json!({"method":"session.head","params":{}})),
                )
                .await
                .unwrap();
            }
        }
    })
    .await
    .expect("no answer to session.head");
    assert_eq!(
        head.header.ty,
        FrameType::Response,
        "{}",
        String::from_utf8_lossy(&head.body)
    );
    drop(daemon);
    let _ = control.await;
}

/// A cancelled `session.subscribe` is answered with a terminal frame. The daemon and the
/// caller's client keep a stream's flow-control slot until one arrives, so a stream
/// cancelled without one held its slot until its route closed, and a caller that keeps
/// one route per session found that route's watch window full after enough
/// display watches were cancelled.
#[tokio::test]
async fn a_cancelled_subscription_is_answered_with_a_terminal_frame() {
    use subc_protocol::FrameType;
    use subc_transport::write_frame;
    let f = fixture();
    let core = owner();
    f.call(&core, "session.send", send("hello", "first"))
        .await
        .unwrap();
    let session_ref = core.session_ref().unwrap();
    let (mut module, mut daemon) = tokio::io::duplex(1 << 20);
    let (tx, mut rx) = tokio::sync::mpsc::channel(256);
    let runner = f.runner.clone();
    let control = tokio::spawn(async move {
        crate::wire::serve_with_runner(
            &mut module,
            &tx,
            Arc::new(crate::health::Health::default()),
            None,
            Some(runner),
        )
        .await
    });
    let bind = json!({"op":"route.bind","route_channel":7,"epoch":7,
        "target":{"kind":"management_surface","module_id":"thalamus-harness"},
        "identity":core.identity, "principal":core.principal, "scope":core.stamp});
    write_frame(&mut daemon, &request_frame(0, 1, bind))
        .await
        .unwrap();
    assert_eq!(rx.recv().await.unwrap().header.ty, FrameType::Response);
    write_frame(
        &mut daemon,
        &request_frame(
            7,
            100,
            json!({"method":"session.subscribe","params":{"from":"live"}}),
        ),
    )
    .await
    .unwrap();
    let listening = || {
        f.runner
            .live_events
            .lock()
            .unwrap()
            .get(&session_ref)
            .map_or(0, |state| state.subscribers())
    };
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while listening() < 1 {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the subscription did not open");
    let cancel = subc_protocol::Frame::build(
        FrameType::Cancel,
        subc_protocol::Flags::new(false, subc_protocol::Priority::Interactive, false),
        7,
        7,
        100,
        Vec::new(),
    )
    .unwrap();
    write_frame(&mut daemon, &cancel).await.unwrap();
    let ended = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let frame = rx.recv().await.unwrap();
            if frame.header.channel == 7 && frame.header.corr == 100 {
                return frame;
            }
        }
    })
    .await
    .expect("the cancelled subscription got no terminal frame");
    assert_eq!(
        ended.header.ty,
        FrameType::StreamEnd,
        "{}",
        String::from_utf8_lossy(&ended.body)
    );
    assert!(ended.body.is_empty());
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while listening() > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the cancelled subscription kept listening");
    drop(daemon);
    let _ = control.await;
}

/// A lost host pauses its taken runs, not runs on other hosts. Reporting the host's
/// exit twice still leaves one run to continue.
#[tokio::test]
async fn a_held_hosts_end_pauses_only_its_taken_runs() {
    use crate::runner::held_ends::{HeldHost, HOLDER_LOST, KEEPER_LOST};
    let mut f = fixture();
    let sent = f
        .call(&owner(), "session.send", send("hello", "a"))
        .await
        .unwrap();
    let key = owner().session_ref().unwrap();
    f.handover_finished(&key).await;
    f.observe(&key).await;
    let params = json!({"run_id": sent["run_id"]});
    let active = f
        .call(&owner(), "run.status", params.clone())
        .await
        .unwrap();
    assert_eq!(active["state"], "active", "{active}");
    let elsewhere = HeldHost::PiHead("/nowhere/session.jsonl".into());
    assert!(f
        .runner
        .end_held_runs(&elsewhere, KEEPER_LOST)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        f.call(&owner(), "run.status", params.clone())
            .await
            .unwrap(),
        active
    );
    let ended = f
        .runner
        .end_held_runs(&HeldHost::Opencode2, HOLDER_LOST)
        .await
        .unwrap();
    assert!(ended.is_empty(), "{ended:?}");
    let paused = f
        .call(&owner(), "run.status", params.clone())
        .await
        .unwrap();
    assert_eq!(paused["state"], "paused", "{paused}");
    assert_eq!(paused["awaits"]["party"], "runner", "{paused}");
    assert_eq!(paused["awaits"]["reason"], "restart", "{paused}");
    // A second report of the same end finds nothing left to end.
    assert!(f
        .runner
        .end_held_runs(&HeldHost::Opencode2, HOST_EXITED)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        f.call(&owner(), "run.status", params).await.unwrap(),
        paused
    );
    finish_after_restart(&mut f, &key, &sent["run_id"]).await;
}

#[tokio::test]
async fn a_missed_stop_seal_resumes_whether_the_cut_reply_was_already_aborted_or_not() {
    for aborted_before_read in [true, false] {
        missed_seal_with_reply(aborted_before_read, "aborted", false).await;
    }
}

/// A command the cut reply sent may have changed files. Left out of the resumed step, it
/// would have run without the model ever knowing.
#[tokio::test]
async fn a_missed_stop_seal_keeps_a_cut_reply_that_sent_a_tool_call() {
    for aborted_before_read in [true, false] {
        missed_seal_with_reply(aborted_before_read, "aborted", true).await;
    }
}

#[tokio::test]
async fn a_missed_stop_seal_does_not_discard_a_provider_error_reply() {
    missed_seal_with_reply(true, "api", false).await;
}

async fn missed_seal_with_reply(aborted_before_read: bool, error_type: &str, sent_call: bool) {
    use crate::held_exit::reason_of;
    use crate::opencode2::driver::store_rows;
    use crate::runner::held_ends::HeldHost;
    use thalamus_holder::record::ExitReason;

    let mut f = fixture();
    let reference = owner().session_ref().unwrap();
    f.runner
        .hold_run_starts
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let sent = f
        .call(&owner(), "session.send", send("cut step", "cut"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let run_id = sent["run_id"].as_str().unwrap();
    assert_eq!(
        f.runner
            .store
            .snapshot(&reference, |tx| tx.run::<RunRecord>(run_id))
            .unwrap()
            .unwrap()
            .state,
        "pending"
    );

    let prompt = f.host.session(|s| s.rows[0]["id"].clone());
    let cut = json!({"id":"msg_cut", "type":"assistant", "parentID":prompt,
        "time":{"created":10}, "content":[]});
    let mut failed = cut.clone();
    failed["time"]["completed"] = json!(11);
    failed["finish"] = json!("error");
    failed["error"] = json!({"type":error_type, "message":"request ended"});
    if sent_call {
        failed["content"] = json!([{"type":"tool", "id":"toolu_1", "name":"bash",
            "state":{"status":"error", "input":{"command":"make"},
                "error":{"type":"unknown", "message":"cancelled"}}}]);
        answered_call(&f, &reference, "msg_cut/toolu_1", "toolu_1");
    }
    let native = f.host.only();
    f.host.stop_turn(&native);
    if aborted_before_read {
        f.host.push(failed.clone());
    }

    // The old instance did not seal the run. The new one has the holder's stop
    // record and the landed receipt, but only the replacement can read the reply.
    f.restart();
    let ended = f
        .runner
        .end_held_runs(&HeldHost::Opencode2, reason_of(Some(ExitReason::Stopped)))
        .await
        .unwrap();
    assert!(ended.is_empty(), "{ended:?}");
    assert!(f.runner.waits_for_restart(&reference).unwrap());

    let lineage = f.runner.session(&reference).unwrap().unwrap().lineage;
    let land = |_: &str, _: &str| Ok(());
    let read = |row| {
        Box::pin(store_rows(
            &f.runner,
            &reference,
            &lineage,
            vec![row],
            f.runner.dispatch_mark(),
            &land,
            None,
            false,
            Some(20),
        ))
    };
    if !aborted_before_read {
        // Force the replacement's first read to see the unfinished reply; the
        // next read sees the same id after the abort was written.
        read(cut).await.unwrap();
        f.host.push(failed);
    }
    read(f.host.session(|s| s.rows.last().unwrap().clone()))
        .await
        .unwrap();

    let mut guard = Some(f.runner.lock(&reference).await);
    assert!(!f
        .runner
        .try_restart_turn(&reference, &mut guard)
        .await
        .unwrap());
    drop(guard);
    // Observe the gap after the wait clears but before a replacement reply is visible.
    f.host.stop_turn(&native);
    f.runner.observe(&reference).await;
    let status = f
        .call(&owner(), "run.status", json!({"run_id": run_id}))
        .await
        .unwrap();
    if error_type != "aborted" {
        assert!(f.runner.message_stored(&reference, "msg_cut").unwrap());
        assert_eq!(status["state"], "error", "{status}");
        return;
    }
    assert_eq!(status["state"], "active", "{status}");
    assert_eq!(
        f.runner.message_stored(&reference, "msg_cut").unwrap(),
        sent_call
    );
    assert_eq!(
        f.runner
            .excluded_host_message(&reference, "msg_cut")
            .unwrap(),
        !sent_call
    );
    f.host.answer(&native, "answer after the cut");
    read(f.host.session(|s| s.rows.last().unwrap().clone()))
        .await
        .unwrap();
    f.runner.observe(&reference).await;
    let result = f
        .call(&owner(), "run.result", json!({"run_id": run_id}))
        .await
        .unwrap();
    assert_eq!(result["state"], "completed", "{result}");
    assert_eq!(result["final_message"]["text"], "answer after the cut");
}

/// Record a call that was sent, answered, and whose answer the host has stored.
fn answered_call(f: &Fixture, reference: &str, key: &str, call: &str) {
    use crate::runner::store::tool_call_records::{CallState, ToolCallRecord};
    let record = ToolCallRecord {
        tool_route: None,
        call_key: key.into(),
        tool_call_id: call.into(),
        incarnation: "earlier".into(),
        provider: "aft".into(),
        tool: "bash".into(),
        schema_pin: "pin".into(),
        args_digest: "digest".into(),
        args: None,
        execution_mode: None,
        scope: "{}".into(),
        deadline_at: 1,
        state: CallState::Dispatched,
        outcome: None,
        provider_key: key.into(),
        dispatches: 1,
        withdrawal: None,
        pre_tool: None,
    };
    assert!(f.runner.record_tool_call(reference, &record).unwrap());
    f.runner
        .store
        .write(reference, |tx| {
            assert!(tx.settle_tool_call(key, "earlier", 1, &json!({"outcome":"cancelled"}), 1)?);
            tx.tombstone_tool_calls(&[key.to_owned()], &[], 1)
        })
        .unwrap();
}

/// Each end a holder records maps to the one run reason it means.
#[test]
fn each_recorded_holder_end_maps_to_its_run_reason() {
    use crate::held_exit::reason_of;
    use crate::runner::held_ends::{HOST_GONE_AT_START, KEEPER_LOST};
    use thalamus_holder::record::ExitReason;
    for (recorded, reason) in [
        (Some(ExitReason::HostExited), HOST_EXITED),
        (Some(ExitReason::KeeperLost), KEEPER_LOST),
        (Some(ExitReason::Stopped), RUNNER_SHUTDOWN),
        (Some(ExitReason::OrphanStop), HOST_GONE_AT_START),
        (None, HOST_GONE_AT_START),
    ] {
        assert_eq!(reason_of(recorded), reason, "{recorded:?}");
    }
    assert_eq!(crate::runner::held_ends::HOLDER_LOST, "holder_lost");
    assert_eq!(KEEPER_LOST, "keeper_lost");
    assert_eq!(HOST_GONE_AT_START, "host_gone_at_start");
}

async fn finish_after_restart(f: &mut Fixture, session: &str, run_id: &Value) {
    let endings = |f: &Fixture| {
        f.runner
            .event_log(session)
            .into_iter()
            .filter(|event| event["event"] == "run_ended" && &event["run_id"] == run_id)
            .collect::<Vec<_>>()
    };
    assert!(endings(f).is_empty());
    let native = f.host.only();
    f.host.stop_turn(&native);
    f.restart();
    let mut guard = Some(f.runner.lock(session).await);
    assert!(!f
        .runner
        .try_restart_turn(session, &mut guard)
        .await
        .unwrap());
    drop(guard);
    f.host.answer(&native, "answer after restart");
    f.observe(session).await;
    let result = f
        .call(&owner(), "run.result", json!({"run_id": run_id}))
        .await
        .unwrap();
    assert_eq!(result["state"], "completed", "{result}");
    assert_eq!(result["final_message"]["text"], "answer after restart");
    let ended = endings(f);
    assert_eq!(ended.len(), 1, "{ended:?}");
    assert_eq!(ended[0]["state"], "completed", "{ended:?}");
}

/// A stop that keeps the held hosts leaves a run active while its host goes on. When the
/// host stops with the module all the same, that run pauses for restart instead.
#[tokio::test]
async fn a_restart_that_keeps_hosts_seals_only_the_runs_of_hosts_that_end() {
    let mut f = fixture();
    let sent = f
        .call(&owner(), "session.send", send("hello", "a"))
        .await
        .unwrap();
    let key = owner().session_ref().unwrap();
    f.handover_finished(&key).await;
    f.observe(&key).await;
    let params = json!({"run_id": sent["run_id"]});
    let active = f
        .call(&owner(), "run.status", params.clone())
        .await
        .unwrap();
    assert_eq!(active["state"], "active", "{active}");
    f.runner.shutdown_ending_hosts().await.unwrap();
    assert_eq!(
        f.call(&owner(), "run.status", params.clone())
            .await
            .unwrap(),
        active
    );
    f.host
        .ends_with_module
        .store(true, std::sync::atomic::Ordering::SeqCst);
    f.runner.shutdown_ending_hosts().await.unwrap();
    let paused = f.call(&owner(), "run.status", params).await.unwrap();
    assert_eq!(paused["state"], "paused", "{paused}");
    assert_eq!(paused["awaits"]["party"], "runner", "{paused}");
    assert_eq!(paused["awaits"]["reason"], "restart", "{paused}");
    finish_after_restart(&mut f, &key, &sent["run_id"]).await;
}

/// The stop a live module makes, by row. Keeping the hosts seals no held session's run
/// and stops no held host: only Claude Code and Antigravity are stopped, and the held hosts
/// are let go to their holders for the next instance. A terminal stop closes the Pi heads
/// first, while the run is still active, then seals it, and stops every host only once it is
/// sealed; it lets nothing go.
#[tokio::test]
async fn a_stop_keeps_held_runs_or_seals_them_before_any_host_stops() {
    use crate::drain::Row;
    let mut f = fixture();
    let sent = f
        .call(&owner(), "session.send", send("hello", "a"))
        .await
        .unwrap();
    let key = owner().session_ref().unwrap();
    f.handover_finished(&key).await;
    f.observe(&key).await;
    let state = || {
        let runs: Vec<RunRecord> = f.runner.store.read(&key, |tx| tx.runs()).unwrap();
        let run = runs
            .into_iter()
            .find(|run| run.run_id == sent["run_id"])
            .unwrap();
        if run.restart_wait().is_some() {
            "paused".to_owned()
        } else {
            run.state
        }
    };
    assert_eq!(state(), "active");
    let steps = std::sync::Mutex::new(Vec::<String>::new());
    let step = |name: &str| steps.lock().unwrap().push(format!("{name}:{}", state()));
    crate::wire::stop_for(
        Row::KeepHosts,
        Some(&f.runner),
        || step("close_pi"),
        async { step("stop_held") },
        async { step("release_held") },
        async { step("stop_claude_code") },
        async { step("stop_antigravity") },
    )
    .await;
    assert_eq!(
        *steps.lock().unwrap(),
        [
            "stop_claude_code:active",
            "stop_antigravity:active",
            "release_held:active"
        ]
    );
    assert_eq!(state(), "active");
    steps.lock().unwrap().clear();
    crate::wire::stop_for(
        Row::StopHosts,
        Some(&f.runner),
        || step("close_pi"),
        async { step("stop_held") },
        async { step("release_held") },
        async { step("stop_claude_code") },
        async { step("stop_antigravity") },
    )
    .await;
    assert_eq!(
        *steps.lock().unwrap(),
        [
            "close_pi:active",
            "stop_held:paused",
            "stop_claude_code:paused",
            "stop_antigravity:paused"
        ]
    );
    finish_after_restart(&mut f, &key, &sent["run_id"]).await;
}

#[tokio::test]
async fn a_pending_claude_stop_does_not_delay_releasing_held_hosts() {
    let (released, mut observed) = tokio::sync::oneshot::channel();
    let stop = crate::wire::stop_for(
        crate::drain::Row::KeepHosts,
        None,
        || panic!("a carry restart closed Pi"),
        async { panic!("a carry restart stopped its held hosts") },
        async { released.send(()).unwrap() },
        std::future::pending(),
        async {},
    );
    tokio::pin!(stop);
    assert!(futures_util::poll!(stop.as_mut()).is_pending());
    assert!(
        matches!(observed.try_recv(), Ok(())),
        "held hosts must be released while the Claude stop is still pending"
    );
}

/// A restart that keeps the held hosts still ends Antigravity's agent. Its run is recorded
/// as cut before the agent is asked to stop, and neither waits for the `claude` processes,
/// whose stop can take most of the module's time.
#[tokio::test]
async fn a_pending_claude_stop_does_not_delay_antigravitys_cut_or_its_stop() {
    let f = crate::runner::stand_in::fixture_for(host::ANTIGRAVITY);
    f.host
        .ends_with_module
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let mut chat = owner();
    chat.identity = subc_protocol::BindIdentity::new(host::ANTIGRAVITY, "s1");
    chat.set_folder("/tmp/project");
    let key = chat.session_ref().unwrap();
    let sent = f
        .call(&chat, "session.send", send("hello", "a"))
        .await
        .unwrap();
    f.handover_finished(&key).await;
    f.observe(&key).await;
    let (stopping, stop_started) = tokio::sync::oneshot::channel();
    let stop = crate::wire::stop_for(
        crate::drain::Row::KeepHosts,
        Some(&f.runner),
        || panic!("a carry restart closed Pi"),
        async { panic!("a carry restart stopped its held hosts") },
        async {},
        std::future::pending(),
        async {
            let runs: Vec<RunRecord> = f.runner.store.read(&key, |tx| tx.runs()).unwrap();
            let run = runs
                .into_iter()
                .find(|run| run.run_id == sent["run_id"])
                .unwrap();
            stopping.send(run.restart_wait().is_some()).unwrap();
        },
    );
    tokio::pin!(stop);
    let cut = tokio::select! {
        () = &mut stop => panic!("the pending Claude stop completed"),
        cut = stop_started => cut.unwrap(),
        () = tokio::time::sleep(std::time::Duration::from_secs(10)) =>
            panic!("the pending Claude stop kept the agent from being asked to stop"),
    };
    assert!(
        cut,
        "the agent was stopped before its run was recorded as cut"
    );
}

/// Every active run is recorded as cut before the stop ends any idle session's process:
/// that process may take as long to go as the seal has.
#[tokio::test]
async fn a_slow_idle_process_does_not_keep_a_later_run_from_being_sealed() {
    let f = fixture();
    // The seal takes the sessions in the order of their references.
    let mut chats = ["s1", "s2"].map(|name| {
        let mut chat = owner();
        chat.identity.session = name.into();
        (chat.session_ref().unwrap(), chat)
    });
    chats.sort_by(|a, b| a.0.cmp(&b.0));
    let [(idle, idle_chat), (busy, busy_chat)] = chats;
    f.call(&idle_chat, "session.send", send("hello", "a"))
        .await
        .unwrap();
    f.handover_finished(&idle).await;
    f.host.answer(&f.host.only(), "done");
    f.observe(&idle).await;
    let sent = f
        .call(&busy_chat, "session.send", send("hello", "b"))
        .await
        .unwrap();
    f.handover_finished(&busy).await;
    f.observe(&busy).await;
    let (reached, stopping) = tokio::sync::oneshot::channel();
    let (resume, paused) = tokio::sync::oneshot::channel();
    *f.host.pause_next_stop.lock().unwrap() = Some((reached, paused));
    let seal = f.runner.shutdown();
    tokio::pin!(seal);
    tokio::select! {
        ended = &mut seal => panic!("no idle process was asked to stop: {ended:?}"),
        reached = stopping => reached.unwrap(),
    }
    let runs: Vec<RunRecord> = f.runner.store.read(&busy, |tx| tx.runs()).unwrap();
    let run = runs
        .iter()
        .find(|run| run.run_id == sent["run_id"])
        .unwrap();
    assert!(run.restart_wait().is_some(), "{run:?}");
    resume.send(()).unwrap();
    seal.await.unwrap();
}

#[tokio::test]
async fn a_pending_pi_stop_does_not_keep_the_server_from_stopping_after_sealing() {
    let f = fixture();
    let sent = f
        .call(&owner(), "session.send", send("hello", "a"))
        .await
        .unwrap();
    let key = owner().session_ref().unwrap();
    f.handover_finished(&key).await;
    f.observe(&key).await;
    let (started, server_started) = tokio::sync::oneshot::channel();
    let stopped = crate::wire::stop_for(
        crate::drain::Row::StopHosts,
        Some(&f.runner),
        || {},
        crate::wire::stop_held_together(std::future::pending(), async {
            let runs: Vec<RunRecord> = f.runner.store.read(&key, |tx| tx.runs()).unwrap();
            let run = runs
                .iter()
                .find(|run| run.run_id == sent["run_id"])
                .unwrap();
            let wait = run
                .restart_wait()
                .expect("the server stopped before sealing");
            assert_eq!(
                wait.reason,
                Some(cortexkit_role_llm_runner::run::RunReason::Restart)
            );
            started.send(()).unwrap();
        }),
        async { panic!("a terminal stop released its hosts") },
        async {},
        async {},
    );
    tokio::pin!(stopped);
    tokio::select! {
        _ = &mut stopped => panic!("the pending Pi stop completed"),
        result = server_started => result.unwrap(),
        _ = tokio::time::sleep(std::time::Duration::from_secs(2)) =>
            panic!("the pending Pi stop kept the server from being asked to stop"),
    }
}

/// A terminal stop whose seal runs past `SHUTDOWN_SEAL_BUDGET` (an operation holds a
/// session's lock and never lets go) still stops the hosts, after the seal gave up and
/// within the stop's bound. The run the seal didn't reach stays open for startup to
/// recover from the stop that the host's holder process recorded.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seal_past_its_budget_still_stops_the_hosts_within_the_stop_bound() {
    use crate::drain::{Row, STOP_BOUND};
    let f = fixture();
    let sent = f
        .call(&owner(), "session.send", send("hello", "a"))
        .await
        .unwrap();
    let key = owner().session_ref().unwrap();
    f.handover_finished(&key).await;
    f.observe(&key).await;
    let state = || {
        let runs: Vec<RunRecord> = f.runner.store.read(&key, |tx| tx.runs()).unwrap();
        runs.into_iter()
            .find(|run| run.run_id == sent["run_id"])
            .unwrap()
            .state
    };
    assert_eq!(state(), "active");
    let _stuck = f.runner.lock(&key).await;
    let steps = std::sync::Mutex::new(Vec::<&str>::new());
    let step = |name| steps.lock().unwrap().push(name);
    let stopped = tokio::time::timeout(
        STOP_BOUND,
        crate::wire::stop_for(
            Row::StopHosts,
            Some(&f.runner),
            || step("close_pi"),
            async { step("stop_held") },
            async { step("release_held") },
            async { step("stop_claude_code") },
            async { step("stop_antigravity") },
        ),
    )
    .await;
    assert!(stopped.is_ok(), "the stop didn't end within its bound");
    assert_eq!(
        *steps.lock().unwrap(),
        [
            "close_pi",
            "stop_held",
            "stop_claude_code",
            "stop_antigravity"
        ]
    );
    assert_eq!(
        state(),
        "active",
        "the seal reached a session it couldn't lock"
    );
}

/// Record that the chat `key` runs on the OpenCode server that keeps `folder` in the data folder,
/// or, without one, on the stand-in host again.
#[cfg(target_os = "linux")]
fn set_server(f: &Fixture, key: &str, folder: Option<&str>) {
    let mut session = f.runner.session(key).unwrap().unwrap();
    session.content =
        folder.map(
            |folder| crate::runner::store::harness_content::ContentLocator::Opencode2 {
                server: f._dir.path().join(folder).to_str().unwrap().to_owned(),
                session: f.host.only(),
            },
        );
    let now = f.runner.now();
    f.runner
        .store
        .write(key, |tx| tx.put_session(&session, now))
        .unwrap();
    if folder.is_none() {
        let forget = "DELETE FROM harness_runner_content_source WHERE session_ref=?1";
        f.store.with_conn(|c| c.execute(forget, [key])).unwrap();
    }
}

/// The service applies a changed setting with a restart, which keeps both OpenCode servers. The
/// start after it stops each one that runs, and ends the runs of that server only: another
/// server may still work on its own.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn switching_opencode_off_stops_each_server_and_ends_that_servers_runs() {
    use crate::opencode2::held::{HOST_ID, WORKERS_HOST_ID};
    let restart = Some(&subc_client_rs::RouteCloseReason::Restart);
    assert_eq!(
        crate::drain::row(restart, true),
        crate::drain::Row::KeepHosts
    );

    for (running, runs_on, ends) in [
        (HOST_ID, "opencode2-server", true),
        (WORKERS_HOST_ID, "opencode2-worker-server", true),
        (HOST_ID, "opencode2-worker-server", false),
    ] {
        let f = fixture();
        let root = f._dir.path();
        f.call(&owner(), "session.send", send("hello", "before-restart"))
            .await
            .unwrap();
        let key = owner().session_ref().unwrap();
        f.handover_finished(&key).await;
        f.observe(&key).await;
        set_server(&f, &key, Some(runs_on));

        let mut launched = crate::preflight::tests::held(root, running, &[]);
        let path = thalamus_holder::record::record_path(&launched.dir, running);
        let secrets = crate::module_secrets::Secrets::stand_in_for(&[&launched]);
        let reaper = tokio::task::spawn_blocking(move || launched.child.wait());
        let settings = r#"{"opencode2":{"enabled":false}}"#;
        std::fs::write(root.join("config.json"), r#"{"format":2}"#).unwrap();
        std::fs::write(root.join("user.jsonc"), settings).unwrap();
        let config = crate::config::tests::at(root);
        let compat = crate::wire::start_compat(root, config.clone());
        let health = crate::health::Health::default();
        crate::wire::disabled_hosts::stop(root, &config, &compat, 2, &secrets, &f.runner, &health)
            .await;

        assert!(!path.exists(), "{running} still has its record");
        assert!(reaper.await.unwrap().unwrap().success());
        let runs: Vec<RunRecord> = f.runner.store.read(&key, |tx| tx.runs()).unwrap();
        assert_eq!(
            runs[0].is_waiting_for_restart(),
            ends,
            "{running} stopped, and the run is on {runs_on}"
        );
    }
}

#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disabled_carried_opencode_is_stopped_and_removed_and_its_run_waits_for_restart() {
    let mut f = fixture();
    let root = f._dir.path();
    let sent = f
        .call(&owner(), "session.send", send("hello", "before-restart"))
        .await
        .unwrap();
    let key = owner().session_ref().unwrap();
    f.handover_finished(&key).await;
    f.observe(&key).await;
    let read_run = || {
        let runs: Vec<RunRecord> = f.runner.store.read(&key, |tx| tx.runs()).unwrap();
        runs.into_iter()
            .find(|run| run.run_id == sent["run_id"])
            .unwrap()
    };
    assert_eq!(read_run().state, "active");

    let host_id = crate::opencode2::held::HOST_ID;
    let mut launched = crate::preflight::tests::held(root, host_id, &[]);
    let path = thalamus_holder::record::record_path(&launched.dir, host_id);
    let secrets = crate::module_secrets::Secrets::stand_in_for(&[&launched]);
    let reaper = tokio::task::spawn_blocking(move || launched.child.wait());
    std::fs::write(
        root.join("config.json"),
        r#"{"format":2,"opencode2":{"executable":"/not-launched","plugin":"/not-loaded"}}"#,
    )
    .unwrap();
    std::fs::write(
        root.join("user.jsonc"),
        r#"{"opencode2":{"enabled":false}}"#,
    )
    .unwrap();
    let config = crate::config::tests::at(root);
    let compat = Arc::new(crate::wire::start_compat(root, config.clone()));
    let health = Arc::new(crate::health::Health::default());
    let opened = crate::wire::open_runner(
        &f.store,
        &f.ledger,
        root,
        crate::high_water::test_handle(&f.store),
        &health,
        &root.join("connection.json"),
        None,
        &compat,
        &secrets,
        &config,
        &crate::harness_programs::Programs::stand_in(root),
        Default::default(),
    )
    .unwrap();
    assert!(
        opened.opencode2.is_none(),
        "a disabled host has a launch path"
    );
    let refused = opened
        .runner
        .host_for_harness(crate::runner::host::OPENCODE2)
        .err()
        .unwrap();
    assert_eq!(refused.code, "harness_broken");
    assert_eq!(
        refused.message,
        "OpenCode is switched off. Switch it on in Alfonso's settings, under Third-Party Harnesses, then try again."
    );
    assert_eq!(
        refused.detail,
        Some(json!({"subject": {"harness": "opencode2"}, "cause": "switched_off"}))
    );
    set_server(&f, &key, Some("opencode2-server"));
    crate::wire::disabled_hosts::stop(root, &config, &compat, 2, &secrets, &opened.runner, &health)
        .await;
    assert!(!path.exists(), "the retired holder record survived");
    set_server(&f, &key, None);
    let paused = f
        .call(&owner(), "run.status", json!({"run_id": sent["run_id"]}))
        .await
        .unwrap();
    assert_eq!(paused["state"], "paused", "{paused}");
    assert_eq!(paused["awaits"]["party"], "runner", "{paused}");
    assert_eq!(paused["awaits"]["reason"], "restart", "{paused}");
    assert!(reaper.await.unwrap().unwrap().success());
    // The stand-in runner has OpenCode enabled again.
    finish_after_restart(&mut f, &key, &sent["run_id"]).await;
}
