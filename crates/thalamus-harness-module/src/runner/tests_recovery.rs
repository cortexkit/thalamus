//! What a module restart's recovery and a closed route leave behind.
use super::*;
use crate::runner::stand_in::{fixture, owner, Fixture};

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
/// one route per session (Occipital) found that route's watch window full after enough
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
        FrameType::Error,
        "{}",
        String::from_utf8_lossy(&ended.body)
    );
    let body: Value = serde_json::from_slice(&ended.body).unwrap();
    assert_eq!(body["code"], "cancelled", "{body}");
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

/// The runs a held host had taken end `interrupted` with the reason its holder's evidence
/// names, each with its `run_ended`, once: here the shared OpenCode 2 server's. A Pi
/// head's end reaches only the sessions on its own session file, so it leaves this run
/// alone.
#[tokio::test]
async fn a_held_hosts_end_ends_its_taken_runs_with_its_reason() {
    use super::held_ends::{HeldHost, HOLDER_LOST, KEEPER_LOST};
    let f = fixture();
    let sent = f
        .call(&owner(), "session.send", send("hello", "a"))
        .await
        .unwrap();
    let key = owner().session_ref().unwrap();
    f.handover_finished(&key).await;
    f.observe(&key).await;
    let run = |f: &Fixture| {
        let runs: Vec<RunRecord> = f.runner.store.read(&key, |tx| tx.runs()).unwrap();
        let run = runs
            .into_iter()
            .find(|run| run.run_id == sent["run_id"])
            .unwrap();
        (run.state, run.reason)
    };
    assert_eq!(run(&f), ("active".to_owned(), None));
    let elsewhere = HeldHost::PiHead("/nowhere/session.jsonl".into());
    assert!(f
        .runner
        .end_held_runs(&elsewhere, KEEPER_LOST)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(run(&f), ("active".to_owned(), None));
    let ended = f
        .runner
        .end_held_runs(&HeldHost::Opencode2, HOLDER_LOST)
        .await
        .unwrap();
    assert_eq!(ended, [sent["run_id"].as_str().unwrap()]);
    assert_eq!(
        run(&f),
        ("interrupted".to_owned(), Some(HOLDER_LOST.to_owned()))
    );
    let events = f.runner.store.events_after(&key, None, 1000).unwrap();
    let run_ended = |reason: &str| {
        events.iter().any(|(_, event)| {
            event["event"] == "run_ended"
                && event["run_id"] == sent["run_id"]
                && event["state"] == "interrupted"
                && event["reason"] == reason
        })
    };
    assert!(run_ended(HOLDER_LOST), "no run_ended for the ended run");
    // A second report of the same end finds nothing left to end.
    assert!(f
        .runner
        .end_held_runs(&HeldHost::Opencode2, HOST_EXITED)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        run(&f),
        ("interrupted".to_owned(), Some(HOLDER_LOST.to_owned()))
    );
}

/// Each end a holder records maps to the one run reason it means.
#[test]
fn each_recorded_holder_end_maps_to_its_run_reason() {
    use super::held_ends::{reason_of, HOST_GONE_AT_START, KEEPER_LOST};
    use crate::holder::record::ExitReason;
    for (recorded, reason) in [
        (Some(ExitReason::HostExited), HOST_EXITED),
        (Some(ExitReason::KeeperLost), KEEPER_LOST),
        (Some(ExitReason::Stopped), RUNNER_SHUTDOWN),
        (Some(ExitReason::OrphanStop), HOST_GONE_AT_START),
        (None, HOST_GONE_AT_START),
    ] {
        assert_eq!(reason_of(recorded), reason, "{recorded:?}");
    }
    assert_eq!(super::held_ends::HOLDER_LOST, "holder_lost");
    assert_eq!(KEEPER_LOST, "keeper_lost");
    assert_eq!(HOST_GONE_AT_START, "host_gone_at_start");
}

/// A stop that keeps every host but Claude Code seals only Claude Code's sessions: an
/// active run of another harness stays active through that seal, and the same seal named
/// for its own harness ends it `interrupted`/`runner_shutdown`, with its `run_ended`.
#[tokio::test]
async fn a_harness_seal_ends_only_that_harness_runs() {
    let f = fixture();
    let sent = f
        .call(&owner(), "session.send", send("hello", "a"))
        .await
        .unwrap();
    let key = owner().session_ref().unwrap();
    f.handover_finished(&key).await;
    f.observe(&key).await;
    let run = |f: &Fixture| {
        let runs: Vec<RunRecord> = f.runner.store.read(&key, |tx| tx.runs()).unwrap();
        let run = runs
            .into_iter()
            .find(|run| run.run_id == sent["run_id"])
            .unwrap();
        (run.state, run.reason)
    };
    assert_eq!(run(&f), ("active".to_owned(), None));
    f.runner
        .shutdown_harness(crate::claude_code::HARNESS)
        .await
        .unwrap();
    assert_eq!(run(&f), ("active".to_owned(), None));
    f.runner
        .shutdown_harness(crate::opencode2::HARNESS)
        .await
        .unwrap();
    assert_eq!(
        run(&f),
        ("interrupted".to_owned(), Some(RUNNER_SHUTDOWN.to_owned()))
    );
    let ended = f
        .runner
        .store
        .events_after(&key, None, 1000)
        .unwrap()
        .into_iter()
        .any(|(_, event)| {
            event["event"] == "run_ended"
                && event["run_id"] == sent["run_id"]
                && event["reason"] == RUNNER_SHUTDOWN
        });
    assert!(ended, "no run_ended for the sealed run");
}

/// The stop a live module makes, by row. Keeping the hosts seals no held session's run
/// and stops no held host: only Claude Code is stopped, and the held hosts are let go to
/// their holders for the next instance. A terminal stop closes the Pi heads first, while
/// the run is still active, then seals it, and stops the held hosts and Claude Code only
/// once it is sealed; it lets nothing go.
#[tokio::test]
async fn a_stop_keeps_held_runs_or_seals_them_before_any_host_stops() {
    use crate::drain::Row;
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
    let steps = std::sync::Mutex::new(Vec::<String>::new());
    let step = |name: &str| steps.lock().unwrap().push(format!("{name}:{}", state()));
    crate::wire::stop_for(
        Row::KeepHosts,
        Some(&f.runner),
        || step("close_pi"),
        async { step("stop_held") },
        async { step("release_held") },
        async { step("stop_claude_code") },
    )
    .await;
    assert_eq!(
        *steps.lock().unwrap(),
        ["stop_claude_code:active", "release_held:active"]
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
    )
    .await;
    assert_eq!(
        *steps.lock().unwrap(),
        [
            "close_pi:active",
            "stop_held:interrupted",
            "stop_claude_code:interrupted"
        ]
    );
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
    );
    tokio::pin!(stop);
    assert!(futures_util::poll!(stop.as_mut()).is_pending());
    assert!(
        matches!(observed.try_recv(), Ok(())),
        "held hosts must be released while the Claude stop is still pending"
    );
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
            assert_eq!(
                run.state, "interrupted",
                "the server stopped before sealing"
            );
            started.send(()).unwrap();
        }),
        async { panic!("a terminal stop released its hosts") },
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
/// within the stop's bound. The run the seal didn't reach stays open: the next start ends
/// it from the holder's record of the stop (`stopped`, which maps to `runner_shutdown`).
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
        ),
    )
    .await;
    assert!(stopped.is_ok(), "the stop didn't end within its bound");
    assert_eq!(
        *steps.lock().unwrap(),
        ["close_pi", "stop_held", "stop_claude_code"]
    );
    assert_eq!(
        state(),
        "active",
        "the seal reached a session it couldn't lock"
    );
}

#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disabled_carried_opencode_is_stopped_and_removed_and_its_run_is_interrupted() {
    let f = fixture();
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
    let path = crate::holder::record::record_path(&launched.dir, host_id);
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
    )
    .unwrap();
    assert!(
        opened.opencode2.is_none(),
        "a disabled host has a launch path"
    );
    let refused = opened
        .runner
        .host_for_harness(crate::opencode2::HARNESS)
        .err()
        .unwrap();
    assert_eq!(
        refused.code,
        cortexkit_role_llm_runner::errors::INVALID_PARAMS
    );
    assert!(refused.message.contains("this module hosts no harness"));
    crate::wire::disabled_hosts::stop(root, &config, &compat, 2, &secrets, &opened.runner, &health)
        .await;
    assert!(!path.exists(), "the retired holder record survived");
    assert_eq!(read_run().state, "interrupted");
    assert_eq!(read_run().reason.as_deref(), Some(RUNNER_SHUTDOWN));
    assert!(reaper.await.unwrap().unwrap().success());
}
