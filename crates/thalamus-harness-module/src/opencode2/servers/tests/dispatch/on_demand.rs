use super::*;
use std::time::Duration;

async fn recorded_worker() -> (Rig, Binding, String) {
    let mut rig = Rig::new(true);
    rig.runner = runner(&rig);
    let _heads = serve(&rig.host, MODEL).await;
    let _workers = serve(rig.workers(), MODEL).await;
    let owner = binding(&rig, "recorded-worker", ScopeKind::Worker);
    let sent = send(&rig, &owner, "seed", true).await.unwrap();
    let run_id = sent["run_id"].as_str().unwrap().to_owned();
    let session = assert_server(&rig, &owner, rig.workers());
    let reference = owner.session_ref().unwrap();
    assert!(
        driver::ingest(
            &rig.runner,
            &reference,
            &session.lineage,
            vec![read_row(rig.workers().role.handle_id())],
            rig.runner.dispatch_mark(),
            None,
            |_, _| Ok(()),
        )
        .await
        .unwrap()
        .wrote
    );
    rig.runner
        .store_for_test()
        .write(&reference, |tx| {
            let mut run: RunRecord = tx.run(&run_id)?.unwrap();
            run.state = "completed".into();
            tx.put_run_state(&run_id, &run)
        })
        .unwrap();

    // The next stand-in opens the same state folder with its own native fixture.
    for host in [&rig.host, rig.workers()] {
        std::fs::remove_file(stored_media::database(&host.server_key())).unwrap();
    }

    // The worker store remains, but this module starts with placement switched off.
    let off = Config {
        worker_server: false,
        ..rig.host.config.clone()
    };
    rig.host = Arc::new(Opencode2Host::new(rig.ledger.clone(), off, &rig.root));
    rig.runner = runner(&rig);
    rig.runner.enable_billing(&rig.root, None).unwrap();
    rig.workers().set_watch(Watch {
        every: Duration::from_secs(60),
        ..Watch::default()
    });
    (rig, owner, run_id)
}

fn gone(workers: &Opencode2Host, reason: record::ExitReason) {
    let mut identity = thalamus_harness::process_identity::read_identity(std::process::id())
        .unwrap()
        .unwrap();
    // The PID exists but has a different start time, so this identity is proven gone.
    identity.start.push_str("-previous-process");
    let record = record::HolderRecord {
        version: record::RECORD_VERSION,
        host_id: workers.role.holder_id().into(),
        holder: record::HolderEntry {
            identity,
            exe_digest: String::new(),
            protocol: String::new(),
        },
        keeper: None,
        host: None,
        control_endpoint: String::new(),
        launch_digest: String::new(),
        digest_algorithm: None,
        relay_provisioned: false,
        plugin: Default::default(),
        highest_generation: 1,
        instance: None,
        pi: None,
        pin: PathBuf::new(),
        stopped: true,
        exit_reason: Some(reason),
        exit_status: None,
    };
    assert_eq!(record::absence(&record), record::Absence::Gone);
    record::private_dir(&workers.holders_dir).unwrap();
    record::write_record(&workers.record_path(), &record).unwrap();
}

#[tokio::test]
async fn worker_history_starts_on_demand_with_placement_off() {
    let (rig, owner, _) = recorded_worker().await;
    let workers = rig.workers();
    gone(workers, record::ExitReason::Stopped);
    let server = serve(workers, MODEL).await;
    assert!(workers
        .seams
        .end_runs
        .set(Box::new(|_| {
            panic!("a clean idle stop has no runs to end")
        }))
        .is_ok());
    let _host = super::super::super::start(&rig.runner, workers).await;
    rig.runner.recover().await.unwrap();
    assert!(!workers.wanted.load(SeqCst));
    assert!(asked(&server).is_empty());

    let page = call(&rig, &owner, "session.history", json!({"from_ordinal":1}))
        .await
        .unwrap();
    assert!(
        page.to_string().contains(workers.role.handle_id()),
        "{page}"
    );
    assert!(workers.wanted.load(SeqCst));
    assert!(!workers.ending_path().exists());
    assert_eq!(workers.seams.waits.load(SeqCst), 0);
}

#[tokio::test]
async fn worker_read_after_an_abnormal_gone_can_settle_the_ending() {
    let (rig, owner, _) = recorded_worker().await;
    let workers = rig.workers();
    gone(workers, record::ExitReason::HostExited);
    let _server = serve(workers, MODEL).await;
    let _host = super::super::super::start(&rig.runner, workers).await;
    rig.runner.recover().await.unwrap();
    let reference = owner.session_ref().unwrap();
    assert!(!workers.wanted.load(SeqCst));
    let runner = rig.runner.clone();
    let ends = Arc::new(AtomicUsize::new(0));
    let checked = ends.clone();
    assert!(workers
        .seams
        .end_runs
        .set(Box::new(move |reason| {
            assert_eq!(
                reason,
                crate::runner::held_ends::reason_of(Some(record::ExitReason::HostExited))
            );
            let (runner, reference, checked) = (runner.clone(), reference.clone(), checked.clone());
            Box::pin(async move {
                // Ending a run must be able to acquire a lock on the session being read.
                runner.take_session_lock_for_test(&reference).await;
                checked.fetch_add(1, SeqCst);
                Ok(())
            })
        }))
        .is_ok());

    let page = tokio::time::timeout(
        Duration::from_secs(5),
        call(&rig, &owner, "session.read", json!({"from_ordinal":1})),
    )
    .await
    .expect("the read and the ending must not deadlock")
    .unwrap();
    assert!(
        page.to_string().contains(workers.role.handle_id()),
        "{page}"
    );
    assert_eq!(ends.load(SeqCst), 1);
    assert!(!workers.ending_path().exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn worker_read_does_not_return_a_page_from_a_racing_history() {
    let (rig, owner, _) = recorded_worker().await;
    let workers = rig.workers();
    gone(workers, record::ExitReason::Stopped);
    let (entered, wait) = tokio::sync::oneshot::channel();
    let (release, gate) = std::sync::mpsc::channel();
    let mut entered = Some(entered);
    let _server = serve_with(workers, MODEL, move |request| {
        if request.contains(READ_MID) {
            if let Some(entered) = entered.take() {
                entered.send(()).unwrap();
                tokio::task::block_in_place(|| gate.recv_timeout(Duration::from_secs(5))).unwrap();
            }
        }
    })
    .await;
    let _host = super::super::super::start(&rig.runner, workers).await;
    rig.runner.recover().await.unwrap();
    let session = assert_server(&rig, &owner, workers);
    let reference = owner.session_ref().unwrap();
    let idle = workers.idle.as_ref().unwrap();
    let after = Duration::from_millis(30);
    *idle.after.lock().unwrap() = after;
    let params = json!({"from_ordinal":1, "history_version":session.history_version});
    let reading = call(&rig, &owner, "session.read", params);
    let rewrite = async {
        tokio::time::timeout(Duration::from_secs(2), wait)
            .await
            .unwrap()
            .unwrap();
        assert!(!idle.stop_if_elapsed(false, || panic!("too soon for an idle stop")));
        tokio::time::sleep(2 * after).await;
        assert!(!idle.stop_if_elapsed(false, || panic!("the native read is in flight")));
        let version = tokio::time::timeout(
            Duration::from_secs(2),
            rig.runner.rewrite_history_for_test(&reference),
        )
        .await
        .expect("the read has released the session lock");
        release.send(()).unwrap();
        version
    };
    let (page, version) = tokio::join!(reading, rewrite);
    assert_eq!(version, session.history_version + 1);
    assert_eq!(
        page.unwrap_err().code,
        cortexkit_role_llm_runner::errors::HISTORY_CHANGED
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn worker_host_calls_hold_the_idle_clock_open() {
    const EFFORT_MID: &str = "msg_effort_fixture";
    for operation in [
        "launch",
        "relaunch",
        "fork prepare",
        "fork turn",
        "effort change",
        "copy",
        "history",
        "erase",
    ] {
        let (mut rig, owner, _) = recorded_worker().await;
        if operation == "launch" {
            let on = Config {
                worker_server: true,
                ..rig.host.config.clone()
            };
            rig.host = Arc::new(Opencode2Host::new(rig.ledger.clone(), on, &rig.root));
            rig.runner = runner(&rig);
        }
        let workers = rig.workers();
        let session = assert_server(&rig, &owner, workers);
        let native = session.host.as_ref().unwrap().id.0.as_str();
        let reference = owner.session_ref().unwrap();
        let fork: ForkRecord = serde_json::from_value(json!({
            "fork_id":"worker-fork", "session_ref":reference, "at":EFFORT_MID,
            "principal":"prefrontal-core", "head":native, "child":"ses_worker_fork",
            "model":{"providerID":"anthropic", "id":MODEL},
            "prepared_at_ms":1, "active_at_ms":1
        }))
        .unwrap();
        if operation == "effort change" {
            let finished = json!({"id":EFFORT_MID,"type":"assistant", "finish":"stop",
                "content":[{"type":"text","text":"reply"}], "time":{"created":2,"completed":3}});
            assert!(
                driver::ingest(
                    &rig.runner,
                    &reference,
                    &session.lineage,
                    vec![finished],
                    rig.runner.dispatch_mark(),
                    None,
                    |_, _| Ok(())
                )
                .await
                .unwrap()
                .wrote
            );
        }
        let awaited = match operation {
            "launch" => "GET /api/session/ses_".into(),
            "relaunch" => format!("GET /api/session/{native} "),
            "fork prepare" => "POST /api/session ".into(),
            "fork turn" => "GET /api/session/active ".into(),
            "effort change" => format!("GET /api/session/{native}/message/{EFFORT_MID} "),
            "copy" => format!("POST /api/session/{native}/fork "),
            "history" => format!("GET /api/session/{native}/message/{READ_MID} "),
            "erase" => format!("DELETE /api/session/{native} "),
            _ => unreachable!(),
        };
        let (entered, wait) = tokio::sync::oneshot::channel();
        let (release, gate) = std::sync::mpsc::channel();
        let mut entered = Some(entered);
        let _server = serve_with(workers, MODEL, move |request| {
            if request.starts_with(&awaited) {
                if let Some(entered) = entered.take() {
                    entered.send(()).unwrap();
                    tokio::task::block_in_place(|| gate.recv_timeout(Duration::from_secs(5)))
                        .unwrap();
                }
            }
        })
        .await;
        let _host = super::super::super::start(&rig.runner, workers).await;
        rig.runner.recover().await.unwrap();
        rig.runner
            .enable_billing(&rig.root, Some(Arc::new(ReadEverything)))
            .unwrap();
        assert!(
            !workers.wanted.load(SeqCst),
            "{operation} started before its call"
        );

        let idle = workers.idle.as_ref().unwrap();
        let after = Duration::from_millis(30);
        *idle.after.lock().unwrap() = after;
        let forks = Host::fork_host(rig.host.as_ref()).unwrap();
        let do_work = async {
            match operation {
                "launch" => {
                    let mut launch = session.launch.clone();
                    launch.open_id = uuid::Uuid::new_v4();
                    launch.native_id = None;
                    launch.session_ref = "new-worker".into();
                    let launched = Host::launch(
                        rig.host.as_ref(),
                        "new-worker",
                        &launch,
                        owner.stamp.as_ref(),
                    )
                    .await
                    .unwrap();
                    assert_eq!(launched.session.host.id.0, workers.role.handle_id());
                }
                "relaunch" => {
                    rig.runner
                        .restart_unchanged_plan_for_test(&reference)
                        .await
                        .unwrap();
                }
                "fork prepare" => {
                    forks.prepare(&rig.runner, &session, &fork).await.unwrap();
                }
                "effort change" => {
                    let hint =
                        serde_json::from_value(json!({"effort":"low","requires_adaptive":false}))
                            .unwrap();
                    let _ = forks.effort_change(&rig.runner, &fork, hint).await;
                }
                "copy" => {
                    rig.runner.copy_scenario(native).await.unwrap();
                }
                "history" => {
                    let page = call(&rig, &owner, "session.history", json!({"from_ordinal":1}))
                        .await
                        .unwrap();
                    assert!(page.to_string().contains(workers.role.handle_id()));
                }
                "erase" => {
                    rig.runner
                        .retire_and_clean_for_test(&reference)
                        .await
                        .unwrap();
                }
                _ => unreachable!(),
            }
        };
        let still_running = async {
            tokio::time::timeout(Duration::from_secs(3), wait)
                .await
                .unwrap_or_else(|_| panic!("{operation} did not reach the workers server"))
                .unwrap();
            assert!(
                workers.wanted.load(SeqCst),
                "{operation} did not ask for a start"
            );
            assert!(!idle.stop_if_elapsed(false, || panic!("too soon for an idle stop")));
            tokio::time::sleep(2 * after).await;
            assert!(!idle.stop_if_elapsed(false, || panic!("{operation} is in flight")));
            release.send(()).unwrap();
        };
        if operation == "fork turn" {
            let attempt = serde_json::from_value(json!({
                "attempt":1, "run_id":"run_fork_fixture", "question_mid":"msg_fork_question"
            }))
            .unwrap();
            let flight = forks.flight(&rig.runner, &fork, "ask-fixture", "question", &attempt);
            tokio::select! {
                _ = forks.turn(&rig.runner, &fork, &flight, "question") => panic!("the fork answered before its turn was released"),
                _ = still_running => {},
            }
        } else {
            tokio::join!(do_work, still_running);
        }
    }
}

#[tokio::test]
async fn worker_follow_up_and_cancel_can_wake_a_standby_holder() {
    for operation in ["send", "cancel"] {
        let (rig, owner, run_id) = recorded_worker().await;
        let workers = rig.workers();
        let session = assert_server(&rig, &owner, workers);
        let native = &session.host.unwrap().id.0;
        let reference = owner.session_ref().unwrap();
        let heads = serve(&rig.host, MODEL).await;
        let server = serve(workers, MODEL).await;
        let _host = super::super::super::start(&rig.runner, workers).await;
        rig.runner.recover().await.unwrap();
        assert!(!workers.wanted.load(SeqCst));

        match operation {
            "send" => {
                call(
                    &rig,
                    &owner,
                    "session.send",
                    json!({
                        "prompt":"follow-up", "send_id":"after-standby", "delivery":"steer"
                    }),
                )
                .await
                .unwrap();
                rig.runner.handover_finished_for_test(&reference).await;
                assert!(hit(&asked(&server), "POST", native, "/prompt"));
            }
            "cancel" => {
                rig.runner
                    .store_for_test()
                    .write(&reference, |tx| {
                        let mut run: RunRecord = tx.run(&run_id)?.unwrap();
                        run.state = "active".into();
                        run.start_message = Some(READ_MID.into());
                        tx.put_run_state(&run_id, &run)
                    })
                    .unwrap();
                let idle = workers.idle.as_ref().unwrap();
                let after = Duration::from_millis(30);
                *idle.after.lock().unwrap() = after;
                for _ in 0..2 {
                    assert!(rig
                        .runner
                        .server_has_outstanding_work(&workers.server_key(), true)
                        .unwrap());
                    assert!(!idle.stop_if_elapsed(true, || panic!("the worker has an active run")));
                    tokio::time::sleep(2 * after).await;
                }
                rig.runner.host_reported(&reference).await;
                assert!(
                    !workers.wanted.load(SeqCst),
                    "observing old work must not wake the holder"
                );
                assert_eq!(
                    call(&rig, &owner, "run.cancel", json!({"run_id":run_id}))
                        .await
                        .unwrap(),
                    "ack"
                );
                assert!(hit(&asked(&server), "POST", native, "/interrupt"));
            }
            _ => unreachable!(),
        }
        assert!(
            workers.wanted.load(SeqCst),
            "{operation} did not start workers"
        );
        assert!(!asked(&heads).iter().any(|request| request.contains(native)));
    }
}

#[tokio::test]
async fn a_queued_worker_send_keeps_the_server_busy_without_a_host_call() {
    let (rig, owner, run_id) = recorded_worker().await;
    let workers = rig.workers();
    let reference = owner.session_ref().unwrap();
    rig.runner
        .store_for_test()
        .write(&reference, |tx| {
            let run: RunRecord = tx.run(&run_id)?.unwrap();
            let mut send: Value = tx.send(&run.send_id)?.unwrap();
            send["send_id"] = json!("queued");
            send["delivery_id"] = json!("not-handed-to-a-host");
            send["state"] = json!("accepted");
            send["delivered"] = Value::Null;
            send["prompt"] = json!("still waiting");
            tx.put_send("queued", &send)
        })
        .unwrap();

    let after = Duration::from_millis(30);
    let idle = workers.idle.as_ref().unwrap();
    *idle.after.lock().unwrap() = after;
    for _ in 0..2 {
        let queued = rig
            .runner
            .server_has_outstanding_work(&workers.server_key(), true)
            .unwrap();
        assert!(queued);
        assert!(!rig
            .runner
            .server_has_outstanding_work(&workers.server_key(), false)
            .unwrap());
        assert!(!idle.stop_if_elapsed(queued, || panic!("a send is queued")));
        tokio::time::sleep(2 * after).await;
    }
}

#[tokio::test]
async fn pending_worker_catch_up_keeps_the_idle_clock_open() {
    let (rig, owner, _) = recorded_worker().await;
    let workers = rig.workers();
    let session = assert_server(&rig, &owner, workers);
    let native = session.host.unwrap().id.0;
    let running = super::super::super::start(&rig.runner, workers).await;
    let idle = workers.idle.as_ref().unwrap();
    let after = Duration::from_millis(30);
    *idle.after.lock().unwrap() = after;

    // Catch-up waits until an attachment can serve its log reads.
    workers.events.0.send(held::HeldEvent::CatchUp {
        session_id: Some(native.clone()),
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while !running._driver.gap_pending(&native) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(!idle.stop_if_elapsed(false, || panic!("too soon for an idle stop")));
    tokio::time::sleep(2 * after).await;
    assert!(!idle.stop_if_elapsed(false, || panic!("the driver still owes a catch-up")));
}

#[tokio::test]
async fn a_worker_plugin_exchange_keeps_the_idle_clock_open() {
    let rig = Rig::new(true);
    let workers = rig.workers();
    let idle = workers.idle.as_ref().unwrap();
    let after = Duration::from_millis(30);
    *idle.after.lock().unwrap() = after;
    workers
        .seams
        .plugin_exchange
        .set(Default::default())
        .unwrap();
    let (arrived, release) = workers.seams.plugin_exchange.get().unwrap();
    let endpoint = endpoint::Endpoint::new(rig.runner.clone(), workers.clone());

    let checking = async {
        tokio::time::timeout(Duration::from_secs(2), arrived.notified())
            .await
            .unwrap();
        assert!(!idle.stop_if_elapsed(false, || panic!("too soon for an idle stop")));
        tokio::time::sleep(2 * after).await;
        assert!(!idle.stop_if_elapsed(false, || panic!("the plugin is waiting for an answer")));
        release.notify_one();
    };
    let ((status, _), ()) = tokio::join!(
        endpoint.exchange(endpoint.token(), endpoint::SURFACE, json!({})),
        checking,
    );
    assert!(status.is_success());
}
