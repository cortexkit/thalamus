//! Which sessions the watcher's sweep visits on a tick ([`Runner::sweep`]): a settled
//! session waits for a write, its own time or the backstop pass, while a session with
//! work outstanding is visited on every tick.
use super::*;
use cortexkit_role_llm_runner::delivery_order::Mode;
use std::sync::atomic::Ordering;
use std::time::Duration;
use thalamus_harness::ledger::ReceiptState;

/// A binding of the owner on OpenCode 2 session `s{n}` of the stand-in host.
fn owner_of(n: usize) -> Binding {
    let mut binding = stand_in::owner();
    binding.identity = BindIdentity::new(crate::runner::host::OPENCODE2, format!("s{n}"));
    binding
}

/// Session `n` after one turn the host answered: nothing left to do.
async fn settled(rig: &stand_in::Fixture, n: usize) -> String {
    let owner = owner_of(n);
    rig.call(&owner, "session.send", tests::send("hello", "first"))
        .await
        .unwrap();
    let reference = owner.session_ref().unwrap();
    finish_turn(rig, &reference).await;
    reference
}

async fn finish_turn(rig: &stand_in::Fixture, reference: &str) {
    // Admission returns before the host receives the prompt. An answer written
    // first cannot end that turn, and the sweep will keep visiting the live run.
    rig.handover_finished(reference).await;
    rig.observe(reference).await;
    rig.host.answer(&rig.host.only(), "done");
    rig.observe(reference).await;
}

/// Session `n` with a turn the host is still running.
async fn running(rig: &stand_in::Fixture, n: usize) -> String {
    let owner = owner_of(n);
    rig.call(&owner, "session.send", tests::send("hello", "first"))
        .await
        .unwrap();
    let reference = owner.session_ref().unwrap();
    rig.handover_finished(&reference).await;
    rig.observe(&reference).await;
    reference
}

/// How many times the sweep visited each of `sessions` so far.
fn visits(rig: &stand_in::Fixture, sessions: &[&String]) -> Vec<u64> {
    let sets = rig.runner.sweep_sets.lock().unwrap();
    sessions
        .iter()
        .map(|session| sets.visits.get(*session).copied().unwrap_or(0))
        .collect()
}

/// One tick: a sweep, and then the end of the cleanup it started. That work runs on after
/// the sweep and takes a session's lock for a batch at a time. A sweep that meets a taken
/// lock leaves the session to the next tick, so on a loaded machine leftover cleanup would
/// change which tick visits a session, and how often.
async fn sweep(rig: &stand_in::Fixture) {
    rig.runner.sweep().await;
    let cleanups = std::mem::take(&mut *rig.runner.sweep_cleanups.lock().unwrap());
    for cleanup in cleanups {
        cleanup.await.unwrap();
    }
}

/// Sweep until a tick visits none of `sessions`: the visits after the first sweep's may
/// write (held bodies released, say), and a written session is visited once more.
async fn sweep_until_settled(rig: &stand_in::Fixture, sessions: &[&String]) {
    sweep(rig).await;
    for _ in 0..5 {
        let before = visits(rig, sessions);
        sweep(rig).await;
        if visits(rig, sessions) == before {
            return;
        }
    }
    panic!(
        "the sessions were still visited after six ticks: {:?}",
        visits(rig, sessions)
    );
}

#[tokio::test(start_paused = true)]
async fn a_settled_session_is_not_visited_on_later_ticks() {
    let rig = stand_in::fixture();
    let a = settled(&rig, 1).await;
    let b = settled(&rig, 2).await;
    sweep(&rig).await;
    assert_eq!(
        visits(&rig, &[&a, &b]),
        [1, 1],
        "the first sweep after a start visits every session"
    );
    sweep_until_settled(&rig, &[&a, &b]).await;
    let settled_at = visits(&rig, &[&a, &b]);
    for _ in 0..30 {
        tokio::time::advance(Duration::from_secs(1)).await;
        sweep(&rig).await;
    }
    assert_eq!(
        visits(&rig, &[&a, &b]),
        settled_at,
        "a settled session waits for a write, its own time or the backstop pass"
    );
}

#[tokio::test(start_paused = true)]
async fn a_session_written_after_it_settled_is_visited_on_the_next_tick() {
    let rig = stand_in::fixture();
    let a = settled(&rig, 1).await;
    let b = settled(&rig, 2).await;
    sweep_until_settled(&rig, &[&a, &b]).await;
    let before = visits(&rig, &[&a, &b]);
    let session = rig.runner.session(&a).unwrap().unwrap();
    rig.runner
        .store
        .write(&a, |tx| tx.put_session(&session, 1_000_000))
        .unwrap();
    sweep(&rig).await;
    assert_eq!(
        visits(&rig, &[&a, &b]),
        [before[0] + 1, before[1]],
        "only the written session is visited"
    );
}

#[tokio::test(start_paused = true)]
async fn a_session_is_expired_when_its_retention_ends_without_a_write() {
    let rig = stand_in::fixture();
    let a = settled(&rig, 1).await;
    let b = settled(&rig, 2).await;
    let mut session = rig.runner.session(&a).unwrap().unwrap();
    session.retention = Some(30);
    rig.runner
        .store
        .write(&a, |tx| tx.put_session(&session, 1_000_000))
        .unwrap();
    sweep_until_settled(&rig, &[&a, &b]).await;
    assert!(rig
        .runner
        .session(&a)
        .unwrap()
        .unwrap()
        .expired_at
        .is_none());
    // Short of its retention nothing happens.
    rig.clock.store(
        session.last_activity + 29_000,
        std::sync::atomic::Ordering::SeqCst,
    );
    let before = visits(&rig, &[&a, &b]);
    sweep(&rig).await;
    assert_eq!(visits(&rig, &[&a, &b]), before);
    // Once it ends, the next tick expires the session, with nothing written to it
    // meanwhile and long before the backstop pass comes round.
    rig.clock.store(
        session.last_activity + 30_000,
        std::sync::atomic::Ordering::SeqCst,
    );
    sweep(&rig).await;
    assert!(
        rig.runner
            .session(&a)
            .unwrap()
            .unwrap()
            .expired_at
            .is_some(),
        "the session expires at its time"
    );
    assert_eq!(
        visits(&rig, &[&a, &b]),
        [before[0] + 1, before[1]],
        "its own time brought the visit, not the backstop pass"
    );
}

#[tokio::test(start_paused = true)]
async fn the_backstop_pass_visits_every_session_once_a_minute() {
    let rig = stand_in::fixture();
    // On a computer with little memory the processes that don't fit are visited more often.
    rig.runner.idle_processes().fit = Some(5);
    let mut sessions = Vec::new();
    for n in 1..=5 {
        sessions.push(settled(&rig, n).await);
    }
    let sessions: Vec<&String> = sessions.iter().collect();
    sweep_until_settled(&rig, &sessions).await;
    let before = visits(&rig, &sessions);
    // The first pass began with the first sweep; ticks a second apart run through the
    // whole of the next pass and up to the end of the one after.
    for _ in 0..119 {
        tokio::time::advance(Duration::from_secs(1)).await;
        sweep(&rig).await;
    }
    let after = visits(&rig, &sessions);
    let more: Vec<u64> = after.iter().zip(&before).map(|(a, b)| a - b).collect();
    assert_eq!(more, [1; 5], "each session once per pass");
}

#[tokio::test(start_paused = true)]
async fn sweep_backstop_budget_for_settled_parked_sessions() {
    const SETTLED: usize = 120;
    let rig = stand_in::fixture();
    rig.runner.set_resume_after_restart(true);
    let mut parked = Vec::new();
    for n in 0..=SETTLED {
        parked.push(settled(&rig, n).await);
    }
    rig.clock.fetch_add(61_000, Ordering::SeqCst);
    let refs: Vec<_> = parked.iter().collect();
    sweep_until_settled(&rig, &refs).await;
    for reference in &parked {
        assert!(rig.runner.session(reference).unwrap().unwrap().parked);
    }

    let due = parked.pop().unwrap();
    let now = rig.runner.now();
    let mut session = rig.runner.session(&due).unwrap().unwrap();
    session.retention = Some((now - session.last_activity) / 1_000 + 30);
    rig.runner
        .store
        .write(&due, |tx| tx.put_session(&session, now))
        .unwrap();

    let mut busy = Vec::new();
    for n in SETTLED + 1..=SETTLED + 4 {
        busy.push(running(&rig, n).await);
    }
    let cut = running(&rig, SETTLED + 5).await;
    rig.host.stop_turn(&rig.host.only());
    rig.runner
        .seal_session_restart(&cut, "host_exited")
        .await
        .unwrap();
    assert!(rig.runner.waits_for_restart(&cut).unwrap());
    assert_eq!(rig.host.restart_offers.load(Ordering::SeqCst), 0);

    let refs: Vec<_> = parked.iter().collect();
    let before = visits(&rig, &refs);
    tokio::time::advance(Duration::from_secs(60)).await;
    let parked_cost =
        super::tests_sweep_cost::measure_visits(parked.iter().cloned().collect(), async {
            for second in 0..60 {
                if second > 0 {
                    tokio::time::advance(Duration::from_secs(1)).await;
                }
                rig.clock.store(now + second * 1_000, Ordering::SeqCst);
                sweep(&rig).await;
                if second == 0 {
                    assert_eq!(rig.host.restart_offers.load(Ordering::SeqCst), 1);
                    assert!(!rig.runner.waits_for_restart(&cut).unwrap());
                    assert!(rig
                        .runner
                        .session(&due)
                        .unwrap()
                        .unwrap()
                        .expired_at
                        .is_none());
                }
            }
        })
        .await;

    assert!(rig
        .runner
        .session(&due)
        .unwrap()
        .unwrap()
        .expired_at
        .is_some());
    for (reference, (before, after)) in parked
        .iter()
        .zip(before.into_iter().zip(visits(&rig, &refs)))
    {
        assert_eq!(
            after - before,
            1,
            "{reference} should only be visited by the backstop"
        );
        assert!(rig.runner.session(reference).unwrap().unwrap().parked);
    }
    {
        let sets = rig.runner.sweep_sets.lock().unwrap();
        assert!(parked
            .iter()
            .all(|reference| !sets.active.contains(reference)));
        assert!(busy.iter().all(|reference| sets.active.contains(reference)));
    }
    assert_eq!(parked_cost.count_of("visited"), SETTLED);
    let counters = [
        parked_cost.count_of("standalone quiescence snapshot"),
        parked_cost.count_of("standalone restart snapshot"),
        parked_cost.work_calls("observe initial full record load"),
        parked_cost.count_of("runner write transaction"),
        parked_cost.count_of("host state"),
        parked_cost.count_of("host launch"),
        parked_cost.count_of("host stop"),
        parked_cost.count_of("host restart offer"),
    ];
    assert_eq!(counters, [0; 8], "parked visit budget: quiescence, restart, observe decode, writer, state, launch, stop, offer");

    let busy_cost =
        super::tests_sweep_cost::measure_visits(busy.into_iter().collect(), sweep(&rig)).await;
    assert_eq!(busy_cost.work_calls("observe initial full record load"), 4);
    assert_eq!(
        busy_cost.count_of("standalone restart snapshot"),
        0,
        "observation reuses its initial read when the run isn't cut"
    );
}

#[tokio::test(start_paused = true)]
async fn a_session_with_a_running_run_is_visited_on_every_tick() {
    let rig = stand_in::fixture();
    let a = settled(&rig, 1).await;
    let busy = running(&rig, 2).await;
    sweep_until_settled(&rig, &[&a]).await;
    let before = visits(&rig, &[&a, &busy]);
    for _ in 0..5 {
        tokio::time::advance(Duration::from_secs(1)).await;
        sweep(&rig).await;
    }
    assert_eq!(visits(&rig, &[&a, &busy]), [before[0], before[1] + 5]);
    // Once the host answers and reports it, the run ends and the session settles.
    rig.host.answer(&rig.host.only(), "done");
    rig.observe(&busy).await;
    sweep_until_settled(&rig, &[&a, &busy]).await;
}

async fn parked(rig: &stand_in::Fixture) -> String {
    let reference = settled(rig, 1).await;
    rig.clock.fetch_add(61_000, Ordering::SeqCst);
    sweep_until_settled(rig, &[&reference]).await;
    assert!(rig.runner.session(&reference).unwrap().unwrap().parked);
    reference
}

#[tokio::test(start_paused = true)]
async fn the_parked_session_setup_waits_for_the_initial_handover() {
    let rig = stand_in::fixture();
    let owner = owner_of(1);
    let reference = owner.session_ref().unwrap();
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (release, resume) = tokio::sync::oneshot::channel();
    *rig.host.pause_next_delivery.lock().unwrap() = Some((entered, resume));
    rig.call(&owner, "session.send", tests::send("hello", "first"))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), waiting)
        .await
        .unwrap()
        .unwrap();

    let mut finishing = Box::pin(finish_turn(&rig, &reference));
    let pending = futures_util::poll!(&mut finishing).is_pending();
    assert!(
        rig.host.session(|host| host.rows.is_empty()),
        "the stand-in wrote an answer before the prompt"
    );
    assert!(pending, "finishing must wait for hand-over");
    release.send(()).unwrap();
    finishing.await;

    rig.clock.fetch_add(61_000, Ordering::SeqCst);
    sweep_until_settled(&rig, &[&reference]).await;
    assert!(rig.runner.session(&reference).unwrap().unwrap().parked);
}

fn waiting_send(rig: &stand_in::Fixture, session: &str, modes: &[Mode]) -> SendRecord {
    let lineage = rig.runner.session(session).unwrap().unwrap().lineage;
    serde_json::from_value(json!({
        "send_id": "clock-note", "sender": "notifier", "lineage": lineage, "fields": {},
        "delivery": "", "run_id": "notice-run", "delivery_id": "notice:start",
        "state": "accepted", "first": false, "accepted_at": rig.runner.now(),
        "prompt": "Time to check the clock.",
        "ordered": {"modes": modes, "sender": "notifier", "landed_as": null},
    }))
    .unwrap()
}

fn store_send(rig: &stand_in::Fixture, session: &str, send: &SendRecord) {
    rig.runner
        .store
        .write(session, |tx| tx.put_send(&send.send_id, send))
        .unwrap();
}

fn store_notice(rig: &stand_in::Fixture, session: &str, expires_at_ms: Option<u64>) {
    // Store the waiting send without waking the parked host as foreground admission does.
    let mut send = waiting_send(rig, session, &[Mode::TurnSystem, Mode::ToolResult]);
    send.ordered.as_mut().unwrap().expires_at_ms = expires_at_ms;
    store_send(rig, session, &send);
}

fn stored_send(rig: &stand_in::Fixture, session: &str, id: &str) -> SendRecord {
    rig.runner
        .store
        .read(session, |tx| tx.send(id))
        .unwrap()
        .unwrap()
}

#[tokio::test(start_paused = true)]
async fn permanent_relaunch_failure_does_not_poll_only_for_restore() {
    for (reason, notice) in [
        ("invalid_working_directory", false),
        ("project_root_missing", true),
    ] {
        let rig = stand_in::fixture();
        let reference = parked(&rig).await;
        let mut session = rig.runner.session(&reference).unwrap().unwrap();
        session.restore_recovery = true;
        session.relaunch_failure = Some(reason.into());
        rig.runner
            .store
            .write(&reference, |tx| tx.put_session(&session, rig.runner.now()))
            .unwrap();
        if notice {
            store_notice(&rig, &reference, None);
        }
        let before = visits(&rig, &[&reference])[0];
        for _ in 0..5 {
            tokio::time::advance(Duration::from_secs(1)).await;
            rig.clock.fetch_add(1_000, Ordering::SeqCst);
            sweep(&rig).await;
        }
        assert_eq!(visits(&rig, &[&reference])[0] - before, 1, "{reason}");
        let saved = rig.runner.session(&reference).unwrap().unwrap();
        assert!(saved.parked && saved.restore_recovery);
        assert_eq!(saved.relaunch_failure.as_deref(), Some(reason));
        if notice {
            assert!(stored_send(&rig, &reference, "clock-note")
                .delivered
                .is_none());
        }
        // Without the failure the mark still waits for something that needs the host.
        session.relaunch_failure = None;
        rig.runner
            .store
            .write(&reference, |tx| tx.put_session(&session, rig.runner.now()))
            .unwrap();
        sweep(&rig).await;
        let saved = rig.runner.session(&reference).unwrap().unwrap();
        assert!(saved.parked && saved.restore_recovery);
    }
}

/// A marked chat with a message waiting to start is woken by the sweep. One the sweep finds
/// locked is tried again on the next tick, and its recovery is done before the message goes.
#[tokio::test(start_paused = true)]
async fn a_marked_session_with_work_whose_lock_was_busy_is_woken_on_the_next_sweep() {
    let rig = stand_in::fixture();
    let reference = parked(&rig).await;
    let mut session = rig.runner.session(&reference).unwrap().unwrap();
    session.restore_recovery = true;
    rig.runner
        .store
        .write(&reference, |tx| tx.put_session(&session, rig.runner.now()))
        .unwrap();
    let queued = waiting_send(&rig, &reference, &[Mode::IdleStart]);
    store_send(&rig, &reference, &queued);
    let held = rig.runner.lock(&reference).await;
    sweep(&rig).await;
    assert!(rig.runner.session(&reference).unwrap().unwrap().parked);
    assert_eq!(rig.runner.sweep_skips.lock().unwrap()[&reference].passes, 1);
    drop(held);
    // No time passes and nothing is written meanwhile.
    sweep(&rig).await;
    let woken = rig.runner.session(&reference).unwrap().unwrap();
    assert!(!woken.parked && !woken.restore_recovery);
    assert_eq!(
        stored_send(&rig, &reference, &queued.send_id)
            .ordered
            .unwrap()
            .landed_as,
        Some(Mode::IdleStart)
    );
    assert!(rig.runner.sweep_skips.lock().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_parked_session_with_only_a_ride_is_not_revisited_each_tick() {
    let rig = stand_in::fixture();
    let reference = parked(&rig).await;
    store_notice(&rig, &reference, None);

    let cost = super::tests_sweep_cost::measure_visits([reference.clone()].into(), async {
        let before = visits(&rig, &[&reference])[0];
        for _ in 0..5 {
            tokio::time::advance(Duration::from_secs(1)).await;
            rig.clock.fetch_add(1_000, Ordering::SeqCst);
            sweep(&rig).await;
        }
        assert_eq!(
            visits(&rig, &[&reference])[0] - before,
            1,
            "only the write should select the parked session"
        );
    })
    .await;
    assert_eq!(cost.work_calls("observe initial full record load"), 0);
    assert!(rig.runner.session(&reference).unwrap().unwrap().parked);
    assert!(stored_send(&rig, &reference, "clock-note")
        .delivered
        .is_none());
}

#[tokio::test(start_paused = true)]
async fn a_parked_ride_lands_on_the_next_runs_first_fresh_tool_result() {
    for at_start in [true, false] {
        let rig = stand_in::fixture();
        let reference = parked(&rig).await;
        store_notice(&rig, &reference, None);
        sweep_until_settled(&rig, &[&reference]).await;

        let run = rig
            .call(
                &owner_of(1),
                "session.send",
                tests::send("next turn", "next"),
            )
            .await
            .unwrap();
        rig.handover_finished(&reference).await;
        rig.observe(&reference).await;
        assert!(stored_send(&rig, &reference, "clock-note")
            .delivered
            .is_none());

        // The first request can already carry a fresh result. A tool-free first
        // request leaves the send waiting for the result on a later request.
        if !at_start {
            rig.runner
                .land_request_rides(&reference, None)
                .await
                .unwrap();
            assert!(
                stored_send(&rig, &reference, "clock-note")
                    .delivered
                    .is_none(),
                "the tool-free start is not a ride boundary"
            );
        }
        rig.host.push(json!({"id":"next-reply", "type":"assistant", "finish":"tool-calls",
            "time":{"created":2000,"completed":2001},
            "content":[{"type":"tool","id":"next-call","name":"read",
                "state":{"status":"completed","input":{},"content":[{"type":"text","text":"ok"}]}}]}));
        rig.runner.catch_up(&reference).await;
        rig.runner
            .land_request_rides(&reference, None)
            .await
            .unwrap();
        let landed = stored_send(&rig, &reference, "clock-note");
        assert_eq!(landed.run_id, run["run_id"].as_str().unwrap());
        assert_eq!(landed.ordered.unwrap().landed_as, Some(Mode::ToolResult));
        assert_eq!(landed.delivered.unwrap().r#as, "step");
        let rides = rig.runner.request_rides(&reference).unwrap();
        assert_eq!(rides.len(), 1);
        assert_eq!(rides[0].call_key, "next-reply/next-call");
        assert_eq!(rides[0].text, "Time to check the clock.");
    }
}

#[tokio::test(start_paused = true)]
async fn a_parked_ride_expires_at_its_deadline_without_polling() {
    let rig = stand_in::fixture();
    let reference = parked(&rig).await;
    let expires = rig.runner.now() + 5_000;
    store_notice(&rig, &reference, Some(expires));
    sweep(&rig).await;
    let before = visits(&rig, &[&reference]);

    rig.clock.store(expires - 1, Ordering::SeqCst);
    sweep(&rig).await;
    assert_eq!(visits(&rig, &[&reference]), before);
    assert_eq!(
        stored_send(&rig, &reference, "clock-note").state,
        SendState::Accepted
    );

    rig.clock.store(expires, Ordering::SeqCst);
    sweep(&rig).await;
    assert_eq!(visits(&rig, &[&reference]), [before[0] + 1]);
    assert_eq!(
        stored_send(&rig, &reference, "clock-note").state,
        SendState::Expired
    );
}

#[tokio::test(start_paused = true)]
async fn the_sweep_starts_an_ordered_queue_on_an_idle_session() {
    for modes in [
        &[Mode::IdleStart][..],
        &[Mode::ToolResult, Mode::Steer, Mode::IdleStart],
    ] {
        let rig = stand_in::fixture();
        let reference = parked(&rig).await;
        let queued = waiting_send(&rig, &reference, modes);
        store_send(&rig, &reference, &queued);
        assert!(rig
            .runner
            .store
            .read(&reference, |tx| tx
                .live_runs_on::<RunRecord>(&queued.lineage))
            .unwrap()
            .is_empty());

        sweep(&rig).await;

        let started = stored_send(&rig, &reference, &queued.send_id);
        assert_eq!(started.ordered.unwrap().landed_as, Some(Mode::IdleStart));
        let receipt = rig
            .runner
            .receipts
            .record(&DeliveryId(started.delivery_id))
            .unwrap()
            .unwrap();
        assert!(matches!(receipt.state, ReceiptState::Landed { .. }));
    }
}

#[tokio::test(start_paused = true)]
async fn a_queued_refusal_cannot_end_the_previous_just_finished_turn() {
    let rig = stand_in::fixture();
    rig.host.settle_before_start.store(true, Ordering::SeqCst);
    let reference = running(&rig, 1).await;
    let mut session = rig.runner.session(&reference).unwrap().unwrap();
    session.compaction = Some(crate::neutral::session::Item {
        provider: "magic-context".into(),
        preset: "head".into(),
        params: Default::default(),
        composition: Default::default(),
    });
    rig.runner
        .store
        .write(&reference, |tx| tx.put_session(&session, rig.runner.now()))
        .unwrap();
    let first = rig.runner.admitted_run(&reference).unwrap().unwrap().run_id;
    rig.host.answer(&rig.host.only(), "done");
    // The host is idle but its stored answer has not been observed. Queue a wake
    // inside that interval, not after a timer that might miss it.
    rig.clock.fetch_add(1, Ordering::SeqCst);
    let queued = waiting_send(&rig, &reference, &[Mode::IdleStart]);
    store_send(&rig, &reference, &queued);
    let state = |id: &str| {
        rig.runner
            .store
            .read(&reference, |tx| tx.run_state::<RunRecord>(id))
            .unwrap()
            .unwrap()
            .state
    };
    assert_eq!(state(&first), "active");
    let (entered, at_delivery) = tokio::sync::oneshot::channel();
    let (release, wait) = tokio::sync::oneshot::channel();
    *rig.host.pause_next_delivery.lock().unwrap() = Some((entered, wait));
    let observe = async {
        rig.runner.observe(&reference).await;
        rig.observe(&reference).await;
        rig.observe(&reference).await;
    };
    let boundary = async {
        tokio::time::timeout(Duration::from_secs(5), at_delivery)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(state(&first), "completed");
        assert!(rig
            .runner
            .receipts
            .record(&DeliveryId(queued.delivery_id.clone()))
            .unwrap()
            .is_none());
        release.send(()).unwrap();
    };
    tokio::join!(observe, boundary);
    rig.observe(&reference).await;
    assert_eq!(
        rig.runner.admitted_run(&reference).unwrap().unwrap().run_id,
        queued.run_id
    );
    rig.runner.refuse_step_because(
        &reference,
        super::steps::COMPACTION_UNAVAILABLE,
        Some("second prompt only"),
    );
    assert_eq!(
        rig.runner.step_refusal(&reference).unwrap().run_id,
        queued.run_id
    );
    rig.host.stop_turn(&rig.host.only());
    rig.observe(&reference).await;
    assert_eq!(state(&queued.run_id), "error");
    assert_eq!(state(&first), "completed");
}

/// A host whose turns settle one by one is idle again before the runner has ended the run
/// of its last turn. A send with a run of its own goes to it only after that, whether the
/// host has seen the send before (a steer its turn left behind) or not: its requests would
/// otherwise count for the run before it.
#[tokio::test(start_paused = true)]
async fn a_new_run_waits_until_the_run_before_it_has_ended() {
    for seen in [false, true] {
        let rig = stand_in::fixture();
        rig.host.settle_before_start.store(true, Ordering::SeqCst);
        let reference = running(&rig, 1).await;
        let first = rig.runner.admitted_run(&reference).unwrap().unwrap().run_id;
        let session = rig.runner.session(&reference).unwrap().unwrap();
        let mut next = waiting_send(&rig, &reference, &[Mode::IdleStart]);
        next.ordered = None;
        next.delivery = "queue".into();
        let run = crate::runner::events::pending_ordered_run(&session, &next, None);
        rig.runner
            .store
            .write(&reference, |tx| {
                tx.put_run(&run.run_id, &run)?;
                tx.put_send(&next.send_id, &next)
            })
            .unwrap();
        if seen {
            let request = rig
                .runner
                .delivery_request(&session, &next, "Time to check the clock.")
                .unwrap();
            rig.runner
                .ledger
                .lock()
                .unwrap()
                .accept(
                    request,
                    thalamus_harness::ledger::Timestamp(rig.runner.now()),
                )
                .unwrap();
        }
        rig.host.answer(&rig.host.only(), "done");
        let (entered, at_delivery) = tokio::sync::oneshot::channel();
        let (release, wait) = tokio::sync::oneshot::channel();
        *rig.host.pause_next_delivery.lock().unwrap() = Some((entered, wait));
        let observe = async {
            for _ in 0..4 {
                rig.observe(&reference).await;
            }
        };
        let boundary = async {
            tokio::time::timeout(Duration::from_secs(5), at_delivery)
                .await
                .unwrap()
                .unwrap();
            let state = rig
                .runner
                .store
                .read(&reference, |tx| tx.run_state::<RunRecord>(&first))
                .unwrap()
                .unwrap()
                .state;
            release.send(()).unwrap();
            assert_eq!(state, "completed", "seen by the host: {seen}");
        };
        tokio::join!(observe, boundary);
    }
}

#[tokio::test(start_paused = true)]
async fn sweep_delivers_a_queue_after_host_idle_before_intake() {
    let rig = stand_in::fixture();
    let reference = running(&rig, 1).await;
    let queued = waiting_send(&rig, &reference, &[Mode::IdleStart]);
    store_send(&rig, &reference, &queued);
    sweep(&rig).await;
    let scope = super::store::session_facts::without_shadow();
    let initial_observations = rig.host.observations.load(Ordering::SeqCst);
    let initial_body_reads = rig.host.point_reads.load(Ordering::SeqCst);
    let pending = super::tests_sweep_cost::measure_visits([reference.clone()].into(), async {
        for _ in 0..30 {
            tokio::time::advance(Duration::from_secs(1)).await;
            rig.clock.fetch_add(1_000, Ordering::SeqCst);
            drop(rig.runner.lock(&reference).await);
            sweep(&rig).await;
        }
    })
    .await;
    let observations = rig.host.observations.load(Ordering::SeqCst) - initial_observations;
    let body_reads = rig.host.point_reads.load(Ordering::SeqCst) - initial_body_reads;
    println!("30 busy ticks: {observations} stand-in host observations, {body_reads} point reads");
    let state_reads = pending.count_of("host state");
    let locked = pending.count_of("now/locked");
    let run_queries = pending.count_of("live run summary queries");
    super::tests_sweep_cost::print_profile(pending, 30);
    drop(scope);
    assert_eq!(state_reads, 30, "{locked} visits skipped a locked session");
    assert_eq!(
        run_queries, 90,
        "each tick reads live runs for the sweep, the restart gate, and observation"
    );
    assert_eq!(stored_send(&rig, &reference, &queued.send_id).delivery, "");

    // Let the watcher see the host's idle status before intake reports the reply.
    rig.host.answer(&rig.host.only(), "done");
    tokio::time::advance(Duration::from_secs(1)).await;
    rig.clock.fetch_add(1_000, Ordering::SeqCst);
    drop(rig.runner.lock(&reference).await);
    sweep(&rig).await;

    let send = stored_send(&rig, &reference, &queued.send_id);
    assert_eq!(send.ordered.unwrap().landed_as, Some(Mode::IdleStart));
    let receipt = rig
        .runner
        .receipts
        .record(&DeliveryId(send.delivery_id))
        .unwrap()
        .unwrap();
    assert!(matches!(receipt.state, ReceiptState::Landed { .. }));
    assert!(rig.host.session(|host| host.busy));
    rig.runner.host_reported(&reference).await;
}

#[tokio::test(start_paused = true)]
async fn a_handed_send_without_a_live_run_is_observed_each_tick() {
    let rig = stand_in::fixture();
    let reference = running(&rig, 1).await;
    *rig.host.hold_next_handoff.lock().unwrap() = true;
    let mut params = tests::send("handed but not confirmed", "handed");
    params["delivery"] = json!("steer");
    rig.call(&owner_of(1), "session.send", params)
        .await
        .unwrap();
    rig.handover_finished(&reference).await;
    rig.host.answer(&rig.host.only(), "done");
    rig.observe(&reference).await;
    let handed = stored_send(
        &rig,
        &reference,
        &json!(["prefrontal-core", "handed"]).to_string(),
    );
    let delivery_id = DeliveryId(handed.delivery_id.clone());
    let receipt_state = || {
        rig.runner
            .receipts
            .record(&delivery_id)
            .unwrap()
            .unwrap()
            .state
    };
    assert_eq!(receipt_state(), ReceiptState::HandedToHost);
    assert!(rig
        .runner
        .store
        .read(&reference, |tx| tx
            .live_runs_on::<RunRecord>(&handed.lineage))
        .unwrap()
        .is_empty());

    let cost = super::tests_sweep_cost::measure_visits([reference.clone()].into(), async {
        for _ in 0..5 {
            tokio::time::advance(Duration::from_secs(1)).await;
            rig.clock.fetch_add(1_000, Ordering::SeqCst);
            // Wait for any earlier session work so a contended lock doesn't mask
            // whether the sweep asks the host about the receipt.
            drop(rig.runner.lock(&reference).await);
            sweep(&rig).await;
        }
    })
    .await;
    assert_eq!(receipt_state(), ReceiptState::HandedToHost);
    assert!(stored_send(&rig, &reference, &handed.send_id)
        .delivered
        .is_none());
    assert_eq!(
        cost.work_calls("observe initial full record load"),
        5,
        "every tick should observe the handed send ({} visits skipped a locked session)",
        cost.count_of("now/locked")
    );
}

/// Process CPU time used so far, every thread, user and system, in microseconds.
fn process_cpu_us() -> u64 {
    crate::tests::process_cpu_us()
}

/// What one watcher tick costs with 1,300 settled sessions and five running ones, the
/// shape of a long-used store: process CPU per tick over 60 ticks a second apart.
/// Release mode with `--nocapture`.
#[tokio::test]
#[ignore = "a measurement: run in release mode with --ignored --nocapture"]
async fn sweep_cost_with_1300_idle_and_5_busy_sessions() {
    let rig = stand_in::fixture();
    let started = std::time::Instant::now();
    for n in 1..=1_300 {
        settled(&rig, n).await;
    }
    for n in 1_301..=1_305 {
        running(&rig, n).await;
    }
    println!("made 1,305 sessions in {:?}", started.elapsed());
    let cpu = process_cpu_us();
    let wall = std::time::Instant::now();
    sweep(&rig).await;
    println!(
        "first sweep (every session): {} ms CPU, {:?}",
        (process_cpu_us() - cpu) / 1_000,
        wall.elapsed()
    );
    // Let the visits' own writes settle, then wait for the backstop pass to start, so the
    // ticks measured run one whole pass.
    for _ in 0..3 {
        sweep(&rig).await;
    }
    tokio::time::sleep(Duration::from_secs(60)).await;
    let mut ticks = Vec::new();
    for _ in 0..60 {
        tokio::time::sleep(Duration::from_millis(1_000)).await;
        let cpu = process_cpu_us();
        sweep(&rig).await;
        ticks.push(process_cpu_us() - cpu);
    }
    ticks.sort_unstable();
    let total: u64 = ticks.iter().sum();
    println!(
        "sweep CPU per tick over {} ticks: mean {} us, median {} us, max {} us",
        ticks.len(),
        total / ticks.len() as u64,
        ticks[ticks.len() / 2],
        ticks[ticks.len() - 1]
    );
}

/// Session `reference` with a plan change pending since `since_ms` under
/// `notes_until_rebuild`, waiting for a reconcile point.
fn with_pending_change(rig: &stand_in::Fixture, reference: &str, since_ms: u64) {
    let mut session = rig.runner.session(reference).unwrap().unwrap();
    session.change.pending = Some(
        serde_json::from_value(serde_json::json!({
            "generation": 2, "policy": "notes_until_rebuild",
            "plan_identity": "p2", "accepted_lineage": "l1",
            "selections": [], "tools": [], "tools_changed": false,
            "baseline": {"items": [], "tool_names": [], "accepted_generation": 2,
                "applied_generation": 0, "rungs": {"tools": [], "system_text": []}},
            "system_changed": false, "removed": [],
        }))
        .unwrap(),
    );
    session.change.pending_since_ms = Some(since_ms);
    rig.runner
        .store
        .write(reference, |tx| tx.put_session(&session, since_ms))
        .unwrap();
}

/// A pending plan change that waits for a run's start needs no visit on a host that takes
/// it at its next run's start: the session settles as any other.
#[tokio::test(start_paused = true)]
async fn a_pending_change_on_a_host_that_installs_at_a_runs_start_is_not_visited() {
    let rig = stand_in::fixture();
    rig.host
        .in_place
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let a = settled(&rig, 1).await;
    let now = rig.clock.load(std::sync::atomic::Ordering::SeqCst);
    with_pending_change(&rig, &a, now);
    sweep_until_settled(&rig, &[&a]).await;
    let settled_at = visits(&rig, &[&a]);
    for _ in 0..30 {
        tokio::time::advance(Duration::from_secs(1)).await;
        sweep(&rig).await;
    }
    assert_eq!(
        visits(&rig, &[&a]),
        settled_at,
        "a change the next run's start installs is no work for the sweep"
    );
}

/// On a host that is restarted on a change, a pending change that isn't due gets no visit
/// of its own: even after six hours, the session is visited exactly as often as one with
/// nothing pending, so its age doesn't make it due.
#[tokio::test(start_paused = true)]
async fn a_pending_change_on_a_restarted_host_is_not_visited_for_its_age() {
    let rig = stand_in::fixture();
    let a = settled(&rig, 1).await;
    let control = settled(&rig, 2).await;
    let now = rig.clock.load(std::sync::atomic::Ordering::SeqCst);
    with_pending_change(&rig, &a, now);
    sweep_until_settled(&rig, &[&a, &control]).await;
    let settled_at = visits(&rig, &[&a, &control]);
    for _ in 0..30 {
        tokio::time::advance(Duration::from_secs(1)).await;
        sweep(&rig).await;
    }
    assert_eq!(visits(&rig, &[&a]), settled_at[..1], "not due: not visited");
    rig.clock.store(
        now + 6 * 60 * 60 * 1000 + 60_000,
        std::sync::atomic::Ordering::SeqCst,
    );
    sweep(&rig).await;
    let after = visits(&rig, &[&a, &control]);
    assert_eq!(
        after[0] - settled_at[0],
        after[1] - settled_at[1],
        "the pending change was visited for its age: {after:?} from {settled_at:?}"
    );
    let session = rig.runner.session(&a).unwrap().unwrap();
    assert!(
        session.change.pending.is_some(),
        "the change applied on its age"
    );
    assert_eq!(session.baseline.applied_generation, 0);
}

/// Hold the next read of a chat's state at the host: fires once it is held, and goes on
/// when the sender is used or dropped.
fn hang_next_state(
    rig: &stand_in::Fixture,
) -> (
    tokio::sync::oneshot::Receiver<()>,
    tokio::sync::oneshot::Sender<()>,
) {
    let (started, hangs) = tokio::sync::oneshot::channel();
    let (go_on, resume) = tokio::sync::oneshot::channel();
    *rig.host.pause_next_state.lock().unwrap() = Some((started, resume));
    (hangs, go_on)
}

#[tokio::test(start_paused = true)]
async fn a_chat_whose_host_hangs_delays_no_other_chats_visits() {
    let rig = stand_in::fixture();
    let chats = [running(&rig, 1).await, running(&rig, 2).await];
    let (hangs, go_on) = hang_next_state(&rig);
    let watcher = rig.runner.spawn_watcher();
    tokio::time::timeout(Duration::from_secs(5), hangs)
        .await
        .expect("no visit read a chat's state")
        .unwrap();
    let count = || visits(&rig, &[&chats[0], &chats[1]]);
    let visited_since = |before: Vec<u64>| {
        let later = count().into_iter().zip(before);
        later.filter(|(after, before)| after > before).count()
    };
    tokio::time::sleep(Duration::from_secs(2)).await;
    let before = count();
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(visited_since(before), 1, "only the hanging chat waits");
    go_on.send(()).unwrap();
    tokio::time::sleep(Duration::from_secs(2)).await;
    let before = count();
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(visited_since(before), 2);
    watcher.abort();
}

/// One chat's host hangs while it is recovered, and the other's refuses at first. The second
/// is recovered when its next try is due.
#[tokio::test(start_paused = true)]
async fn a_recovery_that_hangs_delays_no_other_chats_next_try() {
    let mut rig = stand_in::fixture();
    for n in [1, 2] {
        running(&rig, n).await;
    }
    rig.host.forget();
    rig.restart();
    *rig.host.refuse.lock().unwrap() = Some(json!({"error": "pi_start_failed"}));
    let (hangs, go_on) = hang_next_state(&rig);
    rig.runner.expect_recovery();
    let watcher = rig.runner.spawn_watcher();
    tokio::time::timeout(Duration::from_secs(5), hangs)
        .await
        .expect("no recovery read a chat's state")
        .unwrap();
    let pending = || {
        rig.runner.recovery_status()["pending"]
            .as_array()
            .unwrap()
            .len()
    };
    assert_eq!(pending(), 2);
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert_eq!(pending(), 1, "the refused chat was tried again");
    go_on.send(()).unwrap();
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(pending(), 0);
    watcher.abort();
}

/// An idle chat's window leaves memory after two hours, a working chat's stays.
#[tokio::test(start_paused = true)]
async fn only_an_idle_chats_window_is_let_go_after_two_hours() {
    let rig = stand_in::fixture();
    let idle = settled(&rig, 1).await;
    let busy = running(&rig, 2).await;
    let native = |reference: &str| {
        let session = rig.runner.session(reference).unwrap().unwrap();
        session.host.unwrap().id.0
    };
    // One pass visits every session.
    let pass = async || {
        for _ in 0..=60 {
            tokio::time::advance(Duration::from_secs(1)).await;
            sweep(&rig).await;
        }
    };
    pass().await;
    // A short break costs the next message no fresh read of the window.
    rig.clock.fetch_add(110 * 60 * 1000, Ordering::SeqCst);
    pass().await;
    assert!(rig.host.let_go.lock().unwrap().is_empty());
    rig.clock.fetch_add(10 * 60 * 1000, Ordering::SeqCst);
    pass().await;
    let let_go = rig.host.let_go.lock().unwrap().clone();
    assert!(let_go.contains(&native(&idle)), "{let_go:?}");
    assert!(!let_go.contains(&native(&busy)), "{let_go:?}");
}
