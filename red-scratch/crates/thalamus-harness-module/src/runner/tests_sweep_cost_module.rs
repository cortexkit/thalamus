use crate::runner::tests_sweep_cost::cpu_us;
use crate::runner::tests_sweep_cost::large_plan;
use crate::runner::tests_sweep_cost::owner_of;
use crate::runner::tests_sweep_cost::print_profile;
use crate::runner::tests_sweep_cost::Profile;
use crate::runner::tests_sweep_cost::*;
use crate::runner::*;
use crate::sqlite_integer::read_usize;
use cortexkit_role_llm_runner::send::Delivered;
use serde_json::json;
use std::time::Duration;

/// One minute's backstop pass, with intake writes five times per watcher tick. Both
/// clocks advance without sleeping; CPU is measured only while the sweep runs, not
/// during setup or intake. Run alone in release mode with `--ignored --nocapture`.
/// Set `THALAMUS_MEASURE_DRAIN_TICK` to measure just one drain check on the same fixture.
#[tokio::test(start_paused = true)]
#[ignore = "a measurement: run in release mode with --ignored --nocapture"]
async fn sweep_cost_with_frozen_plans_and_intake() {
    let rig = stand_in::fixture();
    rig.host
        .in_place
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let plan = large_plan(&rig);
    let mut busy = Vec::new();
    for n in 0..1_330 {
        let owner = owner_of(n);
        rig.call(
            &owner,
            "session.send",
            json!({"prompt": "hello", "send_id": "first", "plan": plan}),
        )
        .await
        .unwrap();
        let reference = owner.session_ref().unwrap();
        rig.handover_finished(&reference).await;
        rig.observe(&reference).await;
        let native = rig
            .runner
            .session(&reference)
            .unwrap()
            .unwrap()
            .host
            .unwrap()
            .id;
        if n < 10 {
            busy.push((reference, native.0));
        } else {
            rig.host.answer(&native.0, "done");
            rig.observe(&reference).await;
        }
        if n < 30 {
            let mut session = rig
                .runner
                .session(&owner.session_ref().unwrap())
                .unwrap()
                .unwrap();
            session.head = true;
            if n < 25 {
                large_change(&mut session, 24);
            }
            rig.runner
                .store
                .write(&owner.session_ref().unwrap(), |tx| {
                    tx.put_session(&session, rig.runner.now())
                })
                .unwrap();
        }
    }
    let sample = rig.runner.session(&busy[0].0).unwrap().unwrap();
    let row_bytes: usize = rig
        .store
        .with_conn(|c| {
            c.query_row(
                "SELECT length(record) FROM harness_runner_session WHERE session_ref=?1",
                [&busy[0].0],
                |r| read_usize(r, 0),
            )
        })
        .unwrap();
    println!("sessions=1330 busy=10 tools={} tool_bytes={} whole_record_bytes={} stored_record_bytes={row_bytes}",
        sample.frozen[crate::runner::session_change::HOST_TOOLS].as_array().unwrap().len(),
        serde_json::to_vec(&sample.frozen[crate::runner::session_change::HOST_TOOLS]).unwrap().len(),
        serde_json::to_vec(&sample).unwrap().len());
    let mut history_sends = 0;
    for (n, (reference, _)) in busy.iter().enumerate() {
        let count = 1_500 + n * (3_821 - 1_500) / 9;
        let mut seed: SendRecord = rig
            .runner
            .store
            .snapshot(reference, |tx| Ok(tx.sends::<SendRecord>()?.pop()))
            .unwrap()
            .unwrap();
        seed.prompt = None;
        seed.reconcile_deadline_ms = None;
        for field in 0..10 {
            seed.fields
                .insert(format!("historical-field-{field}"), "a".repeat(64));
        }
        rig.runner
            .store
            .write(reference, |tx| {
                for i in 0..count {
                    let mut send = seed.clone();
                    send.send_id = format!("history-{i}");
                    send.run_id = format!("history-run-{i}");
                    send.delivery_id = format!("history-delivery-{i}");
                    send.delivered = Some(Delivered::new(if i % 3 == 0 { "step" } else { "turn" }));
                    tx.put_send(&send.send_id, &send)?;
                }
                Ok(())
            })
            .unwrap();
        history_sends += count;
    }
    println!("historical accepted/delivered sends={history_sends}, per busy session=1500..3821");
    let large_rows: (usize, usize, usize) = rig.store.with_conn(|c| c.query_row(
        "SELECT count(*), min(length(record)), max(length(record)) FROM harness_runner_session WHERE length(record)>100000", [],
        |r| Ok((read_usize(r, 0)?, read_usize(r, 1)?, read_usize(r, 2)?))
    )).unwrap();
    println!(
        "large inline change rows: {large_rows:?}; sample change bytes={}",
        serde_json::to_vec(&sample.change).unwrap().len()
    );
    let live_send_index: String = rig
        .store
        .with_conn(|c| {
            c.query_row(
                "SELECT sql FROM sqlite_schema WHERE name='harness_runner_live_send'",
                [],
                |r| r.get(0),
            )
        })
        .unwrap();
    println!("live-send index: {live_send_index}");
    // Long-idle sessions have already stopped their private host. Keep thirty heads,
    // ten of them running; the other 1,300 are parked before timing starts.
    rig.clock
        .fetch_add(61_000, std::sync::atomic::Ordering::SeqCst);
    for _ in 0..4 {
        rig.runner.sweep().await;
    }
    // Skip the initial full sweep; measure a whole subsequent backstop pass.
    tokio::time::advance(Duration::from_secs(60)).await;
    // Measure the production path; functional tests still compare hits with SQLite.
    let _no_shadow = store::session_facts::without_shadow();
    if std::env::var_os("THALAMUS_MEASURE_DRAIN_TICK").is_some() {
        measure_drain_tick(&rig);
        return;
    }
    let mut ticks = Vec::new();
    let mut profile = Profile::default();
    for tick in 0..60 {
        for pass in 0..5 {
            tokio::time::advance(Duration::from_millis(200)).await;
            rig.clock
                .fetch_add(200, std::sync::atomic::Ordering::SeqCst);
            for (reference, native) in &busy {
                rig.host.sessions.lock().unwrap().get_mut(native).unwrap().rows.push(json!({
                    "id": format!("cost-{tick}-{pass}"), "type": "assistant",
                    "time": {"created": tick * 1000 + pass * 200, "completed": tick * 1000 + pass * 200},
                    "finish": "tool-calls", "content": [{"type": "text", "text": "Working on the next part."}]
                }));
                rig.runner.catch_up(reference).await;
            }
        }
        PROFILE.with_borrow_mut(|slot| *slot = Some(profile));
        let cpu = cpu_us();
        rig.runner.sweep().await;
        ticks.push(cpu_us() - cpu);
        profile = PROFILE.with_borrow_mut(|slot| slot.take().unwrap());
    }
    let total: u64 = ticks.iter().sum();
    ticks.sort_unstable();
    println!(
        "sweep CPU: {} ticks, mean {} us, p50 {} us, p95 {} us, max {} us",
        ticks.len(),
        total / ticks.len() as u64,
        ticks[30],
        ticks[57],
        ticks[59]
    );
    print_profile(profile, ticks.len());

    let health = crate::health::Health::default();
    health.runner(&rig.runner);
    let checks = 2_000;
    PROFILE.with_borrow_mut(|slot| *slot = Some(Profile::default()));
    let cpu = cpu_us();
    for _ in 0..checks {
        std::hint::black_box(health.report());
    }
    let total = cpu_us() - cpu;
    println!(
        "health CPU: {checks} checks, mean {:.2} us",
        total as f64 / checks as f64
    );
    print_profile(PROFILE.with_borrow_mut(|slot| slot.take().unwrap()), checks);
}

fn measure_drain_tick(rig: &stand_in::Fixture) {
    let host = crate::opencode2::held::HOST_ID;
    rig.runner.begin_host_drain(
        host,
        held_ends::HeldHost::Opencode2,
        "measure a changed launch".into(),
        Duration::from_secs(600),
    );
    let started = std::time::Instant::now();
    let cpu = cpu_us();
    let idle = rig.runner.host_drain_idle(host).unwrap();
    println!(
        "drain tick: {} us CPU, {} us wall",
        cpu_us() - cpu,
        started.elapsed().as_micros()
    );
    assert!(!idle, "the ten running turns must keep the old server busy");
    assert_eq!(rig.runner.host_drain_health()[host]["running_turns"], 10);
}
