//! Which sessions the watcher's sweep visits on a tick ([`Runner::sweep`]): a settled
//! session waits for a write, its own time or the backstop pass, while a session with
//! work outstanding is visited on every tick.
use super::*;
use std::time::Duration;

/// A binding of the owner on OpenCode 2 session `s{n}` of the stand-in host.
fn owner_of(n: usize) -> Binding {
    let mut binding = stand_in::owner();
    binding.identity = BindIdentity::new(crate::opencode2::HARNESS, format!("s{n}"));
    binding
}

/// Session `n` after one turn the host answered: nothing left to do.
async fn settled(rig: &stand_in::Fixture, n: usize) -> String {
    let owner = owner_of(n);
    rig.call(&owner, "session.send", tests::send("hello", "first"))
        .await
        .unwrap();
    let reference = owner.session_ref().unwrap();
    rig.observe(&reference).await;
    rig.host.answer(&rig.host.only(), "done");
    rig.observe(&reference).await;
    reference
}

/// Session `n` with a turn the host is still running.
async fn running(rig: &stand_in::Fixture, n: usize) -> String {
    let owner = owner_of(n);
    rig.call(&owner, "session.send", tests::send("hello", "first"))
        .await
        .unwrap();
    let reference = owner.session_ref().unwrap();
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

/// Sweep until a tick visits none of `sessions`: the visits after the first sweep's may
/// write (held bodies released, say), and a written session is visited once more.
async fn sweep_until_settled(rig: &stand_in::Fixture, sessions: &[&String]) {
    rig.runner.sweep().await;
    for _ in 0..5 {
        let before = visits(rig, sessions);
        rig.runner.sweep().await;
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
    rig.runner.sweep().await;
    assert_eq!(
        visits(&rig, &[&a, &b]),
        [1, 1],
        "the first sweep after a start visits every session"
    );
    sweep_until_settled(&rig, &[&a, &b]).await;
    let settled_at = visits(&rig, &[&a, &b]);
    for _ in 0..30 {
        tokio::time::advance(Duration::from_secs(1)).await;
        rig.runner.sweep().await;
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
    rig.runner.sweep().await;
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
    rig.runner.sweep().await;
    assert_eq!(visits(&rig, &[&a, &b]), before);
    // Once it ends, the next tick expires the session, with nothing written to it
    // meanwhile and long before the backstop pass comes round.
    rig.clock.store(
        session.last_activity + 30_000,
        std::sync::atomic::Ordering::SeqCst,
    );
    rig.runner.sweep().await;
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
        rig.runner.sweep().await;
    }
    let after = visits(&rig, &sessions);
    let more: Vec<u64> = after.iter().zip(&before).map(|(a, b)| a - b).collect();
    assert_eq!(more, [1; 5], "each session once per pass");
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
        rig.runner.sweep().await;
    }
    assert_eq!(visits(&rig, &[&a, &busy]), [before[0], before[1] + 5]);
    // Once the host answers and reports it, the run ends and the session settles.
    rig.host.answer(&rig.host.only(), "done");
    rig.observe(&busy).await;
    sweep_until_settled(&rig, &[&a, &busy]).await;
}

/// Process CPU time used so far, every thread, user and system, in microseconds.
fn process_cpu_us() -> u64 {
    let at = rustix::time::clock_gettime(rustix::time::ClockId::ProcessCPUTime);
    at.tv_sec as u64 * 1_000_000 + at.tv_nsec as u64 / 1_000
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
    rig.runner.sweep().await;
    println!(
        "first sweep (every session): {} ms CPU, {:?}",
        (process_cpu_us() - cpu) / 1_000,
        wall.elapsed()
    );
    // Let the visits' own writes settle, then wait for the backstop pass to start, so the
    // ticks measured run one whole pass.
    for _ in 0..3 {
        rig.runner.sweep().await;
    }
    tokio::time::sleep(Duration::from_secs(60)).await;
    let mut ticks = Vec::new();
    for _ in 0..60 {
        tokio::time::sleep(Duration::from_millis(1_000)).await;
        let cpu = process_cpu_us();
        rig.runner.sweep().await;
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
/// `notes_until_rebuild`, not due before six hours pass.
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
        rig.runner.sweep().await;
    }
    assert_eq!(
        visits(&rig, &[&a]),
        settled_at,
        "a change the next run's start installs is no work for the sweep"
    );
}

/// On a host that is restarted on a change, a pending change that isn't due yet waits for
/// the time six hours pending make it due, and is visited then.
#[tokio::test(start_paused = true)]
async fn a_pending_change_on_a_restarted_host_is_visited_when_it_is_due() {
    let rig = stand_in::fixture();
    let a = settled(&rig, 1).await;
    let now = rig.clock.load(std::sync::atomic::Ordering::SeqCst);
    with_pending_change(&rig, &a, now);
    sweep_until_settled(&rig, &[&a]).await;
    let settled_at = visits(&rig, &[&a]);
    for _ in 0..30 {
        tokio::time::advance(Duration::from_secs(1)).await;
        rig.runner.sweep().await;
    }
    assert_eq!(visits(&rig, &[&a]), settled_at, "not due: not visited");
    rig.clock.store(
        now + super::plan_notes::PENDING_CEILING_MS,
        std::sync::atomic::Ordering::SeqCst,
    );
    rig.runner.sweep().await;
    assert!(
        visits(&rig, &[&a])[0] > settled_at[0],
        "due after six hours: visited, so its idle check can apply it"
    );
}
