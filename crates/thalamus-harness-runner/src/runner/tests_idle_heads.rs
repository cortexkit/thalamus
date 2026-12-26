//! When an agent's chat (a head) has its own process, that process stops after a long idle
//! time, or sooner when more stand idle than fit. The next message starts it again.
use super::*;
use std::sync::atomic::Ordering;
use std::time::Duration;

const MINUTE: u64 = 60_000;

fn owner_of(n: usize) -> Binding {
    let mut binding = stand_in::owner();
    binding.identity = BindIdentity::new(crate::runner::host::OPENCODE2, format!("s{n}"));
    binding
}

/// A host whose heads' processes stop after half an hour.
fn rig() -> stand_in::Fixture {
    let rig = stand_in::fixture();
    *rig.host.idle_heads.lock().unwrap() = Some(Duration::from_secs(30 * 60));
    rig
}

/// Head `n` with a turn its host still runs.
async fn working(rig: &stand_in::Fixture, n: usize) -> String {
    let owner = owner_of(n);
    rig.call(&owner, "session.send", tests::send("hello", "first"))
        .await
        .unwrap();
    let reference = owner.session_ref().unwrap();
    rig.handover_finished(&reference).await;
    let mut session = rig.runner.session(&reference).unwrap().unwrap();
    session.head = true;
    rig.runner
        .store
        .write(&reference, |tx| tx.put_session(&session, rig.runner.now()))
        .unwrap();
    rig.observe(&reference).await;
    reference
}

async fn answer(rig: &stand_in::Fixture, reference: &str) {
    rig.host.answer(&native(rig, reference), "done");
    rig.observe(reference).await;
}

/// Head `n` after one answered turn.
async fn idle(rig: &stand_in::Fixture, n: usize) -> String {
    let reference = working(rig, n).await;
    answer(rig, &reference).await;
    reference
}

fn native(rig: &stand_in::Fixture, reference: &str) -> String {
    let session = rig.runner.session(reference).unwrap().unwrap();
    session.host.unwrap().id.0
}

fn stopped(rig: &stand_in::Fixture, reference: &str) -> bool {
    let running = host::Host::running_processes(&*rig.host).contains(&reference.to_owned());
    let session = rig.runner.session(reference).unwrap().unwrap();
    assert_eq!(running, !session.parked, "{reference}");
    assert!(!session.parked_recovery, "{reference} couldn't be moved");
    session.parked
}

async fn pass(rig: &stand_in::Fixture, ms: u64) {
    rig.clock.fetch_add(ms, Ordering::SeqCst);
    // Long enough for the running processes to be counted again.
    tokio::time::advance(Duration::from_secs(61)).await;
    for _ in 0..3 {
        rig.runner.sweep().await;
    }
}

#[tokio::test(start_paused = true)]
async fn an_idle_heads_process_stops_and_its_next_message_starts_it_again() {
    let rig = rig();
    let (chat, busy) = (idle(&rig, 1).await, working(&rig, 2).await);
    pass(&rig, 29 * MINUTE).await;
    assert!(!stopped(&rig, &chat));
    pass(&rig, MINUTE).await;
    assert!(stopped(&rig, &chat));
    assert!(!stopped(&rig, &busy), "a working chat was stopped");

    let before = rig.host.launches.lock().unwrap().len();
    rig.call(&owner_of(1), "session.send", tests::send("go on", "second"))
        .await
        .unwrap();
    rig.handover_finished(&chat).await;
    rig.observe(&chat).await;
    assert_eq!(rig.host.launches.lock().unwrap().len(), before + 1);
    assert!(!stopped(&rig, &chat));
    answer(&rig, &chat).await;
    let read = rig
        .call(&owner_of(1), "session.history", json!({}))
        .await
        .unwrap();
    assert_eq!(read["messages"].as_array().unwrap().len(), 4, "{read}");
}

/// A host that doesn't say so never has its heads stopped, as before.
#[tokio::test(start_paused = true)]
async fn a_shared_hosts_heads_stay() {
    let rig = stand_in::fixture();
    let chat = idle(&rig, 1).await;
    pass(&rig, 24 * 60 * MINUTE).await;
    assert!(!stopped(&rig, &chat));
}

/// Reads of a stopped chat don't start its process where resuming would.
#[tokio::test(start_paused = true)]
async fn reading_a_stopped_chat_starts_no_process() {
    let rig = rig();
    rig.host
        .resumes_with_a_process
        .store(true, Ordering::SeqCst);
    let chat = idle(&rig, 1).await;
    let read = async || {
        let history = rig.call(&owner_of(1), "session.history", json!({})).await;
        let head = rig.call(&owner_of(1), "session.head", json!({})).await;
        (
            history.unwrap()["messages"].clone(),
            head.unwrap()["last_ordinal"].clone(),
        )
    };
    let before = read().await;
    pass(&rig, 30 * MINUTE).await;
    assert!(stopped(&rig, &chat));
    assert_eq!(read().await, before);
    assert!(stopped(&rig, &chat), "a read started the process");
}

/// An open chat is read every second. Reads repeat a launch that was refused for good once a
/// minute, and a message repeats it at once.
#[tokio::test(start_paused = true)]
async fn reads_seldom_repeat_a_launch_that_was_refused_for_good() {
    let rig = rig();
    let chat = idle(&rig, 1).await;
    pass(&rig, 30 * MINUTE).await;
    assert!(stopped(&rig, &chat));
    let refuse =
        || *rig.host.refuse.lock().unwrap() = Some(json!({"error": "project_root_missing"}));
    // The stand-in takes the refusal back once a launch met it.
    let tried = || rig.host.refuse.lock().unwrap().take().is_none();
    let tries = async |reads: usize| {
        let mut tries = 0;
        for _ in 0..reads {
            refuse();
            let history = rig.call(&owner_of(1), "session.history", json!({})).await;
            assert_eq!(history.unwrap()["messages"].as_array().unwrap().len(), 2);
            tries += usize::from(tried());
        }
        tries
    };
    assert_eq!(tries(5).await, 1);
    pass(&rig, MINUTE).await;
    assert_eq!(tries(5).await, 1);
    refuse();
    let sent = tests::send("go on", "second");
    rig.call(&owner_of(1), "session.send", sent).await.unwrap();
    assert!(tried(), "a message waits for no pause");
}

/// After a restart only the chats used in the last half hour get their process back at once.
#[tokio::test(start_paused = true)]
async fn a_restart_starts_no_process_of_a_chat_idle_for_long() {
    let mut rig = rig();
    let (stopped_before, long_idle) = (idle(&rig, 1).await, idle(&rig, 2).await);
    pass(&rig, 30 * MINUTE).await;
    assert!(stopped(&rig, &stopped_before) && stopped(&rig, &long_idle));
    // The second one's process still ran when the module stopped.
    rig.call(&owner_of(2), "session.send", tests::send("go on", "second"))
        .await
        .unwrap();
    rig.handover_finished(&long_idle).await;
    rig.observe(&long_idle).await;
    answer(&rig, &long_idle).await;
    rig.clock.fetch_add(20 * MINUTE, Ordering::SeqCst);
    let recent = idle(&rig, 3).await;
    rig.clock.fetch_add(10 * MINUTE, Ordering::SeqCst);

    rig.host.forget();
    rig.restart();
    let before = rig.host.launches.lock().unwrap().len();
    rig.runner.recover().await.unwrap();
    assert_eq!(rig.host.launches.lock().unwrap().len(), before + 1);
    assert!(!stopped(&rig, &recent));
    assert!(stopped(&rig, &stopped_before) && stopped(&rig, &long_idle));
    for n in [1, 2] {
        rig.call(&owner_of(n), "session.send", tests::send("again", "third"))
            .await
            .unwrap();
        assert!(!stopped(&rig, &owner_of(n).session_ref().unwrap()));
    }
}

/// With more idle processes than fit, the ones idle the longest stop once they are idle for
/// a minute. A working chat stays, and so does every chat's next message.
#[tokio::test(start_paused = true)]
async fn the_longest_idle_processes_stop_first_when_too_many_stand_idle() {
    let rig = rig();
    rig.runner.idle_processes.lock().unwrap().fit = Some(2);
    let busy = working(&rig, 0).await;
    let mut chats = Vec::new();
    for n in 1..=4 {
        rig.clock.fetch_add(10_000, Ordering::SeqCst);
        chats.push(idle(&rig, n).await);
    }
    let state = || -> Vec<bool> { chats.iter().map(|chat| stopped(&rig, chat)).collect() };
    pass(&rig, 20_000).await;
    assert_eq!(state(), [false; 4], "none is idle for a minute");
    pass(&rig, MINUTE).await;
    assert_eq!(state(), [true, true, false, false]);
    assert!(!stopped(&rig, &busy));

    // The first chat goes on: with it, three stand idle again once it is answered.
    rig.call(&owner_of(1), "session.send", tests::send("go on", "second"))
        .await
        .unwrap();
    rig.handover_finished(&chats[0]).await;
    rig.observe(&chats[0]).await;
    pass(&rig, 5 * MINUTE).await;
    assert_eq!(state(), [false, true, false, false]);
    answer(&rig, &chats[0]).await;
    pass(&rig, MINUTE).await;
    assert_eq!(state(), [false, true, true, false]);
}
