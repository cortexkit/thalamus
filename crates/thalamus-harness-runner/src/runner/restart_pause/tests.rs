use super::*;
use crate::runner::{stand_in, tests::send};
use std::sync::atomic::Ordering;
use std::sync::Arc;

/// A chat whose turn runs in a program that ends with the module.
async fn running() -> (stand_in::Fixture, String) {
    let f = stand_in::fixture();
    f.host.ends_with_module.store(true, Ordering::SeqCst);
    let owner = stand_in::owner();
    let reference = owner.session_ref().unwrap();
    f.call(&owner, "session.send", send("first", "first"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let run = f.runner.admitted_run(&reference).unwrap().unwrap();
    assert_eq!(run.state, "active");
    (f, reference)
}

fn soon() -> Instant {
    Instant::now() + Duration::from_secs(1)
}

/// The chat's next request, once it is held.
async fn hold(f: &stand_in::Fixture, reference: &str) -> tokio::task::JoinHandle<()> {
    let (runner, held) = (f.runner.clone(), reference.to_owned());
    let request = tokio::spawn(async move { runner.hold_before_restart(&held).await });
    while !f.runner.restart_pause.held().contains_key(reference) {
        tokio::task::yield_now().await;
    }
    request
}

#[tokio::test]
async fn a_restart_waits_until_the_next_request_is_held() {
    let (f, reference) = running().await;
    f.runner.hold_before_restart(&reference).await;
    f.runner.begin_restart_pause();
    let mut told = Vec::new();
    let open = f
        .runner
        .finish_open_steps(soon(), |open| told.push(open.to_vec()))
        .await;
    assert_eq!(open.len(), 1);
    assert_eq!((open[0].chat, open[0].tool), (false, false));
    assert_eq!(told.len(), 1, "told once for one unchanged step: {told:?}");

    let held = hold(&f, &reference).await;
    let open = f.runner.finish_open_steps(soon(), |_| ()).await;
    assert_eq!(open, []);
    assert!(!held.is_finished());

    // The agent gave up on its request: whatever it does next is a step again.
    held.abort();
    let _ = held.await;
    let open = f.runner.finish_open_steps(soon(), |_| ()).await;
    assert_eq!(open.len(), 1);
}

#[tokio::test]
async fn a_restart_waits_for_a_running_tool_call_and_says_so() {
    let (f, reference) = running().await;
    f.runner.begin_restart_pause();
    let call = f.runner.shutdown_tools.admit(Some(&reference)).unwrap();
    let steps = f.runner.open_steps().unwrap();
    assert_eq!(steps.len(), 1);
    assert!(steps[0].tool);
    drop(call);
    assert!(!f.runner.open_steps().unwrap()[0].tool);
}

#[tokio::test]
async fn only_a_running_step_of_a_program_that_ends_counts() {
    let (f, reference) = running().await;
    f.host.ends_with_module.store(false, Ordering::SeqCst);
    assert_eq!(f.runner.open_steps().unwrap(), [], "the program goes on");
    f.host.ends_with_module.store(true, Ordering::SeqCst);
    assert_eq!(f.runner.open_steps().unwrap().len(), 1);
    f.host.answer(&f.host.only(), "done");
    f.observe(&reference).await;
    assert_eq!(f.runner.open_steps().unwrap(), [], "the turn ended");
}

#[tokio::test]
async fn a_new_message_is_taken_while_a_restart_waits() {
    let (f, reference) = running().await;
    f.runner.begin_restart_pause();
    let _held = hold(&f, &reference).await;
    let owner = stand_in::owner();
    let sent = f
        .call(&owner, "session.send", send("second", "second"))
        .await
        .unwrap();
    assert_eq!(sent["state"], "pending", "{sent}");
    let runner = Arc::downgrade(&f.runner);
    assert_eq!(runner.upgrade().unwrap().open_steps().unwrap(), []);
}
