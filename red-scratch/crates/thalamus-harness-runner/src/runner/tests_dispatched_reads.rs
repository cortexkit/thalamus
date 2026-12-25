//! A plan tool call handed out while the runner reads its session's host, with the
//! session's lock released, stays counted as awaiting its result
//! (`runner::dispatched_calls`): what that read found, an idle host or a stored reply,
//! says nothing of a call handed out after it began. Calls handed out before the read
//! are dropped as before.
use super::*;

/// A session on the stand-in whose prompt has started a turn, by its runner reference.
async fn running(f: &Fixture) -> String {
    f.call(&owner(), "session.send", send("hello", "s1"))
        .await
        .unwrap();
    let reference = owner().session_ref().unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    assert!(f.host.session(|s| s.busy), "the prompt started a turn");
    reference
}

/// Hand out call `key` of session `reference` when `during` runs: a call the module's
/// tool lane hands to its tool while the runner waits on the host.
fn hand_out(f: &Fixture, reference: &str, key: &str) -> Box<dyn FnOnce() + Send> {
    let runner = Arc::downgrade(&f.runner);
    let (reference, key) = (reference.to_owned(), key.to_owned());
    Box::new(move || {
        runner
            .upgrade()
            .expect("the runner runs")
            .plan_call_dispatched(&reference, &key);
    })
}

/// The host answers that the session is idle; while the runner waits for its lock back, a
/// new turn hands out a call. The idle host drops the call handed out before the read,
/// and keeps the one handed out during it.
#[tokio::test]
async fn a_call_handed_out_while_the_host_is_read_idle_stays_out() {
    let f = fixture();
    let reference = running(&f).await;
    f.host.answer(&f.host.only(), "done");
    f.observe(&reference).await;
    f.runner.plan_call_dispatched(&reference, "m0001/before");
    *f.host.during_next_state.lock().unwrap() = Some(hand_out(&f, &reference, "m0002/during"));
    f.runner.observe(&reference).await;
    assert!(
        f.host.during_next_state.lock().unwrap().is_none(),
        "the pass didn't read the host's state"
    );
    assert_eq!(
        f.runner.plan_calls_out(&reference),
        1,
        "the idle host dropped the call handed out while it was read, or kept the one before"
    );
    // A later read that finds the host still idle began after that call: it drops it.
    f.runner.observe(&reference).await;
    assert_eq!(f.runner.plan_calls_out(&reference), 0);
}

/// The host reads a finished reply of the running turn; before it hands the reply over,
/// the turn's next step hands out a call. Storing the reply drops the call handed out
/// before the read, and keeps the one handed out after it.
#[tokio::test]
async fn a_call_handed_out_while_a_reply_is_read_stays_out() {
    let f = fixture();
    let reference = running(&f).await;
    f.observe(&reference).await;
    f.runner.plan_call_dispatched(&reference, "m0900/before");
    // A step of the turn finished and the turn goes on: the host stays busy.
    f.host.push(json!({"id": "m0900", "type": "assistant",
        "time": {"created": 900, "completed": 900}, "finish": "tool-calls",
        "content": [{"type": "text", "text": "a step"}]}));
    *f.host.during_next_report.lock().unwrap() = Some(hand_out(&f, &reference, "m0901/during"));
    f.runner.catch_up(&reference).await;
    assert!(
        f.host.during_next_report.lock().unwrap().is_none(),
        "the host didn't hand the reply over"
    );
    assert!(f.runner.holds_message(&reference, "m0900").unwrap());
    assert_eq!(
        f.runner.plan_calls_out(&reference),
        1,
        "storing the reply dropped the call handed out while it was read, or kept the one before"
    );
}
