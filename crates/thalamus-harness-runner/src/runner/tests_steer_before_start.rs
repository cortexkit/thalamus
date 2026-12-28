//! A run started behind a steer that waited for it, on a host that takes steers as
//! deliveries. An ordered steer waiting on an idle session is reserved for the run an
//! owner's queued prompt starts. Handed to the idle host first, it would start a turn of
//! its own, and the host would park the owner's prompt behind that turn: the run would
//! stay `pending` while a turn ran without it. The owner's prompt goes first, and the
//! steer joins the turn it started.
use super::stand_in::{binding_as, fixture, owner, Fixture};
use super::*;
use std::sync::atomic::Ordering;
use thalamus_harness::ledger::ReceiptState;

/// The fixture's session after its first turn ended, with `aft` as a named sender that
/// may not start runs.
async fn idle_session(f: &Fixture) -> String {
    let reference = owner().session_ref().unwrap();
    f.call(
        &owner(),
        "session.send",
        json!({"prompt": "first", "send_id": "first",
            "model": {"provider": "anthropic", "model": "claude-opus-5"}}),
    )
    .await
    .unwrap();
    f.handover_finished(&reference).await;
    f.host.answer(&f.host.only(), "done");
    f.runner
        .store
        .write(&reference, |tx| {
            let mut session: SessionRecord = tx.session()?.unwrap();
            session.senders = serde_json::from_value(json!([{"module": "aft"}])).unwrap();
            tx.put_session(&session, f.runner.now())
        })
        .unwrap();
    f.observe(&reference).await;
    assert!(!f.host.session(|s| s.busy), "the first turn still runs");
    reference
}

fn stored_send(f: &Fixture, reference: &str, sender: &str, send_id: &str) -> SendRecord {
    let key = json!([sender, send_id]).to_string();
    f.runner
        .store
        .read(reference, |tx| tx.send(&key))
        .unwrap()
        .unwrap()
}

fn stored_run(f: &Fixture, reference: &str, run_id: &str) -> RunRecord {
    f.runner
        .store
        .read(reference, |tx| tx.run(run_id))
        .unwrap()
        .unwrap()
}

/// The texts of the host's user messages, oldest first.
fn user_texts(f: &Fixture) -> Vec<String> {
    f.host.session(|s| {
        s.rows
            .iter()
            .filter(|row| row["type"] == "user")
            .filter_map(|row| row["text"].as_str().map(str::to_owned))
            .collect()
    })
}

#[tokio::test]
async fn a_reserved_steer_follows_the_owners_prompt_that_starts_its_run() {
    let f = fixture();
    f.host.delivered_steers.store(true, Ordering::SeqCst);
    f.host.step_proven_landings.store(true, Ordering::SeqCst);
    let reference = idle_session(&f).await;

    // A tool provider's notice may ride a tool result or join a running turn, never start one: on the
    // idle session it waits for the next run.
    let waiting = f
        .call(
            &binding_as("aft"),
            "session.send",
            json!({"prompt": "A background command finished", "send_id": "notice",
                "notice": true, "delivery": ["tool_result", "steer"]}),
        )
        .await
        .unwrap();
    assert_eq!(waiting["state"], "pending", "{waiting}");
    assert!(!f.host.session(|s| s.busy), "the notice started a run");

    // The owner's legacy queued prompt starts the next run, which the notice joins.
    f.call(
        &owner(),
        "session.send",
        json!({"prompt": "The owner's words", "send_id": "owner", "delivery": "queue",
            "model": {"provider": "anthropic", "model": "claude-opus-5"}}),
    )
    .await
    .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;

    let steer = stored_send(&f, &reference, "aft", "notice");
    let start = stored_send(&f, &reference, "prefrontal-core", "owner");
    assert_eq!(steer.run_id, start.run_id, "the notice joined another run");
    assert!(
        steer.delivery_id.ends_with(":join"),
        "{}",
        steer.delivery_id
    );
    // The turn runs on the owner's prompt, with the notice after it; nothing waits
    // behind the turn.
    assert_eq!(
        user_texts(&f),
        [
            "first",
            "The owner's words",
            "A background command finished"
        ],
        "the notice started a turn of its own"
    );
    assert_eq!(f.host.session(|s| s.inbox.len()), 0);
    let run = stored_run(&f, &reference, &start.run_id);
    assert_eq!(
        run.state, "active",
        "the run stayed {} while its turn ran",
        run.state
    );
    let status = f
        .call(&owner(), "run.status", json!({"run_id": start.run_id}))
        .await
        .unwrap();
    assert_eq!(status["state"], "active", "{status}");

    // The turn ends: the run completes, carrying the notice.
    f.host.answer(&f.host.only(), "Seen both");
    f.observe(&reference).await;
    f.observe(&reference).await;
    let run = stored_run(&f, &reference, &start.run_id);
    assert_eq!(run.state, "completed", "{run:?}");
    assert!(run.steers.contains(&steer.send_id), "{:?}", run.steers);
}

/// When the owner's prompt can't be handed over, the steer reserved for its run is never
/// handed over alone: the idle session gets nothing. The prompt's second refused
/// hand-over ends its run, and the steer goes back to waiting for a later run.
#[tokio::test]
async fn a_reserved_steer_is_not_handed_over_without_the_owners_prompt() {
    let f = fixture();
    f.host.delivered_steers.store(true, Ordering::SeqCst);
    f.host.step_proven_landings.store(true, Ordering::SeqCst);
    let reference = idle_session(&f).await;
    f.call(
        &binding_as("aft"),
        "session.send",
        json!({"prompt": "A background command finished", "send_id": "notice",
            "notice": true, "delivery": ["tool_result", "steer"]}),
    )
    .await
    .unwrap();
    // The host refuses the next two deliveries before its ledger records them: both of
    // the owner's prompt's hand-overs, as the stand-in takes them in order.
    *f.host.refuse_next_deliveries.lock().unwrap() = 2;
    f.call(
        &owner(),
        "session.send",
        json!({"prompt": "The owner's words", "send_id": "owner", "delivery": "queue",
            "model": {"provider": "anthropic", "model": "claude-opus-5"}}),
    )
    .await
    .unwrap();
    f.handover_finished(&reference).await;
    for _ in 0..3 {
        f.observe(&reference).await;
    }
    let owner_status = f
        .call(&owner(), "session.send_status", json!({"send_id": "owner"}))
        .await
        .unwrap();
    assert_eq!(owner_status["state"], "not_delivered", "{owner_status}");
    assert_eq!(*f.host.refuse_next_deliveries.lock().unwrap(), 0);
    let steer = stored_send(&f, &reference, "aft", "notice");
    let start = stored_send(&f, &reference, "prefrontal-core", "owner");
    assert!(
        steer.delivery.is_empty(),
        "the notice is not back in the queue"
    );
    assert_ne!(steer.run_id, start.run_id);
    assert!(
        f.ledger
            .lock()
            .unwrap()
            .record(&DeliveryId(steer.delivery_id.clone()))
            .unwrap()
            .is_none_or(|receipt| !matches!(
                receipt.state,
                ReceiptState::HandedToHost | ReceiptState::Landed { .. }
            )),
        "the notice was handed over"
    );
    assert_eq!(user_texts(&f), ["first"]);
    assert!(!f.host.session(|s| s.busy), "a turn started");
    let reply = f
        .call(
            &binding_as("aft"),
            "session.send_status",
            json!({"send_id": "notice"}),
        )
        .await
        .unwrap();
    assert_eq!(reply["state"], "pending", "{reply}");
}

/// A plain steer that its run ended without still goes out, as a run of its own. A reader that
/// took `finished` for delivered would lose the message, so until then it answers `pending`.
#[tokio::test]
async fn a_steer_its_run_ended_without_is_pending() {
    let f = fixture();
    let reference = idle_session(&f).await;
    let first = stored_send(&f, &reference, "prefrontal-core", "first");
    let run = stored_run(&f, &reference, &first.run_id);
    assert!(run.terminal(), "{run:?}");
    let steer = SendRecord {
        send_id: "steer".into(),
        delivery: "steer".into(),
        delivered: None,
        first: false,
        ..first.clone()
    };
    let state = |send: &SendRecord, handed| {
        super::send::reply::project("opencode2", &Default::default(), send, Some(&run), handed)
    };
    let waiting = state(&steer, false);
    assert_eq!(waiting["state"], "pending", "{waiting}");
    assert!(waiting.get("run_id").is_none(), "{waiting}");
    // Once the host has it, the run it was given to says how it went.
    assert_eq!(state(&steer, true)["state"], "finished");
    assert_eq!(state(&first, true)["state"], "finished");
}
