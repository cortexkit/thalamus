//! Runs still `pending` whose prompt is in the host's hands: the host may have taken it or
//! not, and the runner hasn't seen it land. Such a run ends as soon as the host's turn is
//! over when the module already knows why it can't go on (its model step was refused for
//! want of a compaction view), and `run.cancel` stops it as it does a started run, since
//! `run.status` reads it as `active` and `session.retract` can no longer withdraw it.
use super::*;
use crate::runner::stand_in::{fixture, owner, Fixture};

/// A send whose prompt the stand-in host takes without saying whether it landed: its
/// delivery is `OutcomeUnknown`, its run stays `pending`, and the host is idle.
async fn parked_send(f: &Fixture, send_id: &str) -> String {
    let reference = owner().session_ref().unwrap();
    *f.host.park_next_delivery.lock().unwrap() = true;
    let reply = f
        .call(&owner(), "session.send", send("hello there", send_id))
        .await
        .unwrap();
    assert_eq!(reply["state"], "pending", "{reply}");
    let run = reply["run_id"].as_str().unwrap().to_owned();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let stored: RunRecord = f
        .runner
        .store
        .read(&reference, |tx| tx.run(&run))
        .unwrap()
        .unwrap();
    assert_eq!(stored.state, "pending");
    let status = f
        .call(&owner(), "run.status", json!({"run_id": run}))
        .await
        .unwrap();
    assert_eq!(status["state"], "active", "{status}");
    run
}

fn stored_run(f: &Fixture, run: &str) -> RunRecord {
    f.runner
        .store
        .read(&owner().session_ref().unwrap(), |tx| tx.run(run))
        .unwrap()
        .unwrap()
}

/// A pending run whose prompt's outcome is unknown, and whose model step the module
/// refused for want of a compaction view, ends `error` with that refusal on the pass that
/// finds its host idle. It doesn't wait out the delivery's reconcile deadline and end
/// `interrupted` / `outcome_unknown`, and the refusal's record is used, not dropped.
#[tokio::test]
async fn a_pending_runs_compaction_refusal_ends_it_once_its_host_is_idle() {
    let f = fixture();
    let reference = owner().session_ref().unwrap();
    let run = parked_send(&f, "refused").await;
    let mut session = f.runner.session(&reference).unwrap().unwrap();
    session.compaction = Some(crate::neutral::session::Item {
        provider: "magic-context".into(),
        preset: "head".into(),
        params: Default::default(),
        composition: Default::default(),
    });
    f.runner
        .store
        .write(&reference, |tx| tx.put_session(&session, 1_000_000))
        .unwrap();
    assert!(f
        .runner
        .record_step_refusal(&reference, crate::runner::steps::COMPACTION_UNAVAILABLE)
        .unwrap());
    f.observe(&reference).await;
    let ended = stored_run(&f, &run);
    assert_eq!(ended.state, "error", "{ended:?}");
    let error = ended.error.unwrap();
    assert_eq!(error["provider_code"], "compaction_unavailable", "{error}");
    assert_eq!(error["provider"], "magic-context", "{error}");
    assert_eq!(f.runner.step_refusal(&reference), None);
}

/// `run.cancel` stops a pending run whose prompt is in its host's hands: the host is
/// asked to stop the turn, and the run ends `cancelled` once the host's turn is over.
#[tokio::test]
async fn run_cancel_stops_a_pending_run_whose_prompt_the_host_holds() {
    let f = fixture();
    let run = parked_send(&f, "parked").await;
    let interrupts = f.host.session(|s| s.interrupts);
    let answer = f
        .call(&owner(), "run.cancel", json!({"run_id": run}))
        .await
        .unwrap();
    assert_eq!(answer, "ack");
    assert_eq!(f.host.session(|s| s.interrupts), interrupts + 1);
    let ended = stored_run(&f, &run);
    assert_eq!(ended.state, "cancelled", "{ended:?}");
    assert!(ended.cancel_requested);
}

/// A pending run whose prompt was handed to the host, which keeps it in its inbox for its
/// next turn, is cancelled too: the cancel is recorded and the host asked to stop.
#[tokio::test]
async fn run_cancel_stops_a_pending_run_handed_to_the_hosts_inbox() {
    let f = fixture();
    let reference = owner().session_ref().unwrap();
    *f.host.inbox_next_start.lock().unwrap() = true;
    let reply = f
        .call(&owner(), "session.send", send("hello there", "inboxed"))
        .await
        .unwrap();
    let run = reply["run_id"].as_str().unwrap().to_owned();
    f.handover_finished(&reference).await;
    assert_eq!(stored_run(&f, &run).state, "pending");
    let interrupts = f.host.session(|s| s.interrupts);
    let answer = f
        .call(&owner(), "run.cancel", json!({"run_id": run}))
        .await
        .unwrap();
    assert_eq!(answer, "ack");
    assert_eq!(f.host.session(|s| s.interrupts), interrupts + 1);
    assert!(stored_run(&f, &run).cancel_requested);
}

/// The host has stored the prompt and begun its turn, and the runner's pass that makes the run
/// `active` comes only now. A person who stops the run in between stops it.
#[tokio::test]
async fn run_cancel_stops_a_pending_run_whose_prompt_just_landed() {
    use std::sync::atomic::Ordering;
    use thalamus_harness::{
        contract::{LandedVia, MessageId},
        ledger::{LandedEvidence, ReceiptState, Timestamp},
    };
    let f = fixture();
    let reference = owner().session_ref().unwrap();
    *f.host.inbox_next_start.lock().unwrap() = true;
    let reply = f
        .call(&owner(), "session.send", send("hello there", "landed"))
        .await
        .unwrap();
    let run = reply["run_id"].as_str().unwrap().to_owned();
    f.handover_finished(&reference).await;
    let stored: SendRecord = f
        .runner
        .store
        .read(&reference, |tx| tx.send(&stored_run(&f, &run).send_id))
        .unwrap()
        .unwrap();
    let id = DeliveryId(stored.delivery_id);
    {
        let mut ledger = f.ledger.lock().unwrap();
        let message_id = MessageId("the-stored-prompt".into());
        let landed = ReceiptState::Landed {
            via: LandedVia::Native,
            evidence: LandedEvidence::HostHistory { message_id },
        };
        let now = Timestamp(f.clock.load(Ordering::SeqCst));
        ledger.transition(&id, landed, now).unwrap();
    }
    assert_eq!(stored_run(&f, &run).state, "pending");
    let interrupts = f.host.session(|s| s.interrupts);
    let answer = f
        .call(&owner(), "run.cancel", json!({"run_id": run}))
        .await
        .unwrap();
    assert_eq!(answer, "ack");
    assert_eq!(f.host.session(|s| s.interrupts), interrupts + 1);
    assert!(stored_run(&f, &run).cancel_requested);
}

/// A pending run whose send is not yet handed to the host (its hand-over is still on the
/// way) is not cancelled: nothing of it is in the host's hands, and `session.retract`
/// withdraws such a send.
#[tokio::test]
async fn run_cancel_leaves_a_pending_run_whose_send_is_not_handed_over() {
    let wait = std::time::Duration::from_secs(5);
    let f = fixture();
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (resume, paused) = tokio::sync::oneshot::channel();
    *f.host.pause_next_delivery.lock().unwrap() = Some((entered, paused));
    let reply = f
        .call(&owner(), "session.send", send("hello there", "unhanded"))
        .await
        .unwrap();
    assert_eq!(reply["state"], "pending", "{reply}");
    let run = reply["run_id"].as_str().unwrap().to_owned();
    tokio::time::timeout(wait, waiting).await.unwrap().unwrap();
    assert_eq!(stored_run(&f, &run).state, "pending");
    let answer = tokio::time::timeout(wait, f.call(&owner(), "run.cancel", json!({"run_id": run})))
        .await
        .expect("run.cancel waited on the hand-over")
        .unwrap();
    assert_eq!(answer, "not_active");
    assert!(!stored_run(&f, &run).cancel_requested);
    resume.send(()).unwrap();
    f.handover_finished(&owner().session_ref().unwrap()).await;
}

/// `session.stop_all` without a run id stops the turn a person sees running, also while the
/// host holds its prompt and hasn't reported it: `run.status` already reads it as `active`.
#[tokio::test]
async fn stop_all_without_a_run_id_stops_a_pending_run_whose_prompt_the_host_holds() {
    let f = fixture();
    let run = parked_send(&f, "parked").await;
    let interrupts = f.host.session(|s| s.interrupts);
    f.call(
        &owner(),
        "session.stop_all",
        json!({"request_id": "stop-parked"}),
    )
    .await
    .unwrap();
    assert_eq!(f.host.session(|s| s.interrupts), interrupts + 1);
    let ended = stored_run(&f, &run);
    assert_eq!(ended.state, "cancelled", "{ended:?}");
    assert!(ended.cancel_requested);
}

/// A send that is still on its way to the host is no current turn, so `session.stop_all`
/// without a run id leaves it alone, as `run.cancel` does.
#[tokio::test]
async fn stop_all_without_a_run_id_leaves_a_send_that_is_not_handed_over() {
    let wait = std::time::Duration::from_secs(5);
    let f = fixture();
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (resume, paused) = tokio::sync::oneshot::channel();
    *f.host.pause_next_delivery.lock().unwrap() = Some((entered, paused));
    let reply = f
        .call(&owner(), "session.send", send("hello there", "unhanded"))
        .await
        .unwrap();
    let run = reply["run_id"].as_str().unwrap().to_owned();
    tokio::time::timeout(wait, waiting).await.unwrap().unwrap();
    let request = json!({"request_id": "stop-unhanded"});
    tokio::time::timeout(wait, f.call(&owner(), "session.stop_all", request))
        .await
        .expect("session.stop_all waited on the hand-over")
        .unwrap();
    let stored = stored_run(&f, &run);
    assert_eq!(stored.state, "pending", "{stored:?}");
    assert!(!stored.cancel_requested);
    resume.send(()).unwrap();
    f.handover_finished(&owner().session_ref().unwrap()).await;
}
