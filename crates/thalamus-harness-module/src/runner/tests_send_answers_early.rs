//! Durable acceptance does not wait for host hand-over, but the next admission does.
use super::{fixture, owner, send, Fixture};
use crate::runner::RunRecord;
use serde_json::{json, Value};
use std::time::Duration;
use tokio::sync::oneshot;

fn pause_delivery(f: &Fixture) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
    let (entered, waiting) = oneshot::channel();
    let (release, resume) = oneshot::channel();
    *f.host.pause_next_delivery.lock().unwrap() = Some((entered, resume));
    (waiting, release)
}

async fn handover_finished(f: &Fixture) {
    let _gate = f.runner.send_gate(&owner().session_ref().unwrap()).await;
}

fn prompts(f: &Fixture, text: &str) -> usize {
    f.host
        .sessions
        .lock()
        .unwrap()
        .values()
        .flat_map(|session| &session.rows)
        .filter(|row| row["type"] == "user" && row["text"] == text)
        .count()
}

#[tokio::test]
async fn reply_returns_while_host_deliver_is_blocked_then_the_run_starts() {
    let f = fixture();
    let (entered, release) = pause_delivery(&f);
    let runner = f.runner.clone();
    let sending = tokio::spawn(async move { runner.send(&owner(), send("first", "first")).await });
    entered.await.unwrap();
    let reply = tokio::time::timeout(Duration::from_secs(1), sending)
        .await
        .expect("session.send reply waited for blocked Host::deliver")
        .unwrap()
        .unwrap();
    assert_eq!(reply["state"], "pending", "{reply}");
    assert!(reply["delivered"].is_null(), "{reply}");
    assert!(reply["baseline"].is_object(), "{reply}");
    let run_id = reply["run_id"]
        .as_str()
        .expect("accepted send names its run");
    let run: RunRecord = f
        .runner
        .store
        .read(&owner().session_ref().unwrap(), |tx| tx.run(run_id))
        .unwrap()
        .unwrap();
    assert_eq!(run.state, "pending");
    assert_eq!(prompts(&f, "first"), 0);
    release.send(()).unwrap();
    handover_finished(&f).await;
    f.observe(&owner().session_ref().unwrap()).await;
    let run: RunRecord = f
        .runner
        .store
        .read(&owner().session_ref().unwrap(), |tx| tx.run(run_id))
        .unwrap()
        .unwrap();
    assert_eq!(run.state, "active");
    assert_eq!(prompts(&f, "first"), 1);
}

#[tokio::test]
async fn the_next_send_waits_through_handover_and_observation() {
    let f = fixture();
    let (entered, release) = pause_delivery(&f);
    let reply = f
        .runner
        .send(&owner(), send("first", "first"))
        .await
        .unwrap();
    assert_eq!(reply["state"], "pending");
    entered.await.unwrap();
    let runner = f.runner.clone();
    let mut second = tokio::spawn(async move {
        let mut request = send("second", "second");
        request["delivery"] = json!("steer");
        runner.send(&owner(), request).await
    });
    assert!(tokio::time::timeout(Duration::from_millis(50), &mut second)
        .await
        .is_err());
    let id = json!(["prefrontal-core", "second"]).to_string();
    assert!(f
        .runner
        .store
        .read(&owner().session_ref().unwrap(), |tx| tx.send::<Value>(&id))
        .unwrap()
        .is_none());
    let (observing, observed) = oneshot::channel();
    let (finish, finish_observing) = oneshot::channel();
    *f.host.pause_next_state.lock().unwrap() = Some((observing, finish_observing));
    release.send(()).unwrap();
    observed.await.unwrap();
    assert!(tokio::time::timeout(Duration::from_millis(50), &mut second)
        .await
        .is_err());
    finish.send(()).unwrap();
    let second = second.await.unwrap().unwrap();
    assert_eq!(
        second["run_id"], reply["run_id"],
        "the later steer still joins the started run"
    );
    assert_eq!(prompts(&f, "first"), 1);
    assert_eq!(prompts(&f, "second"), 1);
}

#[tokio::test]
async fn a_repeated_send_reads_pending_while_handover_is_blocked_without_another_prompt() {
    let f = fixture();
    let (entered, release) = pause_delivery(&f);
    let reply = f.runner.send(&owner(), send("once", "same")).await.unwrap();
    entered.await.unwrap();
    let repeated = tokio::time::timeout(
        Duration::from_secs(1),
        f.runner.send(&owner(), send("once", "same")),
    )
    .await
    .expect("stored replay waited for hand-over")
    .unwrap();
    assert_eq!(repeated, reply);
    assert_eq!(repeated["state"], "pending");
    let changed = f
        .runner
        .send(&owner(), send("different", "same"))
        .await
        .unwrap_err();
    assert_eq!(changed.code, "send_id_reuse");
    release.send(()).unwrap();
    handover_finished(&f).await;
    f.observe(&owner().session_ref().unwrap()).await;
    assert_eq!(prompts(&f, "once"), 1);
    assert_eq!(prompts(&f, "different"), 0);
}

#[tokio::test]
async fn a_task_cut_before_deliver_is_recovered_and_handed_over_once() {
    let mut f = fixture();
    // The current-thread runtime has not polled the spawned task when send returns.
    let reply = f
        .runner
        .send(&owner(), send("survives", "restart"))
        .await
        .unwrap();
    assert_eq!(reply["state"], "pending");
    let old = std::sync::Arc::downgrade(&f.runner);
    assert_eq!(prompts(&f, "survives"), 0);
    f.restart();
    assert!(
        old.upgrade().is_none(),
        "the abandoned task must not keep the old runner alive"
    );
    f.runner.recover().await.unwrap();
    f.observe(&owner().session_ref().unwrap()).await;
    f.observe(&owner().session_ref().unwrap()).await;
    assert_eq!(prompts(&f, "survives"), 1);
    let status = f
        .runner
        .send_status(&owner(), &json!({"send_id": "restart"}))
        .await
        .unwrap();
    assert_eq!(status["run_id"], reply["run_id"]);
    assert_eq!(status["delivered"]["as"], "turn");
}
