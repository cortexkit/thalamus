//! `session.retract` authorizes the daemon-attested sender of a specific submission.
use super::{fixture, owner, send, worker_plan, Binding, Fixture, Refusal};
use crate::runner::stand_in::binding_as;
use cortexkit_role_llm_runner::{errors, ops};
use serde_json::{json, Value};
use std::sync::atomic::Ordering;

async fn running_with_senders() -> Fixture {
    let f = fixture();
    let mut plan = worker_plan();
    plan["senders"] = json!([
        {"module": "sender-a", "idle_start": true},
        {"module": "sender-b", "idle_start": true},
    ]);
    let mut first = send("Start the turn", "first");
    first["plan"] = plan;
    f.call(&owner(), ops::SESSION_SEND, first).await.unwrap();
    let session_ref = owner().session_ref().unwrap();
    f.handover_finished(&session_ref).await;
    f.observe(&session_ref).await;
    f
}

fn queued() -> Value {
    let mut request = send("A later turn", "later");
    request["delivery"] = json!(["idle_start"]);
    request
}

async fn submit(f: &Fixture, sender: &Binding) -> String {
    let pending = f.call(sender, ops::SESSION_SEND, queued()).await.unwrap();
    assert_eq!(pending["state"], "pending", "{pending}");
    pending["submission_id"].as_str().unwrap().to_owned()
}

async fn retract(f: &Fixture, caller: &Binding, submission_id: &str) -> Result<Value, Refusal> {
    f.call(
        caller,
        ops::SESSION_RETRACT,
        json!({"submission_id": submission_id}),
    )
    .await
}

#[tokio::test]
async fn own_sender_retracts_pending_submission_durably() {
    let mut f = running_with_senders().await;
    let sender = binding_as("sender-a");
    let submission = submit(&f, &sender).await;
    assert_eq!(
        retract(&f, &sender, &submission).await.unwrap(),
        "retracted"
    );

    f.restart();
    assert_eq!(
        retract(&f, &sender, &submission).await.unwrap(),
        "not_pending"
    );
    let retry = f
        .call(&sender, ops::SESSION_SEND, queued())
        .await
        .unwrap_err();
    assert_eq!(retry.code, errors::SEND_RETRACTED);
}

#[tokio::test]
async fn other_sender_cannot_retract_but_owner_can() {
    let f = running_with_senders().await;
    let sender = binding_as("sender-a");
    let other = binding_as("sender-b");
    let submission = submit(&f, &sender).await;
    let observations = f.host.observations.load(Ordering::SeqCst);
    let refusal = retract(&f, &other, &submission).await.unwrap_err();
    assert_eq!(refusal.code, errors::SCOPE_OWNER_MISMATCH);
    let forged = f
        .call(
            &other,
            ops::SESSION_RETRACT,
            json!({"submission_id": submission, "sender": sender.principal}),
        )
        .await
        .unwrap_err();
    assert_eq!(forged.code, errors::SCOPE_OWNER_MISMATCH);
    assert_eq!(f.host.observations.load(Ordering::SeqCst), observations);

    let baseline = f
        .call(&other, ops::SESSION_BASELINE, json!({}))
        .await
        .unwrap_err();
    assert_eq!(baseline.code, errors::SCOPE_OWNER_MISMATCH);
    assert_eq!(
        retract(&f, &owner(), &submission).await.unwrap(),
        "retracted"
    );
}

#[tokio::test]
async fn retract_isolated_between_senders_sharing_a_send_id() {
    let f = running_with_senders().await;
    let a = binding_as("sender-a");
    let b = binding_as("sender-b");
    let submission_a = submit(&f, &a).await;
    let submission_b = submit(&f, &b).await;
    assert_ne!(submission_a, submission_b);

    let refusal = retract(&f, &a, &submission_b).await.unwrap_err();
    assert_eq!(refusal.code, errors::SCOPE_OWNER_MISMATCH);
    assert_eq!(retract(&f, &a, &submission_a).await.unwrap(), "retracted");
    assert_eq!(retract(&f, &b, &submission_b).await.unwrap(), "retracted");
}

#[tokio::test]
async fn retract_without_a_recorded_sender_is_owner_only() {
    let f = running_with_senders().await;
    let sender = binding_as("sender-a");
    let submission = submit(&f, &sender).await;
    // Older rows had no sender field. The submission id alone is not sender proof.
    f.runner
        .store
        .write(&sender.session_ref().unwrap(), |tx| {
            let mut record: Value = tx.send(&submission)?.unwrap();
            record.as_object_mut().unwrap().remove("sender");
            tx.put_send(&submission, &record)
        })
        .unwrap();

    let refusal = retract(&f, &sender, &submission).await.unwrap_err();
    assert_eq!(refusal.code, errors::SCOPE_OWNER_MISMATCH);
    assert_eq!(
        retract(&f, &owner(), &submission).await.unwrap(),
        "retracted"
    );
}
