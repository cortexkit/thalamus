//! Dispatch recordings for readers that distinguish a run's state from delivery.
use super::{fixture, owner, send, Fixture};
use crate::runner::{SendRecord, DELIVERY_RECONCILE_WAIT_MS, LATE_LANDING_WAIT_MS};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{path::Path, sync::atomic::Ordering};
use thalamus_harness::{contract::DeliveryId, ledger::ReceiptState};

const VECTORS: &str = concat!(
    concat!(env!("CARGO_MANIFEST_DIR"), "/../thalamus-harness-module"),
    "/test-vectors/send-unknown-v3"
);

async fn dispatch(f: &Fixture, method: &str, params: Value) -> String {
    let request = json!({"method": method, "params": params}).to_string();
    f.runner
        .dispatch(&owner(), request.as_bytes())
        .await
        .unwrap()
}

fn body(text: &str) -> Value {
    serde_json::from_str(text).unwrap()
}

fn assert_unresolved(f: &Fixture, send_id: &str) {
    let reference = owner().session_ref().unwrap();
    let stored_id = json!(["prefrontal-core", send_id]).to_string();
    let send: SendRecord = f
        .runner
        .store
        .read(&reference, |tx| tx.send(&stored_id))
        .unwrap()
        .unwrap();
    assert!(send.delivered.is_none());
    let receipt = f
        .ledger
        .lock()
        .unwrap()
        .record(&DeliveryId(send.delivery_id))
        .unwrap()
        .unwrap();
    assert_eq!(receipt.state, ReceiptState::OutcomeUnknown);
}

async fn exhaust_reconciliation(f: &Fixture) {
    let reference = owner().session_ref().unwrap();
    f.observe(&reference).await;
    f.clock
        .fetch_add(DELIVERY_RECONCILE_WAIT_MS + 1, Ordering::SeqCst);
    f.observe(&reference).await;
}

async fn replay_without_handoff(f: &Fixture, params: Value, expected: &str) -> String {
    let ticks = *f.host.next.lock().unwrap();
    let parked = f.host.parked.lock().unwrap().clone();
    let reply = dispatch(f, "session.send", params).await;
    assert_eq!(reply, expected);
    assert_eq!(
        *f.host.next.lock().unwrap(),
        ticks,
        "replay called the host"
    );
    assert_eq!(*f.host.parked.lock().unwrap(), parked);
    reply
}

/// A send that nobody can settle doesn't keep its chat from being moved for good, nor from
/// resting. For a while it does, because the message can still turn up.
#[tokio::test]
async fn a_send_whose_outcome_stays_unknown_stops_counting_as_waiting() {
    let f = fixture();
    let reference = owner().session_ref().unwrap();
    *f.host.park_next_delivery.lock().unwrap() = true;
    dispatch(
        &f,
        "session.send",
        send("Synthetic head prompt", "head-unknown"),
    )
    .await;
    f.handover_finished(&reference).await;
    exhaust_reconciliation(&f).await;
    let waits = || {
        let store = &f.runner.store;
        store
            .read(&reference, |tx| {
                Ok((
                    tx.has_unsettled_sends()?,
                    tx.live_sends::<SendRecord>()?.len(),
                ))
            })
            .unwrap()
    };
    assert_eq!(waits(), (true, 1));
    let status = json!({"send_id": "head-unknown"});
    let settled = dispatch(&f, "session.send_status", status.clone()).await;

    f.clock.fetch_add(LATE_LANDING_WAIT_MS, Ordering::SeqCst);
    f.observe(&reference).await;
    assert_eq!(waits(), (false, 0));
    assert_eq!(dispatch(&f, "session.send_status", status).await, settled);
}

fn pin_recordings(recordings: &[(&str, String)]) {
    let published = Path::new(VECTORS);
    // THALAMUS_RECORD_DIR opts into recording, relative to the repository root.
    let record_dir = std::env::var_os("THALAMUS_RECORD_DIR").map(|dir| {
        Path::new(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../thalamus-harness-module"
        ))
        .join("../..")
        .join(dir)
    });
    if let Some(dir) = &record_dir {
        std::fs::create_dir_all(dir).unwrap();
    }
    let mut sums = String::new();
    for (name, text) in recordings {
        // The workspace does not enable preserve_order. Keep dispatch's text intact.
        let _: cortexkit_role_llm_runner::send::SendReply = serde_json::from_str(text).unwrap();
        if let Some(dir) = &record_dir {
            std::fs::write(dir.join(name), text).unwrap();
        } else {
            assert_eq!(
                std::fs::read(published.join(name)).unwrap(),
                text.as_bytes(),
                "{name} differs from dispatch; publish a new sample version"
            );
        }
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(text.as_bytes())));
    }
    let readme = std::fs::read(published.join("README.md")).unwrap();
    sums.push_str(&format!("{:x}  README.md\n", Sha256::digest(&readme)));
    if let Some(dir) = record_dir {
        std::fs::write(dir.join("README.md"), readme).unwrap();
        std::fs::write(dir.join("SHA256SUMS"), sums).unwrap();
    } else {
        assert_eq!(
            std::fs::read_to_string(published.join("SHA256SUMS")).unwrap(),
            sums
        );
    }
}

#[tokio::test]
async fn send_unknown_reply_bodies_are_pinned() {
    crate::runner::causes::without_causes_for_test(record_send_unknown()).await;
}

async fn record_send_unknown() {
    let head = fixture();
    let head_params = send("Synthetic head prompt", "head-unknown");
    *head.host.park_next_delivery.lock().unwrap() = true;
    let head_reply = dispatch(&head, "session.send", head_params.clone()).await;
    assert_eq!(body(&head_reply)["state"], "pending");
    assert!(body(&head_reply)["run_id"].is_string());
    head.handover_finished(&owner().session_ref().unwrap())
        .await;
    assert_unresolved(&head, "head-unknown");
    let handed = dispatch(
        &head,
        "session.send_status",
        json!({"send_id": "head-unknown"}),
    )
    .await;
    assert_eq!(body(&handed)["state"], "active");
    assert!(body(&handed).get("delivered").is_none());
    assert!(body(&head_reply).get("delivered").is_none());
    exhaust_reconciliation(&head).await;
    let head_status = dispatch(
        &head,
        "session.send_status",
        json!({"send_id": "head-unknown"}),
    )
    .await;
    assert_eq!(body(&head_status)["state"], "finished");
    assert_eq!(body(&head_status)["delivered"], json!({"as": "unknown"}));
    let head_replay = replay_without_handoff(&head, head_params, &head_status).await;

    let steer = fixture();
    steer.host.delivered_steers.store(true, Ordering::SeqCst);
    let started = dispatch(
        &steer,
        "session.send",
        send("Synthetic running prompt", "head-delivered"),
    )
    .await;
    steer
        .handover_finished(&owner().session_ref().unwrap())
        .await;
    steer.observe(&owner().session_ref().unwrap()).await;
    let delivered = dispatch(
        &steer,
        "session.send_status",
        json!({"send_id": "head-delivered"}),
    )
    .await;
    let landed = body(&delivered);
    assert_eq!(landed["state"], "active");
    assert_eq!(landed["delivered"]["as"], "turn");
    assert_eq!(landed["delivered"]["ref"], body(&started)["run_id"]);

    let mut pending_params = send("Synthetic waiting prompt", "head-pending");
    pending_params["delivery"] = json!(["idle_start"]);
    dispatch(&steer, "session.send", pending_params).await;
    let pending = dispatch(
        &steer,
        "session.send_status",
        json!({"send_id": "head-pending"}),
    )
    .await;
    assert_eq!(body(&pending)["state"], "pending");
    assert_eq!(
        body(&pending)["submission_id"],
        json!(["prefrontal-core", "head-pending"]).to_string()
    );
    assert!(body(&pending).get("delivered").is_none());

    let mut steer_params = send("Synthetic steer prompt", "steer-unknown");
    steer_params["delivery"] = json!("steer");
    *steer.host.park_next_delivery.lock().unwrap() = true;
    let steer_reply = dispatch(&steer, "session.send", steer_params.clone()).await;
    assert_unresolved(&steer, "steer-unknown");
    assert_eq!(body(&steer_reply)["state"], "active");
    assert_eq!(body(&steer_reply)["run_id"], landed["run_id"]);
    assert!(body(&steer_reply).get("delivered").is_none());
    exhaust_reconciliation(&steer).await;
    let steer_status = dispatch(
        &steer,
        "session.send_status",
        json!({"send_id": "steer-unknown"}),
    )
    .await;
    assert_eq!(body(&steer_status)["state"], "active");
    assert_eq!(body(&steer_status)["delivered"], json!({"as": "unknown"}));
    let steer_replay = replay_without_handoff(&steer, steer_params, &steer_status).await;

    pin_recordings(&[
        ("01-head-send-reply.json", head_reply),
        ("02-head-send-status-unknown.json", head_status),
        ("03-head-send-resend-same-id.json", head_replay),
        ("04-steer-send-reply.json", steer_reply),
        ("05-steer-send-status-unknown.json", steer_status),
        ("06-steer-send-resend-same-id.json", steer_replay),
        ("07-head-send-status-pending.json", pending),
        ("08-head-send-status-delivered.json", delivered),
    ]);
}
