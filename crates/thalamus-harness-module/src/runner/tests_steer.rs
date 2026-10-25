//! Steers race native message confirmation and the host's final model step.
use super::*;
use thalamus_harness::{
    contract::DeliveryId,
    ledger::{NotSentReason, Receipt, ReceiptState},
};

fn begin_final_step(f: &Fixture) {
    let host = f.host.only();
    f.host
        .sessions
        .lock()
        .unwrap()
        .get_mut(&host)
        .unwrap()
        .model_requests += 1;
    let parent = f
        .host
        .session(|s| serde_json::from_str::<Value>(&s.rows[0]).unwrap()["info"]["id"].clone());
    f.host.push_raw(&json!({
        "info": {"id":"msg_final_step", "role":"assistant", "parentID":parent, "time":{"created":10}},
        "parts": [{"id":"part_final_step", "type":"text", "text":"Hello."}]
    }).to_string());
}

pub(super) fn publish_first_delivery(f: &Fixture) {
    let host = f.host.only();
    let mut hosts = f.host.sessions.lock().unwrap();
    let session = hosts.get_mut(&host).unwrap();
    // Publish delayed native writes in their allocated message order. The runner,
    // not this fixture, must confirm it from an exact read or a pushed batch.
    session
        .rows
        .splice(0..0, std::mem::take(&mut session.pending_user_rows));
}

fn finish_final_step(f: &Fixture) {
    let host = f.host.only();
    let mut hosts = f.host.sessions.lock().unwrap();
    let session = hosts.get_mut(&host).unwrap();
    let row = session
        .rows
        .iter_mut()
        .find(|row| serde_json::from_str::<Value>(row).unwrap()["info"]["id"] == "msg_final_step")
        .unwrap();
    let mut value: Value = serde_json::from_str(row).unwrap();
    value["info"]["time"]["completed"] = json!(11);
    value["info"]["finish"] = json!("stop");
    *row = value.to_string();
    // The accepted steer still has its next model step to run.
    assert!(session.busy);
}

#[tokio::test]
async fn steer_during_final_step_does_not_interrupt_a_late_confirmed_run() {
    let f = fixture();
    *f.host.defer_next_landing.lock().unwrap() = true;
    *f.host.defer_next_user_write.lock().unwrap() = true;
    let params = send("Say hello.", "real-1");
    f.call(&owner(), "session.send", params.clone())
        .await
        .unwrap();
    publish_first_delivery(&f);
    begin_final_step(&f);

    // Replaying consumes host history after publication, without resending the POST.
    let first = f.call(&owner(), "session.send", params).await.unwrap();
    let first_run = first["run_id"].clone();
    assert!(first_run.is_string(), "{first}");
    let steer_params = json!({"prompt":"Also say goodbye.","send_id":"real-2","delivery":"steer"});
    let steer = f
        .call(&owner(), "session.send", steer_params.clone())
        .await
        .unwrap();
    finish_final_step(&f);
    f.host.answer(&f.host.only(), "Goodbye.", None);

    let status = f
        .call(&owner(), "run.status", json!({"run_id":first_run}))
        .await
        .unwrap();
    assert_eq!(status["state"], "completed", "{status}");
    assert!(status.get("reason").is_none(), "{status}");
    assert_eq!(steer["run_id"], first_run);
    let replay = f
        .call(&owner(), "session.send", steer_params)
        .await
        .unwrap();
    assert_eq!(replay["delivered"]["as"], "step");
    assert_eq!(f.host.session(|s| s.interrupts), 0);
    let result = f
        .call(&owner(), "run.result", json!({"run_id":first_run}))
        .await
        .unwrap();
    assert_eq!(result["final_message"]["text"], "Goodbye.");
}

#[tokio::test]
async fn steer_before_first_provider_request_joins_the_unconfirmed_native_run() {
    for defer_write in [false, true] {
        let f = fixture();
        *f.host.defer_next_landing.lock().unwrap() = true;
        *f.host.defer_next_user_write.lock().unwrap() = defer_write;
        let params = send("Say hello.", "real-1");
        f.call(&owner(), "session.send", params.clone())
            .await
            .unwrap();
        assert_eq!(f.host.session(|s| s.model_requests), 0);
        let steer_params =
            json!({"prompt":"Also say goodbye.","send_id":"real-2","delivery":"steer"});
        f.call(&owner(), "session.send", steer_params.clone())
            .await
            .unwrap();
        assert_eq!(f.host.session(|s| s.model_requests), 0);
        assert_eq!(
            f.host.session(|s| s.rows.len()),
            if defer_write { 1 } else { 2 }
        );
        publish_first_delivery(&f);
        assert_eq!(f.host.session(|s| s.rows.len()), 2);
        f.host.answer(&f.host.only(), "Hello and goodbye.", None);
        assert_eq!(f.host.session(|s| s.model_requests), 1);

        let first = f.call(&owner(), "session.send", params).await.unwrap();
        let status = f
            .call(&owner(), "run.status", json!({"run_id":first["run_id"]}))
            .await
            .unwrap();
        assert_eq!(status["state"], "completed", "{status}");
        let steer = f
            .call(&owner(), "session.send", steer_params)
            .await
            .unwrap();
        assert_eq!(steer["run_id"], first["run_id"]);
        assert_eq!(steer["delivered"]["as"], "step");
        let runs: Vec<RunRecord> = f
            .runner
            .store
            .read(&owner().session_ref().unwrap(), |tx| tx.runs())
            .unwrap();
        assert_eq!(runs.len(), 1);
        assert_eq!(f.host.session(|s| s.interrupts), 0);
    }
}

#[tokio::test]
async fn steer_after_final_step_starts_a_new_run_without_reopening_the_completed_run() {
    let f = fixture();
    let first = f
        .call(&owner(), "session.send", send("Say hello.", "real-1"))
        .await
        .unwrap();
    f.host.answer(&f.host.only(), "Hello.", None);
    // No observation or watcher has updated the runner since the host ended.
    let steer_params = json!({"prompt":"Also say goodbye.","send_id":"real-2","delivery":"steer"});
    // Dispatch without the fixture's plugin-batch preflight: the host is idle,
    // but its asynchronous completion event has not reached the runner yet.
    let steer: Value = serde_json::from_str(
        &f.runner
            .dispatch(
                &owner(),
                json!({"method":"session.send","params":steer_params.clone()})
                    .to_string()
                    .as_bytes(),
            )
            .await
            .unwrap(),
    )
    .unwrap();
    assert_ne!(steer["run_id"], first["run_id"]);
    assert_eq!(steer["delivered"]["as"], "turn");
    assert!(f.host.session(|s| s.busy));
    let status = f
        .call(&owner(), "run.status", json!({"run_id":first["run_id"]}))
        .await
        .unwrap();
    assert_eq!(status["state"], "completed", "{status}");
    assert_ne!(steer["run_id"], first["run_id"]);
    assert_eq!(steer["delivered"]["as"], "turn");
    let first_result = f
        .call(&owner(), "run.result", json!({"run_id":first["run_id"]}))
        .await
        .unwrap();
    assert_eq!(first_result["final_message"]["text"], "Hello.");

    f.host.answer(&f.host.only(), "Goodbye.", None);
    let replay = f
        .call(&owner(), "session.send", steer_params)
        .await
        .unwrap();
    assert_eq!(replay["run_id"], steer["run_id"]);
    assert_eq!(replay["state"], "finished");
    assert_eq!(f.host.session(|s| s.interrupts), 0);
    assert_eq!(
        f.call(&owner(), "run.result", json!({"run_id":first["run_id"]}))
            .await
            .unwrap(),
        first_result
    );
}

fn first_send(f: &Fixture) -> SendRecord {
    f.runner
        .store
        .read(&owner().session_ref().unwrap(), |tx| {
            tx.sends::<SendRecord>()
        })
        .unwrap()
        .remove(0)
}

fn first_receipt(f: &Fixture) -> Receipt {
    f.ledger
        .lock()
        .unwrap()
        .record(&DeliveryId(first_send(f).delivery_id))
        .unwrap()
        .unwrap()
}

async fn uncertain_start() -> (Fixture, Value, String, u64) {
    let f = fixture();
    *f.host.defer_next_landing.lock().unwrap() = true;
    *f.host.defer_next_user_write.lock().unwrap() = true;
    let params = send("Say hello.", "real-1");
    let reply = f
        .call(&owner(), "session.send", params.clone())
        .await
        .unwrap();
    // The host has the prompt, so the run has started: `active` with its run, and no
    // `delivered` until the landing is confirmed.
    assert_eq!(reply["state"], "active", "{reply}");
    assert!(reply.get("delivered").is_none(), "{reply}");
    let record = first_send(&f);
    assert_eq!(reply["run_id"], record.run_id.as_str());
    let deadline = record
        .reconcile_deadline_ms
        .expect("uncertain native handoff needs a durable deadline");
    assert_eq!(deadline, f.clock.load(Ordering::SeqCst) + 120_000);
    assert_eq!(first_receipt(&f).state, ReceiptState::OutcomeUnknown);
    (f, params, record.run_id, deadline)
}

#[tokio::test]
async fn a_cold_start_send_answers_active_and_a_retract_cannot_withdraw_it() {
    let f = fixture();
    // The native POST is still in flight: the host has the prompt, its landing is not
    // yet confirmed.
    *f.host.hold_next_handoff.lock().unwrap() = true;
    let params = send("Say hello.", "real-1");
    let reply = f
        .call(&owner(), "session.send", params.clone())
        .await
        .unwrap();
    assert_eq!(first_receipt(&f).state, ReceiptState::HandedToHost);
    // The run has started: `active` with its run, and no `delivered` until confirmed.
    assert_eq!(reply["state"], "active", "{reply}");
    assert!(reply.get("delivered").is_none(), "{reply}");
    let run_id = first_send(&f).run_id;
    assert_eq!(reply["run_id"], run_id.as_str());
    // A retract cannot withdraw a prompt the host may already be running.
    let submission = first_send(&f).send_id;
    let retract = f
        .call(
            &owner(),
            "session.retract",
            json!({"submission_id": submission}),
        )
        .await
        .unwrap();
    assert_eq!(retract, "already_started");
    assert_eq!(first_receipt(&f).state, ReceiptState::HandedToHost);
    assert_eq!(first_send(&f).state, SendState::Accepted);
    // Once the host confirms the landing, the same send reports it.
    let message = first_receipt(&f).host_metadata.unwrap().message_id;
    f.ledger
        .lock()
        .unwrap()
        .transition(
            &DeliveryId(first_send(&f).delivery_id),
            ReceiptState::Landed {
                via: thalamus_harness::contract::LandedVia::Native,
                evidence: thalamus_harness::ledger::LandedEvidence::HostHistory {
                    message_id: message,
                },
            },
            thalamus_harness::ledger::Timestamp(f.clock.load(Ordering::SeqCst)),
        )
        .unwrap();
    let reply = f.call(&owner(), "session.send", params).await.unwrap();
    assert_eq!(reply["state"], "active", "{reply}");
    assert_eq!(reply["run_id"], run_id.as_str());
    assert_eq!(reply["delivered"]["as"], "turn", "{reply}");
    assert_eq!(reply["delivered"]["ref"], run_id.as_str(), "{reply}");
}

/// The session's durable events, in order.
fn events(f: &Fixture) -> Vec<Value> {
    f.store
        .with_conn(|c| {
            let mut statement = c.prepare(
                "SELECT event FROM harness_runner_event WHERE session_ref=?1 ORDER BY wal_seq, sub_index",
            )?;
            let rows = statement
                .query_map([owner().session_ref().unwrap()], |r| r.get::<_, String>(0))?
                .map(|e| serde_json::from_str(&e.unwrap()).unwrap())
                .collect();
            Ok(rows)
        })
        .unwrap()
}

#[tokio::test]
async fn a_half_written_user_row_is_ingested_only_once_its_parts_are_written() {
    let f = fixture();
    // OpenCode has written the user message but not yet its part, and the native POST
    // has not returned.
    *f.host.hold_next_handoff.lock().unwrap() = true;
    *f.host.half_write_next_user_row.lock().unwrap() = true;
    f.call(&owner(), "session.send", send("Say hello.", "real-1"))
        .await
        .unwrap();
    let page = f.call(&owner(), "session.read", json!({})).await.unwrap();
    assert_eq!(
        page["messages"].as_array().map(Vec::len),
        Some(0),
        "a user row without its parts was taken into the transcript: {page}"
    );
    f.host.finish_user_rows();
    let page = f.call(&owner(), "session.read", json!({})).await.unwrap();
    assert_eq!(page["messages"].as_array().map(Vec::len), Some(1), "{page}");
    assert_eq!(
        page["messages"][0]["message"]["parts"][0]["text"], "Say hello.",
        "{page}"
    );
    // The row was first seen complete: one message event, and the lineage never moved.
    let events = events(&f);
    assert_eq!(
        events
            .iter()
            .filter(|e| e["event"] == "message" || e["runner_event"] == "message")
            .count(),
        1,
        "{events:?}"
    );
    assert!(
        events.iter().all(|e| e["event"] != "lineage_changed"),
        "{events:?}"
    );
}

#[tokio::test]
async fn unknown_start_is_confirmed_from_byte_identical_host_history() {
    let f = fixture();
    *f.host.defer_next_landing.lock().unwrap() = true;
    let first = f
        .call(&owner(), "session.send", send("Say hello.", "real-1"))
        .await
        .unwrap();
    f.host.answer(&f.host.only(), "Hello.", None);
    let status = f
        .call(&owner(), "run.status", json!({"run_id":first["run_id"]}))
        .await
        .unwrap();
    assert_eq!(status["state"], "completed", "{status}");
    assert!(matches!(
        first_receipt(&f).state,
        ReceiptState::Landed { .. }
    ));
    assert_eq!(f.host.session(|s| s.model_requests), 1);
    assert_eq!(f.host.session(|s| s.rows.len()), 2);
}

#[tokio::test]
async fn unknown_start_with_different_host_bytes_stays_pending() {
    let (f, params, run_id, _) = uncertain_start().await;
    publish_first_delivery(&f);
    let host = f.host.only();
    {
        let mut hosts = f.host.sessions.lock().unwrap();
        let row = &mut hosts.get_mut(&host).unwrap().rows[0];
        let mut value: Value = serde_json::from_str(row).unwrap();
        value["parts"][0]["text"] = json!("different bytes");
        *row = value.to_string();
    }
    let reply = f.call(&owner(), "session.send", params).await.unwrap();
    // The run record stays unconfirmed; the reply names the run with no `delivered`.
    assert_eq!(reply["state"], "active");
    assert!(reply.get("delivered").is_none(), "{reply}");
    let run: RunRecord = f
        .runner
        .store
        .read(&owner().session_ref().unwrap(), |tx| tx.run(&run_id))
        .unwrap()
        .unwrap();
    assert_eq!(run.state, "pending");
    assert_eq!(first_receipt(&f).state, ReceiptState::OutcomeUnknown);
}

#[tokio::test]
async fn ended_host_without_the_start_message_is_definitively_not_sent() {
    let (f, _, run_id, _) = uncertain_start().await;
    let host = f.host.only();
    f.host
        .sessions
        .lock()
        .unwrap()
        .get_mut(&host)
        .unwrap()
        .ended = true;
    let status = f
        .call(&owner(), "run.status", json!({"run_id":run_id}))
        .await
        .unwrap();
    assert_eq!(status["state"], "interrupted");
    assert_eq!(status["reason"], "host_exited");
    assert_eq!(
        first_receipt(&f).state,
        ReceiptState::NotSent {
            reason: NotSentReason::HostExitedBeforeLanding
        }
    );
}

#[tokio::test]
async fn unknown_start_deadline_preserves_uncertainty_instead_of_not_sent() {
    let (f, _, run_id, deadline) = uncertain_start().await;
    f.clock.store(deadline - 1, Ordering::SeqCst);
    let waiting = f
        .call(&owner(), "run.status", json!({"run_id":run_id}))
        .await
        .unwrap();
    assert_eq!(waiting["state"], "active");
    f.clock.store(deadline, Ordering::SeqCst);
    let status = f
        .call(&owner(), "run.status", json!({"run_id":run_id}))
        .await
        .unwrap();
    assert_eq!(status["state"], "interrupted");
    assert_eq!(status["reason"], "outcome_unknown");
    assert_eq!(first_receipt(&f).state, ReceiptState::OutcomeUnknown);
}

#[tokio::test]
async fn late_landing_updates_the_native_receipt_without_reopening_the_run() {
    let (f, params, run_id, deadline) = uncertain_start().await;
    f.clock.store(deadline, Ordering::SeqCst);
    let before = f
        .call(&owner(), "run.result", json!({"run_id":run_id}))
        .await
        .unwrap();
    assert_eq!(before["state"], "interrupted");
    assert_eq!(before["reason"], "outcome_unknown");
    let timed_out = f
        .call(&owner(), "session.send", params.clone())
        .await
        .unwrap();
    assert_eq!(timed_out["delivered"]["as"], "unknown");
    publish_first_delivery(&f);
    f.runner.sweep().await;
    assert!(matches!(
        first_receipt(&f).state,
        ReceiptState::Landed { .. }
    ));
    assert_eq!(
        f.call(&owner(), "run.result", json!({"run_id":run_id}))
            .await
            .unwrap(),
        before
    );
    assert_eq!(
        f.call(&owner(), "session.send", params).await.unwrap()["delivered"],
        timed_out["delivered"]
    );
    let mut stream = f
        .runner
        .subscribe(&owner(), &json!({"from":"start"}))
        .await
        .unwrap();
    let events = f.runner.poll(&mut stream).unwrap();
    let late: Vec<_> = events
        .iter()
        .filter(|e| e["runner_event"] == "landed_late")
        .collect();
    assert_eq!(late.len(), 1);
    assert_eq!(late[0]["send_id"], first_send(&f).send_id);
    assert_eq!(late[0]["run_id"], run_id);
}

#[tokio::test]
async fn restart_during_reconciliation_keeps_the_original_deadline() {
    let (mut f, _, run_id, deadline) = uncertain_start().await;
    f.clock.store(deadline - 60_000, Ordering::SeqCst);
    f.restart();
    f.runner.sweep().await;
    assert_eq!(first_send(&f).reconcile_deadline_ms, Some(deadline));
    f.clock.store(deadline - 1, Ordering::SeqCst);
    assert_eq!(
        f.call(&owner(), "run.status", json!({"run_id":run_id}))
            .await
            .unwrap()["state"],
        "active"
    );
    f.clock.store(deadline, Ordering::SeqCst);
    let status = f
        .call(&owner(), "run.status", json!({"run_id":run_id}))
        .await
        .unwrap();
    assert_eq!(status["state"], "interrupted");
    assert_eq!(status["reason"], "outcome_unknown");
}
