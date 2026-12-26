use super::*;
use serde_json::json;
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::atomic::Ordering;

async fn unavailable() -> (Fixture, SendRecord, BTreeMap<String, String>) {
    let mut f = held_fixture();
    let send = recorded_and_never_handed(&f).await;
    let keys = std::mem::take(&mut *f.host.keys.lock().unwrap());
    *f.host.refuse.lock().unwrap() = Some(json!({"error":"resume_unsupported"}));
    f.restart();
    f.runner.recover().await.unwrap();
    (f, send, keys)
}

async fn send_status(f: &Fixture, id: &str) -> Value {
    f.call(&owner(), "session.send_status", json!({"send_id":id}))
        .await
        .unwrap()
}

fn retry_aborted(f: &Fixture, held: &SendRecord) -> SendRecord {
    let reference = owner().session_ref().unwrap();
    f.runner
        .store
        .write(&reference, |tx| {
            let mut send: SendRecord = tx.send(&held.send_id)?.unwrap();
            let mut run: RunRecord = tx.run(&send.run_id)?.unwrap();
            run.state = "interrupted".into();
            run.ended_at = Some(f.runner.now());
            tx.put_run(&run.run_id, &run)?;
            crate::runner::send::redeliver_aborted(&mut send, &reference, "held prompt".into());
            run.run_id = send.run_id.clone();
            run.state = "pending".into();
            run.ended_at = None;
            tx.put_run(&run.run_id, &run)?;
            tx.put_send(&send.send_id, &send)?;
            Ok(send)
        })
        .unwrap()
}

async fn assert_retired(f: &Fixture, send: &SendRecord) {
    let status = send_status(f, "held").await;
    assert_eq!(status["state"], "not_delivered", "{status}");
    assert_eq!(status["reason"], "host_unavailable");
    assert!(status.get("delivered").is_none());
    let ended = f
        .call(&owner(), "run.result", json!({"run_id":send.run_id}))
        .await
        .unwrap();
    assert_eq!(ended["state"], "error");
    assert_eq!(ended["error"]["class"], "host_unavailable");
    assert_eq!(ended["error"]["provider_code"], "provider_error");
    assert_eq!(ended["error"]["cause"], "host_unreachable");
    assert_eq!(given_to_host(f, "held prompt"), 0);
}

#[tokio::test]
async fn a_host_wait_short_of_its_deadline_does_not_decode_earlier_runs() {
    use crate::runner::store::records::take_cost;

    let (f, held, _) = unavailable().await;
    let reference = owner().session_ref().unwrap();
    assert!(send_record(&f, "held").host_wait.is_some());
    f.clock.store(held.accepted_at + 60_000, Ordering::SeqCst);
    let _guard = f.runner.lock(&reference).await;
    let count = || {
        take_cost();
        let before = f.runner.store.write_transactions();
        f.runner.host_waiting(&reference, None).unwrap();
        let cost = take_cost();
        (
            cost.decoded[1],
            f.runner.store.write_transactions() - before,
        )
    };
    let short = count();
    f.runner
        .store
        .write(&reference, |tx| {
            let mut record: RunRecord = tx.run(&held.run_id)?.unwrap();
            record.state = "completed".into();
            record.ended_at = Some(held.accepted_at.saturating_sub(1));
            for n in 0..64 {
                record.run_id = format!("older-run-{n}");
                tx.put_run(&record.run_id, &record)?;
            }
            Ok(())
        })
        .unwrap();
    let long = count();
    assert_eq!(
        long, short,
        "(run rows decoded, write transactions) grew with history"
    );
    assert_eq!(
        long.1, 0,
        "an unchanged wait short of its deadline opened a writer"
    );
    assert!(send_record(&f, "held").not_delivered.is_none());
}

#[tokio::test]
async fn host_unavailable_deadline_survives_restart_before_and_after_five_minutes() {
    for restart_at in [240_000, 420_000] {
        let (mut f, held, keys) = unavailable().await;
        let accepted = held.accepted_at;
        f.clock.store(accepted + restart_at, Ordering::SeqCst);
        *f.host.refuse.lock().unwrap() = Some(json!({"error":"resume_unsupported"}));
        f.restart();
        f.runner.recover().await.unwrap();
        f.runner.sweep().await;
        if restart_at < 300_000 {
            assert_eq!(send_status(&f, "held").await["state"], "pending");
            f.clock.store(accepted + 299_999, Ordering::SeqCst);
            f.runner.sweep().await;
            assert_eq!(send_status(&f, "held").await["state"], "pending");
            f.clock.store(accepted + 300_000, Ordering::SeqCst);
            f.runner.sweep().await;
        }
        assert_retired(&f, &held).await;
        let receipt = f
            .ledger
            .lock()
            .unwrap()
            .record(&DeliveryId(held.delivery_id.clone()))
            .unwrap()
            .unwrap();
        assert_eq!(
            receipt.state,
            ReceiptState::NotSent {
                reason: thalamus_harness::ledger::NotSentReason::NoLongerCurrent,
            }
        );
        assert!(receipt.not_forwarded.is_none());
        *f.host.keys.lock().unwrap() = keys;
        f.observe(&owner().session_ref().unwrap()).await;
        f.runner.sweep().await;
        assert_retired(&f, &held).await;
        assert_eq!(
            send_record(&f, "held").delivery_id,
            held.delivery_id,
            "a timeout tombstone must not be retried under a new delivery id"
        );
        let events = f
            .runner
            .store
            .events_after(&owner().session_ref().unwrap(), None, 1000)
            .unwrap();
        assert_eq!(events.iter().filter(|(_, event)| event["event"] == "run_ended"
            && event["run_id"] == held.run_id).count(), 1);
    }
}

#[tokio::test]
async fn host_unavailable_deadline_counts_from_due_time_not_an_older_acceptance() {
    let f = held_fixture();
    let reference = owner().session_ref().unwrap();
    f.call(&owner(), "session.send", send("first turn", "first"))
        .await
        .unwrap();
    f.observe(&reference).await;
    f.host.refuse_deliveries.store(true, Ordering::SeqCst);
    f.call(&owner(), "session.send", send("held prompt", "held"))
        .await
        .unwrap();
    let held = send_record(&f, "held");
    f.clock.store(held.accepted_at + 600_000, Ordering::SeqCst);
    f.observe(&reference).await;
    assert!(
        send_record(&f, "held").host_wait.is_none(),
        "a running turn is not a host wait"
    );
    f.host.answer(&f.host.only(), "first answer");
    f.observe(&reference).await;
    let due = f.runner.now();
    f.host.keys.lock().unwrap().clear();
    f.observe(&reference).await;
    f.clock.store(due + 299_999, Ordering::SeqCst);
    f.runner.sweep().await;
    assert_eq!(send_status(&f, "held").await["state"], "pending");
    f.clock.store(due + 300_000, Ordering::SeqCst);
    f.runner.sweep().await;
    assert_retired(&f, &held).await;
}

/// A planned update holds a new turn for up to ten minutes, and the new host needs a moment
/// before it takes one. Neither may end the send.
#[tokio::test]
async fn host_unavailable_deadline_counts_from_the_end_of_a_planned_update() {
    for restarted in [false, true] {
        let mut f = held_fixture();
        let reference = owner().session_ref().unwrap();
        f.call(&owner(), "session.send", send("first turn", "first"))
            .await
            .unwrap();
        f.observe(&reference).await;
        f.host.answer(&f.host.only(), "first answer");
        f.observe(&reference).await;
        begin_drain(&f);
        f.call(&owner(), "session.send", send("held prompt", "held"))
            .await
            .unwrap();
        f.handover_finished(&reference).await;
        let held = send_record(&f, "held");
        assert!(held.send_awaits.is_some(), "the update holds the turn");
        f.clock.store(held.accepted_at + 600_000, Ordering::SeqCst);
        f.runner.sweep().await;
        assert_eq!(send_status(&f, "held").await["state"], "pending");

        f.host.keys.lock().unwrap().clear();
        *f.host.refuse.lock().unwrap() = Some(json!({"error":"resume_unsupported"}));
        let ended = f.runner.now();
        if restarted {
            f.restart();
            f.runner.recover().await.unwrap();
        } else {
            f.runner.finish_host_drain("opencode2");
        }
        f.observe(&reference).await;
        assert_eq!(
            send_status(&f, "held").await["state"],
            "pending",
            "restarted: {restarted}: the time of the update counted"
        );
        f.clock.store(ended + 299_999, Ordering::SeqCst);
        f.runner.sweep().await;
        assert_eq!(send_status(&f, "held").await["state"], "pending");
        f.clock.store(ended + 300_000, Ordering::SeqCst);
        f.runner.sweep().await;
        let status = send_status(&f, "held").await;
        assert_eq!(status["state"], "not_delivered", "{status}");
        assert_eq!(status["reason"], "host_unavailable");
        assert_eq!(given_to_host(&f, "held prompt"), 0);
    }
}

fn begin_drain(f: &Fixture) {
    f.runner.begin_host_drain(
        "opencode2",
        crate::runner::held_ends::HeldHost::Opencode2,
        "launch changed".into(),
        std::time::Duration::from_secs(600),
    );
}

#[tokio::test]
async fn host_unavailable_send_handed_at_minute_four_never_times_out() {
    let (f, held, keys) = unavailable().await;
    f.clock.store(held.accepted_at + 240_000, Ordering::SeqCst);
    *f.host.keys.lock().unwrap() = keys;
    f.observe(&owner().session_ref().unwrap()).await;
    assert_eq!(given_to_host(&f, "held prompt"), 1);
    f.clock.store(held.accepted_at + 900_000, Ordering::SeqCst);
    f.runner.sweep().await;
    assert_ne!(send_status(&f, "held").await["state"], "not_delivered");
    assert_eq!(given_to_host(&f, "held prompt"), 1);
}

/// The five minutes can pass while the computer sleeps, with no look at the host.
#[tokio::test]
async fn host_unavailable_send_goes_out_when_its_host_is_back_after_a_sleep() {
    let (f, held, keys) = unavailable().await;
    let reference = owner().session_ref().unwrap();
    f.clock
        .store(held.accepted_at + 3_600_000, Ordering::SeqCst);
    *f.host.keys.lock().unwrap() = keys;
    f.runner.sweep().await;
    f.observe(&reference).await;
    assert_eq!(given_to_host(&f, "held prompt"), 1);
    assert_ne!(send_status(&f, "held").await["state"], "not_delivered");
}

/// A wait past its time doesn't stay open when nothing ever tries the host.
#[tokio::test]
async fn host_unavailable_ends_without_a_try_after_as_much_time_again() {
    let (f, held, _) = unavailable().await;
    let reference = owner().session_ref().unwrap();
    let past = held.accepted_at + 3_600_000;
    for (now, ended) in [
        (past, false),
        (past + 299_999, false),
        (past + 300_000, true),
    ] {
        f.clock.store(now, Ordering::SeqCst);
        let guard = f.runner.lock(&reference).await;
        f.runner.host_waiting(&reference, None).unwrap();
        drop(guard);
        assert_eq!(send_record(&f, "held").not_delivered.is_some(), ended);
    }
}

#[tokio::test]
async fn host_unavailable_never_times_out_a_retry_previously_handed_to_any_host() {
    use thalamus_harness::ledger::{NotSentReason, Timestamp};
    for (case, previous_state) in [
        ReceiptState::HandedToHost,
        ReceiptState::OutcomeUnknown,
        ReceiptState::NotSent {
            reason: NotSentReason::HostExitedBeforeLanding,
        },
        ReceiptState::HandedToHost,
        ReceiptState::HandedToHost,
    ]
    .into_iter()
    .enumerate()
    {
        let (f, held, _) = unavailable().await;
        let reference = owner().session_ref().unwrap();
        let session = f.runner.session(&reference).unwrap().unwrap();
        let request = f
            .runner
            .delivery_request(&session, &held, "held prompt")
            .unwrap();
        {
            let mut ledger = f.ledger.lock().unwrap();
            ledger.accept(request, Timestamp(f.runner.now())).unwrap();
            ledger
                .transition(
                    &DeliveryId(held.delivery_id.clone()),
                    ReceiptState::HandedToHost,
                    Timestamp(f.runner.now()),
                )
                .unwrap();
            if previous_state != ReceiptState::HandedToHost {
                ledger
                    .transition(
                        &DeliveryId(held.delivery_id.clone()),
                        previous_state.clone(),
                        Timestamp(f.runner.now()),
                    )
                    .unwrap();
            }
        }
        let retried = retry_aborted(&f, &held);
        let request = f
            .runner
            .delivery_request(&session, &retried, "held prompt")
            .unwrap();
        f.ledger
            .lock()
            .unwrap()
            .accept(request, Timestamp(f.runner.now()))
            .unwrap();
        if case == 3 {
            f.store
                .with_conn_fenced(|tx| {
                    tx.execute(
                        "UPDATE harness_delivery SET receipt='{}' WHERE id=?1",
                        [&held.delivery_id],
                    )
                })
                .unwrap();
        } else if case == 4 {
            f.store
                .with_conn_fenced(|tx| {
                    tx.execute(
                        "DELETE FROM harness_delivery WHERE id=?1",
                        [&held.delivery_id],
                    )
                })
                .unwrap();
        }
        f.clock.store(held.accepted_at + 600_000, Ordering::SeqCst);
        f.runner.sweep().await;
        let after = send_record(&f, "held");
        assert!(
            after.not_delivered.is_none(),
            "an earlier handover was {previous_state:?}: {after:?}"
        );
        assert_eq!(run_state(&f, &json!(retried.run_id)), "pending");
        assert_eq!(
            f.ledger
                .lock()
                .unwrap()
                .record(&DeliveryId(retried.delivery_id))
                .unwrap()
                .unwrap()
                .state,
            ReceiptState::Accepted
        );
    }
}

#[tokio::test]
async fn host_unavailable_retry_with_only_never_forwarded_attempts_can_time_out() {
    use thalamus_harness::ledger::{NotForwarded, Timestamp};
    let (f, held, _) = unavailable().await;
    let reference = owner().session_ref().unwrap();
    let session = f.runner.session(&reference).unwrap().unwrap();
    let request = f
        .runner
        .delivery_request(&session, &held, "held prompt")
        .unwrap();
    {
        let mut ledger = f.ledger.lock().unwrap();
        ledger.accept(request, Timestamp(f.runner.now())).unwrap();
        ledger
            .refuse_not_forwarded(
                &DeliveryId(held.delivery_id.clone()),
                thalamus_harness::contract::DeliverError::TransportUnavailable,
                NotForwarded {
                    cause: "host_unreachable".into(),
                    blocked_by: None,
                },
                Timestamp(f.runner.now()),
            )
            .unwrap();
    }
    let retried = retry_aborted(&f, &held);
    f.clock.store(held.accepted_at + 300_000, Ordering::SeqCst);
    f.runner.sweep().await;
    assert_eq!(send_status(&f, "held").await["state"], "not_delivered");
    assert_eq!(run_state(&f, &json!(retried.run_id)), "error");
}

#[tokio::test]
async fn host_unavailable_joining_steer_retires_without_ending_the_shared_active_run() {
    let f = held_fixture();
    let reference = owner().session_ref().unwrap();
    let first = f
        .call(&owner(), "session.send", send("first turn", "first"))
        .await
        .unwrap();
    f.observe(&reference).await;
    let before = receipt(&f, &first["run_id"]);
    f.host.refuse_deliveries.store(true, Ordering::SeqCst);
    let mut steer = send("unhanded steer", "steer");
    steer["delivery"] = json!("steer");
    f.call(&owner(), "session.send", steer).await.unwrap();
    let accepted = send_record(&f, "steer").accepted_at;
    f.host.keys.lock().unwrap().clear();
    f.observe(&reference).await;
    f.clock.store(accepted + 300_000, Ordering::SeqCst);
    f.runner.sweep().await;
    let status = send_status(&f, "steer").await;
    assert_eq!(status["state"], "not_delivered", "{status}");
    assert_eq!(status["reason"], "host_unavailable");
    assert_eq!(run_state(&f, &first["run_id"]), "active");
    assert_eq!(receipt(&f, &first["run_id"]), before);
    assert_eq!(given_to_host(&f, "unhanded steer"), 0);
}

#[tokio::test]
async fn host_unavailable_unrelated_waits_and_unknown_handover_are_not_deadlines() {
    for blocked in ["paused", "refusal", "unknown_handover"] {
        let (f, held, _) = unavailable().await;
        let reference = owner().session_ref().unwrap();
        match blocked {
            "paused" => f
                .runner
                .store
                .write(&reference, |tx| {
                    let mut run: RunRecord = tx.run(&held.run_id)?.unwrap();
                    run.state = "paused".into();
                    tx.put_run(&held.run_id, &run)
                })
                .unwrap(),
            "refusal" => f
                .runner
                .store
                .write(&reference, |tx| {
                    tx.put_transport(&json!({"refusal":{"code":"context_ceiling"}}))?;
                    Ok(())
                })
                .unwrap(),
            _ => {
                let session = f.runner.session(&reference).unwrap().unwrap();
                let request = f
                    .runner
                    .delivery_request(&session, &held, "held prompt")
                    .unwrap();
                let mut ledger = f.ledger.lock().unwrap();
                ledger
                    .accept(request, thalamus_harness::ledger::Timestamp(f.runner.now()))
                    .unwrap();
                ledger
                    .transition(
                        &DeliveryId(held.delivery_id.clone()),
                        ReceiptState::HandedToHost,
                        thalamus_harness::ledger::Timestamp(f.runner.now()),
                    )
                    .unwrap();
                ledger
                    .transition(
                        &DeliveryId(held.delivery_id.clone()),
                        ReceiptState::OutcomeUnknown,
                        thalamus_harness::ledger::Timestamp(f.runner.now()),
                    )
                    .unwrap();
            }
        }
        f.clock.store(held.accepted_at + 600_000, Ordering::SeqCst);
        f.runner.sweep().await;
        assert!(send_record(&f, "held").not_delivered.is_none(), "{blocked}");
    }
}

#[tokio::test]
async fn host_unavailable_durable_context_ceiling_neither_starts_nor_expires_a_wait() {
    for already_waiting in [false, true] {
        let (f, held, _) = unavailable().await;
        let reference = owner().session_ref().unwrap();
        f.runner
            .store
            .write(&reference, |tx| {
                let mut previous: RunRecord = tx
                    .runs::<RunRecord>()?
                    .into_iter()
                    .find(|run| run.run_id != held.run_id)
                    .unwrap();
                previous.state = "context_ceiling".into();
                previous.ended_at = Some(f.runner.now());
                tx.put_run(&previous.run_id, &previous)?;
                if !already_waiting {
                    let mut send: SendRecord = tx.send(&held.send_id)?.unwrap();
                    send.host_wait = None;
                    tx.put_send(&send.send_id, &send)?;
                }
                Ok(())
            })
            .unwrap();
        f.clock.store(held.accepted_at + 600_000, Ordering::SeqCst);
        f.runner.sweep().await;
        let after = send_record(&f, "held");
        assert!(
            after.not_delivered.is_none(),
            "a context-ceiling wait stays pending"
        );
        assert_eq!(after.host_wait.is_some(), already_waiting);
        assert_eq!(run_state(&f, &json!(held.run_id)), "pending");
    }
}

#[tokio::test]
async fn host_unavailable_only_times_out_an_ordered_send_that_can_start_now() {
    for mode in ["idle_start", "steer"] {
        let mut f = held_fixture();
        let reference = owner().session_ref().unwrap();
        f.call(&owner(), "session.send", send("first", "first"))
            .await
            .unwrap();
        f.observe(&reference).await;
        f.host.answer(&f.host.only(), "done");
        f.observe(&reference).await;
        assert!(f.runner.begin_intake(&reference));
        let mut params = send("ordered prompt", "ordered");
        params["delivery"] = json!([mode]);
        f.call(&owner(), "session.send", params).await.unwrap();
        let accepted = send_record(&f, "ordered").accepted_at;
        f.host.keys.lock().unwrap().clear();
        *f.host.refuse.lock().unwrap() = Some(json!({"error":"resume_unsupported"}));
        f.restart();
        f.runner.recover().await.unwrap();
        f.clock.store(accepted + 300_000, Ordering::SeqCst);
        f.runner.sweep().await;
        let status = send_status(&f, "ordered").await;
        if mode == "idle_start" {
            assert_eq!(status["state"], "not_delivered", "{status}");
            assert_eq!(status["reason"], "host_unavailable");
        } else {
            assert_eq!(
                status["state"], "pending",
                "a steer-only send waits for a turn: {status}"
            );
        }
        assert_eq!(given_to_host(&f, "ordered prompt"), 0);
    }
}

#[tokio::test]
async fn host_unavailable_reply_bodies_recorded() {
    use sha2::{Digest, Sha256};
    let (f, held, keys) = unavailable().await;
    f.clock.store(held.accepted_at + 300_000, Ordering::SeqCst);
    f.runner.sweep().await;
    assert_retired(&f, &held).await;
    *f.host.keys.lock().unwrap() = keys;
    let dispatch = |method: &str, params: Value| {
        let runner = f.runner.clone();
        let request = json!({"method":method,"params":params}).to_string();
        async move { runner.dispatch(&owner(), request.as_bytes()).await.unwrap() }
    };
    let status = dispatch("session.send_status", json!({"send_id":"held"})).await;
    let _: cortexkit_role_llm_runner::send::SendReply = serde_json::from_str(&status).unwrap();
    let run_status = dispatch("run.status", json!({"run_id":held.run_id})).await;
    let _: cortexkit_role_llm_runner::run::RunStatus = serde_json::from_str(&run_status).unwrap();
    let result = dispatch("run.result", json!({"run_id":held.run_id})).await;
    let _: cortexkit_role_llm_runner::run::RunResult = serde_json::from_str(&result).unwrap();
    let repeat = dispatch("session.send", send("held prompt", "held")).await;
    assert_eq!(repeat, status);
    let mut subscription = f
        .runner
        .subscribe(
            &owner(),
            &json!({"from":cortexkit_role_llm_runner::subscribe::SubscribeFrom::Start}),
        )
        .await
        .unwrap();
    let mut frames = Vec::new();
    for _ in 0..4 {
        frames.extend(f.runner.poll_later(&mut subscription).await.unwrap());
    }
    let frame = frames
        .into_iter()
        .find(|frame| {
            frame["event"]["type"] == "run_finished" && frame["event"]["run_id"] == held.run_id
        })
        .expect("the session subscriber sees the run end");
    let event = serde_json::to_string(&frame).unwrap();
    let _: cortexkit_role_llm_runner::subscribe::SubscribeEvent =
        serde_json::from_str(&event).unwrap();
    let Some(directory) = std::env::var_os("THALAMUS_HOST_UNAVAILABLE_SAMPLES") else {
        return;
    };
    let directory = std::path::PathBuf::from(directory);
    std::fs::create_dir_all(&directory).unwrap();
    let commit = std::env::var("THALAMUS_SAMPLE_COMMIT").expect("sample source commit");
    let readme = format!("# Host-unavailable reply bodies, version 1\n\nRecorded from commit `{commit}` by `host_unavailable_reply_bodies_recorded`.\nThe test drives real Runner dispatch, its durable sweep, and session subscription,\nwith an in-memory host and synthetic session, send, message and run identifiers.\nNo live store, account, project or person's words were used.\n\nThe send was accepted, never handed over, then retired after its stored five-minute\ndeadline while its host was unreachable. Reattaching does not deliver it.\nThe run ends once, error class `host_unavailable`, provider code `provider_error`,\ncause `host_unreachable`. `session.send_status` and a same-id replay are final\n`not_delivered` with reason `host_unavailable`, without a delivery receipt.\nThe subscriber receives the ordinary `run_finished` event for this ending.\nThese new bodies require reader acceptance before a producer card ships.\n\nFiles are unmodified dispatch bodies (no trailing newline). SHA256SUMS includes\nthis README and every JSON body. Regenerate on Linux from this commit with\n`THALAMUS_HOST_UNAVAILABLE_SAMPLES=<output-dir> THALAMUS_SAMPLE_COMMIT={commit} cargo test --locked -p thalamus-harness-module --features test-support --lib runner::tests::held_hosts::host_unavailable::host_unavailable_reply_bodies_recorded -- --exact`.\n");
    let bodies = [
        ("01-session-send-status.json", status),
        ("02-run-status.json", run_status),
        ("03-run-result.json", result),
        ("04-session-run-finished-event.json", event),
        ("05-same-send-id-replay.json", repeat),
        ("README.md", readme),
    ];
    let mut checksums = String::new();
    for (name, body) in bodies {
        std::fs::write(directory.join(name), &body).unwrap();
        checksums.push_str(&format!("{:x}  {name}\n", Sha256::digest(body.as_bytes())));
    }
    std::fs::write(directory.join("SHA256SUMS"), checksums).unwrap();
}
