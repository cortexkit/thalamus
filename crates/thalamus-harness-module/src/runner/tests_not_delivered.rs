//! A prompt the runner proves never reached its host is handed over again by the runner
//! itself, or, after a second proven failure, answered `not_delivered`. The stand-in host
//! counts the prompts it received: after the failure, later passes, a host restart and a
//! module restart, it has received each prompt exactly once, or never with its send
//! reading `not_delivered`. Never twice. What the runner can't prove stays `unknown`.
use crate::runner::stand_in::{fixture, owner, Fixture};
use crate::runner::tests::send;
use crate::runner::{store::Retired, SendRecord, DELIVERY_RECONCILE_WAIT_MS};
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::sync::atomic::Ordering;
use thalamus_harness::{
    contract::DeliveryId,
    ledger::{NotSentReason, Receipt, ReceiptState, Timestamp},
};

fn key() -> String {
    owner().session_ref().unwrap()
}

/// The owner's send `wire_send_id`, as its record stands.
fn stored_send(f: &Fixture, wire_send_id: &str) -> SendRecord {
    let id = json!(["prefrontal-core", wire_send_id]).to_string();
    f.runner
        .store
        .read(&key(), |tx| tx.send(&id))
        .unwrap()
        .expect("the send's record")
}

fn receipt_of(f: &Fixture, delivery_id: &str) -> Option<Receipt> {
    f.ledger
        .lock()
        .unwrap()
        .record(&DeliveryId(delivery_id.to_owned()))
        .unwrap()
}

/// How many prompts saying `text` the host received: messages it stored, each counted once
/// by its id (a relaunched host session starts from a copy of the rows before it), and
/// prompts waiting in a session's inbox.
fn received(f: &Fixture, text: &str) -> usize {
    let sessions = f.host.sessions.lock().unwrap();
    let mut stored = BTreeSet::new();
    let mut waiting = 0;
    for session in sessions.values() {
        for row in &session.rows {
            if row["type"] == "user" && row["text"] == text {
                stored.insert(row["id"].as_str().unwrap_or_default().to_owned());
            }
        }
        waiting += session
            .inbox
            .iter()
            .filter(|(_, _, given)| given == text)
            .count();
    }
    stored.len() + waiting
}

async fn call(f: &Fixture, method: &str, params: Value) -> Value {
    f.call(&owner(), method, params).await.unwrap()
}

async fn status(f: &Fixture, wire_send_id: &str) -> Value {
    call(f, "session.send_status", json!({"send_id": wire_send_id})).await
}

async fn send_and_wait_for_handover(f: &Fixture, params: Value) -> Value {
    let reply = call(f, "session.send", params).await;
    f.handover_finished(&key()).await;
    reply
}

/// After every later pass, a module restart and a host restart, `wire_send_id`'s prompt
/// `text` has reached the host `times` times, and the send still answers `answer`.
async fn holds_through_restarts(
    f: &mut Fixture,
    wire_send_id: &str,
    text: &str,
    times: usize,
    answer: &Value,
) {
    f.observe(&key()).await;
    f.observe(&key()).await;
    assert_eq!(received(f, text), times, "after a later pass");
    f.restart();
    f.runner.recover().await.unwrap();
    f.observe(&key()).await;
    assert_eq!(received(f, text), times, "after a module restart");
    f.host.forget();
    f.observe(&key()).await;
    f.observe(&key()).await;
    assert_eq!(received(f, text), times, "after a host restart");
    assert_eq!(&status(f, wire_send_id).await, answer);
}

/// A hand-over refused before any adapter recorded it (so nothing left the module) is
/// handed over once more by the runner itself, under a new delivery id, with its run kept
/// pending; that second hand-over lands, and the host has the prompt exactly once.
#[tokio::test]
async fn a_hand_over_refused_before_any_receipt_is_handed_over_once_more_and_lands_once() {
    let mut f = fixture();
    f.host.refuse_deliveries.store(true, Ordering::SeqCst);
    let reply = send_and_wait_for_handover(&f, send("only once", "once")).await;
    assert_eq!(reply["state"], "pending", "{reply}");
    let first = stored_send(&f, "once");
    assert!(first.redelivered, "the second hand-over is the send's one");
    assert!(
        first.delivery_id.ends_with(":again:start"),
        "{}",
        first.delivery_id
    );
    assert_eq!(first.prompt.as_deref(), Some("only once"));
    assert!(first.delivered.is_none() && first.not_delivered.is_none());
    assert_eq!(received(&f, "only once"), 0);

    // The next pass hands it over.
    f.host.refuse_deliveries.store(false, Ordering::SeqCst);
    f.observe(&key()).await;
    f.observe(&key()).await;
    let landed = status(&f, "once").await;
    assert_eq!(landed["state"], "active", "{landed}");
    assert_eq!(landed["delivered"]["as"], "turn", "{landed}");
    assert_eq!(landed["run_id"], json!(first.run_id));
    assert!(matches!(
        receipt_of(&f, &first.delivery_id).unwrap().state,
        ReceiptState::Landed { .. }
    ));
    assert_eq!(received(&f, "only once"), 1);
    f.host.answer(&f.host.only(), "done");
    f.observe(&key()).await;
    let answer = status(&f, "once").await;
    holds_through_restarts(&mut f, "once", "only once", 1, &answer).await;
}

/// A send `wire_send_id` saying `text` whose two hand-overs are both refused before any
/// adapter records them. Answers the send as it stands after the second.
async fn refused_twice(f: &Fixture, text: &str, wire_send_id: &str) -> SendRecord {
    f.host.refuse_deliveries.store(true, Ordering::SeqCst);
    let original = send_and_wait_for_handover(f, send(text, wire_send_id)).await;
    assert_eq!(original["state"], "pending", "{original}");
    f.observe(&key()).await;
    stored_send(f, wire_send_id)
}

#[tokio::test]
async fn a_typed_not_forwarded_proof_retries_once_then_never_reaches_the_host() {
    use thalamus_harness::ledger::{not_forwarded_causes as causes, NotForwarded};
    for cause in [
        causes::HOST_UNREACHABLE,
        causes::NOT_FORWARDED,
        causes::NOTHING_WRITTEN,
        causes::NO_STDIN,
    ] {
        let mut f = fixture();
        *f.host.not_forwarded.lock().unwrap() = Some(NotForwarded {
            cause: cause.into(),
            blocked_by: None,
        });
        let reply = send_and_wait_for_handover(&f, send("never forwarded", cause)).await;
        assert_eq!(reply["state"], "pending", "{cause}: {reply}");
        let retry = stored_send(&f, cause);
        assert!(retry.redelivered, "{cause}: no second hand-over");
        assert!(matches!(
            receipt_of(&f, &retry.delivery_id.replace(":again:start", ":start"))
                .unwrap()
                .state,
            ReceiptState::NotSent { .. }
        ));
        f.observe(&key()).await;
        let answer = status(&f, cause).await;
        assert_eq!(answer["state"], "not_delivered", "{cause}: {answer}");
        let result = call(&f, "run.result", json!({"run_id": retry.run_id})).await;
        assert_eq!(result["state"], "error", "{result}");
        assert_eq!(result["error"]["cause"], cause, "{result}");
        *f.host.not_forwarded.lock().unwrap() = None;
        holds_through_restarts(&mut f, cause, "never forwarded", 0, &answer).await;
    }
}

#[tokio::test]
async fn a_typed_not_forwarded_proof_can_land_once_on_the_second_hand_over() {
    use thalamus_harness::ledger::{not_forwarded_causes as causes, NotForwarded};
    let mut f = fixture();
    *f.host.not_forwarded.lock().unwrap() = Some(NotForwarded {
        cause: causes::HOST_UNREACHABLE.into(),
        blocked_by: None,
    });
    send_and_wait_for_handover(&f, send("lands once", "proof-once")).await;
    assert!(stored_send(&f, "proof-once").redelivered);
    *f.host.not_forwarded.lock().unwrap() = None;
    f.observe(&key()).await;
    f.observe(&key()).await;
    assert_eq!(received(&f, "lands once"), 1);
    assert_eq!(status(&f, "proof-once").await["delivered"]["as"], "turn");
    f.host.answer(&f.host.only(), "done");
    f.observe(&key()).await;
    let answer = status(&f, "proof-once").await;
    holds_through_restarts(&mut f, "proof-once", "lands once", 1, &answer).await;
}

/// A holder without room says nothing about the prompt, so its refusals don't count
/// against the one second try: the send waits until there is room, or for the five minutes
/// it would wait for a host that is away.
#[tokio::test]
async fn a_send_waits_for_room_at_its_holder_and_ends_after_five_minutes_without_any() {
    use thalamus_harness::ledger::{not_forwarded_causes as causes, NotForwarded};
    for frees in [true, false] {
        let mut f = fixture();
        *f.host.not_forwarded.lock().unwrap() = Some(NotForwarded {
            cause: causes::HOLDER_FULL.into(),
            blocked_by: None,
        });
        send_and_wait_for_handover(&f, send("needs room", "room")).await;
        let accepted = stored_send(&f, "room").accepted_at;
        for _ in 0..3 {
            f.observe(&key()).await;
        }
        let waiting = stored_send(&f, "room");
        assert!(!waiting.redelivered, "a full holder used up the second try");
        assert_eq!(status(&f, "room").await["state"], "pending");
        f.clock.store(accepted + 299_999, Ordering::SeqCst);
        f.observe(&key()).await;
        assert_eq!(status(&f, "room").await["state"], "pending");
        if frees {
            *f.host.not_forwarded.lock().unwrap() = None;
            f.observe(&key()).await;
            f.observe(&key()).await;
            assert_eq!(received(&f, "needs room"), 1);
            assert_eq!(status(&f, "room").await["delivered"]["as"], "turn");
            f.host.answer(&f.host.only(), "done");
            f.observe(&key()).await;
            let answer = status(&f, "room").await;
            holds_through_restarts(&mut f, "room", "needs room", 1, &answer).await;
        } else {
            f.clock.store(accepted + 300_000, Ordering::SeqCst);
            f.observe(&key()).await;
            let answer = status(&f, "room").await;
            assert_eq!(answer["state"], "not_delivered", "{answer}");
            assert_eq!(answer["reason"], "host_unavailable", "{answer}");
            let result = call(&f, "run.result", json!({"run_id": waiting.run_id})).await;
            assert_eq!(result["error"]["cause"], causes::HOLDER_FULL, "{result}");
            *f.host.not_forwarded.lock().unwrap() = None;
            holds_through_restarts(&mut f, "room", "needs room", 0, &answer).await;
        }
    }
}

#[tokio::test]
async fn a_blocked_not_forwarded_proof_waits_for_the_earlier_unknown_delivery() {
    use thalamus_harness::ledger::{not_forwarded_causes as causes, NotForwarded};
    let mut f = fixture();
    f.host.held.store(true, Ordering::SeqCst);
    *f.host.park_next_delivery.lock().unwrap() = true;
    send_and_wait_for_handover(&f, send("earlier input", "earlier-input")).await;
    let earlier = stored_send(&f, "earlier-input");
    // The holder ends the earlier run without resolving its unknown delivery. The
    // next send can then reach the host's blocked-proof path instead of waiting in
    // the runner's busy-session queue, which would never attempt that hand-over.
    let ended = f
        .runner
        .end_held_runs(
            &crate::runner::held_ends::HeldHost::Opencode2,
            crate::runner::held_ends::HOST_GONE_AT_START,
        )
        .await
        .unwrap();
    assert_eq!(ended, vec![earlier.run_id.clone()]);
    assert_eq!(
        receipt_of(&f, &earlier.delivery_id).unwrap().state,
        ReceiptState::OutcomeUnknown
    );
    *f.host.not_forwarded.lock().unwrap() = Some(NotForwarded {
        cause: causes::BLOCKED.into(),
        blocked_by: Some(DeliveryId(earlier.delivery_id.clone())),
    });
    send_and_wait_for_handover(&f, send("blocked input", "blocked-input")).await;
    f.observe(&key()).await;
    let blocked = stored_send(&f, "blocked-input");
    let receipt = receipt_of(&f, &blocked.delivery_id).expect("the blocked send reached the host");
    assert!(matches!(receipt.state, ReceiptState::NotSent { .. }));
    let proof = receipt.not_forwarded.as_ref().unwrap();
    assert_eq!(proof.cause, causes::BLOCKED);
    assert_eq!(
        proof.blocked_by,
        Some(DeliveryId(earlier.delivery_id.clone()))
    );
    assert!(!receipt.blocker_resolved);
    assert!(!blocked.redelivered);
    assert_eq!(status(&f, "blocked-input").await["state"], "pending");
    assert_eq!(received(&f, "blocked input"), 0);
    assert_eq!(
        receipt_of(&f, &earlier.delivery_id).unwrap().state,
        ReceiptState::OutcomeUnknown
    );
    f.restart();
    f.runner.recover().await.unwrap();
    f.observe(&key()).await;
    assert!(!stored_send(&f, "blocked-input").redelivered);
    assert_eq!(status(&f, "blocked-input").await["state"], "pending");
    assert_eq!(received(&f, "blocked input"), 0);
    f.ledger
        .lock()
        .unwrap()
        .resolve_blocked_by(&DeliveryId(earlier.delivery_id.clone()), Timestamp(1))
        .unwrap();
    assert_eq!(
        receipt_of(&f, &earlier.delivery_id).unwrap().state,
        ReceiptState::OutcomeUnknown
    );
    *f.host.not_forwarded.lock().unwrap() = None;
    f.restart();
    f.runner.recover().await.unwrap();
    *f.host.not_forwarded.lock().unwrap() = None;
    f.observe(&key()).await;
    f.observe(&key()).await;
    f.observe(&key()).await;
    assert!(stored_send(&f, "blocked-input").redelivered);
    assert_eq!(status(&f, "blocked-input").await["delivered"]["as"], "turn");
    assert_eq!(received(&f, "blocked input"), 1);
    f.host.answer(&f.host.only(), "done");
    f.observe(&key()).await;
    let answer = status(&f, "blocked-input").await;
    holds_through_restarts(&mut f, "blocked-input", "blocked input", 1, &answer).await;
}

#[tokio::test]
async fn an_unknown_not_forwarded_cause_keeps_the_ordinary_unknown_receipt() {
    use thalamus_harness::ledger::NotForwarded;
    let f = fixture();
    *f.host.not_forwarded.lock().unwrap() = Some(NotForwarded {
        cause: "future-cause".into(),
        blocked_by: None,
    });
    send_and_wait_for_handover(&f, send("future proof", "future")).await;
    let answer = status(&f, "future").await;
    assert_eq!(answer["delivered"]["as"], "unknown", "{answer}");
    assert!(!stored_send(&f, "future").redelivered);
}

#[tokio::test]
async fn a_blocked_not_forwarded_proof_without_an_exact_blocker_keeps_waiting() {
    use thalamus_harness::ledger::{not_forwarded_causes as causes, NotForwarded};
    let mut f = fixture();
    f.host.held.store(true, Ordering::SeqCst);
    *f.host.not_forwarded.lock().unwrap() = Some(NotForwarded {
        cause: causes::BLOCKED.into(),
        blocked_by: None,
    });
    send_and_wait_for_handover(&f, send("unmapped blocker", "unmapped")).await;
    f.observe(&key()).await;
    f.restart();
    f.runner.recover().await.unwrap();
    f.observe(&key()).await;
    assert_eq!(status(&f, "unmapped").await["state"], "pending");
    assert!(!stored_send(&f, "unmapped").redelivered);
    assert_eq!(received(&f, "unmapped blocker"), 0);
}

/// Nobody tells the outcome of an input that names nothing. The prompt behind it is offered
/// again after a minute, without using up its one second try, and isn't lost.
#[tokio::test]
async fn a_blocked_prompt_whose_blocker_has_no_name_is_offered_again_after_a_minute() {
    use thalamus_harness::ledger::{not_forwarded_causes as causes, NotForwarded};
    let f = fixture();
    f.host.held.store(true, Ordering::SeqCst);
    *f.host.not_forwarded.lock().unwrap() = Some(NotForwarded {
        cause: causes::BLOCKED.into(),
        blocked_by: None,
    });
    send_and_wait_for_handover(&f, send("held back", "held-back")).await;
    let first = stored_send(&f, "held-back").delivery_id;
    let refused = receipt_of(&f, &first).unwrap().updated_at.0;
    f.clock.store(refused + 59_999, Ordering::SeqCst);
    f.observe(&key()).await;
    assert_eq!(stored_send(&f, "held-back").delivery_id, first);
    f.clock.store(refused + 60_000, Ordering::SeqCst);
    f.observe(&key()).await;
    let again = stored_send(&f, "held-back");
    assert_ne!(again.delivery_id, first);
    assert!(!again.redelivered);
    *f.host.not_forwarded.lock().unwrap() = None;
    for _ in 0..3 {
        f.clock.fetch_add(60_000, Ordering::SeqCst);
        f.observe(&key()).await;
    }
    assert_eq!(received(&f, "held back"), 1);
    assert_eq!(status(&f, "held-back").await["delivered"]["as"], "turn");
}

#[tokio::test]
async fn a_landing_alone_does_not_release_a_blocked_not_forwarded_proof() {
    use thalamus_harness::{
        contract::{LandedVia, MessageId},
        ledger::{not_forwarded_causes as causes, LandedEvidence, NotForwarded},
    };
    let f = fixture();
    f.host.held.store(true, Ordering::SeqCst);
    *f.host.park_next_delivery.lock().unwrap() = true;
    send_and_wait_for_handover(&f, send("earlier", "earlier")).await;
    let earlier = stored_send(&f, "earlier");
    *f.host.not_forwarded.lock().unwrap() = Some(NotForwarded {
        cause: causes::BLOCKED.into(),
        blocked_by: Some(DeliveryId(earlier.delivery_id.clone())),
    });
    send_and_wait_for_handover(&f, send("still blocked", "blocked")).await;
    f.ledger
        .lock()
        .unwrap()
        .transition(
            &DeliveryId(earlier.delivery_id),
            ReceiptState::Landed {
                via: LandedVia::Native,
                evidence: LandedEvidence::HostHistory {
                    message_id: MessageId("earlier-found".into()),
                },
            },
            Timestamp(1),
        )
        .unwrap();
    f.observe(&key()).await;
    assert!(
        !stored_send(&f, "blocked").redelivered,
        "a landing is not the holder's acknowledgement"
    );
    assert_eq!(status(&f, "blocked").await["state"], "pending");
    assert_eq!(received(&f, "still blocked"), 0);
}

#[tokio::test]
async fn a_permanent_not_sent_refusal_ends_not_delivered_with_its_own_cause() {
    use thalamus_harness::ledger::NotForwarded;
    let mut f = fixture();
    *f.host.not_forwarded.lock().unwrap() = Some(NotForwarded {
        cause: "permanent".into(),
        blocked_by: None,
    });
    *f.host.not_sent_error.lock().unwrap() = Some("attachment_unreadable".into());
    send_and_wait_for_handover(&f, send("bad attachment", "permanent")).await;
    let send = stored_send(&f, "permanent");
    assert!(!send.redelivered);
    let result = call(&f, "run.result", json!({"run_id": send.run_id})).await;
    assert_eq!(result["state"], "error", "{result}");
    assert_eq!(result["error"]["class"], "host_refused", "{result}");
    assert_eq!(
        result["error"]["cause"], "attachment_unreadable",
        "{result}"
    );
    let answer = status(&f, "permanent").await;
    assert_eq!(answer["state"], "not_delivered", "{answer}");
    assert_eq!(answer["reason"], "host_refused", "{answer}");
    *f.host.not_forwarded.lock().unwrap() = None;
    *f.host.not_sent_error.lock().unwrap() = None;
    holds_through_restarts(&mut f, "permanent", "bad attachment", 0, &answer).await;
}

#[tokio::test]
async fn host_refused_ends_a_proven_unsent_send_and_survives_restarts() {
    let mut samples = Vec::new();
    for cause in [
        "attachment_unreadable",
        "host_configuration_invalid",
        "host_version_unsupported",
        "host_policy_refused",
    ] {
        let mut f = fixture();
        *f.host.not_sent_error.lock().unwrap() = Some(cause.into());
        let params = send("Synthetic prompt refused before forwarding", cause);
        let reply = call(&f, "session.send", params.clone()).await;
        assert_eq!(reply["state"], "pending", "{cause}: {reply}");
        assert!(reply["run_id"].is_string(), "{reply}");
        assert!(reply.get("delivered").is_none(), "{reply}");
        // Acceptance is durable before the host answers; read the refusal after hand-over.
        f.handover_finished(&key()).await;
        let answer = status(&f, cause).await;
        assert_eq!(answer["state"], "not_delivered", "{cause}: {answer}");
        assert_eq!(answer["reason"], "host_refused", "{cause}: {answer}");
        assert_eq!(answer["run_id"], reply["run_id"]);
        assert!(answer.get("delivered").is_none(), "{answer}");
        assert_eq!(call(&f, "session.send", params).await, answer);
        let stored = stored_send(&f, cause);
        assert_eq!(reply["run_id"], stored.run_id);
        assert_eq!(stored.prompt, None);
        assert!(!stored.redelivered);
        assert!(matches!(
            receipt_of(&f, &stored.delivery_id).unwrap().state,
            ReceiptState::NotSent { .. }
        ));
        let run_status = call(&f, "run.status", json!({"run_id": stored.run_id})).await;
        let result = call(&f, "run.result", json!({"run_id": stored.run_id})).await;
        assert_eq!(run_status["state"], "error", "{run_status}");
        assert_eq!(result["state"], "error", "{result}");
        for body in [&run_status, &result] {
            assert_eq!(body["error"]["class"], "host_refused", "{body}");
            assert_eq!(body["error"]["cause"], cause, "{body}");
            assert_eq!(
                body["error"]["provider_code"],
                if cause == "host_policy_refused" {
                    "host_policy_refused"
                } else {
                    "provider_error"
                },
                "{body}"
            );
        }
        let run: crate::runner::RunRecord = f
            .runner
            .store
            .read(&key(), |tx| Ok(tx.run(&stored.run_id)?.unwrap()))
            .unwrap();
        assert_eq!(run.started_at, None);
        assert_eq!(run.start_message, None);
        let _: cortexkit_role_llm_runner::send::SendReply =
            serde_json::from_value(reply.clone()).unwrap();
        let _: cortexkit_role_llm_runner::send::SendReply =
            serde_json::from_value(answer.clone()).unwrap();
        let _: cortexkit_role_llm_runner::run::RunStatus =
            serde_json::from_value(run_status.clone()).unwrap();
        let _: cortexkit_role_llm_runner::run::RunResult =
            serde_json::from_value(result.clone()).unwrap();
        for (name, body) in [
            ("send-reply", reply),
            ("send-status", answer.clone()),
            ("run-status", run_status),
            ("run-result", result),
        ] {
            samples.push(json!({"file": format!("{cause}-{name}.json"), "body": body}));
        }
        *f.host.not_sent_error.lock().unwrap() = None;
        holds_through_restarts(
            &mut f,
            cause,
            "Synthetic prompt refused before forwarding",
            0,
            &answer,
        )
        .await;
    }
    // Without THALAMUS_HOST_REFUSED_SAMPLES, the test writes no sample files.
    if let Some(path) = std::env::var_os("THALAMUS_HOST_REFUSED_SAMPLES") {
        std::fs::write(path, serde_json::to_vec_pretty(&samples).unwrap()).unwrap();
    }
}

#[tokio::test]
async fn unknown_permanent_refusals_stay_on_their_receipt() {
    let f = fixture();
    *f.host.not_sent_error.lock().unwrap() = Some("future-permanent".into());
    let reply = call(&f, "session.send", send("unknown refusal", "unknown")).await;
    assert_eq!(reply["state"], "pending", "{reply}");
    assert!(reply["run_id"].is_string(), "{reply}");
    f.handover_finished(&key()).await;
    let answer = status(&f, "unknown").await;
    assert_eq!(answer["run_id"], reply["run_id"]);
    assert_eq!(answer["delivered"]["as"], "unknown", "{answer}");
    assert_ne!(answer["state"], "not_delivered", "{answer}");
}

#[tokio::test]
async fn host_refused_recovery_retires_a_refusal_committed_before_observation() {
    let mut f = fixture();
    call(&f, "session.send", send("first", "first")).await;
    f.host.answer(&f.host.only(), "done");
    f.observe(&key()).await;
    assert!(f.runner.begin_intake(&key()));
    call(&f, "session.send", send("refused", "crash-refused")).await;
    let stored = stored_send(&f, "crash-refused");
    let session = f.runner.session(&key()).unwrap().unwrap();
    let request = f
        .runner
        .delivery_request(&session, &stored, "refused")
        .unwrap();
    {
        let mut ledger = f.ledger.lock().unwrap();
        ledger.accept(request, Timestamp(1)).unwrap();
        ledger
            .refuse_for_good(
                &DeliveryId(stored.delivery_id.clone()),
                thalamus_harness::contract::DeliverError::NotAdmitted,
                "host_policy_refused",
                Some("managed setting forbids this prompt"),
                Timestamp(2),
            )
            .unwrap();
    }
    f.restart();
    f.runner.recover().await.unwrap();
    f.observe(&key()).await;
    let answer = status(&f, "crash-refused").await;
    assert_eq!(answer["reason"], "host_refused", "{answer}");
    let result = call(&f, "run.result", json!({"run_id": stored.run_id})).await;
    assert_eq!(result["error"]["class"], "host_refused", "{result}");
    assert_eq!(result["error"]["cause"], "host_policy_refused", "{result}");
    assert_eq!(
        result["error"]["message"], "managed setting forbids this prompt",
        "{result}"
    );
    assert!(matches!(
        receipt_of(&f, &stored.delivery_id).unwrap().state,
        ReceiptState::NotSent { .. }
    ));
    holds_through_restarts(&mut f, "crash-refused", "refused", 0, &answer).await;
}

#[tokio::test]
async fn host_refused_steer_does_not_end_the_shared_active_run() {
    let f = fixture();
    let first = call(&f, "session.send", send("first", "first")).await;
    assert_eq!(first["state"], "pending", "{first}");
    assert!(first["run_id"].is_string(), "{first}");
    // Refuse only the joining steer, not the first send's deferred hand-over.
    f.handover_finished(&key()).await;
    *f.host.not_sent_error.lock().unwrap() = Some("attachment_unreadable".into());
    let mut params = send("bad attachment", "steer-refused");
    params["delivery"] = json!("steer");
    let reply = call(&f, "session.send", params).await;
    f.handover_finished(&key()).await;
    let answer = status(&f, "steer-refused").await;
    assert_eq!(answer, reply);
    assert_eq!(answer["state"], "not_delivered", "{answer}");
    assert_eq!(answer["reason"], "host_refused", "{answer}");
    assert_eq!(answer["run_id"], first["run_id"]);
    let run = call(&f, "run.status", json!({"run_id": first["run_id"]})).await;
    assert_eq!(run["state"], "active", "{run}");
    assert!(run.get("error").is_none(), "{run}");
}

#[tokio::test]
async fn a_permanent_refusal_committed_before_a_module_crash_keeps_its_error_code() {
    let mut f = fixture();
    send_and_wait_for_handover(&f, send("first", "first")).await;
    f.host.answer(&f.host.only(), "done");
    f.observe(&key()).await;
    assert!(f.runner.begin_intake(&key()));
    send_and_wait_for_handover(&f, send("unreadable", "crash-refusal")).await;
    let refused = stored_send(&f, "crash-refusal");
    let session = f.runner.session(&key()).unwrap().unwrap();
    let request = f
        .runner
        .delivery_request(&session, &refused, "unreadable")
        .unwrap();
    {
        let mut ledger = f.ledger.lock().unwrap();
        ledger.accept(request, Timestamp(1)).unwrap();
        ledger
            .refuse_for_good(
                &DeliveryId(refused.delivery_id.clone()),
                thalamus_harness::contract::DeliverError::NotAdmitted,
                "attachment_unreadable",
                None,
                Timestamp(2),
            )
            .unwrap();
    }
    f.restart();
    f.runner.recover().await.unwrap();
    f.observe(&key()).await;
    let result = call(&f, "run.result", json!({"run_id": refused.run_id})).await;
    assert_eq!(result["state"], "error", "{result}");
    assert_eq!(
        result["error"]["cause"], "attachment_unreadable",
        "{result}"
    );
    let answer = status(&f, "crash-refusal").await;
    holds_through_restarts(&mut f, "crash-refusal", "unreadable", 0, &answer).await;
}

#[test]
fn permanent_handover_errors_keep_their_code_specific_classes() {
    use crate::runner::events::permanent_handover_error;
    for (code, class, provider_code, cause, reason) in [
        (
            "host_configuration_invalid",
            "host_relaunch_failed",
            "provider_error",
            Some("host_configuration_invalid"),
            None,
        ),
        (
            "host_version_unsupported",
            "host_relaunch_failed",
            "provider_error",
            Some("host_version_unsupported"),
            None,
        ),
        (
            "host_policy_refused",
            "runner",
            "host_policy_refused",
            None,
            Some("host_policy_refused"),
        ),
        (
            "attachment_unreadable",
            "handover_failed",
            "provider_error",
            Some("attachment_unreadable"),
            None,
        ),
        (
            "future-permanent",
            "provider",
            "future-permanent",
            None,
            None,
        ),
    ] {
        let error = permanent_handover_error(code, None);
        assert_eq!(error.class, class, "{code}");
        assert_eq!(error.provider_code, provider_code, "{code}");
        assert_eq!(error.cause.as_deref(), cause, "{code}");
        assert_eq!(error.reason.as_deref(), reason, "{code}");
    }
}

/// A send whose second hand-over is refused the same way reads `not_delivered`
/// (`handover_failed`) on every read, its run ends `error` of class `handover_failed`, its
/// prompt and every delivery it had are retired, and the host never gets it: not on a
/// later pass, nor after a module or a host restart.
#[tokio::test]
async fn a_hand_over_refused_twice_reads_not_delivered_and_is_never_offered_again() {
    let mut f = fixture();
    let ended = refused_twice(&f, "never sent", "twice").await;
    assert_eq!(ended.prompt, None);
    assert_eq!(
        ended.delivered.as_ref().map(|d| d.r#as.as_str()),
        Some("not_sent")
    );
    assert_eq!(
        ended.not_delivered.as_ref().map(|n| n.reason.as_str()),
        Some(cortexkit_role_llm_runner::send::REASON_HANDOVER_FAILED)
    );
    let answer = status(&f, "twice").await;
    let typed: cortexkit_role_llm_runner::send::SendReply =
        serde_json::from_value(answer.clone()).unwrap();
    assert_eq!(
        typed.state,
        cortexkit_role_llm_runner::send::states::NOT_DELIVERED
    );
    assert_eq!(typed.reason.as_deref(), Some("handover_failed"));
    assert_eq!(typed.run_id.as_deref(), Some(ended.run_id.as_str()));
    assert!(answer.get("delivered").is_none(), "{answer}");
    // A re-send of the same id answers the same, and hands nothing over.
    assert_eq!(
        call(&f, "session.send", send("never sent", "twice")).await,
        answer
    );
    let result = call(&f, "run.result", json!({"run_id": ended.run_id})).await;
    assert_eq!(result["state"], "error", "{result}");
    assert_eq!(result["error"]["class"], "handover_failed", "{result}");
    assert_eq!(result["error"]["cause"], "nothing_written", "{result}");
    assert_eq!(
        result["error"]["provider_code"], "provider_error",
        "{result}"
    );
    // Neither delivery the send had left anything in the ledger to hand over later.
    let first = ended
        .delivery_id
        .trim_end_matches(":again:start")
        .to_owned()
        + ":start";
    assert!(receipt_of(&f, &first).is_none());
    assert!(receipt_of(&f, &ended.delivery_id).is_none());

    f.host.refuse_deliveries.store(false, Ordering::SeqCst);
    holds_through_restarts(&mut f, "twice", "never sent", 0, &answer).await;
    assert!(receipt_of(&f, &ended.delivery_id).is_none());
}

/// A prompt the ledger still held, never handed over, when its host was found ended stays
/// queued with its run pending: it isn't handed to the ended host, survives a module
/// restart, and lands once on the host that next takes the session.
#[tokio::test]
async fn a_prompt_held_when_its_host_was_found_ended_lands_once_on_the_next_host() {
    let mut f = fixture();
    send_and_wait_for_handover(&f, send("first turn", "first")).await;
    f.observe(&key()).await;
    f.host.answer(&f.host.only(), "first answer");
    f.observe(&key()).await;
    // The host ends without the runner having asked: the next delivery is accepted into
    // the ledger and then refused, so the ledger holds it, never handed over.
    let native = f.host.only();
    f.host
        .sessions
        .lock()
        .unwrap()
        .get_mut(&native)
        .unwrap()
        .ended = true;
    let reply = send_and_wait_for_handover(&f, send("held prompt", "held")).await;
    assert_ne!(reply["state"], "not_delivered", "{reply}");
    let held = stored_send(&f, "held");
    let earlier = held.delivery_id.replace(":again:start", ":start");
    assert_eq!(
        receipt_of(&f, &earlier).unwrap().state,
        ReceiptState::NotSent {
            reason: NotSentReason::RecheckUnavailable
        }
    );
    assert_ne!(held.delivery_id, earlier);
    assert_eq!(held.prompt.as_deref(), Some("held prompt"));
    assert!(held.delivered.is_none() && !held.redelivered);
    assert_eq!(status(&f, "held").await["state"], "pending");
    f.observe(&key()).await;
    assert_eq!(received(&f, "held prompt"), 0, "handed to the ended host");
    assert!(receipt_of(&f, &held.delivery_id).is_none());

    f.restart();
    f.runner.recover().await.unwrap();
    f.observe(&key()).await;
    // The host restarts: the session's next host takes the prompt.
    f.host.forget();
    f.observe(&key()).await;
    f.observe(&key()).await;
    let landed = status(&f, "held").await;
    assert_eq!(landed["delivered"]["as"], "turn", "{landed}");
    assert_eq!(received(&f, "held prompt"), 1);
    f.host.answer(&f.host.only(), "held answer");
    f.observe(&key()).await;
    let answer = status(&f, "held").await;
    holds_through_restarts(&mut f, "held", "held prompt", 1, &answer).await;
}

/// A send recorded and never handed over (here held while the session's first history
/// intake ran), whose host can't be relaunched after a module restart, keeps its prompt
/// and its pending run while its session is parked, and lands once when the host is back.
#[tokio::test]
async fn a_send_queued_behind_a_failed_relaunch_keeps_its_prompt_and_run_and_lands_once() {
    let mut f = fixture();
    send_and_wait_for_handover(&f, send("first turn", "first")).await;
    f.observe(&key()).await;
    f.host.answer(&f.host.only(), "first answer");
    f.observe(&key()).await;
    assert!(f.runner.begin_intake(&key()));
    send_and_wait_for_handover(&f, send("queued prompt", "queued")).await;
    let queued = stored_send(&f, "queued");
    assert!(receipt_of(&f, &queued.delivery_id).is_none());

    // The module restarts, and the host can't be relaunched, for good.
    f.host.forget();
    *f.host.refuse.lock().unwrap() = Some(json!({"ok": false, "error": "host_executable_missing"}));
    f.restart();
    let _ = f.runner.recover().await;
    let session = f.runner.session(&key()).unwrap().unwrap();
    assert!(session.parked, "the failed relaunch parks the session");
    let kept = stored_send(&f, "queued");
    assert_eq!(kept.prompt.as_deref(), Some("queued prompt"));
    assert!(kept.delivered.is_none() && kept.not_delivered.is_none());
    let run = call(&f, "run.status", json!({"run_id": queued.run_id})).await;
    assert_ne!(run["state"], "interrupted", "{run}");
    assert_ne!(status(&f, "queued").await["state"], "not_delivered");
    assert_eq!(received(&f, "queued prompt"), 0);

    // The host can be launched again: the next send wakes the session, and the queued
    // prompt goes over, once.
    send_and_wait_for_handover(&f, send("next prompt", "next")).await;
    f.observe(&key()).await;
    f.observe(&key()).await;
    assert_eq!(received(&f, "queued prompt"), 1);
    let landed = status(&f, "queued").await;
    assert_eq!(landed["delivered"]["as"], "turn", "{landed}");
}

#[tokio::test]
async fn sweep_does_not_retry_a_permanently_failed_relaunch_with_a_queued_send() {
    let mut f = fixture();
    let reference = key();
    send_and_wait_for_handover(&f, send("first turn", "first")).await;
    f.observe(&reference).await;
    f.host.answer(&f.host.only(), "first answer");
    f.observe(&reference).await;
    assert!(f.runner.begin_intake(&reference));
    send_and_wait_for_handover(&f, send("queued prompt", "queued")).await;
    let queued = stored_send(&f, "queued");
    assert!(receipt_of(&f, &queued.delivery_id).is_none());

    let refusal = json!({"error": "project_root_missing"});
    f.host.forget();
    *f.host.refuse.lock().unwrap() = Some(refusal.clone());
    f.restart();
    f.runner.recover().await.unwrap();
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert!(session.parked);
    assert_eq!(
        session.relaunch_failure.as_deref(),
        Some("project_root_missing")
    );

    let mut sweeps_with_attempts = [0, 0];
    for (after_restart, count) in sweeps_with_attempts.iter_mut().enumerate() {
        if after_restart == 1 {
            f.restart();
            f.runner.expect_recovery();
        }
        for _ in 0..3 {
            // The stand-in consumes the refusal even when the launch fails.
            *f.host.refuse.lock().unwrap() = Some(refusal.clone());
            f.runner.sweep().await;
            *count += usize::from(f.host.refuse.lock().unwrap().take().is_none());
        }
        assert!(f.runner.recovery_ready(&reference).is_ok());
    }
    assert_eq!(
        sweeps_with_attempts,
        [0, 0],
        "sweeps that attempted a relaunch, before and after restarting"
    );

    let session = f.runner.session(&reference).unwrap().unwrap();
    assert!(session.parked && session.ended_reason.is_none());
    let kept = stored_send(&f, "queued");
    assert!(kept.state == crate::runner::SendState::Accepted);
    assert_eq!(kept.delivery_id, queued.delivery_id);
    assert_eq!(kept.prompt.as_deref(), Some("queued prompt"));
    assert!(kept.delivered.is_none() && kept.not_delivered.is_none());
    assert!(receipt_of(&f, &kept.delivery_id).is_none());
}

/// Whoever writes to a chat whose folder is gone, on a drive that isn't connected, say, is told
/// which folder is missing, also when the restart left the chat's recovery open. The next message
/// after the folder is back runs.
#[tokio::test]
async fn a_send_to_a_chat_whose_folder_is_missing_names_the_folder() {
    for recovery_open in [false, true] {
        let mut f = fixture();
        let reference = key();
        send_and_wait_for_handover(&f, send("first turn", "first")).await;
        f.observe(&reference).await;
        f.host.answer(&f.host.only(), "first answer");
        f.observe(&reference).await;
        f.host.forget();
        f.restart();
        let store = f.runner.store.clone();
        store
            .write(&reference, |tx| tx.set_parking_flags(true, recovery_open))
            .unwrap();
        let folder = f
            .runner
            .session(&reference)
            .unwrap()
            .unwrap()
            .launch
            .project_root;

        *f.host.refuse.lock().unwrap() = Some(json!({"error": "project_root_missing"}));
        let sent = call(&f, "session.send", send("second", "second")).await;
        let run = call(&f, "run.result", json!({"run_id": sent["run_id"]})).await;
        assert_eq!(run["state"], "error", "{recovery_open}: {run}");
        let message = format!("This chat's folder isn't on this computer: {folder}");
        assert_eq!(run["error"]["message"], message, "{recovery_open}");
        assert_eq!(run["error"]["cause"], "project_root_missing");

        send_and_wait_for_handover(&f, send("third", "third")).await;
        assert_eq!(received(&f, "third"), 1, "{recovery_open}");
        assert_eq!(received(&f, "second"), 0, "{recovery_open}");
    }
}

/// A prompt written to the host with no answer read stays `unknown` at the reconcile
/// deadline and is never handed over again, also after a module and a host restart.
#[tokio::test]
async fn a_written_but_unanswered_hand_over_stays_unknown() {
    let mut f = fixture();
    *f.host.park_next_delivery.lock().unwrap() = true;
    send_and_wait_for_handover(&f, send("in doubt", "doubt")).await;
    f.observe(&key()).await;
    f.clock
        .fetch_add(DELIVERY_RECONCILE_WAIT_MS + 1, Ordering::SeqCst);
    f.observe(&key()).await;
    let answer = status(&f, "doubt").await;
    assert_eq!(answer["delivered"]["as"], "unknown", "{answer}");
    let doubt = stored_send(&f, "doubt");
    assert!(doubt.not_delivered.is_none());
    assert_eq!(f.host.parked.lock().unwrap().len(), 1);
    holds_through_restarts(&mut f, "doubt", "in doubt", 0, &answer).await;
    assert_eq!(stored_send(&f, "doubt").delivery_id, doubt.delivery_id);
    // The relaunch's recovery may later prove the prompt gone (the host withdrew it), but
    // an answer of `unknown` stays final: the send is not handed over again.
    assert!(!matches!(
        receipt_of(&f, &doubt.delivery_id).unwrap().state,
        ReceiptState::Landed { .. }
    ));
}

/// A prompt handed to the host before a module restart, whose landing the restarted module
/// can't confirm, stays `unknown`: the restart is no proof that it wasn't taken.
#[tokio::test]
async fn a_module_restart_after_a_hand_over_leaves_it_unknown() {
    let mut f = fixture();
    *f.host.hold_next_handoff.lock().unwrap() = true;
    send_and_wait_for_handover(&f, send("handed before", "handed")).await;
    let handed = stored_send(&f, "handed");
    assert_eq!(
        receipt_of(&f, &handed.delivery_id).unwrap().state,
        ReceiptState::HandedToHost
    );
    f.restart();
    crate::wire::sweep_in_flight(&f.ledger, &f.runner.held_host_sessions().unwrap()).unwrap();
    f.runner.recover().await.unwrap();
    f.observe(&key()).await;
    f.clock
        .fetch_add(DELIVERY_RECONCILE_WAIT_MS + 1, Ordering::SeqCst);
    f.observe(&key()).await;
    let answer = status(&f, "handed").await;
    assert_ne!(answer["state"], "not_delivered", "{answer}");
    assert!(stored_send(&f, "handed").not_delivered.is_none());
    assert_eq!(stored_send(&f, "handed").delivery_id, handed.delivery_id);
    assert_eq!(received(&f, "handed before"), 1);
    holds_through_restarts(&mut f, "handed", "handed before", 1, &answer).await;
}

/// The store write that ends a send as never delivered retires its delivery in the ledger
/// in the same transaction: a held (`accepted`) receipt becomes `not_sent`, one handed to
/// the host is reported so the write can refuse to go on, and a write that rolls back
/// leaves the receipt as it was.
#[tokio::test]
async fn retiring_a_delivery_happens_in_the_sends_own_write() {
    let f = fixture();
    send_and_wait_for_handover(&f, send("landed", "landed")).await;
    let landed = stored_send(&f, "landed");
    let request = receipt_of(&f, &landed.delivery_id).unwrap().request;
    let accept = |id: &str| {
        let mut held = request.clone();
        held.delivery_id = DeliveryId(id.into());
        f.ledger.lock().unwrap().accept(held, Timestamp(1)).unwrap();
    };
    accept("llmr:held-then-retired");
    accept("llmr:held-then-rolled-back");
    let now = f.runner.now();
    {
        let ledger = f.ledger.lock().unwrap();
        f.runner
            .store
            .write(&key(), |tx| {
                assert!(matches!(
                    tx.retire_unhanded(&ledger, "llmr:held-then-retired", now)?,
                    Retired::Now(_)
                ));
                assert!(matches!(
                    tx.retire_unhanded(&ledger, &landed.delivery_id, now)?,
                    Retired::Handed
                ));
                assert!(matches!(
                    tx.retire_unhanded(&ledger, "llmr:never-recorded", now)?,
                    Retired::Nothing
                ));
                Ok(())
            })
            .unwrap();
        let rolled_back = f.runner.store.write(&key(), |tx| {
            tx.retire_unhanded(&ledger, "llmr:held-then-rolled-back", now)?;
            Err::<(), _>(rusqlite::Error::InvalidQuery)
        });
        assert!(rolled_back.is_err());
    }
    assert_eq!(
        receipt_of(&f, "llmr:held-then-retired").unwrap().state,
        ReceiptState::NotSent {
            reason: NotSentReason::NoLongerCurrent
        }
    );
    assert_eq!(
        receipt_of(&f, "llmr:held-then-rolled-back").unwrap().state,
        ReceiptState::Accepted
    );
}

/// Hand `text` over to a host that proves it never took it, with the send waiting for its next
/// hand-over.
async fn proven_untaken(f: &Fixture, text: &str, id: &str) -> SendRecord {
    use thalamus_harness::ledger::{not_forwarded_causes as causes, NotForwarded};
    *f.host.not_forwarded.lock().unwrap() = Some(NotForwarded {
        cause: causes::BLOCKED.into(),
        blocked_by: None,
    });
    send_and_wait_for_handover(f, send(text, id)).await;
    let waiting = stored_send(f, id);
    let receipt = receipt_of(f, &waiting.delivery_id).unwrap();
    assert!(matches!(receipt.state, ReceiptState::NotSent { .. }));
    assert_eq!(status(f, id).await["state"], "pending");
    *f.host.not_forwarded.lock().unwrap() = None;
    waiting
}

/// The person stopped the turn while its message was on the way, and the host never took it.
/// Handing it over again would run the turn they stopped.
#[tokio::test]
async fn a_stopped_message_that_its_host_never_took_is_not_handed_over_again() {
    let mut f = fixture();
    let waiting = proven_untaken(&f, "stopped on the way", "stopped").await;
    f.runner
        .store
        .write(&key(), |tx| {
            let mut run: crate::runner::RunRecord = tx.run(&waiting.run_id)?.unwrap();
            run.cancel_requested = true;
            tx.put_run(&waiting.run_id, &run)
        })
        .unwrap();
    f.observe(&key()).await;
    let answer = status(&f, "stopped").await;
    assert_eq!(answer["state"], "not_delivered", "{answer}");
    assert_eq!(answer["reason"], "withdrawn", "{answer}");
    let result = call(&f, "run.result", json!({"run_id": waiting.run_id})).await;
    assert_eq!(result["state"], "cancelled", "{result}");
    holds_through_restarts(&mut f, "stopped", "stopped on the way", 0, &answer).await;
}

/// Taking back a message that waits for its second hand-over takes it back.
#[tokio::test]
async fn a_message_that_its_host_never_took_can_be_taken_back() {
    let f = fixture();
    let waiting = proven_untaken(&f, "take me back", "taken-back").await;
    let answer = call(
        &f,
        "session.retract",
        json!({"submission_id": waiting.send_id}),
    )
    .await;
    assert_eq!(answer, "retracted");
    for _ in 0..3 {
        f.observe(&key()).await;
    }
    assert_eq!(received(&f, "take me back"), 0);
}
