//! `session.promote` (llm-runner `send_promote`, §9.24) on the OpenCode 2 stand-in host:
//! a queued delivery-list send joins the running turn as a steer, and every other send
//! is answered as the contract says for its state, durably and without sending twice.
use crate::runner::stand_in::{fixture, owner, Fixture};
use crate::runner::tests::send;
use crate::runner::{stand_in::binding_as, Binding, RunRecord, SendRecord, SendState};
use serde_json::{json, Value};
use std::sync::atomic::Ordering;

fn reference() -> String {
    owner().session_ref().unwrap()
}

/// A turn running on the host, as the owner's first send starts it. Answers its run id.
async fn running(f: &Fixture) -> Value {
    let started = f
        .call(
            &owner(),
            "session.send",
            send("The running turn", "running"),
        )
        .await
        .unwrap();
    f.observe(&reference()).await;
    let status = f
        .call(&owner(), "run.status", json!({"run_id": started["run_id"]}))
        .await
        .unwrap();
    assert_eq!(status["state"], "active", "{status}");
    started["run_id"].clone()
}

/// The owner's send `send_id` saying `text`, queued for the next turn as the apps queue a
/// person's message (`delivery: ["idle_start"]`), with `extra` members merged in.
async fn queued(f: &Fixture, send_id: &str, text: &str, extra: Value) -> Value {
    let mut params = send(text, send_id);
    params["delivery"] = json!(["idle_start"]);
    for (key, value) in extra.as_object().unwrap() {
        params[key] = value.clone();
    }
    let reply = f.call(&owner(), "session.send", params).await.unwrap();
    assert_eq!(reply["state"], "pending", "{reply}");
    reply
}

async fn promote(f: &Fixture, send_id: &str, request_id: &str) -> Value {
    f.call(
        &owner(),
        "session.promote",
        json!({"send_id": send_id, "request_id": request_id}),
    )
    .await
    .unwrap()
}

async fn status(f: &Fixture, send_id: &str) -> Value {
    f.call(&owner(), "session.send_status", json!({"send_id": send_id}))
        .await
        .unwrap()
}

/// How many user messages on the host say `text`.
fn user_rows_saying(f: &Fixture, text: &str) -> usize {
    f.host.session(|s| {
        s.rows
            .iter()
            .filter(|row| {
                (row["type"] == "user" && row["text"] == text)
                    || (row["type"] == "message"
                        && row["message"]["role"] == "user"
                        && row["message"]["content"][0]["text"] == text)
            })
            .count()
    })
}

fn stored_send(f: &Fixture, send_id: &str) -> SendRecord {
    let key = json!(["prefrontal-core", send_id]).to_string();
    f.runner
        .store
        .read(&reference(), |tx| tx.send(&key))
        .unwrap()
        .unwrap()
}

/// The look that hands a promoted message over can be thrown away, because the session changed
/// while the host was asked. The host is asked again at once: the running turn may be about to
/// take its next step.
#[tokio::test]
async fn a_promoted_send_is_handed_over_although_the_session_changed_meanwhile() {
    let f = fixture();
    f.host.delivered_steers.store(true, Ordering::SeqCst);
    running(&f).await;
    queued(&f, "queued", "Send this now", json!({})).await;
    // The first one is the look before the decision.
    f.runner.throw_away_looks(2);
    let promoted = promote(&f, "queued", "promote-1").await;
    assert_eq!(promoted, json!({"outcome": "promoted"}));
    assert_eq!(f.runner.throw_away_looks(0), 0);
    assert_eq!(user_rows_saying(&f, "Send this now"), 1);
}

/// The chat can change while a send looks at it, which its sender needn't hear of.
#[tokio::test]
async fn a_send_looks_again_when_the_session_changed_meanwhile() {
    let f = fixture();
    f.host.delivered_steers.store(true, Ordering::SeqCst);
    running(&f).await;
    f.runner.throw_away_looks(2);
    let mut steer = send("And this", "second");
    steer["delivery"] = json!(["steer"]);
    let taken = f.call(&owner(), "session.send", steer).await;
    assert!(taken.is_ok(), "{taken:?}");
    assert_eq!(f.runner.throw_away_looks(0), 0);
    assert_eq!(user_rows_saying(&f, "And this"), 1);
}

/// A queued send promoted during a run goes to the host as a steer of that run at once,
/// without waiting for the turn to end, and settles as an ordinary steer of that run
/// does. A repeat of the same request answers the first answer without acting again,
/// also after a restart; a new request id decides again on the send's receipt; the same
/// request id for another send is refused `request_id_reuse` naming `send_id`.
#[tokio::test]
async fn a_promoted_send_joins_the_running_turn_once() {
    let mut f = fixture();
    f.host.delivered_steers.store(true, Ordering::SeqCst);
    let run_id = running(&f).await;
    queued(&f, "queued", "Send this now", json!({})).await;
    assert_eq!(user_rows_saying(&f, "Send this now"), 0);

    let promoted = promote(&f, "queued", "promote-1").await;
    assert_eq!(promoted, json!({"outcome": "promoted"}));
    // The host had it as a steer before the answer, without the turn ending.
    assert_eq!(user_rows_saying(&f, "Send this now"), 1);
    assert!(f.host.session(|s| s.busy));
    // Until a step carries it, the steer's submission is still pending (§9.7).
    f.observe(&reference()).await;
    assert_eq!(status(&f, "queued").await["state"], "pending");
    // An ordinary steer sent now, beside it, for comparison.
    let mut steer = send("An ordinary steer", "steer");
    steer["delivery"] = json!(["steer"]);
    f.call(&owner(), "session.send", steer).await.unwrap();
    assert_eq!(user_rows_saying(&f, "An ordinary steer"), 1);
    f.host.answer(&f.host.only(), "Done, with your message");
    f.observe(&reference()).await;
    f.observe(&reference()).await;
    // The promoted send settles exactly as the ordinary steer of the same run does. The
    // stand-in reports no model steps, so neither is proven a step here; the real hosts'
    // tests prove that.
    let landed = status(&f, "queued").await;
    let ordinary = status(&f, "steer").await;
    assert_eq!(landed["run_id"], run_id, "{landed}");
    assert_eq!(ordinary["run_id"], run_id, "{ordinary}");
    assert_eq!(landed["state"], ordinary["state"], "{landed} {ordinary}");
    assert_eq!(
        landed["delivered"]["as"], ordinary["delivered"]["as"],
        "{landed} {ordinary}"
    );
    let run: RunRecord = f
        .runner
        .store
        .read(&reference(), |tx| tx.run(run_id.as_str().unwrap()))
        .unwrap()
        .unwrap();
    assert!(
        run.steers
            .contains(&json!(["prefrontal-core", "queued"]).to_string()),
        "{:?}",
        run.steers
    );

    // The same request again: the first answer, and nothing more reaches the host.
    let ticks = *f.host.next.lock().unwrap();
    assert_eq!(promote(&f, "queued", "promote-1").await, promoted);
    assert_eq!(*f.host.next.lock().unwrap(), ticks, "a repeat acted again");
    assert_eq!(user_rows_saying(&f, "Send this now"), 1);
    // A new request decides again, on the send's receipt now: a delivered send is
    // `delivered`; one whose delivery can't be confirmed is `not_queued`, which confirms
    // nothing and tells the caller to follow that receipt.
    let again = if landed["delivered"]["as"] == "unknown" {
        json!({"outcome": "not_queued"})
    } else {
        json!({"outcome": "delivered"})
    };
    assert_eq!(promote(&f, "queued", "promote-2").await, again);
    let reused = f
        .call(
            &owner(),
            "session.promote",
            json!({"send_id": "running", "request_id": "promote-1"}),
        )
        .await
        .unwrap_err();
    assert_eq!(reused.code, "request_id_reuse", "{reused:?}");
    assert_eq!(reused.detail, Some(json!({"field": "send_id"})));
    // The first answer outlives the module.
    f.restart();
    assert_eq!(promote(&f, "queued", "promote-1").await, promoted);
    assert_eq!(user_rows_saying(&f, "Send this now"), 1);
}

/// With no run active the send stays queued, answered `not_promoted` with
/// `no_active_run`, and starts the next turn as it would have anyway.
#[tokio::test]
async fn a_send_promoted_with_no_run_active_stays_queued_for_the_next_turn() {
    let f = fixture();
    let run_id = running(&f).await;
    queued(&f, "queued", "Later words", json!({})).await;
    // The run's end is recorded while the host still works, so the send has nothing
    // to join and nothing has started it yet.
    let mut run: RunRecord = f
        .runner
        .store
        .read(&reference(), |tx| tx.run(run_id.as_str().unwrap()))
        .unwrap()
        .unwrap();
    run.state = "completed".into();
    f.runner
        .store
        .write(&reference(), |tx| tx.put_run_state(&run.run_id, &run))
        .unwrap();

    assert_eq!(
        promote(&f, "queued", "promote-1").await,
        json!({"outcome": "not_promoted", "reason": "no_active_run"})
    );
    assert_eq!(status(&f, "queued").await["state"], "pending");
    assert_eq!(stored_send(&f, "queued").delivery, "");
    assert_eq!(user_rows_saying(&f, "Later words"), 0);

    // The host goes idle: the send starts the next turn, once.
    f.host.answer(&f.host.only(), "done");
    f.observe(&reference()).await;
    f.observe(&reference()).await;
    let started = status(&f, "queued").await;
    assert_eq!(started["delivered"]["as"], "turn", "{started}");
    assert_eq!(user_rows_saying(&f, "Later words"), 1);
}

/// Legacy queue and absent delivery mean idle_start too: neither hands words to a busy
/// host before selection, and both can join the active run through promotion.
#[tokio::test]
async fn legacy_queue_and_absent_delivery_are_pending_and_promotable() {
    let f = fixture();
    f.host.delivered_steers.store(true, Ordering::SeqCst);
    running(&f).await;
    for (id, delivery) in [("legacy", Some(json!("queue"))), ("absent", None)] {
        let mut params = send("Legacy queued", id);
        if let Some(delivery) = delivery {
            params["delivery"] = delivery;
        }
        let pending = f
            .call(&owner(), "session.send", params.clone())
            .await
            .unwrap();
        assert_eq!(pending["state"], "pending", "{pending}");
        assert!(pending["submission_id"].is_string(), "{pending}");
        assert_eq!(status(&f, id).await, pending);
        assert_eq!(
            f.call(&owner(), "session.send", params).await.unwrap(),
            pending
        );
        assert_eq!(f.host.session(|s| s.inbox.len()), 0);
        assert_eq!(promote(&f, id, id).await, json!({"outcome": "promoted"}));
        assert_eq!(stored_send(&f, id).delivery, "steer");
    }
    assert_eq!(user_rows_saying(&f, "Legacy queued"), 2);
}

#[tokio::test]
async fn a_legacy_queue_can_be_retracted_before_promotion() {
    let f = fixture();
    running(&f).await;
    let pending = f
        .call(&owner(), "session.send", send("Withdraw", "withdraw"))
        .await
        .unwrap();
    assert_eq!(pending["state"], "pending");
    let reply = f
        .call(
            &owner(),
            "session.retract",
            json!({
                "submission_id": pending["submission_id"],
            }),
        )
        .await
        .unwrap();
    assert_eq!(reply, json!("retracted"));
    assert_eq!(
        promote(&f, "withdraw", "withdraw").await,
        json!({"outcome": "not_queued"})
    );
    assert_eq!(user_rows_saying(&f, "Withdraw"), 0);
}

/// A send the runner no longer holds as queued is answered by its fate, and nothing
/// changes: one withdrawn, one a newer send replaced under its dedupe key, and one never
/// sent are `not_queued`; one that started its own turn is `delivered`.
#[tokio::test]
async fn a_send_not_held_as_queued_is_answered_by_its_fate() {
    let f = fixture();
    f.host.delivered_steers.store(true, Ordering::SeqCst);
    running(&f).await;

    queued(&f, "withdrawn", "Withdrawn words", json!({})).await;
    let retracted = f
        .call(
            &owner(),
            "session.retract",
            json!({"submission_id": json!(["prefrontal-core", "withdrawn"]).to_string()}),
        )
        .await
        .unwrap();
    assert_eq!(retracted, json!("retracted"));
    assert_eq!(
        promote(&f, "withdrawn", "p-withdrawn").await,
        json!({"outcome": "not_queued"})
    );

    queued(&f, "older", "Older words", json!({"dedupe_key": "k"})).await;
    queued(&f, "newer", "Newer words", json!({"dedupe_key": "k"})).await;
    assert_eq!(stored_send(&f, "older").state, SendState::Superseded);
    assert_eq!(
        promote(&f, "older", "p-older").await,
        json!({"outcome": "not_queued"})
    );
    assert_eq!(stored_send(&f, "older").state, SendState::Superseded);
    assert_eq!(
        promote(&f, "never-sent", "p-never").await,
        json!({"outcome": "not_queued"})
    );
    assert_eq!(user_rows_saying(&f, "Older words"), 0);
    assert_eq!(user_rows_saying(&f, "Withdrawn words"), 0);

    // The newer one is still queued, and the turn still runs: it is promoted.
    assert_eq!(
        promote(&f, "newer", "p-newer").await,
        json!({"outcome": "promoted"})
    );
    assert_eq!(user_rows_saying(&f, "Newer words"), 1);

    // A send that started a turn of its own is delivered.
    f.host.answer(&f.host.only(), "done");
    f.observe(&reference()).await;
    f.observe(&reference()).await;
    let mut own = send("Own turn", "own-turn");
    own["delivery"] = json!(["idle_start"]);
    f.call(&owner(), "session.send", own).await.unwrap();
    f.handover_finished(&reference()).await;
    f.observe(&reference()).await;
    assert_eq!(status(&f, "own-turn").await["delivered"]["as"], "turn");
    assert_eq!(
        promote(&f, "own-turn", "p-own").await,
        json!({"outcome": "delivered"})
    );
    assert_eq!(user_rows_saying(&f, "Own turn"), 1);
}

/// The turn ends before the promotion is decided: the send starts the next turn, and the
/// promotion answers `delivered`. The send is sent once.
#[tokio::test]
async fn a_promotion_after_the_turn_ended_answers_delivered() {
    let f = fixture();
    f.host.delivered_steers.store(true, Ordering::SeqCst);
    running(&f).await;
    queued(&f, "queued", "Racing words", json!({})).await;
    // The host finished the turn; the runner hasn't observed it yet.
    f.host.answer(&f.host.only(), "done");
    assert_eq!(
        promote(&f, "queued", "promote-1").await,
        json!({"outcome": "delivered"})
    );
    f.observe(&reference()).await;
    assert_eq!(status(&f, "queued").await["delivered"]["as"], "turn");
    assert_eq!(user_rows_saying(&f, "Racing words"), 1);
}

#[tokio::test]
async fn send_promote_turn_ended_first_preserves_receipt_and_transcript() {
    let f = fixture();
    running(&f).await;
    let request = send("Queued after a held tool", "ended-first");
    let pending = f
        .call(&owner(), "session.send", request.clone())
        .await
        .unwrap();
    assert_eq!(pending["state"], "pending");
    assert!(pending["submission_id"].is_string());

    f.host
        .answer_calling(&f.host.only(), "After the held tool", "held-tool");
    f.observe(&reference()).await;
    f.observe(&reference()).await;
    let before = f
        .call(&owner(), "session.send", request.clone())
        .await
        .unwrap();
    assert_eq!(before["delivered"]["as"], "turn", "{before}");
    let messages = f.call(&owner(), "session.read", json!({})).await.unwrap();
    // Keep the host still so ordinary reads cannot advance the turn independently.
    // Promotion itself must not ask for progress after delivery is already known.
    let handoffs = *f.host.next.lock().unwrap();
    let observations = f.host.observations.load(Ordering::SeqCst);
    assert_eq!(
        promote(&f, "ended-first", "promote-ended-first").await,
        json!({"outcome": "delivered"})
    );
    assert_eq!(f.host.observations.load(Ordering::SeqCst), observations);
    assert_eq!(
        f.call(&owner(), "session.send", request).await.unwrap(),
        before
    );
    assert_eq!(
        f.call(&owner(), "session.read", json!({})).await.unwrap(),
        messages
    );
    assert_eq!(*f.host.next.lock().unwrap(), handoffs);
    assert_eq!(user_rows_saying(&f, "Queued after a held tool"), 1);
}

#[tokio::test]
async fn send_promote_run_ends_before_step_starts_a_new_turn() {
    let f = fixture();
    f.host.delivered_steers.store(true, Ordering::SeqCst);
    f.host.step_proven_landings.store(true, Ordering::SeqCst);
    let original = running(&f).await;
    let request = send("Promoted before cancellation", "canceled-promotion");
    let pending = f
        .call(&owner(), "session.send", request.clone())
        .await
        .unwrap();
    assert_eq!(pending["state"], "pending");
    assert!(pending["submission_id"].is_string());
    // OpenCode 2 accepts an inbox steer while a tool is held, but has not written
    // its message or begun the next model step when cancellation arrives.
    *f.host.inbox_next_steer.lock().unwrap() = true;
    assert_eq!(
        promote(&f, "canceled-promotion", "promote-cancel").await,
        json!({"outcome": "promoted"})
    );
    assert_eq!(user_rows_saying(&f, "Promoted before cancellation"), 0);
    f.call(
        &owner(),
        "run.cancel",
        json!({"run_id": original, "at": "now"}),
    )
    .await
    .unwrap();
    let mut after = Value::Null;
    for _ in 0..8 {
        f.observe(&reference()).await;
        after = f
            .call(&owner(), "session.send", request.clone())
            .await
            .unwrap();
        if after["delivered"]["as"] == "turn" {
            break;
        }
    }
    assert_eq!(after["delivered"]["as"], "turn", "{after}");
    assert_eq!(after["delivered"]["ref"], after["run_id"]);
    assert_ne!(after["run_id"], original);
    assert_eq!(status(&f, "canceled-promotion").await, after);
    f.host.answer(&f.host.only(), "After the next turn");
    f.observe(&reference()).await;
    assert_eq!(status(&f, "canceled-promotion").await["state"], "finished");
    assert_eq!(user_rows_saying(&f, "Promoted before cancellation"), 1);
}

/// The stand-in writes OpenCode rows. Give its Pi session native Pi user rows before
/// the runner takes them in, and write exactly those same rows to the test journal.
fn pi_fixture_rows(f: &Fixture) -> Vec<Value> {
    let id = f.host.only();
    let mut sessions = f.host.sessions.lock().unwrap();
    let rows = &mut sessions.get_mut(&id).unwrap().rows;
    let mut parent = Value::Null;
    for row in rows.iter_mut() {
        if row["type"] == "user" {
            *row = json!({
                "type": "message", "id": row["id"], "parentId": parent,
                "timestamp": "2026-10-31T10:00:00.000Z",
                "message": {"role": "user", "content": [{"type": "text", "text": row["text"]}]}
            });
        }
        parent = row["id"].clone();
    }
    rows.clone()
}

const PI_PROMOTED_WORDS: &str = "cf-queued-words-6";
const PI_ABORTED_ENTRY: &str = "1fc8db57";

async fn pi_with_a_stored_promoted_send(
    aborted_content: Option<Value>,
    original_ended: bool,
) -> (Fixture, Binding, Value, String) {
    use crate::runner::host::Host;
    use crate::runner::store::harness_content::ContentLocator;

    let f = crate::runner::stand_in::fixture_for(crate::runner::host::PI);
    f.runner.set_resume_after_restart(false);
    f.host.delivered_steers.store(true, Ordering::SeqCst);
    f.host.step_proven_landings.store(true, Ordering::SeqCst);
    let mut binding = owner();
    binding.identity = subc_protocol::BindIdentity::new(crate::runner::host::PI, "s1");
    let reference = binding.session_ref().unwrap();
    let mut start = send("First run", "first");
    start["delivery"] = json!(["idle_start"]);
    f.call(&binding, "session.send", start).await.unwrap();
    f.handover_finished(&reference).await;
    pi_fixture_rows(&f);
    f.observe(&reference).await;
    let started = f
        .call(&binding, "session.send_status", json!({"send_id":"first"}))
        .await
        .unwrap();
    assert_eq!(started["state"], "active", "{started}");
    for (id, text) in [
        ("promoted", PI_PROMOTED_WORDS),
        ("later", "Still behind it"),
    ] {
        let mut queued = send(text, id);
        queued["delivery"] = json!(["idle_start"]);
        let result = f.call(&binding, "session.send", queued).await.unwrap();
        assert_eq!(result["state"], "pending");
    }
    f.handover_finished(&reference).await;
    // Install the state Pi leaves when its user message lands, before the runner
    // reads it. The stand-in does not execute Pi's tool loop or write its journal.
    let key = json!(["prefrontal-core", "promoted"]).to_string();
    let mut stored: SendRecord = f
        .runner
        .store
        .read(&reference, |tx| tx.send(&key))
        .unwrap()
        .unwrap();
    let mut session = f.runner.session(&reference).unwrap().unwrap();
    stored.run_id = started["run_id"].as_str().unwrap().to_owned();
    stored.delivery = "steer".into();
    stored.delivery_id = format!(
        "{}:join",
        stored.delivery_id.strip_suffix(":start").unwrap()
    );
    let order = stored.ordered.as_mut().unwrap();
    order.promoted = true;
    order.staged = true;
    order.landed_as = Some(cortexkit_role_llm_runner::delivery_order::Mode::Steer);
    let request = f
        .runner
        .delivery_request(&session, &stored, PI_PROMOTED_WORDS)
        .unwrap();
    f.runner
        .store
        .write(&reference, |tx| {
            tx.put_send(&stored.send_id, &stored)?;
            tx.join_run(&stored.run_id, &stored.send_id)
        })
        .unwrap();
    let receipt = f.host.deliver(&session.key, request).await.unwrap();
    assert!(matches!(
        receipt.state,
        thalamus_harness::ledger::ReceiptState::Landed { .. }
    ));
    let mid = receipt.host_metadata.unwrap().message_id.0;
    let file = f._dir.path().join("pi.jsonl");
    let mut journal = vec![json!({"type":"session", "version":3, "id":"s1", "cwd":"/project"})];
    journal.extend(pi_fixture_rows(&f));
    let aborted = aborted_content.is_some();
    if let Some(content) = aborted_content {
        journal.push(
            json!({"type":"message", "id":PI_ABORTED_ENTRY, "parentId":mid,
            "timestamp":"2026-10-31T10:00:00.500Z",
            "message":{"role":"assistant", "stopReason":"aborted", "content":content,
                "provider":"test", "model":"pi-model", "timestamp":2,
                "usage":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"totalTokens":0}}}),
        );
    }
    std::fs::write(
        &file,
        journal
            .into_iter()
            .map(|row| format!("{row}\n"))
            .collect::<String>(),
    )
    .unwrap();
    let tail = thalamus_harness_pi::content::Journal::new(&file, "s1")
        .path_after(Some(&mid))
        .expect("the test journal must be readable")
        .expect("the promoted entry must be on the active path");
    assert_eq!(tail.len(), if aborted { 1 } else { 0 });
    session.content = Some(ContentLocator::Pi {
        file,
        session: "s1".into(),
    });
    // Choose whether observation has already recorded the predecessor's end.
    f.runner
        .store
        .write(&reference, |tx| {
            let mut old = tx.run_state::<RunRecord>(&stored.run_id)?.unwrap();
            old.cancel_requested = true;
            if original_ended {
                old.state = "cancelled".into();
                old.ended_at = Some(1_000_000);
            }
            tx.put_run_state(&old.run_id, &old)?;
            tx.put_session(&session, 1_000_000)
        })
        .unwrap();
    f.runner.catch_up(&reference).await;
    f.host.stop_turn(&f.host.only());
    (f, binding, started["run_id"].clone(), mid)
}

async fn observe_pi_receipt(f: &Fixture, reference: &str) {
    f.runner.observe(reference).await;
    let errors = f.runner.observation_errors.lock().unwrap();
    assert!(
        errors.get(reference).is_none(),
        "Pi receipt observation failed: {errors:?}"
    );
}

fn stored_pi_promotion(f: &Fixture, reference: &str) -> SendRecord {
    let key = json!(["prefrontal-core", "promoted"]).to_string();
    f.runner
        .store
        .read(reference, |tx| tx.send(&key))
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn pi_reserves_the_successor_in_the_observation_that_ends_the_original_run() {
    let (f, binding, original, mid) = pi_with_a_stored_promoted_send(Some(json!([])), false).await;
    let reference = binding.session_ref().unwrap();
    observe_pi_receipt(&f, &reference).await;

    let old: RunRecord = f
        .runner
        .store
        .read(&reference, |tx| tx.run_state(original.as_str().unwrap()))
        .unwrap()
        .unwrap();
    assert!(old.terminal());
    let (successor, resume) = f
        .runner
        .pending_pi_promotion(&reference)
        .unwrap()
        .expect("the run-ending observation must reserve the Pi successor");
    let stored = stored_pi_promotion(&f, &reference);
    assert_eq!(stored.run_id, successor);
    assert_ne!(stored.run_id, old.run_id);
    assert!(stored.delivered.is_none());
    assert_eq!(
        stored.reconcile_deadline_ms,
        Some(f.clock.load(Ordering::SeqCst) + crate::runner::DELIVERY_RECONCILE_WAIT_MS)
    );
    assert_eq!(resume.mid, mid);
    assert_eq!(user_rows_saying(&f, PI_PROMOTED_WORDS), 1);
}

#[tokio::test]
async fn pi_promotion_and_later_native_turn_in_one_batch_have_separate_runs() {
    use crate::pi_head::open::{Endpoint, HealthLiveness};
    use crate::pi_head::PiHeadHost;
    use crate::runner::plan::UnavailableHeadPlan;
    use std::{io::Write, sync::Arc};
    use tokio::sync::oneshot;

    let (f, binding, original, mid) = pi_with_a_stored_promoted_send(Some(json!([])), true).await;
    let reference = binding.session_ref().unwrap();
    let mut session = f.runner.session(&reference).unwrap().unwrap();
    session.head = true;
    f.runner
        .store
        .write(&reference, |tx| {
            tx.put_session(&session, f.clock.load(Ordering::SeqCst))
        })
        .unwrap();
    let (resume_observation, stale) = {
        // Keep one pass's view of the send on the old run while another reserves its successor.
        let (asked, entered) = oneshot::channel();
        let (go_on, resume) = oneshot::channel();
        *f.host.pause_next_refused_prompt.lock().unwrap() = Some((asked, resume));
        let runner = f.runner.clone();
        let reference = reference.clone();
        let stale = tokio::spawn(async move { runner.host_reported(&reference).await });
        entered.await.unwrap();
        (go_on, stale)
    };
    observe_pi_receipt(&f, &reference).await;
    let (successor, resume) = f.runner.pending_pi_promotion(&reference).unwrap().unwrap();
    resume_observation.send(()).unwrap();
    stale.await.unwrap();
    let owner_after_stale = f
        .runner
        .store
        .read(&reference, |tx| tx.mid_owner(&mid))
        .unwrap();

    let endpoint = Endpoint::new(
        f.runner.clone(),
        Arc::new(PiHeadHost::new(f.ledger.clone()).unwrap()),
        Arc::new(UnavailableHeadPlan),
        Arc::new(HealthLiveness(Arc::default())),
    );
    let append = |row: Value| {
        let mut journal = std::fs::OpenOptions::new()
            .append(true)
            .open(f._dir.path().join("pi.jsonl"))
            .unwrap();
        writeln!(journal, "{row}").unwrap();
    };
    append(
        json!({"type":"custom_message", "id":"wake", "parentId":PI_ABORTED_ENTRY,
        "customType":"thalamus_resume", "details":{"trigger":resume.trigger}}),
    );
    f.runner
        .confirm_pi_promotion_step(&reference)
        .await
        .unwrap();
    let active = stored_pi_promotion(&f, &reference);
    assert_eq!(active.ordered.unwrap().pi_resume.as_ref(), Some(&resume));
    append(json!({"type":"message", "id":"final", "parentId":"wake",
        "timestamp":"2026-10-31T10:00:01.000Z",
        "message":{"role":"assistant", "stopReason":"stop",
            "content":[{"type":"text", "text":"cf-after-boundary-2"}],
            "provider":"test", "model":"pi-model", "timestamp":3,
            "usage":{"input":10,"output":5,"cacheRead":0,"cacheWrite":0,"totalTokens":15}}}));
    append(
        json!({"type":"message", "id":"native-user", "parentId":"final",
        "timestamp":"2026-10-31T10:00:02.000Z",
        "message":{"role":"user", "content":[{"type":"text", "text":"A native turn"}]}}),
    );
    append(
        json!({"type":"message", "id":"native-answer", "parentId":"native-user",
        "timestamp":"2026-10-31T10:00:03.000Z",
        "message":{"role":"assistant", "stopReason":"stop",
            "content":[{"type":"text", "text":"Native answer"}],
            "provider":"test", "model":"pi-model", "timestamp":4,
            "usage":{"input":20,"output":5,"cacheRead":0,"cacheWrite":0,"totalTokens":25}}}),
    );
    f.host.stop_turn(&f.host.only());
    endpoint.take_in(&reference, false).await.unwrap();

    let (prompt, aborted, reply, binding, run) = f
        .runner
        .store
        .read(&reference, |tx| {
            let lineage = &tx
                .session::<crate::runner::SessionRecord>()?
                .unwrap()
                .lineage;
            Ok((
                tx.entry_index_by_mid(lineage, &mid)?.unwrap(),
                tx.entry_index_by_mid(lineage, PI_ABORTED_ENTRY)?,
                tx.entry_index_by_mid(lineage, "final")?.unwrap(),
                tx.mid_owner(&mid)?.unwrap(),
                tx.run_state::<RunRecord>(&successor)?.unwrap(),
            ))
        })
        .unwrap();
    assert_eq!(
        reply.run_id.as_deref(),
        Some(successor.as_str()),
        "Pi's final reply must belong to the successor; the original is {original}; binding after stale observation: {owner_after_stale:?}"
    );
    assert_eq!(prompt.run_id.as_deref(), original.as_str());
    assert!(
        aborted.is_none(),
        "what a stop left unfinished is no message"
    );
    assert_eq!(
        owner_after_stale.unwrap().0,
        successor,
        "a stale receipt observation cannot return the binding to the canceled run"
    );
    assert_eq!(binding.0, successor);
    assert_eq!(run.state, "completed");
    let native = f.runner.person_run_of(&reference, "native-user");
    assert_ne!(native, successor);
    for mid in ["native-user", "native-answer"] {
        let owner = f
            .runner
            .store
            .read(&reference, |tx| {
                let lineage = tx
                    .session::<crate::runner::SessionRecord>()?
                    .unwrap()
                    .lineage;
                Ok(tx.entry_index_by_mid(&lineage, mid)?.unwrap().run_id)
            })
            .unwrap();
        assert_eq!(
            owner.as_deref(),
            Some(native.as_str()),
            "wrong run for {mid}"
        );
    }
    let events = f.runner.event_log(&reference);
    for run in [&successor, &native] {
        let ended: Vec<_> = events
            .iter()
            .filter(|event| event["event"] == "run_ended" && event["run_id"] == *run)
            .collect();
        assert_eq!(ended.len(), 1, "endings for {run}: {ended:?}");
        assert_eq!(ended[0]["state"], "completed");
    }
    assert!(stored_pi_promotion(&f, &reference)
        .ordered
        .unwrap()
        .pi_resume
        .is_none());
}

#[tokio::test]
async fn pi_promotion_waits_for_unbound_rpc_only_until_the_durable_deadline() {
    let (f, binding, _, _) = pi_with_a_stored_promoted_send(None, true).await;
    let reference = binding.session_ref().unwrap();
    *f.host.restart_answer.lock().unwrap() = Some(Ok(false));
    let deadline = f.clock.load(Ordering::SeqCst) + crate::runner::DELIVERY_RECONCILE_WAIT_MS;
    observe_pi_receipt(&f, &reference).await;
    let (successor, _) = f.runner.pending_pi_promotion(&reference).unwrap().unwrap();
    f.clock.store(deadline - 1, Ordering::SeqCst);
    for _ in 0..2 {
        observe_pi_receipt(&f, &reference).await;
    }
    assert_eq!(f.host.restart_offers.load(Ordering::SeqCst), 2);
    assert_eq!(user_rows_saying(&f, "Still behind it"), 0);

    f.clock.store(deadline, Ordering::SeqCst);
    for _ in 0..3 {
        observe_pi_receipt(&f, &reference).await;
    }
    f.handover_finished(&reference).await;
    let run: RunRecord = f
        .runner
        .store
        .read(&reference, |tx| tx.run_state(&successor))
        .unwrap()
        .unwrap();
    assert_eq!(run.reason.as_deref(), Some("promotion_unconfirmed"));
    assert_eq!(run.state, "interrupted");
    let stored = stored_pi_promotion(&f, &reference);
    assert_eq!(stored.delivered.unwrap().r#as, "unknown");
    assert!(stored.reconcile_deadline_ms.is_none());
    assert_eq!(f.host.restart_offers.load(Ordering::SeqCst), 2);
    assert_eq!(user_rows_saying(&f, PI_PROMOTED_WORDS), 1);
    assert_eq!(user_rows_saying(&f, "Still behind it"), 1);
}

fn append_pi_promotion_row(f: &Fixture, row: Value) {
    use std::io::Write;
    let mut journal = std::fs::OpenOptions::new()
        .append(true)
        .open(f._dir.path().join("pi.jsonl"))
        .unwrap();
    writeln!(journal, "{row}").unwrap();
}

#[tokio::test]
async fn a_pi_promotion_waits_through_a_session_hold_then_resumes_once() {
    let (f, binding, _, mid) = pi_with_a_stored_promoted_send(None, true).await;
    let reference = binding.session_ref().unwrap();
    observe_pi_receipt(&f, &reference).await;
    let (successor, resume) = f.runner.pending_pi_promotion(&reference).unwrap().unwrap();
    let deadline = stored_pi_promotion(&f, &reference)
        .reconcile_deadline_ms
        .unwrap();
    f.runner.set_session_holds(true);
    f.call(&binding, "session.hold", json!({"on":true,"rev":1}))
        .await
        .unwrap();
    f.clock.store(deadline + 1, Ordering::SeqCst);
    observe_pi_receipt(&f, &reference).await;
    assert_eq!(f.host.restart_offers.load(Ordering::SeqCst), 0);
    assert!(stored_pi_promotion(&f, &reference)
        .reconcile_deadline_ms
        .is_none());
    assert!(f.runner.pending_pi_promotion(&reference).unwrap().is_some());

    f.call(&binding, "session.hold", json!({"on":false,"rev":2}))
        .await
        .unwrap();
    observe_pi_receipt(&f, &reference).await;
    assert_eq!(f.host.restart_offers.load(Ordering::SeqCst), 1);
    append_pi_promotion_row(
        &f,
        json!({"type":"custom_message", "id":"wake", "parentId":mid,
        "customType":"thalamus_resume", "details":{"trigger":resume.trigger}}),
    );
    append_pi_promotion_row(
        &f,
        json!({"type":"message", "id":"answered", "parentId":"wake",
        "message":{"role":"assistant", "stopReason":"stop", "content":[{"type":"text", "text":"It ran"}]}}),
    );
    f.host.stop_turn(&f.host.only());
    observe_pi_receipt(&f, &reference).await;
    let stored = stored_pi_promotion(&f, &reference);
    assert_eq!(stored.run_id, successor);
    assert_eq!(stored.delivered.unwrap().r#as, "turn");
    assert_eq!(f.host.restart_offers.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn pi_promotion_reconciles_a_lost_ack_from_the_journal_without_reoffering() {
    let (f, binding, _, mid) = pi_with_a_stored_promoted_send(None, true).await;
    let reference = binding.session_ref().unwrap();
    *f.host.restart_answer.lock().unwrap() = Some(Ok(false));
    observe_pi_receipt(&f, &reference).await;
    let (successor, resume) = f.runner.pending_pi_promotion(&reference).unwrap().unwrap();
    observe_pi_receipt(&f, &reference).await;
    assert_eq!(f.host.restart_offers.load(Ordering::SeqCst), 1);
    append_pi_promotion_row(
        &f,
        json!({"type":"custom_message", "id":"wake", "parentId":mid,
        "customType":"thalamus_resume", "details":{"trigger":resume.trigger}}),
    );
    observe_pi_receipt(&f, &reference).await;
    assert_eq!(
        f.host.restart_offers.load(Ordering::SeqCst),
        1,
        "don't repeat a trigger already in Pi's journal"
    );
    assert!(
        f.runner.pending_pi_promotion(&reference).unwrap().is_some(),
        "a trigger is not a successful step"
    );
    append_pi_promotion_row(
        &f,
        json!({"type":"message", "id":"answered", "parentId":"wake",
        "message":{"role":"assistant", "stopReason":"stop", "content":[{"type":"text", "text":"It ran"}]}}),
    );
    f.clock
        .fetch_add(crate::runner::DELIVERY_RECONCILE_WAIT_MS, Ordering::SeqCst);
    observe_pi_receipt(&f, &reference).await;
    let stored = stored_pi_promotion(&f, &reference);
    assert_eq!(stored.run_id, successor);
    assert_eq!(stored.delivered.unwrap().r#as, "turn");
    assert!(stored.reconcile_deadline_ms.is_none());
    assert_eq!(f.host.restart_offers.load(Ordering::SeqCst), 1);
    assert_eq!(user_rows_saying(&f, PI_PROMOTED_WORDS), 1);
}

#[tokio::test]
async fn pi_promotion_with_only_a_trigger_ends_at_the_deadline() {
    let (f, binding, _, mid) = pi_with_a_stored_promoted_send(None, true).await;
    let reference = binding.session_ref().unwrap();
    *f.host.restart_answer.lock().unwrap() = Some(Ok(false));
    observe_pi_receipt(&f, &reference).await;
    let (successor, resume) = f.runner.pending_pi_promotion(&reference).unwrap().unwrap();
    observe_pi_receipt(&f, &reference).await;
    append_pi_promotion_row(
        &f,
        json!({"type":"custom_message", "id":"wake", "parentId":mid,
        "customType":"thalamus_resume", "details":{"trigger":resume.trigger}}),
    );
    f.clock
        .fetch_add(crate::runner::DELIVERY_RECONCILE_WAIT_MS, Ordering::SeqCst);
    observe_pi_receipt(&f, &reference).await;
    let run: RunRecord = f
        .runner
        .store
        .read(&reference, |tx| tx.run_state(&successor))
        .unwrap()
        .unwrap();
    assert_eq!(run.reason.as_deref(), Some("promotion_unconfirmed"));
    assert_eq!(run.state, "interrupted");
    assert_eq!(f.host.restart_offers.load(Ordering::SeqCst), 1);
    assert_eq!(user_rows_saying(&f, PI_PROMOTED_WORDS), 1);
}

#[cfg(debug_assertions)]
#[tokio::test]
async fn pi_promotion_observation_does_not_read_to_the_root_after_a_branch_change() {
    use crate::pi_head::promotion_cost;
    use std::io::Write;

    let (f, binding, original_run, mid) = pi_with_a_stored_promoted_send(None, true).await;
    let path = f._dir.path().join("pi.jsonl");
    let original = thalamus_harness_pi::content::Journal::new(&path, "s1")
        .path()
        .unwrap();
    let mut parent = original[0].entry["id"].as_str().unwrap().to_owned();
    assert_ne!(parent, mid);
    {
        let mut file = std::io::BufWriter::new(
            std::fs::OpenOptions::new()
                .append(true)
                .open(&path)
                .unwrap(),
        );
        let body = "x".repeat(8192);
        for i in 0..1100 {
            let id = format!("branch-{i}");
            writeln!(
                file,
                "{}",
                json!({"type":"session_info", "id":id, "parentId":parent, "name":body})
            )
            .unwrap();
            parent = id;
        }
        file.flush().unwrap();
    }
    promotion_cost::start(&path);
    f.call(&binding, "run.status", json!({"run_id":original_run}))
        .await
        .unwrap();
    let (read, _) = promotion_cost::finish(&path);
    let status = f
        .call(
            &binding,
            "session.send_status",
            json!({"send_id":"promoted"}),
        )
        .await
        .unwrap();
    let journal_bytes = path.metadata().unwrap().len();
    eprintln!("promotion run.status: {read:?}, journal bytes: {journal_bytes}");
    assert!(read.visits > 0);
    assert!(
        read.bytes < journal_bytes / 2 && read.peak_rows <= 210,
        "read a whole journal: {read:?}"
    );
    assert_eq!(status["delivered"]["as"], "unknown");
}

#[cfg(debug_assertions)]
#[tokio::test]
async fn pi_promotion_intake_keeps_one_page_of_hints_even_with_a_long_step() {
    use crate::pi_head::{
        open::{Endpoint, HealthLiveness},
        promotion_cost, PiHeadHost,
    };
    use crate::runner::plan::UnavailableHeadPlan;
    use std::{io::Write, sync::Arc};

    let (f, binding, _, mid) = pi_with_a_stored_promoted_send(None, true).await;
    let reference = binding.session_ref().unwrap();
    observe_pi_receipt(&f, &reference).await;
    let (successor, resume) = f.runner.pending_pi_promotion(&reference).unwrap().unwrap();
    append_pi_promotion_row(
        &f,
        json!({"type":"custom_message", "id":"wake", "parentId":mid,
        "customType":"thalamus_resume", "details":{"trigger":resume.trigger}}),
    );
    f.runner
        .confirm_pi_promotion_step(&reference)
        .await
        .unwrap();
    let native = f.host.only();
    f.host
        .sessions
        .lock()
        .unwrap()
        .get_mut(&native)
        .unwrap()
        .busy = true;
    let endpoint = Endpoint::new(
        f.runner.clone(),
        Arc::new(PiHeadHost::new(f.ledger.clone()).unwrap()),
        Arc::new(UnavailableHeadPlan),
        Arc::new(HealthLiveness(Arc::default())),
    );
    endpoint.take_in(&reference, false).await.unwrap();
    let path = f._dir.path().join("pi.jsonl");
    let mut parent = "wake".to_owned();
    {
        let mut file = std::io::BufWriter::new(
            std::fs::OpenOptions::new()
                .append(true)
                .open(&path)
                .unwrap(),
        );
        let content = "x".repeat(4096);
        for i in 0..610 {
            let id = format!("promoted-loop-{i}");
            writeln!(
                file,
                "{}",
                json!({"type":"custom_message", "id":id, "parentId":parent,
                "timestamp":"2026-10-31T10:00:02.000Z", "customType":"fixture", "content":content})
            )
            .unwrap();
            parent = id;
        }
        file.flush().unwrap();
    }
    append_pi_promotion_row(
        &f,
        json!({"type":"message", "id":"final", "parentId":parent,
        "timestamp":"2026-10-31T10:00:03.000Z", "message":{"role":"assistant", "stopReason":"stop",
            "content":[{"type":"text", "text":"Promoted reply"}],
            "provider":"test", "model":"pi-model", "timestamp":4,
            "usage":{"input":20,"output":5,"cacheRead":0,"cacheWrite":0,"totalTokens":25}}}),
    );
    promotion_cost::start(&path);
    endpoint.take_in(&reference, false).await.unwrap();
    let (_, intake) = promotion_cost::finish(&path);
    let journal_bytes = path.metadata().unwrap().len();
    eprintln!("promotion intake lookback and hints: {intake:?}, journal bytes: {journal_bytes}");
    assert!(
        intake.bytes < journal_bytes / 2 && intake.peak_rows <= 200,
        "kept more than one page: {intake:?}"
    );
    assert!(
        intake.visits >= 4,
        "intake did not visit multiple pages: {intake:?}"
    );
    let owner = f
        .runner
        .store
        .read(&reference, |tx| {
            let lineage = tx
                .session::<crate::runner::SessionRecord>()?
                .unwrap()
                .lineage;
            Ok(tx.entry_index_by_mid(&lineage, "final")?.unwrap().run_id)
        })
        .unwrap();
    assert_eq!(owner.as_deref(), Some(successor.as_str()));
}

#[tokio::test(start_paused = true)]
async fn pi_defers_without_an_idle_host_and_schedules_a_bounded_follow_up() {
    use crate::runner::DELIVERY_RECONCILE_WAIT_MS;
    use futures_util::FutureExt;
    use std::time::Duration;

    let (f, binding, original, _) = pi_with_a_stored_promoted_send(Some(json!([])), false).await;
    let reference = binding.session_ref().unwrap();
    // The run's ending is known, but the state read has not caught up. No fresh
    // Pi event will arrive in this fixture to schedule the next visit.
    let native = f.host.only();
    f.host
        .sessions
        .lock()
        .unwrap()
        .get_mut(&native)
        .unwrap()
        .busy = true;
    *f.host.failed_turn.lock().unwrap() = Some(json!({"type":"aborted"}));
    f.runner.wake.notified().now_or_never();
    f.runner.store.written.take();
    let deadline = f.clock.load(Ordering::SeqCst) + DELIVERY_RECONCILE_WAIT_MS;
    observe_pi_receipt(&f, &reference).await;
    let deferred = stored_pi_promotion(&f, &reference);
    assert_eq!(deferred.run_id, original.as_str().unwrap());
    assert!(deferred.delivered.is_none());
    assert_eq!(deferred.reconcile_deadline_ms, Some(deadline));
    assert!(
        f.runner.wake.notified().now_or_never().is_some(),
        "deferral must wake the sweep"
    );

    // Finish the event pruning queued when the session was admitted. A sweep
    // skips a session while a background prune batch holds its lock.
    f.runner.start_event_prune().await;

    let observed = f.host.observations.load(Ordering::SeqCst);
    f.runner.sweep().await;
    assert!(f.host.observations.load(Ordering::SeqCst) > observed);

    tokio::time::advance(Duration::from_millis(DELIVERY_RECONCILE_WAIT_MS - 1)).await;
    f.clock.store(deadline - 1, Ordering::SeqCst);
    f.runner.sweep().await;
    let deferred = stored_pi_promotion(&f, &reference);
    assert_eq!(deferred.reconcile_deadline_ms, Some(deadline));
    assert!(deferred.delivered.is_none());

    tokio::time::advance(Duration::from_millis(1)).await;
    f.clock.store(deadline, Ordering::SeqCst);
    f.runner.sweep().await;
    let expired = stored_pi_promotion(&f, &reference);
    assert_eq!(expired.delivered.unwrap().r#as, "unknown");
    assert!(expired.reconcile_deadline_ms.is_none());
    assert_eq!(expired.run_id, original.as_str().unwrap());
    assert_eq!(user_rows_saying(&f, PI_PROMOTED_WORDS), 1);
}

#[tokio::test]
async fn pi_starts_a_new_turn_over_the_stored_promotion_without_resending() {
    pi_resumes_the_stored_promotion(None).await;
}

#[tokio::test]
async fn pi_resumes_the_promoted_words_after_an_empty_aborted_reply() {
    pi_resumes_the_stored_promotion(Some(json!([]))).await;
}

#[tokio::test]
async fn pi_resumes_the_promoted_words_after_an_aborted_thinking_block() {
    pi_resumes_the_stored_promotion(Some(
        json!([{"type":"thinking", "thinking":"Let me think"}]),
    ))
    .await;
}

async fn pi_resumes_the_stored_promotion(aborted_content: Option<Value>) {
    use std::io::Write;

    let aborted = aborted_content.is_some();
    let (f, binding, original, mid) = pi_with_a_stored_promoted_send(aborted_content, true).await;
    let reference = binding.session_ref().unwrap();
    for _ in 0..3 {
        observe_pi_receipt(&f, &reference).await;
    }
    let stored = stored_pi_promotion(&f, &reference);
    assert_ne!(
        stored.run_id,
        original.as_str().unwrap(),
        "a stored promotion without an answer must reserve the next turn"
    );
    let (resumed, resume) = f
        .runner
        .pending_pi_promotion(&reference)
        .unwrap()
        .expect("a stored promotion without an answer must reserve the next turn");
    assert_ne!(resumed, original.as_str().unwrap());
    assert_eq!(resume.mid, mid);
    assert!(!f.runner.resume_after_restart());
    assert!(f
        .runner
        .pi_promotion_trigger_pending(&reference, &resume.trigger)
        .await
        .unwrap());
    assert_eq!(user_rows_saying(&f, PI_PROMOTED_WORDS), 1);
    assert_eq!(user_rows_saying(&f, "Still behind it"), 0);

    // A request from the old turn can't confirm the reserved turn until the journal
    // contains the hidden command's matching trigger.
    f.runner
        .confirm_pi_promotion_step(&reference)
        .await
        .unwrap();
    assert!(f.runner.pending_pi_promotion(&reference).unwrap().is_some());
    writeln!(
        std::fs::OpenOptions::new()
            .append(true)
            .open(f._dir.path().join("pi.jsonl"))
            .unwrap(),
        "{}",
        json!({"type":"custom_message", "id":"wake", "parentId": if aborted { PI_ABORTED_ENTRY } else { &mid },
            "customType":"thalamus_resume", "details":{"trigger":resume.trigger}})
    )
    .unwrap();
    f.runner
        .confirm_pi_promotion_step(&reference)
        .await
        .unwrap();
    let receipt = f
        .call(
            &binding,
            "session.send_status",
            json!({"send_id":"promoted"}),
        )
        .await
        .unwrap();
    assert_eq!(receipt["delivered"], json!({"as":"turn", "ref":resumed}));
    assert_eq!(receipt["run_id"], resumed);
    assert_eq!(user_rows_saying(&f, PI_PROMOTED_WORDS), 1);
    assert!(!f
        .runner
        .pi_promotion_trigger_pending(&reference, &resume.trigger)
        .await
        .unwrap());
}

#[tokio::test]
async fn pi_does_not_resume_a_promoted_send_after_an_aborted_text_answer() {
    pi_keeps_the_promotion_in_the_original_turn(
        json!([{"type":"text", "text":"I started answering"}]),
        "step",
    )
    .await;
}

#[tokio::test]
async fn pi_does_not_resume_a_promoted_send_after_an_aborted_tool_call() {
    pi_keeps_the_promotion_in_the_original_turn(
        json!([{"type":"toolCall", "id":"call-1", "name":"read", "arguments":{}}]),
        "unknown",
    )
    .await;
}

async fn pi_keeps_the_promotion_in_the_original_turn(content: Value, delivered_as: &str) {
    let (f, binding, original, _) = pi_with_a_stored_promoted_send(Some(content), true).await;
    let reference = binding.session_ref().unwrap();
    for _ in 0..2 {
        observe_pi_receipt(&f, &reference).await;
    }
    let receipt = f
        .call(
            &binding,
            "session.send_status",
            json!({"send_id":"promoted"}),
        )
        .await
        .unwrap();
    assert_eq!(receipt["delivered"]["as"], delivered_as, "{receipt}");
    assert_eq!(receipt["run_id"], original);
    assert_eq!(user_rows_saying(&f, PI_PROMOTED_WORDS), 1);
    assert!(f.runner.pending_pi_promotion(&reference).unwrap().is_none());
}

#[test]
fn a_parked_queue_promote_answer_survives_release_and_restart() {
    use crate::runner::test_queue::{marker, HOLD_DIRECTORY_ENV};
    // Run the environment-variable-controlled queue hold in its own process so
    // parallel fixtures never inherit another session's hold directory.
    if std::env::var_os("THALAMUS_QUEUE_HOLD_CHILD").is_none() {
        let directory = tempfile::tempdir().unwrap();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "runner::tests::promote_tests::a_parked_queue_promote_answer_survives_release_and_restart",
                "--nocapture",
            ])
            .env("THALAMUS_QUEUE_HOLD_CHILD", "1")
            .env(HOLD_DIRECTORY_ENV, directory.path())
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let mut f = fixture();
            running(&f).await;
            f.host.answer(&f.host.only(), "Opening ended");
            f.observe(&reference()).await;
            let marker = marker(
                std::path::Path::new(&std::env::var_os(HOLD_DIRECTORY_ENV).unwrap()),
                &reference(),
            );
            std::fs::write(&marker, b"").unwrap();
            let request = send("Parked words", "parked-promotion");
            let pending = f
                .call(&owner(), "session.send", request.clone())
                .await
                .unwrap();
            assert_eq!(pending["state"], "pending");
            assert!(pending["submission_id"].is_string());
            assert_eq!(stored_send(&f, "parked-promotion").delivery, "");
            let answer = json!({"outcome": "not_promoted", "reason": "no_active_run"});
            assert_eq!(
                promote(&f, "parked-promotion", "parked-request").await,
                answer
            );
            assert_eq!(status(&f, "parked-promotion").await, pending);
            assert_eq!(user_rows_saying(&f, "Parked words"), 0);
            std::fs::remove_file(marker).unwrap();
            f.observe(&reference()).await;
            f.observe(&reference()).await;
            let delivered = status(&f, "parked-promotion").await;
            assert_eq!(delivered["delivered"]["as"], "turn", "{delivered}");
            assert_eq!(delivered["delivered"]["ref"], delivered["run_id"]);
            assert_eq!(
                promote(&f, "parked-promotion", "parked-request").await,
                answer
            );
            assert_eq!(
                promote(&f, "parked-promotion", "fresh-request").await,
                json!({"outcome": "delivered"})
            );
            f.host.answer(&f.host.only(), "Queued turn ended");
            f.observe(&reference()).await;
            f.restart();
            assert_eq!(
                promote(&f, "parked-promotion", "parked-request").await,
                answer
            );
            let reused = f
                .call(
                    &owner(),
                    "session.promote",
                    json!({"send_id": "other", "request_id": "parked-request"}),
                )
                .await
                .unwrap_err();
            assert_eq!(reused.code, "request_id_reuse");
            assert_eq!(reused.detail, Some(json!({"field": "send_id"})));
            assert_eq!(user_rows_saying(&f, "Parked words"), 1);
        });
}

/// A promoted send whose run ends before the steer reaches the host goes back to the
/// queue and starts the next turn, delivered `as: "turn"`: never dropped, never sent
/// twice. The stand-in stages steers for the model request here, as Pi does.
#[tokio::test]
async fn a_promoted_send_whose_run_ends_first_starts_the_next_turn() {
    let f = fixture();
    running(&f).await;
    queued(&f, "queued", "Late words", json!({})).await;
    assert_eq!(
        promote(&f, "queued", "promote-1").await,
        json!({"outcome": "promoted"})
    );
    assert_eq!(stored_send(&f, "queued").delivery, "steer");
    assert_eq!(user_rows_saying(&f, "Late words"), 0);
    // The turn ends before any model request carried the staged steer.
    f.host.answer(&f.host.only(), "done");
    f.observe(&reference()).await;
    f.observe(&reference()).await;
    let started = status(&f, "queued").await;
    assert_eq!(started["delivered"]["as"], "turn", "{started}");
    assert_eq!(user_rows_saying(&f, "Late words"), 1);
    // The first answer stands.
    assert_eq!(
        promote(&f, "queued", "promote-1").await,
        json!({"outcome": "promoted"})
    );
}

/// The request is checked before anything is read; a caller without a steer grant is
/// refused `scope_owner_mismatch`; a harness without `send_promote` refuses
/// `unsupported`.
#[tokio::test]
async fn promote_refuses_bad_requests_strangers_and_undeclared_harnesses() {
    let f = fixture();
    running(&f).await;
    queued(&f, "queued", "Guarded words", json!({})).await;
    for (params, field) in [
        (json!({"send_id": "queued"}), "request_id"),
        (json!({"request_id": "r"}), "send_id"),
        (
            json!({"send_id": "queued", "request_id": "r", "session": "s2"}),
            "session",
        ),
        (json!({"send_id": "queued", "request_id": ""}), "request_id"),
    ] {
        let refused = f
            .call(&owner(), "session.promote", params.clone())
            .await
            .unwrap_err();
        assert_eq!(refused.code, "invalid_params", "{params}");
        assert_eq!(refused.detail, Some(json!({"field": field})), "{params}");
    }
    let stranger = f
        .call(
            &binding_as("stranger"),
            "session.promote",
            json!({"send_id": "queued", "request_id": "r"}),
        )
        .await
        .unwrap_err();
    assert_eq!(stranger.code, "scope_owner_mismatch", "{stranger:?}");
    let mut elsewhere = owner();
    elsewhere.identity = subc_protocol::BindIdentity::new("opencode", "s1");
    let unsupported = f
        .call(
            &elsewhere,
            "session.promote",
            json!({"send_id": "queued", "request_id": "r"}),
        )
        .await
        .unwrap_err();
    assert_eq!(unsupported.code, "unsupported", "{unsupported:?}");
    assert_eq!(stored_send(&f, "queued").delivery, "");
    assert_eq!(user_rows_saying(&f, "Guarded words"), 0);
}

const SAMPLES: &str = concat!(
    concat!(env!("CARGO_MANIFEST_DIR"), "/../thalamus-harness-module"),
    "/test-vectors/send-promote-v1"
);

/// `method` with `params` dispatched as `binding`, as the sample records it: the request,
/// and the reply body or the refusal's `{code, message, detail}`.
async fn sample(
    f: &Fixture,
    binding: &crate::runner::Binding,
    method: &str,
    params: Value,
) -> Value {
    let body = json!({"method": method, "params": params}).to_string();
    match f.runner.dispatch(binding, body.as_bytes()).await {
        Ok(text) => {
            json!({"request": params, "reply": serde_json::from_str::<Value>(&text).unwrap()})
        }
        Err(refusal) => json!({"request": params, "refusal": refusal}),
    }
}

/// Check `samples` against the published set, byte for byte, with its `SHA256SUMS`. With
/// `THALAMUS_RECORD_DIR` set (relative to the repository root) they are written there
/// instead, with the published README and the sums: only to publish a new set, never to
/// change this one, which the client apps pin.
fn pin_samples(samples: &[(&str, String)]) {
    use sha2::{Digest, Sha256};
    let published = std::path::Path::new(SAMPLES);
    let record_dir = std::env::var_os("THALAMUS_RECORD_DIR").map(|dir| {
        std::path::Path::new(concat!(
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
    for (name, text) in samples {
        match &record_dir {
            Some(dir) => std::fs::write(dir.join(name), text).unwrap(),
            None => assert_eq!(
                std::fs::read_to_string(published.join(name)).unwrap(),
                *text,
                "{name} differs from what the runner answers; publish a new sample version"
            ),
        }
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(text.as_bytes())));
    }
    let readme = std::fs::read(published.join("README.md")).unwrap();
    sums.push_str(&format!("{:x}  README.md\n", Sha256::digest(&readme)));
    match record_dir {
        Some(dir) => {
            std::fs::write(dir.join("README.md"), readme).unwrap();
            std::fs::write(dir.join("SHA256SUMS"), sums).unwrap();
        }
        None => assert_eq!(
            std::fs::read_to_string(published.join("SHA256SUMS")).unwrap(),
            sums
        ),
    }
}

/// The published `send-promote-v1` samples: `session.promote` request and reply bodies
/// for every outcome and refusal this runner gives, and each host's `role.describe`
/// declaring `send_promote`. Each reply decodes under the contract's own types, and each
/// accepted request passes its check.
#[tokio::test]
async fn send_promote_samples_are_pinned() {
    use cortexkit_role_llm_runner::{describe::check_describe, promote};
    let pretty = |value: &Value| serde_json::to_string_pretty(value).unwrap() + "\n";
    let mut samples: Vec<(&str, String)> = Vec::new();

    let f = fixture();
    f.host.delivered_steers.store(true, Ordering::SeqCst);
    running(&f).await;
    queued(&f, "queued-1", "Send this now", json!({})).await;
    let promoted = sample(
        &f,
        &owner(),
        "session.promote",
        json!({"send_id": "queued-1", "request_id": "promote-1"}),
    )
    .await;
    assert_eq!(promoted["reply"], json!({"outcome": "promoted"}));
    let repeated = sample(
        &f,
        &owner(),
        "session.promote",
        json!({"send_id": "queued-1", "request_id": "promote-1"}),
    )
    .await;
    assert_eq!(repeated["reply"], promoted["reply"]);
    // The published vector describes the same answer for an already selected send.
    // A newly queued legacy send is now promotable, so use a steer already handed
    // to the host without changing the published request or reply bytes.
    let mut selected = send("Legacy queued", "legacy-1");
    selected["delivery"] = json!("steer");
    f.call(&owner(), "session.send", selected).await.unwrap();
    let delivered = sample(
        &f,
        &owner(),
        "session.promote",
        json!({"send_id": "legacy-1", "request_id": "promote-2"}),
    )
    .await;
    assert_eq!(delivered["reply"], json!({"outcome": "delivered"}));
    let not_queued = sample(
        &f,
        &owner(),
        "session.promote",
        json!({"send_id": "never-sent", "request_id": "promote-3"}),
    )
    .await;
    assert_eq!(not_queued["reply"], json!({"outcome": "not_queued"}));
    let reused = sample(
        &f,
        &owner(),
        "session.promote",
        json!({"send_id": "legacy-1", "request_id": "promote-1"}),
    )
    .await;
    assert_eq!(reused["refusal"]["code"], "request_id_reuse");
    let invalid = sample(
        &f,
        &owner(),
        "session.promote",
        json!({"send_id": "queued-1", "request_id": "promote-4", "session": "s2"}),
    )
    .await;
    assert_eq!(invalid["refusal"]["code"], "invalid_params");
    let stranger = sample(
        &f,
        &binding_as("stranger"),
        "session.promote",
        json!({"send_id": "queued-1", "request_id": "promote-5"}),
    )
    .await;
    assert_eq!(stranger["refusal"]["code"], "scope_owner_mismatch");
    let mut elsewhere = owner();
    elsewhere.identity = subc_protocol::BindIdentity::new("opencode", "s1");
    let unsupported = sample(
        &f,
        &elsewhere,
        "session.promote",
        json!({"send_id": "queued-1", "request_id": "promote-6"}),
    )
    .await;
    assert_eq!(unsupported["refusal"]["code"], "unsupported");

    // No run active: the run's end is recorded while the host still works.
    let idle = fixture();
    let idle_run = running(&idle).await;
    queued(&idle, "queued-2", "Later words", json!({})).await;
    let mut run: RunRecord = idle
        .runner
        .store
        .read(&reference(), |tx| tx.run(idle_run.as_str().unwrap()))
        .unwrap()
        .unwrap();
    run.state = "completed".into();
    idle.runner
        .store
        .write(&reference(), |tx| tx.put_run_state(&run.run_id, &run))
        .unwrap();
    let no_active_run = sample(
        &idle,
        &owner(),
        "session.promote",
        json!({"send_id": "queued-2", "request_id": "promote-7"}),
    )
    .await;
    assert_eq!(
        no_active_run["reply"],
        json!({"outcome": "not_promoted", "reason": "no_active_run"})
    );

    for case in [
        &promoted,
        &repeated,
        &delivered,
        &not_queued,
        &no_active_run,
    ] {
        let request = case["request"].as_object().unwrap();
        assert!(promote::check_request(request).is_ok(), "{case}");
        let _: promote::PromoteReply = serde_json::from_value(case["reply"].clone()).unwrap();
    }
    samples.extend([
        ("01-promoted.json", pretty(&promoted)),
        ("02-repeated-request.json", pretty(&repeated)),
        ("03-delivered.json", pretty(&delivered)),
        ("04-not-queued.json", pretty(&not_queued)),
        ("05-not-promoted-no-active-run.json", pretty(&no_active_run)),
        ("06-refused-request-id-reuse.json", pretty(&reused)),
        ("07-refused-invalid-params.json", pretty(&invalid)),
        ("08-refused-scope-owner-mismatch.json", pretty(&stranger)),
        ("09-refused-unsupported.json", pretty(&unsupported)),
    ]);
    for (name, describe) in [
        (
            "10-role-describe-opencode2.json",
            crate::runner::describe_opencode2(),
        ),
        ("11-role-describe-pi.json", crate::runner::describe_pi()),
        (
            "12-role-describe-claude-code.json",
            crate::runner::describe_claude_code(),
        ),
    ] {
        let checked = check_describe(&describe).unwrap_or_else(|problems| panic!("{problems:?}"));
        assert!(checked.declares(cortexkit_role_llm_runner::capabilities::SEND_PROMOTE));
        let mut describe = describe;
        describe["implementation_version"] = json!("<v>");
        if std::env::var_os("THALAMUS_RECORD_DIR").is_some() {
            samples.push((name, pretty(&describe)));
            continue;
        }
        // A host's description grows as it declares more, so the published one is pinned
        // by what it promises: everything it lists, the runner still declares, in order.
        let published = std::fs::read_to_string(std::path::Path::new(SAMPLES).join(name)).unwrap();
        let sample: Value = serde_json::from_str(&published).unwrap();
        let in_order = |listed: &Value, served: &Value| {
            let mut served = served.as_array().unwrap().iter();
            listed
                .as_array()
                .unwrap()
                .iter()
                .all(|item| served.any(|now| now == item))
        };
        assert!(
            in_order(&sample["capabilities"], &describe["capabilities"]),
            "{name}: a published capability is no longer declared"
        );
        assert!(
            in_order(&sample["majors"][0]["ops"], &describe["majors"][0]["ops"]),
            "{name}: a published op is no longer served"
        );
        samples.push((name, published));
    }
    pin_samples(&samples);
}
