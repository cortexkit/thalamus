use super::{fixture, owner, send, Fixture, RunRecord, SendRecord};
use crate::runner::{delivery::Offer, service_tier::ServiceTier, stand_in::binding_as};
use cortexkit_role_llm_runner::head_selection::PlanModel;
use serde_json::{json, Value};
use std::sync::atomic::Ordering::SeqCst;
use thalamus_harness::contract::{DeliveryClass, DeliveryId};
use thalamus_harness::ledger::{not_forwarded_causes, NotForwarded, ReceiptState, Timestamp};

#[path = "tests_selected_turn/samples.rs"]
mod samples;

fn key(id: &str) -> String {
    json!(["prefrontal-core", id]).to_string()
}

fn reference() -> String {
    owner().session_ref().unwrap()
}

fn model(id: &str) -> Value {
    json!({"provider": "anthropic", "model": id, "variant": "high"})
}

fn plan(id: &str) -> Value {
    let mut plan = super::worker_plan();
    plan["model"] = model(id);
    plan
}

fn retry(id: &str, old: &str, selection: &str) -> Value {
    json!({"send_id": id, "prompt": "Try these words again", "delivery": "selected_turn",
           "replaces": {"send_id": old}, "model": model(selection), "client_message_id": "message"})
}

fn stored(f: &Fixture, id: &str) -> Option<SendRecord> {
    f.runner
        .store
        .read(&reference(), |tx| tx.send(&key(id)))
        .unwrap()
}

fn by_sender(f: &Fixture, sender: &str, id: &str) -> Option<SendRecord> {
    let id = json!([sender, id]).to_string();
    f.runner
        .store
        .read(&reference(), |tx| tx.send(&id))
        .unwrap()
}

async fn select(f: &Fixture, id: &str, generation: u64) {
    f.call(
        &owner(),
        "session.refresh",
        json!({"plan": plan(id), "policy": "immediately", "generation": generation}),
    )
    .await
    .unwrap();
}

async fn status(f: &Fixture, id: &str) -> Value {
    f.call(&owner(), "session.send_status", json!({"send_id": id}))
        .await
        .unwrap()
}

async fn rejected(f: &Fixture, request: Value, code: &str, detail: Option<Value>) {
    let refusal = f.call(&owner(), "session.send", request).await.unwrap_err();
    assert_eq!(refusal.code, code, "{refusal:?}");
    if let Some(detail) = detail {
        assert_eq!(refusal.detail, Some(detail));
    }
}

async fn predecessor(f: &Fixture) {
    let mut request = send("Try these words again", "old");
    request["plan"] = plan("old-model");
    f.host.refuse_deliveries.store(true, SeqCst);
    f.call(&owner(), "session.send", request).await.unwrap();
    f.handover_finished(&reference()).await;
    f.observe(&reference()).await;
    f.host.refuse_deliveries.store(false, SeqCst);
    assert_eq!(status(f, "old").await["state"], "not_delivered");
    select(f, "chosen", 2).await;
}

async fn busy(f: &Fixture) -> Value {
    let mut request = send("Keep this turn running", "busy");
    request["model"] = model("running-on-another-model");
    let reply = f.call(&owner(), "session.send", request).await.unwrap();
    f.handover_finished(&reference()).await;
    f.observe(&reference()).await;
    assert_eq!(status(f, "busy").await["state"], "active");
    reply
}

async fn waiting_for_host(f: &Fixture) -> SendRecord {
    predecessor(f).await;
    f.runner.set_selected_turn(true);
    *f.host.not_forwarded.lock().unwrap() = Some(NotForwarded {
        cause: not_forwarded_causes::HOLDER_FULL.into(),
        blocked_by: None,
    });
    f.call(&owner(), "session.send", retry("next", "old", "chosen"))
        .await
        .unwrap();
    f.handover_finished(&reference()).await;
    *f.host.not_forwarded.lock().unwrap() = None;
    let waiting = stored(f, "next").unwrap();
    assert!(waiting.host_wait.is_some());
    assert_eq!(waiting.requested_tier, Some(ServiceTier::Standard));
    assert_eq!(status(f, "next").await["state"], "pending");
    waiting
}

#[tokio::test]
async fn selected_turn_simultaneous_retries_keep_one_key_and_never_promote() {
    let f = fixture();
    predecessor(&f).await;
    let busy = busy(&f).await;
    f.runner.set_selected_turn(true);
    let description = f.call(&owner(), "role.describe", json!({})).await.unwrap();
    assert!(description["capabilities"]
        .as_array()
        .unwrap()
        .contains(&json!("selected_turn")));
    let request = retry("next", "old", "chosen");
    let binding = owner();
    let (a, b) = tokio::join!(
        f.call(&binding, "session.send", request.clone()),
        f.call(&binding, "session.send", request.clone()),
    );
    assert_eq!(a.unwrap(), b.unwrap());
    let mut explicit = request.clone();
    explicit["service_tier"] = json!("standard");
    assert_eq!(
        f.call(&binding, "session.send", explicit).await.unwrap(),
        status(&f, "next").await
    );
    assert_eq!(status(&f, "next").await["state"], "pending");
    let next = stored(&f, "next").unwrap();
    assert_eq!(next.delivery, "selected_turn");
    assert_eq!(next.model.as_ref().unwrap().model, "chosen");
    assert_ne!(busy["run_id"], next.run_id);
    let count = f.host.delivery_offers.load(SeqCst);
    let answer = f
        .call(
            &binding,
            "session.promote",
            json!({"send_id":"next", "request_id":"promote"}),
        )
        .await
        .unwrap();
    assert_eq!(
        answer,
        json!({"outcome":"not_promoted", "reason":"selected_turn"})
    );
    assert_eq!(f.host.delivery_offers.load(SeqCst), count);
    assert!(f
        .runner
        .store
        .read(&reference(), |tx| tx.run::<RunRecord>(&next.run_id))
        .unwrap()
        .is_none());

    f.host.answer(&f.host.only(), "finished");
    f.observe(&reference()).await;
    assert_eq!(f.host.delivery_offers.load(SeqCst), count + 1);
    let receipt = f
        .runner
        .receipts
        .record(&DeliveryId(next.delivery_id))
        .unwrap()
        .unwrap();
    assert_eq!(receipt.request.model, next.model);
    assert_eq!(receipt.request.class, DeliveryClass::Queue);
    assert_eq!(
        f.call(&binding, "session.send", request).await.unwrap(),
        status(&f, "next").await
    );
}

#[tokio::test]
async fn selected_turn_lost_acceptance_then_changed_choice_replays_and_never_hands_over() {
    let f = fixture();
    predecessor(&f).await;
    busy(&f).await;
    f.runner.set_selected_turn(true);
    let request = retry("next", "old", "chosen");
    let (recorded, reached) = tokio::sync::oneshot::channel();
    let runner = f.runner.clone();
    let body = json!({"method":"session.send", "params":request}).to_string();
    let mut acceptance = tokio::spawn(
        crate::runner::send::SEND_RECORDED_BARRIER
            .scope(std::cell::RefCell::new(Some(recorded)), async move {
                runner.dispatch(&owner(), body.as_bytes()).await
            }),
    );
    tokio::select! {
        result = reached => result.unwrap(),
        result = &mut acceptance => panic!("acceptance returned before its reply was lost: {result:?}"),
    }
    acceptance.abort();
    assert!(acceptance.await.unwrap_err().is_cancelled());

    select(&f, "more-recent", 3).await;
    assert_eq!(stored(&f, "next").unwrap().model.unwrap().model, "chosen");
    assert_eq!(
        f.call(&owner(), "session.send", request.clone())
            .await
            .unwrap()["state"],
        "pending"
    );
    let variants = [
        ("prompt", json!("different text")),
        ("model", model("more-recent")),
        ("client_message_id", json!("another message")),
        ("replaces", json!({"send_id":"unknown"})),
    ];
    for (field, value) in variants {
        let mut changed = request.clone();
        changed[field] = value;
        rejected(&f, changed, "send_id_reuse", Some(json!({"field":field}))).await;
    }
    let count = f.host.delivery_offers.load(SeqCst);
    f.host.answer(&f.host.only(), "finished");
    f.observe(&reference()).await;
    f.observe(&reference()).await;
    let ended = status(&f, "next").await;
    assert_eq!(ended["state"], "not_delivered");
    assert_eq!(ended["reason"], "selection_changed");
    assert_eq!(f.host.delivery_offers.load(SeqCst), count);
    assert_eq!(
        f.call(&owner(), "session.send", request).await.unwrap(),
        ended
    );
}

#[tokio::test]
async fn selected_turn_requires_a_proven_same_sender_predecessor_before_the_choice() {
    let f = fixture();
    predecessor(&f).await;
    f.runner.set_selected_turn(true);
    let old = stored(&f, "old").unwrap();
    f.runner
        .store
        .write(&reference(), |tx| {
            let mut old = old.clone();
            old.send_id = json!(["aft", "other-sender"]).to_string();
            old.sender = Some("aft".into());
            tx.put_send(&old.send_id, &old)
        })
        .unwrap();
    for old in ["missing", "other-sender", "next"] {
        rejected(
            &f,
            retry("next", old, "wrong-model"),
            "replaced_send_unproven",
            Some(json!({"send_id":old})),
        )
        .await;
        assert!(stored(&f, "next").is_none());
    }
    rejected(
        &f,
        retry("next", "old", "wrong-model"),
        "selection_changed",
        None,
    )
    .await;
    assert!(stored(&f, "next").is_none());
    // The failed run and absent delivered member are not what made this record proof.
    let mut ambiguous = old;
    ambiguous.not_delivered = None;
    ambiguous.delivered = None;
    f.runner
        .store
        .write(&reference(), |tx| {
            tx.put_send(&ambiguous.send_id, &ambiguous)
        })
        .unwrap();
    rejected(
        &f,
        retry("next", "old", "chosen"),
        "replaced_send_unproven",
        Some(json!({"send_id":"old"})),
    )
    .await;
    assert!(stored(&f, "next").is_none());
}

#[tokio::test]
async fn selected_turn_takes_a_legacy_queue_receipt_with_proof_but_no_mark() {
    let f = fixture();
    let mut request = send("Try these words again", "old");
    request["plan"] = plan("old-model");
    *f.host.not_sent_error.lock().unwrap() = Some("host_configuration_invalid".into());
    f.call(&owner(), "session.send", request).await.unwrap();
    f.handover_finished(&reference()).await;
    f.observe(&reference()).await;
    *f.host.not_sent_error.lock().unwrap() = None;
    let mut old = stored(&f, "old").unwrap();
    assert!(old.not_delivered.take().is_some());
    f.runner
        .store
        .write(&reference(), |tx| tx.put_send(&old.send_id, &old))
        .unwrap();
    select(&f, "chosen", 2).await;
    f.runner.set_selected_turn(true);
    let reply = f
        .call(&owner(), "session.send", retry("next", "old", "chosen"))
        .await
        .unwrap();
    assert_eq!(reply["state"], "pending");
}

#[tokio::test]
async fn selected_turn_refuses_missing_members_and_as_a_delivery_order_entry() {
    let f = fixture();
    f.runner.set_selected_turn(true);
    let request = retry("next", "old", "chosen");
    let mut nested_tier = request.clone();
    nested_tier["model"]["service_tier"] = json!("fast");
    rejected(
        &f,
        nested_tier,
        "invalid_params",
        Some(json!({"field":"model.service_tier"})),
    )
    .await;
    for field in ["send_id", "model", "replaces"] {
        let mut missing = request.clone();
        missing.as_object_mut().unwrap().remove(field);
        rejected(&f, missing, "invalid_params", Some(json!({"field":field}))).await;
    }
    for (field, value) in [
        ("replaces", json!("old")),
        ("plan", plan("chosen")),
        ("template", json!({"id":"custom"})),
    ] {
        let mut malformed = request.clone();
        malformed[field] = value;
        rejected(
            &f,
            malformed,
            "invalid_params",
            Some(json!({"field":field})),
        )
        .await;
    }
    let mut list = send("Invalid delivery", "next");
    list["delivery"] = json!(["idle_start", "selected_turn"]);
    rejected(
        &f,
        list,
        "invalid_params",
        Some(json!({"field":"delivery"})),
    )
    .await;
    assert!(stored(&f, "next").is_none());
}

#[tokio::test]
async fn selected_turn_reader_only_restart_keeps_the_retry_unsent_and_retractable() {
    let mut f = fixture();
    predecessor(&f).await;
    busy(&f).await;
    f.runner.set_selected_turn(true);
    let request = retry("next", "old", "chosen");
    let pending = f
        .call(&owner(), "session.send", request.clone())
        .await
        .unwrap();
    let submission = pending["submission_id"].clone();
    assert!(!submission.is_null());
    f.handover_finished(&reference()).await;
    let count = f.host.delivery_offers.load(SeqCst);
    f.restart();
    let description = f.call(&owner(), "role.describe", json!({})).await.unwrap();
    assert!(!description["capabilities"]
        .as_array()
        .unwrap()
        .contains(&json!("selected_turn")));
    f.host.answer(&f.host.only(), "finished");
    f.runner.recover().await.unwrap();
    f.observe(&reference()).await;
    assert_eq!(f.host.delivery_offers.load(SeqCst), count);
    assert_eq!(status(&f, "next").await["state"], "pending");
    assert_eq!(stored(&f, "next").unwrap().delivery, "selected_turn");
    rejected(
        &f,
        request,
        "delivery_unsupported",
        Some(json!({"delivery":"selected_turn"})),
    )
    .await;
    let answer = f
        .call(
            &owner(),
            "session.retract",
            json!({"submission_id":submission}),
        )
        .await
        .unwrap();
    assert_eq!(answer, "retracted");
    assert!(stored(&f, "next").unwrap().prompt.is_none());
}

#[tokio::test]
async fn selected_turn_writer_restart_preserves_mixed_queue_order() {
    let mut f = fixture();
    predecessor(&f).await;
    *f.host.not_sent_error.lock().unwrap() = Some("host_configuration_invalid".into());
    f.call(
        &owner(),
        "session.send",
        send("Second missed input", "other-old"),
    )
    .await
    .unwrap();
    f.handover_finished(&reference()).await;
    f.observe(&reference()).await;
    *f.host.not_sent_error.lock().unwrap() = None;
    assert_eq!(status(&f, "other-old").await["state"], "not_delivered");
    busy(&f).await;
    f.runner.set_selected_turn(true);
    let mut older = send("Older waiting input", "older");
    older["delivery"] = json!(["idle_start"]);
    f.call(&owner(), "session.send", older).await.unwrap();
    let first = retry("z-retry", "old", "chosen");
    f.call(&owner(), "session.send", first).await.unwrap();
    let mut second = retry("a-retry", "other-old", "chosen");
    second["prompt"] = json!("Second missed input");
    second["client_message_id"] = json!("other-retry");
    f.call(&owner(), "session.send", second).await.unwrap();
    f.handover_finished(&reference()).await;
    let first = stored(&f, "z-retry").unwrap();
    let second = stored(&f, "a-retry").unwrap();
    assert_eq!(first.accepted_at, second.accepted_at);
    assert!(first.send_id > second.send_id);
    let ledger = |f: &Fixture, send: &SendRecord| {
        f.runner
            .receipts
            .record(&DeliveryId(send.delivery_id.clone()))
            .unwrap()
    };
    assert!(ledger(&f, &first).is_none());
    assert!(ledger(&f, &second).is_none());
    let later = send("Later waiting input", "later");
    f.call(&owner(), "session.send", later).await.unwrap();
    f.handover_finished(&reference()).await;
    let count = f.host.delivery_offers.load(SeqCst);
    f.restart();
    f.runner.set_selected_turn(true);
    f.host.answer(&f.host.only(), "finished busy turn");
    f.runner.recover().await.unwrap();
    f.observe(&reference()).await;
    assert_eq!(f.host.delivery_offers.load(SeqCst), count + 1);
    assert_eq!(status(&f, "older").await["state"], "active");
    assert!(ledger(&f, &first).is_none());
    assert!(ledger(&f, &second).is_none());
    f.host.answer(&f.host.only(), "finished older turn");
    f.observe(&reference()).await;
    f.observe(&reference()).await;
    assert_eq!(f.host.delivery_offers.load(SeqCst), count + 2);
    let offered_first = ledger(&f, &first).expect("first accepted retry was offered first");
    assert_eq!(offered_first.request.text, "Try these words again");
    assert!(ledger(&f, &second).is_none());
    assert_eq!(status(&f, "z-retry").await["state"], "active");
    f.host.answer(&f.host.only(), "finished first retry");
    f.observe(&reference()).await;
    f.observe(&reference()).await;
    assert_eq!(f.host.delivery_offers.load(SeqCst), count + 3);
    let offered_second = ledger(&f, &second).expect("second accepted retry was offered next");
    assert_eq!(offered_second.request.text, "Second missed input");
    assert!(offered_first.accepted_at.0 < offered_second.accepted_at.0);
    assert_eq!(status(&f, "a-retry").await["state"], "active");
    assert_eq!(status(&f, "later").await["state"], "pending");
}

#[tokio::test]
async fn selected_turn_refuses_a_waiting_run_with_a_stale_requested_tier() {
    let f = fixture();
    let waiting = waiting_for_host(&f).await;
    let count = f.host.delivery_offers.load(SeqCst);
    f.runner
        .store
        .write(&reference(), |tx| {
            let mut run: RunRecord = tx.run(&waiting.run_id)?.unwrap();
            assert_eq!(run.requested_tier, ServiceTier::Standard);
            run.requested_tier = ServiceTier::Fast;
            tx.put_run(&run.run_id, &run)
        })
        .unwrap();

    f.observe(&reference()).await;
    let reply = status(&f, "next").await;
    assert_eq!(reply["state"], "not_delivered");
    assert_eq!(reply["reason"], "selection_changed");
    assert_eq!(f.host.delivery_offers.load(SeqCst), count);
}

#[tokio::test]
async fn selected_turn_rechecks_a_host_wait_after_successful_preflight() {
    let f = fixture();
    let waiting = waiting_for_host(&f).await;
    let count = f.host.delivery_offers.load(SeqCst);
    let reference = reference();
    let mut guard = Some(f.runner.lock(&reference).await);
    let session = f.runner.session(&reference).unwrap().unwrap();
    let request = f
        .runner
        .delivery_request(&session, &waiting, waiting.prompt.as_deref().unwrap())
        .unwrap();
    assert!(f
        .runner
        .run_start_preflight(&reference, &mut guard, &session, &waiting, false)
        .await
        .unwrap());

    // The ledger may already hold an accepted but unhanded request when a host becomes ready.
    let id = request.delivery_id.clone();
    let receipt = f
        .ledger
        .lock()
        .unwrap()
        .accept(request.clone(), Timestamp(f.runner.now()))
        .unwrap()
        .receipt;
    assert_eq!(receipt.state, ReceiptState::Accepted);
    // Keep the offer's preflight view and store a later choice before the final hand-over.
    drop(guard.take());
    guard = Some(f.runner.lock(&reference).await);
    let mut changed = f.runner.session(&reference).unwrap().unwrap();
    assert!(changed.head_selection.plan_accepted(
        Some(PlanModel::new("anthropic", "different")),
        f.runner.now(),
    ));
    f.runner
        .store
        .write(&reference, |tx| tx.put_session(&changed, f.runner.now()))
        .unwrap();
    let offered = f
        .runner
        .offer_delivery(
            &reference,
            &mut guard,
            &session,
            &waiting,
            request,
            Offer::Unhanded,
        )
        .await
        .unwrap();
    assert!(offered.is_none());
    assert_eq!(f.host.delivery_offers.load(SeqCst), count);
    let receipt = f.runner.receipts.record(&id).unwrap().unwrap();
    assert!(matches!(receipt.state, ReceiptState::NotSent { .. }));
    drop(guard.take());

    f.observe(&reference).await;
    let reply = status(&f, "next").await;
    assert_eq!(reply["state"], "not_delivered");
    assert_eq!(reply["reason"], "selection_changed");
    assert_eq!(f.host.delivery_offers.load(SeqCst), count);
}

#[tokio::test]
async fn selected_turn_accepts_fast_tier_for_a_named_idle_start_sender() {
    let f = fixture();
    f.runner.set_service_tier_for_test(true);
    let caller = binding_as("aft");
    let chosen = json!({"provider":"openai", "model":"chosen"});
    let mut plan = super::worker_plan();
    plan["senders"] = json!([{"module":"aft", "idle_start":true}]);
    plan["model"] = chosen.clone();
    plan["model"]["service_tier"] = json!("fast");
    f.call(
        &owner(),
        "session.send",
        json!({"send_id":"owner", "prompt":"First turn", "plan":plan}),
    )
    .await
    .unwrap();
    f.handover_finished(&reference()).await;
    f.host.answer(&f.host.only(), "finished first turn");
    f.observe(&reference()).await;
    let session = f.runner.session(&reference()).unwrap().unwrap();
    assert!(!session.owner.admits(&caller));
    let launches = f.host.launches.lock().unwrap().len();

    *f.host.not_sent_error.lock().unwrap() = Some("host_configuration_invalid".into());
    f.call(
        &caller,
        "session.send",
        json!({"send_id":"old", "prompt":"Retry these words", "delivery":["idle_start"]}),
    )
    .await
    .unwrap();
    f.handover_finished(&reference()).await;
    f.observe(&reference()).await;
    *f.host.not_sent_error.lock().unwrap() = None;
    assert!(by_sender(&f, "aft", "old").unwrap().not_delivered.is_some());

    f.runner.set_selected_turn(true);
    let mut request = retry("next", "missing", "chosen");
    request["model"] = chosen;
    request["service_tier"] = json!("fast");
    let refused = f
        .call(&caller, "session.send", request.clone())
        .await
        .unwrap_err();
    assert_eq!(refused.code, "replaced_send_unproven");
    assert!(by_sender(&f, "aft", "next").is_none());

    request["replaces"]["send_id"] = json!("old");
    let receipt = f.call(&caller, "session.send", request).await.unwrap();
    assert_eq!(receipt["state"], "pending");
    f.handover_finished(&reference()).await;
    f.observe(&reference()).await;
    let next = by_sender(&f, "aft", "next").unwrap();
    assert!(!next.first);
    assert_eq!(next.lineage, session.lineage);
    assert_eq!(next.delivery, "selected_turn");
    assert_eq!(next.requested_tier, Some(ServiceTier::Fast));
    assert_eq!(f.host.launches.lock().unwrap().len(), launches);
    let run: RunRecord = f
        .runner
        .store
        .read(&reference(), |tx| tx.run(&next.run_id))
        .unwrap()
        .unwrap();
    assert_eq!(run.send_id, next.send_id);
    assert_eq!(run.requested_tier, ServiceTier::Fast);
    assert_eq!(run.model.unwrap().model, "chosen");
    let delivery = f
        .runner
        .receipts
        .record(&DeliveryId(next.delivery_id))
        .unwrap()
        .unwrap();
    assert!(matches!(delivery.state, ReceiptState::Landed { .. }));
}
