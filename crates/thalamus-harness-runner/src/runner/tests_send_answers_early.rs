//! Durable acceptance does not wait for host hand-over, but the next admission does.
use super::{fixture, owner, send, Fixture};
use crate::runner::{RunRecord, SendRecord};
use serde_json::{json, Value};
use std::time::Duration;
use thalamus_harness::contract::DeliveryId;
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
async fn sending_during_run_start_does_not_read_receipts_of_past_sends() {
    use crate::runner::{store::records::take_cost, Delivered, SendRecord};
    use thalamus_harness::test_support::take_ledger_receipt_reads;

    async fn count_work(history: usize) -> (u64, u64) {
        let f = fixture();
        let binding = owner();
        let reference = binding.session_ref().unwrap();
        *f.host.park_next_delivery.lock().unwrap() = true;
        let reply = f
            .runner
            .send(&binding, send("waiting for host evidence", "first"))
            .await
            .unwrap();
        handover_finished(&f).await;
        let run: RunRecord = f
            .runner
            .store
            .read(&reference, |tx| tx.run(reply["run_id"].as_str().unwrap()))
            .unwrap()
            .unwrap();
        assert_eq!(run.state, "pending");
        let first: SendRecord = f
            .runner
            .store
            .read(&reference, |tx| tx.send(&run.send_id))
            .unwrap()
            .unwrap();
        f.runner
            .store
            .write(&reference, |tx| {
                let mut older = first.clone();
                // These sends are closed, regardless of how far along the current run is.
                older.delivered = Some(Delivered::new("turn"));
                older.reconcile_deadline_ms = None;
                older.prompt = None;
                for n in 0..history {
                    older.send_id = format!("older-send-{n}");
                    older.delivery_id = format!("older-delivery-{n}");
                    older.run_id = format!("older-run-{n}");
                    tx.put_send(&older.send_id, &older)?;
                }
                Ok(())
            })
            .unwrap();

        take_ledger_receipt_reads();
        take_cost();
        f.runner
            .send(&binding, send("next prompt", "second"))
            .await
            .unwrap();
        (take_cost().decoded[0], take_ledger_receipt_reads())
    }

    let short = count_work(0).await;
    let long = count_work(64).await;
    assert_eq!(
        long, short,
        "(send rows decoded, receipt queries) grew with history"
    );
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
async fn observation_cannot_record_a_competing_handover_outcome() {
    use crate::runner::SendRecord;
    use thalamus_harness::{contract::DeliveryId, ledger::ReceiptState};

    let f = fixture();
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    let (entered, release) = pause_delivery(&f);
    let reply = f
        .runner
        .send(&binding, send("only the owner offers this", "first"))
        .await
        .unwrap();
    entered.await.unwrap();
    let send: SendRecord = f
        .runner
        .store
        .read(&reference, |tx| {
            let run: RunRecord = tx.run(reply["run_id"].as_str().unwrap())?.unwrap();
            tx.send(&run.send_id)
        })
        .unwrap()
        .unwrap();
    let id = DeliveryId(send.delivery_id);

    // The host has not accepted the owner's offer yet. Any offer made by the
    // observation would record a permanent refusal for that same delivery.
    *f.host.not_sent_error.lock().unwrap() = Some("attachment_unreadable".into());
    tokio::time::timeout(Duration::from_secs(5), f.observe(&reference))
        .await
        .expect("observation waited for an in-flight hand-over");
    let receipt_while_paused = f.runner.receipts.record(&id).unwrap();
    *f.host.not_sent_error.lock().unwrap() = None;
    release.send(()).unwrap();
    handover_finished(&f).await;

    assert!(
        receipt_while_paused.is_none(),
        "observation recorded a competing outcome: {:?}",
        receipt_while_paused.map(|receipt| receipt.state)
    );
    let receipt = f.runner.receipts.record(&id).unwrap().unwrap();
    assert!(matches!(receipt.state, ReceiptState::Landed { .. }));
    f.observe(&reference).await;
    let status = f
        .runner
        .send_status(&binding, &json!({"send_id": "first"}))
        .await
        .unwrap();
    assert_eq!(status["run_id"], reply["run_id"]);
    assert_eq!(status["delivered"]["as"], "turn");
    assert_eq!(prompts(&f, "only the owner offers this"), 1);
}

#[tokio::test]
async fn retract_before_ledger_accept_prevents_handoff() {
    let f = fixture();
    let binding = owner();
    let (entered, release) = pause_delivery(&f);
    let reply = f
        .runner
        .send(&binding, send("withdraw these words", "withdraw"))
        .await
        .unwrap();
    entered.await.unwrap();
    let retracted = f
        .runner
        .retract(&binding, &json!({"submission_id": reply["submission_id"]}))
        .await
        .unwrap();
    assert_eq!(retracted, json!("retracted"));
    release.send(()).unwrap();
    handover_finished(&f).await;
    assert_eq!(
        prompts(&f, "withdraw these words"),
        0,
        "a retracted prompt reached the host"
    );
}

#[tokio::test]
async fn ordered_idle_start_keeps_its_structured_request() {
    let f = fixture();
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    let mut request = send("produce the answer as a JSON value", "structured");
    request["delivery"] = json!(["idle_start"]);
    request["structured_output"] = json!({"mode":"final_text", "schema":{"type":"object"}});
    let reply = f.runner.send(&binding, request).await.unwrap();
    assert_eq!(reply["state"], "pending");
    handover_finished(&f).await;
    f.observe(&reference).await;
    let runs: Vec<RunRecord> = f
        .runner
        .store
        .read(&reference, |tx| tx.live_runs())
        .unwrap();
    assert_eq!(runs.len(), 1);
    assert!(
        runs[0].structured_request.is_some(),
        "the ordered run lost its admitted schema"
    );
}

#[tokio::test]
async fn an_invalid_send_leaves_the_session_parked_without_renewing_it() {
    let f = fixture();
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    f.call(&binding, "session.send", send("first", "first"))
        .await
        .unwrap();
    handover_finished(&f).await;
    f.host.answer(&f.host.only(), "done");
    f.observe(&reference).await;
    // Keep the retention window open but advance the clock beyond the last send
    // and reply, so an unintended renewal cannot pass by writing the same value.
    let mut parked = f.runner.session(&reference).unwrap().unwrap();
    parked.parked = true;
    parked.retention = Some(300);
    f.runner
        .store
        .write(&reference, |tx| tx.put_session(&parked, f.runner.now()))
        .unwrap();
    f.clock
        .fetch_add(10_000, std::sync::atomic::Ordering::SeqCst);
    let launches = f.host.launches.lock().unwrap().len();
    let observations = f
        .host
        .observations
        .load(std::sync::atomic::Ordering::SeqCst);

    let mut invalid = send("must not be sent", "invalid");
    invalid["unknown_send_member"] = json!(true);
    let error = f.call(&binding, "session.send", invalid).await.unwrap_err();
    assert_eq!(error.code, "invalid_params");
    assert_eq!(error.detail.unwrap()["field"], "unknown_send_member");
    let mut unknown_upload = send("must not be sent", "unknown-upload");
    unknown_upload["content"] = json!([{"type": "upload", "upload_id": "unknown"}]);
    let error = f
        .call(&binding, "session.send", unknown_upload)
        .await
        .unwrap_err();
    assert_eq!(error.code, "unknown_upload");
    let after = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(
        (after.parked, after.last_activity),
        (true, parked.last_activity),
        "a refused send unparked or renewed the session"
    );
    assert_eq!(f.host.launches.lock().unwrap().len(), launches);
    assert_eq!(
        f.host
            .observations
            .load(std::sync::atomic::Ordering::SeqCst),
        observations
    );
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

async fn idle_ordered_reply(f: &Fixture, binding: &crate::runner::Binding, delivery: Value) {
    let key = binding.session_ref().unwrap();
    let (entered, release) = pause_delivery(f);
    let mut request = send("ordered idle", "ordered-idle");
    request["delivery"] = delivery;
    let reply = tokio::time::timeout(
        Duration::from_secs(1),
        f.runner.send(binding, request.clone()),
    )
    .await
    .expect("idle ordered session.send reply waited for blocked Host::deliver")
    .unwrap();
    assert_eq!(reply["state"], "pending", "{reply}");
    assert!(
        reply.get("run_id").is_none(),
        "no run was recorded at acceptance: {reply}"
    );
    assert!(reply.get("delivered").is_none(), "{reply}");
    assert_eq!(prompts(f, "ordered idle"), 0);
    assert!(
        f.host.pause_next_delivery.lock().unwrap().is_some(),
        "Host::deliver was called before the reply"
    );
    let runs: Vec<RunRecord> = f.runner.store.read(&key, |tx| tx.live_runs()).unwrap();
    assert!(runs.is_empty(), "acceptance must not create an ordered run");
    entered.await.unwrap();
    let repeated = tokio::time::timeout(
        Duration::from_secs(1),
        f.runner.send(binding, request.clone()),
    )
    .await
    .expect("ordered replay waited behind its own hand-over")
    .unwrap();
    // Observation may have recorded a run by now, but has not handed over the prompt.
    assert_eq!(repeated["state"], "pending", "{repeated}");
    assert!(repeated["run_id"].is_string(), "{repeated}");
    assert!(repeated.get("delivered").is_none(), "{repeated}");
    request["prompt"] = json!("different words");
    assert_eq!(
        f.runner.send(binding, request).await.unwrap_err().code,
        "send_id_reuse"
    );
    release.send(()).unwrap();
    f.handover_finished(&key).await;
    f.observe(&key).await;
    let status = f
        .runner
        .send_status(binding, &json!({"send_id": "ordered-idle"}))
        .await
        .unwrap();
    assert!(status["run_id"].is_string(), "{status}");
    assert_eq!(status["state"], "active", "{status}");
    assert_eq!(prompts(f, "ordered idle"), 1);
}

#[tokio::test]
async fn idle_ordered_opencode2_answers_before_handover() {
    idle_ordered_reply(&fixture(), &owner(), json!(["idle_start"])).await;
}

#[tokio::test]
async fn idle_ordered_claude_code_answers_before_handover() {
    let f = crate::runner::stand_in::fixture_for(crate::runner::host::CLAUDE_CODE);
    let mut binding = owner();
    binding.identity = subc_protocol::BindIdentity::new(crate::runner::host::CLAUDE_CODE, "s1");
    idle_ordered_reply(&f, &binding, json!(["idle_start"])).await;
}

#[tokio::test]
async fn idle_ordered_pi_answers_before_handover() {
    let f = crate::runner::stand_in::fixture_for(crate::runner::host::PI);
    let mut binding = owner();
    binding.identity = subc_protocol::BindIdentity::new(crate::runner::host::PI, "s1");
    idle_ordered_reply(&f, &binding, json!(["idle_start"])).await;
}

#[tokio::test]
async fn idle_ordered_pi_legacy_queue_answers_before_handover() {
    let f = crate::runner::stand_in::fixture_for(crate::runner::host::PI);
    let mut binding = owner();
    binding.identity = subc_protocol::BindIdentity::new(crate::runner::host::PI, "s1");
    idle_ordered_reply(&f, &binding, json!("queue")).await;
}

#[tokio::test]
async fn pi_queue_refuses_dedupe_key_without_delivery_list_before_writing() {
    let f = crate::runner::stand_in::fixture_for(crate::runner::host::PI);
    let mut binding = owner();
    binding.identity = subc_protocol::BindIdentity::new(crate::runner::host::PI, "s1");
    let reference = binding.session_ref().unwrap();
    let cursor = f.runner.store.last_cursor(&reference).unwrap();
    for delivery in [None, Some(json!("queue"))] {
        let mut request = send("must not be queued", "list-only-member");
        request["dedupe_key"] = json!("replace-me");
        if let Some(delivery) = delivery {
            request["delivery"] = delivery;
        }
        let refusal = f.runner.send(&binding, request).await.unwrap_err();
        assert_eq!(refusal.code, "invalid_params", "{refusal:?}");
        assert_eq!(refusal.detail.unwrap()["field"], "dedupe_key");
        assert!(f.runner.session(&reference).unwrap().is_none());
        assert_eq!(f.runner.store.last_cursor(&reference).unwrap(), cursor);
        assert_eq!(prompts(&f, "must not be queued"), 0);
    }
}

#[tokio::test]
async fn idle_ordered_task_cut_before_handover_is_recovered_once() {
    let mut f = fixture();
    let mut request = send("ordered survives", "ordered-restart");
    request["delivery"] = json!(["idle_start"]);
    let reply = f.runner.send(&owner(), request.clone()).await.unwrap();
    assert_eq!(reply["state"], "pending");
    assert!(reply.get("run_id").is_none());
    assert_eq!(prompts(&f, "ordered survives"), 0);
    let repeated = f.runner.send(&owner(), request).await.unwrap();
    assert_eq!(repeated, reply);
    let old = std::sync::Arc::downgrade(&f.runner);
    f.restart();
    assert!(
        old.upgrade().is_none(),
        "the abandoned task retained the runner"
    );
    f.runner.recover().await.unwrap();
    f.observe(&owner().session_ref().unwrap()).await;
    f.observe(&owner().session_ref().unwrap()).await;
    let status = f
        .runner
        .send_status(&owner(), &json!({"send_id": "ordered-restart"}))
        .await
        .unwrap();
    assert!(status["run_id"].is_string(), "{status}");
    assert_eq!(status["delivered"]["as"], "turn", "{status}");
    assert_eq!(prompts(&f, "ordered survives"), 1);
}

#[tokio::test]
async fn a_recorded_pi_own_run_steer_builds_a_prompt_on_recovery_but_joins_stay_steers() {
    use crate::runner::SendRecord;
    use thalamus_harness::{contract::DeliveryClass, ledger::DeliveryRequest};
    let mut f = fixture();
    let key = owner().session_ref().unwrap();
    let mut first = send("idle steer", "idle-steer");
    first["delivery"] = json!("steer");
    let reply = f.runner.send(&owner(), first).await.unwrap();
    f.restart();
    let stored = |id: &str| -> SendRecord {
        let id = json!(["prefrontal-core", id]).to_string();
        f.runner
            .store
            .read(&key, |tx| tx.send(&id))
            .unwrap()
            .unwrap()
    };
    let request_on = |send: &SendRecord, joins: bool| -> DeliveryRequest {
        let session = f.runner.session(&key).unwrap().unwrap();
        // The stand-in stores real send/run rows; only the host's steer differs: with `joins`
        // it is built as for a host whose steer only joins a running turn, as Pi's does.
        let joins_only = &f.host.steer_joins_only_a_running_turn;
        joins_only.store(joins, std::sync::atomic::Ordering::SeqCst);
        let request = f
            .runner
            .delivery_request(&session, send, "stored words")
            .unwrap();
        joins_only.store(false, std::sync::atomic::Ordering::SeqCst);
        request
    };
    let request = |send: &SendRecord| request_on(send, true);
    let own = stored("idle-steer");
    let run: RunRecord = f
        .runner
        .store
        .read(&key, |tx| tx.run(&own.run_id))
        .unwrap()
        .unwrap();
    assert_eq!(run.send_id, own.send_id);
    assert_eq!(json!(run.run_id), reply["run_id"]);
    let recovered = request(&own);
    assert_eq!(
        recovered.class,
        DeliveryClass::Queue,
        "an idle Pi steer must start a prompt, not wait for a running turn"
    );
    assert!(own.model.is_some());
    assert_eq!(
        recovered.model, own.model,
        "the new run keeps its selected model"
    );
    // A host that starts a turn with a steer has to be told the model, too.
    let steered = request_on(&own, false);
    assert_eq!(steered.class, DeliveryClass::Steer);
    assert_eq!(steered.model, own.model);

    f.runner.recover().await.unwrap();
    f.observe(&key).await;
    let mut join = send("join", "join");
    join["delivery"] = json!("steer");
    f.runner.send(&owner(), join).await.unwrap();
    let joined = stored("join");
    assert_eq!(joined.run_id, own.run_id);
    for joins in [true, false] {
        assert_eq!(request_on(&joined, joins).class, DeliveryClass::Steer);
        assert!(request_on(&joined, joins).model.is_none());
    }

    let mut ordered = send("ordered steer", "ordered");
    ordered["delivery"] = json!(["steer", "idle_start"]);
    f.runner.send(&owner(), ordered).await.unwrap();
    let ordered = stored("ordered");
    assert!(ordered.ordered.is_some());
    assert_eq!(ordered.delivery, "steer");
    assert_eq!(request(&ordered).class, DeliveryClass::Steer);
}

/// A host that keeps a steer until its agent can take it asks where the steer's send stands:
/// it joins a run that goes on, it lost a run that ended, or it starts one itself.
#[tokio::test]
async fn a_kept_deliverys_place_follows_the_run_it_names() {
    use crate::runner::send::DeliveryPlace;
    let f = fixture();
    let key = owner().session_ref().unwrap();
    let place = |id: &str| {
        let id = json!(["prefrontal-core", id]).to_string();
        let send: SendRecord = f
            .runner
            .store
            .read(&key, |tx| tx.send(&id))
            .unwrap()
            .unwrap();
        f.runner
            .delivery_place(&key, &DeliveryId(send.delivery_id))
            .unwrap()
    };
    *f.host.hold_next_handoff.lock().unwrap() = true;
    f.runner
        .send(&owner(), send("start", "start"))
        .await
        .unwrap();
    handover_finished(&f).await;
    assert_eq!(place("start"), Some(DeliveryPlace::StartsRun));

    let mut join = send("join", "join");
    join["delivery"] = json!("steer");
    *f.host.hold_next_handoff.lock().unwrap() = true;
    f.runner.send(&owner(), join).await.unwrap();
    assert_eq!(place("join"), Some(DeliveryPlace::JoinsRun));
    assert_eq!(
        f.runner
            .delivery_place(&key, &DeliveryId("unknown".into()))
            .unwrap(),
        None
    );

    let run = f.runner.admitted_run(&key).unwrap().unwrap().run_id;
    f.runner
        .store
        .write(&key, |tx| {
            let mut run: RunRecord = tx.run(&run)?.unwrap();
            run.state = "completed".into();
            tx.put_run(&run.run_id, &run)
        })
        .unwrap();
    assert_eq!(place("join"), Some(DeliveryPlace::RunEnded));
}
