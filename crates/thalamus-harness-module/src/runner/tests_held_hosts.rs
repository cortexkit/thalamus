//! Sessions on a host its holder keeps (`Host::holder_managed`): the host outlives a module
//! restart, so what the module would otherwise settle by itself (a restart's sweep of
//! deliveries in flight, the delivery reconcile deadline, and the idle backstop, which ends
//! a run whose idle host has stored nothing new for five minutes) waits for the host's own
//! evidence instead: a landing it reports, its turn's end, or its end as its
//! holder proves it (`runner::held_ends`).
use crate::runner::stand_in::{fixture, owner, Fixture};
use crate::runner::tests::*;
use crate::runner::*;
use cortexkit_role_llm_runner::errors;
use cortexkit_role_llm_runner::send::Delivered;
use serde_json::json;
use serde_json::Value;
use std::sync::Arc;
use subc_protocol::BindIdentity;
use thalamus_harness::contract::DeliveryId;
use thalamus_harness::ledger::{Receipt, ReceiptState};

#[path = "tests_held_hosts/admission.rs"]
mod admission;
#[path = "tests_held_hosts/host_unavailable.rs"]
mod host_unavailable;

/// A persisted legacy queue from a build that posted busy sends to the host's inbox.
/// New sends stay runner-held, but an existing handed receipt must still survive a
/// restart and settle from the host's evidence. Answers the old send's reply.
async fn queued_behind_a_turn(f: &Fixture) -> Value {
    f.call(&owner(), "session.send", send("first turn", "first"))
        .await
        .unwrap();
    let key = owner().session_ref().unwrap();
    f.handover_finished(&key).await;
    f.observe(&key).await;
    f.call(&owner(), "session.send", send("queued prompt", "queued"))
        .await
        .unwrap();
    let session = f.runner.session(&key).unwrap().unwrap();
    let id = json!(["prefrontal-core", "queued"]).to_string();
    let mut queued: SendRecord = f
        .runner
        .store
        .read(&key, |tx| tx.send(&id))
        .unwrap()
        .unwrap();
    let mut provisional: RunRecord = f
        .runner
        .store
        .read(&key, |tx| {
            Ok(tx
                .live_runs::<RunRecord>()?
                .into_iter()
                .find(|r| r.state == "active")
                .unwrap())
        })
        .unwrap();
    queued.delivery = "queue".into();
    queued.ordered = None;
    provisional.run_id = queued.run_id.clone();
    provisional.send_id = queued.send_id.clone();
    provisional.state = "pending".into();
    provisional.started_at = None;
    provisional.start_message = None;
    provisional.steers.clear();
    f.runner
        .store
        .write(&key, |tx| {
            tx.put_send(&queued.send_id, &queued)?;
            tx.put_run(&provisional.run_id, &provisional)
        })
        .unwrap();
    let request = f
        .runner
        .delivery_request(&session, &queued, "queued prompt")
        .unwrap();
    host::Host::deliver(&*f.host, &session.key, request)
        .await
        .unwrap();
    let queued = f
        .call(
            &owner(),
            "session.send_status",
            json!({"send_id": "queued"}),
        )
        .await
        .unwrap();
    assert_eq!(
        receipt(f, &queued["run_id"]).state,
        ReceiptState::HandedToHost
    );
    assert_eq!(
        f.host.session(|s| s.inbox.len()),
        1,
        "the prompt wasn't queued"
    );
    assert_eq!(run_state(f, &queued["run_id"]), "pending");
    queued
}

/// The stand-in fixture, its host one a holder keeps.
fn held_fixture() -> Fixture {
    let f = fixture();
    f.host.held.store(true, std::sync::atomic::Ordering::SeqCst);
    f
}

#[tokio::test]
async fn a_held_host_finishing_after_restart_releases_its_old_routing_admission() {
    held_host_routing_finish_across_restart(false).await;
}

#[tokio::test]
async fn a_held_host_finishing_while_the_module_is_down_releases_its_old_routing_admission() {
    held_host_routing_finish_across_restart(true).await;
}

async fn held_host_routing_finish_across_restart(ended_while_down: bool) {
    use crate::routing::{tests::Fake, Admission, Relay};
    use std::time::Duration;
    use tokio::time::Instant;

    let mut f = held_fixture();
    let binding = owner();
    let session = binding.session_ref().unwrap();
    let fake = Fake::new();
    let relay = Relay::open(fake.clone(), f.store.clone(), None).unwrap();
    f.runner.set_routing(relay.clone());
    let sent = f
        .call(
            &binding,
            "session.send",
            json!({"prompt":"long turn","send_id":"first",
        "model":{"provider":"anthropic","model":"opus"}}),
        )
        .await
        .unwrap();
    let run = &sent["run_id"];
    f.handover_finished(&session).await;
    f.observe(&session).await;
    assert_eq!(run_state(&f, run), "active");
    let admission = f
        .runner
        .admit_account(&session, "anthropic", "opus", None, Some("step-1"), false)
        .await;
    assert!(matches!(admission, Admission::Chosen(_)), "{admission:?}");
    relay.drain(Instant::now() + Duration::from_secs(3)).await;
    assert_eq!(relay.snapshot()["observations"]["held"], 0);
    let observations = fake.observations(1).await;
    let start = &observations[0];
    assert_eq!(start["kind"], "admission_started");
    assert_eq!(&start["run_id"], run);
    let id = start["admission_id"].as_str().unwrap();
    drop(relay);

    let native = f.host.only();
    // Keep the already-held native handle rather than allocating a fresh one.
    *f.host.refuse.lock().unwrap() = Some(json!({"error":"resume_unsupported"}));
    if ended_while_down {
        f.host.answer(&native, "answer while the module is down");
    }
    f.restart();
    let next = Fake::new();
    let relay = Relay::open(next.clone(), f.store.clone(), None).unwrap();
    f.runner.set_routing(relay.clone());
    f.runner.recover().await.unwrap();
    assert_eq!(f.host.only(), native);
    if !ended_while_down {
        assert_eq!(run_state(&f, run), "active");
        f.host.answer(&native, "answer after restart");
    }
    f.observe(&session).await;
    assert_eq!(run_state(&f, run), "completed");
    relay.drain(Instant::now() + Duration::from_secs(3)).await;
    let calls = next.calls.lock().unwrap();
    assert_eq!(
        calls.as_slice(),
        [(
            "router".to_owned(),
            "route.account_observe".to_owned(),
            json!({"kind":"run_finished","run_id":run,"admission_id":id,
            "event_id":format!("{id}:end:run_finished")})
        )]
    );
}

#[tokio::test]
async fn quiet_handed_receipts_do_not_open_writers_even_with_more_history() {
    let f = held_fixture();
    let sent = queued_behind_a_turn(&f).await;
    let reference = owner().session_ref().unwrap();
    f.observe(&reference).await;
    let count = || f.runner.store.write_transactions();
    let before = count();
    f.runner.observe(&reference).await;
    let short = count() - before;

    let mut older = send_record(&f, "queued");
    older.delivered = Some(Delivered::new("turn"));
    older.reconcile_deadline_ms = None;
    older.prompt = None;
    f.runner
        .store
        .write(&reference, |tx| {
            for n in 0..64 {
                older.send_id = format!("older-send-{n}");
                older.delivery_id = format!("older-delivery-{n}");
                tx.put_send(&older.send_id, &older)?;
            }
            Ok(())
        })
        .unwrap();
    let before = count();
    f.runner.observe(&reference).await;
    let long = count() - before;
    assert_eq!(
        receipt(&f, &sent["run_id"]).state,
        ReceiptState::HandedToHost
    );
    assert_eq!(
        (short, long),
        (0, 0),
        "unchanged in-flight ownership opened writers"
    );

    // A reply ingested without a run still needs repair even when the input's
    // receipt already has a binding and its host row has not landed yet.
    let run = sent["run_id"].as_str().unwrap();
    let mid = receipt(&f, &sent["run_id"])
        .host_metadata
        .unwrap()
        .message_id
        .0;
    let lineage = f.runner.session(&reference).unwrap().unwrap().lineage;
    f.runner
        .store
        .write(&reference, |tx| {
            tx.append_entries(
                &lineage,
                &[crate::runner::store::entries::EntryInput {
                    mid: "unowned-reply",
                    raw: r#"{"id":"unowned-reply","type":"assistant","content":[]}"#,
                    written_at: f.runner.now(),
                    role: "assistant",
                    parent_mid: Some(&mid),
                    origin: "runner",
                    host_semantic_digest: "",
                    entry_digest: "",
                    run_id: None,
                    delivered_as: None,
                    anchor_mid: None,
                    tag_rendered: false,
                }],
                Default::default(),
            )?;
            Ok(())
        })
        .unwrap();
    crate::runner::store::entries::take_visits();
    f.runner.observe(&reference).await;
    assert_eq!(
        crate::runner::store::entries::take_visits().projection_writes,
        1
    );
    let reply = f
        .runner
        .store
        .read(&reference, |tx| tx.entry_by_mid(&lineage, "unowned-reply"))
        .unwrap()
        .unwrap();
    assert_eq!(reply.run_id.as_deref(), Some(run));
    let before = count();
    f.runner.observe(&reference).await;
    assert_eq!(count(), before);
}

#[tokio::test]
async fn an_interrupt_recorded_before_a_restart_still_stops_its_run() {
    interrupt_recorded_before_restart(false).await;
}

#[tokio::test]
async fn an_interrupt_recorded_before_a_restart_does_not_abort_after_its_run_ended() {
    interrupt_recorded_before_restart(true).await;
}

/// Interrupt admission has already started the stop before the successor is handed
/// over. Neither a wait inside the stop nor the gap after it makes the send retractable.
#[tokio::test]
async fn an_interrupt_cannot_be_retracted_while_its_stop_or_handoff_waits() {
    let f = held_fixture();
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    let first = f
        .call(&binding, "session.send", send("long turn", "first"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    assert_eq!(run_state(&f, &first["run_id"]), "active");

    let (stopping, stopped) = tokio::sync::oneshot::channel();
    let (tool_settled, let_stop) = tokio::sync::oneshot::channel();
    *f.host.pause_next_interrupt.lock().unwrap() = Some((stopping, let_stop));
    let (offering, offered) = tokio::sync::oneshot::channel();
    let (give_prompt, let_offer) = tokio::sync::oneshot::channel();
    *f.host.pause_next_delivery.lock().unwrap() = Some((offering, let_offer));
    let task = tokio::spawn({
        let runner = f.runner.clone();
        let binding = binding.clone();
        async move {
            let mut interrupt = send("take over", "interrupt");
            interrupt["delivery"] = json!("interrupt");
            runner.send(&binding, interrupt).await
        }
    });
    let wait = |entered| tokio::time::timeout(std::time::Duration::from_secs(5), entered);
    wait(stopped).await.unwrap().unwrap();
    let pending = f
        .call(
            &binding,
            "session.send_status",
            json!({"send_id":"interrupt"}),
        )
        .await
        .unwrap();
    assert_eq!(pending["state"], "pending", "{pending}");
    let retract = json!({"submission_id": pending["submission_id"]});
    assert_eq!(
        f.call(&binding, "session.retract", retract.clone())
            .await
            .unwrap(),
        "already_started"
    );
    assert_eq!(f.host.session(|session| session.interrupts), 0);
    tool_settled.send(()).unwrap();
    wait(offered).await.unwrap().unwrap();
    assert_eq!(f.host.session(|session| session.interrupts), 1);
    assert!(send_record(&f, "interrupt").interrupt_target.is_none());
    assert_eq!(
        f.call(&binding, "session.retract", retract).await.unwrap(),
        "already_started"
    );
    give_prompt.send(()).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    f.observe(&reference).await;
    assert_eq!(run_state(&f, &first["run_id"]), "cancelled");
    assert_eq!(run_state(&f, &pending["run_id"]), "active");
    assert_eq!(f.host.session(|session| session.interrupts), 1);
}

/// The session can change while its host is asked to stop the turn, and the host's answer then
/// counts for nothing. The send is recorded by then: its sender isn't refused, and the host is
/// asked again at once, not at the runner's next pass over its chats.
#[tokio::test]
async fn an_interrupt_goes_on_although_the_session_changed_while_the_turn_was_stopped() {
    let f = held_fixture();
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    let first = f
        .call(&binding, "session.send", send("long turn", "first"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let (stopping, stopped) = tokio::sync::oneshot::channel();
    let (go_on, let_stop) = tokio::sync::oneshot::channel();
    *f.host.pause_next_interrupt.lock().unwrap() = Some((stopping, let_stop));
    let task = tokio::spawn({
        let (runner, binding) = (f.runner.clone(), binding.clone());
        async move {
            let mut interrupt = send("take over", "interrupt");
            interrupt["delivery"] = json!("interrupt");
            runner.send(&binding, interrupt).await
        }
    });
    let wait = std::time::Duration::from_secs(5);
    tokio::time::timeout(wait, stopped).await.unwrap().unwrap();
    f.runner.throw_away_looks(1);
    go_on.send(()).unwrap();
    let sent = tokio::time::timeout(wait, task).await.unwrap().unwrap();
    let sent = sent.expect("a recorded send is answered, not refused");
    assert_eq!(f.runner.throw_away_looks(0), 0);
    assert!(send_record(&f, "interrupt").interrupt_target.is_none());
    assert_eq!(f.host.session(|session| session.interrupts), 1);
    f.observe(&reference).await;
    assert_eq!(run_state(&f, &first["run_id"]), "cancelled");
    assert_eq!(run_state(&f, &sent["run_id"]), "active");
}

async fn interrupt_recorded_before_restart(target_ends: bool) {
    let mut f = held_fixture();
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    let first = f
        .call(&binding, "session.send", send("long turn", "first"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    assert_eq!(run_state(&f, &first["run_id"]), "active");

    // Pause after the durable send transaction, before any call to the host.
    let (started, entered) = tokio::sync::oneshot::channel();
    let runner = f.runner.clone();
    let task = tokio::spawn(crate::runner::send::SEND_RECORDED_BARRIER.scope(
        std::cell::RefCell::new(Some(started)),
        async move {
            let mut interrupt = send("take over", "interrupt");
            interrupt["delivery"] = json!("interrupt");
            runner.send(&binding, interrupt).await
        },
    ));
    tokio::time::timeout(std::time::Duration::from_secs(2), entered)
        .await
        .unwrap()
        .unwrap();
    let recorded = send_record(&f, "interrupt");
    assert_eq!(run_state(&f, &json!(recorded.run_id)), "pending");
    assert!(f.host.session(|session| session.busy));
    assert_eq!(f.host.session(|session| session.interrupts), 0);
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());

    if target_ends {
        f.host
            .answer(&f.host.only(), "the old turn finished on its own");
    }

    let original = f.host.only();
    // The stand-in's generic launch would allocate a fresh idle handle. Leave
    // the existing handle attached, as it is when the server survives a runner restart.
    *f.host.refuse.lock().unwrap() = Some(json!({"error":"resume_unsupported"}));
    f.restart();
    f.runner.recover().await.unwrap();
    f.observe(&reference).await;
    assert_eq!(f.host.only(), original);
    assert_eq!(
        f.host.session(|session| session.interrupts),
        u32::from(!target_ends),
        "an interrupt must stop only its still-running original turn"
    );
}

/// Where the module stops between an interrupting send and the run it starts.
#[derive(Clone, Copy, Debug)]
enum Cut {
    /// The send is recorded, and the host hasn't been told to stop.
    BeforeTheStop,
    /// The host stopped its turn, and doesn't have the message yet.
    BeforeTheHandOver,
}

/// An interrupting send survives a restart on either side of its stop. The old run ends
/// `cancelled` once, and the message is given to the host once and starts one run.
#[tokio::test]
async fn an_interrupting_message_starts_one_run_across_a_restart() {
    for cut in [Cut::BeforeTheStop, Cut::BeforeTheHandOver] {
        let mut f = held_fixture();
        let binding = owner();
        let reference = binding.session_ref().unwrap();
        let first = f
            .call(&binding, "session.send", send("long turn", "first"))
            .await
            .unwrap();
        f.handover_finished(&reference).await;
        f.observe(&reference).await;
        assert_eq!(run_state(&f, &first["run_id"]), "active");

        let (reached, at_cut) = tokio::sync::oneshot::channel();
        let (_resume, resumed) = tokio::sync::oneshot::channel();
        let recorded = match cut {
            Cut::BeforeTheStop => Some(reached),
            Cut::BeforeTheHandOver => {
                *f.host.pause_next_delivery.lock().unwrap() = Some((reached, resumed));
                None
            }
        };
        let runner = f.runner.clone();
        let task = tokio::spawn(crate::runner::send::SEND_RECORDED_BARRIER.scope(
            std::cell::RefCell::new(recorded),
            async move {
                let mut interrupt = send("take over", "interrupt");
                interrupt["delivery"] = json!("interrupt");
                runner.send(&binding, interrupt).await
            },
        ));
        tokio::time::timeout(std::time::Duration::from_secs(5), at_cut)
            .await
            .unwrap()
            .unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(given_to_host(&f, "take over"), 0, "{cut:?}");

        for _ in 0..2 {
            // The host keeps its session, so the module must not launch a new one.
            *f.host.refuse.lock().unwrap() = Some(json!({"error":"resume_unsupported"}));
            f.restart();
            f.runner.recover().await.unwrap();
            f.observe(&reference).await;
            f.observe(&reference).await;
        }
        let next = json!(send_record(&f, "interrupt").run_id);
        assert_eq!(run_state(&f, &first["run_id"]), "cancelled", "{cut:?}");
        assert_eq!(run_state(&f, &next), "active", "{cut:?}");
        assert_eq!(given_to_host(&f, "take over"), 1, "{cut:?}");
        assert_eq!(f.host.session(|session| session.interrupts), 1, "{cut:?}");
        let events = f.runner.store.events_after(&reference, None, 200).unwrap();
        let told = |kind: &str, run: &Value| {
            let of_run = |event: &Value| event["event"] == kind && &event["run_id"] == run;
            events.iter().filter(|(_, event)| of_run(event)).count()
        };
        assert_eq!(told("run_ended", &first["run_id"]), 1, "{cut:?}");
        assert_eq!(told("run_started", &next), 1, "{cut:?}");
    }
}

#[test]
fn recovery_reads_do_not_inline_the_send_future_into_every_dispatch() {
    let f = held_fixture();
    let binding = owner();
    let params = json!({});
    let recovery = f.runner.stored_during_recovery(
        &binding,
        "session.head",
        &params,
        tokio::time::Instant::now(),
    );
    let dispatch = f
        .runner
        .dispatch(&binding, br#"{"method":"session.head","params":{}}"#);
    // These futures were about 30 KiB each when recovery embedded send by value.
    // A 16 KiB ceiling leaves space for the ordinary read arms without restoring
    // that cost at every nested request await on a default-size worker stack.
    for (name, bytes) in [
        ("recovery", std::mem::size_of_val(&recovery)),
        ("dispatch", std::mem::size_of_val(&dispatch)),
    ] {
        assert!(bytes < 16 * 1024, "{name} future is {bytes} bytes");
    }
}

#[tokio::test]
async fn a_recorded_send_replays_byte_for_byte_during_recovery_without_store_or_host_writes() {
    let f = held_fixture();
    let params = send("accepted before restart", "replay-while-unknown");
    f.call(&owner(), "session.send", params.clone())
        .await
        .unwrap();
    f.observe(&owner().session_ref().unwrap()).await;
    let wire = json!({"method":"session.send","params":params}).to_string();
    let expected = f.runner.dispatch(&owner(), wire.as_bytes()).await.unwrap();
    // Normal replay awakens a parked session; recovery must answer from storage alone.
    let reference = owner().session_ref().unwrap();
    let mut parked = f.runner.session(&reference).unwrap().unwrap();
    parked.parked = true;
    f.runner
        .store
        .write(&reference, |tx| tx.put_session(&parked, f.runner.now()))
        .unwrap();
    let files =
        || ["store.db", "store.db-wal"].map(|path| std::fs::read(f._dir.path().join(path)).ok());
    let before = files();
    let host_reads = || {
        (
            f.host
                .observations
                .load(std::sync::atomic::Ordering::SeqCst),
            f.host.point_reads.load(std::sync::atomic::Ordering::SeqCst),
            f.host
                .history_ids_listed
                .load(std::sync::atomic::Ordering::SeqCst),
        )
    };
    let reads = host_reads();
    *f.host.held_classification.lock().unwrap() = host::HeldClassification::Unknown;
    f.runner.expect_recovery();
    assert_eq!(
        f.runner.dispatch(&owner(), wire.as_bytes()).await.unwrap(),
        expected
    );
    let changed = f
        .call(
            &owner(),
            "session.send",
            send("different fields", "replay-while-unknown"),
        )
        .await
        .unwrap_err();
    assert_eq!(changed.code, "send_id_reuse");
    let new = f
        .call(&owner(), "session.send", send("not accepted", "a-new-key"))
        .await
        .unwrap_err();
    assert_eq!(new.code, "transient");
    assert_eq!(new.detail.unwrap()["reason"], "recovering");
    let stranger = crate::runner::stand_in::binding_as("a-stranger");
    assert!(f.runner.dispatch(&stranger, wire.as_bytes()).await.is_err());
    assert_eq!(host_reads(), reads, "stored replay performed host I/O");
    assert_eq!(
        files(),
        before,
        "stored replay or a definitive refusal changed SQLite bytes"
    );
}

/// A message that comes while the module still starts the chat's server waits for the server.
#[tokio::test]
async fn a_message_waits_for_a_server_that_is_being_started() {
    use crate::runner::held_ends::HeldHost;
    use std::time::Duration;
    for known in [false, true] {
        let f = held_fixture();
        if known {
            f.call(&owner(), "session.send", send("before", "first"))
                .await
                .unwrap();
            f.observe(&owner().session_ref().unwrap()).await;
        }
        let server = HeldHost::Opencode2;
        let classify = |now| *f.host.held_classification.lock().unwrap() = now;
        classify(host::HeldClassification::NotClassified);
        f.runner.host_starting(server.clone());
        let runner = f.runner.clone();
        let asked = tokio::spawn(async move {
            let body = json!({"method":"session.send","params":send("meanwhile", "second")});
            let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
            let body = body.to_string();
            runner
                .dispatch_with_deadline(&owner(), body.as_bytes(), deadline)
                .await
        });
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!asked.is_finished(), "known: {known}");
        classify(host::HeldClassification::Attached);
        f.runner.host_started(&server);
        let reply: Value = serde_json::from_str(&asked.await.unwrap().unwrap()).unwrap();
        assert_ne!(reply["state"], "refused", "known: {known}: {reply}");

        // A server that isn't being started is no reason to wait, and a caller's deadline holds.
        classify(host::HeldClassification::Unknown);
        for starts in [false, true] {
            if starts {
                f.runner.host_starting(server.clone());
            }
            let body = json!({"method":"session.send","params":send("later", "third")}).to_string();
            let deadline = tokio::time::Instant::now() + Duration::from_millis(300);
            let refused = f
                .runner
                .dispatch_with_deadline(&owner(), body.as_bytes(), deadline)
                .await
                .unwrap_err();
            assert_eq!(refused.detail.unwrap()["reason"], "recovering");
            assert_eq!(tokio::time::Instant::now() >= deadline, starts);
        }
    }
}

async fn display_gap_fixture(kind: &str, restart: bool) -> Vec<Value> {
    let mut f = held_fixture();
    f.call(&owner(), "session.send", send("live reply", "display-gap"))
        .await
        .unwrap();
    let reference = owner().session_ref().unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    if kind == "idle" {
        f.host.answer(&f.host.only(), "finished");
        f.observe(&reference).await;
    }
    let mid = if kind == "stored" {
        f.host
            .session(|session| session.rows[0]["id"].as_str().unwrap().to_owned())
    } else {
        "an-unstored-native-message".into()
    };
    f.runner.store.write(&reference,|tx| {
        tx.put_transport(&json!({"canonical_controls":{&mid:{"started":true,"finished":kind == "finished"}}}))?;
        tx.event(json!({"event":{"type":"message_started","mid":mid}})); Ok(())
    }).unwrap();
    let cursor =
        serde_json::to_value(f.runner.store.last_cursor(&reference).unwrap().unwrap()).unwrap();
    if restart {
        f.restart();
    }
    let mut subscription = f
        .runner
        .subscribe(&owner(), &json!({"from":cursor}))
        .await
        .unwrap();
    let frames = f.runner.poll_later(&mut subscription).await.unwrap();
    assert!(
        !f.runner
            .poll_later(&mut subscription)
            .await
            .unwrap()
            .iter()
            .any(|frame| frame["event"]["type"] == "display_gap"),
        "one subscription must not report the same loss twice"
    );
    let mut fresh = f
        .runner
        .subscribe(
            &owner(),
            &json!({"from":cortexkit_role_llm_runner::subscribe::SubscribeFrom::Start}),
        )
        .await
        .unwrap();
    assert!(
        !f.runner
            .poll_later(&mut fresh)
            .await
            .unwrap()
            .iter()
            .any(|frame| frame["event"]["type"] == "display_gap"),
        "a fresh subscription did not resume lost deltas"
    );
    frames
}

#[tokio::test]
async fn an_unstored_live_message_before_restart_marks_a_resumed_cursor_with_one_gap() {
    let frames = display_gap_fixture("live", true).await;
    assert_eq!(
        frames
            .iter()
            .filter(|frame| frame["event"]["type"] == "display_gap")
            .count(),
        1
    );
}

#[tokio::test]
async fn idle_finished_stored_and_same_instance_messages_never_report_a_restart_gap() {
    for kind in ["idle", "finished", "stored"] {
        assert!(
            !display_gap_fixture(kind, true)
                .await
                .iter()
                .any(|frame| frame["event"]["type"] == "display_gap"),
            "{kind}"
        );
    }
    assert!(!display_gap_fixture("live", false)
        .await
        .iter()
        .any(|frame| frame["event"]["type"] == "display_gap"));
}

async fn stopped_while_unknown() -> (Fixture, Value) {
    let f = held_fixture();
    let sent = f
        .call(
            &owner(),
            "session.send",
            send("an active native turn", "unknown-stop"),
        )
        .await
        .unwrap();
    let reference = owner().session_ref().unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    *f.host.held_classification.lock().unwrap() = host::HeldClassification::Unknown;
    f.runner.expect_recovery();
    f.call(
        &owner(),
        "run.cancel",
        json!({"run_id":sent["run_id"],"at":"now"}),
    )
    .await
    .unwrap();
    (f, sent)
}

#[tokio::test]
async fn the_watcher_drains_a_stop_even_after_its_run_and_send_are_terminal() {
    let (f, _) = stopped_while_unknown().await;
    let reference = owner().session_ref().unwrap();
    *f.runner.recovery.lock().unwrap() = Default::default();
    *f.host.held_classification.lock().unwrap() = host::HeldClassification::Attached;
    f.runner.sweep().await;
    assert!(f
        .runner
        .store
        .read(&reference, |tx| tx.deferred_interrupts())
        .unwrap()
        .is_empty());
    assert_eq!(f.host.session(|session| session.interrupts), 1);
}

#[tokio::test]
async fn unknown_stop_is_durable_immediate_and_interrupts_only_its_session_after_recovery() {
    let (mut f, sent) = stopped_while_unknown().await;
    let reference = owner().session_ref().unwrap();
    let stopped = f
        .call(&owner(), "run.result", json!({"run_id":sent["run_id"]}))
        .await
        .unwrap();
    assert_eq!(stopped["state"], "interrupted");
    assert_eq!(stopped["reason"], "host_unknown");
    assert_eq!(f.host.session(|session| session.interrupts), 0);
    assert!(f.host.session(|session| session.busy));
    f.host.sessions.lock().unwrap().insert(
        "zz-unrelated".into(),
        crate::runner::stand_in::StandInSession {
            busy: true,
            ..Default::default()
        },
    );
    assert_eq!(
        f.runner
            .store
            .read(&reference, |tx| tx.deferred_interrupts())
            .unwrap()
            .len(),
        1
    );
    let refused = f
        .call(&owner(), "session.send", send("must wait", "later"))
        .await
        .unwrap_err();
    assert_eq!(refused.detail.unwrap()["reason"], "recovering");
    f.restart();
    *f.host.held_classification.lock().unwrap() = host::HeldClassification::Attached;
    let mut guard = Some(f.runner.lock(&reference).await);
    f.runner
        .drain_deferred_interrupts(&reference, &mut guard)
        .await
        .unwrap();
    assert!(f
        .runner
        .store
        .read(&reference, |tx| tx.deferred_interrupts())
        .unwrap()
        .is_empty());
    assert_eq!(f.host.session(|session| session.interrupts), 1);
    let sessions = f.host.sessions.lock().unwrap();
    assert!(sessions["zz-unrelated"].busy);
    assert_eq!(sessions["zz-unrelated"].interrupts, 0);
}

#[tokio::test]
async fn a_pending_stop_invalidated_by_restore_or_lineage_never_interrupts_a_native_turn() {
    for invalidation in ["restore", "lineage"] {
        let (mut f, _) = stopped_while_unknown().await;
        let reference = owner().session_ref().unwrap();
        let mut intent = f
            .runner
            .store
            .read(&reference, |tx| tx.deferred_interrupts())
            .unwrap()
            .remove(0);
        if invalidation == "restore" {
            intent.restore_epoch = Some("a different restore epoch".into());
        } else {
            intent.lineage.push_str("-discarded");
        }
        f.runner
            .store
            .write(&reference, |tx| {
                tx.forget_deferred_interrupt(&intent.run_id)?;
                tx.keep_deferred_interrupt(&intent)
            })
            .unwrap();
        f.restart();
        *f.host.held_classification.lock().unwrap() = host::HeldClassification::Attached;
        let mut guard = Some(f.runner.lock(&reference).await);
        f.runner
            .drain_deferred_interrupts(&reference, &mut guard)
            .await
            .unwrap();
        assert!(f
            .runner
            .store
            .read(&reference, |tx| tx.deferred_interrupts())
            .unwrap()
            .is_empty());
        assert_eq!(
            f.host.session(|session| session.interrupts),
            0,
            "{invalidation}"
        );
    }
}

#[tokio::test]
async fn a_pending_stop_for_a_proven_gone_process_never_interrupts_its_replacement() {
    let (mut f, _) = stopped_while_unknown().await;
    let reference = owner().session_ref().unwrap();
    let mut intent = f
        .runner
        .store
        .read(&reference, |tx| tx.deferred_interrupts())
        .unwrap()
        .remove(0);
    intent.expected_host.start.push_str("-an-earlier-process");
    f.runner
        .store
        .write(&reference, |tx| {
            tx.forget_deferred_interrupt(&intent.run_id)?;
            tx.keep_deferred_interrupt(&intent)
        })
        .unwrap();
    f.restart();
    *f.host.held_classification.lock().unwrap() = host::HeldClassification::Attached;
    let mut guard = Some(f.runner.lock(&reference).await);
    f.runner
        .drain_deferred_interrupts(&reference, &mut guard)
        .await
        .unwrap();
    assert!(f
        .runner
        .store
        .read(&reference, |tx| tx.deferred_interrupts())
        .unwrap()
        .is_empty());
    assert_eq!(f.host.session(|session| session.interrupts), 0);
}

#[tokio::test]
async fn a_failed_unknown_stop_run_write_rolls_back_its_native_intent_too() {
    let f = held_fixture();
    let sent = f
        .call(&owner(), "session.send", send("active", "atomic-stop"))
        .await
        .unwrap();
    let reference = owner().session_ref().unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let connection = rusqlite::Connection::open(f._dir.path().join("store.db")).unwrap();
    connection.execute_batch("CREATE TRIGGER refuse_stop_insert BEFORE INSERT ON harness_runner_run BEGIN SELECT RAISE(ABORT,'fixture rejects run write'); END; CREATE TRIGGER refuse_stop_update BEFORE UPDATE ON harness_runner_run BEGIN SELECT RAISE(ABORT,'fixture rejects run write'); END;").unwrap();
    *f.host.held_classification.lock().unwrap() = host::HeldClassification::Unknown;
    f.runner.expect_recovery();
    assert!(f
        .call(
            &owner(),
            "run.cancel",
            json!({"run_id":sent["run_id"],"at":"now"})
        )
        .await
        .is_err());
    assert!(f
        .runner
        .store
        .read(&reference, |tx| tx.deferred_interrupts())
        .unwrap()
        .is_empty());
    let run: RunRecord = f
        .runner
        .store
        .read(&reference, |tx| tx.run(sent["run_id"].as_str().unwrap()))
        .unwrap()
        .unwrap();
    assert_eq!(run.state, "active");
    assert_eq!(f.host.session(|session| session.interrupts), 0);
}

#[tokio::test]
async fn placement_health_counts_active_and_pending_runs_before_reporting_idle() {
    let f = held_fixture();
    let health = crate::health::Health::default();
    health.runner(&f.runner);
    assert_eq!(health.report().2["placement_live_runs"], 0);
    queued_behind_a_turn(&f).await;
    assert_eq!(health.report().2["placement_live_runs"], 2);
}

#[tokio::test]
async fn restart_survival_is_declared_only_for_a_held_host_in_carried_containment() {
    let f = held_fixture();
    let binding = owner();
    let describe = || {
        f.runner
            .dispatch(&binding, br#"{"method":"role.describe","params":{}}"#)
    };
    let declared = |reply: String| {
        let reply: serde_json::Value = serde_json::from_str(&reply).unwrap();
        let value = reply.get("result").unwrap_or(&reply);
        let contract: cortexkit_role_llm_runner::describe::RoleDescribe =
            serde_json::from_value(value.clone()).unwrap();
        contract.declares(cortexkit_role_llm_runner::capabilities::RESTART_SURVIVAL)
    };
    assert!(!declared(describe().await.unwrap()));
    f.runner.set_carry_containment(true);
    assert!(declared(describe().await.unwrap()));
    f.host
        .held
        .store(false, std::sync::atomic::Ordering::SeqCst);
    assert!(!declared(describe().await.unwrap()));
}

#[tokio::test]
async fn held_recovery_serves_stored_metadata_and_refuses_mutations_without_writes() {
    let f = held_fixture();
    queued_behind_a_turn(&f).await;
    let reference = owner().session_ref().unwrap();
    let head = f.call(&owner(), "session.head", json!({})).await.unwrap();
    let receipt = f
        .call(&owner(), "send.status", json!({"send_id":"first"}))
        .await
        .unwrap();
    let snapshot = || {
        serde_json::json!({
            "session":f.runner.session(&reference).unwrap(),
            "runs":f.runner.store.read(&reference,|tx| tx.runs::<RunRecord>()).unwrap(),
        })
    };
    let before = snapshot();
    *f.host.held_classification.lock().unwrap() = host::HeldClassification::Unknown;
    f.runner.expect_recovery();
    let stored = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        f.call(&owner(), "session.head", json!({})),
    )
    .await
    .expect("a stored head waited for the unavailable host")
    .unwrap();
    assert_eq!(stored["host"], "unknown");
    let typed: cortexkit_role_llm_runner::read::HeadMeta =
        serde_json::from_value(stored.clone()).unwrap();
    assert_eq!(
        typed.host,
        Some(cortexkit_role_llm_runner::read::HostState::Unknown)
    );
    assert_eq!(serde_json::to_value(typed).unwrap(), stored);
    let empty = crate::runner::recovery_reads::LOCAL_BODIES
        .scope((), async {
            f.runner.unwritten_head("a-never-written-session")
        })
        .await;
    assert_eq!(
        empty.host,
        Some(cortexkit_role_llm_runner::read::HostState::Unknown)
    );
    for field in ["history_version", "incarnation", "last_run_state"] {
        assert_eq!(stored[field], head[field], "{field}");
    }
    assert_eq!(
        f.call(&owner(), "send.status", json!({"send_id":"first"}))
            .await
            .unwrap(),
        receipt
    );
    let tail = head["last_ordinal"].as_u64().unwrap_or(0) + 1;
    let page = f
        .call(&owner(), "session.read", json!({"from_ordinal":tail}))
        .await
        .unwrap();
    assert_eq!(page["history_version"], head["history_version"]);
    assert_eq!(page["messages"], json!([]));
    let refused = f
        .call(
            &owner(),
            "session.send",
            send("never handed", "recovering-send"),
        )
        .await
        .unwrap_err();
    assert_eq!(refused.code, errors::TRANSIENT);
    assert_eq!(refused.detail.unwrap()["reason"], "recovering");
    assert_eq!(snapshot(), before);
}

#[tokio::test]
async fn held_recovery_replays_a_forwarded_user_command_without_admitting_a_new_one() {
    let f = held_fixture();
    f.call(&owner(), "session.send", send("first turn", "first"))
        .await
        .unwrap();
    let reference = owner().session_ref().unwrap();
    let now = f.runner.now();
    let invocation: crate::runner::user_commands::Invocation = serde_json::from_value(json!({
        "invocation_id":"forwarded", "call_key":"call", "provider":"tool-provider",
        "first":null, "latest":null, "forwarded":true, "progress":[], "seen":[],
        "started_ms":now, "next_pull_ms":now, "terminal_ms":null
    }))
    .unwrap();
    f.runner
        .store
        .write(&reference, |tx| tx.put_user_command(&invocation))
        .unwrap();
    *f.host.held_classification.lock().unwrap() = host::HeldClassification::Unknown;
    f.runner.expect_recovery();

    let request = |id| json!({"command":"status", "input":"", "invocation_id":id});
    let retry = f
        .call(&owner(), "session.user_command", request("forwarded"))
        .await
        .unwrap();
    assert_eq!(retry["call_key"], "call");
    assert_eq!(retry["reply"]["state"], "outcome_unknown");
    let status = f
        .call(
            &owner(),
            "session.user_command_status",
            json!({"call_key":"call"}),
        )
        .await
        .unwrap();
    assert_eq!(status["state"], "outcome_unknown");
    assert_eq!(status["text"], retry["reply"]["text"]);
    let new = f
        .call(&owner(), "session.user_command", request("new"))
        .await
        .unwrap_err();
    assert_eq!(new.code, errors::TRANSIENT);
    assert_eq!(new.detail.unwrap()["reason"], "recovering");
}

/// The receipt of the owner's send that started run `run_id`.
fn receipt(f: &Fixture, run_id: &Value) -> Receipt {
    let key = owner().session_ref().unwrap();
    let sends: Vec<SendRecord> = f.runner.store.read(&key, |tx| tx.sends()).unwrap();
    let send = sends
        .iter()
        .find(|send| send.run_id == run_id.as_str().unwrap())
        .expect("the send's record");
    f.ledger
        .lock()
        .unwrap()
        .record(&DeliveryId(send.delivery_id.clone()))
        .unwrap()
        .expect("the send's receipt")
}

/// The run `run_id`'s status, as its owner reads it (`run.status` reads a pending run as
/// `active`).
async fn status(f: &Fixture, run_id: &Value) -> Value {
    f.call(&owner(), "run.status", json!({"run_id": run_id}))
        .await
        .unwrap()
}

/// The run `run_id`'s state as the runner records it.
fn run_state(f: &Fixture, run_id: &Value) -> String {
    let key = owner().session_ref().unwrap();
    let runs: Vec<RunRecord> = f.runner.store.read(&key, |tx| tx.runs()).unwrap();
    runs.into_iter()
        .find(|run| run.run_id == run_id.as_str().unwrap())
        .expect("the run's record")
        .state
}

/// How the owner's send that started run `run_id` was delivered, as its record says
/// (`None` while that isn't settled).
fn delivered(f: &Fixture, run_id: &Value) -> Option<String> {
    let key = owner().session_ref().unwrap();
    let sends: Vec<SendRecord> = f.runner.store.read(&key, |tx| tx.sends()).unwrap();
    sends
        .into_iter()
        .find(|send| send.run_id == run_id.as_str().unwrap())
        .expect("the send's record")
        .delivered
        .map(|delivered| delivered.r#as)
}

/// The host stores the prompt `text` of the delivery that started run `run_id`, under the
/// message id it was handed with, and its receipt lands with that host-history evidence,
/// as the stand-in stores and lands a delivery it takes at once.
fn host_lands(f: &Fixture, run_id: &Value, text: &str) {
    use thalamus_harness::{
        contract::LandedVia,
        ledger::{LandedEvidence, Timestamp},
    };
    let receipt = receipt(f, run_id);
    let message = receipt
        .host_metadata
        .as_ref()
        .expect("the delivery's message id")
        .message_id
        .clone();
    let now = f.clock.load(std::sync::atomic::Ordering::SeqCst);
    f.host
        .push(json!({"id": message.0, "type": "user", "time": {"created": now}, "text": text}));
    f.ledger
        .lock()
        .unwrap()
        .transition(
            &receipt.request.delivery_id,
            ReceiptState::Landed {
                via: LandedVia::Native,
                evidence: LandedEvidence::HostHistory {
                    message_id: message,
                },
            },
            Timestamp(now),
        )
        .unwrap();
}

/// A prompt handed to a held host before a restart, not yet landed, is left in flight by
/// the restart's sweep: the host outlived the restart and lands it itself, and the run
/// starts from that landing. The prompt is never handed over again.
#[tokio::test]
async fn a_delivery_in_flight_to_a_held_host_survives_the_restart_sweep_and_lands_from_the_host() {
    let mut f = held_fixture();
    let sent = queued_behind_a_turn(&f).await;

    // The module restarts: the new instance sweeps what the last one left in flight.
    f.restart();
    crate::wire::sweep_in_flight(&f.ledger, &f.runner.held_host_sessions().unwrap()).unwrap();
    assert_eq!(
        receipt(&f, &sent["run_id"]).state,
        ReceiptState::HandedToHost,
        "the restart's sweep gave up on a delivery its held host still holds"
    );

    // The host's turn ends, and it takes the queued prompt: it stores it and lands it.
    f.host.answer(&f.host.only(), "first answer");
    let key = owner().session_ref().unwrap();
    f.handover_finished(&key).await;
    f.observe(&key).await;
    assert!(matches!(
        receipt(&f, &sent["run_id"]).state,
        ReceiptState::Landed { .. }
    ));
    assert_eq!(run_state(&f, &sent["run_id"]), "active");
    assert_eq!(delivered(&f, &sent["run_id"]).as_deref(), Some("turn"));
    let handed = f.host.session(|s| {
        s.inbox
            .iter()
            .filter(|(_, _, text)| text == "queued prompt")
            .count()
            + s.rows
                .iter()
                .filter(|row| row.to_string().contains("queued prompt"))
                .count()
    });
    assert_eq!(handed, 1, "the prompt was handed to the host again");
}

/// A delivery whose outcome a held host left unknown (its post got no answer) is not given
/// up on at the reconcile deadline: the run stays pending past it, and starts once the
/// host reports the landing.
#[tokio::test]
async fn an_unknown_delivery_on_a_held_host_outlives_the_reconcile_deadline() {
    let f = held_fixture();
    *f.host.park_next_delivery.lock().unwrap() = true;
    let sent = f
        .call(&owner(), "session.send", send("hello", "unknown"))
        .await
        .unwrap();
    f.handover_finished(&owner().session_ref().unwrap()).await;
    assert_eq!(
        receipt(&f, &sent["run_id"]).state,
        ReceiptState::OutcomeUnknown
    );
    let key = owner().session_ref().unwrap();
    f.handover_finished(&key).await;
    f.observe(&key).await;
    f.clock.fetch_add(
        DELIVERY_RECONCILE_WAIT_MS + 1,
        std::sync::atomic::Ordering::SeqCst,
    );
    f.observe(&key).await;
    f.runner.sweep().await;
    assert_eq!(
        (
            run_state(&f, &sent["run_id"]),
            delivered(&f, &sent["run_id"])
        ),
        ("pending".to_owned(), None),
        "the reconcile deadline gave up on the delivery"
    );
    assert_eq!(
        receipt(&f, &sent["run_id"]).state,
        ReceiptState::OutcomeUnknown
    );

    host_lands(&f, &sent["run_id"], "hello");
    f.observe(&key).await;
    assert_eq!(run_state(&f, &sent["run_id"]), "active");
    assert_eq!(delivered(&f, &sent["run_id"]).as_deref(), Some("turn"));
}

/// A prompt handed to the held host, with no answer to say whether the host took it, and
/// a second send queued behind its run, before the module restarts. Answers both sends'
/// replies.
async fn handed_unproven_then_queued(f: &Fixture) -> (Value, Value) {
    *f.host.park_next_delivery.lock().unwrap() = true;
    let first = f
        .call(&owner(), "session.send", send("hello", "unknown"))
        .await
        .unwrap();
    let key = owner().session_ref().unwrap();
    f.handover_finished(&key).await;
    f.observe(&key).await;
    assert_eq!(
        receipt(f, &first["run_id"]).state,
        ReceiptState::OutcomeUnknown
    );
    let next = f
        .call(&owner(), "session.send", send("next prompt", "next"))
        .await
        .unwrap();
    f.handover_finished(&key).await;
    f.observe(&key).await;
    assert_eq!(run_state(f, &first["run_id"]), "pending");
    assert_eq!(
        given_to_host(f, "next prompt"),
        0,
        "the send behind an unsettled one was handed over"
    );
    (first, next)
}

/// After a module restart, a prompt the held host was handed before it and that the
/// host, once reattached, neither stored nor holds to run settles `outcome_unknown` at
/// that first complete read: its run ends `interrupted`, it is never handed again, and the
/// send queued behind it goes ahead. A landing the host shows later is the transcript's
/// alone: the send's receipt stays unknown and its run stays ended.
#[tokio::test]
async fn a_prompt_a_reattached_held_host_shows_nothing_of_settles_unknown_at_the_first_read() {
    let mut f = held_fixture();
    let key = owner().session_ref().unwrap();
    let (first, next) = handed_unproven_then_queued(&f).await;

    // The host lost the prompt across the restart: it neither stored it nor holds it.
    f.host.parked.lock().unwrap().clear();
    f.restart();
    crate::wire::sweep_in_flight(&f.ledger, &f.runner.held_host_sessions().unwrap()).unwrap();
    f.runner.recover().await.unwrap();
    f.observe(&key).await;
    assert_eq!(
        (
            run_state(&f, &first["run_id"]),
            delivered(&f, &first["run_id"])
        ),
        ("interrupted".to_owned(), Some("unknown".to_owned())),
        "the first complete read after reattach didn't settle the prompt"
    );
    let ended = status(&f, &first["run_id"]).await;
    assert_eq!(ended["reason"], "outcome_unknown", "{ended}");
    assert_eq!(
        receipt(&f, &first["run_id"]).state,
        ReceiptState::OutcomeUnknown
    );
    f.observe(&key).await;
    assert_eq!(
        given_to_host(&f, "next prompt"),
        1,
        "the send queued behind the settled one didn't go"
    );
    let next_run = json!(send_record(&f, "next").run_id);
    assert_ne!(run_state(&f, &next_run), "pending", "{next}");
    assert_eq!(
        given_to_host(&f, "hello"),
        0,
        "the unknown prompt was handed again"
    );

    // The host shows the prompt after all: the transcript has it, the receipt doesn't move.
    host_lands(&f, &first["run_id"], "hello");
    f.observe(&key).await;
    assert_eq!(delivered(&f, &first["run_id"]).as_deref(), Some("unknown"));
    assert_eq!(run_state(&f, &first["run_id"]), "interrupted");
}

/// A message that waited through the restart can be handed over while recovery still waits for
/// the held host. It wasn't with the host before the restart, so recovery's first read, which
/// comes too early to show it, says nothing about it.
#[tokio::test]
async fn a_prompt_handed_over_after_the_restart_is_not_given_up_at_the_first_read() {
    let mut f = held_fixture();
    let key = owner().session_ref().unwrap();
    f.restart();
    let (first, _next) = handed_unproven_then_queued(&f).await;
    f.host.parked.lock().unwrap().clear();
    f.runner.recover().await.unwrap();
    f.observe(&key).await;
    assert_eq!(
        (
            run_state(&f, &first["run_id"]),
            delivered(&f, &first["run_id"])
        ),
        ("pending".to_owned(), None)
    );

    host_lands(&f, &first["run_id"], "hello");
    f.observe(&key).await;
    assert_eq!(delivered(&f, &first["run_id"]).as_deref(), Some("turn"));
}

#[tokio::test]
async fn reattach_retries_a_send_settlement_discarded_after_the_ledger_changed() {
    let mut f = held_fixture();
    let key = owner().session_ref().unwrap();
    let sent = queued_behind_a_turn(&f).await;
    let run = &sent["run_id"];
    let host = f.host.only();
    f.host
        .sessions
        .lock()
        .unwrap()
        .get_mut(&host)
        .unwrap()
        .inbox
        .clear();
    f.host.answer(&host, "first answer");

    f.restart();
    crate::wire::sweep_in_flight(&f.ledger, &f.runner.held_host_sessions().unwrap()).unwrap();
    assert_eq!(receipt(&f, run).state, ReceiptState::HandedToHost);
    let conn = rusqlite::Connection::open(f._dir.path().join("store.db")).unwrap();
    conn.execute_batch(
        "CREATE TRIGGER reject_unknown_send BEFORE UPDATE ON harness_runner_send
         WHEN json_extract(NEW.record,'$.delivered.as')='unknown'
         BEGIN SELECT RAISE(ABORT,'fixture rejects unknown send settlement'); END;",
    )
    .unwrap();
    f.runner.recover().await.unwrap();
    assert_eq!(receipt(&f, run).state, ReceiptState::OutcomeUnknown);
    assert_eq!(delivered(&f, run), None);
    assert_eq!(run_state(&f, run), "pending");

    conn.execute_batch("DROP TRIGGER reject_unknown_send")
        .unwrap();
    f.observe(&key).await;
    assert_eq!(delivered(&f, run).as_deref(), Some("unknown"));
    assert_eq!(run_state(&f, run), "interrupted");
    assert_eq!(given_to_host(&f, "queued prompt"), 0);
}

/// When no read of the reattached held host completes (it can't be asked what it holds),
/// the prompt it was handed before the restart settles `outcome_unknown` 120 s after
/// reattach, not before, and the send queued behind it goes ahead.
#[tokio::test]
async fn a_prompt_no_read_of_the_reattached_held_host_settles_is_unknown_after_120_s() {
    use crate::runner::reattach_evidence::REATTACH_EVIDENCE_WAIT_MS;
    let mut f = held_fixture();
    let key = owner().session_ref().unwrap();
    let (first, _next) = handed_unproven_then_queued(&f).await;
    f.host.parked.lock().unwrap().clear();
    *f.host.fail_withdraw.lock().unwrap() = true;
    f.restart();
    crate::wire::sweep_in_flight(&f.ledger, &f.runner.held_host_sessions().unwrap()).unwrap();
    f.runner.recover().await.unwrap();
    f.observe(&key).await;
    f.clock.fetch_add(
        REATTACH_EVIDENCE_WAIT_MS - 1,
        std::sync::atomic::Ordering::SeqCst,
    );
    f.observe(&key).await;
    assert_eq!(
        (
            run_state(&f, &first["run_id"]),
            delivered(&f, &first["run_id"])
        ),
        ("pending".to_owned(), None),
        "the prompt settled before the bound with no complete read"
    );
    f.clock.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    f.runner.sweep().await;
    f.observe(&key).await;
    assert_eq!(
        (
            run_state(&f, &first["run_id"]),
            delivered(&f, &first["run_id"])
        ),
        ("interrupted".to_owned(), Some("unknown".to_owned())),
        "the prompt didn't settle at the bound"
    );
    f.observe(&key).await;
    assert_eq!(given_to_host(&f, "next prompt"), 1);
}

/// A prompt the reattached held host shows it holds to run later is no unknown: it waits
/// for its landing past the bound after reattach, as before, and its run starts from it.
#[tokio::test]
async fn a_prompt_a_reattached_held_host_holds_waits_for_its_landing_past_the_bound() {
    use crate::runner::reattach_evidence::REATTACH_EVIDENCE_WAIT_MS;
    let mut f = held_fixture();
    let key = owner().session_ref().unwrap();
    let (first, _next) = handed_unproven_then_queued(&f).await;
    f.restart();
    crate::wire::sweep_in_flight(&f.ledger, &f.runner.held_host_sessions().unwrap()).unwrap();
    f.runner.recover().await.unwrap();
    f.observe(&key).await;
    f.clock.fetch_add(
        REATTACH_EVIDENCE_WAIT_MS + 1,
        std::sync::atomic::Ordering::SeqCst,
    );
    f.runner.sweep().await;
    f.observe(&key).await;
    assert_eq!(
        (
            run_state(&f, &first["run_id"]),
            delivered(&f, &first["run_id"])
        ),
        ("pending".to_owned(), None)
    );
    host_lands(&f, &first["run_id"], "hello");
    f.observe(&key).await;
    assert_eq!(run_state(&f, &first["run_id"]), "active");
    assert_eq!(delivered(&f, &first["run_id"]).as_deref(), Some("turn"));
}

/// A held host that goes quiet on a run, idle with no answer, doesn't have that run ended
/// by the idle backstop: the run stays open, health is degraded naming it, and the host's
/// own answer ends it later.
#[tokio::test]
async fn a_quiet_held_hosts_run_stays_open_and_health_names_it() {
    use crate::health::Health;
    use subc_protocol::session::HealthStatus;
    let f = held_fixture();
    let health = Arc::new(Health::default());
    health.connected(true);
    health.storage(None);
    health.runner(&f.runner);
    let sent = f
        .call(&owner(), "session.send", send("hello", "quiet"))
        .await
        .unwrap();
    let key = owner().session_ref().unwrap();
    f.handover_finished(&key).await;
    f.observe(&key).await;
    assert_eq!(status(&f, &sent["run_id"]).await["state"], "active");
    // The host is idle and wrote no answer.
    let native = f.host.only();
    f.host
        .sessions
        .lock()
        .unwrap()
        .get_mut(&native)
        .unwrap()
        .busy = false;
    f.runner.sweep().await;
    f.clock
        .fetch_add(300_001, std::sync::atomic::Ordering::SeqCst);
    f.runner.sweep().await;
    let quiet = status(&f, &sent["run_id"]).await;
    assert_eq!(
        quiet["state"], "active",
        "the idle backstop ended a held host's run: {quiet}"
    );
    let (state, detail, _) = health.report();
    assert_eq!(state, HealthStatus::Degraded);
    let detail = detail.expect("health names the quiet run");
    assert!(
        detail.contains(sent["run_id"].as_str().unwrap()),
        "{detail}"
    );

    f.host.answer(&native, "answer");
    f.observe(&key).await;
    assert_eq!(status(&f, &sent["run_id"]).await["state"], "completed");
    assert_eq!(health.report().0, HealthStatus::Ok);
}

/// A held host's end, as its holder proves it, ends its runs with the holder's reason, and
/// settles what was handed to it: the delivery in flight has an unknown outcome now, and
/// the run whose prompt it was ends too rather than staying pending for ever.
#[tokio::test]
async fn a_held_hosts_end_settles_the_delivery_handed_to_it() {
    let f = held_fixture();
    let sent = queued_behind_a_turn(&f).await;
    let ended = f
        .runner
        .end_held_runs(
            &crate::runner::held_ends::HeldHost::Opencode2,
            crate::runner::held_ends::HOST_GONE_AT_START,
        )
        .await
        .unwrap();
    assert!(
        ended.contains(&sent["run_id"].as_str().unwrap().to_owned()),
        "{ended:?}"
    );
    assert_eq!(
        receipt(&f, &sent["run_id"]).state,
        ReceiptState::OutcomeUnknown
    );
    assert_eq!(delivered(&f, &sent["run_id"]).as_deref(), Some("unknown"));
    let ended = status(&f, &sent["run_id"]).await;
    assert_eq!(ended["state"], "interrupted", "{ended}");
    assert_eq!(ended["reason"], "host_gone_at_start", "{ended}");
}

/// The owner's send `wire_send_id`, as its record stands.
fn send_record(f: &Fixture, wire_send_id: &str) -> SendRecord {
    let key = owner().session_ref().unwrap();
    let sends: Vec<SendRecord> = f.runner.store.read(&key, |tx| tx.sends()).unwrap();
    let id = json!(wire_send_id).to_string();
    sends
        .into_iter()
        .find(|send| send.send_id.ends_with(&format!(",{id}]")))
        .expect("the send's record")
}

/// How many times the held host was given `text`: still in its inbox, or stored.
fn given_to_host(f: &Fixture, text: &str) -> usize {
    f.host
        .sessions
        .lock()
        .unwrap()
        .values()
        .fold(0, |count, s| {
            count
                + s.inbox.iter().filter(|(_, _, given)| given == text).count()
                + s.rows
                    .iter()
                    .filter(|row| row.to_string().contains(text))
                    .count()
        })
}

#[tokio::test]
async fn a_host_drain_holds_new_turns_without_host_wait_but_accepts_a_steer() {
    let f = held_fixture();
    let key = owner().session_ref().unwrap();
    let first = f
        .call(&owner(), "session.send", send("running input", "first"))
        .await
        .unwrap();
    f.observe(&key).await;
    f.runner.begin_host_drain(
        "test-update",
        crate::runner::held_ends::HeldHost::Opencode2,
        "launch changed".into(),
        std::time::Duration::from_secs(600),
    );
    let mut steer = send("steer on the old host", "steer");
    steer["delivery"] = json!("steer");
    let steer = f.call(&owner(), "session.send", steer).await.unwrap();
    assert!(steer.get("send_awaits").is_none(), "{steer}");
    assert_eq!(
        send_record(&f, "steer").run_id,
        first["run_id"].as_str().unwrap()
    );
    assert_eq!(given_to_host(&f, "steer on the old host"), 1);
    f.host.answer(&f.host.only(), "ended normally");
    f.observe(&key).await;
    let reply = f
        .call(&owner(), "session.send", send("new turn", "held"))
        .await
        .unwrap();
    assert_eq!(reply["state"], "pending", "{reply}");
    assert!(reply["run_id"].is_null(), "{reply}");
    let wait = &reply["send_awaits"];
    assert_eq!(wait["reason"], "runner_restart", "{reply}");
    let deadline = wait["deadline_ms"].as_u64().unwrap();
    assert!(deadline > 1_600_000, "{reply}");
    assert_eq!(
        wait,
        &json!({"party":"runner", "reason":"runner_restart", "since_ms":1_000_000, "deadline_ms":deadline,
            "causes":[{"code":"restarting","group":"wait","module":"llm-runner","started":"no"}]})
    );
    assert_eq!(
        f.call(&owner(), "session.send_status", json!({"send_id":"held"}))
            .await
            .unwrap(),
        reply
    );
    f.runner
        .host_waiting(&key, Some("host_unreachable"))
        .unwrap();
    f.observe(&key).await;
    assert!(send_record(&f, "held").host_wait.is_none());
    assert_eq!(given_to_host(&f, "new turn"), 0);
    assert_eq!(f.runner.host_drain_health()["test-update"]["held_sends"], 1);
    f.runner.finish_host_drain("test-update");
    f.observe(&key).await;
    assert_eq!(given_to_host(&f, "new turn"), 1);
    let after = f
        .call(&owner(), "session.send_status", json!({"send_id":"held"}))
        .await
        .unwrap();
    assert!(after.get("send_awaits").is_none(), "{after}");
}

#[tokio::test]
async fn a_host_drain_reads_only_projected_work_before_the_first_sweep() {
    let f = held_fixture();
    let queued = queued_behind_a_turn(&f).await;
    let busy = owner().session_ref().unwrap();
    let mut other = owner();
    other.identity = BindIdentity::new(crate::runner::host::OPENCODE2, "drain-idle");
    let idle = other.session_ref().unwrap();
    f.call(&other, "session.send", send("settled turn", "settled"))
        .await
        .unwrap();
    f.handover_finished(&idle).await;
    let idle_native = f.runner.session(&idle).unwrap().unwrap().host.unwrap().id;
    f.host.answer(&idle_native.0, "settled");
    f.observe(&idle).await;

    for reference in [&busy, &idle] {
        let mut session = f.runner.session(reference).unwrap().unwrap();
        crate::runner::tests_sweep_cost::large_change(&mut session, 24);
        f.runner
            .store
            .write(reference, |tx| {
                tx.put_session(&session, f.runner.now())?;
                if reference == &busy {
                    // Simulate a literal paused row on a session already selected by the
                    // other run's pending hand-over, without needing such rows indexed.
                    let mut run = tx
                        .live_runs_on::<RunRecord>(&session.lineage)?
                        .into_iter()
                        .find(|run| run.state == "active")
                        .unwrap();
                    run.state = "paused".into();
                    tx.put_run(&run.run_id, &run)?;
                }
                Ok(())
            })
            .unwrap();
    }
    assert_eq!(run_state(&f, &queued["run_id"]), "pending");
    assert_eq!(
        f.runner.store.outstanding_turn_session_refs().unwrap(),
        [busy]
    );
    f.runner.begin_host_drain(
        "test-update",
        crate::runner::held_ends::HeldHost::Opencode2,
        "launch changed".into(),
        std::time::Duration::from_secs(600),
    );
    let (health, decoded_bytes) =
        crate::runner::tests_sweep_cost::decoded_bytes(|| f.runner.host_drain_health());
    assert!(
        decoded_bytes < 20_000,
        "drain decoded {decoded_bytes} bytes of runner records"
    );
    assert_eq!(health["test-update"]["running_turns"], 2, "{health}");
    assert_eq!(health["test-update"]["held_sends"], 0, "{health}");
}

/// A turn on the held host that finished, then a send `held` accepted while the session's
/// first history intake ran, which holds a send that would start a run: recorded with its
/// run pending, never handed to the host, so the ledger has no receipt of it.
async fn recorded_and_never_handed(f: &Fixture) -> SendRecord {
    let key = owner().session_ref().unwrap();
    f.call(&owner(), "session.send", send("first turn", "first"))
        .await
        .unwrap();
    f.observe(&key).await;
    f.host.answer(&f.host.only(), "first answer");
    f.observe(&key).await;
    assert!(f.runner.begin_intake(&key));
    f.call(&owner(), "session.send", send("held prompt", "held"))
        .await
        .unwrap();
    let held = send_record(f, "held");
    assert!(f
        .ledger
        .lock()
        .unwrap()
        .record(&DeliveryId(held.delivery_id.clone()))
        .unwrap()
        .is_none());
    assert_eq!(run_state(f, &json!(held.run_id)), "pending");
    held
}

/// A send the last instance recorded and never handed over waits, after the restart,
/// while its held host doesn't know the session yet (as a held Pi doesn't until its
/// extension opens the session again): its prompt is kept, it isn't recorded as lost and
/// its run stays open. Once the host knows the session again, the prompt goes over, once.
#[tokio::test]
async fn a_send_never_handed_before_a_restart_waits_for_its_held_host_to_know_the_session() {
    let mut f = held_fixture();
    let key = owner().session_ref().unwrap();
    let held = recorded_and_never_handed(&f).await;

    // The module restarts. The held host outlived it but doesn't know the session yet, so
    // the recovery's resume is refused for good, as an adopted Pi's is.
    let known = std::mem::take(&mut *f.host.keys.lock().unwrap());
    *f.host.refuse.lock().unwrap() = Some(json!({"ok": false, "error": "resume_unsupported"}));
    f.restart();
    f.runner.recover().await.unwrap();
    f.observe(&key).await;
    let waiting = send_record(&f, "held");
    assert_eq!(waiting.prompt.as_deref(), Some("held prompt"));
    assert!(
        waiting.delivered.is_none(),
        "a send never handed over was recorded as {:?}",
        waiting.delivered
    );
    assert_eq!(run_state(&f, &json!(held.run_id)), "pending");
    assert_eq!(given_to_host(&f, "held prompt"), 0);

    // The host knows the session again: the prompt goes over, and its run starts.
    *f.host.keys.lock().unwrap() = known;
    f.observe(&key).await;
    assert!(matches!(
        receipt(&f, &json!(held.run_id)).state,
        ReceiptState::HandedToHost | ReceiptState::Landed { .. }
    ));
    assert_eq!(status(&f, &json!(held.run_id)).await["state"], "active");
    assert_ne!(
        delivered(&f, &json!(held.run_id)).as_deref(),
        Some("unknown")
    );
    assert_eq!(given_to_host(&f, "held prompt"), 1);
}

/// A send never handed over on a held session that has ended is recorded as lost
/// (`unknown`) and its run ends, as on any host: an ended session takes nothing more.
#[tokio::test]
async fn a_send_never_handed_on_an_ended_held_session_is_recorded_lost() {
    let f = held_fixture();
    let key = owner().session_ref().unwrap();
    let held = recorded_and_never_handed(&f).await;
    f.runner
        .store
        .write(&key, |tx| {
            let mut session: SessionRecord = tx.session()?.unwrap();
            session.ended_reason = Some("closed".into());
            tx.put_session(&session, f.runner.now())
        })
        .unwrap();
    // The intake's end observes the session.
    f.runner.end_intake(&key).await;
    assert_eq!(
        delivered(&f, &json!(held.run_id)).as_deref(),
        Some("unknown")
    );
    assert_eq!(run_state(&f, &json!(held.run_id)), "interrupted");
    assert_eq!(given_to_host(&f, "held prompt"), 0);
}

/// A send never handed over whose hand-over the host refuses before its ledger records
/// it, observed once the session's first history intake ends, on `f`. Answers the send.
async fn hand_over_refused(f: &Fixture) -> SendRecord {
    let key = owner().session_ref().unwrap();
    let held = recorded_and_never_handed(f).await;
    f.host
        .refuse_deliveries
        .store(true, std::sync::atomic::Ordering::SeqCst);
    // The intake's end observes the session, which tries the hand-over again.
    f.runner.end_intake(&key).await;
    held
}

/// On a host its holder keeps, a hand-over the host can't take yet leaves the send
/// waiting, untouched, and the next observation after the host takes deliveries again
/// hands it over.
#[tokio::test]
async fn a_refused_hand_over_on_a_held_host_leaves_the_send_waiting() {
    let f = held_fixture();
    let key = owner().session_ref().unwrap();
    let held = hand_over_refused(&f).await;
    let waiting = send_record(&f, "held");
    assert_eq!(waiting.prompt.as_deref(), Some("held prompt"));
    assert!(waiting.delivered.is_none(), "{:?}", waiting.delivered);
    assert_eq!(run_state(&f, &json!(held.run_id)), "pending");
    assert_eq!(given_to_host(&f, "held prompt"), 0);

    f.host
        .refuse_deliveries
        .store(false, std::sync::atomic::Ordering::SeqCst);
    f.observe(&key).await;
    assert_eq!(status(&f, &json!(held.run_id)).await["state"], "active");
    assert_eq!(given_to_host(&f, "held prompt"), 1);
}

/// The same refused hand-over on a host no holder keeps is handed over once more by the
/// runner; refused again, the send reads `not_delivered` (`handover_failed`) and its run
/// ends `error` with class `handover_failed`: no adapter recorded either hand-over, so
/// nothing left the module, and the sender may send the words again.
#[tokio::test]
async fn a_refused_hand_over_on_a_host_no_holder_keeps_is_handed_over_once_more_then_not_delivered()
{
    let f = fixture();
    let held = hand_over_refused(&f).await;
    let again = send_record(&f, "held");
    assert!(again.redelivered && again.prompt.is_some(), "{again:?}");
    assert_eq!(run_state(&f, &json!(held.run_id)), "pending");
    f.observe(&owner().session_ref().unwrap()).await;
    assert_eq!(
        delivered(&f, &json!(held.run_id)).as_deref(),
        Some("not_sent")
    );
    let answer = f
        .call(&owner(), "session.send_status", json!({"send_id": "held"}))
        .await
        .unwrap();
    assert_eq!(answer["state"], "not_delivered", "{answer}");
    let ended = f
        .call(&owner(), "run.result", json!({"run_id": held.run_id}))
        .await
        .unwrap();
    assert_eq!(ended["state"], "error", "{ended}");
    assert_eq!(ended["error"]["class"], "handover_failed", "{ended}");
    assert_eq!(given_to_host(&f, "held prompt"), 0);
}
