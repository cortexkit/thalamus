//! Sessions on a host its holder keeps (`Host::holder_managed`): the host outlives a module
//! restart, so what the module would otherwise settle by itself (a restart's sweep of
//! deliveries in flight, the delivery reconcile deadline, and the idle backstop, which ends
//! a run whose idle host has stored nothing new for five minutes) waits for the host's own
//! evidence instead: a landing it reports, its turn's end, or its end as its
//! holder proves it (`runner::held_ends`).
use super::*;
use crate::runner::stand_in::{fixture, owner, Fixture};
use thalamus_harness::contract::DeliveryId;
use thalamus_harness::ledger::{Receipt, ReceiptState};

/// A turn running on the held host, then a second send the busy host takes into its inbox
/// to run after that turn (as OpenCode 2 does): handed to the host, not stored yet, its run
/// pending. Answers the second send's reply.
async fn queued_behind_a_turn(f: &Fixture) -> Value {
    f.call(&owner(), "session.send", send("first turn", "first"))
        .await
        .unwrap();
    let key = owner().session_ref().unwrap();
    f.observe(&key).await;
    let queued = f
        .call(&owner(), "session.send", send("queued prompt", "queued"))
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
async fn placement_health_counts_active_and_pending_runs_before_reporting_idle() {
    let f = held_fixture();
    let health = crate::health::Health::default();
    health.runner(&f.runner);
    assert_eq!(health.report().2["placement_live_runs"], 0);
    queued_behind_a_turn(&f).await;
    assert_eq!(health.report().2["placement_live_runs"], 2);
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
    assert_eq!(
        receipt(&f, &sent["run_id"]).state,
        ReceiptState::OutcomeUnknown
    );
    let key = owner().session_ref().unwrap();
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
