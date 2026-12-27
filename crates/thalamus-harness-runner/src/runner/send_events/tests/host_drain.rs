use super::*;
use crate::runner::held_ends::HeldHost;
use std::{path::Path, sync::atomic::Ordering::SeqCst, time::Duration};
use thalamus_harness::ledger::Receipt;

fn begin(f: &Fixture) {
    f.runner.begin_host_drain(
        "opencode2",
        HeldHost::Opencode2,
        "launch changed".into(),
        Duration::from_secs(600),
    );
}

async fn ready() -> (Fixture, String) {
    let f = fixture();
    let reference = owner().session_ref().unwrap();
    f.call(&owner(), "session.send", send_params("First turn", "first"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    f.host.answer(&f.host.only(), "First answer");
    f.observe(&reference).await;
    (f, reference)
}

async fn status(f: &Fixture) -> Value {
    f.call(
        &owner(),
        "session.send_status",
        json!({"send_id":"during-update"}),
    )
    .await
    .unwrap()
}

fn waits(since: u64, deadline: u64) -> Value {
    json!({"party":"runner", "reason":"runner_restart", "since_ms":since, "deadline_ms":deadline,
        "causes":[{"code":"restarting","group":"wait","module":"llm-runner","started":"no"}]})
}

fn stored(f: &Fixture, reference: &str) -> SendRecord {
    stored_send(f, reference, "during-update")
}

fn stored_send(f: &Fixture, reference: &str, id: &str) -> SendRecord {
    f.runner
        .store
        .read(reference, |tx| {
            tx.send(&json!(["prefrontal-core", id]).to_string())
        })
        .unwrap()
        .unwrap()
}

fn receipt(f: &Fixture, reference: &str, id: &str) -> Option<Receipt> {
    let delivery = stored_send(f, reference, id).delivery_id;
    f.ledger
        .lock()
        .unwrap()
        .record(&DeliveryId(delivery))
        .unwrap()
}

async fn hold_starters(f: &Fixture, reference: &str, ids: &[&str]) {
    begin(f);
    for id in ids {
        let accepted = f
            .call(
                &owner(),
                "session.send",
                json!({
                    "prompt":id, "send_id":id, "delivery":["tool_result", "idle_start"]
                }),
            )
            .await
            .unwrap();
        assert_eq!(accepted["state"], "pending", "{accepted}");
        f.handover_finished(reference).await;
        assert!(receipt(f, reference, id).is_none());
    }
    *f.host.inbox_next_start.lock().unwrap() = true;
    f.runner.finish_host_drain("opencode2");
    f.observe(reference).await;
    assert_eq!(
        receipt(f, reference, ids[0]).unwrap().state,
        ReceiptState::HandedToHost
    );
}

fn assert_not_posted(f: &Fixture, reference: &str, ids: &[&str]) {
    for id in ids {
        assert!(
            receipt(f, reference, id).is_none(),
            "{id} was posted before the oldest held starter landed"
        );
    }
}

#[tokio::test]
async fn host_drain_a_handed_starter_precedes_competing_observations_and_a_fresh_send() {
    let (f, reference) = ready().await;
    f.host.held.store(true, SeqCst);
    hold_starters(&f, &reference, &["oldest", "second", "third"]).await;
    assert_not_posted(&f, &reference, &["second", "third"]);

    let owner = owner();
    let (_, _, fresh) = tokio::join!(
        f.observe(&reference),
        f.observe(&reference),
        f.call(&owner, "session.send", send_params("fresh", "fresh")),
    );
    fresh.unwrap();
    f.handover_finished(&reference).await;
    assert_not_posted(&f, &reference, &["second", "third", "fresh"]);

    let native = f.host.only();
    for id in ["oldest", "second", "third", "fresh"] {
        if id == "oldest" {
            f.host.answer(&native, "Native inbox wake");
        }
        f.observe(&reference).await;
        assert!(
            receipt(&f, &reference, id)
                .is_some_and(|r| matches!(r.state, ReceiptState::Landed { .. })),
            "{id} did not land"
        );
        f.host.answer(&native, "Done");
        f.observe(&reference).await;
    }
    let rows = f.host.session(|host| {
        host.rows
            .iter()
            .filter(|row| row["type"] == "user")
            .map(|row| row["text"].clone())
            .collect::<Vec<_>>()
    });
    assert_eq!(
        json!(rows),
        json!(["First turn", "oldest", "second", "third", "fresh"])
    );
    let events = f.runner.store.events_after(&reference, None, 1000).unwrap();
    let starts: Vec<_> = events
        .into_iter()
        .filter(|(_, event)| event["event"] == "run_started")
        .skip(1)
        .map(|(_, event)| event["run_id"].clone())
        .collect();
    let expected = ["oldest", "second", "third", "fresh"]
        .map(|id| json!(stored_send(&f, &reference, id).run_id));
    assert_eq!(starts, expected);
}

#[tokio::test]
async fn host_drain_a_non_holder_managed_host_keeps_its_existing_handoff() {
    let (f, reference) = ready().await;
    hold_starters(&f, &reference, &["oldest", "next"]).await;
    assert!(receipt(&f, &reference, "next").is_some());
    assert!(f.runner.held_stall_reason().is_none());
}

#[tokio::test]
async fn host_drain_restart_recovers_the_handed_head_and_reports_it_if_missing() {
    let (mut f, reference) = ready().await;
    f.host.held.store(true, SeqCst);
    hold_starters(&f, &reference, &["oldest", "next"]).await;
    assert!(
        f.runner.held_stall_reason().is_none(),
        "the head is parked, not missing"
    );
    // The stand-in's reopen makes a new session handle. Keep the parked prompt
    // in the stand-in's shared queue, just as a reattached host keeps its inbox.
    let before = f.host.only();
    let parked = f
        .host
        .sessions
        .lock()
        .unwrap()
        .get_mut(&before)
        .unwrap()
        .inbox
        .pop_front()
        .unwrap();
    f.host.parked.lock().unwrap().insert(parked.1.clone());
    f.restart();
    f.runner.recover().await.unwrap();
    f.observe(&reference).await;
    assert_not_posted(&f, &reference, &["next"]);
    assert!(f.runner.held_stall_reason().is_none());

    let native = f.host.only();
    f.host.parked.lock().unwrap().remove(&parked.1);
    f.observe(&reference).await;
    let run = stored_send(&f, &reference, "oldest").run_id;
    let health = f
        .runner
        .held_stall_reason()
        .expect("missing head must degrade health");
    assert!(
        health.contains("held start blocks later starts")
            && health.contains(&reference)
            && health.contains("oldest")
            && health.contains(&run),
        "{health}"
    );
    f.clock.fetch_add(130_000, SeqCst);
    f.observe(&reference).await;
    assert_not_posted(&f, &reference, &["next"]);
    assert_eq!(
        receipt(&f, &reference, "oldest").unwrap().state,
        ReceiptState::HandedToHost
    );
    assert_eq!(f.runner.held_stall_reason(), Some(health));

    f.host
        .sessions
        .lock()
        .unwrap()
        .get_mut(&native)
        .unwrap()
        .inbox
        .push_back(parked);
    f.host.answer(&native, "Native inbox wake");
    f.observe(&reference).await;
    assert!(f.runner.held_stall_reason().is_none());
    f.host.answer(&native, "Done");
    f.observe(&reference).await;
    assert!(receipt(&f, &reference, "next").is_some());
}

#[tokio::test]
async fn host_drain_reattach_outcome_unknown_releases_the_next_starter() {
    let (mut f, reference) = ready().await;
    f.host.held.store(true, SeqCst);
    hold_starters(&f, &reference, &["oldest", "next"]).await;
    assert_not_posted(&f, &reference, &["next"]);
    let original = stored_send(&f, &reference, "oldest");
    let native = f.host.only();
    f.host
        .sessions
        .lock()
        .unwrap()
        .get_mut(&native)
        .unwrap()
        .inbox
        .clear();
    f.restart();
    f.runner.recover().await.unwrap();
    f.observe(&reference).await;
    f.observe(&reference).await;
    let ended = stored_send(&f, &reference, "oldest");
    assert_eq!(
        ended.delivery_id, original.delivery_id,
        "R5 never reposts the head"
    );
    assert_eq!(ended.delivered.unwrap().r#as, "unknown");
    assert!(receipt(&f, &reference, "next").is_some());
}

#[tokio::test]
async fn host_drain_a_later_ride_can_land_on_the_running_turn() {
    use crate::runner::request_rides::RequestCarrier;
    let f = fixture();
    f.host.held.store(true, SeqCst);
    let reference = owner().session_ref().unwrap();
    f.call(
        &owner(),
        "session.send",
        send_params("Running turn", "running"),
    )
    .await
    .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    begin(&f);
    let held = f
        .call(
            &owner(),
            "session.send",
            json!({
                "prompt":"Older start", "send_id":"older", "delivery":["idle_start"]
            }),
        )
        .await
        .unwrap();
    assert_eq!(held["state"], "pending");
    f.call(&owner(), "session.send", json!({
        "prompt":"Later tool result ride", "send_id":"ride", "delivery":["tool_result", "idle_start"]
    })).await.unwrap();
    f.runner
        .land_request_rides_on(
            &reference,
            None,
            Some(&RequestCarrier {
                mid: "tool-row".into(),
                part: 0,
                call_key: "tool-row/read".into(),
                result: ("tool-row".into(), 0),
            }),
        )
        .await
        .unwrap();
    let ride = stored_send(&f, &reference, "ride");
    assert_eq!(ride.delivered.unwrap().r#as, "step");
    assert_eq!(ride.run_id, stored_send(&f, &reference, "running").run_id);
    assert_not_posted(&f, &reference, &["older"]);
}

#[tokio::test]
async fn host_drain_send_awaits_are_published_and_recorded() {
    let (f, reference) = ready().await;
    begin(&f);
    f.clock.store(1_000_500, SeqCst);
    let binding = owner();
    let send = || {
        f.call(
            &binding,
            "session.send",
            send_params("Turn after update", "during-update"),
        )
    };
    let reply = send().await.unwrap();
    assert_eq!(reply["state"], "pending");
    assert_eq!(reply["send_awaits"], waits(1_000_500, 1_660_000));
    assert_eq!(status(&f).await, reply);
    let legacy_reply = crate::runner::causes::without_causes_for_test(send())
        .await
        .unwrap();
    let legacy_status = crate::runner::causes::without_causes_for_test(status(&f)).await;

    let bus = Capture::default();
    flush(&f, &bus).await;
    let added = bus
        .0
        .lock()
        .unwrap()
        .iter()
        .find(|notice| notice.headers()["send_id"] == "during-update")
        .unwrap()
        .clone();
    let body: Value = serde_json::from_str(&added.body).unwrap();
    assert_eq!(
        body,
        json!({"v":1, "session_ref":reference, "send_id":"during-update", "seq":body["seq"], "state":"pending"})
    );

    f.runner.finish_host_drain("opencode2");
    f.observe(&reference).await;
    let active = status(&f).await;
    assert_eq!(active["state"], "active", "{active}");
    assert!(active.get("send_awaits").is_none());
    assert!(stored(&f, &reference).send_awaits.is_none());
    flush(&f, &bus).await;
    let cleared = bus
        .0
        .lock()
        .unwrap()
        .iter()
        .find(|notice| {
            notice.headers()["send_id"] == "during-update"
                && serde_json::from_str::<Value>(&notice.body).unwrap()["state"] == "active"
        })
        .unwrap()
        .clone();
    let cleared_body: Value = serde_json::from_str(&cleared.body).unwrap();
    assert!(cleared_body["seq"].as_u64().unwrap() > body["seq"].as_u64().unwrap());

    pin_samples(&[
        ("session-send.json", &legacy_reply.to_string()),
        ("session-send-status.json", &legacy_status.to_string()),
        ("send-state-added.json", &added.body),
        ("send-state-cleared.json", &cleared.body),
    ]);
}

#[tokio::test]
async fn host_drain_updates_an_already_queued_send_and_its_deadline() {
    let (f, reference) = ready().await;
    assert!(f.runner.begin_intake(&reference));
    f.call(
        &owner(),
        "session.send",
        send_params("Turn after update", "during-update"),
    )
    .await
    .unwrap();
    f.handover_finished(&reference).await;
    assert!(status(&f).await.get("send_awaits").is_none());
    let old_len = pending(&f).len();

    f.clock.store(1_001_000, SeqCst);
    begin(&f);
    assert_eq!(status(&f).await["send_awaits"], waits(1_001_000, 1_661_000));
    let after_begin = pending(&f);
    assert_eq!(after_begin.len(), old_len + 1);
    assert_eq!(
        serde_json::from_str::<Value>(&after_begin[old_len].body).unwrap()["state"],
        "pending"
    );

    f.clock.store(1_001_500, SeqCst);
    f.runner.expire_host_drain("opencode2");
    assert_eq!(status(&f).await["send_awaits"], waits(1_001_000, 1_061_500));
    assert_eq!(pending(&f).len(), old_len + 2);
    f.runner.stopping_for_host_update("opencode2", true);
    assert_eq!(
        pending(&f).len(),
        old_len + 2,
        "the deadline did not change again"
    );
}

#[tokio::test]
async fn host_drain_send_awaits_survive_a_runner_restart() {
    let (mut f, reference) = ready().await;
    begin(&f);
    f.call(
        &owner(),
        "session.send",
        send_params("Turn after update", "during-update"),
    )
    .await
    .unwrap();
    f.handover_finished(&reference).await;
    let before = status(&f).await;
    assert_eq!(before["send_awaits"], waits(1_000_000, 1_660_000));

    f.restart();
    assert_eq!(status(&f).await, before, "no new drain has been installed");
    f.runner.recover().await.unwrap();
    let after = status(&f).await;
    assert_eq!(after["state"], "active", "{after}");
    assert!(after.get("send_awaits").is_none());
    assert!(stored(&f, &reference).send_awaits.is_none());
}

#[tokio::test]
async fn startup_recovery_send_awaits_cover_the_in_progress_handoff() {
    let (mut f, reference) = ready().await;
    assert!(f.runner.begin_intake(&reference));
    f.call(
        &owner(),
        "session.send",
        send_params("Recovered turn", "during-update"),
    )
    .await
    .unwrap();
    f.handover_finished(&reference).await;
    assert!(status(&f).await.get("send_awaits").is_none());
    f.restart();
    f.clock.store(1_002_000, SeqCst);

    let (entered, paused) = tokio::sync::oneshot::channel();
    let (release, go) = tokio::sync::oneshot::channel();
    *f.host.pause_next_delivery.lock().unwrap() = Some((entered, go));
    let runner = f.runner.clone();
    let recovery = tokio::spawn(async move { runner.recover().await.unwrap() });
    tokio::time::timeout(Duration::from_secs(5), paused)
        .await
        .unwrap()
        .unwrap();
    let during = status(&f).await;
    assert_eq!(during["send_awaits"], waits(1_002_000, 1_062_000));
    release.send(()).unwrap();
    recovery.await.unwrap();
    assert_eq!(status(&f).await["state"], "active");
    assert!(stored(&f, &reference).send_awaits.is_none());
}

fn pin_samples(samples: &[(&str, &str)]) {
    let published = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../thalamus-harness-module/test-vectors/thalamus-send-awaits-drain-v1");
    let recording =
        std::env::var_os("THALAMUS_SEND_AWAITS_RECORD_DIR").map(std::path::PathBuf::from);
    if let Some(dir) = &recording {
        std::fs::create_dir_all(dir).unwrap();
    }
    let mut sums = String::new();
    for (name, body) in samples {
        if let Some(dir) = &recording {
            std::fs::write(dir.join(name), body).unwrap();
        } else {
            assert_eq!(
                std::fs::read(published.join(name)).unwrap(),
                body.as_bytes(),
                "{name}"
            );
        }
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(body.as_bytes())));
    }
    let readme = std::fs::read(published.join("README.md")).unwrap();
    sums.push_str(&format!("{:x}  README.md\n", Sha256::digest(readme)));
    if let Some(dir) = recording {
        std::fs::write(dir.join("SHA256SUMS"), sums).unwrap();
    } else {
        assert_eq!(
            std::fs::read_to_string(published.join("SHA256SUMS")).unwrap(),
            sums
        );
    }
}
