use super::*;
use crate::runner::held_ends::HeldHost;
use std::{path::Path, sync::atomic::Ordering::SeqCst, time::Duration};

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
    json!({"party":"runner", "reason":"runner_restart", "since_ms":since, "deadline_ms":deadline})
}

fn stored(f: &Fixture, reference: &str) -> SendRecord {
    f.runner
        .store
        .read(reference, |tx| {
            tx.send(&json!(["prefrontal-core", "during-update"]).to_string())
        })
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn host_drain_send_awaits_are_published_and_recorded() {
    let (f, reference) = ready().await;
    begin(&f);
    f.clock.store(1_000_500, SeqCst);
    let reply = f
        .call(
            &owner(),
            "session.send",
            send_params("Turn after update", "during-update"),
        )
        .await
        .unwrap();
    assert_eq!(reply["state"], "pending");
    assert_eq!(reply["send_awaits"], waits(1_000_500, 1_660_000));
    let held = status(&f).await;
    assert_eq!(held, reply);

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
        ("session-send.json", &reply.to_string()),
        ("session-send-status.json", &held.to_string()),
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
