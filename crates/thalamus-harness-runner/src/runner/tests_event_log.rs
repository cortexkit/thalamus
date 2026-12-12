//! The session event log a subscriber follows: the order a pass writes a run's end and
//! the next run's start in, and the cursors one session hands out.
use super::*;
use crate::runner::stand_in::{fixture, owner};

/// When a turn ends and the runner starts the send held behind it,
/// the event log ends the first run before it delivers the send or starts the next run.
/// A subscriber that follows one busy flag must end up busy with the new run.
#[tokio::test]
async fn a_run_ends_in_the_event_log_before_the_queued_send_starts_the_next() {
    let f = fixture();
    let first = f
        .call(&owner(), "session.send", send("hello", "a"))
        .await
        .unwrap();
    f.handover_finished(&owner().session_ref().unwrap()).await;
    f.observe(&owner().session_ref().unwrap()).await;
    let queued = f
        .call(&owner(), "session.send", send("then", "b"))
        .await
        .unwrap();
    // The runner holds the next prompt without a run until the running turn ends.
    assert_eq!(queued["state"], "pending", "{queued}");
    assert!(queued["submission_id"].is_string(), "{queued}");
    assert!(queued.get("run_id").is_none(), "{queued}");
    let key = owner().session_ref().unwrap();
    let started: Vec<_> = f
        .runner
        .store
        .events_after(&key, None, 1000)
        .unwrap()
        .into_iter()
        .map(|(_, event)| event)
        .filter(|event| matches!(event["event"].as_str(), Some("run_started" | "delivered")))
        .collect();
    assert_eq!(started.len(), 2, "{started:?}");
    assert!(
        started
            .iter()
            .all(|event| { event["run_id"] == first["run_id"] || event["ref"] == first["run_id"] }),
        "{started:?}"
    );
    f.host.answer(&f.host.only(), "first done");
    f.observe(&key).await;
    f.observe(&key).await;
    let next = f
        .call(&owner(), "session.send_status", json!({"send_id": "b"}))
        .await
        .unwrap();
    assert_eq!(next["state"], "active", "{next}");
    assert!(next["run_id"].is_string(), "{next}");
    let log: Vec<Value> = f
        .runner
        .store
        .events_after(&key, None, 1000)
        .unwrap()
        .into_iter()
        .map(|(_, event)| event)
        .filter(|event| {
            matches!(
                event["event"].as_str(),
                Some("run_started" | "run_ended" | "delivered")
            )
        })
        .collect();
    let at = |kind: &str, run: &Value| {
        log.iter()
            .position(|event| {
                event["event"] == kind && (event["run_id"] == *run || event["ref"] == *run)
            })
            .unwrap_or_else(|| panic!("no {kind} for {run}: {log:?}"))
    };
    let ended = at("run_ended", &first["run_id"]);
    assert!(ended < at("delivered", &next["run_id"]), "{log:?}");
    assert!(ended < at("run_started", &next["run_id"]), "{log:?}");
    let mut busy = false;
    for event in &log {
        match event["event"].as_str() {
            Some("run_started") => busy = true,
            Some("run_ended") => busy = false,
            _ => {}
        }
    }
    assert!(busy, "a one-flag follower ends idle: {log:?}");
}

/// A cursor one session handed out is refused by another as a cursor the runner doesn't
/// hold, even where its position falls inside the other session's range of events.
#[tokio::test]
async fn a_cursor_from_another_session_is_one_the_runner_does_not_hold() {
    let f = fixture();
    let mut other = owner();
    other.identity = BindIdentity::new(crate::runner::host::OPENCODE2, "s2");
    f.call(&owner(), "session.send", send("hello", "a"))
        .await
        .unwrap();
    let mut source = f
        .runner
        .subscribe(&owner(), &json!({"from": "start"}))
        .await
        .unwrap();
    let foreign = f.runner.poll(&mut source).unwrap()[0]["cursor"].clone();
    f.call(&other, "session.send", send("hello", "b"))
        .await
        .unwrap();
    // The other session's own events come after the foreign cursor's position.
    f.call(&owner(), "session.send", send("again", "c"))
        .await
        .unwrap();
    let refused = f
        .runner
        .subscribe(&other, &json!({"from": foreign}))
        .await
        .map(|_| ())
        .unwrap_err();
    assert_eq!(refused.code, "cursor_expired");
    // The session that issued it still resumes from it.
    assert!(f
        .runner
        .subscribe(&owner(), &json!({"from": foreign}))
        .await
        .is_ok());
}
