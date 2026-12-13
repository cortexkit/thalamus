use crate::health::Health;
use crate::session_events::tests::{fixture, notice, stamp, viewer};
use serde_json::json;
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;

#[path = "turn_event_fetch_tests.rs"]
mod turn_event_fetch_tests;

#[test]
fn snapshot_and_health_do_not_wait_for_an_enqueue_blocked_on_the_writer() {
    let (_root, store, publisher) = fixture();
    let health = Arc::new(Health::default());
    health.session_events(&publisher);
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let writer = std::thread::spawn(move || {
        store
            .with_conn(|_| {
                entered_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                Ok(())
            })
            .unwrap();
    });
    entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    let enqueue = {
        let publisher = publisher.clone();
        std::thread::spawn(move || publisher.enqueue(notice()))
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while publisher.buffer.try_lock().is_ok() {
        assert!(
            std::time::Instant::now() < deadline,
            "enqueue never took the buffer"
        );
        std::thread::yield_now();
    }
    let (snapshot_tx, snapshot_rx) = std::sync::mpsc::channel();
    let report = std::thread::spawn(move || {
        snapshot_tx
            .send((publisher.snapshot(), health.report().2))
            .unwrap();
    });
    let result = snapshot_rx.recv_timeout(Duration::from_millis(100));
    // Release and join even on a failed assertion, so a regression cannot hang the suite.
    release_tx.send(()).unwrap();
    writer.join().unwrap();
    enqueue.join().unwrap();
    report.join().unwrap();
    let (snapshot, metrics) = result.expect("snapshot and health waited for the store writer");
    assert_eq!(
        snapshot,
        json!({"configured":true,"queued":0,"dropped_oldest":0,"published":0,"reason":null})
    );
    assert_eq!(metrics["components"]["session_events"], snapshot);
}

#[test]
fn events_get_is_management_only_and_tool_calls_are_refused() {
    let (_root, _store, publisher) = fixture();
    let n = notice();
    publisher.bodies.save(&n, crate::now().0).unwrap();
    let caller = stamp(Some("agent-a"), Some("flow"));
    let frame = |body: Value| {
        subc_protocol::Frame::build(
            subc_protocol::FrameType::Request,
            subc_protocol::Flags::new(false, subc_protocol::Priority::Passive, false),
            1,
            1,
            1,
            serde_json::to_vec(&body).unwrap(),
        )
        .unwrap()
    };
    let args = json!({"event_key":n.event_key,"event_name":n.event_name});
    let management = crate::wire::event_request(
        &frame(json!({"method":"events_get","params":args.clone()})),
        Some(&publisher),
        viewer(Some(&caller)),
    )
    .unwrap();
    let result: Value = serde_json::from_slice(&management.body).unwrap();
    assert_eq!(result["result"]["body"].as_str(), Some(n.body.as_str()));
    assert_eq!(result["result"]["digest"].as_str(), Some(n.digest.as_str()));

    let tool_error = crate::wire::event_request(
        &frame(json!({"name":"events_get","arguments":args})),
        Some(&publisher),
        viewer(Some(&caller)),
    )
    .unwrap_err();
    assert_eq!(tool_error.to_string(), "invalid event operation");

    let manifest = serde_json::to_value(crate::wire::manifest(None)).unwrap();
    let provides = manifest["provides"].as_array().unwrap();
    assert!(!provides.iter().any(|role| role["role"] == "tool_provider"));
    let manifest_text = serde_json::to_string(&manifest).unwrap();
    assert!(manifest_text.contains(subc_protocol::scope::FLOW_SCOPES_CAPABILITY));
    assert!(manifest_text.contains(subc_protocol::scope::SCOPE_WORKDIR_CAPABILITY));
    assert!(!manifest_text.contains(cortexkit_role_tool_provider::PROVIDES));
    assert_eq!(manifest["events"].as_array().unwrap().len(), 4);
    let management_role = provides
        .iter()
        .find(|role| role["role"] == "management_surface")
        .unwrap();
    assert!(management_role["operations"]
        .as_array()
        .unwrap()
        .iter()
        .any(|op| op["name"] == "events_get" && op["kind"] == "query"));
}

/// Compaction notices go to the provider on the session's own route
/// (`cortexkit-role-compaction`), so the bus event that carried them is gone.
#[test]
fn manifest_declares_no_compaction_bus_event() {
    let manifest = serde_json::to_value(crate::wire::manifest(None)).unwrap();
    assert!(!manifest["events"]
        .as_array()
        .unwrap()
        .iter()
        .any(|event| event["name"] == "compaction.advanced"));
}
