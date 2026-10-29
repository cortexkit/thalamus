use thalamus_harness_module::{session_events::EVENT_NAMES, wire};

#[test]
fn manifest_exposes_only_events_get_to_flows() {
    let manifest = wire::manifest(None);

    assert_eq!(
        manifest.flow_operations,
        Some(vec!["events_get".to_owned()])
    );
    manifest
        .validate_flow_operations()
        .expect("flow operations must name declared management operations and provide flow scopes");
}

#[test]
fn session_event_manifest_declares_filter_headers() {
    let manifest = wire::manifest(None);
    let events = manifest.events.expect("session events must be declared");

    for name in EVENT_NAMES {
        let event = events
            .iter()
            .find(|event| event.name == name)
            .expect("each session event must be declared");
        assert_eq!(
            event.headers,
            vec!["session_ref".to_owned(), "agent".to_owned()],
            "{name}"
        );
    }
}
