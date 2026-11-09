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

/// The CortexKit apps show a module by its manifest's `display_name`, on their
/// Permissions pages among others. This module is shown as "Agent Runner", and the name
/// is on the manifest's wire form, where the daemon reads it.
#[test]
fn manifest_names_the_module_agent_runner() {
    let manifest = wire::manifest(None);
    assert_eq!(manifest.display_name.as_deref(), Some("Agent Runner"));
    let wire_form = serde_json::to_value(&manifest).unwrap();
    assert_eq!(wire_form["display_name"], "Agent Runner", "{wire_form}");
}
