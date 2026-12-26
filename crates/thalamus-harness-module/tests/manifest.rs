use thalamus_harness_module::{session_events::EVENT_NAMES, wire};

#[test]
fn manifest_exposes_only_its_two_reads_to_flows() {
    let manifest = wire::manifest(None);

    assert_eq!(
        manifest.flow_operations,
        Some(vec![
            "events_get".to_owned(),
            "diagnostics.findings".to_owned()
        ])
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
        let headers: &[&str] = match name {
            "turn_started" | "turn_ended" => &["session_ref", "agent", "run_id"],
            _ => &["session_ref", "agent"],
        };
        assert_eq!(event.headers, headers, "{name}");
        let summary = event.summary.as_deref().expect("a card needs its words");
        assert!(!summary.ends_with('.') && !summary.contains('_'), "{name}");
    }
}

/// The vault gives the module what it declares, so a person who removes a row on the Permissions
/// page can't cut every chat off from its login. It declares reading and nothing else.
#[test]
fn manifest_declares_to_the_vault_what_the_module_reads() {
    let manifest = serde_json::to_value(wire::manifest(None)).unwrap();
    assert_eq!(
        manifest["provider_declarations"],
        serde_json::json!({"claustrum": {"v": 1, "grants": [
            {"category": "llm-provider", "operation": "read"},
            {"category": "llm-gateway", "operation": "read"},
            {"category": "llm-runner", "operation": "read"},
        ]}})
    );
}

/// The CortexKit apps and `ck` show a module by its manifest's `display_name`, on their
/// Permissions pages among others. This module is shown as "Third-Party Harnesses",
/// and the name is on the manifest's wire form, where the daemon reads it.
#[test]
fn manifest_names_the_module_third_party_harnesses() {
    let manifest = wire::manifest(None);
    assert_eq!(
        manifest.display_name.as_deref(),
        Some("Third-Party Harnesses")
    );
    let wire_form = serde_json::to_value(&manifest).unwrap();
    assert_eq!(
        wire_form["display_name"], "Third-Party Harnesses",
        "{wire_form}"
    );
    // The project's own name, which the apps show under the display name.
    assert_eq!(manifest.module_name.as_deref(), Some("Thalamus"));
    assert_eq!(wire_form["module_name"], "Thalamus", "{wire_form}");
    // The harnesses it starts are other people's programs.
    assert_eq!(wire_form["hosts_third_party_code"], true, "{wire_form}");
}

/// Every management operation has wording the apps can present, and all operation
/// references point back to the operations the module actually declares.
#[test]
fn every_management_operation_has_a_title_description_and_valid_references() {
    use std::collections::BTreeSet;
    use subc_protocol::manifest::ProviderRole;

    let manifest = wire::manifest(None);
    let operations = manifest
        .provides
        .iter()
        .find_map(|role| match role {
            ProviderRole::ManagementSurface { operations, .. } => Some(operations),
            _ => None,
        })
        .expect("the module declares a management surface");
    let declared: BTreeSet<&str> = operations.iter().map(|op| op.name.as_str()).collect();
    assert_eq!(
        declared.len(),
        operations.len(),
        "operation names are unique"
    );
    assert_eq!(manifest.operation_titles.len(), declared.len());

    for operation in operations {
        let title = manifest
            .operation_titles
            .get(&operation.name)
            .unwrap_or_else(|| panic!("{} needs a title", operation.name));
        assert!(
            (1..=40).contains(&title.chars().count()),
            "{} title must contain 1 to 40 characters: {title:?}",
            operation.name
        );
        let description = operation
            .description
            .as_deref()
            .unwrap_or_else(|| panic!("{} needs a description", operation.name));
        assert!(
            !description.trim().is_empty(),
            "{} needs a non-empty description",
            operation.name
        );
    }

    for (id, group) in &manifest.operation_groups {
        for operation in &group.operations {
            assert!(
                declared.contains(operation.as_str()),
                "group {id} names undeclared operation {operation}"
            );
        }
    }
    for (name, dependencies) in &manifest.operation_requires {
        assert!(
            declared.contains(name.as_str()),
            "requirements use undeclared operation {name}"
        );
        for dependency in dependencies {
            assert!(
                declared.contains(dependency.as_str()),
                "{name} requires undeclared operation {dependency}"
            );
        }
    }
}
