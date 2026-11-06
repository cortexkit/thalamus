use std::path::Path;
use thalamus_harness_module::{config::ModuleMode, wire};

#[test]
fn opencode_describe_unchanged() {
    assert_eq!(
        thalamus_harness_module::runner::describe()
            .to_string()
            .as_bytes(),
        include_bytes!("data/opencode-runner-describe.json")
    );
}

#[test]
fn instances_have_separate_data_store_config_and_pin_paths() {
    let root = Path::new("/data/cortexkit");
    let opencode = ModuleMode::OpenCode.paths(root);
    let pi = ModuleMode::PiHeads.paths(root);
    assert_eq!(pi.data, root.join("thalamus-pi"));
    assert_eq!(pi.store, root.join("thalamus-pi/store.db"));
    assert_eq!(pi.config, root.join("thalamus-pi/config.json"));
    assert_eq!(pi.pin, root.join("thalamus-pi/host-supervisor"));
    for (left, right) in [
        (&opencode.data, &pi.data),
        (&opencode.store, &pi.store),
        (&opencode.config, &pi.config),
        (&opencode.pin, &pi.pin),
    ] {
        assert_ne!(left, right);
    }
}

#[test]
fn pi_manifest_claims_no_opencode_reserved_capability() {
    let opencode = wire::manifest(None);
    let pi = wire::manifest_for(ModuleMode::PiHeads, None);
    assert_eq!(pi.module_id, "thalamus-pi");
    let pi = serde_json::to_value(pi).unwrap();
    let opencode = serde_json::to_value(opencode).unwrap();
    // Pi claims none of OpenCode's reserved services: it takes flow-scoped routes (for
    // its `events_get` flow operation), reads no project from a route's binding, and
    // serves its sessions' compaction provider.
    assert_eq!(
        pi["capabilities"]["provides"],
        serde_json::json!([
            subc_protocol::scope::FLOW_SCOPES_CAPABILITY,
            subc_protocol::scope::BIND_NO_PROJECT_CAPABILITY,
            cortexkit_role_compaction::COMPACTION_RUNNER_PROVIDES
        ])
    );
    assert!(!opencode["capabilities"]["provides"]
        .as_array()
        .unwrap()
        .is_empty());
    // The harness module serves its OpenCode 2 sessions' compaction provider too, which a
    // plan composer needs declared before it gives a session a compaction item.
    assert!(opencode["capabilities"]["provides"]
        .as_array()
        .unwrap()
        .contains(&serde_json::json!(
            cortexkit_role_compaction::COMPACTION_RUNNER_PROVIDES
        )));
    assert_eq!(pi["provides"].as_array().unwrap().len(), 1);
    // Its one role declaration is routing's runner slot for the `pi` harness, never the
    // OpenCode runner's.
    let declarations = pi["role_declarations"].as_object().unwrap();
    assert_eq!(declarations.keys().collect::<Vec<_>>(), ["routing/v1"]);
    assert_eq!(
        declarations["routing/v1"]["runner"]["harnesses"],
        serde_json::json!(["pi"])
    );
    assert_ne!(pi["role_declarations"], opencode["role_declarations"]);
    // Pi heads publish the same session events, under their own module id.
    assert_eq!(pi["events"], opencode["events"]);
    assert_eq!(pi["flow_operations"], serde_json::json!(["events_get"]));
}

#[test]
fn pi_storage_refuses_the_other_identity_and_directory_before_opening() {
    use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
    let root = tempfile::tempdir().unwrap();
    let mut ack = subc_protocol::ModuleHelloAckBody {
        negotiated_ver: 2,
        subc_ops: vec![],
        subc_capabilities: vec![],
        machine_id: None,
        storage: None,
    };
    for (id, directory) in [
        ("thalamus-harness", "thalamus-pi"),
        ("thalamus-pi", "thalamus-harness"),
    ] {
        let path = root.path().join(directory).join("store.db");
        ack.storage = Some(
            serde_json::to_value(StorageDescriptor {
                module_id: id.into(),
                storage_namespace: id.into(),
                isolation: Isolation::Module,
                backend: StorageBackend::Sqlite {
                    path: path.display().to_string(),
                },
            })
            .unwrap(),
        );
        assert!(wire::open_ledger_for(&ack, ModuleMode::PiHeads).is_err());
        assert!(!path.exists());
    }
}

#[test]
fn pi_catalog_has_only_its_own_backup_entries() {
    let dir = tempfile::tempdir().unwrap();
    assert_eq!(
        thalamus_harness_module::engram_catalog::write_pi_at_start_in(dir.path()),
        None
    );
    let bytes = std::fs::read(dir.path().join("engram-catalog.json")).unwrap();
    let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value["module_id"], "thalamus-pi");
    let entries = value["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 3);
    assert_eq!(
        entries
            .iter()
            .map(|entry| entry["entry_id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [
            "thalamus-pi/store",
            "thalamus-pi/store-high-water",
            "thalamus-pi/removals"
        ]
    );
    assert_eq!(entries[0]["path"], "store.db");
    assert_eq!(entries[2]["capture"], "after_databases");
    assert_eq!(
        thalamus_harness_module::engram_catalog::write_pi_at_start_in(dir.path()),
        None
    );
    assert_eq!(
        bytes,
        std::fs::read(dir.path().join("engram-catalog.json")).unwrap()
    );
}
