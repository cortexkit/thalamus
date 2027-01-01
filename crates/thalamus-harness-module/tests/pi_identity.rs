//! The module's one identity: Pi heads are hosted by `thalamus-harness` beside OpenCode 2
//! and Claude Code sessions, under one manifest, one managed store and one backup catalog.
use thalamus_harness_module::wire;

/// The manifest declares what every hosted harness needs: flow-scoped routes (for the
/// `events_get` and `diagnostics.findings` flow operations), workdir scopes, routes that bind no project (a Pi
/// head's folder comes from Pi), and the compaction provider's runner surface. The
/// manifest also declares the internal agent-data move participant and offline doctor.
/// It names the operator app, because a person deletes a kept part of a chat from there.
/// Understanding personal scopes and confinement is independent of `personal_chats.enabled`.
#[test]
fn the_manifest_is_the_union_of_every_hosted_harness() {
    let manifest = wire::manifest(None);
    assert_eq!(manifest.module_id, "thalamus-harness");
    let manifest = serde_json::to_value(manifest).unwrap();
    let provides = [
        subc_protocol::scope::FLOW_SCOPES_CAPABILITY,
        subc_protocol::scope::SCOPE_WORKDIR_CAPABILITY,
        subc_protocol::scope::SCOPE_ON_BEHALF_OF_CAPABILITY,
        subc_protocol::scope::BIND_NO_PROJECT_CAPABILITY,
        "scope-personal/v1",
        "peer-confined/v1",
        cortexkit_role_llm_runner::SESSION_READ_DIRECT_CAPABILITY,
        cortexkit_role_compaction::COMPACTION_RUNNER_PROVIDES,
        cortexkit_role_agent_data::PROVIDES,
        "doctor/v1",
        subc_protocol::peer::PEER_BUILD_CAPABILITY,
        subc_protocol::peer::OPERATOR_APP_CAPABILITY,
        subc_protocol::session::ACCEPTING_DRAIN_CAPABILITY,
    ];
    assert_eq!(
        manifest["capabilities"]["provides"],
        serde_json::json!(provides)
    );
    assert_eq!(manifest["provides"].as_array().unwrap().len(), 2);
    // One routing runner entry lists every harness that follows routing's account choice.
    let declarations = manifest["role_declarations"].as_object().unwrap();
    assert_eq!(declarations.keys().collect::<Vec<_>>(), ["routing/v1"]);
    assert_eq!(
        declarations["routing/v1"]["runner"]["harnesses"],
        serde_json::json!(["opencode2", "pi", "claude-code", "antigravity"])
    );
    assert_eq!(
        declarations["routing/v1"]["runner"]["default_harness"],
        "opencode2"
    );
    assert_eq!(
        manifest["flow_operations"],
        serde_json::json!(["events_get", "diagnostics.findings"])
    );
}

/// A storage descriptor for another module is refused before anything is opened, so a
/// store another module owns is never written under this module's identity.
#[test]
fn storage_of_another_module_is_refused_before_opening() {
    use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
    let root = tempfile::tempdir().unwrap();
    let mut ack = subc_protocol::ModuleHelloAckBody {
        resume_token: None,
        negotiated_ver: 2,
        subc_ops: vec![],
        subc_capabilities: vec![],
        machine_id: None,
        storage: None,
    };
    let path = root.path().join("another-module").join("store.db");
    ack.storage = Some(
        serde_json::to_value(StorageDescriptor {
            module_id: "another-module".into(),
            storage_namespace: "another-module".into(),
            isolation: Isolation::Module,
            backend: StorageBackend::Sqlite {
                path: path.display().to_string(),
            },
        })
        .unwrap(),
    );
    assert!(wire::open_ledger(&ack).is_err());
    assert!(!path.exists());
}

/// The module writes one backup catalog, under its own id, whatever harnesses it hosts.
#[test]
fn the_backup_catalog_is_the_modules_own() {
    let dir = tempfile::tempdir().unwrap();
    assert_eq!(
        thalamus_harness_module::engram_catalog::write_at_start_in(dir.path()),
        None
    );
    let bytes = std::fs::read(dir.path().join("engram-catalog.json")).unwrap();
    let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value["module_id"], "thalamus-harness");
    let entries = value["entries"].as_array().unwrap();
    assert_eq!(
        entries
            .iter()
            .map(|entry| entry["entry_id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [
            "thalamus-harness/store",
            "thalamus-harness/payer",
            "thalamus-harness/store-high-water",
            "thalamus-harness/removals",
            "thalamus-harness/closed-history",
            "thalamus-harness/closed-history-leases"
        ]
    );
}

/// Each hosted Pi head has its own agent folder in the module's data folder.
#[test]
fn a_hosted_pi_agent_folder_is_in_the_data_folder() {
    let root = std::path::Path::new("/data/cortexkit/thalamus-harness");
    assert_eq!(
        thalamus_harness_module::pi_hosted::agent_folder(root, "example-head"),
        root.join("pi-heads/example-head/agent")
    );
}
