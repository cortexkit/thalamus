use super::*;
use crate::holder_launch::compat::Digests;
use serde_json::json;
use thalamus_holder::record::HolderRecord;

fn fixture() -> (tempfile::TempDir, HolderRecord, Compat) {
    let dir = crate::tests::module_data_dir();
    let identity = thalamus_harness::process_identity::read_identity(std::process::id())
        .unwrap()
        .unwrap();
    let record: HolderRecord = serde_json::from_value(json!({
        "version": 1, "host_id": "opencode2",
        "holder": {"identity": identity, "exe_digest": "image", "protocol": "thalamus-holder/1"},
        "keeper": {"identity": identity, "protocol": thalamus_holder::KEEPER_PROTOCOL},
        "host": {"identity": identity, "kind": "opencode2"},
        "control_endpoint": "127.0.0.1:1", "pin": "pinned-image",
        "launch_digest": "launch", "digest_algorithm": crate::holder_launch::digest::ALGORITHM,
        "plugin": {"digest": "plugin", "protocols_in_use": ["opencode2-plugin/1"]},
    }))
    .unwrap();
    let mut compat = Compat::this_build();
    compat.digests.insert(
        "opencode2".into(),
        Digests {
            algorithm: crate::holder_launch::digest::ALGORITHM.into(),
            launch: "launch".into(),
            plugin: "plugin".into(),
        }
        .into(),
    );
    (dir, record, compat)
}

fn save(dir: &Path, record: &HolderRecord) {
    record::write_record(&record::record_path(dir, &record.host_id), record).unwrap();
}

#[test]
fn staging_keeps_an_opencode_host_when_the_same_plugin_becomes_bundled() {
    use crate::{config::LaunchConfig, runtime_trees::RuntimeTree};
    use std::{fs, sync::Arc};

    let (dir, mut record, _) = fixture();
    let root = dir.path();
    let plugin = RuntimeTree::OpenCode2.prepare(root).unwrap();
    let placed = root.join("previous-version");
    fs::rename(&plugin, &placed).unwrap();
    let executable = root.join("opencode");
    fs::write(&executable, b"test executable").unwrap();
    let deployment = root.join("deployment.json");
    let mut card = json!({"format": 2, "opencode2": {"executable": executable, "plugin": placed}});
    let read = |card: &serde_json::Value| {
        fs::write(&deployment, card.to_string()).unwrap();
        LaunchConfig::read_for_offline(root, &deployment, &root.join("user.jsonc")).unwrap()
    };
    let old = read(&card);
    let digests = crate::opencode2::launch_digests(old.opencode2.as_ref().unwrap(), true).unwrap();
    record.launch_digest = digests.launch;
    record.plugin.digest = digests.plugin;
    record.plugin.path = Some(placed);
    record.relay_provisioned = true;
    let holders = root.join("holders");
    fs::create_dir(&holders).unwrap();
    save(&holders, &record);

    card["opencode2"].as_object_mut().unwrap().remove("plugin");
    let candidate = Arc::new(read(&card));
    assert_eq!(candidate.opencode2.as_ref().unwrap().plugin, plugin);
    let compat = crate::wire::start_compat(root, candidate);
    let decision = check(&holders, &compat).unwrap();
    assert_eq!(decision.placement, Placement::Restart);
    assert!(
        decision.flagged.is_empty() && decision.replaced.is_empty(),
        "{decision:?}"
    );
    assert!(
        !plugin.exists(),
        "offline compatibility must not extract the tree"
    );
}

#[test]
fn staging_reports_an_unmarked_relay_host_as_replaced_after_draining() {
    let (dir, mut record, mut compat) = fixture();
    compat.source = Some(crate::holder_launch::digest::source(
        dir.path(),
        std::sync::Arc::new(crate::config::LaunchConfig {
            opencode2: Some(
                serde_json::from_value(json!({"executable":"opencode", "plugin":"plugin"}))
                    .unwrap(),
            ),
            ..Default::default()
        }),
    ));
    assert!(!record.relay_provisioned, "old records have no marker");
    save(dir.path(), &record);
    let decision = check(dir.path(), &compat).unwrap();
    assert_eq!(decision.placement, Placement::Restart);
    assert_eq!(
        decision.replaced,
        ["drains, then replaced: opencode2: its launch has no usable vault relay capability"]
    );
    assert!(decision.flagged.is_empty());

    record.relay_provisioned = true;
    save(dir.path(), &record);
    let decision = check(dir.path(), &compat).unwrap();
    assert_eq!(decision.placement, Placement::Restart);
    assert!(decision.replaced.is_empty());
    assert!(decision.flagged.is_empty());
}

/// A candidate that would replace the held host (another plugin digest or digest
/// algorithm) allows a restart, naming the host replaced: its start replaces that host
/// alone, and every other host is kept. One that would adopt it with other launch settings
/// allows a restart too, naming it flagged; one that can't compute its own plugin digest
/// refuses the card; one that doesn't configure the host needs a terminal placement.
#[test]
fn staging_restarts_on_a_plugin_algorithm_or_launch_change_naming_what_it_replaces() {
    let (dir, record, mut compat) = fixture();
    save(dir.path(), &record);
    assert_eq!(
        check(dir.path(), &compat).unwrap().placement,
        Placement::Restart
    );
    for (field, placement) in [
        ("plugin", Placement::Restart),
        ("algorithm", Placement::Restart),
        ("launch", Placement::Restart),
        ("unmeasured plugin", Placement::Refused),
    ] {
        let mut changed = compat.clone();
        let digests = changed.digests.get_mut("opencode2").unwrap();
        match field {
            "plugin" => digests.plugin = Ok("new-plugin".into()),
            "launch" => digests.launch = Ok("new-launch".into()),
            "algorithm" => digests.algorithm = "new-algorithm".into(),
            _ => digests.plugin = Err("no plugin folder".into()),
        }
        let decision = check(dir.path(), &changed).unwrap();
        assert_eq!(decision.placement, placement, "{field}: {decision:?}");
        let replaced = usize::from(matches!(field, "plugin" | "algorithm"));
        assert_eq!(decision.replaced.len(), replaced, "{field}: {decision:?}");
        assert!(decision.digests.is_empty(), "{field}: {decision:?}");
        if replaced == 1 {
            assert!(decision.replaced[0].contains(field), "{decision:?}");
        }
        if field == "launch" {
            assert_eq!(decision.flagged.len(), 1, "{decision:?}");
        }
    }
    compat.digests.clear();
    let unconfigured = check(dir.path(), &compat).unwrap();
    assert_eq!(unconfigured.placement, Placement::Terminal);
    assert!(unconfigured.replaced.is_empty(), "{unconfigured:?}");
}

#[cfg(unix)]
#[test]
fn staging_restarts_with_an_on_demand_pi_session_missing_from_candidate_digests() {
    let (dir, opencode, mut compat) = fixture();
    save(dir.path(), &opencode);
    let pi = |id: &str, head: &str| {
        let mut record = opencode.clone();
        record.host_id = id.into();
        record.host.as_mut().unwrap().kind = "pi".into();
        record.pi = Some(record::PiEntry {
            head: head.into(),
            session_file: dir.path().join(format!("{head}.jsonl")),
            launch_token_hash: "token-hash".into(),
        });
        record.plugin.protocols_in_use = [crate::pi_head::open::plugin_protocol()].into();
        record
    };
    for head in ["example-head", "second-head"] {
        let record = pi(&format!("pi-{head}"), head);
        compat.digests.insert(
            record.host_id.clone(),
            Digests {
                algorithm: crate::holder_launch::digest::ALGORITHM.into(),
                launch: record.launch_digest.clone(),
                plugin: record.plugin.digest.clone(),
            }
            .into(),
        );
        save(dir.path(), &record);
    }
    let mut worker = pi(
        "pi-session.5eb34efbdf8b1cf470d72734b379550bf3185c25",
        "worker",
    );
    assert!(!compat.digests.contains_key(&worker.host_id));
    save(dir.path(), &worker);

    let decision = check(dir.path(), &compat).unwrap();
    assert_eq!(decision.placement, Placement::Restart, "{decision:?}");
    assert!(decision.digests.is_empty(), "{decision:?}");
    assert!(decision.replaced.is_empty(), "{decision:?}");
    assert!(decision.flagged.is_empty(), "{decision:?}");

    worker.holder.protocol = "future-holder".into();
    save(dir.path(), &worker);
    let decision = check(dir.path(), &compat).unwrap();
    assert_eq!(decision.placement, Placement::Terminal, "{decision:?}");
    assert!(decision.digests.is_empty(), "{decision:?}");
    assert_eq!(decision.protocols.len(), 1, "{decision:?}");
    assert!(decision.protocols[0].contains("holder protocol future-holder"));
}

/// A protocol the candidate doesn't serve needs a terminal placement, which ends every
/// holder before the candidate starts, rather than refusing the card.
#[test]
fn staging_routes_each_unserved_protocol_terminally_even_when_the_plugin_also_changes() {
    let (dir, record, compat) = fixture();
    for field in ["holder", "keeper", "plugin"] {
        let mut changed = record.clone();
        match field {
            "holder" => changed.holder.protocol = "future-holder".into(),
            "keeper" => changed.keeper.as_mut().unwrap().protocol = "future-keeper".into(),
            _ => {
                changed
                    .plugin
                    .protocols_in_use
                    .insert("future-plugin".into());
            }
        }
        changed.plugin.digest = "different".into();
        save(dir.path(), &changed);
        let decision = check(dir.path(), &compat).unwrap();
        assert_eq!(decision.placement, Placement::Terminal, "{field}");
        assert_eq!(decision.protocols.len(), 1, "{decision:?}");
    }
}

#[test]
fn staging_routes_an_unknown_plugin_protocol_inventory_terminally() {
    let (dir, mut record, compat) = fixture();
    record.plugin.protocols_in_use.clear();
    save(dir.path(), &record);
    let decision = check(dir.path(), &compat).unwrap();
    assert_eq!(decision.placement, Placement::Terminal);
    assert!(decision.protocols[0].contains("inventory is unknown"));
    assert!(decision.protocols[0].contains("terminal placement is required"));
}

#[test]
fn staging_accepts_supported_older_protocols_and_ignores_gone_records() {
    let (dir, mut record, mut compat) = fixture();
    record.holder.protocol = "older-holder".into();
    record.keeper.as_mut().unwrap().protocol = "older-keeper".into();
    record.plugin.protocols_in_use.insert("older-plugin".into());
    compat.holder_protocols.insert("older-holder".into());
    compat.keeper_protocols.insert("older-keeper".into());
    compat.plugin_protocols.insert("older-plugin".into());
    save(dir.path(), &record);
    assert_eq!(
        check(dir.path(), &compat).unwrap().placement,
        Placement::Restart
    );
    let mut child = std::process::Command::new("sh")
        .args(["-c", "read line"])
        .stdin(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let gone = thalamus_harness::process_identity::read_identity(child.id())
        .unwrap()
        .unwrap();
    drop(child.stdin.take());
    child.wait().unwrap();
    record.holder.identity = gone.clone();
    record.keeper.as_mut().unwrap().identity = gone.clone();
    record.host.as_mut().unwrap().identity = gone;
    record.holder.protocol = "unsupported".into();
    record.plugin.digest = "different".into();
    save(dir.path(), &record);
    assert_eq!(
        check(dir.path(), &compat).unwrap().placement,
        Placement::Restart
    );
}

#[cfg(unix)]
#[test]
fn staging_reads_only_records_never_the_store_or_a_secret_and_writes_nothing() {
    let (dir, record, compat) = fixture();
    let holders = dir.path().join("holders");
    std::fs::create_dir(&holders).unwrap();
    save(&holders, &record);
    // Opening either FIFO to read would block: neither has a writer. The decision
    // must finish using only the record, including when the holder cannot be reached.
    for path in [
        dir.path().join("store.db"),
        holders.join("opencode2.secret"),
    ] {
        assert!(std::process::Command::new("mkfifo")
            .arg(path)
            .status()
            .unwrap()
            .success());
    }
    let before = std::fs::read(holders.join("opencode2.json")).unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let read = holders.clone();
    std::thread::spawn(move || {
        let _ = tx.send(check(&read, &compat));
    });
    assert_eq!(
        rx.recv_timeout(std::time::Duration::from_secs(2))
            .expect("the decision opened a FIFO instead of reading only holder records")
            .unwrap()
            .placement,
        Placement::Restart
    );
    assert_eq!(
        std::fs::read(holders.join("opencode2.json")).unwrap(),
        before
    );
    assert_eq!(std::fs::read_dir(&holders).unwrap().count(), 2);
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 2);
}
