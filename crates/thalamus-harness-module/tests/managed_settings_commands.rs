use cortexkit_test_support::ckdev_binary;
use serde_json::{json, Value};
use std::{collections::BTreeMap, fs, path::Path, process::Command};
use thalamus_harness::process_identity::read_identity;
use thalamus_harness_module::{
    claude_code::process::PINNED_VERSION, holder_launch::digest::ALGORITHM,
};
use thalamus_holder::record::HolderRecord;

const LEGACY: &str = include_str!("fixtures/managed-settings-live-config-redacted.json");
const DEPLOYMENT: &str = include_str!("fixtures/managed-settings-live-deployment-expected.json");
const USER: &str = include_str!("fixtures/managed-settings-live-user-expected.jsonc");

fn files(root: &Path) -> BTreeMap<String, Vec<u8>> {
    fn visit(root: &Path, path: &Path, snapshot: &mut BTreeMap<String, Vec<u8>>) {
        for entry in fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            let name = path.strip_prefix(root).unwrap().to_str().unwrap();
            if entry.file_type().unwrap().is_dir() {
                snapshot.insert(format!("{name}/"), Vec::new());
                visit(root, &path, snapshot);
            } else {
                snapshot.insert(name.to_owned(), fs::read(&path).unwrap());
            }
        }
    }
    let mut snapshot = BTreeMap::new();
    visit(root, root, &mut snapshot);
    snapshot
}

fn command(subcommand: &str, candidate: &Path, holders: Option<&Path>) -> Value {
    let binary = ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus-harness"));
    let mut command = Command::new(&binary);
    command.arg(subcommand);
    if let Some(holders) = holders {
        command.arg("--holders").arg(holders);
    }
    let output = command
        .arg("--data")
        .arg(candidate)
        .env_remove("THALAMUS_HARNESS_CONFIG")
        .env("XDG_CONFIG_HOME", candidate.join("xdg"))
        .env("HOME", candidate)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{subcommand} must accept {}: {}",
        candidate.display(),
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

#[test]
fn staging_and_digest_commands_measure_legacy_settings_without_writing() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let plugin = root.join("plugin");
    fs::create_dir(&plugin).unwrap();
    fs::write(plugin.join("index.ts"), "// plugin content for digest").unwrap();
    let executable = root.join("opencode");
    fs::write(&executable, "OpenCode executable content for digest").unwrap();
    let holders = root.join("holders");
    fs::create_dir(&holders).unwrap();
    let identity = read_identity(std::process::id()).unwrap().unwrap();
    let record: HolderRecord = serde_json::from_value(json!({
        "version": 1, "host_id": "opencode2",
        "holder": {"identity": identity, "exe_digest": "image", "protocol": "thalamus-holder/1"},
        "keeper": {"identity": identity, "protocol": thalamus_holder::KEEPER_PROTOCOL},
        "host": {"identity": identity, "kind": "opencode2"},
        "control_endpoint": "127.0.0.1:1", "pin": "pinned-image",
        "launch_digest": "launch", "digest_algorithm": ALGORITHM,
        "plugin": {"digest": "old-plugin", "protocols_in_use": ["opencode2-plugin/1"]},
    }))
    .unwrap();
    let record_path = thalamus_holder::record::record_path(&holders, "opencode2");
    thalamus_holder::record::write_record(&record_path, &record).unwrap();

    let legacy = root.join("legacy");
    let converted = root.join("converted");
    for (fixture, candidate) in [(LEGACY, &legacy), (DEPLOYMENT, &converted)] {
        // The snapshot has Unix paths. On Windows an absolute path needs a drive, and Pi is
        // started from its JavaScript entry.
        #[cfg(windows)]
        let fixture = &fixture
            .replace("\"/example/", "\"C:/example/")
            .replace("/bin/pi\"", "/cli.js\"");
        let mut config: Value = serde_json::from_str(fixture).unwrap();
        // The snapshot predates the Claude release this build accepts. Point both copies
        // at the current release and replace redacted OpenCode paths with measurable files.
        config["claude_code"]["version"] = json!(PINNED_VERSION);
        config["claude_code"]["executable"] =
            json!(root.join(format!("claude-code-{PINNED_VERSION}/claude")));
        config["opencode2"]["executable"] = json!(executable);
        config["opencode2"]["plugin"] = json!(plugin);
        config["opencode2"]["loader"] = json!(plugin);
        config["opencode2"]["hosts"]["plugins"] = json!([plugin]);
        fs::create_dir(candidate).unwrap();
        fs::write(candidate.join("config.json"), config.to_string()).unwrap();
    }
    let user_path = |candidate: &Path| candidate.join("xdg/cortexkit/thalamus-harness.jsonc");
    fs::create_dir_all(user_path(&converted).parent().unwrap()).unwrap();
    fs::write(user_path(&converted), USER).unwrap();

    let before = files(root);
    let expected = command("stage-compatibility", &converted, Some(&holders));
    let actual = command("stage-compatibility", &legacy, Some(&holders));
    for decision in [&expected, &actual] {
        assert_eq!(decision["placement"], "restart", "{decision}");
        assert_eq!(
            decision["replaced"].as_array().unwrap().len(),
            1,
            "{decision}"
        );
    }
    assert_eq!(actual, expected);
    let expected = command("launch-digests", &converted, None);
    assert!(expected["hosts"]["opencode2"]["plugin"].is_string());
    assert_eq!(command("launch-digests", &legacy, None), expected);
    assert_eq!(files(root), before);

    fs::create_dir_all(user_path(&legacy).parent().unwrap()).unwrap();
    fs::write(user_path(&legacy), r#"{"opencode2":{"enabled":false}}"#).unwrap();
    let before = files(root);
    let overridden = command("stage-compatibility", &legacy, Some(&holders));
    assert_eq!(overridden["placement"], "terminal", "{overridden}");
    assert!(command("launch-digests", &legacy, None)["hosts"]["opencode2"].is_null());
    assert_eq!(files(root), before);
}
