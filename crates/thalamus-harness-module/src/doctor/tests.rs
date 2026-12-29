use super::*;
use crate::harness_programs;
use cortexkit_doctor::CheckOutput;
use serde_json::{json, Value};
use tempfile::TempDir;

/// A new folder whose path can stand in a cause. macOS puts its usual temporary folder below a
/// long random name, which reads like a secret, and no cause carries such a value.
fn plain_folder() -> tempfile::TempDir {
    if cfg!(target_os = "macos") {
        tempfile::tempdir_in("/tmp").unwrap()
    } else {
        tempfile::tempdir().unwrap()
    }
}

fn rig() -> (TempDir, Paths) {
    let temp = plain_folder();
    // Characters that a SQLite URI must escape. Windows allows no `?` in a file name.
    let data_home = temp
        .path()
        .join(if cfg!(windows) { "data #%" } else { "data #?%" });
    let config_home = temp.path().join("config");
    let paths = Paths {
        store: data_home.join("cortexkit/thalamus-harness/store.db"),
        settings: config_home.join("cortexkit/thalamus-harness.jsonc"),
        data_home,
        config_home,
    };
    (temp, paths)
}

fn write(path: &Path, bytes: impl AsRef<[u8]>) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, bytes).unwrap();
}

fn deploy(paths: &Paths, value: Value) {
    write(&paths.root().join("config.json"), value.to_string());
}

fn deployment_findings(paths: &Paths, mode: Mode) -> Vec<Finding> {
    let mut findings = Vec::new();
    let settings = deployment::settings(paths, &mut findings);
    deployment::check(paths, settings.as_ref(), mode, &mut findings);
    CheckOutput::new(findings.clone()).unwrap();
    findings
}

fn ids(findings: &[Finding]) -> Vec<&str> {
    findings
        .iter()
        .map(|finding| finding.id().as_str())
        .collect()
}

fn value<'a>(finding: &'a Finding, name: &str) -> &'a EvidenceValue {
    finding
        .evidence()
        .iter()
        .find(|value| value.name() == name)
        .unwrap()
        .value()
}

fn assert_cause(finding: &Finding, code: &str, values: Value) {
    let cause = finding
        .causes()
        .iter()
        .find(|cause| {
            let json = cause.to_json_value();
            json["code"] == code && json["values"] == values
        })
        .unwrap_or_else(|| {
            panic!(
                "{} has no {code} with {values}: {finding:?}",
                finding.id().as_str()
            )
        });
    let list = match cause.module.as_deref() {
        Some("cortexkit-store") => cortexkit_store::CAUSES_JSON,
        Some("cortexkit-doctor") => cortexkit_doctor::CAUSES_JSON,
        None => include_str!("../../causes/thalamus-harness.json"),
        Some(module) => panic!("unexpected cause owner {module}"),
    };
    cortexkit_causes::CauseList::parse(list)
        .unwrap()
        .allows(cause)
        .unwrap();
}

#[test]
fn every_summary_fits_the_wire_limit() {
    let mut findings = Vec::new();
    for (id, _, summary) in FINDINGS {
        assert!(
            (1..=200).contains(&summary.chars().count()),
            "{id}: {summary}"
        );
        finding(&mut findings, id, vec![]);
    }
    assert_eq!(findings.len(), FINDINGS.len());
    CheckOutput::new(findings).unwrap();
}

#[test]
fn settings_only_reports_rules_beyond_the_schema() {
    let (_temp, paths) = rig();
    deploy(&paths, json!({"format": 2}));
    write(
        &paths.settings,
        r#"{"claude_code":{"enabled":false},"antigravity":{"enabled":false}}"#,
    );
    assert!(deployment_findings(&paths, Mode::Quick).is_empty());
    write(&paths.settings, r#"{"pi":{"enabled": "unset"}}"#);
    assert!(deployment_findings(&paths, Mode::Quick).is_empty());
    write(
        &paths.settings,
        r#"{"pi":{"env":{"NODE_OPTIONS":"VALUE_NOT_FOR_THE_REPORT"}}}"#,
    );
    let findings = deployment_findings(&paths, Mode::Quick);
    assert_eq!(ids(&findings), ["settings.invalid"]);
    assert_eq!(value(&findings[0], "field"), &code("pi.env"));
    assert_eq!(findings[0].summary(), "Third-Party Harnesses can't run its agents: the setting pi.env isn't allowed (variable selects executable code). Correct it in Alfonso Desktop's Settings.");
    assert_cause(
        &findings[0],
        "setting_unusable",
        json!({"setting":"pi.env", "effect":"not_started"}),
    );
    assert_eq!(
        value(&findings[0], "path"),
        &path_value(&paths.settings, PathCategory::Config)
    );
    assert!(!serde_json::to_string(&findings)
        .unwrap()
        .contains("VALUE_NOT_FOR_THE_REPORT"));
    write(
        &paths.settings,
        r#"{"claude_code":{"enabled":false},"antigravity":{"enabled":false},"pi":{"env":{"A_TEST_SETTING":"allowed"}}}"#,
    );
    assert!(deployment_findings(&paths, Mode::Quick).is_empty());
}

/// The longest setting name with the longest reason still fits the wire: a longer summary
/// would panic instead of being reported.
#[test]
fn the_longest_refused_setting_is_reported() {
    let (_temp, paths) = rig();
    write(
        &paths.settings,
        r#"{"opencode2":{"env":{"SUBC_CONNECTION_FILE":"x"}}}"#,
    );
    let mut findings = Vec::new();
    assert!(deployment::settings(&paths, &mut findings).is_none());
    assert!(findings[0]
        .summary()
        .contains("opencode2.env isn't allowed (variable names a vault connection or enrollment)"));
}

#[test]
fn deployment_none_and_invalid_are_distinct() {
    let (_temp, paths) = rig();
    // Claude Code and Antigravity need no install file, so they aren't part of this.
    write(
        &paths.settings,
        r#"{"claude_code":{"enabled":false},"antigravity":{"enabled":false}}"#,
    );
    assert_eq!(
        ids(&deployment_findings(&paths, Mode::Quick)),
        ["deployment.none"]
    );
    deploy(&paths, json!({"format": 1}));
    let findings = deployment_findings(&paths, Mode::Quick);
    assert_eq!(ids(&findings), ["deployment.invalid"]);
    assert_cause(&findings[0], "installation_damaged", Value::Null);
    deploy(&paths, json!({"format": 2}));
    assert!(deployment_findings(&paths, Mode::Quick).is_empty());
}

#[test]
fn unsupported_versions_are_typed_and_startup_keeps_its_first_refusal() {
    let (_temp, paths) = rig();
    write(
        &paths.settings,
        r#"{"claude_code":{"enabled":false},"antigravity":{"enabled":false}}"#,
    );
    let mut config = json!({"format": 2,
        "claude_code": {"version": "0.0.0", "executable": paths.root().join("claude")},
        "antigravity": {"version": "0.0.1", "executable": paths.root().join("antigravity")},
    });
    deploy(&paths, config.clone());
    let findings = deployment_findings(&paths, Mode::Quick);
    assert_eq!(ids(&findings), ["host.version_unsupported"]);
    assert_cause(
        &findings[0],
        "program_too_old",
        json!({"program":{"id":"claude-code", "name":"Claude Code"}, "version":"0.0.0"}),
    );
    assert_cause(
        &findings[0],
        "program_too_old",
        json!({"program":{"id":"antigravity", "name":"Antigravity"}, "version":"0.0.1"}),
    );
    assert_eq!(value(&findings[0], "count"), &count(2));
    assert_eq!(value(&findings[0], "harness_1"), &code("claude-code"));
    assert_eq!(
        value(&findings[0], "version_2"),
        &EvidenceValue::Version("0.0.1".into())
    );
    config["claude_code"]["executable"] = json!("relative");
    let startup = crate::config::Deployment::parse(config.to_string().as_bytes())
        .err()
        .unwrap();
    assert_eq!(startup.pointer, "/claude_code/version");
    assert_eq!(startup.reason, "Claude Code release is not supported");
    deploy(&paths, config.clone());
    assert_eq!(
        ids(&deployment_findings(&paths, Mode::Quick)),
        ["deployment.invalid"]
    );
    config["claude_code"]["version"] = json!(crate::claude_code::process::PINNED_VERSION);
    config["claude_code"]["executable"] = json!(paths.root().join("claude"));
    let startup = crate::config::Deployment::parse(config.to_string().as_bytes())
        .err()
        .unwrap();
    assert_eq!(startup.pointer, "/antigravity/version");
    assert_eq!(startup.reason, "Antigravity release is not supported");
    config["antigravity"]["version"] = json!(crate::antigravity::PINNED_VERSION);
    deploy(&paths, config);
    assert!(deployment_findings(&paths, Mode::Quick).is_empty());
}

#[cfg(unix)]
#[test]
fn executable_check_uses_enabled_hosts_and_never_runs_the_program() {
    use std::os::unix::fs::PermissionsExt;

    let (_temp, paths) = rig();
    let root = paths.root();
    let claude = root.join("claude");
    let marker = root.join("ran-claude");
    let node = root.join("node-bin");
    let pi = root.join("pi");
    deploy(
        &paths,
        json!({"format": 2,
            "claude_code": {"version": crate::claude_code::process::PINNED_VERSION, "executable": claude},
            "pi": {"hosted_heads": {"pi": pi, "node": node}},
        }),
    );
    write(
        &claude,
        format!("#!/bin/sh\ntouch '{}'\n", marker.display()),
    );
    // Antigravity has no section here, so whether it is reported depends on this computer.
    write(&paths.settings, r#"{"antigravity":{"enabled":false}}"#);
    let findings = deployment_findings(&paths, Mode::Quick);
    assert_eq!(ids(&findings), ["host.executable_missing"]);
    assert_eq!(value(&findings[0], "count"), &count(3));
    assert_cause(
        &findings[0],
        "program_missing",
        json!({"program":{"id":"pi", "name":"Pi"}}),
    );
    assert_cause(
        &findings[0],
        "program_missing",
        json!({"program":{"id":"node", "name":"Node.js"}}),
    );
    assert_cause(
        &findings[0],
        "program_does_not_start",
        json!({"program":{"id":"claude-code", "name":"Claude Code"}}),
    );
    assert_eq!(
        value(&findings[0], "path_2"),
        &path_value(&node.join("node"), PathCategory::Data)
    );
    write(
        &paths.settings,
        r#"{"pi":{"enabled":false},"antigravity":{"enabled":false}}"#,
    );
    let findings = deployment_findings(&paths, Mode::Quick);
    assert_eq!(value(&findings[0], "count"), &count(1));
    assert_eq!(
        value(&findings[0], "version_1"),
        &EvidenceValue::Version(crate::claude_code::process::PINNED_VERSION.into())
    );
    fs::set_permissions(&claude, fs::Permissions::from_mode(0o700)).unwrap();
    assert!(deployment_findings(&paths, Mode::Quick).is_empty());
    assert!(!marker.exists());
}

#[test]
fn named_folders_missing_and_altered_are_separate_and_only_full_hashes() {
    let (_temp, paths) = rig();
    let plugin = paths.root().join("plugin-main");
    let loader = paths.root().join("plugin-loader");
    let signin = paths.root().join("plugin-signin");
    write(
        &paths.settings,
        r#"{"opencode2":{"enabled":false},"claude_code":{"enabled":false},"antigravity":{"enabled":false}}"#,
    );
    deploy(
        &paths,
        json!({"format": 2, "opencode2": {
            "executable": paths.root().join("opencode"), "plugin": plugin,
            "loader": loader, "hosts": {"plugins": [signin]},
        }}),
    );
    let findings = deployment_findings(&paths, Mode::Quick);
    assert_eq!(ids(&findings), ["plugin.folder_missing"]);
    assert_eq!(value(&findings[0], "count"), &count(2));
    for folder in [&plugin, &loader, &signin] {
        fs::create_dir(folder).unwrap();
    }
    assert!(deployment_findings(&paths, Mode::Quick).is_empty());
    assert!(deployment_findings(&paths, Mode::Full).is_empty());
    write(&plugin.join("code.js"), b"abc");
    write(
        &plugin.join("SHA256SUMS"),
        b"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad  code.js\n",
    );
    assert!(deployment_findings(&paths, Mode::Full).is_empty());
    write(&plugin.join("code.js"), b"changed");
    fs::create_dir(loader.join("SHA256SUMS")).unwrap();
    write(
        &signin.join("SHA256SUMS"),
        b"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad *absent\n",
    );
    assert!(deployment_findings(&paths, Mode::Quick).is_empty());
    let findings = deployment_findings(&paths, Mode::Full);
    assert_eq!(ids(&findings), ["plugin.folder_altered"]);
    assert_eq!(value(&findings[0], "count"), &count(3));
}

#[cfg(unix)]
#[test]
fn a_seal_cannot_read_a_file_outside_its_folder() {
    use std::os::unix::fs::symlink;

    let (_temp, paths) = rig();
    let plugin = paths.root().join("plugin");
    write(
        &paths.settings,
        r#"{"claude_code":{"enabled":false},"antigravity":{"enabled":false}}"#,
    );
    deploy(
        &paths,
        json!({"format": 2, "claude_code": {
            "executable": paths.root().join("claude"), "plugin": plugin,
            "version": crate::claude_code::process::PINNED_VERSION,
        }}),
    );
    write(&paths.root().join("outside"), b"abc");
    write(&plugin.join("inside"), b"abc");
    symlink("inside", plugin.join("inside-link")).unwrap();
    write(
        &plugin.join("SHA256SUMS"),
        b"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad  inside-link\n",
    );
    assert!(deployment_findings(&paths, Mode::Full).is_empty());
    for member in ["../outside", "link"] {
        write(
            &plugin.join("SHA256SUMS"),
            format!("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad  {member}\n"),
        );
        if member == "link" {
            symlink("../outside", plugin.join(member)).unwrap();
        }
        assert_eq!(
            ids(&deployment_findings(&paths, Mode::Full)),
            ["plugin.folder_altered"]
        );
    }
}

#[test]
fn machine_checks_reuse_launch_refusals_and_respect_enablement() {
    let temp = plain_folder();
    let machine = temp.path();
    let claude = machine.join("managed-settings.json");
    let opencode = machine.join("opencode").join("opencode.jsonc");
    let agent = machine.join("admin_settings.json");
    let check = |settings| {
        let mut findings = Vec::new();
        machine::check_at(
            &settings,
            || Ok(crate::opencode2::machine_config::Paths::under(machine)),
            || crate::claude_code::host::managed_settings::diagnose(&claude),
            || crate::antigravity::company::blocking(&agent),
            &mut findings,
        );
        findings
    };
    assert!(check(crate::settings::Settings::default()).is_empty());
    write(&claude, r#"{"disableAllHooks":false}"#);
    assert!(check(crate::settings::Settings::default()).is_empty());
    write(&opencode, "{}");
    write(&claude, r#"{"disableAllHooks":true}"#);
    write(&agent, r#"{"proxy":{"address":"http://proxy.example"}}"#);
    let findings = check(crate::settings::Settings::default());
    assert_eq!(
        ids(&findings),
        [
            "opencode.machine_config",
            "claude_code.managed_policy",
            "antigravity.managed_policy"
        ]
    );
    assert_eq!(
        value(&findings[0], "path"),
        &path_value(&opencode, PathCategory::Other)
    );
    // Whoever manages the computer reads which rule it is, also in a finding with a long path.
    assert!(findings[1].summary().contains("disableAllHooks"));
    assert!(findings[2].summary().contains("through a proxy"));
    assert_cause(
        &findings[0],
        "machine_settings_in_way",
        json!({"program":{"id":"opencode", "name":"OpenCode"}, "file":opencode}),
    );
    assert_cause(
        &findings[1],
        "company_forbids",
        json!({"program":{"id":"claude-code", "name":"Claude Code"}, "rule":"disableAllHooks"}),
    );
    assert_cause(
        &findings[2],
        "company_forbids",
        json!({"program":{"id":"antigravity", "name":"Antigravity"}, "rule":"proxy"}),
    );
    // If the policy cannot be decoded, the check may refuse to start but cannot name a rule.
    write(&agent, "not JSON");
    let unreadable = check(crate::settings::Settings::default());
    assert_eq!(unreadable[2].id().as_str(), "antigravity.managed_policy");
    assert!(unreadable[2].causes().is_empty());
    let said = |program: &str, why: &str| machine::blocked(program, why);
    assert_eq!(
        said(
            "Claude Code",
            "managed setting disableAllHooks in /etc/c.json"
        )
        .unwrap(),
        "Claude Code chats can't start. Ask whoever manages this computer to change this: \
         managed setting disableAllHooks in /etc/c.json"
    );
    let long = said(
        "Claude Code",
        &format!("managed setting x in {}", "/é".repeat(200)),
    )
    .unwrap();
    assert!(long.chars().count() == 200 && long.contains("managed setting x in /é"));
    let disabled = crate::settings::parse(
        r#"{"opencode2":{"enabled":false},"claude_code":{"enabled":false},"antigravity":{"enabled":false}}"#,
    )
    .unwrap();
    assert!(check(disabled).is_empty());
}

#[cfg(unix)]
#[test]
fn permissions_report_broad_entries_and_never_offer_a_fix() {
    use std::os::unix::fs::{symlink, PermissionsExt};

    let (temp, paths) = rig();
    let root = paths.root();
    write(&paths.store, b"permissions-only fixture");
    let mode =
        |path: &Path, bits| fs::set_permissions(path, fs::Permissions::from_mode(bits)).unwrap();
    mode(root, 0o700);
    mode(&paths.store, 0o600);
    fs::create_dir(root.join("payer")).unwrap();
    mode(&root.join("payer"), 0o710);
    symlink(temp.path(), root.join("holders")).unwrap();
    let check = || {
        let mut findings = Vec::new();
        permissions::check(&paths, &mut findings).unwrap();
        findings
    };
    assert!(check().is_empty());
    mode(&paths.store, 0o604);
    mode(&root.join("payer"), 0o720);
    let findings = check();
    assert_eq!(ids(&findings), ["data.permissions"]);
    assert_cause(&findings[0], "others_can_read", json!({"folder":root}));
    assert_eq!(value(&findings[0], "count"), &count(2));
    assert_eq!(
        value(&findings[0], "folder"),
        &path_value(root, PathCategory::Data)
    );
    assert_eq!(findings[0].fix().class(), cortexkit_doctor::FixClass::None);
    assert!(!findings[0].fix().needs_stop());
    assert!(findings[0].fix().plan().is_none());
}

fn database(path: &Path, versions: &[(&str, u32)]) {
    use rusqlite::{params, Connection};

    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let db = Connection::open(path).unwrap();
    db.execute_batch("PRAGMA journal_mode=WAL; PRAGMA user_version=12345;
        CREATE TABLE cortexkit_schema_version (namespace TEXT PRIMARY KEY, version INTEGER NOT NULL);").unwrap();
    for (chain, version) in versions {
        db.execute(
            "INSERT INTO cortexkit_schema_version VALUES (?1, ?2)",
            params![chain, version],
        )
        .unwrap();
    }
    db.close().unwrap();
}

#[test]
fn a_wal_without_a_lease_skips_only_that_store() {
    let (_temp, paths) = rig();
    let check = || {
        let mut findings = Vec::new();
        store::check(&paths, &mut findings);
        findings
    };
    assert_eq!(ids(&check()), ["store.missing"]);
    let payer = thalamus_harness_runner::payer::store::path(paths.root());
    write(&paths.store, b"not SQLite");
    write(&payer, b"not SQLite either");
    write(&paths.store.with_file_name("store.db-wal"), [b'x'; 40]);
    write(&payer.with_file_name("payer.db-shm"), b"in use");
    let findings = check();
    assert_eq!(ids(&findings), ["store.in_use", "store.unreadable"]);
    let [cause] = findings[0].causes() else {
        panic!("{findings:?}")
    };
    assert_eq!(
        cause.to_json_value(),
        json!({"module":"cortexkit-doctor", "code":"not_checked_maybe_in_use", "group":"wait"})
    );
    assert_eq!(
        value(&findings[1], "store_1"),
        &path_value(&payer, PathCategory::Data)
    );
    assert!(!paths.store.with_file_name("store.db-shm").exists());
    assert!(!payer.with_file_name("payer.db-wal").exists());
}

/// A store that can't be read is a finding of its own, and everything else is still checked.
#[test]
fn a_damaged_store_is_a_finding_beside_the_others() {
    let (_temp, paths) = rig();
    let payer = thalamus_harness_runner::payer::store::path(paths.root());
    write(&paths.settings, r#"{"pi":{"env":{"NODE_OPTIONS":"x"}}}"#);
    deploy(&paths, json!({"format": 1}));
    // Cut off inside the header, another kind of file, and a store whose tables are gone.
    let whole = {
        database(&payer, &[("payer", 1)]);
        fs::read(&payer).unwrap()
    };
    let mut broken_tables = whole;
    broken_tables[100..].fill(0xff);
    for damaged in [&b"SQLite format 3\0"[..], &[b'x'; 4096], &broken_tables] {
        write(&paths.store, damaged);
        fs::remove_file(&payer).unwrap();
        database(&payer, &[("payer_runs", 3)]);
        let findings = paths.check(Mode::Quick).unwrap();
        CheckOutput::new(findings.clone()).unwrap();
        let found = ids(&findings);
        for id in [
            "store.unreadable",
            "store.schema_ahead",
            "settings.invalid",
            "deployment.invalid",
        ] {
            assert!(found.contains(&id), "{id} is missing from {found:?}");
        }
        let store = findings
            .iter()
            .find(|finding| finding.id().as_str() == "store.unreadable")
            .unwrap();
        assert_eq!(store.severity(), Severity::Error);
        assert_eq!(value(store, "count"), &count(1));
        assert_eq!(
            value(store, "store_1"),
            &path_value(&paths.store, PathCategory::Data)
        );
        assert_eq!(value(store, "reason_1"), &code("damaged"));
        assert_cause(
            store,
            "database_damaged",
            json!({"module":{"id": crate::MODULE_ID}}),
        );
    }
    // A folder in the file's place is something the system refuses to read as a file.
    fs::remove_file(&paths.store).unwrap();
    fs::create_dir(&paths.store).unwrap();
    let findings = paths.check(Mode::Quick).unwrap();
    let store = findings
        .iter()
        .find(|finding| finding.id().as_str() == "store.not_checked")
        .unwrap();
    let [cause] = store.causes() else {
        panic!("{store:?}")
    };
    assert_eq!(cause.to_json_value()["code"], "not_checked_unreadable");
}

/// The folder can't be looked into at all, so neither can its permissions be checked.
#[cfg(unix)]
#[test]
fn a_data_folder_that_cannot_be_read_does_not_end_the_check() {
    let (temp, paths) = rig();
    let elsewhere = temp.path().join("elsewhere");
    write(&elsewhere.join("store.db"), b"never read");
    fs::create_dir_all(paths.root().parent().unwrap()).unwrap();
    std::os::unix::fs::symlink(&elsewhere, paths.root()).unwrap();
    write(&paths.settings, r#"{"pi":{"env":{"NODE_OPTIONS":"x"}}}"#);
    let findings = paths.check(Mode::Quick).unwrap();
    assert!(ids(&findings).starts_with(&["store.unreadable", "settings.invalid"]));
    assert_eq!(value(&findings[0], "reason_1"), &code("not_readable"));
}

#[test]
fn main_and_payer_use_their_own_migration_versions_not_user_version() {
    let (_temp, paths) = rig();
    let check = || {
        let mut findings = Vec::new();
        store::check(&paths, &mut findings);
        findings
    };
    let payer = thalamus_harness_runner::payer::store::path(paths.root());
    database(&paths.store, &[("thalamus", 1), ("other_chain", 900)]);
    database(&payer, &[("payer", 2), ("payer_runs", 1)]);
    assert!(check().is_empty());
    fs::remove_file(&paths.store).unwrap();
    fs::remove_file(&payer).unwrap();
    database(&paths.store, &[("thalamus", 2)]);
    database(&payer, &[("payer_runs", 3)]);
    let findings = check();
    assert_eq!(ids(&findings), ["store.schema_ahead"]);
    assert_cause(
        &findings[0],
        "database_newer",
        json!({"module":{"id": crate::MODULE_ID}}),
    );
    assert_eq!(value(&findings[0], "count"), &count(2));
    assert_eq!(value(&findings[0], "chain_1"), &code("thalamus"));
    assert_eq!(value(&findings[0], "chain_2"), &code("payer_runs"));
    assert_eq!(value(&findings[0], "recorded_2"), &count(3));
    assert_eq!(value(&findings[0], "supported_2"), &count(1));
}

/// Claude Code and Antigravity run without an install file. Their chats' folders are then no
/// sign that one was lost, one copy on this computer is enough, and a missing one is only a
/// note.
#[test]
fn an_agent_that_is_not_installed_is_only_a_note() {
    use crate::harness_discovery::DiscoverableHarness::{Antigravity, ClaudeCode};
    let (_temp, paths) = rig();
    for folder in ["claude-code/sessions/one", "antigravity/one"] {
        std::fs::create_dir_all(paths.root().join(folder)).unwrap();
    }
    let missing: Vec<_> = [(ClaudeCode, "claude-code"), (Antigravity, "antigravity")]
        .into_iter()
        .filter(|(harness, _)| !harness_programs::any_copy(paths.root(), *harness))
        .map(|(_, name)| code(name))
        .collect();
    let findings = deployment_findings(&paths, Mode::Quick);
    let first = ids(&findings);
    match missing.len() {
        2 => assert_eq!(first, ["deployment.none"]),
        1 => assert_eq!(first, ["host.not_installed"]),
        _ => assert!(first.is_empty()),
    }
    deploy(&paths, json!({"format": 2}));
    let findings = deployment_findings(&paths, Mode::Quick);
    assert_eq!(findings.len(), usize::from(!missing.is_empty()));
    if let Some(note) = findings.first() {
        assert_eq!(ids(&findings), ["host.not_installed"]);
        assert_eq!(note.severity(), Severity::Info);
        for (n, name) in missing.iter().enumerate() {
            assert_eq!(value(note, &format!("harness_{}", n + 1)), name);
        }
    }
    write(
        &paths.settings,
        r#"{"claude_code":{"enabled":false},"antigravity":{"enabled":false}}"#,
    );
    assert!(deployment_findings(&paths, Mode::Quick).is_empty());
}

/// Chats on Pi need the person's Pi. A version that can't run is as good as none.
#[test]
fn a_missing_pi_is_a_finding_only_when_there_are_chats_on_it() {
    let (_temp, paths) = rig();
    write(
        &paths.settings,
        r#"{"claude_code":{"enabled":false},"antigravity":{"enabled":false}}"#,
    );
    let found = || ids(&deployment_findings(&paths, Mode::Quick)).join(" ");
    assert_eq!(found(), "deployment.none");
    fs::create_dir_all(paths.root().join("pi-sessions/one")).unwrap();
    assert_eq!(found(), "harness.pi_needed");
    deploy(&paths, json!({"format": 2}));
    assert_eq!(found(), "harness.pi_needed");
    write(
        &paths.settings,
        r#"{"claude_code":{"enabled":false},"antigravity":{"enabled":false},"pi":{"enabled":false}}"#,
    );
    assert_eq!(found(), "");
}

fn store_a_chat(database: &Path) {
    let connection = rusqlite::Connection::open(database).unwrap();
    connection
        .execute_batch(
            "CREATE TABLE IF NOT EXISTS session_v2 (id TEXT PRIMARY KEY);
             INSERT INTO session_v2 VALUES ('ses_one')",
        )
        .unwrap();
}

/// OpenCode is only named when a chat here needs it. Its folder alone is no such thing, since
/// its server starts without a chat.
#[test]
fn a_missing_opencode_is_a_finding_only_when_something_needs_it() {
    let (_temp, paths) = rig();
    let others_off = r#"{"claude_code":{"enabled":false},"antigravity":{"enabled":false}}"#;
    write(&paths.settings, others_off);
    deploy(&paths, json!({"format": 2}));
    let found = || ids(&deployment_findings(&paths, Mode::Quick)).join(" ");
    assert_eq!(found(), "");
    let database = paths
        .root()
        .join("opencode2-worker-server/data/opencode/opencode.db");
    fs::create_dir_all(database.parent().unwrap()).unwrap();
    let connection = rusqlite::Connection::open(&database).unwrap();
    connection
        .execute_batch("CREATE TABLE session_v2 (id TEXT PRIMARY KEY)")
        .unwrap();
    assert_eq!(found(), "");
    drop(connection);
    store_a_chat(&database);
    assert_eq!(found(), "harness.opencode_needed");
    // Also without the install file, which such a computer never had.
    fs::remove_file(paths.root().join("config.json")).unwrap();
    assert_eq!(found(), "harness.opencode_needed");
    write(
        &paths.settings,
        r#"{"claude_code":{"enabled":false},"antigravity":{"enabled":false},"opencode2":{"enabled":false}}"#,
    );
    assert_eq!(found(), "deployment.none");

    write(&paths.settings, others_off);
    fs::write(&database, "damaged").unwrap();
    assert_eq!(found(), "harness.opencode_needed", "there may be chats");
    fs::remove_file(&database).unwrap();
    assert_eq!(found(), "deployment.none");
    store_a_chat(&database);
    assert_eq!(found(), "harness.opencode_needed");

    // The module has found an OpenCode 1. The doctor starts no program to ask its version.
    let program = paths.root().join("person/opencode");
    write(&program, "OpenCode 1");
    let own = crate::opencode2::installed::own::Own::new(paths.root().to_owned());
    own.not_found(Some((&program, "1.19.5")));
    let findings = deployment_findings(&paths, Mode::Quick);
    assert_eq!(
        findings[0].summary(),
        "OpenCode 1.19.5 is too old for CortexKit. It needs OpenCode 2. Update it, or run `ck harness install opencode`, which leaves yours alone."
    );
    let may_run = || {
        deployment::may_run(
            paths.root(),
            crate::harness_discovery::DiscoverableHarness::OpenCode,
        )
    };
    assert!(!may_run(), "it counted as one that is here");
    // Another file is there since.
    write(&program, "OpenCode 2, perhaps");
    assert!(may_run());
    let findings = deployment_findings(&paths, Mode::Quick);
    assert!(!findings[0].summary().contains("too old"));
}

const BOTH_MISSING: [(crate::harness_discovery::DiscoverableHarness, bool); 2] = [
    (
        crate::harness_discovery::DiscoverableHarness::ClaudeCode,
        false,
    ),
    (
        crate::harness_discovery::DiscoverableHarness::Antigravity,
        false,
    ),
];

fn missing_findings(
    paths: &Paths,
    nothing_set_up: bool,
    found: &[(crate::harness_discovery::DiscoverableHarness, bool)],
) -> Vec<Finding> {
    let mut findings = Vec::new();
    deployment::report_missing(paths, nothing_set_up, found, &mut findings);
    CheckOutput::new(findings.clone()).unwrap();
    findings
}

fn record_sign_ins(paths: &Paths, age_ms: u64, claude_code: bool, antigravity: bool) {
    let note = json!({"at_ms": crate::now().0 - age_ms,
        "claude-code": claude_code, "antigravity": antigravity});
    write(
        &paths.root().join(crate::harness_sign_ins::FILE),
        note.to_string(),
    );
}

#[test]
fn a_missing_program_is_needed_only_when_the_file_says_yes() {
    let (_temp, paths) = rig();
    let unneeded = |why: &str| {
        let findings = missing_findings(&paths, false, &BOTH_MISSING);
        assert_eq!(ids(&findings), ["host.not_installed"], "{why}");
        assert_eq!(value(&findings[0], "count"), &count(2), "{why}");
        assert_eq!(
            ids(&missing_findings(&paths, true, &BOTH_MISSING)),
            ["deployment.none"],
            "{why}"
        );
    };
    unneeded("no file");
    record_sign_ins(&paths, 0, false, false);
    unneeded("the file says no");
    record_sign_ins(&paths, 8 * 24 * 60 * 60 * 1000, true, true);
    unneeded("older than a week");
    write(&paths.root().join(crate::harness_sign_ins::FILE), "{\"");
    unneeded("damaged");

    record_sign_ins(&paths, 0, true, true);
    // Also on a new computer, where nothing was ever set up.
    for nothing_set_up in [false, true] {
        let findings = missing_findings(&paths, nothing_set_up, &BOTH_MISSING);
        assert_eq!(
            ids(&findings),
            ["harness.claude_code_needed", "harness.antigravity_needed"]
        );
        for (finding, name) in findings.iter().zip(["claude-code", "antigravity"]) {
            assert_eq!(finding.severity(), Severity::Warning);
            assert_eq!(value(finding, "harness"), &code(name));
            let command = format!("`ck harness install {name}`");
            assert!(finding.summary().contains(&command), "{finding:?}");
        }
    }
    let here = BOTH_MISSING.map(|(harness, _)| (harness, true));
    assert!(missing_findings(&paths, false, &here).is_empty());
}

#[test]
fn each_missing_program_gets_one_finding_that_names_its_command() {
    let (_temp, paths) = rig();
    for (needed, first, other) in [
        ((true, false), "harness.claude_code_needed", "antigravity"),
        ((false, true), "harness.antigravity_needed", "claude-code"),
    ] {
        record_sign_ins(&paths, 0, needed.0, needed.1);
        for nothing_set_up in [false, true] {
            let findings = missing_findings(&paths, nothing_set_up, &BOTH_MISSING);
            assert_eq!(ids(&findings), [first, "host.not_installed"]);
            let note = &findings[1];
            assert_eq!(note.severity(), Severity::Info);
            assert_eq!(value(note, "harness_1"), &code(other));
            assert_eq!(note.summary().matches("ck harness install").count(), 1);
            let command = format!("`ck harness install {other}`");
            assert!(note.summary().contains(&command), "{note:?}");
        }
    }
    std::fs::remove_file(paths.root().join(crate::harness_sign_ins::FILE)).unwrap();
    let both = missing_findings(&paths, false, &BOTH_MISSING);
    assert_eq!(both[0].summary().matches("ck harness install").count(), 2);
}
