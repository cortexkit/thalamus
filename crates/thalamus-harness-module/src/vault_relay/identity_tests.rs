//! The module's identity never reaches a host it starts. The daemon hands a module its
//! launch nonce through an inherited pipe (and, for now, a `SUBC_LAUNCH_NONCE` copy); a
//! host that inherited either could open routes as `reserved:thalamus-harness` and read
//! every credential the module reads. So each test here starts a module process the way
//! the daemon does (the test binary itself, running one ignored test), which reads its
//! nonce as a module start does, opens the vault relay, starts one host the way the
//! module does, and reports what that host holds: its variables and the targets of its
//! open descriptors, from `/proc`. The host must hold no `SUBC_` variable, no vault
//! connection setting, and no descriptor of the daemon's pipe, and must hold the relay.

use super::stand_in::StandIn;
use super::{Relay, ADDRESS_ENV, HOSTED_MARKER, TOKEN_ENV};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;

/// Where a module process started by [`run_module`] writes its report.
const REPORT_ENV: &str = "THALAMUS_TEST_IDENTITY_REPORT";
/// The nonce the stand-in daemon hands over.
const NONCE: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

/// The vault connection setting the module's own environment carries in these tests, as a
/// module whose configuration names one would pass it on.
pub(crate) fn configured_env() -> BTreeMap<String, String> {
    BTreeMap::from([(
        "CLAUSTRUM_SUBC_CONNECTION".to_owned(),
        "/vault/claustrum.json".to_owned(),
    )])
}

/// In a module process started by [`run_module`], where to write the report; `None` in
/// any other run, where the module-side test does nothing.
pub(crate) fn report_path() -> Option<PathBuf> {
    std::env::var_os(REPORT_ENV).map(PathBuf::from)
}

/// Read the nonce as a module start does, before anything is spawned.
pub(crate) fn take_nonce() {
    let nonce = subc_os::launch_nonce()
        .expect("the daemon's handoff is readable")
        .expect("the daemon handed over a nonce");
    assert_eq!(nonce.value(), NONCE);
}

/// A vault relay for this module process, in `data`, answering from a stand-in vault.
pub(crate) fn relay(data: &Path) -> Relay {
    Relay::start(data, StandIn::new()).unwrap()
}

/// What process `pid` holds: its variables' names and its open descriptors' targets.
pub(crate) fn describe(pid: u32) -> Value {
    let environ = std::fs::read(format!("/proc/{pid}/environ")).unwrap();
    let environment: BTreeMap<String, String> = environ
        .split(|byte| *byte == 0)
        .filter(|entry| !entry.is_empty())
        .filter_map(|entry| {
            let text = String::from_utf8_lossy(entry);
            let (name, value) = text.split_once('=')?;
            Some((name.to_owned(), value.to_owned()))
        })
        .collect();
    let descriptors: Vec<String> = std::fs::read_dir(format!("/proc/{pid}/fd"))
        .unwrap()
        .flatten()
        .filter_map(|entry| std::fs::read_link(entry.path()).ok())
        .map(|target| target.display().to_string())
        .collect();
    json!({"environment": environment, "descriptors": descriptors})
}

/// Wait until process `pid` runs `program` (a script's shell has exec'd it), so what it
/// holds no longer changes.
pub(crate) async fn settled(pid: u32, program: &str) {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
    loop {
        let running = std::fs::read(format!("/proc/{pid}/cmdline"))
            .map(|line| String::from_utf8_lossy(&line).contains(program))
            .unwrap_or(false);
        if running {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "process {pid} never ran {program}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

/// The process the launcher's one record in `inventory` names.
pub(crate) fn recorded_pid(inventory: &Path) -> u32 {
    let pids: Vec<u32> = std::fs::read_dir(inventory)
        .unwrap()
        .flatten()
        .filter_map(|entry| std::fs::read(entry.path()).ok())
        .filter_map(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
        .filter_map(|record| record["process"]["pid"].as_u64())
        .map(|pid| pid as u32)
        .collect();
    assert_eq!(pids.len(), 1, "the launcher recorded {pids:?}");
    pids[0]
}

pub(crate) fn write_report(path: &Path, report: Value) {
    std::fs::write(path, report.to_string()).unwrap();
}

/// Run the ignored test `test` as a module process the daemon started: the nonce pipe
/// inherited, the daemon's `SUBC_` variables set, and a vault connection setting in its
/// environment. Answers its report and the inode of the daemon's pipe.
fn run_module(test: &str) -> (Value, String) {
    use subc_os::launch_nonce::{LaunchNonceHandoff, LAUNCH_NONCE_FD_ENV};
    let dir = tempfile::tempdir().unwrap();
    let report = dir.path().join("report.json");
    let handoff = LaunchNonceHandoff::new(NONCE).unwrap();
    let handed = handoff.fd_env_value();
    let inode = handed.split_once(':').unwrap().1.to_owned();
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args([
            "--exact",
            test,
            "--ignored",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(REPORT_ENV, &report)
        .env("SUBC_MODULE_ID", crate::MODULE_ID)
        .env("SUBC_LAUNCH_NONCE", NONCE)
        .env("SUBC_CONNECTION_FILE", "/run/subc/connection.json")
        .env(LAUNCH_NONCE_FD_ENV, &handed)
        .envs(configured_env());
    handoff.install_last(&mut command);
    let output = command.output().unwrap();
    assert!(
        output.status.success() && report.exists(),
        "the module process failed:\n{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let report = serde_json::from_slice(&std::fs::read(report).unwrap()).unwrap();
    (report, inode)
}

/// The host holds the relay and nothing of the module's identity.
fn assert_holds_no_identity(report: &Value, inode: &str) {
    let environment = report["environment"].as_object().unwrap();
    let leaked: Vec<&String> = environment
        .keys()
        .filter(|name| name.starts_with("SUBC_") || *name == "CLAUSTRUM_SUBC_CONNECTION")
        .collect();
    assert!(leaked.is_empty(), "the host holds {leaked:?}");
    for name in [ADDRESS_ENV, TOKEN_ENV] {
        assert!(environment.contains_key(name), "the host has no {name}");
    }
    assert_eq!(environment[HOSTED_MARKER.0], HOSTED_MARKER.1);
    let pipe = format!("pipe:[{inode}]");
    let descriptors: Vec<&str> = report["descriptors"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(
        !descriptors.contains(&pipe.as_str()),
        "the host holds the daemon's nonce pipe {pipe}: {descriptors:?}"
    );
}

#[test]
fn a_started_opencode2_server_holds_no_daemon_identity() {
    let (report, inode) = run_module("vault_relay::identity_tests::opencode2_module");
    assert_holds_no_identity(&report, &inode);
}

#[test]
fn a_started_pi_head_holds_no_daemon_identity() {
    let (report, inode) = run_module("pi_hosted::tests::identity::pi_head_module");
    assert_holds_no_identity(&report, &inode);
}

/// The module process for [`a_started_opencode2_server_holds_no_daemon_identity`]: it
/// starts the shared OpenCode 2 server as the module does, with the relay switched on,
/// against the OpenCode launcher's own stand-in server.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "a module process that a_started_opencode2_server_holds_no_daemon_identity starts"]
async fn opencode2_module() {
    use std::os::unix::fs::PermissionsExt;
    let Some(report) = report_path() else {
        return;
    };
    take_nonce();
    let dir = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(dir.path()).unwrap();
    std::fs::write(
        root.join("config.json"),
        r#"{"vault_relay": {"enabled": true}}"#,
    )
    .unwrap();
    let opencode = root.join("bin/opencode");
    std::fs::create_dir_all(opencode.parent().unwrap()).unwrap();
    std::fs::copy(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../thalamus-harness-opencode/src/host/fake_opencode.py"),
        &opencode,
    )
    .unwrap();
    std::fs::set_permissions(&opencode, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::write(root.join("bin/options.json"), "{}").unwrap();
    let plugin = root.join("plugin");
    std::fs::create_dir_all(&plugin).unwrap();
    std::fs::write(plugin.join("server.mjs"), "export default {};").unwrap();
    // With the relay on, the server also loads the vault accessor plugin from its own
    // folder inside the plugin directory, as the staged plugin carries it.
    let accessor = plugin.join(crate::opencode2::VAULT_ACCESSOR_PLUGIN);
    std::fs::create_dir_all(&accessor).unwrap();
    std::fs::write(accessor.join("index.mjs"), "export default {};").unwrap();
    let (_, ledger) = crate::tests::open(&root.join("store.db"));
    let host = crate::opencode2::Opencode2Host::new(
        ledger,
        crate::opencode2::Config {
            executable: opencode,
            plugin,
            providers: json!({}),
            hosts: crate::opencode2::Hosts {
                env: configured_env(),
                ..Default::default()
            },
        },
        &root,
    );
    let relay = super::open_for_hosts(
        &root,
        || -> std::sync::Arc<dyn super::Vault> { StandIn::new() },
        Some(&host),
    )
    .unwrap()
    .expect("the configuration turns the relay on")
    .relay
    .expect("the relay started");
    host.set_link(crate::opencode2::PluginLink {
        url: "http://127.0.0.1:9".into(),
        token: "plugin-link-token".into(),
    });
    host.start_server()
        .await
        .unwrap_or_else(|error| panic!("the server did not start: {error}"));
    let pid = recorded_pid(&root.join("hosts"));
    write_report(&report, describe(pid));
    host.shutdown().await;
    drop(relay);
}
