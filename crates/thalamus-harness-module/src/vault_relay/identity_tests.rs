//! The module's identity never reaches a child it starts. The daemon supplies a
//! registration socket and, for the fallback path, a one-read launch-nonce pipe.
//! Either could let a child impersonate the module and read its vault credentials.
//! Each test starts an isolated module process, adopts the socket while retaining
//! it through launch, consumes the nonce, and starts a real production child path.
//! `/proc` reports the child's environment and open descriptors, including its
//! ancestor processes. None may hold the daemon's descriptors or their names;
//! hosts using the vault relay must hold only the relay's own credentials.

use super::stand_in::StandIn;
use super::{Relay, ADDRESS_ENV, HOSTED_MARKER, TOKEN_ENV};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use subc_os::registration_channel::{DAEMON_PID_ENV, REGISTRATION_FD_ENV, REGISTRATION_PIPE_ENV};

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

/// Adopt the registration and consume the nonce before spawning. Retain the returned
/// socket through inspection so descriptor-leak assertions cannot pass by closing it.
pub(crate) fn take_nonce() -> Option<Box<dyn subc_client_rs::ModuleStream>> {
    let channel = subc_client_rs::registration::adopt_channel()
        .expect("the daemon's registration channel is valid");
    assert!(
        channel.is_some(),
        "the daemon handed over a registration channel"
    );
    let nonce = subc_os::launch_nonce()
        .expect("the daemon's handoff is readable")
        .expect("the daemon handed over a nonce");
    assert_eq!(nonce.value(), NONCE);
    channel
}

/// A vault relay for this module process, in `data`, answering from a stand-in vault.
pub(crate) fn relay(data: &Path) -> Relay {
    Relay::start(data, StandIn::new(), crate::holder::secret::random_hex(32)).unwrap()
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

/// Capture the host and its ancestor processes, stopping before the module itself.
pub(crate) fn describe_launch(pid: u32) -> Value {
    let mut report = describe(pid);
    let mut ancestors = Vec::new();
    let mut current = pid;
    loop {
        let stat = std::fs::read_to_string(format!("/proc/{current}/stat")).unwrap();
        let parent: u32 = stat[stat.rfind(')').unwrap() + 1..]
            .split_whitespace()
            .nth(1)
            .unwrap()
            .parse()
            .unwrap();
        if parent == std::process::id() {
            break;
        }
        assert!(
            parent > 1,
            "the launched host lost its parent before inspection"
        );
        ancestors.push(describe(parent));
        current = parent;
    }
    report["ancestors"] = json!(ancestors);
    report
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
/// environment. Answers its report and the daemon descriptors' kernel identities.
fn run_module(test: &str) -> (Value, Vec<String>) {
    use subc_os::launch_nonce::LaunchNonceHandoff;
    let dir = tempfile::tempdir().unwrap();
    let report = dir.path().join("report.json");
    let handoff = LaunchNonceHandoff::new(NONCE).unwrap();
    use std::os::fd::AsRawFd;
    use subc_os::registration_channel::{registration_socketpair, ChildDescriptorSlots};
    let (registration, child_channel, registration_env) = registration_socketpair().unwrap();
    let handed = handoff.fd_env_value();
    let nonce_target = format!("pipe:[{}]", handed.split_once(':').unwrap().1);
    let registration_target =
        std::fs::read_link(format!("/proc/self/fd/{}", child_channel.as_raw_fd())).unwrap();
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
        .env(REGISTRATION_FD_ENV, registration_env)
        .env(DAEMON_PID_ENV, std::process::id().to_string())
        .env("SUBC_LAUNCH_NONCE_FD", &handed)
        .env("SUBC_LAUNCH_NONCE", NONCE)
        .env("SUBC_CONNECTION_FILE", "/run/subc/connection.json")
        .envs(configured_env());
    let mut slots = ChildDescriptorSlots::default();
    slots.nonce(handoff);
    slots.channel(child_channel).unwrap();
    slots.install(&mut command);
    let output = command.output().unwrap();
    assert!(
        output.status.success() && report.exists(),
        "the module process failed:\n{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let report = serde_json::from_slice(&std::fs::read(report).unwrap()).unwrap();
    drop(registration);
    (
        report,
        vec![nonce_target, registration_target.display().to_string()],
    )
}

/// The host holds the relay and nothing of the module's identity.
fn assert_holds_no_identity(report: &Value, targets: &[String], relay: bool) {
    let environment = report["environment"].as_object().unwrap();
    let leaked: Vec<&String> = environment
        .keys()
        .filter(|name| name.starts_with("SUBC_") || *name == "CLAUSTRUM_SUBC_CONNECTION")
        .collect();
    assert!(leaked.is_empty(), "the host holds {leaked:?}");
    if relay {
        for name in [ADDRESS_ENV, TOKEN_ENV] {
            assert!(environment.contains_key(name), "the host has no {name}");
        }
        assert_eq!(environment[HOSTED_MARKER.0], HOSTED_MARKER.1);
    }
    let descriptors: Vec<&str> = report["descriptors"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    for target in targets {
        assert!(
            !descriptors.contains(&target.as_str()),
            "a child holds the daemon's descriptor {target}: {descriptors:?}"
        );
    }
    for ancestor in report["ancestors"].as_array().into_iter().flatten() {
        let environment = ancestor["environment"].as_object().unwrap();
        for name in [
            REGISTRATION_FD_ENV,
            REGISTRATION_PIPE_ENV,
            "SUBC_LAUNCH_NONCE_FD",
        ] {
            assert!(
                !environment.contains_key(name),
                "a holder/keeper inherited {name}"
            );
        }
        let descriptors = ancestor["descriptors"].as_array().unwrap();
        for target in targets {
            assert!(
                !descriptors.contains(&json!(target)),
                "a holder/keeper inherited {target}"
            );
        }
    }
}

#[test]
fn a_started_opencode2_server_holds_no_daemon_identity() {
    let (report, inode) = run_module("vault_relay::identity_tests::opencode2_module");
    assert_holds_no_identity(&report, &inode, true);
}

#[test]
fn a_started_pi_head_holds_no_daemon_identity() {
    let (report, inode) = run_module("pi_hosted::tests::identity::pi_head_module");
    assert_holds_no_identity(&report, &inode, true);
}

#[test]
fn a_started_claude_code_and_its_keeper_hold_no_daemon_identity() {
    let (report, targets) = run_module("vault_relay::identity_tests::claude_code_module");
    assert_holds_no_identity(&report, &targets, false);
}

#[test]
fn a_compatibility_candidate_holds_no_daemon_identity() {
    let (report, targets) =
        run_module("vault_relay::identity_tests::compatibility_candidate_module");
    assert_holds_no_identity(&report, &targets, false);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "a module process that a_compatibility_candidate_holds_no_daemon_identity starts"]
async fn compatibility_candidate_module() {
    let Some(report) = report_path() else {
        return;
    };
    let _registration = take_nonce();
    let dir = tempfile::tempdir().unwrap();
    let pid_file = dir.path().join("candidate-pid");
    let release = dir.path().join("release");
    let candidate = crate::claude_code::process::tests::script(dir.path(), "candidate", &format!(
        "echo $$ > '{}'; while [ ! -f '{}' ]; do sleep 0.02; done; echo '{{\"placement\":\"restart\"}}'",
        pid_file.display(), release.display()));
    let running = dir.path().join("running");
    std::fs::write(&running, "the current build").unwrap();
    let check = crate::holder::digest::next_instance_adopts_with(
        dir.path(),
        &candidate,
        &running,
        std::time::Duration::from_secs(10),
        Default::default(),
    );
    let inspect = async {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        let pid = loop {
            if let Ok(pid) = std::fs::read_to_string(&pid_file) {
                if let Ok(pid) = pid.trim().parse() {
                    break pid;
                }
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the candidate never ran"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        };
        write_report(&report, describe_launch(pid));
        std::fs::write(release, "continue").unwrap();
    };
    let (answer, ()) = tokio::join!(check, inspect);
    answer.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "a module process that a_started_claude_code_and_its_keeper_hold_no_daemon_identity starts"]
async fn claude_code_module() {
    let Some(report) = report_path() else {
        return;
    };
    let _registration = take_nonce();
    let dir = tempfile::tempdir().unwrap();
    let executable = crate::claude_code::process::tests::script(
        dir.path(),
        "claude",
        "exec /bin/cat > /dev/null",
    );
    let spec = crate::claude_code::process::tests::script_spec(dir.path(), executable);
    let mut started = crate::claude_code::process::tests::start_script(&spec).await;
    let pid = started.process.identity().pid;
    settled(pid, "/bin/cat").await;
    write_report(&report, describe_launch(pid));
    let _ = started.child.start_kill();
    let _ = started.child.wait().await;
}

/// The module process for [`a_started_opencode2_server_holds_no_daemon_identity`]: it
/// starts the shared OpenCode 2 server as the module does, with the relay switched on,
/// against the OpenCode launcher's own stand-in server.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "a module process that a_started_opencode2_server_holds_no_daemon_identity starts"]
async fn opencode2_module() {
    let Some(report) = report_path() else {
        return;
    };
    let _registration = take_nonce();
    let dir = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(dir.path()).unwrap();
    let opencode = root.join("bin/opencode");
    std::fs::create_dir_all(opencode.parent().unwrap()).unwrap();
    thalamus_harness::test_support::write_executable(
        &opencode,
        include_bytes!("../../../thalamus-harness-opencode/src/host/fake_opencode.py").as_slice(),
    )
    .unwrap();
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
            fork_tools: false,
            worker_server: false,
            drain_max_minutes: crate::config::default_drain_max_minutes(),
            executable: opencode,
            plugin,
            loader: None,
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
        &crate::module_secrets::Secrets::stand_in(),
        &crate::health::Health::default(),
    )
    .await
    .relay
    .expect("the relay started");
    host.start_server()
        .await
        .unwrap_or_else(|error| panic!("the server did not start: {error}"));
    let pid = recorded_pid(&root.join("hosts"));
    write_report(&report, describe_launch(pid));
    host.shutdown().await;
    drop(relay);
}
