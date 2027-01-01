//! Restart survival against the module as production runs it. These cases kill,
//! restart or drain the module, or shut down its daemon. The in-process rigs can't run
//! them: they stop the server on a restart. This rig instead runs the module as a child of the pinned daemon,
//! with the daemon carrying the module's containment across a restart (`carry_containment:
//! true` in `subc.jsonc`) and the module's own `carry_containment` setting on to match.
//!
//! The test's data folder holds everything the rig starts from it: the daemon's
//! configuration, runtime and data folders, and the copy of the module executable the
//! daemon launches. The module starts its helper processes by re-executing its own image:
//! today the host supervisor, and in the design the holder that keeps a host across a
//! module restart and the keeper that is the host's parent. On Linux they re-execute
//! `/proc/self/exe`, so a process whose executable is that copy belongs to this test and
//! to nothing else on the machine. The rig finds the module that way, and the cleanup
//! signals only such processes.
//!
//! What a run needs, which the restart-survival step of
//! `probes/harness-llm-runner-conformance/linux-kit.sh` stages:
//! - `THALAMUS_SUBCONSCIOUS_ROOT`: a subconscious checkout at the daemon pin in
//!   `Cargo.toml`, and optionally `THALAMUS_SUBCONSCIOUS_BIN`, its `ck-subc` build;
//! - `THALAMUS_OPENCODE2_BIN`: OpenCode 2.6.7, 2.6.6, 2.6.5, 2.6.4, 2.6.3, 2.6.2, 2.6.1, 2.6.0, 2.5.1, 2.5.0, 2.4.6, 2.4.5, 2.4.4, 2.4.3, 2.4.2, 2.4.1 or 2.3.2;
//! - `THALAMUS_CLAUDE_CODE_BIN`: use a supported Claude Code staged by `probes/claude-code-linux/fetch.sh`;
//! - `PI_BIN`: the Pi pinned by `pi-extension/thalamus/package.json`.
//!
//! The file builds only with the `restart-survival-real` feature (see this crate's
//! `Cargo.toml`), so no other test run starts these cases. macOS stages the same accepted
//! hosts through `probes/macos-hosts/fetch.sh` and uses the daemon's carried process group.
#![cfg(any(target_os = "linux", target_os = "macos"))]

use cortexkit_test_support::ckdev_binary;
use serde_json::{json, Value};
use std::{
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::OnceLock,
    time::Duration,
};
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{authenticate_client, connection_file, read_frame, write_frame};
use thalamus_harness::process_identity::{
    proven_gone, read_identity, signal_child, signal_process, ProcessIdentity, KILL, TERM,
};
use thalamus_harness_module::MODULE_ID;
use thalamus_holder::{
    holders_dir,
    record::{read_record, record_path, ExitReason, HolderRecord},
};
use tokio::{
    net::TcpStream,
    time::{sleep, timeout, Instant},
};

#[path = "support/pinned_daemon.rs"]
mod pinned_daemon;
#[path = "support/process.rs"]
mod process;
#[path = "support/scratch.rs"]
mod scratch;

#[path = "restart_survival_real/pi_inventory.rs"]
mod pi_inventory;

#[path = "restart_survival_real/staging.rs"]
mod staging_cases;

#[path = "restart_survival_real/held_hosts.rs"]
mod held_hosts;

#[path = "restart_survival_real/daemon_shutdown.rs"]
mod daemon_shutdown;

#[path = "restart_survival_real/public_update.rs"]
mod public_update;

#[cfg(feature = "real-engram")]
#[path = "restart_survival_real/real_engram.rs"]
mod real_engram;

#[cfg(all(target_os = "linux", feature = "real-routing"))]
#[path = "restart_survival_real/real_routing.rs"]
mod real_routing;

#[cfg(all(target_os = "linux", feature = "real-routing"))]
#[path = "restart_survival_real/routing_rig.rs"]
mod routing_rig;

#[cfg(all(target_os = "linux", feature = "real-routing"))]
#[path = "restart_survival_real/real_approval.rs"]
mod real_approval;

#[cfg(all(target_os = "linux", feature = "real-routing"))]
#[path = "restart_survival_real/real_first_step.rs"]
mod real_first_step;

#[cfg(all(target_os = "linux", feature = "real-routing"))]
#[path = "restart_survival_real/real_outage.rs"]
mod real_outage;

#[cfg(target_os = "macos")]
#[path = "restart_survival_real/fleet.rs"]
mod staging_fleet;

#[cfg(target_os = "macos")]
#[path = "restart_survival_real/macos.rs"]
mod macos;

/// How long the daemon may take to start the module, and to start it again after a crash.
const MODULE_START: Duration = Duration::from_secs(60);
/// How long the daemon may take to shut down, ending the module's containment, before the
/// cleanup kills it.
const DAEMON_STOP: Duration = Duration::from_secs(30);

/// The real hosts the cases run, each checked to be the one release the module accepts.
struct Hosts {
    opencode2: PathBuf,
    claude_code: PathBuf,
    pi: PathBuf,
}

impl Hosts {
    /// The hosts the environment names, after asking each for its version. `scratch` is a
    /// folder for the private homes those checks run with, so none reads or writes the
    /// person's own.
    async fn staged(scratch: &Path) -> Self {
        let opencode2 = staged(
            "THALAMUS_OPENCODE2_BIN",
            "OpenCode 2.6.7, 2.6.6, 2.6.5, 2.6.4, 2.6.3, 2.6.2, 2.6.1, 2.6.0, 2.5.1, 2.5.0, 2.4.6, 2.4.5, 2.4.4, 2.4.3, 2.4.2, 2.4.1 or 2.3.2",
        );
        let reported = version(&opencode2, &scratch.join("opencode2"));
        assert!(
            matches!(
                reported.as_str(),
                "opencode v2.3.2"
                    | "opencode v2.4.1"
                    | "opencode v2.4.2"
                    | "opencode v2.4.3"
                    | "opencode v2.4.4"
                    | "opencode v2.4.5"
                    | "opencode v2.4.6"
                    | "opencode v2.5.0"
                    | "opencode v2.5.1"
                    | "opencode v2.6.0"
                    | "opencode v2.6.1"
                    | "opencode v2.6.2"
                    | "opencode v2.6.3"
                    | "opencode v2.6.4"
                    | "opencode v2.6.5"
                    | "opencode v2.6.6"
                    | "opencode v2.6.7"
            ),
            "{} reported {reported}",
            opencode2.display()
        );
        let claude_code = staged(
            "THALAMUS_CLAUDE_CODE_BIN",
            "supported Claude Code (stage with probes/claude-code-linux/fetch.sh)",
        );
        // The check the module's Claude Code host makes before its first session, under
        // the same private environment.
        thalamus_harness_module::claude_code::process::check_version(
            &claude_code,
            &scratch.join("claude-code"),
        )
        .await
        .unwrap_or_else(|error| panic!("{error}"));
        let pi = staged("PI_BIN", "the pinned Pi binary from pi-extension/thalamus");
        let manifest: Value =
            serde_json::from_str(include_str!("../../../pi-extension/thalamus/package.json"))
                .unwrap();
        let pinned_pi = manifest["devDependencies"]["@earendil-works/pi-coding-agent"]
            .as_str()
            .unwrap();
        // Exercise the pinned host, not one of the releases accepted for rollback.
        assert_eq!(
            version(&pi, &scratch.join("pi")),
            pinned_pi,
            "{}",
            pi.display()
        );
        Self {
            opencode2,
            claude_code,
            pi,
        }
    }
}

/// The absolute path of the program the variable `name` names.
fn staged(name: &str, what: &str) -> PathBuf {
    let path = std::env::var_os(name).unwrap_or_else(|| panic!("set {name} to {what}"));
    std::fs::canonicalize(&path)
        .unwrap_or_else(|error| panic!("{name}={}: {error}", Path::new(&path).display()))
}

/// What `program --version` prints, run with only `PATH` and a private `HOME` in `home`.
fn version(program: &Path, home: &Path) -> String {
    scratch::create_private_dir_all(home).unwrap();
    let output = Command::new(program)
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("HOME", home)
        .arg("--version")
        .stdin(Stdio::null())
        .output()
        .unwrap_or_else(|error| panic!("{} --version: {error}", program.display()));
    assert!(
        output.status.success(),
        "{} --version: {}: {}",
        program.display(),
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).trim().to_owned()
}

/// The test's data folder, and the pinned daemon running the module from it.
struct Rig {
    /// The test's data folder: everything below is this test's alone.
    root: PathBuf,
    /// The copy of the module executable the daemon launches, inside `root`.
    module_exe: PathBuf,
    hosts: Option<Hosts>,
    daemon: Option<Child>,
    private_node: Option<pi_inventory::PrivateNode>,
}

fn staged_module_exe() -> PathBuf {
    ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus-harness"))
}

impl Rig {
    /// Start the pinned daemon in a fresh data folder, running the module with
    /// the legacy combined config plus `carry_containment: true`. The current module
    /// converts it at startup, using the rig's private config home for the user file.
    async fn start(label: &str, module_config: Value) -> Self {
        Self::start_with_env(label, module_config, json!({})).await
    }

    /// [`Self::start`], with `module_env` added to the variables the daemon starts the
    /// module with. The module's `HOME` is the rig's `home` folder in any case: a hosted Pi
    /// head reads the person's Pi settings there.
    async fn start_with_env(label: &str, module_config: Value, module_env: Value) -> Self {
        Self::start_binary(label, module_config, module_env, None).await
    }

    async fn start_binary(
        label: &str,
        module_config: Value,
        module_env: Value,
        binary: Option<PathBuf>,
    ) -> Self {
        Self::start_binary_at(&scratch::scratch(label), module_config, module_env, binary).await
    }

    async fn start_binary_at(
        root: &Path,
        module_config: Value,
        module_env: Value,
        binary: Option<PathBuf>,
    ) -> Self {
        let hosts = Hosts::staged(&root.join("versions")).await;
        Self::start_configured(
            root,
            module_config,
            module_env,
            binary,
            Some(hosts),
            |_, _| {},
        )
        .await
    }

    async fn start_configured(
        root: &Path,
        module_config: Value,
        module_env: Value,
        binary: Option<PathBuf>,
        hosts: Option<Hosts>,
        configure: impl FnOnce(&mut Value, &Path),
    ) -> Self {
        Self::start_configured_with_store(
            root,
            module_config,
            module_env,
            binary,
            hosts,
            None,
            configure,
        )
        .await
    }

    async fn start_configured_with_store(
        root: &Path,
        module_config: Value,
        module_env: Value,
        binary: Option<PathBuf>,
        hosts: Option<Hosts>,
        config_store: Option<&Path>,
        configure: impl FnOnce(&mut Value, &Path),
    ) -> Self {
        let root = std::fs::canonicalize(root).unwrap();
        let daemon_exe = pinned_daemon_exe();
        let staged = binary.unwrap_or_else(staged_module_exe);
        for dir in [
            "bin",
            "home",
            "config/cortexkit",
            "runtime",
            "data",
            "cache",
            "state",
            "work-demo",
        ] {
            scratch::create_private_dir_all(&root.join(dir)).unwrap();
        }
        // The daemon launches this copy, so the module, and every holder and keeper that
        // re-executes its image, runs from inside the test's data folder.
        let module_exe = root.join("bin").join(staged.file_name().unwrap());
        thalamus_harness::test_support::write_executable(
            &module_exe,
            std::fs::File::open(&staged).unwrap(),
        )
        .unwrap();
        let scope_fixture = ckdev_binary(env!("CARGO_BIN_EXE_harness-native-fixture"));
        let fixture_exe = root.join("bin").join(scope_fixture.file_name().unwrap());
        thalamus_harness::test_support::write_executable(
            &fixture_exe,
            std::fs::File::open(scope_fixture).unwrap(),
        )
        .unwrap();
        let mut config = match module_config {
            Value::Object(config) => config,
            other => panic!("the module configuration is an object, not {other}"),
        };
        // Hosted launches put this Node first in their cleared PATH; config validation
        // forbids overriding that PATH. No other Pi launch route is configured in the rig.
        let private_node = config
            .get_mut("pi")
            .and_then(|pi| pi.get_mut("hosted_heads"))
            .map(|hosted| {
                let source = PathBuf::from(hosted["node"].as_str().expect("Node folder"));
                let node = pi_inventory::PrivateNode::create(&root, &source.join("node"));
                hosted["node"] = json!(node.folder());
                node
            });
        #[cfg(target_os = "macos")]
        if let Some(opencode) = config.get_mut("opencode2") {
            let source = PathBuf::from(opencode["plugin"].as_str().expect("plugin path"));
            let plugin = root.join("opencode2-plugin");
            assert!(Command::new("/bin/cp")
                .args(["-R", "-X"])
                .arg(source)
                .arg(&plugin)
                .status()
                .unwrap()
                .success());
            opencode["plugin"] = json!(plugin);
        }
        assert!(
            !config.contains_key("carry_containment"),
            "the rig sets carry_containment itself"
        );
        // The module's mirror of the daemon's setting below: with it on, a drain `restart`
        // keeps the hosts (src/drain.rs).
        config.insert("carry_containment".into(), Value::Bool(true));
        let harness_config = root.join("harness.json");
        std::fs::write(&harness_config, serde_json::to_vec_pretty(&config).unwrap()).unwrap();
        let head_plan = root.join("head-plan.json");
        std::fs::write(&head_plan, staging_cases::no_tools_plan().to_string()).unwrap();
        let mut env = match module_env {
            Value::Object(env) => env,
            other => panic!("the module's added variables are an object, not {other}"),
        };
        env.insert("THALAMUS_HARNESS_CONFIG".into(), json!(harness_config));
        env.insert("HOME".into(), json!(root.join("home")));
        env.insert("XDG_CONFIG_HOME".into(), json!(root.join("config")));
        env.insert("PATH".into(), json!(std::env::var("PATH").unwrap()));
        let mut daemon_config = json!({
                "version": 1,
                "storage": {"backend": "sqlite", "data_home": root.join("data")},
                "modules": {MODULE_ID: {
                    "program": module_exe,
                    "reserved": true,
                    "args": [],
                    "carry_containment": true,
                    "registration_channel": true,
                    "env": env,
                }, "claustrum": {
                    "program": fixture_exe, "reserved": true,
                    "env": {"FIXTURE_EVIDENCE": root.join("vault-metadata.json")},
                }, "prefrontal-core": {
                    "program": fixture_exe, "reserved": true,
                    "env": {"FIXTURE_EVIDENCE": root.join("scope-owner.json"), "FIXTURE_WORKDIR": root.join("work-demo"), "FIXTURE_HEAD_PLAN": head_plan},
                }},
        });
        #[cfg(feature = "real-engram")]
        {
            daemon_config["modules"]["engram"] = real_engram::module(&root);
        }
        configure(&mut daemon_config["modules"], &fixture_exe);
        std::fs::write(
            root.join("config/cortexkit/subc.jsonc"),
            serde_json::to_vec_pretty(&daemon_config).unwrap(),
        )
        .unwrap();
        let rig = Self {
            daemon: Some(Self::spawn_daemon(&root, &daemon_exe, config_store)),
            root,
            module_exe,
            hosts,
            private_node,
        };
        rig.wait_for_module_hello().await;
        rig
    }

    fn spawn_daemon(root: &Path, daemon_exe: &Path, config_store: Option<&Path>) -> Child {
        let mut command = Command::new(daemon_exe);
        if let Some(config_store) = config_store {
            command.arg("--config-store-root").arg(config_store);
        }
        command
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .env("HOME", root.join("home"))
            .env("XDG_CONFIG_HOME", root.join("config"))
            .env("XDG_DATA_HOME", root.join("data"))
            .env("XDG_RUNTIME_DIR", root.join("runtime"))
            .env("XDG_CACHE_HOME", root.join("cache"))
            .env("XDG_STATE_HOME", root.join("state"))
            .env("SUBC_PORT", "0")
            // A test daemon places nothing in the machine's cgroup tree. Its containment
            // is then the module's process group, the one the daemon keeps on macOS.
            .env("SUBC_CGROUP_PLACEMENT", "disabled")
            .current_dir(root)
            .stdin(Stdio::null())
            .stdout(
                std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(root.join("daemon.log"))
                    .unwrap(),
            )
            .stderr(
                std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(root.join("daemon.stderr"))
                    .unwrap(),
            );
        // Its own group, so nothing the test runner sends its group reaches the daemon
        // or the module.
        std::os::unix::process::CommandExt::process_group(&mut command, 0);
        process::set_test_child_umask(&mut command);
        command.spawn().unwrap()
    }

    fn assert_pis(&self, expected: &[ProcessIdentity]) {
        let node = self
            .private_node
            .as_ref()
            .expect("the rig configures hosted Pi");
        let observed = node.census(expected);
        let mut expected = expected.to_vec();
        expected.sort_by_key(|identity| identity.pid);
        assert_eq!(
            observed,
            expected,
            "not exactly the original Pis on {}",
            node.image_path().display()
        );
    }

    fn daemon_pid(&self) -> u32 {
        self.daemon.as_ref().unwrap().id()
    }

    /// The module the daemon runs now: the one process running the module's image whose
    /// parent is the daemon. Holders and keepers run the same image but are never the
    /// daemon's children.
    async fn module(&self) -> ProcessIdentity {
        self.module_other_than(None).await
    }

    /// The module the daemon runs once it is not `earlier`, waiting up to
    /// [`MODULE_START`] for the daemon to start it.
    async fn module_other_than(&self, earlier: Option<&ProcessIdentity>) -> ProcessIdentity {
        let deadline = Instant::now() + MODULE_START;
        loop {
            let modules: Vec<_> = processes_running(&self.module_exe)
                .into_iter()
                .filter(|(identity, parent)| {
                    *parent == self.daemon_pid() && Some(identity) != earlier
                })
                .map(|(identity, _)| identity)
                .collect();
            match modules.as_slice() {
                [module] => return module.clone(),
                [] => assert!(
                    Instant::now() < deadline,
                    "the daemon runs no module from {} after {MODULE_START:?}; see {}",
                    self.module_exe.display(),
                    self.root.join("daemon.log").display()
                ),
                more => panic!("the daemon runs more than one module: {more:?}"),
            }
            sleep(Duration::from_millis(50)).await;
        }
    }

    /// Wait until the daemon's catalog lists the module, which it does once the module's
    /// handshake has completed.
    async fn wait_for_module_hello(&self) {
        let deadline = Instant::now() + MODULE_START;
        let connection_file = self.root.join("runtime/subc-connection.json");
        while !connection_file.exists() {
            assert!(
                Instant::now() < deadline,
                "the daemon wrote no {}; see {}",
                connection_file.display(),
                self.root.join("daemon.stderr").display()
            );
            sleep(Duration::from_millis(25)).await;
        }
        let connection = connection_file::read(&connection_file).unwrap();
        let endpoint = &connection.endpoints[0];
        let mut consumer = timeout(
            Duration::from_secs(10),
            TcpStream::connect((endpoint.host.as_str(), endpoint.port)),
        )
        .await
        .unwrap()
        .unwrap();
        authenticate_client(&mut consumer, &connection, Duration::from_secs(2))
            .await
            .unwrap();
        for corr in 1.. {
            let catalog = rpc(&mut consumer, corr, json!({"op": "catalog.list"})).await;
            if catalog["modules"]
                .as_array()
                .is_some_and(|modules| modules.iter().any(|m| m["module_id"] == MODULE_ID))
            {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "the module did not complete its handshake: {catalog}"
            );
            sleep(Duration::from_millis(50)).await;
        }
    }

    /// A control connection to the daemon, authenticated with its connection file.
    async fn control(&self) -> TcpStream {
        let connection =
            connection_file::read(self.root.join("runtime/subc-connection.json")).unwrap();
        let endpoint = &connection.endpoints[0];
        let mut stream = timeout(
            Duration::from_secs(10),
            TcpStream::connect((endpoint.host.as_str(), endpoint.port)),
        )
        .await
        .unwrap()
        .unwrap();
        authenticate_client(&mut stream, &connection, Duration::from_secs(2))
            .await
            .unwrap();
        stream
    }

    /// The module's health as the daemon probes it now (`{status, detail, metrics}`), or
    /// the daemon's refusal while no module answers.
    async fn health(&self) -> Result<Value, String> {
        let mut control = self.control().await;
        request(
            &mut control,
            1,
            json!({"op": "supervisor.health_probe", "module_id": MODULE_ID}),
        )
        .await
    }

    /// Wait up to `seconds` until the module's health, as the daemon probes it, satisfies
    /// `done`, and answer it.
    async fn health_until(&self, what: &str, seconds: u64, done: impl Fn(&Value) -> bool) -> Value {
        let deadline = Instant::now() + Duration::from_secs(seconds);
        let mut last = Err(String::new());
        loop {
            if let Ok(health) = &last {
                if done(health) {
                    return health.clone();
                }
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for {what}; the module's health: {last:?}"
            );
            sleep(Duration::from_millis(500)).await;
            last = self.health().await;
        }
    }

    /// Enable or disable the module, as `ck module enable` and `ck module disable` do. The
    /// daemon answers once it has acted, which for a disable is after the module's drain,
    /// so the request runs on its own task and only a refusal is reported.
    async fn set_enabled(&self, enabled: bool) {
        let mut control = self.control().await;
        tokio::spawn(async move {
            let body =
                json!({"op": "supervisor.set_enabled", "module_id": MODULE_ID, "enabled": enabled});
            if let Err(refusal) =
                request_within(&mut control, 1, body, Duration::from_secs(300)).await
            {
                eprintln!("supervisor.set_enabled {enabled} was refused: {refusal}");
            }
        });
    }

    /// The module's data folder, once startup writes its backup catalog after opening
    /// the store. Pi attaches through its holder, with no discovery file.
    async fn module_data(&self) -> PathBuf {
        let deadline = Instant::now() + MODULE_START;
        loop {
            if let Some(catalog) = find_file(&self.root.join("data"), "engram-catalog.json", 5) {
                let root = catalog.parent().unwrap();
                assert!(!root.join("pi-heads.json").exists());
                assert!(!root.join("vault-relay/token").exists());
                return root.to_path_buf();
            }
            assert!(
                Instant::now() < deadline,
                "the module wrote no backup catalog under {}",
                self.root.join("data").display()
            );
            sleep(Duration::from_millis(100)).await;
        }
    }
}

impl Drop for Rig {
    /// Shut the daemon down, which ends the module's containment, then kill whatever still
    /// runs the module's image from this folder.
    fn drop(&mut self) {
        if let Some(mut daemon) = self.daemon.take() {
            let _ = signal_child(&mut daemon, TERM);
            let deadline = std::time::Instant::now() + DAEMON_STOP;
            while matches!(daemon.try_wait(), Ok(None)) && std::time::Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(50));
            }
            let _ = daemon.kill();
            let _ = daemon.wait();
        }
        for (identity, _) in processes_running(&self.module_exe) {
            eprintln!(
                "killing {} left running {identity:?}",
                self.module_exe.display()
            );
            let _ = signal_process(&identity, KILL);
        }
    }
}

/// The revision recorded in the workspace metadata for the test daemon.
fn pinned_revision() -> &'static str {
    static REVISION: OnceLock<String> = OnceLock::new();
    REVISION
        .get_or_init(|| {
            let output = Command::new(env!("CARGO"))
                .current_dir(env!("CARGO_MANIFEST_DIR"))
                .args(["metadata", "--locked", "--format-version", "1", "--no-deps"])
                .output()
                .expect("read the workspace daemon pin from cargo metadata");
            assert!(
                output.status.success(),
                "cargo metadata failed: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            let metadata: Value = serde_json::from_slice(&output.stdout)
                .expect("cargo metadata returned invalid JSON");
            metadata["metadata"]["subc-test-daemon"]["rev"]
                .as_str()
                .expect("workspace metadata omits the test daemon revision")
                .to_owned()
        })
        .as_str()
}

/// The daemon at the pin in `Cargo.toml`, after checking that the subconscious checkout
/// the tests build it from is at that commit.
fn pinned_daemon_exe() -> PathBuf {
    let checkout = pinned_daemon::subconscious_root();
    let head = Command::new("git")
        .arg("-C")
        .arg(&checkout)
        .args(["rev-parse", "HEAD"])
        .output()
        .unwrap();
    assert!(head.status.success(), "git rev-parse HEAD in {checkout:?}");
    assert_eq!(
        String::from_utf8_lossy(&head.stdout).trim(),
        pinned_revision(),
        "{} is not at the daemon pin in Cargo.toml",
        checkout.display()
    );
    ckdev_binary(pinned_daemon::build_ck_subc())
}

/// Every live process whose executable is `exe`, with its parent's pid. A zombie has no
/// executable link, so it is never listed.
fn processes_running(exe: &Path) -> Vec<(ProcessIdentity, u32)> {
    #[cfg(target_os = "macos")]
    {
        macos::processes_running(exe)
    }
    #[cfg(target_os = "linux")]
    {
        let mut found = Vec::new();
        for entry in std::fs::read_dir("/proc").unwrap().flatten() {
            let Some(pid) = entry
                .file_name()
                .to_str()
                .and_then(|n| n.parse::<u32>().ok())
            else {
                continue;
            };
            if std::fs::read_link(entry.path().join("exe")).ok().as_deref() != Some(exe) {
                continue;
            }
            if let (Some(parent), Ok(Some(identity))) = (parent_pid(pid), read_identity(pid)) {
                found.push((identity, parent));
            }
        }
        found
    }
}

/// The parent pid from `/proc/<pid>/stat`. The command name before it may hold spaces and
/// parentheses, so the fields are read after its last `)`: state, then the parent's pid.
#[cfg(target_os = "linux")]
fn parent_pid(pid: u32) -> Option<u32> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    stat.rsplit_once(')')?
        .1
        .split_whitespace()
        .nth(1)?
        .parse()
        .ok()
}

/// One request on the daemon's control channel and its correlated reply.
async fn rpc(stream: &mut TcpStream, corr: u64, body: Value) -> Value {
    request(stream, corr, body)
        .await
        .unwrap_or_else(|error| panic!("{error}"))
}

/// [`rpc`], answering the daemon's error reply as `Err` with its text.
async fn request(stream: &mut TcpStream, corr: u64, body: Value) -> Result<Value, String> {
    request_within(stream, corr, body, Duration::from_secs(30)).await
}

/// [`request`], waiting up to `wait` for the reply.
async fn request_within(
    stream: &mut TcpStream,
    corr: u64,
    body: Value,
    wait: Duration,
) -> Result<Value, String> {
    let request = Frame::build(
        FrameType::Request,
        Flags::new(false, Priority::Interactive, false),
        0,
        0,
        corr,
        serde_json::to_vec(&body).unwrap(),
    )
    .unwrap();
    write_frame(stream, &request).await.unwrap();
    let (frame_type, body) = timeout(wait, async {
        loop {
            let frame = read_frame(stream)
                .await
                .unwrap()
                .expect("the daemon closed the connection");
            if frame.header.corr == corr
                && matches!(frame.header.ty, FrameType::Response | FrameType::Error)
            {
                return (frame.header.ty, frame.body);
            }
        }
    })
    .await
    .expect("a reply from the daemon");
    if frame_type != FrameType::Response {
        return Err(String::from_utf8_lossy(&body).into_owned());
    }
    Ok(serde_json::from_slice(&body).unwrap())
}

/// The rig itself. The module runs as the pinned daemon's child, from the copy in the
/// test's data folder, with its `carry_containment` setting on to mirror the daemon's.
/// Killed, it comes back as the same daemon's child in the same process group: the
/// daemon starts a fresh launch in a new group, and only a carried containment joins the
/// old one. So the daemon really carries this module's containment, which every
/// restart-survival case relies on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs the pinned daemon and real OpenCode 2, Claude Code and Pi; linux-kit.sh's restart-survival step stages them"]
async fn the_module_runs_under_the_pinned_daemon_which_carries_its_containment() {
    let rig = Rig::start("restart-survival-rig", json!({})).await;
    // The hosts run from their own staged files, outside the data folder, so a process
    // running from inside it is always the module's image and never a host.
    let Hosts {
        opencode2,
        claude_code,
        pi,
    } = rig.hosts.as_ref().unwrap();
    for host in [opencode2, claude_code, pi] {
        assert!(!host.starts_with(&rig.root), "{}", host.display());
    }
    let data = rig.module_data().await;
    let deployment: Value =
        serde_json::from_slice(&std::fs::read(rig.root.join("harness.json")).unwrap()).unwrap();
    assert_eq!(deployment, json!({"format": 2}));
    let user: Value = serde_json::from_slice(
        &std::fs::read(rig.root.join("config/cortexkit/thalamus-harness.jsonc")).unwrap(),
    )
    .unwrap();
    assert_eq!(
        user,
        json!({
            "carry_containment": true,
            "payer": {"declare": ["claude_code"]},
            "opencode2": {"enabled": false},
            "pi": {"enabled": false},
            "claude_code": {"enabled": false}
        })
    );
    let backup: Value =
        serde_json::from_slice(&std::fs::read(data.join("config.json.pre-settings")).unwrap())
            .unwrap();
    assert_eq!(backup, json!({"carry_containment": true}));

    let module = rig.module().await;
    assert!(rig.module_exe.starts_with(&rig.root));
    // A fresh launch leads a process group of its own.
    assert_eq!(module.group, module.pid, "{module:?}");
    let daemon = read_identity(rig.daemon_pid())
        .unwrap()
        .expect("the daemon runs");
    assert_ne!(module.group, daemon.group);

    // A crash, which the daemon answers by starting the module again.
    assert!(signal_process(&module, KILL).unwrap(), "{module:?}");
    let next = rig.module_other_than(Some(&module)).await;
    // The rig holds the daemon unreaped, so its pid can't name another process: an
    // identity read there that still matches is the same daemon, still running.
    assert_eq!(read_identity(rig.daemon_pid()).unwrap(), Some(daemon));
    assert_ne!(next.pid, module.pid);
    assert_eq!(
        next.group, module.group,
        "the module came back in a new process group, so the daemon did not carry its containment: {next:?} after {module:?}"
    );
}

/// The first file named `name` under `dir`, at most `depth` folders down.
fn find_file(dir: &Path, name: &str, depth: usize) -> Option<PathBuf> {
    let entries = std::fs::read_dir(dir).ok()?;
    let mut folders = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if path.file_name().is_some_and(|file| file == name) && path.is_file() {
            return Some(path);
        }
        if path.is_dir() && !path.is_symlink() {
            folders.push(path);
        }
    }
    if depth == 0 {
        return None;
    }
    folders
        .iter()
        .find_map(|folder| find_file(folder, name, depth - 1))
}

/// The repository this test builds from.
fn repo() -> PathBuf {
    std::fs::canonicalize(Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")).unwrap()
}

/// The folder on `PATH` holding `node`, which a hosted head's Pi runs on.
fn node_dir() -> PathBuf {
    std::env::split_paths(&std::env::var_os("PATH").expect("PATH"))
        .find(|dir| dir.join("node").is_file())
        .map(|dir| std::fs::canonicalize(dir).unwrap())
        .expect("node on PATH")
}

/// The module configuration for hosted Pi heads: the pinned Pi from `PI_BIN` on the Node found
/// on `PATH`, kept offline.
fn pi_config() -> Value {
    json!({"pi": {"hosted_heads": {
        "pi": staged("PI_BIN", "the pinned Pi binary from pi-extension/thalamus"),
        "node": node_dir(),
        "env": {"PI_OFFLINE": "1", "PI_SKIP_VERSION_CHECK": "1", "PI_TELEMETRY": "0"},
    }}})
}

/// The stand-in model service (`probes/pi/mock_provider.py`) a head's first Pi turn runs
/// against when its session file is made; stopped on drop.
struct Mock(Child, u16);

impl Mock {
    fn start() -> Self {
        use std::io::BufRead;
        let mut child = Command::new("python3")
            .arg(repo().join("probes/pi/mock_provider.py"))
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut port = String::new();
        std::io::BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut port)
            .unwrap();
        Self(child, port.trim().parse().unwrap())
    }
}

impl Drop for Mock {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// The nine-hex commit prefix this build's Pi extension folder is named by, as the
/// staging script names it: only a clean build with a full revision has one.
fn extension_commit() -> String {
    let (revision, state) = (
        env!("CK_THALAMUS_HARNESS_BUILD_GIT_SHA"),
        env!("CK_THALAMUS_HARNESS_BUILD_TREE_STATE"),
    );
    assert!(
        state == "clean"
            && revision.len() == 40
            && revision.bytes().all(|b| b.is_ascii_hexdigit()),
        "the hosted Pi cases need a clean build: its extension folder is named by the commit ({revision}, {state})"
    );
    revision[..9].to_owned()
}

/// Makes a session file the way a person does: Pi runs one turn on a new session with the
/// head's agent folder against the stand-in model service, and stops at the end of its
/// stdin.
fn first_session(pi: &Path, home: &Path, agent: &Path, work: &Path) -> PathBuf {
    use std::io::{BufRead, Write};
    let sessions = work.join("sessions");
    scratch::create_private_dir_all(&sessions).unwrap();
    let mut child = Command::new(pi)
        .args(["--mode", "rpc", "--session-dir"])
        .arg(&sessions)
        .args([
            "--no-extensions",
            "--no-skills",
            "--no-prompt-templates",
            "--no-context-files",
            "--offline",
            "--provider",
            "probe",
            "--model",
            "probe",
        ])
        .current_dir(work)
        .env_clear()
        .env("PATH", format!("{}:/usr/bin:/bin", node_dir().display()))
        .env("HOME", home)
        .env("PI_CODING_AGENT_DIR", agent)
        .env("PI_OFFLINE", "1")
        .env("PI_SKIP_VERSION_CHECK", "1")
        .env("PI_TELEMETRY", "0")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let stdout = child.stdout.take().unwrap();
    let (tx, rx) = std::sync::mpsc::channel::<Value>();
    std::thread::spawn(move || {
        for line in std::io::BufReader::new(stdout).lines() {
            let Ok(line) = line else { break };
            if let Ok(value) = serde_json::from_str::<Value>(&line) {
                if tx.send(value).is_err() {
                    break;
                }
            }
        }
    });
    writeln!(
        stdin,
        "{}",
        json!({"id": "first", "type": "prompt", "message": "FIRST_CONTACT"})
    )
    .unwrap();
    stdin.flush().unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    loop {
        let event = rx
            .recv_timeout(deadline.saturating_duration_since(std::time::Instant::now()))
            .expect("Pi's first turn never settled");
        assert!(
            event["success"] != false,
            "Pi refused the first prompt: {event}"
        );
        if event["type"] == "agent_settled" {
            break;
        }
    }
    drop(stdin);
    assert!(child.wait().unwrap().success());
    let mut files: Vec<PathBuf> = std::fs::read_dir(&sessions)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "jsonl"))
        .collect();
    assert_eq!(files.len(), 1, "Pi wrote {files:?}");
    files.pop().unwrap()
}

/// One hosted Pi head the rig listed for the module, as an operator lists it.
struct Head {
    name: String,
    /// The rig's data folder, whose logs a failure prints.
    root: PathBuf,
    /// The module's data folder.
    data: PathBuf,
}

impl Rig {
    /// Lay out a hosted head named `name` in the module's data folder `data` and list it
    /// with `pi-head add`, as an operator does: the head's agent folder naming the
    /// stand-in model service `mock`, the person's Pi settings naming a stand-in
    /// anthropic-auth package, this build's extension placed as the staging script places
    /// it, and a session file Pi made. The running module starts the head on its next read
    /// of the list.
    fn add_head(&self, data: &Path, mock: &Mock, name: &str) -> Head {
        let home = self.root.join("home");
        let agent = thalamus_harness_module::pi_hosted::agent_folder(data, name);
        scratch::create_private_dir_all(&agent).unwrap();
        std::fs::write(
            agent.join("settings.json"),
            json!({"defaultProvider": "probe", "defaultModel": "probe",
                "compaction": {"enabled": false}, "cacheWarming": "off",
                "retry": {"enabled": false}})
            .to_string(),
        )
        .unwrap();
        std::fs::write(
            agent.join("auth.json"),
            // The placeholder key anthropic-auth replaces with the real credential at run
            // time; `pi-head add` refuses an agent folder without it.
            json!({"anthropic": {"type": "api_key", "key": "common-auth-placeholder.anthropic"}})
                .to_string(),
        )
        .unwrap();
        std::fs::write(
            agent.join("models.json"),
            json!({"providers": {"probe": {
                "baseUrl": format!("http://127.0.0.1:{}/v1", mock.1),
                "api": "openai-completions", "apiKey": "probe-key",
                "models": [{"id": "probe", "name": "probe", "contextWindow": 32768,
                    "maxTokens": 1024, "input": ["text"], "reasoning": false}],
            }}})
            .to_string(),
        )
        .unwrap();
        let package = home.join("auth/node_modules/@cortexkit/pi-anthropic-auth");
        if !package.exists() {
            scratch::create_private_dir_all(&package).unwrap();
            scratch::create_private_dir_all(&home.join(".pi/agent")).unwrap();
            std::fs::write(
                package.join("package.json"),
                json!({"name": "@cortexkit/pi-anthropic-auth", "type": "module",
                    "pi": {"extensions": ["./index.js"]}})
                .to_string(),
            )
            .unwrap();
            std::fs::write(
                package.join("index.js"),
                "export default function anthropicAuthStandIn() {}\n",
            )
            .unwrap();
            std::fs::write(
                home.join(".pi/agent/settings.json"),
                json!({"packages": ["../../auth/node_modules/@cortexkit/pi-anthropic-auth"]})
                    .to_string(),
            )
            .unwrap();
        }
        let image_version = version(&self.module_exe, &self.root.join("versions/module"));
        let commit = image_version
            .split("(commit ")
            .nth(1)
            .and_then(|tail| tail.get(..40))
            .filter(|sha| sha.bytes().all(|byte| byte.is_ascii_hexdigit()))
            .map(|sha| sha[..9].to_owned())
            .unwrap_or_else(extension_commit);
        let extension = data.join(format!("pi-extension-{commit}"));
        if !extension.exists() {
            #[cfg(target_os = "linux")]
            std::os::unix::fs::symlink(repo().join("pi-extension/thalamus"), &extension).unwrap();
            #[cfg(target_os = "macos")]
            assert!(Command::new("/bin/cp")
                .args(["-R", "-X"])
                .arg(repo().join("pi-extension/thalamus"))
                .arg(&extension)
                .status()
                .unwrap()
                .success());
        }
        let work = self.root.join(format!("work-{name}"));
        scratch::create_private_dir_all(&work).unwrap();
        let session_file = first_session(&self.hosts.as_ref().unwrap().pi, &home, &agent, &work);
        let listed = Command::new(&self.module_exe)
            .args(["pi-head", "add", "--data"])
            .arg(data)
            .args(["--name", name, "--session-file"])
            .arg(&session_file)
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .env("HOME", &home)
            .output()
            .unwrap();
        assert!(
            listed.status.success(),
            "pi-head add: {}",
            String::from_utf8_lossy(&listed.stderr)
        );
        Head {
            name: name.to_owned(),
            root: self.root.clone(),
            data: data.to_path_buf(),
        }
    }
}

impl Head {
    /// The head's holder record, when its holder has written one.
    fn record(&self) -> Option<HolderRecord> {
        read_record(&record_path(
            &holders_dir(&self.data),
            &format!("pi-{}", self.name),
        ))
        .ok()
        .flatten()
    }

    /// What the head's Pi wrote to its stderr, for a failure's message.
    fn stderr(&self) -> String {
        std::fs::read_to_string(
            self.data
                .join("pi-heads")
                .join(&self.name)
                .join("pi.stderr"),
        )
        .unwrap_or_default()
    }

    /// Wait up to `seconds` until the head's holder record satisfies `done`, and answer it.
    async fn until(
        &self,
        what: &str,
        seconds: u64,
        done: impl Fn(&HolderRecord) -> bool,
    ) -> HolderRecord {
        let deadline = Instant::now() + Duration::from_secs(seconds);
        loop {
            if let Some(record) = self.record().filter(|record| done(record)) {
                return record;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for {what}; the head's holder record: {:?}; its Pi's stderr:\n{}\n{}",
                self.record(),
                self.stderr(),
                logs(&self.root)
            );
            sleep(Duration::from_millis(100)).await;
        }
    }

    /// The head's record once its Pi runs under its holder, attached to a module.
    async fn running(&self) -> HolderRecord {
        self.until("the head's Pi to run under its holder", 90, |record| {
            record.highest_generation > 0
                && record.host.as_ref().is_some_and(|host| {
                    read_identity(host.identity.pid).ok().flatten().as_ref() == Some(&host.identity)
                })
        })
        .await
    }
}

/// The last lines of every log the rig's processes wrote under `root` (the daemon's, the
/// module's, each holder's and Pi's), for a failure's message.
fn logs(root: &Path) -> String {
    fn walk(dir: &Path, depth: usize, found: &mut Vec<PathBuf>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_symlink() {
                continue;
            }
            if path.is_dir() {
                if depth > 0 {
                    walk(&path, depth - 1, found);
                }
            } else if path.file_name().is_some_and(|name| {
                let name = name.to_string_lossy();
                name.ends_with(".log") || name.contains("stderr") || name.ends_with(".err")
            }) {
                found.push(path);
            }
        }
    }
    let mut found = Vec::new();
    walk(root, 7, &mut found);
    let mut out = String::new();
    for path in found {
        let text = std::fs::read_to_string(&path).unwrap_or_default();
        // The rig runs no session-event bus, so the module's retries to reach it repeat
        // every second; they say nothing about the case.
        let lines: Vec<&str> = text
            .lines()
            .filter(|line| {
                !line.contains("session event unavailable")
                    && !line.contains("module_id=\"\\\"ckbus\\\"\"")
            })
            .collect();
        out.push_str(&format!("==> {} <==\n", path.display()));
        for line in &lines[lines.len().saturating_sub(40)..] {
            out.push_str(line);
            out.push('\n');
        }
    }
    out
}

/// The scheduling state letter of process `pid` (`R`, `S`, `T` for stopped, ...).
fn process_state(pid: u32) -> Option<char> {
    #[cfg(target_os = "macos")]
    {
        macos::process_state(pid)
    }
    #[cfg(target_os = "linux")]
    {
        let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
        stat.rsplit_once(')')?
            .1
            .split_whitespace()
            .next()?
            .chars()
            .next()
    }
}

/// Every orphan the module's inventory sweeps reported, by recorded pid, from its health
/// metrics (`host_orphans`).
fn orphans(health: &Value) -> Vec<u64> {
    health["metrics"]["host_orphans"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|report| report["recorded"]["pid"].as_u64())
        .collect()
}

/// Whether the module's health, as the daemon probes it, is degraded and names hosted head
/// `name` as unknown among its degraded hosts (`host_errors`).
fn names_unknown(health: &Value, name: &str) -> bool {
    health["status"]
        .as_str()
        .is_some_and(|status| status.eq_ignore_ascii_case("degraded"))
        && health["metrics"]["host_errors"][format!("pi-head:{name}")]
            .as_str()
            .is_some_and(|error| error.contains(&format!("hosted Pi head {name} is unknown")))
}

/// Case 1, the process half: a hosted Pi head started from the listing outlives a module
/// killed by SIGKILL. The daemon starts the module again in the same containment; the new
/// instance adopts the head through the same holder, which takes it at a higher
/// generation. Pi keeps its pid and start time, and exactly one Pi runs on the head's
/// session file. A head listed afterwards starts beside it and leaves its pid alone, and
/// the inventory sweep its launch runs reports no orphan: the kept Pi's record names its
/// holder, alive, as its owner.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs the pinned daemon and real OpenCode 2, Claude Code and Pi; linux-kit.sh's restart-survival step stages them"]
async fn a_killed_module_comes_back_to_the_same_hosted_pi_head() {
    let mock = Mock::start();
    let rig = Rig::start_with_env("restart-survival-case-1", pi_config(), json!({})).await;
    let data = rig.module_data().await;
    let head = rig.add_head(&data, &mock, "demo");
    let before = head.running().await;
    let pi = before.host.clone().unwrap().identity;
    // Killed within the 30 s attach deadline of the Pi it launched, before that deadline
    // could stop a Pi whose extension hasn't attached: only this kill and the restart act
    // on Pi.
    let module = rig.module().await;
    assert!(signal_process(&module, KILL).unwrap(), "{module:?}");
    rig.module_other_than(Some(&module)).await;
    let after = head
        .until("the next module to adopt the head", 60, |record| {
            record.highest_generation > before.highest_generation
        })
        .await;
    assert_eq!(
        after.holder.identity, before.holder.identity,
        "a second holder started"
    );
    assert_eq!(
        after.host.map(|host| host.identity),
        Some(pi.clone()),
        "the holder records another Pi"
    );
    assert_eq!(
        read_identity(pi.pid).unwrap(),
        Some(pi.clone()),
        "the head's Pi didn't survive the module's death"
    );
    rig.assert_pis(std::slice::from_ref(&pi));

    // A head listed afterwards starts beside it: its launch sweeps the inventory, which
    // reports the kept Pi only if its recorded owner were gone.
    let late = rig.add_head(&data, &mock, "late");
    let late_pi = late.running().await.host.unwrap().identity;
    let health = rig.health_until("the module's health", 30, |_| true).await;
    assert!(
        !orphans(&health).contains(&u64::from(pi.pid)),
        "the kept Pi was reported orphaned: {health}"
    );
    assert_eq!(read_identity(pi.pid).unwrap(), Some(pi.clone()));
    rig.assert_pis(&[pi.clone(), late_pi]);
    assert_eq!(
        head.record().unwrap().holder.identity,
        before.holder.identity
    );
}

/// Case 3, the process half: a start that finds a head's holder paused (SIGSTOP) waits at
/// most its hello bound for it, on every holder at once, and leaves the head Unknown:
/// health, read through the daemon, is degraded naming each head; no second Pi starts and
/// the paused heads' Pis aren't signalled. Once the holders resume, the module asks them
/// again and adopts both heads, still with one Pi each. The hello bound and the re-ask
/// interval are shortened through the test override (`THALAMUS_TEST_HOLDER_OVERRIDE`).
/// macOS resumes a newly orphaned process group with stopped members using SIGHUP
/// then SIGCONT. A test-owned same-session sentinel keeps the group parented only
/// so the holders this test deliberately stopped remain stopped across the kill.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs the pinned daemon and real OpenCode 2, Claude Code and Pi; linux-kit.sh's restart-survival step stages them"]
async fn a_start_leaves_paused_holders_unknown_within_one_bound_and_starts_no_second_pi() {
    const HELLO_WAIT: Duration = Duration::from_secs(8);
    let mock = Mock::start();
    let rig = Rig::start_with_env(
        "restart-survival-case-3",
        pi_config(),
        json!({"THALAMUS_TEST_HOLDER_OVERRIDE": json!({
            "hello_wait_ms": HELLO_WAIT.as_millis() as u64, "reask_ms": 2000,
        }).to_string()}),
    )
    .await;
    let data = rig.module_data().await;
    let heads = [
        rig.add_head(&data, &mock, "first"),
        rig.add_head(&data, &mock, "second"),
    ];
    let mut befores = Vec::new();
    for head in &heads {
        befores.push(head.running().await);
    }
    let original_pis: Vec<_> = befores
        .iter()
        .map(|record| record.host.as_ref().unwrap().identity.clone())
        .collect();
    let module = rig.module().await;
    #[cfg(target_os = "macos")]
    let parented = macos::keep_group_parented(module.group);
    for before in &befores {
        assert!(signal_process(&before.holder.identity, libc::SIGSTOP).unwrap());
    }
    // Freeze only the test-owned daemon so its short crash backoff cannot start
    // the replacement while ps checks whether the holders remain stopped.
    #[cfg(target_os = "macos")]
    let resume_daemon = {
        struct ResumeDaemon(ProcessIdentity);
        impl Drop for ResumeDaemon {
            fn drop(&mut self) {
                let _ = signal_process(&self.0, libc::SIGCONT);
            }
        }
        let daemon = read_identity(rig.daemon_pid()).unwrap().unwrap();
        assert!(signal_process(&daemon, libc::SIGSTOP).unwrap());
        ResumeDaemon(daemon)
    };
    assert!(signal_process(&module, KILL).unwrap(), "{module:?}");
    #[cfg(target_os = "macos")]
    {
        let deadline = Instant::now() + HELLO_WAIT;
        while !proven_gone(&module) {
            assert!(Instant::now() < deadline, "the killed module did not exit");
            sleep(Duration::from_millis(1)).await;
        }
        for before in &befores {
            assert_eq!(
                process_state(before.holder.identity.pid),
                Some('T'),
                "paused-holder precondition was undone before replacement: {:?}",
                before.holder.identity
            );
        }
        drop(resume_daemon);
    }
    rig.module_other_than(Some(&module)).await;
    let started = Instant::now();
    // Each head is named Unknown within one hello bound of the start, not one per holder.
    rig.health_until("both paused heads named unknown", 60, |health| {
        names_unknown(health, "first") && names_unknown(health, "second")
    })
    .await;
    let named = started.elapsed();
    assert!(
        named < HELLO_WAIT * 2 - Duration::from_secs(2),
        "the start waited on the paused holders one after another: {named:?}"
    );
    for (head, before) in heads.iter().zip(&befores) {
        let pi = before.host.clone().unwrap().identity;
        assert_eq!(
            read_identity(pi.pid).unwrap(),
            Some(pi.clone()),
            "{}'s Pi was replaced",
            head.name
        );
        assert_ne!(
            process_state(pi.pid),
            Some('T'),
            "{}'s Pi was stopped",
            head.name
        );
        assert_eq!(
            head.record().unwrap().highest_generation,
            before.highest_generation,
            "{}'s paused holder was attached",
            head.name
        );
    }
    rig.assert_pis(&original_pis);

    for before in &befores {
        assert!(signal_process(&before.holder.identity, libc::SIGCONT).unwrap());
    }
    for (head, before) in heads.iter().zip(&befores) {
        let after = head
            .until("the resumed holder to be adopted", 60, |record| {
                record.highest_generation > before.highest_generation
            })
            .await;
        assert_eq!(after.holder.identity, before.holder.identity);
        let pi = before.host.clone().unwrap().identity;
        assert_eq!(read_identity(pi.pid).unwrap(), Some(pi.clone()));
    }
    rig.assert_pis(&original_pis);
    rig.health_until("the adopted heads no longer named unknown", 60, |health| {
        !names_unknown(health, "first") && !names_unknown(health, "second")
    })
    .await;
    #[cfg(target_os = "macos")]
    drop(parented);
}

/// Wait up to `seconds` until the daemon runs no module from the rig's copy.
async fn no_module(rig: &Rig, seconds: u64) {
    let deadline = Instant::now() + Duration::from_secs(seconds);
    while processes_running(&rig.module_exe)
        .iter()
        .any(|(_, parent)| *parent == rig.daemon_pid())
    {
        assert!(
            Instant::now() < deadline,
            "the module still runs {seconds} s after its disable"
        );
        sleep(Duration::from_millis(20)).await;
    }
}

/// The holder, keeper and host `record` names, each by pid and start time.
fn held_processes(record: &HolderRecord) -> Vec<ProcessIdentity> {
    let mut processes = vec![record.holder.identity.clone()];
    processes.extend(record.keeper.as_ref().map(|keeper| keeper.identity.clone()));
    processes.extend(record.host.as_ref().map(|host| host.identity.clone()));
    processes
}

/// Case 9, the process half. A disable while the module lives is terminal: the module
/// stops the head through its holder (a stop the holder accepts only from the module
/// instance attached at its newest generation), and the holder, its keeper and Pi are
/// all proven gone by pid and start time before the module itself exits; the holder
/// records the stop. The next start launches exactly one fresh Pi through a new holder,
/// and health names nothing Unknown. A disable while the module can't act (paused, so the
/// drain's deadline passes and the daemon kills the whole containment) leaves no holder,
/// keeper or Pi either, and a record with no stop recorded: the next start finds it gone,
/// ends its runs `host_gone_at_start`, and launches one fresh Pi again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs the pinned daemon and real OpenCode 2, Claude Code and Pi; linux-kit.sh's restart-survival step stages them"]
async fn a_disable_leaves_no_held_process_and_the_next_start_launches_one_fresh_pi() {
    let mock = Mock::start();
    let rig = Rig::start_with_env("restart-survival-case-9", pi_config(), json!({})).await;
    let data = rig.module_data().await;
    let head = rig.add_head(&data, &mock, "demo");
    let first = head.running().await;

    // A disable while the module lives.
    rig.set_enabled(false).await;
    no_module(&rig, 60).await;
    for process in held_processes(&first) {
        assert!(
            proven_gone(&process),
            "{process:?} outlived the module's disable"
        );
    }
    rig.assert_pis(&[]);
    assert_eq!(
        head.record().unwrap().exit_reason,
        Some(ExitReason::Stopped),
        "the holder didn't record the module's stop"
    );
    rig.set_enabled(true).await;
    rig.module().await;
    let second = head
        .until("a fresh Pi after the enable", 90, |record| {
            record.holder.identity != first.holder.identity && record.host.is_some()
        })
        .await;
    let second = head
        .until("the fresh Pi to run under its holder", 60, |record| {
            record.holder.identity == second.holder.identity && record.highest_generation > 0
        })
        .await;
    let pi = second.host.clone().unwrap().identity;
    rig.assert_pis(std::slice::from_ref(&pi));
    let health = rig.health_until("the module's health", 30, |_| true).await;
    assert!(
        !names_unknown(&health, "demo"),
        "the fresh start names the head unknown: {health}"
    );

    // A disable while the module can't act: the daemon ends the containment itself.
    let module = rig.module().await;
    assert!(
        signal_process(&module, libc::SIGSTOP).unwrap(),
        "{module:?}"
    );
    rig.set_enabled(false).await;
    let deadline = Instant::now() + Duration::from_secs(120);
    while !held_processes(&second).iter().all(proven_gone) {
        assert!(
            Instant::now() < deadline,
            "a held process outlived the containment's end: {second:?}"
        );
        sleep(Duration::from_millis(100)).await;
    }
    no_module(&rig, 60).await;
    rig.assert_pis(&[]);
    assert_eq!(
        head.record().unwrap().exit_reason,
        None,
        "a stop was recorded with no module to send it"
    );
    rig.set_enabled(true).await;
    rig.module().await;
    let third = head
        .until("a fresh Pi after the second enable", 90, |record| {
            record.holder.identity != second.holder.identity
                && record.highest_generation > 0
                && record.host.is_some()
        })
        .await;
    let pi = third.host.unwrap().identity;
    rig.assert_pis(std::slice::from_ref(&pi));
}
