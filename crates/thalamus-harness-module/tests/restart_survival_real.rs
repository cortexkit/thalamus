//! Restart survival against the module as production runs it
//! (`.cortexkit/internal-docs/designs/restart-survival.md`). Every case here kills,
//! restarts or drains the module, so the in-process rigs can't run it: they stop the
//! server on a restart. The rig instead runs the module as a child of the pinned daemon,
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
//! - `THALAMUS_OPENCODE2_BIN`: OpenCode 2.2.3;
//! - `THALAMUS_CLAUDE_CODE_BIN`: Claude Code 2.1.318, as `probes/claude-code-linux/fetch.sh`
//!   stages it;
//! - `PI_BIN`: Pi 1.5.0.
//!
//! The file builds only with the `restart-survival-real` feature (see this crate's
//! `Cargo.toml`), so no other test run starts these cases. Linux only for now: the macOS
//! cases need the macOS staging of the same hosts.
#![cfg(target_os = "linux")]

use cortexkit_test_support::ckdev_binary;
use serde_json::{json, Value};
use std::{
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::Duration,
};
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{authenticate_client, connection_file, read_frame, write_frame};
use thalamus_harness::process_identity::{
    read_identity, signal_child, signal_process, ProcessIdentity, KILL, TERM,
};
use thalamus_harness_module::MODULE_ID;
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
        let opencode2 = staged("THALAMUS_OPENCODE2_BIN", "OpenCode 2.2.3");
        assert_eq!(
            version(&opencode2, &scratch.join("opencode2")),
            "opencode v2.2.3",
            "{}",
            opencode2.display()
        );
        let claude_code = staged(
            "THALAMUS_CLAUDE_CODE_BIN",
            "Claude Code 2.1.318, as probes/claude-code-linux/fetch.sh stages it",
        );
        // The check the module's Claude Code host makes before its first session, under
        // the same private environment.
        thalamus_harness_module::claude_code::process::check_version(
            &claude_code,
            &scratch.join("claude-code"),
        )
        .await
        .unwrap_or_else(|error| panic!("{error}"));
        let pi = staged("PI_BIN", "Pi 1.5.0");
        // The one Pi release the module starts hosted heads from and lets heads attach
        // from (`SUPPORTED_PI_VERSIONS` in src/pi_head/open.rs).
        assert_eq!(
            version(&pi, &scratch.join("pi")),
            "1.5.0",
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
    hosts: Hosts,
    daemon: Option<Child>,
}

impl Rig {
    /// Start the pinned daemon in a fresh data folder, running the module with
    /// `module_config` as its configuration plus `carry_containment: true`, and wait until
    /// the module has completed its handshake with the daemon.
    async fn start(label: &str, module_config: Value) -> Self {
        let root = std::fs::canonicalize(scratch::scratch(label)).unwrap();
        let hosts = Hosts::staged(&root.join("versions")).await;
        let daemon_exe = pinned_daemon_exe();
        let staged = ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus-harness"));
        assert_eq!(staged.file_name().unwrap(), "ckdev-thalamus-harness");
        for dir in [
            "bin",
            "home",
            "config/cortexkit",
            "runtime",
            "data",
            "cache",
            "state",
        ] {
            scratch::create_private_dir_all(&root.join(dir)).unwrap();
        }
        // The daemon launches this copy, so the module, and every holder and keeper that
        // re-executes its image, runs from inside the test's data folder.
        let module_exe = root.join("bin").join(staged.file_name().unwrap());
        std::fs::copy(&staged, &module_exe).unwrap();
        let mut config = match module_config {
            Value::Object(config) => config,
            other => panic!("the module configuration is an object, not {other}"),
        };
        assert!(
            !config.contains_key("carry_containment"),
            "the rig sets carry_containment itself"
        );
        // The module's mirror of the daemon's setting below: with it on, a drain `restart`
        // keeps the hosts (src/drain.rs).
        config.insert("carry_containment".into(), Value::Bool(true));
        let harness_config = root.join("harness.json");
        std::fs::write(&harness_config, serde_json::to_vec_pretty(&config).unwrap()).unwrap();
        std::fs::write(
            root.join("config/cortexkit/subc.jsonc"),
            serde_json::to_vec_pretty(&json!({
                "version": 1,
                "storage": {"backend": "sqlite", "data_home": root.join("data")},
                "modules": {MODULE_ID: {
                    "program": module_exe,
                    "reserved": true,
                    "args": [],
                    "carry_containment": true,
                    "env": {"THALAMUS_HARNESS_CONFIG": harness_config},
                }},
            }))
            .unwrap(),
        )
        .unwrap();
        let mut command = Command::new(daemon_exe);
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
            .current_dir(&root)
            .stdin(Stdio::null())
            .stdout(std::fs::File::create(root.join("daemon.log")).unwrap())
            .stderr(std::fs::File::create(root.join("daemon.stderr")).unwrap());
        // Its own group, so nothing the test runner sends its group reaches the daemon
        // or the module.
        std::os::unix::process::CommandExt::process_group(&mut command, 0);
        process::set_test_child_umask(&mut command);
        let rig = Self {
            daemon: Some(command.spawn().unwrap()),
            root,
            module_exe,
            hosts,
        };
        rig.wait_for_module_hello().await;
        rig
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
        pinned_daemon::pinned_revision(),
        "{} is not at the daemon pin in Cargo.toml",
        checkout.display()
    );
    ckdev_binary(pinned_daemon::build_ck_subc())
}

/// Every live process whose executable is `exe`, with its parent's pid. A zombie has no
/// executable link, so it is never listed.
fn processes_running(exe: &Path) -> Vec<(ProcessIdentity, u32)> {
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

/// The parent pid from `/proc/<pid>/stat`. The command name before it may hold spaces and
/// parentheses, so the fields are read after its last `)`: state, then the parent's pid.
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
    let (frame_type, body) = timeout(Duration::from_secs(30), async {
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
    assert_eq!(
        frame_type,
        FrameType::Response,
        "{}",
        String::from_utf8_lossy(&body)
    );
    serde_json::from_slice(&body).unwrap()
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
    } = &rig.hosts;
    for host in [opencode2, claude_code, pi] {
        assert!(!host.starts_with(&rig.root), "{}", host.display());
    }
    let config: Value =
        serde_json::from_slice(&std::fs::read(rig.root.join("harness.json")).unwrap()).unwrap();
    assert_eq!(config["carry_containment"], true, "{config}");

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
