//! Holder and keeper cases (`src/holder.rs`) against the real module image in its hidden
//! holder mode. The image is copied into each case's own folder, and the stand-in host is a
//! copy of `sleep` beside it, so every process a case starts runs an executable inside that
//! folder: that is how a case proves a process is its own before it signals it, and its
//! cleanup signals nothing else.
//!
//! A case that kills the module mid-launch runs the module's side of the launch in a
//! stand-in process ([`standin_module`]), this test binary run again, so killing it never
//! touches the test runner.

use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};
use thalamus_harness::process_identity::{
    read_identity, signal_child, signal_process, ProcessIdentity, KILL,
};
use thalamus_holder::{
    client::{self, Attachment, Credentials, LaunchError, LaunchSpec, Mutation},
    host_calls::ControlSpec,
    plugin::PluginLink,
    protocol::{FromHolder, OpState, HOLDER_PROTOCOL, LEGACY_HOLDER_PROTOCOL},
    proxy::ProxyGrant,
    record::{self, Absence, ExitReason, HolderRecord},
};

const HOST_ID: &str = "test-host";
const STANDIN: &str = "THALAMUS_TEST_HOLDER_STANDIN";
const OVERRIDE: &str = "THALAMUS_TEST_HOLDER_OVERRIDE";
const HTTP_HOST: &str = "THALAMUS_TEST_HOLDER_HTTP_HOST";
const HOST_PASSWORD: &str = "THALAMUS_TEST_HOST_PASSWORD";
const PLUGIN_URL: &str = "THALAMUS_TEST_PLUGIN_URL";
const PLUGIN_TOKEN: &str = "THALAMUS_TEST_PLUGIN_TOKEN";
const PLUGIN_TOKEN_FD: &str = "THALAMUS_TEST_PLUGIN_TOKEN_FD";
const RPC_HOST: &str = "THALAMUS_TEST_HOLDER_RPC_HOST";

/// How long a stop may take: the keeper's SIGTERM-then-SIGKILL grace, the margin until the
/// host is proven gone, and the holder's own exit after its keeper's.
fn stop_bound() -> Duration {
    thalamus_host_supervisor::KEEPER_GRACE
        + thalamus_host_supervisor::REAP_MARGIN
        + Duration::from_secs(2)
}

pub struct Rig {
    pub root: PathBuf,
    pub bin: PathBuf,
    pub image: PathBuf,
    pub host: PathBuf,
    pub data: PathBuf,
    pub markers: PathBuf,
    standins: Vec<Child>,
    secret: String,
}

impl Rig {
    pub fn new(label: &str) -> Self {
        let root = std::fs::canonicalize(super::scratch::scratch(label)).unwrap();
        let bin = root.join("bin");
        let data = root.join("data");
        let markers = root.join("markers");
        for dir in [&bin, &data, &markers] {
            super::scratch::create_private_dir_all(dir).unwrap();
        }
        let image = bin.join("ckdev-thalamus-harness");
        link_executable(&super::module_image(), &image);
        let host = bin.join("host-sleep");
        copy_executable(std::path::Path::new("/bin/sleep"), &host);
        Self {
            root,
            bin,
            image,
            host,
            data,
            markers,
            standins: Vec::new(),
            secret: thalamus_holder::secret::random_hex(32),
        }
    }

    pub fn dir(&self) -> PathBuf {
        thalamus_holder::holders_dir(&self.data)
    }

    /// A host that sleeps `seconds`, then exits on its own.
    pub fn spec(&self, seconds: u32) -> LaunchSpec {
        LaunchSpec {
            host_id: HOST_ID.into(),
            kind: "test".into(),
            program: self.host.clone(),
            args: vec![seconds.to_string()],
            env: BTreeMap::from([("PATH".to_owned(), "/usr/bin:/bin".to_owned())]),
            env_clear: true,
            ..LaunchSpec::default()
        }
    }

    pub fn record(&self) -> Option<HolderRecord> {
        record::read_record(&record::record_path(&self.dir(), HOST_ID)).unwrap()
    }

    pub fn credentials(&self) -> Credentials {
        Credentials::of(
            Some(self.secret.as_bytes()),
            &self.record().expect("a record"),
        )
        .unwrap()
    }

    /// Launch from this test process, which plays the module, and reap the holder when it
    /// exits. Its exit status goes to `holder-exits`, which a failing case prints: a holder
    /// whose log can't be read leaves no other trace of how it ended.
    pub fn launch(&self, spec: &LaunchSpec) -> Result<HolderRecord, LaunchError> {
        let mut launched = thalamus_harness_module::holder_launch::launch(
            &self.data,
            &self.image,
            spec,
            &self.secret,
        )?;
        let exits = self.root.join("holder-exits");
        std::thread::spawn(move || {
            let pid = launched.child.id();
            let status = launched.child.wait();
            if let Ok(mut file) = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(exits)
            {
                use std::io::Write as _;
                let _ = writeln!(file, "holder {pid}: {status:?}");
            }
        });
        Ok(launched.record)
    }

    /// Every live process running an executable in this case's folder, with its parent.
    pub fn ours(&self) -> Vec<(ProcessIdentity, u32, PathBuf)> {
        let mut found = Vec::new();
        for entry in std::fs::read_dir("/proc").unwrap().flatten() {
            let Some(pid) = entry
                .file_name()
                .to_str()
                .and_then(|name| name.parse::<u32>().ok())
            else {
                continue;
            };
            let Ok(exe) = std::fs::read_link(entry.path().join("exe")) else {
                continue;
            };
            if !exe.starts_with(&self.bin) {
                continue;
            }
            let parent = std::fs::read_to_string(entry.path().join("stat"))
                .ok()
                .and_then(|stat| {
                    stat.rsplit_once(") ")?
                        .1
                        .split_whitespace()
                        .nth(1)?
                        .parse()
                        .ok()
                });
            if let (Some(parent), Ok(Some(identity))) = (parent, read_identity(pid)) {
                found.push((identity, parent, exe));
            }
        }
        found
    }

    /// Live processes running the stand-in host.
    pub fn hosts(&self) -> Vec<ProcessIdentity> {
        self.ours()
            .into_iter()
            .filter(|(_, _, exe)| *exe == self.host)
            .map(|(identity, _, _)| identity)
            .collect()
    }

    /// Kill one of this case's own processes: it must still run an executable in the folder.
    pub fn kill(&self, identity: &ProcessIdentity) {
        let exe = std::fs::read_link(format!("/proc/{}/exe", identity.pid)).unwrap();
        assert!(exe.starts_with(&self.bin), "{} isn't ours", identity.pid);
        assert!(signal_process(identity, KILL).unwrap(), "{identity:?}");
    }

    /// Run the module's side of a launch in a stand-in process under `pause_at`, and answer
    /// it and the pid of the process that paused (once one did; none for no pause).
    pub fn standin(&mut self, pause_at: Option<&str>) -> u32 {
        let overrides =
            pause_at.map(|point| json!({"pause_at": point, "marker_dir": self.markers}));
        self.standin_with(overrides, &["600"], pause_at)
    }

    /// Run the module's side of launching `spec` in a stand-in process under `overrides`.
    pub fn standin_spec(&mut self, overrides: Value, spec: &LaunchSpec) {
        self.standin_inner(Some(overrides), &[], None, Some(spec));
    }

    /// [`Self::standin`] with the holder override `overrides` and the stand-in host's
    /// arguments `args`.
    pub fn standin_with(
        &mut self,
        overrides: Option<Value>,
        args: &[&str],
        pause_at: Option<&str>,
    ) -> u32 {
        self.standin_inner(overrides, args, pause_at, None)
    }

    fn standin_inner(
        &mut self,
        overrides: Option<Value>,
        args: &[&str],
        pause_at: Option<&str>,
        spec: Option<&LaunchSpec>,
    ) -> u32 {
        self.standin_at(
            &std::env::current_exe().unwrap(),
            overrides,
            args,
            pause_at,
            spec,
        )
    }

    fn standin_at(
        &mut self,
        launcher: &std::path::Path,
        overrides: Option<Value>,
        args: &[&str],
        pause_at: Option<&str>,
        spec: Option<&LaunchSpec>,
    ) -> u32 {
        let result = self.root.join("standin-result");
        let log = std::fs::File::create(self.root.join("standin.log")).unwrap();
        let mut command = Command::new(launcher);
        command
            .args(["--exact", "holders::standin_module", "--nocapture"])
            .env(
                STANDIN,
                json!({
                    "data": self.data,
                    "image": self.image,
                    "host": self.host,
                    "args": args,
                    "spec": spec,
                    "result": result,
                })
                .to_string(),
            )
            .stdin(Stdio::piped())
            .stdout(log.try_clone().unwrap())
            .stderr(log);
        if let Some(overrides) = overrides {
            command.env(OVERRIDE, overrides.to_string());
        }
        let mut child = command.spawn().unwrap();
        {
            use std::io::Write;
            writeln!(child.stdin.take().unwrap(), "{}", self.secret).unwrap();
        }
        self.standins.push(child);
        let marker = pause_at.map(|point| {
            self.markers
                .join(format!("paused-{}", point.replace(':', "-")))
        });
        let waited_for = marker.clone().unwrap_or(result);
        wait_until(
            Duration::from_secs(20),
            "the stand-in module's launch",
            || waited_for.exists(),
        );
        match marker {
            Some(marker) => std::fs::read_to_string(marker)
                .unwrap()
                .trim()
                .parse()
                .unwrap(),
            None => 0,
        }
    }

    /// Kill the stand-in module, as a module crash would.
    pub fn kill_module(&mut self) {
        for standin in &mut self.standins {
            let _ = signal_child(standin, KILL);
            let _ = standin.wait();
        }
    }

    pub fn resume(&self, point: &str) {
        std::fs::write(
            self.markers
                .join(format!("resume-{}", point.replace(':', "-"))),
            "go",
        )
        .unwrap();
    }

    /// A host with a control listener and a plugin: [`standin_http_host`], run from a copy
    /// of this test binary inside the case's folder.
    pub fn http_spec(&self) -> LaunchSpec {
        let host = self.bin.join("host-http");
        if !host.exists() {
            link_executable(&std::env::current_exe().unwrap(), &host);
        }
        LaunchSpec {
            host_id: HOST_ID.into(),
            kind: "test".into(),
            program: host,
            args: ["--exact", "holders::standin_http_host", "--nocapture"]
                .map(String::from)
                .to_vec(),
            env: BTreeMap::from([
                ("PATH".to_owned(), "/usr/bin:/bin".to_owned()),
                (HTTP_HOST.to_owned(), self.markers.display().to_string()),
            ]),
            env_clear: true,
            plugin_link: Some(PluginLink {
                url_variable: PLUGIN_URL.into(),
                token_variable: PLUGIN_TOKEN.into(),
                token_fd_variable: None,
                withhold_token: false,
                model_list: None,
            }),
            control: Some(ControlSpec {
                username: "opencode".into(),
                password_variable: HOST_PASSWORD.into(),
                events_path: Some("/event".into()),
            }),
            ..LaunchSpec::default()
        }
    }

    /// A host that speaks line records ([`standin_rpc_host`]), as a hosted Pi head is
    /// launched: its holder keeps its stdin and stdout, names its head in its environment,
    /// gives its plugin the listener's address but not yet a token, writes its inventory
    /// record once it runs, and keeps its stderr capped.
    pub fn rpc_spec(&self) -> LaunchSpec {
        let host = self.bin.join("host-rpc");
        if !host.exists() {
            link_executable(&std::env::current_exe().unwrap(), &host);
        }
        LaunchSpec {
            host_id: HOST_ID.into(),
            kind: "pi".into(),
            program: host,
            args: ["--exact", "holders::standin_rpc_host", "--nocapture"]
                .map(String::from)
                .to_vec(),
            env: BTreeMap::from([
                ("PATH".to_owned(), "/usr/bin:/bin".to_owned()),
                (RPC_HOST.to_owned(), self.markers.display().to_string()),
            ]),
            env_clear: true,
            pi: Some(record::PiEntry {
                head: "demo".into(),
                session_file: self.root.join("session.jsonl"),
                launch_token_hash: "0".repeat(64),
            }),
            plugin_link: Some(PluginLink {
                url_variable: "THALAMUS_HOLDER_ENDPOINT".into(),
                token_variable: String::new(),
                token_fd_variable: Some("THALAMUS_HOLDER_TOKEN_FD".into()),
                withhold_token: true,
                model_list: None,
            }),
            inventory: Some(thalamus_holder::process::InventorySpec {
                path: self.root.join("inventory.json"),
                record: json!({"module": "test", "schema": 1}),
            }),
            rpc: true,
            stderr: Some(thalamus_holder::process::StderrLog {
                path: self.markers.join("stderr"),
                limit: 64,
            }),
            ..LaunchSpec::default()
        }
    }

    /// The lines the stand-in line host read so far.
    pub fn received(&self) -> Vec<String> {
        std::fs::read_to_string(self.markers.join("received"))
            .map(|text| text.lines().map(str::to_owned).collect())
            .unwrap_or_default()
    }

    /// The plugin listener's address and token, as the stand-in host found them in its
    /// environment.
    pub fn plugin_link(&self) -> (String, String) {
        let path = self.markers.join("plugin-link");
        wait_until(Duration::from_secs(10), "the host's plugin link", || {
            path.exists()
        });
        let link: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        (
            link["url"].as_str().unwrap().to_owned(),
            link["token"].as_str().unwrap().to_owned(),
        )
    }

    /// How many times the stand-in host received mutation `name`.
    pub fn mutations(&self, name: &str) -> usize {
        std::fs::read_to_string(self.markers.join(format!("mutations-{name}")))
            .map(|text| text.lines().count())
            .unwrap_or(0)
    }

    /// How many event streams the stand-in host has opened.
    pub fn event_streams(&self) -> usize {
        std::fs::read_to_string(self.markers.join("event-streams"))
            .map(|text| text.lines().count())
            .unwrap_or(0)
    }

    pub fn holder_log(&self) -> String {
        std::fs::read_to_string(record::holder_log_path(&self.dir(), HOST_ID)).unwrap_or_default()
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        if std::thread::panicking() {
            // What the case's own processes wrote, for a failure that happened in them. Only
            // a plain file is read: a log a case points at a device (`/dev/full` reads as
            // endless zeros) is named, not read.
            let tail = |path: PathBuf| {
                let Ok(meta) = std::fs::metadata(&path) else {
                    return format!("--- {}: missing", path.display());
                };
                if !meta.is_file() {
                    return format!("--- {}: not a plain file", path.display());
                }
                let text = std::fs::read_to_string(&path).unwrap_or_default();
                let start = text.len().saturating_sub(4096);
                let start = (start..=text.len())
                    .find(|at| text.is_char_boundary(*at))
                    .unwrap_or(text.len());
                format!("--- {}:\n{}", path.display(), &text[start..])
            };
            eprintln!(
                "{}\n{}\n{}\n{}\nrecord: {:?}\nprocesses: {:?}",
                tail(record::holder_log_path(&self.dir(), HOST_ID)),
                tail(record::host_log_path(&self.dir(), HOST_ID)),
                tail(self.root.join("standin.log")),
                tail(self.root.join("holder-exits")),
                self.record(),
                self.ours()
            );
        }
        self.kill_module();
        for (identity, _, _) in self.ours() {
            let _ = signal_process(&identity, KILL);
        }
    }
}

/// Put the program `from` at `to`, inside a case's folder: a hard link where both are on one
/// file system, else a copy. The module image and this test binary are hundreds of
/// megabytes in a debug build, and every launch reads the holder's image whole for its
/// digest. With a copy per case, the cases running at once read that many separate files,
/// and the read alone took 16 to 18 s on 16 vCPUs; with links they share one file and its
/// cache. A process run through the link still shows the link's path as its executable, so
/// a case still proves its processes by their folder.
fn link_executable(from: &std::path::Path, to: &std::path::Path) {
    if std::fs::hard_link(from, to).is_err() {
        copy_executable(from, to);
    }
}

/// Copy the program without opening a writable executable in the test runner.
fn copy_executable(from: &std::path::Path, to: &std::path::Path) {
    thalamus_harness::test_support::write_executable(to, std::fs::File::open(from).unwrap())
        .unwrap();
}

/// Print how long the case has run at `what`. The test harness shows a test's output only
/// when it fails, so a failure under load says how long each step took.
fn step(start: Instant, what: &str) {
    eprintln!("{:>8.3}s {what}", start.elapsed().as_secs_f64());
}

pub fn wait_until(bound: Duration, what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + bound;
    while !done() {
        assert!(
            Instant::now() < deadline,
            "{what} didn't happen in {bound:?}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

/// `/proc/<pid>/stat`'s process group and session.
fn group_and_session(pid: u32) -> (u32, u32) {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap();
    let fields: Vec<&str> = stat
        .rsplit_once(") ")
        .unwrap()
        .1
        .split_whitespace()
        .collect();
    (fields[2].parse().unwrap(), fields[3].parse().unwrap())
}

/// The device and inode of `pid`'s stdout and stderr.
fn output_files(pid: u32) -> Vec<Option<(u64, u64)>> {
    use std::os::unix::fs::MetadataExt;
    (1..3)
        .map(|fd| {
            std::fs::metadata(format!("/proc/{pid}/fd/{fd}"))
                .ok()
                .map(|meta| (meta.dev(), meta.ino()))
        })
        .collect()
}

/// The module's side of a launch, run in a stand-in process by [`Rig::standin`]. Run in
/// the test runner itself it does nothing.
#[test]
fn standin_module() {
    let Ok(params) = std::env::var(STANDIN) else {
        return;
    };
    let params: Value = serde_json::from_str(&params).unwrap();
    let path = |name: &str| PathBuf::from(params[name].as_str().unwrap());
    let spec = match serde_json::from_value::<Option<LaunchSpec>>(params["spec"].clone()) {
        Ok(Some(spec)) => spec,
        _ => LaunchSpec {
            host_id: HOST_ID.into(),
            kind: "test".into(),
            program: path("host"),
            args: params["args"]
                .as_array()
                .unwrap()
                .iter()
                .map(|arg| arg.as_str().unwrap().to_owned())
                .collect(),
            env: BTreeMap::from([("PATH".to_owned(), "/usr/bin:/bin".to_owned())]),
            env_clear: true,
            ..LaunchSpec::default()
        },
    };
    let mut secret = String::new();
    std::io::stdin().read_line(&mut secret).unwrap();
    let launched = thalamus_harness_module::holder_launch::launch(
        &path("data"),
        &path("image"),
        &spec,
        secret.trim(),
    );
    std::fs::write(path("result"), format!("{:?}", launched.map(|l| l.record))).unwrap();
    loop {
        std::thread::park();
    }
}

/// A held host runs as holder → keeper → host, each the next one's parent, all in the
/// module's process group and session, none holding the module's stdout or stderr. The
/// record is owner-only and names each process; the secret never reaches a file. `describe` needs the secret
/// and changes nothing; a wrong secret or an unknown protocol version is refused.
#[test]
fn a_holder_runs_its_host_recorded_and_answers_describe() {
    let rig = Rig::new("holder-describe");
    let first = rig.launch(&rig.spec(600)).unwrap();
    wait_until(Duration::from_secs(10), "the host's record", || {
        rig.record().is_some_and(|record| record.host.is_some())
    });
    let record = rig.record().unwrap();
    let keeper = record.keeper.clone().unwrap();
    let host = record.host.clone().unwrap();
    assert_eq!(record.holder, first.holder);
    assert_eq!(
        record.keeper.as_ref().unwrap().protocol,
        thalamus_host_supervisor::SUPERVISOR_PROTOCOL
    );
    assert_eq!(host.kind, "test");
    let processes: BTreeMap<u32, (ProcessIdentity, u32)> = rig
        .ours()
        .into_iter()
        .map(|(identity, parent, _)| (identity.pid, (identity, parent)))
        .collect();
    assert_eq!(processes.len(), 3, "{processes:?}");
    assert_eq!(
        processes[&keeper.identity.pid],
        (keeper.identity.clone(), first.holder.identity.pid)
    );
    assert_eq!(
        processes[&host.identity.pid],
        (host.identity.clone(), keeper.identity.pid)
    );
    let me = std::process::id();
    let module_output = output_files(me);
    for pid in processes.keys() {
        assert_eq!(group_and_session(*pid), group_and_session(me), "pid {pid}");
        for file in output_files(*pid).into_iter().flatten() {
            assert!(
                !module_output.contains(&Some(file)),
                "pid {pid} holds the module's stdout or stderr"
            );
        }
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let path = record::record_path(&rig.dir(), HOST_ID);
        let mode = std::fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600, "{}", path.display());
    }
    assert!(!record::secret_path(&rig.dir(), HOST_ID).exists());

    let runtime = runtime();
    let credentials = rig.credentials();
    let described = runtime.block_on(client::describe(&credentials)).unwrap();
    assert!(described.host_alive);
    assert_eq!(described.record, record);
    assert_eq!(rig.record().unwrap(), record, "describe changed the record");
    let mut wrong = credentials.clone();
    wrong.secret = "0".repeat(64);
    match runtime.block_on(client::describe(&wrong)) {
        Err(client::ClientError::Refused { code, .. }) => assert_eq!(code, "bad_proof"),
        other => panic!("a wrong secret was answered: {other:?}"),
    }
    let refusal = runtime.block_on(async {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
        let stream = tokio::net::TcpStream::connect(&credentials.endpoint)
            .await
            .unwrap();
        let (read, mut write) = stream.into_split();
        let mut lines = tokio::io::BufReader::new(read).lines();
        let challenge: Value =
            serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
        assert_eq!(challenge["protocols"], json!([HOLDER_PROTOCOL]));
        let first = json!({"type": "authenticate", "protocol": LEGACY_HOLDER_PROTOCOL, "nonce": "0".repeat(32), "proof": "0".repeat(64)});
        write
            .write_all(format!("{first}\n").as_bytes())
            .await
            .unwrap();
        serde_json::from_str::<Value>(&lines.next_line().await.unwrap().unwrap()).unwrap()
    });
    assert_eq!(refusal["code"], "protocol_unsupported", "{refusal}");
    // The same host id gets no second holder while this one runs.
    assert!(matches!(
        rig.launch(&rig.spec(600)),
        Err(LaunchError::Held(_))
    ));
    assert_eq!(rig.hosts().len(), 1);
}

/// Start a version 1 holder with the binaries named by the two legacy-holder test
/// variables. This build adopts that holder and its host without restarting either.
#[test]
fn a_new_module_adopts_a_live_version_one_holder() {
    let (launcher, image) = match (
        std::env::var_os("THALAMUS_TEST_LEGACY_HOLDER_LAUNCHER"),
        std::env::var_os("THALAMUS_TEST_LEGACY_HOLDER_IMAGE"),
    ) {
        (Some(launcher), Some(image)) => (PathBuf::from(launcher), PathBuf::from(image)),
        (None, None) => {
            eprintln!("skipped: set THALAMUS_TEST_LEGACY_HOLDER_LAUNCHER and THALAMUS_TEST_LEGACY_HOLDER_IMAGE to the preceding build's host_supervisor test binary and module image");
            return;
        }
        _ => panic!("both legacy holder test binaries are required"),
    };
    let mut rig = Rig::new("holder-legacy-adopt");
    let old_image = rig.bin.join("legacy-module");
    link_executable(&image, &old_image);
    rig.image = old_image;
    rig.standin_at(&launcher, None, &["600"], None, None);
    let first = wait_for_host(&rig);
    assert_eq!(first.holder.protocol, LEGACY_HOLDER_PROTOCOL);
    let credentials = rig.credentials();
    let runtime = runtime();
    runtime.block_on(async {
        let module = client::hello(&credentials, "old-module", 1).await.unwrap();
        assert_eq!(module.record.host, first.host);
    });
    rig.kill_module();
    runtime.block_on(async {
        let reopened = client::hello_checked(
            &credentials,
            "new-module",
            2,
            &thalamus_harness_module::holder_launch::compat::Compat::default(),
        )
        .await
        .unwrap();
        assert_eq!(reopened.protocol, LEGACY_HOLDER_PROTOCOL);
        assert_eq!(reopened.generation, 2);
        assert_eq!(reopened.record.holder, first.holder);
        assert_eq!(reopened.record.keeper, first.keeper);
        assert_eq!(reopened.record.host, first.host);
    });
}

#[test]
fn a_module_sends_no_request_without_a_valid_holder_proof() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
    let rig = Rig::new("holder-reject-proof");
    rig.launch(&rig.spec(600)).unwrap();
    let mut record = wait_for_host(&rig);
    runtime().block_on(async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        record.control_endpoint = listener.local_addr().unwrap().to_string();
        let credentials = Credentials::of(Some(rig.secret.as_bytes()), &record).unwrap();
        let peer = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let (read, mut write) = socket.into_split();
            let mut lines = tokio::io::BufReader::new(read).lines();
            let challenge =
                json!({"type":"challenge", "nonce":"0".repeat(32), "protocols":[HOLDER_PROTOCOL]});
            write
                .write_all(format!("{challenge}\n").as_bytes())
                .await
                .unwrap();
            let first: Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            assert_eq!(first["type"], "authenticate");
            let reflection = json!({"type":"authenticated", "proof":first["proof"]});
            write
                .write_all(format!("{reflection}\n").as_bytes())
                .await
                .unwrap();
            assert_eq!(
                lines.next_line().await.unwrap(),
                None,
                "request sent before holder proof"
            );
        });
        let error = tokio::time::timeout(Duration::from_secs(5), client::describe(&credentials))
            .await
            .unwrap()
            .unwrap_err();
        assert!(matches!(error, client::ClientError::Refused { code, .. } if code == "bad_proof"));
        peer.await.unwrap();
    });
}

/// A `hello` must exceed the highest generation attached before, unless the same instance
/// reconnects at the same generation; a newer instance revokes the one attached before.
#[test]
fn hello_takes_only_a_newer_generation_and_revokes_the_earlier_instance() {
    let rig = Rig::new("holder-hello");
    rig.launch(&rig.spec(600)).unwrap();
    wait_until(Duration::from_secs(10), "the host's record", || {
        rig.record().is_some_and(|record| record.host.is_some())
    });
    let credentials = rig.credentials();
    let runtime = runtime();
    runtime.block_on(async {
        let mut first = client::hello(&credentials, "instance-a", 1).await.unwrap();
        assert_eq!(first.generation, 1);
        assert_eq!(rig.record().unwrap().highest_generation, 1);
        match client::hello(&credentials, "instance-b", 1).await {
            Err(client::ClientError::Refused { code, .. }) => assert_eq!(code, "stale_generation"),
            other => panic!(
                "another instance attached at the same generation: {:?}",
                other.map(|a| a.generation)
            ),
        }
        // The same instance reconnecting at its own generation is taken back.
        let mut again = client::hello(&credentials, "instance-a", 1).await.unwrap();
        assert!(matches!(
            first.next().await.unwrap(),
            Some(FromHolder::Revoked { generation: 1 })
        ));
        let newer = client::hello(&credentials, "instance-b", 2).await.unwrap();
        assert_eq!(newer.generation, 2);
        assert!(matches!(
            again.next().await.unwrap(),
            Some(FromHolder::Revoked { generation: 2 })
        ));
        let record = rig.record().unwrap();
        assert_eq!(record.highest_generation, 2);
        assert_eq!(record.instance.as_deref(), Some("instance-b"));
        match client::hello(&credentials, "instance-a", 1).await {
            Err(client::ClientError::Refused { code, .. }) => assert_eq!(code, "stale_generation"),
            other => panic!(
                "a stale instance attached again: {:?}",
                other.map(|a| a.generation)
            ),
        }
    });
    assert_eq!(rig.hosts().len(), 1);
}

/// A holder whose plugin protocols grow after the start's `describe` (the test-only
/// override reports one more at `hello`) is checked again at `hello`: an instance that can't
/// serve the new protocol never attaches, and the holder keeps its `highest_generation`. A
/// build that serves it attaches as usual.
#[test]
fn a_holder_found_skewed_at_hello_stays_unattached_at_its_generation() {
    let mut rig = Rig::new("holder-late-skew");
    rig.standin_with(
        Some(json!({"hello_plugin_protocols": ["pi-head/99"]})),
        &["600"],
        None,
    );
    wait_until(Duration::from_secs(10), "the host's record", || {
        rig.record().is_some_and(|record| record.host.is_some())
    });
    let credentials = rig.credentials();
    let runtime = runtime();
    let this_build = thalamus_harness_module::holder_launch::compat::Compat::this_build();
    let described = runtime.block_on(client::describe(&credentials)).unwrap();
    assert!(
        this_build.problems(&described.record).is_empty(),
        "the skew showed at describe already"
    );
    runtime.block_on(async {
        match client::hello_checked(&credentials, "instance-a", 5, &this_build).await {
            Err(client::ClientError::Skew(why)) => assert!(why.contains("pi-head/99"), "{why}"),
            other => panic!(
                "the skewed holder was attached: {:?}",
                other.map(|a| a.generation)
            ),
        }
        let record = rig.record().unwrap();
        assert_eq!(
            record.highest_generation, 0,
            "the refused hello moved the generation"
        );
        assert_eq!(record.instance, None);
        let mut serving = this_build.clone();
        serving.plugin_protocols.insert("pi-head/99".into());
        let attached = client::hello_checked(&credentials, "instance-a", 5, &serving)
            .await
            .unwrap();
        assert_eq!(attached.generation, 5);
    });
    assert_eq!(rig.record().unwrap().highest_generation, 5);
    assert_eq!(rig.hosts().len(), 1);
}

/// `stop` is fenced like any host call: below the attached generation it is refused
/// `stale_generation`, above it `not_attached`, and the host keeps running. At the attached
/// generation the keeper stops the host; the attached instance hears `exit` `stopped`, the
/// record keeps the reason, and holder, keeper and host are all proven gone within the stop
/// bound.
#[test]
fn a_stop_is_fenced_by_the_attached_generation() {
    let rig = Rig::new("holder-stop");
    rig.launch(&rig.spec(600)).unwrap();
    wait_until(Duration::from_secs(10), "the host's record", || {
        rig.record().is_some_and(|record| record.host.is_some())
    });
    let credentials = rig.credentials();
    let host = rig.record().unwrap().host.unwrap().identity;
    let runtime = runtime();
    runtime.block_on(async {
        let mut attached = client::hello(&credentials, "instance-a", 3).await.unwrap();
        // A plugin's request and its answer are small lines on this connection, each
        // sent at once: held back behind an earlier line, a model request waited 40 ms
        // for it on Linux.
        assert!(attached.sends_lines_at_once());
        for (generation, refusal) in [(2, "stale_generation"), (4, "not_attached")] {
            match client::stop_once(&credentials, generation, "disable").await {
                Err(client::ClientError::Refused { code, .. }) => assert_eq!(code, refusal),
                other => panic!("a stop at generation {generation} was taken: {other:?}"),
            }
        }
        tokio::time::sleep(Duration::from_millis(800)).await;
        assert_eq!(
            read_identity(host.pid).unwrap().as_ref(),
            Some(&host),
            "a refused stop reached the host"
        );
        let started = Instant::now();
        attached.stop("disable").await.unwrap();
        let notice = tokio::time::timeout(stop_bound(), attached.next())
            .await
            .expect("no exit notice within the stop bound")
            .unwrap();
        match notice {
            Some(FromHolder::Exit(notice)) => assert_eq!(notice.reason, ExitReason::Stopped),
            other => panic!("not an exit notice: {other:?}"),
        }
        let record = rig.record().unwrap();
        assert!(record.stopped);
        assert_eq!(record.exit_reason, Some(ExitReason::Stopped));
        wait_until(
            stop_bound().saturating_sub(started.elapsed()),
            "holder, keeper and host gone",
            || record::absence(&record) == Absence::Gone,
        );
    });
    assert!(rig.ours().is_empty(), "{:?}", rig.ours());
}

/// Who a kill-point case kills.
#[derive(Clone, Copy, Debug)]
enum Victim {
    Module,
    Holder,
    Keeper,
}

/// What a kill point left behind.
#[derive(Debug, PartialEq)]
enum Left {
    /// No record, or every recorded process proven gone.
    Gone,
    /// A live holder that answers, with its recorded host running.
    Adoptable,
}

/// Kill `victim` at `point` of a held launch, let whatever survives go on, and check what
/// is left: never a process of the launch that the record doesn't name, and either a record
/// that becomes Gone, after which exactly one fresh host launches for the host id, or a
/// recorded host a later instance can adopt, for which no second host launches.
fn kill_at(label: &str, point: Option<&str>, victim: Victim) -> Left {
    let mut rig = Rig::new(label);
    let paused = rig.standin(point);
    match victim {
        Victim::Module => rig.kill_module(),
        Victim::Holder => {
            let holder = rig
                .ours()
                .into_iter()
                .find(|(identity, _, exe)| *exe == rig.image && identity.pid == paused)
                .map(|(identity, _, _)| identity)
                .expect("the paused holder");
            rig.kill(&holder);
        }
        Victim::Keeper => {
            let keeper = rig
                .ours()
                .into_iter()
                .find(|(_, parent, exe)| *exe == rig.image && *parent == paused)
                .map(|(identity, _, _)| identity)
                .expect("the holder's keeper");
            rig.kill(&keeper);
        }
    }
    if let Some(point) = point {
        rig.resume(point);
    }
    // Let the survivors act: a keeper whose holder died stops its host, a holder whose
    // release never came exits.
    let settled = Instant::now() + stop_bound();
    let left = loop {
        let record = rig.record();
        let gone = record
            .as_ref()
            .is_none_or(|record| record::absence(record) == Absence::Gone);
        if gone && rig.ours().is_empty() {
            break Left::Gone;
        }
        if let Some(record) = &record {
            if record.host.is_some() {
                let credentials = Credentials::of(Some(rig.secret.as_bytes()), record).unwrap();
                // The killed holder's port is free again. Whoever listens there next, such as
                // another case's stand-in, waits for the caller to speak first, and so does
                // this question.
                let described = runtime().block_on(async {
                    tokio::time::timeout(Duration::from_secs(5), client::describe(&credentials))
                        .await
                });
                if described.is_ok_and(|answer| answer.is_ok_and(|described| described.host_alive))
                {
                    break Left::Adoptable;
                }
            }
        }
        assert!(
            Instant::now() < settled,
            "{label}: neither Gone nor adoptable: {record:?} with {:?}",
            rig.ours()
        );
        std::thread::sleep(Duration::from_millis(50));
    };
    // No survivor goes unrecorded.
    let recorded: Vec<ProcessIdentity> = rig
        .record()
        .map(|record| {
            [
                Some(record.holder.identity),
                record.keeper.map(|keeper| keeper.identity),
                record.host.map(|host| host.identity),
            ]
            .into_iter()
            .flatten()
            .collect()
        })
        .unwrap_or_default();
    for (identity, _, _) in rig.ours() {
        assert!(
            recorded.contains(&identity),
            "{label}: {identity:?} runs unrecorded"
        );
    }
    assert!(
        !rig.holder_log().contains("no record before the release"),
        "{label}: a holder was released before its record: {}",
        rig.holder_log()
    );
    match left {
        Left::Gone => {
            rig.launch(&rig.spec(600)).unwrap_or_else(|error| {
                panic!("{label}: no fresh host after a Gone record: {error}")
            });
            wait_until(Duration::from_secs(10), "the fresh host", || {
                rig.hosts().len() == 1
            });
        }
        Left::Adoptable => {
            assert!(
                matches!(rig.launch(&rig.spec(600)), Err(LaunchError::Held(_))),
                "{label}: a second host launched beside an adoptable one"
            );
        }
    }
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(rig.hosts().len(), 1, "{label}: one host for the host id");
    left
}

/// Kill points of a held launch, without the daemon: the module before and after its record
/// write, the holder before and after its keeper's record, after the host's capture and
/// after its record (before START), the keeper before and after it forks the host, and the
/// module after the release.
#[test]
fn a_launch_killed_at_any_point_leaves_an_adoptable_host_or_a_gone_record() {
    for (point, victim, expected) in [
        (Some("module:after_spawn"), Victim::Module, Left::Gone),
        (Some("module:after_record"), Victim::Module, Left::Gone),
        (
            Some("holder:before_keeper_record"),
            Victim::Holder,
            Left::Gone,
        ),
        (
            Some("holder:after_keeper_record"),
            Victim::Holder,
            Left::Gone,
        ),
        (
            Some("holder:after_keeper_record"),
            Victim::Keeper,
            Left::Gone,
        ),
        (
            Some("holder:after_host_capture"),
            Victim::Holder,
            Left::Gone,
        ),
        (
            Some("holder:after_host_capture"),
            Victim::Keeper,
            Left::Gone,
        ),
        (Some("holder:after_host_record"), Victim::Holder, Left::Gone),
        (None, Victim::Module, Left::Adoptable),
    ] {
        let label = format!(
            "kill-{}-{victim:?}",
            point.unwrap_or("after-release").replace(':', "-")
        );
        assert_eq!(kill_at(&label, point, victim), expected, "{label}");
    }
}

/// A held host with a tool it started in a session of its own, which ignores SIGTERM: the
/// shell forks the tool through `python3` (which leaves its group for a session of its own
/// before it runs the tool), ignores SIGTERM, and becomes the stand-in host.
fn stubborn_host_with_a_tool(rig: &Rig) -> LaunchSpec {
    let tool = rig.bin.join("tool-sleep");
    copy_executable(std::path::Path::new("/bin/sleep"), &tool);
    LaunchSpec {
        program: "/bin/sh".into(),
        args: vec![
            "-c".into(),
            format!(
                "python3 -c 'import os, sys; os.setsid(); os.execv(sys.argv[1], sys.argv[1:])' {} 8 & trap '' TERM; exec {} 600",
                tool.display(),
                rig.host.display()
            ),
        ],
        ..rig.spec(600)
    }
}

fn term_host(rig: &Rig, grace: Duration, ignores_term: bool) -> LaunchSpec {
    let python = rig.bin.join("host-python");
    copy_executable(std::path::Path::new("/usr/bin/python3"), &python);
    let ready = rig.root.join("term-ready");
    let ended = rig.root.join("term-ended");
    let handler = if ignores_term {
        "signal.SIG_IGN"
    } else {
        "lambda *_: (time.sleep(1), pathlib.Path(sys.argv[2]).touch(), sys.exit(0))"
    };
    LaunchSpec {
        program: python,
        args: vec![
            "-c".into(),
            format!(
                "import signal, time, pathlib, sys; signal.signal(signal.SIGTERM, {handler}); pathlib.Path(sys.argv[1]).touch(); signal.pause()"
            ),
            ready.to_str().unwrap().into(),
            ended.to_str().unwrap().into(),
        ],
        term_grace: Some(grace),
        ..rig.spec(600)
    }
}

#[test]
fn a_term_grace_host_exits_normally_before_its_grace_without_a_forced_ladder() {
    let mut rig = Rig::new("holder-term-clean");
    let grace = Duration::from_secs(5);
    let spec = term_host(&rig, grace, false);
    rig.standin_spec(
        json!({"pause_at": "holder:attachment_closing", "marker_dir": rig.markers}),
        &spec,
    );
    let record = wait_for_host(&rig);
    wait_until(Duration::from_secs(10), "the host's TERM handler", || {
        rig.root.join("term-ready").exists()
    });
    runtime().block_on(async {
        let credentials = rig.credentials();
        let previous = client::hello(&credentials, "instance-a", 1).await.unwrap();
        drop(previous);
        // Keep a worker blocked closing the old attachment, even after the new attachment
        // hears the host's exit. The holder must leave without waiting for that worker.
        let closing = rig.markers.join("paused-holder-attachment_closing");
        wait_until(
            Duration::from_secs(10),
            "the old attachment closing",
            || closing.exists(),
        );
        let mut attached = client::hello(&credentials, "instance-b", 2).await.unwrap();
        let started = Instant::now();
        attached.stop("shutdown").await.unwrap();
        let notice = tokio::time::timeout(grace + stop_bound(), attached.next())
            .await
            .unwrap()
            .unwrap();
        let Some(FromHolder::Exit(notice)) = notice else {
            panic!("not an exit notice: {notice:?}");
        };
        assert_eq!(notice.reason, ExitReason::Stopped);
        assert_eq!(
            notice.status,
            Some(0),
            "the TERM handler was killed instead of finishing"
        );
        assert!(rig.root.join("term-ended").exists());
        println!(
            "TERM host: request_to_notice={:?}, exit_marker_to_notice={:?}",
            started.elapsed(),
            std::fs::metadata(rig.root.join("term-ended"))
                .unwrap()
                .modified()
                .unwrap()
                .elapsed()
                .unwrap()
        );
        assert!(
            started.elapsed() < grace / 2,
            "the polite wait did not end early"
        );
        wait_until(stop_bound(), "holder, keeper and host gone", || {
            record::absence(&record) == Absence::Gone
        });
        assert!(
            !record::stop_report_path(&rig.dir(), HOST_ID).exists(),
            "the holder asked for a forced ladder despite the host's normal exit"
        );
        let log = std::fs::read_to_string(record::holder_log_path(&rig.dir(), HOST_ID)).unwrap();
        assert!(log.contains("phase=term"), "{log}");
    });
}

#[test]
fn a_term_grace_host_that_ignores_term_reaches_the_forced_ladder_after_its_grace() {
    let rig = Rig::new("holder-term-forced");
    let grace = Duration::from_millis(300);
    rig.launch(&term_host(&rig, grace, true)).unwrap();
    let record = wait_for_host(&rig);
    wait_until(Duration::from_secs(10), "the host to ignore TERM", || {
        rig.root.join("term-ready").exists()
    });
    runtime().block_on(async {
        let mut attached = client::hello(&rig.credentials(), "instance-a", 1)
            .await
            .unwrap();
        let started = Instant::now();
        attached.stop("shutdown").await.unwrap();
        let notice = tokio::time::timeout(grace + stop_bound(), attached.next())
            .await
            .unwrap()
            .unwrap();
        let Some(FromHolder::Exit(notice)) = notice else {
            panic!("not an exit notice: {notice:?}")
        };
        assert_eq!(notice.status, Some(libc::SIGKILL));
        assert!(started.elapsed() >= grace + thalamus_host_supervisor::KEEPER_GRACE);
        wait_until(stop_bound(), "holder, keeper and host gone", || {
            record::absence(&record) == Absence::Gone
        });
        let report: Value = serde_json::from_slice(
            &std::fs::read(record::stop_report_path(&rig.dir(), HOST_ID)).unwrap(),
        )
        .unwrap();
        let phases = report["phases"].as_array().unwrap();
        assert_eq!(phases.len(), 2, "{report}");
        assert_eq!(phases[0]["phase"], "before_sigterm");
        assert_eq!(phases[1]["phase"], "before_sigkill");
        let log = std::fs::read_to_string(record::holder_log_path(&rig.dir(), HOST_ID)).unwrap();
        assert!(log.contains("phase=forced_ladder"), "{log}");
    });
}

#[test]
fn an_rpc_launch_cannot_also_name_a_term_grace() {
    let rig = Rig::new("holder-rpc-term-refused");
    let spec = LaunchSpec {
        rpc: true,
        term_grace: Some(Duration::from_secs(1)),
        ..rig.spec(600)
    };
    let error = rig.launch(&spec).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("rpc and term_grace cannot be set together"),
        "{error}"
    );
    assert!(rig.record().is_none());
    assert!(rig.ours().is_empty());
}

fn wait_for_host(rig: &Rig) -> HolderRecord {
    wait_until(Duration::from_secs(10), "the host's record", || {
        rig.record().is_some_and(|record| record.host.is_some())
    });
    rig.record().unwrap()
}

/// The holder killed while its host runs: the keeper, the host's parent, sees it (the
/// parent-death signal and its watch on the holder's pid) and stops the host by its pid:
/// SIGTERM, which this host ignores, then SIGKILL once the keeper's grace has passed, then
/// it reaps it. Before each signal it lists the host's direct children in its stop report;
/// the host's tool, in a session of its own, is listed as leading its group and is never
/// signalled. Every process of the launch is then gone, and the next launch starts a host
/// through a new holder.
#[test]
fn a_killed_holder_has_its_keeper_stop_the_host_and_report_its_children() {
    let rig = Rig::new("holder-killed");
    rig.launch(&stubborn_host_with_a_tool(&rig)).unwrap();
    let record = wait_for_host(&rig);
    let host = record.host.clone().unwrap().identity;
    let tool_exe = rig.bin.join("tool-sleep");
    wait_until(Duration::from_secs(10), "the host's tool", || {
        rig.ours()
            .iter()
            .any(|(_, parent, exe)| *exe == tool_exe && *parent == host.pid)
    });
    wait_until(Duration::from_secs(10), "the host to run", || {
        std::fs::read_link(format!("/proc/{}/exe", host.pid)).is_ok_and(|exe| exe == rig.host)
    });
    let tool = rig
        .ours()
        .into_iter()
        .find(|(_, _, exe)| *exe == tool_exe)
        .map(|(identity, _, _)| identity)
        .unwrap();
    assert_eq!(tool.group, tool.pid, "the tool leads its own group");
    rig.kill(&record.holder.identity);
    let killed = Instant::now();
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(
        read_identity(host.pid).unwrap().as_ref(),
        Some(&host),
        "the host that ignores SIGTERM ended before the keeper's grace"
    );
    wait_until(
        thalamus_host_supervisor::KEEPER_GRACE
            + thalamus_host_supervisor::REAP_MARGIN
            + Duration::from_secs(1),
        "the host proven gone",
        || thalamus_harness::process_identity::proven_gone(&host),
    );
    assert!(killed.elapsed() >= thalamus_host_supervisor::KEEPER_GRACE);
    let report: Value = serde_json::from_slice(
        &std::fs::read(record::stop_report_path(&rig.dir(), HOST_ID)).unwrap(),
    )
    .unwrap();
    let phases = report["phases"].as_array().unwrap();
    assert_eq!(phases.len(), 2, "{report}");
    for (phase, name) in phases.iter().zip(["before_sigterm", "before_sigkill"]) {
        assert_eq!(phase["phase"], name, "{report}");
        let children = phase["children"].as_array().unwrap();
        assert_eq!(children.len(), 1, "{report}");
        assert_eq!(children[0]["pid"], tool.pid, "{report}");
        assert_eq!(children[0]["start"], tool.start, "{report}");
        assert_eq!(children[0]["leads_group"], true, "{report}");
    }
    assert_eq!(
        read_identity(tool.pid).unwrap().as_ref(),
        Some(&tool),
        "the host's tool was signalled"
    );
    wait_until(stop_bound(), "holder, keeper and host gone", || {
        record::absence(&rig.record().unwrap()) == Absence::Gone
    });
    rig.kill(&tool);
    rig.launch(&rig.spec(600)).unwrap();
    wait_until(Duration::from_secs(10), "the next host", || {
        rig.hosts().len() == 1
    });
}

/// The holder killed while its keeper is paused: nothing stops the host, which stays alive
/// and unsignalled, its record isn't proven gone, and no second host launches for the host
/// id. Once the keeper runs again it stops the host, and the host id launches again.
#[test]
fn a_paused_keeper_leaves_its_host_running_and_unreplaced() {
    let rig = Rig::new("holder-paused-keeper");
    rig.launch(&rig.spec(600)).unwrap();
    let record = wait_for_host(&rig);
    let keeper = record.keeper.clone().unwrap().identity;
    let host = record.host.clone().unwrap().identity;
    // The host is recorded before the keeper lets it run: wait until it runs the host's
    // program, so the keeper is paused with its host running, not still waiting to start.
    wait_until(Duration::from_secs(10), "the host to run", || {
        std::fs::read_link(format!("/proc/{}/exe", host.pid)).is_ok_and(|exe| exe == rig.host)
    });
    assert!(signal_process(&keeper, thalamus_harness::process_identity::STOP).unwrap());
    rig.kill(&record.holder.identity);
    std::thread::sleep(stop_bound());
    assert_eq!(
        read_identity(host.pid).unwrap().as_ref(),
        Some(&host),
        "the host was stopped with its keeper paused"
    );
    assert_eq!(
        record::absence(&rig.record().unwrap()),
        Absence::NotProven(vec!["keeper", "host"])
    );
    assert!(matches!(
        rig.launch(&rig.spec(600)),
        Err(LaunchError::Held(_))
    ));
    assert_eq!(rig.hosts().len(), 1, "{:?}", rig.ours());
    assert!(signal_process(&keeper, libc::SIGCONT).unwrap());
    wait_until(stop_bound(), "the resumed keeper's stop", || {
        record::absence(&rig.record().unwrap()) == Absence::Gone
    });
    rig.launch(&rig.spec(600)).unwrap();
    wait_until(Duration::from_secs(10), "the next host", || {
        rig.hosts().len() == 1
    });
}

/// A holder whose log can't be written (a full disk; here its log is `/dev/full`) still
/// does its work: a log line it can't write is dropped, never a panic that ends the task
/// that logged. When its keeper dies the holder still stops the host, records
/// `keeper_lost`, and exits once the next instance has heard it; the keeper's own logging
/// to the same file can't panic either.
#[cfg(target_os = "linux")]
#[test]
fn a_holder_with_a_full_log_still_stops_its_host_when_its_keeper_dies() {
    let rig = Rig::new("holder-full-log");
    record::private_dir(&rig.dir()).unwrap();
    let holder_log = record::holder_log_path(&rig.dir(), HOST_ID);
    // A launch moves the previous holder log aside before it opens a fresh one, which would
    // move this link away too. With `.prev` a non-empty directory the move fails, and the
    // launch opens the log it finds, the link, for append.
    std::fs::create_dir_all(record::previous_log_path(&holder_log).join("inside")).unwrap();
    std::os::unix::fs::symlink("/dev/full", &holder_log).unwrap();
    rig.launch(&rig.spec(600)).unwrap();
    assert_eq!(
        std::fs::read_link(&holder_log).unwrap(),
        std::path::Path::new("/dev/full"),
        "the launch moved the holder's log aside"
    );
    let record = wait_for_host(&rig);
    let host = record.host.clone().unwrap().identity;
    let keeper = record.keeper.clone().unwrap().identity;
    wait_until(Duration::from_secs(10), "the host to run", || {
        std::fs::read_link(format!("/proc/{}/exe", host.pid)).is_ok_and(|exe| exe == rig.host)
    });
    // The host runs before its keeper's acknowledgement of the start reaches the holder. A
    // keeper killed in that gap ends the holder's start sequence instead: the holder stops
    // the host and exits at once (the case of
    // `a_keeper_lost_before_its_start_acknowledgement_leaves_no_host_running`), and no
    // instance is left to hear the end. Under load the kill landed there. This case is about
    // a serving holder, so it kills the keeper only once the holder answers, which it does
    // only after its start sequence finished and it watches its keeper.
    let credentials = rig.credentials();
    let described = runtime()
        .block_on(async {
            tokio::time::timeout(Duration::from_secs(10), client::describe(&credentials)).await
        })
        .expect("the holder never answered: its start sequence didn't finish")
        .unwrap();
    assert!(described.host_alive, "{described:?}");
    assert_eq!(described.exit, None);
    assert!(signal_process(&keeper, KILL).unwrap());
    wait_until(
        thalamus_host_supervisor::NOTICE_MARGIN
            + thalamus_host_supervisor::KEEPER_GRACE
            + thalamus_host_supervisor::REAP_MARGIN
            + Duration::from_secs(1),
        "the host proven gone after its keeper's death",
        || thalamus_harness::process_identity::proven_gone(&host),
    );
    // The end waits for the next instance, which hears it; the holder then exits.
    wait_until(Duration::from_secs(10), "the recorded end", || {
        rig.record()
            .is_some_and(|record| record.exit_reason == Some(ExitReason::KeeperLost))
    });
    runtime().block_on(async {
        let attached = client::hello(&credentials, "instance-a", 1).await.unwrap();
        assert_eq!(
            attached.exit.map(|exit| exit.reason),
            Some(ExitReason::KeeperLost)
        );
    });
    wait_until(stop_bound(), "the holder's exit", || {
        record::absence(&rig.record().unwrap()) == Absence::Gone
    });
}

/// The parent pid of `pid`, from `/proc/<pid>/stat`; `None` once it is gone.
#[cfg(feature = "keeper-test-seams")]
fn parent_of(pid: u32) -> Option<u32> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    stat.rsplit_once(") ")?
        .1
        .split_whitespace()
        .nth(1)?
        .parse()
        .ok()
}

/// The keeper dies after it has let its host run but before its acknowledgement of the
/// start reaches the holder. The holder is then still inside its start sequence, waiting
/// for that acknowledgement, and hasn't begun watching its keeper. Even so, the host must
/// not outlive both the keeper and the holder: it is stopped within the same bound as a
/// keeper lost later.
///
/// The keeper's test seam `THALAMUS_TEST_EXIT_BEFORE_EXEC_ACK` (in the host supervisor
/// crate, compiled in only with this crate's `keeper-test-seams` feature) makes the keeper
/// wait for its host's exit after letting it run and before it acknowledges the start. That
/// holds open, for as long as the test needs, the gap a keeper killed under load can fall
/// into.
#[cfg(feature = "keeper-test-seams")]
#[test]
fn a_keeper_lost_before_its_start_acknowledgement_leaves_no_host_running() {
    let mut rig = Rig::new("holder-keeper-lost-before-ack");
    let mut spec = rig.spec(600);
    spec.env
        .insert("THALAMUS_TEST_EXIT_BEFORE_EXEC_ACK".into(), "1".into());
    // The holder writes this marker only if its start sequence finishes, that is, once the
    // keeper's acknowledgement arrived. With the seam held it must never appear.
    let started = rig.markers.join("paused-holder-after_start");
    rig.standin_spec(
        json!({"pause_at": "holder:after_start", "marker_dir": rig.markers}),
        &spec,
    );
    let record = wait_for_host(&rig);
    let holder = record.holder.identity.clone();
    let host = record.host.clone().unwrap().identity;
    let keeper = record.keeper.clone().unwrap().identity;
    wait_until(Duration::from_secs(10), "the host to run", || {
        std::fs::read_link(format!("/proc/{}/exe", host.pid)).is_ok_and(|exe| exe == rig.host)
    });
    std::thread::sleep(Duration::from_millis(500));
    assert!(
        !started.exists(),
        "the keeper acknowledged the start, so its test seam isn't compiled in"
    );
    assert_eq!(parent_of(host.pid), Some(keeper.pid));
    assert!(signal_process(&keeper, KILL).unwrap());
    wait_until(stop_bound(), "the holder's exit", || {
        thalamus_harness::process_identity::proven_gone(&holder)
    });
    let bound = thalamus_host_supervisor::NOTICE_MARGIN
        + thalamus_host_supervisor::KEEPER_GRACE
        + thalamus_host_supervisor::REAP_MARGIN
        + Duration::from_secs(1);
    let deadline = Instant::now() + bound;
    while !thalamus_harness::process_identity::proven_gone(&host) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(
        thalamus_harness::process_identity::proven_gone(&host),
        "the host {} still runs {bound:?} after its keeper's death, its holder gone; its parent \
         is now {:?}; the holder's log:\n{}",
        host.pid,
        parent_of(host.pid),
        rig.holder_log()
    );
}

/// A holder whose watcher panics leaves at once: nothing else would notice its host's end
/// or its keeper's loss. Its keeper then sees it gone and stops the host.
#[test]
fn a_holder_whose_watcher_panics_exits_and_its_keeper_stops_the_host() {
    let mut rig = Rig::new("holder-watcher-panic");
    let spec = rig.spec(600);
    rig.standin_spec(json!({"watcher_panics": true}), &spec);
    let host = wait_for_host(&rig).host.unwrap().identity;
    wait_until(stop_bound(), "holder, keeper and host gone", || {
        record::absence(&rig.record().unwrap()) == Absence::Gone
    });
    assert!(thalamus_harness::process_identity::proven_gone(&host));
}

/// The time in nanoseconds since the epoch, as `date +%s%N` prints it.
fn now_nanos() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos()
}

/// The keeper dies on its own while the module and the holder live: the holder, the
/// keeper's parent, sends the host SIGTERM by its pid and start time within the notice
/// margin of the keeper's death, then SIGKILL after the keeper's grace, waits until the host
/// is proven gone, and tells the attached instance `exit` `keeper_lost`, which its record
/// keeps. No new keeper starts, the holder exits, and the next launch starts one host.
#[test]
fn a_lost_keeper_has_the_holder_stop_the_host_and_report_keeper_lost() {
    let rig = Rig::new("holder-keeper-lost");
    let term_at = rig.root.join("term-at");
    // The sleep keeps the shell in `wait` so it can trap SIGTERM without exiting.
    // The holder stops only the shell, so disconnect the sleep from both host output pipes.
    let spec = LaunchSpec {
        program: "/bin/sh".into(),
        args: vec![
            "-c".into(),
            format!(
                "trap 'date +%s%N >> {}' TERM; {} 600 >/dev/null 2>&1 & while true; do wait; done",
                term_at.display(),
                rig.host.display()
            ),
        ],
        ..rig.spec(600)
    };
    rig.launch(&spec).unwrap();
    let record = wait_for_host(&rig);
    let host = record.host.clone().unwrap().identity;
    let keeper = record.keeper.clone().unwrap().identity;
    wait_until(Duration::from_secs(10), "the host's shell to run", || {
        rig.ours().iter().any(|(_, parent, _)| *parent == host.pid)
    });
    let runtime = runtime();
    let credentials = rig.credentials();
    runtime.block_on(async {
        let mut attached = client::hello(&credentials, "instance-a", 1).await.unwrap();
        let killed_at = now_nanos();
        assert!(signal_process(&keeper, KILL).unwrap());
        let notice = tokio::time::timeout(
            thalamus_host_supervisor::NOTICE_MARGIN
                + thalamus_host_supervisor::KEEPER_GRACE
                + thalamus_host_supervisor::REAP_MARGIN
                + Duration::from_secs(1),
            attached.next(),
        )
        .await
        .expect("no exit notice after the keeper's death")
        .unwrap();
        match notice {
            Some(FromHolder::Exit(notice)) => assert_eq!(notice.reason, ExitReason::KeeperLost),
            other => panic!("not an exit notice: {other:?}"),
        }
        assert!(thalamus_harness::process_identity::proven_gone(&host));
        let term: u128 = std::fs::read_to_string(&term_at)
            .expect("the host never got SIGTERM")
            .lines()
            .next()
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        let margin = thalamus_host_supervisor::NOTICE_MARGIN.as_nanos();
        assert!(
            term >= killed_at && term - killed_at <= margin,
            "SIGTERM came {} ms after the keeper's death",
            (term.saturating_sub(killed_at)) / 1_000_000
        );
    });
    let record = rig.record().unwrap();
    assert_eq!(record.exit_reason, Some(ExitReason::KeeperLost));
    assert!(record.stopped);
    wait_until(stop_bound(), "the holder's exit", || {
        record::absence(&record) == Absence::Gone
    });
    let log = rig.holder_log();
    assert!(
        !log.contains("holder_host_output_cut_short:"),
        "the fixture kept a host output pipe open after the host exited: {log}"
    );
    assert!(
        !rig.ours().iter().any(|(_, _, exe)| *exe == rig.image),
        "a holder or keeper still runs: {:?}",
        rig.ours()
    );
    for (identity, _, _) in rig.ours() {
        rig.kill(&identity);
    }
    rig.launch(&rig.spec(600)).unwrap();
    wait_until(Duration::from_secs(10), "the next host", || {
        rig.hosts().len() == 1
    });
}

/// A host that exits on its own ends its holder: attached, the instance hears `exit`
/// `host_exited` with the host's status and holder and keeper leave within the stop bound;
/// detached, the holder records the reason, waits for the next `hello`, hands the exit over
/// in its welcome and only then leaves.
#[test]
fn a_host_that_exits_ends_its_holder_with_host_exited() {
    let runtime = runtime();
    let attached_rig = Rig::new("holder-host-exits-attached");
    attached_rig.launch(&attached_rig.spec(3)).unwrap();
    wait_for_host(&attached_rig);
    let credentials = attached_rig.credentials();
    runtime.block_on(async {
        let mut attached = client::hello(&credentials, "instance-a", 1).await.unwrap();
        let notice = tokio::time::timeout(Duration::from_secs(10), attached.next())
            .await
            .expect("no exit notice")
            .unwrap();
        match notice {
            Some(FromHolder::Exit(notice)) => {
                assert_eq!(notice.reason, ExitReason::HostExited);
                assert_eq!(notice.status, Some(0));
            }
            other => panic!("not an exit notice: {other:?}"),
        }
    });
    let record = attached_rig.record().unwrap();
    assert_eq!(record.exit_reason, Some(ExitReason::HostExited));
    wait_until(stop_bound(), "holder and keeper gone", || {
        record::absence(&record) == Absence::Gone
    });

    let detached_rig = Rig::new("holder-host-exits-detached");
    detached_rig.launch(&detached_rig.spec(1)).unwrap();
    wait_until(Duration::from_secs(10), "the recorded exit", || {
        detached_rig
            .record()
            .is_some_and(|record| record.exit_reason == Some(ExitReason::HostExited))
    });
    std::thread::sleep(Duration::from_secs(1));
    let record = detached_rig.record().unwrap();
    assert!(
        read_identity(record.holder.identity.pid)
            .unwrap()
            .is_some_and(|live| live == record.holder.identity),
        "the detached holder left before any instance heard its host's exit"
    );
    let credentials = detached_rig.credentials();
    let welcome = runtime
        .block_on(client::hello(&credentials, "instance-a", 1))
        .unwrap();
    assert_eq!(
        welcome.exit.as_ref().map(|notice| notice.reason),
        Some(ExitReason::HostExited)
    );
    wait_until(stop_bound(), "the holder's exit after its welcome", || {
        record::absence(&record) == Absence::Gone
    });
}

/// No instance attaches within the orphan bound (shortened here): the holder stops its host
/// with the keeper, records `orphan_stop`, and leaves. A host that already exited by
/// itself keeps `host_exited`, and its holder leaves at the bound.
#[test]
fn an_orphaned_holder_stops_its_host_and_records_orphan_stop() {
    let t0 = Instant::now();
    let mut rig = Rig::new("holder-orphan");
    step(t0, "rig");
    rig.standin_with(Some(json!({"orphan_ms": 1500})), &["600"], None);
    step(t0, "standin");
    let record = wait_for_host(&rig);
    step(t0, "host recorded");
    let host = record.host.clone().unwrap().identity;
    wait_until(Duration::from_secs(10), "the orphan stop", || {
        rig.record()
            .is_some_and(|record| record.exit_reason == Some(ExitReason::OrphanStop))
    });
    step(t0, "orphan stop recorded");
    wait_until(stop_bound(), "holder, keeper and host gone", || {
        record::absence(&rig.record().unwrap()) == Absence::Gone
    });
    assert!(thalamus_harness::process_identity::proven_gone(&host));
    step(t0, "first part done");

    // The second holder is held before it serves, so before its orphan bound starts, until
    // its host has exited by itself: the host's exit comes first whatever the machine's load,
    // where racing the host's 1 s against the 3 s bound flipped the reason to orphan_stop
    // once the host's exit came more than 2 s late.
    let mut exited = Rig::new("holder-orphan-exited");
    step(t0, "rig 2");
    let point = "holder:after_start";
    let overrides = json!({"orphan_ms": 3000, "pause_at": point, "marker_dir": exited.markers});
    exited.standin_with(Some(overrides), &["1"], Some(point));
    step(t0, "standin 2");
    let exited_host = exited.record().unwrap().host.unwrap().identity;
    wait_until(Duration::from_secs(10), "the host's own exit", || {
        thalamus_harness::process_identity::proven_gone(&exited_host)
    });
    step(t0, "host exited");
    exited.resume(point);
    wait_until(Duration::from_secs(10), "the recorded exit", || {
        exited
            .record()
            .is_some_and(|record| record.exit_reason == Some(ExitReason::HostExited))
    });
    step(t0, "host exit recorded");
    wait_until(
        Duration::from_secs(10),
        "the holder's exit at the bound",
        || record::absence(&exited.record().unwrap()) == Absence::Gone,
    );
    assert_eq!(
        exited.record().unwrap().exit_reason,
        Some(ExitReason::HostExited)
    );
}

/// A host with a control listener, run by [`Rig::http_spec`]. It announces its listener on
/// its stdout, takes only the password the holder gave it, and records what it was asked in
/// the case's markers folder:
/// - `GET /event`: server-sent events, one per `POST /emit` (`{"count": n}`); `"close":
///   true` ends every open stream, a break the holder must report.
/// - `GET /read?delay_ms=&tag=`: answered after the delay; `read-<tag>` says whether the
///   caller was still there (`answered`) or had gone (`cancelled`).
/// - `POST /mutate?name=&mode=`: appends a line to `mutations-<name>`; with `mode=lost` it
///   closes the connection without an answer, after taking effect.
/// - `GET /raw`: [`RAW_ANSWER`], byte for byte.
///
/// It also writes the plugin listener's address and token from its environment to
/// `plugin-link`. Run in the test runner itself it does nothing.
#[test]
fn standin_http_host() {
    use base64::Engine;
    let Ok(markers) = std::env::var(HTTP_HOST) else {
        return;
    };
    let markers = PathBuf::from(markers);
    let password = std::env::var(HOST_PASSWORD).unwrap();
    let expected = format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode(format!("opencode:{password}"))
    );
    // A token handed through an inherited pipe is read from the pipe, to its end.
    let piped = std::env::var(PLUGIN_TOKEN_FD)
        .ok()
        .map(|fd| std::fs::read_to_string(format!("/proc/self/fd/{fd}")).unwrap());
    if let (Ok(url), Some(token)) = (
        std::env::var(PLUGIN_URL),
        piped.or_else(|| std::env::var(PLUGIN_TOKEN).ok()),
    ) {
        std::fs::write(
            markers.join("plugin-link"),
            json!({"url": url, "token": token}).to_string(),
        )
        .unwrap();
    }
    let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    // What a host may print when it logs a request: its password, raw and in the form a
    // client sends it. The holder's copy into the host log must mask both.
    eprintln!("stand-in host password {password} authorization {expected}");
    {
        use std::io::Write;
        let mut out = std::io::stdout().lock();
        writeln!(
            out,
            "stand-in host listening on http://{}",
            listener.local_addr().unwrap()
        )
        .unwrap();
        out.flush().unwrap();
    }
    let streams = std::sync::Arc::new(std::sync::Mutex::new((0u64, Vec::new())));
    for stream in listener.incoming() {
        let Ok(stream) = stream else { continue };
        let (markers, expected, streams) = (markers.clone(), expected.clone(), streams.clone());
        std::thread::spawn(move || serve_http(stream, &markers, &expected, &streams));
    }
}

/// A stand-in for a host that speaks line records on its stdin and stdout, as Pi does in
/// RPC mode, when this test binary runs with `RPC_HOST` naming its markers folder. It
/// writes its environment's names and the holder's variables to `env`, writes 100 KiB to
/// its stderr, asks one question at once (`extension_ui_request`, method `confirm`, id
/// `q-start`), and then appends each line it reads to `received`, acting on:
/// - `{"type":"ask","id":..}`: asks that question;
/// - `{"type":"emit","count":n}`: writes `n` records `{"type":"event","n":k}`;
/// - `{"type":"long","bytes":n}`: writes one record at least `n` bytes long;
/// - `{"type":"deaf"}`: never reads its stdin again, and sleeps until it is killed.
///
/// It ignores SIGTERM, and at the end of its stdin it appends `stdin closed` to `received`
/// and exits 0: only a stop that closes its stdin first ends it with status 0.
#[test]
fn standin_rpc_host() {
    use std::io::{BufRead, Write};
    let Ok(markers) = std::env::var(RPC_HOST) else {
        return;
    };
    let markers = PathBuf::from(markers);
    // SAFETY: setting a signal's disposition to ignored, before any thread of ours runs.
    unsafe {
        libc::signal(libc::SIGTERM, libc::SIG_IGN);
    }
    let names: Vec<String> = std::env::vars_os()
        .map(|(name, _)| name.to_string_lossy().into_owned())
        .collect();
    std::fs::write(
        markers.join("env"),
        json!({
            "names": names,
            "managed_head": std::env::var("THALAMUS_MANAGED_HEAD").ok(),
            "endpoint": std::env::var("THALAMUS_HOLDER_ENDPOINT").ok(),
        })
        .to_string(),
    )
    .unwrap();
    let _ = std::io::stderr().write_all(&[b'e'; 100 << 10]);
    let say = |record: Value| {
        let mut out = std::io::stdout().lock();
        writeln!(out, "{record}").unwrap();
        out.flush().unwrap();
    };
    say(json!({"type": "extension_ui_request", "id": "q-start", "method": "confirm"}));
    for line in std::io::stdin().lock().lines() {
        let Ok(line) = line else { break };
        append_line(&markers.join("received"), &line);
        let record: Value = serde_json::from_str(&line).unwrap_or_default();
        match record["type"].as_str() {
            Some("ask") => say(json!({"type": "extension_ui_request", "id": record["id"],
                "method": "input", "title": "Name?"})),
            Some("emit") => {
                for n in 1..=record["count"].as_u64().unwrap_or(0) {
                    say(json!({"type": "event", "n": n}));
                }
            }
            Some("long") => {
                let bytes = record["bytes"].as_u64().unwrap_or(0) as usize;
                say(json!({"type": "long", "pad": "x".repeat(bytes)}));
            }
            Some("deaf") => loop {
                std::thread::sleep(Duration::from_secs(3600));
            },
            _ => {}
        }
    }
    append_line(&markers.join("received"), "stdin closed");
    std::process::exit(0);
}

type Streams = std::sync::Mutex<(u64, Vec<std::net::TcpStream>)>;

/// An answer whose bytes a reader that decodes and re-encodes JSON would change.
const RAW_ANSWER: &str = "{\"zeta\": 1,  \"alpha\": [2, 1]}";

fn append_line(path: &std::path::Path, line: &str) {
    use std::io::Write;
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .unwrap();
    // In one write: several threads append to the same file.
    file.write_all(format!("{line}\n").as_bytes()).unwrap();
}

fn serve_http(
    mut stream: std::net::TcpStream,
    markers: &std::path::Path,
    expected: &str,
    streams: &Streams,
) {
    use std::io::{BufRead, Read, Write};
    let mut reader = std::io::BufReader::new(stream.try_clone().unwrap());
    let mut line = String::new();
    if reader.read_line(&mut line).unwrap_or(0) == 0 {
        return;
    }
    let mut parts = line.split_whitespace();
    let method = parts.next().unwrap_or_default().to_owned();
    let target = parts.next().unwrap_or_default().to_owned();
    let (mut length, mut authorization) = (0usize, String::new());
    loop {
        let mut header = String::new();
        if reader.read_line(&mut header).unwrap_or(0) == 0 {
            return;
        }
        let header = header.trim_end();
        if header.is_empty() {
            break;
        }
        if let Some((name, value)) = header.split_once(':') {
            match name.trim().to_ascii_lowercase().as_str() {
                "content-length" => length = value.trim().parse().unwrap_or(0),
                "authorization" => authorization = value.trim().to_owned(),
                _ => {}
            }
        }
    }
    let mut body = vec![0u8; length];
    if reader.read_exact(&mut body).is_err() {
        return;
    }
    let respond = |stream: &mut std::net::TcpStream, status: u16, body: Value| {
        let body = body.to_string();
        let _ = write!(
            stream,
            "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        );
    };
    if authorization != expected {
        respond(&mut stream, 401, json!({"error": "unauthorized"}));
        return;
    }
    let (path, query) = target.split_once('?').unwrap_or((&target, ""));
    let param = |name: &str| {
        query
            .split('&')
            .find_map(|pair| pair.strip_prefix(&format!("{name}=")))
            .unwrap_or_default()
            .to_owned()
    };
    match (method.as_str(), path) {
        ("GET", "/event") => {
            let _ = write!(
                stream,
                "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\nconnection: close\r\n\r\n"
            );
            let _ = stream.flush();
            streams.lock().unwrap().1.push(stream);
            append_line(&markers.join("event-streams"), "open");
        }
        ("POST", "/emit") => {
            let mut request: Value = serde_json::from_slice(&body).unwrap_or_default();
            // Asked through the host-call listener, the count and close come in the query.
            if let Ok(count) = param("count").parse::<u64>() {
                request["count"] = json!(count);
            }
            if param("close") == "1" {
                request["close"] = json!(true);
            }
            let mut guard = streams.lock().unwrap();
            let (next, open) = &mut *guard;
            let pad = "x".repeat(param("pad").parse::<usize>().unwrap_or(0));
            for _ in 0..request["count"].as_u64().unwrap_or(0) {
                *next += 1;
                let event = if pad.is_empty() {
                    format!("data: {}\n\n", json!({"n": *next}))
                } else {
                    format!("data: {}\n\n", json!({"n": *next, "pad": pad}))
                };
                open.retain_mut(|open| open.write_all(event.as_bytes()).is_ok());
            }
            if request["close"].as_bool() == Some(true) {
                for open in open.drain(..) {
                    let _ = open.shutdown(std::net::Shutdown::Both);
                }
            }
            let last = *next;
            drop(guard);
            respond(&mut stream, 200, json!({"last": last}));
        }
        ("GET", "/read") => {
            std::thread::sleep(Duration::from_millis(
                param("delay_ms").parse().unwrap_or(0),
            ));
            stream.set_nonblocking(true).unwrap();
            let gone = matches!(stream.peek(&mut [0u8; 1]), Ok(0));
            stream.set_nonblocking(false).unwrap();
            std::fs::write(
                markers.join(format!("read-{}", param("tag"))),
                if gone { "cancelled" } else { "answered" },
            )
            .unwrap();
            respond(&mut stream, 200, json!({"read": param("tag")}));
        }
        ("GET", "/raw") => {
            // Bytes a re-encoding reader would change: keys out of order, spacing kept.
            let body = RAW_ANSWER;
            let _ = write!(
                stream,
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            );
        }
        ("POST", "/mutate") => {
            append_line(
                &markers.join(format!("mutations-{}", param("name"))),
                "taken",
            );
            if param("mode") == "lost" {
                let _ = stream.shutdown(std::net::Shutdown::Both);
                return;
            }
            respond(&mut stream, 200, json!({"done": param("name")}));
        }
        // A server that is still starting: it takes prompts and answers none of them until
        // the `started` marker exists.
        ("POST", path) if path.ends_with("/prompt") => {
            let prompt: Value = serde_json::from_slice(&body).unwrap();
            append_line(
                &markers.join("mutations-prompts"),
                prompt["id"].as_str().unwrap(),
            );
            wait_until(Duration::from_secs(60), "the server's start", || {
                markers.join("started").exists()
            });
            respond(&mut stream, 200, json!({"data": {"id": prompt["id"]}}));
        }
        ("POST", path) if path.ends_with("/interrupt") => {
            respond(&mut stream, 200, json!({"interrupted": true}));
        }
        _ => respond(&mut stream, 404, json!({"error": "no route"})),
    }
}

/// One plugin call to the holder's plugin listener at `url`, as the host's plugin makes it:
/// its status and body.
fn plugin_call(url: &str, token: Option<&str>, body: &str) -> (u16, String) {
    use std::io::{Read, Write};
    let address = url.strip_prefix("http://").unwrap();
    let mut stream = std::net::TcpStream::connect(address).unwrap();
    let authorization = token
        .map(|token| format!("authorization: Bearer {token}\r\n"))
        .unwrap_or_default();
    write!(
        stream,
        "POST /plugin/ask HTTP/1.1\r\nhost: {address}\r\n{authorization}content-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).unwrap();
    let status = answer
        .split_whitespace()
        .nth(1)
        .and_then(|status| status.parse().ok())
        .unwrap_or(0);
    let body = answer
        .split_once("\r\n\r\n")
        .map(|(_, body)| body.to_owned())
        .unwrap_or_default();
    (status, body)
}

/// The holder's next message to `attachment`.
async fn next_message(attachment: &mut Attachment) -> FromHolder {
    tokio::time::timeout(Duration::from_secs(10), attachment.next())
        .await
        .expect("no message from the holder")
        .unwrap()
        .expect("the holder closed the connection")
}

/// The next `count` events and catch-ups, as `<position>:<n>` for an event carrying the
/// host's `n`, and `catch_up <reason> <next>`.
async fn stream_of(attachment: &mut Attachment, count: usize) -> Vec<String> {
    let mut seen = Vec::new();
    while seen.len() < count {
        let message = tokio::time::timeout(Duration::from_secs(10), attachment.next())
            .await
            .unwrap_or_else(|_| panic!("no message from the holder after {seen:?}"))
            .unwrap()
            .expect("the holder closed the connection");
        match message {
            FromHolder::Event { position, data } => {
                let data: Value = serde_json::from_str(&data).unwrap();
                seen.push(format!("{position}:{}", data["n"]));
            }
            FromHolder::CatchUp { next, reason, .. } => {
                seen.push(format!("catch_up {reason} {next}"))
            }
            other => panic!("not an event: {other:?} after {seen:?}"),
        }
    }
    seen
}

/// Have the stand-in HTTP host emit `count` events (and close its event streams, with
/// `close`), asked through the holder's host-call listener as `attachment`'s instance.
fn emit(attachment: &Attachment, count: u64, op_id: &str, close: bool) {
    let grant = attachment.proxy.clone().expect("a host-call grant");
    let path = format!("/emit?count={count}&close={}", u8::from(close));
    let (status, _, body) = proxy_call(
        &grant,
        Some(attachment.generation),
        "POST",
        &path,
        &[("x-thalamus-op", op_id)],
    );
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
}

/// The next line longer than 1 MiB that `attachment` takes from the stand-in line host, as
/// the holder forwarded it. A catch-up on the way fails.
async fn long_line(attachment: &mut Attachment) -> String {
    loop {
        let message = tokio::time::timeout(Duration::from_secs(10), attachment.next())
            .await
            .unwrap_or_else(|_| panic!("no long line"))
            .unwrap()
            .expect("the holder closed the connection");
        match message {
            FromHolder::Event { data, .. } if data.len() > 1 << 20 => return data,
            FromHolder::CatchUp { reason, .. } if reason != "fresh" => {
                panic!("a catch-up ({reason}) in place of a line")
            }
            _ => {}
        }
    }
}

/// No single host event may overflow the control line. A host with a control listener
/// has an event larger than 1 MiB replaced by a break, so the instance catches up; the
/// events around it arrive as usual.
#[test]
fn a_control_hosts_event_too_large_to_forward_becomes_a_catch_up() {
    let rig = Rig::new("holder-event-too-large");
    rig.launch(&rig.http_spec()).unwrap();
    wait_for_host(&rig);
    wait_until(Duration::from_secs(10), "the holder's event stream", || {
        rig.event_streams() == 1
    });
    let credentials = rig.credentials();
    runtime().block_on(async {
        let mut a = client::hello(&credentials, "instance-a", 1).await.unwrap();
        a.subscribe(None).await.unwrap();
        assert_eq!(stream_of(&mut a, 1).await, ["catch_up fresh 1"]);
        emit(&a, 1, "emit-small", false);
        let grant = a.proxy.clone().unwrap();
        let (status, _, _) = tokio::task::spawn_blocking(move || {
            proxy_call(
                &grant,
                Some(1),
                "POST",
                &format!("/emit?count=1&pad={}", 2 << 20),
                &[("x-thalamus-op", "emit-big")],
            )
        })
        .await
        .unwrap();
        assert_eq!(status, 200);
        emit(&a, 1, "emit-after", false);
        assert_eq!(stream_of(&mut a, 3).await, ["1:1", "catch_up gap 3", "3:3"]);
    });
}

/// A line-record host's line longer than 1 MiB is not turned into a catch-up: it reaches
/// the instance cut to `RECORD_KEEP` bytes, one more than the module's reader keeps whole,
/// so that reader still sees an over-long line.
#[test]
fn a_line_hosts_long_line_arrives_cut_not_as_a_catch_up() {
    let rig = Rig::new("holder-rpc-long");
    rig.launch(&rig.rpc_spec()).unwrap();
    wait_for_host(&rig);
    let credentials = rig.credentials();
    runtime().block_on(async {
        let mut a = client::hello(&credentials, "instance-a", 1).await.unwrap();
        a.subscribe(None).await.unwrap();
        a.mutate(line("long-1", json!({"type": "long", "bytes": 2 << 20})))
            .await
            .unwrap();
        let cut = long_line(&mut a).await;
        assert_eq!(cut.len(), thalamus_holder::rpc::RECORD_KEEP);
    });
}

/// The plugin reaches the module only through the holder's plugin listener and token: a
/// call without the token is refused, and with no instance attached it is answered `503`
/// `recovering`. A request goes to the attached instance tagged with its generation; when a
/// newer instance attaches the request passes to it at its generation, the displaced
/// instance's late answer is refused, and the plugin gets the newer instance's answer. An
/// instance that leaves with a request in flight leaves the plugin `503` `recovering`.
#[test]
fn plugin_requests_follow_the_attached_generation() {
    use base64::Engine;
    let rig = Rig::new("holder-plugin");
    rig.launch(&rig.http_spec()).unwrap();
    wait_for_host(&rig);
    let (url, token) = rig.plugin_link();
    assert_eq!(plugin_call(&url, None, "{}").0, 401);
    assert_eq!(plugin_call(&url, Some("wrong"), "{}").0, 401);
    let (status, body) = plugin_call(&url, Some(&token), "{}");
    assert_eq!(status, 503);
    assert!(body.contains("recovering"), "{body}");
    let credentials = rig.credentials();
    runtime().block_on(async {
        let mut a = client::hello(&credentials, "instance-a", 1).await.unwrap();
        let call = {
            let (url, token) = (url.clone(), token.clone());
            std::thread::spawn(move || plugin_call(&url, Some(&token), r#"{"ask":1}"#))
        };
        let FromHolder::PluginRequest {
            id,
            generation,
            method,
            path,
            body,
            resent,
            ..
        } = next_message(&mut a).await
        else {
            panic!("not a plugin request");
        };
        assert!(!resent, "a request sent the first time was marked resent");
        assert_eq!(
            (generation, method.as_str(), path.as_str()),
            (1, "POST", "/plugin/ask")
        );
        assert_eq!(
            base64::engine::general_purpose::STANDARD
                .decode(body)
                .unwrap(),
            br#"{"ask":1}"#
        );
        let mut b = client::hello(&credentials, "instance-b", 2).await.unwrap();
        match next_message(&mut b).await {
            FromHolder::PluginRequest {
                id: moved,
                generation,
                resent,
                ..
            } => assert_eq!((moved, generation, resent), (id, 2, true)),
            other => panic!("the request didn't pass to the newer instance: {other:?}"),
        }
        match client::plugin_response_once(&credentials, 1, id, 200, br#"{"from":"a"}"#).await {
            Err(client::ClientError::Refused { code, .. }) => assert_eq!(code, "stale_generation"),
            other => panic!("the displaced instance's answer was taken: {other:?}"),
        }
        b.plugin_response(id, 200, br#"{"from":"b"}"#)
            .await
            .unwrap();
        let (status, body) = call.join().unwrap();
        assert_eq!(status, 200);
        assert_eq!(body, r#"{"from":"b"}"#);
        assert!(
            !client::plugin_response_once(&credentials, 2, id, 200, b"{}")
                .await
                .unwrap(),
            "an answered request took a second answer"
        );
        let call = {
            let (url, token) = (url.clone(), token.clone());
            std::thread::spawn(move || plugin_call(&url, Some(&token), "{}"))
        };
        assert!(matches!(
            next_message(&mut b).await,
            FromHolder::PluginRequest { .. }
        ));
        drop(b);
        let (status, body) = call.join().unwrap();
        assert_eq!(status, 503);
        assert!(body.contains("recovering"), "{body}");
    });
}

/// Events carry positions. A newer instance resumes from the position it took last and
/// gets exactly the events after it, from the holder's buffer then live, with no gap and no
/// repeat. A position the bounded buffer no longer holds is answered with a full catch-up
/// first, and so is a break in the holder's own stream of the host's events.
#[test]
fn a_subscription_resumes_by_position_and_catches_up_when_it_must() {
    let t0 = Instant::now();
    let mut rig = Rig::new("holder-events");
    step(t0, "rig");
    let spec = rig.http_spec();
    step(t0, "http spec");
    rig.standin_spec(json!({"event_buffer": 4}), &spec);
    step(t0, "standin");
    wait_for_host(&rig);
    step(t0, "host recorded");
    wait_until(Duration::from_secs(10), "the holder's event stream", || {
        rig.event_streams() == 1
    });
    step(t0, "event stream");
    let credentials = rig.credentials();
    runtime().block_on(async {
        let mut a = client::hello(&credentials, "instance-a", 1).await.unwrap();
        a.subscribe(None).await.unwrap();
        assert_eq!(stream_of(&mut a, 1).await, ["catch_up fresh 1"]);
        emit(&a, 3, "emit-a", false);
        assert_eq!(stream_of(&mut a, 3).await, ["1:1", "2:2", "3:3"]);
        step(t0, "first instance's events");

        let mut b = client::hello(&credentials, "instance-b", 2).await.unwrap();
        emit(&b, 2, "emit-b1", false);
        // Let both events reach the holder before b resumes, so they come from its buffer.
        tokio::time::sleep(Duration::from_millis(500)).await;
        b.subscribe(Some(3)).await.unwrap();
        emit(&b, 1, "emit-b2", false);
        assert_eq!(stream_of(&mut b, 3).await, ["4:4", "5:5", "6:6"]);
        emit(&b, 6, "emit-b3", false);
        assert_eq!(stream_of(&mut b, 6).await.len(), 6);
        step(t0, "second instance resumed");

        let mut c = client::hello(&credentials, "instance-c", 3).await.unwrap();
        c.subscribe(Some(6)).await.unwrap();
        assert_eq!(
            stream_of(&mut c, 5).await,
            ["catch_up evicted 9", "9:9", "10:10", "11:11", "12:12"]
        );
        step(t0, "third instance caught up");
        emit(&c, 0, "close", true);
        assert_eq!(stream_of(&mut c, 1).await, ["catch_up gap 14"]);
        step(t0, "gap reported");
        wait_until(
            Duration::from_secs(10),
            "the holder's new event stream",
            || rig.event_streams() == 2,
        );
        emit(&c, 1, "emit-c", false);
        assert_eq!(stream_of(&mut c, 1).await, ["14:13"]);
    });
}

/// The `type` of each record the stand-in line host wrote that `attachment` takes next,
/// up to `count` of them, skipping lines that aren't records (the test harness's own).
async fn records_of(attachment: &mut Attachment, count: usize) -> Vec<Value> {
    let mut seen = Vec::new();
    while seen.len() < count {
        let message = tokio::time::timeout(Duration::from_secs(10), attachment.next())
            .await
            .unwrap_or_else(|_| panic!("no message from the holder after {seen:?}"))
            .unwrap()
            .expect("the holder closed the connection");
        if let FromHolder::Event { data, .. } = message {
            if let Ok(record) = serde_json::from_str::<Value>(&data) {
                if record.is_object() {
                    seen.push(record);
                }
            }
        }
    }
    seen
}

/// A line, as op `op_id`.
fn line(op_id: &str, record: Value) -> Mutation {
    Mutation {
        op_id: op_id.into(),
        fingerprint: format!("line:{record}"),
        conflict: Some("stdin".into()),
        method: "LINE".into(),
        path: String::new(),
        body: Some(record),
        once: false,
        subject: None,
    }
}

/// A host that speaks line records, as a hosted Pi head runs under its holder:
/// - its launch environment names its head and the holder's plugin listener, and holds no
///   plugin token yet; its inventory record names it and the holder, with no port; its
///   stderr is kept to its cap;
/// - a question it asks while no instance is attached is answered cancelled by the holder;
///   one asked while an instance is attached is left to that instance, and answered
///   cancelled when the instance leaves without answering it;
/// - each `mutate` is one line on its stdin, written once: the same op asked for again is
///   answered from its record and never written again, and a displaced instance's line
///   never reaches it; its records come back as events;
/// - a stop closes its stdin first, and it ends by itself (status 0) though it ignores
///   SIGTERM.
#[test]
fn a_line_host_takes_each_line_once_and_its_questions_never_block() {
    let rig = Rig::new("holder-rpc");
    rig.launch(&rig.rpc_spec()).unwrap();
    let launched = wait_for_host(&rig);
    let env_file = rig.markers.join("env");
    wait_until(Duration::from_secs(10), "the host's environment", || {
        env_file.exists()
    });
    let env: Value = serde_json::from_slice(&std::fs::read(&env_file).unwrap()).unwrap();
    assert_eq!(env["managed_head"], "demo");
    assert!(
        env["endpoint"]
            .as_str()
            .is_some_and(|url| url.starts_with("http://127.0.0.1:")),
        "{env}"
    );
    assert!(
        env["names"]
            .as_array()
            .unwrap()
            .iter()
            .all(|name| !name.as_str().unwrap().contains("TOKEN")),
        "a plugin token was handed before the plugin reads it: {env}"
    );
    let inventory = rig.root.join("inventory.json");
    wait_until(Duration::from_secs(10), "the inventory record", || {
        inventory.exists()
    });
    let written: Value = serde_json::from_slice(&std::fs::read(&inventory).unwrap()).unwrap();
    assert_eq!(
        written["process"],
        serde_json::to_value(&launched.host.as_ref().unwrap().identity).unwrap()
    );
    assert_eq!(
        written["owner"],
        serde_json::to_value(&launched.holder.identity).unwrap()
    );
    assert!(written.get("port").is_none(), "{written}");
    wait_until(
        Duration::from_secs(10),
        "the detached question's answer",
        || {
            rig.received()
                .iter()
                .any(|line| line.contains("q-start") && line.contains("\"cancelled\":true"))
        },
    );
    let stderr = rig.markers.join("stderr");
    wait_until(Duration::from_secs(10), "the stderr log", || {
        std::fs::metadata(&stderr).is_ok_and(|meta| meta.len() == 64)
    });

    let credentials = rig.credentials();
    runtime().block_on(async {
        let mut a = client::hello(&credentials, "instance-a", 1).await.unwrap();
        a.subscribe(None).await.unwrap();
        let first = a
            .mutate(line("emit-1", json!({"type": "emit", "count": 2})))
            .await
            .unwrap();
        assert_eq!(first.state, OpState::Done);
        assert_eq!(first.result.as_ref().unwrap()["written"], true);
        let events: Vec<Value> = records_of(&mut a, 3)
            .await
            .into_iter()
            .filter(|record| record["type"] == "event")
            .collect();
        assert_eq!(
            events,
            [
                json!({"type": "event", "n": 1}),
                json!({"type": "event", "n": 2})
            ]
        );
        let again = a
            .mutate(line("emit-1", json!({"type": "emit", "count": 2})))
            .await
            .unwrap();
        assert_eq!(again.state, OpState::Done);
        // A line marked once gets its answer, and leaves no record behind it.
        let before = op_counts(&credentials).await;
        let once = a
            .mutate(Mutation {
                once: true,
                ..line("note-once", json!({"type": "note", "tag": "once"}))
            })
            .await
            .unwrap();
        assert_eq!(
            (
                once.state,
                once.once,
                &once.result.as_ref().unwrap()["written"]
            ),
            (OpState::Done, true, &json!(true))
        );
        assert_eq!(op_counts(&credentials).await, before);

        // A question while `a` is attached is left to `a`.
        a.mutate(line("ask-1", json!({"type": "ask", "id": "q-attached"})))
            .await
            .unwrap();
        let asked = records_of(&mut a, 1).await;
        assert_eq!(asked[0]["id"], "q-attached");
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(
            !rig.received()
                .iter()
                .any(|line| line.contains("q-attached") && line.contains("extension_ui_response")),
            "the holder answered a question an attached instance would"
        );
        // `a` leaves without answering: the holder answers it cancelled.
        drop(a);
        wait_until(
            Duration::from_secs(10),
            "the open question's answer",
            || {
                rig.received()
                    .iter()
                    .any(|line| line.contains("q-attached") && line.contains("\"cancelled\":true"))
            },
        );

        let mut b = client::hello(&credentials, "instance-b", 2).await.unwrap();
        match client::mutate_once(
            &credentials,
            1,
            line("stale-1", json!({"type": "note", "tag": "stale"})),
        )
        .await
        {
            Err(client::ClientError::Refused { code, .. }) => assert_eq!(code, "stale_generation"),
            other => panic!("a displaced instance's line was taken: {other:?}"),
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
        let received = rig.received();
        assert_eq!(
            received.iter().filter(|line| line.contains("emit")).count(),
            1,
            "an op was written twice: {received:?}"
        );
        assert!(
            !received.iter().any(|line| line.contains("stale")),
            "a displaced instance's line reached the host: {received:?}"
        );

        let stopped = Instant::now();
        b.stop("test").await.unwrap();
        wait_until(stop_bound(), "the host's end", || {
            rig.record()
                .is_some_and(|record| record.exit_reason == Some(ExitReason::Stopped))
        });
        assert!(
            stopped.elapsed() < Duration::from_secs(4),
            "{:?}",
            stopped.elapsed()
        );
    });
    let record = rig.record().unwrap();
    assert_eq!(record.exit_status, Some(0), "the host didn't end by itself");
    assert_eq!(
        rig.received().last().map(String::as_str),
        Some("stdin closed")
    );
    wait_until(stop_bound(), "holder and keeper gone", || {
        record::absence(&record) == Absence::Gone
    });
    assert!(
        !inventory.exists(),
        "the inventory record outlived the host"
    );
}

/// A line an instance sends in two parts, with a host record sent to that instance
/// between them, is taken whole: the holder keeps the first part while it writes the
/// record, writes the op to the host once, and the attachment stays usable.
#[cfg(feature = "test-support")]
#[test]
fn a_line_split_around_a_host_record_is_taken_whole() {
    let rig = Rig::new("holder-rpc-split");
    rig.launch(&rig.rpc_spec()).unwrap();
    wait_for_host(&rig);
    wait_until(
        Duration::from_secs(10),
        "the detached question's answer",
        || {
            rig.received()
                .iter()
                .any(|line| line.contains("q-start") && line.contains("\"cancelled\":true"))
        },
    );
    let credentials = rig.credentials();
    runtime().block_on(async {
        let mut a = client::hello(&credentials, "instance-a", 1).await.unwrap();
        a.subscribe(None).await.unwrap();
        let split = a
            .mutate_in_two_parts_for_test(
                line("note-split", json!({"type": "note", "tag": "split"})),
                async {
                    // An op on a connection of its own makes the host write a record, which
                    // the holder sends to `a` while it holds the first part of `a`'s line.
                    let emitted = client::mutate_once(
                        &credentials,
                        1,
                        line("emit-between", json!({"type": "emit", "count": 1})),
                    )
                    .await
                    .unwrap();
                    assert_eq!(emitted.state, OpState::Done);
                    tokio::time::sleep(Duration::from_millis(500)).await;
                },
            )
            .await
            .expect("the holder didn't take the line sent in two parts");
        assert_eq!(split.state, OpState::Done);
        assert_eq!(split.result.as_ref().unwrap()["written"], true);
        // The full catch-up also carries the question the host asked at its start.
        let events: Vec<Value> = records_of(&mut a, 2)
            .await
            .into_iter()
            .filter(|record| record["type"] == "event")
            .collect();
        assert_eq!(events, [json!({"type": "event", "n": 1})]);
        let after = a
            .mutate(line("note-after", json!({"type": "note", "tag": "after"})))
            .await
            .expect("the attachment ended after the split line");
        assert_eq!(after.state, OpState::Done);
        tokio::time::sleep(Duration::from_millis(300)).await;
        let received = rig.received();
        assert_eq!(
            received
                .iter()
                .filter(|line| line.contains("\"split\""))
                .count(),
            1,
            "{received:?}"
        );
        assert!(
            received.iter().any(|line| line.contains("\"after\"")),
            "{received:?}"
        );
        a.stop("test").await.unwrap();
    });
}

/// A stop ends a line host that stopped reading its stdin while a line larger than the
/// pipe holds is being written to it: the stop's grace starts when the stop is taken, and
/// at its end the keeper's ladder runs whatever the write is doing. The line cut off
/// partly written is reported lost, as any part-written line is.
#[test]
fn a_stop_ends_a_line_host_that_never_reads_its_stdin_within_the_grace() {
    let rig = Rig::new("holder-rpc-deaf");
    rig.launch(&rig.rpc_spec()).unwrap();
    let host = wait_for_host(&rig).host.unwrap().identity;
    wait_until(
        Duration::from_secs(10),
        "the detached question's answer",
        || rig.received().iter().any(|line| line.contains("q-start")),
    );
    let credentials = rig.credentials();
    runtime().block_on(async {
        let mut a = client::hello(&credentials, "instance-a", 1).await.unwrap();
        let deaf = a
            .mutate(line("deaf-1", json!({"type": "deaf"})))
            .await
            .unwrap();
        assert_eq!(deaf.state, OpState::Done);
        wait_until(Duration::from_secs(10), "the host to stop reading", || {
            rig.received().iter().any(|line| line.contains("deaf"))
        });
        // A pipe holds 64 KiB on Linux: this line's write blocks once the pipe is full.
        let big = line("big-1", json!({"type": "note", "pad": "x".repeat(1 << 20)}));
        let blocked = tokio::spawn(async move {
            let answer = a.mutate(big).await;
            (a, answer)
        });
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(
            !blocked.is_finished(),
            "a line its host doesn't read was answered: {:?}",
            blocked.await.map(|(_, answer)| answer)
        );
        client::stop_once(&credentials, 1, "test").await.unwrap();
        wait_until(
            thalamus_holder::rpc::STDIN_GRACE + stop_bound(),
            "the host's end within the stop's grace and the keeper's ladder",
            || thalamus_harness::process_identity::proven_gone(&host),
        );
        let (_, cut) = tokio::time::timeout(Duration::from_secs(10), blocked)
            .await
            .expect("the cut-off line was never answered")
            .unwrap();
        let cut = cut.unwrap();
        assert_eq!(cut.state, OpState::Unknown, "{cut:?}");
        assert_eq!(cut.result.as_ref().unwrap()["error"], "lost", "{cut:?}");
    });
}

/// One call to the holder's host-call listener under `grant`, made for `generation` (none
/// for a read-only grant), with `extra` headers: its status, its headers and its body.
fn proxy_call(
    grant: &ProxyGrant,
    generation: Option<u64>,
    method: &str,
    path: &str,
    extra: &[(&str, &str)],
) -> (u16, String, Vec<u8>) {
    use std::io::{Read, Write};
    let address = grant.endpoint.strip_prefix("http://").unwrap();
    let mut stream = std::net::TcpStream::connect(address).unwrap();
    let mut head = format!(
        "{method} {path} HTTP/1.1\r\nhost: {address}\r\nauthorization: Bearer {}\r\nconnection: close\r\ncontent-length: 2\r\ncontent-type: application/json\r\n",
        grant.token
    );
    if let Some(generation) = generation {
        head.push_str(&format!("x-thalamus-generation: {generation}\r\n"));
    }
    for (name, value) in extra {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    head.push_str("\r\n{}");
    stream.write_all(head.as_bytes()).unwrap();
    let mut answer = Vec::new();
    let _ = stream.read_to_end(&mut answer);
    let split = answer
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .unwrap_or(answer.len());
    let head = String::from_utf8_lossy(&answer[..split]).into_owned();
    let mut body = answer[(split + 4).min(answer.len())..].to_vec();
    if head
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked")
    {
        body = dechunk(&body);
    }
    let status = head
        .split_whitespace()
        .nth(1)
        .and_then(|status| status.parse().ok())
        .unwrap_or(0);
    (status, head, body)
}

/// A chunked body's content.
fn dechunk(mut chunked: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    loop {
        let Some(end) = chunked.windows(2).position(|window| window == b"\r\n") else {
            return body;
        };
        let size = usize::from_str_radix(
            String::from_utf8_lossy(&chunked[..end])
                .split(';')
                .next()
                .unwrap()
                .trim(),
            16,
        )
        .unwrap_or(0);
        if size == 0 {
            return body;
        }
        let start = end + 2;
        body.extend_from_slice(&chunked[start..(start + size).min(chunked.len())]);
        chunked = &chunked[(start + size + 2).min(chunked.len())..];
    }
}

fn error_code(body: &[u8]) -> String {
    serde_json::from_slice::<Value>(body).unwrap_or_default()["error"]
        .as_str()
        .unwrap_or_default()
        .to_owned()
}

/// Host calls go through the holder's host-call listener with the token the holder issued
/// to the attached generation; the module never holds the host's address or password.
/// Answers pass through byte for byte. A mutation needs its op id, is kept as an op record
/// and answered from it when its id comes again, never sent twice. Once a newer instance
/// attaches, the displaced instance's token is refused before the host sees anything: its
/// mutations never reach the host, and its read in flight is cancelled.
#[test]
fn host_calls_go_through_the_holder_at_the_attached_generation() {
    let rig = Rig::new("holder-proxy");
    rig.launch(&rig.http_spec()).unwrap();
    wait_for_host(&rig);
    let credentials = rig.credentials();
    runtime().block_on(async {
        let a = client::hello(&credentials, "instance-a", 1).await.unwrap();
        let grant = a
            .proxy
            .clone()
            .expect("a host with a control listener gives a grant");
        let call = {
            let grant = grant.clone();
            move |generation,
                  method: &'static str,
                  path: &'static str,
                  extra: Vec<(&'static str, &'static str)>| {
                let grant = grant.clone();
                tokio::task::spawn_blocking(move || {
                    proxy_call(&grant, generation, method, path, &extra)
                })
            }
        };
        let (status, _, body) = call(Some(1), "GET", "/raw", vec![]).await.unwrap();
        assert_eq!(status, 200);
        assert_eq!(body, RAW_ANSWER.as_bytes(), "the answer was re-encoded");
        let (status, _, body) = call(Some(1), "GET", "/read?delay_ms=0&tag=quick", vec![])
            .await
            .unwrap();
        assert_eq!((status, error_code(&body)), (200, String::new()));

        let (status, _, body) = call(Some(1), "POST", "/mutate?name=bare", vec![])
            .await
            .unwrap();
        assert_eq!((status, error_code(&body).as_str()), (400, "missing_op"));
        let (status, _, _) = call(
            Some(1),
            "POST",
            "/mutate?name=m1",
            vec![("x-thalamus-op", "op-1")],
        )
        .await
        .unwrap();
        assert_eq!(status, 200);
        let (status, head, body) = call(
            Some(1),
            "POST",
            "/mutate?name=m1",
            vec![("x-thalamus-op", "op-1")],
        )
        .await
        .unwrap();
        assert_eq!(status, 200);
        assert!(
            head.to_ascii_lowercase()
                .contains("x-thalamus-op-replayed: true"),
            "{head}"
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap()["done"],
            "m1"
        );
        let forged = ProxyGrant {
            endpoint: grant.endpoint.clone(),
            token: "0".repeat(64),
        };
        let (status, _, body) = tokio::task::spawn_blocking(move || {
            proxy_call(
                &forged,
                Some(1),
                "POST",
                "/mutate?name=forged",
                &[("x-thalamus-op", "op-f")],
            )
        })
        .await
        .unwrap();
        assert_eq!((status, error_code(&body).as_str()), (401, "unauthorized"));

        // A read the displaced instance has in flight when the next one attaches.
        let slow = call(Some(1), "GET", "/read?delay_ms=1500&tag=slow", vec![]);
        tokio::time::sleep(Duration::from_millis(300)).await;
        let b = client::hello(&credentials, "instance-b", 2).await.unwrap();
        let (status, _, body) = slow.await.unwrap();
        assert!(
            status != 200 || !error_code(&body).is_empty(),
            "the displaced instance's read was answered: {status}"
        );
        let marker = rig.markers.join("read-slow");
        wait_until(Duration::from_secs(5), "the slow read's end", || {
            marker.exists()
        });
        assert_eq!(std::fs::read_to_string(&marker).unwrap(), "cancelled");

        let (status, _, body) = call(
            Some(1),
            "POST",
            "/mutate?name=stale",
            vec![("x-thalamus-op", "op-2")],
        )
        .await
        .unwrap();
        assert_eq!(
            (status, error_code(&body).as_str()),
            (409, "stale_generation")
        );
        let (status, _, body) = call(Some(1), "GET", "/read?delay_ms=0&tag=stale", vec![])
            .await
            .unwrap();
        assert_eq!(
            (status, error_code(&body).as_str()),
            (409, "stale_generation")
        );
        let current = b.proxy.clone().unwrap();
        assert_ne!(current.token, grant.token);
        let (status, _, _) = tokio::task::spawn_blocking(move || {
            proxy_call(
                &current,
                Some(2),
                "POST",
                "/mutate?name=current",
                &[("x-thalamus-op", "op-3")],
            )
        })
        .await
        .unwrap();
        assert_eq!(status, 200);
        tokio::time::sleep(Duration::from_millis(300)).await;
    });
    assert_eq!(rig.mutations("m1"), 1, "a replayed op was sent again");
    assert_eq!(rig.mutations("current"), 1);
    for never in ["bare", "forged", "stale"] {
        assert_eq!(rig.mutations(never), 0, "the host received {never}");
    }
    assert!(
        !rig.markers.join("read-stale").exists(),
        "the host received the displaced instance's read"
    );
}

/// More prompts than the holder has room for, all sent while the server is still starting:
/// the client keeps the rest waiting on its own side, so the holder refuses none, a Stop
/// goes through ahead of them, and every prompt reaches the server once.
#[test]
fn more_prompts_at_once_than_the_holder_has_room_for_all_reach_a_starting_server() {
    use thalamus_harness_opencode::{
        http::{HolderEndpoint, CHANGES_AT_ONCE},
        v2::Client,
    };
    const PROMPTS: usize = 40;
    let room = thalamus_holder::proxy::MUTATIONS_AT_ONCE;
    assert!(PROMPTS > room, "{room} fit, so nothing has to wait");
    let rig = Rig::new("holder-prompts-at-once");
    rig.launch(&rig.http_spec()).unwrap();
    wait_for_host(&rig);
    runtime().block_on(async {
        let attached = client::hello(&rig.credentials(), "instance-a", 1)
            .await
            .unwrap();
        let grant = attached.proxy.clone().unwrap();
        let client = std::sync::Arc::new(
            Client::through_holder(HolderEndpoint {
                base_url: grant.endpoint,
                token: grant.token,
                generation: Some(1),
            })
            .unwrap(),
        );
        let sent: Vec<_> = (0..PROMPTS)
            .map(|n| {
                let client = client.clone();
                tokio::spawn(async move {
                    client
                        .prompt(&format!("ses_{n}"), json!({"id": format!("msg_{n}")}))
                        .await
                })
            })
            .collect();
        tokio::time::timeout(Duration::from_secs(20), async {
            while rig.mutations("prompts") < CHANGES_AT_ONCE {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the first prompts didn't reach the server");
        tokio::time::timeout(Duration::from_secs(5), client.interrupt("ses_0"))
            .await
            .expect("a Stop waited behind the prompts")
            .expect("the holder had no room for a Stop");
        assert_eq!(rig.mutations("prompts"), CHANGES_AT_ONCE);
        std::fs::write(rig.markers.join("started"), "").unwrap();
        for (n, sent) in sent.into_iter().enumerate() {
            let answer = sent.await.unwrap();
            assert!(answer.is_ok(), "prompt {n} was lost: {answer:?}");
        }
        let mut arrived: Vec<_> = std::fs::read_to_string(rig.markers.join("mutations-prompts"))
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        arrived.sort();
        let mut expected: Vec<_> = (0..PROMPTS).map(|n| format!("msg_{n}")).collect();
        expected.sort();
        assert_eq!(arrived, expected);
    });
}

/// A mutation whose answer is lost after it reached the host is `unknown`: its op id is
/// answered from the record and never sent again, and work naming its conflict key is
/// refused, never sent, until an instance resolves it. The refusal names the blocking op
/// and the subject it was sent with, so the instance knows what to read from the host.
#[test]
fn an_unknown_proxied_mutation_blocks_conflicting_work_and_is_never_resent() {
    let rig = Rig::new("holder-proxy-ops");
    rig.launch(&rig.http_spec()).unwrap();
    wait_for_host(&rig);
    let credentials = rig.credentials();
    runtime().block_on(async {
        let mut a = client::hello(&credentials, "instance-a", 1).await.unwrap();
        let grant = a.proxy.clone().unwrap();
        let call_with = move |path: &'static str,
                              op: &'static str,
                              more: Vec<(&'static str, String)>| {
            let grant = grant.clone();
            tokio::task::spawn_blocking(move || {
                let mut headers = vec![("x-thalamus-op", op), ("x-thalamus-conflict", "session-1")];
                headers.extend(more.iter().map(|(name, value)| (*name, value.as_str())));
                proxy_call(&grant, Some(1), "POST", path, &headers)
            })
        };
        let call = |path, op| call_with(path, op, Vec::new());
        let (status, _, body) = call_with(
            "/mutate?name=lost&mode=lost",
            "op-lost",
            vec![("x-thalamus-op-subject", "msg_lost".into())],
        )
        .await
        .unwrap();
        assert_eq!(
            (status, error_code(&body).as_str()),
            (502, "outcome_unknown")
        );
        let lost = a.op("op-lost").await.unwrap();
        assert_eq!(
            (lost.state, lost.subject.as_deref(), lost.once),
            (OpState::Unknown, Some("msg_lost"), false)
        );
        let (status, _, body) = call("/mutate?name=lost&mode=lost", "op-lost")
            .await
            .unwrap();
        assert_eq!(
            (status, error_code(&body).as_str()),
            (409, "outcome_unknown")
        );
        let (status, _, body) = call("/mutate?name=after", "op-after").await.unwrap();
        assert_eq!(
            (status, error_code(&body).as_str()),
            (409, "blocked_by_unknown_op")
        );
        let refusal: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            (&refusal["code"], &refusal["op_id"], &refusal["subject"]),
            (
                &json!("blocked_by_unknown_op"),
                &json!("op-lost"),
                &json!("msg_lost")
            ),
            "{refusal}"
        );
        assert!(refusal["message"].is_string(), "{refusal}");
        for bad in [String::new(), "two words".into(), "x".repeat(257)] {
            let (status, _, body) = call_with(
                "/mutate?name=bad",
                "op-bad",
                vec![("x-thalamus-op-subject", bad.clone())],
            )
            .await
            .unwrap();
            assert_eq!(
                (status, error_code(&body).as_str()),
                (400, "bad_request"),
                "{bad:?}"
            );
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(rig.mutations("lost"), 1, "the unknown op was sent again");
        assert_eq!(
            rig.mutations("after"),
            0,
            "conflicting work ran behind an unknown op"
        );
        assert_eq!(
            rig.mutations("bad"),
            0,
            "a mutation with a bad subject was sent"
        );
        a.resolve("op-lost", json!({"seen": true})).await.unwrap();
        let (status, _, _) = call("/mutate?name=after", "op-after").await.unwrap();
        assert_eq!(status, 200);
    });
    assert_eq!(rig.mutations("after"), 1);
}

/// A host that exits in the same instant its attachment closes still has its end heard.
/// The end is holder state, not a message in the closing connection's queue, so the next
/// `hello` is welcomed with it and the holder then exits, rather than living on with a host
/// that no longer runs and that no instance can be told has ended.
#[test]
fn a_hosts_end_is_kept_when_its_attachment_closes_in_the_same_instant() {
    let mut rig = Rig::new("holder-exit-kept");
    let spec = rig.http_spec();
    let point = "holder:attachment_closing";
    let overrides = json!({"pause_at": point, "marker_dir": rig.markers});
    rig.standin_spec(overrides, &spec);
    let host = wait_for_host(&rig).host.unwrap().identity;
    let credentials = rig.credentials();
    runtime().block_on(async {
        let a = client::hello(&credentials, "instance-a", 1).await.unwrap();
        drop(a);
    });
    let paused = rig.markers.join("paused-holder-attachment_closing");
    wait_until(
        Duration::from_secs(10),
        "the closed attachment held",
        || paused.exists(),
    );
    // The host ends while the closed connection still holds the holder's queue for it.
    rig.kill(&host);
    wait_until(Duration::from_secs(10), "the host's end recorded", || {
        rig.record()
            .is_some_and(|record| record.exit_reason == Some(ExitReason::HostExited))
    });
    std::thread::sleep(Duration::from_millis(300));
    rig.resume(point);
    runtime().block_on(async {
        let b = client::hello(&credentials, "instance-b", 2).await.unwrap();
        assert_eq!(
            b.exit.as_ref().map(|exit| exit.reason),
            Some(ExitReason::HostExited),
            "the next instance wasn't told the host ended"
        );
    });
    wait_until(
        Duration::from_secs(10),
        "the holder's exit once its end was heard",
        || record::absence(&rig.record().unwrap()) == Absence::Gone,
    );
}

/// The host's stderr reaches its log only through the holder's copy, which masks the host's
/// password both as it is and in the Basic form a client sends it in.
#[test]
fn a_hosts_password_never_reaches_its_log() {
    let rig = Rig::new("holder-log-masked");
    rig.launch(&rig.http_spec()).unwrap();
    wait_for_host(&rig);
    let host_log = record::host_log_path(&rig.dir(), HOST_ID);
    wait_until(
        Duration::from_secs(10),
        "the host's line in its log",
        || {
            std::fs::read_to_string(&host_log)
                .is_ok_and(|text| text.contains("stand-in host password"))
        },
    );
    let text = std::fs::read_to_string(&host_log).unwrap();
    let line = text
        .lines()
        .find(|line| line.contains("stand-in host password"))
        .unwrap();
    assert_eq!(
        line,
        "stand-in host password [redacted] authorization [redacted]"
    );
}

#[test]
fn launch_secrets_are_masked_in_the_host_log_and_separate_pi_stderr() {
    use thalamus_holder::process::StderrLog;
    let rig = Rig::new("holder-launch-masks");
    let program = rig.bin.join("mask-writer");
    copy_executable(std::path::Path::new("/bin/sh"), &program);
    let stderr = rig.data.join("pi.stderr");
    let mut spec = rig.spec(600);
    spec.program = program;
    spec.env.extend([
        (
            "THALAMUS_VAULT_RELAY_TOKEN".into(),
            "planted-relay-token".into(),
        ),
        (
            "THALAMUS_HEAD_LAUNCH".into(),
            "planted-pi-launch-token".into(),
        ),
    ]);
    spec.args = vec![
        "-c".into(),
        r#"printf 'relay=%s launch=%s\n' "$THALAMUS_VAULT_RELAY_TOKEN" "$THALAMUS_HEAD_LAUNCH"; printf 'relay=%s launch=%s\n' "$THALAMUS_VAULT_RELAY_TOKEN" "$THALAMUS_HEAD_LAUNCH" >&2; exec "$1" 600"#.into(),
        "mask-writer".into(),
        rig.host.display().to_string(),
    ];
    spec.stderr = Some(StderrLog {
        path: stderr.clone(),
        limit: 4096,
    });
    rig.launch(&spec).unwrap();
    wait_for_host(&rig);
    for file in [record::host_log_path(&rig.dir(), HOST_ID), stderr] {
        wait_until(Duration::from_secs(5), "host output was copied", || {
            std::fs::read_to_string(&file).is_ok_and(|text| text.contains("relay="))
        });
        assert_eq!(
            std::fs::read_to_string(&file).unwrap(),
            "relay=[redacted] launch=[redacted]\n",
            "{}",
            file.display()
        );
    }
}

/// Launch, under the case's host id, a host that writes `out-<n>` on its stdout and
/// `err-<n>` on its stderr and exits; then hear its end, so its holder exits and the host
/// id can launch again.
fn launch_writer_and_end(rig: &Rig, n: u32) {
    let spec = LaunchSpec {
        program: "/bin/sh".into(),
        args: vec![
            "-c".into(),
            format!("printf 'out-{n}\\n'; printf 'err-{n}\\n' >&2"),
        ],
        ..rig.spec(600)
    };
    rig.launch(&spec).unwrap();
    wait_until(Duration::from_secs(10), "the host's end recorded", || {
        rig.record()
            .is_some_and(|record| record.exit_reason == Some(ExitReason::HostExited))
    });
    let credentials = rig.credentials();
    runtime().block_on(async {
        let attached = client::hello(&credentials, "instance", 1).await.unwrap();
        assert!(attached.exit.is_some());
    });
    wait_until(stop_bound(), "the holder's exit", || {
        record::absence(&rig.record().unwrap()) == Absence::Gone
    });
}

/// Each launch keeps the previous launch's logs as `.prev` and starts its own fresh: the
/// host's output and the holder's log hold one launch each, and a third launch drops the
/// first's, so nothing grows across launches and a crashed launch's log survives the next.
#[test]
fn a_launch_keeps_one_previous_generation_of_each_log() {
    let rig = Rig::new("holder-log-rotation");
    let host_log = record::host_log_path(&rig.dir(), HOST_ID);
    let holder_log = record::holder_log_path(&rig.dir(), HOST_ID);
    let previous = record::previous_log_path;
    let read = |path: &std::path::Path| std::fs::read_to_string(path).unwrap_or_default();
    record::private_dir(&rig.dir()).unwrap();
    std::fs::write(&holder_log, "before the first launch\n").unwrap();

    launch_writer_and_end(&rig, 1);
    let first = read(&host_log);
    assert!(
        first.contains("out-1") && first.contains("err-1"),
        "{first}"
    );
    assert_eq!(read(&previous(&holder_log)), "before the first launch\n");
    assert!(!read(&holder_log).contains("before the first launch"));

    launch_writer_and_end(&rig, 2);
    let second = read(&host_log);
    assert!(
        second.contains("out-2") && !second.contains("out-1"),
        "{second}"
    );
    assert!(read(&previous(&host_log)).contains("out-1"));

    launch_writer_and_end(&rig, 3);
    assert!(read(&host_log).contains("out-3"));
    let kept = read(&previous(&host_log));
    assert!(kept.contains("out-2") && !kept.contains("out-1"), "{kept}");
    #[cfg(unix)]
    for path in [previous(&host_log), previous(&holder_log)] {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "{}", path.display());
    }
}

/// A previous log that can't be kept aside (here `.prev` is a directory with something in
/// it, so the move fails) never stops a launch: the log is appended to, as before.
#[test]
fn a_log_that_cant_be_kept_aside_is_appended_to() {
    let rig = Rig::new("holder-log-rotation-fails");
    let host_log = record::host_log_path(&rig.dir(), HOST_ID);
    record::private_dir(&rig.dir()).unwrap();
    let blocked = record::previous_log_path(&host_log);
    std::fs::create_dir_all(blocked.join("inside")).unwrap();
    launch_writer_and_end(&rig, 1);
    launch_writer_and_end(&rig, 2);
    let text = std::fs::read_to_string(&host_log).unwrap();
    assert!(text.contains("out-1") && text.contains("out-2"), "{text}");
    assert!(blocked.join("inside").is_dir());
}

/// Everything a host wrote before it exited, within the log's cap, is in its log once its
/// holder has left: the holder doesn't leave while output the host wrote is still unread in
/// its pipe or not yet written to the log.
///
/// Here the host log is a FIFO, so the test decides when the holder's writes into the log
/// complete; it stands for a log write that lags under load. The host writes more than the
/// FIFO holds, then its last line, and exits; the FIFO is read only some time after the
/// host is gone. (The log is a FIFO because `.prev` is a non-empty directory: the launch
/// can't move the old log aside, so it opens the FIFO it finds for append.)
#[test]
fn a_hosts_output_is_all_in_its_log_once_its_holder_has_left() {
    use std::io::Read;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::OpenOptionsExt;
    /// How long after the host's exit the test starts reading the log.
    const LAG: Duration = Duration::from_secs(2);
    let rig = Rig::new("holder-log-drain");
    let host_log = record::host_log_path(&rig.dir(), HOST_ID);
    record::private_dir(&rig.dir()).unwrap();
    std::fs::create_dir_all(record::previous_log_path(&host_log).join("inside")).unwrap();
    let fifo = std::ffi::CString::new(host_log.as_os_str().as_bytes()).unwrap();
    assert_eq!(
        unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) },
        0,
        "{}",
        std::io::Error::last_os_error()
    );
    // Opened for reading before the launch, so the holder's open for writing doesn't wait.
    let mut reader = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(&host_log)
        .unwrap();
    // 100 lines of 1000 bytes: more than the FIFO's 64 KiB, less than the FIFO and the
    // host's stdout pipe hold together, so the host finishes and exits while the holder's
    // copy waits on the full FIFO.
    let filler = "x".repeat(999);
    let spec = LaunchSpec {
        program: "/bin/sh".into(),
        args: vec![
            "-c".into(),
            format!("yes {filler} | head -n 100; printf 'last-line\\n'"),
        ],
        ..rig.spec(600)
    };
    rig.launch(&spec).unwrap();
    let host = wait_for_host(&rig).host.unwrap().identity;
    let drained = std::thread::spawn(move || {
        wait_until(Duration::from_secs(10), "the host's exit", || {
            thalamus_harness::process_identity::proven_gone(&host)
        });
        std::thread::sleep(LAG);
        // Read to the end: every writer gone. The holder's copy is the only writer.
        let mut text = Vec::new();
        let mut buffer = [0u8; 8192];
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            match reader.read(&mut buffer) {
                Ok(0) => break,
                Ok(n) => text.extend_from_slice(&buffer[..n]),
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    assert!(Instant::now() < deadline, "the log's writer never closed");
                    std::thread::sleep(Duration::from_millis(20));
                }
                Err(error) => panic!("reading the log: {error}"),
            }
        }
        String::from_utf8(text).unwrap()
    });
    wait_until(
        Duration::from_secs(10) + LAG,
        "the host's end recorded",
        || {
            rig.record()
                .is_some_and(|record| record.exit_reason == Some(ExitReason::HostExited))
        },
    );
    let credentials = rig.credentials();
    runtime().block_on(async {
        let attached = client::hello(&credentials, "instance", 1).await.unwrap();
        assert!(attached.exit.is_some());
    });
    wait_until(stop_bound() + LAG, "the holder's exit", || {
        record::absence(&rig.record().unwrap()) == Absence::Gone
    });
    let text = drained.join().unwrap();
    let filled = text.lines().filter(|line| *line == filler).count();
    assert!(
        filled == 100 && text.ends_with("last-line\n"),
        "the log kept {} bytes, {filled} of the host's 100 filler lines, and ends with {:?}",
        text.len(),
        &text[text.len().saturating_sub(40)..]
    );
}

/// The holder's op record counts, as `describe` reports them: all, and the keyed ones.
async fn op_counts(credentials: &client::Credentials) -> (u64, u64) {
    let described = client::describe(credentials).await.unwrap();
    (described.op_records, described.kept_ops)
}

/// Op records live as long as their op id can come back. A `once` op leaves no record
/// when it is done, and keeps no answer body. A `once` op that ends `unknown` stays: it
/// blocks its conflict key, is listed with its mark and subject to the next instance, and
/// is dropped when that instance resolves it. An unmarked op is keyed: its record is kept,
/// so a later instance sending its id again is answered from it and the host sees it once.
#[test]
fn op_records_are_kept_only_while_their_op_id_can_come_back() {
    let rig = Rig::new("holder-op-records");
    rig.launch(&rig.http_spec()).unwrap();
    wait_for_host(&rig);
    let credentials = rig.credentials();
    runtime().block_on(async {
        let a = client::hello(&credentials, "instance-a", 1).await.unwrap();
        let call = |grant: &ProxyGrant,
                    generation,
                    path: &'static str,
                    headers: &[(&'static str, &str)]| {
            let grant = grant.clone();
            let headers: Vec<(&'static str, String)> = headers
                .iter()
                .map(|(name, value)| (*name, (*value).to_owned()))
                .collect();
            tokio::task::spawn_blocking(move || {
                let headers: Vec<_> = headers
                    .iter()
                    .map(|(name, value)| (*name, value.as_str()))
                    .collect();
                proxy_call(&grant, Some(generation), "POST", path, &headers)
            })
        };
        let grant_a = a.proxy.clone().unwrap();
        for n in 0..50 {
            let op = format!("once-{n}");
            let (status, _, _) = call(
                &grant_a,
                1,
                "/mutate?name=once",
                &[
                    ("x-thalamus-op", &op),
                    ("x-thalamus-op-once", "1"),
                    ("x-thalamus-conflict", "s"),
                ],
            )
            .await
            .unwrap();
            assert_eq!(status, 200);
        }
        assert_eq!(
            op_counts(&credentials).await,
            (0, 0),
            "done once ops left records"
        );

        let (status, _, _) = call(
            &grant_a,
            1,
            "/mutate?name=keyed",
            &[("x-thalamus-op", "keyed-1")],
        )
        .await
        .unwrap();
        assert_eq!(status, 200);
        let (status, _, body) = call(
            &grant_a,
            1,
            "/mutate?name=lost&mode=lost",
            &[
                ("x-thalamus-op", "once-lost"),
                ("x-thalamus-op-once", "1"),
                ("x-thalamus-op-subject", "msg_lost"),
                ("x-thalamus-conflict", "s"),
            ],
        )
        .await
        .unwrap();
        assert_eq!(
            (status, error_code(&body).as_str()),
            (502, "outcome_unknown")
        );
        assert_eq!(op_counts(&credentials).await, (2, 1));
        let (status, _, body) = call(
            &grant_a,
            1,
            "/mutate?name=blocked",
            &[
                ("x-thalamus-op", "once-blocked"),
                ("x-thalamus-op-once", "1"),
                ("x-thalamus-conflict", "s"),
            ],
        )
        .await
        .unwrap();
        assert_eq!(
            (status, error_code(&body).as_str()),
            (409, "blocked_by_unknown_op")
        );

        let mut b = client::hello(&credentials, "instance-b", 2).await.unwrap();
        let listed: Vec<_> = b
            .ops
            .iter()
            .map(|op| (op.op_id.as_str(), op.state, op.once, op.subject.as_deref()))
            .collect();
        assert_eq!(
            listed,
            [("once-lost", OpState::Unknown, true, Some("msg_lost"))]
        );
        let grant_b = b.proxy.clone().unwrap();
        let (status, head, body) = call(
            &grant_b,
            2,
            "/mutate?name=keyed",
            &[("x-thalamus-op", "keyed-1")],
        )
        .await
        .unwrap();
        assert_eq!(status, 200);
        assert!(
            head.to_ascii_lowercase()
                .contains("x-thalamus-op-replayed: true"),
            "{head}"
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap()["done"],
            "keyed"
        );

        b.resolve("once-lost", json!({"landed": false}))
            .await
            .unwrap();
        assert_eq!(
            op_counts(&credentials).await,
            (1, 1),
            "a resolved once op was kept"
        );
        let (status, _, _) = call(
            &grant_b,
            2,
            "/mutate?name=blocked",
            &[
                ("x-thalamus-op", "once-blocked"),
                ("x-thalamus-op-once", "1"),
                ("x-thalamus-conflict", "s"),
            ],
        )
        .await
        .unwrap();
        assert_eq!(status, 200);
        assert_eq!(op_counts(&credentials).await, (1, 1));
        tokio::time::sleep(Duration::from_millis(300)).await;
    });
    assert_eq!(rig.mutations("once"), 50);
    assert_eq!(rig.mutations("keyed"), 1, "a keyed op was sent again");
    assert_eq!(rig.mutations("lost"), 1);
    assert_eq!(rig.mutations("blocked"), 1);
}

/// A raw connection to the holder's control listener that has read the challenge, with a
/// read timeout so a test never waits for ever.
fn control_connection(
    credentials: &Credentials,
) -> (std::io::BufReader<std::net::TcpStream>, Value) {
    use std::io::BufRead;
    let stream = std::net::TcpStream::connect(&credentials.endpoint).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(15)))
        .unwrap();
    let mut reader = std::io::BufReader::new(stream);
    let mut challenge = String::new();
    reader.read_line(&mut challenge).unwrap();
    (reader, serde_json::from_str(&challenge).unwrap())
}

/// What the holder writes next on `connection` until it closes it: its lines, or the read
/// error that ended them.
fn until_closed(
    connection: &mut std::io::BufReader<std::net::TcpStream>,
) -> Result<String, std::io::Error> {
    use std::io::Read;
    let mut rest = String::new();
    connection.read_to_string(&mut rest).map(|_| rest)
}

/// Before a control connection proves it holds the secret, the holder reads no more than
/// a short first message, waits a short while for it, and keeps only a few such
/// connections: a long line is refused without being read on, a silent connection is
/// refused once its wait is up, and a new connection past the limit is refused without
/// displacing an earlier one.
/// A connection that proves itself is served as before.
#[test]
fn a_control_connection_is_bounded_until_it_proves_the_secret() {
    use std::io::Write;
    let rig = Rig::new("holder-unproven");
    rig.launch(&rig.spec(600)).unwrap();
    wait_for_host(&rig);
    let credentials = rig.credentials();

    let (mut long, _) = control_connection(&credentials);
    long.get_mut().write_all(&[b'x'; 5 << 10]).unwrap();
    let answer = until_closed(&mut long).expect("a long first line was read on");
    assert!(answer.contains("bad_request"), "{answer}");

    let (mut silent, _) = control_connection(&credentials);
    let asked = Instant::now();
    let answer = until_closed(&mut silent).expect("a silent connection was kept open");
    assert!(answer.contains("bad_request"), "{answer}");
    assert!(
        asked.elapsed() < Duration::from_secs(8),
        "{:?}",
        asked.elapsed()
    );

    let (mut oldest, challenge) = control_connection(&credentials);
    assert_eq!(challenge["type"], "challenge");
    assert!(
        challenge.get("host_id").is_none(),
        "unauthenticated challenge discloses the host id"
    );
    let others: Vec<_> = (0..15)
        .map(|_| {
            let (peer, challenge) = control_connection(&credentials);
            assert_eq!(challenge["type"], "challenge");
            peer
        })
        .collect();
    let (_, refusal) = control_connection(&credentials);
    assert_eq!(
        refusal["code"], "connection_limit",
        "newest peer was not refused: {refusal}"
    );

    use thalamus_holder::secret::{holder_proof, module_proof};
    let holder_nonce = challenge["nonce"].as_str().unwrap();
    let module_nonce = "1".repeat(32);
    let proof = module_proof(&credentials.secret, holder_nonce, &module_nonce);
    let authenticate = json!({"type":"authenticate", "protocol":HOLDER_PROTOCOL,"nonce":module_nonce,"proof":proof});
    writeln!(oldest.get_mut(), "{authenticate}").unwrap();
    use std::io::BufRead;
    let mut answer = String::new();
    oldest.read_line(&mut answer).unwrap();
    let answer: Value = serde_json::from_str(&answer).unwrap();
    assert_eq!(
        answer["proof"],
        holder_proof(&credentials.secret, holder_nonce, &module_nonce)
    );
    drop(others);
    drop(oldest);
    runtime().block_on(async {
        let described = client::describe(&credentials).await.unwrap();
        assert!(described.host_alive);
    });
}

fn http_connection(endpoint: &str) -> std::io::BufReader<std::net::TcpStream> {
    let stream = std::net::TcpStream::connect(endpoint.trim_start_matches("http://")).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(8)))
        .unwrap();
    std::io::BufReader::new(stream)
}

fn response_status(stream: &mut std::io::BufReader<std::net::TcpStream>) -> String {
    use std::io::BufRead;
    let mut status = String::new();
    stream.read_line(&mut status).unwrap();
    status
}

#[test]
fn both_holder_http_listeners_close_an_incomplete_header() {
    use std::io::Write;
    let rig = Rig::new("holder-header-deadline");
    rig.launch(&rig.http_spec()).unwrap();
    wait_for_host(&rig);
    let runtime = runtime();
    let (proxy, _held) = runtime
        .block_on(client::read_grant(&rig.credentials()))
        .unwrap();
    let (plugin, _) = rig.plugin_link();
    let peers: Vec<_> = [&proxy.endpoint, &plugin]
        .into_iter()
        .map(|url| {
            let mut peer = http_connection(url);
            peer.get_mut()
                .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n")
                .unwrap();
            peer
        })
        .collect();
    for mut peer in peers {
        let _ = until_closed(&mut peer)
            .expect("holder HTTP listener kept an incomplete header past the deadline");
    }
}

#[test]
fn the_holder_plugin_listener_caps_connections_before_reading_headers() {
    let rig = Rig::new("holder-plugin-connections");
    rig.launch(&rig.http_spec()).unwrap();
    wait_for_host(&rig);
    let (plugin, _) = rig.plugin_link();
    let peers: Vec<_> = (0..64).map(|_| http_connection(&plugin)).collect();
    let mut excess = http_connection(&plugin);
    let status = response_status(&mut excess);
    assert!(
        status.starts_with("HTTP/1.1 503 "),
        "expected a connection-limit refusal: {status:?}"
    );
    let response = until_closed(&mut excess).unwrap();
    assert!(response.contains("connection_limit"), "{response}");
    drop(peers);
}

#[test]
fn the_holder_plugin_listener_refuses_over_budget_before_reading_the_body() {
    use std::io::Write;
    let rig = Rig::new("holder-plugin-budget");
    rig.launch(&rig.http_spec()).unwrap();
    wait_for_host(&rig);
    let (plugin, token) = rig.plugin_link();
    let runtime = runtime();
    let _module = runtime
        .block_on(client::hello(&rig.credentials(), "holder-budget", 1))
        .unwrap();
    let upload = |bytes| {
        let mut peer = http_connection(&plugin);
        write!(peer.get_mut(), "POST / HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {token}\r\nContent-Length: {bytes}\r\nExpect: 100-continue\r\n\r\n").unwrap();
        peer
    };
    let mut first = upload(11 << 20);
    assert!(response_status(&mut first).starts_with("HTTP/1.1 100 "));
    let refused = |mut excess: std::io::BufReader<std::net::TcpStream>| {
        let status = response_status(&mut excess);
        assert!(
            status.starts_with("HTTP/1.1 503 "),
            "expected request budget refusal: {status:?}"
        );
        assert!(until_closed(&mut excess)
            .unwrap()
            .contains("request_budget"));
    };
    refused(upload(11 << 20));
    // Small uploads finish but remain pending because the attachment has not answered.
    let small: Vec<_> = (0..31)
        .map(|_| {
            let mut peer = upload(1);
            assert!(response_status(&mut peer).starts_with("HTTP/1.1 100 "));
            peer.get_mut().write_all(b"x").unwrap();
            peer
        })
        .collect();
    refused(upload(1));
    drop(small);
    drop(first);
}

/// A host call that shows no grant is answered once the holder has read at most 4 KiB of
/// its body, and its connection is closed: a caller declaring a huge upload and then
/// stalling gets its refusal at once, and the holder never collects the rest.
#[test]
fn an_unauthorized_host_call_is_answered_without_its_body() {
    use std::io::{Read, Write};
    let rig = Rig::new("holder-proxy-unauthorized");
    rig.launch(&rig.http_spec()).unwrap();
    wait_for_host(&rig);
    let credentials = rig.credentials();
    let grant = runtime().block_on(async {
        client::hello(&credentials, "instance-a", 1)
            .await
            .unwrap()
            .proxy
            .unwrap()
    });
    let address = grant.endpoint.strip_prefix("http://").unwrap();
    let mut stream = std::net::TcpStream::connect(address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(20)))
        .unwrap();
    let head = format!(
        "POST /mutate?name=forged HTTP/1.1\r\nhost: {address}\r\nauthorization: Bearer {}\r\nx-thalamus-generation: 1\r\nx-thalamus-op: forged\r\ncontent-length: {}\r\n\r\n",
        "0".repeat(64),
        64 << 20
    );
    stream.write_all(head.as_bytes()).unwrap();
    stream.write_all(&[b'x'; 4 << 10]).unwrap();
    let asked = Instant::now();
    let mut answer = Vec::new();
    let _ = stream.read_to_end(&mut answer);
    let answered = asked.elapsed();
    let answer = String::from_utf8_lossy(&answer);
    assert!(answer.starts_with("HTTP/1.1 401"), "{answer}");
    assert!(answer.contains("unauthorized"), "{answer}");
    assert!(
        answered < Duration::from_secs(3),
        "the refusal waited for the rest of the upload: {answered:?}"
    );
    assert_eq!(rig.mutations("forged"), 0);
}

/// A reader outside any module instance reads through a read-only grant: it can't change
/// the host, and its grant ends when its connection to the holder closes.
#[test]
fn a_read_grant_reads_only_and_ends_with_its_connection() {
    let rig = Rig::new("holder-proxy-reader");
    rig.launch(&rig.http_spec()).unwrap();
    wait_for_host(&rig);
    let credentials = rig.credentials();
    runtime().block_on(async {
        let (grant, connection) = client::read_grant(&credentials).await.unwrap();
        let reader = grant.clone();
        let (status, _, body) =
            tokio::task::spawn_blocking(move || proxy_call(&reader, None, "GET", "/raw", &[]))
                .await
                .unwrap();
        assert_eq!((status, body.as_slice()), (200, RAW_ANSWER.as_bytes()));
        let reader = grant.clone();
        let (status, _, body) = tokio::task::spawn_blocking(move || {
            proxy_call(
                &reader,
                None,
                "POST",
                "/mutate?name=reader",
                &[("x-thalamus-op", "op-r")],
            )
        })
        .await
        .unwrap();
        assert_eq!((status, error_code(&body).as_str()), (403, "read_only"));
        drop(connection);
        tokio::time::sleep(Duration::from_millis(300)).await;
        let (status, _, body) =
            tokio::task::spawn_blocking(move || proxy_call(&grant, None, "GET", "/raw", &[]))
                .await
                .unwrap();
        assert_eq!((status, error_code(&body).as_str()), (401, "unauthorized"));
    });
    assert_eq!(rig.mutations("reader"), 0);
}

/// The test-only read token outlives a module attachment, but it neither changes the
/// host nor proves a control command. It expires with the holder itself.
#[cfg(feature = "test-support")]
#[test]
fn a_detached_test_read_grant_survives_modules_and_cannot_mutate_stop_or_grant() {
    let rig = Rig::new("holder-detached-reader");
    rig.launch(&rig.http_spec()).unwrap();
    wait_for_host(&rig);
    let identity = rig.record().unwrap().holder.identity;
    let credentials = rig.credentials();
    let grant = runtime().block_on(async {
        let mut module = client::hello(&credentials, "first", 1).await.unwrap();
        let grant = module.read_grant_for_test().await.unwrap();
        drop(module);
        for path in ["/mutate?name=detached-reader", "/stop", "/grant"] {
            let reader = grant.clone();
            let (status, _, body) = tokio::task::spawn_blocking(move || {
                proxy_call(&reader, None, "POST", path, &[("x-thalamus-op", "forged")])
            })
            .await
            .unwrap();
            assert_eq!((status, error_code(&body).as_str()), (403, "read_only"));
        }
        let mut forged = credentials.clone();
        forged.secret = grant.token.clone();
        let stopped = client::stop_once(&forged, 1, "forged")
            .await
            .expect_err("a read token stopped the host");
        assert!(
            matches!(stopped, client::ClientError::Refused { code, .. } if code == "bad_proof")
        );
        let minted = client::read_grant(&forged)
            .await
            .err()
            .expect("a read token minted another grant");
        assert!(matches!(minted, client::ClientError::Refused { code, .. } if code == "bad_proof"));
        let mut module = client::hello(&credentials, "second", 2).await.unwrap();
        let same = module.read_grant_for_test().await.unwrap();
        assert!(
            same.token == grant.token,
            "a retry minted another oracle grant"
        );
        drop(module);
        let reader = grant.clone();
        let (status, _, body) =
            tokio::task::spawn_blocking(move || proxy_call(&reader, None, "GET", "/raw", &[]))
                .await
                .unwrap();
        assert_eq!((status, body.as_slice()), (200, RAW_ANSWER.as_bytes()));
        grant
    });
    assert_eq!(rig.mutations("detached-reader"), 0);
    assert!(matches!(
        thalamus_harness::process_identity::signal_process(&identity, libc::SIGKILL),
        Ok(true)
    ));
    wait_until(Duration::from_secs(10), "the holder to exit", || {
        thalamus_harness::process_identity::proven_gone(&identity)
    });
    use std::io::{Read, Write};
    if let Ok(mut stream) =
        std::net::TcpStream::connect(grant.endpoint.strip_prefix("http://").unwrap())
    {
        stream
            .set_read_timeout(Some(Duration::from_secs(1)))
            .unwrap();
        let request = format!("GET /raw HTTP/1.1\r\nHost: holder\r\nAuthorization: Bearer {}\r\nConnection: close\r\n\r\n", grant.token);
        if stream.write_all(request.as_bytes()).is_ok() {
            let mut response = Vec::new();
            let _ = stream.read_to_end(&mut response);
            assert!(
                !response.starts_with(b"HTTP/1.1 200"),
                "a dead holder served the read grant"
            );
        }
    }
}

/// With `token_fd_variable`, the plugin's token reaches the host through an inherited pipe,
/// never its environment, and the token read from the pipe is the one the holder's plugin
/// listener takes.
#[test]
fn the_plugin_token_reaches_the_host_through_an_inherited_pipe() {
    let rig = Rig::new("holder-token-pipe");
    let mut spec = rig.http_spec();
    spec.plugin_link.as_mut().unwrap().token_fd_variable = Some(PLUGIN_TOKEN_FD.into());
    rig.launch(&spec).unwrap();
    let record = wait_for_host(&rig);
    let (url, token) = rig.plugin_link();
    assert_eq!(token.len(), 64);
    let environ = std::fs::read(format!(
        "/proc/{}/environ",
        record.host.as_ref().unwrap().identity.pid
    ))
    .unwrap();
    let environ = String::from_utf8_lossy(&environ);
    assert!(
        !environ.contains(&token),
        "the token is in the host's environment"
    );
    assert!(
        !environ.contains(&format!("{PLUGIN_TOKEN}=")),
        "the token variable is set"
    );
    // No instance attached: an authorized plugin call is told the module is recovering,
    // an unauthorized one is refused.
    let (status, body) = plugin_call(&url, Some(&token), "{}");
    assert_eq!((status, body.contains("recovering")), (503, true), "{body}");
    let (status, _) = plugin_call(&url, Some(&"0".repeat(64)), "{}");
    assert_eq!(status, 401);
}
