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
use thalamus_harness_module::holder::{
    client::{self, Credentials, LaunchError, LaunchSpec},
    protocol::FromHolder,
    record::{self, Absence, ExitReason, HolderRecord},
};

const HOST_ID: &str = "test-host";
const STANDIN: &str = "THALAMUS_TEST_HOLDER_STANDIN";
const OVERRIDE: &str = "THALAMUS_TEST_HOLDER_OVERRIDE";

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
        std::fs::copy(super::module_image(), &image).unwrap();
        let host = bin.join("host-sleep");
        std::fs::copy("/bin/sleep", &host).unwrap();
        Self {
            root,
            bin,
            image,
            host,
            data,
            markers,
            standins: Vec::new(),
        }
    }

    pub fn dir(&self) -> PathBuf {
        thalamus_harness_module::holder::holders_dir(&self.data)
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
        Credentials::of(&self.dir(), &self.record().expect("a record")).unwrap()
    }

    /// Launch from this test process, which plays the module, and reap the holder when it
    /// exits.
    pub fn launch(&self, spec: &LaunchSpec) -> Result<HolderRecord, LaunchError> {
        let mut launched = client::launch(&self.data, &self.image, spec)?;
        std::thread::spawn(move || {
            let _ = launched.child.wait();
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
        let result = self.root.join("standin-result");
        let log = std::fs::File::create(self.root.join("standin.log")).unwrap();
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args(["--exact", "holders::standin_module", "--nocapture"])
            .env(
                STANDIN,
                json!({
                    "data": self.data,
                    "image": self.image,
                    "host": self.host,
                    "result": result,
                })
                .to_string(),
            )
            .stdin(Stdio::null())
            .stdout(log.try_clone().unwrap())
            .stderr(log);
        if let Some(point) = pause_at {
            command.env(
                OVERRIDE,
                json!({"pause_at": point, "marker_dir": self.markers}).to_string(),
            );
        }
        self.standins.push(command.spawn().unwrap());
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

    pub fn holder_log(&self) -> String {
        std::fs::read_to_string(record::holder_log_path(&self.dir(), HOST_ID)).unwrap_or_default()
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        self.kill_module();
        for (identity, _, _) in self.ours() {
            let _ = signal_process(&identity, KILL);
        }
    }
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
    let spec = LaunchSpec {
        host_id: HOST_ID.into(),
        kind: "test".into(),
        program: path("host"),
        args: vec!["600".into()],
        env: BTreeMap::from([("PATH".to_owned(), "/usr/bin:/bin".to_owned())]),
        env_clear: true,
        ..LaunchSpec::default()
    };
    let launched = client::launch(&path("data"), &path("image"), &spec);
    std::fs::write(path("result"), format!("{:?}", launched.map(|l| l.record))).unwrap();
    loop {
        std::thread::park();
    }
}

/// A held host runs as holder → keeper → host, each the next one's parent, all in the
/// module's process group and session, none holding the module's stdout or stderr. The
/// record and the secret are owner-only and name each process. `describe` needs the secret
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
    for path in [
        record::record_path(&rig.dir(), HOST_ID),
        record::secret_path(&rig.dir(), HOST_ID),
    ] {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600, "{}", path.display());
    }

    let runtime = runtime();
    let credentials = rig.credentials();
    let described = runtime.block_on(client::describe(&credentials)).unwrap();
    assert!(described.host_alive);
    assert_eq!(described.record, record);
    assert_eq!(rig.record().unwrap(), record, "describe changed the record");
    let wrong = Credentials {
        secret: "0".repeat(64),
        ..credentials.clone()
    };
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
        assert_eq!(challenge["protocols"], json!(["thalamus-holder/1"]));
        let nonce = challenge["nonce"].as_str().unwrap();
        let proof = thalamus_harness_module::holder::secret::proof(&credentials.secret, nonce);
        let first = json!({"type": "describe", "protocol": "thalamus-holder/0", "proof": proof});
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
                let credentials = Credentials::of(&rig.dir(), record).unwrap();
                if runtime()
                    .block_on(client::describe(&credentials))
                    .is_ok_and(|described| described.host_alive)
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
