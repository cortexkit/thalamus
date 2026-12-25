//! When a difference counts, by a clock that the tests move, and what is kept of a password.

use super::*;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

pub(crate) const OFFICE: &str = "http://name:pass-word@proxy.office.example:3128";

/// A computer whose proxy the test changes.
#[derive(Clone, Default)]
pub(crate) struct Computer {
    proxy: Arc<Mutex<Option<&'static str>>>,
    readings: Arc<AtomicUsize>,
}

impl Computer {
    pub(crate) fn at_the_office() -> Self {
        let computer = Self::default();
        computer.set(Some(OFFICE));
        computer
    }

    pub(crate) fn set(&self, proxy: Option<&'static str>) {
        *lock(&self.proxy) = proxy;
    }

    pub(crate) fn readings(&self) -> usize {
        self.readings.load(SeqCst)
    }

    pub(crate) fn variables(&self) -> Variables {
        let proxy = *lock(&self.proxy);
        proxy
            .into_iter()
            .flat_map(|proxy| {
                [("HTTPS_PROXY", proxy), ("NO_PROXY", "localhost,127.0.0.1")]
                    .map(|(name, value)| (name.to_owned(), value.to_owned()))
            })
            .collect()
    }

    /// Let `changes` read this computer's settings, at the usual times.
    pub(crate) fn install(&self, changes: &Changes) {
        self.install_with(changes, Times::default());
    }

    /// The same without the usual waiting, for a test with real processes.
    pub(crate) fn install_impatient(&self, changes: &Changes) {
        let times = Times {
            every: Duration::from_millis(50),
            steady: Duration::from_millis(500),
        };
        self.install_with(changes, times);
    }

    fn install_with(&self, changes: &Changes, times: Times) {
        let computer = self.clone();
        let read = move |_: &Asked| {
            computer.readings.fetch_add(1, SeqCst);
            computer.variables()
        };
        changes.read_through(read, times);
    }
}

/// Whether the vault says that the program `found` records was started with `variables`.
#[cfg(unix)]
pub(crate) async fn was_started_with(
    secrets: &Secrets,
    found: &HolderRecord,
    variables: &Variables,
) -> bool {
    let kept = secrets.started_with(found).await.unwrap();
    kept.is_some_and(|kept| kept.digest == digest(&kept.salt, variables))
}

fn record(host_id: &str) -> HolderRecord {
    use thalamus_holder::record::{HolderEntry, RECORD_VERSION};
    let identity = thalamus_harness::process_identity::read_identity(std::process::id());
    HolderRecord {
        version: RECORD_VERSION,
        host_id: host_id.into(),
        holder: HolderEntry {
            identity: identity.unwrap().unwrap(),
            exe_digest: String::new(),
            protocol: String::new(),
        },
        keeper: None,
        host: None,
        control_endpoint: String::new(),
        launch_digest: String::new(),
        digest_algorithm: None,
        relay_provisioned: false,
        plugin: Default::default(),
        highest_generation: 1,
        instance: None,
        pi: None,
        pin: PathBuf::new(),
        stopped: false,
        exit_reason: None,
        exit_status: None,
    }
}

fn asked() -> Asked {
    let harness = proxy_env::Harness {
        own: &mut Default::default(),
        providers: &serde_json::Value::Null,
        knows_socks: true,
    };
    harness.asked()
}

struct Rig {
    computer: Computer,
    changes: Arc<Changes>,
    secrets: Secrets,
    found: HolderRecord,
}

impl Rig {
    /// A program that was started at the office.
    async fn new() -> Self {
        let rig = Self::without_a_digest();
        let variables = rig.computer.variables();
        rig.secrets
            .keep_for_test(&rig.found.host_id, &variables)
            .await;
        rig
    }

    fn without_a_digest() -> Self {
        let computer = Computer::at_the_office();
        let changes = Arc::new(Changes::default());
        computer.install(&changes);
        Self {
            computer,
            changes,
            secrets: Secrets::stand_in(),
            found: record("program"),
        }
    }

    fn look(&self) -> Option<Change> {
        let question = || Box::new(asked) as Question;
        self.changes.look(&self.found, &self.secrets, question)
    }

    /// One pass of a watcher each second, and the last pass's answer.
    async fn pass(&self, seconds: usize) -> Option<Change> {
        let mut last = None;
        for _ in 0..seconds {
            tokio::time::advance(Duration::from_secs(1)).await;
            last = self.look();
            while lock(&self.changes.programs)[&self.found.host_id].reading {
                tokio::task::yield_now().await;
            }
        }
        last
    }

    fn failed(&self) {
        self.changes
            .connection_failed(|host, _| host == self.found.host_id);
    }
}

/// The digest is found again by a module that has just started, belongs to one launch, and
/// neither the vault nor the holder's record gets the address, the name or the password.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_program_was_started_with_is_kept_as_a_salted_digest() {
    use crate::module_secrets::{memory::Memory, relay_name};
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let image = crate::holder_launch::image().unwrap();
    let relay = crate::vault_relay::HostVault::Relay(
        crate::vault_relay::capability::HostedRelay::stand_in(),
    );
    let office = Computer::at_the_office().variables();
    let secrets = Secrets::new(Arc::new(Memory::default()));
    let mut kept = Vec::new();
    for (host_id, relay) in [("plain", None), ("with-relay", Some((&relay, Vec::new())))] {
        let mut spec = thalamus_holder::LaunchSpec {
            host_id: host_id.into(),
            kind: "test".into(),
            ..crate::tests::sleeper_spec(600)
        };
        spec.env.extend(office.clone());
        let mut launched = secrets
            .launch_with_relay(&root, &image, &spec, relay, None, Some(&office))
            .await
            .unwrap();
        let path =
            thalamus_holder::record::record_path(&thalamus_holder::holders_dir(&root), host_id);
        let on_disk = std::fs::read_to_string(path).unwrap();
        let value = secrets.get(&relay_name(host_id)).await.unwrap().unwrap();
        let in_the_vault = String::from_utf8(value.value.expose().clone()).unwrap();
        for text in [on_disk, in_the_vault] {
            for secret in ["name:", "pass-word", "office.example"] {
                assert!(!text.contains(secret), "{text}");
            }
        }
        let after_a_restart = secrets.new_instance();
        let found = after_a_restart.started_with(&launched.record).await;
        let found = found.unwrap().expect("the digest is kept");
        assert_eq!(found.digest, digest(&found.salt, &office));
        assert_ne!(found.digest, digest(&found.salt, &Variables::new()));
        kept.push(found);

        // A later launch of the same host by a version that keeps none.
        let secret = crate::module_secrets::holder_name(host_id);
        let version = secrets
            .get(&secret)
            .await
            .unwrap()
            .map(|found| found.version);
        secrets.put(&secret, b"another", version).await.unwrap();
        let other = secrets.started_with(&launched.record).await.unwrap();
        assert!(other.is_none());
        launched.child.kill().unwrap();
        let _ = launched.child.wait();
    }
    assert_ne!(kept[0].digest, kept[1].digest, "the same settings show");
}

#[tokio::test(start_paused = true)]
async fn the_settings_are_read_at_most_every_15_seconds_and_never_on_the_runtimes_thread() {
    let rig = Rig::new().await;
    let runtime = std::thread::current().id();
    let times = Arc::new(Mutex::new(Vec::new()));
    let (seen, office) = (times.clone(), rig.computer.variables());
    let read = move |_: &Asked| {
        assert_ne!(std::thread::current().id(), runtime);
        lock(&seen).push(Instant::now());
        office.clone()
    };
    rig.changes.read_through(read, Times::default());
    // Another program with the same question needs no reading of its own.
    let other = Rig {
        changes: rig.changes.clone(),
        found: record("another"),
        ..Rig::new().await
    };
    other
        .secrets
        .keep_for_test("another", &other.computer.variables())
        .await;
    for _ in 0..70 {
        assert_eq!(rig.pass(1).await, None);
        assert_eq!(other.pass(1).await, None);
    }
    let times = lock(&times);
    assert!(times.len() >= 8, "{}", times.len());
    for pair in times.windows(2) {
        assert!(pair[1] - pair[0] >= Duration::from_secs(15));
    }
}

#[tokio::test(start_paused = true)]
async fn a_difference_counts_once_it_has_been_the_same_for_60_seconds() {
    let rig = Rig::new().await;
    assert_eq!(rig.pass(120).await, None, "nothing changed");
    rig.computer.set(None);
    assert_eq!(rig.pass(60).await, None);
    // Another one than before starts from the beginning.
    rig.computer.set(Some("http://proxy.hotel.example:8080"));
    assert_eq!(rig.pass(60).await, None);
    assert_eq!(rig.pass(20).await, Some(Change::WhenIdle));
}

#[tokio::test(start_paused = true)]
async fn returning_to_the_old_settings_ends_the_difference() {
    let rig = Rig::new().await;
    rig.computer.set(None);
    assert_eq!(rig.pass(90).await, Some(Change::WhenIdle));
    rig.failed();
    assert_eq!(rig.look(), Some(Change::Now));
    rig.computer.set(Some(OFFICE));
    rig.pass(20).await;
    assert_eq!(rig.pass(300).await, None);
    // The next difference has to last just as long, and starts without the old fault.
    rig.computer.set(None);
    assert_eq!(rig.pass(55).await, None);
    assert_eq!(rig.pass(35).await, Some(Change::WhenIdle));
}

/// While the computer slept the network may have changed again, so a difference that was found
/// before replaces nothing until the settings were read once more.
#[tokio::test(start_paused = true)]
async fn a_difference_from_before_a_sleep_is_checked_again_first() {
    let rig = Rig::new().await;
    rig.computer.set(None);
    assert_eq!(rig.pass(90).await, Some(Change::WhenIdle));
    rig.computer.set(Some(OFFICE));
    tokio::time::advance(Duration::from_secs(3600)).await;
    assert_eq!(rig.look(), None);
    assert_eq!(rig.pass(2).await, None);
}

#[tokio::test(start_paused = true)]
async fn a_failed_connection_counts_only_after_the_difference_does() {
    let rig = Rig::new().await;
    rig.failed();
    rig.computer.set(None);
    rig.pass(30).await;
    rig.failed();
    assert_eq!(rig.pass(60).await, Some(Change::WhenIdle));
    rig.changes.connection_failed(|host, _| host == "another");
    assert_eq!(rig.look(), Some(Change::WhenIdle));
    rig.failed();
    assert_eq!(rig.look(), Some(Change::Now));
}

#[tokio::test(start_paused = true)]
async fn a_program_without_a_digest_counts_as_unchanged() {
    let rig = Rig::without_a_digest();
    rig.computer.set(None);
    assert_eq!(rig.pass(300).await, None);
    assert_eq!(rig.computer.readings(), 0);
}

#[tokio::test(start_paused = true)]
async fn the_order_of_the_servers_that_need_no_proxy_is_no_difference() {
    let rig = Rig::new().await;
    let mut variables = rig.computer.variables();
    variables.insert("NO_PROXY".into(), "127.0.0.1, localhost".into());
    let read = move |_: &Asked| variables.clone();
    rig.changes.read_through(read, Times::default());
    assert_eq!(rig.pass(120).await, None);
}

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Log {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        lock(&self.0).extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn the_log_names_the_program_once_for_each_difference_and_never_the_proxy() {
    let log = Log::default();
    let writer = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_max_level(tracing::Level::TRACE)
        .with_writer(move || writer.clone())
        .finish();
    let _logging = tracing::subscriber::set_default(subscriber);
    let rig = Rig::new().await;
    let lines = || {
        let text = String::from_utf8(lock(&log.0).clone()).unwrap();
        for secret in ["name:", "pass-word", ".example"] {
            assert!(!text.contains(secret), "{text}");
        }
        let about = |line: &&str| line.contains(REASON) && line.contains("host=program");
        text.lines().filter(about).count()
    };
    rig.computer.set(None);
    rig.pass(50).await;
    assert_eq!(lines(), 0, "it doesn't count yet");
    rig.pass(200).await;
    rig.failed();
    rig.pass(10).await;
    assert_eq!(lines(), 1);
    rig.computer
        .set(Some("http://name:pass-word@proxy.hotel.example:8080"));
    rig.pass(200).await;
    assert_eq!(lines(), 2);
}
