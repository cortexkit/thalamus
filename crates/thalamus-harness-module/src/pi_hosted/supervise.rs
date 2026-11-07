//! Starting and keeping listed heads running. Each head has its own task, which starts
//! its Pi with the Pi launcher (`thalamus_harness_pi::host::start_head`), hands Pi's
//! stdio to the head's RPC pipe ([`PiRpc`]), and waits for the extension inside Pi to
//! attach. A Pi whose attach is refused, or hasn't come within [`ATTACH_WITHIN`], is
//! stopped: the launcher's stop ladder first closes Pi's stdin, which is Pi's orderly
//! shutdown. The task starts Pi again after it exits, with a backoff, and stops it the
//! same way when the head is removed or the module stops.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;
use thalamus_harness_pi::host::{self, HeadLaunch, PiStdio};
use tokio::sync::watch;

use super::rpc::PiRpc;
use super::{folder, inventory, read_records, HeadRecord, LAUNCH_ENV};
use crate::config::HostedHeadsConfig;
use crate::pi_head::{AttachState, PiHeadHost};

/// How often a running module reads the list for heads added or removed.
pub(crate) const POLL: Duration = Duration::from_secs(2);
/// A run at least this long counts as healthy: its exit starts the backoff over.
pub(crate) const STABLE_RUN: Duration = Duration::from_secs(60);
/// The longest wait before starting a head again.
pub(crate) const MAX_RESTART_DELAY: Duration = Duration::from_secs(60);
/// How long a started Pi has for its extension's attach. A Pi that hasn't attached by
/// then runs with nothing in control of it, so it is stopped.
pub(crate) const ATTACH_WITHIN: Duration = Duration::from_secs(30);
/// The package entry in the person's Pi settings that names anthropic-auth.
const AUTH_PACKAGE_SUFFIX: &str = "@cortexkit/pi-anthropic-auth";

/// Everything a head's start resolves against.
pub(crate) struct Settings {
    pub data: PathBuf,
    /// The head discovery file the module's endpoint published.
    pub discovery: PathBuf,
    pub hosted: HostedHeadsConfig,
    /// The person's home folder: `HOME` for each head, and where the shared Pi settings
    /// naming anthropic-auth live.
    pub home: PathBuf,
    /// The first nine hex digits of this build's commit, which name the extension folder
    /// the staging script placed for it; `None` for a build that names no commit.
    pub commit: Option<String>,
    pub poll: Duration,
    /// The Pi host the heads' extensions attach to, which drives each Pi over its RPC
    /// pipe once attached.
    pub host: Arc<PiHeadHost>,
    /// [`ATTACH_WITHIN`], shorter in tests.
    pub attach_within: Duration,
    /// What each head's auth plugins get instead of a vault connection, while the vault
    /// relay is switched on: the relay, or the hosted marker alone when it didn't start.
    pub vault_relay: Option<crate::vault_relay::HostVault>,
}

/// The running supervisor; [`Hosted::shutdown`] stops every head it started.
pub struct Hosted {
    stop: Option<watch::Sender<bool>>,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl Hosted {
    fn idle() -> Self {
        Self {
            stop: None,
            task: None,
        }
    }

    /// Stop every head with the launcher's stop ladder and wait until each is gone.
    pub async fn shutdown(mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(true);
        }
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

impl Drop for Hosted {
    fn drop(&mut self) {
        // Without a shutdown, each head's task still sees the stop and runs the ladder;
        // a Pi whose task is gone loses its stdin and stops by itself.
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(true);
        }
    }
}

/// The nine-hex commit prefix the staging script names a build's extension folder by,
/// when `--version` names the build's commit (a clean build with a full revision).
pub(crate) fn commit_of(revision: &str, state: &str) -> Option<String> {
    (state == "clean"
        && revision.len() == 40
        && revision
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)))
    .then(|| revision[..9].to_owned())
}

/// Start the heads listed in `data`'s hosted-head folder, and keep them running until
/// [`Hosted::shutdown`]. Only the thalamus-pi module runs hosted heads; without a
/// `hosted_heads` section in its configuration none starts, which is logged once. Each
/// head's extension attaches to `host`, which controls the head's Pi once it has. With
/// `vault_relay`, each head's plugins reach the vault through that relay.
pub fn start(
    data: PathBuf,
    discovery: PathBuf,
    config: Option<HostedHeadsConfig>,
    host: Arc<PiHeadHost>,
    vault_relay: Option<crate::vault_relay::HostVault>,
) -> Hosted {
    if crate::config::ModuleMode::running() != crate::config::ModuleMode::PiHeads {
        tracing::warn!(target: "pi_hosted", "hosted Pi heads run only in the thalamus-pi module; none is started");
        return Hosted::idle();
    }
    let Some(hosted) = config else {
        let (listed, _) = read_records(&folder(&data));
        tracing::info!(
            target: "pi_hosted",
            listed = listed.len(),
            "thalamus-pi's config has no hosted_heads section; hosted Pi heads are not started"
        );
        return Hosted::idle();
    };
    let Some(home) = std::env::var_os("HOME").filter(|home| !home.is_empty()) else {
        tracing::warn!(target: "pi_hosted", "HOME is not set, so no hosted Pi head can find the person's Pi settings; none is started");
        return Hosted::idle();
    };
    start_with(Settings {
        data,
        discovery,
        hosted,
        home: home.into(),
        commit: commit_of(
            env!("CK_THALAMUS_HARNESS_BUILD_GIT_SHA"),
            env!("CK_THALAMUS_HARNESS_BUILD_TREE_STATE"),
        ),
        poll: POLL,
        host,
        attach_within: ATTACH_WITHIN,
        vault_relay,
    })
}

pub(crate) fn start_with(settings: Settings) -> Hosted {
    let (stop, stopped) = watch::channel(false);
    let task = tokio::spawn(supervise(Arc::new(settings), stopped));
    Hosted {
        stop: Some(stop),
        task: Some(task),
    }
}

/// What the supervisor does about one head on a pass over the list.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Change {
    Stop(String),
    Start(HeadRecord),
}

/// The changes that bring the running heads to the listed ones: a head no longer listed,
/// or listed differently, stops; a head listed and not running as listed starts. Stops
/// come first, so a changed head is never running twice on one session file.
pub(crate) fn reconcile(
    listed: &BTreeMap<String, HeadRecord>,
    running: &BTreeMap<String, HeadRecord>,
) -> Vec<Change> {
    let stops = running
        .iter()
        .filter(|(name, record)| listed.get(*name) != Some(*record))
        .map(|(name, _)| Change::Stop(name.clone()));
    let starts = listed
        .iter()
        .filter(|(name, record)| running.get(*name) != Some(*record))
        .map(|(_, record)| Change::Start(record.clone()));
    stops.chain(starts).collect()
}

/// How long to wait before the next start, after `failures` starts in a row that failed
/// or ended within [`STABLE_RUN`]: one second, doubling, at most [`MAX_RESTART_DELAY`].
pub(crate) fn restart_delay(failures: u32) -> Duration {
    let exponent = failures.saturating_sub(1).min(6);
    Duration::from_secs(1 << exponent).min(MAX_RESTART_DELAY)
}

/// The failure count after a run of `ran_for` ended: a healthy run starts the count over.
pub(crate) fn failures_after(previous: u32, ran_for: Duration) -> u32 {
    if ran_for >= STABLE_RUN {
        1
    } else {
        previous.saturating_add(1)
    }
}

/// The anthropic-auth package the person's shared Pi settings name, resolved the way Pi
/// resolves a package path in its user settings: from the settings file's folder. Read
/// at every start, since the package's owner repoints the entry at each release.
pub(crate) fn anthropic_auth_package(home: &Path) -> Result<PathBuf, String> {
    let settings_path = home.join(".pi/agent/settings.json");
    let settings: Value = std::fs::read(&settings_path)
        .map_err(|error| format!("reading {}: {error}", settings_path.display()))
        .and_then(|bytes| {
            serde_json::from_slice(&bytes)
                .map_err(|error| format!("{} isn't JSON: {error}", settings_path.display()))
        })?;
    let found: Vec<&str> = settings["packages"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .filter(|entry| entry.trim_end_matches('/').ends_with(AUTH_PACKAGE_SUFFIX))
        .collect();
    let [entry] = found.as_slice() else {
        return Err(format!(
            "{} names {} packages ending in {AUTH_PACKAGE_SUFFIX}; exactly one is needed",
            settings_path.display(),
            found.len()
        ));
    };
    let package = settings_path.parent().unwrap_or(Path::new("/")).join(entry);
    if !package.is_dir() {
        return Err(format!(
            "the anthropic-auth package {} named in {} isn't a folder",
            package.display(),
            settings_path.display()
        ));
    }
    Ok(package)
}

/// A new launch token: 32 bytes from the operating system's generator, as 64 lowercase
/// hex characters. A token names one start of one head's Pi.
fn launch_token() -> String {
    use rand::RngCore;
    let mut bytes = [0u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut bytes);
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// Everything one start of `record` needs, resolved now: the extension placed for this
/// build, anthropic-auth from the person's settings, and the environment, which gives
/// Pi `token`, the launch token its extension attaches with.
pub(crate) fn launch_for(
    record: &HeadRecord,
    settings: &Settings,
    token: &str,
) -> Result<HeadLaunch, String> {
    let commit = settings.commit.as_deref().ok_or(
        "this build names no commit (it isn't a clean build), so no extension folder belongs to it",
    )?;
    let extension_folder = settings.data.join(format!("pi-extension-{commit}"));
    let extension = extension_folder.join("index.ts");
    if !extension.is_file() {
        return Err(format!(
            "no extension is placed for this build: {} has no index.ts",
            extension_folder.display()
        ));
    }
    let auth = anthropic_auth_package(&settings.home)?;
    let head_dir = record
        .agent_dir
        .parent()
        .ok_or("the head's agent folder has no parent")?
        .to_path_buf();
    let mut env: Vec<(String, OsString)> = vec![
        (
            "THALAMUS_HEAD_DISCOVERY_FILE".into(),
            settings.discovery.clone().into(),
        ),
        (LAUNCH_ENV.into(), token.into()),
        (
            "PI_ANTHROPIC_AUTH_FILE".into(),
            settings.home.join(".pi/agent/anthropic-auth.json").into(),
        ),
    ];
    env.extend(
        crate::vault_relay::host_environment(&settings.hosted.env, settings.vault_relay.as_ref())
            .into_iter()
            .map(|(name, value)| (name, OsString::from(value))),
    );
    Ok(HeadLaunch {
        executable: settings.hosted.pi.clone(),
        node_dir: settings.hosted.node.clone(),
        home: settings.home.clone(),
        head_dir,
        session_file: record.session_file.clone(),
        extensions: vec![extension, auth],
        env,
        inventory_dir: inventory(&settings.data),
    })
}

struct Running {
    record: HeadRecord,
    stop: watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
}

impl Running {
    fn spawn(record: HeadRecord, settings: Arc<Settings>) -> Self {
        let (stop, stopped) = watch::channel(false);
        let task = tokio::spawn(run_head(record.clone(), settings, stopped));
        Self { record, stop, task }
    }

    async fn stop(self) {
        let _ = self.stop.send(true);
        let _ = self.task.await;
    }
}

async fn supervise(settings: Arc<Settings>, mut stopped: watch::Receiver<bool>) {
    let records = folder(&settings.data);
    let mut running: BTreeMap<String, Running> = BTreeMap::new();
    let mut reported = BTreeSet::new();
    loop {
        let (listed, problems) = read_records(&records);
        // A record that can't be read is named once, not on every pass.
        let problems: BTreeSet<String> = problems.into_iter().collect();
        for problem in problems.difference(&reported) {
            tracing::warn!(target: "pi_hosted", %problem, "a hosted Pi head record is unreadable");
        }
        reported = problems;
        let current: BTreeMap<String, HeadRecord> = running
            .iter()
            .map(|(name, head)| (name.clone(), head.record.clone()))
            .collect();
        let mut stopping = Vec::new();
        for change in reconcile(&listed, &current) {
            match change {
                Change::Stop(name) => {
                    if let Some(head) = running.remove(&name) {
                        tracing::info!(target: "pi_hosted", head = %name, "hosted Pi head is no longer listed as it runs; stopping it");
                        stopping.push(head.stop());
                    }
                }
                Change::Start(record) => {
                    // A changed head starts only once its old run has stopped.
                    futures_util::future::join_all(std::mem::take(&mut stopping)).await;
                    running.insert(
                        record.name.clone(),
                        Running::spawn(record, settings.clone()),
                    );
                }
            }
        }
        futures_util::future::join_all(stopping).await;
        tokio::select! {
            _ = tokio::time::sleep(settings.poll) => {}
            _ = stopped.changed() => break,
        }
    }
    futures_util::future::join_all(running.into_values().map(Running::stop)).await;
}

/// How one run of a head's Pi ended, as its task saw it.
enum RunEnd {
    Exited(host::HostExit),
    /// The head was removed or the module is stopping.
    Stop,
    /// The attach was refused, or didn't come in time, for this reason.
    Unmanaged(String),
}

/// Waits for the first of Pi's exit, a stop, and an attach that is refused or doesn't
/// come within `attach_within`. A refusal after the attach counts too.
async fn watch_run(
    exit: &mut host::ExitFuture,
    stop: &mut watch::Receiver<bool>,
    attach: &mut watch::Receiver<AttachState>,
    attach_within: Duration,
) -> RunEnd {
    let deadline = tokio::time::Instant::now() + attach_within;
    let mut attached = false;
    let mut watching = true;
    loop {
        tokio::select! {
            exit = &mut *exit => return RunEnd::Exited(exit),
            _ = stop.changed() => return RunEnd::Stop,
            _ = tokio::time::sleep_until(deadline), if !attached => {
                return RunEnd::Unmanaged(format!(
                    "its extension didn't attach within {} s",
                    attach_within.as_secs()
                ));
            }
            changed = attach.changed(), if watching => {
                if changed.is_err() {
                    watching = false;
                    continue;
                }
                match attach.borrow_and_update().clone() {
                    AttachState::Waiting => {}
                    AttachState::Attached => attached = true,
                    AttachState::Refused(reason) => {
                        return RunEnd::Unmanaged(format!("the module refused its attach ({reason})"));
                    }
                }
            }
        }
    }
}

/// One head's life: start, wait for its exit, a stop, or a failed attach, start again
/// after a backoff.
async fn run_head(record: HeadRecord, settings: Arc<Settings>, mut stop: watch::Receiver<bool>) {
    let name = record.name.clone();
    let mut failures = 0u32;
    loop {
        if *stop.borrow() {
            return;
        }
        let token = launch_token();
        let started = match launch_for(&record, &settings, &token) {
            Ok(launch) => host::start_head(launch)
                .await
                .map_err(|error| error.to_string()),
            Err(reason) => Err(reason),
        };
        match started {
            Err(reason) => {
                tracing::warn!(target: "pi_hosted", head = %name, %reason, "hosted Pi head did not start");
                failures = failures.saturating_add(1);
            }
            Ok((mut pi, stdio)) => {
                let pid = pi.record().process.pid;
                tracing::info!(target: "pi_hosted", head = %name, pid, session_file = %record.session_file.display(), "hosted Pi head started");
                let began = tokio::time::Instant::now();
                let PiStdio {
                    stdin,
                    stdout,
                    mut exit,
                } = stdio;
                // Holds Pi's stdin from here on: only the stop ladder, or the end of this
                // run once Pi is gone, closes it.
                let rpc = PiRpc::spawn(name.clone(), stdout, stdin);
                let mut attach =
                    settings
                        .host
                        .host_pi(&token, record.session_file.clone(), rpc.clone());
                let end =
                    watch_run(&mut exit, &mut stop, &mut attach, settings.attach_within).await;
                settings.host.release_pi(&token);
                match end {
                    RunEnd::Exited(exit) => {
                        tracing::warn!(
                            target: "pi_hosted",
                            head = %name,
                            pid,
                            code = ?exit.code,
                            signal = ?exit.signal,
                            ran_for_s = began.elapsed().as_secs(),
                            "hosted Pi head exited"
                        );
                        // Reaps the child, ends anything left in its process group and
                        // removes its process record.
                        if let Err(error) = pi.shutdown().await {
                            tracing::warn!(target: "pi_hosted", head = %name, pid, %error, "the exited Pi head's process group could not be cleaned up");
                        }
                        failures = failures_after(failures, began.elapsed());
                    }
                    RunEnd::Stop => {
                        match pi.shutdown().await {
                            Ok(report) => tracing::info!(
                                target: "pi_hosted",
                                head = %name,
                                pid,
                                step = ?report.step,
                                code = ?report.exit.and_then(|exit| exit.code),
                                signal = ?report.exit.and_then(|exit| exit.signal),
                                "hosted Pi head stopped"
                            ),
                            Err(error) => {
                                tracing::warn!(target: "pi_hosted", head = %name, pid, %error, "hosted Pi head did not stop")
                            }
                        }
                        return;
                    }
                    RunEnd::Unmanaged(reason) => {
                        // The stop ladder closes Pi's stdin first, Pi's orderly shutdown.
                        let report = pi.shutdown().await;
                        tracing::warn!(
                            target: "pi_hosted",
                            head = %name,
                            pid,
                            %reason,
                            step = ?report.as_ref().ok().map(|report| report.step),
                            "hosted Pi head stopped: nothing would control it"
                        );
                        failures = failures.saturating_add(1);
                    }
                }
            }
        }
        let delay = restart_delay(failures);
        tracing::info!(target: "pi_hosted", head = %name, delay_s = delay.as_secs(), "hosted Pi head starts again after a delay");
        tokio::select! {
            _ = tokio::time::sleep(delay) => {}
            _ = stop.changed() => return,
        }
    }
}
