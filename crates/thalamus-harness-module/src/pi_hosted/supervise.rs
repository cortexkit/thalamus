//! Starting and keeping listed heads running. Each head runs under a holder
//! (`crate::holder`), which alone holds Pi's stdin and stdout, so Pi outlives a module
//! restart. Each head has its own task, which adopts the holder an earlier module instance
//! left for the head, or launches Pi through a new one (the launch resolved by
//! `thalamus_harness_pi::host::prepare_held_head`); attaches to the holder at this
//! instance's generation; hands Pi's records and commands, carried by the attachment, to the
//! head's RPC pipe ([`PiRpc`]); and waits for the extension inside Pi to attach. A Pi this
//! instance launched whose attach hasn't come within [`ATTACH_WITHIN`] is stopped through
//! its holder (a fenced `stop`: Pi's stdin is closed first, its orderly shutdown); a
//! refused attach is logged and never stops a head. The task starts Pi again, with a
//! backoff, only once the holder reported Pi's end and the old holder, keeper and Pi are
//! proven gone, and stops it the same way when the head is removed or the module stops.
//!
//! The runs on a head's Pi end only from its holder's evidence
//! (`crate::runner::held_ends`): the holder's `exit` notice, the holder lost with Pi proven
//! gone, or a holder record whose every process is proven gone. An adopted Pi counts as
//! adopted only once it answers `get_state` through its holder; until then it is Unknown.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;
use thalamus_harness_pi::host::{self, HeadLaunch};
use tokio::sync::watch;

use super::rpc::PiRpc;
use super::{
    folder, inventory, read_records, report_reserved, reserved_records, HeadRecord, LAUNCH_ENV,
};
use crate::config::HostedHeadsConfig;
use crate::holder::{
    attached::{Attached, End, HeldEvent, MutateError, PluginAnswerer},
    classify::{classify_found, Classification},
    client::Mutation,
    protocol::{ExitNotice, OpRecord, OpState},
    record::{self, Absence, HolderRecord, PiEntry},
};
use crate::pi_head::{AttachState, PiHeadHost};

/// The variable a held head's extension finds its holder's plugin listener in.
pub const HOLDER_ENDPOINT_ENV: &str = "THALAMUS_HOLDER_ENDPOINT";
/// The variable naming the inherited descriptor a held head's extension reads its holder's
/// bearer token from, once at load, before closing it
/// (`pi-extension/thalamus/head/connect.ts` `takeHolderLink`). A pipe rather than a
/// variable: a variable stays readable in the Pi's start-up environment for its whole
/// life, to any command its model runs as the same user.
pub const HOLDER_TOKEN_FD_ENV: &str = "THALAMUS_HOLDER_TOKEN_FD";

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
    pub secrets: crate::module_secrets::Secrets,
    pub hosted: HostedHeadsConfig,
    /// The person's home folder: `HOME` for each head, and where the shared Pi settings
    /// naming anthropic-auth live.
    pub home: PathBuf,
    /// The first nine hex digits of this build's commit, which name the extension folder
    /// the staging script placed for it; `None` for a build that names no commit.
    pub commit: Option<String>,
    pub poll: Duration,
    /// Limits from the approved Pi configuration this module started with.
    pub sessions_max: u32,
    pub idle_stop_minutes: u32,
    /// The Pi host the heads' extensions attach to, which drives each Pi over its RPC
    /// pipe once attached.
    pub host: Arc<PiHeadHost>,
    /// [`ATTACH_WITHIN`], shorter in tests.
    pub attach_within: Duration,
    /// What each head's auth plugins get instead of a vault connection, while the vault
    /// relay is switched on: the relay, or the hosted marker alone when it didn't start.
    pub vault_relay: Option<crate::vault_relay::HostVault>,
    /// The generation this module instance attaches to each head's holder at: its store
    /// lease's epoch, which every start raises.
    pub generation: u64,
    /// The attach endpoint, which answers the extension's requests that reach the module
    /// through a head's holder.
    pub endpoint: Option<std::sync::Weak<crate::pi_head::open::Endpoint>>,
    /// Where a head whose holder doesn't answer is named.
    pub health: Option<Arc<crate::health::Health>>,
    /// How long an attach waits for a holder ([`crate::holder::hello_wait`]), and how
    /// often an unknown head's holder is asked again ([`crate::holder::reask_every`]).
    pub hello_wait: Duration,
    pub reask: Duration,
    /// How long an adopted head's Pi has to answer `get_state` through its holder before
    /// the head is left Unknown: the hello wait, as a module runs. A test that adopts a Pi
    /// that doesn't answer shortens this alone, so its holders still get the full hello
    /// wait on a loaded machine.
    pub serve_wait: Duration,
    /// What this build serves of a head an earlier instance left under its holder; a
    /// holder whose record fails it at `hello` stays Unknown and unattached.
    pub compat: Arc<crate::holder::compat::Compat>,
    pub update: drain::Settings,
    /// Ends the runs on a head's Pi, by the session file Pi ran on, with a run-ending
    /// reason; whether they were ended. `None` ends nothing (no runner, as in a test).
    pub end_runs: Option<EndRuns>,
    /// Which head holds each session file a Pi was launched on by this instance.
    pub session_files: SessionFiles,
    /// Called where a head's task reaches a launch or waits for its session file, so a
    /// test can see and order them; an error stops that launch as a failed one.
    #[cfg(test)]
    pub test_hook: Option<TestHook>,
    /// Notified by a test to have a running head's task act as if a line to its Pi's
    /// stdin had come back `unknown`, which no stand-in Pi can make happen on purpose.
    #[cfg(test)]
    pub stdin_unknown: Option<Arc<tokio::sync::Notify>>,
}

#[path = "drain.rs"]
pub(super) mod drain;
#[path = "on_demand.rs"]
pub mod on_demand;

/// Where a head's task is, for [`Settings::test_hook`].
#[cfg(test)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum HookPoint {
    /// The named head starts a launch of its Pi.
    Launch(String),
    /// The named head waits: another head holds its session file.
    Waits(String),
}

/// [`Settings::test_hook`].
#[cfg(test)]
pub(crate) type TestHook = Arc<dyn Fn(HookPoint) -> Result<(), String> + Send + Sync>;

/// The session files heads hold in this instance, by canonical path. A head's task takes
/// its file here, in one step with checking that no other head holds it, before it awaits
/// a launch: the holder records on disk name a Pi's session file only once its holder
/// runs, so two tasks checking only those could both launch a Pi on one file.
#[derive(Clone, Default)]
pub(crate) struct SessionFiles(Arc<std::sync::Mutex<BTreeMap<PathBuf, Reservation>>>);

/// One head's hold on a session file: the head, and its task's liveness token, which the
/// task holds for its whole life.
struct Reservation {
    head: String,
    task: std::sync::Weak<()>,
}

/// How a head's runs are ended ([`Settings::end_runs`]).
pub(crate) type EndRuns = Arc<
    dyn Fn(
            PathBuf,
            &'static str,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send>>
        + Send
        + Sync,
>;

/// [`EndRuns`] through `runner` ([`crate::runner::Runner::end_held_runs`]).
pub(crate) fn runner_ends(runner: std::sync::Weak<crate::runner::Runner>) -> EndRuns {
    Arc::new(move |file: PathBuf, reason: &'static str| {
        let runner = runner.clone();
        Box::pin(async move {
            let Some(runner) = runner.upgrade() else {
                return true;
            };
            let host = crate::runner::held_ends::HeldHost::PiHead(file);
            match runner.end_held_runs(&host, reason).await {
                Ok(_) => true,
                Err(error) => {
                    tracing::warn!(target: "pi_hosted", %error, reason, "an ended head's runs couldn't be ended");
                    false
                }
            }
        })
    })
}

/// What a head's task, or the supervisor, is told to do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Halt {
    Run,
    /// Stop the head's Pi through its holder.
    Stop,
    /// Let the head's holder go and leave its Pi running, for the next module instance
    /// to adopt.
    Release,
}

/// The running supervisor; [`Hosted::shutdown`] stops every head it started.
pub struct Hosted {
    stop: Option<watch::Sender<Halt>>,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl Hosted {
    fn idle() -> Self {
        Self {
            stop: None,
            task: None,
        }
    }

    /// Stop every head through its holder and wait until each is gone.
    pub async fn shutdown(self) {
        self.halt(Halt::Stop).await;
    }

    /// Let every head's holder go, leaving each Pi running under it for the next module
    /// instance to adopt.
    pub async fn release(self) {
        self.halt(Halt::Release).await;
    }

    /// [`Self::release`] without waiting for the heads' tasks, for a stop whose time ran
    /// out: dropped instead, the supervisor would stop every head.
    pub fn let_go(mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(Halt::Release);
        }
    }

    async fn halt(mut self, how: Halt) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(how);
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
            let _ = stop.send(Halt::Stop);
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
/// [`Hosted::shutdown`]. Without a `hosted_heads` member in the configuration's `pi`
/// section none starts, which is logged once. Each head's extension attaches to `host`,
/// which controls the head's Pi once it has. With `vault_relay`, each head's plugins
/// reach the vault through that relay.
#[allow(clippy::too_many_arguments)]
pub fn start(
    data: PathBuf,
    secrets: crate::module_secrets::Secrets,
    config: Option<HostedHeadsConfig>,
    host: Arc<PiHeadHost>,
    vault_relay: Option<crate::vault_relay::HostVault>,
    generation: u64,
    compat: Arc<crate::holder::compat::Compat>,
    endpoint: std::sync::Weak<crate::pi_head::open::Endpoint>,
    health: Arc<crate::health::Health>,
    runner: std::sync::Weak<crate::runner::Runner>,
    drain_max_minutes: u32,
    sessions_max: u32,
    idle_stop_minutes: u32,
) -> Hosted {
    let Some(hosted) = config else {
        let (listed, _) = read_records(&folder(&data));
        tracing::info!(
            target: "pi_hosted",
            listed = listed.len(),
            "the module config's pi section has no hosted_heads; hosted Pi heads are not started"
        );
        return Hosted::idle();
    };
    let Some(home) = std::env::var_os("HOME").filter(|home| !home.is_empty()) else {
        tracing::warn!(target: "pi_hosted", "HOME is not set, so no hosted Pi head can find the person's Pi settings; none is started");
        return Hosted::idle();
    };
    start_with(Settings {
        data,
        secrets,
        hosted,
        home: home.into(),
        commit: build_commit(),
        poll: POLL,
        sessions_max,
        idle_stop_minutes,
        host,
        attach_within: ATTACH_WITHIN,
        vault_relay,
        generation,
        endpoint: Some(endpoint),
        health: Some(health),
        hello_wait: crate::holder::hello_wait(),
        reask: crate::holder::reask_every(),
        serve_wait: crate::holder::hello_wait(),
        compat,
        update: drain::Settings::new(
            runner.clone(),
            crate::config::host_drain_max(drain_max_minutes),
        ),
        end_runs: Some(runner_ends(runner)),
        session_files: SessionFiles::default(),
        #[cfg(test)]
        test_hook: None,
        #[cfg(test)]
        stdin_unknown: None,
    })
}

pub(crate) fn start_with(settings: Settings) -> Hosted {
    drain::begin_listed(&settings);
    let (stop, stopped) = watch::channel(Halt::Run);
    let settings = Arc::new(settings);
    let sessions = Arc::new(on_demand::Supervisor::new(
        settings.clone(),
        settings.update.runner.clone(),
        stopped.clone(),
    ));
    settings.host.set_session_supervisor(&sessions);
    let task = tokio::spawn(supervise(settings, stopped, sessions));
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

/// The canonical path of `file`, or `file` itself when it can't be resolved.
fn canonical(file: &Path) -> PathBuf {
    std::fs::canonicalize(file).unwrap_or_else(|_| file.to_path_buf())
}

/// `listed` with at most one head per session file: of the heads that name one file, only
/// the one whose name sorts first, since two Pis on one session file would both write it.
/// `pi-head add` refuses a second head on a file, but a listing written by other means can
/// still hold two. Answers, for each head left out, a description naming both heads and
/// the file.
pub(crate) fn one_per_session_file(
    listed: BTreeMap<String, HeadRecord>,
) -> (BTreeMap<String, HeadRecord>, Vec<String>) {
    let mut kept = BTreeMap::new();
    let mut by_file: BTreeMap<PathBuf, String> = BTreeMap::new();
    let mut left_out = Vec::new();
    // A map iterates in name order, so the first head seen on a file sorts first.
    for (name, record) in listed {
        let file = canonical(&record.session_file);
        if let Some(first) = by_file.get(&file) {
            left_out.push(format!(
                "hosted Pi heads {first} and {name} both name the session file {}; only {first} starts",
                file.display()
            ));
            continue;
        }
        by_file.insert(file, name.clone());
        kept.insert(name, record);
    }
    (kept, left_out)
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
    let launch = session_launch_for(&record.session_file, settings, token)?;
    let head_dir = record
        .agent_dir
        .parent()
        .ok_or("the head's agent folder has no parent")?
        .to_path_buf();
    Ok(HeadLaunch {
        executable: launch.executable,
        node_dir: launch.node_dir,
        home: launch.home,
        head_dir,
        session_file: launch.session_file,
        extensions: launch.extensions,
        env: launch.env,
        inventory_dir: inventory(&settings.data),
    })
}

fn session_launch_for(
    session_file: &Path,
    settings: &Settings,
    token: &str,
) -> Result<host::SessionLaunch, String> {
    let commit = settings.commit.as_deref().ok_or(
        "this build names no commit (it isn't a clean build), so no extension folder belongs to it",
    )?;
    let extension_folder = settings.data.join(format!("pi-extension-{commit}"));
    let extension = settings
        .hosted
        .loader
        .as_ref()
        .unwrap_or(&extension_folder)
        .join("index.ts");
    if !extension.is_file() {
        return Err(format!(
            "no extension is placed for this build: {} has no index.ts",
            extension_folder.display()
        ));
    }
    let auth = anthropic_auth_package(&settings.home)?;
    // No discovery file: a held head reaches the module only through its holder.
    let mut env: Vec<(String, OsString)> = vec![
        (LAUNCH_ENV.into(), token.into()),
        (
            crate::config::HeadLaunchEnv::AUTH_FILE.into(),
            settings.home.join(".pi/agent/anthropic-auth.json").into(),
        ),
    ];
    env.extend(
        crate::vault_relay::host_environment(&settings.hosted.env, settings.vault_relay.as_ref())
            .into_iter()
            .map(|(name, value)| (name, OsString::from(value))),
    );
    Ok(host::SessionLaunch {
        executable: settings.hosted.pi.clone(),
        node_dir: settings.hosted.node.clone(),
        home: settings.home.clone(),
        session_file: session_file.to_path_buf(),
        extensions: vec![extension, auth],
        env,
    })
}

/// How long a held head's stop may take: Pi's own stdin grace, then the keeper's ladder,
/// then the holder's and keeper's exits.
pub(crate) const STOP_BOUND: Duration = Duration::from_secs(20);

/// The holder host id of head `name`.
/// What a hosted head's launch digest covers ([`crate::holder::digest`]): everything that
/// decides how its Pi runs, apart from the per-commit extension folder (the plugin, with its
/// own digest), the launch token, the holder's endpoint and the relay's address and token.
/// Pi's executable is covered by its content and the `package.json` of the package it
/// belongs to, so a Pi release whose entry point didn't change still counts as a change.
fn program_revision(settings: &Settings) -> Result<String, String> {
    Ok(crate::holder::digest::launch_digest(&program_facts(
        &settings.hosted,
        &settings.home,
    )?))
}

fn program_facts(hosted: &HostedHeadsConfig, home: &Path) -> Result<Value, String> {
    use crate::holder::digest::{content_digest, file_digest};
    let pi = std::fs::canonicalize(&hosted.pi)
        .map_err(|error| format!("Pi's executable {}: {error}", hosted.pi.display()))?;
    let package = pi
        .ancestors()
        .skip(1)
        .map(|dir| dir.join("package.json"))
        .find(|file| file.is_file())
        .map(|file| file_digest(&file).map_err(|error| error.to_string()))
        .transpose()?;
    let auth = anthropic_auth_package(home)?;
    Ok(serde_json::json!({
        "executable": file_digest(&pi).map_err(|error| format!("Pi's executable: {error}"))?,
        "package": package,
        "auth_package": {
            "path": auth,
            "content": content_digest(&auth).map_err(|error| format!("anthropic-auth: {error}"))?,
        },
    }))
}

pub(crate) fn launch_facts(
    record: &HeadRecord,
    hosted: &HostedHeadsConfig,
    home: &Path,
    relay: bool,
) -> Result<Value, String> {
    use crate::holder::digest::file_digest;
    let mut facts = program_facts(hosted, home)?;
    let rest = serde_json::json!({
        "kind": "pi",
        // A head whose Pi runs without Node (a test's stand-in) has none to cover.
        "node": file_digest(&hosted.node.join("node")).ok(),
        "session_file": record.session_file,
        "agent_dir": record.agent_dir,
        "env": crate::vault_relay::host_environment(
            &hosted.env,
            relay.then_some(&crate::vault_relay::HostVault::Unavailable),
        ),
        "home": home,
        "auth_file": home.join(".pi/agent/anthropic-auth.json"),
    });
    facts
        .as_object_mut()
        .unwrap()
        .extend(rest.as_object().unwrap().clone());
    Ok(facts)
}

/// The digests a launch of `record`'s head records, and a start expects of it held: its
/// launch facts' digest, and the content of the extension folder `data` holds for this
/// build's `commit`.
pub(crate) fn head_digests(
    record: &HeadRecord,
    hosted: &HostedHeadsConfig,
    home: &Path,
    relay: bool,
    data: &Path,
    commit: Option<&str>,
) -> Result<crate::holder::compat::Digests, String> {
    let commit =
        commit.ok_or("this build names no commit, so no extension folder belongs to it")?;
    let extension = hosted
        .loader
        .clone()
        .unwrap_or_else(|| data.join(format!("pi-extension-{commit}")));
    Ok(crate::holder::compat::Digests {
        algorithm: crate::holder::digest::ALGORITHM.into(),
        launch: crate::holder::digest::launch_digest(&launch_facts(record, hosted, home, relay)?),
        plugin: crate::holder::digest::content_digest(&extension)
            .map_err(|error| format!("the extension folder {}: {error}", extension.display()))?,
    })
}

/// This build's commit as the extension folder names it ([`commit_of`]).
pub(crate) fn build_commit() -> Option<String> {
    commit_of(
        env!("CK_THALAMUS_HARNESS_BUILD_GIT_SHA"),
        env!("CK_THALAMUS_HARNESS_BUILD_TREE_STATE"),
    )
}

/// What a build of `commit` expects of each head listed in the module data folder `root`, by
/// host id, with `home` the person's home folder the heads run in: each digest, or why it
/// can't be computed now. Only the head with host id `only` is measured when one is named.
/// Heads aren't configured when the configuration names no hosted heads; a configuration
/// that can't be read, or no home folder, leaves every listed head unmeasurable.
pub(crate) fn launch_digests(
    root: &Path,
    hosted: Option<&HostedHeadsConfig>,
    home: Option<&Path>,
    commit: Option<&str>,
    only: Option<&str>,
) -> BTreeMap<String, crate::holder::compat::Expectation> {
    use crate::holder::compat::Expectation;
    let listed = || {
        read_records(&folder(root))
            .0
            .into_iter()
            .filter(|(name, _)| only.is_none_or(|only| host_id(name) == only))
    };
    let unmeasurable = |reason: String| {
        listed()
            .map(|(name, _)| (host_id(&name), Expectation::unmeasurable(reason.clone())))
            .collect()
    };
    let Some(hosted) = hosted else {
        return BTreeMap::new();
    };
    let Some(home) = home else {
        return unmeasurable("no home folder is known for the hosted heads".into());
    };
    let mut digests = BTreeMap::new();
    for (name, record) in listed() {
        let launch = launch_facts(&record, hosted, home, true)
            .map(|facts| crate::holder::digest::launch_digest(&facts));
        let plugin = match commit {
            None => Err("this build names no commit, so no extension folder belongs to it".into()),
            Some(commit) => {
                let extension = hosted
                    .loader
                    .clone()
                    .unwrap_or_else(|| root.join(format!("pi-extension-{commit}")));
                crate::holder::digest::content_digest(&extension).map_err(|error| {
                    format!("the extension folder {}: {error}", extension.display())
                })
            }
        };
        for error in [&launch, &plugin]
            .into_iter()
            .filter_map(|digest| digest.as_ref().err())
        {
            tracing::warn!(target: "pi_hosted", head = %name, %error, "a head's digest can't be computed");
        }
        digests.insert(
            host_id(&name),
            Expectation {
                algorithm: crate::holder::digest::ALGORITHM.into(),
                launch,
                plugin,
                replace_changed_launch: true,
            },
        );
    }
    digests
}

pub(crate) fn host_id(name: &str) -> String {
    format!("pi-{name}")
}

/// Register every held head under `data` whose holder isn't proven gone, so its extension's
/// attach is answered `503 recovering` until this instance's supervisor adopts it. Call it
/// before the attach endpoint listens.
pub fn recovering(data: &Path, host: &PiHeadHost) {
    let dir = crate::holder::holders_dir(data);
    let sessions = session_records(&dir).0;
    for found in held_records(&dir).into_iter().chain(sessions) {
        if record::absence(&found) == Absence::Gone {
            continue;
        }
        if let Some(pi) = &found.pi {
            host.recovering_pi_identity(
                &pi.launch_token_hash,
                pi.session_file.clone(),
                found.host.as_ref().map(|host| host.identity.clone()),
            );
        }
    }
}

/// Include dead records: a crash may leave a session still bound to their generation.
fn session_records(dir: &Path) -> (Vec<HolderRecord>, Vec<(String, String)>) {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Default::default(),
        Err(error) => return (Vec::new(), vec![("pi-session".into(), error.to_string())]),
    };
    let mut records = Vec::new();
    let mut unreadable = Vec::new();
    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) => {
                unreadable.push(("pi-session".into(), error.to_string()));
                continue;
            }
        };
        let name = entry.file_name();
        let Some(id) = name
            .to_str()
            .and_then(|name| name.strip_suffix(".json"))
            .filter(|id| super::sessions::is_session_holder(id))
        else {
            continue;
        };
        match record::read_record(&entry.path()) {
            Ok(Some(found)) if found.host_id == id && found.pi.is_some() => records.push(found),
            Ok(None) => {}
            Ok(Some(_)) => {
                unreadable.push((id.to_owned(), "not a matching Pi holder record".into()))
            }
            Err(error) => unreadable.push((id.to_owned(), error.to_string())),
        }
    }
    (records, unreadable)
}

pub(crate) fn sweep_session_launches(
    data: &Path,
    launches: &BTreeMap<String, crate::runner::host::Launch>,
) {
    // A folder named by any not-proven-gone holder must survive, including
    // holders left Unknown. An unreadable record may name any folder, so leave
    // the tree alone until the holder records can be read.
    let (held, unreadable) = session_records(&crate::holder::holders_dir(data));
    if !unreadable.is_empty() {
        return;
    }
    let keep = launches
        .values()
        .filter_map(|launch| launch.private_host_paths.as_ref()?.session_dir.file_name())
        .chain(
            held.iter()
                .filter(|found| record::absence(found) != Absence::Gone)
                .filter_map(|found| found.pi.as_ref()?.session_file.parent()?.file_name()),
        )
        .map(ToOwned::to_owned)
        .collect();
    if let Err(error) = super::sessions::sweep_launch_folders(data, &keep) {
        tracing::warn!(target: "pi_hosted", %error, "could not finish sweeping Pi launch folders");
    }
}

/// Every Pi head holder record in `dir` that isn't proven gone.
fn held_records(dir: &Path) -> Vec<HolderRecord> {
    held_pi_records(dir).0
}

/// Every Pi head holder record in `dir` that isn't proven gone, and every one that can't
/// be read (a damaged file, or one a later build wrote), by head name with why. An
/// unreadable record may name a Pi that still runs: it is reported, never taken for none.
pub(super) fn held_pi_records(dir: &Path) -> (Vec<HolderRecord>, Vec<(String, String)>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Default::default();
    };
    let mut held = Vec::new();
    let mut unreadable = Vec::new();
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        let Some(head) = name
            .strip_prefix("pi-")
            .and_then(|rest| rest.strip_suffix(".json"))
            .filter(|head| super::valid_name(head))
        else {
            continue;
        };
        match record::read_record(&record::record_path(dir, &host_id(head))) {
            Ok(Some(found)) => {
                if found.pi.is_some() && record::absence(&found) != Absence::Gone {
                    held.push(found);
                }
            }
            Ok(None) => {}
            Err(error) => unreadable.push((head.to_owned(), error.to_string())),
        }
    }
    (held, unreadable)
}

struct Running {
    record: HeadRecord,
    stop: watch::Sender<Halt>,
    task: tokio::task::JoinHandle<()>,
}

/// One head's task outside a supervisor, for a test that orders heads itself.
#[cfg(test)]
pub(crate) fn spawn_head(
    record: HeadRecord,
    settings: Arc<Settings>,
) -> (watch::Sender<Halt>, tokio::task::JoinHandle<()>) {
    let running = Running::spawn(record, settings);
    (running.stop, running.task)
}

impl Running {
    fn spawn(record: HeadRecord, settings: Arc<Settings>) -> Self {
        let (stop, stopped) = watch::channel(Halt::Run);
        let task = tokio::spawn(run_head(record.clone(), settings, stopped));
        Self { record, stop, task }
    }

    /// Stop the head and wait until its run has ended: its host is proven gone, or the
    /// stop's bound passed with it still not proven gone, which keeps any later start of
    /// the head (or of another on its session file) waiting.
    async fn stop(self) {
        self.halt(Halt::Stop).await;
    }

    async fn halt(self, how: Halt) {
        let _ = self.stop.send(how);
        let _ = self.task.await;
    }
}

async fn supervise(
    settings: Arc<Settings>,
    mut stopped: watch::Receiver<Halt>,
    sessions: Arc<on_demand::Supervisor>,
) {
    let maintenance = tokio::spawn(sessions.clone().maintain());
    let records = folder(&settings.data);
    let mut running: BTreeMap<String, Running> = BTreeMap::new();
    let mut reported = BTreeSet::new();
    // Heads an earlier instance left held and that are no longer listed: stopped through
    // their holders, as a removed head is.
    let (mut listed, _) = read_records(&records);
    let reserved = exclude_reserved(&settings, &mut listed);
    let (listed, _) = one_per_session_file(listed);
    let mut retiring = Vec::new();
    let (held, unreadable) = held_pi_records(&crate::holder::holders_dir(&settings.data));
    // A held head whose record can't be read can be neither adopted nor stopped: it may
    // still run, so it is named on health. A listed head's own task names it too, and asks
    // again.
    for (name, why) in unreadable {
        let reason = format!("its holder record can't be read: {why}");
        tracing::warn!(target: "pi_hosted", head = %name, %reason,
            "a held Pi head can't be adopted or stopped; it may still run");
        unknown(&settings, &name, Some(reason));
    }
    for found in held {
        let name = found
            .pi
            .as_ref()
            .map(|pi| pi.head.clone())
            .unwrap_or_default();
        if reserved.contains_key(&name) {
            retiring.push(tokio::spawn(retire_reserved(
                found,
                settings.clone(),
                stopped.clone(),
            )));
        } else if !listed.contains_key(&name) {
            retiring.push(tokio::spawn(retire(found, settings.clone())));
        }
    }
    // Listed heads can start while retirement runs, but an on-demand launch
    // cannot race a startup decision about a path or an earlier holder.
    let startup = tokio::spawn({
        let sessions = sessions.clone();
        async move {
            let recovered = sessions.recover_at_start().await;
            for task in retiring {
                if task.await.is_err() {
                    return;
                }
            }
            if recovered && sessions.reconcile_billing_at_start() {
                sessions.startup_complete();
            }
        }
    });
    loop {
        let (mut listed, mut problems) = read_records(&records);
        exclude_reserved(&settings, &mut listed);
        let (listed, left_out) = one_per_session_file(listed);
        problems.extend(left_out);
        // A record that can't be read, or a head left out, is named once, not on every
        // pass.
        let problems: BTreeSet<String> = problems.into_iter().collect();
        for problem in problems.difference(&reported) {
            tracing::warn!(target: "pi_hosted", %problem, "a hosted Pi head record is unreadable or left out");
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
    let how = match *stopped.borrow() {
        Halt::Release => Halt::Release,
        _ => Halt::Stop,
    };
    futures_util::future::join_all(running.into_values().map(|head| head.halt(how))).await;
    let _ = startup.await;
    let _ = maintenance.await;
    sessions.settled().await;
}

fn exclude_reserved(
    settings: &Settings,
    listed: &mut BTreeMap<String, HeadRecord>,
) -> BTreeMap<String, PathBuf> {
    let reserved = reserved_records(&settings.data, listed.values());
    listed.retain(|name, _| !reserved.contains_key(name));
    if let Some(health) = &settings.health {
        report_reserved(health, &reserved);
    }
    reserved
}

/// How one run of a held head ended, as its task saw it.
enum RunEnd {
    /// The holder reported Pi's end.
    Exited(ExitNotice),
    /// The attachment to the holder ended with no such report: Pi's state is unknown.
    Lost(String),
    /// The head was removed or the module is stopping.
    Stop,
    /// The module lets the head's holder go, its Pi running on.
    Release,
    /// A Pi this instance launched hasn't attached within the attach deadline.
    Unmanaged(String),
    /// A line to Pi's stdin may be partly written, so the pipe can carry no other line.
    StdinBroken(String),
    /// The head is quiet, or its planned host update has reached the deadline.
    Replace { bound: bool },
}

/// The Pi a run is watched on, and how often it is asked for its state once its attach
/// was refused ([`watch_run`]).
struct Nudge<'a> {
    rpc: &'a Arc<PiRpc>,
    every: Duration,
    update: drain::Watch<'a>,
}

/// Waits for the first of the holder's report of Pi's end, the attachment's loss, a stop,
/// and, for a Pi this instance launched (`attach_within`), an attach that doesn't come in
/// time. A refused attach is logged and never ends the run: a held head is never stopped
/// for one. Its extension asks Pi to shut down, and Pi in RPC mode acts on that request
/// only when it finishes a command or a run settles, so an idle Pi would stay. From the
/// refusal on, the Pi is therefore asked for its state every `nudge.every`: a command
/// that changes nothing, after which Pi exits if its extension asked it to.
async fn watch_run(
    attached: &Attached,
    stop: &mut watch::Receiver<Halt>,
    attach: &mut watch::Receiver<AttachState>,
    broken: &mut watch::Receiver<Option<String>>,
    attach_within: Option<Duration>,
    nudge: Nudge<'_>,
    name: &str,
) -> RunEnd {
    let deadline = attach_within.map(|within| tokio::time::Instant::now() + within);
    let mut attached_once = false;
    let mut watching = true;
    let mut writing = true;
    let mut refused = false;
    // At most one question is out at a time: a Pi that doesn't answer isn't asked again
    // until the last question's own deadline has passed.
    let mut asking: Option<tokio::task::JoinHandle<()>> = None;
    loop {
        if let Some(why) = broken.borrow_and_update().clone() {
            return RunEnd::StdinBroken(why);
        }
        nudge.update.ready(&attach.borrow());
        if attached.ended().is_none() && *stop.borrow() == Halt::Run {
            if let Some(outcome) = nudge.update.outcome(nudge.rpc) {
                return outcome;
            }
        }
        let update_poll = nudge.update.deadline().map(|deadline| {
            let now = tokio::time::Instant::now();
            if nudge.update.launched {
                now + nudge.every
            } else {
                deadline.min(now + nudge.every)
            }
        });
        tokio::select! {
            _ = tokio::time::sleep_until(update_poll.unwrap_or_else(tokio::time::Instant::now)),
                if update_poll.is_some() => {}
            changed = broken.changed(), if writing => {
                // The pipe's writer ended with nothing to report: the attachment ended,
                // which the branch above reports.
                if changed.is_err() {
                    writing = false;
                }
            }
            end = attached.wait_end() => {
                return match end {
                    End::Exit(notice) => RunEnd::Exited(notice),
                    End::Lost(why) => RunEnd::Lost(why),
                };
            }
            _ = stop.changed() => {
                return match *stop.borrow() {
                    Halt::Release => RunEnd::Release,
                    _ => RunEnd::Stop,
                };
            }
            _ = tokio::time::sleep_until(deadline.unwrap_or_else(tokio::time::Instant::now)),
                if deadline.is_some() && !attached_once => {
                return RunEnd::Unmanaged(format!(
                    "its extension didn't attach within {} s",
                    attach_within.unwrap_or_default().as_secs()
                ));
            }
            _ = tokio::time::sleep(nudge.every), if refused => {
                if asking.as_ref().is_none_or(|asked| asked.is_finished()) {
                    let rpc = nudge.rpc.clone();
                    // The answer is of no use, and a Pi that exits on this command gives
                    // none: the holder's report of its end is what ends the run.
                    asking = Some(tokio::spawn(async move {
                        let _ = rpc.get_state().await;
                    }));
                }
            }
            changed = attach.changed(), if watching => {
                if changed.is_err() {
                    watching = false;
                    continue;
                }
                match attach.borrow_and_update().clone() {
                    AttachState::Waiting => {}
                    AttachState::Attached => {
                        attached_once = true;
                        refused = false;
                    }
                    // Nothing is stopped here: the Pi's extension asks the Pi to shut
                    // down on a refused attach, the questions above let Pi act on that,
                    // and the exit that follows starts the head again.
                    AttachState::Refused(reason) => {
                        refused = true;
                        tracing::warn!(target: "pi_hosted", head = %name, %reason,
                            "the module refused the held Pi head's attach; its extension shuts the Pi down");
                    }
                }
            }
        }
    }
}

/// A held head's RPC pipe, carried by its holder attachment: Pi's records come in as the
/// holder's events, and each command goes out as one `mutate` line, its id carrying this
/// instance's generation. Once a line may be partly written, or the holder refuses lines
/// behind one that may be, no more lines are written and `broken` says why.
pub(crate) fn held_rpc(
    name: &str,
    attached: Arc<Attached>,
    mut events: tokio::sync::mpsc::UnboundedReceiver<HeldEvent>,
    broken: Arc<watch::Sender<Option<String>>>,
) -> Arc<PiRpc> {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
    let generation = attached.generation;
    let (stdout, mut feed) = tokio::io::duplex(1 << 20);
    let (stdin, drain) = tokio::io::duplex(1 << 20);
    // Each command's id is its holder op id, and the holder answers an op id it has seen
    // from its op record without writing the line again. So every pipe takes ids of its
    // own: a pipe made for a later attach at the same generation (after a lost link, or
    // an adopted Pi that didn't serve yet) must not reuse an earlier pipe's ids.
    static PIPES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let pipe = PIPES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let rpc = PiRpc::spawn_with_ids(
        name,
        format!("thalamus-g{generation}-p{pipe}"),
        stdout,
        stdin,
    );
    rpc.bind_holder(attached.clone());
    let reread = Arc::downgrade(&rpc);
    tokio::spawn(async move {
        while let Some(event) = events.recv().await {
            match event {
                HeldEvent::Event(data) => {
                    if feed.write_all(data.as_bytes()).await.is_err()
                        || feed.write_all(b"\n").await.is_err()
                    {
                        return;
                    }
                }
                // Pi's records since the last one taken are gone from the holder's buffer,
                // and a busy flag read from them may be stale: Pi's state is read again.
                HeldEvent::CatchUp { .. } => read_state_again(&reread),
            }
        }
        // The attachment ended: Pi's stdout, as this instance sees it, ends with it.
    });
    let head = name.to_owned();
    let outcomes = Arc::downgrade(&rpc);
    tokio::spawn(async move {
        let mut lines = tokio::io::BufReader::new(drain).lines();
        let mut written = 0u64;
        while let Ok(Some(line)) = lines.next_line().await {
            written += 1;
            let Some(mutation) = line_mutation(generation, pipe, written, &line) else {
                continue;
            };
            if !fits_holder_line(&line, &mutation) {
                // The holder would refuse the line as a framing error and end this
                // attachment, with every other command on it. Not sending it leaves Pi's
                // stdin as it was, so the next command can still go.
                tracing::warn!(target: "pi_hosted", head = %head, op = %mutation.op_id, bytes = line.len(),
                    "a command to the held Pi head is longer than its holder takes; it is not sent");
                if let Some(rpc) = outcomes.upgrade() {
                    rpc.never_sent(&mutation.op_id);
                }
                continue;
            }
            let written = attached
                .mutate(mutation, super::rpc::COMMAND_DEADLINE)
                .await;
            if let (Ok(op), Some(rpc)) = (&written, outcomes.upgrade()) {
                rpc.not_written(op);
            }
            if let Some(why) = stdin_broken(&written) {
                tracing::warn!(target: "pi_hosted", head = %head, %why,
                    "the held Pi head's stdin can carry no more commands");
                broken.send_replace(Some(why));
                return;
            }
            match written {
                Ok(op) if op.result.as_ref().is_some_and(|r| r["written"] == true) => {}
                Ok(op) => {
                    tracing::warn!(target: "pi_hosted", head = %head, state = ?op.state, result = ?op.result,
                        "a command to the held Pi head wasn't written");
                }
                Err(error) => {
                    tracing::warn!(target: "pi_hosted", head = %head, %error,
                        "a command to the held Pi head couldn't be sent to its holder");
                }
            }
        }
    });
    rpc
}

/// The holder mutation that writes `line`, the `written`th line of pipe `pipe` made at
/// `generation`, to the held Pi's stdin; `None` for a line that isn't JSON. Its op id is
/// the command's own id, which the RPC client numbers per pipe, or else the pipe's own
/// count of lines: either way no other line, from this pipe, a later pipe at the same
/// generation or a later generation, takes it. So it is sent only this once, and the
/// holder drops its record once the line is written.
pub(super) fn line_mutation(
    generation: u64,
    pipe: u64,
    written: u64,
    line: &str,
) -> Option<Mutation> {
    let mut body = serde_json::from_str::<Value>(line).ok()?;
    let subject = body
        .as_object_mut()?
        .remove(super::rpc::DELIVERY_SUBJECT)
        .and_then(|subject| subject.as_str().map(str::to_owned));
    let op_id = body["id"]
        .as_str()
        .filter(|id| id.starts_with("thalamus-"))
        .map(str::to_owned)
        .unwrap_or_else(|| format!("g{generation}-p{pipe}-line-{written}"));
    Some(Mutation {
        op_id,
        fingerprint: crate::pi_head::launch_hash(line),
        // A line only partly written corrupts the next one. The holder records such a
        // write as `unknown`, and refuses every later line naming this conflict key, so
        // nothing more is written after it.
        conflict: Some("stdin".into()),
        method: "LINE".into(),
        path: String::new(),
        body: Some(body),
        once: true,
        subject,
    })
}

/// Room in a holder `mutate` line for everything but the command's own bytes, its op id,
/// fingerprint and delivery subject: the message's field names, its request id and
/// generation, its conflict key and method, and the newline.
const MUTATION_FIELDS_BYTES: usize = 256;

/// Whether `mutation`, made from the command line `line` ([`line_mutation`]), fits the
/// holder's control line ([`crate::holder::protocol::MAX_LINE`]). The mutation carries the
/// command without its delivery subject, so `line` bounds the command's part of it.
pub(super) fn fits_holder_line(line: &str, mutation: &Mutation) -> bool {
    let envelope = MUTATION_FIELDS_BYTES
        + mutation.op_id.len()
        + mutation.fingerprint.len()
        + mutation.subject.as_ref().map_or(0, String::len);
    line.len() + envelope <= crate::holder::protocol::MAX_LINE
}

/// Why Pi's stdin can carry no more lines after `written`, one line's outcome: the line
/// may be partly written (its op is `unknown`), or the holder refused it behind an earlier
/// line that may be. Pi would read the next line run together with the partial one, so
/// nothing more can go down that pipe.
pub(super) fn stdin_broken(written: &Result<OpRecord, MutateError>) -> Option<String> {
    match written {
        Ok(op) if op.state == OpState::Unknown => Some(format!(
            "command {} to Pi's stdin may be partly written",
            op.op_id
        )),
        Err(MutateError::Refused { code, message })
            if code == crate::holder::protocol::code::BLOCKED_BY_UNKNOWN =>
        {
            Some(format!(
                "Pi's stdin is held back behind a command that may be partly written: {message}"
            ))
        }
        _ => None,
    }
}

/// Why Pi's stdin can carry no more lines, from the ops its holder handed over at an
/// attach: a line an earlier instance sent that may be partly written.
pub(super) fn stdin_broken_at_handover(ops: &[OpRecord]) -> Option<String> {
    ops.iter()
        .find(|op| op.conflict.as_deref() == Some("stdin") && op.state == OpState::Unknown)
        .map(|op| {
            format!(
                "command {} an earlier instance sent to Pi's stdin may be partly written",
                op.op_id
            )
        })
}

/// How the extension's requests that reach the module through head `hash`'s holder are
/// answered: by the attach endpoint, while it serves.
fn plugin_answerer(settings: &Settings, hash: &str, head: &str) -> PluginAnswerer {
    let endpoint = settings.endpoint.clone();
    let hash = hash.to_owned();
    let head = head.to_owned();
    Arc::new(move |path: String, headers, value: Value| {
        let (endpoint, hash) = (endpoint.clone(), hash.clone());
        let head = head.clone();
        Box::pin(async move {
            match endpoint.as_ref().and_then(std::sync::Weak::upgrade) {
                Some(endpoint) => {
                    let (status, answer) = endpoint
                        .exchange_held_headers(&hash, &head, &path, &headers, value)
                        .await;
                    (status.as_u16(), answer)
                }
                None => (503, serde_json::json!({"error": "recovering"})),
            }
        })
    })
}

/// A head's holder attachment, the hash of its Pi's launch token and Pi's records.
struct HeldHead {
    attached: Arc<Attached>,
    hash: String,
    events: tokio::sync::mpsc::UnboundedReceiver<HeldEvent>,
}

/// Attach to `found`, the holder of a Pi an earlier instance (or this one) launched, as this
/// instance's generation.
async fn adopt(found: &HolderRecord, settings: &Settings) -> Result<HeldHead, String> {
    let pi = found
        .pi
        .as_ref()
        .ok_or("the holder record names no Pi head")?;
    let hash = pi.launch_token_hash.clone();
    settings.host.recovering_pi(&hash, pi.session_file.clone());
    let (sender, events) = tokio::sync::mpsc::unbounded_channel();
    let attached = Attached::attach(
        &settings.secrets,
        found,
        settings.generation,
        settings.hello_wait,
        sender,
        Some(plugin_answerer(settings, &hash, &pi.head)),
        &settings.compat,
    )
    .await?;
    Ok(HeldHead {
        attached: Arc::new(attached),
        hash,
        events,
    })
}

/// Launch `record`'s Pi through a new holder and attach to it.
async fn launch(record: &HeadRecord, settings: &Settings) -> Result<HeldHead, String> {
    #[cfg(test)]
    if let Some(hook) = &settings.test_hook {
        hook(HookPoint::Launch(record.name.clone()))?;
    }
    let token = launch_token();
    let launch = launch_for(record, settings, &token)?;
    let held = host::prepare_held_head(launch)
        .await
        .map_err(|error| error.to_string())?;
    let hash = crate::pi_head::launch_hash(&token);
    // What a later build compares before it keeps this head across a restart.
    let digests = head_digests(
        record,
        &settings.hosted,
        &settings.home,
        settings.vault_relay.is_some(),
        &settings.data,
        settings.commit.as_deref(),
    )?;
    let spec = crate::holder::LaunchSpec {
        host_id: host_id(&record.name),
        kind: "pi".into(),
        program: held.executable,
        args: held.arguments,
        env: held.env.into_iter().collect(),
        env_clear: true,
        cwd: Some(held.working_dir),
        launch_digest: digests.launch,
        digest_algorithm: Some(digests.algorithm),
        plugin: crate::holder::record::PluginEntry {
            digest: digests.plugin,
            protocols_in_use: [crate::pi_head::open::plugin_protocol()]
                .into_iter()
                .collect(),
            ..Default::default()
        },
        pi: Some(PiEntry {
            head: record.name.clone(),
            session_file: held.session_file.clone(),
            launch_token_hash: hash.clone(),
        }),
        // The extension reaches the module only through the holder's plugin listener, with
        // the token the holder hands it on an inherited pipe, which it reads once and closes.
        plugin_link: Some(plugin_link()),
        control: None,
        inventory: Some(crate::holder::process::InventorySpec {
            path: held.inventory_path,
            record: held.inventory_record,
        }),
        rpc: true,
        term_grace: None,
        stderr: Some(crate::holder::process::StderrLog {
            path: held.stderr_log,
            limit: held.stderr_limit,
        }),
    };
    let found = spawn_holder(settings, &spec).await?;
    settings
        .host
        .recovering_pi(&hash, held.session_file.clone());
    adopt(&found, settings).await
}

fn plugin_link() -> crate::holder::plugin::PluginLink {
    crate::holder::plugin::PluginLink {
        url_variable: HOLDER_ENDPOINT_ENV.into(),
        token_variable: String::new(),
        token_fd_variable: Some(HOLDER_TOKEN_FD_ENV.into()),
        withhold_token: false,
    }
}

async fn spawn_holder(
    settings: &Settings,
    spec: &crate::holder::LaunchSpec,
) -> Result<HolderRecord, String> {
    let image = crate::holder::image().map_err(|error| error.to_string())?;
    let launched = settings
        .secrets
        .launch(&settings.data, &image, spec)
        .await
        .map_err(|error| error.to_string())?;
    // The holder is this process's child: reap it whenever it exits.
    let mut child = launched.child;
    let _ = std::thread::Builder::new()
        .name("pi-holder-reaper".into())
        .spawn(move || {
            let _ = child.wait();
        });
    Ok(launched.record)
}

/// Stop the held head `attached` speaks for, fenced at its generation, and wait until its
/// holder, keeper and Pi are proven gone, at most [`STOP_BOUND`]: whether they are.
async fn stop_held(
    attached: &Attached,
    reason: &str,
    secrets: &crate::module_secrets::Secrets,
) -> bool {
    if attached.ended().is_none() {
        if let Err(error) = attached.stop(reason).await {
            tracing::warn!(target: "pi_hosted", %error, "a held Pi head's holder didn't take the stop");
        }
    }
    let deadline = tokio::time::Instant::now() + STOP_BOUND;
    let _ = attached.end(STOP_BOUND).await;
    wait_gone(&attached.record, deadline, secrets).await
}

/// Wait until `found`'s holder, keeper and host are proven gone, at most until `deadline`:
/// whether they are.
async fn wait_gone(
    found: &HolderRecord,
    deadline: tokio::time::Instant,
    secrets: &crate::module_secrets::Secrets,
) -> bool {
    loop {
        if record::absence(found) == Absence::Gone {
            return secrets
                .delete(&crate::module_secrets::holder_name(&found.host_id))
                .await
                .is_ok();
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A held head an earlier instance left that is no longer listed: adopted and stopped.
async fn retire(found: HolderRecord, settings: Arc<Settings>) {
    let head = found
        .pi
        .as_ref()
        .map(|pi| pi.head.clone())
        .unwrap_or_default();
    match adopt(&found, &settings).await {
        Ok(held) => {
            settings.host.release_pi_hashed(&held.hash);
            if !stop_held(&held.attached, "removed", &settings.secrets).await {
                tracing::warn!(target: "pi_hosted", %head, "a held Pi head that is no longer listed isn't proven gone after its stop");
            }
        }
        Err(error) => {
            tracing::warn!(target: "pi_hosted", %head, %error,
                "a held Pi head that is no longer listed can't be reached through its holder; it is left running");
        }
    }
}

/// Stop a held Pi on a reserved file without serving its extension. Keep the launch
/// token registered as recovering until the holder, keeper and Pi are proven gone and
/// the runner has ended the runs on that Pi.
async fn retire_reserved(
    found: HolderRecord,
    settings: Arc<Settings>,
    mut stop: watch::Receiver<Halt>,
) {
    let Some(pi) = found.pi.as_ref() else { return };
    let (events, _discard) = tokio::sync::mpsc::unbounded_channel();
    let attached = if crate::holder::client::to_replace(&settings.compat, &found).is_some() {
        Attached::attach_to_replace(
            &settings.secrets,
            &found,
            settings.generation,
            settings.hello_wait,
            &settings.compat,
        )
        .await
    } else {
        Attached::attach(
            &settings.secrets,
            &found,
            settings.generation,
            settings.hello_wait,
            events,
            None,
            &settings.compat,
        )
        .await
    };
    let reason = match attached {
        Ok(attached) if stop_held(&attached, "reserved_session_path", &settings.secrets).await => {
            match attached.ended() {
                Some(End::Exit(notice)) => crate::runner::held_ends::reason_of(Some(notice.reason)),
                _ => crate::runner::held_ends::HOST_GONE_AT_START,
            }
        }
        _ if record::absence(&found) == Absence::Gone => {
            crate::runner::held_ends::reason_of(found.exit_reason)
        }
        outcome => {
            let why = outcome.err().unwrap_or_else(|| {
                "the stopped holder and its processes are not proven gone".to_owned()
            });
            settings.host.pi_adoption_unknown(&pi.launch_token_hash);
            unknown(
                &settings,
                &pi.head,
                Some(format!("its Pi could not be retired: {why}")),
            );
            return;
        }
    };
    while !end_runs(&settings, &pi.session_file, reason).await {
        if !pause(settings.reask, &mut stop).await {
            return;
        }
    }
    settings.host.release_pi_hashed(&pi.launch_token_hash);
}

/// Another head's holder, not proven gone, on `record`'s session file. Another head's
/// record that can't be read may name this file, so it counts as holding it.
fn session_file_held(dir: &Path, record: &HeadRecord) -> Option<String> {
    let (held, unreadable) = held_pi_records(dir);
    held.into_iter()
        .find_map(|found| {
            let pi = found.pi.as_ref()?;
            (pi.head != record.name && pi.session_file == record.session_file)
                .then(|| pi.head.clone())
        })
        .or_else(|| {
            unreadable
                .into_iter()
                .find(|(head, _)| *head != record.name)
                .map(|(head, _)| head)
        })
}

/// Take `record`'s session file for its head, whose task holds `task`, unless another
/// head holds it: answers that head. A hold lasts while its head's task runs, and after
/// that until the holder the head last recorded is proven gone (or runs Pi on another
/// file): a task that ends with its Pi not proven gone, as a stop that ran out of time
/// leaves it, keeps the file held.
fn reserve(settings: &Settings, dir: &Path, record: &HeadRecord, task: &Arc<()>) -> Option<String> {
    let file = canonical(&record.session_file);
    let mut held = settings
        .session_files
        .0
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(other) = held.get(&file) {
        if other.head != record.name && !released(dir, other, &file) {
            return Some(other.head.clone());
        }
    }
    held.insert(
        file,
        Reservation {
            head: record.name.clone(),
            task: Arc::downgrade(task),
        },
    );
    None
}

/// Whether `reservation` no longer holds `file`: its head's task has ended, and the
/// holder record of its head is gone, proven gone, or names another session file (a
/// launch on that file replaced the record only once the old holder was proven gone).
fn released(dir: &Path, reservation: &Reservation, file: &Path) -> bool {
    if reservation.task.strong_count() > 0 {
        return false;
    }
    match record::read_record(&record::record_path(dir, &host_id(&reservation.head))) {
        Ok(None) => true,
        Ok(Some(found)) => {
            record::absence(&found) == Absence::Gone
                || found
                    .pi
                    .as_ref()
                    .is_some_and(|pi| canonical(&pi.session_file) != file)
        }
        Err(_) => false,
    }
}

/// Launch `record`'s Pi through a new holder, unless another head's holder on its session
/// file isn't proven gone or another head holds the file in [`Settings::session_files`].
/// `task` is the liveness token of the head's task. Answers the attachment to the new
/// holder, or `None` to try again once the wait this took is over (or because the head
/// stops meanwhile).
async fn launch_head(
    dir: &Path,
    record: &HeadRecord,
    settings: &Settings,
    task: &Arc<()>,
    name: &str,
    failures: &mut u32,
    stop: &mut watch::Receiver<Halt>,
) -> Option<HeldHead> {
    // Both checks and the reservation run with no await between them and the launch's
    // start, so no other head's task can pass them for this file meanwhile.
    let held = session_file_held(dir, record).or_else(|| reserve(settings, dir, record, task));
    if let Some(other) = held {
        tracing::info!(target: "pi_hosted", head = %name, %other,
            "hosted Pi head waits: another head's Pi on its session file isn't proven gone");
        #[cfg(test)]
        if let Some(hook) = &settings.test_hook {
            let _ = hook(HookPoint::Waits(name.to_owned()));
        }
        let _ = pause(settings.reask.min(Duration::from_secs(1)), stop).await;
        return None;
    }
    match launch(record, settings).await {
        Ok(held) => Some(held),
        Err(reason) => {
            tracing::warn!(target: "pi_hosted", head = %name, %reason, "hosted Pi head did not start");
            *failures = failures.saturating_add(1);
            let _ = pause(restart_delay(*failures), stop).await;
            None
        }
    }
}

/// Name head `name` on health while its state is unknown, or clear it.
fn unknown(settings: &Settings, name: &str, reason: Option<String>) {
    if let Some(health) = &settings.health {
        let reason = reason.map(|reason| format!("hosted Pi head {name} is unknown: {reason}"));
        health.host_for(&format!("pi-head:{name}"), reason);
    }
}

/// Ask the Pi behind `rpc` for its state, on its own task: some of Pi's records were lost
/// (the holder's buffer overflowed), so the busy flag read from them may be stale, and Pi's
/// answer sets it again.
pub(crate) fn read_state_again(rpc: &std::sync::Weak<PiRpc>) {
    let Some(rpc) = rpc.upgrade() else {
        return;
    };
    tokio::spawn(async move {
        if let Err(error) = rpc.get_state().await {
            tracing::warn!(target: "pi_hosted", %error,
                "a held Pi head's state couldn't be read after a catch-up");
        }
    });
}

/// End the runs on the Pi that ran on `file` with `reason`: whether they were ended.
async fn end_runs(settings: &Settings, file: &Path, reason: &'static str) -> bool {
    match &settings.end_runs {
        Some(end_runs) => end_runs(file.to_path_buf(), reason).await,
        None => true,
    }
}

/// The session file the Pi of holder record `found` ran on, else the head's listed one.
fn ran_on(found: &HolderRecord, record: &HeadRecord) -> PathBuf {
    found
        .pi
        .as_ref()
        .map_or_else(|| record.session_file.clone(), |pi| pi.session_file.clone())
}

/// Whether an adopted head's Pi serves: it answers `get_state` through its holder within
/// `wait`. A Pi whose keeper stopped between recording it and starting it, or one that
/// never got as far as reading its RPC pipe, answers nothing.
async fn serves(rpc: &PiRpc, wait: Duration) -> Result<(), String> {
    match tokio::time::timeout(wait, rpc.get_state()).await {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(error)) => Err(error.to_string()),
        Err(_) => Err(format!("no answer to get_state within {wait:?}")),
    }
}

/// Replace head `record`'s Pi, which holder record `found` names and whose extension isn't
/// this build's (`why`): attach to its holder only to stop it, stop it, and once it is
/// proven gone end its runs `plugin_replaced`, noting in `runs_ended_for` that they are
/// ended. Whether it was replaced; the next pass then finds the record Gone and starts a
/// fresh Pi. A holder that can't be reached, or a Pi not proven gone after its stop,
/// leaves the head Unknown with its runs open, and it is asked again.
async fn replace_head(
    found: &HolderRecord,
    record: &HeadRecord,
    settings: &Settings,
    why: &str,
    runs_ended_for: &mut Option<thalamus_harness::process_identity::ProcessIdentity>,
    stop: &mut watch::Receiver<Halt>,
) -> bool {
    let name = &record.name;
    let hash = found.pi.as_ref().map(|pi| pi.launch_token_hash.clone());
    let attached = match Attached::attach_to_replace(
        &settings.secrets,
        found,
        settings.generation,
        settings.hello_wait,
        &settings.compat,
    )
    .await
    {
        Ok(attached) => attached,
        Err(error) => {
            let reason = format!(
                "its Pi is to be replaced ({why}), but its holder can't be reached to stop it: {error}"
            );
            tracing::warn!(target: "pi_hosted", head = %name, %reason, "hosted Pi head is unknown");
            if let Some(hash) = &hash {
                settings.host.pi_adoption_unknown(hash);
            }
            unknown(settings, name, Some(reason));
            return false;
        }
    };
    tracing::warn!(target: "pi_hosted", head = %name, %why,
        "hosted Pi head runs an extension this build doesn't serve; it alone is stopped through its holder and started fresh");
    if !stop_held(&attached, "replaced", &settings.secrets).await {
        let reason = format!("its Pi, to be replaced ({why}), isn't proven gone after its stop");
        tracing::warn!(target: "pi_hosted", head = %name, %reason, "hosted Pi head is unknown");
        unknown(settings, name, Some(reason));
        return false;
    }
    let file = ran_on(found, record);
    while !end_runs(settings, &file, crate::runner::held_ends::PLUGIN_REPLACED).await {
        if !pause(settings.reask, stop).await {
            return false;
        }
    }
    // The Pi stays this host's held Pi until its runs are ended. Let go of earlier, its
    // session would read as one on no held host while the start's recovery passes over
    // it, and that recovery would end the runs itself, as a crash's.
    if let Some(hash) = &hash {
        settings.host.release_pi_hashed(hash);
    }
    *runs_ended_for = Some(found.holder.identity.clone());
    unknown(settings, name, None);
    true
}

/// Wait `delay`, or until a stop: whether to go on.
async fn pause(delay: Duration, stop: &mut watch::Receiver<Halt>) -> bool {
    tokio::select! {
        _ = tokio::time::sleep(delay) => true,
        _ = stop.changed() => false,
    }
}

/// One head's life under its holder: adopt the holder an earlier instance left, or launch
/// Pi through a new one; serve it until Pi ends, the attachment is lost, the head stops, or
/// a Pi this instance launched doesn't attach in time; then go again. Pi is never started
/// beside a holder of this head, or of another head on its session file, that isn't proven
/// gone: an unreachable holder leaves the head Unknown, named on health, and asked again.
async fn run_head(record: HeadRecord, settings: Arc<Settings>, mut stop: watch::Receiver<Halt>) {
    let name = record.name.clone();
    let dir = crate::holder::holders_dir(&settings.data);
    let path = record::record_path(&dir, &host_id(&name));
    let mut failures = 0u32;
    let mut adopted: Option<HeldHead> = None;
    // Held for this task's whole life: the session file it reserves stays its own while
    // it runs ([`reserve`]).
    let task = Arc::new(());
    // This task saw the head's holder lost before its Pi was proven gone.
    let mut lost_holder = false;
    // The holder whose Pi's runs this task ended itself, by a reason of its own, when it
    // stopped that Pi: its record, Gone afterwards, must not end them again by the reason
    // the record carries.
    let mut runs_ended_for: Option<thalamus_harness::process_identity::ProcessIdentity> = None;
    loop {
        if *stop.borrow() != Halt::Run {
            return;
        }
        let found = match record::read_record(&path) {
            Ok(found) => found,
            Err(error) => {
                let reason = format!("its holder record can't be read: {error}");
                settings.host.pi_file_adoption_unknown(&record.session_file);
                tracing::warn!(target: "pi_hosted", head = %name, %reason, "hosted Pi head is unknown");
                unknown(&settings, &name, Some(reason));
                if !pause(settings.reask, &mut stop).await {
                    return;
                }
                continue;
            }
        };
        // A Pi whose extension isn't this build's is stopped through its holder and started
        // fresh with this build's extension. Only this head: no other host is touched.
        if let Some(found) = found.as_ref() {
            drain::begin(&settings, &record, found);
            if let (Absence::NotProven(_), Some(why)) = (
                record::absence(found),
                crate::holder::client::to_replace(&settings.compat, found),
            ) {
                let replaced = replace_head(
                    found,
                    &record,
                    &settings,
                    &why,
                    &mut runs_ended_for,
                    &mut stop,
                )
                .await;
                if !replaced && !pause(settings.reask, &mut stop).await {
                    return;
                }
                continue;
            }
        }
        let classified = match found {
            None => Classification::Absent,
            Some(found) => {
                // An attach of the Pi waits (`503 recovering`) until it is adopted.
                if let Some(pi) = &found.pi {
                    settings
                        .host
                        .recovering_pi(&pi.launch_token_hash, pi.session_file.clone());
                }
                let (sender, events) = tokio::sync::mpsc::unbounded_channel();
                let hash = found
                    .pi
                    .as_ref()
                    .map(|pi| pi.launch_token_hash.clone())
                    .unwrap_or_default();
                let classified = classify_found(
                    &settings.secrets,
                    found,
                    settings.generation,
                    settings.hello_wait,
                    sender,
                    Some(plugin_answerer(&settings, &hash, &record.name)),
                    &settings.compat,
                )
                .await;
                if let Classification::Live(attached) = classified {
                    adopted = Some(HeldHead {
                        attached: Arc::new(attached),
                        hash,
                        events,
                    });
                    Classification::Absent
                } else {
                    if matches!(classified, Classification::Unknown(_)) {
                        settings.host.pi_adoption_unknown(&hash);
                    }
                    classified
                }
            }
        };
        let (held, launched) = match (adopted.take(), classified) {
            (Some(held), _) => (held, false),
            (None, Classification::Unknown(why)) => {
                tracing::warn!(target: "pi_hosted", head = %name, reason = %why,
                    "hosted Pi head is unknown; no second Pi starts, and its holder is asked again");
                unknown(&settings, &name, Some(why));
                if !pause(settings.reask, &mut stop).await {
                    return;
                }
                continue;
            }
            (None, Classification::Ended(attached, notice)) => {
                drain::stopping(&settings, &name, false);
                // Pi ended while no instance was attached: its runs end by that notice, and
                // a new Pi starts once its holder, keeper and Pi are proven gone.
                let file = ran_on(&attached.record, &record);
                let reason = crate::runner::held_ends::reason_of(Some(notice.reason));
                tracing::warn!(target: "pi_hosted", head = %name, reason, "hosted Pi head ended while the module was away");
                let gone = attached.record.clone();
                drop(attached);
                unknown(&settings, &name, None);
                let settled = end_runs(&settings, &file, reason).await
                    && wait_gone(
                        &gone,
                        tokio::time::Instant::now() + STOP_BOUND,
                        &settings.secrets,
                    )
                    .await;
                if !settled && !pause(settings.reask, &mut stop).await {
                    return;
                }
                continue;
            }
            (None, Classification::Gone(found)) => {
                drain::stopping(&settings, &name, false);
                // Every process its holder recorded is proven gone: the runs on it end by
                // the recorded reason before a new Pi starts.
                let reason = if found.exit_reason.is_none() && lost_holder {
                    crate::runner::held_ends::HOLDER_LOST
                } else {
                    crate::runner::held_ends::reason_of(found.exit_reason)
                };
                if runs_ended_for.as_ref() != Some(&found.holder.identity)
                    && !end_runs(&settings, &ran_on(&found, &record), reason).await
                {
                    if !pause(settings.reask, &mut stop).await {
                        return;
                    }
                    continue;
                }
                lost_holder = false;
                match launch_head(
                    &dir,
                    &record,
                    &settings,
                    &task,
                    &name,
                    &mut failures,
                    &mut stop,
                )
                .await
                {
                    Some(held) => (held, true),
                    None if *stop.borrow() != Halt::Run => return,
                    None => continue,
                }
            }
            (None, Classification::Absent | Classification::Live(_)) => {
                drain::stopping(&settings, &name, false);
                match launch_head(
                    &dir,
                    &record,
                    &settings,
                    &task,
                    &name,
                    &mut failures,
                    &mut stop,
                )
                .await
                {
                    Some(held) => (held, true),
                    None if *stop.borrow() != Halt::Run => return,
                    None => continue,
                }
            }
        };
        if launched {
            unknown(&settings, &name, None);
        }
        let HeldHead {
            attached,
            hash,
            events,
        } = held;
        // The head was listed with another session file than its holder runs Pi on: the
        // old Pi stops, and the head starts again on its listed file.
        if attached
            .record
            .pi
            .as_ref()
            .is_some_and(|pi| pi.session_file != record.session_file)
        {
            settings.host.release_pi_hashed(&hash);
            tracing::info!(target: "pi_hosted", head = %name, "a held Pi head runs on another session file than it is listed with; stopping it");
            stop_held(&attached, "relisted", &settings.secrets).await;
            continue;
        }
        let pid = attached
            .record
            .host
            .as_ref()
            .map(|host| host.identity.pid)
            .unwrap_or_default();
        if launched {
            tracing::info!(target: "pi_hosted", head = %name, pid, session_file = %record.session_file.display(), "hosted Pi head started under its holder");
        } else {
            tracing::info!(target: "pi_hosted", head = %name, pid, "hosted Pi head adopted from its holder");
        }
        let began = tokio::time::Instant::now();
        let (broke, mut broken) = watch::channel(stdin_broken_at_handover(&attached.handed_ops));
        let broke = Arc::new(broke);
        #[cfg(test)]
        if let Some(seam) = settings.stdin_unknown.clone() {
            let broke = Arc::downgrade(&broke);
            tokio::spawn(async move {
                seam.notified().await;
                if let Some(broke) = broke.upgrade() {
                    broke.send_replace(Some("a test made a stdin line unknown".into()));
                }
            });
        }
        let rpc = held_rpc(&name, attached.clone(), events, broke.clone());
        // A Pi whose stdin can't carry a line can't answer `get_state` either: it is
        // stopped and started again below, never left Unknown.
        if !launched && broken.borrow().is_none() {
            // An adopted Pi counts only once it serves; until then it is Unknown, never
            // stopped, and asked again.
            if let Err(why) = serves(&rpc, settings.serve_wait).await {
                settings.host.pi_adoption_unknown(&hash);
                let reason = format!("its Pi doesn't answer through its holder: {why}");
                tracing::warn!(target: "pi_hosted", head = %name, pid, %reason,
                    "hosted Pi head is unknown; no second Pi starts, and it is asked again");
                unknown(&settings, &name, Some(reason));
                drop(rpc);
                drop(attached);
                if !pause(settings.reask, &mut stop).await {
                    return;
                }
                continue;
            }
            unknown(&settings, &name, None);
        }
        let mut attach = settings.host.host_pi_hashed_identity(
            &hash,
            record.session_file.clone(),
            rpc.clone(),
            attached
                .record
                .host
                .as_ref()
                .map(|host| host.identity.clone()),
        );
        // The attach deadline applies only to a Pi this instance launched: an adopted one
        // attached long ago, and its extension attaches again when it next asks.
        let end = watch_run(
            &attached,
            &mut stop,
            &mut attach,
            &mut broken,
            launched.then_some(settings.attach_within),
            Nudge {
                rpc: &rpc,
                every: settings.poll,
                update: drain::Watch {
                    settings: &settings,
                    name: &name,
                    launched,
                },
            },
            &name,
        )
        .await;
        drop(broke);
        if let RunEnd::Replace { bound } = end {
            let replaced =
                drain::replace(&settings, &record, &attached, &rpc, bound, &mut stop).await;
            settings.host.release_pi_hashed(&hash);
            if replaced {
                runs_ended_for = Some(attached.record.holder.identity.clone());
                unknown(&settings, &name, None);
            } else {
                unknown(
                    &settings,
                    &name,
                    Some("the drained Pi head isn't proven gone after its stop".into()),
                );
                if !pause(settings.reask, &mut stop).await {
                    return;
                }
            }
            continue;
        }
        // A Pi let go runs on for the next instance, and what was handed to it may still
        // land there; from any other end, nothing handed to it lands.
        if matches!(end, RunEnd::Release) {
            settings.host.let_go_pi_hashed(&hash);
        } else {
            settings.host.release_pi_hashed(&hash);
        }
        drop(rpc);
        match end {
            RunEnd::Replace { .. } => {
                unreachable!("the planned replacement is handled before release")
            }
            RunEnd::Exited(notice) => {
                drain::stopping(&settings, &name, false);
                tracing::warn!(
                    target: "pi_hosted",
                    head = %name,
                    pid,
                    reason = notice.reason.as_str(),
                    status = ?notice.status,
                    ran_for_s = began.elapsed().as_secs(),
                    "hosted Pi head exited"
                );
                let reason = crate::runner::held_ends::reason_of(Some(notice.reason));
                while !end_runs(&settings, &ran_on(&attached.record, &record), reason).await {
                    if !pause(settings.reask, &mut stop).await {
                        return;
                    }
                }
                // A new Pi starts only once the old holder, keeper and Pi are proven gone.
                loop {
                    if wait_gone(
                        &attached.record,
                        tokio::time::Instant::now() + STOP_BOUND,
                        &settings.secrets,
                    )
                    .await
                    {
                        break;
                    }
                    tracing::warn!(target: "pi_hosted", head = %name, "the exited Pi head's holder isn't proven gone yet");
                    if !pause(settings.reask, &mut stop).await {
                        return;
                    }
                }
                failures = failures_after(failures, began.elapsed());
            }
            RunEnd::Lost(why) => {
                // Pi isn't known to have ended: the next pass adopts its holder again, or
                // leaves the head Unknown. No second Pi starts meanwhile.
                tracing::warn!(target: "pi_hosted", head = %name, pid, %why, "the held Pi head's holder attachment ended");
                use crate::holder::classify::{holder_lost, HOLDER_LOSS_BOUND};
                match holder_lost(&attached.record, HOLDER_LOSS_BOUND).await {
                    // The holder and Pi are proven gone: Pi's runs end `holder_lost`.
                    Some(true) => {
                        drain::stopping(&settings, &name, false);
                        // Its record, Gone once its keeper has exited, carries no reason.
                        lost_holder = true;
                        let file = ran_on(&attached.record, &record);
                        while !end_runs(&settings, &file, crate::runner::held_ends::HOLDER_LOST)
                            .await
                        {
                            if !pause(settings.reask, &mut stop).await {
                                return;
                            }
                        }
                    }
                    // The holder is gone and Pi not proven gone yet: its runs stay open, and
                    // end `holder_lost` once the record is Gone.
                    Some(false) => lost_holder = true,
                    None => {}
                }
                if !pause(Duration::from_millis(200), &mut stop).await {
                    return;
                }
                continue;
            }
            RunEnd::Release => {
                tracing::info!(target: "pi_hosted", head = %name, pid, "hosted Pi head released to its holder; it runs on");
                return;
            }
            RunEnd::Stop => {
                if stop_held(&attached, "stopped", &settings.secrets).await {
                    tracing::info!(target: "pi_hosted", head = %name, pid, "hosted Pi head stopped");
                } else {
                    tracing::warn!(target: "pi_hosted", head = %name, pid, "hosted Pi head isn't proven gone after its stop");
                }
                return;
            }
            RunEnd::Unmanaged(reason) => {
                let gone = stop_held(&attached, "unattached", &settings.secrets).await;
                tracing::warn!(target: "pi_hosted", head = %name, pid, %reason, gone,
                    "hosted Pi head stopped: nothing would control it");
                failures = failures.saturating_add(1);
            }
            RunEnd::StdinBroken(why) => {
                drain::stopping(&settings, &name, false);
                // No command can reach this Pi any more, so its turns can't be steered,
                // stopped or followed by another: it is stopped through its holder, its
                // runs end by that name, and a fresh Pi starts on its session file once
                // the old one is proven gone.
                let gone = stop_held(&attached, "stdin_broken", &settings.secrets).await;
                tracing::warn!(target: "pi_hosted", head = %name, pid, %why, gone,
                    "hosted Pi head stopped: its stdin can carry no more commands");
                let file = ran_on(&attached.record, &record);
                while !end_runs(
                    &settings,
                    &file,
                    crate::runner::held_ends::HOST_STDIN_BROKEN,
                )
                .await
                {
                    if !pause(settings.reask, &mut stop).await {
                        return;
                    }
                }
                runs_ended_for = Some(attached.record.holder.identity.clone());
                while !wait_gone(
                    &attached.record,
                    tokio::time::Instant::now() + STOP_BOUND,
                    &settings.secrets,
                )
                .await
                {
                    tracing::warn!(target: "pi_hosted", head = %name, "the stopped Pi head's holder isn't proven gone yet");
                    if !pause(settings.reask, &mut stop).await {
                        return;
                    }
                }
                failures = failures.saturating_add(1);
            }
        }
        let delay = restart_delay(failures);
        tracing::info!(target: "pi_hosted", head = %name, delay_s = delay.as_secs(), "hosted Pi head starts again after a delay");
        if !pause(delay, &mut stop).await {
            return;
        }
    }
}
