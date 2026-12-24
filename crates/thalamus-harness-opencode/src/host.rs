//! Owns a private, authenticated loopback OpenCode server and its durable process ledger.
//! Attachments to someone else's endpoint do not grant this module kill authority.

use std::fmt;
use std::fs;
#[cfg(unix)]
use std::fs::OpenOptions;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
#[cfg(all(test, target_os = "linux"))]
use std::process::Child;
#[cfg(any(unix, windows))]
use std::process::Command;
use std::process::Stdio;
use std::time::Duration;
#[cfg(all(test, target_os = "linux"))]
use std::time::Instant;

#[cfg(all(test, target_os = "linux"))]
use base64::Engine;
use bytes::Bytes;
#[cfg(all(test, target_os = "linux"))]
use http_body_util::{BodyExt, Empty, Limited};
#[cfg(all(test, target_os = "linux"))]
use hyper::Request;
#[cfg(all(test, target_os = "linux"))]
use hyper_util::rt::TokioIo;
#[cfg(any(test, target_os = "linux", target_os = "macos", windows))]
use rand::RngCore;
use serde::{Deserialize, Serialize};

mod session_dir;
pub use session_dir::session_directory;
#[cfg(all(test, target_os = "linux"))]
mod logging;
pub use identity::ProcessIdentity;
use thalamus_harness::process_identity as identity;

/// The host generation an inventory record names. Only OpenCode 2 hosts are launched, and
/// every record this module writes says so. A record of an OpenCode 1 host (lane `v1`, or a
/// schema 1 record without a lane) no longer parses, so the sweep reports it as refused and
/// never signals the process it names.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HostLane {
    V2,
}

/// The versions this module was checked with. It installs only these; a person's own OpenCode
/// may also be another one that [`runs`].
pub const ACCEPTED: &[&str] = &[
    "2.0.26", "2.3.2", "2.4.1", "2.4.2", "2.4.3", "2.4.4", "2.4.5", "2.4.6", "2.5.0", "2.5.1",
    "2.6.0", "2.6.1", "2.6.2", "2.6.3", "2.6.4", "2.6.5", "2.6.6", "2.6.7",
];

/// Whether `version` is exactly one of [`ACCEPTED`].
pub fn accepted(version: &str) -> bool {
    ACCEPTED.contains(&version)
}

/// The oldest OpenCode 2 whose routes, plugin loader and settings this module knows.
const OLDEST: Release = (2, 3, 2);

type Release = (u32, u32, u32);

/// The numbers of `version`, without what a preview adds after a `-`.
fn release(version: &str) -> Option<Release> {
    let numbers = version
        .split_once('-')
        .map_or(version, |(numbers, _)| numbers);
    let mut parts = numbers.split('.').map(|part| part.parse().ok());
    let release = (parts.next()??, parts.next()??, parts.next()??);
    parts.next().is_none().then_some(release)
}

/// Whether `version` is `first` or later. What a release brought is taken to be in every
/// later one, so an OpenCode newer than this build gets the settings of the newest known one.
fn since(version: &str, first: Release) -> bool {
    release(version).is_some_and(|release| release >= first)
}

/// Whether this module starts `version`: any OpenCode 2 from [`OLDEST`] on.
pub fn runs(version: &str) -> bool {
    accepted(version) || since(version, OLDEST) && !since(version, (3, 0, 0))
}

/// What a person with OpenCode 1 does before an import: OpenCode 2 converts the old chats when
/// it's first opened, and only the converted ones can be read. `None` for later versions.
pub fn convert_first(version: &str) -> Option<String> {
    let (major, ..) = release(version)?;
    (major < 2).then(|| {
        format!(
            "OpenCode {version} is too old for CortexKit. Update it to version 2 and open it once, \
             so that it converts your chats. Then import them, and don't go on in version 1 \
             afterwards."
        )
    })
}

/// Why this module doesn't start `version`, as one sentence for the person.
pub fn unsupported(version: &str) -> Option<String> {
    if runs(version) {
        return None;
    }
    Some(match release(version) {
        Some((major, ..)) if major > 2 => {
            format!("OpenCode {version} is too new for this CortexKit. Run `ck upgrade`.")
        }
        Some((2, ..)) => format!(
            "OpenCode {version} is too old for CortexKit. It needs OpenCode 2.3.2 or later."
        ),
        _ => format!("OpenCode {version} is too old for CortexKit. It needs OpenCode 2."),
    })
}

/// Whether the OpenAI driver of `version` can ask for persistent reasoning
/// (`experimental.persistentReasoning`), and OpenCode stores why such a reply ended.
pub fn sends_persistent_reasoning(version: &str) -> bool {
    runs(version) && since(version, (2, 6, 0))
}

pub const STARTUP_BUDGET: Duration = Duration::from_secs(30);
#[cfg(all(test, target_os = "linux"))]
const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);
const MODULE: &str = "thalamus-harness-opencode";
const RECORD_PREFIX: &str = "opencode-host-";
const RECORD_SCHEMA: u32 = 2;
const STARTUP_LOG_FILE: &str = "server.log";
/// The previous server's log, kept across one relaunch.
#[cfg(any(target_os = "linux", target_os = "macos", windows))]
const PREVIOUS_LOG_FILE: &str = "server.log.previous";

#[derive(Clone)]
pub struct ServerEndpoint {
    pub base_url: String,
    pub password: String,
}

impl fmt::Debug for ServerEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServerEndpoint")
            .field("base_url", &self.base_url)
            .field("password", &"[redacted]")
            .finish()
    }
}

#[derive(Clone, Debug)]
pub struct HostConfig {
    /// An explicit executable path avoids resolving an operator-controlled PATH after launch.
    pub executable: PathBuf,
    /// A dedicated directory for this launch, including HOME, XDG roots and working directory.
    pub state_dir: PathBuf,
    pub inventory_dir: PathBuf,
    /// OpenCode plugin entry points loaded before the bridge in every host, such as the
    /// person's auth plugins, so the bridge's hooks see what they add. They supply
    /// credentials, never tools: a host's tools still come only from its plan.
    pub plugins: Vec<PathBuf>,
    /// The plugin folder that only installs the vault accessor
    /// (`globalThis[Symbol.for("cortexkit.vault")]`) from the relay settings in `env`. It
    /// is set while the host's auth plugins reach the vault through the module's vault
    /// relay. It loads before `plugins` in every login and in the server, so an auth plugin
    /// that reaches the vault while it loads finds the accessor there. Logins don't load the
    /// bridge, which installs the accessor too. The folder registers no hooks, so loading it
    /// first doesn't change the order the other plugins' hooks run in.
    pub vault_accessor: Option<PathBuf>,
    /// Variables set in the host's environment after the private roots, for those
    /// plugins, such as an auth plugin's connection and enrollment files.
    pub env: std::collections::BTreeMap<String, String>,
    /// Entries written into a fresh host's own `auth.json` (OpenCode's login file), so
    /// a provider an auth plugin serves counts as logged in. An existing file is kept.
    pub auth: serde_json::Map<String, serde_json::Value>,
    /// Logins run once, before a fresh host first starts, with OpenCode's own
    /// `auth login <provider> --method <method>`: an auth plugin's login method that needs
    /// no browser or prompt stores the provider's login in OpenCode's own format.
    pub logins: Vec<Login>,
}

/// One unattended login: an auth plugin's method for a provider.
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Login {
    pub provider: String,
    pub method: String,
    #[serde(default)]
    pub plugin: Option<String>,
}

/// A finished unattended login. Failure codes never contain the command's output.
#[derive(Clone, Debug)]
pub struct LoginOutcome {
    pub provider: String,
    pub method: String,
    pub plugin: Option<String>,
    pub signed_in: bool,
    pub reason: Option<&'static str>,
    pub exit_status: Option<i32>,
}

/// How long one unattended login may take before the launch is refused.
#[cfg(any(target_os = "linux", target_os = "macos", windows))]
const LOGIN_DEADLINE: Duration = Duration::from_secs(60);

#[derive(Clone)]
pub struct BridgeLaunch {
    /// Appended instruction text, materialized in the private launch directory.
    pub system: Option<String>,
    /// The bridge directory: OpenCode 2 drops a configured plugin that is a plain file.
    pub plugin: PathBuf,
    pub url: String,
    pub token: String,
    /// Provider configuration is supplied by the module, never inherited from the operator.
    pub providers: serde_json::Value,
    /// OpenCode 2 built-in plugin ids to remove, such as `opencode.tool.shell`, for built-ins a
    /// module tool replaces under another name.
    pub disabled_builtins: Vec<String>,
    /// Set for a runner-managed session, whose history belongs to the runner and its
    /// compaction provider: the host then writes `compaction.auto=false` so OpenCode never
    /// compacts behind the owner's back.
    pub own_compaction: bool,
}

#[derive(Debug)]
pub enum HostError {
    BootstrapUnsupported(String),
    UnsupportedPlatform,
    Io(io::Error),
    DatabaseBackup(io::Error),
    StartupTimeout,
    ChildExited,
    AuthenticationRejected,
    Health(String),
    VersionRefused(String),
    IdentityMismatch(u32),
    InvalidRecord(String),
    ShutdownTimeout(u32),
    Worker(String),
    /// A bridge launch that breaks a launch rule; refused before anything is spawned.
    InvalidLaunch(String),
    /// OpenCode 2 did not load the bridge plugin as `active`.
    BridgeInactive(String),
    /// The server that answered readiness on the announced port is not the launched one:
    /// its `/api/info` names another process, or none.
    ForeignServer {
        port: u16,
        launched: u32,
        answered: Option<u32>,
    },
    ReadinessFailed {
        cause: Box<HostError>,
        log_path: PathBuf,
    },
}

impl fmt::Display for HostError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BootstrapUnsupported(field) => write!(f, "bootstrap_unsupported: {field}"),
            Self::UnsupportedPlatform => {
                write!(f, "OpenCode host lifecycle is unsupported on this platform")
            }
            Self::Io(e) => write!(f, "OpenCode host I/O: {e}"),
            Self::DatabaseBackup(e) => write!(f, "OpenCode database backup: {e}"),
            Self::StartupTimeout => write!(f, "OpenCode startup exceeded its 30 second budget"),
            Self::ChildExited => write!(f, "OpenCode exited before admission"),
            Self::AuthenticationRejected => {
                write!(f, "OpenCode rejected the private server password")
            }
            Self::Health(e) => write!(f, "OpenCode health protocol: {e}"),
            Self::VersionRefused(v) => {
                write!(f, "OpenCode reports {v:?}, which this build doesn't start")
            }
            Self::IdentityMismatch(pid) => write!(f, "refusing to signal ambiguous process {pid}"),
            Self::InvalidRecord(e) => write!(f, "invalid OpenCode inventory: {e}"),
            Self::ShutdownTimeout(pid) => write!(f, "process {pid} remained after SIGKILL"),
            Self::Worker(e) => write!(f, "OpenCode lifecycle worker: {e}"),
            Self::InvalidLaunch(e) => write!(f, "invalid OpenCode bridge launch: {e}"),
            Self::BridgeInactive(e) => write!(f, "OpenCode bridge plugin is not active: {e}"),
            Self::ForeignServer {
                port,
                launched,
                answered: Some(answered),
            } => write!(
                f,
                "port {port} is served by process {answered}, not by the launched OpenCode (process {launched})"
            ),
            Self::ForeignServer {
                port,
                launched,
                answered: None,
            } => write!(
                f,
                "port {port} is served by a server that names no process, not by the launched OpenCode (process {launched})"
            ),
            Self::ReadinessFailed { cause, log_path } => {
                write!(f, "{cause}; startup diagnostics: {}", log_path.display())
            }
        }
    }
}
impl std::error::Error for HostError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) | Self::DatabaseBackup(error) => Some(error),
            Self::ReadinessFailed { cause, .. } => Some(cause.as_ref()),
            _ => None,
        }
    }
}
impl From<io::Error> for HostError {
    fn from(value: io::Error) -> Self {
        Self::Io(value)
    }
}

impl From<identity::IdentityError> for HostError {
    fn from(value: identity::IdentityError) -> Self {
        match value {
            identity::IdentityError::Io(e) => Self::Io(e),
            identity::IdentityError::InvalidRecord(e) => Self::InvalidRecord(e),
            identity::IdentityError::Mismatch(pid) => Self::IdentityMismatch(pid),
            identity::IdentityError::UnsupportedPlatform => Self::UnsupportedPlatform,
        }
    }
}

// The shared process-identity functions, with errors in this host's own terms.
fn current_uid() -> Result<identity::ProcessOwner, HostError> {
    Ok(identity::current_uid()?)
}
fn read_identity(pid: u32) -> Result<Option<ProcessIdentity>, HostError> {
    Ok(identity::read_identity(pid)?)
}
#[cfg(all(test, target_os = "linux"))]
fn signal_checked(recorded: &ProcessIdentity, signal: i32) -> Result<bool, HostError> {
    Ok(identity::signal_process(recorded, signal)?)
}
#[cfg(all(test, target_os = "linux"))]
fn signal_host(owned: &identity::OwnedProcess, signal: i32) -> Result<bool, HostError> {
    Ok(identity::signal_owned_process(owned, signal)?)
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostRecord {
    pub module: String,
    /// 2: carries `lane`. Schema 1 records, written before lanes existed, were always of
    /// OpenCode 1 hosts and are no longer read.
    pub schema: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lane: Option<HostLane>,
    pub launch: String,
    pub process: ProcessIdentity,
    pub owner: ProcessIdentity,
    pub executable: PathBuf,
    pub arguments: Vec<String>,
    pub port: u16,
    pub state_dir: PathBuf,
}

#[cfg(all(test, target_os = "linux"))]
struct HostHandle {
    endpoint: ServerEndpoint,
    version: String,
    process: Option<OwnedProcess>,
}

#[cfg(all(test, target_os = "linux"))]
struct OwnedProcess {
    child: identity::OwnedChild,
    /// Port 0 until the server has announced the port it bound, then written to
    /// `record_path` ([`Self::listening`]).
    record: HostRecord,
    record_path: PathBuf,
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    log: logging::StartupLog,
}

#[cfg(all(test, target_os = "linux"))]
impl HostHandle {
    pub fn endpoint(&self) -> &ServerEndpoint {
        &self.endpoint
    }
    /// The exact accepted version both the executable and the running server reported.
    pub fn version(&self) -> &str {
        &self.version
    }
    pub fn record(&self) -> Option<&HostRecord> {
        self.process.as_ref().map(|p| &p.record)
    }
    pub fn record_path(&self) -> Option<&Path> {
        self.process.as_ref().map(|p| p.record_path.as_path())
    }

    pub fn log_path(&self) -> Option<PathBuf> {
        self.process
            .as_ref()
            .map(|p| p.record.state_dir.join(STARTUP_LOG_FILE))
    }

    /// The folder this host serves its sessions from: its own project root inside the
    /// host's state directory, the same folder on every launch of that directory.
    pub fn session_directory(&self) -> Option<PathBuf> {
        let process = self.process.as_ref()?;
        Some(session_directory(&process.record.state_dir))
    }

    /// Waits for termination and removes the inventory only after the owned process is gone.
    pub async fn shutdown(&mut self) -> Result<(), HostError> {
        if let Some(process) = self.process.take() {
            tokio::task::spawn_blocking(move || process.stop())
                .await
                .map_err(|e| HostError::Worker(e.to_string()))??;
        }
        Ok(())
    }
}

#[cfg(all(test, target_os = "linux"))]
impl Drop for HostHandle {
    fn drop(&mut self) {
        if let Some(process) = self.process.take() {
            // Cancellation must not leak a host or block the async control loop for the TERM grace.
            // Failed cleanup leaves the durable record for the next owner's startup sweep.
            let _ = std::thread::Builder::new()
                .name("opencode-reaper".into())
                .spawn(move || {
                    let _ = process.stop();
                });
        }
    }
}

#[cfg(all(test, target_os = "linux"))]
impl OwnedProcess {
    /// TERM, wait, KILL, and only then reap: the server may be signalled only while it is
    /// still our unreaped child, so no signal can follow the reap.
    fn stop(mut self) -> Result<(), HostError> {
        let owned = self.child.process();
        terminate(&owned, &self.record)?;
        // The server may have ignored TERM; its own PID is all this stop signals.
        signal_host(&owned, identity::KILL)?;
        self.child.wait()?;
        remove_record(&self.record_path)
    }

    /// The port the server announced it is listening on, if it has yet.
    fn announced_port(&self) -> Option<u16> {
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        return self.log.announced_port();
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        None
    }

    /// The server announced that it listens on `port`: complete the record with it and
    /// write it, before readiness can admit the host. The record lists `--port <port>`
    /// among its arguments, although the server was started with `--port 0`: that is the
    /// form every build reads, so a build rolled back to still knows the record as its own
    /// and can resume this server's folder after it.
    fn listening(&mut self, port: u16) -> Result<(), HostError> {
        if port == 9999 {
            return Err(HostError::Health(
                "the server bound the operator's port 9999".into(),
            ));
        }
        self.record.port = port;
        self.record.arguments = serve_arguments(port);
        // Written here, not on a blocking task: a start cancelled meanwhile could otherwise
        // have the write land after the stop that removes the record.
        persist_record(&self.record_path, &self.record)
    }
}

/// Starts only a new owned server, never an attachment or the operator's port 9999.
/// Sweeps the inventory first; the version probe, spawn, readiness and the version gate share
/// one deadline.
#[cfg(all(test, target_os = "linux"))]
async fn start_direct(config: HostConfig) -> Result<HostHandle, HostError> {
    let deadline = tokio::time::Instant::now() + STARTUP_BUDGET;
    let probed = probe_version(&config, deadline).await?;
    let spawned = tokio::task::spawn_blocking(move || prepare_spawn(config, probed));
    // The blocking task returns an RAII handle: even if spawn outlives the deadline, its
    // discarded result is cleaned up rather than admitting an unobserved server.
    let handle = tokio::time::timeout_at(deadline, spawned)
        .await
        .map_err(|_| HostError::StartupTimeout)?
        .map_err(|e| HostError::Worker(e.to_string()))??;
    admit(handle, deadline).await
}

/// Starts the test rig with the bridge installed. An explicit budget lets tests
/// shorten the wait for an inactive bridge.
#[cfg(all(test, target_os = "linux"))]
async fn start_managed_within(
    config: HostConfig,
    bridge: BridgeLaunch,
    budget: Duration,
) -> Result<HostHandle, HostError> {
    let deadline = tokio::time::Instant::now() + budget;
    let probed = probe_version(&config, deadline).await?;
    validate_bridge(&bridge)?;
    let plugin = fs::canonicalize(&bridge.plugin)?;
    let accessor = config
        .vault_accessor
        .as_ref()
        .map(fs::canonicalize)
        .transpose()?;
    let spawned = tokio::task::spawn_blocking(move || {
        prepare_spawn_mode(
            config,
            probed,
            Some(bridge),
            false,
            #[cfg(test)]
            None,
        )
    });
    let handle = tokio::time::timeout_at(deadline, spawned)
        .await
        .map_err(|_| HostError::StartupTimeout)?
        .map_err(|e| HostError::Worker(e.to_string()))??;
    let mut handle = admit(handle, deadline).await?;
    if let Err(error) = handle
        .endpoint
        .bridge_active(&plugin, accessor.as_deref(), deadline)
        .await
    {
        let log_path = handle
            .log_path()
            .expect("a spawned host has a private log path");
        let cause = handle.shutdown().await.err().unwrap_or(error);
        return Err(HostError::ReadinessFailed {
            cause: Box::new(cause),
            log_path,
        });
    }
    Ok(handle)
}

/// The exact executable version.
#[derive(Clone, Debug)]
struct Probed {
    version: String,
}

/// OpenCode 2 prints `opencode v2.0.26`. A version must arrive in that measured form, so a
/// differently shaped answer, such as a bare `2.2.3`, is refused instead of being taken by
/// number alone.
pub fn parse_version_output(stdout: &str) -> Result<String, HostError> {
    let line = stdout.trim();
    match line.strip_prefix("opencode v") {
        Some(version) if runs(version) => Ok(version.to_owned()),
        _ => Err(HostError::VersionRefused(line.to_owned())),
    }
}

/// The accepted version `config.executable` reports, asked with the same `--version` probe
/// a launch runs before it spawns a server, within [`STARTUP_BUDGET`].
pub async fn executable_version(config: &HostConfig) -> Result<String, HostError> {
    probe_version(config, tokio::time::Instant::now() + STARTUP_BUDGET)
        .await
        .map(|probed| probed.version)
}

/// Runs `--version` in a throwaway HOME: even this short command must not read the
/// operator's configuration, and its answer is checked before anything is written.
async fn probe_version(
    config: &HostConfig,
    deadline: tokio::time::Instant,
) -> Result<Probed, HostError> {
    // A folder of its own per probe: two starts of one host's server (a restart racing
    // the previous start's teardown) must not share it, and a probe killed before its
    // cleanup ran must not leave a folder that refuses every later start.
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_nanos());
    let probe_root = config
        .state_dir
        .with_extension(format!("version-{}-{unique}", std::process::id()));
    fs::create_dir(&probe_root)?;
    private_dir(&probe_root)?;
    struct VersionHome(PathBuf);
    impl Drop for VersionHome {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    let _probe_home = VersionHome(probe_root.clone());
    let mut probe = tokio::process::Command::new(fs::canonicalize(&config.executable)?);
    probe
        .arg("--version")
        .current_dir(&probe_root)
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("HOME", &probe_root)
        .env("XDG_CONFIG_HOME", probe_root.join("config"))
        .env("XDG_DATA_HOME", probe_root.join("data"))
        .env("XDG_STATE_HOME", probe_root.join("state"))
        .env("XDG_CACHE_HOME", probe_root.join("cache"))
        .env("TMPDIR", &probe_root)
        .env("OPENCODE_DISABLE_AUTOUPDATE", "true")
        .stdin(Stdio::null())
        .kill_on_drop(true);
    #[cfg(windows)]
    {
        private_dir(&probe_root.join("tmp"))?;
        probe.envs(windows_private_environment(&probe_root));
    }
    let output = tokio::time::timeout_at(deadline, probe.output())
        .await
        .map_err(|_| HostError::StartupTimeout)??;
    let stdout = String::from_utf8_lossy(&output.stdout);
    if !output.status.success() {
        return Err(HostError::VersionRefused(stdout.trim().to_owned()));
    }
    let version = parse_version_output(&stdout)?;
    Ok(Probed { version })
}

/// Rules for the bridge launch, checked before anything is spawned.
fn validate_bridge(bridge: &BridgeLaunch) -> Result<(), HostError> {
    if let Some(field) = bridge
        .providers
        .get("thalamus_bootstrap_field")
        .and_then(serde_json::Value::as_str)
    {
        return Err(HostError::BootstrapUnsupported(field.into()));
    }
    // OpenCode 2 drops a plain-file plugin with only a log warning, then runs turns
    // without it; refuse here instead of relying on the later plugin-state check.
    if !fs::metadata(&bridge.plugin)?.is_dir() {
        return Err(HostError::InvalidLaunch(
            "OpenCode 2 bridge plugin must be a directory".into(),
        ));
    }
    for id in &bridge.disabled_builtins {
        let name = id.strip_prefix("opencode.tool.").unwrap_or_default();
        if name.is_empty()
            || !name
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"_-.".contains(&b))
        {
            return Err(HostError::InvalidLaunch(format!(
                "only opencode.tool.* built-ins may be disabled, not {id:?}"
            )));
        }
    }
    Ok(())
}

#[cfg(all(test, target_os = "linux"))]
async fn admit(
    mut handle: HostHandle,
    deadline: tokio::time::Instant,
) -> Result<HostHandle, HostError> {
    let admitted = tokio::time::timeout_at(deadline, wait_ready(&mut handle))
        .await
        .unwrap_or(Err(HostError::StartupTimeout));
    if let Err(error) = admitted {
        let log_path = handle
            .log_path()
            .expect("a spawned host has a private log path");
        #[cfg(test)]
        let owned = handle
            .process
            .as_ref()
            .map(|process| process.child.process());
        let cause = handle.shutdown().await.err().unwrap_or(error);
        #[cfg(test)]
        eprintln!(
            "private host readiness failed: {cause}; exit={:?}; stderr={}",
            owned.map(|owned| owned.peek_exit()),
            fs::read_to_string(&log_path).unwrap_or_default()
        );
        return Err(HostError::ReadinessFailed {
            cause: Box::new(cause),
            log_path,
        });
    }
    Ok(handle)
}

#[cfg(all(test, target_os = "linux"))]
async fn wait_ready(handle: &mut HostHandle) -> Result<(), HostError> {
    loop {
        let process = handle.process.as_mut().ok_or(HostError::ChildExited)?;
        // Observe the exit without reaping, so shutdown can still signal the server.
        if process.child.peek_exit()?.is_some() {
            return Err(HostError::ChildExited);
        }
        if process.record.port == 0 {
            let Some(port) = process.announced_port() else {
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            };
            process.listening(port)?;
            handle.endpoint.base_url = format!("http://127.0.0.1:{port}");
            continue;
        }
        let launched = process.record.process.pid;
        let port = process.record.port;
        match handle.endpoint.server_info().await {
            Ok(info) => {
                // The answer must come from the launched process itself. With the port the
                // server bound and announced, nothing else should answer there; if anything
                // does, it is named here rather than used as if it were ours.
                if info.pid != Some(launched) {
                    return Err(HostError::ForeignServer {
                        port,
                        launched,
                        answered: info.pid,
                    });
                }
                // The server must report exactly the accepted version its executable printed.
                if info.version != handle.version {
                    return Err(HostError::VersionRefused(info.version));
                }
                if handle
                    .process
                    .as_ref()
                    .unwrap()
                    .child
                    .peek_exit()?
                    .is_some()
                {
                    return Err(HostError::ChildExited);
                }
                return Ok(());
            }
            Err(HostError::Io(_)) | Err(HostError::Health(_)) => {}
            Err(error) => return Err(error),
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// What authenticated `/api/info` says about the server: OpenCode 2 reports its version
/// and its own process id.
#[derive(Deserialize)]
struct ServerInfo {
    version: String,
    #[serde(default)]
    pid: Option<u32>,
}

/// The plugin id the bridge entry declares in its `{id, setup}` default export.
pub const V2_BRIDGE_PLUGIN_ID: &str = "thalamus";

#[cfg(all(test, target_os = "linux"))]
impl ServerEndpoint {
    async fn server_info(&self) -> Result<ServerInfo, HostError> {
        tokio::time::timeout(Duration::from_secs(5), self.read_health())
            .await
            .unwrap_or_else(|_| Err(HostError::Health("health request timed out".into())))
    }

    async fn read_health(&self) -> Result<ServerInfo, HostError> {
        serde_json::from_slice(&self.get("/api/info").await?)
            .map_err(|e| HostError::Health(e.to_string()))
    }

    /// Polls `GET /api/plugin` until the one plugin loaded from `bridge_dir` is the bridge
    /// and `active`, refusing at once on any other state and at `deadline` if it never
    /// appears. The vault accessor plugin, in its own folder `accessor` inside the bridge's,
    /// is not counted. OpenCode 2 answers `/api/info` about a second before the configured
    /// plugin is listed, and a turn sent in that window runs without the bridge, so a single
    /// check that finds the plugin absent must never count as ready.
    async fn bridge_active(
        &self,
        bridge_dir: &Path,
        accessor: Option<&Path>,
        deadline: tokio::time::Instant,
    ) -> Result<(), HostError> {
        bridge_listed(&|path| self.get(path), bridge_dir, accessor, deadline).await
    }

    /// One authenticated loopback GET whose 200 body is returned; never follows redirects.
    async fn get(&self, path: &str) -> Result<Bytes, HostError> {
        let uri: hyper::Uri = format!("{}{path}", self.base_url)
            .parse()
            .map_err(|e: hyper::http::uri::InvalidUri| HostError::Health(e.to_string()))?;
        if uri.scheme_str() != Some("http") || uri.host() != Some("127.0.0.1") {
            return Err(HostError::Health(
                "health endpoint must be IPv4 loopback HTTP".into(),
            ));
        }
        let port = uri
            .port_u16()
            .ok_or_else(|| HostError::Health("missing port".into()))?;
        let stream = tokio::net::TcpStream::connect(("127.0.0.1", port)).await?;
        let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .map_err(|e| HostError::Health(e.to_string()))?;
        let connection = ConnectionTask(tokio::spawn(async move {
            let _ = connection.await;
        }));
        let auth =
            base64::engine::general_purpose::STANDARD.encode(format!("opencode:{}", self.password));
        let request = Request::builder()
            .uri(path)
            .header("Host", format!("127.0.0.1:{port}"))
            .header("Authorization", format!("Basic {auth}"))
            .body(Empty::<Bytes>::new())
            .map_err(|e| HostError::Health(e.to_string()))?;
        let response = sender
            .send_request(request)
            .await
            .map_err(|e| HostError::Health(e.to_string()))?;
        if response.status() == 401 || response.status() == 403 {
            return Err(HostError::AuthenticationRejected);
        }
        if response.status() != 200 {
            return Err(HostError::Health(format!("HTTP {}", response.status())));
        }
        let body = Limited::new(response.into_body(), 1024 * 1024)
            .collect()
            .await
            .map_err(|e| HostError::Health(e.to_string()))?
            .to_bytes();
        drop(connection);
        Ok(body)
    }
}

/// Polls `GET /api/plugin` through `get` until the one plugin loaded from `bridge_dir` is the
/// bridge and `active`, refusing at once on any other state and at `deadline` if it never
/// appears. The vault accessor plugin, in its own folder `accessor` inside the bridge's, is
/// not counted. OpenCode 2 answers `/api/info` about a second before the configured plugin
/// is listed, and a turn sent in that window runs without the bridge, so a single check that
/// finds the plugin absent must never count as ready.
async fn bridge_listed<F, Fut>(
    get: &F,
    bridge_dir: &Path,
    accessor: Option<&Path>,
    deadline: tokio::time::Instant,
) -> Result<(), HostError>
where
    F: Fn(&'static str) -> Fut,
    Fut: std::future::Future<Output = Result<Bytes, HostError>>,
{
    #[derive(Deserialize)]
    struct Listing {
        data: Vec<Plugin>,
    }
    #[derive(Deserialize)]
    struct Plugin {
        id: Option<String>,
        source: Option<Source>,
        state: State,
    }
    #[derive(Deserialize)]
    struct Source {
        path: Option<PathBuf>,
    }
    #[derive(Deserialize)]
    struct State {
        status: String,
        error: Option<String>,
    }
    loop {
        // Every earlier startup phase has already passed, so running out of time on this
        // listing means the bridge never showed up. Reporting it as a generic startup
        // timeout would depend on whether the deadline happened to land mid-request.
        let body = tokio::time::timeout_at(deadline, get("/api/plugin"))
            .await
            .unwrap_or_else(|_| {
                Err(HostError::BridgeInactive(
                    "bridge plugin did not appear before the startup deadline".into(),
                ))
            })?;
        let listing: Listing =
            serde_json::from_slice(&body).map_err(|e| HostError::Health(e.to_string()))?;
        // The listing reports the configured path for a failed plugin and the resolved
        // entry file for a loaded one; canonicalizing both compares them on one footing.
        let ours: Vec<&Plugin> = listing
            .data
            .iter()
            .filter(|plugin| {
                plugin
                    .source
                    .as_ref()
                    .and_then(|source| source.path.as_ref())
                    .and_then(|path| fs::canonicalize(path).ok())
                    .is_some_and(|path| {
                        path.starts_with(bridge_dir)
                            && !accessor.is_some_and(|accessor| path.starts_with(accessor))
                    })
            })
            .collect();
        match ours.as_slice() {
            [] => {}
            [plugin] if plugin.state.status == "active" => {
                return if plugin.id.as_deref() == Some(V2_BRIDGE_PLUGIN_ID) {
                    Ok(())
                } else {
                    Err(HostError::BridgeInactive(format!(
                        "plugin {:?} loaded from the bridge directory is not the bridge",
                        plugin.id
                    )))
                };
            }
            [plugin] => {
                return Err(HostError::BridgeInactive(format!(
                    "bridge plugin state is {:?}: {}",
                    plugin.state.status,
                    plugin.state.error.as_deref().unwrap_or("no reason given")
                )));
            }
            [_, _, ..] => {
                return Err(HostError::BridgeInactive(
                    "more than one plugin loaded from the bridge directory".into(),
                ));
            }
        }
        if tokio::time::Instant::now() + Duration::from_millis(50) >= deadline {
            return Err(HostError::BridgeInactive(
                "bridge plugin did not appear before the startup deadline".into(),
            ));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The file in a host's folder listing the logins that have succeeded there, as
/// `[provider, method]` pairs, so a login added to the configuration later still runs
/// when the host next launches. Only recorded successes are skipped.
const LOGINS_DONE: &str = "logins-done.json";

/// Run the `config.logins` that haven't succeeded in this host's folder yet, with
/// OpenCode's `auth login` under the host's private roots. The command loads only the
/// host's own plugins ([`host_plugin_entries`]: the vault accessor, when the host has one,
/// then the auth plugins), so the login method comes from the auth plugin and nothing
/// else; each login must exit 0 within [`LOGIN_DEADLINE`], and is recorded once it has.
///
/// A nonzero exit or timeout is recorded and does not stop the remaining logins.
/// An error preparing or running a command, or reading or persisting the login
/// files, can still refuse the launch.
#[cfg(any(target_os = "linux", target_os = "macos", windows))]
fn login(
    executable: &Path,
    state_dir: &Path,
    config: &HostConfig,
    version: &str,
    outcomes: &mut Vec<LoginOutcome>,
    stop: Option<&tokio::sync::watch::Receiver<()>>,
) -> Result<(), HostError> {
    check_preparation_stop(stop)?;
    // Earlier launchers wrote unredacted child output here, including on interrupted starts.
    match fs::remove_file(state_dir.join("login-output.txt")) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    if config.logins.is_empty() {
        return Ok(());
    }
    let done_file = state_dir.join(LOGINS_DONE);
    let mut done: Vec<(String, String)> = match fs::read(&done_file) {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map_err(|e| HostError::Health(format!("{LOGINS_DONE} is unreadable: {e}")))?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(error) => return Err(error.into()),
    };
    for each in &config.logins {
        if done
            .iter()
            .any(|(provider, method)| provider == &each.provider && method == &each.method)
        {
            outcomes.push(LoginOutcome {
                provider: each.provider.clone(),
                method: each.method.clone(),
                plugin: each.plugin.clone(),
                signed_in: true,
                reason: None,
                exit_status: None,
            });
        }
    }
    let pending: Vec<&Login> = config
        .logins
        .iter()
        .filter(|each| {
            !done
                .iter()
                .any(|(provider, method)| *provider == each.provider && *method == each.method)
        })
        .collect();
    if pending.is_empty() {
        return Ok(());
    }
    let plugins = host_plugin_entries(config)?;
    let login_config = state_dir.join("login-opencode.json");
    // Files these logins write are new each time: one an interrupted start left behind
    // is removed first, since they are created only if absent.
    let _ = fs::remove_file(&login_config);
    let mut file = private_file(&login_config)?;
    let mut settings = serde_json::json!({"plugin": plugins});
    disable_automations(&mut settings, version);
    serde_json::to_writer(&mut file, &settings).map_err(|e| HostError::Health(e.to_string()))?;
    file.sync_all()?;
    drop(file);
    for each in pending {
        check_preparation_stop(stop)?;
        // `--standalone`: the login runs on a private server that ends with the command.
        // Without it, OpenCode 2 runs the login through its background service, starting
        // one on a fixed port if none answers: that service outlives the login, keeps
        // the database open, and keeps serving the plugins it started with, so a plugin
        // added later can never log in.
        let mut command = std::process::Command::new(executable);
        command
            .args([
                "auth",
                "login",
                &each.provider,
                "--method",
                &each.method,
                "--standalone",
            ])
            .current_dir(state_dir)
            .env_clear()
            .env("HOME", state_dir.join("home"))
            .env("XDG_CONFIG_HOME", state_dir.join("config"))
            .env("XDG_DATA_HOME", state_dir.join("data"))
            .env("XDG_STATE_HOME", state_dir.join("state"))
            .env("XDG_CACHE_HOME", state_dir.join("cache"))
            .env("TMPDIR", state_dir.join("tmp"))
            .env("OPENCODE_CONFIG", &login_config)
            .env("OPENCODE_DISABLE_AUTOUPDATE", "true")
            .env("OPENCODE_DISABLE_MODELS_FETCH", "true")
            .stdin(Stdio::null())
            // A plugin can print credentials, including ones fetched during login. We
            // don't need command output to report the outcome, so never retain it.
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        seal_project_config(&mut command);
        #[cfg(unix)]
        command.env("PATH", "/usr/bin:/bin");
        #[cfg(windows)]
        {
            command.envs(windows_private_environment(state_dir));
            if let Some(root) = std::env::var_os("SystemRoot") {
                command
                    .env("SystemRoot", &root)
                    .env("PATH", Path::new(&root).join("System32"));
            }
        }
        plugin_environment(&mut command, config, version);
        let mut child = command.spawn()?;
        let started = std::time::Instant::now();
        let status = loop {
            if let Some(status) = child.try_wait()? {
                break Some(status);
            }
            let cancelled = check_preparation_stop(stop);
            if cancelled.is_err() || started.elapsed() > LOGIN_DEADLINE {
                let _ = child.kill();
                let _ = child.wait();
                cancelled?;
                break None;
            }
            std::thread::sleep(Duration::from_millis(50));
        };
        let outcome = LoginOutcome {
            provider: each.provider.clone(),
            method: each.method.clone(),
            plugin: each.plugin.clone(),
            signed_in: status.is_some_and(|status| status.success()),
            reason: match status {
                Some(status) if status.success() => None,
                Some(_) => Some("login_exited"),
                None => Some("login_timed_out"),
            },
            exit_status: status.and_then(|status| status.code()),
        };
        let reason = outcome.reason;
        let exit_status = outcome.exit_status;
        outcomes.push(outcome);
        if let Some(reason) = reason {
            tracing::warn!(target: "opencode-host", plugin = ?each.plugin,
                provider = %each.provider, method = %each.method, reason, ?exit_status,
                "auth plugin failed to sign in on the OpenCode 2 server");
            continue;
        }
        done.push((each.provider.clone(), each.method.clone()));
        let staged = state_dir.join(format!("{LOGINS_DONE}.new"));
        let _ = fs::remove_file(&staged);
        let mut file = private_file(&staged)?;
        serde_json::to_writer(&mut file, &done).map_err(|e| HostError::Health(e.to_string()))?;
        file.sync_all()?;
        drop(file);
        fs::rename(&staged, &done_file)?;
    }
    fs::remove_file(&login_config)?;
    Ok(())
}

/// Successful logins from an earlier start, without running a login command. An adopted
/// server already used these credentials; unsuccessful attempts are deliberately not cached.
pub fn recorded_login_outcomes(state_dir: &Path) -> Vec<LoginOutcome> {
    let done: Vec<(String, String)> = fs::read(state_dir.join(LOGINS_DONE))
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap_or_default();
    // The done record names each login by its provider and method only, so the plugin
    // that signed in isn't known here; every login it lists succeeded.
    done.into_iter()
        .map(|(provider, method)| LoginOutcome {
            provider,
            method,
            plugin: None,
            signed_in: true,
            reason: None,
            exit_status: None,
        })
        .collect()
}

/// The `plugin` entries for the host's own plugins, in the order OpenCode loads them: the
/// vault accessor first, when the host has one, then `config.plugins`.
#[cfg(any(test, target_os = "linux", target_os = "macos", windows))]
fn host_plugin_entries(config: &HostConfig) -> Result<Vec<serde_json::Value>, HostError> {
    config
        .vault_accessor
        .iter()
        .chain(&config.plugins)
        .map(|plugin| Ok(serde_json::json!(file_uri(&fs::canonicalize(plugin)?)?)))
        .collect()
}

#[cfg(all(test, target_os = "linux"))]
struct ConnectionTask(tokio::task::JoinHandle<()>);
#[cfg(all(test, target_os = "linux"))]
impl Drop for ConnectionTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[cfg(any(test, target_os = "linux", target_os = "macos", windows))]
fn random_token() -> String {
    let mut bytes = [0u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut bytes);
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(all(test, target_os = "linux"))]
type InitialIdentityReader =
    Box<dyn FnOnce(u32) -> Result<Option<ProcessIdentity>, HostError> + Send>;

#[cfg(all(test, target_os = "linux"))]
fn prepare_spawn(config: HostConfig, probed: Probed) -> Result<HostHandle, HostError> {
    prepare_spawn_inner(
        config,
        probed,
        None,
        #[cfg(test)]
        None,
    )
}

/// The `file://` URI OpenCode's `plugin` setting takes, percent-encoding all but a safe set.
pub fn file_uri(path: &Path) -> Result<String, HostError> {
    #[cfg(windows)]
    return windows_file_uri(path);
    #[cfg(not(windows))]
    Ok(format!("file://{}", encode_path(path)?))
}

fn encode_path(path: &Path) -> Result<String, HostError> {
    let path = path
        .to_str()
        .ok_or_else(|| HostError::Health("plugin path is not UTF-8".into()))?;
    Ok(path
        .bytes()
        .map(|b| {
            if b.is_ascii_alphanumeric() || b"/-_.~".contains(&b) {
                (b as char).to_string()
            } else {
                format!("%{b:02X}")
            }
        })
        .collect())
}

#[cfg(windows)]
fn windows_file_uri(path: &Path) -> Result<String, HostError> {
    use std::path::{Component, Prefix};

    let mut parts = path.components();
    let (authority, root) = match parts.next() {
        Some(Component::Prefix(prefix)) => match prefix.kind() {
            Prefix::Disk(drive) | Prefix::VerbatimDisk(drive) => {
                (String::new(), format!("{}:", char::from(drive)))
            }
            Prefix::UNC(server, share) | Prefix::VerbatimUNC(server, share) => (
                encode_path(Path::new(server))?,
                encode_path(Path::new(share))?,
            ),
            _ => {
                return Err(HostError::InvalidLaunch(
                    "invalid plugin path prefix".into(),
                ))
            }
        },
        _ => {
            return Err(HostError::InvalidLaunch(
                "plugin path has no drive or share".into(),
            ))
        }
    };
    if !path.is_absolute() {
        return Err(HostError::InvalidLaunch(
            "plugin path is not absolute".into(),
        ));
    }
    // A canonical Windows path may have a verbatim prefix, which does not belong in a file URI.
    let mut uri = format!("file://{authority}/{root}");
    for part in parts.filter(|part| *part != Component::RootDir) {
        uri.push('/');
        uri.push_str(&encode_path(Path::new(part.as_os_str()))?);
    }
    Ok(uri)
}

/// Whether `version` can store attachments as blobs and caps Claude's window in OpenCode
/// itself.
#[cfg(any(test, target_os = "linux", target_os = "macos", windows))]
fn pins_inline_media(version: &str) -> bool {
    since(version, (2, 6, 0))
}

#[cfg(any(test, target_os = "linux", target_os = "macos", windows))]
fn disable_automations(settings: &mut serde_json::Value, version: &str) {
    settings["experimental"] = serde_json::json!({"automations": false});
    // OpenCode 2.4 and later default automations on and ignore the old switch. Earlier
    // versions do not recognize the top-level key.
    if since(version, (2, 4, 0)) {
        settings["automations"] = serde_json::json!(false);
    }
}

/// The private configuration file for one launch. It takes the legacy keys (`plugin`,
/// `provider`, `model`, `enabled_providers`), which OpenCode 2 migrates, and `compaction`
/// and `plugins`, its switches for host compaction and built-ins.
#[cfg(any(test, target_os = "linux", target_os = "macos", windows))]
fn launch_settings(
    bridge: Option<&BridgeLaunch>,
    version: &str,
) -> Result<serde_json::Value, HostError> {
    let mut settings = serde_json::json!({
        "$schema": "https://opencode.ai/config.json",
        "enabled_providers": [],
    });
    disable_automations(&mut settings, version);
    // Keep assistant parts in their message row so the stream producer can read it.
    // OpenCode 2.4 defaults to separate rows. A message it already split stays split,
    // and the producer still refuses that message by name rather than stream half of it.
    if since(version, (2, 3, 0)) {
        settings["experimental"]["part_rows"] = serde_json::json!(false);
    }
    if pins_inline_media(version) {
        // Inline attachment rows can be replayed after rollback and do not depend on
        // a blob directory. The Claude window comes from the model catalog: reducing
        // it in OpenCode also lowers max_tokens before the context hook runs.
        settings["experimental"]["media_blob"] = serde_json::json!(false);
        settings["plugins"] = serde_json::json!(["-opencode.provider.claude-context-caps"]);
    }
    let Some(launch) = bridge else {
        return Ok(settings);
    };
    let plugin = fs::canonicalize(&launch.plugin)?;
    if !fs::metadata(&plugin)?.is_dir() {
        return Err(HostError::InvalidLaunch(
            "OpenCode 2 bridge plugin must be a directory".into(),
        ));
    }
    if !launch.providers.is_object() {
        return Err(HostError::Health(
            "provider configuration must be an object".into(),
        ));
    }
    for key in [
        "provider",
        "model",
        "enabled_providers",
        "default_agent",
        "permission",
        "tools",
        "tool_output",
    ] {
        if let Some(value) = launch.providers.get(key) {
            settings[key] = value.clone();
        }
    }
    // Leave the privately distributed 2.0.26 release on its existing configuration.
    // Later releases inherit the limits so admission does not restore the default cut.
    if version != "2.0.26" {
        // Thalamus counts up to 64 KiB of tool text without separators. OpenCode can
        // add one newline per counted byte when measuring separate text parts;
        // file parts do not count. Its line threshold accepts safe integers.
        settings["tool_output"] = serde_json::json!({
            "max_bytes": 2 * 65_536,
            "max_lines": 9_007_199_254_740_991_u64,
        });
    }
    settings["plugin"] = serde_json::json!([file_uri(&plugin)?]);
    if launch.own_compaction {
        settings["compaction"] = serde_json::json!({"auto": false});
    }
    if !launch.disabled_builtins.is_empty() {
        if settings.get("plugins").is_none() {
            settings["plugins"] = serde_json::json!([]);
        }
        settings["plugins"]
            .as_array_mut()
            .expect("plugin removals are a list")
            .extend(
                launch
                    .disabled_builtins
                    .iter()
                    .map(|id| serde_json::json!(format!("-{id}"))),
            );
    }
    Ok(settings)
}

/// A host's private tree, prepared for a launch: its state folder with its private HOME and
/// XDG roots, its configuration and auth files, and the session folder it serves from.
#[cfg(any(target_os = "linux", target_os = "macos", windows))]
struct Tree {
    state_dir: PathBuf,
    executable: PathBuf,
    inventory_dir: PathBuf,
    session_folder: PathBuf,
    config_path: PathBuf,
}

#[cfg(any(target_os = "linux", target_os = "macos", windows))]
fn prepare_tree(
    config: &HostConfig,
    bridge: Option<&BridgeLaunch>,
    resume: bool,
    version: &str,
) -> Result<Tree, HostError> {
    private_dir(&config.inventory_dir)?;
    sweep_sync(&config.inventory_dir)?;
    if resume {
        let metadata = fs::symlink_metadata(&config.state_dir)?;
        if !metadata.is_dir() || metadata.file_type().is_symlink() {
            return Err(HostError::InvalidRecord(
                "resume directory is not real".into(),
            ));
        }
        let state_dir = fs::canonicalize(&config.state_dir)?;
        // After the sweep, refuse reuse if a record names this tree or an
        // inventory record cannot be read. Two hosts must never share one DB.
        for entry in fs::read_dir(&config.inventory_dir)? {
            let path = entry?.path();
            if path.extension().is_some_and(|ext| ext == "json") {
                let record: HostRecord = serde_json::from_slice(&fs::read(&path)?)
                    .map_err(|e| HostError::InvalidRecord(e.to_string()))?;
                if record.state_dir == state_dir {
                    return Err(HostError::InvalidRecord(
                        "resume host still inventoried".into(),
                    ));
                }
            }
        }
        private_dir(&config.state_dir)?;
        // The previous server's log is kept as `server.log.previous`, replacing an older
        // one: when a server exits on its own, its last output is what says why, and
        // the relaunch would otherwise erase it.
        match fs::rename(
            config.state_dir.join(STARTUP_LOG_FILE),
            config.state_dir.join(PREVIOUS_LOG_FILE),
        ) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        for name in ["opencode.json", "bootstrap-system.md", "tui.json"] {
            match fs::remove_file(config.state_dir.join(name)) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
    } else {
        // Fresh launches must never discover an unrelated native session tree.
        fs::create_dir(&config.state_dir)?;
    }
    private_dir(&config.state_dir)?;
    let state_dir = fs::canonicalize(&config.state_dir)?;
    let executable = fs::canonicalize(&config.executable)?;
    let inventory_dir = fs::canonicalize(&config.inventory_dir)?;
    for name in ["home", "config", "data", "state", "cache"] {
        private_dir(&state_dir.join(name))?;
    }
    // Every session is served from this folder, never from the caller's project; it is
    // also the host's working directory.
    let session_folder = session_dir::prepare(&state_dir)?;
    private_dir(&state_dir.join("tmp"))?;
    let config_path = state_dir.join("opencode.json");
    let mut file = private_file(&config_path)?;
    let mut settings = server_settings(config, bridge, version)?;
    if !config.auth.is_empty() {
        let path = state_dir.join("data/opencode/auth.json");
        if !path.exists() {
            private_dir(path.parent().expect("auth file has a folder"))?;
            let mut file = private_file(&path)?;
            serde_json::to_writer(&mut file, &config.auth)
                .map_err(|e| HostError::Health(e.to_string()))?;
            file.sync_all()?;
        }
    }
    if let Some(system) = bridge.and_then(|b| b.system.as_ref()) {
        let path = state_dir.join("bootstrap-system.md");
        let mut file = private_file(&path)?;
        file.write_all(system.as_bytes())?;
        file.sync_all()?;
        settings["instructions"] = serde_json::json!([path]);
    }
    serde_json::to_writer(&mut file, &settings).map_err(|e| HostError::Health(e.to_string()))?;
    file.sync_all()?;
    Ok(Tree {
        state_dir,
        executable,
        inventory_dir,
        session_folder,
        config_path,
    })
}

/// Names reserved by the OpenCode launcher, including inherited settings it clears.
pub const LAUNCH_ENV: LaunchEnv = LaunchEnv {
    cleared_prefixes: &["OPENCODE_", "SUBC_", "THALAMUS_"],
    cleared: &[
        "OPENAI_API_KEY",
        "ANTHROPIC_API_KEY",
        "GIT_DIR",
        "GIT_WORK_TREE",
        "GIT_COMMON_DIR",
    ],
    set: &[
        "PATH",
        "HOME",
        "XDG_CONFIG_HOME",
        "XDG_DATA_HOME",
        "XDG_STATE_HOME",
        "XDG_CACHE_HOME",
        "TMPDIR",
        "SHELL",
        #[cfg(windows)]
        "USERPROFILE",
        #[cfg(windows)]
        "APPDATA",
        #[cfg(windows)]
        "LOCALAPPDATA",
        #[cfg(windows)]
        "TMP",
        #[cfg(windows)]
        "TEMP",
        "CORTEXKIT_VAULT_HOST",
    ],
};

pub struct LaunchEnv {
    cleared_prefixes: &'static [&'static str],
    cleared: &'static [&'static str],
    set: &'static [&'static str],
}

impl LaunchEnv {
    fn clears(&self, name: &str) -> bool {
        self.cleared.contains(&name)
            || self
                .cleared_prefixes
                .iter()
                .any(|prefix| name.starts_with(prefix))
    }

    pub fn owns(&self, name: &str) -> bool {
        #[cfg(windows)]
        let upper = name.to_ascii_uppercase();
        #[cfg(windows)]
        let name = upper.as_str();
        self.clears(name) || self.set.contains(&name)
    }
}

/// The server's environment on `command`, apart from its password and its plugin's link,
/// which whoever starts it sets.
#[cfg(any(target_os = "linux", target_os = "macos", windows))]
fn host_environment(command: &mut Command, tree: &Tree, config: &HostConfig) {
    // SUBC_* identifies the daemon-supervised harness module, not its OpenCode child.
    // Remove that identity so the private server has no daemon credentials.
    // Inherited OpenCode settings and provider keys must not affect this private server.
    // Replacing HOME/XDG keeps user plugins, configuration and sessions out of its state.
    // A server whose plugins reach the vault through the module's vault relay (their
    // variables carry its hosted marker) takes no vault connection from here either.
    let relayed = config.env.contains_key("CORTEXKIT_VAULT_HOST");
    for (key, _) in std::env::vars_os() {
        let name = key.to_string_lossy();
        #[cfg(windows)]
        let name = name.to_ascii_uppercase();
        if LAUNCH_ENV.clears(&name) || (relayed && name == "CLAUSTRUM_SUBC_CONNECTION") {
            command.env_remove(key);
        }
    }
    command
        .env("HOME", tree.state_dir.join("home"))
        .env("XDG_CONFIG_HOME", tree.state_dir.join("config"))
        .env("XDG_DATA_HOME", tree.state_dir.join("data"))
        .env("XDG_STATE_HOME", tree.state_dir.join("state"))
        .env("XDG_CACHE_HOME", tree.state_dir.join("cache"))
        .env("OPENCODE_CONFIG", &tree.config_path)
        .env("OPENCODE_DISABLE_AUTOUPDATE", "true")
        // Bun then also trusts the computer's own certificate list, which a company network
        // or an antivirus program that opens encrypted connections needs.
        .env("NODE_USE_SYSTEM_CA", "1");
    seal_project_config(command);
    // OpenCode 2 roots its temp directory at TMPDIR/opencode, shared machine-wide
    // without a private TMPDIR; it fetches a model catalogue unless told not to; and its
    // shell tool runs the inherited SHELL. Each is pinned so the launch depends only on
    // this config.
    command
        .env("TMPDIR", tree.state_dir.join("tmp"))
        .env("OPENCODE_DISABLE_MODELS_FETCH", "true");
    #[cfg(unix)]
    command.env("SHELL", "/bin/sh");
    #[cfg(windows)]
    command
        .envs(windows_private_environment(&tree.state_dir))
        .env_remove("SHELL");
}

#[cfg(windows)]
fn windows_private_environment(state: &Path) -> [(&'static str, PathBuf); 5] {
    [
        ("USERPROFILE", state.join("home")),
        ("APPDATA", state.join("config")),
        ("LOCALAPPDATA", state.join("data")),
        ("TEMP", state.join("tmp")),
        ("TMP", state.join("tmp")),
    ]
}

#[cfg(any(target_os = "linux", target_os = "macos", windows))]
fn seal_project_config(command: &mut std::process::Command) {
    // Pin both names recognized by OpenCode 2.4.2. Project settings, Claude
    // instructions, and external skills have separate discovery switches.
    command
        .env("OPENCODE_DISABLE_PROJECT_CONFIG", "true")
        .env("OPENCODE_CONFIG_PROJECT_DISABLE", "true")
        .env("OPENCODE_DISABLE_CLAUDE_CODE_PROMPT", "1")
        .env("OPENCODE_DISABLE_EXTERNAL_SKILLS", "true");
}

#[cfg(any(target_os = "linux", target_os = "macos", windows))]
fn plugin_environment(command: &mut std::process::Command, config: &HostConfig, version: &str) {
    for (name, value) in &config.env {
        match name.as_str() {
            "OPENCODE_DISABLE_PROJECT_CONFIG"
            | "OPENCODE_CONFIG_PROJECT_DISABLE"
            | "OPENCODE_DISABLE_CLAUDE_CODE_PROMPT"
            | "OPENCODE_DISABLE_EXTERNAL_SKILLS" => {}
            // Environment flags win over the config. OpenCode keeps the last value for
            // a named flag and prefers that value to aliases and the `all` wildcard.
            "OPENCODE_FLAGS" => {
                let pinned = if pins_inline_media(version) {
                    "-automations,-media_blob"
                } else {
                    "-automations"
                };
                command.env(name, format!("{value},{pinned}"));
            }
            _ => {
                command.env(name, value);
            }
        }
    }
}

/// The variable the server reads its password from.
pub const PASSWORD_VARIABLE: &str = "OPENCODE_PASSWORD";
/// The user name of the server's Basic authorization.
pub const SERVER_USERNAME: &str = "opencode";
/// The variables the bridge plugin reads the module's address and its token's pipe from.
pub const BRIDGE_URL_VARIABLE: &str = "THALAMUS_BRIDGE_URL";
pub const BRIDGE_TOKEN_FD_VARIABLE: &str = "THALAMUS_BRIDGE_TOKEN_FD";
/// The server's event stream, which its holder follows.
pub const EVENTS_PATH: &str = "/api/event";

/// An OpenCode 2 server prepared for a holder to start, with nothing started: its tree is
/// ready, its logins have run, and everything the holder needs is here, apart from the
/// server's password and its plugin's link, which the holder makes and sets itself so the
/// module never holds them.
#[derive(Debug)]
pub struct HeldLaunch {
    pub executable: PathBuf,
    pub arguments: Vec<String>,
    /// The server's whole environment: the holder starts it from this alone.
    pub env: std::collections::BTreeMap<String, String>,
    pub cwd: PathBuf,
    /// The exact accepted version the executable printed.
    pub version: String,
    /// The bridge plugin's folder, as loaded: the readiness check finds the bridge by it.
    pub plugin_dir: PathBuf,
    /// The vault accessor plugin's folder, as loaded, when the server has one: the
    /// readiness check doesn't count it as a second plugin in the bridge's folder.
    pub accessor_dir: Option<PathBuf>,
    /// The server's inventory record, which the holder completes and writes once the
    /// server announced its port ([`HostRecord`], with `process`, `owner` and `port` left
    /// for the holder and `{port}` in `arguments`).
    pub inventory_path: PathBuf,
    pub inventory_record: serde_json::Value,
    /// Completed logins from this preparation, including failures that must not be cached.
    pub login_outcomes: Vec<LoginOutcome>,
}

/// The server arguments every build's inventory record lists, for `port`.
pub fn served_arguments(port: u16) -> Vec<String> {
    serve_arguments(port)
}

/// Prepare a server for its holder to start ([`HeldLaunch`]): the version probe, the private
/// tree (resumed when `resume`), the logins and the environment, under the start budget.
/// `before_database` can preserve the previous server's files after the isolated version
/// probe but before setup or a login can access the server's data directory.
pub async fn prepare_held(
    config: HostConfig,
    bridge: BridgeLaunch,
    resume: bool,
    before_database: impl FnOnce(&str) -> io::Result<()> + Send + 'static,
) -> Result<HeldLaunch, HostError> {
    prepare_held_until_stopped(config, bridge, resume, before_database, None).await
}

fn preparation_stopped() -> HostError {
    io::Error::new(
        io::ErrorKind::Interrupted,
        "OpenCode server preparation was stopped",
    )
    .into()
}

fn check_preparation_stop(
    stop: Option<&tokio::sync::watch::Receiver<()>>,
) -> Result<(), HostError> {
    if stop.is_some_and(|stop| stop.has_changed().is_err()) {
        return Err(preparation_stopped());
    }
    Ok(())
}

/// Prepare a held server, cancelling private preparation when the stop sender closes.
/// Wait for blocking preparation to return so it cannot outlive cleanup of its tree.
pub async fn prepare_held_until_stopped(
    config: HostConfig,
    bridge: BridgeLaunch,
    resume: bool,
    before_database: impl FnOnce(&str) -> io::Result<()> + Send + 'static,
    mut stop: Option<tokio::sync::watch::Receiver<()>>,
) -> Result<HeldLaunch, HostError> {
    let deadline = tokio::time::Instant::now() + STARTUP_BUDGET;
    let probe = probe_version(&config, deadline);
    let probed = match stop.as_mut() {
        Some(stop) => tokio::select! {
            biased;
            _ = stop.changed() => return Err(preparation_stopped()),
            probed = probe => probed?,
        },
        None => probe.await?,
    };
    validate_bridge(&bridge)?;
    let plugin_dir = fs::canonicalize(&bridge.plugin)?;
    let accessor_dir = config
        .vault_accessor
        .as_ref()
        .map(fs::canonicalize)
        .transpose()?;
    #[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
    {
        let _ = (
            config,
            probed.version,
            bridge,
            resume,
            plugin_dir,
            accessor_dir,
            before_database,
        );
        Err(HostError::UnsupportedPlatform)
    }
    #[cfg(any(target_os = "linux", target_os = "macos", windows))]
    tokio::task::spawn_blocking(move || {
        check_preparation_stop(stop.as_ref())?;
        before_database(&probed.version).map_err(HostError::DatabaseBackup)?;
        prepare_held_sync(
            config,
            probed,
            bridge,
            resume,
            plugin_dir,
            accessor_dir,
            stop.as_ref(),
        )
    })
    .await
    .map_err(|e| HostError::Worker(e.to_string()))?
}

#[cfg(any(target_os = "linux", target_os = "macos", windows))]
fn prepare_held_sync(
    config: HostConfig,
    probed: Probed,
    bridge: BridgeLaunch,
    resume: bool,
    plugin_dir: PathBuf,
    accessor_dir: Option<PathBuf>,
    stop: Option<&tokio::sync::watch::Receiver<()>>,
) -> Result<HeldLaunch, HostError> {
    check_preparation_stop(stop)?;
    let tree = prepare_tree(&config, Some(&bridge), resume, &probed.version)?;
    let mut command = Command::new(&tree.executable);
    host_environment(&mut command, &tree, &config);
    command
        .env(
            "THALAMUS_BRIDGE_STATE_DIRECTORY",
            tree.state_dir.join("state/thalamus/shim"),
        )
        .env("THALAMUS_OPENCODE_VERSION", &probed.version);
    plugin_environment(&mut command, &config, &probed.version);
    let mut login_outcomes = Vec::new();
    login(
        &tree.executable,
        &tree.state_dir,
        &config,
        &probed.version,
        &mut login_outcomes,
        stop,
    )?;
    check_preparation_stop(stop)?;
    // The whole environment the server would inherit, as a launch from here gives it.
    #[cfg(windows)]
    let inherited = identity::windows_launch_environment(&command, false)?.into_iter();
    #[cfg(not(windows))]
    let inherited = std::env::vars_os();
    let mut env: std::collections::BTreeMap<String, String> = inherited
        .filter_map(|(key, value)| Some((key.into_string().ok()?, value.into_string().ok()?)))
        .collect();
    #[cfg(not(windows))]
    for (key, value) in command.get_envs() {
        let Some(key) = key.to_str() else { continue };
        match value.and_then(|value| value.to_str()) {
            Some(value) => {
                env.insert(key.to_owned(), value.to_owned());
            }
            None => {
                env.remove(key);
            }
        }
    }
    for key in [
        PASSWORD_VARIABLE,
        BRIDGE_URL_VARIABLE,
        BRIDGE_TOKEN_FD_VARIABLE,
    ] {
        env.remove(key);
    }
    let launch = random_token();
    let template: Vec<String> = serve_arguments(0)
        .into_iter()
        .map(|argument| {
            if argument == "0" {
                "{port}".to_owned()
            } else {
                argument
            }
        })
        .collect();
    let inventory_record = serde_json::json!({
        "module": MODULE,
        "schema": RECORD_SCHEMA,
        "lane": HostLane::V2,
        "launch": launch,
        "process": null,
        "owner": null,
        "executable": tree.executable,
        "arguments": template,
        "port": 0,
        "state_dir": tree.state_dir,
    });
    Ok(HeldLaunch {
        executable: tree.executable.clone(),
        arguments: serve_arguments(0),
        env,
        cwd: tree.session_folder.clone(),
        version: probed.version,
        plugin_dir,
        accessor_dir,
        inventory_path: tree
            .inventory_dir
            .join(format!("{RECORD_PREFIX}{launch}.json")),
        inventory_record,
        login_outcomes,
    })
}

/// Whether the server reached through `get` (an authenticated GET answering a 200 body) is
/// ready for sessions: it answers `/api/info` as process `launched` at exactly `version`,
/// and its bridge plugin, loaded from `bridge_dir`, is active, the vault accessor in
/// `accessor` not counted. Waits until `deadline`.
pub async fn held_ready<F, Fut>(
    get: F,
    launched: u32,
    version: &str,
    bridge_dir: &Path,
    accessor: Option<&Path>,
    deadline: tokio::time::Instant,
) -> Result<(), HostError>
where
    F: Fn(&'static str) -> Fut,
    Fut: std::future::Future<Output = Result<Bytes, HostError>>,
{
    loop {
        let answer = tokio::time::timeout_at(deadline, get("/api/info"))
            .await
            .map_err(|_| HostError::StartupTimeout)?;
        match answer.and_then(|body| {
            serde_json::from_slice::<ServerInfo>(&body)
                .map_err(|e| HostError::Health(e.to_string()))
        }) {
            Ok(info) => {
                if info.pid != Some(launched) {
                    return Err(HostError::ForeignServer {
                        port: 0,
                        launched,
                        answered: info.pid,
                    });
                }
                if info.version != version {
                    return Err(HostError::VersionRefused(info.version));
                }
                break;
            }
            Err(HostError::Io(_)) | Err(HostError::Health(_)) => {}
            Err(error) => return Err(error),
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(HostError::StartupTimeout);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    bridge_listed(&get, bridge_dir, accessor, deadline).await
}

/// The server's configuration file, without its instructions: [`launch_settings`], with the
/// host's own plugins ([`host_plugin_entries`]) loaded before the bridge.
#[cfg(any(test, target_os = "linux", target_os = "macos", windows))]
fn server_settings(
    config: &HostConfig,
    bridge: Option<&BridgeLaunch>,
    version: &str,
) -> Result<serde_json::Value, HostError> {
    let mut settings = launch_settings(bridge, version)?;
    if let Some(list) = settings["plugin"].as_array_mut() {
        // OpenCode runs each hook in plugin order. The bridge freezes the system text
        // a model step sends, so it must run after every plugin that adds to it (an
        // auth plugin's system prompt, say), or the step it composed is not the one sent.
        // The vault accessor goes first: it registers no hook, so the hooks' order
        // stays the same.
        list.splice(0..0, host_plugin_entries(config)?);
    }
    Ok(settings)
}

/// The longest bridge token the pipe accepts. POSIX guarantees a pipe buffers at least
/// PIPE_BUF (512) bytes, so a token this short is written in full before the child exists.
#[cfg(all(test, target_os = "linux"))]
const MAX_BRIDGE_TOKEN: usize = 512;

/// Hands the bridge token to OpenCode through an inherited pipe instead of its environment.
/// OpenCode's shell tool inherits the server's environment, so a token there is readable by
/// any command the model runs. The pipe holds the token until the bridge plugin reads it
/// once at load and closes the descriptor; the write end is already closed, so a later reader
/// finds the pipe drained. Returns a close-on-exec read end numbered 3 or above, which only
/// the OpenCode child is allowed to inherit.
#[cfg(all(test, target_os = "linux"))]
fn token_pipe(token: &str) -> Result<std::os::fd::OwnedFd, HostError> {
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
    if token.is_empty() || token.len() > MAX_BRIDGE_TOKEN {
        return Err(HostError::InvalidLaunch(
            "bridge token must be 1 to 512 bytes".into(),
        ));
    }
    let (reader, mut writer) = io::pipe()?;
    // Non-blocking, so an undersized pipe fails the launch instead of hanging it.
    let flags = unsafe { libc::fcntl(writer.as_raw_fd(), libc::F_GETFL) };
    if flags < 0
        || unsafe { libc::fcntl(writer.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0
    {
        return Err(io::Error::last_os_error().into());
    }
    writer.write_all(token.as_bytes())?;
    drop(writer);
    // Descriptors 0-2 are replaced by the child's stdio before exec, so the inherited number
    // must be above them even if this process started with one of them closed.
    let fd = unsafe { libc::fcntl(reader.as_raw_fd(), libc::F_DUPFD_CLOEXEC, 3) };
    if fd < 0 {
        return Err(io::Error::last_os_error().into());
    }
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

#[cfg(all(test, target_os = "linux"))]
fn prepare_spawn_inner(
    config: HostConfig,
    probed: Probed,
    bridge: Option<BridgeLaunch>,
    #[cfg(test)] initial_reader: Option<InitialIdentityReader>,
) -> Result<HostHandle, HostError> {
    prepare_spawn_mode(
        config,
        probed,
        bridge,
        false,
        #[cfg(test)]
        initial_reader,
    )
}

#[cfg(all(test, target_os = "linux"))]
fn prepare_spawn_mode(
    config: HostConfig,
    probed: Probed,
    bridge: Option<BridgeLaunch>,
    resume: bool,
    #[cfg(test)] initial_reader: Option<InitialIdentityReader>,
) -> Result<HostHandle, HostError> {
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = (config, probed.version, bridge, resume);
        #[cfg(test)]
        let _ = initial_reader;
        Err(HostError::UnsupportedPlatform)
    }
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        use std::os::fd::AsRawFd;
        use std::os::unix::process::CommandExt;
        let Probed { version } = probed;
        let owner = read_identity(std::process::id())?.ok_or(HostError::ChildExited)?;
        let tree = prepare_tree(&config, bridge.as_ref(), resume, &version)?;
        let state_dir = tree.state_dir.clone();
        let executable = tree.executable.clone();
        let inventory_dir = tree.inventory_dir.clone();
        let session_folder = tree.session_folder.clone();
        let token_fd = bridge
            .as_ref()
            .map(|launch| token_pipe(&launch.token))
            .transpose()?;
        // The server binds a port of its own choosing and announces it once it listens
        // ([`OwnedProcess::listening`]). A port chosen here and released for the server to
        // bind could be taken by any other process in between: the server then fails to
        // start, or readiness reaches the other process's server.
        let arguments = serve_arguments(0);
        let password = random_token();
        let launch = random_token();
        let log_path = state_dir.join(STARTUP_LOG_FILE);
        let (log, stdout, stderr) = logging::StartupLog::open(
            &log_path,
            &password,
            bridge.as_ref().map(|b| b.token.as_str()),
        )?;
        let mut command = Command::new(&executable);
        command
            .args(&arguments)
            .current_dir(&session_folder)
            .stdin(Stdio::null())
            .stdout(stdout)
            .stderr(stderr);
        host_environment(&mut command, &tree, &config);
        command.env(PASSWORD_VARIABLE, &password);
        if let (Some(launch), Some(token_fd)) = (&bridge, &token_fd) {
            let raw = token_fd.as_raw_fd();
            command
                .env("THALAMUS_BRIDGE_URL", &launch.url)
                .env("THALAMUS_BRIDGE_TOKEN_FD", raw.to_string())
                .env(
                    "THALAMUS_BRIDGE_STATE_DIRECTORY",
                    state_dir.join("state/thalamus/shim"),
                )
                .env("THALAMUS_OPENCODE_VERSION", &version);
            // The descriptor stays close-on-exec in this process, so no other child spawned
            // concurrently can inherit it; only this child clears the flag, after fork.
            unsafe {
                command.pre_exec(move || {
                    if libc::fcntl(raw, libc::F_SETFD, 0) == -1 {
                        return Err(io::Error::last_os_error());
                    }
                    Ok(())
                });
            }
        }
        plugin_environment(&mut command, &config, &version);
        // Logins run before the host serves, under its own private roots and its plugins'
        // variables, so they land in the database it serves from: on a first start, and on
        // a resume for any login added since that hasn't run in this folder yet.
        login(
            &executable,
            &state_dir,
            &config,
            &version,
            &mut Vec::new(),
            None,
        )?;
        let inherited_fds: Vec<_> = token_fd.iter().map(AsRawFd::as_raw_fd).collect();
        let spawned = identity::OwnedChild::spawn_watched_with(
            &mut command,
            &inherited_fds,
            identity::HostEnvironment::Inherit,
        );
        // Only the child keeps the token pipe; this process never reads it back.
        drop(token_fd);
        let mut child = spawned?;
        #[cfg(test)]
        let initial_identity = match initial_reader {
            Some(reader) => reader(child.id()),
            None => read_identity(child.id()),
        };
        #[cfg(not(test))]
        let initial_identity = read_identity(child.id());
        let process = match initial_identity {
            Ok(Some(identity)) => identity,
            Ok(None) => {
                reap_uninventoried_child(&mut child)?;
                return Err(HostError::ReadinessFailed {
                    cause: Box::new(HostError::ChildExited),
                    log_path,
                });
            }
            Err(error) => {
                reap_uninventoried_child(&mut child)?;
                return Err(HostError::ReadinessFailed {
                    cause: Box::new(error),
                    log_path,
                });
            }
        };
        let record = HostRecord {
            module: MODULE.into(),
            schema: RECORD_SCHEMA,
            lane: Some(HostLane::V2),
            launch,
            process,
            owner,
            executable,
            arguments,
            // Learned from the server's announcement; the record is written only then.
            port: 0,
            state_dir,
        };
        let record_path = inventory_dir.join(format!("{RECORD_PREFIX}{}.json", record.launch));
        // The handle owns the process from here: a launch interrupted before admission
        // still stops it when the handle drops, and the host's supervisor stops it if this
        // module dies. The record is written once the server has announced its port, before
        // readiness can admit the host ([`OwnedProcess::listening`]).
        Ok(HostHandle {
            endpoint: ServerEndpoint {
                base_url: String::new(),
                password,
            },
            version,
            process: Some(OwnedProcess {
                child,
                record,
                record_path,
                log,
            }),
        })
    }
}

#[cfg(all(test, target_os = "linux"))]
fn reap_uninventoried_child(child: &mut identity::OwnedChild) -> Result<(), HostError> {
    // The unreaped child reserves its PID, even if the initial kernel identity read failed.
    // Kill it before the reap gives the PID up.
    signal_host(&child.process(), identity::KILL)?;
    child.wait()?;
    Ok(())
}

fn serve_arguments(port: u16) -> Vec<String> {
    [
        "serve",
        "--hostname",
        "127.0.0.1",
        "--port",
        &port.to_string(),
        "--print-logs",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect()
}

#[cfg(unix)]
fn private_dir(path: &Path) -> Result<(), HostError> {
    fs::create_dir_all(path)?;
    let metadata = fs::symlink_metadata(path)?;
    if !metadata.is_dir() || metadata.file_type().is_symlink() {
        return Err(HostError::InvalidRecord(
            "directory is not a real directory".into(),
        ));
    }
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        if metadata.uid() != current_uid()? {
            return Err(HostError::InvalidRecord("foreign directory owner".into()));
        }
        fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

#[cfg(windows)]
fn private_dir(path: &Path) -> Result<(), HostError> {
    broca_owner_only::create_dir_all(path)?;
    broca_owner_only::repair(path)?;
    Ok(())
}

fn private_file(path: &Path) -> io::Result<fs::File> {
    #[cfg(unix)]
    let mut options = OpenOptions::new();
    #[cfg(windows)]
    let mut options = broca_owner_only::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)
}

#[cfg(all(test, target_os = "linux"))]
fn persist_record(path: &Path, record: &HostRecord) -> Result<(), HostError> {
    let temporary = path.with_extension("pending");
    let mut file = private_file(&temporary)?;
    serde_json::to_writer(&mut file, record)
        .map_err(|e| HostError::InvalidRecord(e.to_string()))?;
    file.write_all(b"\n")?;
    file.sync_all()?;
    fs::rename(&temporary, path)?;
    thalamus_harness::files::sync_dir(path.parent().unwrap())?;
    Ok(())
}

fn remove_record(path: &Path) -> Result<(), HostError> {
    match fs::remove_file(path) {
        Ok(()) => {
            thalamus_harness::files::sync_dir(path.parent().unwrap())?;
            Ok(())
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e.into()),
    }
}

/// Stops the server without reaping it: TERM, a grace period, then STOP and KILL, each to the
/// server's own PID, never to its group, which is the module's. Returns the detached tool
/// groups found under the server, which this host did not create and therefore only reports.
#[cfg(all(test, target_os = "linux"))]
fn terminate(
    owned: &identity::OwnedProcess,
    record: &HostRecord,
) -> Result<Vec<ProcessIdentity>, HostError> {
    if !signal_host(owned, identity::TERM)? {
        return Ok(Vec::new());
    }
    let deadline = Instant::now() + SHUTDOWN_GRACE;
    loop {
        if owned.peek_exit()?.is_some() {
            return Ok(Vec::new());
        }
        if Instant::now() >= deadline {
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    // Freeze the server first so it cannot start another tool between the snapshot of its
    // detached tool groups and the kill.
    let tools = if signal_host(owned, identity::STOP)? {
        identity::child_group_leaders(&record.process).unwrap_or_default()
    } else {
        Vec::new()
    };
    signal_host(owned, identity::KILL)?;
    for tool in &tools {
        // OpenCode 2 starts each shell tool in a new group of its own. That group left the
        // module's group and was found by scanning, not created here, so it is left running.
        eprintln!(
            "opencode host {}: detached tool group {tool:?} left running; it was not started \
             by this module, so it is not signalled",
            record.process.pid
        );
    }
    let deadline = Instant::now() + Duration::from_secs(1);
    loop {
        if owned.peek_exit()?.is_some() {
            return Ok(tools);
        }
        if Instant::now() >= deadline {
            return Err(HostError::ShutdownTimeout(record.process.pid));
        }
        std::thread::sleep(Duration::from_millis(25));
    }
}

#[derive(Default, Debug)]
pub struct SweepReport {
    /// Hosts launched by an earlier module instance whose owner is gone. Recovery has no
    /// launch authority over them, so they are reported and left running with their records.
    pub orphans: Vec<identity::RecoveryReport>,
    /// Records whose process no longer exists, deleted.
    pub removed: usize,
    /// Records from other modules/users, malformed or unreadable records, and mismatched
    /// process identities are retained without signalling their processes.
    pub refused: Vec<PathBuf>,
}

/// Reports this module's inventory whose recorded owner is no longer alive; never signals.
/// Runs at startup; a live owner keeps its records to itself.
pub async fn sweep(inventory_dir: PathBuf) -> Result<SweepReport, HostError> {
    tokio::task::spawn_blocking(move || sweep_sync(&inventory_dir))
        .await
        .map_err(|e| HostError::Worker(e.to_string()))?
}

fn is_our_record(path: &Path, record: &HostRecord) -> bool {
    record.module == MODULE
        && record.schema == RECORD_SCHEMA
        && record.lane == Some(HostLane::V2)
        && record.launch.len() == 64
        && record.launch.bytes().all(|b| b.is_ascii_hexdigit())
        && path.file_name().and_then(|s| s.to_str())
            == Some(format!("{RECORD_PREFIX}{}.json", record.launch).as_str())
        && {
            #[cfg(unix)]
            {
                record.process.uid == current_uid().unwrap_or(u32::MAX)
            }
            #[cfg(windows)]
            {
                current_uid().is_ok_and(|owner| record.process.uid == owner)
            }
        }
        && record.owner.uid == record.process.uid
        && record.process.pid > 1
        && record.port != 0
        && record.port != 9999
        && record.executable.is_absolute()
        && record.state_dir.is_absolute()
        && record.arguments == serve_arguments(record.port)
}

fn sweep_sync(inventory_dir: &Path) -> Result<SweepReport, HostError> {
    current_uid()?;
    if !inventory_dir.exists() {
        return Ok(SweepReport::default());
    }
    private_dir(inventory_dir)?;
    let mut report = SweepReport::default();
    for entry in fs::read_dir(inventory_dir)? {
        let entry = entry?;
        let path = entry.path();
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if !name.starts_with(RECORD_PREFIX) || !name.ends_with(".json") {
            continue;
        }
        let record = (|| -> Result<HostRecord, HostError> {
            let metadata = fs::symlink_metadata(&path)?;
            if !metadata.is_file()
                || metadata.file_type().is_symlink()
                || metadata.len() > 16 * 1024
            {
                return Err(HostError::InvalidRecord(
                    "record must be a small regular file".into(),
                ));
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                if metadata.uid() != current_uid()? {
                    return Err(HostError::InvalidRecord("foreign record owner".into()));
                }
            }
            serde_json::from_slice(&fs::read(&path)?)
                .map_err(|e| HostError::InvalidRecord(e.to_string()))
        })();
        let record = match record {
            Ok(record) => record,
            Err(_) => {
                report.refused.push(path);
                continue;
            }
        };
        if !is_our_record(&path, &record) {
            report.refused.push(path);
            continue;
        }
        let process = match read_identity(record.process.pid) {
            Ok(None) => {
                remove_record(&path)?;
                report.removed += 1;
                continue;
            }
            Ok(Some(process)) => process,
            Err(_) => {
                report.refused.push(path);
                continue;
            }
        };
        if process != record.process {
            report.refused.push(path);
            continue;
        }
        match read_identity(record.owner.pid) {
            Ok(Some(owner)) if owner.start == record.owner.start => continue,
            Err(_) => {
                report.refused.push(path);
                continue;
            }
            _ => {}
        }
        // The owner is gone, and with it the unreaped child that was the only authority to
        // signal this host. Report it; a person can stop it from the kept record.
        report
            .orphans
            .push(identity::report_recovery(MODULE, &path, &record.process));
    }
    Ok(report)
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
mod tests;
