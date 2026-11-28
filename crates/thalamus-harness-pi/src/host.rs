//! The Pi host launches one RPC child and a private agent directory per session. Pi's
//! shutdown probe found that EOF/SIGTERM stops its shell tools, while SIGKILL leaves them
//! behind. Launch and shutdown behavior was measured on Pi 1.1.0 and again on the pinned 1.3.0.
//!
//! One Pi process serves one session. The module owns it through its stdin pipe: closing
//! stdin is Pi's clean shutdown, and a module crash closes it too, so Pi never outlives
//! its owner by more than a few milliseconds. Everything Pi reads is private to the launch:
//! the environment is built from nothing, the agent directory is written fresh, and the
//! bridge credential arrives on an inherited pipe instead of the environment, because Pi's
//! shell tools inherit Pi's environment and would show the token to the model.
//!
//! A durable record in the configured inventory directory stores each child's PID and
//! start identity, the owning module's process identity, and the launch/session paths. It is
//! written before a caller can admit the child. The next module startup scans those records,
//! verifies that the owner is gone and the child identity still matches, then stops the child
//! and removes the record; this both reaps orphans and avoids signalling a reused PID. Every
//! signal is identity-checked. The stop ladder closes stdin and sends SIGTERM before SIGKILL:
//! Pi kills its shell tools on stdin EOF and SIGTERM, but SIGKILL leaves them running in
//! the module's process group.
//!
//! [`start_head`] runs a person's own Pi session the same way, without a terminal: the
//! same stdin ownership, record, sweep and stop ladder, but Pi reads the head's own agent
//! folder and the person's session file instead of a private launch directory.

use std::ffi::OsString;
use std::fmt;
use std::fs::{self, OpenOptions};
use std::future::Future;
use std::io::{self, Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::pin::Pin;
#[cfg(all(test, target_os = "linux"))]
use std::process::Child;
use std::process::{Command, Stdio};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    mpsc, Arc, Mutex, PoisonError,
};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use rand::RngCore;
use serde::{Deserialize, Serialize};
use tokio::io::AsyncWrite;
use tokio::sync::watch;

pub use identity::ProcessIdentity;
use thalamus_harness::process_identity as identity;

use crate::session_file::read_header as read_session_header;

/// The one Pi release the adapter runs: its RPC, session, process and extension behaviour were
/// measured. The harness module
/// reads this constant for the version the bridge extension must report at admission.
pub const PINNED_VERSION: &str = "1.3.0";
/// Runtime qualified with the managed Pi release, not a moving PATH launcher.
pub const PINNED_NODE_VERSION: &str = "v24.21.0";
/// Pi versions the version gate accepts: only the pinned release. Any other version, earlier
/// measured releases included, is refused, because each release can change the behaviour the
/// bridge's fences rely on.
pub const ACCEPTED_VERSIONS: &[&str] = &[PINNED_VERSION];
/// Shared deadline for preparation, the version check and the spawn.
pub const STARTUP_BUDGET: Duration = Duration::from_secs(30);
/// How long Pi gets to exit after stdin closes (measured on 1.1.0 and 1.3.0: about 9-19 ms)
/// before SIGTERM.
pub const STDIN_GRACE: Duration = Duration::from_secs(5);
/// How long Pi gets to exit after SIGTERM (measured on 1.1.0 and 1.3.0: about 9 ms) before
/// SIGKILL.
pub const TERM_GRACE: Duration = Duration::from_secs(5);
const KILL_GRACE: Duration = Duration::from_secs(1);
/// The child's environment names the inherited descriptor that carries the bridge token.
pub const BRIDGE_TOKEN_FD_ENV: &str = "THALAMUS_BRIDGE_TOKEN_FD";
/// A token this short fits the pipe buffer, so writing it can never block on the reader.
const MAX_TOKEN_BYTES: usize = 512;
const MODULE: &str = "thalamus-harness-pi";
const RECORD_PREFIX: &str = "pi-host-";
const STDERR_LOG_FILE: &str = "pi.stderr";
const STDERR_LOG_LIMIT: usize = 1024 * 1024;
/// Where a hosted head's previous stderr is kept when it starts again, so the output of
/// the run that just ended survives one restart.
const PREVIOUS_STDERR_LOG_FILE: &str = "pi.stderr.previous";

/// Spawns by this module (Pi and its version check) are serialized with token pipe
/// creation, so one launch's token pipe is never inherited by a concurrent launch's child.
/// Where a pipe cannot be created close-on-exec atomically (macOS), a process spawned
/// elsewhere in the module at that instant could still inherit it.
static SPAWN_LOCK: Mutex<()> = Mutex::new(());

#[derive(Clone, Debug)]
pub struct HostConfig {
    pub system: Option<String>,
    pub disabled_builtins: Vec<String>,
    /// The pinned Pi release executable (`…/releases/<version>/node_modules/.bin/pi`). The
    /// operator's `~/.local/bin/pi` launcher re-reads the operator's current version on every
    /// start and exports variables into the operator's install, so it is not the default.
    pub executable: PathBuf,
    /// The Node binary or the directory holding it. That directory is the first `PATH`
    /// entry, so Pi's `#!/usr/bin/env node` and its shell tools find this Node.
    pub node: PathBuf,
    /// The project directory: Pi's working directory, recorded in its session header.
    pub project_dir: PathBuf,
    /// A directory created fresh for this launch (it must not exist), holding the private
    /// `HOME`, `TMPDIR` and agent directory.
    pub launch_dir: PathBuf,
    /// Pi's session directory. It persists across launches so sessions can be resumed.
    pub session_dir: PathBuf,
    /// Where each child's process record (PID, start identity, owner) is kept. Before every
    /// launch, records whose owner has died are swept: their child is stopped and the
    /// record removed, so a crashed module never leaves a Pi running unowned.
    pub inventory_dir: PathBuf,
    pub provider: String,
    pub model: String,
    /// The whole private `models.json`, supplied by the harness module's configuration.
    /// The operator's own file is never read: it could name other providers and keys.
    pub models: serde_json::Value,
    /// Pi's `retry` settings, when configured; Pi's default applies otherwise.
    pub retry: Option<serde_json::Value>,
}

#[derive(Clone)]
pub struct BridgeLaunch {
    /// The bridge extension entry, loaded alone after `--no-extensions`.
    pub extension: PathBuf,
    pub url: String,
    /// Delivered on an inherited pipe, never in the environment.
    pub token: String,
}

impl fmt::Debug for BridgeLaunch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BridgeLaunch")
            .field("extension", &self.extension)
            .field("url", &self.url)
            .field("token", &"[redacted]")
            .finish()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SessionStart {
    /// A new session with this id; refused if a session file with the id already exists,
    /// because Pi would silently reopen it instead of starting fresh.
    Open(String),
    /// An existing session; refused if its file is missing, because Pi would silently
    /// create an empty session with that id instead.
    Resume(String),
}

impl SessionStart {
    pub fn session_id(&self) -> &str {
        match self {
            Self::Open(id) | Self::Resume(id) => id,
        }
    }
}

/// A fresh session id in the form Pi accepts.
pub fn new_session_id() -> String {
    format!("thalamus-{}", random_hex(16))
}

#[derive(Debug)]
pub enum HostError {
    UnsupportedPlatform,
    Io(io::Error),
    InvalidLaunch(String),
    /// Resume found no session file with this id for this project.
    SessionGone(String),
    /// Open found a session file that already uses this id.
    SessionExists(String),
    StartupTimeout,
    ChildExited,
    VersionRefused(String),
    IdentityMismatch(u32),
    InvalidRecord(String),
    ShutdownTimeout(u32),
    Worker(String),
}

impl fmt::Display for HostError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsupportedPlatform => write!(f, "Pi host lifecycle is unsupported here"),
            Self::Io(e) => write!(f, "Pi host I/O: {e}"),
            Self::InvalidLaunch(e) => write!(f, "invalid Pi launch: {e}"),
            Self::SessionGone(id) => write!(f, "Pi session {id:?} has no session file"),
            Self::SessionExists(id) => write!(f, "Pi session {id:?} already exists"),
            Self::StartupTimeout => write!(f, "Pi startup exceeded its 30 second budget"),
            Self::ChildExited => write!(f, "Pi exited before admission"),
            Self::VersionRefused(v) => write!(f, "Pi version {v:?} is not in the accepted set"),
            Self::IdentityMismatch(pid) => write!(f, "refusing to signal ambiguous process {pid}"),
            Self::InvalidRecord(e) => write!(f, "invalid Pi process record: {e}"),
            Self::ShutdownTimeout(pid) => write!(f, "process {pid} remained after SIGKILL"),
            Self::Worker(e) => write!(f, "Pi lifecycle worker: {e}"),
        }
    }
}

impl std::error::Error for HostError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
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
fn current_uid() -> Result<u32, HostError> {
    Ok(identity::current_uid()?)
}
fn read_identity(pid: u32) -> Result<Option<ProcessIdentity>, HostError> {
    Ok(identity::read_identity(pid)?)
}
#[cfg(all(test, target_os = "linux"))]
fn signal_checked(recorded: &ProcessIdentity, signal: i32) -> Result<bool, HostError> {
    Ok(identity::signal_process(recorded, signal)?)
}

/// The durable record of one Pi child. It is on disk before `start` returns, so the child
/// is findable by a later owner's startup sweep before the caller lets any session use it.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostRecord {
    pub module: String,
    pub schema: u32,
    pub launch: String,
    pub process: ProcessIdentity,
    pub owner: ProcessIdentity,
    pub executable: PathBuf,
    pub arguments: Vec<String>,
    pub working_dir: PathBuf,
    pub session_id: String,
    pub launch_dir: PathBuf,
    pub agent_dir: PathBuf,
    pub session_dir: PathBuf,
}

/// How a Pi child ended, as seen by its waiter.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HostExit {
    pub code: Option<i32>,
    pub signal: Option<i32>,
}

impl HostExit {
    /// The child could not be waited for, so its status is unknown.
    const UNKNOWN: Self = Self {
        code: None,
        signal: None,
    };
}

/// Resolves once the Pi child has exited and been reaped.
pub type ExitFuture = Pin<Box<dyn Future<Output = HostExit> + Send + 'static>>;

/// What the RPC client needs from the child: plain async stdio and its exit.
pub struct PiStdio {
    pub stdin: PiStdin,
    pub stdout: tokio::process::ChildStdout,
    pub exit: ExitFuture,
}

/// How far the stop ladder (close stdin, then SIGTERM, then SIGKILL) had to go before the
/// child was gone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StopStep {
    AlreadyGone,
    StdinClosed,
    Terminated,
    Killed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StopReport {
    pub step: StopStep,
    pub exit: Option<HostExit>,
}

#[derive(Default)]
struct StdinState {
    pipe: Option<tokio::process::ChildStdin>,
    waker: Option<Waker>,
}

/// Pi's stdin, shared between the RPC client that writes it and the host that may close it
/// as the first step of the stop ladder.
#[derive(Clone)]
struct StdinSlot(Arc<Mutex<StdinState>>);

impl StdinSlot {
    fn new(pipe: tokio::process::ChildStdin) -> Self {
        Self(Arc::new(Mutex::new(StdinState {
            pipe: Some(pipe),
            waker: None,
        })))
    }

    fn close(&self) {
        let (pipe, waker) = {
            let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            (state.pipe.take(), state.waker.take())
        };
        drop(pipe);
        // A writer parked on a full pipe would otherwise never learn the pipe is gone.
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

/// Writes to Pi's stdin. Shutting it down or dropping it closes the pipe, which asks Pi to
/// exit; the host can close it the same way while the writer still holds this handle.
pub struct PiStdin(StdinSlot);

fn stdin_closed() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "Pi stdin is closed")
}

impl AsyncWrite for PiStdin {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let mut guard = self.0 .0.lock().unwrap_or_else(PoisonError::into_inner);
        let state = &mut *guard;
        let Some(pipe) = state.pipe.as_mut() else {
            return Poll::Ready(Err(stdin_closed()));
        };
        let result = Pin::new(pipe).poll_write(cx, buf);
        if result.is_pending() {
            state.waker = Some(cx.waker().clone());
        }
        result
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let mut guard = self.0 .0.lock().unwrap_or_else(PoisonError::into_inner);
        let state = &mut *guard;
        let Some(pipe) = state.pipe.as_mut() else {
            return Poll::Ready(Err(stdin_closed()));
        };
        let result = Pin::new(pipe).poll_flush(cx);
        if result.is_pending() {
            state.waker = Some(cx.waker().clone());
        }
        result
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.0.close();
        Poll::Ready(Ok(()))
    }
}

impl Drop for PiStdin {
    fn drop(&mut self) {
        self.0.close();
    }
}

/// Owns one Pi child: its durable record, the stop ladder and the exit status.
pub struct PiHost {
    record: HostRecord,
    /// The only authority to signal Pi's own process; it lapses when Pi is reaped.
    owned: identity::OwnedProcess,
    record_path: PathBuf,
    stdin: StdinSlot,
    exit: watch::Receiver<Option<HostExit>>,
    stopped: bool,
    stop_requested: Arc<AtomicBool>,
    ownership: Option<ManagedOwnership>,
    /// Device and inode of the token pipe's read end, so tests can prove the module kept no
    /// descriptor for it.
    #[cfg(all(test, target_os = "linux"))]
    token_pipe: (u64, u64),
}

impl PiHost {
    pub fn record(&self) -> &HostRecord {
        &self.record
    }

    pub fn record_path(&self) -> &Path {
        &self.record_path
    }

    pub fn session_id(&self) -> &str {
        &self.record.session_id
    }

    /// Pi's stderr, capped at one MiB, inside the private launch directory.
    pub fn stderr_log_path(&self) -> PathBuf {
        self.record.launch_dir.join(STDERR_LOG_FILE)
    }

    /// The exit status, once the child has exited. It is reaped only after the stop ladder's
    /// final signal.
    pub fn exited(&self) -> Option<HostExit> {
        *self.exit.borrow()
    }

    /// Shared with the runner's exit waiter so an exit caused by this host's stop ladder is
    /// reported as `stopped`, not as an outside signal.
    pub fn stop_requested(&self) -> Arc<AtomicBool> {
        self.stop_requested.clone()
    }

    fn mark_stop_requested(&self) {
        if self.exited().is_none()
            && matches!(
                read_identity(self.record.process.pid),
                Ok(Some(current)) if current == self.record.process
            )
        {
            self.stop_requested.store(true, Ordering::SeqCst);
        }
    }

    /// Stops Pi by the ladder (stdin close, SIGTERM, SIGKILL) and removes its record once it
    /// is gone. A failed stop keeps the record for the next owner's startup sweep.
    pub async fn shutdown(&mut self) -> Result<StopReport, HostError> {
        if self.stopped {
            return Ok(StopReport {
                step: StopStep::AlreadyGone,
                exit: self.exited(),
            });
        }
        self.stopped = true;
        self.mark_stop_requested();
        let record = self.record.clone();
        let owned = self.owned.clone();
        let record_path = self.record_path.clone();
        let stdin = self.stdin.clone();
        let ownership = self.ownership.take();
        let step = tokio::task::spawn_blocking(move || {
            let _ownership = ownership;
            let step = stop_recorded(&owned, &record, Some(&stdin))?;
            remove_record(&record_path)?;
            Ok::<_, HostError>(step)
        })
        .await
        .map_err(|e| HostError::Worker(e.to_string()))??;
        // The waiter thread reports the exit as soon as it happens; a gone process whose
        // status never arrives is reported without one rather than waited for forever.
        let exit =
            tokio::time::timeout(Duration::from_secs(1), self.exit.wait_for(Option::is_some))
                .await
                .ok()
                .and_then(Result::ok)
                .and_then(|exit| *exit);
        Ok(StopReport { step, exit })
    }
}

impl Drop for PiHost {
    fn drop(&mut self) {
        if self.stopped {
            return;
        }
        self.mark_stop_requested();
        let record = self.record.clone();
        let owned = self.owned.clone();
        let record_path = self.record_path.clone();
        let stdin = self.stdin.clone();
        let ownership = self.ownership.take();
        // Drop cannot await, and the ladder may wait out its grace periods, so it runs on its
        // own thread: the child is still stopped, and no async caller is blocked. A failed
        // stop leaves the durable record for the next owner's startup sweep.
        let _ = std::thread::Builder::new()
            .name("pi-host-stop".into())
            .spawn(move || {
                let _ownership = ownership;
                if stop_recorded(&owned, &record, Some(&stdin)).is_ok() {
                    let _ = remove_record(&record_path);
                }
            });
    }
}

/// Starts one private Pi RPC child. Sweeps records left by dead owners first; preparation,
/// the version check and the spawn share one deadline. The returned record is already
/// durable, so the caller may admit the session; stdin, stdout and the exit future go to
/// the RPC client.
pub async fn start(
    config: HostConfig,
    session: SessionStart,
    bridge: BridgeLaunch,
) -> Result<(PiHost, PiStdio), HostError> {
    start_with_policy(config, session, bridge, None).await
}

pub(crate) struct ManagedOwnership(fs::File);

impl ManagedOwnership {
    pub(crate) fn from_locked_file(file: fs::File) -> Self {
        Self(file)
    }
}

impl Drop for ManagedOwnership {
    fn drop(&mut self) {
        // A concurrent fork can retain this open-file description until exec, even
        // with CLOEXEC. Closing our descriptor alone would leave its flock held.
        // SAFETY: this guard still owns the live descriptor and its exclusive lock.
        let _ = unsafe { libc::flock(self.0.as_raw_fd(), libc::LOCK_UN) };
    }
}

pub(crate) struct ManagedLaunch {
    pub generation: u64,
    pub exact_file: Option<PathBuf>,
    pub ownership: ManagedOwnership,
}

pub(crate) async fn start_managed(
    config: HostConfig,
    session: SessionStart,
    bridge: BridgeLaunch,
    policy: ManagedLaunch,
) -> Result<(PiHost, PiStdio), HostError> {
    start_with_policy(config, session, bridge, Some(policy)).await
}

async fn start_with_policy(
    config: HostConfig,
    session: SessionStart,
    bridge: BridgeLaunch,
    policy: Option<ManagedLaunch>,
) -> Result<(PiHost, PiStdio), HostError> {
    let deadline = tokio::time::Instant::now() + STARTUP_BUDGET;
    validate(&config, &session, &bridge)?;
    let prepared = tokio::time::timeout_at(
        deadline,
        tokio::task::spawn_blocking(move || prepare_with_policy(config, session, bridge, policy)),
    )
    .await
    .map_err(|_| HostError::StartupTimeout)?
    .map_err(|e| HostError::Worker(e.to_string()))??;
    let version = check_version(&prepared, deadline).await?;
    // The blocking task returns RAII handles: if the deadline passes while it runs, its
    // discarded result stops the child instead of leaving an unobserved one.
    tokio::time::timeout_at(
        deadline,
        tokio::task::spawn_blocking(move || spawn(prepared, Some(version))),
    )
    .await
    .map_err(|_| HostError::StartupTimeout)?
    .map_err(|e| HostError::Worker(e.to_string()))?
}

/// Variables a hosted head's environment sets itself, which [`HeadLaunch::env`] may not
/// replace.
pub const HEAD_FIXED_ENV: &[&str] = &["PATH", "HOME", "PI_CODING_AGENT_DIR"];
/// Prefixes [`HeadLaunch::env`] may not use. The Thalamus extension reads a variable with
/// either prefix as a launch descriptor and takes its module-launched path instead of
/// attaching as a head (`pi-extension/thalamus/index.ts`).
pub const HEAD_REFUSED_ENV_PREFIXES: &[&str] = &["THALAMUS_BRIDGE_", "THALAMUS_PI_"];

/// A person's own Pi session, run without a terminal as a long-lived head.
///
/// It differs from a module launch in what Pi reads, not in how the child is owned:
/// Pi resumes the person's session file with the head's own agent folder
/// (`<head_dir>/agent`, made with the person's Pi settings) and loads exactly the
/// extensions named here after `--no-extensions`. Nothing is written into the agent
/// folder, and no bridge token is passed: the Thalamus extension finds the module through
/// the head discovery file named in `env`, as it does in a person's terminal. The child
/// is still owned through its stdin pipe, recorded in `inventory_dir` before
/// [`start_head`] returns, and stopped by the same ladder.
#[derive(Clone, Debug)]
pub struct HeadLaunch {
    /// Pi's executable, such as a release's `node_modules/.bin/pi`.
    pub executable: PathBuf,
    /// The folder holding the Node binary: the first `PATH` entry, so Pi's
    /// `#!/usr/bin/env node` and its shell tools find this Node.
    pub node_dir: PathBuf,
    /// The person's home folder, `HOME` for Pi and the tools it runs.
    pub home: PathBuf,
    /// The head's own folder. Its `agent` folder is Pi's `PI_CODING_AGENT_DIR`, and Pi's
    /// stderr is kept beside it.
    pub head_dir: PathBuf,
    /// The session file Pi resumes. It must already exist: Pi is its only writer, and
    /// nothing here creates it. Pi runs in the working directory its header records.
    pub session_file: PathBuf,
    /// Extension entries loaded after `--no-extensions`, in order.
    pub extensions: Vec<PathBuf>,
    /// Further variables, set after [`HEAD_FIXED_ENV`].
    pub env: Vec<(String, OsString)>,
    /// Where the child's process record is kept, as for every launch.
    pub inventory_dir: PathBuf,
}

/// Starts a hosted head's Pi. Sweeps records left by dead owners first, and refuses a
/// session file that is missing or isn't a Pi session file rather than letting Pi create
/// one. The returned record is already durable; stdin, stdout and the exit future go to
/// the caller, which must keep reading stdout (Pi waits for its stdout to drain) and
/// keep stdin open for as long as the head should run.
pub async fn start_head(launch: HeadLaunch) -> Result<(PiHost, PiStdio), HostError> {
    let deadline = tokio::time::Instant::now() + STARTUP_BUDGET;
    validate_head(&launch)?;
    let prepared = tokio::time::timeout_at(
        deadline,
        tokio::task::spawn_blocking(move || prepare_head(launch)),
    )
    .await
    .map_err(|_| HostError::StartupTimeout)?
    .map_err(|e| HostError::Worker(e.to_string()))??;
    tokio::time::timeout_at(
        deadline,
        tokio::task::spawn_blocking(move || spawn(prepared, None)),
    )
    .await
    .map_err(|_| HostError::StartupTimeout)?
    .map_err(|e| HostError::Worker(e.to_string()))?
}

/// A hosted head's launch resolved and checked as [`start_head`] resolves it, for a holder
/// to start: nothing is spawned here. The holder runs [`Self::executable`] with exactly
/// [`Self::arguments`] and [`Self::env`] (and nothing of its own environment) in
/// [`Self::working_dir`], owns Pi's stdin and stdout, and writes [`Self::inventory_record`]
/// to [`Self::inventory_path`] once Pi runs, naming Pi as `process` and itself as `owner`, so
/// every build's sweep finds a held Pi and leaves it to its live owner.
#[derive(Clone, Debug)]
pub struct HeldHeadLaunch {
    pub executable: PathBuf,
    pub arguments: Vec<String>,
    pub env: Vec<(String, String)>,
    pub working_dir: PathBuf,
    /// The session file Pi resumes, canonical.
    pub session_file: PathBuf,
    pub session_id: String,
    /// Where Pi's stderr is kept, capped at `stderr_limit` bytes; the previous run's is
    /// kept beside it.
    pub stderr_log: PathBuf,
    pub stderr_limit: usize,
    pub inventory_path: PathBuf,
    /// Pi's [`HostRecord`] without `process` and `owner`, which the holder fills in.
    pub inventory_record: serde_json::Value,
}

/// Resolve and check a hosted head's launch for a holder to start ([`HeldHeadLaunch`]): the
/// checks [`start_head`] makes, the sweep of records left by dead owners included, with no
/// child started. Every variable must be UTF-8, since the holder takes its launch as JSON.
pub async fn prepare_held_head(launch: HeadLaunch) -> Result<HeldHeadLaunch, HostError> {
    validate_head(&launch)?;
    let prepared = tokio::time::timeout(
        STARTUP_BUDGET,
        tokio::task::spawn_blocking(move || prepare_head(launch)),
    )
    .await
    .map_err(|_| HostError::StartupTimeout)?
    .map_err(|e| HostError::Worker(e.to_string()))??;
    let env = held_env(prepared.env)?;
    let session_file = prepared
        .arguments
        .get(3)
        .map(PathBuf::from)
        .ok_or_else(|| HostError::Worker("the head's arguments name no session file".into()))?;
    let launch = random_hex(32);
    let inventory_path = prepared
        .inventory_dir
        .join(format!("{RECORD_PREFIX}{launch}.json"));
    let inventory_record = serde_json::json!({
        "module": MODULE,
        "schema": 1,
        "launch": launch,
        "executable": prepared.executable,
        "arguments": prepared.arguments,
        "working_dir": prepared.project_dir,
        "session_id": prepared.session_id,
        "launch_dir": prepared.launch_dir,
        "agent_dir": prepared.agent_dir,
        "session_dir": prepared.session_dir,
    });
    Ok(HeldHeadLaunch {
        executable: prepared.executable,
        arguments: prepared.arguments,
        env,
        working_dir: prepared.project_dir,
        session_file,
        session_id: prepared.session_id,
        stderr_log: prepared.launch_dir.join(STDERR_LOG_FILE),
        stderr_limit: STDERR_LOG_LIMIT,
        inventory_path,
        inventory_record,
    })
}

/// A Pi whose session file is selected by the module, not by a listed head's header.
#[derive(Clone, Debug)]
pub struct SessionLaunch {
    pub executable: PathBuf,
    pub node_dir: PathBuf,
    pub home: PathBuf,
    pub session_file: PathBuf,
    pub extensions: Vec<PathBuf>,
    pub env: Vec<(String, OsString)>,
}

/// The holder's command for an on-demand Pi. Only the holder records its process; the
/// native session id is not known until Pi attaches.
#[derive(Clone, Debug)]
pub struct HeldSessionLaunch {
    pub executable: PathBuf,
    pub arguments: Vec<String>,
    pub env: Vec<(String, String)>,
    pub working_dir: PathBuf,
    pub session_file: PathBuf,
    pub stderr_log: PathBuf,
    pub stderr_limit: usize,
}

/// Prepare a held Pi to open the exact chosen path, even before there is a session file.
/// The caller has already checked the shared agent folder and selected a per-key launch
/// folder outside the journal tree, so stderr rotation cannot touch the journal folder.
pub async fn prepare_held_session(
    launch: SessionLaunch,
    working_dir: PathBuf,
    agent_dir: PathBuf,
    launch_dir: PathBuf,
) -> Result<HeldSessionLaunch, HostError> {
    validate_head_inputs(
        [
            &launch.executable,
            &launch.node_dir,
            &launch.home,
            &launch.session_file,
            &working_dir,
            &agent_dir,
            &launch_dir,
        ]
        .into_iter()
        .chain(&launch.extensions),
        &launch.env,
    )?;
    tokio::time::timeout(
        STARTUP_BUDGET,
        tokio::task::spawn_blocking(move || {
            let (executable, node_dir) = head_program(&launch.executable, &launch.node_dir)?;
            let session_dir = launch
                .session_file
                .parent()
                .ok_or_else(|| HostError::InvalidLaunch("session file has no folder".into()))?;
            require_canonical_dir(session_dir)?;
            require_canonical_dir(&working_dir)?;
            require_canonical_dir(&agent_dir)?;
            let launch_parent = launch_dir
                .parent()
                .ok_or_else(|| HostError::InvalidLaunch("launch folder has no parent".into()))?;
            require_canonical_dir(launch_parent)?;
            if launch_dir.starts_with(session_dir) {
                return Err(HostError::InvalidLaunch(
                    "the launch folder overlaps the session folder".into(),
                ));
            }
            private_dir(&launch_dir)?;
            let launch_dir = fs::canonicalize(&launch_dir)?;
            let arguments = head_arguments(&launch.session_file, &launch.extensions)?;
            let env = held_env(head_env(&node_dir, launch.home, &agent_dir, launch.env)?)?;
            let stderr_log = launch_dir.join("stderr.log");
            rotate_stderr(&stderr_log, &launch_dir.join("stderr.previous.log"))?;
            Ok(HeldSessionLaunch {
                executable,
                arguments,
                env,
                working_dir,
                session_file: launch.session_file,
                stderr_log,
                stderr_limit: STDERR_LOG_LIMIT,
            })
        }),
    )
    .await
    .map_err(|_| HostError::StartupTimeout)?
    .map_err(|e| HostError::Worker(e.to_string()))?
}

fn require_canonical_dir(dir: &Path) -> Result<(), HostError> {
    if fs::canonicalize(dir)?.as_os_str() != dir.as_os_str() || !fs::metadata(dir)?.is_dir() {
        return Err(HostError::InvalidLaunch(format!(
            "{} is not a canonical directory",
            dir.display()
        )));
    }
    Ok(())
}

fn held_env(env: Vec<(OsString, OsString)>) -> Result<Vec<(String, String)>, HostError> {
    env.into_iter()
        .map(
            |(name, value)| match (name.into_string(), value.into_string()) {
                (Ok(name), Ok(value)) => Ok((name, value)),
                _ => Err(HostError::InvalidLaunch(
                    "a held head's variables must be UTF-8".into(),
                )),
            },
        )
        .collect()
}

fn validate_head(launch: &HeadLaunch) -> Result<(), HostError> {
    validate_head_inputs(
        [
            &launch.executable,
            &launch.node_dir,
            &launch.home,
            &launch.head_dir,
            &launch.session_file,
            &launch.inventory_dir,
        ]
        .into_iter()
        .chain(&launch.extensions),
        &launch.env,
    )
}

fn validate_head_inputs<'a>(
    paths: impl IntoIterator<Item = &'a PathBuf>,
    env: &[(String, OsString)],
) -> Result<(), HostError> {
    let invalid = |what: String| Err(HostError::InvalidLaunch(what));
    for path in paths {
        if !path.is_absolute() {
            return invalid("launch paths must be absolute".into());
        }
    }
    for (name, _) in env {
        if name.is_empty() || name.contains(['=', '\0']) {
            return invalid(format!("{name:?} is not a variable name"));
        }
        if HEAD_FIXED_ENV.contains(&name.as_str()) {
            return invalid(format!("{name} is set by the launch itself"));
        }
        if HEAD_REFUSED_ENV_PREFIXES
            .iter()
            .any(|prefix| name.starts_with(prefix))
        {
            return invalid(format!(
                "{name} would make the Thalamus extension take its module-launched path"
            ));
        }
    }
    Ok(())
}

/// Canonical paths, the session header, argv and environment for a hosted head, resolved
/// once so the spawn uses exactly what was checked.
fn prepare_head(launch: HeadLaunch) -> Result<Prepared, HostError> {
    let owner = read_identity(std::process::id())?.ok_or_else(|| {
        HostError::Worker("the module's own process identity is unreadable".into())
    })?;
    private_dir(&launch.inventory_dir)?;
    sweep_sync(&launch.inventory_dir)?;
    let inventory_dir = fs::canonicalize(&launch.inventory_dir)?;
    let (executable, node_dir) = head_program(&launch.executable, &launch.node_dir)?;
    let gone = || HostError::SessionGone(launch.session_file.display().to_string());
    let session_file = fs::canonicalize(&launch.session_file).map_err(|_| gone())?;
    if !fs::metadata(&session_file).map_err(|_| gone())?.is_file() {
        return Err(gone());
    }
    let header = read_session_header(&session_file)
        .ok_or_else(|| HostError::InvalidLaunch("not a Pi session file".into()))?;
    let session_id = header["id"].as_str().unwrap_or_default().to_owned();
    if !valid_session_id(&session_id) {
        return Err(HostError::InvalidLaunch(
            "the session header's id is not one Pi accepts".into(),
        ));
    }
    // Pi takes the session's working directory from the header, and its project
    // settings from its own working directory, so the two are made the same.
    let project_dir = header["cwd"]
        .as_str()
        .and_then(|cwd| fs::canonicalize(cwd).ok())
        .filter(|cwd| cwd.is_dir())
        .ok_or_else(|| {
            HostError::InvalidLaunch("the session's working directory is missing".into())
        })?;
    let session_dir = session_file
        .parent()
        .ok_or_else(|| HostError::InvalidLaunch("session file has no folder".into()))?
        .to_path_buf();
    private_dir(&launch.head_dir)?;
    let launch_dir = fs::canonicalize(&launch.head_dir)?;
    let agent_dir = launch_dir.join("agent");
    if !fs::symlink_metadata(&agent_dir).is_ok_and(|metadata| metadata.is_dir()) {
        return Err(HostError::InvalidLaunch(
            "the head has no agent folder".into(),
        ));
    }
    let arguments = head_arguments(&session_file, &launch.extensions)?;
    let env = head_env(&node_dir, launch.home, &agent_dir, launch.env)?;
    rotate_stderr(
        &launch_dir.join(STDERR_LOG_FILE),
        &launch_dir.join(PREVIOUS_STDERR_LOG_FILE),
    )?;
    Ok(Prepared {
        owner,
        executable,
        inventory_dir,
        project_dir,
        launch_dir,
        agent_dir,
        session_dir,
        session_id,
        arguments,
        env,
        bridge: None,
        node_binary: None,
        ownership: None,
    })
}

fn head_program(executable: &Path, node_dir: &Path) -> Result<(PathBuf, PathBuf), HostError> {
    let executable = fs::canonicalize(executable)?;
    if !fs::metadata(&executable)?.is_file() {
        return Err(HostError::InvalidLaunch(
            "Pi executable is not a file".into(),
        ));
    }
    let node_dir = fs::canonicalize(node_dir)?;
    if !fs::metadata(&node_dir)?.is_dir() {
        return Err(HostError::InvalidLaunch(
            "the Node folder is not a directory".into(),
        ));
    }
    Ok((executable, node_dir))
}

fn head_arguments(session_file: &Path, extensions: &[PathBuf]) -> Result<Vec<String>, HostError> {
    let utf8 = |path: &Path| {
        path.to_str()
            .map(str::to_owned)
            .ok_or_else(|| HostError::InvalidLaunch("launch paths must be UTF-8".into()))
    };
    let mut arguments: Vec<String> = ["--mode", "rpc", "--session"].map(str::to_owned).to_vec();
    arguments.push(utf8(session_file)?);
    arguments.extend(
        [
            "--no-extensions",
            "--no-context-files",
            "--no-skills",
            "--no-prompt-templates",
            "--no-approve",
            "--offline",
        ]
        .map(str::to_owned),
    );
    for extension in extensions {
        arguments.push("-e".into());
        arguments.push(utf8(&fs::canonicalize(extension)?)?);
    }
    Ok(arguments)
}

fn head_env(
    node_dir: &Path,
    home: PathBuf,
    agent_dir: &Path,
    extra: Vec<(String, OsString)>,
) -> Result<Vec<(OsString, OsString)>, HostError> {
    let mut path = node_dir.as_os_str().to_owned();
    if path.to_string_lossy().contains(':') {
        return Err(HostError::InvalidLaunch(
            "Node directory must not contain ':'".into(),
        ));
    }
    path.push(":/usr/bin:/bin");
    let mut env: Vec<(OsString, OsString)> = vec![
        ("PATH".into(), path),
        ("HOME".into(), home.into_os_string()),
        (
            "PI_CODING_AGENT_DIR".into(),
            agent_dir.as_os_str().to_owned(),
        ),
    ];
    env.extend(extra.into_iter().map(|(name, value)| (name.into(), value)));
    Ok(env)
}

fn rotate_stderr(log: &Path, previous: &Path) -> Result<(), HostError> {
    match fs::rename(log, previous) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

fn validate(
    config: &HostConfig,
    session: &SessionStart,
    bridge: &BridgeLaunch,
) -> Result<(), HostError> {
    let invalid = |what: &str| Err(HostError::InvalidLaunch(what.into()));
    if !valid_session_id(session.session_id()) {
        return invalid(
            "session id must be letters, digits, '.', '_' or '-', alphanumeric at both ends",
        );
    }
    for path in [
        &config.executable,
        &config.node,
        &config.project_dir,
        &config.launch_dir,
        &config.session_dir,
        &config.inventory_dir,
        &bridge.extension,
    ] {
        if !path.is_absolute() {
            return invalid("launch paths must be absolute");
        }
    }
    // Provider and model are separate argv entries; a leading '-' would turn them into flags.
    for value in [&config.provider, &config.model] {
        if value.is_empty() || value.starts_with('-') {
            return invalid("provider and model must be non-empty and not start with '-'");
        }
    }
    if !config.models.is_object() {
        return invalid("models must be a JSON object");
    }
    if bridge.token.is_empty() || bridge.token.len() > MAX_TOKEN_BYTES {
        return invalid("bridge token must be 1 to 512 bytes");
    }
    if bridge.url.is_empty() {
        return invalid("bridge URL must be set");
    }
    Ok(())
}

/// Pi's own rule for `--session-id` (`assertValidSessionId`).
fn valid_session_id(id: &str) -> bool {
    let bytes = id.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 128
        && bytes[0].is_ascii_alphanumeric()
        && bytes[bytes.len() - 1].is_ascii_alphanumeric()
        && bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(b))
}

/// Owner identity, canonical paths, the written agent directory, argv and environment,
/// resolved once so the version check and the spawn use the same validated inputs.
struct Prepared {
    owner: ProcessIdentity,
    executable: PathBuf,
    inventory_dir: PathBuf,
    project_dir: PathBuf,
    launch_dir: PathBuf,
    agent_dir: PathBuf,
    session_dir: PathBuf,
    session_id: String,
    arguments: Vec<String>,
    env: Vec<(OsString, OsString)>,
    /// A module launch's bridge; a hosted head has none.
    bridge: Option<BridgeLaunch>,
    node_binary: Option<PathBuf>,
    ownership: Option<ManagedOwnership>,
}

fn prepare_with_policy(
    config: HostConfig,
    session: SessionStart,
    mut bridge: BridgeLaunch,
    policy: Option<ManagedLaunch>,
) -> Result<Prepared, HostError> {
    let owner = read_identity(std::process::id())?.ok_or_else(|| {
        HostError::Worker("the module's own process identity is unreadable".into())
    })?;
    private_dir(&config.inventory_dir)?;
    sweep_sync(&config.inventory_dir)?;
    let inventory_dir = fs::canonicalize(&config.inventory_dir)?;
    let executable = fs::canonicalize(&config.executable)?;
    if !fs::metadata(&executable)?.is_file() {
        return Err(HostError::InvalidLaunch(
            "Pi executable is not a file".into(),
        ));
    }
    let node = fs::canonicalize(&config.node)?;
    let node_binary = policy.as_ref().map(|_| node.clone());
    if policy.is_some() && !fs::metadata(&node)?.is_file() {
        return Err(HostError::InvalidLaunch(
            "managed Node must be an explicit binary".into(),
        ));
    }
    let node_dir = if fs::metadata(&node)?.is_dir() {
        node.clone()
    } else {
        node.parent()
            .ok_or_else(|| HostError::InvalidLaunch("Node has no parent directory".into()))?
            .to_path_buf()
    };
    let project_dir = fs::canonicalize(&config.project_dir)?;
    if !fs::metadata(&project_dir)?.is_dir() {
        return Err(HostError::InvalidLaunch(
            "project directory is not a directory".into(),
        ));
    }
    bridge.extension = fs::canonicalize(&bridge.extension)?;
    if !fs::metadata(&bridge.extension)?.is_file() {
        return Err(HostError::InvalidLaunch(
            "bridge extension is not a file".into(),
        ));
    }
    private_dir(&config.session_dir)?;
    let session_dir = fs::canonicalize(&config.session_dir)?;
    let session_id = session.session_id().to_owned();
    let headers = if policy.is_some() {
        Vec::new()
    } else {
        session_headers(&session_dir, &session_id)?
    };
    match &session {
        // Pi resumes only a file whose header carries this id and this working directory;
        // without one it would create an empty session under the old id.
        SessionStart::Resume(id) => {
            let project = project_dir.to_str();
            if !headers.iter().any(|cwd| cwd.as_deref() == project) {
                return Err(HostError::SessionGone(id.clone()));
            }
        }
        SessionStart::Open(id) => {
            if !headers.is_empty() {
                return Err(HostError::SessionExists(id.clone()));
            }
        }
    }
    // A fresh launch directory per child: an existing one could hold another launch's
    // agent state or someone else's configuration.
    fs::create_dir(&config.launch_dir)?;
    private_dir(&config.launch_dir)?;
    let launch_dir = fs::canonicalize(&config.launch_dir)?;
    let agent_dir = launch_dir.join("agent");
    for name in [
        "home", "tmp", "agent", "config", "cache", "data", "state", "runtime",
    ] {
        private_dir(&launch_dir.join(name))?;
    }
    write_private_json(&agent_dir.join("models.json"), &config.models)?;
    let settings = if policy.is_some() {
        serde_json::json!({"compaction":{"enabled":false},"retry":{"enabled":false},"cacheWarming":"off","steeringMode":"all"})
    } else {
        settings_json(&config)
    };
    write_private_json(&agent_dir.join("settings.json"), &settings)?;
    let mut arguments = pi_arguments(
        &session_dir,
        &session_id,
        &bridge.extension,
        &config.provider,
        &config.model,
    )?;
    if let Some(system) = &config.system {
        let path = agent_dir.join("bootstrap-system.md");
        let mut file = private_file(&path)?;
        file.write_all(system.as_bytes())?;
        file.sync_all()?;
        arguments.extend([
            "--append-system-prompt".into(),
            path.to_string_lossy().into_owned(),
        ]);
    }
    if !config.disabled_builtins.is_empty() {
        arguments.extend(["--exclude-tools".into(), config.disabled_builtins.join(",")]);
    }
    let mut env = private_env(&node_dir, &launch_dir)?;
    let mut ownership = None;
    if let Some(policy) = policy {
        ownership = Some(policy.ownership);
        if let Some(path) = policy.exact_file {
            arguments.splice(
                4..6,
                ["--session".into(), path.to_string_lossy().into_owned()],
            );
        }
        env.extend([
            (
                "XDG_CONFIG_HOME",
                launch_dir.join("config").into_os_string(),
            ),
            ("XDG_CACHE_HOME", launch_dir.join("cache").into_os_string()),
            ("XDG_DATA_HOME", launch_dir.join("data").into_os_string()),
            ("XDG_STATE_HOME", launch_dir.join("state").into_os_string()),
            (
                "XDG_RUNTIME_DIR",
                launch_dir.join("runtime").into_os_string(),
            ),
            (
                "THALAMUS_PI_LIFECYCLE_GENERATION",
                policy.generation.to_string().into(),
            ),
        ]);
    }
    Ok(Prepared {
        owner,
        executable,
        inventory_dir,
        project_dir,
        launch_dir,
        agent_dir,
        session_dir,
        session_id,
        arguments,
        env: env
            .into_iter()
            .map(|(name, value)| (OsString::from(name), value))
            .collect(),
        bridge: Some(bridge),
        node_binary,
        ownership,
    })
}

/// Pi's private settings. Steering mode `all` joins every steer queued during a tool batch
/// into the next model request instead of spreading them over several.
fn settings_json(config: &HostConfig) -> serde_json::Value {
    let mut settings = serde_json::json!({"steeringMode": "all"});
    if let Some(retry) = &config.retry {
        settings["retry"] = retry.clone();
    }
    settings
}

/// Pi's argv disables every other extension with `--no-extensions`, so another extension
/// cannot add hooks that run outside the bridge's model/tool refusal checks. The pinned
/// 1.3.0 command uses `--mode rpc`, `--session-dir`, `--session-id`, `--extension`,
/// `--no-skills`, `--no-prompt-templates`, `--no-context-files`, `--no-mcp`, `--no-approve`,
/// `--offline`, `--provider` and `--model`. Pi 1.3.0 parses these flags as 1.1.0 did:
/// `--no-extensions` blocks auto-discovered extensions without blocking the explicit `--extension`.
fn pi_arguments(
    session_dir: &Path,
    session_id: &str,
    extension: &Path,
    provider: &str,
    model: &str,
) -> Result<Vec<String>, HostError> {
    let utf8 = |path: &Path| {
        path.to_str()
            .map(str::to_owned)
            .ok_or_else(|| HostError::InvalidLaunch("launch paths must be UTF-8".into()))
    };
    let mut arguments: Vec<String> = ["--mode", "rpc", "--session-dir"]
        .map(str::to_owned)
        .to_vec();
    arguments.push(utf8(session_dir)?);
    arguments.extend(["--session-id".to_owned(), session_id.to_owned()]);
    arguments.extend(["--no-extensions", "--extension"].map(str::to_owned));
    arguments.push(utf8(extension)?);
    arguments.extend(
        [
            "--no-skills",
            "--no-prompt-templates",
            "--no-context-files",
            "--no-mcp",
            "--no-approve",
            "--offline",
            "--provider",
        ]
        .map(str::to_owned),
    );
    arguments.push(provider.to_owned());
    arguments.push("--model".to_owned());
    arguments.push(model.to_owned());
    Ok(arguments)
}

/// The whole environment of the version check and the child, built from nothing: no
/// inherited `PI_*`, provider keys, proxies, supervisor (`SUBC_*`) or bridge variables.
/// `HOME` and `TMPDIR` are private so nothing Pi writes lands in the operator's home.
fn private_env(
    node_dir: &Path,
    launch_dir: &Path,
) -> Result<Vec<(&'static str, OsString)>, HostError> {
    let mut path = node_dir.as_os_str().to_owned();
    if path.to_string_lossy().contains(':') {
        return Err(HostError::InvalidLaunch(
            "Node directory must not contain ':'".into(),
        ));
    }
    path.push(":/usr/bin:/bin");
    Ok(vec![
        ("PATH", path),
        ("HOME", launch_dir.join("home").into_os_string()),
        ("TMPDIR", launch_dir.join("tmp").into_os_string()),
        (
            "PI_CODING_AGENT_DIR",
            launch_dir.join("agent").into_os_string(),
        ),
        ("PI_OFFLINE", "1".into()),
        ("PI_SKIP_VERSION_CHECK", "1".into()),
        ("PI_TELEMETRY", "0".into()),
    ])
}

/// `pi --version` with the launch's own private environment, so even this short command
/// reads none of the operator's configuration.
async fn check_version(
    prepared: &Prepared,
    deadline: tokio::time::Instant,
) -> Result<String, HostError> {
    if let Some(node) = &prepared.node_binary {
        let mut probe = tokio::process::Command::new(node);
        probe
            .arg("--version")
            .current_dir(prepared.launch_dir.join("home"))
            .env_clear()
            .envs(prepared.env.iter().map(|(k, v)| (k, v)))
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        let child = {
            let _spawn_guard = SPAWN_LOCK.lock().unwrap_or_else(PoisonError::into_inner);
            probe.spawn()?
        };
        let output = tokio::time::timeout_at(deadline, child.wait_with_output())
            .await
            .map_err(|_| HostError::StartupTimeout)??;
        if !output.status.success()
            || String::from_utf8_lossy(&output.stdout).trim() != PINNED_NODE_VERSION
        {
            return Err(HostError::VersionRefused("Node runtime".into()));
        }
    }
    let mut probe = tokio::process::Command::new(
        prepared
            .node_binary
            .as_ref()
            .unwrap_or(&prepared.executable),
    );
    if prepared.node_binary.is_some() {
        probe.arg(&prepared.executable);
    }
    probe
        .arg("--version")
        .current_dir(prepared.launch_dir.join("home"))
        .env_clear()
        .envs(prepared.env.iter().map(|(k, v)| (k, v)))
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        // Only a version check that outlives the startup budget is killed outright: it runs
        // no tools, so no tool child can be orphaned by the SIGKILL.
        .kill_on_drop(true);
    let child = {
        // Spawned under the launch lock too, so it cannot inherit a concurrent launch's
        // token pipe while that pipe is still being made close-on-exec.
        let _spawn_guard = SPAWN_LOCK.lock().unwrap_or_else(PoisonError::into_inner);
        probe.spawn()?
    };
    let output = tokio::time::timeout_at(deadline, child.wait_with_output())
        .await
        .map_err(|_| HostError::StartupTimeout)??;
    let version = String::from_utf8_lossy(&output.stdout).trim().to_owned();
    if !output.status.success() || !ACCEPTED_VERSIONS.contains(&version.as_str()) {
        return Err(HostError::VersionRefused(version));
    }
    Ok(version)
}

/// Spawns the prepared child. `version` is the checked Pi release a module launch tells
/// its bridge extension; a hosted head has neither a bridge nor a version variable, since
/// either would make the Thalamus extension take its module-launched path.
fn spawn(prepared: Prepared, version: Option<String>) -> Result<(PiHost, PiStdio), HostError> {
    // The waiter and stderr threads exist before the child does, so a failed thread start
    // can never leave a child whose exit nobody reports. The waiter only observes the exit;
    // the stop ladder reaps the child after its last signal.
    let (child_tx, child_rx) = mpsc::channel::<identity::OwnedChild>();
    let (exit_tx, exit_rx) = watch::channel(None);
    std::thread::Builder::new()
        .name("pi-host-wait".into())
        .spawn(move || {
            if let Ok(child) = child_rx.recv() {
                let exit = child
                    .wait_for_exit()
                    .map(|status| HostExit {
                        code: status.code(),
                        signal: status.signal(),
                    })
                    .unwrap_or(HostExit::UNKNOWN);
                let _ = exit_tx.send(Some(exit));
            }
        })?;
    let mut log = private_file(&prepared.launch_dir.join(STDERR_LOG_FILE))?;
    let mut secrets: Vec<_> = prepared
        .env
        .iter()
        .filter(|(name, _)| {
            !["PATH", "HOME", "PI_CODING_AGENT_DIR"]
                .iter()
                .any(|fixed| name == *fixed)
        })
        .map(|(_, value)| value.as_encoded_bytes().to_vec())
        .collect();
    secrets.extend(
        prepared
            .bridge
            .iter()
            .map(|bridge| bridge.token.as_bytes().to_vec()),
    );
    let (stderr_tx, stderr_rx) = mpsc::channel::<std::process::ChildStderr>();
    std::thread::Builder::new()
        .name("pi-host-stderr".into())
        .spawn(move || {
            if let Ok(stderr) = stderr_rx.recv() {
                copy_capped(stderr, &mut log, secrets);
                let _ = log.sync_all();
            }
        })?;

    let spawn_guard = SPAWN_LOCK.lock().unwrap_or_else(PoisonError::into_inner);
    let token_read = match &prepared.bridge {
        Some(bridge) => Some(token_pipe(bridge.token.as_bytes())?),
        None => None,
    };
    #[cfg(all(test, target_os = "linux"))]
    let token_pipe_id = match &token_read {
        Some(read) => fd_identity(read.as_raw_fd())?,
        None => (0, 0),
    };
    let token_fd = token_read.as_ref().map(AsRawFd::as_raw_fd);
    if token_fd.is_some_and(|fd| fd <= 2) {
        // The child's stdio is installed on descriptors 0-2 before the token descriptor is
        // released, so a token descriptor there would be overwritten.
        return Err(HostError::InvalidLaunch(
            "standard descriptors are closed in the module".into(),
        ));
    }
    let mut command = Command::new(
        prepared
            .node_binary
            .as_ref()
            .unwrap_or(&prepared.executable),
    );
    if prepared.node_binary.is_some() {
        command.arg(&prepared.executable);
    }
    command
        .args(&prepared.arguments)
        .current_dir(&prepared.project_dir)
        .env_clear()
        .envs(prepared.env.iter().map(|(k, v)| (k, v)))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if let (Some(bridge), Some(token_fd)) = (&prepared.bridge, token_fd) {
        command
            .env("THALAMUS_BRIDGE_URL", &bridge.url)
            // Only the descriptor number: the token itself would reach every shell the model
            // runs.
            .env(BRIDGE_TOKEN_FD_ENV, token_fd.to_string());
        // SAFETY: runs in the forked child before exec and only calls fcntl, which is
        // async-signal-safe. The module's own descriptor stays close-on-exec, so no other
        // child inherits it; only this child's copy is released across exec.
        unsafe {
            command.pre_exec(move || {
                if libc::fcntl(token_fd, libc::F_SETFD, 0) == -1 {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }
    }
    if let Some(version) = &version {
        command.env("THALAMUS_PI_VERSION", version);
    }
    let inherited: Vec<i32> = token_fd.into_iter().collect();
    let spawned = identity::OwnedChild::spawn_watched_with(
        &mut command,
        &inherited,
        identity::HostEnvironment::Clear,
    );
    // The child has its own copy now. Keeping none here means the extension's read reaches
    // end of file, and nothing in the module can read the token back.
    drop(token_read);
    drop(spawn_guard);
    let mut child = spawned?;
    let stdin = child.stdin.take();
    let stdout = child.stdout.take();
    if let Some(stderr) = child.stderr.take() {
        let _ = stderr_tx.send(stderr);
    }
    let (Some(stdin), Some(stdout)) = (stdin, stdout) else {
        return Err(abandon(
            child,
            None,
            HostError::Worker("Pi stdio was not piped".into()),
        ));
    };
    // Pi stays in the module's process group, so it does not lead a group of its own; every
    // later signal re-checks it against the identity its launch captured.
    let process = match read_identity(child.id()) {
        Ok(Some(process)) => process,
        Ok(None) => return Err(abandon(child, None, HostError::ChildExited)),
        Err(error) => return Err(abandon(child, Some(Box::new(stdin)), error)),
    };
    let stdin = match tokio::process::ChildStdin::from_std(stdin) {
        Ok(stdin) => StdinSlot::new(stdin),
        Err(error) => return Err(abandon(child, None, error.into())),
    };
    let stdout = match tokio::process::ChildStdout::from_std(stdout) {
        Ok(stdout) => stdout,
        Err(error) => return Err(abandon(child, Some(Box::new(stdin)), error.into())),
    };
    let owned = child.process();
    let record = HostRecord {
        module: MODULE.into(),
        schema: 1,
        launch: random_hex(32),
        process,
        owner: prepared.owner,
        executable: prepared.executable,
        arguments: prepared.arguments,
        working_dir: prepared.project_dir,
        session_id: prepared.session_id,
        launch_dir: prepared.launch_dir,
        agent_dir: prepared.agent_dir,
        session_dir: prepared.session_dir,
    };
    let record_path = prepared
        .inventory_dir
        .join(format!("{RECORD_PREFIX}{}.json", record.launch));
    // The record is durable before the caller sees the child, so any child a session can
    // use is one a later owner's startup sweep can find and stop.
    if let Err(error) = persist_record(&record_path, &record) {
        return Err(abandon(child, Some(Box::new(stdin)), error));
    }
    // The waiter refuses the child only if its thread panicked. The child is recorded and the
    // host keeps the launch's authority, so the ladder still stops and reaps it.
    let _ = child_tx.send(child);
    let mut exit = exit_rx.clone();
    let host = PiHost {
        record,
        owned,
        record_path,
        stdin: stdin.clone(),
        exit: exit_rx,
        stopped: false,
        stop_requested: Arc::new(AtomicBool::new(false)),
        ownership: prepared.ownership,
        #[cfg(all(test, target_os = "linux"))]
        token_pipe: token_pipe_id,
    };
    let stdio = PiStdio {
        stdin: PiStdin(stdin),
        stdout,
        exit: Box::pin(async move {
            match exit.wait_for(Option::is_some).await {
                Ok(exit) => exit.unwrap_or(HostExit::UNKNOWN),
                Err(_) => HostExit::UNKNOWN,
            }
        }),
    };
    Ok((host, stdio))
}

/// Something whose drop closes Pi's stdin (a slot closes when its last holder drops it).
trait StdinHandle: Send {}
impl StdinHandle for std::process::ChildStdin {}
impl StdinHandle for StdinSlot {}

/// Stops a child that has no durable record. Until it is reaped, its PID cannot be reused, so
/// the launch's authority suffices; the same ladder applies, stdin first, and the reap comes
/// only after the final KILL.
fn abandon(
    child: identity::OwnedChild,
    stdin: Option<Box<dyn StdinHandle>>,
    cause: HostError,
) -> HostError {
    let pid = child.id();
    let owned = child.process();
    let mut stdin = stdin;
    let had_stdin = stdin.is_some();
    let mut close = || {
        if let Some(stdin) = stdin.take() {
            drop(stdin);
        }
    };
    let close: Option<&mut dyn FnMut()> = if had_stdin { Some(&mut close) } else { None };
    let stopped = stop_ladder(
        pid,
        close,
        || Ok(owned.peek_exit()?.is_none()),
        |signal| signal_host(&owned, signal),
    );
    if stopped.is_ok() {
        let _ = kill_and_reap(&owned);
    }
    drop(child);
    cause
}

fn signal_host(owned: &identity::OwnedProcess, signal: i32) -> Result<bool, HostError> {
    Ok(identity::signal_owned_process(owned, signal)?)
}

/// The end of every stop: KILL Pi's own process while its PID is still reserved, and only then
/// reap it. Pi stays in the module's process group, so nothing here signals a group.
fn kill_and_reap(owned: &identity::OwnedProcess) -> Result<(), HostError> {
    signal_host(owned, identity::KILL)?;
    owned.reap()?;
    Ok(())
}

/// A pipe holding exactly the token, write end already closed; returns the read end. A
/// token of at most 512 bytes fits the pipe buffer, so the write never waits for a reader.
fn token_pipe(token: &[u8]) -> io::Result<OwnedFd> {
    let mut fds = [0; 2];
    #[cfg(target_os = "linux")]
    let created = unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) };
    #[cfg(not(target_os = "linux"))]
    let created = unsafe { libc::pipe(fds.as_mut_ptr()) };
    if created != 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: pipe() just returned these two descriptors and nothing else owns them.
    let (read, write) = unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) };
    #[cfg(not(target_os = "linux"))]
    for fd in [&read, &write] {
        if unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) } == -1 {
            return Err(io::Error::last_os_error());
        }
    }
    let mut write = fs::File::from(write);
    write.write_all(token)?;
    drop(write);
    Ok(read)
}

#[cfg(all(test, target_os = "linux"))]
fn fd_identity(fd: std::os::fd::RawFd) -> io::Result<(u64, u64)> {
    let mut stat: libc::stat = unsafe { std::mem::zeroed() };
    if unsafe { libc::fstat(fd, &mut stat) } != 0 {
        return Err(io::Error::last_os_error());
    }
    #[allow(clippy::unnecessary_cast)]
    Ok((stat.st_dev as u64, stat.st_ino as u64))
}

/// Mask before applying the output cap. Keep enough unread bytes to recognize a
/// secret split across pipe reads, and drain the pipe even after reaching the cap.
fn copy_capped(mut stderr: impl Read, mut log: impl Write, mut secrets: Vec<Vec<u8>>) {
    secrets.retain(|secret| !secret.is_empty());
    secrets.sort_unstable_by_key(|secret| std::cmp::Reverse(secret.len()));
    let lookahead = secrets.first().map_or(1, Vec::len);
    let mut written = 0;
    let mut buffer = [0u8; 8192];
    let mut pending = Vec::new();
    loop {
        let read = match stderr.read(&mut buffer) {
            Ok(n) => n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => break,
        };
        if written < STDERR_LOG_LIMIT {
            pending.extend_from_slice(&buffer[..read]);
            let mut at = 0;
            let mut masked = Vec::new();
            while at < pending.len() && (read == 0 || pending.len() - at >= lookahead) {
                if let Some(secret) = secrets
                    .iter()
                    .find(|secret| pending[at..].starts_with(secret))
                {
                    masked.extend_from_slice(b"[redacted]");
                    at += secret.len();
                } else {
                    masked.push(pending[at]);
                    at += 1;
                }
            }
            pending.drain(..at);
            let count = masked.len().min(STDERR_LOG_LIMIT - written);
            if log.write_all(&masked[..count]).is_err() {
                written = STDERR_LOG_LIMIT;
            } else {
                written += count;
            }
        }
        if read == 0 {
            break;
        }
    }
    let _ = log.flush();
}

/// Closes stdin, then SIGTERM, then SIGKILL, each after the previous step's grace. Pi's
/// shell tools run in their own process groups and are killed by Pi on stdin end and on
/// SIGTERM; a SIGKILL leaves them running, so it is only the last resort.
fn stop_ladder(
    pid: u32,
    close_stdin: Option<&mut dyn FnMut()>,
    mut alive: impl FnMut() -> Result<bool, HostError>,
    mut signal: impl FnMut(i32) -> Result<bool, HostError>,
) -> Result<StopStep, HostError> {
    if !alive()? {
        return Ok(StopStep::AlreadyGone);
    }
    let mut step = StopStep::AlreadyGone;
    if let Some(close) = close_stdin {
        close();
        step = StopStep::StdinClosed;
        if wait_gone(&mut alive, STDIN_GRACE)? {
            return Ok(step);
        }
    }
    if !signal(identity::TERM)? {
        return Ok(step);
    }
    if wait_gone(&mut alive, TERM_GRACE)? {
        return Ok(StopStep::Terminated);
    }
    if !signal(identity::KILL)? {
        return Ok(StopStep::Terminated);
    }
    if wait_gone(&mut alive, KILL_GRACE)? {
        return Ok(StopStep::Killed);
    }
    Err(HostError::ShutdownTimeout(pid))
}

fn wait_gone(
    alive: &mut impl FnMut() -> Result<bool, HostError>,
    grace: Duration,
) -> Result<bool, HostError> {
    let deadline = Instant::now() + grace;
    loop {
        if !alive()? {
            return Ok(true);
        }
        if Instant::now() >= deadline {
            return Ok(false);
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// The ladder for this module's own child: every signal goes through the launch's authority,
/// which re-checks Pi's identity and lapses once Pi is reaped.
fn stop_recorded(
    owned: &identity::OwnedProcess,
    record: &HostRecord,
    stdin: Option<&StdinSlot>,
) -> Result<StopStep, HostError> {
    let mut close = || {
        if let Some(stdin) = stdin {
            stdin.close();
        }
    };
    let close: Option<&mut dyn FnMut()> = if stdin.is_some() {
        Some(&mut close)
    } else {
        None
    };
    let step = stop_ladder(
        record.process.pid,
        close,
        || Ok(owned.peek_exit()?.is_none()),
        |signal| signal_host(owned, signal),
    )?;
    kill_and_reap(owned)?;
    Ok(step)
}

/// The working directory of every session header in `session_dir` carrying `session_id`,
/// read the way Pi finds a session by id: the first parseable line of each `.jsonl` file
/// directly in the directory, which must be a `session` entry. Unreadable files are not
/// sessions, as in Pi.
fn session_headers(session_dir: &Path, session_id: &str) -> Result<Vec<Option<String>>, HostError> {
    let mut found = Vec::new();
    for entry in fs::read_dir(session_dir)? {
        let path = entry?.path();
        if path.extension().and_then(|s| s.to_str()) != Some("jsonl") {
            continue;
        }
        match fs::symlink_metadata(&path) {
            Ok(metadata) if metadata.is_file() => {}
            _ => continue,
        }
        let Some(header) = read_session_header(&path) else {
            continue;
        };
        if header.get("id").and_then(|v| v.as_str()) == Some(session_id) {
            found.push(
                header
                    .get("cwd")
                    .and_then(|v| v.as_str())
                    .map(str::to_owned),
            );
        }
    }
    Ok(found)
}

/// Remove the stopped session's journals from its module-private session directory.
/// Never follows symlinks or treats an unreadable journal as proof of absence.
pub fn delete_session_history(session_dir: &Path, session_id: &str) -> Result<bool, HostError> {
    let metadata = match fs::symlink_metadata(session_dir) {
        Ok(metadata) => metadata,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(e.into()),
    };
    if !metadata.is_dir() || metadata.file_type().is_symlink() {
        return Err(HostError::InvalidLaunch("invalid session directory".into()));
    }
    let mut deleted = false;
    for entry in fs::read_dir(session_dir)? {
        let path = entry?.path();
        if path.extension().and_then(|s| s.to_str()) != Some("jsonl") {
            continue;
        }
        let metadata = fs::symlink_metadata(&path)?;
        if !metadata.is_file() || metadata.file_type().is_symlink() {
            return Err(HostError::InvalidLaunch("invalid session journal".into()));
        }
        let header = read_session_header(&path)
            .ok_or_else(|| HostError::InvalidLaunch("unreadable session journal".into()))?;
        if header["id"].as_str() == Some(session_id) {
            fs::remove_file(&path)?;
            deleted = true;
        }
    }
    thalamus_harness::files::sync_dir(session_dir)?;
    Ok(deleted)
}

fn random_hex(bytes: usize) -> String {
    let mut buffer = vec![0u8; bytes];
    rand::rngs::OsRng.fill_bytes(&mut buffer);
    buffer.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(unix)]
pub(crate) fn private_dir(path: &Path) -> Result<(), HostError> {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    fs::create_dir_all(path)?;
    let metadata = fs::symlink_metadata(path)?;
    if !metadata.is_dir() || metadata.file_type().is_symlink() {
        return Err(HostError::InvalidRecord(
            "directory is not a real directory".into(),
        ));
    }
    if metadata.uid() != current_uid()? {
        return Err(HostError::InvalidRecord("foreign directory owner".into()));
    }
    fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    Ok(())
}

#[cfg(windows)]
pub(crate) fn private_dir(path: &Path) -> Result<(), HostError> {
    broca_owner_only::create_dir_all(path)?;
    broca_owner_only::repair(path)?;
    Ok(())
}

#[cfg(unix)]
fn private_file(path: &Path) -> io::Result<fs::File> {
    use std::os::unix::fs::OpenOptionsExt;
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
}

#[cfg(windows)]
fn private_file(path: &Path) -> io::Result<fs::File> {
    broca_owner_only::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
}

fn write_private_json(path: &Path, value: &serde_json::Value) -> Result<(), HostError> {
    let mut file = private_file(path)?;
    serde_json::to_writer(&mut file, value).map_err(|e| HostError::Worker(e.to_string()))?;
    file.sync_all()?;
    Ok(())
}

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

#[derive(Default, Debug)]
pub struct SweepReport {
    /// Children launched by an earlier module instance whose owner is gone. Recovery has no
    /// launch authority over them, so they are reported and left running with their records.
    pub orphans: Vec<identity::RecoveryReport>,
    /// Records whose process no longer exists, deleted.
    pub removed: usize,
    /// Records from other modules or users, malformed or unreadable records, and records
    /// whose process identity no longer matches are kept without signalling anything.
    pub refused: Vec<PathBuf>,
}

/// Reports this module's identity-matching children whose recorded owner is gone, and removes
/// records of children already gone; never signals. Also runs before every launch; a live
/// owner keeps its records to itself.
pub async fn sweep(inventory_dir: PathBuf) -> Result<SweepReport, HostError> {
    tokio::task::spawn_blocking(move || sweep_sync(&inventory_dir))
        .await
        .map_err(|e| HostError::Worker(e.to_string()))?
}

fn is_our_record(path: &Path, record: &HostRecord) -> bool {
    let session_dir = record.session_dir.to_str();
    let in_session_dir =
        |file: &String| Path::new(file).parent() == Some(record.session_dir.as_path());
    // A module launch names its session directory, then the session by id or file.
    let launched = session_dir.is_some()
        && record.arguments.iter().map(String::as_str).take(4).eq([
            "--mode",
            "rpc",
            "--session-dir",
            session_dir.unwrap_or_default(),
        ])
        && (record.arguments.get(4).map(String::as_str) == Some("--session-id")
            && record.arguments.get(5) == Some(&record.session_id)
            || record.arguments.get(4).map(String::as_str) == Some("--session")
                && record.arguments.get(5).is_some_and(in_session_dir));
    // A hosted head names only its session file.
    let head =
        record
            .arguments
            .iter()
            .map(String::as_str)
            .take(3)
            .eq(["--mode", "rpc", "--session"])
            && record.arguments.get(3).is_some_and(in_session_dir);
    record.module == MODULE
        && record.schema == 1
        && record.launch.len() == 64
        && record.launch.bytes().all(|b| b.is_ascii_hexdigit())
        && path.file_name().and_then(|s| s.to_str())
            == Some(format!("{RECORD_PREFIX}{}.json", record.launch).as_str())
        && record.process.uid == current_uid().unwrap_or(u32::MAX)
        && record.owner.uid == record.process.uid
        && record.process.pid > 1
        && record.executable.is_absolute()
        && record.working_dir.is_absolute()
        && record.launch_dir.is_absolute()
        && record.agent_dir == record.launch_dir.join("agent")
        && record.session_dir.is_absolute()
        && valid_session_id(&record.session_id)
        && (launched || head)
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
            use std::os::unix::fs::MetadataExt;
            let metadata = fs::symlink_metadata(&path)?;
            if !metadata.is_file()
                || metadata.file_type().is_symlink()
                || metadata.len() > 16 * 1024
            {
                return Err(HostError::InvalidRecord(
                    "record must be a small regular file".into(),
                ));
            }
            if metadata.uid() != current_uid()? {
                return Err(HostError::InvalidRecord("foreign record owner".into()));
            }
            serde_json::from_slice(&fs::read(&path)?)
                .map_err(|e| HostError::InvalidRecord(e.to_string()))
        })();
        let Ok(record) = record else {
            report.refused.push(path);
            continue;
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
        // signal this Pi. Report it; a person can stop it from the kept record.
        report
            .orphans
            .push(identity::report_recovery(MODULE, &path, &record.process));
    }
    Ok(report)
}

#[cfg(test)]
pub(crate) mod tests;
