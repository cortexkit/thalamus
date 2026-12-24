//! Prepares Pi RPC launches for a holder, which owns the child and its stdin.
//!
//! For a hosted head, the holder completes the inventory record with the child and
//! owner identities. The startup sweep leaves live owners alone, reports orphans without
//! signalling them, and removes records of processes that are gone.

use std::ffi::OsString;
use std::fmt;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::time::Duration;

use rand::RngCore;
use serde::{Deserialize, Serialize};
use thalamus_harness::process_identity::{self as identity, ProcessIdentity};

use crate::session_file::read_header as read_session_header;

/// Deadline for preparing a held Pi launch.
const STARTUP_BUDGET: Duration = Duration::from_secs(30);
const MODULE: &str = "thalamus-harness-pi";
const RECORD_PREFIX: &str = "pi-host-";
const STDERR_LOG_FILE: &str = "pi.stderr";
const STDERR_LOG_LIMIT: usize = 1024 * 1024;
/// Where a hosted head's previous stderr is kept when it starts again, so the output of
/// the run that just ended survives one restart.
const PREVIOUS_STDERR_LOG_FILE: &str = "pi.stderr.previous";

#[derive(Debug)]
pub enum HostError {
    UnsupportedPlatform,
    Io(io::Error),
    InvalidLaunch(String),
    /// The hosted head’s selected session file is missing.
    SessionGone(String),
    StartupTimeout,
    IdentityMismatch(u32),
    InvalidRecord(String),
    Worker(String),
}

impl fmt::Display for HostError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsupportedPlatform => write!(f, "Pi host lifecycle is unsupported here"),
            Self::Io(e) => write!(f, "Pi host I/O: {e}"),
            Self::InvalidLaunch(e) => write!(f, "invalid Pi launch: {e}"),
            Self::SessionGone(id) => write!(f, "Pi session {id:?} has no session file"),
            Self::StartupTimeout => write!(f, "Pi startup exceeded its 30 second budget"),
            Self::IdentityMismatch(pid) => write!(f, "refusing to signal ambiguous process {pid}"),
            Self::InvalidRecord(e) => write!(f, "invalid Pi process record: {e}"),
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
fn current_uid() -> Result<identity::ProcessOwner, HostError> {
    Ok(identity::current_uid()?)
}
fn read_identity(pid: u32) -> Result<Option<ProcessIdentity>, HostError> {
    Ok(identity::read_identity(pid)?)
}

/// Inventory record read by the head launch sweep.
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

/// Variables a hosted head's environment sets itself, which [`HeadLaunch::env`] may not
/// replace.
#[cfg(unix)]
pub const HEAD_FIXED_ENV: &[&str] = &["PATH", "HOME", "PI_CODING_AGENT_DIR"];
#[cfg(windows)]
pub const HEAD_FIXED_ENV: &[&str] = &[
    "PATH",
    "HOME",
    "PI_CODING_AGENT_DIR",
    "USERPROFILE",
    "SystemRoot",
    "TEMP",
    "TMP",
];

#[cfg(unix)]
pub fn owns_head_env(name: &str) -> bool {
    HEAD_FIXED_ENV.contains(&name)
}

#[cfg(windows)]
pub fn owns_head_env(name: &str) -> bool {
    HEAD_FIXED_ENV
        .iter()
        .any(|fixed| fixed.eq_ignore_ascii_case(name))
}

#[cfg(windows)]
pub const WINDOWS_PI_ENTRY_HINT: &str = "expected Pi's npm CLI JavaScript entry (node_modules/@earendil-works/pi-coding-agent/dist/bundle/cli.js), not a shell shim";

#[cfg(windows)]
pub fn is_windows_pi_entry(path: &Path) -> bool {
    path.extension()
        .and_then(|ext| ext.to_str())
        .is_some_and(|ext| ext.eq_ignore_ascii_case("js"))
}
/// Prefixes [`HeadLaunch::env`] may not use. The Thalamus extension reads a variable with
/// either prefix as a launch descriptor and takes its module-launched path instead of
/// attaching as a head (`pi-extension/thalamus/index.ts`).
const HEAD_REFUSED_ENV_PREFIXES: &[&str] = &["THALAMUS_BRIDGE_", "THALAMUS_PI_"];

/// A person's own Pi session, run without a terminal as a long-lived head.
///
/// It differs from a module launch in what Pi reads, not in how the child is owned:
/// Pi resumes the person's session file with the head's own agent folder
/// (`<head_dir>/agent`, made with the person's Pi settings) and loads exactly the
/// extensions named here after `--no-extensions`. Nothing is written into the agent
/// folder, and no bridge token is passed: the Thalamus extension finds the module through
/// the head discovery file named in `env`, as it does in a person's terminal. The child
/// is still owned through its stdin pipe, recorded in `inventory_dir` before
/// the holder reports readiness, and stopped by closing stdin before sending signals.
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

/// A hosted head's launch prepared for a holder to start. The holder runs [`Self::executable`] with exactly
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
    /// Where Pi's stderr is kept, capped at `stderr_limit` bytes; the previous run's is
    /// kept beside it.
    pub stderr_log: PathBuf,
    pub stderr_limit: usize,
    pub inventory_path: PathBuf,
    /// Pi's [`HostRecord`] without `process` and `owner`, which the holder fills in.
    pub inventory_record: serde_json::Value,
}

/// Resolve and check a hosted head's launch, including an inventory sweep, without starting
/// a child. Every variable must be UTF-8, since the holder takes its launch as JSON.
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
    let (executable, arguments) = (prepared.executable, prepared.arguments);
    #[cfg(windows)]
    let (executable, arguments) = held_command(executable, &prepared.node_dir, arguments)?;
    let launch = random_hex(32);
    let inventory_path = prepared
        .inventory_dir
        .join(format!("{RECORD_PREFIX}{launch}.json"));
    let inventory_record = serde_json::json!({
        "module": MODULE,
        "schema": 1,
        "launch": launch,
        "executable": executable,
        "arguments": arguments,
        "working_dir": prepared.project_dir,
        "session_id": prepared.session_id,
        "launch_dir": prepared.launch_dir,
        "agent_dir": prepared.agent_dir,
        "session_dir": prepared.session_dir,
    });
    Ok(HeldHeadLaunch {
        executable,
        arguments,
        env,
        working_dir: prepared.project_dir,
        session_file,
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
            #[cfg(windows)]
            let (executable, arguments) = held_command(executable, &node_dir, arguments)?;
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
        if owns_head_env(name) {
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
    read_identity(std::process::id())?.ok_or_else(|| {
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
        executable,
        #[cfg(windows)]
        node_dir,
        inventory_dir,
        project_dir,
        launch_dir,
        agent_dir,
        session_dir,
        session_id,
        arguments,
        env,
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

#[cfg(windows)]
fn held_command(
    executable: PathBuf,
    node_dir: &Path,
    mut arguments: Vec<String>,
) -> Result<(PathBuf, Vec<String>), HostError> {
    if !is_windows_pi_entry(&executable) {
        return Err(HostError::InvalidLaunch(WINDOWS_PI_ENTRY_HINT.into()));
    }
    let entry = executable
        .into_os_string()
        .into_string()
        .map_err(|_| HostError::InvalidLaunch("Pi's CLI JavaScript path must be UTF-8".into()))?;
    arguments.insert(0, entry);
    let node = fs::canonicalize(node_dir.join("node.exe"))?;
    if !node.is_file() {
        return Err(HostError::InvalidLaunch("node.exe is not a file".into()));
    }
    Ok((node, arguments))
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
    #[cfg(unix)]
    let path = {
        let mut path = node_dir.as_os_str().to_owned();
        if path.to_string_lossy().contains(':') {
            return Err(HostError::InvalidLaunch(
                "Node directory must not contain ':'".into(),
            ));
        }
        path.push(":/usr/bin:/bin");
        path
    };
    #[cfg(windows)]
    let system_root = std::env::var_os("SystemRoot");
    #[cfg(windows)]
    let path = std::env::join_paths(
        std::iter::once(node_dir.to_path_buf()).chain(
            system_root
                .as_ref()
                .map(|root| Path::new(root).join("System32")),
        ),
    )
    .map_err(|error| HostError::InvalidLaunch(error.to_string()))?;
    #[cfg(windows)]
    let profile = home.as_os_str().to_owned();
    let mut env: Vec<(OsString, OsString)> = vec![
        ("PATH".into(), path),
        ("HOME".into(), home.into_os_string()),
        (
            "PI_CODING_AGENT_DIR".into(),
            agent_dir.as_os_str().to_owned(),
        ),
        // Node then also trusts the computer's own certificate list, which a company network
        // or an antivirus program that opens encrypted connections needs.
        ("NODE_USE_SYSTEM_CA".into(), "1".into()),
    ];
    #[cfg(windows)]
    {
        env.extend(["USERPROFILE", "TEMP", "TMP"].map(|key| (key.into(), profile.clone())));
        if let Some(root) = system_root {
            env.push(("SystemRoot".into(), root));
        }
    }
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

/// Canonical paths, arguments and environment for a hosted head.
struct Prepared {
    executable: PathBuf,
    #[cfg(windows)]
    node_dir: PathBuf,
    inventory_dir: PathBuf,
    project_dir: PathBuf,
    launch_dir: PathBuf,
    agent_dir: PathBuf,
    session_dir: PathBuf,
    session_id: String,
    arguments: Vec<String>,
    env: Vec<(OsString, OsString)>,
}
fn random_hex(bytes: usize) -> String {
    let mut buffer = vec![0u8; bytes];
    rand::rngs::OsRng.fill_bytes(&mut buffer);
    buffer.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(unix)]
fn private_dir(path: &Path) -> Result<(), HostError> {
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
fn private_dir(path: &Path) -> Result<(), HostError> {
    broca_owner_only::create_dir_all(path)?;
    broca_owner_only::repair(path)?;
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

fn is_our_record(path: &Path, record: &HostRecord) -> bool {
    #[cfg(unix)]
    let owner_matches = record.process.uid == current_uid().unwrap_or(u32::MAX);
    #[cfg(windows)]
    let owner_matches = current_uid().is_ok_and(|uid| record.process.uid == uid);
    #[cfg(unix)]
    let arguments = &record.arguments[..];
    #[cfg(windows)]
    let Some(arguments) = record
        .arguments
        .split_first()
        .filter(|(entry, _)| {
            let entry = Path::new(entry);
            entry.is_absolute() && is_windows_pi_entry(entry)
        })
        .map(|(_, arguments)| arguments)
    else {
        return false;
    };
    let session_dir = record.session_dir.to_str();
    let in_session_dir =
        |file: &String| Path::new(file).parent() == Some(record.session_dir.as_path());
    // A module launch names its session directory, then the session by id or file.
    let launched = session_dir.is_some()
        && arguments.iter().map(String::as_str).take(4).eq([
            "--mode",
            "rpc",
            "--session-dir",
            session_dir.unwrap_or_default(),
        ])
        && (arguments.get(4).map(String::as_str) == Some("--session-id")
            && arguments.get(5) == Some(&record.session_id)
            || arguments.get(4).map(String::as_str) == Some("--session")
                && arguments.get(5).is_some_and(in_session_dir));
    // A hosted head names only its session file.
    let head = arguments
        .iter()
        .map(String::as_str)
        .take(3)
        .eq(["--mode", "rpc", "--session"])
        && arguments.get(3).is_some_and(in_session_dir);
    record.module == MODULE
        && record.schema == 1
        && record.launch.len() == 64
        && record.launch.bytes().all(|b| b.is_ascii_hexdigit())
        && path.file_name().and_then(|s| s.to_str())
            == Some(format!("{RECORD_PREFIX}{}.json", record.launch).as_str())
        && owner_matches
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
            #[cfg(unix)]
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
            #[cfg(unix)]
            if metadata.uid() != current_uid()? {
                return Err(HostError::InvalidRecord("foreign record owner".into()));
            }
            #[cfg(windows)]
            broca_owner_only::validate(&path)?;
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

#[cfg(all(test, unix))]
pub(crate) mod tests;
