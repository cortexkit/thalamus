//! The headless Claude Code process for one session: isolated launch, durable identity and stop.
//! Admission of `system:init` belongs to the runner; `start` records the child before returning it.
//! Managed machine policy still applies despite `--setting-sources=`; admission must refuse or
//! explicitly document that policy tier. A last-resort SIGKILL can leave separate shell groups
//! alive, so production tool policy must replace those shells or inventory them separately.

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::fmt;
use std::fs::{self, OpenOptions};
use std::future::Future;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::{ExitStatus, Stdio};
use std::time::{Duration, Instant};
use tokio::io::AsyncReadExt;
use tokio::process::{ChildStdin, ChildStdout, Command};
use uuid::Uuid;

pub use identity::ProcessIdentity;
use thalamus_harness::process_identity as identity;

pub const ACCEPTED: &[&str] = &["2.1.291"];
const MODULE: &str = "thalamus-harness-claude";
const RECORD_PREFIX: &str = "claude-";
const STDIN_GRACE: Duration = Duration::from_secs(5);
const TERM_GRACE: Duration = Duration::from_secs(5);
const KILL_GRACE: Duration = Duration::from_secs(2);
const VERSION_GRACE: Duration = Duration::from_secs(10);
const DUMMY_API_KEY: &str = "thalamus-dummy-not-an-upstream-credential";

#[derive(Clone, Debug)]
pub enum SessionStart {
    New(Uuid),
    Resume(Uuid),
}
impl SessionStart {
    pub fn id(&self) -> Uuid {
        match self {
            Self::New(id) | Self::Resume(id) => *id,
        }
    }
}

/// Opaque identity for this module instance, not an upstream API key. This host always sends
/// a dummy API key; upstream credential substitution is a gateway responsibility, not a
/// launch option. No provider-secret input is exposed here.
#[derive(Clone)]
pub struct LaunchCredential {
    instance_token: String,
}
impl LaunchCredential {
    pub fn opaque_instance(instance_token: String) -> Result<Self, HostError> {
        if instance_token.is_empty() || instance_token.chars().any(char::is_whitespace) {
            return Err(HostError::InvalidLaunch("invalid instance token".into()));
        }
        Ok(Self { instance_token })
    }
}
impl fmt::Debug for LaunchCredential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("LaunchCredential([opaque])")
    }
}

#[derive(Clone)]
pub struct LaunchPlan {
    pub executable: PathBuf,
    pub project_root: PathBuf,
    /// Module-owned directory, never the operator's Claude configuration directory.
    pub data_dir: PathBuf,
    pub session: SessionStart,
    pub model: String,
    pub mod_dir: PathBuf,
    pub mcp_config: Value,
    pub settings: Value,
    pub disallowed_tools: Vec<String>,
    pub append_system_prompt: Option<String>,
    pub gateway_url: String,
    pub credential: LaunchCredential,
}

#[derive(Debug)]
pub enum HostError {
    Io(io::Error),
    InvalidLaunch(String),
    InvalidRecord(String),
    VersionRefused(String),
    MissingSession(PathBuf),
    IdentityMismatch(u32),
    ChildExited,
    StartupTimeout,
    ShutdownTimeout(u32),
    ActiveSession(Uuid),
    SweepRefused(Vec<PathBuf>),
    UnsupportedPlatform,
    Worker(String),
}
impl fmt::Display for HostError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for HostError {}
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

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProcessRecord {
    pub module: String,
    pub schema: u32,
    pub launch: Uuid,
    pub process: ProcessIdentity,
    pub owner: ProcessIdentity,
    pub executable: PathBuf,
    pub working_dir: PathBuf,
    pub session_id: Uuid,
    pub launch_dir: PathBuf,
    pub config_dir: PathBuf,
    pub arguments: Vec<String>,
}

pub type ExitFuture = Pin<Box<dyn Future<Output = io::Result<ExitStatus>> + Send>>;
pub struct HostChild {
    pub stdin: ChildStdin,
    pub stdout: ChildStdout,
    pub exit: ExitFuture,
    pub record: ProcessRecord,
    /// The only authority to signal Claude Code's process group; it lapses when the child is
    /// reaped, which happens only at the end of [`stop`] or [`stop_process`].
    pub group: identity::OwnedProcess,
}

struct Prepared {
    executable: PathBuf,
    project_root: PathBuf,
    launch_dir: PathBuf,
    config_dir: PathBuf,
    inventory_dir: PathBuf,
    arguments: Vec<String>,
    env: BTreeMap<String, String>,
    session_id: Uuid,
}

/// The same cwd slug used by Claude Code 2.1.291 to locate its persisted session JSONL.
pub fn session_file(config_dir: &Path, project_root: &Path, id: Uuid) -> PathBuf {
    let slug: String = project_root
        .to_string_lossy()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect();
    config_dir
        .join("projects")
        .join(slug)
        .join(format!("{id}.jsonl"))
}

/// Sweeps before opening a session, probes the pinned version under the private environment,
/// and persists the process record before any caller can admit or write to the child.
pub async fn start(plan: LaunchPlan) -> Result<HostChild, HostError> {
    start_with_config(plan, None).await
}

/// Worker transcripts live directly in the declared Astrocyte root, while launch files
/// and the process inventory remain under the harness module's data directory.
pub async fn start_worker(plan: LaunchPlan, config: PathBuf) -> Result<HostChild, HostError> {
    let parent = plan.data_dir.join("claude-workers").canonicalize()?;
    if !config.is_absolute()
        || config.canonicalize()? != config
        || config.parent() != Some(parent.as_path())
    {
        return Err(HostError::InvalidLaunch(
            "worker config outside module data".into(),
        ));
    }
    start_with_config(plan, Some(config)).await
}

async fn start_with_config(
    plan: LaunchPlan,
    config: Option<PathBuf>,
) -> Result<HostChild, HostError> {
    validate(&plan)?;
    let report = sweep(plan.data_dir.join("processes")).await?;
    if !report.refused.is_empty() {
        return Err(HostError::SweepRefused(report.refused));
    }
    let prepared = prepare_with_config(&plan, config)?;
    check_version(&prepared).await?;
    spawn(prepared).await
}

fn validate(plan: &LaunchPlan) -> Result<(), HostError> {
    current_uid()?;
    for path in [
        &plan.executable,
        &plan.project_root,
        &plan.data_dir,
        &plan.mod_dir,
    ] {
        if !path.is_absolute() {
            return Err(HostError::InvalidLaunch(
                "launch paths must be absolute".into(),
            ));
        }
    }
    if !plan.project_root.is_dir() || !plan.mod_dir.is_dir() {
        return Err(HostError::InvalidLaunch(
            "project and mod must be directories".into(),
        ));
    }
    if plan.model.is_empty()
        || plan.model.starts_with('-')
        || !plan.gateway_url.starts_with("http://127.0.0.1:")
    {
        return Err(HostError::InvalidLaunch(
            "model or loopback gateway is invalid".into(),
        ));
    }
    if !plan.settings.as_object().is_some_and(|settings| {
        settings.keys().all(|key| {
            matches!(
                key.as_str(),
                "permissions" | "disableBundledSkills" | "enabledPlugins"
            )
        })
    }) {
        return Err(HostError::InvalidLaunch(
            "only permissions and isolation flag settings may be supplied".into(),
        ));
    }
    if !plan.mcp_config.is_object() {
        return Err(HostError::InvalidLaunch(
            "MCP config must be an object".into(),
        ));
    }
    Ok(())
}

#[cfg(all(test, target_os = "linux"))]
fn prepare(plan: &LaunchPlan) -> Result<Prepared, HostError> {
    prepare_with_config(plan, None)
}

fn prepare_with_config(plan: &LaunchPlan, config: Option<PathBuf>) -> Result<Prepared, HostError> {
    private_dir(&plan.data_dir)?;
    let inventory_dir = plan.data_dir.join("processes");
    private_dir(&inventory_dir)?;
    for entry in fs::read_dir(&inventory_dir)? {
        let path = entry?.path();
        if path.extension().is_some_and(|ext| ext == "json") {
            let record: ProcessRecord = serde_json::from_slice(&fs::read(path)?)
                .map_err(|e| HostError::InvalidRecord(e.to_string()))?;
            if record.session_id == plan.session.id() {
                return Err(HostError::ActiveSession(record.session_id));
            }
        }
    }
    let claude_dir = plan.data_dir.join("claude");
    private_dir(&claude_dir)?;
    let config_dir = config.unwrap_or_else(|| claude_dir.join("config"));
    private_dir(&config_dir)?;
    if matches!(plan.session, SessionStart::Resume(_)) {
        let path = session_file(&config_dir, &plan.project_root, plan.session.id());
        if !fs::symlink_metadata(&path).is_ok_and(|m| m.is_file() && !m.file_type().is_symlink()) {
            return Err(HostError::MissingSession(path));
        }
    }
    let session_dir = claude_dir.join(plan.session.id().to_string());
    private_dir(&session_dir)?;
    // Each launch gets new files, so resume never truncates files another process might read.
    let launch_dir = session_dir.join(Uuid::new_v4().to_string());
    private_dir(&launch_dir)?;
    private_dir(&launch_dir.join("home"))?;
    private_dir(&launch_dir.join("tmp"))?;
    // Claude Code writes type metadata into inline plugins. A private copy keeps source mods
    // immutable and keeps concurrent launches from writing into each other's plugin trees.
    let mod_dir = launch_dir.join("mod");
    copy_mod(&plan.mod_dir, &mod_dir)?;
    let settings_path = launch_dir.join("settings.json");
    let mut settings = plan.settings.clone();
    settings["disableBundledSkills"] = json!(true);
    settings["enabledPlugins"] = json!({
        "cc-plugin-agents-md@builtin": false,
        "cc-plugin-plugin-authoring@builtin": false
    });
    write_private_json(&settings_path, &settings)?;
    let mcp_path = launch_dir.join("mcp.json");
    write_private_json(&mcp_path, &plan.mcp_config)?;
    Ok(Prepared {
        executable: plan.executable.clone(),
        project_root: plan.project_root.clone(),
        arguments: arguments(plan, &mod_dir, &settings_path, &mcp_path),
        env: private_env(plan, &launch_dir, &config_dir),
        launch_dir,
        config_dir,
        inventory_dir,
        session_id: plan.session.id(),
    })
}

fn arguments(plan: &LaunchPlan, mod_dir: &Path, settings: &Path, mcp: &Path) -> Vec<String> {
    let mut args = vec![
        "--output-format".into(),
        "stream-json".into(),
        "--verbose".into(),
        "--input-format".into(),
        "stream-json".into(),
        "--permission-prompt-tool".into(),
        "stdio".into(),
        "--model".into(),
        plan.model.clone(),
        "--setting-sources=".into(),
        "--strict-mcp-config".into(),
        "--plugin-dir".into(),
        mod_dir.to_string_lossy().into_owned(),
        "--settings".into(),
        settings.to_string_lossy().into_owned(),
        "--mcp-config".into(),
        mcp.to_string_lossy().into_owned(),
    ];
    if !plan.disallowed_tools.is_empty() {
        args.extend(["--disallowedTools".into(), plan.disallowed_tools.join(",")]);
    }
    if let Some(prompt) = &plan.append_system_prompt {
        args.extend(["--append-system-prompt".into(), prompt.clone()]);
    }
    args.extend([
        if matches!(plan.session, SessionStart::Resume(_)) {
            "--resume"
        } else {
            "--session-id"
        }
        .into(),
        plan.session.id().to_string(),
    ]);
    args
}

fn private_env(plan: &LaunchPlan, launch: &Path, config: &Path) -> BTreeMap<String, String> {
    BTreeMap::from([
        ("PATH".into(), "/usr/bin:/bin:/usr/sbin:/sbin".into()),
        (
            "HOME".into(),
            launch.join("home").to_string_lossy().into_owned(),
        ),
        (
            "CLAUDE_CONFIG_DIR".into(),
            config.to_string_lossy().into_owned(),
        ),
        (
            "TMPDIR".into(),
            launch.join("tmp").to_string_lossy().into_owned(),
        ),
        ("ANTHROPIC_BASE_URL".into(), plan.gateway_url.clone()),
        ("ANTHROPIC_API_KEY".into(), DUMMY_API_KEY.into()),
        (
            "ANTHROPIC_CUSTOM_HEADERS".into(),
            format!("x-ck-instance: {}", plan.credential.instance_token),
        ),
        ("CLAUDE_CODE_ENABLE_FUNCTION_HOOKS".into(), "1".into()),
        ("CLAUDE_CODE_SUBPROCESS_ENV_SCRUB".into(), "1".into()),
        // Disable deferred tool search so tools supplied by the module stay visible to the model.
        ("ENABLE_TOOL_SEARCH".into(), "false".into()),
        ("DISABLE_TELEMETRY".into(), "1".into()),
        ("DISABLE_AUTOUPDATER".into(), "1".into()),
        (
            "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC".into(),
            "1".into(),
        ),
    ])
}

pub fn parse_version(output: &str) -> Option<&str> {
    output.trim().strip_suffix(" (Claude Code)")
}

async fn check_version(prepared: &Prepared) -> Result<(), HostError> {
    let mut probe = Command::new(&prepared.executable);
    probe
        .arg("--version")
        .current_dir(prepared.launch_dir.join("home"))
        .env_clear()
        .envs(&prepared.env)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    let output = tokio::time::timeout(VERSION_GRACE, async {
        let mut child = identity::OwnedAsyncChild::spawn_watched_with(
            &mut probe,
            &[],
            identity::HostEnvironment::Clear,
        )?;
        let mut stdout = child.stdout.take().ok_or(HostError::ChildExited)?;
        let mut bytes = Vec::new();
        let (status, _) = tokio::try_join!(child.wait(), stdout.read_to_end(&mut bytes))?;
        Ok::<_, HostError>((status, bytes))
    })
    .await
    .map_err(|_| HostError::StartupTimeout)??;
    let text = String::from_utf8_lossy(&output.1);
    if !output.0.success() || !parse_version(&text).is_some_and(|v| ACCEPTED.contains(&v)) {
        return Err(HostError::VersionRefused(text.trim().into()));
    }
    Ok(())
}

async fn spawn(prepared: Prepared) -> Result<HostChild, HostError> {
    let owner = read_identity(std::process::id())?.ok_or(HostError::ChildExited)?;
    let mut command = Command::new(&prepared.executable);
    command
        .args(&prepared.arguments)
        .current_dir(&prepared.project_root)
        .env_clear()
        .envs(&prepared.env)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    let mut child = identity::OwnedAsyncChild::spawn_watched_with(
        &mut command,
        &[],
        identity::HostEnvironment::Clear,
    )?;
    let pid = child.id().ok_or(HostError::ChildExited)?;
    // Claude Code stays in the module's process group, so it does not lead a group of its own;
    // every later signal re-checks it against the identity its launch captured.
    let process = match read_identity(pid) {
        Ok(Some(process)) => process,
        result => {
            return Err(abandon(child, result.err().unwrap_or(HostError::ChildExited)).await);
        }
    };
    let record = ProcessRecord {
        module: MODULE.into(),
        schema: 1,
        launch: Uuid::new_v4(),
        process,
        owner,
        executable: prepared.executable,
        working_dir: prepared.project_root,
        session_id: prepared.session_id,
        launch_dir: prepared.launch_dir,
        config_dir: prepared.config_dir,
        arguments: prepared.arguments,
    };
    let path = record_path(&prepared.inventory_dir, &record);
    if let Err(error) = persist_record(&path, &record) {
        return Err(abandon(child, error).await);
    }
    let (Some(stdin), Some(stdout)) = (child.stdin.take(), child.stdout.take()) else {
        return Err(abandon(child, HostError::ChildExited).await);
    };
    // The waiter is independent of the exit future: dropping a caller's stream still removes
    // the record once the child exits. It only observes the exit; the stop reaps the child
    // after its last group signal. An owner crash leaves the durable record for the next
    // startup sweep to report.
    let group = child.process();
    let waiter = tokio::spawn(async move {
        let status = child.wait_for_exit().await?;
        remove_record(&path).map_err(io::Error::other)?;
        Ok(status)
    });
    let exit = Box::pin(async move { waiter.await.map_err(io::Error::other)? });
    Ok(HostChild {
        stdin,
        stdout,
        exit,
        record,
        group,
    })
}

/// Stops a child that was never admitted: stdin close, TERM, then KILL to its group, and only
/// then the reap. The child is still unreaped throughout, so its group number is still ours
/// even if the initial kernel identity read failed.
async fn abandon(mut child: identity::OwnedAsyncChild, error: HostError) -> HostError {
    let group = child.process();
    drop(child.stdin.take());
    if tokio::time::timeout(STDIN_GRACE, child.wait_for_exit())
        .await
        .is_err()
    {
        let _ = signal_group(&group, identity::TERM);
        if tokio::time::timeout(TERM_GRACE, child.wait_for_exit())
            .await
            .is_err()
        {
            let _ = signal_group(&group, identity::KILL);
        }
    }
    let _ = signal_group(&group, identity::KILL);
    let _ = child.wait().await;
    error
}

fn signal_group(group: &identity::OwnedProcess, signal: i32) -> Result<bool, HostError> {
    Ok(identity::signal_owned_process(group, signal)?)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StopStep {
    AlreadyGone,
    StdinClosed,
    Terminated,
    Killed,
}

/// Closing stdin gives Claude Code a chance to clean up its tool groups. SIGKILL is last:
/// shell tools have separate groups and cannot be recovered by killing only the CLI group.
pub async fn stop(child: HostChild) -> Result<StopStep, HostError> {
    let HostChild {
        stdin,
        stdout,
        exit,
        record,
        group,
    } = child;
    drop(stdin);
    drop(stdout);
    let step = tokio::task::spawn_blocking(move || stop_recorded(&group, &record, true))
        .await
        .map_err(|e| HostError::Worker(e.to_string()))??;
    exit.await?;
    Ok(step)
}

/// The ladder for this module's own child: every group signal goes through the launch's
/// authority, which re-checks the leader's identity and lapses once the leader is reaped. The
/// last step KILLs whatever is left of the group, and only then is the leader reaped.
fn stop_recorded(
    group: &identity::OwnedProcess,
    record: &ProcessRecord,
    stdin_closed: bool,
) -> Result<StopStep, HostError> {
    let step = stop_ladder(
        record.process.pid,
        stdin_closed,
        || Ok(group.peek_exit()?.is_none()),
        |signal| signal_group(group, signal),
        STDIN_GRACE,
        TERM_GRACE,
    )?;
    signal_group(group, identity::KILL)?;
    group.reap()?;
    Ok(step)
}

/// The session actor owns standard input and output. After cancelling that actor, stop the
/// child with EOF, then TERM, then KILL, through the launch's group authority.
pub async fn stop_process(
    group: identity::OwnedProcess,
    record: ProcessRecord,
    stdin_closed: bool,
) -> Result<StopStep, HostError> {
    tokio::task::spawn_blocking(move || stop_recorded(&group, &record, stdin_closed))
        .await
        .map_err(|e| HostError::Worker(e.to_string()))?
}

fn stop_ladder(
    pid: u32,
    stdin_closed: bool,
    mut alive: impl FnMut() -> Result<bool, HostError>,
    mut signal: impl FnMut(i32) -> Result<bool, HostError>,
    stdin_grace: Duration,
    term_grace: Duration,
) -> Result<StopStep, HostError> {
    if !alive()? {
        return Ok(StopStep::AlreadyGone);
    }
    if stdin_closed && wait_gone(&mut alive, stdin_grace)? {
        return Ok(StopStep::StdinClosed);
    }
    if !signal(identity::TERM)? {
        return Ok(StopStep::AlreadyGone);
    }
    if wait_gone(&mut alive, term_grace)? {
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

#[derive(Default, Debug)]
pub struct SweepReport {
    /// Children launched by an earlier module instance whose owner is gone. Recovery has no
    /// launch authority over them, so they are reported and left running with their records.
    pub orphans: Vec<identity::RecoveryReport>,
    /// Records whose process no longer exists, deleted.
    pub removed: usize,
    /// Unsafe or unreadable records are retained, never used as signalling authority.
    pub refused: Vec<PathBuf>,
}

pub async fn sweep(inventory_dir: PathBuf) -> Result<SweepReport, HostError> {
    tokio::task::spawn_blocking(move || sweep_sync(&inventory_dir))
        .await
        .map_err(|e| HostError::Worker(e.to_string()))?
}

fn is_our_record(path: &Path, record: &ProcessRecord) -> bool {
    record.module == MODULE
        && record.schema == 1
        && path.file_name() == record_path(path.parent().unwrap(), record).file_name()
        && record.process.uid == current_uid().unwrap_or(u32::MAX)
        && record.owner.uid == record.process.uid
        && record.process.pid > 1
        && record.process.pid == record.process.group
        && record.executable.is_absolute()
        && record.working_dir.is_absolute()
        && record.config_dir.is_absolute()
        && record.launch_dir.is_absolute()
        && record.arguments.iter().map(String::as_str).take(5).eq([
            "--output-format",
            "stream-json",
            "--verbose",
            "--input-format",
            "stream-json",
        ])
}

fn sweep_sync(inventory_dir: &Path) -> Result<SweepReport, HostError> {
    current_uid()?;
    if !inventory_dir.exists() {
        return Ok(SweepReport::default());
    }
    private_dir(inventory_dir)?;
    let mut report = SweepReport::default();
    for entry in fs::read_dir(inventory_dir)? {
        let path = entry?.path();
        let name = path.file_name().unwrap().to_string_lossy();
        if !name.starts_with(RECORD_PREFIX) || !name.ends_with(".json") {
            continue;
        }
        let record = (|| -> Result<ProcessRecord, HostError> {
            use std::os::unix::fs::MetadataExt;
            let metadata = fs::symlink_metadata(&path)?;
            if !metadata.is_file()
                || metadata.file_type().is_symlink()
                || metadata.len() > 64 * 1024
                || metadata.uid() != current_uid()?
            {
                return Err(HostError::InvalidRecord(
                    "record must be a small owned regular file".into(),
                ));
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
        match read_identity(record.process.pid) {
            Ok(None) => {
                remove_record(&path)?;
                report.removed += 1;
                continue;
            }
            Ok(Some(process)) if process == record.process => {}
            _ => {
                report.refused.push(path);
                continue;
            }
        }
        match read_identity(record.owner.pid) {
            Ok(Some(owner)) if owner == record.owner => continue,
            Err(_) => {
                report.refused.push(path);
                continue;
            }
            _ => {}
        }
        // The owner is gone, and with it the unreaped child that was the only authority to
        // signal this host's group. Report it; a person can stop it from the kept record.
        report
            .orphans
            .push(identity::report_recovery(MODULE, &path, &record.process));
    }
    Ok(report)
}

fn private_dir(path: &Path) -> Result<(), HostError> {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    // Reject symlink ancestors too: otherwise a private launch could write into an operator's
    // configuration through a module data path that only appears to be private.
    for ancestor in path.ancestors() {
        if let Ok(metadata) = fs::symlink_metadata(ancestor) {
            if metadata.file_type().is_symlink() {
                return Err(HostError::InvalidLaunch(
                    "private directory traverses a symlink".into(),
                ));
            }
        }
    }
    fs::create_dir_all(path)?;
    let metadata = fs::symlink_metadata(path)?;
    if !metadata.is_dir() || metadata.uid() != current_uid()? {
        return Err(HostError::InvalidLaunch(
            "private directory is not owned".into(),
        ));
    }
    fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    Ok(())
}

fn private_file(path: &Path) -> io::Result<fs::File> {
    use std::os::unix::fs::OpenOptionsExt;
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
}
fn write_private_json(path: &Path, value: &Value) -> Result<(), HostError> {
    let mut file = private_file(path)?;
    serde_json::to_writer(&mut file, value).map_err(|e| HostError::InvalidLaunch(e.to_string()))?;
    file.sync_all()?;
    Ok(())
}
fn copy_mod(source: &Path, dest: &Path) -> Result<(), HostError> {
    use std::os::unix::fs::PermissionsExt;
    private_dir(dest)?;
    for entry in fs::read_dir(source)? {
        let entry = entry?;
        let metadata = fs::symlink_metadata(entry.path())?;
        let target = dest.join(entry.file_name());
        if metadata.is_dir() {
            copy_mod(&entry.path(), &target)?
        } else if metadata.is_file() {
            let mut output = private_file(&target)?;
            io::copy(&mut fs::File::open(entry.path())?, &mut output)?;
            if metadata.permissions().mode() & 0o111 != 0 {
                fs::set_permissions(&target, fs::Permissions::from_mode(0o700))?;
            }
        } else {
            return Err(HostError::InvalidLaunch(
                "mod contains a symlink or special file".into(),
            ));
        }
    }
    Ok(())
}
fn record_path(inventory: &Path, record: &ProcessRecord) -> PathBuf {
    inventory.join(format!("{RECORD_PREFIX}{}.json", record.launch))
}
fn persist_record(path: &Path, record: &ProcessRecord) -> Result<(), HostError> {
    let temporary = path.with_extension("pending");
    let mut file = private_file(&temporary)?;
    serde_json::to_writer(&mut file, record)
        .map_err(|e| HostError::InvalidRecord(e.to_string()))?;
    file.write_all(b"\n")?;
    file.sync_all()?;
    fs::rename(&temporary, path)?;
    fs::File::open(path.parent().unwrap())?.sync_all()?;
    Ok(())
}
fn remove_record(path: &Path) -> Result<(), HostError> {
    match fs::remove_file(path) {
        Ok(()) => {
            fs::File::open(path.parent().unwrap())?.sync_all()?;
            Ok(())
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e.into()),
    }
}

#[cfg(test)]
mod tests;
