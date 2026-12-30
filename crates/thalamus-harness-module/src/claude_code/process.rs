//! The headless Claude Code process for one session: its private folder, its command line
//! and environment, the version check, and starting and stopping it.
//!
//! Claude Code runs as `claude -p` over stream-json with nothing of the machine's own
//! setup: an environment built from nothing but the session's private HOME, XDG and
//! config folders, and its model requests sent to the module's gateway with a secret of
//! this launch as their API key (the gateway knows the launch by it and sends the
//! account's credential on, so Claude Code never holds a real one). It offers the model
//! only the plan's tools, from the module's MCP server, under the plan's system text.
//! Every flag below was checked against `claude --help` of 2.1.318.
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
#[cfg(unix)]
use std::process::Stdio;
use std::time::Duration;
use thalamus_harness::process_identity as identity;
use tokio::io::AsyncReadExt;

#[cfg(unix)]
pub use thalamus_harness::process_identity::OwnedAsyncChild as Child;
#[cfg(unix)]
pub use tokio::process::{ChildStdin, ChildStdout};
#[cfg(windows)]
pub(crate) mod windows;
#[cfg(windows)]
pub use windows::{Child, ChildStdin, ChildStdout};

/// The Claude Code version staged for new installs.
pub const PINNED_VERSION: &str = "2.1.358";

/// Releases whose journal and stream-json shapes the host understands. Keep the last
/// release accepted so the executable alone can be swapped back.
pub const SUPPORTED_VERSIONS: &[&str] = &[
    "2.1.330",
    "2.1.331",
    "2.1.332",
    "2.1.335",
    "2.1.336",
    "2.1.337",
    "2.1.341",
    "2.1.346",
    "2.1.347",
    "2.1.348",
    "2.1.349",
    "2.1.350",
    "2.1.351",
    "2.1.352",
    "2.1.353",
    "2.1.354",
    "2.1.355",
    "2.1.356",
    "2.1.357",
    PINNED_VERSION,
];

/// How long `claude --version` may take.
const VERSION_GRACE: Duration = Duration::from_secs(20);
const VERSION_STDOUT_LIMIT: u64 = 64 * 1024;

/// Everything one start of a session's process needs.
#[derive(Clone, Debug)]
pub struct Spec {
    pub executable: PathBuf,
    /// The session's private folder: the home, temp and Claude Code config
    /// folder all live under it, and it outlives the process so `--resume` finds the
    /// session file again.
    pub folder: PathBuf,
    /// The project the session works in: the process's working directory.
    pub project: PathBuf,
    pub session: uuid::Uuid,
    /// Continue the session file Claude Code already wrote, rather than start one.
    pub resume: bool,
    pub resume_interrupted_turn: bool,
    /// The gateway sends the chat's requests as its compaction view has them.
    pub viewed: bool,
    pub model: String,
    /// The plan's system text, which replaces Claude Code's own system prompt. It reaches
    /// Claude Code in a file of the session's private folder ([`system_prompt_file`]),
    /// never on the command line, which any local user can read and whose length the
    /// system caps.
    pub system: String,
    /// The MCP configuration naming the module's MCP server. It carries the session's
    /// token, so it too goes in a private file ([`mcp_config_file`]).
    pub mcp_config: Value,
    /// The `--allowedTools` rules: the tools Claude Code may call unasked. The host allows
    /// every tool of the module's MCP server ([`super::tool_names::SERVER_RULE`]).
    pub allowed_tools: Vec<String>,
    /// The mod Claude Code loads (`--plugin-dir`), when there is one.
    pub plugin: Option<PathBuf>,
    /// The loopback address of the module's gateway (`ANTHROPIC_BASE_URL`).
    pub gateway: String,
    /// This launch's secret, Claude Code's API key: the gateway takes a request only
    /// with the secret of the session it names, and never sends it upstream.
    pub launch_secret: String,
}

// Crate split compatibility: use the stored path helpers from the runner when Claude Code is a crate.
pub use crate::runner::store::claude_paths::{config_dir, session_folder};

/// The file a start's MCP configuration is written to (`--mcp-config`), readable by this
/// user alone.
pub fn mcp_config_file(folder: &Path) -> PathBuf {
    folder.join("mcp-config.json")
}

/// The file a start's system text is written to (`--system-prompt-file`), readable by
/// this user alone.
pub fn system_prompt_file(folder: &Path) -> PathBuf {
    folder.join("system-prompt.txt")
}

/// The environment variable naming the session's run selection file
/// ([`run_selection_file`]) to the module's mod, whose `turn.step` hook reads it.
pub const RUN_SELECTION_ENV: &str = "THALAMUS_RUN_SELECTION";

/// The file holding the model and effort of the session's newest run, which the host
/// rewrites before each run's prompt goes to stdin and the mod's `turn.step` hook reads on
/// every model request ([`write_run_selection`]). Readable by this user alone.
pub fn run_selection_file(folder: &Path) -> PathBuf {
    folder.join("run-selection.json")
}

/// Replace the session's run selection file with `selection`. The file is written beside
/// its place and then renamed into it, so the hook never reads half of one.
pub fn write_run_selection(folder: &Path, selection: &Value) -> std::io::Result<()> {
    let path = run_selection_file(folder);
    let written = folder.join("run-selection.json.new");
    write_private(&written, selection.to_string().as_bytes())?;
    std::fs::rename(&written, &path)
}

/// Write `bytes` to `path`, readable and writable by this user alone.
pub(crate) fn write_private(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    #[cfg(unix)]
    let mut options = std::fs::OpenOptions::new();
    #[cfg(windows)]
    let mut options = broca_owner_only::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
        options.mode(0o600);
        let mut file = options.open(path)?;
        // A file an earlier start left keeps its own mode; it is narrowed all the same.
        file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
        file.write_all(bytes)
    }
    #[cfg(windows)]
    options.open(path)?.write_all(bytes)
}

/// Where Claude Code keeps a project's session journal.
pub fn session_file(folder: &Path, project: &Path, session: uuid::Uuid) -> PathBuf {
    let project = project.to_string_lossy();
    #[cfg(windows)]
    let project = ordinary_windows_path(&project);
    config_dir(folder)
        .join("projects")
        .join(project_slug(&project))
        .join(format!("{session}.jsonl"))
}

#[cfg(any(test, windows))]
pub(crate) fn ordinary_windows_path(path: &str) -> std::borrow::Cow<'_, str> {
    // Rust canonicalizes Windows paths to the verbatim spelling. Claude Code
    // names its journal from the ordinary drive or UNC spelling of the working directory.
    if let Some(unc) = path.strip_prefix(r"\\?\UNC\") {
        return format!(r"\\{unc}").into();
    }
    let ordinary = path.strip_prefix(r"\\?\").filter(|path| {
        matches!(
            path.as_bytes(),
            [b'A'..=b'Z' | b'a'..=b'z', b':', b'\\', ..]
        )
    });
    ordinary.unwrap_or(path).into()
}

fn project_slug(project: &str) -> String {
    const SLUG_PREFIX: usize = 200;
    // The CLI's JavaScript replacement and signed hash both use UTF-16 code units.
    let mut slug: String = project
        .encode_utf16()
        .take(SLUG_PREFIX)
        .map(|unit| match unit {
            48..=57 | 65..=90 | 97..=122 => char::from(unit as u8),
            _ => '-',
        })
        .collect();
    if project.encode_utf16().nth(SLUG_PREFIX).is_some() {
        let mut hash = project
            .encode_utf16()
            .fold(0i32, |hash, unit| {
                hash.wrapping_mul(31).wrapping_add(i32::from(unit))
            })
            .unsigned_abs();
        let mut digits = Vec::new();
        loop {
            digits.push(char::from_digit(hash % 36, 36).unwrap());
            hash /= 36;
            if hash == 0 {
                break;
            }
        }
        slug.push('-');
        slug.extend(digits.into_iter().rev());
    }
    slug
}

impl Spec {
    /// Claude Code's arguments for this start.
    pub fn arguments(&self) -> Vec<String> {
        let mut args: Vec<String> = [
            "-p",
            "--input-format",
            "stream-json",
            "--output-format",
            "stream-json",
            "--verbose",
            // No built-in tool: the plan's tools come from the module's MCP server alone.
            "--tools",
            "",
            "--strict-mcp-config",
            // No settings from the project's folder or the user's: a repository's own
            // `.claude/settings.json` must not add hooks or permissions to the session.
            "--setting-sources",
            "",
        ]
        .map(str::to_owned)
        .to_vec();
        args.extend([
            "--mcp-config".to_owned(),
            mcp_config_file(&self.folder).to_string_lossy().into_owned(),
            "--system-prompt-file".to_owned(),
            system_prompt_file(&self.folder)
                .to_string_lossy()
                .into_owned(),
            // A tool call nobody allowed is refused, never asked about.
            "--permission-mode".to_owned(),
            "dontAsk".to_owned(),
        ]);
        if let Some(plugin) = &self.plugin {
            args.extend([
                "--plugin-dir".to_owned(),
                plugin.to_string_lossy().into_owned(),
            ]);
        }
        if !self.allowed_tools.is_empty() {
            // One comma-separated value: the option takes a list, and a value of its own
            // per name would swallow the next option's argument.
            args.extend(["--allowedTools".to_owned(), self.allowed_tools.join(",")]);
        }
        args.extend(["--model".to_owned(), self.model.clone()]);
        args.extend([
            if self.resume {
                "--resume"
            } else {
                "--session-id"
            }
            .to_owned(),
            self.session.to_string(),
        ]);
        args
    }

    /// Write the files the command line names: the MCP configuration and the system text.
    pub fn write_launch_files(&self) -> std::io::Result<()> {
        write_private(
            &mcp_config_file(&self.folder),
            self.mcp_config.to_string().as_bytes(),
        )?;
        write_private(&system_prompt_file(&self.folder), self.system.as_bytes())
    }

    /// Claude Code's whole environment for this start.
    pub fn environment(&self) -> BTreeMap<String, String> {
        let mut env = environment(&self.folder);
        env.insert("ANTHROPIC_BASE_URL".to_owned(), self.gateway.clone());
        env.insert("ANTHROPIC_API_KEY".to_owned(), self.launch_secret.clone());
        // The MCP server already lists the plan's tools. A provider refusal is not
        // helped by trying again without deferred tools or without earlier thinking.
        env.insert("ENABLE_TOOL_SEARCH".into(), "false".into());
        env.insert(
            "CLAUDE_CODE_DISABLE_REPLAYED_THINKING_PROBE".into(),
            "1".into(),
        );
        if self.viewed {
            // Claude Code refuses a request that it takes for too long, before anything is sent.
            // It counts the messages in its own file. A view leaves out or shortens many of
            // them, so a chat that has just moved here could never send its first message. The
            // provider refuses what really is too long, and a new view follows that.
            env.insert(
                "CLAUDE_CODE_BLOCKING_LIMIT_OVERRIDE".into(),
                "1000000000".into(),
            );
        }
        if self.resume && self.resume_interrupted_turn {
            env.insert("CLAUDE_CODE_RESUME_INTERRUPTED_TURN".into(), "1".into());
            // Thalamus limits how long a cut run waits for restart. Claude Code
            // must not impose a second limit based on the age of the transcript.
            env.insert(
                "CLAUDE_CODE_RESUME_INTERRUPTED_TURN_MAX_AGE_MS".into(),
                "0".into(),
            );
        }
        env
    }
}

/// The environment Claude Code runs under in `folder`, before a launch's gateway and
/// secret: nothing from the module's own, only the private folders and the switches that
/// keep Claude Code from compacting, updating or reporting anything, and what the
/// module's MCP server needs for the plan's tools to reach the model whole.
pub fn environment(folder: &Path) -> BTreeMap<String, String> {
    let path = |p: PathBuf| p.to_string_lossy().into_owned();
    let mut env = BTreeMap::from([
        ("CLAUDE_CONFIG_DIR".to_owned(), path(config_dir(folder))),
        // Where the mod reads each run's model and effort ([`run_selection_file`]).
        (
            RUN_SELECTION_ENV.to_owned(),
            path(run_selection_file(folder)),
        ),
        // Claude Code never compacts on its own: a compaction it ran itself would rewrite
        // the history the runner holds. `/compact` stays a command, so the host can write
        // the runner's compaction markers through it. A person's `/compact` never reaches
        // it as one: the host escapes a prompt Claude Code would take for a command
        // ([`super::stream::prompt_text`]). `DISABLE_COMPACT` would turn the runner's
        // `/compact` line into text the model reads instead.
        ("DISABLE_AUTO_COMPACT".to_owned(), "1".to_owned()),
        // Write the request journal whatever Claude Code's own feature flags say: the
        // session's history is read from it.
        ("CLAUDE_CODE_ELEGANT_MEADOW".to_owned(), "1".to_owned()),
        ("DISABLE_AUTOUPDATER".to_owned(), "1".to_owned()),
        ("DISABLE_TELEMETRY".to_owned(), "1".to_owned()),
        ("DISABLE_ERROR_REPORTING".to_owned(), "1".to_owned()),
        (
            "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC".to_owned(),
            "1".to_owned(),
        ),
        // A company's policy for Claude Code counts before this environment. With this
        // switch Claude Code takes no provider, address or key from it, so a policy that
        // the module's own check doesn't find can't send a chat elsewhere.
        (
            "CLAUDE_CODE_PROVIDER_MANAGED_BY_HOST".to_owned(),
            "1".to_owned(),
        ),
    ]);
    // A policy may also name a proxy for the company's network. The module's gateway and MCP
    // server are on this computer, and the gateway uses the proxy itself where one is needed.
    // Windows takes both spellings for one name, and starts no program that is given it twice.
    env.insert("NO_PROXY".to_owned(), "127.0.0.1".to_owned());
    #[cfg(not(windows))]
    env.insert("no_proxy".to_owned(), "127.0.0.1".to_owned());
    #[cfg(unix)]
    env.extend([
        ("PATH".to_owned(), "/usr/local/bin:/usr/bin:/bin".to_owned()),
        ("LANG".to_owned(), "C.UTF-8".to_owned()),
    ]);
    #[cfg(windows)]
    windows::set_system_environment(&mut env);
    env.extend(private_directories(folder).map(|(name, dir)| (name.to_owned(), path(dir))));
    env.extend(
        super::mcp::ENVIRONMENT
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned())),
    );
    env
}

#[cfg(unix)]
fn private_directories(folder: &Path) -> [(&'static str, PathBuf); 7] {
    let home = folder.join("home");
    [
        ("HOME", home.clone()),
        ("XDG_CONFIG_HOME", home.join(".config")),
        ("XDG_DATA_HOME", home.join(".local/share")),
        ("XDG_STATE_HOME", home.join(".local/state")),
        ("XDG_CACHE_HOME", home.join(".cache")),
        ("TMPDIR", folder.join("tmp")),
        // Claude Code on macOS keeps its own files (the copies of a prompt's images
        // among them) under `/tmp/claude-<uid>` whatever TMPDIR says, unless this names
        // another folder. The image notes then name a path in the session's folder, which
        // the image-note rule takes out (`journal::image_note`).
        ("CLAUDE_CODE_TMPDIR", folder.join("tmp")),
    ]
}

#[cfg(windows)]
fn private_directories(folder: &Path) -> [(&'static str, PathBuf); 6] {
    let home = folder.join("home");
    [
        ("USERPROFILE", home.clone()),
        ("APPDATA", home.join("AppData").join("Roaming")),
        ("LOCALAPPDATA", home.join("AppData").join("Local")),
        ("TEMP", folder.join("tmp")),
        ("TMP", folder.join("tmp")),
        ("CLAUDE_CODE_TMPDIR", folder.join("tmp")),
    ]
}

/// Make `folder` and the folders Claude Code is pointed at, readable by this user alone.
pub fn prepare_folder(folder: &Path) -> std::io::Result<()> {
    for dir in [folder.to_path_buf()]
        .into_iter()
        .chain(private_directories(folder).map(|(_, dir)| dir))
        .chain([config_dir(folder)])
    {
        #[cfg(unix)]
        std::fs::create_dir_all(&dir)?;
        #[cfg(windows)]
        {
            broca_owner_only::create_dir_all(&dir)?;
            broca_owner_only::repair(&dir)?;
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700))?;
        }
    }
    Ok(())
}

/// What `claude --version` prints for a version: `2.1.318 (Claude Code)`.
pub fn parse_version(output: &str) -> Option<&str> {
    output.trim().strip_suffix(" (Claude Code)")
}

/// Refuse `executable` unless it is one of [`SUPPORTED_VERSIONS`], asked under the same
/// private environment the sessions run under (in `folder`).
pub async fn check_version(executable: &Path, folder: &Path) -> Result<&'static str, String> {
    prepare_folder(folder).map_err(|error| format!("Claude Code's folder: {error}"))?;
    let output = tokio::time::timeout(VERSION_GRACE, probe_version(executable, folder))
        .await
        .map_err(|_| "claude --version didn't answer".to_owned())?
        .map_err(|error| error.to_string())?;
    let text = String::from_utf8_lossy(&output.1);
    match SUPPORTED_VERSIONS
        .iter()
        .copied()
        .find(|&v| Some(v) == parse_version(&text))
    {
        Some(version) if output.0.success() => Ok(version),
        _ => Err(format!(
            "{} is not a supported Claude Code version ({}, it says {:?})",
            executable.display(),
            SUPPORTED_VERSIONS.join(" or "),
            text.trim()
        )),
    }
}

pub(crate) async fn move_version(
    executable: &Path,
    folder: &Path,
) -> Result<String, crate::runner::program_refusal::NoProgram> {
    use crate::runner::program_refusal::NoProgram;
    prepare_folder(folder)
        .map_err(|error| NoProgram::NoAnswer(format!("Claude Code's folder: {error}")))?;
    if executable.is_absolute()
        && !executable
            .try_exists()
            .map_err(|error| NoProgram::NoAnswer(error.to_string()))?
    {
        return Err(NoProgram::NotInstalled);
    }
    let (status, stdout) = tokio::time::timeout(VERSION_GRACE, probe_version(executable, folder))
        .await
        .map_err(|_| NoProgram::NoAnswer("claude --version didn't answer".into()))?
        .map_err(|error| match error.kind() {
            std::io::ErrorKind::InvalidData => NoProgram::Broken(error.to_string()),
            _ => NoProgram::NoAnswer(error.to_string()),
        })?;
    parse_version(&String::from_utf8_lossy(&stdout))
        .filter(|version| status.success() && !version.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| NoProgram::Broken("claude --version did not report a version".into()))
}

#[cfg(unix)]
async fn probe_version(
    executable: &Path,
    folder: &Path,
) -> std::io::Result<(std::process::ExitStatus, Vec<u8>)> {
    let mut probe = tokio::process::Command::new(executable);
    probe
        .arg("--version")
        .current_dir(folder)
        .env_clear()
        .envs(environment(folder))
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    let mut child = Child::spawn_watched_with(&mut probe, &[], identity::HostEnvironment::Clear)
        .map_err(std::io::Error::other)?;
    let mut stdout = child
        .stdout
        .take()
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "no stdout"))?;
    read_version_output(child.wait(), &mut stdout).await
}

#[cfg(windows)]
async fn probe_version(
    executable: &Path,
    folder: &Path,
) -> std::io::Result<(std::process::ExitStatus, Vec<u8>)> {
    let (child, stdin, mut stdout) = windows::spawn(
        executable,
        ["--version"],
        folder,
        environment(folder),
        |_| Ok(()),
    )
    .map_err(std::io::Error::other)?;
    drop(stdin);
    read_version_output(child.wait(), &mut stdout).await
}

async fn read_version_output(
    wait: impl std::future::Future<Output = std::io::Result<std::process::ExitStatus>>,
    stdout: &mut ChildStdout,
) -> std::io::Result<(std::process::ExitStatus, Vec<u8>)> {
    let mut bytes = Vec::new();
    let read = async {
        stdout
            .take(VERSION_STDOUT_LIMIT + 1)
            .read_to_end(&mut bytes)
            .await?;
        if bytes.len() as u64 > VERSION_STDOUT_LIMIT {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "claude --version exceeded 64 KiB of stdout",
            ));
        }
        Ok(())
    };
    let (status, ()) = tokio::try_join!(wait, read)?;
    Ok((status, bytes))
}

/// A started Claude Code: its stdin and stdout, and the authority to stop it.
pub struct Started {
    pub stdin: ChildStdin,
    pub stdout: ChildStdout,
    #[cfg(unix)]
    pub process: identity::OwnedProcess,
    /// Waits for the process to exit and reaps it.
    pub child: Child,
}

/// Start Claude Code under the module's containment, recording its exact identity before it
/// is let go to run. A later launch must prove that process is gone ([`earlier_launch`]).
/// The Unix supervisor or the Windows job stops the child if the module dies.
pub fn start(spec: &Spec) -> Result<Started, String> {
    prepare_folder(&spec.folder).map_err(|error| format!("Claude Code's folder: {error}"))?;
    spec.write_launch_files()
        .map_err(|error| format!("Claude Code's launch files: {error}"))?;
    start_owned(spec)
}

#[cfg(unix)]
fn start_owned(spec: &Spec) -> Result<Started, String> {
    let mut command = tokio::process::Command::new(&spec.executable);
    command
        .args(spec.arguments())
        .current_dir(&spec.project)
        .env_clear()
        .envs(spec.environment())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        // Stderr can contain a launch credential or other private data from the child.
        .stderr(Stdio::null());
    let options = identity::WatchOptions {
        // When the supervisor stops Claude Code itself (the module died), it lists what
        // Claude Code started here; those processes are never signalled.
        stop_report: Some(stop_report_file(&spec.folder)),
        keeper: false,
    };
    let mut child = Child::spawn_watched_recorded(
        &mut command,
        &[],
        identity::HostEnvironment::Clear,
        &options,
        |launched| record_before_release(&spec.folder, launched),
    )
    .map_err(|error| format!("starting Claude Code: {error}"))?;
    let (Some(stdin), Some(stdout)) = (child.stdin.take(), child.stdout.take()) else {
        let _ = child.start_kill();
        return Err("Claude Code's stdio wasn't piped".into());
    };
    Ok(Started {
        stdin,
        stdout,
        process: child.process(),
        child,
    })
}

#[cfg(windows)]
fn start_owned(spec: &Spec) -> Result<Started, String> {
    let (child, stdin, stdout) = windows::spawn(
        &spec.executable,
        spec.arguments(),
        &spec.project,
        spec.environment(),
        |launched| record_before_release(&spec.folder, launched),
    )
    .map_err(|error| format!("starting Claude Code: {error}"))?;
    Ok(Started {
        stdin,
        stdout,
        child,
    })
}

fn record_before_release(
    folder: &Path,
    launched: &identity::ProcessIdentity,
) -> std::io::Result<()> {
    #[cfg(target_os = "linux")]
    #[cfg(test)]
    tests::launch_point("before_record", launched);
    record_launch(folder, launched)?;
    #[cfg(target_os = "linux")]
    #[cfg(test)]
    tests::launch_point("after_record", launched);
    Ok(())
}

/// How long a stop waits after each step: closing stdin (Claude Code ends a headless
/// session when its input ends), then a polite signal, then a forced one.
pub const STOP_GRACE: Duration = Duration::from_secs(5);

/// The file naming the session's last launched Claude Code: its pid and start time, written
/// before that process was let go to run ([`start`]).
pub fn launch_record_file(folder: &Path) -> PathBuf {
    folder.join("launch-identity.json")
}

/// What the last stop of the session's Claude Code found it had started: its direct
/// children before each signal, which no stop signals.
#[cfg(unix)]
pub fn stop_report_file(folder: &Path) -> PathBuf {
    folder.join("stop-report.json")
}

/// The launch record's shape. `version` lets a later build read an earlier build's record.
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct LaunchRecord {
    version: u32,
    process: identity::ProcessIdentity,
}

/// Write `launched` as the session's last launch, durably: under a temporary name, synced,
/// renamed into place and the folder synced, readable by this user alone.
pub(crate) fn record_launch(
    folder: &Path,
    launched: &identity::ProcessIdentity,
) -> std::io::Result<()> {
    let bytes = serde_json::to_vec(&LaunchRecord {
        version: 1,
        process: launched.clone(),
    })?;
    let path = launch_record_file(folder);
    let partial = folder.join(format!(".launch-identity.json.{}", std::process::id()));
    {
        use std::io::Write;
        #[cfg(unix)]
        let mut options = std::fs::OpenOptions::new();
        #[cfg(windows)]
        let mut options = broca_owner_only::OpenOptions::new();
        options.write(true).create(true).truncate(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&partial)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
    }
    std::fs::rename(&partial, &path)?;
    thalamus_harness::files::sync_dir(folder)
}

/// The session's last launched Claude Code, as [`start`] recorded it: `None` when no
/// launch was ever recorded. A record that can't be read is an error, never taken for none:
/// the process it named may still run.
pub fn earlier_launch(folder: &Path) -> Result<Option<identity::ProcessIdentity>, String> {
    let path = launch_record_file(folder);
    let bytes = match std::fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(format!("{}: {error}", path.display())),
    };
    let record: LaunchRecord =
        serde_json::from_slice(&bytes).map_err(|error| format!("{}: {error}", path.display()))?;
    if record.version != 1 {
        return Err(format!(
            "{}: launch record version {} is not one this build reads",
            path.display(),
            record.version
        ));
    }
    Ok(Some(record.process))
}

/// The stop report the module writes when it stops Claude Code itself, in the shape the
/// supervisor writes its own (`thalamus-host-supervisor`'s `stop_report`): Claude Code's
/// direct children before each signal, which are only reported.
#[cfg(unix)]
pub struct StopReport {
    path: PathBuf,
    host: u32,
    phases: Vec<Value>,
}

#[cfg(unix)]
impl StopReport {
    pub fn new(folder: &Path, host: u32) -> Self {
        Self {
            path: stop_report_file(folder),
            host,
            phases: Vec::new(),
        }
    }

    /// List `host`'s direct children as `phase` and rewrite the report. Answers what was
    /// found, so the caller can log it; a scan or write that fails is logged, never fatal.
    pub fn record(
        &mut self,
        host: &identity::ProcessIdentity,
        phase: &str,
    ) -> Vec<identity::ProcessIdentity> {
        let children = identity::direct_children(host).unwrap_or_else(|error| {
            tracing::warn!(target: "claude_code", pid = host.pid, %error, "Claude Code's children couldn't be listed");
            Vec::new()
        });
        self.phases.push(serde_json::json!({
            "phase": phase,
            "children": children.iter().map(|child| serde_json::json!({
                "pid": child.pid,
                "start": child.start,
                "group": child.group,
                "uid": child.uid,
                "leads_group": child.group == child.pid,
            })).collect::<Vec<_>>(),
        }));
        let report = serde_json::json!({
            "version": 1,
            "host": {"pid": self.host},
            "phases": self.phases,
        });
        let partial = self
            .path
            .with_file_name(format!(".stop-report.json.{}", std::process::id()));
        let written = write_private(&partial, format!("{report}\n").as_bytes())
            .and_then(|()| std::fs::rename(&partial, &self.path));
        if let Err(error) = written {
            tracing::warn!(target: "claude_code", path = %self.path.display(), %error, "Claude Code's stop report wasn't written");
        }
        children
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use serde_json::json;

    fn spec(resume: bool) -> Spec {
        Spec {
            executable: "/opt/claude".into(),
            folder: "/data/claude-code/sessions/s".into(),
            project: "/work/project".into(),
            session: uuid::Uuid::nil(),
            resume,
            resume_interrupted_turn: false,
            viewed: false,
            model: "claude-haiku-5-5".into(),
            system: "You are the plan runner.".into(),
            mcp_config: json!({"mcpServers": {"thalamus": {"type": "http", "url": "http://127.0.0.1:1/mcp",
                "headers": {"x-thalamus-session-token": "token-0123"}}}}),
            allowed_tools: vec!["mcp__thalamus__echo".into(), "mcp__thalamus__read".into()],
            plugin: Some("/data/claude-code/mod".into()),
            gateway: "http://127.0.0.1:4100".into(),
            launch_secret: "thalamus-launch-0123".into(),
        }
    }

    #[test]
    fn the_command_line_offers_only_the_plan() {
        let args = spec(false).arguments();
        let joined = args.join("\u{1}");
        for expected in [
            "-p",
            "--input-format\u{1}stream-json",
            "--output-format\u{1}stream-json",
            "--verbose",
            "--tools\u{1}\u{1}--strict-mcp-config\u{1}--setting-sources\u{1}\u{1}",
            "--permission-mode\u{1}dontAsk",
            "--plugin-dir\u{1}/data/claude-code/mod",
            "--allowedTools\u{1}mcp__thalamus__echo,mcp__thalamus__read",
            "--model\u{1}claude-haiku-5-5",
            "--session-id\u{1}00000000-0000-0000-0000-000000000000",
        ] {
            assert!(joined.contains(expected), "{expected:?} in {args:?}");
        }
        for (flag, file) in [
            ("--system-prompt-file", "system-prompt.txt"),
            ("--mcp-config", "mcp-config.json"),
        ] {
            let value = args.windows(2).find(|pair| pair[0] == flag).unwrap();
            assert_eq!(
                Path::new(&value[1]),
                Path::new(&format!("/data/claude-code/sessions/s/{file}"))
            );
        }
        let resumed = spec(true).arguments();
        assert!(resumed
            .join(" ")
            .contains("--resume 00000000-0000-0000-0000-000000000000"));
        assert!(!resumed.contains(&"--session-id".to_owned()));
    }

    /// The command line, which any local user can read, carries neither the session's MCP
    /// token nor the plan's system text: both go in files of the session's private folder,
    /// readable by this user alone.
    #[test]
    fn the_command_line_carries_neither_the_token_nor_the_system_text() {
        let dir = tempfile::tempdir().unwrap();
        let spec = Spec {
            folder: dir.path().join("s"),
            ..spec(false)
        };
        let args = spec.arguments().join(" ");
        assert!(!args.contains("token-0123"), "{args}");
        assert!(!args.contains("You are the plan runner."), "{args}");
        prepare_folder(&spec.folder).unwrap();
        spec.write_launch_files().unwrap();
        let config: Value =
            serde_json::from_slice(&std::fs::read(mcp_config_file(&spec.folder)).unwrap()).unwrap();
        assert_eq!(config, spec.mcp_config);
        assert_eq!(
            std::fs::read_to_string(system_prompt_file(&spec.folder)).unwrap(),
            "You are the plan runner."
        );
        #[cfg(unix)]
        for file in [
            mcp_config_file(&spec.folder),
            system_prompt_file(&spec.folder),
        ] {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&file).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600, "{}", file.display());
        }
    }

    /// A shell script at `dir/name` running `body`, standing in for Claude Code.
    #[cfg(unix)]
    pub(crate) fn script(dir: &Path, name: &str, body: &str) -> PathBuf {
        let path = dir.join(name);
        thalamus_harness::test_support::write_executable(
            &path,
            format!("#!/bin/sh\n{body}\n").as_bytes(),
        )
        .unwrap();
        path
    }

    /// Start a spec whose executable was published by [`script`].
    #[cfg(unix)]
    pub(crate) async fn start_script(spec: &Spec) -> Started {
        start(spec).unwrap_or_else(|error| panic!("{error}"))
    }

    /// A spec starting `executable` with `dir` as its folder and project.
    #[cfg(unix)]
    pub(crate) fn script_spec(dir: &Path, executable: PathBuf) -> Spec {
        Spec {
            executable,
            folder: dir.join("folder"),
            project: dir.to_path_buf(),
            ..spec(false)
        }
    }

    #[test]
    fn the_environment_is_built_from_nothing() {
        let env = spec(false).environment();
        #[cfg(unix)]
        let platform = [
            ("HOME", "home"),
            ("TMPDIR", "tmp"),
            ("CLAUDE_CODE_TMPDIR", "tmp"),
        ];
        #[cfg(windows)]
        let platform = [
            ("USERPROFILE", "home"),
            ("APPDATA", "home/AppData/Roaming"),
            ("LOCALAPPDATA", "home/AppData/Local"),
            ("TEMP", "tmp"),
            ("TMP", "tmp"),
            ("CLAUDE_CODE_TMPDIR", "tmp"),
        ];
        for (name, file) in platform.into_iter().chain([
            ("CLAUDE_CONFIG_DIR", "config"),
            (RUN_SELECTION_ENV, "run-selection.json"),
        ]) {
            assert_eq!(
                Path::new(&env[name]),
                Path::new(&format!("/data/claude-code/sessions/s/{file}")),
                "{name}"
            );
        }
        // What keeps a company's policy from sending the session's requests elsewhere.
        for (name, value) in [
            ("CLAUDE_CODE_PROVIDER_MANAGED_BY_HOST", "1"),
            ("NO_PROXY", "127.0.0.1"),
            #[cfg(unix)]
            ("no_proxy", "127.0.0.1"),
        ] {
            assert_eq!(env[name], value, "{name}");
        }
        #[cfg(windows)]
        for name in env.keys() {
            let same = |other: &&String| other.eq_ignore_ascii_case(name);
            assert_eq!(env.keys().filter(same).count(), 1, "{name}");
        }
        #[cfg(unix)]
        assert!(Path::new(&env["XDG_CONFIG_HOME"]).starts_with("/data/claude-code/sessions/s/home"));
        assert_eq!(env["ANTHROPIC_BASE_URL"], "http://127.0.0.1:4100");
        assert_eq!(env["ENABLE_TOOL_SEARCH"], "false");
        assert_eq!(env["CLAUDE_CODE_DISABLE_REPLAYED_THINKING_PROBE"], "1");
        // Claude Code never compacts by itself, and `/compact` stays a command for the
        // host's markers: `DISABLE_COMPACT` would turn the marker line into model text.
        assert_eq!(env["DISABLE_AUTO_COMPACT"], "1");
        assert!(!env.contains_key("DISABLE_COMPACT"));
        assert_eq!(env["CLAUDE_CODE_ELEGANT_MEADOW"], "1");
        // Claude Code's own length check counts the messages of its file. It stays on for a chat
        // without a view, whose requests hold just those messages.
        let limit = "CLAUDE_CODE_BLOCKING_LIMIT_OVERRIDE";
        assert!(!env.contains_key(limit));
        let viewed = Spec {
            viewed: true,
            ..spec(false)
        };
        assert_eq!(viewed.environment()[limit], "1000000000");
        assert_eq!(env["DISABLE_AUTOUPDATER"], "1");
        assert_eq!(env["ANTHROPIC_API_KEY"], "thalamus-launch-0123");
        for (name, value) in crate::claude_code::mcp::ENVIRONMENT {
            assert_eq!(env[*name], *value, "{name}");
        }
        assert_eq!(
            env["MCP_TOOL_TIMEOUT"],
            crate::claude_code::mcp::HELD_CALL_FOR
                .as_millis()
                .to_string()
        );
        // Nothing of the module's own environment reaches Claude Code.
        for name in [
            "USER",
            "SSH_AUTH_SOCK",
            "ANTHROPIC_AUTH_TOKEN",
            "CLAUDE_CODE_OAUTH_TOKEN",
        ] {
            assert!(!env.contains_key(name), "{name}");
        }
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_start_records_the_native_process_before_reaping_it() {
        let dir = tempfile::tempdir().unwrap();
        let executable =
            PathBuf::from(std::env::var_os("SystemRoot").unwrap()).join(r"System32\where.exe");
        let spec = Spec {
            executable,
            folder: dir.path().join("session"),
            project: dir.path().to_path_buf(),
            ..spec(false)
        };
        // where.exe rejects Claude Code's arguments. It still has to run under a job
        // and leave an exact identity, even if it exits before the parent is scheduled.
        let started = start(&spec).unwrap();
        let recorded = earlier_launch(&spec.folder).unwrap().unwrap();
        let status = tokio::time::timeout(Duration::from_secs(10), started.child.wait())
            .await
            .unwrap()
            .unwrap();
        assert!(!status.success());
        assert!(recorded.pid > 4);
        assert!(identity::proven_gone(&recorded));
    }

    /// A stand-in module process sets this to stop at a named point of [`start`]: before
    /// the launch record is written, or after it and before the process is let go to run.
    #[cfg(target_os = "linux")]
    type LaunchHook = Box<dyn Fn(&str, &identity::ProcessIdentity) + Send>;
    #[cfg(target_os = "linux")]
    static LAUNCH_HOOK: std::sync::Mutex<Option<LaunchHook>> = std::sync::Mutex::new(None);

    #[cfg(target_os = "linux")]
    pub(crate) fn launch_point(point: &str, launched: &identity::ProcessIdentity) {
        if let Some(hook) = LAUNCH_HOOK
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
        {
            hook(point, launched);
        }
    }

    /// A process's group and session, as `/proc/<pid>/stat` names them.
    #[cfg(target_os = "linux")]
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

    /// The device and inode each of `pid`'s standard descriptors names.
    #[cfg(target_os = "linux")]
    fn standard_files(pid: u32) -> Vec<Option<(u64, u64)>> {
        use std::os::unix::fs::MetadataExt;
        (0..3)
            .map(|fd| {
                std::fs::metadata(format!("/proc/{pid}/fd/{fd}"))
                    .ok()
                    .map(|meta| (meta.dev(), meta.ino()))
            })
            .collect()
    }

    /// Claude Code stays in the module's process group and session, the containment the
    /// daemon keeps and ends, and holds neither the module's stdout nor its stderr. Its
    /// launch is recorded under its own identity, which is proven gone once it is reaped.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn claude_code_stays_in_the_modules_group_and_session_and_is_recorded() {
        let dir = tempfile::tempdir().unwrap();
        let executable = script(dir.path(), "claude", "exec sleep 30");
        let spec = script_spec(dir.path(), executable);
        let mut started = start_script(&spec).await;
        let me = std::process::id();
        let pid = started.process.identity().pid;
        assert_eq!(group_and_session(pid), group_and_session(me));
        let module_stdio = standard_files(me);
        for (fd, file) in standard_files(pid).into_iter().enumerate() {
            if let Some(file) = file {
                assert!(
                    !module_stdio[1..].contains(&Some(file)),
                    "Claude Code's fd {fd} is the module's stdout or stderr"
                );
            }
        }
        assert_eq!(
            earlier_launch(&spec.folder).unwrap().as_ref(),
            Some(started.process.identity())
        );
        let _ = started.child.start_kill();
        let _ = started.child.wait().await;
        assert!(identity::proven_gone(
            &earlier_launch(&spec.folder).unwrap().unwrap()
        ));
    }

    /// The record is whole or absent, and a record this build can't read is an error, never
    /// taken for "no earlier launch".
    #[test]
    fn a_launch_record_reads_back_and_an_unreadable_one_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(earlier_launch(dir.path()).unwrap(), None);
        let recorded = identity::ProcessIdentity {
            pid: 4100,
            start: "boot:77".into(),
            group: 4000,
            #[cfg(unix)]
            uid: 501,
            #[cfg(windows)]
            uid: "S-1-5-21-1-2-3-1000".into(),
        };
        record_launch(dir.path(), &recorded).unwrap();
        assert_eq!(earlier_launch(dir.path()).unwrap(), Some(recorded));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(launch_record_file(dir.path()))
                .unwrap()
                .permissions()
                .mode();
            assert_eq!(mode & 0o777, 0o600);
        }
        std::fs::write(launch_record_file(dir.path()), b"{\"version\":1").unwrap();
        assert!(earlier_launch(dir.path()).is_err());
        std::fs::write(
            launch_record_file(dir.path()),
            br#"{"version":2,"process":{"pid":4100,"start":"boot:77","group":4000,"uid":501}}"#,
        )
        .unwrap();
        assert!(earlier_launch(dir.path()).is_err());
    }

    /// A module killed at `point` of a launch: after Claude Code's identity is captured and
    /// before its launch record is written, or after the record and before Claude Code is let
    /// go to run. The supervisor stops the waiting process, so no Claude Code ever ran; when
    /// the record was written it names that process, now proven gone. A launch that recorded
    /// only after letting Claude Code run would show in the stand-in's marker.
    #[cfg(target_os = "linux")]
    fn kill_mid_launch(test: &str, label: &str, point: &'static str) {
        use thalamus_harness::test_support::owner_death;
        let scratch = crate::tests::scratch::scratch(label);
        // The stand-in works in the parent's scratch folder, the one its ready file is in.
        let body =
            |base: &Path| format!("echo ran > '{}'\nexec sleep 30", base.join("ran").display());
        if let Some(ready) = owner_death::run(test, &scratch) {
            let base = ready.parent().unwrap().to_path_buf();
            let executable = script(&base, "claude", &body(&base));
            let spec = Spec {
                folder: base.join("session"),
                ..script_spec(&base, executable)
            };
            *LAUNCH_HOOK.lock().unwrap() = Some(Box::new(move |at, launched| {
                if at == point {
                    owner_death::publish_and_park(&ready, std::slice::from_ref(launched));
                }
            }));
            let runtime = tokio::runtime::Runtime::new().unwrap();
            runtime.block_on(async {
                let _ = start(&spec);
            });
            panic!("the launch passed {point} without parking");
        }
        assert!(
            !scratch.join("ran").exists(),
            "Claude Code ran although the module died at {point}"
        );
        let recorded = earlier_launch(&scratch.join("session")).unwrap();
        match point {
            "before_record" => assert_eq!(recorded, None),
            _ => assert!(identity::proven_gone(
                &recorded.expect("the record was written")
            )),
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_module_killed_before_the_launch_record_leaves_no_claude_code() {
        kill_mid_launch(
            "claude_code::process::tests::a_module_killed_before_the_launch_record_leaves_no_claude_code",
            "claude-killed-before-record",
            "before_record",
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_module_killed_after_the_launch_record_leaves_its_claude_code_recorded_and_gone() {
        kill_mid_launch(
            "claude_code::process::tests::a_module_killed_after_the_launch_record_leaves_its_claude_code_recorded_and_gone",
            "claude-killed-after-record",
            "after_record",
        );
    }

    /// A module that dies while Claude Code runs: the supervisor stops Claude Code by its own
    /// pid with its ladder, and lists in its stop report what Claude Code started, which it
    /// never signals. The child here outlives the stop and finishes on its own.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_module_death_stops_claude_code_by_its_pid_and_reports_what_it_started() {
        use thalamus_harness::test_support::owner_death;
        const TEST: &str = "claude_code::process::tests::a_module_death_stops_claude_code_by_its_pid_and_reports_what_it_started";
        let scratch = crate::tests::scratch::scratch("claude-module-death");
        let done = scratch.join("child-done");
        let folder = scratch.join("session");
        if let Some(ready) = owner_death::run(TEST, &scratch) {
            // The stand-in works in the parent's scratch folder, the one its ready file is in.
            let base = ready.parent().unwrap().to_path_buf();
            // The child Claude Code starts finishes on its own after 3 s; a signal to it, or
            // to the group it shares, would end it before it writes its marker.
            let body = format!(
                "(sleep 3; echo done > '{}') &\nexec sleep 30",
                base.join("child-done").display()
            );
            let executable = script(&base, "claude", &body);
            let spec = Spec {
                folder: base.join("session"),
                ..script_spec(&base, executable)
            };
            let runtime = tokio::runtime::Runtime::new().unwrap();
            runtime.block_on(async {
                let started = start(&spec).unwrap();
                // The background child exists once the shell has forked it.
                let deadline = std::time::Instant::now() + Duration::from_secs(5);
                while identity::direct_children(started.process.identity())
                    .unwrap()
                    .is_empty()
                {
                    assert!(std::time::Instant::now() < deadline, "no child started");
                    std::thread::sleep(Duration::from_millis(10));
                }
                owner_death::publish_and_park(&ready, &[started.process.identity().clone()]);
            });
        }
        let report: Value =
            serde_json::from_slice(&std::fs::read(stop_report_file(&folder)).unwrap()).unwrap();
        let phases = report["phases"].as_array().unwrap();
        assert_eq!(phases.len(), 2, "{report}");
        assert_eq!(phases[0]["phase"], "before_sigterm");
        assert_eq!(phases[1]["phase"], "before_sigkill");
        // Before SIGTERM the child is listed, in Claude Code's (the module's) group. By the
        // SIGKILL step Claude Code has exited and the child is no longer its own, so that
        // phase lists nothing new.
        let first = phases[0]["children"].as_array().unwrap();
        assert_eq!(first.len(), 1, "{report}");
        assert_eq!(first[0]["leads_group"], false, "{report}");
        for child in phases[1]["children"].as_array().unwrap() {
            assert!(first.contains(child), "{report}");
        }
        // The supervisor stopped Claude Code alone: its child finishes its own work.
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while !done.exists() {
            assert!(
                std::time::Instant::now() < deadline,
                "the child Claude Code started never finished: it was signalled"
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    #[test]
    fn session_files_are_named_as_claude_code_names_them() {
        // The capture's own path: /tmp/ccx/cwd became `-tmp-ccx-cwd`.
        assert_eq!(
            session_file(
                Path::new("/f"),
                Path::new("/tmp/ccx/cwd"),
                "7301f099-9c3b-4b76-80af-c0cd2eab8105".parse().unwrap()
            ),
            Path::new("/f/config/projects/-tmp-ccx-cwd/7301f099-9c3b-4b76-80af-c0cd2eab8105.jsonl")
        );
        assert_eq!(
            session_folder(&session_file(
                Path::new("/f/s"),
                Path::new("/tmp/ccx/cwd"),
                uuid::Uuid::nil()
            )),
            Some(PathBuf::from("/f/s"))
        );
        for other in [
            "/f/s/config/projects/p/x.json",
            "/f/s/config/other/p/x.jsonl",
            "/f/s/home/projects/p/x.jsonl",
            "projects/p/x.jsonl",
            "x.jsonl",
        ] {
            assert_eq!(session_folder(Path::new(other)), None, "{other}");
        }
        assert_eq!(parse_version("2.1.331 (Claude Code)\n"), Some("2.1.331"));
        assert_eq!(parse_version("2.1.319"), None);
    }

    #[test]
    fn windows_journal_slug_uses_the_ordinary_project_path() {
        for (project, slug) in [
            (r"\\?\C:\Work Folder\repo", "C--Work-Folder-repo"),
            (r"C:\Work Folder\repo", "C--Work-Folder-repo"),
            (r"\\?\UNC\host\share\repo", "--host-share-repo"),
        ] {
            assert_eq!(project_slug(&ordinary_windows_path(project)), slug);
        }
        let project = format!(r"C:\{}repo", "deep\\".repeat(45));
        let verbatim = format!(r"\\?\{project}");
        assert_eq!(
            project_slug(&ordinary_windows_path(&verbatim)),
            project_slug(&project),
            "the prefix is removed before truncating and hashing long project names"
        );
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn the_executable_must_report_a_supported_version_and_exit_successfully() {
        let folder = tempfile::tempdir().unwrap();
        for (line, status, accepted) in [
            ("2.1.330 (Claude Code)", 0, true),
            ("2.1.331 (Claude Code)", 0, true),
            ("2.1.331 (Claude Code)", 1, false),
            ("2.1.329 (Claude Code)", 0, false),
            ("2.1.332 (Claude Code)", 0, true),
            ("2.1.335 (Claude Code)", 0, true),
            ("2.1.336 (Claude Code)", 0, true),
            ("2.1.337 (Claude Code)", 0, true),
            ("2.1.341 (Claude Code)", 0, true),
            ("2.1.346 (Claude Code)", 0, true),
            ("2.1.347 (Claude Code)", 0, true),
            ("2.1.348 (Claude Code)", 0, true),
            ("2.1.349 (Claude Code)", 0, true),
            ("2.1.350 (Claude Code)", 0, true),
            ("2.1.351 (Claude Code)", 0, true),
            ("2.1.352 (Claude Code)", 0, true),
            ("2.1.353 (Claude Code)", 0, true),
            ("2.1.354 (Claude Code)", 0, true),
            ("2.1.355 (Claude Code)", 0, true),
            ("2.1.356 (Claude Code)", 0, true),
            ("2.1.357 (Claude Code)", 0, true),
            ("2.1.358 (Claude Code)", 0, true),
            ("2.1.333 (Claude Code)", 0, false),
            ("2.1.3300 (Claude Code)", 0, false),
            ("2.1.331", 0, false),
        ] {
            let executable = script(
                folder.path(),
                "claude",
                &format!("echo '{line}'\nexit {status}"),
            );
            let result = check_version(&executable, &folder.path().join("probe")).await;
            assert_eq!(result.is_ok(), accepted, "{line}; {status}: {result:?}");
        }
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn claude_version_probe_rejects_more_than_64_kib() {
        let folder = tempfile::tempdir().unwrap();
        let version = "2.1.332 (Claude Code)";
        let probe = folder.path().join("probe");
        for bytes in [65_536, 65_537] {
            let executable = script(
                folder.path(),
                "claude",
                &format!("printf '%{}s%s' '' '{version}'", bytes - version.len()),
            );
            let result = check_version(&executable, &probe).await;
            if bytes == 65_536 {
                result.unwrap();
            } else {
                assert_eq!(
                    result.unwrap_err(),
                    "claude --version exceeded 64 KiB of stdout"
                );
            }
        }
    }
}
