use std::{path::Path, process::ExitStatus, time::Duration};

use tokio::{
    io::{AsyncRead, AsyncReadExt},
    time::{timeout_at, Instant},
};

use crate::harness_versions::{
    parse_claude_code_version_output, parse_opencode_version_output, parse_pi_version_output,
    valid_version_token, Harness as ListedHarness,
};

use super::{ErrorCode, FailureCause, Harness, InstallError, Result};

const DEADLINE: Duration = Duration::from_secs(20);
/// For a program that was just written to the disk. The system's virus or signature check reads
/// all of a large one before it lets it start the first time.
const FIRST_START: Duration = Duration::from_secs(120);
const STDOUT_LIMIT: u64 = 65_536;
/// How long a program that some process still has open for writing is tried again.
#[cfg(unix)]
const BUSY: Duration = Duration::from_secs(2);

pub(super) async fn verify(
    harness: Harness,
    executable: &Path,
    folder: &Path,
    expected: &str,
) -> Result<()> {
    let reported = within(FIRST_START, harness.into(), executable, folder, None).await?;
    if reported != expected {
        return Err(failed(format!(
            "--version reported {reported:?}, expected {expected:?}"
        )));
    }
    Ok(())
}

pub(super) async fn reported(harness: Harness, executable: &Path, folder: &Path) -> Result<String> {
    status_reported(harness.into(), executable, folder, None).await
}

/// The version of a copy that was just made of a person's own program.
pub(crate) async fn copy_reported(
    harness: ListedHarness,
    executable: &Path,
    folder: &Path,
    node: Option<&Path>,
) -> Result<String> {
    within(FIRST_START, harness, executable, folder, node).await
}

pub(crate) async fn status_reported(
    harness: ListedHarness,
    executable: &Path,
    folder: &Path,
    node: Option<&Path>,
) -> Result<String> {
    within(DEADLINE, harness, executable, folder, node).await
}

async fn within(
    limit: Duration,
    harness: ListedHarness,
    executable: &Path,
    folder: &Path,
    node: Option<&Path>,
) -> Result<String> {
    let executable = std::path::absolute(executable).map_err(process_error)?;
    let folder = std::path::absolute(folder).map_err(process_error)?;
    let node = node
        .map(std::path::absolute)
        .transpose()
        .map_err(process_error)?;
    let (program, entry) = match node.as_deref() {
        Some(node) => (node, Some(executable.as_path())),
        None => (executable.as_path(), None),
    };
    let (status, stdout) = run(program, &folder, limit, harness, entry).await?;
    if !status.success() {
        return Err(failed(format!("--version exited unsuccessfully: {status}")));
    }
    let line =
        std::str::from_utf8(&stdout).map_err(|why| failed(format!("--version stdout: {why}")))?;
    let version = match harness {
        ListedHarness::ClaudeCode => parse_claude_code_version_output(line),
        ListedHarness::OpenCode => parse_opencode_version_output(line),
        ListedHarness::Pi => parse_pi_version_output(line),
        ListedHarness::Antigravity => return parse_antigravity(line).map(str::to_owned),
    };
    version
        .map(str::to_owned)
        .map_err(|why| failed(why.to_string()))
}

/// The version Node at `node` reports, such as `v24.1.0`.
pub(crate) async fn node_version(node: &Path, folder: &Path) -> Result<String> {
    let folder = std::path::absolute(folder).map_err(process_error)?;
    let (status, stdout) = run(node, &folder, DEADLINE, ListedHarness::Pi, None).await?;
    std::str::from_utf8(&stdout)
        .ok()
        .filter(|_| status.success())
        .map(str::trim)
        .filter(|version| version.strip_prefix('v').is_some_and(valid_version_token))
        .map(str::to_owned)
        .ok_or_else(|| failed("node --version did not report a version"))
}

fn parse_antigravity(stdout: &str) -> Result<&str> {
    // Recorded Unix releases print one bare token and a final line feed.
    stdout
        .strip_suffix('\n')
        .filter(|token| valid_version_token(token))
        .ok_or_else(|| {
            failed("Antigravity --version must report one version token followed by a line feed")
        })
}

fn args(entry: Option<&Path>) -> impl Iterator<Item = &std::ffi::OsStr> {
    entry
        .into_iter()
        .map(Path::as_os_str)
        .chain([std::ffi::OsStr::new("--version")])
}

fn extra_env(
    harness: ListedHarness,
    folder: &Path,
) -> impl Iterator<Item = (&'static str, &std::ffi::OsStr)> {
    let paths: &[&str] = match harness {
        ListedHarness::OpenCode => &[
            "XDG_CONFIG_HOME",
            "XDG_DATA_HOME",
            "XDG_STATE_HOME",
            "XDG_CACHE_HOME",
        ],
        ListedHarness::Pi => &["PI_CODING_AGENT_DIR"],
        _ => &[],
    };
    paths
        .iter()
        .map(move |&key| (key, folder.as_os_str()))
        .chain(
            (harness == ListedHarness::OpenCode)
                .then_some(("OPENCODE_DISABLE_AUTOUPDATE", std::ffi::OsStr::new("true"))),
        )
}

#[cfg(unix)]
async fn run(
    executable: &Path,
    folder: &Path,
    limit: Duration,
    harness: ListedHarness,
    entry: Option<&Path>,
) -> Result<(ExitStatus, Vec<u8>)> {
    use std::process::Stdio;

    let started = Instant::now();
    let mut command = tokio::process::Command::new(executable);
    command
        .args(args(entry))
        .current_dir(folder)
        .env_clear()
        .env("HOME", folder)
        .env("TMPDIR", folder)
        .env("PATH", "/usr/bin:/bin")
        .envs(extra_env(harness, folder))
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .process_group(0);
    let mut child = loop {
        match command.spawn() {
            // A program that was written a moment ago: another thread was starting a process then,
            // and that one holds the file open for writing until its own program runs.
            Err(why)
                if why.kind() == std::io::ErrorKind::ExecutableFileBusy
                    && started.elapsed() < BUSY =>
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            spawned => break spawned.map_err(process_error)?,
        }
    };
    let mut stdout = child.stdout.take().expect("piped stdout");
    let result = collect(started, limit, &mut stdout, child.wait()).await;
    if result.is_err() {
        end_group(&mut child).await?;
    }
    result
}

/// End a child that was started with a process group of its own, and what it started.
#[cfg(unix)]
pub(crate) async fn end_group(child: &mut tokio::process::Child) -> Result<()> {
    use rustix::process::{kill_process_group, Pid, Signal};

    if let Some(group) = child
        .id()
        .and_then(|pid| i32::try_from(pid).ok())
        .filter(|&pid| pid > 1)
        .and_then(Pid::from_raw)
    {
        // We created a new group at the child's PID and still hold that unreaped
        // child. Its group number cannot belong to a recycled process.
        match kill_process_group(group, Signal::KILL) {
            Ok(()) => {
                child.wait().await.map_err(process_error)?;
            }
            Err(why) => {
                child.kill().await.map_err(process_error)?;
                if why != rustix::io::Errno::SRCH {
                    return Err(failed(format!(
                        "cannot stop --version process group: {why}"
                    )));
                }
            }
        }
    } else {
        child.kill().await.map_err(process_error)?;
    }
    Ok(())
}

#[cfg(windows)]
async fn run(
    executable: &Path,
    folder: &Path,
    limit: Duration,
    harness: ListedHarness,
    entry: Option<&Path>,
) -> Result<(ExitStatus, Vec<u8>)> {
    use crate::claude_code::process::windows;

    let started = Instant::now();
    let folder_name = folder.to_string_lossy().into_owned();
    let mut env = [
        "HOME",
        "USERPROFILE",
        "APPDATA",
        "LOCALAPPDATA",
        "TEMP",
        "TMP",
    ]
    .into_iter()
    .map(|name| (name.into(), folder_name.clone()))
    .collect();
    windows::set_system_environment(&mut env);
    env.extend(
        extra_env(harness, folder)
            .map(|(key, value)| (key.into(), value.to_string_lossy().into_owned())),
    );
    let (child, stdin, mut stdout) =
        windows::spawn(executable, args(entry), folder, env, |_| Ok(()))
            .map_err(|why| failed(format!("cannot spawn --version: {why}")))?;
    drop(stdin);
    let result = collect(started, limit, &mut stdout, child.wait()).await;
    if result.is_err() {
        child.stop(|| ()).await.map_err(process_error)?;
        child.wait().await.map_err(process_error)?;
    }
    result
}

async fn collect(
    started: Instant,
    limit: Duration,
    stdout: &mut (impl AsyncRead + Unpin),
    wait: impl std::future::Future<Output = std::io::Result<ExitStatus>>,
) -> Result<(ExitStatus, Vec<u8>)> {
    timeout_at(started + limit, async {
        let mut bytes = Vec::new();
        stdout
            .take(STDOUT_LIMIT + 1)
            .read_to_end(&mut bytes)
            .await
            .map_err(process_error)?;
        if bytes.len() as u64 > STDOUT_LIMIT {
            return Err(failed("--version exceeded 65,536 bytes of stdout"));
        }
        Ok((wait.await.map_err(process_error)?, bytes))
    })
    .await
    .map_err(|_| {
        let limit = limit.as_secs();
        failed(format!("--version did not finish within {limit} seconds"))
            .because(FailureCause::TookTooLong)
    })?
}

fn process_error(why: std::io::Error) -> InstallError {
    use std::io::ErrorKind::{ExecutableFileBusy, OutOfMemory, WouldBlock};
    // No process or memory is left at the moment, or the file is just being written.
    let cause = match why.kind() {
        ExecutableFileBusy | OutOfMemory | WouldBlock => FailureCause::TookTooLong,
        _ => FailureCause::DoesntStart,
    };
    InstallError::failed(cause, format!("--version process: {why}"))
}

fn failed(reason: impl Into<String>) -> InstallError {
    InstallError::new(ErrorCode::InstallFailed, reason).because(FailureCause::DoesntStart)
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use std::{fs, path::PathBuf};

    use serde_json::Value;

    use super::*;

    #[test]
    fn artifact_staging_antigravity_parser_uses_the_measured_wrapper() {
        let data: Value = serde_json::from_slice(include_bytes!(
            "../../tests/fixtures/harness-install/agy-version-recordings.json"
        ))
        .unwrap();
        for recording in data["recordings"].as_array().unwrap() {
            let stdout = recording["stdout"].as_str().unwrap();
            assert_eq!(
                parse_antigravity(stdout).unwrap(),
                recording["release_version"].as_str().unwrap()
            );
        }
        for stdout in [
            "1.5.29",
            " 1.5.29\n",
            "1.5.29 \n",
            "1.5.29\n\n",
            "1.5.29\r\n",
            "agy v1.5.29\n",
            "1.5.29\nextra\n",
        ] {
            assert!(parse_antigravity(stdout).is_err(), "{stdout:?}");
        }
    }

    fn script(dir: &Path, body: &str) -> PathBuf {
        let path = dir.join("probe");
        thalamus_harness::test_support::write_executable(
            &path,
            format!("#!/bin/sh\necho \"$$\" > \"$HOME/pid\"\n{body}\n").as_bytes(),
        )
        .unwrap();
        path
    }

    fn assert_reaped(dir: &Path) {
        let pid = fs::read_to_string(dir.join("pid"))
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert_eq!(
            rustix::process::test_kill_process(rustix::process::Pid::from_raw(pid).unwrap()),
            Err(rustix::io::Errno::SRCH),
            "probe {pid} still exists"
        );
    }

    #[tokio::test]
    async fn a_program_still_open_for_writing_is_tried_again() {
        let dir = tempfile::tempdir().unwrap();
        let executable = script(dir.path(), "echo '2.1.358 (Claude Code)'");
        let probe = || {
            within(
                DEADLINE,
                ListedHarness::ClaudeCode,
                &executable,
                dir.path(),
                None,
            )
        };
        let writer = || {
            let file = fs::OpenOptions::new().append(true).open(&executable);
            file.unwrap()
        };
        let brief = writer();
        let closed = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            drop(brief);
        });
        assert_eq!(probe().await.unwrap(), "2.1.358");
        closed.await.unwrap();

        // Linux 6.11 and 6.12 run such a program all the same.
        let _kept = writer();
        if let Err(busy) = probe().await {
            assert_eq!(busy.cause, FailureCause::TookTooLong, "{busy:?}");
        }
    }

    #[tokio::test]
    async fn artifact_staging_probe_rejects_nonzero_exit_and_malformed_output() {
        let dir = tempfile::tempdir().unwrap();
        let path = script(dir.path(), "printf '2 (Claude Code)\\n'; exit 3");
        let error = verify(Harness::ClaudeCode, &path, dir.path(), "2")
            .await
            .unwrap_err();
        assert!(error.reason.contains("exited unsuccessfully"), "{error}");
        let path = script(dir.path(), "printf '2 (Claude Code) extra\\n'");
        let error = verify(Harness::ClaudeCode, &path, dir.path(), "2")
            .await
            .unwrap_err();
        assert!(error.reason.contains("output must be"), "{error}");
        assert_reaped(dir.path());
    }

    #[tokio::test]
    async fn artifact_staging_probe_accepts_exactly_the_stdout_cap_and_reaps_an_overflow() {
        let dir = tempfile::tempdir().unwrap();
        let executable = script(dir.path(), "head -c 65536 /dev/zero");
        let (status, bytes) = run(
            &executable,
            dir.path(),
            DEADLINE,
            ListedHarness::ClaudeCode,
            None,
        )
        .await
        .unwrap();
        assert!(status.success());
        assert_eq!(bytes.len(), 65_536);
        assert_reaped(dir.path());

        let executable = script(dir.path(), "head -c 65537 /dev/zero; exec sleep 120");
        let error = run(
            &executable,
            dir.path(),
            DEADLINE,
            ListedHarness::ClaudeCode,
            None,
        )
        .await
        .unwrap_err();
        assert!(error.reason.contains("exceeded 65,536 bytes"), "{error}");
        assert_reaped(dir.path());
    }

    #[tokio::test]
    async fn artifact_staging_probe_timeout_stops_and_reaps_the_owned_child() {
        let dir = tempfile::tempdir().unwrap();
        let executable = script(
            dir.path(),
            "sleep 5 & echo \"$!\" > \"$HOME/descendant\"; wait",
        );
        let error = run(
            &executable,
            dir.path(),
            Duration::from_secs(1),
            ListedHarness::ClaudeCode,
            None,
        )
        .await
        .unwrap_err();
        assert!(error.reason.contains("did not finish"), "{error}");
        assert_eq!(error.cause, FailureCause::TookTooLong);
        assert_reaped(dir.path());
        let descendant = fs::read_to_string(dir.path().join("descendant"))
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            // The probe's parent reaps the probe; the system reaps orphaned descendants.
            // A zombie no longer runs even if the system has not yet collected it.
            while thalamus_harness::process_identity::read_identity(descendant)
                .unwrap()
                .is_some()
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("probe descendant still running after the group was stopped");
    }

    /// The clock is paused, so it jumps to the deadline as soon as only the program is waited
    /// for.
    #[tokio::test(start_paused = true)]
    async fn a_new_program_gets_two_minutes_for_its_first_start_and_a_known_one_less() {
        let dir = tempfile::tempdir().unwrap();
        let silent = script(dir.path(), "exec sleep 300");
        let started = Instant::now();
        let error = verify(Harness::ClaudeCode, &silent, dir.path(), "2")
            .await
            .unwrap_err();
        assert_eq!(started.elapsed().as_secs(), 120);
        assert_eq!(error.cause, FailureCause::TookTooLong);
        assert!(error.reason.contains("within 120 seconds"), "{error}");
        let started = Instant::now();
        let error = reported(Harness::ClaudeCode, &silent, dir.path())
            .await
            .unwrap_err();
        assert_eq!(started.elapsed().as_secs(), 20);
        assert_eq!(error.cause, FailureCause::TookTooLong);
    }
}
