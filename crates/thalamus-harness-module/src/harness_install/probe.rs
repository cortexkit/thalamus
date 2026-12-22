use std::{path::Path, process::ExitStatus, time::Duration};

use tokio::{
    io::{AsyncRead, AsyncReadExt},
    time::{timeout_at, Instant},
};

use crate::harness_versions::{parse_claude_code_version_output, valid_version_token};

use super::{ErrorCode, Harness, InstallError, Result};

const DEADLINE: Duration = Duration::from_secs(20);
const STDOUT_LIMIT: u64 = 65_536;

pub(super) async fn verify(
    harness: Harness,
    executable: &Path,
    folder: &Path,
    expected: &str,
) -> Result<()> {
    let reported = reported(harness, executable, folder).await?;
    if reported != expected {
        return Err(failed(format!(
            "--version reported {reported:?}, expected {expected:?}"
        )));
    }
    Ok(())
}

pub(super) async fn reported(harness: Harness, executable: &Path, folder: &Path) -> Result<String> {
    if cfg!(windows) && harness == Harness::Antigravity {
        return Err(failed(
            "Antigravity --version has not been measured on Windows",
        ));
    }
    let executable = std::path::absolute(executable).map_err(process_error)?;
    let folder = std::path::absolute(folder).map_err(process_error)?;
    let (status, stdout) = run(&executable, &folder, DEADLINE).await?;
    if !status.success() {
        return Err(failed(format!("--version exited unsuccessfully: {status}")));
    }
    let line =
        std::str::from_utf8(&stdout).map_err(|why| failed(format!("--version stdout: {why}")))?;
    let version = match harness {
        Harness::ClaudeCode => {
            parse_claude_code_version_output(line).map_err(|why| failed(why.to_string()))?
        }
        Harness::Antigravity => parse_antigravity(line)?,
    };
    Ok(version.to_owned())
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

#[cfg(unix)]
async fn run(executable: &Path, folder: &Path, limit: Duration) -> Result<(ExitStatus, Vec<u8>)> {
    use rustix::process::{kill_process_group, Pid, Signal};
    use std::process::Stdio;

    let deadline = Instant::now() + limit;
    let mut child = tokio::process::Command::new(executable)
        .arg("--version")
        .current_dir(folder)
        .env_clear()
        .env("HOME", folder)
        .env("TMPDIR", folder)
        .env("PATH", "/usr/bin:/bin")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .process_group(0)
        .spawn()
        .map_err(process_error)?;
    let mut stdout = child.stdout.take().expect("piped stdout");
    let result = collect(deadline, &mut stdout, child.wait()).await;
    if result.is_err() {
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
    }
    result
}

#[cfg(windows)]
async fn run(executable: &Path, folder: &Path, limit: Duration) -> Result<(ExitStatus, Vec<u8>)> {
    use crate::claude_code::process::windows;

    let deadline = Instant::now() + limit;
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
    let (child, stdin, mut stdout) =
        windows::spawn(executable, ["--version"], folder, env, |_| Ok(()))
            .map_err(|why| failed(format!("cannot spawn --version: {why}")))?;
    drop(stdin);
    let result = collect(deadline, &mut stdout, child.wait()).await;
    if result.is_err() {
        child.stop(|| ()).await.map_err(process_error)?;
        child.wait().await.map_err(process_error)?;
    }
    result
}

async fn collect(
    deadline: Instant,
    stdout: &mut (impl AsyncRead + Unpin),
    wait: impl std::future::Future<Output = std::io::Result<ExitStatus>>,
) -> Result<(ExitStatus, Vec<u8>)> {
    timeout_at(deadline, async {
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
    .map_err(|_| failed("--version did not finish within 20 seconds"))?
}

fn process_error(why: std::io::Error) -> InstallError {
    failed(format!("--version process: {why}"))
}

fn failed(reason: impl Into<String>) -> InstallError {
    InstallError::new(ErrorCode::InstallFailed, reason)
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use std::{fs, os::unix::fs::PermissionsExt, path::PathBuf};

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
        fs::write(
            &path,
            format!("#!/bin/sh\necho \"$$\" > \"$HOME/pid\"\n{body}\n"),
        )
        .unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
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
        let (status, bytes) = run(&executable, dir.path(), DEADLINE).await.unwrap();
        assert!(status.success());
        assert_eq!(bytes.len(), 65_536);
        assert_reaped(dir.path());

        let executable = script(dir.path(), "head -c 65537 /dev/zero; exec sleep 120");
        let error = run(&executable, dir.path(), DEADLINE).await.unwrap_err();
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
        let error = run(&executable, dir.path(), Duration::from_secs(1))
            .await
            .unwrap_err();
        assert!(error.reason.contains("did not finish"), "{error}");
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
}
