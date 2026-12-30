use super::identity;
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fs::File;
use std::io;
use std::os::windows::io::{AsHandle, OwnedHandle};
use std::path::Path;
use std::process::ExitStatus;
use std::sync::Arc;
use std::time::Duration;
use thalamus_harness::process_identity::{
    windows_inheritable, WindowsLaunch, WindowsOwnedChild, WindowsStdio,
};
use tokio::sync::Mutex;

pub type ChildStdin = tokio::fs::File;
pub type ChildStdout = tokio::fs::File;

pub(crate) fn set_system_environment(env: &mut BTreeMap<String, String>) {
    // Keep Windows system commands available without searching the module's PATH
    // or passing any of the module user's profile, credentials or shell settings.
    if let Ok(root) = std::env::var("SystemRoot") {
        let system = Path::new(&root).join("System32");
        env.insert("PATH".into(), system.to_string_lossy().into_owned());
        env.insert("SystemRoot".into(), root);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn windows_claude_stdio_uses_pipes_and_stdin_close_stops_its_job() {
        let dir = tempfile::tempdir().unwrap();
        let env = super::super::environment(dir.path());
        let executable =
            Path::new(&env["SystemRoot"]).join(r"System32\WindowsPowerShell\v1.0\powershell.exe");
        // Echo the first line before waiting for EOF; a filter may wait for EOF before
        // producing any output, which does not exercise a live input/output exchange.
        let (child, mut stdin, stdout) = spawn(
            &executable,
            [
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                "[Console]::WriteLine('ready'); [Console]::Out.Flush(); $line = [Console]::ReadLine(); if ($null -eq $line) { exit 1 }; [Console]::WriteLine($line); [Console]::Out.Flush(); if ($null -ne [Console]::ReadLine()) { exit 2 }",
            ],
            dir.path(),
            env,
            |_| Ok(()),
        )
        .unwrap();
        let mut lines = tokio::io::BufReader::new(stdout).lines();
        // PowerShell takes several seconds to start on a busy machine. Only the exchange
        // over the pipes is under test, so its bound starts once the script runs.
        let ready = tokio::time::timeout(Duration::from_secs(60), lines.next_line()).await;
        stdin
            .write_all(b"THALAMUS_TEST_PIPE=from-thalamus\r\n")
            .await
            .unwrap();
        stdin.flush().await.unwrap();
        let line = tokio::time::timeout(Duration::from_secs(5), lines.next_line()).await;
        // Stop even if the child didn't echo, so no pipe reader is left blocked.
        child.stop(move || drop(stdin)).await.unwrap();
        assert_eq!(ready.unwrap().unwrap().as_deref(), Some("ready"));
        assert_eq!(
            line.unwrap().unwrap().as_deref(),
            Some("THALAMUS_TEST_PIPE=from-thalamus")
        );
        assert!(child.wait().await.unwrap().success());
    }
}

/// Shared by the session's stop and reap paths. Only the handle to this launch's job
/// can stop it; the on-disk identity is for proving an earlier launch is gone.
#[derive(Clone)]
pub struct Child(Arc<Mutex<Option<WindowsOwnedChild>>>);

impl Child {
    #[cfg(test)]
    pub fn discard(&mut self) {
        if let Ok(mut owned) = self.0.try_lock() {
            owned.take();
        }
    }

    pub async fn stop(&self, close_stdin: impl FnOnce() + Send + 'static) -> io::Result<()> {
        let child = self.clone();
        tokio::task::spawn_blocking(move || {
            if let Some(owned) = child.0.blocking_lock().as_mut() {
                owned.stop(close_stdin)?;
            }
            Ok(())
        })
        .await?
    }

    pub async fn wait(&self) -> io::Result<ExitStatus> {
        self.wait_inner(true).await
    }

    pub(crate) async fn wait_for_exit(&self) -> io::Result<ExitStatus> {
        self.wait_inner(false).await
    }

    async fn wait_inner(&self, reap: bool) -> io::Result<ExitStatus> {
        loop {
            {
                let mut child = self.0.lock().await;
                let owned = child.as_ref().ok_or_else(|| {
                    io::Error::other("the host's exit status was already collected")
                })?;
                let status = owned.try_wait();
                if !matches!(status, Ok(None)) {
                    // Closing the job also ends any descendants the leader left behind.
                    if reap {
                        child.take();
                    }
                    return status.map(Option::unwrap);
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    pub(crate) async fn end_job(self) -> io::Result<()> {
        tokio::task::spawn_blocking(move || {
            if let Some(mut owned) = self.0.blocking_lock().take() {
                owned.end_job()?;
            }
            Ok(())
        })
        .await?
    }
}

pub(crate) fn spawn(
    executable: &Path,
    args: impl IntoIterator<Item = impl Into<OsString>>,
    working_dir: &Path,
    environment: impl IntoIterator<Item = (impl Into<OsString>, impl Into<OsString>)>,
    record: impl FnOnce(&identity::ProcessIdentity) -> io::Result<()>,
) -> Result<(Child, ChildStdin, ChildStdout), identity::IdentityError> {
    let (stdin_read, stdin_write) = io::pipe()?;
    let (stdout_read, stdout_write) = io::pipe()?;
    let stdin = windows_inheritable(stdin_read.as_handle())?;
    let stdout = windows_inheritable(stdout_write.as_handle())?;
    let stderr = windows_inheritable(File::options().write(true).open("NUL")?.as_handle())?;
    let args: Vec<_> = args.into_iter().map(Into::into).collect();
    let environment: Vec<_> = environment
        .into_iter()
        .map(|(name, value)| (name.into(), value.into()))
        .collect();
    let owned = WindowsOwnedChild::spawn_recorded(
        WindowsLaunch {
            executable,
            args: &args,
            environment: Some(&environment),
            working_dir: Some(working_dir),
            stdio: WindowsStdio {
                stdin: stdin.as_handle(),
                stdout: stdout.as_handle(),
                stderr: stderr.as_handle(),
            },
            inherited_handles: &[],
        },
        record,
    )?;
    Ok((
        Child(Arc::new(Mutex::new(Some(owned)))),
        ChildStdin::from_std(File::from(OwnedHandle::from(stdin_write))),
        ChildStdout::from_std(File::from(OwnedHandle::from(stdout_read))),
    ))
}
