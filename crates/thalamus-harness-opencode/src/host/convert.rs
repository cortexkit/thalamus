//! One run of OpenCode 2 on a database that only OpenCode 1 has written. OpenCode converts
//! such a store when it starts, so it is started on it, watched until the store says that
//! the conversion is complete, and stopped.
//!
//! The server gets private folders, no plugins, no logins, a loopback port of its choice
//! and a password. It is this module's own child under the same supervisor (on Windows the
//! same Job Object) as every host, so it also ends when the module dies.

use super::{
    host_environment, prepare_tree, private_dir, private_file, probe_version, random_token,
    serve_arguments, HostConfig, HostError, PASSWORD_VARIABLE, STARTUP_BUDGET, STARTUP_LOG_FILE,
};
use crate::http::{Http, ServerEndpoint};
#[cfg(not(windows))]
use thalamus_harness::process_identity as identity;

use std::{
    fs,
    future::Future,
    io::{self, Read},
    path::{Path, PathBuf},
    process::{Command, ExitStatus, Stdio},
    time::Duration,
};
use tokio::time::Instant;

/// How often the store is asked whether the conversion is complete.
const LOOK_EVERY: Duration = Duration::from_millis(100);
/// How often the server is asked whether the conversion failed: it goes on serving then,
/// and the store doesn't say so.
const ASK_EVERY: Duration = Duration::from_secs(1);
const STATUS_PATH: &str = "/api/experimental/migration/v1";
/// How long the server gets to end by itself.
#[cfg(not(windows))]
const STOP_GRACE: Duration = Duration::from_secs(5);

pub struct Conversion {
    pub executable: PathBuf,
    /// A private folder for everything of this run.
    pub folder: PathBuf,
    /// The database to convert, on the same volume as `folder`. It is moved into it.
    pub database: PathBuf,
    pub limit: Duration,
}

/// Why nothing was converted. No message quotes the store.
#[derive(Debug)]
pub enum ConvertError {
    Stopped,
    TimedOut,
    Failed(String),
}

impl From<HostError> for ConvertError {
    fn from(error: HostError) -> Self {
        Self::Failed(error.to_string())
    }
}

/// Convert the database and answer its new path. `completed` reads from a database whether
/// OpenCode has finished converting it, and `stopped` ends when nobody wants the result any
/// more. The server has ended when this returns. Dropping the future ends it too, but
/// doesn't wait for that.
pub async fn convert(
    conversion: Conversion,
    completed: impl Fn(&Path) -> bool + Clone + Send + 'static,
    stopped: impl Future<Output = ()>,
) -> Result<PathBuf, ConvertError> {
    let deadline = Instant::now() + conversion.limit;
    tokio::pin!(stopped);
    let config = HostConfig {
        executable: conversion.executable,
        state_dir: conversion.folder.join("server"),
        inventory_dir: conversion.folder.join("inventory"),
        plugins: Vec::new(),
        vault_accessor: None,
        env: Default::default(),
        auth: Default::default(),
        logins: Vec::new(),
    };
    let version = tokio::select! {
        biased;
        () = &mut stopped => return Err(ConvertError::Stopped),
        probed = probe_version(&config, deadline.min(Instant::now() + STARTUP_BUDGET)) => probed?.version,
    };
    let database = conversion.database;
    // Started off the async threads. A start that nobody waits for any more hands its
    // server to nobody, which ends it.
    let start = tokio::task::spawn_blocking(move || Server::start(&config, &version, &database));
    let mut server = start
        .await
        .map_err(|error| ConvertError::Failed(error.to_string()))??;
    let outcome = tokio::select! {
        biased;
        () = &mut stopped => Err(ConvertError::Stopped),
        outcome = tokio::time::timeout_at(deadline, server.finished(completed)) => {
            outcome.unwrap_or(Err(ConvertError::TimedOut))
        }
    };
    let database = server.database.clone();
    tokio::task::spawn_blocking(move || server.stop())
        .await
        .map_err(|error| ConvertError::Failed(error.to_string()))?
        .map_err(|error| ConvertError::Failed(format!("the server didn't end: {error}")))?;
    outcome.map(|()| database)
}

struct Server {
    /// `None` once it has ended.
    child: Option<Child>,
    database: PathBuf,
    log: PathBuf,
    password: String,
}

impl Server {
    fn start(config: &HostConfig, version: &str, database: &Path) -> Result<Self, HostError> {
        let tree = prepare_tree(config, None, false, version)?;
        let data = tree.state_dir.join("data/opencode");
        private_dir(&data)?;
        let placed = data.join("opencode.db");
        fs::rename(database, &placed)?;
        let password = random_token();
        let log = tree.state_dir.join(STARTUP_LOG_FILE);
        let output = private_file(&log)?;
        let mut command = Command::new(&tree.executable);
        command
            .args(serve_arguments(0))
            .current_dir(&tree.session_folder)
            .stdin(Stdio::null());
        host_environment(&mut command, &tree, config);
        command.env(PASSWORD_VARIABLE, &password);
        Ok(Self {
            child: Some(Child::spawn(command, output)?),
            database: placed,
            log,
            password,
        })
    }

    /// Wait until the store says that the conversion is complete.
    async fn finished(
        &mut self,
        completed: impl Fn(&Path) -> bool + Clone + Send + 'static,
    ) -> Result<(), ConvertError> {
        let mut client = None;
        let mut ask = Instant::now() + ASK_EVERY;
        loop {
            let exited = self.exited().map_err(HostError::from)?;
            let (look, database) = (completed.clone(), self.database.clone());
            let done = tokio::task::spawn_blocking(move || look(&database)).await;
            if done.map_err(|error| ConvertError::Failed(error.to_string()))? {
                return Ok(());
            }
            if let Some(status) = exited {
                return Err(ConvertError::Failed(format!(
                    "the server ended first ({status})"
                )));
            }
            if Instant::now() >= ask {
                if client.is_none() {
                    client = self.client();
                }
                if let Some(client) = &client {
                    if let Some(reason) = failure(client).await {
                        return Err(ConvertError::Failed(format!(
                            "OpenCode stopped the conversion: {reason}"
                        )));
                    }
                }
                ask = Instant::now() + ASK_EVERY;
            }
            tokio::time::sleep(LOOK_EVERY).await;
        }
    }

    /// Once the server has said which port it listens on.
    fn client(&self) -> Option<Http> {
        let mut start = Vec::new();
        let log = fs::File::open(&self.log).ok()?;
        log.take(1024 * 1024).read_to_end(&mut start).ok()?;
        let port = announced_port(&start)?;
        Http::new(ServerEndpoint {
            base_url: format!("http://127.0.0.1:{port}"),
            password: self.password.clone(),
        })
        .ok()
    }

    fn exited(&mut self) -> io::Result<Option<ExitStatus>> {
        self.child.as_mut().map_or(Ok(None), Child::exited)
    }

    fn stop(mut self) -> io::Result<()> {
        self.child.take().map_or(Ok(()), Child::stop)
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if let Some(child) = self.child.take() {
            // The stop can take seconds, and this may be an async thread.
            let _ = std::thread::Builder::new()
                .name("opencode-converter-stop".into())
                .spawn(move || child.stop());
        }
    }
}

/// The port in the server's own line about it, which has to be complete.
fn announced_port(log: &[u8]) -> Option<u16> {
    const LINE: &[u8] = b"server listening on http://127.0.0.1:";
    log.split_inclusive(|byte| *byte == b'\n')
        .filter_map(|line| line.strip_suffix(b"\n")?.strip_prefix(LINE))
        .find_map(|port| std::str::from_utf8(port).ok()?.trim_end().parse().ok())
}

/// Why OpenCode gave the conversion up, if it did. Its own message can quote a row, so only
/// what kind of error it was is told.
async fn failure(client: &Http) -> Option<&'static str> {
    let status = client
        .json("GET", STATUS_PATH, None, Duration::from_secs(5))
        .await
        .ok()??;
    if status["status"] != "error" {
        return None;
    }
    let message = status["error"].as_str().unwrap_or_default();
    let known = [
        ("JSON", "a row holds broken JSON"),
        ("no such table", "a table is missing"),
        ("no such column", "a column is missing"),
        ("malformed", "the database is damaged"),
        ("disk is full", "the disk is full"),
        ("disk I/O", "the disk failed"),
        ("constraint", "a row breaks a rule of the new tables"),
        ("Failed to copy", "the chat couldn't be copied"),
    ];
    let known = known.iter().find(|(text, _)| message.contains(text));
    Some(known.map_or("an error of another kind", |(_, reason)| reason))
}

#[cfg(not(windows))]
struct Child(identity::OwnedChild);

#[cfg(not(windows))]
impl Child {
    fn spawn(mut command: Command, output: fs::File) -> Result<Self, HostError> {
        command.stdout(output.try_clone()?).stderr(output);
        Ok(Self(identity::OwnedChild::spawn_watched(&mut command)?))
    }

    fn exited(&mut self) -> io::Result<Option<ExitStatus>> {
        self.0.peek_exit()
    }

    fn stop(mut self) -> io::Result<()> {
        let process = self.0.process();
        // A refused TERM is followed by the kill of our own unreaped child.
        let _ = process.signal(identity::TERM);
        let deadline = std::time::Instant::now() + STOP_GRACE;
        while process.peek_exit()?.is_none() {
            if std::time::Instant::now() >= deadline {
                self.0.kill()?;
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        self.0.wait().map(drop)
    }
}

#[cfg(windows)]
struct Child(thalamus_harness::process_identity::WindowsOwnedChild);

#[cfg(windows)]
impl Child {
    fn spawn(command: Command, output: fs::File) -> Result<Self, HostError> {
        use std::os::windows::io::AsHandle;
        use thalamus_harness::process_identity::{
            windows_inheritable, windows_launch_environment, WindowsLaunch, WindowsOwnedChild,
            WindowsStdio,
        };
        let input = windows_inheritable(fs::File::open("NUL")?.as_handle())?;
        let output = windows_inheritable(output.as_handle())?;
        let args: Vec<_> = command.get_args().map(ToOwned::to_owned).collect();
        let environment = windows_launch_environment(&command, false)?;
        Ok(Self(WindowsOwnedChild::spawn_recorded(
            WindowsLaunch {
                executable: Path::new(command.get_program()),
                args: &args,
                environment: Some(&environment),
                working_dir: command.get_current_dir(),
                stdio: WindowsStdio {
                    stdin: input.as_handle(),
                    stdout: output.as_handle(),
                    stderr: output.as_handle(),
                },
                inherited_handles: &[],
            },
            |_| Ok(()),
        )?))
    }

    fn exited(&mut self) -> io::Result<Option<ExitStatus>> {
        self.0.try_wait()
    }

    /// The server takes no word to end on Windows, and what it has committed is safe.
    fn stop(mut self) -> io::Result<()> {
        self.0.end_job()
    }
}

#[cfg(all(test, target_os = "linux"))]
#[path = "convert_tests.rs"]
mod tests;

#[cfg(all(test, windows))]
mod windows_tests {
    use super::*;
    use thalamus_harness::process_identity::proven_gone;

    /// Its descendants are in its job, so they end with it.
    #[test]
    fn the_converters_job_is_empty_after_a_stop() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("log");
        let root = std::env::var_os("SystemRoot").unwrap();
        let shell = Path::new(&root).join(r"System32\WindowsPowerShell\v1.0\powershell.exe");
        let mut command = Command::new(shell);
        command
            .args(["-NoProfile", "-NonInteractive", "-Command"])
            .arg("[Console]::WriteLine('ready'); Start-Sleep 120")
            .current_dir(dir.path());
        let mut child = Child::spawn(command, private_file(&log).unwrap()).unwrap();
        let identity = child.0.identity().clone();
        for _ in 0..600 {
            if fs::read_to_string(&log).unwrap().contains("ready") {
                break;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        assert!(fs::read_to_string(&log).unwrap().contains("ready"));
        assert!(child.exited().unwrap().is_none());
        child.stop().unwrap();
        assert!(proven_gone(&identity));
        // Nothing holds the files any more, so the copy can be deleted.
        fs::remove_file(&log).unwrap();
    }
}
