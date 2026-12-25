//! One run of OpenCode 2 on a database that only OpenCode 1 has written. OpenCode converts
//! such a store when it starts, so it is started on it, watched until the store says that
//! the conversion is complete, and stopped.
//!
//! The server ([`PrivateServer`]) gets private folders, no plugins and no logins.

use super::{
    host_environment,
    identity::HostEnvironment,
    prepare_tree, private_dir,
    private_server::{PrivateServer, STOP_GRACE},
    probe_version, HostConfig, HostError, STARTUP_BUDGET,
};
use crate::http::Http;

use std::{
    fs,
    future::Future,
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};
use tokio::time::Instant;

/// How often the store is asked whether the conversion is complete.
const LOOK_EVERY: Duration = Duration::from_millis(100);
/// How often the server is asked whether the conversion failed: it goes on serving then,
/// and the store doesn't say so.
const ASK_EVERY: Duration = Duration::from_secs(1);
const STATUS_PATH: &str = "/api/experimental/migration/v1";

pub struct Conversion {
    pub executable: PathBuf,
    /// A private folder for everything of this run.
    pub folder: PathBuf,
    /// The database to convert, on the same volume as `folder`. It is moved into it.
    pub database: PathBuf,
    pub limit: Duration,
    /// [`HostConfig::proxy`].
    pub proxy: std::collections::BTreeMap<String, String>,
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
        proxy: conversion.proxy,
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
    let start = tokio::task::spawn_blocking(move || Converter::start(&config, &version, &database));
    let mut converter = start
        .await
        .map_err(|error| ConvertError::Failed(error.to_string()))??;
    let outcome = tokio::select! {
        biased;
        () = &mut stopped => Err(ConvertError::Stopped),
        outcome = tokio::time::timeout_at(deadline, converter.finished(completed)) => {
            outcome.unwrap_or(Err(ConvertError::TimedOut))
        }
    };
    let Converter { server, database } = converter;
    tokio::task::spawn_blocking(move || server.stop(STOP_GRACE))
        .await
        .map_err(|error| ConvertError::Failed(error.to_string()))?
        .map_err(|error| ConvertError::Failed(format!("the server didn't end: {error}")))?;
    outcome.map(|()| database)
}

struct Converter {
    server: PrivateServer,
    database: PathBuf,
}

impl Converter {
    fn start(config: &HostConfig, version: &str, database: &Path) -> Result<Self, HostError> {
        let tree = prepare_tree(config, None, false, version)?;
        let data = tree.state_dir.join("data/opencode");
        private_dir(&data)?;
        let placed = data.join("opencode.db");
        fs::rename(database, &placed)?;
        let mut command = Command::new(&tree.executable);
        command.current_dir(&tree.session_folder);
        host_environment(&mut command, &tree, config);
        Ok(Self {
            server: PrivateServer::start(command, HostEnvironment::Inherit)?,
            database: placed,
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
            let exited = self.server.exited().map_err(HostError::from)?;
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
                    client = self.server.client();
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
