//! The generic runner's Pi lifecycle, deliberately without a model-turn API.
//! Binding is durable before even a version probe runs. Pi alone writes its JSONL;
//! an unflushed session can restart by ID, but a flushed one always reopens its exact file.

use crate::{host, rpc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, Read, Write},
    os::{fd::AsRawFd, unix::fs::OpenOptionsExt},
    path::{Path, PathBuf},
    time::Duration,
};

pub const EXTENSION_PROTOCOL: &str = "thalamus-pi-lifecycle/v1";
pub const EXTENSION_VERSION: &str = "1";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PiSessionBinding {
    pub harness: String,
    pub native_session_id: String,
    pub exact_session_file: Option<PathBuf>,
    pub project_root: PathBuf,
    pub private_state_root: PathBuf,
    pub session_dir: PathBuf,
    pub executable: PathBuf,
    pub pi_version: String,
    pub node: PathBuf,
    pub node_version: String,
    pub extension_protocol: String,
    pub generation: u64,
}

#[derive(Debug)]
pub enum Error {
    Host(host::HostError),
    Io(std::io::Error),
    Rpc(rpc::RpcError),
    Refused(&'static str),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Pi lifecycle: {self:?}")
    }
}
impl std::error::Error for Error {}
impl From<host::HostError> for Error {
    fn from(value: host::HostError) -> Self {
        Self::Host(value)
    }
}
impl From<std::io::Error> for Error {
    fn from(value: std::io::Error) -> Self {
        Self::Io(value)
    }
}
impl From<rpc::RpcError> for Error {
    fn from(value: rpc::RpcError) -> Self {
        Self::Rpc(value)
    }
}

/// One owner and one child per durable binding. No transport or prompt handle escapes.
pub struct PiSessionDriver {
    binding: PiSessionBinding,
    host: host::PiHost,
    rpc: rpc::RpcClient,
    timeout: Duration,
}

impl PiSessionDriver {
    /// `config.executable` is the pinned package's CLI JavaScript entry, not a shell
    /// launcher. It is executed with `config.node`, whose exact runtime is checked.
    pub async fn start(
        mut config: host::HostConfig,
        native_session_id: String,
        private_state_root: PathBuf,
        bridge: host::BridgeLaunch,
        timeout: Duration,
    ) -> Result<Self, Error> {
        if !private_state_root.is_absolute() {
            return Err(Error::Refused("private_root_not_absolute"));
        }
        host::private_dir(&private_state_root)?;
        let root = fs::canonicalize(private_state_root)?;
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(root.join("owner.lock"))?;
        // SAFETY: the live file descriptor is owned by this driver until its child stops.
        if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
            return Err(Error::Refused("session_already_owned"));
        }
        let lock = host::ManagedOwnership::from_locked_file(lock);
        let session_dir = root.join("sessions");
        host::private_dir(&session_dir)?;
        let mut binding = PiSessionBinding {
            harness: "pi".into(),
            native_session_id,
            exact_session_file: None,
            project_root: fs::canonicalize(&config.project_dir)?,
            private_state_root: root.clone(),
            session_dir: session_dir.clone(),
            executable: fs::canonicalize(&config.executable)?,
            pi_version: host::PINNED_VERSION.into(),
            node: fs::canonicalize(&config.node)?,
            node_version: host::PINNED_NODE_VERSION.into(),
            extension_protocol: EXTENSION_PROTOCOL.into(),
            generation: 1,
        };
        let binding_path = root.join("binding.json");
        if binding_path.try_exists()? {
            let previous: PiSessionBinding = serde_json::from_reader(File::open(&binding_path)?)
                .map_err(|_| Error::Refused("binding_corrupt"))?;
            let mut expected = binding.clone();
            expected.exact_session_file = previous.exact_session_file.clone();
            expected.generation = previous.generation;
            if previous != expected {
                return Err(Error::Refused("binding_drift"));
            }
            binding.generation = previous
                .generation
                .checked_add(1)
                .ok_or(Error::Refused("generation_exhausted"))?;
        }
        binding.exact_session_file = resolve_session_file(&binding)?;
        persist_binding(&binding)?;
        config.project_dir = binding.project_root.clone();
        config.session_dir = session_dir;
        config.launch_dir = root.join(format!("launch-{}", binding.generation));
        let (host, stdio) = host::start_managed(
            config,
            host::SessionStart::Open(binding.native_session_id.clone()),
            bridge,
            host::ManagedLaunch {
                generation: binding.generation,
                exact_file: binding.exact_session_file.clone(),
                ownership: lock,
            },
        )
        .await?;
        let (rpc, mut events) = rpc::RpcClient::spawn(stdio.stdout, stdio.stdin);
        let mut driver = Self {
            binding,
            host,
            rpc,
            timeout,
        };
        let result = driver.handshake(&mut events).await;
        if let Err(error) = result {
            driver.rpc.shutdown().await;
            driver.host.shutdown().await?;
            return Err(error);
        }
        Ok(driver)
    }

    pub fn binding(&self) -> &PiSessionBinding {
        &self.binding
    }

    async fn handshake(&mut self, events: &mut rpc::Events) -> Result<(), Error> {
        let deadline = tokio::time::Instant::now() + self.timeout;
        let mut hello = None;
        for _ in 0..64 {
            let event = tokio::time::timeout_at(deadline, events.next())
                .await
                .map_err(|_| Error::Refused("extension_missing"))?
                .ok_or(Error::Refused("extension_eof"))?;
            if event["type"] == "extension_ui_request" && event["method"] == "notify" {
                if let Some(message) = event["message"].as_str() {
                    if let Ok(value) = serde_json::from_str::<Value>(message) {
                        if value["type"] == "thalamus_lifecycle" {
                            hello = Some(value);
                            break;
                        }
                    }
                }
            }
        }
        let hello = hello.ok_or(Error::Refused("extension_missing"))?;
        if hello["protocol"] != EXTENSION_PROTOCOL
            || hello["version"] != EXTENSION_VERSION
            || hello["pi_version"] != host::PINNED_VERSION
        {
            return Err(Error::Refused("extension_version"));
        }
        if hello["generation"]
            .as_str()
            .and_then(|value| value.parse::<u64>().ok())
            != Some(self.binding.generation)
            || hello["session_id"] != self.binding.native_session_id
        {
            return Err(Error::Refused("extension_identity"));
        }
        if hello["failure"] == "settings_drift" {
            return Err(Error::Refused("settings_drift"));
        }
        if hello["capabilities"]
            != json!({"settings_assertion":true,"no_turns":true,"token_fd_closed":true})
        {
            return Err(Error::Refused("extension_incapable"));
        }
        if hello["project_trusted"] != false
            || !safe_settings(&hello["effective_settings"])
            || !safe_settings(&hello["global_settings"])
        {
            return Err(Error::Refused("settings_drift"));
        }
        let state = self.state().await?;
        let file = PathBuf::from(
            state["sessionFile"]
                .as_str()
                .ok_or(Error::Refused("session_path_missing"))?,
        );
        if !file.is_absolute()
            || file.parent() != Some(self.binding.session_dir.as_path())
            || file.extension().and_then(|s| s.to_str()) != Some("jsonl")
            || self
                .binding
                .exact_session_file
                .as_ref()
                .is_some_and(|expected| expected != &file)
        {
            return Err(Error::Refused("session_path_mismatch"));
        }
        if file.try_exists()? {
            validate_header(&file, &self.binding)?;
        }
        self.binding.exact_session_file = Some(file);
        persist_binding(&self.binding)?;
        self.assert_settings().await
    }

    async fn call(&self, command: rpc::Command) -> Result<Value, Error> {
        let response = self.rpc.call(&command, self.timeout).await?;
        if !response.success || response.command != command.encode("")["type"] {
            return Err(Error::Refused("rpc_command_refused"));
        }
        Ok(response.data)
    }

    async fn state(&self) -> Result<Value, Error> {
        let state = self.call(rpc::Command::GetState).await?;
        if state["sessionId"] != self.binding.native_session_id {
            return Err(Error::Refused("session_identity"));
        }
        Ok(state)
    }

    pub async fn assert_settings(&self) -> Result<(), Error> {
        let settings: Value = serde_json::from_reader(File::open(
            self.host.record().agent_dir.join("settings.json"),
        )?)
        .map_err(|_| Error::Refused("settings_drift"))?;
        let state = self.state().await?;
        if !safe_settings(&settings)
            || state["autoCompactionEnabled"] != false
            || state["steeringMode"] != "all"
        {
            return Err(Error::Refused("settings_drift"));
        }
        Ok(())
    }

    /// Queue clearing must be acknowledged before abort, and abort before idle proof.
    /// Pending inputs cannot survive into a replacement run.
    pub async fn abort_and_drain(&self) -> Result<(), Error> {
        self.call(rpc::Command::ClearQueue).await?;
        self.call(rpc::Command::Abort).await?;
        let state = self.state().await?;
        if state["isStreaming"] != false
            || state["isCompacting"] != false
            || state["pendingMessageCount"] != 0
        {
            return Err(Error::Refused("abort_not_idle"));
        }
        self.assert_settings().await
    }

    pub async fn shutdown(mut self) -> Result<host::StopReport, Error> {
        let drained = self.abort_and_drain().await;
        self.rpc.shutdown().await;
        let report = self.host.shutdown().await?;
        drained?;
        Ok(report)
    }
}

fn safe_settings(value: &Value) -> bool {
    value["compaction"]["enabled"] == false
        && value["retry"]["enabled"] == false
        && value["cacheWarming"] == "off"
        && value["steeringMode"] == "all"
}

fn resolve_session_file(binding: &PiSessionBinding) -> Result<Option<PathBuf>, Error> {
    let mut files = fs::read_dir(&binding.session_dir)?.collect::<Result<Vec<_>, _>>()?;
    if files.len() > 1 {
        return Err(Error::Refused("session_ambiguous"));
    }
    let Some(file) = files.pop() else {
        return Ok(None);
    };
    let path = file.path();
    validate_header(&path, binding)?;
    Ok(Some(path))
}

fn validate_header(path: &Path, binding: &PiSessionBinding) -> Result<(), Error> {
    if !fs::symlink_metadata(path)?.is_file()
        || path.extension().and_then(|s| s.to_str()) != Some("jsonl")
    {
        return Err(Error::Refused("session_header_corrupt"));
    }
    let mut first = String::new();
    BufReader::new(File::open(path)?.take(1024 * 1024)).read_line(&mut first)?;
    let header: Value =
        serde_json::from_str(&first).map_err(|_| Error::Refused("session_header_corrupt"))?;
    if !first.ends_with('\n')
        || header["type"] != "session"
        || header["version"] != 3
        || !header["timestamp"].is_string()
    {
        return Err(Error::Refused("session_header_corrupt"));
    }
    if header["id"] != binding.native_session_id {
        return Err(Error::Refused("session_header_id"));
    }
    let cwd = header["cwd"]
        .as_str()
        .ok_or(Error::Refused("session_header_cwd"))?;
    if fs::canonicalize(cwd).ok().as_ref() != Some(&binding.project_root) {
        return Err(Error::Refused("session_header_cwd"));
    }
    Ok(())
}

fn persist_binding(binding: &PiSessionBinding) -> Result<(), Error> {
    let temporary = binding.private_state_root.join("binding.pending");
    #[cfg(unix)]
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(&temporary)?;
    #[cfg(windows)]
    let mut file = broca_owner_only::OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&temporary)?;
    serde_json::to_writer(&mut file, binding).map_err(|_| Error::Refused("binding_serialize"))?;
    file.write_all(b"\n")?;
    file.sync_all()?;
    fs::rename(temporary, binding.private_state_root.join("binding.json"))?;
    thalamus_harness::files::sync_dir(&binding.private_state_root)?;
    Ok(())
}

#[cfg(test)]
mod tests;
