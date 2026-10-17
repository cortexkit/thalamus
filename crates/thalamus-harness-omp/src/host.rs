//! One private, tool-free OMP process group per host. No module registration or user cwd.

mod config;
mod process;
pub use config::{qualify_version, HostConfig, PrivateConfig, BUN_VERSION, OMP_VERSION};

use crate::rpc::{self, Command as RpcCommand, Frame, Reply, State};
use rand::RngCore;
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;
use thalamus_harness::process_identity::{IdentityError, ProcessIdentity};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixListener;

type Result<T> = std::result::Result<T, Error>;

#[derive(Debug)]
pub enum Error {
    Io(io::Error),
    Json(serde_json::Error),
    Identity(IdentityError),
    Refused(&'static str),
    Timeout,
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "OMP host: {self:?}")
    }
}
impl std::error::Error for Error {}
impl From<io::Error> for Error {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}
impl From<serde_json::Error> for Error {
    fn from(e: serde_json::Error) -> Self {
        Self::Json(e)
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct NativeSession {
    pub id: String,
    pub file: PathBuf,
}

#[derive(Serialize)]
struct HostRecord<'a> {
    process: &'a ProcessIdentity,
    owner: Option<ProcessIdentity>,
    omp_version: &'static str,
    bun_version: &'static str,
}

pub struct OmpHost {
    group: process::Group,
    input: Option<tokio::process::ChildStdin>,
    output: BufReader<tokio::process::ChildStdout>,
    pub private: PrivateConfig,
    native: Option<NativeSession>,
    omp_process: Option<ProcessIdentity>,
    events: VecDeque<Frame>,
    sequence: u64,
}

impl OmpHost {
    /// A successful spawn is not admission. Both exact version probes, the extension's
    /// authenticated handshake, v1 readiness and a safe state snapshot precede return.
    pub async fn start(mut config: HostConfig) -> Result<Self> {
        if !config.bun.is_absolute() || !config.omp_cli.is_absolute() {
            return Err(Error::Refused("runtime and CLI paths must be absolute"));
        }
        config.bun = fs::canonicalize(&config.bun)?;
        config.omp_cli = fs::canonicalize(&config.omp_cli)?;
        let private = config::prepare(&config)?;
        qualify(&config, &private).await?;
        let listener = UnixListener::bind(private.root.join("bridge.sock"))?;
        let mut secret = [0u8; 32];
        rand::thread_rng().fill_bytes(&mut secret);
        let token: String = secret.iter().map(|b| format!("{b:02x}")).collect();
        let mut command = process::command();
        command
            .arg(&config.bun)
            .arg(&config.omp_cli)
            .args(private.arguments(None))
            .current_dir(&private.cwd)
            .env_clear()
            .envs(&private.env)
            // The extension reads and closes this pipe. Only its descriptor number enters
            // OMP's cached shell environment; token bytes there would reach later tools (§2.7).
            .env("THALAMUS_OMP_TOKEN_FD", "4")
            .stderr(Stdio::null());
        let mut group = process::spawn(&mut command, token.as_bytes())?;
        let input = tokio::process::ChildStdin::from_std(
            group
                .child
                .stdin
                .take()
                .ok_or(Error::Refused("missing stdin"))?,
        )?;
        let output = tokio::process::ChildStdout::from_std(
            group
                .child
                .stdout
                .take()
                .ok_or(Error::Refused("missing stdout"))?,
        )?;
        config::private_write(
            &private.root.join("process.json"),
            &serde_json::to_vec(&HostRecord {
                process: &group.identity,
                owner: thalamus_harness::process_identity::read_identity(std::process::id())
                    .map_err(Error::Identity)?,
                omp_version: OMP_VERSION,
                bun_version: BUN_VERSION,
            })?,
        )?;
        let mut host = Self {
            group,
            input: Some(input),
            output: BufReader::new(output),
            private,
            native: None,
            omp_process: None,
            events: VecDeque::new(),
            sequence: 0,
        };
        let admitted = tokio::time::timeout(Duration::from_secs(15), async {
            let omp_process = authenticate(&listener, &token).await?;
            if omp_process.group != host.group.identity.group
                || omp_process.uid != host.group.identity.uid
            {
                return Err(Error::Refused("bridge process outside owned group"));
            }
            config::private_write(
                &host.private.root.join("omp-process.json"),
                &serde_json::to_vec(&omp_process)?,
            )?;
            host.omp_process = Some(omp_process);
            loop {
                match rpc::read_frame(&mut host.output).await? {
                    Frame::Ready => break,
                    Frame::Other(_) => {}
                    _ => return Err(Error::Refused("activity before readiness")),
                }
            }
            let Reply::State(state) = host.call_inner(RpcCommand::GetState).await? else {
                return Err(Error::Refused("missing initial state"));
            };
            host.confirm_state(&state)?;
            Ok(())
        })
        .await;
        match admitted {
            Ok(Ok(())) => Ok(host),
            Ok(Err(e)) => {
                let _ = host.stop();
                Err(e)
            }
            Err(_) => {
                let _ = host.stop();
                Err(Error::Timeout)
            }
        }
    }

    pub fn process_identity(&self) -> &ProcessIdentity {
        &self.group.identity
    }
    pub fn omp_process_identity(&self) -> &ProcessIdentity {
        self.omp_process
            .as_ref()
            .expect("authenticated OMP process")
    }
    pub fn native_session(&self) -> &NativeSession {
        self.native.as_ref().expect("admitted session")
    }

    pub async fn call(&mut self, command: RpcCommand) -> Result<Reply> {
        if let RpcCommand::Prompt { message, .. } = &command {
            // Builtin slash commands can start additional model requests outside this
            // limited prompt API even with extension discovery disabled (§2.1).
            if message.trim_start().starts_with('/') {
                return Err(Error::Refused("slash commands are not qualified"));
            }
        }
        match tokio::time::timeout(Duration::from_secs(15), self.call_inner(command)).await {
            Ok(Ok(reply)) => Ok(reply),
            Ok(Err(e)) => {
                let _ = self.stop();
                Err(e)
            }
            Err(_) => {
                let _ = self.stop();
                Err(Error::Timeout)
            }
        }
    }

    async fn call_inner(&mut self, command: RpcCommand) -> Result<Reply> {
        self.sequence += 1;
        let id = format!("omp-{}", self.sequence);
        let bytes = command.encode(&id)?;
        self.input
            .as_mut()
            .ok_or(Error::Refused("host stopped"))?
            .write_all(&bytes)
            .await?;
        loop {
            let frame = rpc::read_frame(&mut self.output).await?;
            if let Frame::Response {
                id: actual,
                command: actual_command,
                reply,
            } = frame
            {
                if actual != id || actual_command != command.name() {
                    return Err(Error::Refused("uncorrelated response"));
                }
                if let Reply::State(state) = &reply {
                    self.confirm_state(state)?;
                }
                return Ok(reply);
            }
            if matches!(frame, Frame::Ready) {
                return Err(Error::Refused("duplicate readiness"));
            }
            if self.events.len() == 1024 {
                return Err(Error::Refused("event backlog exceeded"));
            }
            self.events.push_back(frame);
        }
    }

    pub async fn next_event(&mut self) -> Result<Frame> {
        if let Some(frame) = self.events.pop_front() {
            return Ok(frame);
        }
        match tokio::time::timeout(Duration::from_secs(15), rpc::read_frame(&mut self.output)).await
        {
            Ok(Ok(frame)) if !matches!(frame, Frame::Ready | Frame::Response { .. }) => Ok(frame),
            Ok(Ok(_)) => {
                let _ = self.stop();
                Err(Error::Refused("unsolicited response"))
            }
            Ok(Err(e)) => {
                let _ = self.stop();
                Err(e.into())
            }
            Err(_) => {
                let _ = self.stop();
                Err(Error::Timeout)
            }
        }
    }

    fn confirm_state(&mut self, state: &State) -> Result<()> {
        if state.auto_compaction_enabled
            || state.model["api"] != "openai-completions"
            || state.model["provider"] != "thalamus"
            || state.model["id"] != "fixture"
            || state.model["baseUrl"] != self.private.model_base_url
        {
            return Err(Error::Refused("unsafe model or maintenance state"));
        }
        let file = Path::new(&state.session_file);
        if state.session_id.is_empty()
            || file.parent() != Some(self.private.sessions.as_path())
            || file.extension().is_none_or(|ext| ext != "jsonl")
        {
            return Err(Error::Refused("session file outside private sessions"));
        }
        let native = NativeSession {
            id: state.session_id.clone(),
            file: file.to_owned(),
        };
        if let Some(previous) = &self.native {
            if previous != &native {
                return Err(Error::Refused("native session changed outside owner"));
            }
        } else {
            // OMP generates the native id and resumes by file, not by a caller-chosen id.
            // Preserve the pair for later resume/reconciliation; --session-id is not an OMP
            // flag and rewriting a header would break native identity (§2.2 and §4.3).
            config::private_write(
                &self.private.root.join("native-session.json"),
                &serde_json::to_vec(&native)?,
            )?;
            self.native = Some(native);
        }
        Ok(())
    }

    pub fn stop(&mut self) -> Result<()> {
        self.input.take();
        self.group.stop()
    }
}

impl Drop for OmpHost {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

async fn authenticate(listener: &UnixListener, token: &str) -> Result<ProcessIdentity> {
    let (stream, _) = listener.accept().await?;
    let mut stream = BufReader::new(stream);
    let mut bytes = Vec::new();
    // Never accumulate unbounded input from a peer, even on the private socket.
    loop {
        let available = stream.fill_buf().await?;
        if available.is_empty() {
            return Err(Error::Refused("bridge EOF"));
        }
        let end = available.iter().position(|b| *b == b'\n');
        let n = end.unwrap_or(available.len());
        if bytes.len() + n > 512 {
            return Err(Error::Refused("bridge handshake too large"));
        }
        bytes.extend_from_slice(&available[..n]);
        stream.consume(n + usize::from(end.is_some()));
        if end.is_some() {
            break;
        }
    }
    let value: serde_json::Value = serde_json::from_slice(&bytes)?;
    let pid = value["pid"]
        .as_u64()
        .and_then(|n| u32::try_from(n).ok())
        .ok_or(Error::Refused("bridge lacks pid"))?;
    if value != serde_json::json!({"token": token, "omp": OMP_VERSION, "tools": [], "pid": pid}) {
        return Err(Error::Refused("bridge authentication failed"));
    }
    stream.get_mut().write_all(b"{\"ready\":true}\n").await?;
    thalamus_harness::process_identity::read_identity(pid)
        .map_err(Error::Identity)?
        .ok_or(Error::Refused("bridge process already exited"))
}

async fn qualify(config: &HostConfig, private: &PrivateConfig) -> Result<()> {
    let bun = version(&config.bun, &[], private).await?;
    let omp = version(&config.bun, &[config.omp_cli.as_os_str()], private).await?;
    qualify_version(&omp, &bun)
}

async fn version(
    executable: &Path,
    args: &[&std::ffi::OsStr],
    private: &PrivateConfig,
) -> Result<String> {
    let mut command = process::command();
    command
        .arg(executable)
        .args(args)
        .arg("--version")
        .env_clear()
        .envs(&private.env)
        .current_dir(&private.cwd)
        .stderr(Stdio::null());
    let mut group = process::spawn(&mut command, b"")?;
    group.child.stdin.take();
    let stdout = tokio::process::ChildStdout::from_std(
        group
            .child
            .stdout
            .take()
            .ok_or(Error::Refused("missing version stdout"))?,
    )?;
    use tokio::io::AsyncReadExt;
    let mut bytes = Vec::new();
    let read = tokio::time::timeout(
        Duration::from_secs(5),
        stdout.take(257).read_to_end(&mut bytes),
    )
    .await;
    group.stop()?;
    read.map_err(|_| Error::Timeout)??;
    if !group.exit_success() {
        return Err(Error::Refused("version command did not exit successfully"));
    }
    if bytes.len() > 256 {
        return Err(Error::Refused("oversized version output"));
    }
    String::from_utf8(bytes).map_err(|_| Error::Refused("invalid version output"))
}

#[cfg(test)]
mod live;
#[cfg(test)]
mod tests;
