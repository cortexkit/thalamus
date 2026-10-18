//! Synchronous, deadline-bounded owner of one stdio app-server and its process group.
use crate::config::{EffectiveToolPolicy, SealedConfig};
use crate::gateway::{InstanceToken, INSTANCE_ENV};
use crate::protocol::{self, Event, Id, Method, Reader};
use crate::Result;
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::Path;
use std::process::{Child, ChildStdin, Command, ExitStatus, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};
use thalamus_harness::process_identity as identity;

/// Why a request or event wait failed, and what that did to the process group.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HostError {
    /// Codex answered with a JSON-RPC error: it refused this request and is still usable.
    Rejected { code: i64, message: String },
    /// Refused here before any byte of the request was written; the process is unchanged.
    Refused(String),
    /// The effective-layer audit run before each request failed. The request was not
    /// written; the process group was stopped, because its configuration is not trusted.
    Audit(String),
    /// The deadline passed. For a request the group was stopped, since the request may
    /// have been written and its effect is unknown. For an event wait nothing changed.
    Timeout,
    /// The pipes failed or reached EOF; the group was stopped.
    Transport(String),
    /// A frame broke the pinned protocol profile; the group was stopped.
    Protocol(String),
    /// A reply was well formed but contradicts the sealed launch; the group was stopped.
    Policy(String),
    /// The process group was already stopped.
    Stopped,
}
impl std::fmt::Display for HostError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Rejected { code, message } => write!(f, "Codex RPC {code}: {message}"),
            Self::Refused(m) => write!(f, "refused before writing: {m}"),
            Self::Audit(m) => write!(f, "effective layer audit failed: {m}"),
            Self::Timeout => write!(f, "Codex RPC deadline exceeded"),
            Self::Transport(m) => write!(f, "Codex RPC transport: {m}"),
            Self::Protocol(m) => write!(f, "Codex RPC protocol: {m}"),
            Self::Policy(m) => write!(f, "sealed launch violated: {m}"),
            Self::Stopped => write!(f, "host is stopped"),
        }
    }
}
impl std::error::Error for HostError {}
impl HostError {
    /// Whether this error leaves the process group running.
    fn keeps_process(&self) -> bool {
        matches!(self, Self::Rejected { .. } | Self::Refused(_))
    }
}

pub struct Host {
    config: SealedConfig,
    owner: GroupOwner,
    stdin: Option<ChildStdin>,
    incoming: Receiver<std::result::Result<Value, HostError>>,
    reader: Option<JoinHandle<()>>,
    decoder: Reader<std::io::Empty>,
    events: VecDeque<Event>,
    audited: bool,
    policy: Option<EffectiveToolPolicy>,
}

impl Host {
    /// Requires an absolute executable path and an explicitly created private config.
    /// No module calls this constructor by default. `instance` is the launch's gateway
    /// token; it is set only in the process environment, where the sealed provider's
    /// `env_http_headers` makes Codex send it on every model request.
    pub fn launch(
        binary: &Path,
        config: SealedConfig,
        instance: &InstanceToken,
        timeout: Duration,
    ) -> Result<Self> {
        if !binary.is_absolute() {
            return Err("Codex binary must be absolute".into());
        }
        config.audit_files()?;
        let mut version_cmd = command(binary, &config, instance);
        version_cmd.arg("--version");
        let mut version_owner = GroupOwner::spawn(&mut version_cmd)?;
        let version_stdout = version_owner
            .child
            .stdout
            .take()
            .ok_or("version stdout unavailable")?;
        let (tx, rx) = mpsc::channel();
        let version_reader = thread::spawn(move || {
            let mut text = String::new();
            let result = version_stdout
                .take(4096)
                .read_to_string(&mut text)
                .map(|_| text)
                .map_err(|e| e.to_string());
            let _ = tx.send(result);
        });
        let version = rx
            .recv_timeout(timeout)
            .map_err(|_| "Codex version deadline exceeded".to_string());
        version_owner.stop()?;
        version_reader
            .join()
            .map_err(|_| "version reader panicked")?;
        protocol::version_gate(&version??)?;
        protocol::Capabilities {
            experimental_api: true,
        }
        .validate()?;

        let mut cmd = command(binary, &config, instance);
        cmd.args(["--strict-config", "app-server", "--listen", "stdio://"]);
        let mut owner = GroupOwner::spawn(&mut cmd)?;
        let stdin = owner.child.stdin.take().ok_or("Codex stdin unavailable")?;
        #[cfg(unix)]
        {
            use std::os::fd::AsRawFd;
            let fd = stdin.as_raw_fd();
            let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
            if flags < 0 || unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0
            {
                return Err(std::io::Error::last_os_error().to_string());
            }
        }
        let stdout = owner
            .child
            .stdout
            .take()
            .ok_or("Codex stdout unavailable")?;
        let (tx, incoming) = mpsc::sync_channel(256);
        let reader = thread::spawn(move || {
            let mut input = BufReader::new(stdout);
            loop {
                let mut line = Vec::new();
                let read = input
                    .by_ref()
                    .take((protocol::MAX_LINE + 1) as u64)
                    .read_until(b'\n', &mut line);
                let frame = match read {
                    Ok(0) => Err(HostError::Transport("EOF".into())),
                    Ok(_) if line.len() > protocol::MAX_LINE => {
                        Err(HostError::Protocol("RPC line exceeds profile limit".into()))
                    }
                    Ok(_) => serde_json::from_slice(&line)
                        .map_err(|e| HostError::Protocol(e.to_string())),
                    Err(e) => Err(HostError::Transport(e.to_string())),
                };
                let failed = frame.is_err();
                if tx.send(frame).is_err() || failed {
                    break;
                }
            }
        });
        let mut host = Self {
            config,
            owner,
            stdin: Some(stdin),
            incoming,
            reader: Some(reader),
            decoder: Reader::new(std::io::empty()),
            events: VecDeque::new(),
            audited: false,
            policy: None,
        };
        let initialized = host
            .call_unchecked(Method::Initialize, protocol::initialize_params(), timeout)
            .map_err(|e| e.to_string())?;
        if initialized.get("codexHome").and_then(Value::as_str) != host.config.home().to_str() {
            return Err("app-server did not use the private CODEX_HOME".into());
        }
        host.write(
            &json!({"jsonrpc":"2.0","method":"initialized"}),
            Instant::now() + timeout,
        )
        .map_err(|e| e.to_string())?;
        host.audit(timeout).map_err(|e| e.to_string())?;
        Ok(host)
    }

    pub fn identity(&self) -> &identity::ProcessIdentity {
        &self.owner.identity
    }
    /// Consult the shared kernel identity record rather than treating a closed RPC pipe as
    /// proof that Codex exited; `None` means the identity check itself was inconclusive.
    pub fn process_alive(&self) -> Option<bool> {
        match identity::read_identity(self.identity().pid) {
            Ok(Some(current)) => Some(current == *self.identity()),
            Ok(None) => Some(false),
            Err(_) => None,
        }
    }
    /// Resolve a host failure from the child wait status or the shared process identity.
    /// This is called before the runner's cleanup stop ladder, so a later signal from our
    /// cleanup cannot be mistaken for the cause of the original failure.
    pub fn exit_reason(&mut self) -> thalamus_harness::contract::ExitReason {
        self.owner.exit_reason()
    }
    pub fn workspace(&self) -> std::path::PathBuf {
        self.config.workspace()
    }
    pub fn active(&self) -> Option<(&str, &str)> {
        self.decoder.active()
    }
    /// The sandbox and tool set the last passing effective-layer audit verified; `None`
    /// until an audit passes.
    pub fn tool_policy(&self) -> Option<&EffectiveToolPolicy> {
        self.policy.as_ref()
    }

    /// The process can still be written to and read from. False once the group was stopped
    /// or Codex closed its output (for example because the process died).
    pub fn is_alive(&self) -> bool {
        self.stdin.is_some() && self.reader.as_ref().is_some_and(|r| !r.is_finished())
    }

    fn audit(&mut self, timeout: Duration) -> std::result::Result<(), HostError> {
        self.audited = false;
        self.policy = None;
        let config = self.call_unchecked(
            Method::ConfigRead,
            json!({"includeLayers":true,"cwd":self.config.workspace()}),
            timeout,
        )?;
        let skills = self.call_unchecked(
            Method::SkillsList,
            json!({"cwds":[self.config.workspace()],"forceReload":true}),
            timeout,
        )?;
        let audit = self.config.audit_effective(&config, &skills);
        self.policy = Some(audit.map_err(HostError::Policy)?);
        self.audited = true;
        Ok(())
    }

    /// An RPC failure is not a delivery receipt; the caller owns retry policy. A JSON-RPC
    /// error reply or a local refusal leaves the process running. Transport loss, a protocol
    /// violation, a reply deadline (the request may have been written, so its effect is
    /// unknown) and a failed audit stop the group.
    pub fn call(
        &mut self,
        method: Method,
        params: Value,
        timeout: Duration,
    ) -> std::result::Result<Value, HostError> {
        let result = self.call_audited(method, params, timeout);
        if let Err(error) = &result {
            if !error.keeps_process() {
                let _ = self.stop();
            }
        }
        result
    }

    fn call_audited(
        &mut self,
        method: Method,
        params: Value,
        timeout: Duration,
    ) -> std::result::Result<Value, HostError> {
        if self.stdin.is_none() {
            return Err(HostError::Stopped);
        }
        if !self.audited {
            return Err(HostError::Refused(
                "effective layer audit has not passed".into(),
            ));
        }
        self.audit(timeout)
            .map_err(|error| HostError::Audit(error.to_string()))?;
        if method == Method::ThreadStart
            && (params["cwd"].as_str() != self.config.workspace().to_str()
                || params["model"] != "gpt-5.4"
                || params["modelProvider"] != "thalamus"
                || params["baseInstructions"] != "Private offline harness session."
                || params["approvalPolicy"] != "never"
                || params["sandbox"] != crate::config::SANDBOX_MODE)
        {
            return Err(HostError::Refused(
                "thread/start attempted to change sealed launch pins".into(),
            ));
        }
        let result = self.call_unchecked(method, params, timeout)?;
        if method == Method::ThreadStart {
            self.config
                .audit_instruction_sources(&result)
                .map_err(HostError::Policy)?;
            self.config
                .audit_thread_sandbox(&result)
                .map_err(HostError::Policy)?;
        }
        if method == Method::ThreadResume {
            self.audit_resume(&result).map_err(HostError::Policy)?;
        }
        Ok(result)
    }

    /// A resumed thread must belong to this sealed root. Resuming by id in the same private
    /// home was measured (`harness-step3-codex.md` §1.2). The resume reply carries the
    /// thread's historical `thread.cwd` beside the new process's effective `cwd`, and the two
    /// differ when a rollout is moved to another workspace (§7.4); this profile only reopens
    /// the root that created the thread, so both must name this workspace.
    fn audit_resume(&self, result: &Value) -> Result<()> {
        let workspace = self.config.workspace();
        for cwd in [&result["cwd"], &result["thread"]["cwd"]] {
            if !cwd.is_null() && cwd.as_str() != workspace.to_str() {
                return Err(format!("resumed thread is outside this workspace: {cwd}"));
            }
        }
        if result.get("instructionSources").is_some() {
            self.config.audit_instruction_sources(result)?;
        }
        if result.get("sandbox").is_some() {
            self.config.audit_thread_sandbox(result)?;
        }
        Ok(())
    }

    fn call_unchecked(
        &mut self,
        method: Method,
        params: Value,
        timeout: Duration,
    ) -> std::result::Result<Value, HostError> {
        let request = self
            .decoder
            .request(method, params)
            .map_err(HostError::Refused)?;
        let id: Id = serde_json::from_value(request["id"].clone())
            .map_err(|e| HostError::Refused(e.to_string()))?;
        let deadline = Instant::now() + timeout;
        self.write(&request, deadline)?;
        loop {
            let event = self.receive(deadline)?;
            match event {
                Event::Reply {
                    id: reply, result, ..
                } if reply == id => return Ok(result),
                Event::Error {
                    id: reply,
                    code,
                    message,
                    ..
                } if reply == id => return Err(HostError::Rejected { code, message }),
                event => self.events.push_back(event),
            }
        }
    }

    /// The next notification or reverse request. Reaching the deadline returns `Timeout`
    /// and leaves the process running: an idle thread sends nothing, and a stalled model
    /// stream is not proof the app-server died (`harness-step3-codex.md` §7.2). Transport
    /// loss and protocol violations stop the group.
    pub fn next_event(&mut self, timeout: Duration) -> std::result::Result<Event, HostError> {
        if let Some(event) = self.events.pop_front() {
            return Ok(event);
        }
        if self.stdin.is_none() {
            return Err(HostError::Stopped);
        }
        let result = self.receive(Instant::now() + timeout);
        if let Err(error) = &result {
            if *error != HostError::Timeout {
                let _ = self.stop();
            }
        }
        result
    }

    pub fn answer(
        &mut self,
        id: &Id,
        result: Value,
        timeout: Duration,
    ) -> std::result::Result<(), HostError> {
        let frame = self
            .decoder
            .reply_to_server(id, result)
            .map_err(HostError::Refused)?;
        let result = self.write(&frame, Instant::now() + timeout);
        if result.is_err() {
            let _ = self.stop();
        }
        result
    }

    fn receive(&mut self, deadline: Instant) -> std::result::Result<Event, HostError> {
        let timeout = deadline.saturating_duration_since(Instant::now());
        let frame = match self.incoming.recv_timeout(timeout) {
            Ok(frame) => frame?,
            Err(mpsc::RecvTimeoutError::Timeout) => return Err(HostError::Timeout),
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                return Err(HostError::Transport("RPC reader ended".into()))
            }
        };
        self.decoder.decode(frame).map_err(HostError::Protocol)
    }
    fn write(&mut self, value: &Value, deadline: Instant) -> std::result::Result<(), HostError> {
        let input = self.stdin.as_mut().ok_or(HostError::Stopped)?;
        let mut bytes = serde_json::to_vec(value).map_err(|e| HostError::Refused(e.to_string()))?;
        bytes.push(b'\n');
        if bytes.len() > protocol::MAX_LINE {
            return Err(HostError::Refused(
                "outgoing RPC exceeds profile limit".into(),
            ));
        }
        let mut remaining = bytes.as_slice();
        while !remaining.is_empty() {
            if Instant::now() >= deadline {
                return Err(HostError::Timeout);
            }
            match input.write(remaining) {
                Ok(0) => return Err(HostError::Transport("Codex stdin closed".into())),
                Ok(n) => remaining = &remaining[n..],
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(2))
                }
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                Err(e) => return Err(HostError::Transport(e.to_string())),
            }
        }
        Ok(())
    }
    pub fn stop(&mut self) -> Result<()> {
        self.audited = false;
        self.stdin.take();
        let result = self.owner.stop();
        // Drain a full bounded inbox while the reader exits, otherwise a sender
        // blocked on a notification burst could deadlock joining the reader.
        if let Some(reader) = self.reader.take() {
            while !reader.is_finished() {
                let _ = self.incoming.recv_timeout(Duration::from_millis(10));
            }
            reader.join().map_err(|_| "RPC reader panicked")?;
        }
        result
    }
}
impl Drop for Host {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}
fn command(binary: &Path, config: &SealedConfig, instance: &InstanceToken) -> Command {
    let mut cmd = Command::new(binary);
    cmd.env_clear()
        .envs(config.environment())
        .env(INSTANCE_ENV, instance.as_str())
        .current_dir(config.workspace())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    cmd
}

struct GroupOwner {
    child: Child,
    identity: identity::ProcessIdentity,
    stopped: bool,
}
impl GroupOwner {
    fn exit_reason(&mut self) -> thalamus_harness::contract::ExitReason {
        use thalamus_harness::contract::ExitReason;

        if self.stopped {
            return ExitReason::Stopped;
        }
        match self.child.try_wait() {
            Ok(Some(status)) => exit_status_reason(&status),
            Ok(None) => match identity::read_identity(self.identity.pid) {
                Ok(Some(current)) if current == self.identity => ExitReason::TransportLost,
                _ => ExitReason::Unknown,
            },
            Err(_) => ExitReason::Unknown,
        }
    }

    fn spawn(cmd: &mut Command) -> Result<Self> {
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            cmd.process_group(0);
        }
        #[cfg(not(unix))]
        {
            return Err("sealed launch requires Unix process groups".into());
        }
        let mut child = cmd.spawn().map_err(|e| e.to_string())?;
        let pid = child.id();
        let identity = match identity::read_identity(pid) {
            Ok(Some(id)) if id.pid == id.group && identity::current_uid().ok() == Some(id.uid) => {
                id
            }
            result => {
                // process_group(0) created a group numbered by this child's PID.
                // Even if the child exits before its kernel start stamp is read,
                // retaining the unreaped Child prevents reuse of that PID/group.
                // Kill the reserved group before wait releases the reservation.
                let _ = reserved_group_signal(pid, identity::KILL);
                let _ = child.wait();
                return Err(format!(
                    "could not capture private process identity: {result:?}"
                ));
            }
        };
        Ok(Self {
            child,
            identity,
            stopped: false,
        })
    }
    fn stop(&mut self) -> Result<()> {
        if self.stopped {
            return Ok(());
        }
        // Do not try_wait/wait before the final group signal. An unreaped leader
        // reserves its PID, so its group number cannot be reused after leader exit.
        // The shared check verifies a live leader's start stamp, group and user.
        // For an exited leader, retaining the unreaped Child prevents PID reuse.
        let checked =
            identity::signal_checked(&self.identity, identity::TERM).map_err(|e| e.to_string());
        let term = match checked {
            Ok(true) => Ok(()),
            Ok(false) => reserved_group_signal(self.identity.group, identity::TERM),
            Err(e) => Err(e),
        };
        thread::sleep(Duration::from_millis(50));
        let kill = reserved_group_signal(self.identity.group, identity::KILL);
        kill?;
        // wait reaps the child and releases its PID. A subsequent signal could
        // target an unrelated group if the kernel reused that number.
        self.stopped = true;
        self.child.wait().map_err(|e| e.to_string())?;
        term
    }
}

fn exit_status_reason(status: &ExitStatus) -> thalamus_harness::contract::ExitReason {
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        thalamus_harness::contract::ExitReason::from_exit_status(status.code(), status.signal())
    }
    #[cfg(not(unix))]
    {
        thalamus_harness::contract::ExitReason::from_exit_status(status.code(), None)
    }
}
impl Drop for GroupOwner {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}
fn reserved_group_signal(group: u32, signal: i32) -> Result<()> {
    if group == 0 || group > i32::MAX as u32 {
        return Err("invalid private group".into());
    }
    #[cfg(unix)]
    {
        identity::signal_owned_group(group, signal)
            .map(|_| ())
            .map_err(|e| e.to_string())
    }
    #[cfg(not(unix))]
    {
        let _ = signal;
        Err("process groups unsupported".into())
    }
}

#[cfg(test)]
mod tests;
