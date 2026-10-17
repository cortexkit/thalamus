//! The runner's connection to a real app-server: the sealed `crate::host::Host`. `Host` stops its
//! process group on any failed call or missed event deadline, so after one error this
//! connection reports itself dead.
use super::*;
use crate::config::SealedConfig;
use crate::host::Host;
use std::path::PathBuf;

/// `Host` reports a JSON-RPC error reply as `Codex RPC <code>: <message>`.
const RPC_ERROR_PREFIX: &str = "Codex RPC ";
/// `Host` and its protocol reader refuse these before writing any byte of the request.
const REFUSED_BEFORE_WRITE: &[&str] = &[
    "host is stopped",
    "effective layer audit has not passed",
    "initialize has not completed",
    "one thread per app-server process",
    "request targets another enrolled thread",
    "compaction turns cannot be steered",
    "steer does not match the active turn",
    "turn/start while busy is not a queue",
    "interrupt does not match the active turn",
    "outgoing RPC exceeds profile limit",
];

/// Classify a `Host::call` error. Anything not known to precede the write is uncertain.
pub(super) fn classify(error: &str) -> CallError {
    if let Some((code, message)) = error
        .strip_prefix(RPC_ERROR_PREFIX)
        .and_then(|rest| rest.split_once(": "))
    {
        if let Ok(code) = code.parse() {
            return CallError::Rejected {
                code,
                message: message.into(),
            };
        }
    }
    if REFUSED_BEFORE_WRITE.contains(&error) {
        return CallError::NotWritten(error.into());
    }
    CallError::Uncertain(error.into())
}

pub struct HostConnection {
    host: Host,
    alive: bool,
}
impl HostConnection {
    pub fn new(host: Host) -> Self {
        Self { host, alive: true }
    }
}
impl Connection for HostConnection {
    fn thread_start_params(&self) -> Value {
        // `Host::call` refuses a thread/start that differs from these sealed pins.
        json!({
            "cwd": self.host.workspace(),
            "model": "gpt-5.4",
            "modelProvider": "thalamus",
            "baseInstructions": "Private offline harness session.",
            "approvalPolicy": "never",
            "sandbox": "read-only",
        })
    }
    fn call(
        &mut self,
        method: Method,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, CallError> {
        if !self.alive {
            return Err(CallError::NotWritten("host is stopped".into()));
        }
        self.host.call(method, params, timeout).map_err(|error| {
            self.alive = false;
            classify(&error)
        })
    }
    fn next_event(&mut self, timeout: Duration) -> Result<Event, String> {
        if !self.alive {
            return Err("host is stopped".into());
        }
        self.host
            .next_event(timeout)
            .inspect_err(|_| self.alive = false)
    }
    fn answer(&mut self, id: &Id, result: Value, timeout: Duration) -> Result<(), String> {
        if !self.alive {
            return Err("host is stopped".into());
        }
        self.host
            .answer(id, result, timeout)
            .inspect_err(|_| self.alive = false)
    }
    fn alive(&self) -> bool {
        self.alive
    }
    fn stop(&mut self) {
        self.alive = false;
        let _ = self.host.stop();
    }
}

/// Launches each session's app-server from a new sealed private root under `root`.
pub struct HostLauncher {
    pub binary: PathBuf,
    pub root: PathBuf,
    pub provider_url: String,
    pub timeout: Duration,
}
impl Launcher for HostLauncher {
    fn launch(
        &self,
        host: &HostHandle,
        mode: &LaunchMode,
    ) -> Result<Box<dyn Connection>, LaunchError> {
        if host.harness != HarnessIdentity::Codex {
            return Err(LaunchError::Unavailable);
        }
        if let LaunchMode::Resume { .. } = mode {
            // A sealed root is created fresh and never reopened, and this profile refuses
            // resume-by-path imports, so a new process cannot reach an earlier thread yet.
            return Err(LaunchError::Unsupported);
        }
        let root = self
            .root
            .join(format!("codex-{:032x}", rand::random::<u128>()));
        let config = SealedConfig::create(&root, &self.provider_url)
            .map_err(|_| LaunchError::Unavailable)?;
        let host = Host::launch(&self.binary, config, self.timeout)
            .map_err(|_| LaunchError::Unavailable)?;
        Ok(Box::new(HostConnection::new(host)))
    }
}
