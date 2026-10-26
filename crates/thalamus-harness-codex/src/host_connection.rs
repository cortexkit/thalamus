//! The connection to a real app-server: the sealed `crate::host::Host`, whose
//! typed errors say whether a request was written and whether the process survived.
use crate::config::{SealedConfig, ToolFrontBinding};
use crate::gateway::{GatewayConnection, GatewayLaunch, GatewayRegistry};
use crate::host::{Host, HostError};
use crate::protocol::{Event, Id, Method};
use crate::transport::{CallError, Connection, EventError, LaunchError, LaunchMode, Launcher};
use serde_json::{json, Value};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use thalamus_harness::contract::{HarnessIdentity, HostHandle};

/// Map a `Host` error to what it means for a delivery.
pub(super) fn call_error(error: HostError) -> CallError {
    match error {
        HostError::Rejected { code, message } => CallError::Rejected { code, message },
        HostError::Refused(reason) => CallError::Refused(reason),
        // The audit runs before the request is written, and a stopped host writes nothing.
        error @ (HostError::Audit(_) | HostError::Stopped) => {
            CallError::Unavailable(error.to_string())
        }
        error @ (HostError::Timeout
        | HostError::Transport(_)
        | HostError::Protocol(_)
        | HostError::Policy(_)) => CallError::Uncertain(error.to_string()),
    }
}

pub struct HostConnection {
    host: Host,
    locator: Option<String>,
}
impl HostConnection {
    /// `locator` names the host's private root inside its launcher's directory.
    pub fn new(host: Host, locator: Option<String>) -> Self {
        Self { host, locator }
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
            "sandbox": crate::config::SANDBOX_MODE,
        })
    }
    fn locator(&self) -> Option<String> {
        self.locator.clone()
    }
    fn call(
        &mut self,
        method: Method,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, CallError> {
        self.host.call(method, params, timeout).map_err(call_error)
    }
    fn next_event(&mut self, timeout: Duration) -> Result<Event, EventError> {
        self.host.next_event(timeout).map_err(|error| match error {
            HostError::Timeout => EventError::Timeout,
            error => EventError::Gone(error.to_string()),
        })
    }
    fn answer(&mut self, id: &Id, result: Value, timeout: Duration) -> Result<(), CallError> {
        self.host.answer(id, result, timeout).map_err(call_error)
    }
    fn alive(&self) -> bool {
        self.host.is_alive()
    }
    fn process_alive(&self) -> Option<bool> {
        self.host.process_alive()
    }
    fn exit_reason(&mut self) -> thalamus_harness::contract::ExitReason {
        self.host.exit_reason()
    }
    fn stop(&mut self) {
        let _ = self.host.stop();
    }
}

/// Supplies the module-tool front (`crate::mcp::McpServer`) each launched app-server is
/// configured to call. The module binds one front per session, with its own bearer, and
/// returns its `McpServer::binding`; a resumed session may get a new front.
pub trait ToolFronts: Send + Sync {
    fn front(&self, host: &HostHandle, mode: &LaunchMode) -> Result<ToolFrontBinding, LaunchError>;
}

/// Launches each session's app-server from its own sealed private root under `root`, and
/// relaunches it from that same root to resume the session's thread. Every launch is
/// pointed at the gateway's `/codex/` route on `gateway_port` and registered with
/// `gateway` before its process is spawned; see `crate::gateway`. `root` must lie
/// outside any git checkout, which the sealed config's audit enforces.
pub struct HostLauncher {
    binary: PathBuf,
    root: PathBuf,
    gateway_port: u16,
    timeout: Duration,
    fronts: Arc<dyn ToolFronts>,
    gateway: Arc<dyn GatewayRegistry>,
    launched: Mutex<Vec<thalamus_harness::process_identity::ProcessIdentity>>,
}
impl HostLauncher {
    pub fn new(
        binary: PathBuf,
        root: PathBuf,
        gateway_port: u16,
        timeout: Duration,
        fronts: Arc<dyn ToolFronts>,
        gateway: Arc<dyn GatewayRegistry>,
    ) -> Self {
        Self {
            binary,
            root,
            gateway_port,
            timeout,
            fronts,
            gateway,
            launched: Mutex::new(Vec::new()),
        }
    }
    /// Process identities of every app-server this launcher started, oldest first.
    pub fn launched(&self) -> Vec<thalamus_harness::process_identity::ProcessIdentity> {
        lock(&self.launched).clone()
    }
}
/// Private roots are `codex-` plus 32 lowercase hex digits, directly under the launcher's
/// directory; anything else in a locator is refused rather than joined onto a path.
fn root_name(locator: &str) -> bool {
    locator.strip_prefix("codex-").is_some_and(|hex| {
        hex.len() == 32 && hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    })
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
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
        let provider_url = crate::gateway::provider_url(self.gateway_port)
            .map_err(|_| LaunchError::Unavailable)?;
        let (name, config) = match mode {
            LaunchMode::Start => {
                let front = self.fronts.front(host, mode)?;
                let name = format!("codex-{:032x}", rand::random::<u128>());
                let config = SealedConfig::create(&self.root.join(&name), &provider_url, &front)
                    .map_err(|_| LaunchError::Unavailable)?;
                (name, config)
            }
            // Same private home, new process, `thread/resume` by id: the measured resume.
            LaunchMode::Resume { locator, .. } => {
                let name = locator
                    .clone()
                    .filter(|name| root_name(name))
                    .ok_or(LaunchError::SessionGone)?;
                let front = self.fronts.front(host, mode)?;
                let config =
                    SealedConfig::open_existing(&self.root.join(&name), &provider_url, &front)
                        .map_err(|_| LaunchError::SessionGone)?;
                (name, config)
            }
        };
        // Registered before spawn: Codex sends no model request before the first
        // `turn/start`, but the registration must exist before the process can.
        // A failed launch drops `launch`, which unregisters it.
        let launch = GatewayLaunch::register(self.gateway.clone(), crate::config::MODEL)
            .map_err(|_| LaunchError::Unavailable)?;
        let host = Host::launch(&self.binary, config, launch.token(), self.timeout)
            .map_err(|_| LaunchError::Unavailable)?;
        lock(&self.launched).push(host.identity().clone());
        Ok(Box::new(GatewayConnection::new(
            Box::new(HostConnection::new(host, Some(name))),
            launch,
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use thalamus_harness::contract::{HostId, NativeSessionId};

    /// Hands every launch the fixture front from `crate::config::test_front`.
    struct FixedFront;
    impl ToolFronts for FixedFront {
        fn front(&self, _: &HostHandle, _: &LaunchMode) -> Result<ToolFrontBinding, LaunchError> {
            Ok(crate::config::test_front())
        }
    }

    #[test]
    fn host_errors_map_to_whether_the_request_was_written() {
        let rejected = HostError::Rejected {
            code: -32600,
            message: "expected active turn id U but found V".into(),
        };
        assert_eq!(
            call_error(rejected),
            CallError::Rejected {
                code: -32600,
                message: "expected active turn id U but found V".into()
            }
        );
        assert!(matches!(
            call_error(HostError::Refused(
                "steer does not match the active turn".into()
            )),
            CallError::Refused(_)
        ));
        for unavailable in [HostError::Audit("drift".into()), HostError::Stopped] {
            assert!(matches!(call_error(unavailable), CallError::Unavailable(_)));
        }
        for uncertain in [
            HostError::Timeout,
            HostError::Transport("EOF".into()),
            HostError::Protocol("bad frame".into()),
            HostError::Policy("resumed elsewhere".into()),
        ] {
            assert!(matches!(call_error(uncertain), CallError::Uncertain(_)));
        }
        // A resume locator is a root name under the launcher's directory, never a path.
        let scratch = tempfile::tempdir().unwrap();
        let launcher = HostLauncher::new(
            "/nonexistent/codex".into(),
            "/nonexistent".into(),
            1,
            Duration::from_secs(1),
            Arc::new(FixedFront),
            crate::gateway::tests::RecordingRegistry::new(scratch.path().join("events.log")),
        );
        for locator in [
            None,
            Some("../codex-0".to_string()),
            Some("codex-xyz".into()),
        ] {
            assert_eq!(
                launcher
                    .launch(
                        &HostHandle {
                            id: HostId("private".into()),
                            harness: HarnessIdentity::Codex,
                        },
                        &LaunchMode::Resume {
                            thread: NativeSessionId("T".into()),
                            locator
                        }
                    )
                    .err(),
                Some(LaunchError::SessionGone)
            );
        }
    }
}
