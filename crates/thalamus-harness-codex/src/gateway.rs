//! Registration of harness-launched Codex sessions with the Thalamus gateway, which
//! serves them from ChatGPT subscription accounts on its `/codex/` route.
//!
//! Codex never holds a ChatGPT credential. It is pointed at the gateway with the
//! placeholder bearer of `crate::config::DUMMY_TOKEN`, and every model request
//! carries the launch's opaque token in `x-ck-instance`. The gateway serves a
//! request only when that token names a live registration whose thread is bound
//! and admitted, so the launch follows a fixed order:
//!
//! 1. [`GatewayLaunch::register`] before the app-server is spawned, with no thread;
//! 2. after `thread/start` or `thread/resume` replies, [`GatewayLaunch::bind`] binds
//!    the thread Codex chose and reports the launch admitted;
//! 3. stopping the process unregisters the token.
//!
//! [`GatewayRegistry`] is the seam the module implements on its gateway RPC
//! (`instance.register`, `instance.bind_thread`, `instance.admission`,
//! `instance.unregister`); the `*_params` functions give the exact parameters of
//! each call. Registrations are short-lived and the implementation renews them
//! while the launch lives, as the Claude Code launch client does.
use crate::protocol::{Event, Id, Method};
use crate::transport::{CallError, Connection, EventError};
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;

/// The gateway route Codex is pointed at. Codex appends `/responses` to its
/// `base_url`, so it posts to `/codex/v1/responses`, the route's one endpoint.
pub const ROUTE_BASE_PATH: &str = "/codex/v1";
/// The environment variable Codex reads the launch token from.
pub const INSTANCE_ENV: &str = "THALAMUS_CK_INSTANCE";
/// The header Codex sends the launch token in, on every model request.
pub const INSTANCE_HEADER: &str = "x-ck-instance";
/// The registration lifetime requested; the gateway accepts at most two minutes.
pub const LIFETIME_MS: u64 = 120_000;

/// The provider URL for a gateway listening on loopback `gateway_port`.
pub fn provider_url(gateway_port: u16) -> crate::Result<String> {
    let url = format!("http://127.0.0.1:{gateway_port}{ROUTE_BASE_PATH}");
    crate::config::validate_url(&url)?;
    Ok(url)
}

/// One launch's opaque token: 32 random lowercase hex digits. It is not a provider
/// credential, but it admits model traffic on the launch's account, so it is never
/// printed, written to the private config or argv, or kept after the launch.
pub struct InstanceToken(String);

impl InstanceToken {
    pub fn generate() -> Self {
        Self(format!("{:032x}", rand::random::<u128>()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Debug for InstanceToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("InstanceToken([REDACTED])")
    }
}

/// Why a gateway call failed. The text is the implementation's own fixed reason,
/// never a gateway or vault message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GatewayError(pub String);

impl std::fmt::Display for GatewayError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Codex gateway registration: {}", self.0)
    }
}

impl std::error::Error for GatewayError {}

/// The gateway's registry, as the harness uses it. Calls are synchronous like the host
/// transport; each must return within the launch's RPC deadline.
pub trait GatewayRegistry: Send + Sync {
    /// `instance.register` with [`register_params`]: before spawn, with no thread.
    fn register(&self, token: &InstanceToken, model: &str) -> Result<(), GatewayError>;
    /// `instance.bind_thread` with [`bind_thread_params`].
    fn bind_thread(&self, token: &InstanceToken, thread_id: &str) -> Result<(), GatewayError>;
    /// `instance.admission` with [`admission_params`].
    fn report_admission(&self, token: &InstanceToken, admitted: bool) -> Result<(), GatewayError>;
    /// `instance.unregister` with [`unregister_params`].
    fn unregister(&self, token: &InstanceToken) -> Result<(), GatewayError>;
}

/// A Codex registration: the launch token, the lane's fixed provider and source,
/// the pinned model and the lifetime. It carries no session id, because Codex
/// chooses its thread only after it starts.
pub fn register_params(token: &InstanceToken, model: &str) -> Value {
    json!({
        "instance_token": token.as_str(),
        "harness": "codex",
        "provider": "openai",
        "credential_source": "claustrum",
        "model": model,
        "lifetime_ms": LIFETIME_MS,
    })
}

pub fn bind_thread_params(token: &InstanceToken, thread_id: &str) -> Value {
    json!({"instance_token": token.as_str(), "thread_id": thread_id})
}

pub fn admission_params(token: &InstanceToken, admitted: bool) -> Value {
    json!({
        "instance_token": token.as_str(),
        "status": if admitted { "admitted" } else { "refused" },
    })
}

pub fn unregister_params(token: &InstanceToken) -> Value {
    json!({"instance_token": token.as_str()})
}

/// One launched app-server's registration. Dropping it unregisters the token, so a
/// launch that fails after registering leaves no live registration behind.
pub struct GatewayLaunch {
    registry: Arc<dyn GatewayRegistry>,
    token: InstanceToken,
    thread: Option<String>,
    closed: bool,
}

impl GatewayLaunch {
    /// Register a new launch token. Call before the process is spawned.
    pub fn register(registry: Arc<dyn GatewayRegistry>, model: &str) -> Result<Self, GatewayError> {
        let token = InstanceToken::generate();
        registry.register(&token, model)?;
        Ok(Self {
            registry,
            token,
            thread: None,
            closed: false,
        })
    }

    /// The token to put in the process environment as [`INSTANCE_ENV`].
    pub fn token(&self) -> &InstanceToken {
        &self.token
    }

    /// Bind the thread Codex reported and report the launch admitted. A launch binds
    /// one thread: the same thread again is accepted, another is refused. When the
    /// gateway refuses the binding the launch is reported refused, so requests already
    /// waiting on it fail at once instead of at the end of the admission hold.
    pub fn bind(&mut self, thread_id: &str) -> Result<(), GatewayError> {
        if self.closed {
            return Err(GatewayError("launch is closed".into()));
        }
        match self.thread.as_deref() {
            Some(bound) if bound == thread_id => return Ok(()),
            Some(_) => return Err(GatewayError("launch already bound another thread".into())),
            None => {}
        }
        let bound = self
            .registry
            .bind_thread(&self.token, thread_id)
            .and_then(|()| self.registry.report_admission(&self.token, true));
        if let Err(error) = bound {
            let _ = self.registry.report_admission(&self.token, false);
            return Err(error);
        }
        self.thread = Some(thread_id.to_owned());
        Ok(())
    }

    /// Unregister the token. Called when the process stops; later calls do nothing.
    pub fn close(&mut self) {
        if !self.closed {
            self.closed = true;
            let _ = self.registry.unregister(&self.token);
        }
    }
}

impl Drop for GatewayLaunch {
    fn drop(&mut self) {
        self.close();
    }
}

/// A connection whose launch is registered with the gateway. It binds the thread
/// from the `thread/start` or `thread/resume` reply before handing the reply on; a
/// thread the gateway will not bind cannot get model traffic, so the process is
/// stopped and the call fails. Stopping the connection unregisters the launch.
pub struct GatewayConnection {
    inner: Box<dyn Connection>,
    launch: GatewayLaunch,
}

impl GatewayConnection {
    pub fn new(inner: Box<dyn Connection>, launch: GatewayLaunch) -> Self {
        Self { inner, launch }
    }
}

impl Connection for GatewayConnection {
    fn thread_start_params(&self) -> Value {
        self.inner.thread_start_params()
    }
    fn locator(&self) -> Option<String> {
        self.inner.locator()
    }
    fn call(
        &mut self,
        method: Method,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, CallError> {
        let reply = self.inner.call(method, params, timeout)?;
        if matches!(method, Method::ThreadStart | Method::ThreadResume) {
            let bound = reply["thread"]["id"]
                .as_str()
                .ok_or_else(|| GatewayError("reply named no thread".into()))
                .and_then(|thread| self.launch.bind(thread));
            if let Err(error) = bound {
                self.stop();
                return Err(CallError::Unavailable(error.to_string()));
            }
        }
        Ok(reply)
    }
    fn next_event(&mut self, timeout: Duration) -> Result<Event, EventError> {
        self.inner.next_event(timeout)
    }
    fn answer(&mut self, id: &Id, result: Value, timeout: Duration) -> Result<(), CallError> {
        self.inner.answer(id, result, timeout)
    }
    fn alive(&self) -> bool {
        self.inner.alive()
    }
    // Both must reach the wrapped host connection. The trait defaults (`None` and
    // `Unknown`) would silently drop the identity-checked liveness and the typed exit
    // reason for every Codex session that runs through the gateway.
    fn process_alive(&self) -> Option<bool> {
        self.inner.process_alive()
    }
    fn exit_reason(&mut self) -> thalamus_harness::contract::ExitReason {
        self.inner.exit_reason()
    }
    fn stop(&mut self) {
        self.inner.stop();
        self.launch.close();
    }
}

#[cfg(test)]
mod conformance;
#[cfg(test)]
pub(crate) mod tests;
