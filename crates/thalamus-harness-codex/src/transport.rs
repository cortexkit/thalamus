//! Host transport and launch interfaces for a sealed Codex app-server.
use crate::protocol::{Event, Id, Method};
use serde_json::Value;
use std::time::Duration;
use thalamus_harness::contract::{ExitReason, HostHandle, NativeSessionId};

/// How a request to the app-server failed, as far as delivery accounting is concerned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallError {
    /// Codex answered this request with a JSON-RPC error: it did not accept the input.
    Rejected { code: i64, message: String },
    /// Refused locally before any byte was written, for example by the protocol reader's
    /// active-turn check; the process is unchanged.
    Refused(String),
    /// Not written because the process can no longer be used.
    Unavailable(String),
    /// The request may have been written; whether Codex acted on it is unknown.
    Uncertain(String),
}
/// Why no event was returned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EventError {
    /// Nothing arrived before the deadline; the process is still running.
    Timeout,
    /// The process or its transport is gone.
    Gone(String),
}

/// One initialized app-server process.
pub trait Connection: Send {
    /// `thread/start` parameters equal to the model, provider, instructions, approval
    /// policy, sandbox and workspace this process was launched with; `Host` refuses others.
    fn thread_start_params(&self) -> Value;
    /// Where this process keeps its private state, for relaunching it on resume. Pass
    /// this locator back in `LaunchMode::Resume` when launching a replacement process.
    fn locator(&self) -> Option<String>;
    fn call(
        &mut self,
        method: Method,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, CallError>;
    /// The next notification or reverse request.
    fn next_event(&mut self, timeout: Duration) -> Result<Event, EventError>;
    fn answer(&mut self, id: &Id, result: Value, timeout: Duration) -> Result<(), CallError>;
    fn alive(&self) -> bool;
    /// The shared identity check, when available, determines whether this process still belongs
    /// to this host.
    fn process_alive(&self) -> Option<bool> {
        None
    }
    /// Classify a failed host connection from process status and identity, never from its
    /// diagnostic text.
    fn exit_reason(&mut self) -> ExitReason {
        match self.process_alive() {
            Some(true) => ExitReason::TransportLost,
            Some(false) | None => ExitReason::Unknown,
        }
    }
    fn stop(&mut self);
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LaunchMode {
    /// A new process that will start a new thread.
    Start,
    /// A new process that will resume this existing thread, from the private state at
    /// `locator` (see `Connection::locator`).
    Resume {
        thread: NativeSessionId,
        locator: Option<String>,
    },
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LaunchError {
    HostBusy,
    HostGone,
    SessionGone,
    /// This launcher cannot reach an existing thread from a new process.
    Unsupported,
    Unavailable,
}
pub trait Launcher: Send + Sync {
    fn launch(
        &self,
        host: &HostHandle,
        mode: &LaunchMode,
    ) -> Result<Box<dyn Connection>, LaunchError>;
}
