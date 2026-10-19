//! Session slots, process cleanup and dispatch policy are shared by the module;
//! runners translate deliveries and history using their own host's wire protocol.
use serde_json::Value;
use thalamus_harness::{contract::*, ledger::*};
use thalamus_harness_opencode::{runner, runner_v2};
use thalamus_harness_pi::runner as pi;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Lane {
    #[default]
    V1,
    V2,
    Pi,
}
impl Lane {
    pub fn name(self) -> &'static str {
        match self {
            Self::V1 => "v1",
            Self::V2 => "v2",
            Self::Pi => "rpc",
        }
    }
    pub fn version(self) -> &'static str {
        match self {
            Self::V1 => "1.18.35",
            Self::V2 => "2.0.26",
            Self::Pi => thalamus_harness_pi::host::PINNED_VERSION,
        }
    }
    pub fn observe_hooks(self) -> &'static [&'static str] {
        match self {
            Self::V1 => &["event", "chat.message", "tool.execute.after"],
            Self::V2 => &["session.prompt", "tool.execute.after"],
            Self::Pi => &[
                "pi.session_start",
                "pi.message_end",
                "pi.turn_end",
                "pi.agent_settled",
                "pi.tool_result",
                "pi.session_shutdown",
            ],
        }
    }
    /// The capabilities a bridge without a Magic Context lane declares at admission.
    pub fn capabilities(self, native: bool) -> Value {
        self.admission_capabilities(native, false)
    }
    /// The capabilities the bridge must declare at admission. `owns_history` is the launch's
    /// Magic Context lane: on Pi the extension then also cancels Pi's own compaction and says
    /// so with `compaction_veto`. The OpenCode lanes declare the same set either way.
    pub fn admission_capabilities(self, native: bool, owns_history: bool) -> Value {
        let mut caps = serde_json::json!({"model_send_gate":true,"tool_gate":true,"observe_hooks":self.observe_hooks(),"history_transform":false,"magic_context":false,"native_tools":native});
        if self == Self::Pi {
            caps["dispatch_fence"] = Value::Bool(true);
            caps["compaction_veto"] = Value::Bool(owns_history);
        }
        caps
    }
    /// The harness and serializer profile named in a Magic Context launch binding. The bridge
    /// on each host refuses a binding made for another harness.
    pub fn mc_binding(self) -> (&'static str, &'static str) {
        match self {
            Self::Pi => ("pi", "pi"),
            Self::V1 | Self::V2 => ("opencode", "opencode-aisdk"),
        }
    }
}

#[derive(Clone)]
pub enum Runner {
    V1(runner::Runner),
    V2(runner_v2::Runner),
    Pi(pi::Runner),
    Claude(thalamus_harness_claude::runner::Session),
}
impl From<runner::Runner> for Runner {
    fn from(runner: runner::Runner) -> Self {
        Self::V1(runner)
    }
}
impl Runner {
    pub async fn read_history(
        &self,
        session: &SessionHandle,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<thalamus_harness::read_surface::Page, thalamus_harness::read_surface::ReadError>
    {
        match self {
            Self::V1(runner) => Adapter::read_history(runner, session, cursor, limit).await,
            Self::V2(runner) => Adapter::read_history(runner, session, cursor, limit).await,
            Self::Pi(runner) => runner.read_history(session, cursor, limit).await,
            Self::Claude(_) => Err(thalamus_harness::read_surface::ReadError::Unsupported),
        }
    }
    pub async fn status_snapshot(
        &self,
        session: &SessionHandle,
    ) -> Result<thalamus_harness::read_surface::Status, thalamus_harness::read_surface::ReadError>
    {
        match self {
            Self::V1(runner) => runner.status_snapshot(session).await,
            Self::V2(runner) => runner.status_snapshot(session).await,
            Self::Pi(runner) => runner.status_snapshot(session).await,
            Self::Claude(_) => Err(thalamus_harness::read_surface::ReadError::Unsupported),
        }
    }
    #[cfg(test)]
    pub async fn session_status(
        &self,
        session: &SessionHandle,
    ) -> Result<runner::SessionStatus, runner::RunnerError> {
        match self {
            Self::V1(runner) => runner.session_status(session).await,
            _ => Err(runner::RunnerError::NotAdmitted),
        }
    }
    #[cfg(test)]
    pub async fn history(
        &self,
        session: &SessionHandle,
    ) -> Result<Vec<Value>, runner::RunnerError> {
        match self {
            Self::V1(runner) => runner.history(session).await,
            _ => Err(runner::RunnerError::NotAdmitted),
        }
    }
    /// OpenCode 1 host rows exactly as the host sent them. Other lanes have no raw
    /// row reader yet and answer `Unsupported`.
    pub async fn history_raw(
        &self,
        session: &SessionHandle,
    ) -> Result<Vec<Box<serde_json::value::RawValue>>, thalamus_harness::read_surface::ReadError>
    {
        use thalamus_harness::read_surface::ReadError;
        match self {
            Self::V1(runner) => runner
                .history_raw(session)
                .await
                .map_err(|error| match error {
                    runner::RunnerError::NotAdmitted => ReadError::NotAdmitted,
                    runner::RunnerError::Gone => ReadError::SessionGone,
                    _ => ReadError::TransportUnavailable,
                }),
            _ => Err(ReadError::Unsupported),
        }
    }
    pub async fn submit(
        &self,
        session: &SessionHandle,
        request: DeliveryRequest,
    ) -> Result<Receipt, DeliverError> {
        fn oc(error: runner::RunnerError) -> DeliverError {
            match error {
                runner::RunnerError::NotAdmitted => DeliverError::NotAdmitted,
                runner::RunnerError::Ledger(error) => ledger(error),
                _ => DeliverError::TransportUnavailable,
            }
        }
        fn ledger(error: LedgerError) -> DeliverError {
            match error {
                LedgerError::Refused(
                    LedgerRefusal::DeliveryIdTextMismatch
                    | LedgerRefusal::DeliveryIdMetadataMismatch
                    | LedgerRefusal::CallerIdReuse,
                ) => DeliverError::DeliveryIdReuse,
                _ => DeliverError::TransportUnavailable,
            }
        }
        match self {
            Self::Claude(runner) => runner
                .deliver(request)
                .await
                .map_err(crate::claude::deliver_error),
            Self::V1(runner) => runner.submit(session, request).await.map_err(oc),
            Self::V2(runner) => runner.submit(session, request).await.map_err(oc),
            Self::Pi(runner) => {
                runner
                    .submit(session, request)
                    .await
                    .map_err(|error| match error {
                        pi::RunnerError::NotAdmitted => DeliverError::NotAdmitted,
                        pi::RunnerError::Gone => DeliverError::SessionGone,
                        pi::RunnerError::Ledger(error) => ledger(error),
                        _ => DeliverError::TransportUnavailable,
                    })
            }
        }
    }
    pub async fn host_facts(&self, session: &SessionHandle) -> Result<HostFacts, HostFactsError> {
        match self {
            Self::Claude(_) => Err(HostFactsError::SessionGone),
            Self::V1(runner) => runner.host_facts(session).await,
            Self::V2(runner) => runner.host_facts(session).await,
            Self::Pi(runner) => runner.host_facts(session).await,
        }
    }
    pub async fn interrupt(
        &self,
        session: &SessionHandle,
        reason: &str,
    ) -> Result<Done, InterruptError> {
        match self {
            Self::Claude(runner) => runner
                .interrupt()
                .await
                .map(|_| Done)
                .map_err(|_| InterruptError::TransportUnavailable),
            Self::V1(runner) => runner.interrupt(session, reason).await,
            Self::V2(runner) => runner.interrupt(session, reason).await,
            Self::Pi(runner) => runner.interrupt(session, reason).await,
        }
    }
    pub async fn close_session(&self, session: &SessionHandle) -> Result<Done, CloseSessionError> {
        match self {
            Self::Claude(_) => Err(CloseSessionError::TransportUnavailable),
            Self::V1(runner) => runner.close_session(session).await,
            Self::V2(runner) => runner.close_session(session).await,
            Self::Pi(runner) => runner.close_session(session).await,
        }
    }
    pub async fn observe(&self, session: &SessionHandle, event: Value) -> Result<(), crate::Error> {
        match self {
            Self::V1(runner) => runner.observe(session, event).await?,
            Self::V2(runner) => runner.observe(session, event).await?,
            // Pi's runner already processes these events from its RPC pipe. Processing
            // the extension's copies too would count the same turn transitions twice.
            Self::Pi(_) | Self::Claude(_) => {}
        }
        Ok(())
    }
}

pub enum Host {
    Opencode(Box<thalamus_harness_opencode::host::HostHandle>),
    Pi(std::sync::Arc<tokio::sync::Mutex<thalamus_harness_pi::host::PiHost>>),
}
impl Host {
    pub async fn exit_reason(&self) -> Option<ExitReason> {
        match self {
            Self::Opencode(host) => {
                let process = &host.record()?.process;
                match thalamus_harness::process_identity::read_identity(process.pid) {
                    Ok(Some(current)) if current == *process => None,
                    Ok(_) => Some(ExitReason::Unknown),
                    Err(_) => None,
                }
            }
            Self::Pi(host) => host
                .lock()
                .await
                .exited()
                .map(|exit| ExitReason::from_exit_status(exit.code, exit.signal)),
        }
    }
    #[cfg(test)]
    pub fn record(&self) -> Option<&thalamus_harness_opencode::host::HostRecord> {
        match self {
            Self::Opencode(host) => host.record(),
            Self::Pi(_) => None,
        }
    }
    pub async fn healthy(&self) -> bool {
        match self {
            Self::Opencode(host) => host.endpoint().health_version().await.is_ok(),
            Self::Pi(host) => host.lock().await.exited().is_none(),
        }
    }
    pub async fn shutdown(&mut self) -> Result<(), crate::Error> {
        match self {
            Self::Opencode(host) => host.shutdown().await?,
            Self::Pi(host) => {
                host.lock().await.shutdown().await?;
            }
        }
        Ok(())
    }
    pub fn monitor(&self) -> Monitor {
        match self {
            Self::Opencode(host) => Monitor::Opencode(host.endpoint().clone()),
            Self::Pi(host) => Monitor::Pi(host.clone()),
        }
    }
    pub fn log_path(&self) -> Option<std::path::PathBuf> {
        match self {
            Self::Opencode(host) => host.log_path(),
            Self::Pi(host) => host.try_lock().ok().map(|host| host.stderr_log_path()),
        }
    }
}
pub enum Monitor {
    Opencode(thalamus_harness_opencode::host::ServerEndpoint),
    Pi(std::sync::Arc<tokio::sync::Mutex<thalamus_harness_pi::host::PiHost>>),
}
impl Monitor {
    pub async fn healthy(&self) -> bool {
        match self {
            Self::Opencode(endpoint) => endpoint.health_version().await.is_ok(),
            Self::Pi(host) => host.lock().await.exited().is_none(),
        }
    }
}
