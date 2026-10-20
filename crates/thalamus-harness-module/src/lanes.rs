//! The private OpenCode 1 host and its adapter runner. Session slots, process cleanup
//! and dispatch policy are shared by the module; the runner translates deliveries and
//! history using the host's own wire protocol.
use serde_json::Value;
use thalamus_harness::{contract::*, ledger::*};
use thalamus_harness_opencode::runner;

/// The OpenCode release the private host runs.
pub const VERSION: &str = "1.18.35";
/// The plugin hooks the host's bridge plugin observes.
pub const OBSERVE_HOOKS: &[&str] = &["event", "chat.message", "tool.execute.after"];

/// The capabilities the host's bridge plugin must announce at admission.
pub fn capabilities(native: bool) -> Value {
    serde_json::json!({"model_send_gate":true,"tool_gate":true,"observe_hooks":OBSERVE_HOOKS,"native_tools":native})
}

#[derive(Clone)]
pub struct Runner(pub runner::Runner);
impl From<runner::Runner> for Runner {
    fn from(runner: runner::Runner) -> Self {
        Self(runner)
    }
}
impl Runner {
    pub async fn status_snapshot(
        &self,
        session: &SessionHandle,
    ) -> Result<thalamus_harness::read_surface::Status, thalamus_harness::read_surface::ReadError>
    {
        self.0.status_snapshot(session).await
    }
    #[cfg(test)]
    pub async fn session_status(
        &self,
        session: &SessionHandle,
    ) -> Result<runner::SessionStatus, runner::RunnerError> {
        self.0.session_status(session).await
    }
    #[cfg(test)]
    pub async fn history(
        &self,
        session: &SessionHandle,
    ) -> Result<Vec<Value>, runner::RunnerError> {
        self.0.history(session).await
    }
    /// The host rows exactly as the host sent them.
    pub async fn history_raw(
        &self,
        session: &SessionHandle,
    ) -> Result<Vec<Box<serde_json::value::RawValue>>, thalamus_harness::read_surface::ReadError>
    {
        use thalamus_harness::read_surface::ReadError;
        self.0
            .history_raw(session)
            .await
            .map_err(|error| match error {
                runner::RunnerError::NotAdmitted => ReadError::NotAdmitted,
                runner::RunnerError::Gone => ReadError::SessionGone,
                _ => ReadError::TransportUnavailable,
            })
    }
    pub async fn submit(
        &self,
        session: &SessionHandle,
        request: DeliveryRequest,
    ) -> Result<Receipt, DeliverError> {
        self.0
            .submit(session, request)
            .await
            .map_err(|error| match error {
                runner::RunnerError::NotAdmitted => DeliverError::NotAdmitted,
                runner::RunnerError::Ledger(LedgerError::Refused(
                    LedgerRefusal::DeliveryIdTextMismatch
                    | LedgerRefusal::DeliveryIdMetadataMismatch
                    | LedgerRefusal::CallerIdReuse,
                )) => DeliverError::DeliveryIdReuse,
                _ => DeliverError::TransportUnavailable,
            })
    }
    pub async fn host_facts(&self, session: &SessionHandle) -> Result<HostFacts, HostFactsError> {
        self.0.host_facts(session).await
    }
    pub async fn interrupt(
        &self,
        session: &SessionHandle,
        reason: &str,
    ) -> Result<Done, InterruptError> {
        self.0.interrupt(session, reason).await
    }
    pub async fn close_session(&self, session: &SessionHandle) -> Result<Done, CloseSessionError> {
        self.0.close_session(session).await
    }
    pub async fn observe(&self, session: &SessionHandle, event: Value) -> Result<(), crate::Error> {
        self.0.observe(session, event).await?;
        Ok(())
    }
}

pub struct Host(pub Box<thalamus_harness_opencode::host::HostHandle>);
impl Host {
    pub async fn exit_reason(&self) -> Option<ExitReason> {
        let process = &self.0.record()?.process;
        match thalamus_harness::process_identity::read_identity(process.pid) {
            Ok(Some(current)) if current == *process => None,
            Ok(_) => Some(ExitReason::Unknown),
            Err(_) => None,
        }
    }
    pub fn record(&self) -> Option<&thalamus_harness_opencode::host::HostRecord> {
        self.0.record()
    }
    pub async fn healthy(&self) -> bool {
        self.0.endpoint().health_version().await.is_ok()
    }
    pub async fn shutdown(&mut self) -> Result<(), crate::Error> {
        self.0.shutdown().await?;
        Ok(())
    }
    pub fn monitor(&self) -> Monitor {
        Monitor(self.0.endpoint().clone())
    }
    pub fn log_path(&self) -> Option<std::path::PathBuf> {
        self.0.log_path()
    }
}
pub struct Monitor(thalamus_harness_opencode::host::ServerEndpoint);
impl Monitor {
    pub async fn healthy(&self) -> bool {
        self.0.health_version().await.is_ok()
    }
}
