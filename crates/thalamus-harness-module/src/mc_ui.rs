//! Opt-in UI workers on the existing scoped Magic Context route. These workers own their
//! capacity, deadlines and durable spool; they never acquire a step permit.
pub(crate) mod push;
pub use push::{Ack, Delivery, Disposition, Presentation, Push, StreamHealth};
#[cfg(test)]
pub(crate) mod tests;

use crate::{ledger_ui::Outbox, management::SessionScope, mc_relay};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{path::PathBuf, sync::Arc, time::Duration};
use thalamus_harness::mc_ui::*;
use tokio::{
    sync::{watch, Semaphore},
    time::Instant,
};

pub const MAX_BYTES: usize = 1024 * 1024;
pub const SESSION_CAPACITY: usize = 4;
pub const GLOBAL_CAPACITY: usize = 32;

#[derive(Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub enabled: bool,
}

/// Provides UI access to the scoped route. Production uses the step relay's
/// cached Session route rather than opening another route identity; tests can
/// provide a route without daemon credentials.
#[async_trait]
pub trait ScopedRoute: Send + Sync {
    async fn ui_route(&self, session: &str) -> Result<Arc<dyn mc_relay::Route>, mc_relay::Code>;
    async fn invalidate(&self, route: &Arc<dyn mc_relay::Route>);
    /// Records a failed UI call in the session's relay diagnostics and returns its
    /// wire code.
    fn record(&self, failure: mc_relay::Failure) -> mc_relay::Code;
}
#[async_trait]
impl ScopedRoute for mc_relay::Session {
    async fn invalidate(&self, route: &Arc<dyn mc_relay::Route>) {
        self.invalidate(route).await;
    }
    fn record(&self, failure: mc_relay::Failure) -> mc_relay::Code {
        self.diagnostics().record(failure)
    }
    async fn ui_route(&self, session: &str) -> Result<Arc<dyn mc_relay::Route>, mc_relay::Code> {
        // Record why a route could not open, as the step path does, before the UI
        // reduces it to its relay code.
        let diagnostics = self.diagnostics();
        self.route(session)
            .await
            .map_err(|failure| diagnostics.record(failure))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Binding {
    pub scope: SessionScope,
    pub root: PathBuf,
    pub harness: String,
    pub target: Target,
}
impl Binding {
    pub fn key(&self) -> String {
        serde_json::to_string(self).expect("binding serializes")
    }
}

/// The caller supplies identity hints, never a scope owner or scope reference.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Call {
    pub harness: String,
    pub project_root: PathBuf,
    pub request: Request,
}

pub struct Workers {
    pub outbox: Arc<Outbox>,
    capacity: Semaphore,
    pub(crate) streams: Arc<Semaphore>,
}
impl Workers {
    pub fn new(outbox: Arc<Outbox>) -> Arc<Self> {
        Arc::new(Self {
            outbox,
            capacity: Semaphore::new(GLOBAL_CAPACITY),
            streams: Arc::new(Semaphore::new(GLOBAL_CAPACITY)),
        })
    }
}

pub struct Session {
    pub binding: Binding,
    pub workers: Arc<Workers>,
    route: Arc<dyn ScopedRoute>,
    capacity: Semaphore,
    pub(crate) connection: watch::Sender<u64>,
    pub(crate) closed: watch::Sender<bool>,
}

fn failure(code: RelayCode) -> UiError {
    UiError::relay(code, "UI relay request refused")
}
fn transport(code: mc_relay::Code, sent: bool) -> UiError {
    failure(match code {
        mc_relay::Code::SessionScopeMissing => RelayCode::ScopeMissing,
        mc_relay::Code::Aborted if !sent => RelayCode::Cancelled,
        mc_relay::Code::Deadline if !sent => RelayCode::DeadlineBeforeSend,
        _ if sent => RelayCode::OutcomeUnknown,
        _ => RelayCode::ProviderUnavailable,
    })
}
fn mutation(op: Operation) -> bool {
    matches!(
        op,
        Operation::RecompStart
            | Operation::Rescore
            | Operation::Wrapup
            | Operation::Flush
            | Operation::FlushHandoff
            | Operation::Dream
            | Operation::Embed
            | Operation::JobCancel
    )
}

impl Session {
    pub fn new(binding: Binding, route: Arc<dyn ScopedRoute>, workers: Arc<Workers>) -> Arc<Self> {
        Arc::new(Self {
            binding,
            route,
            workers,
            capacity: Semaphore::new(SESSION_CAPACITY),
            connection: watch::channel(0).0,
            closed: watch::channel(false).0,
        })
    }
    pub fn close(&self) {
        self.closed.send_replace(true);
    }
    pub fn validate(&self, call: &Call) -> Result<(), UiError> {
        if *self.closed.borrow() {
            return Err(failure(RelayCode::SessionGone));
        }
        if call.harness != self.binding.harness || call.project_root != self.binding.root {
            return Err(failure(RelayCode::NotAdmitted));
        }
        if call.request.target != self.binding.target {
            return Err(failure(RelayCode::ScopeStale));
        }
        if call.request.request_id.is_empty()
            || call.request.request_id.len() > 128
            || call
                .request
                .command_id
                .as_ref()
                .is_some_and(|id| id.is_empty() || id.len() > 128)
        {
            return Err(failure(RelayCode::InvalidArguments));
        }
        if serde_json::to_vec(call)
            .map_err(|_| failure(RelayCode::InvalidArguments))?
            .len()
            > MAX_BYTES
        {
            return Err(failure(RelayCode::InvalidArguments));
        }
        Ok(())
    }

    pub async fn request(&self, mut call: Call, now_ms: u64) -> Result<ResponseEnvelope, UiError> {
        self.validate(&call)?;
        // Subscription/currentness are worker-owned, not arbitrary bridge RPCs.
        if matches!(
            call.request.operation,
            Operation::UiEvents | Operation::NoticeCurrentness
        ) {
            return Err(failure(RelayCode::InvalidArguments));
        }
        let budget = if call.request.operation == Operation::JobCancel {
            2000
        } else {
            5000
        };
        call.request.deadline_ms = call.request.deadline_ms.min(now_ms.saturating_add(budget));
        let deadline =
            Instant::now() + Duration::from_millis(call.request.deadline_ms.saturating_sub(now_ms));
        let result = self.dispatch(&call.request, deadline).await;
        result.map_err(|mut error| {
            error.request_id = Some(call.request.request_id);
            error.command_id = call.request.command_id;
            error
        })
    }

    async fn dispatch(
        &self,
        request: &Request,
        deadline: Instant,
    ) -> Result<ResponseEnvelope, UiError> {
        if Instant::now() >= deadline {
            return Err(failure(RelayCode::DeadlineBeforeSend));
        }
        let _global = self
            .workers
            .capacity
            .try_acquire()
            .map_err(|_| failure(RelayCode::CapacityExceeded))?;
        let _local = self
            .capacity
            .try_acquire()
            .map_err(|_| failure(RelayCode::CapacityExceeded))?;
        let mut closed = self.closed.subscribe();
        let route = tokio::select! {
            biased;
            _ = closed.changed() => return Err(failure(RelayCode::Cancelled)),
            result = tokio::time::timeout_at(deadline, self.route.ui_route(&self.binding.target.session)) => result.map_err(|_| failure(RelayCode::DeadlineBeforeSend))?.map_err(|e| transport(e, false))?,
        };
        if Instant::now() >= deadline {
            return Err(failure(RelayCode::DeadlineBeforeSend));
        }
        if mutation(request.operation)
            && !self.workers.outbox.command(&self.binding.key(), request)?
        {
            if let Some(response) = self.workers.outbox.cached(
                &self.binding.key(),
                request.command_id.as_deref().expect("validated command"),
            )? {
                return Ok(ResponseEnvelope {
                    schema_version: Version::V1,
                    request_id: request.request_id.clone(),
                    command_id: request.command_id.clone(),
                    response,
                });
            }
            return self.reconcile(&route, request, deadline).await;
        }
        let result = self.send(&route, request, deadline).await;
        if mutation(request.operation)
            && matches!(
                &result,
                Err(UiError {
                    origin: ErrorOrigin::Relay {
                        code: RelayCode::OutcomeUnknown
                    },
                    ..
                })
            )
        {
            // Reconciliation is a read under the original command ID within the
            // original budget. A later retry of that ID can continue the read.
            if Instant::now() >= deadline {
                return result;
            }
            return self.reconcile(&route, request, deadline).await;
        }
        if mutation(request.operation) {
            if let Ok(reply) = &result {
                if !matches!(
                    reply.response,
                    Response::Admission(Admission::Accepted { .. })
                ) {
                    self.workers.outbox.finish(
                        &self.binding.key(),
                        request.command_id.as_deref().expect("validated command"),
                        &reply.response,
                    )?;
                }
            }
        }
        result
    }

    async fn reconcile(
        &self,
        route: &Arc<dyn mc_relay::Route>,
        request: &Request,
        deadline: Instant,
    ) -> Result<ResponseEnvelope, UiError> {
        let mut read = request.clone();
        read.operation = Operation::JobRead;
        read.params = json!({"command_id": request.command_id});
        read.deadline_ms = request.deadline_ms;
        let mut response = self.send(route, &read, deadline).await.map_err(|error| {
            if matches!(error.origin, ErrorOrigin::Module { .. }) {
                error
            } else {
                failure(RelayCode::OutcomeUnknown)
            }
        })?;
        match response.response {
            Response::Job(Some(ref job))
                if Some(&job.command_id) == request.command_id.as_ref()
                    && job.session == request.target.session =>
            {
                response.response = Response::Job(Some(job.clone()));
                Ok(response)
            }
            _ => Err(failure(RelayCode::OutcomeUnknown)),
        }
    }

    pub(crate) async fn send(
        &self,
        route: &Arc<dyn mc_relay::Route>,
        request: &Request,
        deadline: Instant,
    ) -> Result<ResponseEnvelope, UiError> {
        let bytes =
            serde_json::to_vec(request).map_err(|_| failure(RelayCode::InvalidArguments))?;
        let mut closed = self.closed.subscribe();
        if *closed.borrow() {
            return Err(failure(RelayCode::Cancelled));
        }
        if Instant::now() >= deadline {
            return Err(failure(RelayCode::DeadlineBeforeSend));
        }
        let result = tokio::select! {
            biased;
            _ = closed.changed() => return Err(failure(RelayCode::OutcomeUnknown)),
            result = tokio::time::timeout_at(deadline, route.request(bytes)) => {
                let result=result.map_err(|_|failure(RelayCode::OutcomeUnknown))?;
                let result = result.map_err(|failure| self.route.record(failure));
                if result==Err(mc_relay::Code::RelayUnavailable) { self.route.invalidate(route).await; }
                result.map_err(|e|transport(e,true))?
            },
        };
        let (bytes, module) = match result {
            mc_relay::Reply::Answer(b) => (b, false),
            mc_relay::Reply::Module(b) => (b, true),
        };
        if Instant::now() >= deadline {
            return Err(failure(RelayCode::OutcomeUnknown));
        }
        if bytes.len() > MAX_BYTES {
            return Err(failure(RelayCode::MalformedReply));
        }
        if module {
            let error: UiError =
                serde_json::from_slice(&bytes).map_err(|_| failure(RelayCode::MalformedReply))?;
            return if matches!(error.origin, ErrorOrigin::Module { .. }) {
                Err(error)
            } else {
                Err(failure(RelayCode::MalformedReply))
            };
        }
        let response: ResponseEnvelope =
            serde_json::from_slice(&bytes).map_err(|_| failure(RelayCode::MalformedReply))?;
        if response.request_id != request.request_id || response.command_id != request.command_id {
            return Err(failure(RelayCode::CorrelationMismatch));
        }
        let valid = match request.operation {
            Operation::UiCapabilities => matches!(response.response, Response::Capabilities(_)),
            Operation::ReadSidebar => {
                matches!(response.response, Response::Read(ReadModel::Sidebar(_)))
            }
            Operation::ReadStatus => {
                matches!(response.response, Response::Read(ReadModel::Status(_)))
            }
            Operation::ReadEmbed => {
                matches!(response.response, Response::Read(ReadModel::Embed(_)))
            }
            Operation::ReadTodos => {
                matches!(response.response, Response::Read(ReadModel::Todos(_)))
            }
            Operation::ReadCompartmentCount => matches!(
                response.response,
                Response::Read(ReadModel::CompartmentCount(_))
            ),
            Operation::JobRead => matches!(response.response, Response::Job(_)),
            Operation::JobCancel => matches!(response.response, Response::Cancel(_)),
            Operation::UiEvents => matches!(response.response, Response::Events(_)),
            Operation::NoticeCurrentness => matches!(response.response, Response::Currentness(_)),
            _ => matches!(response.response, Response::Admission(_)),
        };
        if !valid {
            return Err(failure(RelayCode::MalformedReply));
        }
        Ok(response)
    }

    pub(crate) fn internal(
        &self,
        operation: Operation,
        params: serde_json::Value,
        budget: u64,
    ) -> Request {
        Request {
            schema_version: Version::V1,
            request_id: uuid::Uuid::new_v4().to_string(),
            command_id: None,
            target: self.binding.target.clone(),
            deadline_ms: crate::now().0.saturating_add(budget),
            operation,
            params,
        }
    }

    pub(crate) async fn internal_call(
        &self,
        operation: Operation,
        params: serde_json::Value,
        budget: Duration,
    ) -> Result<ResponseEnvelope, UiError> {
        let deadline = Instant::now() + budget;
        let request = self.internal(operation, params, budget.as_millis() as u64);
        let route =
            tokio::time::timeout_at(deadline, self.route.ui_route(&self.binding.target.session))
                .await
                .map_err(|_| failure(RelayCode::DeadlineBeforeSend))?
                .map_err(|e| transport(e, false))?;
        self.send(&route, &request, deadline).await
    }
}
