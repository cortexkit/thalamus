//! The app reader's route to sessions this module's own runner hosts (an OpenCode head
//! or worker). Calls go to the runner in process, under this module's own principal.
//! The runner admits that principal to observation (`APP_READER_OPS`: head, reads,
//! history, run status and the live stream) and, like any caller, to a send only when
//! the session's plan names `thalamus-harness` as a sender, which is how core's plans
//! let the apps send through Thalamus. The reader holds the runner weakly, so it never
//! keeps a stopped runner alive.
use std::collections::VecDeque;
use std::sync::{Arc, Weak};

use async_trait::async_trait;
use serde_json::{json, Value};
use subc_protocol::{BindIdentity, Principal};
use thalamus_app_reader::source::ReadError;

use super::broca::{BrocaRoute, BrocaRoutes, EventStream, ReadOp};
use super::resolve::{Resolved, SessionRef};
use super::send::{RunnerError, SendTarget};
use crate::runner::{Binding, Refusal, Runner, Subscription};

pub struct LocalRoutes {
    runner: Weak<Runner>,
}

impl LocalRoutes {
    pub fn new(runner: Weak<Runner>) -> Self {
        Self { runner }
    }
}

/// The binding a call into `resolved` carries: this module's own principal on the
/// session's own identity.
fn binding(resolved: &Resolved) -> Binding {
    Binding {
        identity: BindIdentity::new(
            resolved.project_root.clone(),
            &resolved.harness,
            &resolved.reference.session,
        ),
        principal: Some(Principal::Reserved {
            module_id: crate::MODULE_ID.into(),
        }),
        stamp: None,
        role_versions: None,
    }
}

#[async_trait]
impl BrocaRoutes for LocalRoutes {
    async fn open(&self, resolved: &Resolved) -> Result<Arc<dyn BrocaRoute>, ReadError> {
        Ok(Arc::new(LocalRoute {
            runner: self.runner.clone(),
            binding: binding(resolved),
        }))
    }

    fn sender(&self, resolved: &Resolved) -> Option<Arc<dyn SendTarget>> {
        Some(Arc::new(LocalSender {
            runner: self.runner.clone(),
            binding: binding(resolved),
            reference: resolved.reference.clone(),
        }))
    }
}

/// The apps' send path into a session this module's runner hosts. The runner checks
/// the plan's sender grant against this module's principal, as Broca does for its
/// sessions.
struct LocalSender {
    runner: Weak<Runner>,
    binding: Binding,
    reference: SessionRef,
}

#[async_trait]
impl SendTarget for LocalSender {
    fn reference(&self) -> &SessionRef {
        &self.reference
    }

    async fn call(&self, method: &'static str, params: Value) -> Result<Value, RunnerError> {
        let runner = self.runner.upgrade().ok_or_else(|| {
            RunnerError::Unreachable("Thalamus's OpenCode runner has stopped".into())
        })?;
        let body = json!({"method": method, "params": params}).to_string();
        let answer = runner
            .dispatch(&self.binding, body.as_bytes())
            .await
            .map_err(|refusal| RunnerError::Refused {
                code: refusal.code,
                message: refusal.message,
                detail: refusal.detail,
            })?;
        // The runner answered and may have written: an unreadable reply is an unknown
        // outcome, which a resend under the same send id answers without a second write.
        serde_json::from_str(&answer)
            .map_err(|error| RunnerError::Unreachable(format!("runner {method}: {error}")))
    }
}

struct LocalRoute {
    runner: Weak<Runner>,
    binding: Binding,
}

impl LocalRoute {
    fn runner(&self) -> Result<Arc<Runner>, ReadError> {
        self.runner.upgrade().ok_or_else(|| {
            ReadError::new(
                "provider_unavailable",
                "Thalamus's OpenCode runner has stopped",
            )
        })
    }
}

/// The reader's code for a runner refusal, as for a Broca one: an unknown message or
/// ordinal is `cursor_expired`, an unknown session is `session_unknown`, and every other
/// refusal is `provider_unavailable`, which the phone retries.
fn refused(refusal: Refusal) -> ReadError {
    let code = match refusal.code.as_str() {
        "unknown_mid" | "unknown_ordinal" | "cursor_expired" => "cursor_expired",
        "session_unknown" | "unknown_session" => "session_unknown",
        _ => "provider_unavailable",
    };
    ReadError::new(
        code,
        format!("runner {}: {}", refusal.code, refusal.message),
    )
}

#[async_trait]
impl BrocaRoute for LocalRoute {
    async fn read(&self, op: ReadOp, params: Value) -> Result<Value, ReadError> {
        let body = json!({"method": op.method(), "params": params}).to_string();
        let answer = self
            .runner()?
            .dispatch(&self.binding, body.as_bytes())
            .await
            .map_err(refused)?;
        serde_json::from_str(&answer).map_err(|error| {
            ReadError::new(
                "invalid_provider_reply",
                format!("runner {}: {error}", op.method()),
            )
        })
    }

    async fn subscribe(&self) -> Result<Box<dyn EventStream>, ReadError> {
        let runner = self.runner()?;
        let subscription = runner
            .subscribe(&self.binding, &json!({"from": "live"}))
            .await
            .map_err(refused)?;
        Ok(Box::new(LocalEvents {
            runner: self.runner.clone(),
            subscription,
            pending: VecDeque::new(),
        }))
    }
}

struct LocalEvents {
    runner: Weak<Runner>,
    subscription: Subscription,
    pending: VecDeque<Value>,
}

#[async_trait]
impl EventStream for LocalEvents {
    async fn next(&mut self) -> Result<Option<Value>, ReadError> {
        while self.pending.is_empty() {
            let runner = self.runner.upgrade().ok_or_else(|| {
                ReadError::new(
                    "provider_unavailable",
                    "Thalamus's OpenCode runner has stopped",
                )
            })?;
            let events = runner
                .next_events(&mut self.subscription)
                .await
                .map_err(|error| ReadError::new("provider_unavailable", error.to_string()))?;
            self.pending.extend(events);
        }
        Ok(self.pending.pop_front())
    }
}
