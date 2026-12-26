//! The announced reconnect gap and the calls whose direct replies it cut off.
use cortexkit_role_llm_runner::run::HeldCall;
use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Mutex;
use std::time::Duration;
use subc_client_rs::CallError;
use tokio::sync::watch;
use tokio::time::Instant;

pub(crate) const CAUSE: &str = "daemon_upgrade";

pub(crate) fn unknown() -> serde_json::Value {
    serde_json::json!(crate::native_tools::Outcome::unknown(
        "result_lost",
        serde_json::json!({"cause": CAUSE})
    ))
}

type Dispatch = (String, String, u64);
type HeldByDispatch = BTreeMap<Dispatch, (Option<String>, HeldCall)>;

#[derive(Clone, Copy, Default)]
struct State {
    generation: u64,
    reconnecting: bool,
    stopping: bool,
}

#[derive(Default)]
pub struct Upgrade {
    state: watch::Sender<State>,
    held: Mutex<HeldByDispatch>,
    /// The scopes whose epoch the daemon refused. They are kept here because everything that
    /// opens a session's route already holds this value, to wait out an announced reconnect.
    pub scopes: std::sync::Arc<crate::scope_epochs::ScopeEpochs>,
    /// The daemon's list of modules. It is kept here so that one watch follows it for the
    /// whole module: the list has half a megabyte, and each watch loads it at each change.
    pub(crate) catalog: crate::native_tools::subc_route::CatalogCache,
}

impl Upgrade {
    #[cfg(any(unix, test, feature = "test-support", feature = "test-seams"))]
    pub fn raise(&self) {
        self.state.send_if_modified(|state| {
            if state.reconnecting {
                return false;
            }
            state.generation += 1;
            state.reconnecting = true;
            true
        });
    }

    #[cfg(any(unix, test, feature = "test-support", feature = "test-seams"))]
    pub fn clear(&self) {
        self.state.send_modify(|state| state.reconnecting = false);
    }

    #[cfg(unix)]
    pub fn stop(&self) {
        self.state.send_modify(|state| state.stopping = true);
    }

    pub fn stopping(&self) -> bool {
        self.state.borrow().stopping
    }

    pub async fn ready(&self) -> bool {
        let mut state = self.state.subscribe();
        state
            .wait_for(|state| !state.reconnecting || state.stopping)
            .await
            .is_ok_and(|state| !state.stopping)
    }

    pub fn generation(&self) -> u64 {
        self.state.borrow().generation
    }

    pub fn cut_off(&self, sent: u64) -> bool {
        let state = self.state.borrow();
        // The old route's error can reach its request task after the reconnect finishes.
        state.reconnecting || state.generation != sent
    }

    pub(crate) async fn generation_ended(&self, generation: u64) {
        let _ = self
            .state
            .subscribe()
            .wait_for(|state| state.stopping || state.generation != generation)
            .await;
    }

    pub(crate) async fn wait_clear(&self, deadline: tokio::time::Instant) -> bool {
        let mut state = self.state.subscribe();
        let cleared = tokio::time::timeout_at(
            deadline,
            state.wait_for(|state| !state.reconnecting || state.stopping),
        )
        .await
        .is_ok_and(|answer| answer.is_ok_and(|state| !state.stopping));
        cleared
    }

    /// Reuse a managed consumer's route-open/rebind path. Only a refusal that proves
    /// non-delivery, or a caller-declared idempotent operation, can be tried again.
    pub async fn replay<T, F, Fut>(
        &self,
        budget: Budget,
        idempotent: bool,
        mut attempt: F,
    ) -> Result<T, CallError>
    where
        F: FnMut(Duration) -> Fut,
        Fut: Future<Output = Result<T, CallError>>,
    {
        if !budget.ready(self).await {
            return Err(transport_unavailable(
                "daemon upgrade did not finish within the call budget",
            ));
        }
        let generation = self.generation();
        let first = attempt(budget.remaining()).await;
        if let Err(error) = &first {
            if self.cut_off(generation) && retryable(error, idempotent) && budget.ready(self).await
            {
                return attempt(budget.remaining()).await;
            }
        }
        first
    }

    pub(crate) fn hold(
        &self,
        session: &str,
        run: Option<String>,
        call: HeldCall,
        dispatches: u64,
    ) -> Held<'_> {
        let key = (session.to_owned(), call.call_key.clone(), dispatches);
        self.held.lock().unwrap().insert(key.clone(), (run, call));
        Held { upgrade: self, key }
    }

    pub(super) fn holds(&self, session: &str, key: &str) -> bool {
        self.held
            .lock()
            .unwrap()
            .keys()
            .any(|(reference, call, _)| reference == session && call == key)
    }

    pub(super) fn held_calls(&self, session: &str, run: &str) -> Vec<HeldCall> {
        let mut calls: Vec<_> = self
            .held
            .lock()
            .unwrap()
            .iter()
            .rev()
            .filter(|((reference, _, _), (active, _))| {
                reference == session && active.as_deref().is_none_or(|active| active == run)
            })
            .map(|(_, (_, held))| held.clone())
            .collect();
        calls.dedup_by(|a, b| a.call_key == b.call_key);
        calls.reverse();
        calls
    }
}

#[derive(Clone, Copy)]
pub enum Budget {
    Attempt(Duration),
    Until(Instant),
}

impl Budget {
    fn remaining(self) -> Duration {
        match self {
            Self::Attempt(duration) => duration,
            Self::Until(deadline) => deadline.saturating_duration_since(Instant::now()),
        }
    }

    async fn ready(self, upgrade: &Upgrade) -> bool {
        match self {
            Self::Attempt(_) => upgrade.ready().await,
            Self::Until(deadline) => {
                upgrade.wait_clear(deadline).await && !self.remaining().is_zero()
            }
        }
    }
}

pub fn transport_unavailable(message: impl Into<String>) -> CallError {
    CallError::NotSent(Box::new(UnavailableBeforeSend(message.into())))
}

#[derive(Debug)]
struct UnavailableBeforeSend(String);

impl std::fmt::Display for UnavailableBeforeSend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for UnavailableBeforeSend {}

pub(crate) fn unavailable_before_send(error: &CallError) -> bool {
    matches!(error, CallError::NotSent(source) if source.is::<UnavailableBeforeSend>())
}

fn retryable(error: &CallError, idempotent: bool) -> bool {
    unavailable_before_send(error)
        || error.never_forwarded() == Some(true)
        || matches!(error, CallError::StaleRouteHandle(_))
        || (idempotent && matches!(error, CallError::OutcomeUnknown(_)))
}

pub(crate) struct Held<'a> {
    upgrade: &'a Upgrade,
    key: Dispatch,
}

impl Drop for Held<'_> {
    fn drop(&mut self) {
        self.upgrade.held.lock().unwrap().remove(&self.key);
    }
}
