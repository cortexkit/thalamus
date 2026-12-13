//! Replay of recent stored answers to plugin requests ([`store::request_answers`]).
use super::*;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{LazyLock, Weak};

/// Serialize concurrent attempts with the same session, route and request id so a retry
/// can check for the first attempt's stored answer before trying the route itself.
type InFlight = HashMap<(String, String, String), Weak<tokio::sync::Mutex<()>>>;
static IN_FLIGHT: LazyLock<std::sync::Mutex<InFlight>> = LazyLock::new(Default::default);

/// A request id a plugin may send: 1 to 128 UTF-8 bytes and no control characters.
pub fn request_id(value: &Value) -> Option<&str> {
    value["request_id"]
        .as_str()
        .filter(|id| !id.is_empty() && id.len() <= 128 && !id.chars().any(char::is_control))
}

impl Runner {
    /// Reuse a kept answer to `request_id` for this session and route, provided the
    /// restore epoch and plan generation still match. Concurrent attempts with the same
    /// key wait for the attempt in progress, then check the store again. An attempt runs
    /// `handler` if no matching answer is readable, including after pruning, restore, or
    /// a plan change. Handler errors are not saved here, and a failure to save a successful
    /// answer does not prevent returning it.
    pub async fn answer_once<E, Fut>(
        &self,
        session_ref: &str,
        route: &str,
        request_id: &str,
        handler: impl FnOnce() -> Fut,
    ) -> Result<Value, E>
    where
        Fut: std::future::Future<Output = Result<Value, E>>,
    {
        let key = (
            session_ref.to_owned(),
            route.to_owned(),
            request_id.to_owned(),
        );
        let gate = {
            let mut in_flight = IN_FLIGHT.lock().unwrap_or_else(|p| p.into_inner());
            in_flight.retain(|_, gate| gate.strong_count() > 0);
            match in_flight.get(&key).and_then(Weak::upgrade) {
                Some(gate) => gate,
                None => {
                    let gate = Arc::new(tokio::sync::Mutex::new(()));
                    in_flight.insert(key, Arc::downgrade(&gate));
                    gate
                }
            }
        };
        let _answering = gate.lock().await;
        let epoch = self.store.epoch();
        let plan = match self.session(session_ref) {
            Ok(session) => session.and_then(|session| session.plan_identity),
            Err(_) => None,
        };
        match self.store.read(session_ref, |tx| {
            tx.request_answer(route, request_id, epoch.as_deref(), plan.as_deref())
        }) {
            Ok(Some(kept)) => {
                if let Err(error) = self.restore_run_request_facts(session_ref, route, &kept) {
                    tracing::warn!(target: "runner", session = %session_ref, %route, %error,
                        "a replayed request's run guards could not be restored");
                }
                return Ok(kept);
            }
            Ok(None) => {}
            Err(error) => {
                tracing::warn!(target: "runner", session = %session_ref, %route, %error,
                    "a kept request answer could not be read; the request is answered afresh");
            }
        }
        let kept = Arc::new(AtomicBool::new(false));
        let answering = Answering {
            session_ref: session_ref.to_owned(),
            route: route.to_owned(),
            request_id: request_id.to_owned(),
            epoch: epoch.clone(),
            kept: kept.clone(),
        };
        let answer = ANSWERING.scope(answering, handler()).await?;
        // The route kept its answer in the write that committed its effects.
        if kept.load(Ordering::SeqCst) {
            return Ok(answer);
        }
        #[cfg(any(test, feature = "test-seams"))]
        if self.stops_at(session_ref, BEFORE_KEEPING) {
            return Ok(answer);
        }
        if let Err(error) = self.store.write(session_ref, |tx| {
            tx.keep_request_answer(
                route,
                request_id,
                &answer,
                epoch.as_deref(),
                plan.as_deref(),
                crate::now().0,
            )
        }) {
            tracing::warn!(target: "runner", session = %session_ref, %route, %error,
                "a request's answer could not be kept; a repeat of it is answered afresh");
        }
        Ok(answer)
    }
}

tokio::task_local! {
    /// The request whose answer the handler running under [`Runner::answer_once`] gives.
    static ANSWERING: Answering;
}

/// A request being answered now, by session, route and request id, with the restore
/// epoch read before its handler ran. `kept` says the route kept the answer itself.
struct Answering {
    session_ref: String,
    route: String,
    request_id: String,
    epoch: Option<String>,
    kept: Arc<AtomicBool>,
}

/// For a write on `session_ref` made while [`Runner::answer_once`] answers a request of
/// that session: the request's route, request id and restore epoch, and a flag to set once
/// its answer is kept in that write ([`store::Tx::keep_answer_here`]). `None` outside
/// such a request.
pub(crate) fn answering(
    session_ref: &str,
) -> Option<(String, String, Option<String>, Arc<AtomicBool>)> {
    ANSWERING
        .try_with(|answering| {
            (answering.session_ref == session_ref).then(|| {
                (
                    answering.route.clone(),
                    answering.request_id.clone(),
                    answering.epoch.clone(),
                    answering.kept.clone(),
                )
            })
        })
        .ok()
        .flatten()
}

/// Where a test makes a runner stop in the middle of a route, once: by the runner's
/// address, the session and the point. Keyed by runner, since parallel tests share session
/// names.
#[cfg(any(test, feature = "test-seams"))]
type StopPoints = std::collections::HashSet<(usize, String, &'static str)>;
#[cfg(any(test, feature = "test-seams"))]
static STOPPING_AT: LazyLock<std::sync::Mutex<StopPoints>> = LazyLock::new(Default::default);

/// After a route's handler, before the write that keeps its answer.
#[cfg(any(test, feature = "test-seams"))]
pub const BEFORE_KEEPING: &str = "before_keeping";

/// In a verified install report, after the added provider's next Setup is recorded and
/// before the change applies.
#[cfg(any(test, feature = "test-seams"))]
pub(crate) const AFTER_SETUP_AGAIN: &str = "after_setup_again";

#[cfg(any(test, feature = "test-seams"))]
impl Runner {
    /// Make this runner stop at `point` the next time a route of `session_ref` reaches it.
    pub fn stop_at(&self, session_ref: &str, point: &'static str) {
        STOPPING_AT.lock().unwrap().insert((
            self as *const Self as usize,
            session_ref.to_owned(),
            point,
        ));
    }

    /// Make the next answer to a request of `session_ref` go unkept by the write after
    /// its handler, as a module stopping right after the route's effects leaves it.
    pub fn stop_before_keeping(&self, session_ref: &str) {
        self.stop_at(session_ref, BEFORE_KEEPING);
    }

    /// Whether this runner's route of `session_ref` stops at `point` now.
    pub fn stops_at(&self, session_ref: &str, point: &'static str) -> bool {
        STOPPING_AT.lock().unwrap().remove(&(
            self as *const Self as usize,
            session_ref.to_owned(),
            point,
        ))
    }
}

#[cfg(test)]
mod tests;
