//! Plugin requests answered once per request id ([`store::request_answers`]).
use super::*;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{LazyLock, Weak};

/// The request ids being answered now, so a duplicate that arrives while its first is
/// still being answered waits for that answer rather than running the route a second
/// time. Keyed by session, route and request id.
type InFlight = HashMap<(String, String, String), Weak<tokio::sync::Mutex<()>>>;
static IN_FLIGHT: LazyLock<std::sync::Mutex<InFlight>> = LazyLock::new(Default::default);

/// A request id a plugin may send: 1 to 128 characters, none of them a control character.
pub(crate) fn request_id(value: &Value) -> Option<&str> {
    value["request_id"]
        .as_str()
        .filter(|id| !id.is_empty() && id.len() <= 128 && !id.chars().any(char::is_control))
}

impl Runner {
    /// `handler`'s answer to the session's request `request_id` on `route`, run at most
    /// once while the store's restore epoch and the session's plan generation stay as they
    /// are: a repeat of the request id, a retry after a lost reply or a duplicate in
    /// flight, gets the answer kept for it. After a restore or a plan change the request
    /// is computed again. A refusal is never kept, so a refused request runs in full when
    /// it comes again. An answer that can't be kept is still given.
    pub(crate) async fn answer_once<E, Fut>(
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
            Ok(Some(kept)) => return Ok(kept),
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
        #[cfg(test)]
        if stops_before_keeping(session_ref) {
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

/// Sessions whose next answer is not kept after its handler, as if the module stopped
/// between a route's effects and the write that keeps its answer.
#[cfg(test)]
static STOPPING_BEFORE_KEEPING: LazyLock<std::sync::Mutex<std::collections::HashSet<String>>> =
    LazyLock::new(Default::default);

/// Make the next answer to a request of `session_ref` go unkept by the write after its
/// handler, as a module stopping right after the route's effects leaves it.
#[cfg(test)]
pub(crate) fn stop_before_keeping(session_ref: &str) {
    STOPPING_BEFORE_KEEPING
        .lock()
        .unwrap()
        .insert(session_ref.to_owned());
}

#[cfg(test)]
fn stops_before_keeping(session_ref: &str) -> bool {
    STOPPING_BEFORE_KEEPING.lock().unwrap().remove(session_ref)
}

/// Where a test makes the module stop in the middle of a route, once.
#[cfg(test)]
static STOPPING_AT: LazyLock<std::sync::Mutex<std::collections::HashSet<(String, &'static str)>>> =
    LazyLock::new(Default::default);

/// In a verified install report, after the added provider's next Setup is recorded and
/// before the change applies.
#[cfg(test)]
pub(crate) const AFTER_SETUP_AGAIN: &str = "after_setup_again";

/// Make the module stop at `point` the next time a route of `session_ref` reaches it.
#[cfg(test)]
pub(crate) fn stop_at(session_ref: &str, point: &'static str) {
    STOPPING_AT
        .lock()
        .unwrap()
        .insert((session_ref.to_owned(), point));
}

/// Whether the route of `session_ref` stops at `point` now.
#[cfg(test)]
pub(crate) fn stops_at(session_ref: &str, point: &'static str) -> bool {
    STOPPING_AT
        .lock()
        .unwrap()
        .remove(&(session_ref.to_owned(), point))
}

#[cfg(test)]
mod tests;
