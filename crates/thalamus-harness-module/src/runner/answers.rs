//! Plugin requests answered once per request id ([`store::request_answers`]).
use super::*;
use std::collections::HashMap;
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
        let answer = handler().await?;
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

#[cfg(test)]
mod tests;
