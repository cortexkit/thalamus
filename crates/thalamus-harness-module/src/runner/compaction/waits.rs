//! How long each model step waits on its session's compaction provider, for the host's
//! `step answer` line ([`crate::logging::StepPhases`]): the round trips of the Setup
//! calls the step makes and its waits for a ride's view.
//!
//! A step's calls go through the one route [`Runner::compaction_step`] builds for it, so
//! that route is wrapped ([`Timed`]) and each Setup or ride call through it is timed.
//! The times wait in the session's slot ([`StepWaitSlots`]) until the host takes them
//! ([`Runner::take_step_waits`]) as the step's answer returns.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use cortexkit_role_compaction::ops;

use super::Runner;
use crate::logging::ProviderWaits;
use crate::neutral::provider::{CallError, Route};

/// What each session's step in flight has waited on its provider so far, by session.
///
/// It can't grow with the sessions a module serves. A step's slot is emptied when the
/// step begins and taken by the host when the step's answer returns, refused or not, so
/// a slot outlives its step only when the step's answer was abandoned midway (the host
/// went away), and then only until the session's next step begins or the session's
/// compaction state is erased ([`Runner::forget_step_waits`]). Each slot is two numbers.
#[derive(Default)]
pub(crate) struct StepWaitSlots(Mutex<HashMap<String, ProviderWaits>>);

impl StepWaitSlots {
    fn slots(&self) -> std::sync::MutexGuard<'_, HashMap<String, ProviderWaits>> {
        self.0.lock().unwrap_or_else(|p| p.into_inner())
    }
}

impl Runner {
    /// What the session's newest step waited on its provider, taken out of its slot.
    /// Nothing waited when no step ran, or the step made no Setup or ride call.
    pub(crate) fn take_step_waits(&self, session_ref: &str) -> ProviderWaits {
        self.compaction()
            .and_then(|compaction| compaction.last_requests.1.slots().remove(session_ref))
            .unwrap_or_default()
    }

    /// Drop the session's slot, with the rest of its in-memory compaction state.
    pub(crate) fn forget_step_waits(&self, session_ref: &str) {
        self.take_step_waits(session_ref);
    }

    /// `route`, the provider route a step of the session makes its calls on, with each
    /// Setup and ride call timed into the session's slot, which the step emptied as it
    /// began.
    pub(super) fn timed_route(&self, session_ref: &str, route: Box<dyn Route>) -> Box<dyn Route> {
        let Some(compaction) = self.compaction() else {
            return route;
        };
        Box::new(Timed {
            inner: route,
            compaction,
            session_ref: session_ref.to_owned(),
        })
    }

    pub(super) fn ordered_ride_route(
        &self,
        session_ref: &str,
        route: Box<dyn Route>,
    ) -> Box<dyn Route> {
        Box::new(OrderedRide {
            inner: route,
            runner: self.self_ref.clone(),
            session_ref: session_ref.to_owned(),
        })
    }
}

struct OrderedRide {
    inner: Box<dyn Route>,
    runner: std::sync::Weak<Runner>,
    session_ref: String,
}

#[async_trait]
impl Route for OrderedRide {
    async fn call(&self, body: Vec<u8>, deadline: Duration) -> Result<Vec<u8>, CallError> {
        self.inner.call(body, deadline).await
    }

    async fn provides(&self, capability: &str) -> Result<bool, String> {
        self.inner.provides(capability).await
    }

    async fn provides_omitted_parts(&self) -> Result<bool, String> {
        self.inner.provides_omitted_parts().await
    }

    async fn notices_before_ride(&self) -> bool {
        match self.runner.upgrade() {
            Some(runner) => runner.notices_before_ride(&self.session_ref).await,
            None => false,
        }
    }
}

/// A step's provider route, timing its Setup and ride calls ([`Runner::timed_route`]).
struct Timed {
    inner: Box<dyn Route>,
    compaction: Arc<crate::runner::Compacting>,
    session_ref: String,
}

/// The method of a call's body, the only member read from it.
#[derive(serde::Deserialize)]
struct Method<'a> {
    #[serde(borrow)]
    method: std::borrow::Cow<'a, str>,
}

#[async_trait]
impl Route for Timed {
    async fn call(&self, body: Vec<u8>, deadline: Duration) -> Result<Vec<u8>, CallError> {
        let kind = serde_json::from_slice::<Method<'_>>(&body)
            .ok()
            .and_then(|call| match call.method.as_ref() {
                ops::COMPACTION_SETUP => Some(true),
                ops::COMPACTION_RIDE => Some(false),
                _ => None,
            });
        let started = std::time::Instant::now();
        let answer = self.inner.call(body, deadline).await;
        if let Some(setup) = kind {
            let ms = Some(crate::logging::elapsed_ms(started));
            let waited = if setup {
                ProviderWaits {
                    setup_ms: ms,
                    ride_ms: None,
                }
            } else {
                ProviderWaits {
                    setup_ms: None,
                    ride_ms: ms,
                }
            };
            let mut slots = self.compaction.last_requests.1.slots();
            let slot = slots.entry(self.session_ref.clone()).or_default();
            *slot = slot.add(waited);
        }
        answer
    }

    async fn provides(&self, capability: &str) -> Result<bool, String> {
        self.inner.provides(capability).await
    }

    async fn provides_omitted_parts(&self) -> Result<bool, String> {
        self.inner.provides_omitted_parts().await
    }
}
