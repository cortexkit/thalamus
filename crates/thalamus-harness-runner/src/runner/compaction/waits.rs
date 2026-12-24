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
use crate::runner::live_waits::REPORT_AFTER;

/// What each session's step in flight has waited on its provider so far, by session.
///
/// A step starts with any old slot cleared. The host takes the slot when it handles
/// the answer, including a refusal. If the host never takes it, the two timing values
/// stay until the next step starts or the session's compaction state is erased
/// ([`Runner::forget_step_waits`]).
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
    pub fn take_step_waits(&self, session_ref: &str) -> ProviderWaits {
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
        let is_ride = serde_json::from_slice::<Method<'_>>(&body)
            .is_ok_and(|call| call.method == ops::COMPACTION_RIDE);
        let runner = self.runner.upgrade().filter(|_| is_ride);
        let Some(runner) = runner else {
            return self.inner.call(body, deadline).await;
        };
        let since = runner.now();
        let call = self.inner.call(body, deadline);
        tokio::pin!(call);
        tokio::select! {
            biased;
            answer = &mut call => return answer,
            _ = tokio::time::sleep(REPORT_AFTER) => {}
        }
        let until = since.saturating_add(deadline.as_millis() as u64);
        let _shown = runner.report_ride_wait(&self.session_ref, since, until);
        call.await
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runner::stand_in::{fixture, owner};
    use serde_json::json;

    struct Slow(Duration);

    #[async_trait]
    impl Route for Slow {
        async fn call(&self, _: Vec<u8>, _: Duration) -> Result<Vec<u8>, CallError> {
            tokio::time::sleep(self.0).await;
            Ok(b"{}".to_vec())
        }
    }

    /// A step that waits for its compaction provider's view tells its run's wait, with its
    /// end, once it has lasted a second, and no longer than the view takes. A quick view and
    /// a call that is no ride tell nothing.
    #[tokio::test]
    async fn a_ride_longer_than_a_second_is_the_runs_wait_until_it_ends() {
        let f = fixture();
        let owner = owner();
        let session = owner.session_ref().unwrap();
        let sent = f
            .call(
                &owner,
                "session.send",
                json!({"prompt": "go", "send_id": "one",
                    "model": {"provider": "anthropic", "model": "opus"}}),
            )
            .await
            .unwrap();
        f.handover_finished(&session).await;
        f.observe(&session).await;
        let status = async || {
            f.call(&owner, "run.status", json!({"run_id": sent["run_id"]}))
                .await
                .unwrap()
        };
        let mut live = f.runner.subscribe(&owner, &json!({})).await.unwrap();
        let ride = json!({"method": ops::COMPACTION_RIDE}).to_string();
        let setup = json!({"method": ops::COMPACTION_SETUP}).to_string();
        for (body, takes, told) in [
            (&ride, 1_600, true),
            (&ride, 200, false),
            (&setup, 1_600, false),
        ] {
            let route = f
                .runner
                .ordered_ride_route(&session, Box::new(Slow(Duration::from_millis(takes))));
            let since = f.runner.now();
            let call = route.call(body.clone().into_bytes(), Duration::from_secs(30));
            tokio::pin!(call);
            let seen = tokio::select! {
                _ = &mut call => None,
                _ = tokio::time::sleep(Duration::from_millis(1_300)) => Some(status().await),
            };
            if told {
                let seen = seen.unwrap();
                assert_eq!(seen["state"], "active", "{seen}");
                assert_eq!(seen["reason"], "compaction_wait", "{seen}");
                assert_eq!(seen["deadline_ms"], since + 30_000, "{seen}");
                assert_eq!(
                    seen["awaits"],
                    json!({"party": "runner", "reason": "compaction_wait", "since_ms": since,
                        "deadline_ms": since + 30_000})
                );
                call.await.unwrap();
            } else if let Some(seen) = seen {
                assert!(seen.get("awaits").is_none(), "{seen}");
                call.await.unwrap();
            }
            let after = status().await;
            assert!(after.get("awaits").is_none() && after.get("reason").is_none());
            let events: Vec<_> = f
                .runner
                .poll(&mut live)
                .unwrap()
                .into_iter()
                .filter(|frame| frame["runner_event"] == "run_status")
                .collect();
            assert_eq!(events.len(), if told { 2 } else { 0 }, "{events:?}");
            if told {
                assert_eq!(events[0]["deadline_ms"], since + 30_000);
                assert!(events[1].get("awaits").is_none());
            }
        }
    }
}
