//! Calls a runner makes to its session's compaction provider: Setup, notices and rides,
//! with what each failure means for the session (contract S1-S3, N1-N3, RD1-RD2).
//!
//! Rule ids such as W5.4 or RD2 name rules of the compaction contract; the `neutral`
//! module's doc says where they are defined.
//!
//! The route is the caller's: [`Route::call`] sends one request body on the session's
//! provider route and returns the answer body, the provider's refusal, or a failure of
//! the call itself (the route is down, the deadline passed, the daemon refused the
//! frame). This module only encodes, decodes and decides.

use std::time::Duration;

use async_trait::async_trait;
use cortexkit_role_compaction::notice::{NoticeAnswer, NoticeRequest};
use cortexkit_role_compaction::ops;
use cortexkit_role_compaction::ride::{RideAnswer, RideRequest};
use cortexkit_role_compaction::setup::{SetupAnswer, SetupRequest};
use cortexkit_role_compaction::view::View;
use cortexkit_role_compaction::wire::{codes, encode, Refusal};
use serde::de::DeserializeOwned;

/// How long a runner waits for a Setup or notice answer. Neither does work before
/// answering: Setup carries no content (S2), and a notice is acknowledged at once (N1).
pub const ANSWER_DEADLINE: Duration = Duration::from_secs(10);

/// Why a call has no answer.
#[derive(Clone, Debug, PartialEq)]
pub enum CallError {
    /// The provider refused the request.
    Refused(Refusal),
    /// The daemon refused the route before the provider could see the call.
    Unopened {
        code: String,
        detail: serde_json::Value,
    },
    /// The daemon could not be reached, before any request was sent.
    DaemonUnavailable(String),
    /// The call itself failed: no route, a timeout, or a frame the daemon refused.
    Failed(String),
}

#[async_trait]
pub trait Route: Send + Sync {
    async fn call(&self, body: Vec<u8>, deadline: Duration) -> Result<Vec<u8>, CallError>;

    async fn hook_attempt(
        &self,
        body: Vec<u8>,
        budget: Duration,
    ) -> Result<Vec<u8>, subc_client_rs::CallError> {
        self.call(body, budget).await.map_err(|_| {
            subc_client_rs::CallError::Module(subc_protocol::ErrorBody::new(
                "pre_user_unavailable",
                "the hook was unavailable",
            ))
        })
    }

    /// Whether the runner finished sending earlier notices before this route can ride.
    async fn notices_before_ride(&self) -> bool {
        true
    }

    /// Whether the provider this route reaches lists `capability` in its manifest's
    /// `capabilities.provides`, as the daemon's catalog lists it now; an error when the
    /// catalog can't be read. A route that reaches no catalog knows of no declaration.
    async fn provides(&self, _capability: &str) -> Result<bool, String> {
        Ok(false)
    }

    async fn provides_omitted_parts(&self) -> Result<bool, String> {
        self.provides(cortexkit_role_compaction::COMPACTION_OMITTED_PARTS_PROVIDES)
            .await
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum SetupOutcome {
    /// The provider manages the session from now on.
    Ready,
    /// The provider refused: the session keeps any view it renders with, and calls
    /// Setup again at its next trigger. `unknown_preset` and `invalid_params` are a
    /// configuration error or a bug, so they are logged, not retried until something
    /// about the session changes.
    Refused(Refusal),
    /// No answer: the same as a refusal for the session, but worth retrying sooner.
    Unavailable(String),
    /// No route was opened; the provider is expected back.
    Away,
    /// No route was opened, and waiting is not expected to help.
    Gone,
}

pub async fn setup(route: &dyn Route, request: &SetupRequest) -> SetupOutcome {
    setup_and_who_compacts(route, request).await.0
}

/// [`setup`], and whether the person left compaction to the host: then the provider manages
/// the session all the same, and the value says whether it puts messages in front of the
/// host's requests.
pub(crate) async fn setup_and_who_compacts(
    route: &dyn Route,
    request: &SetupRequest,
) -> (SetupOutcome, Option<bool>) {
    let outcome =
        match answer::<SetupAnswer>(route, ops::COMPACTION_SETUP, request, ANSWER_DEADLINE).await {
            Ok(SetupAnswer::Ready) => SetupOutcome::Ready,
            Ok(SetupAnswer::HostCompacts { head }) if request.host_can_compact == Some(true) => {
                return (SetupOutcome::Ready, Some(head));
            }
            // An answer this runner doesn't know is no Setup: the session keeps its view and
            // calls Setup again, as after a refusal.
            Ok(_) => SetupOutcome::Unavailable("setup answer this runner doesn't know".into()),
            Err(CallError::Refused(refusal)) => SetupOutcome::Refused(refusal),
            Err(CallError::Failed(reason)) => SetupOutcome::Unavailable(reason),
            Err(error) => match unopened(&error) {
                Some(crate::absent::Absence::Away) => SetupOutcome::Away,
                _ => SetupOutcome::Gone,
            },
        };
    (outcome, None)
}

/// The provider's answer to a notice, or `None` when it has none to give (refused or
/// failed). A missed notice only delays the provider until the next one.
pub async fn notice(route: &dyn Route, request: &NoticeRequest) -> Option<NoticeAnswer> {
    notice_observed(route, request).await.0
}

/// [`notice`], and whether the provider took the call at all. Any answer of its own
/// counts, a refusal that leaves the notice owed included: the provider is back, so the
/// caller ends the wait it keeps for a provider that is away
/// ([`crate::absent::AwayClock`], which bounds how long a session's steps are asked
/// again).
pub(crate) async fn notice_observed(
    route: &dyn Route,
    request: &NoticeRequest,
) -> (Option<NoticeAnswer>, bool) {
    let result =
        answer::<NoticeAnswer>(route, ops::COMPACTION_NOTICE, request, ANSWER_DEADLINE).await;
    let clear =
        !matches!(&result, Err(error) if unopened(error) == Some(crate::absent::Absence::Away));
    let answer = match result {
        Ok(answer @ (NoticeAnswer::Received | NoticeAnswer::SetupRequired)) => Some(answer),
        // An answer this runner doesn't know counts as none, so the notice goes again
        // with the next one.
        Ok(other) => {
            tracing::warn!(target: "runner", seq = request.seq, answer = ?other,
                "a compaction notice got an answer this runner doesn't know; it goes again with the next one");
            None
        }
        // A provider that holds no Setup for the session says so as a refusal too.
        Err(CallError::Refused(refusal)) if refusal.code == codes::UNKNOWN_SESSION => {
            Some(NoticeAnswer::SetupRequired)
        }
        Err(error) => {
            tracing::warn!(target: "runner", seq = request.seq, error = ?error,
                "a compaction notice failed; it goes again with the next one");
            None
        }
    };
    (answer, clear)
}

/// What a ride brought back.
#[derive(Clone, Debug, PartialEq)]
pub struct RideOutcome {
    /// A view to apply to the coming request; `None` means it goes out with the view
    /// the runner already has, which is also what a late or failed answer means (RD2).
    pub view: Option<View>,
    /// The provider holds no Setup for the session: call it before the next notice.
    pub setup_required: bool,
    /// False when the ride stopped before the call or the route never opened.
    pub(crate) dispatched: bool,
    /// Only a failure before dispatch can be an absence. A timeout after dispatch
    /// still means no view, since the provider may already have acted on the ride.
    pub(crate) absence: Option<crate::absent::Absence>,
}

pub async fn ride(route: &dyn Route, request: &RideRequest) -> RideOutcome {
    let deadline = Duration::from_millis(request.deadline_ms);
    let started = tokio::time::Instant::now();
    let bound = started + deadline;
    let mut dispatched = false;
    let reply = tokio::time::timeout_at(bound, async {
        if !route.notices_before_ride().await {
            return Err(CallError::Failed(
                "an earlier compaction notice is still owed".into(),
            ));
        }
        let remaining = bound.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err(CallError::Failed(
                "no time left to ride after notices".into(),
            ));
        }
        let mut request = request.clone();
        request.deadline_ms = request
            .deadline_ms
            .saturating_sub(started.elapsed().as_millis() as u64);
        let answer_budget = Duration::from_millis(request.deadline_ms);
        dispatched = true;
        answer::<RideAnswer>(route, ops::COMPACTION_RIDE, &request, answer_budget).await
    })
    .await
    .unwrap_or_else(|_| {
        Err(CallError::Failed(
            "the compaction ride budget expired".into(),
        ))
    });
    match reply {
        Ok(RideAnswer::View { view }) => RideOutcome {
            dispatched,
            view: Some(view),
            setup_required: false,
            absence: None,
        },
        // Without a new view, the model request goes out with the view the runner has.
        Ok(_) | Err(CallError::Failed(_)) => RideOutcome {
            dispatched,
            view: None,
            setup_required: false,
            absence: None,
        },
        Err(CallError::Refused(refusal)) => RideOutcome {
            dispatched,
            view: None,
            setup_required: refusal.code == codes::UNKNOWN_SESSION,
            absence: None,
        },
        Err(error) => RideOutcome {
            dispatched: false,
            view: None,
            setup_required: false,
            absence: unopened(&error),
        },
    }
}

fn unopened(error: &CallError) -> Option<crate::absent::Absence> {
    match error {
        CallError::Unopened { code, detail } => Some(crate::absent::absence(code, detail)),
        CallError::DaemonUnavailable(_) => Some(crate::absent::Absence::Away),
        _ => None,
    }
}

async fn answer<A: DeserializeOwned>(
    route: &dyn Route,
    method: &str,
    request: &impl serde::Serialize,
    deadline: Duration,
) -> Result<A, CallError> {
    let body = route.call(encode(method, request), deadline).await?;
    serde_json::from_slice(&body)
        .map_err(|error| CallError::Failed(format!("{method} answer doesn't decode: {error}")))
}

#[cfg(test)]
mod tests;
