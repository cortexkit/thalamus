//! Pure request-boundary pauses; the caller validates and persists ride views using
//! Engine before passing the resulting size and applied version back to the machine.
use serde::{Deserialize, Serialize};
use std::{
    future::{poll_fn, Future},
    pin::pin,
    task::Poll,
};

use super::contract::{
    ceiling::{CeilingDecision, CeilingPolicy, WaitEnd},
    ride::{RideAnswer, RideCause, RideRequest},
    view::CompactionView,
};

pub trait Clock {
    fn now_ms(&self) -> u64;
    fn sleep_until(&self, deadline_ms: u64) -> impl Future<Output = ()>;
}
pub trait RideCall {
    /// Transport errors and undecodable answers are Err, never run errors.
    fn call(&self, request: RideRequest) -> impl Future<Output = Result<RideAnswer, ()>>;
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Waiting {
    pub reason: String,
    /// Absolute clock deadline for run.status, unlike RideRequest's duration.
    pub deadline_ms: u64,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    Send,
    Ride(RideRequest),
    Waiting(Waiting),
    ContextCeiling {
        window: u64,
        size: u64,
        cause: &'static str,
    },
}
#[derive(Clone, Debug)]
struct Hold {
    deadline: u64,
    overflowed: bool,
    version: Option<u64>,
    unavailable: bool,
}

pub struct Machine {
    session: String,
    policy: Option<CeilingPolicy>,
    sent_ttl_ms: Option<u64>,
    ceiling: Option<Hold>,
    rewrite_deadline: Option<u64>,
}
impl Machine {
    pub fn new(
        session: &str,
        policy: Option<CeilingPolicy>,
        sent_ttl_ms: Option<u64>,
    ) -> Result<Self, String> {
        if !super::contract::notice::is_session_ref(session) {
            return Err("session_ref".into());
        }
        if let Some(policy) = &policy {
            policy.check().map_err(|e| e.name().to_owned())?;
        }
        Ok(Self {
            session: session.into(),
            policy,
            sent_ttl_ms,
            ceiling: None,
            rewrite_deadline: None,
        })
    }
    pub fn rewrite(
        &mut self,
        clock: &impl Clock,
        cause: RideCause,
    ) -> Result<Action, &'static str> {
        self.rewrite_with_budget(clock, cause, 10_000)
    }
    pub fn rewrite_with_budget(
        &mut self,
        clock: &impl Clock,
        cause: RideCause,
        budget_ms: u64,
    ) -> Result<Action, &'static str> {
        if budget_ms == 0 || budget_ms > 10_000 {
            return Err("rewrite deadline out of range");
        }
        match cause {
            RideCause::TtlExpired if self.sent_ttl_ms.is_none_or(|ttl| ttl == 0) => {
                return Err("unknown host TTL")
            }
            RideCause::TtlExpired | RideCause::ModelChange | RideCause::SurfaceChange => {}
            _ => return Err("not a rewrite cause"),
        }
        self.rewrite_deadline = Some(clock.now_ms().saturating_add(budget_ms));
        Ok(Action::Ride(RideRequest::new(
            &self.session,
            cause,
            budget_ms,
        )))
    }
    pub fn begin(
        &mut self,
        clock: &impl Clock,
        size: u64,
        window: u64,
        overflowed: bool,
        version: Option<u64>,
    ) -> Action {
        if let Some(policy) = &self.policy {
            if policy.reached(size, window) || (overflowed && policy.on_overflow) {
                self.ceiling = Some(Hold {
                    deadline: clock.now_ms().saturating_add(policy.wait_ms),
                    overflowed,
                    version,
                    unavailable: false,
                });
                return Action::Ride(RideRequest::new(
                    &self.session,
                    RideCause::Ceiling,
                    policy.wait_ms,
                ));
            }
        }
        no_ceiling(size, window)
    }
    pub fn waiting(&self) -> Option<Waiting> {
        self.ceiling.as_ref().map(|h| Waiting {
            reason: "context_ceiling_wait".into(),
            deadline_ms: h.deadline,
        })
    }
    /// The response is a candidate, not an acknowledgement. A late view is dropped;
    /// view_ready can still deliver it independently at a later step boundary.
    pub async fn ride(
        &mut self,
        clock: &impl Clock,
        call: &impl RideCall,
        request: RideRequest,
    ) -> Option<CompactionView> {
        let ceiling = request.cause == RideCause::Ceiling;
        let deadline = if ceiling {
            self.ceiling.as_ref()?.deadline
        } else {
            self.rewrite_deadline?
        };
        let now = clock.now_ms();
        if now >= deadline {
            return None;
        }
        let mut request = request;
        request.deadline_ms = deadline - now;
        let mut answer = pin!(call.call(request));
        let mut timer = pin!(clock.sleep_until(deadline));
        let outcome = poll_fn(|cx| {
            if timer.as_mut().poll(cx).is_ready() {
                return Poll::Ready(None);
            }
            answer.as_mut().poll(cx).map(Some)
        })
        .await;
        if ceiling {
            if let Some(hold) = &mut self.ceiling {
                hold.unavailable |= matches!(outcome, Some(Err(())));
            }
        } else {
            // A rewrite ride is only an opportunity to compact: timing out must
            // release the request, not refuse the run with context_ceiling.
            self.rewrite_deadline = None;
        }
        if clock.now_ms() >= deadline {
            return None;
        }
        match outcome {
            Some(Ok(RideAnswer::View { view, .. })) => Some(*view),
            _ => None,
        }
    }
    pub fn poll(
        &mut self,
        clock: &impl Clock,
        size: u64,
        window: u64,
        version: Option<u64>,
    ) -> Action {
        let Some(hold) = &self.ceiling else {
            return no_ceiling(size, window);
        };
        let newer = version.is_some_and(|v| hold.version.is_none_or(|old| v > old));
        let end = if newer {
            WaitEnd::ViewApplied
        } else if hold.unavailable {
            WaitEnd::ProviderUnavailable
        } else {
            WaitEnd::TimedOut
        };
        let decision = self
            .policy
            .as_ref()
            .expect("ceiling hold has a policy")
            .decide(size, window, hold.overflowed, end);
        if decision == CeilingDecision::Send {
            self.ceiling = None;
            return Action::Send;
        }
        if clock.now_ms() < hold.deadline {
            return Action::Waiting(self.waiting().expect("active hold"));
        }
        self.ceiling = None;
        match decision {
            CeilingDecision::Send => Action::Send,
            CeilingDecision::Refuse { cause } => Action::ContextCeiling {
                window,
                size,
                cause,
            },
        }
    }
}
fn no_ceiling(size: u64, window: u64) -> Action {
    if size > window {
        Action::ContextCeiling {
            window,
            size,
            cause: "over_window",
        }
    } else {
        Action::Send
    }
}
