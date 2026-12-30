use std::sync::Mutex;
use std::time::Duration;

use async_trait::async_trait;
use cortexkit_role_compaction::notice::{Conditions, NoticeAnswer, NoticeRequest};
use cortexkit_role_compaction::read::Cursor;
use cortexkit_role_compaction::ride::{RideCause, RideRequest};
use cortexkit_role_compaction::setup::ModelRef;
use cortexkit_role_compaction::view::View;
use cortexkit_role_compaction::wire::{codes, Refusal};
use serde_json::{json, Value};

use super::{notice, ride, setup, CallError, Route, SetupOutcome, ANSWER_DEADLINE};
use crate::neutral::setup::{request, rules, Session};

/// A route that answers every call with one canned reply and records what was sent.
struct Canned {
    reply: Result<Value, CallError>,
    sent: Mutex<Vec<(Value, Duration)>>,
    notice_wait: Duration,
}

impl Canned {
    fn new(reply: Result<Value, CallError>) -> Self {
        Self {
            reply,
            sent: Mutex::new(Vec::new()),
            notice_wait: Duration::ZERO,
        }
    }
    fn sent(&self) -> Vec<(Value, Duration)> {
        self.sent.lock().unwrap().clone()
    }
}

#[async_trait]
impl Route for Canned {
    async fn call(&self, body: Vec<u8>, deadline: Duration) -> Result<Vec<u8>, CallError> {
        self.sent
            .lock()
            .unwrap()
            .push((serde_json::from_slice(&body).unwrap(), deadline));
        self.reply
            .clone()
            .map(|value| serde_json::to_vec(&value).unwrap())
    }

    async fn notices_before_ride(&self) -> bool {
        if !self.notice_wait.is_zero() {
            tokio::time::sleep(self.notice_wait).await;
        }
        true
    }
}

fn refused(code: &str) -> Result<Value, CallError> {
    Err(CallError::Refused(Refusal::new(code, "no", None)))
}

fn opus() -> ModelRef {
    ModelRef::new("anthropic", "claude-opus-5-5")
}

fn conditions() -> Conditions {
    Conditions::new(opus(), 1_000_000, 32_000, rules(&opus().model, None))
}

fn notice_request() -> NoticeRequest {
    NoticeRequest::new(1, conditions()).with_newest(Cursor::new(1, "m1", "d"))
}

fn ride_request() -> RideRequest {
    RideRequest::new(vec![RideCause::CacheExpired], 15_000, conditions())
}

#[tokio::test]
async fn setup_goes_out_as_the_contracts_op_and_reports_each_outcome() {
    let model = opus();
    let session = Session {
        preset: "head",
        model: &model,
        preserved_reasoning: None,
        context_window: 1_000_000,
        output_reserve: 32_000,
        detects_cache_expiry: false,
        detects_account_change: false,
        child_harness: None,
        host_can_compact: false,
        signed_floor: None,
    };
    let setup_request = request(&session, None, None, 7);
    let route = Canned::new(Ok(json!({"answer": "ready"})));
    assert_eq!(setup(&route, &setup_request).await, SetupOutcome::Ready);
    let (body, deadline) = route.sent().remove(0);
    assert_eq!(body["method"], "compaction.setup");
    assert_eq!(body["params"]["preset"], "head");
    assert_eq!(deadline, ANSWER_DEADLINE);

    let route = Canned::new(refused(codes::UNKNOWN_PRESET));
    assert!(
        matches!(setup(&route, &setup_request).await, SetupOutcome::Refused(r) if r.code == "unknown_preset")
    );
    let route = Canned::new(Err(CallError::Failed("no route".into())));
    assert_eq!(
        setup(&route, &setup_request).await,
        SetupOutcome::Unavailable("no route".into())
    );
    for (code, expected) in [
        ("module_warming", SetupOutcome::Away),
        ("unknown_module", SetupOutcome::Gone),
    ] {
        let route = Canned::new(Err(CallError::Unopened {
            code: code.into(),
            detail: Value::Null,
        }));
        assert_eq!(setup(&route, &setup_request).await, expected);
    }
    let route = Canned::new(Err(CallError::DaemonUnavailable("daemon down".into())));
    assert_eq!(setup(&route, &setup_request).await, SetupOutcome::Away);
}

#[tokio::test]
async fn a_notice_to_a_provider_that_lost_the_session_asks_for_setup() {
    let route = Canned::new(Ok(json!({"answer": "received"})));
    assert_eq!(
        notice(&route, &notice_request()).await,
        Some(NoticeAnswer::Received)
    );
    assert_eq!(route.sent()[0].0["method"], "compaction.notice");
    let route = Canned::new(Ok(json!({"answer": "setup_required"})));
    assert_eq!(
        notice(&route, &notice_request()).await,
        Some(NoticeAnswer::SetupRequired)
    );
    let route = Canned::new(refused(codes::UNKNOWN_SESSION));
    assert_eq!(
        notice(&route, &notice_request()).await,
        Some(NoticeAnswer::SetupRequired)
    );
    let route = Canned::new(Err(CallError::Failed("timeout".into())));
    assert_eq!(notice(&route, &notice_request()).await, None);
    let route = Canned::new(Ok(json!({"answer": "something_new"})));
    assert_eq!(
        notice(&route, &notice_request()).await,
        None,
        "an answer that doesn't decode"
    );
}

#[tokio::test(start_paused = true)]
async fn a_ride_waits_its_own_deadline_and_anything_but_a_view_keeps_the_current_one() {
    let view = View::seal(4, Vec::new());
    let route = Canned::new(Ok(json!({"answer": "view", "view": view})));
    let outcome = ride(&route, &ride_request()).await;
    assert_eq!((outcome.view, outcome.setup_required), (Some(view), false));
    let (body, deadline) = route.sent().remove(0);
    assert_eq!(body["method"], "compaction.ride");
    assert_eq!(deadline, Duration::from_millis(15_000));

    for (reply, setup_required) in [
        (Ok(json!({"answer": "nothing"})), false),
        (Err(CallError::Failed("late".into())), false),
        (refused(codes::UNKNOWN_SESSION), true),
        (refused(codes::INVALID_PARAMS), false),
    ] {
        let outcome = ride(&Canned::new(reply), &ride_request()).await;
        assert_eq!(
            (outcome.view, outcome.setup_required),
            (None, setup_required)
        );
    }
}

#[tokio::test(start_paused = true)]
async fn notice_wait_uses_the_ride_budget_and_exhaustion_sends_no_ride() {
    let mut route = Canned::new(Ok(json!({"answer": "nothing"})));
    route.notice_wait = Duration::from_secs(3);
    let request = ride_request();
    ride(&route, &request).await;
    let (body, deadline) = route.sent().remove(0);
    assert_eq!(body["params"]["deadline_ms"], 12_000);
    assert_eq!(deadline, Duration::from_secs(12));

    let mut route = Canned::new(Ok(json!({"answer": "nothing"})));
    route.notice_wait = Duration::from_secs(16);
    let started = tokio::time::Instant::now();
    assert!(ride(&route, &request).await.view.is_none());
    assert_eq!(started.elapsed(), Duration::from_secs(15));
    assert!(route.sent().is_empty());
}

#[tokio::test]
async fn ride_absence_only_means_the_route_was_not_opened() {
    use crate::absent::Absence;
    for (error, expected) in [
        (
            CallError::Unopened {
                code: "module_warming".into(),
                detail: Value::Null,
            },
            Some(Absence::Away),
        ),
        (
            CallError::Unopened {
                code: "unknown_module".into(),
                detail: Value::Null,
            },
            Some(Absence::Gone),
        ),
        (
            CallError::Unopened {
                code: "target_unavailable".into(),
                detail: json!({"expected_back": false}),
            },
            Some(Absence::Gone),
        ),
        (
            CallError::DaemonUnavailable("daemon down".into()),
            Some(Absence::Away),
        ),
        (CallError::Failed("timeout after dispatch".into()), None),
        (
            CallError::Refused(Refusal::new(
                "module_warming",
                "provider's own refusal",
                None,
            )),
            None,
        ),
    ] {
        let outcome = ride(&Canned::new(Err(error)), &ride_request()).await;
        assert_eq!(outcome.absence, expected);
        assert!(outcome.view.is_none());
    }
}

#[tokio::test]
async fn a_notice_refusal_clears_the_absence_clock_but_an_unopened_away_route_does_not() {
    let (answer, clear) = super::notice_observed(
        &Canned::new(refused(codes::INVALID_PARAMS)),
        &notice_request(),
    )
    .await;
    assert!(answer.is_none());
    assert!(clear);
    let (answer, clear) = super::notice_observed(
        &Canned::new(Err(CallError::Unopened {
            code: "module_warming".into(),
            detail: Value::Null,
        })),
        &notice_request(),
    )
    .await;
    assert!(answer.is_none());
    assert!(!clear);
}
