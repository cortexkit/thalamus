use std::sync::Mutex;
use std::time::Duration;

use async_trait::async_trait;
use ck_contract_draft::notice::{Conditions, NoticeAnswer, NoticeRequest};
use ck_contract_draft::read::Cursor;
use ck_contract_draft::ride::{RideCause, RideRequest};
use ck_contract_draft::setup::ModelRef;
use ck_contract_draft::view::View;
use ck_contract_draft::wire::{codes, Refusal};
use serde_json::{json, Value};

use super::{notice, ride, setup, CallError, Route, SetupOutcome, ANSWER_DEADLINE};
use crate::neutral::setup::{request, rules, Session};

/// A route that answers every call with one canned reply and records what was sent.
struct Canned {
    reply: Result<Value, CallError>,
    sent: Mutex<Vec<(Value, Duration)>>,
}

impl Canned {
    fn new(reply: Result<Value, CallError>) -> Self {
        Self {
            reply,
            sent: Mutex::new(Vec::new()),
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
}

fn refused(code: &str) -> Result<Value, CallError> {
    Err(CallError::Refused(Refusal::new(code, "no", None)))
}

fn opus() -> ModelRef {
    ModelRef {
        provider: "anthropic".into(),
        model: "claude-opus-5-5".into(),
        variant: None,
        service_tier: None,
    }
}

fn conditions() -> Conditions {
    Conditions {
        model: opus(),
        context_window: 1_000_000,
        output_reserve: 32_000,
        rules: rules(&opus()),
        last_prompt_tokens: None,
    }
}

fn notice_request() -> NoticeRequest {
    NoticeRequest {
        seq: 1,
        newest: Cursor {
            ordinal: 1,
            mid: "m1".into(),
            digest: "d".into(),
        },
        applied_view: None,
        conditions: conditions(),
        events: Vec::new(),
        entries: Vec::new(),
    }
}

fn ride_request() -> RideRequest {
    RideRequest {
        causes: vec![RideCause::CacheExpired],
        deadline_ms: 15_000,
        conditions: conditions(),
        applied_view: None,
        request_tokens: None,
    }
}

#[tokio::test]
async fn setup_goes_out_as_the_contracts_op_and_reports_each_outcome() {
    let model = opus();
    let session = Session {
        preset: "head",
        model: &model,
        context_window: 1_000_000,
        output_reserve: 32_000,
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

#[tokio::test]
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
