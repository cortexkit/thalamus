//! What routing hears when a run of an admission the runner holds ends: a run that ended
//! on a transient provider failure backs its account off (`transient_backoff`) before
//! the admission is released, end to end from the host's failed reply to the relay.
use super::*;
use crate::routing::tests::Fake;
use crate::routing::Relay;
use std::sync::atomic::Ordering::SeqCst;

/// The runner's clock when the host's final attempt fails, in Unix milliseconds.
const FAILED_AT: u64 = 1_767_225_600_000;

/// A runner with routing in place and one run started on the stand-in host. When
/// `admitted`, routing has admitted an account (`a`/`c`) for that run, as the host's auth
/// plugin asks before each model request.
async fn started(admitted: bool) -> (super::super::stand_in::Fixture, Binding, String, Arc<Fake>) {
    let f = super::super::tests::fixture();
    let binding = super::super::tests::owner();
    let session = binding.session_ref().unwrap();
    let fake = Fake::new();
    f.runner.set_routing(Relay::new(fake.clone()));
    send(&f, &binding, &session, "first").await;
    if admitted {
        admit(&f, &session).await;
    }
    (f, binding, session, fake)
}

async fn send(f: &super::super::stand_in::Fixture, binding: &Binding, session: &str, id: &str) {
    f.call(
        binding,
        "session.send",
        json!({"prompt": "hello", "send_id": id,
            "model": {"provider": "anthropic", "model": "opus"}}),
    )
    .await
    .unwrap();
    f.observe(session).await;
}

async fn admit(f: &super::super::stand_in::Fixture, session: &str) {
    let admission = f
        .runner
        .admit_account(session, "anthropic", "opus", None)
        .await;
    assert!(matches!(admission, Admission::Chosen(_)), "{admission:?}");
}

/// The host's final attempt failed with `error`, an OpenCode 2 session error: the turn
/// ends on a failed reply at runner time [`FAILED_AT`], and the runner records the end.
async fn fail(f: &super::super::stand_in::Fixture, session: &str, error: Value) -> RunRecord {
    let run_id = f
        .runner
        .store
        .snapshot(session, |tx| tx.live_runs::<RunRecord>())
        .unwrap()
        .into_iter()
        .rev()
        .find(|run| run.state == "active")
        .expect("the send's run is active")
        .run_id;
    f.clock.store(FAILED_AT, SeqCst);
    f.host.push(json!({"id": "m_failed", "type": "assistant",
        "time": {"created": 9_000, "completed": 9_001}, "finish": "error", "content": [],
        "error": error}));
    f.host.stop_turn(&f.host.only());
    f.observe(session).await;
    let ended = f
        .runner
        .store
        .snapshot(session, |tx| tx.run::<RunRecord>(&run_id))
        .unwrap()
        .expect("the run is stored");
    assert_eq!(ended.state, "error", "{ended:?}");
    assert_eq!(ended.ended_at, Some(FAILED_AT));
    ended
}

/// Every `route.account_observe` routing got, once `count` have arrived and a moment
/// has passed for any more to follow.
async fn observed(fake: &Fake, count: usize) -> Vec<Value> {
    fake.observations(count).await;
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    fake.calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, method, _)| method == "route.account_observe")
        .map(|(_, _, params)| params.clone())
        .collect()
}

fn kinds(observations: &[Value]) -> Vec<&str> {
    observations
        .iter()
        .map(|o| o["kind"].as_str().unwrap_or_default())
        .collect()
}

/// A transient failure that names the provider's wait backs the admitted account off
/// until the failure's time plus that wait, once, ahead of the admission's release.
#[tokio::test]
async fn a_transient_failure_backs_the_account_off_for_the_providers_wait() {
    let (f, _binding, session, fake) = started(true).await;
    let ended = fail(
        &f,
        &session,
        json!({"type": "provider.transport", "message": "connection reset",
            "status": 503, "retryAfterMs": 2_500}),
    )
    .await;
    assert_eq!(ended.error.as_ref().unwrap()["class"], "transient");
    let o = observed(&fake, 2).await;
    assert_eq!(kinds(&o), ["transient_backoff", "run_finished"], "{o:?}");
    let admission = o[0]["admission_id"].as_str().unwrap();
    assert_eq!(o[1]["admission_id"], admission);
    println!(
        "transient_backoff body: {}",
        serde_json::to_string(&o[0]).unwrap()
    );
    assert_eq!(
        o[0],
        json!({"kind": "transient_backoff", "admission_id": admission,
            "event_id": format!("{admission}:end:transient_backoff"),
            "retry_at_ms": FAILED_AT + 2_500})
    );
}

/// A transient failure that names no wait, such as an overloaded provider that sent no
/// `retry-after`, backs the account off for routing's own default of 5 seconds.
#[tokio::test]
async fn a_transient_failure_without_a_wait_backs_off_for_routings_default() {
    let (f, _binding, session, fake) = started(true).await;
    fail(
        &f,
        &session,
        json!({"type": "provider.internal", "message": "overloaded", "status": 503}),
    )
    .await;
    let o = observed(&fake, 2).await;
    assert_eq!(kinds(&o), ["transient_backoff", "run_finished"], "{o:?}");
    assert_eq!(o[0]["retry_at_ms"], FAILED_AT + 5_000);
}

/// A rate limit already reached routing as `account_limit_exhausted` (here the auth
/// plugin's `exhausted` report). The run that then ends on that 429 adds no backoff:
/// routing hears of the one refusal once.
#[tokio::test]
async fn a_rate_limit_is_reported_as_account_limit_exhausted_only() {
    let (f, _binding, session, fake) = started(true).await;
    f.runner
        .route_account(
            &session,
            &json!({"op": "report", "sequence": 1, "report": {"account_id": "a",
                "credential_id": "c", "outcome": "exhausted", "window": "5h",
                "resets_at": FAILED_AT + 30_000}}),
        )
        .await;
    let ended = fail(
        &f,
        &session,
        json!({"type": "provider.rate-limit", "message": "slow down", "status": 429,
            "retryAfterMs": 30_000}),
    )
    .await;
    assert_eq!(ended.error.as_ref().unwrap()["class"], "transient");
    let o = observed(&fake, 2).await;
    assert_eq!(
        kinds(&o),
        ["account_limit_exhausted", "run_finished"],
        "{o:?}"
    );
}

/// A run routing admitted nothing for, such as one whose host chose its own account,
/// holds no admission: its transient failure tells routing nothing, not even on the
/// account the session's earlier run was admitted to.
#[tokio::test]
async fn a_run_routing_admitted_nothing_for_sends_nothing() {
    let (f, binding, session, fake) = started(true).await;
    f.host.answer(&f.host.only(), "done");
    f.observe(&session).await;
    let o = observed(&fake, 1).await;
    assert_eq!(kinds(&o), ["run_finished"], "{o:?}");
    send(&f, &binding, &session, "second").await;
    fail(
        &f,
        &session,
        json!({"type": "provider.transport", "message": "connection reset",
            "status": 503, "retryAfterMs": 2_500}),
    )
    .await;
    let o = observed(&fake, 1).await;
    assert_eq!(kinds(&o), ["run_finished"], "{o:?}");
}
