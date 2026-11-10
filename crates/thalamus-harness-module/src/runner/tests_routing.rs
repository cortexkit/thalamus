//! What routing hears when a run of an admission the runner holds ends: a run that ended
//! on a transient provider failure backs its account off (`transient_backoff`), as does
//! one that ended on a rate limit routing never heard of as `account_limit_exhausted`,
//! and one whose API key the provider refused blocks that key (`credential_refused`),
//! before the admission is released, end to end from the host's failed reply to the relay.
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

/// As [`started`] with an admission, where routing's answer names how the admitted
/// credential signs in: `method` is routing's `auth_method` spelling (`account.method`).
async fn started_as(method: &str) -> (super::super::stand_in::Fixture, Binding, String, Arc<Fake>) {
    let (f, binding, session, fake) = started(false).await;
    *fake.answer.lock().unwrap() = Ok(json!({"account": {"provider": "anthropic",
        "account_id": "a", "credential_id": "c", "method": method}}));
    admit(&f, &session).await;
    (f, binding, session, fake)
}

/// OpenCode 2's session error when the provider refused the request's credential with a
/// 401: its structured auth type, which the runner records as class `auth_required`.
fn refused_401() -> Value {
    json!({"type": "provider.auth", "message": "invalid x-api-key", "status": 401})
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
        .admit_account(session, "anthropic", "opus", None, None)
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
/// until the failure's time plus that wait, once, ahead of the admission's release. The
/// admission is an API key's, whose refusal routing would also hear: a failure that is
/// no refusal of the key reports nothing else.
#[tokio::test]
async fn a_transient_failure_backs_the_account_off_for_the_providers_wait() {
    let (f, _binding, session, fake) = started_as("apikey").await;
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
/// plugin's `exhausted` report). The run that then ends on that 429 adds no backoff, and
/// though the admission is an API key's, no credential refusal either: routing hears of
/// the one refusal once, as the limit it is.
#[tokio::test]
async fn a_rate_limit_is_reported_as_account_limit_exhausted_only() {
    let (f, _binding, session, fake) = started_as("apikey").await;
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

/// A rate limit routing never heard of as `account_limit_exhausted`, as when the host's
/// auth plugin reports none for it, backs the admitted account off once, until the
/// provider's wait is over, ahead of the admission's release. Otherwise the run would end
/// telling routing nothing, and routing would keep admitting the account.
#[tokio::test]
async fn a_rate_limit_no_report_covered_backs_the_account_off_once() {
    let (f, _binding, session, fake) = started_as("apikey").await;
    fail(
        &f,
        &session,
        json!({"type": "provider.rate-limit", "message": "slow down", "status": 429,
            "retryAfterMs": 30_000}),
    )
    .await;
    let o = observed(&fake, 2).await;
    assert_eq!(kinds(&o), ["transient_backoff", "run_finished"], "{o:?}");
    let admission = o[0]["admission_id"].as_str().unwrap();
    assert_eq!(o[1]["admission_id"], admission);
    assert_eq!(
        o[0],
        json!({"kind": "transient_backoff", "admission_id": admission,
            "event_id": format!("{admission}:end:transient_backoff"),
            "retry_at_ms": FAILED_AT + 30_000})
    );
}

/// An `exhausted` report the relay drops (it names no usage window routing knows) never
/// reached routing, so it covers nothing: on a subscription sign-in too, the run that then
/// ends on OpenCode 2's rate-limit type, here with no status and no wait, backs the
/// account off for routing's default of 5 seconds.
#[tokio::test]
async fn a_dropped_limit_report_leaves_the_rate_limit_to_back_the_account_off() {
    let (f, _binding, session, fake) = started_as("oauth").await;
    f.runner
        .route_account(
            &session,
            &json!({"op": "report", "sequence": 1, "report": {"account_id": "a",
                "credential_id": "c", "outcome": "exhausted"}}),
        )
        .await;
    fail(
        &f,
        &session,
        json!({"type": "provider.rate-limit", "message": "slow down"}),
    )
    .await;
    let o = observed(&fake, 2).await;
    assert_eq!(kinds(&o), ["transient_backoff", "run_finished"], "{o:?}");
    assert_eq!(o[0]["retry_at_ms"], FAILED_AT + 5_000);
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

/// The provider refused the run's API key with a 401, and OpenCode 2's retries didn't
/// change that: routing hears `credential_refused` once on the admission, naming it, ahead
/// of its release, so no runner is handed that key again.
#[tokio::test]
async fn an_api_key_the_provider_refused_is_reported_as_credential_refused_once() {
    let (f, _binding, session, fake) = started_as("apikey").await;
    let ended = fail(&f, &session, refused_401()).await;
    let error = ended.error.as_ref().unwrap();
    assert_eq!(error["class"], "auth_required", "{error}");
    assert_eq!(error["status"], 401, "{error}");
    let o = observed(&fake, 2).await;
    assert_eq!(kinds(&o), ["credential_refused", "run_finished"], "{o:?}");
    let admission = o[0]["admission_id"].as_str().unwrap();
    assert_eq!(o[1]["admission_id"], admission);
    println!(
        "credential_refused body: {}",
        serde_json::to_string(&o[0]).unwrap()
    );
    assert_eq!(
        o[0],
        json!({"kind": "credential_refused", "admission_id": admission,
            "event_id": format!("{admission}:end:credential_refused")})
    );
}

/// A subscription sign-in the provider refused the same way needs signing in again, and
/// routing hears nothing of it: blocking the account would take it from every runner. Nor
/// does an admission whose answer named no sign-in method, which can't be told from one.
#[tokio::test]
async fn a_refused_sign_in_or_unknown_method_sends_no_credential_refused() {
    for method in ["oauth", "chatgpt", "antigravity"] {
        let (f, _binding, session, fake) = started_as(method).await;
        fail(&f, &session, refused_401()).await;
        let o = observed(&fake, 1).await;
        assert_eq!(kinds(&o), ["run_finished"], "{method}: {o:?}");
    }
    let (f, _binding, session, fake) = started(true).await;
    fail(&f, &session, refused_401()).await;
    let o = observed(&fake, 1).await;
    assert_eq!(kinds(&o), ["run_finished"], "no method: {o:?}");
}

/// A refused key on a run routing admitted nothing for is the host's own credential, not
/// routing's: nothing is reported, not even on the API key the session's earlier run was
/// admitted to.
#[tokio::test]
async fn a_refused_key_on_a_run_routing_admitted_nothing_for_sends_nothing() {
    let (f, binding, session, fake) = started_as("apikey").await;
    f.host.answer(&f.host.only(), "done");
    f.observe(&session).await;
    let o = observed(&fake, 1).await;
    assert_eq!(kinds(&o), ["run_finished"], "{o:?}");
    send(&f, &binding, &session, "second").await;
    fail(&f, &session, refused_401()).await;
    let o = observed(&fake, 1).await;
    assert_eq!(kinds(&o), ["run_finished"], "{o:?}");
}

/// A stand-in routing that answers each `route.account_for` from a script, in order, and
/// keeps the parameters it was asked with.
#[derive(Default)]
struct Scripted {
    asked: std::sync::Mutex<Vec<Value>>,
    answers: std::sync::Mutex<std::collections::VecDeque<Result<Value, Value>>>,
}

#[async_trait::async_trait]
impl crate::routing::Provider for Scripted {
    async fn call(
        &self,
        _: &str,
        method: &str,
        params: Value,
    ) -> Result<Value, crate::routing::CallFailure> {
        if method != "route.account_for" {
            return Ok(json!({}));
        }
        self.asked.lock().unwrap().push(params);
        self.answers
            .lock()
            .unwrap()
            .pop_front()
            .expect("the script has an answer")
            .map_err(crate::routing::CallFailure::Refused)
    }
    async fn discover(&self) -> Result<String, crate::routing::Undiscovered> {
        Ok("router".into())
    }
}

impl Scripted {
    fn admission_ids(&self) -> Vec<String> {
        self.asked
            .lock()
            .unwrap()
            .iter()
            .map(|params| params["admission_id"].as_str().unwrap().to_owned())
            .collect()
    }
}

/// A run started on the stand-in host, with `script` answering routing.
async fn scripted(
    script: Vec<Result<Value, Value>>,
) -> (super::super::stand_in::Fixture, String, Arc<Scripted>) {
    let f = super::super::tests::fixture();
    let binding = super::super::tests::owner();
    let session = binding.session_ref().unwrap();
    let routing = Arc::new(Scripted::default());
    routing.answers.lock().unwrap().extend(script);
    f.runner.set_routing(Relay::new(routing.clone()));
    send(&f, &binding, &session, "first").await;
    (f, session, routing)
}

fn account_for(request_id: &str) -> Value {
    json!({"op": "account_for", "provider": "anthropic", "model": "opus",
        "request_id": request_id})
}

fn chosen(account: &str) -> Result<Value, Value> {
    Ok(
        json!({"account": {"account_id": account, "credential_id": "c"},
        "admission": {"state": "committed"}}),
    )
}

/// An account request asks routing under an admission id made from the session and the
/// plugin's request id, the same for a retry of that request and another for another
/// request, so routing answers a retry after a stop with the admission it committed.
#[tokio::test]
async fn an_account_request_asks_under_an_admission_id_its_retry_repeats() {
    const { assert!(crate::routing::DERIVED_ADMISSION_IDS) };
    let (f, session, routing) = scripted(vec![chosen("a"), chosen("a"), chosen("b")]).await;
    for request_id in ["req-1", "req-1", "req-2"] {
        let choice = f
            .runner
            .route_account(&session, &account_for(request_id))
            .await;
        assert!(choice["account_id"].is_string(), "{choice}");
    }
    let ids = routing.admission_ids();
    assert_eq!(ids[0], ids[1], "a retry named another admission");
    assert_ne!(ids[0], ids[2]);
    assert_eq!(ids[0], crate::routing::admission_id(&session, "req-1", 0));
    let id = uuid::Uuid::parse_str(&ids[0]).expect("a UUID");
    assert_eq!(id.get_version_num(), 8);
    // A request without a request id is asked under a fresh one each time.
    *routing.answers.lock().unwrap() = [chosen("a"), chosen("a")].into();
    let plain = json!({"op": "account_for", "provider": "anthropic", "model": "opus"});
    f.runner.route_account(&session, &plain).await;
    f.runner.route_account(&session, &plain).await;
    let ids = routing.admission_ids();
    assert_ne!(ids[3], ids[4]);
}

/// Routing answers an admission that expired before it started with the reply it
/// committed and the state `expired`: the request asks once more under its next attempt,
/// which is kept, so the request's retry asks under that attempt.
#[tokio::test]
async fn an_expired_admission_is_asked_again_under_the_next_attempt() {
    let expired = Ok(json!({"account": {"account_id": "a", "credential_id": "c"},
        "admission": {"state": "expired"}}));
    let (f, session, routing) = scripted(vec![expired, chosen("b"), chosen("b")]).await;
    let choice = f
        .runner
        .route_account(&session, &account_for("req-1"))
        .await;
    assert_eq!(choice["account_id"], "b", "{choice}");
    let again = f
        .runner
        .route_account(&session, &account_for("req-1"))
        .await;
    assert_eq!(again["account_id"], "b", "{again}");
    let derived = |attempt| crate::routing::admission_id(&session, "req-1", attempt);
    assert_eq!(
        routing.admission_ids(),
        [derived(0), derived(1), derived(1)],
        "the retry didn't ask under the kept attempt"
    );
}

/// Routing refuses an admission id it holds for a different request `admission_conflict`,
/// final for that id: the request is refused by that name, and never asked again under it.
#[tokio::test]
async fn an_admission_conflict_refuses_the_request_and_is_never_retried() {
    let conflict = Err(json!({"code": "admission_conflict", "message": "another request"}));
    let (f, session, routing) = scripted(vec![conflict]).await;
    let admission = f
        .runner
        .admit_account(&session, "anthropic", "opus", None, Some("req-1"))
        .await;
    assert_eq!(admission, Admission::Refused("admission_conflict".into()));
    assert_eq!(
        routing.admission_ids().len(),
        1,
        "asked again under the same id"
    );
}
