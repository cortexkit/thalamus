//! What routing hears when a run of an admission the runner holds ends: a run that ended
//! on a transient provider failure backs its account off (`transient_backoff`), as does
//! one that ended on a rate limit routing never heard of as `account_limit_exhausted`,
//! and one whose API key the provider refused blocks that key (`credential_refused`),
//! before the admission is released, end to end from the host's failed reply to the relay.
use super::*;
use crate::routing::tests::Fake;
use crate::routing::Relay;
use std::sync::atomic::Ordering::SeqCst;
use std::time::Duration;

#[path = "tests_routing_relay.rs"]
mod relay_055;

#[path = "tests_routing_scope.rs"]
mod scope;

#[path = "tests_ended_scope.rs"]
mod ended_scope;

#[path = "tests_model_retirement.rs"]
mod model_retirement;

/// The runner's clock when the host's final attempt fails, in Unix milliseconds.
const FAILED_AT: u64 = 1_767_225_600_000;

/// A runner with routing in place and one run started on the stand-in host. When
/// `admitted`, routing has admitted an account (`a`/`c`) for that run, as the host's auth
/// plugin asks before each model request.
async fn started(admitted: bool) -> (super::super::stand_in::Fixture, Binding, String, Arc<Fake>) {
    started_with_account_reuse(admitted, None).await
}

#[tokio::test]
async fn run_status_preserves_a_stored_routing_error_with_open_detail() {
    let (f, binding, session, _) = started(false).await;
    let id = f.runner.active_run_id(&session).unwrap();
    let error = json!({
        "class": "transient",
        "message": "no account could be chosen for this request",
        "provider_code": "account_selection_refused",
        "routing_code": "no_route",
        "detail": {"reason": "capacity", "waiting": 4, "resets_at_ms": FAILED_AT},
    });
    f.runner
        .store
        .write(&session, |tx| {
            let mut run = tx.run::<RunRecord>(&id)?.unwrap();
            run.state = "error".into();
            run.error = Some(error.clone());
            run.ended_at = Some(FAILED_AT);
            tx.put_run_state(&id, &run)
        })
        .unwrap();
    let status = f
        .call(&binding, "run.status", json!({"run_id":id}))
        .await
        .unwrap();
    assert_eq!(status["state"], "error", "{status}");
    let mut expected = error;
    expected["detail"]["causes"] = json!([{
        "code":"no_account_yet","group":"other","module":"llm-runner","started":"unknown"
    }]);
    assert_eq!(status["error"], expected, "{status}");
}

#[tokio::test]
async fn run_endings_share_stable_awaits_on_reads_and_replay() {
    let cases = [
        (
            "error",
            "account_limit_exhausted",
            json!({"retry_after_secs": 2.5, "resets_at_ms": FAILED_AT + 60_000}),
            Some(json!({"party":"caller", "since_ms":FAILED_AT, "next_ms":FAILED_AT + 2_500})),
        ),
        (
            "error",
            "account_selection_refused",
            json!({"resets_at_ms": FAILED_AT + 5_000}),
            Some(json!({"party":"caller", "since_ms":FAILED_AT, "next_ms":FAILED_AT + 5_000})),
        ),
        (
            "error",
            "account_limit_exhausted",
            json!({"resets_at_ms": FAILED_AT - 1}),
            Some(json!({"party":"caller", "since_ms":FAILED_AT})),
        ),
        (
            "error",
            "transient",
            json!({"retry_after_secs": 2.5}),
            Some(json!({"party":"caller", "since_ms":FAILED_AT})),
        ),
        (
            "error",
            "auth_required",
            json!({}),
            Some(json!({"party":"person", "since_ms":FAILED_AT, "person":{"action":"sign_in"}})),
        ),
        (
            "error",
            "account_selection_final",
            json!({}),
            Some(json!({"party":"nobody", "since_ms":FAILED_AT})),
        ),
        ("completed", "auth_required", json!({}), None),
        ("cancelled", "auth_required", json!({}), None),
    ];
    for (state, code, mut error, expected) in cases {
        // Once `next_ms` has passed, the wait is told without it.
        let mut later = expected.clone();
        if let Some(wait) = &mut later {
            wait.as_object_mut().unwrap().remove("next_ms");
        }
        let (f, binding, session, _) = started(false).await;
        let id = f.runner.active_run_id(&session).unwrap();
        // A diagnostic class does not say who acts next, and a cancelled run can
        // still have an error from the host that handled the abort.
        error["class"] = json!("transient");
        error["message"] = json!("the provider refused the request");
        error["provider_code"] = json!(code);
        f.clock.store(FAILED_AT, SeqCst);
        f.runner
            .store
            .write(&session, |tx| {
                let mut run = tx.run::<RunRecord>(&id)?.unwrap();
                run.state = state.into();
                run.error = Some(error);
                run.ended_at = Some(FAILED_AT);
                tx.put_run_state(&id, &run)?;
                tx.event(json!({"event": "run_ended", "run_id": id, "state": state}));
                Ok(())
            })
            .unwrap();

        let reads = async |expected: Option<Value>| {
            let mut replies = Vec::new();
            for method in ["run.status", "run.result", "session.head"] {
                let params = if method == "session.head" {
                    json!({})
                } else {
                    json!({"run_id":id})
                };
                let request = json!({"method":method, "params":params}).to_string();
                let bytes = f
                    .runner
                    .dispatch(&binding, request.as_bytes())
                    .await
                    .unwrap();
                let body: Value = serde_json::from_str(&bytes).unwrap();
                let run = if method == "session.head" {
                    &body["last_run_state"]
                } else {
                    &body
                };
                assert_eq!(run["state"], state, "{method}: {body}");
                assert_eq!(
                    run.get("awaits"),
                    expected.as_ref(),
                    "{method}: {code}: {body}"
                );
                replies.push(bytes);
            }
            let mut subscription = f
                .runner
                .subscribe(&binding, &json!({"from":"start"}))
                .await
                .unwrap();
            let frames = f.runner.poll_later(&mut subscription).await.unwrap();
            let frame = frames
                .iter()
                .find(|frame| {
                    frame["event"]["type"] == "run_finished" && frame["event"]["run_id"] == id
                })
                .unwrap_or_else(|| panic!("the end of {id} is missing: {frames:?}"));
            assert_eq!(frame["event"].get("awaits"), expected.as_ref(), "{frame}");
            replies.push(frame.to_string());
            replies
        };
        let first = reads(expected.clone()).await;
        f.clock.store(FAILED_AT + 90_000, SeqCst);
        let mut replayed = first;
        if later != expected {
            for reply in &mut replayed {
                let next = expected.as_ref().unwrap()["next_ms"].to_string();
                *reply = reply.replace(&format!("\"next_ms\":{next},"), "");
            }
        }
        assert_eq!(reads(later).await, replayed, "{state}: {code}");
    }
}

async fn started_with_account_reuse(
    admitted: bool,
    account_reuse: Option<bool>,
) -> (super::super::stand_in::Fixture, Binding, String, Arc<Fake>) {
    let f = super::super::tests::fixture();
    let binding = super::super::tests::owner();
    let session = binding.session_ref().unwrap();
    let fake = Fake::new();
    f.runner.set_routing(Relay::new(fake.clone()));
    if let Some(enabled) = account_reuse {
        f.runner.set_account_reuse(enabled);
    }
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
    f.handover_finished(session).await;
    f.observe(session).await;
}

async fn admit(f: &super::super::stand_in::Fixture, session: &str) {
    let admission = f
        .runner
        .admit_account(session, "anthropic", "opus", None, None, false)
        .await;
    assert!(matches!(admission, Admission::Chosen(_)), "{admission:?}");
}

#[tokio::test]
async fn routed_limits_freeze_the_router_numbers_before_account_reply() {
    for (limits, expected, output, refusals) in [
        (
            Some(
                json!({"context_tokens": 240_000, "output_tokens": 79_000, "source": {
                    "context_tokens": {"from":"catalog"},
                    "output_tokens": {"from":"rule", "level":"project", "key":"anthropic/opus"}
                }}),
            ),
            Some(json!({"context_tokens": 240_000, "output_tokens": 79_000})),
            Some(51_000),
            false,
        ),
        (
            Some(json!({"output_tokens": 32_000, "source":{"output_tokens":{"from":"fallback"}}})),
            Some(json!({"output_tokens": 32_000})),
            Some(32_000),
            true,
        ),
        (None, None, None, false),
    ] {
        let (f, _, session, fake) = started(false).await;
        f.runner.freeze_run_limits(&session, Some(51_000), None);
        let mut answer = json!({"account":{"account_id":"a","credential_id":"c"}});
        if let Some(limits) = limits {
            answer["limits"] = limits;
        }
        *fake.answer.lock().unwrap() = Ok(answer);
        // The plugin's first request used a surface answered before routing chose its cap.
        f.runner.record_answered_output(&session, &Value::Null);
        let mut ask = account_for("limits");
        ask["refusals"] = json!(refusals);
        let reply = f.runner.route_account_reply(&session, &ask).await;
        assert_eq!(reply["choice"]["account_id"], "a", "{reply}");
        assert!(reply.get("limits").is_none(), "{reply}");
        let run = f.runner.admitted_run(&session).unwrap().unwrap();
        let stored = serde_json::to_value(&run).unwrap();
        assert_eq!(stored.get("routed_limits"), expected.as_ref());
        assert_eq!(
            f.runner.exact_output_limit(&session, &run.run_id).unwrap(),
            output
        );
        let step = f.runner.step_limits(&session).unwrap();
        assert_eq!(step["max_output_tokens"], output.unwrap_or(51_000));
        if output.is_some() {
            assert_eq!(f.runner.step_asks(&session), Some("limit"));
        }
        assert_eq!(
            step.get("output_exact"),
            output.map(|_| json!(true)).as_ref()
        );
        f.runner.record_answered_output(&session, &step);
        assert_eq!(f.runner.step_asks(&session), None);
    }
}

/// The host's final attempt failed with `error`, an OpenCode 2 session error: the turn
/// ends on a failed reply at runner time [`FAILED_AT`], and the runner records the end.
async fn fail(f: &super::super::stand_in::Fixture, session: &str, error: Value) -> RunRecord {
    fail_at(f, session, error, FAILED_AT).await
}

async fn fail_at(
    f: &super::super::stand_in::Fixture,
    session: &str,
    error: Value,
    failed_at: u64,
) -> RunRecord {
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
    f.clock.store(failed_at, SeqCst);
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
    assert_eq!(ended.ended_at, Some(failed_at));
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

#[tokio::test]
async fn routing_reply_names_the_admission_only_on_a_choice() {
    let (f, _, session, fake) = started(false).await;
    let mut body = account_for("choice");
    body["refusals"] = json!(true);
    let reply = f.runner.route_account_reply(&session, &body).await;
    let started = fake.observations(1).await;
    assert_eq!(reply["choice"]["account_id"], "a", "{reply}");
    assert_eq!(reply["ask"], started[0]["admission_id"], "{reply}");

    *fake.answer.lock().unwrap() = Err(json!({"code": "account_pool_exhausted"}));
    body["request_id"] = json!("refusal");
    body["mode"] = json!("continue");
    let reply = f.runner.route_account_reply(&session, &body).await;
    assert_eq!(reply["choice"], Value::Null, "{reply}");
    assert_eq!(
        reply["refused"]["routing_code"], "account_pool_exhausted",
        "{reply}"
    );
    assert!(reply.get("ask").is_none(), "{reply}");
}

fn asked_provider(router: &Scripted) -> String {
    let asked = router.asked.lock().unwrap();
    asked[0]["provider"].as_str().unwrap().to_owned()
}

#[tokio::test]
async fn service_tier_for_a_compacted_head_is_known_before_the_plugin_plans_history() {
    use cortexkit_role_llm_runner::service_tier::ServiceTier;
    for (chosen, expected) in [
        (Some("fast"), ServiceTier::Fast),
        (None, ServiceTier::Standard),
    ] {
        let f = super::super::stand_in::fixture();
        f.runner.set_service_tier_for_test(true);
        f.host
            .compaction
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let mc = Arc::new(crate::runner::test_providers::Mc::default());
        crate::runner::test_providers::attach_to_runner(&f.runner, &f.store, &mc);
        let binding = super::super::stand_in::owner();
        let session = binding.session_ref().unwrap();
        let router = Arc::new(Scripted::default());
        *router.capabilities.lock().unwrap() = Some(["service_tier".to_owned()].into());
        let account = json!({"account_id":"selected","credential_id":"key","method":"chatgpt","provider":"openai"});
        let mut answer = json!({"account":account});
        if let Some(chosen) = chosen {
            answer["service_tier_chosen"] = json!(chosen);
        }
        router.answers.lock().unwrap().push_back(Ok(answer));
        f.runner.set_routing(Relay::new(router.clone()));
        let mut plan = crate::runner::tests::worker_plan();
        plan["compaction_item"] = json!({"provider":"magic-context","preset":"head"});
        plan["model"] = json!({"provider":"openai","model":"gpt-5.5","service_tier":"ultrafast"});
        f.call(
            &binding,
            "session.send",
            json!({"send_id":"head", "prompt":"answer", "plan":plan}),
        )
        .await
        .unwrap();
        f.handover_finished(&session).await;
        f.observe(&session).await;
        let run = f
            .runner
            .store
            .read(&session, |tx| Ok(tx.live_runs::<RunRecord>()?.remove(0)))
            .unwrap();
        assert_eq!(run.applied_tier, Some(expected));
        let reply = f.runner.route_account_reply(&session, &json!({"op":"account_for","provider":"openai","model":"gpt-5.5","request_id":"ask","refusals":true,"candidates":{"accounts":[account]}})).await;
        assert_eq!(reply["choice"]["account_id"], "selected", "{reply}");
        assert_eq!(reply["service_tier_chosen"].as_str(), chosen);
        let asked = router.asked.lock().unwrap();
        assert_eq!(asked.len(), 1);
        assert_eq!(asked[0]["service_tier"], "ultrafast");
    }
}

#[tokio::test]
async fn service_tier_routing_sends_the_request_only_when_declared_and_applies_the_choice() {
    use cortexkit_role_llm_runner::service_tier::ServiceTier;

    let (chatgpt, openai, claude) = ("openai", "openai-platform", "anthropic-platform");
    for (provider, declares, requested, chosen, expected) in [
        (
            chatgpt,
            true,
            "ultrafast",
            Some("fast"),
            Some(ServiceTier::Fast),
        ),
        (chatgpt, true, "fast", None, Some(ServiceTier::Standard)),
        (
            chatgpt,
            false,
            "fast",
            Some("fast"),
            Some(ServiceTier::Standard),
        ),
        (chatgpt, true, "standard", Some("fast"), None),
        (
            openai,
            true,
            "ultrafast",
            Some("ultrafast"),
            Some(ServiceTier::Ultrafast),
        ),
        (claude, true, "fast", Some("fast"), Some(ServiceTier::Fast)),
    ] {
        let f = super::super::stand_in::fixture();
        f.runner.set_service_tier_for_test(true);
        let binding = super::super::stand_in::owner();
        let session = binding.session_ref().unwrap();
        let router = Arc::new(Scripted::default());
        *router.capabilities.lock().unwrap() = Some(if declares {
            ["service_tier".to_owned()].into()
        } else {
            Default::default()
        });
        let mut answer = json!({"account":{"account_id":"selected","credential_id":"key","method":"chatgpt","provider":provider}});
        if let Some(chosen) = chosen {
            answer["service_tier_chosen"] = json!(chosen);
        }
        router.answers.lock().unwrap().push_back(Ok(answer));
        f.runner.set_routing(Relay::new(router.clone()));
        let sent = f.call(&binding, "session.send", json!({"send_id":"tier","prompt":"answer", "model":{"provider":provider,"model":"a-model"}, "service_tier":requested})).await.unwrap();
        f.handover_finished(&session).await;
        f.observe(&session).await;
        let reply = f.runner.route_account_reply(&session, &json!({"op":"account_for","provider":provider,"model":"a-model","request_id":"ask","refusals":true})).await;
        assert_eq!(reply["choice"]["account_id"], "selected", "{reply}");
        assert_eq!(asked_provider(&router), provider);
        assert_eq!(
            reply.get("service_tier_chosen").and_then(Value::as_str),
            expected
                .filter(|tier| !tier.is_standard())
                .map(|tier| tier.as_str())
        );
        let asked = router.asked.lock().unwrap();
        assert_eq!(asked.len(), 1);
        assert_eq!(
            asked[0].get("service_tier").and_then(Value::as_str),
            (declares && requested != "standard").then_some(requested)
        );
        let stored: RunRecord = f
            .runner
            .store
            .read(&session, |tx| tx.run(sent["run_id"].as_str().unwrap()))
            .unwrap()
            .unwrap();
        assert_eq!(stored.applied_tier, expected);
    }
}

/// A worker arrives with a routing decision. Its account is chosen before the host
/// takes the prompt, so the first plugin ask can already be a cache hit.
#[tokio::test]
async fn service_tier_preflight_keeps_the_choice_for_the_first_plugin_ask() {
    for (requested, chosen, reuse) in [
        ("fast", Some("fast"), true),
        ("ultrafast", Some("ultrafast"), true),
        ("ultrafast", Some("fast"), false),
        ("fast", None, true),
    ] {
        let f = super::super::stand_in::fixture();
        f.runner.set_service_tier_for_test(true);
        let binding = super::super::stand_in::owner();
        let session = binding.session_ref().unwrap();
        let router = Arc::new(Scripted::default());
        *router.capabilities.lock().unwrap() = Some(["service_tier".to_owned()].into());
        let account = json!({"account_id":"selected","credential_id":"key","method":"chatgpt","provider":"openai"});
        let mut answer = json!({"account":account});
        if let Some(chosen) = chosen {
            answer["service_tier_chosen"] = json!(chosen);
        }
        router.answers.lock().unwrap().push_back(Ok(answer));
        f.runner.set_routing(Relay::new(router.clone()));
        f.runner.set_account_reuse(reuse);
        let sent = f.call(&binding, "session.send", json!({"send_id":"decided","prompt":"answer", "model":{"provider":"openai","model":"gpt-5.5"}, "service_tier":requested,"route_decision_id":"d1"})).await.unwrap();
        f.handover_finished(&session).await;
        f.observe(&session).await;
        let mut ask = json!({"op":"account_for","provider":"openai","model":"gpt-5.5","request_id":"ask","refusals":true});
        if reuse {
            ask["candidates"] = json!({"accounts":[account]});
        }
        let reply = f.runner.route_account_reply(&session, &ask).await;
        let asked = router.asked.lock().unwrap();
        assert_eq!(asked.len(), 1);
        assert_eq!(asked[0]["decision_id"], "d1");
        assert_eq!(asked[0]["service_tier"], requested);
        assert_eq!(reply["choice"]["account_id"], "selected");
        assert_eq!(reply["service_tier_chosen"].as_str(), chosen);
        let stored: RunRecord = f
            .runner
            .store
            .read(&session, |tx| tx.run(sent["run_id"].as_str().unwrap()))
            .unwrap()
            .unwrap();
        assert_eq!(
            stored.applied_tier.unwrap().as_str(),
            chosen.unwrap_or("standard")
        );
    }
}

#[tokio::test]
async fn routing_unused_returns_only_the_named_unused_admission_once() {
    let (f, _, session, fake) = started(true).await;
    let initial = fake.observations(1).await;
    let ask = &initial[0]["admission_id"];
    let report = json!({"op": "report", "sequence": 1,
        "report": {"outcome": "served", "account_id": "a", "credential_id": "c"}});
    f.runner.route_account_reply(&session, &report).await;
    fake.observations(2).await;
    f.runner
        .route_account_reply(&session, &continuing(account_for("second")))
        .await;
    let with_second = fake.observations(3).await;
    let abandoned = &with_second[2]["admission_id"];
    let unused = |owner: &str, ask: &Value| {
        let body = json!({"op": "unused", "ask": ask});
        let owner = owner.to_owned();
        let runner = &f.runner;
        async move {
            assert_eq!(runner.route_account_reply(&owner, &body).await, json!({}));
        }
    };
    unused(&session, ask).await;
    unused(&session, &json!("unknown-admission")).await;
    unused("other-session", abandoned).await;
    assert_eq!(observed(&fake, 3).await, with_second);

    unused(&session, abandoned).await;
    unused(&session, abandoned).await;
    let released = observed(&fake, 4).await;
    assert_eq!(
        kinds(&released),
        [
            "admission_started",
            "attempt",
            "admission_started",
            "run_finished"
        ]
    );
    assert_eq!(
        released[3],
        json!({"kind": "run_finished", "admission_id": abandoned,
        "event_id": format!("{}:end:run_finished", abandoned.as_str().unwrap()),
        "run_id": with_second[2]["run_id"], "terminal_reason": "not_sent"})
    );

    f.runner.route_account_reply(&session, &report).await;
    f.host.answer(&f.host.only(), "done");
    f.observe(&session).await;
    let ended = observed(&fake, 5).await;
    assert_eq!(&ended[..4], &released);
    assert_eq!(ended.len(), 5, "{ended:?}");
    assert_eq!(ended[4]["kind"], "run_finished");
    assert_eq!(ended[4]["admission_id"], *ask);
    assert!(ended[4].get("terminal_reason").is_none(), "{ended:?}");
}

#[tokio::test]
async fn routing_unused_does_not_return_an_admission_used_by_a_finished_step() {
    let (f, _, session, fake) = started(true).await;
    let started = fake.observations(1).await;
    let run = started[0]["run_id"].as_str().unwrap();
    let row = json!({"id":"done", "type":"assistant", "time":{"created":10,"completed":20},
        "finish":"stop", "model":{"providerID":"anthropic","id":"opus"},
        "tokens":{"input":11,"output":7}, "content":[{"type":"text","text":"step"}]});
    f.runner
        .store
        .write(&session, |tx| {
            tx.count_step("line", 1, "done", run, &row.to_string())
        })
        .unwrap();
    let reply = f
        .runner
        .route_account_reply(
            &session,
            &json!({"op":"unused", "ask":started[0]["admission_id"]}),
        )
        .await;
    assert_eq!(reply, json!({}));
    assert_eq!(observed(&fake, 1).await, started);
    f.host.answer(&f.host.only(), "done");
    f.observe(&session).await;
    let ended = observed(&fake, 2).await;
    assert_eq!(ended[1]["kind"], "run_finished");
    assert_eq!(ended[1]["admission_id"], started[0]["admission_id"]);
    assert!(ended[1].get("terminal_reason").is_none(), "{ended:?}");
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
    let o = observed(&fake, 3).await;
    assert_eq!(
        kinds(&o),
        ["admission_started", "transient_backoff", "run_finished"],
        "{o:?}"
    );
    let admission = o[1]["admission_id"].as_str().unwrap();
    assert_eq!(o[2]["admission_id"], admission);
    println!(
        "transient_backoff body: {}",
        serde_json::to_string(&o[1]).unwrap()
    );
    assert_eq!(
        o[1],
        json!({"kind": "transient_backoff", "admission_id": admission,
            "event_id": format!("{admission}:end:transient_backoff"),
            "retry_at_ms": FAILED_AT + 2_500})
    );
}

#[tokio::test]
async fn opencode2_transport_failure_backs_off_only_after_an_http_answer() {
    for status in [None, Some(200)] {
        let (f, _binding, session, fake) = started(true).await;
        // The same text in the two cases makes status the only distinguishing field.
        let mut error = json!({"type": "provider.transport", "message": "connection reset"});
        if let Some(status) = status {
            error["status"] = json!(status);
        }
        let ended = fail(&f, &session, error).await;
        let error = ended.error.unwrap();
        assert_eq!(error["class"], "transient", "{error}");
        assert_eq!(error["status"].as_u64(), status, "{error}");
        let expected: &[_] = if status.is_some() {
            &["admission_started", "transient_backoff", "run_finished"]
        } else {
            &["admission_started", "run_finished"]
        };
        let observations = observed(&fake, expected.len()).await;
        assert_eq!(kinds(&observations), expected, "{observations:?}");
    }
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
    let o = observed(&fake, 3).await;
    assert_eq!(
        kinds(&o),
        ["admission_started", "transient_backoff", "run_finished"],
        "{o:?}"
    );
    assert_eq!(o[1]["retry_at_ms"], FAILED_AT + 5_000);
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
    let o = observed(&fake, 3).await;
    assert_eq!(
        kinds(&o),
        [
            "admission_started",
            "account_limit_exhausted",
            "run_finished"
        ],
        "{o:?}"
    );
}

#[tokio::test]
async fn chatgpt_usage_limit_reaches_readers_and_releases_the_admission() {
    const RESET: u64 = 1_797_653_100_000;
    const REFUSED_AT: u64 = RESET - 319_256_000;
    for already_reported in [false, true] {
        let f = super::super::tests::fixture();
        let binding = super::super::tests::owner();
        let session = binding.session_ref().unwrap();
        let fake = Fake::new();
        *fake.answer.lock().unwrap() = Ok(json!({"account": {"provider":"openai",
            "account_id":"a", "credential_id":"c", "method":"chatgpt"}}));
        f.runner.set_routing(Relay::new(fake.clone()));
        f.clock.store(REFUSED_AT - 1000, SeqCst);
        f.call(
            &binding,
            "session.send",
            json!({"prompt":"hello", "send_id":"first",
            "model":{"provider":"openai", "model":"gpt-6.3-astra"}}),
        )
        .await
        .unwrap();
        f.handover_finished(&session).await;
        f.observe(&session).await;
        let admission = f
            .runner
            .admit_account(&session, "openai", "gpt-6.3-astra", None, None, false)
            .await;
        assert!(matches!(admission, Admission::Chosen(_)), "{admission:?}");
        if already_reported {
            // The real refusal's header reset is a second later than the body reset.
            f.runner
                .route_account(
                    &session,
                    &json!({"op":"report","sequence":1,
                "report":{"account_id":"a","credential_id":"c","outcome":"exhausted",
                "window":"7d","resets_at":RESET + 1000}}),
                )
                .await;
        }
        let ended = fail_at(
            &f,
            &session,
            read::recorded_chatgpt_usage_limit(),
            REFUSED_AT,
        )
        .await;
        let id = ended.run_id;
        let status = f
            .call(&binding, "run.status", json!({"run_id":id}))
            .await
            .unwrap();
        let error = &status["error"];
        assert_eq!(error["class"], "provider_unavailable", "{status}");
        assert_eq!(
            error["provider_code"], "account_limit_exhausted",
            "{status}"
        );
        assert_eq!(error["limit_window"], "seven_day", "{status}");
        assert_eq!(error["resets_at_ms"], RESET, "{status}");
        assert_eq!(status["awaits"]["next_ms"], RESET, "{status}");

        let head = f.call(&binding, "session.head", json!({})).await.unwrap();
        assert_eq!(
            head["last_run_error"],
            json!({"class":"provider_unavailable",
            "provider_code":"account_limit_exhausted", "limit_window":"seven_day", "resets_at_ms":RESET}),
            "{head}"
        );
        let mut subscription = f
            .runner
            .subscribe(&binding, &json!({"from":"start"}))
            .await
            .unwrap();
        let frames = f.runner.poll_later(&mut subscription).await.unwrap();
        let finished = frames
            .iter()
            .map(|frame| &frame["event"])
            .find(|event| event["type"] == "run_finished" && event["run_id"] == id)
            .unwrap_or_else(|| panic!("the end of {id} is missing: {frames:?}"));
        assert_eq!(finished["awaits"], status["awaits"], "{finished}");

        let o = observed(&fake, 3).await;
        assert_eq!(
            kinds(&o),
            [
                "admission_started",
                "account_limit_exhausted",
                "run_finished"
            ],
            "{o:?}"
        );
        assert_eq!(o[1]["limit_window"], "seven_day");
        assert_eq!(
            o[1]["resets_at_ms"],
            RESET + u64::from(already_reported) * 1000
        );
        assert_eq!(
            o[1]["resets_at_source"],
            if already_reported { "header" } else { "body" }
        );
        assert!(o[1].get("pool").is_none());
        assert!(o[1].get("retry_at_ms").is_none());
        assert_eq!(o[1]["admission_id"], o[0]["admission_id"]);
        assert_eq!(o[2]["admission_id"], o[0]["admission_id"]);
        assert_eq!(o[2]["run_id"], id);
        if !already_reported {
            if let Some(dir) = std::env::var_os("THALAMUS_CHATGPT_USAGE_LIMIT_VECTORS") {
                let dir = std::path::PathBuf::from(dir);
                std::fs::create_dir_all(&dir).unwrap();
                for (file, body) in [
                    ("run-status.json", &status),
                    ("run-finished.json", finished),
                    ("session-head.json", &head),
                ] {
                    std::fs::write(
                        dir.join(file),
                        format!("{}\n", serde_json::to_string_pretty(body).unwrap()),
                    )
                    .unwrap();
                }
            }
            if let Some(dir) = std::env::var_os("THALAMUS_CHATGPT_USAGE_LIMIT_ROUTING_VECTORS") {
                let dir = std::path::PathBuf::from(dir);
                std::fs::create_dir_all(&dir).unwrap();
                let calls = fake.calls.lock().unwrap().clone();
                let wire = |kind: &str| {
                    let (_, method, params) = calls
                        .iter()
                        .find(|(_, method, params)| {
                            method == "route.account_observe" && params["kind"] == kind
                        })
                        .unwrap_or_else(|| panic!("missing {kind} observation: {calls:?}"));
                    serde_json::json!({"op": method, "params": params})
                };
                for (file, body) in [
                    (
                        "account-observe-limit.json",
                        wire("account_limit_exhausted"),
                    ),
                    ("account-observe-run-finished.json", wire("run_finished")),
                ] {
                    std::fs::write(
                        dir.join(file),
                        format!("{}\n", serde_json::to_string_pretty(&body).unwrap()),
                    )
                    .unwrap();
                }
            }
        }
    }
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
    let o = observed(&fake, 3).await;
    assert_eq!(
        kinds(&o),
        ["admission_started", "transient_backoff", "run_finished"],
        "{o:?}"
    );
    let admission = o[1]["admission_id"].as_str().unwrap();
    assert_eq!(o[2]["admission_id"], admission);
    assert_eq!(
        o[1],
        json!({"kind": "transient_backoff", "admission_id": admission,
            "event_id": format!("{admission}:end:transient_backoff"),
            "retry_at_ms": FAILED_AT + 30_000})
    );
}

#[tokio::test]
async fn final_gateway_429_uses_the_last_receipt_not_the_run_end_clock() {
    use crate::routing::GatewayAttempt;
    use cortexkit_role_routing::capabilities::OBSERVE_BACKOFF;

    let (f, _binding, session, fake) = started_as("oauth").await;
    *fake.capabilities.lock().unwrap() = Some([OBSERVE_BACKOFF.to_owned()].into());
    for retry_at_ms in [FAILED_AT + 2_500, FAILED_AT + 3_000] {
        f.runner
            .note_gateway_attempt(&session, GatewayAttempt::AwaitingResponse);
        f.runner
            .note_gateway_attempt(&session, GatewayAttempt::RateLimited { retry_at_ms });
    }
    assert_eq!(kinds(&observed(&fake, 1).await), ["admission_started"]);
    fail(
        &f,
        &session,
        json!({"type":"provider.rate-limit", "message":"slow down", "status":429}),
    )
    .await;
    let o = observed(&fake, 3).await;
    assert_eq!(
        kinds(&o),
        ["admission_started", "transient_backoff", "run_finished"],
        "{o:?}"
    );
    assert_eq!(o[1]["retry_at_ms"], FAILED_AT + 3_000);
}

#[tokio::test]
async fn a_previous_429_does_not_fence_after_a_successful_or_unanswered_gateway_retry() {
    use crate::routing::GatewayAttempt;
    use cortexkit_role_routing::capabilities::OBSERVE_BACKOFF;

    for answered in [true, false] {
        let (f, _binding, session, fake) = started_as("oauth").await;
        *fake.capabilities.lock().unwrap() = Some([OBSERVE_BACKOFF.to_owned()].into());
        f.runner
            .note_gateway_attempt(&session, GatewayAttempt::AwaitingResponse);
        f.runner.note_gateway_attempt(
            &session,
            GatewayAttempt::RateLimited {
                retry_at_ms: FAILED_AT + 1_000,
            },
        );
        f.runner
            .note_gateway_attempt(&session, GatewayAttempt::AwaitingResponse);
        if answered {
            f.runner
                .note_gateway_attempt(&session, GatewayAttempt::Answered);
            f.host.answer(&f.host.only(), "done");
            f.observe(&session).await;
        } else {
            // A gateway can send its own 504 even though the provider sent no headers.
            fail(
                &f,
                &session,
                json!({"type":"provider.internal", "message":"no response headers", "status":504}),
            )
            .await;
        }
        let o = observed(&fake, 2).await;
        assert_eq!(kinds(&o), ["admission_started", "run_finished"], "{o:?}");
    }
}

/// A dropped `exhausted` report cannot suppress the terminal backoff. Without a
/// provider retry time, a terminal rate limit uses the five-second default.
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
    let o = observed(&fake, 3).await;
    assert_eq!(
        kinds(&o),
        ["admission_started", "transient_backoff", "run_finished"],
        "{o:?}"
    );
    assert_eq!(o[1]["retry_at_ms"], FAILED_AT + 5_000);
}

/// A run routing admitted nothing for, such as one whose host chose its own account,
/// holds no admission: its transient failure tells routing nothing, not even on the
/// account the session's earlier run was admitted to.
#[tokio::test]
async fn a_run_routing_admitted_nothing_for_sends_nothing() {
    let (f, binding, session, fake) = started(true).await;
    f.host.answer(&f.host.only(), "done");
    f.observe(&session).await;
    let o = observed(&fake, 2).await;
    assert_eq!(kinds(&o), ["admission_started", "run_finished"], "{o:?}");
    send(&f, &binding, &session, "second").await;
    fail(
        &f,
        &session,
        json!({"type": "provider.transport", "message": "connection reset",
            "status": 503, "retryAfterMs": 2_500}),
    )
    .await;
    let o = observed(&fake, 2).await;
    assert_eq!(kinds(&o), ["admission_started", "run_finished"], "{o:?}");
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
    assert_eq!(
        error["cause"], "key_refused",
        "there is no sign-in to renew"
    );
    assert_eq!(error["provider_code"], "auth_required", "{error}");
    let ended: crate::runner::read::RunMeta = f
        .runner
        .store
        .read(&session, |tx| tx.run(&ended.run_id))
        .unwrap()
        .unwrap();
    let wait = ended.ending_awaits(crate::now().0).unwrap();
    assert_eq!(
        serde_json::to_value(wait).unwrap()["person"],
        json!({"action": "sign_in", "cause": "key_refused"})
    );
    let o = observed(&fake, 3).await;
    assert_eq!(
        kinds(&o),
        ["admission_started", "credential_refused", "run_finished"],
        "{o:?}"
    );
    let admission = o[1]["admission_id"].as_str().unwrap();
    assert_eq!(o[2]["admission_id"], admission);
    println!(
        "credential_refused body: {}",
        serde_json::to_string(&o[1]).unwrap()
    );
    assert_eq!(
        o[1],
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
        let ended = fail(&f, &session, refused_401()).await;
        assert!(ended.error.unwrap()["cause"].is_null(), "{method}");
        let o = observed(&fake, 2).await;
        assert_eq!(
            kinds(&o),
            ["admission_started", "run_finished"],
            "{method}: {o:?}"
        );
    }
    let (f, _binding, session, fake) = started(true).await;
    let ended = fail(&f, &session, refused_401()).await;
    assert!(ended.error.unwrap()["cause"].is_null(), "no method");
    let o = observed(&fake, 2).await;
    assert_eq!(
        kinds(&o),
        ["admission_started", "run_finished"],
        "no method: {o:?}"
    );
}

/// A refused key on a run routing admitted nothing for is the host's own credential, not
/// routing's: nothing is reported, not even on the API key the session's earlier run was
/// admitted to.
#[tokio::test]
async fn a_refused_key_on_a_run_routing_admitted_nothing_for_sends_nothing() {
    let (f, binding, session, fake) = started_as("apikey").await;
    f.host.answer(&f.host.only(), "done");
    f.observe(&session).await;
    let o = observed(&fake, 2).await;
    assert_eq!(kinds(&o), ["admission_started", "run_finished"], "{o:?}");
    send(&f, &binding, &session, "second").await;
    fail(&f, &session, refused_401()).await;
    let o = observed(&fake, 2).await;
    assert_eq!(kinds(&o), ["admission_started", "run_finished"], "{o:?}");
}

pub(in crate::runner) fn record_pool_read(case: &str, surface: &str, answer: &Value) {
    let Some(dir) = std::env::var_os("THALAMUS_POOL_RESET_SAMPLES") else {
        return;
    };
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(dir)
        .join(case);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join(format!("{surface}.json")),
        serde_json::to_vec_pretty(answer).unwrap(),
    )
    .unwrap();
}

#[tokio::test]
async fn pool_reset_survives_restart_on_the_refused_run_without_changing_its_wait() {
    for (input, valid) in [
        (json!({"accounts":1}), true),
        (json!({"accounts":2}), true),
        (
            json!({"accounts":3,"resets_at_ms":FAILED_AT + 40_000,"limit_window":"five_hour"}),
            true,
        ),
        (
            json!({"accounts":2,"resets_at_ms":FAILED_AT + 30_000}),
            false,
        ),
        (json!({"accounts":0}), false),
    ] {
        let (mut f, binding, session, fake) = started(false).await;
        let recheck = f.runner.now() + 120_000;
        refuse(
            &f,
            &fake,
            &session,
            json!({"code":"account_pool_reserve_limited",
            "detail":{"reset_at_ms":recheck,"retry_after_s":180,"pool_reset":input}}),
            true,
        )
        .await;
        let id = fail(&f, &session, cut_stream()).await.run_id;
        for restart in [false, true] {
            if restart {
                f.restart();
            }
            let (status, head) = read_end(&f, &binding, &id).await;
            let result = f
                .call(&binding, "run.result", json!({"run_id":id}))
                .await
                .unwrap();
            assert_eq!(head["last_run_state"]["run_id"], id);
            if restart && valid {
                let case = format!("reserve-{}", input["accounts"]);
                record_pool_read(&case, "run.status", &status);
                record_pool_read(&case, "run.result", &result);
                record_pool_read(&case, "session.head", &head);
            }
            for error in [&status["error"], &result["error"], &head["last_run_error"]] {
                assert_eq!(error.get("pool_reset"), valid.then_some(&input), "{error}");
                assert_eq!(error["retry_after_secs"], 120.0);
                assert!(error.get("resets_at_ms").is_none());
            }
        }
    }
}

/// A fresh question that routing refuses, even if the run has a held choice. The host
/// either withholds the request when routing gives it no account or sends anyway.
async fn refuse(
    f: &super::super::stand_in::Fixture,
    fake: &Fake,
    session: &str,
    refusal: Value,
    withheld: bool,
) {
    *fake.answer.lock().unwrap() = Err(refusal);
    let admission = f
        .runner
        .admit_selection(
            session,
            "anthropic",
            "opus",
            None,
            None,
            None,
            None,
            true,
            false,
            false,
            super::SpendAsk::Legacy,
            crate::routing::TIMEOUT,
            None::<std::future::Pending<()>>,
            |_| withheld,
        )
        .await
        .admission;
    assert!(
        matches!(
            admission,
            Admission::Refused(_) | Admission::Unavailable(_) | Admission::Hold { .. }
        ),
        "{admission:?}"
    );
    *fake.answer.lock().unwrap() =
        Ok(json!({"account": {"account_id": "a", "credential_id": "c"}}));
}

/// A connection the provider cut: no account's doing.
fn cut_stream() -> Value {
    json!({"type": "provider.transport", "message": "socket hang up: the stream was cut",
        "status": 503, "retryAfterMs": 2_500})
}

/// How the run's end reads to a caller: `run.status`'s error and the head's
/// `last_run_error`.
async fn read_end(
    f: &super::super::stand_in::Fixture,
    binding: &Binding,
    run: &str,
) -> (Value, Value) {
    let status = f
        .call(binding, "run.status", json!({"run_id": run}))
        .await
        .unwrap();
    let head = f.call(binding, "session.head", json!({})).await.unwrap();
    (status, head)
}

/// A gateway that asks routing for each run's account and withholds a refused request
/// (Antigravity's) ends the run's turn itself, with the error routing's answer builds: the
/// same mapping a run that ended on its host's error is given. A refusal the request went
/// out despite, or no refusal at all, builds nothing.
#[tokio::test]
async fn a_gateway_refusal_builds_the_runs_error_from_routings_answer() {
    let (f, _binding, session, fake) = started(false).await;
    let run = f.runner.active_run_id(&session).unwrap();
    assert!(f.runner.withheld_refusal_error(&session, &run).is_none());
    *fake.answer.lock().unwrap() = Err(json!({"code": "account_pool_exhausted",
        "detail": {"retry_after_s": 120, "limit_window": "seven_day"}}));
    let admission = f
        .runner
        .admit_gateway_request(
            &session,
            "anthropic",
            "opus",
            None,
            None,
            None,
            false,
            std::future::pending::<()>(),
        )
        .await;
    assert!(matches!(admission, Admission::Refused(_)), "{admission:?}");
    let error = f
        .runner
        .withheld_refusal_error(&session, &run)
        .expect("routing's refusal builds the run's error");
    assert_eq!(
        serde_json::to_value(&error).unwrap(),
        json!({"class": "transient",
            "message": "the account's usage limit is reached; continue the work once it resets",
            "provider_code": "account_limit_exhausted", "retry_after_secs": 120.0,
            "routing_code": "account_pool_exhausted", "limit_window": "seven_day"})
    );
    refuse(
        &f,
        &fake,
        &session,
        json!({"code": "account_pool_exhausted"}),
        false,
    )
    .await;
    assert!(f.runner.withheld_refusal_error(&session, &run).is_none());
}

/// A run whose request routing refused an account, and which the host then failed for
/// want of one, ends with routing's answer as its error, never the host's text: the
/// mapped code, routing's code verbatim, routing's wait and the usage limit it named.
/// Routing's `reset_at_ms` is when to ask again, which can be its own recheck, so it is
/// not the run error's `resets_at_ms`. `run.status` and the head say the same, from the
/// same record. Nothing of the host's error is left in it. With `THALAMUS_RECORD_DIR` set
/// (a folder relative to the repository root), both bodies are written there for readers
/// to decode.
#[tokio::test]
async fn a_withheld_refusal_builds_the_runs_error_from_routings_answer() {
    let (f, binding, session, fake) = started(false).await;
    let recheck = f.runner.now() + 119_001;
    refuse(
        &f,
        &fake,
        &session,
        json!({"code": "account_pool_exhausted",
            "detail": {"retry_after_s": 180, "reset_at_ms": recheck,
                "limit_window": "seven_day"}}),
        true,
    )
    .await;
    let ended = fail(
        &f,
        &session,
        json!({"type": "provider.invalid-request", "message": "thalamus gateway: routing refused the session an account (account_pool_exhausted)", "status": 400}),
    )
    .await;
    let error = ended.error.clone().unwrap();
    assert_eq!(
        error,
        json!({"class": "transient",
            "message": "the account's usage limit is reached; continue the work once it resets",
            "provider_code": "account_limit_exhausted", "retry_after_secs": 120.0,
            "routing_code": "account_pool_exhausted", "limit_window": "seven_day",
            "detail":{"causes":[{"code":"plan_used_up","group":"limit","module":"llm-runner",
                "started":"unknown","values":{"provider":{"id":"anthropic"},"window":"seven_day"}}]}})
    );
    let (status, head) = read_end(&f, &binding, &ended.run_id).await;
    assert_eq!(status["error"], error, "{status}");
    assert_eq!(
        head["last_run_error"],
        json!({"class": "transient", "retry_after_secs": 120.0,
            "provider_code": "account_limit_exhausted", "limit_window": "seven_day"}),
        "{head}"
    );
    if let Some(dir) = std::env::var_os("THALAMUS_RECORD_DIR") {
        let (status, head) =
            crate::runner::causes::without_causes_for_test(read_end(&f, &binding, &ended.run_id))
                .await;
        let dir = std::path::Path::new(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../thalamus-harness-module"
        ))
        .join("../..")
        .join(dir);
        std::fs::create_dir_all(&dir).unwrap();
        for (name, body) in [("run-status.json", &status), ("session-head.json", &head)] {
            std::fs::write(dir.join(name), serde_json::to_vec_pretty(body).unwrap()).unwrap();
        }
    }
    // The run held no admission, so routing hears nothing of it.
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert!(
        !fake
            .calls
            .lock()
            .unwrap()
            .iter()
            .any(|(_, method, _)| method == "route.account_observe"),
        "routing heard of a run it admitted nothing for"
    );
}

/// Each routing code a withheld refusal names maps as the contract's table says, a code
/// the table doesn't name to final; an unreachable router to a selection refused with no
/// routing code. A refusal or unreachable router the request went out despite explains
/// nothing that happened next, and the host's error stands.
#[tokio::test]
async fn refusals_and_unreachable_routing_build_errors_only_when_withheld() {
    use std::sync::atomic::Ordering::Relaxed;
    let cases = [
        (
            json!({"code": "account_selection_unavailable", "detail": {"retry_after_s": 30}}),
            json!({"class": "transient", "provider_code": "account_selection_refused",
                "routing_code": "account_selection_unavailable", "retry_after_secs": 30.0}),
        ),
        (
            json!({"code": "account_not_authorized", "detail": {"account": "acct2"}}),
            json!({"class": "permanent", "provider_code": "account_selection_final",
                "routing_code": "account_not_authorized"}),
        ),
        (
            json!({"code": "route_state_unavailable", "detail": {"retry_after_s": 60}}),
            json!({"class": "permanent", "provider_code": "account_selection_final",
                "routing_code": "route_state_unavailable", "retry_after_secs": 60.0}),
        ),
        // A hold names when to ask again, counted from the answer (the runner's clock is
        // 60 s before FAILED_AT when routing answers). Routing's `reset_at_ms` is its own
        // time to ask again, not the provider's reset, so the run error doesn't carry it.
        (
            json!({"code": "account_hold", "detail": {"until_ms": FAILED_AT - 29_500,
                "reset_at_ms": 4_102_444_800_000u64}}),
            json!({"class": "transient", "provider_code": "account_limit_exhausted",
                "routing_code": "account_hold", "retry_after_secs": 31.0}),
        ),
        // Routing naming only its time to ask again: that becomes the wait. The usage
        // limit it names goes on the account limit.
        (
            json!({"code": "account_pool_exhausted", "detail": {"reset_at_ms": FAILED_AT - 45_000,
                "limit_window": "seven_day"}}),
            json!({"class": "transient", "provider_code": "account_limit_exhausted",
                "routing_code": "account_pool_exhausted", "retry_after_secs": 15.0,
                "limit_window": "seven_day"}),
        ),
        // A quota refusal that maps to another code keeps the window out of the run error.
        (
            json!({"code": "pin_unavailable", "detail": {"reason": "quota_exhausted",
                "limit_window": "five_hour", "retry_after_s": 60}}),
            json!({"class": "permanent", "provider_code": "account_selection_final",
                "routing_code": "pin_unavailable", "retry_after_secs": 60.0}),
        ),
        // Unreachable: the fake answers a refusal naming no code as a call nothing answered.
        (
            Value::Null,
            json!({"class": "transient", "provider_code": "account_selection_refused"}),
        ),
    ];
    for (refusal, expected) in cases {
        for withheld in [true, false] {
            let (f, _binding, session, fake) = started(false).await;
            if refusal.is_null() {
                fake.unreachable.store(true, Relaxed);
            }
            f.clock.store(FAILED_AT - 60_000, SeqCst);
            refuse(&f, &fake, &session, refusal.clone(), withheld).await;
            fake.unreachable.store(false, Relaxed);
            let ended = fail(&f, &session, cut_stream()).await;
            let error = ended.error.unwrap();
            if !withheld {
                assert_eq!(
                    error["provider_code"], "provider.transport",
                    "{refusal}: {error}"
                );
                assert_eq!(error["message"], "socket hang up: the stream was cut");
                assert!(error.get("routing_code").is_none(), "{error}");
                continue;
            }
            for (key, value) in expected.as_object().unwrap() {
                assert_eq!(&error[key], value, "{refusal}: {key}: {error}");
            }
            for absent in [
                "status",
                "retry_after_secs",
                "resets_at_ms",
                "routing_code",
                "limit_window",
            ] {
                if expected.get(absent).is_none() {
                    assert!(error.get(absent).is_none(), "{refusal}: {absent}: {error}");
                }
            }
            assert!(
                !error["message"].as_str().unwrap().contains("socket"),
                "{error}"
            );
        }
    }
}

/// An auth plugin's account question as the host plugins relay it, asking to be told of a
/// refusal or not.
fn question(refusals: bool) -> Value {
    let mut question = json!({"op": "account_for", "provider": "anthropic", "model": "opus"});
    if refusals {
        question["refusals"] = json!(true);
    }
    question
}

fn capacity_question(request_id: &str) -> Value {
    let mut ask = question(true);
    ask["request_id"] = json!(request_id);
    ask["waits_for_capacity"] = json!(true);
    ask
}

#[tokio::test]
async fn routing_capacity_pause_is_visible_until_a_new_admission() {
    let (f, binding, session, fake) = started(false).await;
    let sample = crate::routing::tests::capacity_refusal_sample();
    let reset = sample["detail"]["reset_at_ms"].as_u64().unwrap();
    let started_at = reset - 12_000;
    f.clock.store(started_at, SeqCst);
    let run = f.runner.active_run_id(&session).unwrap();
    let mut live = f.runner.subscribe(&binding, &json!({})).await.unwrap();
    *fake.answer.lock().unwrap() = Err(sample);
    let ask = async |id| {
        let body = capacity_question(id);
        f.runner
            .answer_once(&session, "/oc2/routing", id, || async {
                Ok::<_, ()>(f.runner.route_account_reply(&session, &body).await)
            })
            .await
            .unwrap()
    };
    let _ = ask("first-call").await;
    let (paused, head) = read_end(&f, &binding, &run).await;
    let wait =
        json!({"party":"runner","reason":"concurrency_full","since_ms":started_at,"next_ms":reset});
    assert_eq!(paused["state"], "paused", "{paused}");
    assert_eq!(paused["reason"], "concurrency_full", "{paused}");
    assert_eq!(paused["awaits"], wait, "{paused}");
    assert_eq!(head["last_run_state"]["state"], "paused", "{head}");
    assert_eq!(head["last_run_state"]["awaits"], wait, "{head}");
    let events = f.runner.poll(&mut live).unwrap();
    assert!(
        events
            .iter()
            .any(|frame| frame["event"] == json!({"type":"run_status", "awaits":wait})),
        "{events:?}"
    );

    f.clock.store(reset + 1, SeqCst);
    let (overdue, _) = read_end(&f, &binding, &run).await;
    assert_eq!(
        overdue["state"], "paused",
        "a past reset does not itself clear the pause"
    );
    assert!(overdue["awaits"].get("next_ms").is_none(), "{overdue}");
    *fake.answer.lock().unwrap() = chosen("a");
    assert_eq!(ask("second-call").await["choice"]["account_id"], "a");
    let (active, head) = read_end(&f, &binding, &run).await;
    assert_eq!(active["state"], "active", "{active}");
    assert!(active.get("awaits").is_none(), "{active}");
    assert_eq!(head["last_run_state"]["state"], "active", "{head}");
    let events = f.runner.poll(&mut live).unwrap();
    assert!(
        events
            .iter()
            .any(|frame| frame["event"] == json!({"type":"run_status"})),
        "{events:?}"
    );
    let calls = fake.calls.lock().unwrap();
    let asks: Vec<_> = calls
        .iter()
        .filter(|(_, method, _)| method == "route.account_for")
        .collect();
    assert_eq!(asks.len(), 2, "a re-ask must not replay the first refusal");
    assert_ne!(asks[0].2["admission_id"], asks[1].2["admission_id"]);
}

#[tokio::test]
async fn routing_capacity_pause_hides_a_host_retry_until_it_clears() {
    use super::super::host_retry::{tests::wait_frames, RetryScheduled, RetryTime};
    use cortexkit_role_llm_runner::run::RunReason;

    let sample = crate::routing::tests::capacity_refusal_sample();
    let reset = sample["detail"]["reset_at_ms"].as_u64().unwrap();
    let now = reset - 12_000;
    let capacity = json!({"party":"runner", "reason":"concurrency_full",
        "since_ms":now, "next_ms":reset});
    let retry = json!({"party":"runner", "reason":"server_busy",
        "since_ms":now, "next_ms":now + 5_000, "attempt":1});

    for retry_ends_while_hidden in [false, true] {
        let (f, binding, session, fake) = started(false).await;
        f.clock.store(now, SeqCst);
        let run = f.runner.active_run_id(&session).unwrap();
        let mut live = f.runner.subscribe(&binding, &json!({})).await.unwrap();
        *fake.answer.lock().unwrap() = Err(sample.clone());
        let ask = capacity_question("hold");
        f.runner.route_account_reply(&session, &ask).await;
        f.runner.host_retry_scheduled(
            &session,
            RetryScheduled {
                when: RetryTime::After(5_000),
                attempt: 1,
                reason: RunReason::ServerBusy,
                status: Some(503),
            },
        );
        let (status, head) = read_end(&f, &binding, &run).await;
        assert_eq!(status["state"], "paused", "{status}");
        assert_eq!(status["awaits"], capacity);
        assert_eq!(head["last_run_state"]["awaits"], capacity);
        assert_eq!(
            wait_frames(&f, &mut live),
            vec![json!({"type":"run_status", "awaits":capacity})]
        );

        if retry_ends_while_hidden {
            f.runner.host_retry_cleared(&session);
            assert!(wait_frames(&f, &mut live).is_empty());
        }
        *fake.answer.lock().unwrap() = chosen("a");
        f.runner
            .route_account_reply(&session, &capacity_question("resume"))
            .await;
        let (status, head) = read_end(&f, &binding, &run).await;
        assert_eq!(status["state"], "active", "{status}");
        let expected = if retry_ends_while_hidden {
            assert!(status.get("awaits").is_none());
            json!({"type":"run_status"})
        } else {
            assert_eq!(status["awaits"], retry);
            json!({"type":"run_status", "awaits":retry})
        };
        assert_eq!(head["last_run_state"].get("awaits"), status.get("awaits"));
        assert_eq!(wait_frames(&f, &mut live), vec![expected]);
        if !retry_ends_while_hidden {
            f.runner.host_retry_cleared(&session);
            assert_eq!(
                wait_frames(&f, &mut live),
                vec![json!({"type":"run_status"})]
            );
        }
    }
}

#[tokio::test]
async fn routing_capacity_request_failure_keeps_the_wait_error() {
    let (f, binding, session, fake) = started(false).await;
    let sample = crate::routing::tests::capacity_refusal_sample();
    let reset = sample["detail"]["reset_at_ms"].as_u64().unwrap();
    *fake.answer.lock().unwrap() = Err(sample);
    f.runner
        .route_account_reply(&session, &capacity_question("capacity-call"))
        .await;
    let ended = fail(&f, &session, cut_stream()).await;
    let (status, head) = read_end(&f, &binding, &ended.run_id).await;
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(
        status["error"]["provider_code"], "concurrency_full",
        "{status}"
    );
    assert_eq!(status["error"]["resets_at_ms"], reset, "{status}");
    assert!(
        status["error"].get("retry_after_secs").is_none(),
        "{status}"
    );
    let wait = json!({"party":"caller", "since_ms":FAILED_AT, "next_ms":reset});
    assert_eq!(status["awaits"], wait, "{status}");
    assert_eq!(head["last_run_state"]["awaits"], wait, "{head}");
    assert_eq!(
        head["last_run_error"]["provider_code"], "concurrency_full",
        "{head}"
    );
    let result = f
        .call(&binding, "run.result", json!({"run_id":ended.run_id}))
        .await
        .unwrap();
    assert_eq!(result["error"], status["error"]);
    assert_eq!(result["awaits"], wait, "{result}");
}

/// The Claude Code gateway waits in the module. When its run is cancelled during the
/// wait, the request stays refused: a `NoRun` answer would let the gateway send it on an
/// account of its own choosing, past the capacity routing refused.
#[tokio::test]
async fn routing_capacity_gateway_wait_stays_refused_when_its_run_ends() {
    let (f, binding, session, fake) = started(false).await;
    let sample = crate::routing::tests::capacity_refusal_sample();
    let reset = sample["detail"]["reset_at_ms"].as_u64().unwrap();
    f.clock.store(reset - 300, SeqCst);
    *fake.answer.lock().unwrap() = Err(sample);
    let run = f.runner.active_run_id(&session).unwrap();
    let relay = f.runner.store.routing.read().unwrap().clone().unwrap();
    let wait = f.runner.admit_account_until_capacity(
        &session,
        "anthropic",
        "opus",
        None,
        None,
        std::future::pending::<()>(),
    );
    let cancel = async {
        let paused = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while relay.capacity_pause(&session, &run).is_none() {
            assert!(
                tokio::time::Instant::now() < paused,
                "the gateway never paused"
            );
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        let reply = f
            .call(&binding, "run.cancel", json!({"run_id":run}))
            .await
            .unwrap();
        assert_eq!(reply, "ack");
    };
    let (admission, ()) = tokio::join!(wait, cancel);
    assert_eq!(
        admission,
        Admission::Unavailable(crate::routing::CAPACITY_WAIT_ENDED)
    );
}

#[tokio::test]
async fn routing_capacity_explicit_run_stop_does_not_invite_a_retry() {
    for state in ["cancelled", "paused"] {
        let (mut f, binding, session, fake) = started(false).await;
        *fake.answer.lock().unwrap() = Err(crate::routing::tests::capacity_refusal_sample());
        let run = f.runner.active_run_id(&session).unwrap();
        let _ = f
            .runner
            .route_account_reply(&session, &capacity_question("capacity-call"))
            .await;
        if state == "cancelled" {
            let reply = f
                .call(&binding, "run.cancel", json!({"run_id":run}))
                .await
                .unwrap();
            assert_eq!(reply, "ack");
        } else {
            f.runner.shutdown().await.unwrap();
        }
        let (status, head) = read_end(&f, &binding, &run).await;
        assert_eq!(status["state"], state, "{status}");
        assert!(status.get("error").is_none(), "{status}");
        assert!(head.get("last_run_error").is_none(), "{head}");
        if state == "cancelled" {
            assert!(status.get("awaits").is_none(), "{status}");
        } else {
            assert_eq!(status["awaits"]["party"], "runner", "{status}");
            assert_eq!(status["awaits"]["reason"], "restart", "{status}");
            let native = f.host.only();
            f.host.stop_turn(&native);
            f.restart();
            let mut guard = Some(f.runner.lock(&session).await);
            assert!(!f
                .runner
                .try_restart_turn(&session, &mut guard)
                .await
                .unwrap());
            drop(guard);
            f.host.answer(&native, "answer after restart");
            f.observe(&session).await;
            let (after, head) = read_end(&f, &binding, &run).await;
            assert_eq!(after["state"], "completed", "{after}");
            assert!(head.get("last_run_error").is_none(), "{head}");
        }
    }
}

/// An auth plugin that asks with `refusals: true` is told routing's refusal beside the
/// null choice: the contract's code, routing's own code and the times it named. It sends
/// nothing then, so the run it fails for want of an account ends on routing's answer.
/// The same refusal to a plugin that didn't ask reads as null alone; that plugin sends on
/// an account of its own, so whatever ends the run is the host's to say.
#[tokio::test]
async fn a_plugin_asking_for_refusals_is_told_one_and_the_run_ends_on_it() {
    for asks in [true, false] {
        let (f, _binding, session, fake) = started(false).await;
        let recheck = f.runner.now() + 120_000;
        *fake.answer.lock().unwrap() = Err(json!({"code": "account_pool_exhausted",
            "detail": {"retry_after_s": 180, "reset_at_ms": recheck}}));
        let reply = f
            .runner
            .route_account_reply(&session, &question(asks))
            .await;
        let told = json!({"choice": null, "refused": {"code": "account_limit_exhausted",
            "routing_code": "account_pool_exhausted",
            "resets_at_ms": recheck}});
        assert_eq!(
            reply,
            if asks { told } else { json!({"choice": null}) },
            "asks: {asks}"
        );
        let error = fail(&f, &session, cut_stream()).await.error.unwrap();
        if asks {
            assert_eq!(error["provider_code"], "account_limit_exhausted", "{error}");
            assert_eq!(error["routing_code"], "account_pool_exhausted", "{error}");
            assert_eq!(error["retry_after_secs"], 120.0, "{error}");
        } else {
            assert_eq!(error["provider_code"], "provider.transport", "{error}");
            assert!(error.get("routing_code").is_none(), "{error}");
        }
    }
}

/// A plugin that asks for refusals is told none where routing refused nothing it can act
/// on: a router that couldn't be reached, for a plugin that doesn't wait for routing to
/// answer (no `waits_for_selection`), and a hold on the account the run already has, which
/// it is given as its choice with the wait. In the first the plugin may still send on an
/// account of its own, so the run's end stays the host's to say.
#[tokio::test]
async fn a_plugin_asking_for_refusals_is_told_none_where_routing_refused_nothing() {
    use std::sync::atomic::Ordering::Relaxed;
    {
        let (f, _binding, session, fake) = started(false).await;
        fake.unreachable.store(true, Relaxed);
        let reply = f
            .runner
            .route_account_reply(&session, &question(true))
            .await;
        assert_eq!(reply, json!({"choice": null}));
        fake.unreachable.store(false, Relaxed);
        let error = fail(&f, &session, cut_stream()).await.error.unwrap();
        assert_eq!(error["provider_code"], "provider.transport", "{error}");
    }
    // A hold on the account routing admitted earlier for this run.
    let (f, _binding, session, fake) = started(true).await;
    f.clock.store(FAILED_AT - 60_000, SeqCst);
    *fake.answer.lock().unwrap() =
        Err(json!({"code": "account_hold", "detail": {"until_ms": FAILED_AT - 29_500}}));
    let reply = f
        .runner
        .route_account_reply(&session, &continuing(question(true)))
        .await;
    assert_eq!(reply["choice"]["account_id"], "a", "{reply}");
    assert!(
        reply["choice"]["hold"]["retry_after_ms"].is_u64(),
        "{reply}"
    );
    assert!(reply.get("refused").is_none(), "{reply}");
}

/// An account question from a plugin that waits when routing doesn't answer, as
/// `askRoutingUntilCapacity` marks it once its plugin sends `waits_for_selection`.
fn waiting_question() -> Value {
    let mut question = question(true);
    question["waits_for_selection"] = json!(true);
    question
}

/// The wait a run shows while routing leaves its account question unanswered.
fn selection_wait(since_ms: u64, next_ms: u64) -> Value {
    json!({"party": "runner", "reason": "account_selection_unavailable",
        "since_ms": since_ms, "next_ms": next_ms})
}

/// A run that holds no account yet is never sent on the plugin's own login while routing
/// is silent: a plugin that waits is told to ask again, after 1 s, then twice as long each
/// time routing stays silent, up to 30 s, and the run shows that wait while it stays
/// active. Once routing answers, the request goes out on routing's account and the wait
/// clears.
#[tokio::test]
async fn routing_silence_holds_a_first_request_with_a_backoff_until_routing_answers() {
    use std::sync::atomic::Ordering::Relaxed;
    let (f, binding, session, fake) = started(false).await;
    let run = f.runner.active_run_id(&session).unwrap();
    let start = FAILED_AT - 600_000;
    f.clock.store(start, SeqCst);
    fake.unreachable.store(true, Relaxed);
    let mut live = f.runner.subscribe(&binding, &json!({})).await.unwrap();
    let mut now = start;
    for delay in [1_000u64, 2_000, 4_000, 8_000, 16_000, 30_000, 30_000] {
        let reply = f
            .runner
            .route_account_reply(&session, &waiting_question())
            .await;
        assert_eq!(
            reply,
            json!({"choice": null, "refused": {"code": "account_selection_refused",
                "routing_code": "account_selection_unavailable",
                "retry_after_secs": delay as f64 / 1000.0}}),
            "the plugin wasn't told to wait {delay} ms"
        );
        let (status, head) = read_end(&f, &binding, &run).await;
        assert_eq!(status["state"], "active", "{status}");
        assert_eq!(
            status["awaits"],
            selection_wait(start, now + delay),
            "{status}"
        );
        assert_eq!(
            head["last_run_state"]["awaits"],
            selection_wait(start, now + delay),
            "{head}"
        );
        let result = f
            .call(&binding, "run.result", json!({"run_id":run}))
            .await
            .unwrap();
        assert_eq!(result["state"], "active", "{result}");
        assert!(result.get("awaits").is_none(), "{result}");
        now += delay;
        f.clock.store(now, SeqCst);
    }
    let events = f.runner.poll(&mut live).unwrap();
    assert!(
        events.iter().any(|frame| frame["event"]
            == json!({"type": "run_status", "awaits": selection_wait(start, start + 1_000)})),
        "{events:?}"
    );

    fake.unreachable.store(false, Relaxed);
    *fake.answer.lock().unwrap() = chosen("a");
    let reply = f
        .runner
        .route_account_reply(&session, &waiting_question())
        .await;
    assert_eq!(reply["choice"]["account_id"], "a", "{reply}");
    assert!(reply.get("refused").is_none(), "{reply}");
    let (status, head) = read_end(&f, &binding, &run).await;
    assert_eq!(status["state"], "active", "{status}");
    assert!(status.get("awaits").is_none(), "{status}");
    assert!(head["last_run_state"].get("awaits").is_none(), "{head}");
    assert!(
        f.runner
            .poll(&mut live)
            .unwrap()
            .iter()
            .any(|frame| frame["event"] == json!({"type": "run_status"})),
        "the wait's end wasn't published"
    );
}

/// A run whose host gave up while routing was silent ends on that wait: a selection
/// refused for want of an answer, never the host's own words.
#[tokio::test]
async fn a_run_ending_while_routing_is_silent_ends_on_the_account_wait() {
    use std::sync::atomic::Ordering::Relaxed;
    let (f, _binding, session, fake) = started(false).await;
    fake.unreachable.store(true, Relaxed);
    f.runner
        .route_account_reply(&session, &waiting_question())
        .await;
    fake.unreachable.store(false, Relaxed);
    let error = fail(&f, &session, cut_stream()).await.error.unwrap();
    assert_eq!(error["class"], "transient", "{error}");
    assert_eq!(
        error["provider_code"], "account_selection_refused",
        "{error}"
    );
    assert_eq!(
        error["routing_code"], "account_selection_unavailable",
        "{error}"
    );
}

/// With per-run reuse off, a run that holds an account keeps using it while routing is
/// silent: the plugin gets no account and goes on with its current login, no wait shows,
/// and the Claude Code gateway answers at once rather than holding the request.
#[tokio::test]
async fn a_run_holding_an_account_keeps_it_while_routing_is_silent() {
    use std::sync::atomic::Ordering::Relaxed;
    let (f, binding, session, fake) = started_with_account_reuse(true, Some(false)).await;
    let run = f.runner.active_run_id(&session).unwrap();
    fake.unreachable.store(true, Relaxed);
    let reply = f
        .runner
        .route_account_reply(&session, &waiting_question())
        .await;
    assert_eq!(reply, json!({"choice": null}));
    let (status, _) = read_end(&f, &binding, &run).await;
    assert!(status.get("awaits").is_none(), "{status}");
    let admission = tokio::time::timeout(
        Duration::from_secs(5),
        f.runner.admit_account_until_capacity(
            &session,
            "anthropic",
            "opus",
            None,
            None,
            std::future::pending::<()>(),
        ),
    )
    .await
    .expect("the gateway held the request of a run that holds an account");
    assert_eq!(admission, Admission::Unavailable("unreachable"));
}

/// Routing's answered `account_selection_disabled` still leaves the account to the host,
/// on every host: a plugin that waits gets no account and no refusal, and the gateway uses
/// the module's own subscription.
#[tokio::test]
async fn account_selection_disabled_still_leaves_the_account_to_the_host() {
    let (f, binding, session, fake) = started(false).await;
    let run = f.runner.active_run_id(&session).unwrap();
    *fake.answer.lock().unwrap() = Err(json!({"code": "account_selection_disabled"}));
    let reply = f
        .runner
        .route_account_reply(&session, &waiting_question())
        .await;
    assert_eq!(reply, json!({"choice": null}));
    let (status, _) = read_end(&f, &binding, &run).await;
    assert!(status.get("awaits").is_none(), "{status}");
    let admission = f
        .runner
        .admit_account_until_capacity(
            &session,
            "anthropic",
            "opus",
            None,
            None,
            std::future::pending::<()>(),
        )
        .await;
    assert_eq!(admission, Admission::NoRouter);
}

/// The Claude Code gateway holds a request of a run with no account yet while routing is
/// silent, showing the wait on the active run, and sends it on routing's account once
/// routing answers.
#[tokio::test]
async fn the_gateway_holds_a_first_request_routing_leaves_unanswered_until_it_answers() {
    use std::sync::atomic::Ordering::Relaxed;
    let (f, binding, session, fake) = started(false).await;
    let run = f.runner.active_run_id(&session).unwrap();
    let start = FAILED_AT - 600_000;
    f.clock.store(start, SeqCst);
    fake.unreachable.store(true, Relaxed);
    let relay = f.runner.store.routing.read().unwrap().clone().unwrap();
    let wait = f.runner.admit_account_until_capacity(
        &session,
        "anthropic",
        "opus",
        None,
        None,
        std::future::pending::<()>(),
    );
    let answer = async {
        let waiting = tokio::time::Instant::now() + Duration::from_secs(5);
        while relay.selection_wait(&session, &run).is_none() {
            assert!(
                tokio::time::Instant::now() < waiting,
                "the gateway never waited"
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let (status, head) = read_end(&f, &binding, &run).await;
        assert_eq!(status["state"], "active", "{status}");
        assert_eq!(
            status["awaits"],
            selection_wait(start, start + 1_000),
            "{status}"
        );
        assert_eq!(head["last_run_state"]["awaits"], status["awaits"], "{head}");
        *fake.answer.lock().unwrap() = chosen("a");
        fake.unreachable.store(false, Relaxed);
    };
    let (admission, ()) = tokio::time::timeout(Duration::from_secs(20), async {
        tokio::join!(wait, answer)
    })
    .await
    .expect("the gateway didn't ask again once routing could answer");
    assert!(
        matches!(&admission, Admission::Chosen(choice) if choice.account_id == "a"),
        "{admission:?}"
    );
    let (status, _) = read_end(&f, &binding, &run).await;
    assert!(status.get("awaits").is_none(), "{status}");
}

/// The ending a run carries when routing's only usable account needs a new sign-in:
/// `provider_code: auth_required`, whose expected party is the person, to sign in.
fn assert_ends_for_sign_in(error: &Value) {
    use cortexkit_role_llm_runner::{
        awaits::{AwaitAction, AwaitParty},
        errors::{ending_awaits, expected_party},
        run::RunError,
    };
    assert_eq!(error["provider_code"], "auth_required", "{error}");
    assert_eq!(error["class"], "auth_required", "{error}");
    assert_eq!(error["routing_code"], "auth_required", "{error}");
    let parsed: RunError = serde_json::from_value(error.clone()).unwrap();
    assert_eq!(expected_party(&parsed), AwaitParty::Person, "{error}");
    let ending = ending_awaits(&parsed, FAILED_AT);
    assert_eq!(
        ending.person.map(|person| person.action),
        Some(AwaitAction::SignIn),
        "{error}"
    );
}

/// `auth_required` on a host that can't hold the request while a person signs in: the
/// plugin is told the final refusal, so it neither sends on a login of its own nor signs
/// in itself, and the gateway refuses the request; either way the run ends with
/// `provider_code: auth_required`, on `run.status` and the head alike.
#[tokio::test]
async fn auth_required_ends_the_run_asking_the_person_to_sign_in() {
    let refusal = json!({"code": "auth_required"});
    // An OpenCode 2 or Pi auth plugin that asks for refusals.
    let (f, binding, session, fake) = started(false).await;
    *fake.answer.lock().unwrap() = Err(refusal.clone());
    let reply = f
        .runner
        .route_account_reply(&session, &question(true))
        .await;
    assert_eq!(
        reply,
        json!({"choice": null, "refused": {"code": "account_selection_final",
            "routing_code": "auth_required"}})
    );
    let ended = fail(
        &f,
        &session,
        json!({"type": "provider.unknown", "message": "Shared routing refused an account for this request.", "status": 403}),
    )
    .await;
    assert_ends_for_sign_in(ended.error.as_ref().unwrap());
    let (status, head) = read_end(&f, &binding, &ended.run_id).await;
    assert_eq!(&status["error"], ended.error.as_ref().unwrap(), "{status}");
    assert_eq!(
        head["last_run_error"]["provider_code"], "auth_required",
        "{head}"
    );

    // The Claude Code gateway.
    let (f, _binding, session, fake) = started(false).await;
    *fake.answer.lock().unwrap() = Err(refusal);
    let admission = f
        .runner
        .admit_account_until_capacity(
            &session,
            "anthropic",
            "opus",
            None,
            None,
            std::future::pending::<()>(),
        )
        .await;
    assert_eq!(admission, Admission::Refused("auth_required".into()));
    let ended = fail(
        &f,
        &session,
        json!({"type": "provider.invalid-request", "message": "thalamus gateway: routing refused the session an account (auth_required)", "status": 400}),
    )
    .await;
    assert_ends_for_sign_in(ended.error.as_ref().unwrap());
}

/// A usage limit routing heard of from the auth plugin's `exhausted` report, for the run's
/// held admission, builds the run's error with the report's reset time; routing still
/// hears the run's end read from the host's 429: after the start, the limit once, then
/// the release, and no backoff the rebuilt error (a transient class with no 429) would
/// otherwise have asked for.
#[tokio::test]
async fn a_reported_limit_builds_the_error_without_adding_backoff() {
    let (f, binding, fake, ended) = end_after_limit_report(Some(429)).await;
    let error = ended.error.clone().unwrap();
    assert_eq!(
        error,
        json!({"class": "transient",
            "message": "the account's usage limit is reached; continue the work once it resets",
            "provider_code": "account_limit_exhausted", "resets_at_ms": FAILED_AT + 30_000,
            "limit_window": "five_hour",
            "detail":{"causes":[{"code":"plan_used_up","group":"limit","module":"llm-runner",
                "started":"yes","values":{"provider":{"id":"anthropic"},"until":FAILED_AT + 30_000,"window":"five_hour"}}]}})
    );
    let (_, head) = read_end(&f, &binding, &ended.run_id).await;
    assert_eq!(
        head["last_run_error"]["provider_code"], "account_limit_exhausted",
        "{head}"
    );
    assert_eq!(
        head["last_run_error"]["limit_window"], "five_hour",
        "{head}"
    );
    let o = observed(&fake, 3).await;
    assert_eq!(
        kinds(&o),
        [
            "admission_started",
            "account_limit_exhausted",
            "run_finished"
        ],
        "{o:?}"
    );
}

#[tokio::test]
async fn a_limit_report_retains_the_provider_response_as_start_proof_only() {
    let (_, _, _, with_response) = end_after_limit_report(Some(429)).await;
    let (_, _, _, without_response) = end_after_limit_report(None).await;
    let with_response = with_response.error.unwrap();
    let mut without_response = without_response.error.unwrap();
    assert!(with_response.get("status").is_none());
    assert_eq!(
        without_response["detail"]["causes"][0]["started"],
        "unknown"
    );
    without_response["detail"]["causes"][0]["started"] = json!("yes");
    assert_eq!(with_response, without_response);
}

async fn end_after_limit_report(
    status: Option<u16>,
) -> (
    crate::runner::stand_in::Fixture,
    Binding,
    Arc<Fake>,
    RunRecord,
) {
    let (f, binding, session, fake) = started_as("apikey").await;
    f.runner
        .route_account(
            &session,
            &json!({"op": "report", "sequence": 1, "report": {"account_id": "a",
                "credential_id": "c", "outcome": "exhausted", "window": "5h",
                "resets_at": FAILED_AT + 30_000}}),
        )
        .await;
    let mut failure =
        json!({"type":"provider.rate-limit","message":"slow down","retryAfterMs":30_000});
    if let Some(status) = status {
        failure["status"] = json!(status);
    }
    let ended = fail(&f, &session, failure).await;
    (f, binding, fake, ended)
}

/// The router must accept the decision before the prompt reaches the host, even
/// when a later observation starts the run.
#[tokio::test]
async fn an_ordered_start_checks_its_decision_before_delivery() {
    let f = super::super::tests::fixture();
    let binding = super::super::tests::owner();
    let reference = binding.session_ref().unwrap();
    let fake = Fake::new();
    *fake.answer.lock().unwrap() = Err(json!({"code":"unknown_decision"}));
    f.runner.set_routing(Relay::new(fake.clone()));
    let calls = || {
        fake.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, op, _)| op == "route.account_for")
            .count()
    };
    let common = json!({"prompt":"refuse this decision", "send_id":"control",
        "route_decision_id":"expired", "model":{"provider":"anthropic","model":"opus"}});
    let control = f
        .call(&binding, "session.send", common.clone())
        .await
        .unwrap();
    assert_eq!(control["state"], "not_delivered", "control: {control}");
    assert_eq!(control["reason"], "routing_refused", "control: {control}");
    assert_eq!(calls(), 1);
    let mut ordered = common;
    ordered["send_id"] = json!("ordered");
    ordered["delivery"] = json!(["idle_start"]);
    f.call(&binding, "session.send", ordered).await.unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let rows = f
        .host
        .sessions
        .lock()
        .unwrap()
        .values()
        .flat_map(|s| &s.rows)
        .filter(|row| row["type"] == "user" && row["text"] == "refuse this decision")
        .count();
    assert_eq!(
        (calls(), rows),
        (2, 0),
        "(preflight calls, prompts reaching the host)"
    );
}

/// A routing decision pins the run's account even with per-run reuse off. Reusing it
/// for a later model request makes no new admission and must not restart the reservation.
#[tokio::test]
async fn a_decision_runs_reused_admission_sends_no_second_start() {
    let f = super::super::tests::fixture();
    let binding = super::super::tests::owner();
    let session = binding.session_ref().unwrap();
    let fake = Fake::new();
    let relay = Relay::new(fake.clone());
    f.runner.set_routing(relay.clone());
    f.runner.set_account_reuse(false);
    f.call(
        &binding,
        "session.send",
        json!({"prompt":"hello", "send_id":"decided",
        "route_decision_id":"d1", "model":{"provider":"anthropic","model":"opus"}}),
    )
    .await
    .unwrap();
    f.observe(&session).await;
    crate::routing::tests::flush_starts(&relay);
    assert_eq!(relay.snapshot()["account_for"]["chosen"], 1);
    assert_eq!(relay.snapshot()["observations"]["total"], 1);
    let first = fake.observations(1).await;
    assert_eq!(first.len(), 1);
    assert_eq!(first[0]["kind"], "admission_started");
    assert!(first[0]["run_id"].is_string());
    admit(&f, &session).await;
    crate::routing::tests::flush_starts(&relay);
    assert_eq!(relay.snapshot()["account_for"]["chosen"], 1);
    assert_eq!(relay.snapshot()["observations"]["total"], 1);
    // Draining also flushes starts, so no scheduled work can hide a second one.
    relay
        .drain(tokio::time::Instant::now() + std::time::Duration::from_secs(3))
        .await;
    assert_eq!(fake.observations(1).await, first);
}

/// The module's own gateway classified the 429 (`Runner::rate_limited`), naming no reset:
/// the run's error is the limit with the 429's status and no time.
#[tokio::test]
async fn a_gateway_limit_without_a_reset_builds_the_error_without_one() {
    let (f, _binding, session, fake) = started(true).await;
    f.runner.rate_limited(
        &session,
        1,
        &crate::routing::RateLimited {
            account: crate::routing::Choice {
                account_id: "a".into(),
                credential_id: "c".into(),
                paid_credits: false,
                method: None,
                provider: None,
            },
            limit_window: None,
            pool: None,
            resets_at: None,
            headers: Default::default(),
        },
    );
    let ended = fail(
        &f,
        &session,
        json!({"type": "provider.rate-limit", "message": "slow down", "status": 429}),
    )
    .await;
    let error = ended.error.unwrap();
    assert_eq!(error["provider_code"], "account_limit_exhausted", "{error}");
    assert_eq!(error["status"], 429, "{error}");
    assert!(error.get("resets_at_ms").is_none(), "{error}");
    assert!(error.get("retry_after_secs").is_none(), "{error}");
    let o = observed(&fake, 3).await;
    assert_eq!(
        kinds(&o),
        [
            "admission_started",
            "account_limit_exhausted",
            "run_finished"
        ],
        "{o:?}"
    );
}

/// A run admitted an account, then refused one (withheld), that ends on a transient
/// failure is rebuilt as the refusal; routing still backs the admitted account off for
/// the host's own wait (2.5 s), not routing's 5 s default that the rebuilt error, which
/// names no wait, would give.
#[tokio::test]
async fn routing_hears_the_hosts_error_when_the_runs_error_is_rebuilt() {
    let (f, _binding, session, fake) = started(true).await;
    refuse(
        &f,
        &fake,
        &session,
        json!({"code": "account_selection_unavailable"}),
        true,
    )
    .await;
    let ended = fail(&f, &session, cut_stream()).await;
    assert_eq!(
        ended.error.as_ref().unwrap()["provider_code"],
        "account_selection_refused"
    );
    let o = observed(&fake, 3).await;
    assert_eq!(
        kinds(&o),
        ["admission_started", "transient_backoff", "run_finished"],
        "{o:?}"
    );
    assert_eq!(o[1]["retry_at_ms"], FAILED_AT + 2_500);
}

#[tokio::test]
async fn routing_replacement_log_omits_the_host_error_message() {
    let (f, _binding, session, fake) = started(true).await;
    refuse(
        &f,
        &fake,
        &session,
        json!({"code": "account_selection_unavailable"}),
        true,
    )
    .await;
    let log = crate::native_tools::test_log::Log::default();
    let _capture = log.enter();
    let mut error = cut_stream();
    error["message"] = json!("HOST_MESSAGE_MUST_NOT_BE_LOGGED");
    fail(&f, &session, error).await;

    let events = log.events("the run ended for want of an account; its error says so by routing's answer in place of the host's");
    assert_eq!(events.len(), 1);
    let logged = &events[0];
    assert!(!logged
        .to_string()
        .contains("HOST_MESSAGE_MUST_NOT_BE_LOGGED"));
    assert!(logged.get("host_error").is_none());
    assert_eq!(logged["host_error_code"], "provider.transport");
    assert_eq!(logged["host_error_class"], "transient");
}

/// Anything showing the run went on after the account event leaves the host's error as
/// it was: a later account routing chose, a `served` report (here one matching no
/// admission, as when a plugin sent on an account of its own), or a model step of the
/// run that ended after it and was stored (with no admission at all).
#[tokio::test]
async fn an_account_event_the_run_went_on_after_leaves_the_error_alone() {
    for later in ["chosen", "served", "stored", "limit then stored"] {
        let (f, _binding, session, fake) = started(false).await;
        if later == "limit then stored" {
            admit(&f, &session).await;
            limit(&f, &session);
        } else {
            refuse(
                &f,
                &fake,
                &session,
                json!({"code": "account_pool_exhausted"}),
                true,
            )
            .await;
        }
        match later {
            "chosen" => admit(&f, &session).await,
            "served" => {
                f.runner
                    .route_account(
                        &session,
                        &json!({"op": "report", "sequence": 9, "report": {"account_id": "own",
                            "outcome": "served"}}),
                    )
                    .await;
            }
            _ => {
                step_ended(&f, &session, crate::now().0 + 60_000).await;
            }
        }
        let ended = fail(&f, &session, cut_stream()).await;
        let error = ended.error.unwrap();
        assert_eq!(
            error["provider_code"], "provider.transport",
            "{later}: {error}"
        );
        assert!(error.get("routing_code").is_none(), "{later}: {error}");
    }
}

/// The provider refuses the run's account for its usage limit.
fn limit(f: &super::super::stand_in::Fixture, session: &str) {
    f.runner.rate_limited(
        session,
        1,
        &crate::routing::RateLimited {
            account: crate::routing::Choice {
                account_id: "a".into(),
                credential_id: "c".into(),
                paid_credits: false,
                method: None,
                provider: None,
            },
            limit_window: None,
            pool: None,
            resets_at: Some((FAILED_AT, crate::routing::ResetSource::Header)),
            headers: Default::default(),
        },
    );
}

/// The runner stores a finished step of the run, which ended at `completed` by its host's clock.
async fn step_ended(f: &super::super::stand_in::Fixture, session: &str, completed: u64) {
    f.host.push(json!({"id": "m_step", "type": "assistant",
        "time": {"created": completed - 1, "completed": completed}, "finish": "tool-calls",
        "content": [{"type": "text", "text": "looking"}]}));
    f.observe(session).await;
}

/// A host sends its next request, and hears of the account's limit, while the runner still
/// stores the step before it. That step doesn't show that the run went on.
#[tokio::test]
async fn a_step_that_ended_before_the_limit_and_is_stored_after_it_leaves_the_limit() {
    let (f, _binding, session, _fake) = started(false).await;
    admit(&f, &session).await;
    let ended = crate::now().0;
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    limit(&f, &session);
    step_ended(&f, &session, ended).await;
    let error = fail(&f, &session, cut_stream()).await.error.unwrap();
    assert_eq!(error["provider_code"], "account_limit_exhausted", "{error}");
}

/// A run that completes after a refusal leaves no trace: no error, and nothing the relay
/// keeps for it once it is released.
#[tokio::test]
async fn a_run_completing_after_a_refusal_leaves_no_trace() {
    let (f, binding, session, fake) = started(false).await;
    refuse(
        &f,
        &fake,
        &session,
        json!({"code": "account_pool_exhausted"}),
        true,
    )
    .await;
    let run = f
        .runner
        .store
        .snapshot(&session, |tx| tx.live_runs::<RunRecord>())
        .unwrap()
        .pop()
        .unwrap()
        .run_id;
    f.host.answer(&f.host.only(), "done");
    f.observe(&session).await;
    let (status, head) = read_end(&f, &binding, &run).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert!(status.get("error").is_none(), "{status}");
    assert!(head.get("last_run_error").is_none(), "{head}");
    let relay = f.runner.store.routing.read().unwrap().clone().unwrap();
    assert_eq!(relay.account_wait(&session, &run), None);
}

/// Routing is asked about a run's model under the provider the run was started on, not
/// under the name the auth plugin's host registers that model with. A plugin that asks
/// about some other model keeps its own provider name: the run says nothing about it.
#[tokio::test]
async fn routing_is_asked_under_the_runs_provider_not_the_plugins_name_for_it() {
    // The run is started on `anthropic`/`opus` ([`send`]).
    let (f, _binding, session, fake) = started(false).await;
    for (model, sent_as) in [("opus", "anthropic"), ("another", "plugins-name")] {
        f.runner
            .route_account_reply(
                &session,
                &json!({"op": "account_for", "provider": "plugins-name", "model": model}),
            )
            .await;
        let calls = fake.calls.lock().unwrap();
        let (_, _, asked) = calls
            .iter()
            .rev()
            .find(|(_, method, _)| method == "route.account_for")
            .expect("routing was asked");
        assert_eq!(asked["model"], model, "{asked}");
        assert_eq!(asked["provider"], sent_as, "{asked}");
    }
}

/// Routing refuses a provider id it doesn't know as `invalid_request` naming `provider`.
/// It judged no account then, so a plugin that asks for refusals is told none and sends
/// on its own account, and the run ends as its host says. Any other `invalid_request` is
/// a refusal like the rest: told to the plugin as final, and what the run ends on.
#[tokio::test]
async fn an_unknown_provider_id_is_no_refusal_to_tell_a_plugin() {
    for (field, told) in [("provider", false), ("model", true)] {
        let (f, _binding, session, fake) = started(false).await;
        *fake.answer.lock().unwrap() = Err(json!({"code": "invalid_request",
            "message": "unknown provider id", "detail": {"field": field}}));
        let reply = f
            .runner
            .route_account_reply(&session, &question(true))
            .await;
        if told {
            assert_eq!(
                reply,
                json!({"choice": null, "refused": {"code": "account_selection_final",
                    "routing_code": "invalid_request"}}),
                "field: {field}"
            );
        } else {
            assert_eq!(reply, json!({"choice": null}), "field: {field}");
        }
        let error = fail(&f, &session, cut_stream()).await.error.unwrap();
        if told {
            assert_eq!(error["provider_code"], "account_selection_final", "{error}");
        } else {
            assert_eq!(error["provider_code"], "provider.transport", "{error}");
            assert!(error.get("routing_code").is_none(), "{error}");
        }
    }
}

/// A stand-in routing that answers each `route.account_for` from a script, in order, and
/// keeps the parameters it was asked with.
#[derive(Default)]
struct Scripted {
    asked: std::sync::Mutex<Vec<Value>>,
    answers: std::sync::Mutex<std::collections::VecDeque<Result<Value, Value>>>,
    capabilities: std::sync::Mutex<Option<std::collections::BTreeSet<String>>>,
    wait_for_capabilities: std::sync::atomic::AtomicBool,
    hang_account: std::sync::atomic::AtomicBool,
}

#[async_trait::async_trait]
impl crate::routing::Provider for Scripted {
    async fn call_scoped(
        &self,
        _scope: &crate::management::SessionScope,
        module: &str,
        method: &str,
        params: Value,
    ) -> Result<Value, crate::routing::CallFailure> {
        self.call(module, method, params).await
    }

    fn capabilities(&self, _: &str) -> Option<std::collections::BTreeSet<String>> {
        self.capabilities.lock().unwrap().clone()
    }
    async fn wait_capabilities(&self, _: &str) -> Option<std::collections::BTreeSet<String>> {
        if self.wait_for_capabilities.load(SeqCst) {
            tokio::time::sleep(Duration::from_millis(100)).await;
            Some(["account_warm_credential".into()].into())
        } else {
            self.capabilities.lock().unwrap().clone()
        }
    }
    async fn call(
        &self,
        _: &str,
        method: &str,
        params: Value,
    ) -> Result<Value, crate::routing::CallFailure> {
        if method != "route.account_for" {
            return Ok(json!({}));
        }
        self.asked.lock().unwrap().push(params.clone());
        if self.hang_account.load(SeqCst) {
            return std::future::pending().await;
        }
        self.answers
            .lock()
            .unwrap()
            .pop_front()
            .expect("the script has an answer")
            .map(|answer| crate::routing::tests::account_answer_with_echoes(answer, &params))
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

fn continuing(mut request: Value) -> Value {
    request["mode"] = json!("continue");
    request
}

fn chosen(account: &str) -> Result<Value, Value> {
    Ok(
        json!({"account": {"account_id": account, "credential_id": "c"},
        "admission": {"state": "committed"}}),
    )
}

fn candidate_view(account: &str, credential: &str) -> Value {
    json!({"view_digest": "digest", "accounts": [{"account_id": account, "credential_id": credential}]})
}

#[tokio::test]
async fn no_card_waits_for_a_declaration_and_does_not_freeze_an_unanswered_look() {
    let (f, session, router) = scripted(vec![chosen("a")]).await;
    let id = f.runner.active_run_id(&session).unwrap();
    f.runner
        .store
        .write(&session, |tx| {
            let mut run = tx.run_state::<RunRecord>(&id)?.unwrap();
            run.refuses_limit = true;
            tx.put_run_state(&id, &run)
        })
        .unwrap();
    let mut request = account_for("first-unknown");
    request["step"] = json!("main");
    request["refusals"] = json!(true);
    request["waits_for_selection"] = json!(true);
    let held = f.runner.route_account_reply(&session, &request).await;
    assert!(router.asked.lock().unwrap().is_empty(), "{held}");
    assert_eq!(
        held["refused"]["routing_code"], "account_selection_unavailable",
        "{held}"
    );
    *router.capabilities.lock().unwrap() = Some(["account_for_card".into()].into());
    let sent = f.runner.route_account_reply(&session, &request).await;
    assert_eq!(sent["choice"]["account_id"], "a", "{sent}");
    let asks = router.asked.lock().unwrap();
    assert_eq!(asks.len(), 1);
    assert_eq!(asks[0]["card"], "never");
}

#[tokio::test]
async fn pi_model_account_selection_uses_the_fleet_name_even_with_a_native_run_on_disk() {
    let (f, _, session, routing) = started(false).await;
    let id = f.runner.active_run_id(&session).unwrap();
    f.runner
        .store
        .write(&session, |tx| {
            let mut record = tx.session::<SessionRecord>()?.unwrap();
            record.harness = super::host::PI.into();
            tx.put_session(&record, f.runner.now())?;
            let mut run = tx.run_state::<RunRecord>(&id)?.unwrap();
            run.model = Some(thalamus_harness::ledger::RunModel {
                provider: "openai-codex".into(),
                model: "chatgpt-fixture".into(),
                variant: None,
            });
            tx.put_run_state(&id, &run)
        })
        .unwrap();
    let reply = f.runner.route_account_reply(&session, &json!({
        "op": "account_for", "request_id": "pi-step", "provider": "openai-codex", "model": "chatgpt-fixture"
    })).await;
    assert_eq!(reply["choice"]["account_id"], "a", "{reply}");
    let asks = routing.account_requests();
    assert_eq!(asks.len(), 1);
    assert_eq!(asks[0]["provider"], "openai");
    assert_eq!(asks[0]["model"], "chatgpt-fixture");
}

#[tokio::test]
async fn google_platform_account_selection_and_bound_models_use_the_fleet_name_on_opencode() {
    let (f, _, session, routing) = started(false).await;
    let id = f.runner.active_run_id(&session).unwrap();
    f.runner
        .store
        .write(&session, |tx| {
            let mut record = tx.session::<SessionRecord>()?.unwrap();
            record.harness = super::host::OPENCODE2.into();
            tx.put_session(&record, f.runner.now())?;
            let mut run = tx.run_state::<RunRecord>(&id)?.unwrap();
            run.model = None;
            tx.put_run_state(&id, &run)
        })
        .unwrap();
    f.runner
        .record_bound_model(
            &session,
            &id,
            &thalamus_harness::ledger::RunModel {
                provider: "google-platform".into(),
                model: "gemini-fixture".into(),
                variant: None,
            },
        )
        .unwrap();
    let bound = f
        .runner
        .store
        .snapshot(&session, |tx| tx.run_state::<RunRecord>(&id))
        .unwrap()
        .unwrap()
        .model
        .unwrap();
    assert_eq!(bound.provider, "google");
    let reply = f.runner.route_account_reply(&session, &json!({
        "op": "account_for", "request_id": "opencode-step", "provider": "google-platform", "model": "other-gemini"
    })).await;
    assert_eq!(reply["choice"]["account_id"], "a", "{reply}");
    let asks = routing.account_requests();
    assert_eq!(asks.len(), 1);
    assert_eq!(asks[0]["provider"], "google");
    assert_eq!(asks[0]["model"], "other-gemini");
}

#[tokio::test]
async fn run_account_questions_reach_routing_when_reuse_is_disabled() {
    let (f, _, session, fake) = started_with_account_reuse(false, Some(false)).await;
    let mut body = account_for("first-step");
    body["candidates"] = json!({"view_digest": "digest", "accounts": [
        {"account_id": "a", "credential_id": "c"},
        {"account_id": "b", "credential_id": "c2"}
    ]});
    let first = f.runner.route_account_reply(&session, &body).await;
    assert_eq!(first["choice"]["credential_id"], "c");
    *fake.answer.lock().unwrap() = Ok(json!({"account":{"account_id":"b", "credential_id":"c2"}}));
    body["request_id"] = json!("second-step");
    let next = f.runner.route_account_reply(&session, &body).await;
    assert_eq!(next["choice"]["credential_id"], "c2");
    let asked = fake.account_requests();
    assert_eq!(asked.len(), 2);
    assert_eq!(next["ask"], asked[1]["admission_id"]);
    assert_ne!(next["ask"], first["ask"]);
}

#[tokio::test]
async fn default_account_reuse_keeps_a_heads_candidate_and_reports_under_its_admission() {
    let f = super::super::tests::fixture();
    let mut binding = super::super::tests::owner();
    binding.stamp.as_mut().unwrap().kind = subc_protocol::scope::ScopeKind::Head;
    let session = binding.session_ref().unwrap();
    let fake = Fake::new();
    f.runner.set_routing(Relay::new(fake.clone()));
    send(&f, &binding, &session, "first").await;
    assert!(f.runner.session(&session).unwrap().unwrap().head_scope);

    let mut body = account_for("first-step");
    body["candidates"] = candidate_view("a", "c");
    let first = f.runner.route_account_reply(&session, &body).await;
    assert_eq!(first["choice"]["credential_id"], "c");
    assert_eq!(first["ask"], fake.account_requests()[0]["admission_id"]);
    body["request_id"] = json!("second-step");
    let reused = f.runner.route_account_reply(&session, &body).await;
    assert_eq!(reused, first, "reuse must keep the original admission id");
    assert_eq!(fake.account_requests().len(), 1);

    f.runner
        .route_account_reply(
            &session,
            &json!({"op":"report", "sequence":1,
        "report":{"outcome":"served", "account_id":"a", "credential_id":"c"}}),
        )
        .await;
    let observations = fake.observations(2).await;
    assert_eq!(kinds(&observations), ["admission_started", "attempt"]);
    assert_eq!(observations[1]["admission_id"], first["ask"]);
}

#[tokio::test]
async fn run_account_reuse_needs_the_same_run_provider_and_model() {
    let (f, binding, session, fake) = started(false).await;
    let first = f
        .runner
        .route_account_reply(&session, &account_for("first"))
        .await;
    let mut body = account_for("other-provider");
    body["provider"] = json!("anthropic-alias");
    let other_provider = f.runner.route_account_reply(&session, &body).await;
    assert_ne!(other_provider["ask"], first["ask"]);
    body = account_for("other-model");
    body["model"] = json!("sonnet");
    let other_model = f.runner.route_account_reply(&session, &body).await;
    assert_ne!(other_model["ask"], first["ask"]);
    assert_eq!(fake.account_requests().len(), 3);
    assert_eq!(
        f.runner
            .route_account_reply(&session, &account_for("same-route"))
            .await,
        first
    );
    assert_eq!(fake.account_requests().len(), 3);

    fail(
        &f,
        &session,
        json!({"type":"provider.transport", "message":"connection reset",
            "status":503, "retryAfterMs":2500}),
    )
    .await;
    let observations = fake.observations(7).await;
    let backoff = observations
        .iter()
        .find(|observation| observation["kind"] == "transient_backoff")
        .unwrap();
    assert_eq!(backoff["admission_id"], first["ask"]);
    send(&f, &binding, &session, "second").await;
    let next_run = f
        .runner
        .route_account_reply(&session, &account_for("new-run"))
        .await;
    assert_ne!(next_run["ask"], first["ask"]);
    assert_eq!(fake.account_requests().len(), 4);
}

#[tokio::test]
async fn run_account_reuse_asks_again_if_candidates_drop_the_credential() {
    let (f, _, session, fake) = started(true).await;
    *fake.answer.lock().unwrap() = Ok(json!({"account":{"account_id":"b", "credential_id":"c2"}}));
    let mut body = account_for("candidates");
    body["candidates"] = candidate_view("b", "c2");
    let next = f.runner.route_account_reply(&session, &body).await;
    assert_eq!(next["choice"]["credential_id"], "c2");
    assert_eq!(fake.account_requests()[1]["candidates"], body["candidates"]);
    assert_eq!(
        f.runner
            .route_account_reply(&session, &account_for("later"))
            .await,
        next
    );
    assert_eq!(fake.account_requests().len(), 2);
}

#[tokio::test]
async fn run_account_reuse_continues_via_a_plain_ask_and_keeps_the_new_choice() {
    let (f, _, session, fake) = started(true).await;
    *fake.capabilities.lock().unwrap() = Some(["account_continue".to_owned()].into());
    *fake.answer.lock().unwrap() = chosen("b");
    let mut body = continuing(account_for("continue"));
    body["exhausted"] = json!({"account":"a", "credential_id":"c", "limit_window":"five_hour"});
    let next = f.runner.route_account_reply(&session, &body).await;
    assert_eq!(next["choice"]["account_id"], "b");
    let asked = fake.account_requests();
    assert_eq!(asked.len(), 2);
    assert_eq!(
        asked[1],
        json!({"provider":"anthropic", "model":"opus", "conversation_key":session,
        "admission_id": next["ask"]})
    );
    assert_ne!(next["ask"], asked[0]["admission_id"]);
    assert_eq!(
        f.runner
            .route_account_reply(&session, &account_for("next-step"))
            .await,
        next
    );
    assert_eq!(fake.account_requests().len(), 2);
}

#[tokio::test]
async fn run_account_reuse_does_not_fall_back_to_a_choice_after_a_nonchoice() {
    for (name, answer) in [
        (
            "hold",
            Err(json!({"code":"account_hold", "detail":{"until_ms":FAILED_AT}})),
        ),
        ("refusal", Err(json!({"code":"account_pool_exhausted"}))),
        (
            "capacity",
            Err(crate::routing::tests::capacity_refusal_sample()),
        ),
        ("unavailable", Ok(json!({"account":null}))),
    ] {
        let (f, _, session, fake) = started(true).await;
        *fake.answer.lock().unwrap() = answer;
        let mut body = continuing(capacity_question("fresh"));
        let refused = f.runner.route_account_reply(&session, &body).await;
        if name == "hold" {
            assert!(refused["choice"]["hold"].is_object(), "{refused}");
        } else {
            assert_eq!(refused["choice"], Value::Null, "{name}: {refused}");
        }
        *fake.answer.lock().unwrap() = chosen("b");
        body = account_for("retry-after-nonchoice");
        let retry = f.runner.route_account_reply(&session, &body).await;
        assert_eq!(retry["choice"]["account_id"], "b", "{name}: {retry}");
        assert_eq!(fake.account_requests().len(), 3, "{name}");
        assert_eq!(
            f.runner
                .route_account_reply(&session, &account_for("reuse-retry"))
                .await,
            retry
        );
        assert_eq!(fake.account_requests().len(), 3, "{name}");
    }
}

#[tokio::test]
async fn run_account_reuse_ends_on_a_confirmed_exhaustion_even_without_continue() {
    let (f, _, session, fake) = started(false).await;
    let mut body = account_for("first-step");
    body["candidates"] = candidate_view("a", "c");
    let first = f.runner.route_account_reply(&session, &body).await;
    for (sequence, credential, window) in
        [(1, "not-held", "5h"), (2, "c", "unknown"), (3, "c", "5h")]
    {
        f.runner.route_account_reply(&session, &json!({"op":"report", "sequence":sequence,
            "report":{"outcome":"exhausted", "account_id":"a", "credential_id":credential, "window":window}})).await;
        if sequence < 3 {
            body["request_id"] = json!(format!("ignored-report-{sequence}"));
            assert_eq!(f.runner.route_account_reply(&session, &body).await, first);
        }
    }
    *fake.answer.lock().unwrap() = Ok(json!({"account":{"account_id":"b", "credential_id":"c2"}}));
    body["request_id"] = json!("old-accessor-follow-up");
    body["candidates"]["accounts"]
        .as_array_mut()
        .unwrap()
        .push(json!({"account_id":"b", "credential_id":"c2"}));
    let next = f.runner.route_account_reply(&session, &body).await;
    assert_eq!(next["choice"]["account_id"], "b");
    assert_eq!(fake.account_requests().len(), 2);
    let observations = fake.observations(3).await;
    assert_eq!(
        kinds(&observations),
        [
            "admission_started",
            "account_limit_exhausted",
            "admission_started"
        ]
    );
    assert_eq!(observations[1]["admission_id"], first["ask"]);
}

#[tokio::test]
async fn run_account_reuse_does_not_contact_a_restarting_router() {
    let (f, _, session, fake) = started(false).await;
    let first = f
        .runner
        .route_account_reply(&session, &account_for("before-restart"))
        .await;
    assert_eq!(first["choice"]["account_id"], "a");
    *fake.account_daemon.lock().unwrap() = Some("module_reloading".into());
    let during = f
        .runner
        .route_account_reply(&session, &account_for("during-restart"))
        .await;
    assert_eq!(during, first);
    assert_eq!(fake.account_requests().len(), 1);
}

#[tokio::test]
async fn run_account_reuse_asks_after_a_module_restart_even_with_a_restored_admission() {
    let f = super::super::tests::fixture();
    let binding = super::super::tests::owner();
    let session = binding.session_ref().unwrap();
    let fake = Fake::new();
    let store = crate::routing::tests::scratch_store("run-choice-reuse-restart");
    let relay = Relay::open(fake.clone(), store.clone(), None).unwrap();
    f.runner.set_routing(relay.clone());
    f.runner.set_account_reuse(true);
    f.call(
        &binding,
        "session.send",
        json!({"prompt":"hello", "send_id":"decided",
        "route_decision_id":"d1", "model":{"provider":"anthropic", "model":"opus"}}),
    )
    .await
    .unwrap();
    f.handover_finished(&session).await;
    f.observe(&session).await;
    let first = &fake.account_requests()[0]["admission_id"].clone();
    let run = f.runner.active_run_id(&session).unwrap();
    crate::routing::tests::flush_starts(&relay);

    let after_restart = Fake::new();
    *after_restart.answer.lock().unwrap() = chosen("b");
    let restarted = Relay::open(after_restart.clone(), store, None).unwrap();
    assert_eq!(
        restarted
            .run_choice(&session, &run, "anthropic", "opus")
            .unwrap()
            .account_id,
        "a"
    );
    f.runner.set_routing(restarted);
    f.runner.set_account_reuse(true);
    drop(relay);
    let next = f
        .runner
        .route_account_reply(&session, &account_for("after-restart"))
        .await;
    assert_eq!(next["choice"]["account_id"], "b");
    assert_ne!(&next["ask"], first);
    assert_eq!(after_restart.account_requests().len(), 1);
    assert_eq!(
        f.runner
            .route_account_reply(&session, &account_for("reuse-after-restart"))
            .await,
        next
    );
    assert_eq!(after_restart.account_requests().len(), 1);
}

#[tokio::test]
async fn run_account_reuse_applies_to_the_claude_code_gateway() {
    let (f, _, session, fake) = started(false).await;
    let ask = || {
        f.runner.admit_account_until_capacity(
            &session,
            "anthropic",
            "opus",
            None,
            None,
            std::future::pending::<()>(),
        )
    };
    let first = ask().await;
    assert!(matches!(first, Admission::Chosen(_)), "{first:?}");
    *fake.account_daemon.lock().unwrap() = Some("module_reloading".into());
    assert_eq!(ask().await, first);
    assert_eq!(fake.account_requests().len(), 1);
}

#[tokio::test]
async fn head_turn_marks_admission_later_questions_and_retries_only_for_a_declaring_router() {
    for head in [false, true] {
        for groups in [None, Some(false), Some(true)] {
            let f = super::super::tests::fixture();
            let mut binding = super::super::tests::owner();
            if head {
                binding.stamp.as_mut().unwrap().kind = subc_protocol::scope::ScopeKind::Head;
            }
            let session = binding.session_ref().unwrap();
            let fake = Fake::new();
            *fake.capabilities.lock().unwrap() = groups.map(|declares| {
                if declares {
                    [cortexkit_role_routing::capabilities::ACCOUNT_HEAD_TURN.to_owned()].into()
                } else {
                    Default::default()
                }
            });
            f.runner.set_routing(Relay::new(fake.clone()));
            send(&f, &binding, &session, "first").await;
            assert_eq!(
                f.runner.session(&session).unwrap().unwrap().head_scope,
                head
            );
            for request in ["admission", "later", "later"] {
                f.runner
                    .route_account(&session, &continuing(account_for(request)))
                    .await;
            }
            let asked = fake.account_requests();
            assert_eq!(asked.len(), 3);
            for body in asked {
                assert_eq!(
                    body.get("head_turn"),
                    (head && groups == Some(true)).then_some(&json!(true)),
                    "{body}"
                );
                let typed: cortexkit_role_routing::account::AccountForRequest =
                    serde_json::from_value(body.clone()).unwrap();
                assert_eq!(serde_json::to_value(typed).unwrap(), body);
            }
        }
    }
}

#[tokio::test]
async fn head_turn_existing_unmarked_record_is_marked_before_the_sends_account_question() {
    let (f, mut binding, session, fake) = started(false).await;
    f.host.answer(&f.host.only(), "synthetic answer");
    f.observe(&session).await;
    let record = f.runner.session(&session).unwrap().unwrap();
    let mut old = serde_json::to_value(&record).unwrap();
    assert!(old.get("head_scope").is_none());
    // Old readers ignore a newer writer's optional record member, and old records
    // default it to false without changing the scope's persisted ledger identity.
    old["future_member"] = json!(true);
    let restored: SessionRecord = serde_json::from_value(old).unwrap();
    assert!(!restored.head_scope);
    let ledger = restored.launch.scope.as_ref().unwrap().ledger_id();
    binding.stamp.as_mut().unwrap().kind = subc_protocol::scope::ScopeKind::Head;
    *fake.capabilities.lock().unwrap() = Some(["account_head_turn".into()].into());
    send(&f, &binding, &session, "next").await;
    let record = f.runner.session(&session).unwrap().unwrap();
    assert!(record.head_scope);
    assert_eq!(record.launch.scope.as_ref().unwrap().ledger_id(), ledger);
    admit(&f, &session).await;
    let calls = fake.calls.lock().unwrap();
    let body = &calls
        .iter()
        .find(|(_, method, _)| method == "route.account_for")
        .unwrap()
        .2;
    assert_eq!(body["head_turn"], true, "{body}");
}

#[tokio::test]
async fn head_turn_scope_updates_require_the_own_scope_at_a_current_or_newer_epoch() {
    let (f, binding, session, _) = started(false).await;
    let record = f.runner.session(&session).unwrap().unwrap();
    let stamp = binding.stamp.unwrap();
    for mismatch in ["none", "owner", "ref", "older", "same", "newer"] {
        let mut record = record.clone();
        let mut candidate = stamp.clone();
        candidate.kind = subc_protocol::scope::ScopeKind::Head;
        match mismatch {
            "owner" => {
                candidate.owner = Principal::Reserved {
                    module_id: "other".into(),
                }
            }
            "ref" => candidate.scope_ref = "other".into(),
            "older" => candidate.scope_epoch = 0,
            "newer" => candidate.scope_epoch += 1,
            _ => {}
        }
        record.observe_head_scope((mismatch != "none").then_some(&candidate));
        assert_eq!(
            record.head_scope,
            matches!(mismatch, "same" | "newer"),
            "{mismatch}"
        );
        if record.head_scope {
            candidate.kind = subc_protocol::scope::ScopeKind::Worker;
            record.observe_head_scope(Some(&candidate));
            assert!(!record.head_scope);
        }
    }
}

#[tokio::test]
async fn head_turn_refresh_marks_an_existing_record_from_its_own_scope() {
    let f = super::super::tests::fixture();
    let mut binding = super::super::tests::owner();
    let session = binding.session_ref().unwrap();
    let plan = super::super::tests::worker_plan();
    f.call(
        &binding,
        "session.send",
        json!({
            "prompt": "synthetic prompt", "send_id": "first", "plan": plan
        }),
    )
    .await
    .unwrap();
    assert!(!f.runner.session(&session).unwrap().unwrap().head_scope);
    binding.stamp.as_mut().unwrap().kind = subc_protocol::scope::ScopeKind::Head;
    f.call(
        &binding,
        "session.refresh",
        json!({
            "plan": plan, "policy": "immediately", "generation": 1
        }),
    )
    .await
    .unwrap();
    assert!(f.runner.session(&session).unwrap().unwrap().head_scope);
}

#[tokio::test]
async fn head_turn_expired_admission_retry_keeps_the_mark() {
    let expired = Ok(json!({"account": {"account_id": "a", "credential_id": "c"},
        "admission": {"state": "expired"}}));
    let (f, session, routing) = scripted(vec![expired, chosen("a")]).await;
    let mut binding = super::super::tests::owner();
    binding.stamp.as_mut().unwrap().kind = subc_protocol::scope::ScopeKind::Head;
    send(&f, &binding, &session, "marked").await;
    *routing.capabilities.lock().unwrap() = Some(["account_head_turn".into()].into());
    let choice = f
        .runner
        .route_account(&session, &account_for("retry"))
        .await;
    assert_eq!(choice["account_id"], "a");
    let asked = routing.asked.lock().unwrap();
    assert_eq!(asked.len(), 2);
    for body in asked.iter() {
        assert_eq!(body["head_turn"], true, "{body}");
    }
}

/// An account request asks routing under an admission id made from the session and the
/// plugin's request id, the same for a retry of that request and another for another
/// request, so routing answers a retry after a stop with the admission it committed.
#[tokio::test]
async fn an_account_request_asks_under_an_admission_id_its_retry_repeats() {
    let (f, session, routing) = scripted(vec![chosen("a"), chosen("a"), chosen("b")]).await;
    for request_id in ["req-1", "req-1", "req-2"] {
        let choice = f
            .runner
            .route_account(&session, &continuing(account_for(request_id)))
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
    let plain = continuing(json!({"op": "account_for", "provider": "anthropic", "model": "opus"}));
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
        .route_account(&session, &continuing(account_for("req-1")))
        .await;
    assert_eq!(choice["account_id"], "b", "{choice}");
    let again = f
        .runner
        .route_account(&session, &continuing(account_for("req-1")))
        .await;
    assert_eq!(again["account_id"], "b", "{again}");
    let derived = |attempt| crate::routing::admission_id(&session, "req-1", attempt);
    assert_eq!(
        routing.admission_ids(),
        [derived(0), derived(1), derived(1)],
        "the retry didn't ask under the kept attempt"
    );
}

#[tokio::test]
async fn warm_hint_retries_keep_the_first_hint_even_across_a_relay_restart() {
    let (f, session, routing) = scripted(vec![chosen("a"), chosen("a"), chosen("a")]).await;
    *routing.capabilities.lock().unwrap() = Some(["account_warm_credential".into()].into());
    let mut request = continuing(account_for("warm-retry"));
    request["warm_credential"] = json!("oauth:anthropic:first-made-up");
    assert_eq!(
        f.runner.route_account(&session, &request).await["account_id"],
        "a"
    );
    request["warm_credential"] = json!("oauth:anthropic:second-made-up");
    f.runner.route_account(&session, &request).await;
    *routing.capabilities.lock().unwrap() = None;
    f.runner.set_routing(Relay::new(routing.clone()));
    request.as_object_mut().unwrap().remove("warm_credential");
    f.runner.route_account(&session, &request).await;
    let asked = routing.asked.lock().unwrap();
    assert_eq!(asked.len(), 3);
    assert_eq!(asked[0], asked[1]);
    assert_eq!(asked[1], asked[2]);
    assert_eq!(asked[0]["warm_credential"], "oauth:anthropic:first-made-up");
}

/// Routing refuses another question under the same admission id. The router can be found to take
/// more members after the first question went out, or fewer after a restart.
#[tokio::test]
async fn a_repeated_account_question_has_the_members_of_the_first_one() {
    let all = || {
        Some(
            [
                "account_head_turn".into(),
                "service_tier".into(),
                "account_first_step".into(),
            ]
            .into(),
        )
    };
    for (first, later, marked) in [(None, all(), false), (all(), None, true)] {
        let answers = vec![chosen("a"), chosen("a"), chosen("a"), chosen("a")];
        let (f, session, routing) = scripted(answers).await;
        let mut binding = super::super::tests::owner();
        binding.stamp.as_mut().unwrap().kind = subc_protocol::scope::ScopeKind::Head;
        send(&f, &binding, &session, "marked").await;
        let mut run = f.runner.admitted_run(&session).unwrap().unwrap();
        run.requested_tier = crate::runner::service_tier::ServiceTier::Fast;
        run.model = Some(thalamus_harness::ledger::RunModel {
            provider: "openai-platform".into(),
            model: "a-model".into(),
            variant: None,
        });
        f.runner
            .store
            .write(&session, |tx| tx.put_run_state(&run.run_id, &run))
            .unwrap();
        let question = |id: &str| {
            let mut ask = continuing(account_for(id));
            ask["provider"] = json!("openai-platform");
            ask["model"] = json!("a-model");
            ask
        };
        let ask = question("lost-answer");
        *routing.capabilities.lock().unwrap() = first;
        f.runner.route_account(&session, &ask).await;
        // The runner could tell the size better by now.
        f.runner
            .store
            .write(&session, |tx| {
                let mut started = tx.send::<SendRecord>(&run.send_id)?.unwrap();
                started.prompt_bytes = Some(1_700);
                tx.put_send(&run.send_id, &started)
            })
            .unwrap();
        *routing.capabilities.lock().unwrap() = later.clone();
        f.runner.route_account(&session, &ask).await;
        f.runner.set_routing(Relay::new(routing.clone()));
        f.runner.route_account(&session, &ask).await;
        let next = question("next");
        f.runner.route_account(&session, &next).await;
        let asked = routing.asked.lock().unwrap();
        assert_eq!(asked[0].get("head_turn").is_some(), marked);
        assert_eq!(asked[0].get("service_tier").is_some(), marked);
        assert_eq!(asked[0].get("request_input_tokens").is_some(), marked);
        assert_eq!(asked[0]["run_id"] == run.run_id.as_str(), marked);
        assert_eq!(asked[0], asked[1]);
        assert_eq!(asked[1], asked[2]);
        // Another request asks a question of its own, by what the router takes now.
        assert_eq!(asked[3].get("head_turn").is_some(), later.is_some());
        for body in asked.iter() {
            let typed: cortexkit_role_routing::account::AccountForRequest =
                serde_json::from_value(body.clone()).unwrap();
            assert_eq!(&serde_json::to_value(typed).unwrap(), body);
        }
        let size = asked[3]["request_input_tokens"].as_u64();
        assert_eq!(size.is_some_and(|size| size > 400), later.is_some());
    }
}

#[tokio::test(start_paused = true)]
async fn warm_wait_uses_the_account_questions_existing_deadline() {
    let (f, session, routing) = scripted(vec![]).await;
    routing.wait_for_capabilities.store(true, SeqCst);
    routing.hang_account.store(true, SeqCst);
    let mut request = account_for("warm-shared-deadline");
    request["warm_credential"] = json!("x");
    let started = tokio::time::Instant::now();
    assert_eq!(
        f.runner.route_account(&session, &request).await,
        Value::Null
    );
    assert_eq!(started.elapsed(), crate::routing::TIMEOUT);
    assert_eq!(routing.asked.lock().unwrap()[0]["warm_credential"], "x");
}

#[tokio::test(start_paused = true)]
async fn warm_waits_decision_is_frozen_before_a_retry_and_relay_restart() {
    let (f, session, routing) = scripted(vec![chosen("a"), chosen("a"), chosen("a")]).await;
    routing.wait_for_capabilities.store(true, SeqCst);
    let mut request = continuing(account_for("warm-wait-frozen"));
    request["warm_credential"] = json!("x");
    let started = tokio::time::Instant::now();
    f.runner.route_account(&session, &request).await;
    assert_eq!(started.elapsed(), Duration::from_millis(100));
    routing.wait_for_capabilities.store(false, SeqCst);
    request["warm_credential"] = json!("y");
    f.runner.route_account(&session, &request).await;
    f.runner.set_routing(Relay::new(routing.clone()));
    request.as_object_mut().unwrap().remove("warm_credential");
    f.runner.route_account(&session, &request).await;
    let asked = routing.asked.lock().unwrap();
    assert_eq!(asked.len(), 3);
    assert_eq!(asked[0]["warm_credential"], "x");
    assert_eq!(asked[0], asked[1]);
    assert_eq!(asked[1], asked[2]);
}

#[tokio::test]
async fn warm_hint_unknown_on_first_attempt_stays_absent_after_discovery_and_restart() {
    let (f, session, routing) = scripted(vec![chosen("a"), chosen("a"), chosen("a")]).await;
    let mut request = continuing(account_for("warm-unknown"));
    request["warm_credential"] = json!("oauth:anthropic:made-up");
    f.runner.route_account(&session, &request).await;
    *routing.capabilities.lock().unwrap() = Some(["account_warm_credential".into()].into());
    f.runner.route_account(&session, &request).await;
    f.runner.set_routing(Relay::new(routing.clone()));
    request["warm_credential"] = json!("oauth:anthropic:changed");
    f.runner.route_account(&session, &request).await;
    let asked = routing.asked.lock().unwrap();
    assert_eq!(asked.len(), 3);
    assert_eq!(asked[0], asked[1]);
    assert_eq!(asked[1], asked[2]);
    assert!(!asked[0]
        .as_object()
        .unwrap()
        .contains_key("warm_credential"));
}

#[tokio::test]
async fn warm_hint_rows_are_rollback_readable_and_old_rows_mean_no_hint() {
    let (f, session, routing) = scripted(vec![chosen("a"), chosen("a")]).await;
    *routing.capabilities.lock().unwrap() = Some(["account_warm_credential".into()].into());
    let mut request = account_for("warm-new-row");
    request["warm_credential"] = json!("oauth:anthropic:made-up");
    f.runner.route_account(&session, &request).await;
    let (epoch, plan) = f.runner.answer_scope(&session);
    let row = f
        .runner
        .store
        .read(&session, |tx| {
            tx.request_answer(
                ADMISSION_ATTEMPT,
                "warm-new-row",
                epoch.as_deref(),
                plan.as_deref(),
            )
        })
        .unwrap()
        .unwrap();
    // The old reader deserializes into Value, not a deny_unknown_fields struct,
    // then reads only attempt. Exercise those exact operations on the new row.
    let old_shape: Value = serde_json::from_str(&row.to_string()).unwrap();
    assert_eq!(
        old_shape["attempt"]
            .as_u64()
            .map_or(0, |attempt| attempt as u32),
        0
    );
    assert_eq!(old_shape["warm_credential"], "oauth:anthropic:made-up");
    assert_eq!(
        routing.asked.lock().unwrap()[0]["warm_credential"],
        old_shape["warm_credential"]
    );
    f.runner
        .store
        .write(&session, |tx| {
            tx.keep_request_answer(
                ADMISSION_ATTEMPT,
                "warm-old-row",
                &json!({"attempt":2}),
                epoch.as_deref(),
                plan.as_deref(),
                crate::now().0,
            )
        })
        .unwrap();
    request["request_id"] = json!("warm-old-row");
    f.runner.route_account(&session, &continuing(request)).await;
    let asked = routing.asked.lock().unwrap();
    assert_eq!(
        asked[1]["admission_id"],
        crate::routing::admission_id(&session, "warm-old-row", 2)
    );
    assert!(asked[1].get("warm_credential").is_none());
}

#[tokio::test]
async fn warm_hint_is_not_forwarded_for_a_model_other_than_the_runs_own() {
    let (f, session, routing) = scripted(vec![chosen("a")]).await;
    *routing.capabilities.lock().unwrap() = Some(["account_warm_credential".into()].into());
    let mut request = account_for("warm-other-model");
    request["model"] = json!("other");
    request["warm_credential"] = json!("x");
    f.runner.route_account(&session, &request).await;
    assert!(routing.asked.lock().unwrap()[0]
        .get("warm_credential")
        .is_none());
}

#[tokio::test]
async fn warm_hint_malformed_endpoint_requests_still_ask_and_warn_without_the_value() {
    let log = crate::routing::tests::RoutingLog::default();
    let _capture = crate::test_tracing::enter(log.clone());
    let cases = [
        None,
        Some(json!("")),
        Some(json!("private-sentinel-".repeat(20))),
        Some(json!(42)),
        Some(Value::Null),
        Some(json!("x")),
    ];
    let (f, session, routing) = scripted(cases.iter().map(|_| chosen("a")).collect()).await;
    *routing.capabilities.lock().unwrap() = Some(["account_warm_credential".into()].into());
    for (i, hint) in cases.into_iter().enumerate() {
        let mut request = continuing(account_for(&format!("warm-malformed-{i}")));
        if let Some(hint) = hint {
            request["warm_credential"] = hint;
        }
        assert_eq!(
            f.runner.route_account(&session, &request).await["account_id"],
            "a"
        );
        assert_eq!(
            routing.asked.lock().unwrap()[i]
                .get("warm_credential")
                .cloned(),
            if i == 5 { Some(json!("x")) } else { None }
        );
    }
    let warnings: Vec<_> = log
        .at(tracing::Level::WARN)
        .into_iter()
        .filter(|line| line["message"].contains("warm_credential"))
        .collect();
    assert_eq!(warnings.len(), 4, "{warnings:?}");
    assert!(warnings
        .iter()
        .all(|line| line.get("session_ref") == Some(&session)));
    assert!(!format!("{warnings:?}").contains("private-sentinel"));
}

/// Routing refuses an admission id it holds for a different request `admission_conflict`,
/// final for that id: the request is refused by that name, and never asked again under it.
#[tokio::test]
async fn an_admission_conflict_refuses_the_request_and_is_never_retried() {
    let conflict = Err(json!({"code": "admission_conflict", "message": "another request"}));
    let (f, session, routing) = scripted(vec![conflict]).await;
    let admission = f
        .runner
        .admit_account(&session, "anthropic", "opus", None, Some("req-1"), false)
        .await;
    assert_eq!(admission, Admission::Refused("admission_conflict".into()));
    assert_eq!(
        routing.admission_ids().len(),
        1,
        "asked again under the same id"
    );
}
