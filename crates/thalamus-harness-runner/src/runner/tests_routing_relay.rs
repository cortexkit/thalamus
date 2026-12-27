//! Wire captures from the runner's auth-plugin relay, using a scripted routing peer.
use super::*;
use std::collections::{BTreeSet, VecDeque};
use std::sync::Mutex;
use tokio::sync::Notify;
use tokio::time::Instant;

#[path = "tests_saved_reset.rs"]
mod saved_reset;
#[path = "tests_spending_placement.rs"]
mod spending_placement;

const BACKOFF: &str = cortexkit_role_routing::capabilities::OBSERVE_BACKOFF;
const LIMIT: &str = "account_limit_exhausted";

struct Router {
    capabilities: Option<BTreeSet<String>>,
    answers: Mutex<VecDeque<Result<Value, Value>>>,
    trace: Mutex<Vec<Value>>,
    paused_kind: Option<&'static str>,
    entered_observation: Notify,
    answer_observation: Notify,
    pause_admission: std::sync::atomic::AtomicBool,
    entered_admission: Notify,
    record_admission: Notify,
}

impl Router {
    fn wire(&self) -> Vec<Value> {
        self.trace.lock().unwrap().clone()
    }
}

#[async_trait::async_trait]
impl crate::routing::Provider for Router {
    async fn before_recording_admission(&self) {
        if self.pause_admission.swap(false, SeqCst) {
            self.entered_admission.notify_one();
            self.record_admission.notified().await;
        }
    }

    async fn call_scoped(
        &self,
        _scope: &crate::management::SessionScope,
        module: &str,
        method: &str,
        params: Value,
    ) -> Result<Value, crate::routing::CallFailure> {
        self.call(module, method, params).await
    }

    fn capabilities(&self, _: &str) -> Option<BTreeSet<String>> {
        self.capabilities.clone()
    }

    async fn discover(&self) -> Result<String, crate::routing::Undiscovered> {
        Ok("router".into())
    }

    async fn call(
        &self,
        _: &str,
        method: &str,
        body: Value,
    ) -> Result<Value, crate::routing::CallFailure> {
        if method == "route.account_for" {
            cortexkit_role_routing::account::parse_account_for_request(&body).unwrap();
            self.trace
                .lock()
                .unwrap()
                .push(json!({"request": method, "body": &body}));
            return self
                .answers
                .lock()
                .unwrap()
                .pop_front()
                .expect("scripted account_for")
                .map(|answer| crate::routing::tests::account_answer_with_echoes(answer, &body))
                .map_err(crate::routing::CallFailure::Refused);
        }
        assert_eq!(method, "route.account_observe");
        if body["kind"] == "admission_started" {
            return Ok(json!({"observation": {"duplicate": false}}));
        }
        self.trace
            .lock()
            .unwrap()
            .push(json!({"request": method, "body": body}));
        if body["kind"].as_str() == self.paused_kind {
            self.entered_observation.notify_one();
            self.answer_observation.notified().await;
        }
        let answer = json!({"observation": {"id": "synthetic-observation", "duplicate": false,
            "bound": true, "effects": []}});
        self.trace
            .lock()
            .unwrap()
            .push(json!({"answer": method, "body": answer}));
        Ok(answer)
    }
}

async fn rig(
    capabilities: Option<&[&str]>,
    answers: Vec<Result<Value, Value>>,
    paused_kind: Option<&'static str>,
) -> (
    super::super::super::stand_in::Fixture,
    String,
    Arc<Relay>,
    Arc<Router>,
) {
    let f = super::super::super::tests::fixture();
    let binding = super::super::super::tests::owner();
    let session = binding.session_ref().unwrap();
    let router = Arc::new(Router {
        capabilities: capabilities
            .map(|groups| groups.iter().map(|group| (*group).to_owned()).collect()),
        answers: Mutex::new(answers.into()),
        trace: Mutex::new(Vec::new()),
        paused_kind,
        entered_observation: Notify::new(),
        answer_observation: Notify::new(),
        pause_admission: Default::default(),
        entered_admission: Notify::new(),
        record_admission: Notify::new(),
    });
    let relay = Relay::new(router.clone());
    f.runner.set_routing(relay.clone());
    f.runner.set_account_reuse(true);
    send(&f, &binding, &session, "first").await;
    (f, session, relay, router)
}

#[tokio::test]
async fn routing_releases_a_grant_recorded_after_its_run_ends() {
    let (f, session, relay, router) = rig(None, vec![chosen("a"), chosen("b")], None).await;
    let run = f.runner.active_run_id(&session).unwrap();
    let mut ask = account_for("racing-ask");
    ask["refusals"] = json!(true);
    router.pause_admission.store(true, SeqCst);
    let runner = f.runner.clone();
    let session_for_ask = session.clone();
    let pending =
        tokio::spawn(async move { runner.route_account_reply(&session_for_ask, &ask).await });
    tokio::time::timeout(Duration::from_secs(2), router.entered_admission.notified())
        .await
        .expect("routing's grant passed the first liveness check");
    fail(
        &f,
        &session,
        json!({"type":"provider.quota","message":"credit spent"}),
    )
    .await;
    router.record_admission.notify_one();
    let refused = pending.await.unwrap();
    assert_eq!(refused["refused"]["routing_code"], "run_ended", "{refused}");
    assert!(refused["choice"].is_null(), "{refused}");

    let binding = super::super::super::tests::owner();
    send(&f, &binding, &session, "second").await;
    let next = f
        .runner
        .route_account_reply(&session, &account_for("next-ask"))
        .await;
    assert_eq!(next["choice"]["account_id"], "b", "{next}");
    relay.drain(Instant::now() + Duration::from_secs(2)).await;
    let wire = router.wire();
    let admission = &wire[0]["body"]["admission_id"];
    let finish = wire.iter().find(|frame| {
        frame["body"]["kind"] == "run_finished" && frame["body"]["admission_id"] == *admission
    });
    assert_eq!(
        finish.map(|frame| &frame["body"]),
        Some(&json!({
            "kind": "run_finished", "admission_id": admission, "run_id": run,
            "event_id": format!("{}:end:run_finished", admission.as_str().unwrap()),
            "terminal_reason": "not_sent"
        })),
        "the refused late grant must not leave an admission open: {wire:?}"
    );
}

fn candidates(accounts: &[(&str, &str)]) -> Value {
    use sha2::{Digest, Sha256};
    let mut lines: Vec<_> = accounts
        .iter()
        .map(|(a, c)| format!("{a}\t{c}\n"))
        .collect();
    lines.sort();
    json!({"view_digest": format!("{:x}", Sha256::digest(lines.concat())),
        "accounts": accounts.iter().map(|(a, c)| json!({"account_id": a, "credential_id": c})).collect::<Vec<_>>()})
}

fn report(sequence: u64, report: Value) -> Value {
    json!({"op": "report", "sequence": sequence, "report": report})
}

fn vector(name: &str, value: Value) {
    vector_in("routing-relay-0.55-v1", name, value);
}

fn historical_reply(mut reply: Value, question: &Value) -> Value {
    // The published captures predate admission IDs in plugin replies. Check the new
    // field separately and compare the rest against the unchanged historical wire.
    let ask = reply.as_object_mut().unwrap().remove("ask");
    if !reply["choice"].is_null() && reply.get("refused").is_none() {
        assert!(question["admission_id"].is_string(), "{question}");
        assert_eq!(ask.as_ref(), Some(&question["admission_id"]));
    } else {
        assert!(ask.is_none(), "{reply}");
    }
    reply
}

fn vector_in(directory: &str, name: &str, value: Value) {
    let bytes = format!("{}\n", serde_json::to_string_pretty(&value).unwrap());
    if let Some(root) = std::env::var_os("THALAMUS_ROUTING_RELAY_VECTORS") {
        let root = std::path::PathBuf::from(root);
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(root.join(name), bytes).unwrap();
    } else {
        let root = std::path::Path::new(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../thalamus-harness-module"
        ))
        .join("test-vectors")
        .join(directory);
        assert_eq!(
            std::fs::read_to_string(root.join(name)).unwrap(),
            bytes,
            "{name}"
        );
    }
}

#[tokio::test]
async fn timing_refusals_are_recorded_for_opted_in_plugins() {
    for (name, refused, plugin_code, timing_field, timing) in [
        (
            "09-pool-reserve-limited.json",
            r#"{"code":"account_pool_reserve_limited","message":"no account admitted: account_pool_reserve_limited","detail":{"code":"account_pool_reserve_limited","decision_id":"acd_c66ed050137a0c950562c46e","exclusions":[{"account_id":"identity-0","pool":{"name":"gemini","scope":{"kind":"every_model"},"window_minutes":300},"reason":"confirmed_fence"},{"account_id":"identity-1","reason":"below_reserve","window":"five_hour"}],"reset_at_ms":1784721690000,"retry_after_s":150}}"#,
            "account_limit_exhausted",
            "resets_at_ms",
            json!(1_784_721_690_000u64),
        ),
        (
            "10-selection-unavailable.json",
            r#"{"code":"account_selection_unavailable","message":"Routing is awaiting its first credential listing; retry shortly.","detail":{"cause":"credential_listing_not_loaded","code":"account_selection_unavailable","decision_id":null,"exclusions":[{"account_id":"identity-0","reason":"routing just started and hasn't read the credential list yet"},{"account_id":"identity-1","reason":"routing just started and hasn't read the credential list yet"}],"retry_after_ms":3000,"retry_after_s":3}}"#,
            "account_selection_refused",
            "retry_after_secs",
            json!(3.0),
        ),
    ] {
        let refused: Value = serde_json::from_str(refused).unwrap();
        let (f, session, _, router) = rig(Some(&[]), vec![Err(refused.clone())], None).await;
        let mut ask = account_for("timing-refusal");
        ask["refusals"] = json!(true);
        let reply = f.runner.route_account_reply(&session, &ask).await;
        assert_eq!(reply["refused"]["code"], plugin_code);
        assert_eq!(reply["refused"]["routing_code"], refused["code"]);
        assert_eq!(reply["refused"][timing_field], timing);
        if timing_field == "resets_at_ms" {
            // The reset is the time to ask again; routing's later hint is not passed on.
            assert!(reply["refused"].get("retry_after_secs").is_none());
        }
        vector_in(
            "routing-relay-refusal-timing-v2",
            name,
            json!({"plugin_request": ask, "wire": router.wire(),
                "scripted_router_refusal": refused, "plugin_reply": reply}),
        );
    }
}

#[tokio::test]
async fn timing_refusal_milliseconds_round_up_without_seconds() {
    let refused = json!({"code": "account_selection_unavailable", "detail": {
        "cause": "credential_listing_not_loaded", "retry_after_ms": 1501}});
    let (f, session, _, _) = rig(Some(&[]), vec![Err(refused)], None).await;
    let mut ask = account_for("timing-refusal-millis");
    ask["refusals"] = json!(true);
    let reply = f.runner.route_account_reply(&session, &ask).await;
    assert_eq!(reply["refused"]["code"], "account_selection_refused");
    assert_eq!(reply["refused"]["retry_after_secs"], json!(2.0));
}

#[test]
fn timing_refusal_vectors_have_checksums() {
    use sha2::{Digest, Sha256};
    // v1 stays as published; v2 is what the relay answers since a named reset wins.
    for set in [
        "routing-relay-refusal-timing-v1",
        "routing-relay-refusal-timing-v2",
    ] {
        let root = std::path::Path::new(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../thalamus-harness-module"
        ))
        .join("test-vectors")
        .join(set);
        let sums = std::fs::read_to_string(root.join("SHA256SUMS")).unwrap();
        assert_eq!(sums.lines().count(), 2, "{set}");
        for line in sums.lines() {
            let (digest, name) = line.split_once("  ").unwrap();
            assert_eq!(
                digest,
                format!(
                    "{:x}",
                    Sha256::digest(std::fs::read(root.join(name)).unwrap())
                ),
                "{set}/{name}"
            );
        }
    }
}

#[tokio::test]
async fn candidates_travel_unchanged_without_a_capability_and_absent_stays_absent() {
    for candidates in [
        Some(candidates(&[("b", "c"), ("a", "other-credential")])),
        None,
    ] {
        let (f, session, _, router) = rig(Some(&[]), vec![chosen("b")], None).await;
        let mut ask = account_for("question");
        if let Some(candidates) = &candidates {
            ask["candidates"] = candidates.clone();
        }
        let reply = f.runner.route_account_reply(&session, &ask).await;
        assert_eq!(reply["choice"]["account_id"], "b");
        let wire = router.wire();
        assert_eq!(wire.len(), 1);
        assert_eq!(wire[0]["body"].get("candidates"), candidates.as_ref());
        let reply = historical_reply(reply, &wire[0]["body"]);
        if candidates.is_some() {
            vector(
                "08-synthetic-anthropic-first-placement.json",
                json!({"plugin_request": ask,
                "wire": wire, "plugin_reply": reply}),
            );
        }
    }
}

#[tokio::test]
async fn an_opted_in_plugin_receives_routings_refusal_reason() {
    let refused =
        Err(json!({"code": "account_unservable", "detail": {"reason": "candidates_disjoint"}}));
    let (f, session, _, _) = rig(Some(&[]), vec![refused.clone(), refused], None).await;
    let mut ask = account_for("with-refusals");
    ask["refusals"] = json!(true);
    let reply = f.runner.route_account_reply(&session, &ask).await;
    assert_eq!(reply["refused"]["reason"], "candidates_disjoint");
    assert_eq!(
        f.runner
            .route_account_reply(&session, &account_for("without-refusals"))
            .await,
        json!({"choice": null})
    );
}

#[tokio::test]
async fn plugin_backoff_is_capability_gated_and_a_repeated_report_queues_once() {
    for groups in [Some(&[BACKOFF][..]), Some(&[][..]), None] {
        let supported = groups.is_some_and(|groups| groups.contains(&BACKOFF));
        let (f, session, relay, router) = rig(
            groups,
            vec![chosen("a")],
            supported.then_some("transient_backoff"),
        )
        .await;
        // Give the run a fixed synthetic name so the captured observation is reproducible.
        let admission = relay
            .select_with_hint_until(
                &session,
                "synthetic-run",
                "anthropic",
                "opus",
                None,
                None,
                None,
                None,
                Some("synthetic-admission".into()),
                false,
                None,
                Instant::now() + crate::routing::TIMEOUT,
                || FAILED_AT,
            )
            .await;
        assert!(matches!(admission.admission, Admission::Chosen(_)));
        let report = report(
            7,
            json!({"kind": "transient_backoff", "retry_at_ms": FAILED_AT + 5000,
            "account_id": "a", "credential_id": "c", "provider_code": "TryAgain"}),
        );
        f.runner.route_account_reply(&session, &report).await;
        if supported {
            tokio::time::timeout(
                Duration::from_secs(2),
                router.entered_observation.notified(),
            )
            .await
            .unwrap();
        }
        f.runner.route_account_reply(&session, &report).await;
        let counters = relay.snapshot();
        assert_eq!(
            counters["reports"]["ignored_backoff_unsupported"],
            if supported { 0 } else { 2 }
        );
        assert_eq!(
            counters["observations"]["repeated"],
            if supported { 1 } else { 0 }
        );
        router.answer_observation.notify_one();
        relay.drain(Instant::now() + Duration::from_secs(2)).await;
        let wire = router.wire();
        if supported {
            assert_eq!(wire.len(), 3);
            let body = &wire[1]["body"];
            assert_eq!(
                body,
                &json!({"kind": "transient_backoff", "event_id": "synthetic-admission:7:transient_backoff",
                "admission_id": "synthetic-admission", "run_id": "synthetic-run", "served_account_id": "a",
                "credential_id": "c", "retry_at_ms": FAILED_AT + 5000, "provider_code": "TryAgain"})
            );
            cortexkit_role_routing::observe::parse_account_observe_request_serving(
                body,
                &[BACKOFF],
            )
            .unwrap();
        } else {
            assert_eq!(wire.len(), 1, "no backoff observation reached routing");
        }
    }
}

#[tokio::test]
async fn an_exhausted_report_is_answered_before_the_runs_next_ask() {
    let (f, session, relay, router) =
        rig(Some(&[]), vec![chosen("a"), chosen("b")], Some(LIMIT)).await;
    let first = account_for("first-question");
    let admission_id = crate::routing::admission_id(&session, "first-question", 0);
    let initial = f.runner.route_account_reply(&session, &first).await;
    assert_eq!(initial["choice"]["account_id"], "a");

    let report = report(
        1,
        json!({"outcome": "exhausted", "account_id": "a", "credential_id": "c",
        "window": "5h", "pool": "gemini", "resets_at": FAILED_AT + 10000}),
    );
    f.runner.route_account_reply(&session, &report).await;
    tokio::time::timeout(
        Duration::from_secs(2),
        router.entered_observation.notified(),
    )
    .await
    .unwrap();
    assert_eq!(relay.snapshot()["observations"]["held"], 1);
    let mut question = account_for("next-question");
    question["candidates"] = candidates(&[("b", "c")]);
    let mut ask = Box::pin(f.runner.route_account_reply(&session, &question));
    assert!(
        tokio::time::timeout(Duration::from_millis(25), &mut ask)
            .await
            .is_err(),
        "the account question reached routing before its run's exhaustion was answered"
    );
    assert_eq!(
        router.wire().len(),
        2,
        "only the first ask and the in-flight observation reached routing"
    );
    router.answer_observation.notify_one();
    let reply = ask.await;
    assert_eq!(reply["choice"]["account_id"], "b");
    let wire = router.wire();
    assert_eq!(
        wire[1]["body"],
        json!({"kind": LIMIT, "admission_id": admission_id,
        "event_id": format!("{admission_id}:1:{LIMIT}"), "limit_window": "five_hour",
        "pool": "gemini", "resets_at_ms": FAILED_AT + 10000, "resets_at_source": "header"})
    );
    assert_eq!(wire[2]["answer"], "route.account_observe");
    assert_eq!(wire[3]["request"], "route.account_for");
}

#[tokio::test]
async fn an_unanswered_report_delays_the_next_ask_only_until_the_bound() {
    let (f, session, _, router) = rig(Some(&[]), vec![chosen("a"), chosen("b")], Some(LIMIT)).await;
    f.runner
        .route_account_reply(&session, &account_for("first"))
        .await;
    f.runner
        .route_account_reply(
            &session,
            &report(
                1,
                json!({"outcome": "exhausted", "account_id": "a", "window": "5h"}),
            ),
        )
        .await;
    tokio::time::timeout(
        Duration::from_secs(2),
        router.entered_observation.notified(),
    )
    .await
    .unwrap();
    let start = Instant::now();
    let reply = tokio::time::timeout(Duration::from_secs(1), async {
        f.runner
            .route_account_reply(&session, &account_for("second"))
            .await
    })
    .await
    .expect("the wait is bounded even with no observation reply");
    assert!(start.elapsed() >= Duration::from_millis(200));
    assert_eq!(reply["choice"]["account_id"], "b");
    assert_eq!(router.wire()[2]["request"], "route.account_for");
    router.answer_observation.notify_one();
}

#[tokio::test]
async fn signed_out_reports_are_dropped_but_the_plain_follow_up_keeps_its_candidates() {
    for disjoint in [false, true] {
        let refusal =
            json!({"code": "account_unservable", "detail": {"reason": "candidates_disjoint"}});
        let next = if disjoint {
            Err(refusal.clone())
        } else {
            Ok(json!({"account": {"account_id": "b", "credential_id": "c2"}}))
        };
        let (f, session, relay, router) =
            rig(Some(&[]), vec![chosen("a"), next.clone(), next], None).await;
        f.runner
            .route_account_reply(&session, &account_for("first"))
            .await;
        let sign_out = report(
            1,
            json!({"outcome": "auth_failed", "account_id": "a", "credential_id": "c"}),
        );
        f.runner.route_account_reply(&session, &sign_out).await;
        let view = if disjoint {
            candidates(&[])
        } else {
            candidates(&[("b", "c2")])
        };
        // Even an old accessor that strips the continue marker carries the candidate view.
        // OpenCode stamps the resulting ordinary transport request with its own id.
        let mut plain = account_for("plain-transport-id");
        plain["candidates"] = view.clone();
        plain["refusals"] = json!(true);
        let reply = f.runner.route_account_reply(&session, &plain).await;
        relay.drain(Instant::now() + Duration::from_secs(2)).await;
        assert_eq!(relay.snapshot()["reports"]["ignored_auth_failed"], 1);
        let wire = router.wire();
        assert_eq!(wire.len(), 2, "no sign-out observation reached routing");
        assert_eq!(
            wire[1]["body"],
            json!({"provider": "anthropic", "model": "opus",
            "conversation_key": session, "candidates": view,
            "admission_id": crate::routing::admission_id(&session, "plain-transport-id", 0)})
        );
        let mut captured = vec![wire[1].clone()];
        let name = if disjoint {
            assert_eq!(
                reply,
                json!({"choice": null, "refused": {"code": "account_selection_final",
                "routing_code": "account_unservable", "reason": "candidates_disjoint"}})
            );
            captured.push(json!({"refusal": "route.account_for", "body": refusal}));
            let mut without_opt_in = plain.clone();
            without_opt_in["refusals"] = json!(false);
            assert_eq!(
                f.runner
                    .route_account_reply(&session, &without_opt_in)
                    .await,
                json!({"choice": null})
            );
            "07-synthetic-signed-out-no-alternate.json"
        } else {
            assert_eq!(reply["choice"]["account_id"], "b");
            "signed-out-with-alternate.json"
        };
        if disjoint {
            vector(
                name,
                json!({"dropped_plugin_report": sign_out, "plugin_request": plain, "wire": captured, "plugin_reply": reply}),
            );
        }
    }
}

#[test]
fn relay_vectors_have_checksums() {
    use sha2::{Digest, Sha256};
    let root = std::path::Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../thalamus-harness-module"
    ))
    .join("test-vectors/routing-relay-0.55-v1");
    let sums = std::fs::read_to_string(root.join("SHA256SUMS")).unwrap();
    assert_eq!(sums.lines().count(), 8);
    for line in sums.lines() {
        let (digest, name) = line.split_once("  ").unwrap();
        assert_eq!(
            digest,
            format!(
                "{:x}",
                Sha256::digest(std::fs::read(root.join(name)).unwrap())
            )
        );
    }
}

const RECORDED: &str = include_str!("test-fixtures/antigravity-routing-calls-3.1.9.json");

fn router_answer(host_answer: &Value) -> Result<Value, Value> {
    let Some(refused) = host_answer.get("refused") else {
        return Ok(json!({"account": host_answer, "admission": {"state": "committed"}}));
    };
    // The host recording has the plugin-facing code. Script the corresponding routing
    // refusal so the test exercises the real relay's translation back to that code.
    let routing_code = match refused["code"].as_str().unwrap() {
        "account_selection_refused" => "account_selection_unavailable",
        "account_selection_final" => "account_unservable",
        "account_limit_exhausted" => "account_pool_exhausted",
        code => panic!("unexpected recorded refusal: {code}"),
    };
    let mut detail = refused.as_object().unwrap().clone();
    detail.remove("code");
    Err(json!({"code": routing_code, "detail": detail}))
}

async fn replay_capture(capture: &Value, groups: &[&str], legacy_auth_failed: bool) -> Value {
    let calls = capture["calls"].as_array().unwrap();
    let wait_for_limit = calls
        .iter()
        .any(|call| call["args"][0]["outcome"] == "exhausted");
    let script = calls
        .iter()
        .filter(|call| call["method"] == "accountFor")
        .map(|call| router_answer(&call["answer"]))
        .collect();
    let (f, session, relay, router) =
        rig(Some(groups), script, wait_for_limit.then_some(LIMIT)).await;
    // Freeze the synthetic run's name, independent of the stand-in's generated lineage.
    f.runner
        .store
        .write(&session, |tx| {
            let mut run = tx
                .live_runs::<RunRecord>()?
                .into_iter()
                .find(|r| r.state == "active")
                .unwrap();
            run.state = "completed".into();
            tx.put_run(&run.run_id, &run)?;
            run.state = "active".into();
            run.run_id = "synthetic-capture-run".into();
            tx.put_run(&run.run_id, &run)
        })
        .unwrap();

    let mut replies = Vec::new();
    let mut refusals = Vec::new();
    let mut sequence = 0;
    let mut limit_pending = false;
    for (index, call) in calls.iter().enumerate() {
        let args = &call["args"][0];
        match call["method"].as_str().unwrap() {
            "report" => {
                sequence += 1;
                f.runner
                    .route_account_reply(&session, &report(sequence, args.clone()))
                    .await;
                limit_pending = args["outcome"] == "exhausted";
            }
            "accountFor" => {
                if legacy_auth_failed && args["exhausted"]["limit_window"] == "signed_out" {
                    sequence += 1;
                    f.runner.route_account_reply(&session, &report(sequence, json!({
                        "outcome": "auth_failed", "account_id": args["exhausted"]["account"],
                        "credential_id": args["exhausted"]["credential_id"],
                    }))).await;
                }
                // Simulate the account question OpenCode 2 sends to the runner: it
                // keeps the continue marker, uses a transport request id, and drops
                // the plugin's original request id and exhaustion details.
                let mut ask = json!({"op": "account_for", "provider": args["provider"],
                    "model": args["modelId"], "request_id": format!("transport-{index}"),
                    "refusals": args["refusals"], "candidates": args["candidates"]});
                if let Some(cap) = args.get("hold_wait_max_s") {
                    ask["hold_wait_max_s"] = cap.clone();
                }
                if args["mode"] == "continue" {
                    ask["mode"] = json!("continue");
                }
                let mut pending = Box::pin(f.runner.route_account_reply(&session, &ask));
                if limit_pending {
                    tokio::time::timeout(
                        Duration::from_secs(2),
                        router.entered_observation.notified(),
                    )
                    .await
                    .unwrap();
                    assert!(
                        tokio::time::timeout(Duration::from_millis(25), &mut pending)
                            .await
                            .is_err(),
                        "routing must answer the captured exhaustion before the next question"
                    );
                    router.answer_observation.notify_one();
                    limit_pending = false;
                }
                let reply = pending.await;
                let question = router
                    .wire()
                    .into_iter()
                    .rev()
                    .find(|item| item["request"] == "route.account_for")
                    .unwrap();
                assert_eq!(question["body"]["candidates"], args["candidates"]);
                // These published captures replay against routers without account_continue.
                for member in [
                    "mode",
                    "request_id",
                    "exhausted",
                    "selection_id",
                    "previous_decision_id",
                ] {
                    assert!(
                        question["body"].get(member).is_none(),
                        "unexpected {member}"
                    );
                }
                match router_answer(&call["answer"]) {
                    Ok(_) => assert_eq!(reply["choice"], call["answer"]),
                    Err(refused) => {
                        let mut expected = call["answer"].clone();
                        expected["refused"]["routing_code"] = refused["code"].clone();
                        if let Some(seconds) = expected["refused"]["retry_after_secs"].as_f64() {
                            expected["refused"]["retry_after_secs"] = json!(seconds);
                        }
                        assert_eq!(reply["refused"], expected["refused"]);
                        refusals.push(json!({"call_index": index, "body": refused}));
                    }
                }
                replies.push(json!({"call_index": index, "body": historical_reply(reply, &question["body"])}));
            }
            method => panic!("unexpected recorded method: {method}"),
        }
    }
    relay.drain(Instant::now() + Duration::from_secs(2)).await;
    let wire = router.wire();
    if capture["name"] == "04-signed-out-continue" {
        assert_eq!(
            wire[1]["request"], "route.account_for",
            "no sign-out observation preceded the retry"
        );
        assert_eq!(
            relay.snapshot()["reports"]["ignored_auth_failed"],
            u64::from(legacy_auth_failed)
        );
        assert_eq!(
            wire[1]["body"]["candidates"]["accounts"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
    }
    if capture["name"] == "05-transient-backoff" {
        let count = wire
            .iter()
            .filter(|item| item["body"]["kind"] == "transient_backoff")
            .count();
        assert_eq!(count, usize::from(groups.contains(&BACKOFF)));
    }
    json!({"name": capture["name"], "capabilities": groups, "injected_legacy_auth_failed": legacy_auth_failed, "wire": wire,
        "scripted_router_refusals": refusals, "plugin_replies": replies})
}

#[tokio::test]
async fn antigravity_319_host_calls_are_replayed_through_the_relay() {
    let captures: Vec<Vec<Value>> = serde_json::from_str(RECORDED).unwrap();
    for (name, cases) in [
        "01-first-placement.json",
        "02-generate-first-placement.json",
        "03-exhausted-continue.json",
        "04-signed-out-continue.json",
        "05-transient-backoff.json",
        "06-refusals.json",
    ]
    .into_iter()
    .zip(captures)
    {
        let mut traces = Vec::new();
        for case in cases {
            if name == "05-transient-backoff.json" {
                traces.push(replay_capture(&case, &[BACKOFF], false).await);
            }
            traces.push(replay_capture(&case, &[], false).await);
            if name == "04-signed-out-continue.json" {
                traces.push(replay_capture(&case, &[], true).await);
            }
        }
        vector(name, json!(traces));
    }
}

const CONTINUE: &str = cortexkit_role_routing::capabilities::ACCOUNT_CONTINUE;

async fn continuation_rig(
    decision_started: bool,
    capability: bool,
) -> (
    super::super::super::stand_in::Fixture,
    String,
    Arc<Fake>,
    Arc<cortexkit_store::SqliteStore>,
    Value,
) {
    let f = super::super::super::tests::fixture();
    let binding = super::super::super::tests::owner();
    let session = binding.session_ref().unwrap();
    let fake = Fake::new();
    let store = crate::routing::tests::scratch_store("continuation-relay");
    let relay = Relay::open(fake.clone(), store.clone(), None).unwrap();
    f.runner.set_routing(relay);
    f.runner.set_account_reuse(!decision_started);
    *fake.capabilities.lock().unwrap() = Some(if capability {
        [CONTINUE.into()].into()
    } else {
        BTreeSet::new()
    });
    if decision_started {
        f.call(
            &binding,
            "session.send",
            json!({"prompt":"hello", "send_id":"decided", "route_decision_id":"plan-d1",
                "model":{"provider":"anthropic", "model":"opus"}}),
        )
        .await
        .unwrap();
        f.handover_finished(&session).await;
        f.observe(&session).await;
    } else {
        *fake.answer.lock().unwrap() =
            Ok(json!({"account":{"account_id":"a", "credential_id":"c"},
            "reason":{"decision_id":"account-d1"}}));
        send(&f, &binding, &session, "first").await;
    }
    let first = f
        .runner
        .route_account_reply(&session, &account_for("first-step"))
        .await;
    assert_eq!(first["choice"]["account_id"], "a");
    let asks = fake.account_requests();
    assert_eq!(
        asks.len(),
        1,
        "the first step of a decision-started run keeps its admission"
    );
    assert_eq!(asks[0]["admission_id"], first["ask"]);
    (f, session, fake, store, first["ask"].clone())
}

async fn exhausted(
    f: &super::super::super::stand_in::Fixture,
    session: &str,
    account: &str,
    credential: &str,
    seq: u64,
) {
    f.runner
        .route_account_reply(
            session,
            &report(
                seq,
                json!({
                    "outcome":"exhausted", "account_id":account, "credential_id":credential,
                    "window":"5h", "pool":"opus", "resets_at":FAILED_AT + 60_000,
                    "retry_after_s":60,
                }),
            ),
        )
        .await;
}

fn continuation_ask() -> Value {
    let mut ask = continuing(account_for("continue"));
    ask["refusals"] = json!(true);
    ask
}

#[tokio::test]
async fn routing_continuation_for_decision_run_bypasses_cache_with_fresh_selection_ids() {
    let (f, session, fake, _, admission) = continuation_rig(true, true).await;
    let run = f.runner.active_run_id(&session).unwrap();
    exhausted(&f, &session, "a", "c", 1).await;
    let ask = continuation_ask();
    for (kind, code) in [
        ("hold", "no_route"),
        ("hold", "no_route"),
        ("refuse", "pin_unavailable"),
    ] {
        *fake.answer.lock().unwrap() = Ok(json!({"kind":kind, "routing_code":code, "detail":{}}));
        let reply = f.runner.route_account_reply(&session, &ask).await;
        assert_eq!(
            reply["choice"],
            Value::Null,
            "continuation reused the recorded choice: {reply}"
        );
        assert_eq!(reply["refused"]["routing_code"], code);
        assert!(reply.get("ask").is_none());
    }
    let questions = fake.account_requests();
    assert_eq!(questions.len(), 4);
    let observed = questions[1]["exhausted"]["observed_at_ms"]
        .as_u64()
        .unwrap();
    assert!(observed > 0);
    let mut ids = BTreeSet::new();
    for mut body in questions.into_iter().skip(1) {
        let id = body
            .as_object_mut()
            .unwrap()
            .remove("selection_id")
            .unwrap();
        let id = id.as_str().unwrap();
        assert!(uuid::Uuid::parse_str(id).is_ok());
        assert!(ids.insert(id.to_owned()));
        assert_eq!(
            body,
            json!({"mode":"continue", "run_id":run, "admission_id":admission,
            "conversation_key":session, "previous_decision_id":"plan-d1", "exhausted":{
                "account":"a", "credential_id":"c", "limit_window":"five_hour", "pool":"opus",
                "resets_at_ms":FAILED_AT + 60_000, "retry_after_s":60, "observed_at_ms":observed,
            }})
        );
    }
}

#[tokio::test]
async fn routing_continuation_uses_live_legacy_ask_without_capability_or_evidence() {
    for (capability, credential, served) in [
        (false, "c", false),
        (true, "wrong", false),
        (true, "c", true),
    ] {
        let (f, session, fake, _, admission) = continuation_rig(true, capability).await;
        if served {
            f.runner.route_account_reply(&session, &report(1, json!({
                "outcome":"exhausted", "account_id":"a", "credential_id":credential,
                "window":"5h", "pool":"opus", "request_id":"first-step", "observed_at_ms":100,
            }))).await;
            f.runner
                .route_account_reply(
                    &session,
                    &report(
                        2,
                        json!({
                            "outcome":"served", "account_id":"a", "credential_id":"c",
                            "request_id":"first-step", "started_at_ms":200,
                        }),
                    ),
                )
                .await;
        } else {
            exhausted(&f, &session, "a", credential, 1).await;
        }
        *fake.answer.lock().unwrap() = chosen("b");
        let reply = f
            .runner
            .route_account_reply(&session, &continuation_ask())
            .await;
        assert_eq!(reply["choice"]["account_id"], "b");
        assert_ne!(reply["ask"], admission);
        let asks = fake.account_requests();
        assert_eq!(asks.len(), 2);
        assert_eq!(
            asks[1],
            json!({"provider":"anthropic", "model":"opus", "admission_id":reply["ask"],
            "conversation_key":session, "decision_id":"plan-d1"})
        );
    }
}

fn offer(valid_until_ms: u64) -> Result<Value, Value> {
    Ok(
        json!({"kind":"offer", "account":"b", "credential_id":"c2", "decision_id":"d2", "valid_until_ms":valid_until_ms}),
    )
}

#[tokio::test]
async fn routed_limits_continue_lowers_each_number_before_the_reply() {
    let (f, session, fake, _, _) = continuation_rig(false, true).await;
    let run_id = f.runner.active_run_id(&session).unwrap();
    f.runner
        .store
        .write(&session, |tx| {
            let mut run = tx.run_state::<RunRecord>(&run_id)?.unwrap();
            run.routed_limits = Some(crate::runner::run_params::RoutedLimits {
                context_tokens: Some(200_000),
                output_tokens: Some(100_000),
            });
            tx.put_run_state(&run_id, &run)
        })
        .unwrap();
    let before = f.runner.step_limits(&session).unwrap();
    assert_eq!(before["max_output_tokens"], 100_000);
    f.runner.record_answered_output(&session, &before);
    assert_eq!(f.runner.step_asks(&session), None);
    exhausted(&f, &session, "a", "c", 1).await;
    let mut moved = offer(f.runner.now() + 60_000).unwrap();
    moved["limits"] = json!({"context_tokens": 300_000, "output_tokens": 40_000,
        "source":{"context_tokens":{"from":"catalog"}, "output_tokens":{"from":"catalog"}}});
    *fake.answer.lock().unwrap() = Ok(moved);
    let reply = f
        .runner
        .route_account_reply(&session, &continuation_ask())
        .await;
    assert_eq!(reply["choice"]["credential_id"], "c2", "{reply}");
    let run = f.runner.admitted_run(&session).unwrap().unwrap();
    assert_eq!(
        serde_json::to_value(run.routed_limits).unwrap(),
        json!({
            "context_tokens": 200_000, "output_tokens": 40_000
        })
    );
    assert_eq!(f.runner.step_asks(&session), Some("limit"));
    let after = f.runner.step_limits(&session).unwrap();
    assert_eq!(after["max_output_tokens"], 40_000);
    assert_eq!(after["output_exact"], true);
    f.runner.record_answered_output(&session, &after);
    assert_eq!(f.runner.step_asks(&session), None);
}

#[tokio::test]
async fn routing_continuation_rejects_expired_or_out_of_view_offers() {
    let (f, session, fake, _, _) = continuation_rig(false, true).await;
    exhausted(&f, &session, "a", "c", 1).await;
    let mut ask = continuation_ask();
    ask["candidates"] = candidates(&[("b", "c2")]);
    *fake.answer.lock().unwrap() = offer(0);
    let expired = f.runner.route_account_reply(&session, &ask).await;
    assert_eq!(expired, json!({"choice": null}));

    // Both public IDs must match the same row of the candidate view.
    ask["candidates"] = candidates(&[("b", "other-credential"), ("other-account", "c2")]);
    *fake.answer.lock().unwrap() = offer(f.runner.now() + 60_000);
    let out_of_view = f.runner.route_account_reply(&session, &ask).await;
    assert_eq!(out_of_view, json!({"choice": null}));
    let asks = fake.account_requests();
    assert_eq!(asks.len(), 3);
    assert_eq!(asks[1]["mode"], "continue");
    assert_eq!(asks[2]["mode"], "continue");
    assert_ne!(asks[1]["selection_id"], asks[2]["selection_id"]);
}

#[tokio::test]
async fn routing_continuation_switch_is_durable_before_the_reply() {
    let (f, session, fake, store, admission) = continuation_rig(false, true).await;
    let run = f.runner.active_run_id(&session).unwrap();
    exhausted(&f, &session, "a", "c", 1).await;
    *fake.answer.lock().unwrap() = offer(f.runner.now() + 60_000);
    let mut ask = continuation_ask();
    ask["candidates"] = candidates(&[("b", "c2")]);
    let reply = f.runner.route_account_reply(&session, &ask).await;
    assert_eq!(reply["choice"]["credential_id"], "c2");
    assert_eq!(reply["ask"], admission);

    // Inspect the durable row as soon as the choice is returned, without flushing starts.
    let admission = admission.as_str().unwrap();
    let (stored_id, stored_account, limited): (String, String, bool) = store
        .with_read(|conn| {
            conn.query_row(
                "SELECT admission_id,account,limited FROM harness_runner_routing_admissions
            WHERE run_id=?1",
                [&run],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
        })
        .unwrap();
    assert_eq!(stored_id, admission);
    let old_reader: crate::routing::Choice = serde_json::from_str(&stored_account).unwrap();
    assert_eq!(old_reader.credential_id, "c2");
    let stored_account: Value = serde_json::from_str(&stored_account).unwrap();
    assert_eq!(stored_account["decision_id"], "d2");
    assert!(!limited);

    let starts = fake.observations(3).await;
    assert_eq!(
        kinds(&starts),
        [
            "admission_started",
            "account_limit_exhausted",
            "admission_started"
        ]
    );
    assert_eq!(starts[2]["admission_id"], admission);
    assert_eq!(starts[2]["run_id"], run);
    assert_eq!(starts[2]["served_account_id"], "b");
    assert_eq!(starts[2]["credential_id"], "c2");
    assert_eq!(
        f.runner
            .route_account_reply(&session, &account_for("reuse-of-b"))
            .await,
        reply
    );
    assert_eq!(fake.account_requests().len(), 2);

    exhausted(&f, &session, "b", "c2", 2).await;
    *fake.answer.lock().unwrap() =
        Ok(json!({"kind":"hold", "routing_code":"account_pool_exhausted", "detail":{}}));
    let held = f
        .runner
        .route_account_reply(&session, &continuation_ask())
        .await;
    assert_eq!(held["choice"], Value::Null);
    let asks = fake.account_requests();
    assert_eq!(asks[1]["previous_decision_id"], "account-d1");
    assert_eq!(asks[2]["previous_decision_id"], "d2");
    assert_eq!(asks[2]["admission_id"], admission);
    assert_eq!(asks[2]["exhausted"]["credential_id"], "c2");
}

#[tokio::test]
async fn chatgpt_seven_day_exhaustion_continues_with_a_typed_continue_ask() {
    const RESET: u64 = 1_797_653_100_000;
    let (f, session, fake, _, _) = continuation_rig(false, true).await;
    f.runner
        .route_account_reply(
            &session,
            &report(
                1,
                serde_json::json!({"outcome": "exhausted", "account_id": "a",
                    "credential_id": "c", "window": "7d",
                    "resets_at": RESET, "status": 429}),
            ),
        )
        .await;
    *fake.answer.lock().unwrap() = offer(f.runner.now() + 60_000);
    let reply = f
        .runner
        .route_account_reply(&session, &continuation_ask())
        .await;
    assert_eq!(reply["choice"]["credential_id"], "c2", "{reply}");
    let asks = fake.account_requests();
    assert_eq!(asks.len(), 2, "{asks:?}");
    let body = &asks[1];
    assert_eq!(body["mode"], "continue", "{body}");
    assert_eq!(body["exhausted"]["limit_window"], "seven_day", "{body}");
    assert_eq!(body["exhausted"]["resets_at_ms"], RESET, "{body}");
    assert!(body["exhausted"].get("pool").is_none(), "{body}");
    assert!(body["exhausted"].get("retry_after_s").is_none(), "{body}");
    assert_eq!(body["exhausted"]["credential_id"], "c", "{body}");
    assert_eq!(body["exhausted"]["account"], "a", "{body}");
    assert!(
        body["exhausted"]["observed_at_ms"].as_u64().is_some(),
        "{body}"
    );
    assert_eq!(body["previous_decision_id"], "account-d1", "{body}");
    assert!(body["admission_id"].is_string(), "{body}");
    assert!(body["run_id"].is_string(), "{body}");
    assert!(body["selection_id"].is_string(), "{body}");
    assert!(body.get("head_turn").is_none(), "{body}");
    if let Some(dir) = std::env::var_os("THALAMUS_CHATGPT_USAGE_LIMIT_ROUTING_VECTORS") {
        let dir = std::path::PathBuf::from(dir);
        std::fs::create_dir_all(&dir).unwrap();
        let wire = serde_json::json!({"op": "route.account_for", "params": body});
        std::fs::write(
            dir.join("account-for-continue.json"),
            format!("{}\n", serde_json::to_string_pretty(&wire).unwrap()),
        )
        .unwrap();
    }
}
