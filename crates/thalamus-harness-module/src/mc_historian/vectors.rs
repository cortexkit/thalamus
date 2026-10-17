//! Magic Context historian v1 compatibility vectors frozen at upstream commit
//! 22e0df5c and pinned at revision b058b08e38099ff80c4076309d3ee5c50407be37,
//! whose copy is byte-identical. fixtures/historian-claim-v1.json SHA-256
//! (228,642 bytes):
//! 91f89a1d72d559b361c1456bb7ab984f21a07eb386756a4ad2283b2fbb9d37e3
//! The JSON is unmodified so its upstream checksum remains reproducible. These
//! tests replay the client boundary, not MC's store, attestation or CAS internals.
use super::*;
use crate::mc_relay::{Failure, Provider, Reply, Route};
use async_trait::async_trait;
use std::{collections::VecDeque, sync::Mutex as StdMutex};

const FIXTURE: &str = include_str!("fixtures/historian-claim-v1.json");
fn body(case: &Value, key: &str) -> Value {
    serde_json::from_str(case[key].as_str().unwrap()).unwrap()
}
fn bytes<'a>(case: &'a Value, key: &str) -> &'a [u8] {
    case[key].as_str().unwrap().as_bytes()
}
fn find<'a>(fixture: &'a Value, group: &str, id: &str) -> &'a Value {
    fixture["cases"][group]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["id"] == id)
        .unwrap()
}
fn minimal(request: &Value, keys: &[&str]) -> Value {
    keys.iter()
        .filter_map(|key| request.get(key).map(|v| ((*key).to_owned(), v.clone())))
        .collect()
}
fn roundtrip(case: &Value) {
    let request = body(case, "request_bytes");
    let method = request["method"].as_str().unwrap();
    assert_eq!(
        wire::encode(&request).unwrap(),
        bytes(case, "request_bytes"),
        "{}",
        case["id"]
    );
    if !method.starts_with("historian.") {
        // Provider setup refuses compaction when the historian is disabled,
        // leaving no queued work. These are not historian RPCs, so they do not
        // pass through the claimant decoder.
        let response = body(case, "response_bytes");
        if method == "compaction.setup" {
            assert_eq!(response["answer"], "refuse");
            assert_eq!(response["code"], "misconfigured");
            assert_eq!(response["reason"], "Magic Context compaction is disabled");
        } else {
            assert_eq!(response["subscriptions"].as_array().unwrap().len(), 2);
        }
        let expected: &[u8] = if method == "compaction.setup" {
            br#"{"answer":"refuse","request_id":"paused-setup","code":"misconfigured","reason":"Magic Context compaction is disabled"}"#
        } else {
            br#"{"subscriptions":[{"hook":"pre_user","ops":["prepend","append"],"on_unavailable":"pass","budget_ms":1500},{"hook":"post_tool","ops":["prepend","append"],"on_unavailable":"pass","budget_ms":1500}]}"#
        };
        assert_eq!(bytes(case, "response_bytes"), expected);
        return;
    }
    let decoded = wire::decode(
        method,
        case["response_kind"] == "error",
        bytes(case, "response_bytes"),
    )
    .unwrap();
    assert_eq!(
        wire::encode(&serde_json::to_value(&decoded).unwrap()).unwrap(),
        bytes(case, "response_bytes"),
        "{}",
        case["id"]
    );
    match method {
        "historian.pending" => assert_eq!(
            wire::encode(&wire::request("pending")).unwrap(),
            br#"{"method":"historian.pending","v":1}"#
        ),
        "historian.claim" => assert_eq!(
            wire::encode(&wire::claim(
                request["run_id"].as_str().unwrap(),
                request["claimant_instance_id"].as_str().unwrap()
            ))
            .unwrap(),
            wire::encode(&minimal(
                &request,
                &["method", "v", "run_id", "claimant_instance_id"]
            ))
            .unwrap()
        ),
        "historian.heartbeat" => assert_eq!(
            wire::encode(&wire::owned(
                "heartbeat",
                request["run_id"].as_str().unwrap(),
                request["token"].as_str().unwrap()
            ))
            .unwrap(),
            wire::encode(&minimal(&request, &["method", "v", "run_id", "token"])).unwrap()
        ),
        "historian.complete" => {
            let report = serde_json::from_value::<wire::Report>(request.clone());
            let valid = report.as_ref().is_ok_and(wire::Report::valid);
            if case["response_kind"] == "error"
                && body(case, "response_bytes")["code"] == "invalid_params"
            {
                assert!(!valid, "invalid vector report accepted: {}", case["id"]);
            }
            if valid {
                let report = report.unwrap();
                let encoded = wire::complete(
                    request["run_id"].as_str().unwrap(),
                    request["token"].as_str().unwrap(),
                    &report,
                )
                .unwrap();
                let mut expected = minimal(
                    &request,
                    &["method", "v", "run_id", "token", "output", "error"],
                );
                expected["invocations"] = json!([]);
                assert_eq!(
                    wire::encode(&encoded).unwrap(),
                    wire::encode(&expected).unwrap()
                );
            }
        }
        _ => unreachable!(),
    }
    if let wire::Response::Claim { attempt, .. } = decoded {
        assert_eq!(attempt.run_id, "run-a");
        assert_eq!(attempt.session_id, "session-a");
        assert_eq!(
            attempt.prompt.system.as_bytes(),
            "Summarize exactly. café\r\n".as_bytes()
        );
        assert_eq!(attempt.prompt.user, "Transcript for session-a.");
        assert_eq!(attempt.model_chain, ["fixture/model-a", "fixture/model-b"]);
        assert_eq!(attempt.historian_timeout_ms, Some(120_000));
        let stored = &case["store"]["sessions"][0];
        assert_eq!(attempt.attempt, stored["attempt"].as_u64().unwrap());
        assert_eq!(attempt.token, stored["token"].as_str().unwrap());
        assert_eq!(
            attempt.claim_deadline_ms,
            stored["claim_deadline_ms"].as_u64().unwrap()
        );
    }
}

struct Script(StdMutex<VecDeque<(Value, Reply)>>);
impl Script {
    fn new(steps: Vec<(Value, Reply)>) -> Arc<Self> {
        Arc::new(Self(StdMutex::new(steps.into())))
    }
    fn done(&self) {
        assert!(
            self.0.lock().unwrap().is_empty(),
            "client skipped a scripted RPC"
        );
    }
}
#[async_trait]
impl Route for Script {
    async fn request(&self, bytes: Vec<u8>) -> Result<Reply, Failure> {
        let (expected, reply) = self
            .0
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected RPC after terminal refusal");
        assert_eq!(bytes, wire::encode(&expected).unwrap());
        Ok(reply)
    }
    fn close(&self) {}
}
struct ScriptProvider(Arc<Script>);
#[async_trait]
impl Provider for ScriptProvider {
    async fn open(
        &self,
        _: &crate::management::SessionScope,
        _: &std::path::Path,
        _: &str,
        session: &str,
    ) -> Result<Arc<dyn Route>, Failure> {
        assert_eq!(session, "session-a");
        Ok(self.0.clone())
    }
}
fn session(script: Arc<Script>, claimant: &str) -> Arc<Session> {
    let path = crate::tests::scratch::scratch("historian-vectors").join("store.sqlite");
    let (store, _) = crate::tests::open(&path);
    let relay = crate::mc_relay::Relay::new(Some(Arc::new(ScriptProvider(script))), 32);
    let scope = serde_json::from_value(
        json!({"owner":{"kind":"reserved","module_id":"prefrontal-core"},"ref":"scope","epoch":1}),
    )
    .unwrap();
    let mut session = Session::new(
        "binding".into(),
        "session-a".into(),
        relay.session(Some(scope), "/project".into(), "opencode".into()),
        Journal::open(store).unwrap(),
    )
    .unwrap();
    Arc::get_mut(&mut session).unwrap().instance = claimant.into();
    session
}
fn answer(case: &Value) -> Reply {
    if case["response_kind"] == "error" {
        Reply::Module(bytes(case, "response_bytes").to_vec())
    } else {
        Reply::Answer(bytes(case, "response_bytes").to_vec())
    }
}
fn id(attempt: &Value) -> Identity {
    serde_json::from_value(minimal(attempt, &["run_id", "attempt", "token"])).unwrap()
}
async fn start(session: &Session, now: u64) -> Value {
    let command = session.check_in_at("host", None, now).await.unwrap();
    assert_eq!(command["kind"], "run");
    let attempt = command["claim"].clone();
    assert_eq!(
        session
            .check_in_at(
                "host",
                Some(Event::Opened {
                    identity: id(&attempt),
                    child_id: "child".into()
                }),
                now
            )
            .await
            .unwrap()["kind"],
        "wait"
    );
    attempt
}

#[tokio::test(start_paused = true)]
async fn frozen_historian_v1_vectors() {
    let fixture: Value = serde_json::from_str(FIXTURE).unwrap();
    assert_eq!(fixture["schema"], "mc-historian-claim/v1");
    assert_eq!(fixture["limits"]["facade_frame_bytes"], wire::MAX_BYTES);
    let mut count = 0;
    for cases in fixture["cases"].as_object().unwrap().values() {
        for case in cases.as_array().unwrap() {
            roundtrip(case);
            count += 1;
        }
    }
    assert_eq!(count, 113);
    replay_client(&fixture).await;
}

async fn replay_client(f: &Value) {
    let pending = find(f, "stale-heartbeat", "pending");
    let claim = find(f, "stale-heartbeat", "claim");
    let renewal = find(f, "stale-heartbeat", "heartbeat-renewal");
    let attempt = body(claim, "response_bytes");
    let now = claim["now_ms"].as_u64().unwrap();
    let owned = |method| wire::owned(method, "run-a", attempt["token"].as_str().unwrap());
    let initial = || {
        vec![
            (wire::request("pending"), answer(pending)),
            (wire::claim("run-a", "claimant-a"), answer(claim)),
        ]
    };

    // Time spent waiting for another check-in or an RPC consumes the original
    // wall-clock budgets; converting them to monotonic deadlines cannot renew them.
    let script = Script::new(initial());
    let client = session(script.clone(), "claimant-a");
    let lock = client.state.lock().await;
    let waiting = {
        let client = client.clone();
        tokio::spawn(async move { client.check_in_at("host", None, now).await.unwrap() })
    };
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_secs(10)).await;
    drop(lock);
    assert_eq!(waiting.await.unwrap()["kind"], "run");
    let state = client.state.lock().await;
    let active = state.active.as_ref().unwrap();
    assert_eq!(
        active.deadline.duration_since(Instant::now()),
        Duration::from_secs(1190)
    );
    assert_eq!(
        active.lease_deadline.duration_since(Instant::now()),
        Duration::from_secs(590)
    );
    drop(state);
    script.done();

    // Replay both recorded claim orders through two independent clients. Magic
    // Context's atomic claim transaction permits only the first caller to win.
    // The winning response alone can produce a run command; no child is opened
    // by polling or by the losing claimant.
    for (first, second) in [("a", "b"), ("b", "a")] {
        let mut winners = 0;
        for claimant in [first, second] {
            let name = format!("claimant-{claimant}");
            let case = find(
                f,
                "race-orderings",
                &format!("claimant-{first}-first-{name}"),
            );
            let script = Script::new(vec![
                (wire::request("pending"), answer(pending)),
                (wire::claim("run-a", &name), answer(case)),
            ]);
            let client = session(script.clone(), &name);
            let command = client.check_in_at("host", None, now).await.unwrap();
            if command["kind"] == "run" {
                winners += 1;
            } else {
                assert_eq!(command["kind"], "wait");
                assert!(client.journal.unfinished("binding").unwrap().is_none());
            }
            script.done();
        }
        assert_eq!(winners, 1);
    }

    for (group, refusal_id, complete) in [
        ("stale-heartbeat", "stale-token-refused", false),
        (
            "session-scope",
            "opencode-cross-session-historian.heartbeat",
            false,
        ),
        (
            "session-scope",
            "opencode-cross-session-historian.complete",
            true,
        ),
    ] {
        let mut steps = initial();
        if complete {
            steps.push((owned("heartbeat"), answer(renewal)));
            let report: wire::Report = serde_json::from_value(
                json!({"output":{"text":"<compartments/>","length_capped":false},"invocations":[]}),
            )
            .unwrap();
            steps.push((
                wire::complete("run-a", attempt["token"].as_str().unwrap(), &report).unwrap(),
                answer(find(f, group, refusal_id)),
            ));
        } else {
            steps.push((owned("heartbeat"), answer(find(f, group, refusal_id))));
        }
        if group == "session-scope" {
            steps.push((wire::request("pending"), answer(pending)));
        }
        let script = Script::new(steps);
        let client = session(script.clone(), "claimant-a");
        let claimed = start(&client, now).await;
        let event = if complete {
            Some(Event::Result { identity: id(&claimed), report: serde_json::from_value(json!({"output":{"text":"<compartments/>","length_capped":false},"invocations":[]})).unwrap(), retired: true })
        } else {
            client.state.lock().await.active.as_mut().unwrap().heartbeat = Instant::now();
            None
        };
        let command = client.check_in_at("host", event, now).await.unwrap();
        assert_eq!(
            command["kind"], "retire",
            "{refusal_id} must terminate the attempt"
        );
        assert_eq!(command["child_id"], "child");
        // A terminal refusal must not retry either heartbeat or completion.
        assert_eq!(
            client.check_in_at("host", None, now).await.unwrap()["kind"],
            "retire"
        );
        client
            .check_in_at(
                "host",
                Some(Event::Retired {
                    identity: id(&claimed),
                }),
                now,
            )
            .await
            .unwrap();
        assert!(client.journal.unfinished("binding").unwrap().is_none());
        if group == "session-scope" {
            tokio::time::advance(Duration::from_secs(2)).await;
            assert_eq!(
                client.check_in_at("host", None, now).await.unwrap()["kind"],
                "wait"
            );
        }
        script.done();
    }

    let mut steps = initial();
    steps.push((owned("heartbeat"), answer(renewal)));
    let report: wire::Report = serde_json::from_value(
        json!({"output":{"text":"<compartments/>","length_capped":false},"invocations":[]}),
    )
    .unwrap();
    steps.push((
        wire::complete("run-a", attempt["token"].as_str().unwrap(), &report).unwrap(),
        answer(find(f, "stale-complete", "valid-complete")),
    ));
    let script = Script::new(steps);
    let client = session(script.clone(), "claimant-a");
    let claimed = start(&client, now).await;
    let command = client
        .check_in_at(
            "host",
            Some(Event::Result {
                identity: id(&claimed),
                report,
                retired: true,
            }),
            now,
        )
        .await
        .unwrap();
    assert_eq!(command["kind"], "wait");
    assert!(client.journal.unfinished("binding").unwrap().is_none());
    script.done();

    let reclaimed = body(
        find(f, "stale-heartbeat", "expired-claim-reclaimed"),
        "response_bytes",
    );
    assert_eq!(reclaimed["attempt"], 2);
    assert_ne!(reclaimed["token"], attempt["token"]);
    let mut foreign = body(pending, "response_bytes");
    foreign["runs"][0]["session_id"] = json!("session-b");
    foreign["runs"][0]["run_id"] = json!("run-sibling");
    let script = Script::new(vec![(
        wire::request("pending"),
        Reply::Answer(wire::encode(&foreign).unwrap()),
    )]);
    assert_eq!(
        session(script.clone(), "claimant-a")
            .check_in_at("host", None, now)
            .await
            .unwrap()["kind"],
        "wait"
    );
    script.done();

    let script = Script::new(vec![(
        wire::request("pending"),
        answer(find(f, "paused", "disabled-no-queued-work")),
    )]);
    assert_eq!(
        session(script.clone(), "claimant-a")
            .check_in_at("host", None, now)
            .await
            .unwrap()["kind"],
        "wait"
    );
    script.done();
    for case in f["cases"]["admission"].as_array().unwrap() {
        let script = Script::new(vec![(wire::request("pending"), answer(case))]);
        assert_eq!(
            session(script.clone(), "claimant-a")
                .check_in_at("host", None, now)
                .await
                .unwrap()["kind"],
            "wait"
        );
        script.done();
    }
}

#[test]
fn frozen_defaults_caps_and_refusal_taxonomy() {
    for refusal in [
        "unknown_run",
        "not_pending",
        "already_claimed",
        "not_claimed",
        "superseded_token",
        "already_reported",
        "run_expired",
        "stage_identity_mismatch",
    ] {
        let response = json!({"ok":false,"refusal":refusal});
        let decoded = wire::decode(
            "historian.complete",
            false,
            &wire::encode(&response).unwrap(),
        )
        .unwrap();
        assert!(matches!(decoded, wire::Response::Refused { .. }));
        assert_eq!(serde_json::to_value(decoded).unwrap(), response);
    }
    for code in [
        "host_lane_requires_harness_module",
        "host_lane_scope_missing",
        "route_unbound",
        "bad_request",
        "invalid_params",
        "store_load_failed",
        "store_write_failed",
    ] {
        let response = json!({"code":code,"message":"error"});
        assert!(matches!(
            wire::decode("historian.pending", true, &wire::encode(&response).unwrap()).unwrap(),
            wire::Response::Error(_)
        ));
        assert!(wire::decode(
            "historian.pending",
            false,
            &wire::encode(&response).unwrap()
        )
        .is_err());
    }
    let report: wire::Report = serde_json::from_value(json!({"output":{"text":"café\r\n"}, "invocations":[{"invalid":true},{"provider_id":null,"model_id":null,"started_at":1,"ended_at":2,"status":"empty"}]})).unwrap();
    assert!(report.valid());
    assert!(!report.output.as_ref().unwrap().length_capped);
    assert_eq!(report.invocations.len(), 1);
    assert_eq!(report.invocations[0].input_tokens, 0);
    let error: wire::Report = serde_json::from_value(json!({"error":{}})).unwrap();
    assert_eq!(error.error.as_ref().unwrap().code, "host_runner_error");
    assert_eq!(
        error.error.as_ref().unwrap().message,
        "host runner reported a failure with no message"
    );
    assert!(wire::identity_valid(&"é".repeat(256)));
    assert!(!wire::identity_valid(&"é".repeat(257)));
    assert!(!wire::identity_valid(" \t"));
    let mut oversize = report;
    oversize.output.as_mut().unwrap().text = "x".repeat(wire::MAX_BYTES + 1);
    assert!(!oversize.valid());
    assert!(wire::encode(&json!({"text":oversize.output.unwrap().text})).is_err());
}
