//! Handing waiting calls back on the person's steer (llm-runner `call_yield`) or a marked
//! sender's urgent message (`notice_yield`), and stopping everything a session runs
//! (`stop_all`), on OpenCode 2 and Pi heads.
use crate::runner::stand_in::{binding_as, fixture, owner, Fixture};
use crate::runner::*;
use cortexkit_role_llm_runner::delivery_order::PlanSender;
use cortexkit_role_llm_runner::errors;
use serde_json::json;
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;
use subc_protocol::Principal;

/// Core's worker plan with a third tool provider, `magic-context`, naming `app` as the
/// sender that carries the person's own messages (with the `interrupt` grant an app's
/// Stop has) and `peer`, another module that may send. Both may start a run, which a
/// `steer` string needs (it falls back to starting one when the session is idle).
fn person_plan() -> Value {
    let mut plan = crate::runner::tests::worker_plan();
    plan["senders"] = json!([
        PlanSender::new("app")
            .with_person()
            .with_interrupt()
            .with_idle_start(),
        PlanSender::new("peer").with_idle_start(),
    ]);
    plan["tool_items"]
        .as_array_mut()
        .unwrap()
        .push(json!({"provider": "magic-context", "preset": "worker", "params": {}}));
    let providers = plan["composition"]["providers"].as_array_mut().unwrap();
    providers.push(json!({"provider": "magic-context",
        "tools": [{"name": "ctx_search", "capabilities": ["magic-context:ctx.search/v1"]}]}));
    // A composition lists its providers in name order.
    providers.sort_by(|a, b| a["provider"].as_str().cmp(&b["provider"].as_str()));
    plan["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &plan["composition"]
    )
    .unwrap());
    plan
}

/// A plan's `person` mark belongs to `call_yield`: OpenCode 2, Pi and Claude Code heads
/// take it, and a runner without the group refuses the member by its indexed name, even
/// `false`.
#[test]
fn only_a_runner_declaring_call_yield_takes_the_person_mark() {
    let marked = json!({"senders": [{"module": "peer"}, {"module": "app", "person": true}]});
    for groups in [GROUPS_OPENCODE2, GROUPS_PI, GROUPS_CLAUDE_CODE] {
        let senders = delivery::validate_senders(marked.as_object().unwrap(), groups).unwrap();
        assert!(!senders[0].person && senders[1].person);
    }
    for groups in [GROUPS] {
        for person in [true, false] {
            let plan =
                json!({"senders": [{"module": "peer"}, {"module": "app", "person": person}]});
            let refusal =
                delivery::validate_senders(plan.as_object().unwrap(), groups).unwrap_err();
            assert_eq!(refusal.code, errors::INVALID_PARAMS);
            assert_eq!(
                refusal.detail,
                Some(json!({"field": "plan.senders[1].person"}))
            );
        }
    }
}

/// Only the person's own steer hands back: a send from the sender the plan marks
/// `person`, without the `notice` mark or words spoken for an agent, that steers first.
/// A queued message, a list starting with another mode, a notice, relayed words and a
/// peer's steer never do, nor anything on a runner without `call_yield`.
#[test]
fn only_the_persons_own_steer_hands_back() {
    let senders = vec![
        PlanSender::new("app").with_person(),
        PlanSender::new("peer"),
    ];
    let steer = |binding: &Binding, send: Value, groups: &[&str]| {
        delivery::person_steer(binding, &senders, send.as_object().unwrap(), groups)
    };
    let app = binding_as("app");
    for (send, hands_back) in [
        (json!({"delivery": "steer"}), true),
        (json!({"delivery": ["steer", "tool_result"]}), true),
        (json!({"delivery": "steer", "notice": false}), true),
        (json!({"delivery": "queue"}), false),
        (json!({}), false),
        (json!({"delivery": ["tool_result", "steer"]}), false),
        (json!({"delivery": "steer", "notice": true}), false),
        (
            json!({"delivery": "steer", "speaks_for": {"agent_id": "agent"}}),
            false,
        ),
    ] {
        assert_eq!(
            steer(&app, send.clone(), GROUPS_OPENCODE2),
            hands_back,
            "{send}"
        );
        assert_eq!(steer(&app, send.clone(), GROUPS_PI), hands_back, "{send}");
    }
    assert!(!steer(
        &binding_as("peer"),
        json!({"delivery": "steer"}),
        GROUPS_OPENCODE2
    ));
    assert!(!steer(&app, json!({"delivery": "steer"}), GROUPS));
    assert!(steer(
        &app,
        json!({"delivery": "steer"}),
        GROUPS_CLAUDE_CODE
    ));
}

/// A route that records the hand-backs a provider is asked for and agrees to each. The call
/// it stands for stays listed, because no request of it ever ends.
#[derive(Default)]
struct Yields(std::sync::Mutex<Vec<Value>>);

#[async_trait::async_trait]
impl crate::native_tools::Route for Yields {
    async fn request(
        &self,
        body: Value,
        _: Duration,
    ) -> Result<Value, crate::native_tools::Outcome> {
        self.0.lock().unwrap().push(body);
        Ok(json!({"answer": "accepted"}))
    }
    async fn close(&self) {}
}

/// The person's steer, once stored, asks the provider of each call the session waits on
/// to hand it back; any other send leaves the calls alone.
#[tokio::test]
async fn a_stored_person_steer_asks_the_waiting_calls_to_hand_back() {
    let f = fixture();
    let first = f
        .call(
            &owner(),
            "session.send",
            json!({"prompt": "work on it", "send_id": "first", "plan": person_plan()}),
        )
        .await
        .unwrap();
    assert!(!first["run_id"].is_null(), "{first}");
    f.provider
        .call_yield
        .lock()
        .unwrap()
        .insert("prefrontal-core".into());
    let session = f
        .runner
        .session(&owner().session_ref().unwrap())
        .unwrap()
        .unwrap();
    let provider = f.runner.plan_provider().unwrap();
    let route = Arc::new(Yields::default());
    let asked = || route.0.lock().unwrap().len();
    let mut listed = Some(crate::native_tools::list_waiting_for_test(
        &provider,
        &session.host.as_ref().unwrap().id.0,
        "prefrontal-core",
        "msg_1/call_1",
        route.clone(),
    ));
    for (sender, send) in [
        // A list that doesn't steer first keeps its meaning: it waits for a tool result.
        (
            "app",
            json!({"prompt": "later", "send_id": "riding",
            "delivery": ["tool_result", "steer"]}),
        ),
        (
            "app",
            json!({"prompt": "fyi", "send_id": "noted", "delivery": "steer", "notice": true}),
        ),
        (
            "peer",
            json!({"prompt": "peer says", "send_id": "peer", "delivery": "steer"}),
        ),
    ] {
        f.call(&binding_as(sender), "session.send", send)
            .await
            .unwrap();
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        asked(),
        0,
        "a send that isn't the person's steer asked for a hand-back"
    );
    f.call(
        &binding_as("app"),
        "session.send",
        json!({"prompt": "stop and look at this", "send_id": "person", "delivery": "steer"}),
    )
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while asked() == 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the person's steer asked nothing");
    assert_eq!(
        route.0.lock().unwrap()[0],
        json!({"name": "tool.yield",
            "arguments": {"call_key": "msg_1/call_1", "reason": "person_message"}})
    );
    listed.take();
}

#[tokio::test]
async fn calls_listed_after_a_person_steers_are_asked_only_while_a_steer_is_pending() {
    let f = fixture();
    f.call(
        &owner(),
        "session.send",
        json!({"prompt": "work on it", "send_id": "first", "plan": person_plan()}),
    )
    .await
    .unwrap();
    f.provider
        .call_yield
        .lock()
        .unwrap()
        .insert("prefrontal-core".into());
    let session = f.host.only();
    let provider = f.runner.plan_provider().unwrap();
    let route = Arc::new(Yields::default());
    let list = |key| {
        crate::native_tools::list_waiting_for_test(
            &provider,
            &session,
            "prefrontal-core",
            key,
            route.clone(),
        )
    };
    for send_id in ["person-one", "person-two"] {
        *f.host.inbox_next_steer.lock().unwrap() = true;
        f.call(
            &binding_as("app"),
            "session.send",
            json!({"prompt": send_id, "send_id": send_id, "delivery": "steer"}),
        )
        .await
        .unwrap();
    }
    assert!(route.0.lock().unwrap().is_empty());
    let check_ask = async |key: &str, index: usize| {
        assert_eq!(
            until("the late call was never asked to hand back", 5, || {
                route.0.lock().unwrap().get(index).cloned()
            })
            .await,
            json!({"name": "tool.yield",
                "arguments": {"call_key": key, "reason": "person_message"}}),
        );
    };
    let first = list("msg_1/call_1");
    check_ask("msg_1/call_1", 0).await;
    drop(first);

    f.host.answer(&session, "the first steer can go in now");
    let second = list("msg_2/call_2");
    check_ask("msg_2/call_2", 1).await;
    drop(second);

    f.host.answer(&session, "the last steer can go in now");
    let _after = list("msg_3/call_3");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(route.0.lock().unwrap().len(), 2, "both steers have landed");
}

/// [`person_plan`] with the owner's own sender entry, prefrontal-core's, marked `yields`
/// (llm-runner `notice_yield`): its urgent messages may hand the waiting calls back.
fn urgent_plan() -> Value {
    let mut plan = person_plan();
    plan["senders"]
        .as_array_mut()
        .unwrap()
        .push(json!(PlanSender::new("prefrontal-core").with_yields()));
    plan
}

/// On heads declaring `notice_yield`, a scope owner can mark any sender entry. Without
/// a scope owner or without the group, even `yields: false` is refused by field name.
#[test]
fn scoped_plans_on_heads_declaring_notice_yield_accept_marks_on_any_sender() {
    let owner = Principal::Reserved {
        module_id: "prefrontal-core".into(),
    };
    let refused_at = |field: &str| Some(json!({ "field": field }));
    for groups in [GROUPS_OPENCODE2, GROUPS_PI, GROUPS_CLAUDE_CODE] {
        for (unmarked, marked) in [("peer", "prefrontal-core"), ("prefrontal-core", "peer")] {
            for yields in [true, false] {
                let plan = json!({"senders": [{"module": unmarked},
                    {"module": marked, "yields": yields}]});
                let plan = plan.as_object().unwrap();
                delivery::check_yields_owner(plan, groups, Some(&owner)).unwrap();
                let senders = delivery::validate_senders(plan, groups).unwrap();
                assert!(!senders[0].yields);
                assert_eq!(senders[1].yields, yields);
                let unscoped = delivery::check_yields_owner(plan, groups, None).unwrap_err();
                assert_eq!(unscoped.code, errors::INVALID_PARAMS);
                assert_eq!(unscoped.detail, refused_at("plan.senders[1].yields"));
            }
        }
    }
    for groups in [GROUPS] {
        for yields in [true, false] {
            let plan = json!({"senders": [{"module": "prefrontal-core", "yields": yields}]});
            let refusal =
                delivery::validate_senders(plan.as_object().unwrap(), groups).unwrap_err();
            assert_eq!(refusal.code, errors::INVALID_PARAMS);
            assert_eq!(refusal.detail, refused_at("plan.senders[0].yields"));
        }
    }
}

/// A first send stores the scope owner's `yields` grant to another module.
#[tokio::test]
async fn a_first_send_stores_the_non_owner_yields_grant() {
    let f = fixture();
    let mut plan = person_plan();
    plan["senders"][1]["yields"] = json!(true);
    f.call(
        &owner(),
        "session.send",
        json!({"prompt": "work on it", "send_id": "first", "plan": plan}),
    )
    .await
    .unwrap();
    assert_stored_yields_grant(&f, "peer");
}

/// A head started from its host stores the same grant as one started by a first send.
#[tokio::test]
async fn a_host_started_head_stores_the_non_owner_yields_grant() {
    let f = fixture();
    let mut plan = person_plan();
    plan["senders"][1]["yields"] = json!(true);
    f.call(
        &owner(),
        HOST_START_EXTENSION,
        json!({"send_id": "start", "plan": plan,
            "model": {"provider": "anthropic", "model": "claude-opus-5-5"}}),
    )
    .await
    .unwrap();
    assert_stored_yields_grant(&f, "peer");
}

fn assert_stored_yields_grant(f: &Fixture, module: &str) {
    let session = f
        .runner
        .session(&owner().session_ref().unwrap())
        .unwrap()
        .unwrap();
    assert!(
        session
            .senders
            .iter()
            .any(|s| s.module == module && s.yields),
        "no yields grant for {module} in {:?}",
        session.senders
    );
}

/// The scope owner can grant `yields` to both itself and another module on refresh.
#[tokio::test]
async fn a_refresh_stores_the_owner_and_non_owner_yields_grants() {
    let f = fixture();
    let reference = owner().session_ref().unwrap();
    started(&f).await;
    f.host.answer(&f.host.only(), "done");
    f.observe(&reference).await;
    let mut plan = urgent_plan();
    plan["senders"][1]["yields"] = json!(true);
    let accepted = f
        .call(
            &owner(),
            "session.refresh",
            json!({"plan": plan, "policy": "immediately", "generation": 1}),
        )
        .await
        .unwrap();
    assert_eq!(accepted["accepted_generation"], 1, "{accepted}");
    assert_stored_yields_grant(&f, "peer");
    assert_stored_yields_grant(&f, "prefrontal-core");
}

/// Send `send` as `sender` and check it is refused naming `yield`, with nothing written.
async fn refused_yield(f: &Fixture, sender: &str, send: Value) {
    let before = writes(f);
    let refusal = f
        .call(&binding_as(sender), "session.send", send.clone())
        .await
        .unwrap_err();
    assert_eq!(refusal.code, errors::INVALID_PARAMS, "{sender}: {send}");
    assert_eq!(
        refusal.detail,
        Some(json!({"field": "yield"})),
        "{sender}: {send}"
    );
    assert_eq!(writes(f), before, "{sender}: {send}");
}

/// An urgent send (`yield: true`) delivered as `delivery`, or with no delivery when it is
/// null.
fn urgent(delivery: Value) -> Value {
    let mut send = json!({"prompt": "urgent", "send_id": "urgent", "yield": true});
    if !delivery.is_null() {
        send["delivery"] = delivery;
    }
    send
}

/// `yield: true` is taken only from the sender entry the plan marks `yields`, steering
/// first. From an unmarked sender (a peer, the person's own sender, or the owner under a
/// plan that doesn't mark it), with any other delivery, or not a boolean, it is refused
/// naming `yield` before anything is written.
#[tokio::test]
async fn only_a_marked_senders_steer_may_carry_yield() {
    // Under a plan marking nobody, not even the owner may.
    let unmarked = fixture();
    started(&unmarked).await;
    refused_yield(&unmarked, "prefrontal-core", urgent(json!("steer"))).await;
    let f = fixture();
    f.call(
        &owner(),
        "session.send",
        json!({"prompt": "work on it", "send_id": "first", "plan": urgent_plan()}),
    )
    .await
    .unwrap();
    refused_yield(&f, "peer", urgent(json!("steer"))).await;
    refused_yield(&f, "app", urgent(json!("steer"))).await;
    for delivery in [
        Value::Null,
        json!("queue"),
        json!("interrupt"),
        json!(["tool_result", "steer"]),
        json!(["idle_start", "steer"]),
    ] {
        refused_yield(&f, "prefrontal-core", urgent(delivery)).await;
    }
    let mut malformed = urgent(json!("steer"));
    malformed["yield"] = json!("true");
    refused_yield(&f, "prefrontal-core", malformed).await;
}

/// An urgent steer by the attested non-owner that the plan marks hands back a waiting call.
#[tokio::test]
async fn a_marked_non_owner_senders_urgent_steer_hands_back_a_waiting_call() {
    let f = fixture();
    let mut plan = person_plan();
    plan["senders"][1]["yields"] = json!(true);
    f.call(
        &owner(),
        "session.send",
        json!({"prompt": "work on it", "send_id": "first", "plan": plan}),
    )
    .await
    .unwrap();
    f.provider
        .call_yield
        .lock()
        .unwrap()
        .insert("prefrontal-core".into());
    let host = f.host.only();
    let provider = f.runner.plan_provider().unwrap();
    let route = Arc::new(Yields::default());
    let key = "msg_1/call_1";
    let _listed = crate::native_tools::list_waiting_for_test(
        &provider,
        &host,
        "prefrontal-core",
        key,
        route.clone(),
    );
    f.call(
        &binding_as("peer"),
        "session.send",
        urgent(json!(["steer"])),
    )
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while route.0.lock().unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the marked sender's urgent steer did not ask for a hand-back");
    assert_eq!(
        route.0.lock().unwrap().as_slice(),
        [json!({"name": "tool.yield", "arguments": {"call_key": key, "reason": "urgent_notice"}})]
    );
}

/// The owner's urgent steer, once stored, asks the provider of each call the session waits
/// on to hand it back with reason `urgent_notice`, also when it is marked a notice or
/// carries words spoken for an agent. A call already asked is never asked again, by a
/// later urgent message or by the person's steer.
#[tokio::test]
async fn the_owners_urgent_steer_hands_back_the_waiting_calls_whatever_its_marks() {
    let f = fixture();
    f.call(
        &owner(),
        "session.send",
        json!({"prompt": "work on it", "send_id": "first", "plan": urgent_plan()}),
    )
    .await
    .unwrap();
    f.provider
        .call_yield
        .lock()
        .unwrap()
        .insert("prefrontal-core".into());
    let session = f
        .runner
        .session(&owner().session_ref().unwrap())
        .unwrap()
        .unwrap();
    let host = session.host.as_ref().unwrap().id.0.clone();
    let provider = f.runner.plan_provider().unwrap();
    let route = Arc::new(Yields::default());
    let asked = || route.0.lock().unwrap().clone();
    let mut listed = Vec::new();
    for (n, marks) in [
        json!({}),
        json!({"notice": true}),
        json!({"speaks_for": {"agent_id": "agent"}}),
    ]
    .into_iter()
    .enumerate()
    {
        let key = format!("msg_1/call_{n}");
        listed.push(crate::native_tools::list_waiting_for_test(
            &provider,
            &host,
            "prefrontal-core",
            &key,
            route.clone(),
        ));
        let mut send = json!({"prompt": format!("urgent {n}"), "send_id": format!("urgent-{n}"),
            "delivery": "steer", "yield": true});
        send.as_object_mut()
            .unwrap()
            .extend(marks.as_object().unwrap().clone());
        f.call(&owner(), "session.send", send).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while asked().len() <= n {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("the urgent steer marked {marks} asked nothing"));
        assert_eq!(
            asked()[n],
            json!({"name": "tool.yield",
                "arguments": {"call_key": key, "reason": "urgent_notice"}}),
            "{marks}"
        );
    }
    f.call(
        &binding_as("app"),
        "session.send",
        json!({"prompt": "and look at this", "send_id": "person", "delivery": "steer"}),
    )
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(asked().len(), 3, "a call was asked again: {:?}", asked());
    drop(listed);
}

/// With no run going, the owner's urgent steer is an ordinary steer: it starts a run as a
/// steer to an idle session does, and asks no provider to hand anything back.
#[tokio::test]
async fn with_no_run_the_owners_urgent_steer_is_an_ordinary_steer() {
    let f = fixture();
    let reference = owner().session_ref().unwrap();
    let first = f
        .call(
            &owner(),
            "session.send",
            json!({"prompt": "work on it", "send_id": "first", "plan": urgent_plan()}),
        )
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.host.answer(&f.host.only(), "done");
    f.observe(&reference).await;
    f.provider
        .call_yield
        .lock()
        .unwrap()
        .insert("prefrontal-core".into());
    let reply = f
        .call(
            &owner(),
            "session.send",
            json!({"prompt": "urgent while idle", "send_id": "urgent",
                "delivery": "steer", "yield": true}),
        )
        .await
        .unwrap();
    assert_eq!(reply["state"], "pending", "{reply}");
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let status = f
        .call(
            &owner(),
            "session.send_status",
            json!({"send_id": "urgent"}),
        )
        .await
        .unwrap();
    assert_eq!(status["state"], "active", "{status}");
    assert_eq!(status["run_id"], reply["run_id"]);
    assert!(
        !reply["run_id"].is_null() && reply["run_id"] != first["run_id"],
        "{reply}"
    );
    assert!(
        f.host.session(|s| s
            .rows
            .iter()
            .any(|row| row.to_string().contains("urgent while idle"))),
        "the host holds no message with the steer"
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !f.provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|(_, body)| body["name"] == "tool.yield"),
        "an idle session's urgent steer asked for a hand-back"
    );
}

/// How the plan's providers answer `tool.stop_session`: one stopped a background command;
/// another paused a consult, couldn't stop a worker, and left two items out. The notes
/// provider doesn't serve the op.
fn answering(f: &Fixture) {
    f.provider
        .stop_session
        .lock()
        .unwrap()
        .extend(["aft".to_owned(), "prefrontal-core".to_owned()]);
    let mut replies = f.provider.stop_replies.lock().unwrap();
    replies.insert(
        "aft".into(),
        json!({"items": [{"kind": "shell", "id": "task-7", "label": "Workspace tests",
            "outcome": "stopped"}]}),
    );
    replies.insert(
        "prefrontal-core".into(),
        json!({"items": [
            {"kind": "consult", "id": "consult-2", "label": "Asking the reviewer",
                "outcome": "paused"},
            // Unknown members pass through as the provider wrote them.
            {"kind": "worker", "id": "worker-3", "label": "Refactor worker",
                "outcome": "could_not_stop", "reason": "finishing_a_commit", "progress": 0.9},
        ], "more": 2}),
    );
}

/// Start the session's first turn, with the person plan, and answer its run id.
async fn started(f: &Fixture) -> Value {
    let reply = f
        .call(
            &owner(),
            "session.send",
            json!({"prompt": "work on it", "send_id": "first", "plan": person_plan()}),
        )
        .await
        .unwrap();
    assert!(!reply["run_id"].is_null(), "{reply}");
    f.handover_finished(&owner().session_ref().unwrap()).await;
    f.observe(&owner().session_ref().unwrap()).await;
    reply["run_id"].clone()
}

/// The stop requests that reached the providers, as `(provider, request)`.
fn stop_requests(f: &Fixture) -> Vec<(String, Value)> {
    f.provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, body)| body["name"] == "tool.stop_session")
        .cloned()
        .collect()
}

/// The published sample `name` of `test-vectors/runner-stop-all-v1`. With
/// `THALAMUS_WRITE_STOP_ALL_SAMPLES` set, `sample` is written as it instead: only to
/// publish a new set, never to change this one, which apps pin.
fn published(name: &str, sample: &Value) -> Value {
    let path = std::path::Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../thalamus-harness-module"
    ))
    .join("test-vectors/runner-stop-all-v1")
    .join(format!("{name}.json"));
    if std::env::var_os("THALAMUS_WRITE_STOP_ALL_SAMPLES").is_some() {
        std::fs::write(&path, serde_json::to_string_pretty(sample).unwrap() + "\n").unwrap();
    }
    serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap()
}

/// `session.stop_all` from the app's interrupt-granted sender ends the running turn as
/// Stop does, then asks each tool provider of the plan, once, on the session's own route,
/// to stop its work. Each provider's reply is passed through unchanged, a paused consult
/// and unknown members included; a provider without `stop-session/v1` is reported as
/// `not_declared`. The reply is the published `full` sample.
#[tokio::test]
async fn stop_all_ends_the_turn_and_answers_each_providers_stop() {
    let f = fixture();
    let run_id = started(&f).await;
    answering(&f);
    let request = json!({"request_id": "stop-1"});
    let reply = f
        .call(&binding_as("app"), "session.stop_all", request.clone())
        .await
        .unwrap();
    let status = f
        .call(&owner(), "run.status", json!({"run_id": run_id}))
        .await
        .unwrap();
    assert_eq!(status["state"], "cancelled", "{status}");
    let sample = json!({"request": request, "reply": reply});
    assert_eq!(sample, published("full", &sample));
    assert_eq!(
        stop_requests(&f),
        vec![
            (
                "aft".to_owned(),
                json!({"name": "tool.stop_session", "arguments": {"request_id": "stop-1"}})
            ),
            (
                "prefrontal-core".to_owned(),
                json!({"name": "tool.stop_session", "arguments": {"request_id": "stop-1"}})
            ),
        ]
    );
    // Each was asked on a route bound for this session.
    let session = f
        .runner
        .session(&owner().session_ref().unwrap())
        .unwrap()
        .unwrap();
    let bound = session.session_bind().identity.session;
    let opened = f.provider.opened.lock().unwrap().clone();
    for provider in ["aft", "prefrontal-core"] {
        assert!(
            opened
                .iter()
                .any(|(module, bind, _)| module == provider && bind.as_deref() == Some(&bound)),
            "{provider} was not asked on the session's route: {opened:?}"
        );
    }
}

/// The work of a session can run on other computers, too. Each computer that the plan names is
/// asked under the name it has there, beside this computer's provider of the same name; one that
/// isn't connected is unreachable, and isn't waited for.
#[tokio::test]
async fn stop_all_asks_the_providers_on_the_plans_other_computers() {
    use cortexkit_role_llm_runner::tool_routes::{RouteValue, ToolRoutes};
    const WORKSTATION: &str = "fed:0123456789abcdef0123456789abcdef:aft";
    const LAPTOP: &str = "fed:abcdef0123456789abcdef0123456789:aft";
    let f = fixture();
    let mut plan = person_plan();
    let items = plan["tool_items"].as_array_mut().unwrap();
    let aft = items
        .iter_mut()
        .find(|item| item["provider"] == "aft")
        .unwrap();
    aft["routes"] = json!(ToolRoutes::new(
        "machine",
        "Computer to run on.",
        vec![
            RouteValue::new("here", "aft"),
            RouteValue::new("Workstation", WORKSTATION),
            RouteValue::new("Laptop", LAPTOP),
        ],
    ));
    // Only tools that their provider marks for it can run on another computer.
    let remote = &f.provider.remote_tools;
    remote.lock().unwrap().insert(("aft".into(), "bash".into()));
    let send = json!({"prompt": "work on it", "send_id": "first", "plan": plan});
    let sent = f.call(&owner(), "session.send", send).await.unwrap();
    assert!(!sent["run_id"].is_null(), "{sent}");
    f.handover_finished(&owner().session_ref().unwrap()).await;
    answering(&f);
    f.provider
        .modules
        .lock()
        .unwrap()
        .insert(WORKSTATION.into());
    let serves = &f.provider.stop_session;
    serves.lock().unwrap().insert(WORKSTATION.into());
    let build = json!({"kind": "shell", "id": "task-9", "label": "Build", "outcome": "stopped"});
    let replies = &f.provider.stop_replies;
    replies
        .lock()
        .unwrap()
        .insert(WORKSTATION.into(), json!({"items": [build]}));
    let begun = std::time::Instant::now();
    let reply = f
        .call(
            &binding_as("app"),
            "session.stop_all",
            json!({"request_id": "stop-everywhere"}),
        )
        .await
        .unwrap();
    assert!(
        begun.elapsed() < Duration::from_secs(5),
        "an absent computer was waited for"
    );
    let entries: Vec<_> = reply["providers"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| {
            let word = |member: &str| entry[member].as_str().unwrap_or("-").to_owned();
            (word("provider"), word("peer"), word("outcome"))
        })
        .collect();
    let entry = |provider: &str, peer: &str, outcome: &str| {
        (provider.to_owned(), peer.to_owned(), outcome.to_owned())
    };
    assert_eq!(
        entries,
        [
            entry("aft", "-", "answered"),
            entry("aft", "Laptop", "unreachable"),
            entry("aft", "Workstation", "answered"),
            entry("magic-context", "-", "not_declared"),
            entry("prefrontal-core", "-", "answered"),
        ]
    );
    assert_eq!(reply["providers"][2]["items"], json!([build]));
    let asked: Vec<_> = stop_requests(&f)
        .into_iter()
        .map(|(module, _)| module)
        .collect();
    assert_eq!(
        asked.iter().filter(|module| *module == WORKSTATION).count(),
        1
    );
    assert!(!asked.iter().any(|module| module == LAPTOP), "{asked:?}");
}

/// A provider that doesn't answer within the one 15-second budget is reported
/// `no_answer`, and holds up neither the others nor the reply. The reply is the published
/// `partial` sample.
#[tokio::test]
async fn stop_all_reports_a_provider_that_doesnt_answer_in_time() {
    let f = fixture();
    started(&f).await;
    answering(&f);
    f.provider
        .stop_hangs
        .lock()
        .unwrap()
        .insert("prefrontal-core".into());
    let request = json!({"request_id": "stop-2"});
    let begun = std::time::Instant::now();
    let reply = f
        .call(&binding_as("app"), "session.stop_all", request.clone())
        .await
        .unwrap();
    let took = begun.elapsed();
    assert!(
        took < Duration::from_millis(cortexkit_role_llm_runner::stop_all::BUDGET_MS + 2_000),
        "the reply waited past the budget: {took:?}"
    );
    let sample = json!({"request": request, "reply": reply});
    assert_eq!(sample, published("partial", &sample));
}

/// A repeated request id is answered with the first reply, unchanged: no provider is
/// asked again, and a turn started since is not stopped. The pair is the published
/// `repeated-id` sample.
#[tokio::test]
async fn a_repeated_stop_all_answers_the_first_reply_without_stopping_anything_new() {
    let f = fixture();
    started(&f).await;
    answering(&f);
    let request = json!({"request_id": "stop-3"});
    let first = f
        .call(&binding_as("app"), "session.stop_all", request.clone())
        .await
        .unwrap();
    let asked = stop_requests(&f).len();
    // New work starts after the first request, and the providers would answer otherwise.
    f.provider.stop_replies.lock().unwrap().clear();
    let again = f
        .call(
            &owner(),
            "session.send",
            json!({"prompt": "new work", "send_id": "second"}),
        )
        .await
        .unwrap();
    assert!(!again["run_id"].is_null(), "{again}");
    let repeat = f
        .call(&binding_as("app"), "session.stop_all", request.clone())
        .await
        .unwrap();
    assert_eq!(repeat, first);
    assert_eq!(
        stop_requests(&f).len(),
        asked,
        "a repeat asked the providers again"
    );
    let status = f
        .call(&owner(), "run.status", json!({"run_id": again["run_id"]}))
        .await
        .unwrap();
    assert_eq!(
        status["state"], "active",
        "a repeat stopped the new turn: {status}"
    );
    let sample = json!({"request": request, "first_reply": first, "repeat_reply": repeat});
    assert_eq!(sample, published("repeated-id", &sample));
}

/// Wait until `done`, which something else brings about soon.
async fn soon(what: &str, done: impl Fn() -> bool) {
    let wait = async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), wait)
        .await
        .unwrap_or_else(|_| panic!("{what}"));
}

/// A provider stops whatever runs for the session when it is asked. So a message that waited
/// for the turn's end starts its own turn only once every provider has answered, and then by
/// itself; otherwise a slow provider would stop that turn's commands as well.
#[tokio::test]
async fn a_waiting_message_starts_its_turn_only_after_every_provider_has_answered() {
    let f = fixture();
    let reference = owner().session_ref().unwrap();
    started(&f).await;
    answering(&f);
    let hang = "prefrontal-core".to_owned();
    f.provider.stop_hangs.lock().unwrap().insert(hang.clone());
    let waiting = json!({"prompt": "and then this", "send_id": "second", "delivery": "queue"});
    f.call(&owner(), "session.send", waiting).await.unwrap();
    f.handover_finished(&reference).await;
    let taken = || {
        f.host.session(|s| {
            s.inbox.iter().any(|(_, _, text)| text == "and then this")
                || s.rows
                    .iter()
                    .any(|row| row.to_string().contains("and then this"))
        })
    };
    assert!(!taken(), "the turn still runs");
    let app = binding_as("app");
    let stop = f.call(
        &app,
        "session.stop_all",
        json!({"request_id": "stop-waits"}),
    );
    let meanwhile = async {
        soon("no provider was asked", || stop_requests(&f).len() == 2).await;
        for _ in 0..5 {
            f.observe(&reference).await;
        }
        assert!(
            !taken(),
            "the message went out before every provider had answered"
        );
        f.provider.stop_hangs.lock().unwrap().remove(&hang);
    };
    let (reply, ()) = tokio::join!(stop, meanwhile);
    assert_eq!(reply.unwrap()["providers"].as_array().unwrap().len(), 3);
    soon("the message never went out", taken).await;
}

/// The same request twice at a time: the second waits for the first and gets its reply. It
/// asks no provider, and ends no turn that has begun since.
#[tokio::test]
async fn a_stop_repeated_while_the_first_one_works_gets_the_first_ones_reply() {
    let f = fixture();
    let reference = owner().session_ref().unwrap();
    started(&f).await;
    answering(&f);
    let hang = "aft".to_owned();
    f.provider.stop_hangs.lock().unwrap().insert(hang.clone());
    let waiting = json!({"prompt": "and then this", "send_id": "second", "delivery": "queue"});
    f.call(&owner(), "session.send", waiting).await.unwrap();
    let app = binding_as("app");
    let request = json!({"request_id": "stop-twice"});
    let first = f.call(&app, "session.stop_all", request.clone());
    let second = async {
        soon("no provider was asked", || stop_requests(&f).len() == 2).await;
        let again = f.call(&app, "session.stop_all", request.clone());
        let release = async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            f.provider.stop_hangs.lock().unwrap().remove(&hang);
        };
        tokio::join!(again, release).0
    };
    let (first, second) = tokio::join!(first, second);
    assert_eq!(first.unwrap(), second.unwrap());
    assert_eq!(stop_requests(&f).len(), 2, "the providers were asked twice");
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    assert_eq!(
        f.host.session(|s| s.interrupts),
        1,
        "the turn since then was stopped, too"
    );
}

/// Every `session.stop_all` that reaches the op logs one line, target `runner`, naming
/// the session, the caller's attested principal, the run it ended and its answer. A
/// repeat answered from the first reply ends no run, and a refused request logs its
/// refusal's code. (A caller the session's admission refuses never reaches the op.)
#[tokio::test]
async fn every_stop_all_logs_the_run_it_ended_and_the_answer() {
    use crate::logging::tests::{fields, Lines};
    let f = fixture();
    let run_id = started(&f).await;
    answering(&f);
    let (lines, _guard) = Lines::of(&["session.stop_all"]);
    let app = binding_as("app");
    let request = json!({"request_id": "stop-log"});
    let reply = f
        .call(&app, "session.stop_all", request.clone())
        .await
        .unwrap();
    let repeat = f.call(&app, "session.stop_all", request).await.unwrap();
    let refusal = f
        .call(&app, "session.stop_all", json!({"request_id": ""}))
        .await
        .unwrap_err();
    assert_eq!(refusal.code, errors::INVALID_PARAMS);
    let session = owner().session_ref().unwrap();
    let caller = format!("{:?}", app.attested());
    let refused = format!("refused {}", refusal.code);
    let logged = lines.taken();
    assert_eq!(logged.len(), 3, "{logged:?}");
    assert!(
        logged.iter().all(|line| line.target == "runner"),
        "{logged:?}"
    );
    assert_eq!(
        logged[0].fields,
        fields(&[
            ("session", &session),
            ("caller", &caller),
            ("run_id", run_id.as_str().unwrap()),
            ("outcome", &reply.to_string()),
        ])
    );
    assert_eq!(
        logged[1].fields,
        fields(&[
            ("session", &session),
            ("caller", &caller),
            ("run_id", "-"),
            ("outcome", &repeat.to_string()),
        ])
    );
    assert_eq!(
        logged[2].fields,
        fields(&[
            ("session", &session),
            ("caller", &caller),
            ("run_id", "-"),
            ("outcome", &refused),
        ])
    );
}

/// The store's total change count, read so that reading it changes nothing.
fn writes(f: &Fixture) -> (u64, u64) {
    (
        f.store.with_conn(|conn| Ok(conn.total_changes())).unwrap(),
        f.store.with_conn(|conn| Ok(conn.total_changes())).unwrap(),
    )
}

/// `session.stop_all` is admitted as an immediate Stop is: the owner, or a sender the
/// plan grants `interrupt`. A sender the plan names without that grant, a module it
/// doesn't name, and the owner's own principal on a route a flow or run carries are
/// refused `scope_owner_mismatch` before anything is read or written, so the request id
/// stays unused.
#[tokio::test]
async fn stop_all_admits_the_owner_and_interrupt_senders_only() {
    let f = fixture();
    started(&f).await;
    answering(&f);
    let mut refused = vec![binding_as("peer"), binding_as("stranger")];
    for (flow_id, run_id) in [(Some("flow-1"), None), (None, Some("run-1"))] {
        let mut carried = owner();
        let attributes = &mut carried.stamp.as_mut().unwrap().attributes;
        attributes.flow_id = flow_id.map(str::to_owned);
        attributes.run_id = run_id.map(str::to_owned);
        refused.push(carried);
    }
    for binding in &refused {
        let before = writes(&f);
        let refusal = f
            .call(binding, "session.stop_all", json!({"request_id": "stop-4"}))
            .await
            .unwrap_err();
        assert_eq!(refusal.code, errors::SCOPE_OWNER_MISMATCH, "{binding:?}");
        assert_eq!(writes(&f), before, "a refused stop wrote: {binding:?}");
    }
    assert!(stop_requests(&f).is_empty());
    let reply = f
        .call(
            &binding_as("app"),
            "session.stop_all",
            json!({"request_id": "stop-4"}),
        )
        .await
        .unwrap();
    assert_eq!(reply["providers"][0]["outcome"], "answered", "{reply}");
    let owners = f
        .call(
            &owner(),
            "session.stop_all",
            json!({"request_id": "stop-5"}),
        )
        .await
        .unwrap();
    assert_eq!(owners["providers"][0]["outcome"], "answered", "{owners}");
}

/// A malformed request, or one naming a run outside the session, is refused naming the
/// field, and nothing is kept under its id: the same id is free for a good request.
#[tokio::test]
async fn a_bad_stop_all_is_refused_by_field_and_keeps_nothing() {
    let f = fixture();
    started(&f).await;
    answering(&f);
    for (params, field) in [
        (json!({"request_id": "stop-6", "at": "now"}), "at"),
        (json!({"request_id": "stop-6", "session": "s2"}), "session"),
        (json!({"request_id": ""}), "request_id"),
        (json!({}), "request_id"),
        (
            json!({"request_id": "stop-6", "run_id": "run-elsewhere"}),
            "run_id",
        ),
    ] {
        let refusal = f
            .call(&binding_as("app"), "session.stop_all", params.clone())
            .await
            .unwrap_err();
        assert_eq!(refusal.code, errors::INVALID_PARAMS, "{params}");
        assert_eq!(refusal.detail, Some(json!({"field": field})), "{params}");
    }
    assert!(stop_requests(&f).is_empty());
    f.call(
        &binding_as("app"),
        "session.stop_all",
        json!({"request_id": "stop-6"}),
    )
    .await
    .unwrap();
    assert_eq!(
        stop_requests(&f).len(),
        2,
        "the id was taken by a refused request"
    );
}

/// A call handed back before the module stopped still has its late result sent as a
/// notice once the module starts again: its record keeps that it was handed back, and
/// taking the module's calls up again at start waits on the provider's feed for it. That
/// only reads the feed; the call is never sent again. Once the notice is stored, the
/// record says so and the feed's entries for the call go.
#[tokio::test]
async fn a_handed_back_calls_result_reaches_the_session_after_a_restart() {
    let f = fixture();
    let reference = owner().session_ref().unwrap();
    let mut plan = person_plan();
    plan["senders"]
        .as_array_mut()
        .unwrap()
        .push(json!(PlanSender::new("aft").with_idle_start()));
    f.call(
        &owner(),
        "session.send",
        json!({"prompt": "work on it", "send_id": "first", "plan": plan}),
    )
    .await
    .unwrap();
    f.handover_finished(&reference).await;
    f.host.answer(&f.host.only(), "handed back, carrying on");
    f.observe(&reference).await;
    let session = f.runner.session(&reference).unwrap().unwrap();
    let scope = session.launch.scope.clone().unwrap();
    // An earlier run of the module sent the call, and its provider handed it back.
    let key = "msg_1/call_1";
    let carrier = crate::MODULE_ID;
    let record = store::tool_call_records::ToolCallRecord {
        tool_route: None,
        call_key: key.into(),
        tool_call_id: "call_1".into(),
        incarnation: "earlier".into(),
        provider: "aft".into(),
        tool: "bash".into(),
        schema_pin: "pin".into(),
        args_digest: "digest".into(),
        args: None,
        execution_mode: None,
        scope: serde_json::to_string(&scope).unwrap(),
        deadline_at: 1,
        state: store::tool_call_records::CallState::Dispatched,
        outcome: None,
        provider_key: key.into(),
        dispatches: 1,
        withdrawal: None,
        pre_tool: None,
    };
    assert!(f.runner.record_tool_call(&reference, &record).unwrap());
    let handed_back = crate::native_tools::HandedBack {
        call: cortexkit_role_llm_runner::call_yield::YieldedCall::new(carrier, key),
        provider: "aft".into(),
        tool: "bash".into(),
        scope: scope.clone(),
        dispatch_epoch: None,
    };
    let interim = json!({"outcome": "completed",
        "result": {"content": [{"type": "text", "text": "Still running."}]}});
    assert!(f
        .runner
        .settle_yielded_call(&reference, key, "earlier", 1, &interim, &handed_back)
        .unwrap());
    assert_eq!(
        f.runner
            .tool_call_record(&reference, key)
            .unwrap()
            .unwrap()
            .outcome,
        Some(interim),
        "the interim result is the call's answer"
    );
    assert_eq!(f.runner.waiting_notices().unwrap().len(), 1);
    // The work finished while the module was down.
    let owner_principal = match &scope.owner {
        subc_protocol::Principal::Reserved { module_id } => format!("reserved:{module_id}"),
        other => panic!("{other:?}"),
    };
    let entry = cortexkit_role_tool_provider::late_results::LateEntry::new(
        "result",
        &owner_principal,
        &scope.scope_ref,
        scope.epoch,
        format!("reserved:{carrier}"),
        key,
        "finished",
        1_780_000_000_000,
    )
    .with_result(json!({"content": [{"type": "text", "text": "LATE_WORK_DONE"}]}));
    f.provider
        .late
        .lock()
        .unwrap()
        .push(serde_json::to_value(entry).unwrap());

    // The module starts again.
    let _tools = crate::head_tools::HeadTools::new(
        f.runner.clone(),
        Arc::new(crate::bridge::shim_v4::Transport::default()),
        f.ledger.clone(),
        Some(f.host.clone() as Arc<dyn host::Host>),
    );
    until("the late result never became a notice", 20, || {
        f.runner.waiting_notices().unwrap().is_empty().then_some(())
    })
    .await;
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let sends: Vec<Value> = f.runner.store.read(&reference, |tx| tx.sends()).unwrap();
    let notice = sends
        .iter()
        .find(|send| send["sender"] == "aft")
        .unwrap_or_else(|| panic!("no notice from aft: {sends:?}"));
    assert_eq!(notice["marks"], json!({"notice": true}));
    assert_eq!(
        notice["send_id"],
        json!(["aft", format!("call_yield:{key}")]).to_string()
    );
    assert!(
        f.host.session(|s| s.rows.iter().any(|row| {
            let row = row.to_string();
            row.contains("HANDED-BACK CALL FINISHED")
                && row.contains(key)
                && row.contains("LATE_WORK_DONE")
        })),
        "the host holds no message with the notice"
    );
    assert!(
        f.ledger
            .lock()
            .unwrap()
            .late_entries("aft", key)
            .unwrap()
            .is_empty(),
        "the feed's entries for the call stayed"
    );
    assert!(
        !f.provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|(_, body)| body["name"] == "bash"),
        "the call was sent again"
    );
    let page = f
        .call(&owner(), "session.read", json!({"from_ordinal": 1}))
        .await
        .unwrap();
    let text = page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find_map(|entry| {
            entry["message"]["text"]
                .as_str()
                .filter(|text| text.contains("LATE_WORK_DONE"))
        })
        .expect("the late-result notice is readable")
        .to_owned();
    drop(_tools);
    let restarted = crate::head_tools::HeadTools::new(
        f.runner.clone(),
        Arc::new(crate::bridge::shim_v4::Transport::default()),
        f.ledger.clone(),
        Some(f.host.clone() as Arc<dyn host::Host>),
    );
    // A retry after restart keeps the same send identity even if the caller lost its
    // acknowledgement after the runner stored the notice.
    let crate::native_tools::NoticeTarget::Runner(sender) = restarted.notice_target(&reference)
    else {
        panic!("late results must use the runner's send path");
    };
    assert!(
        sender
            .send(
                "aft",
                &crate::native_tools::ProviderNotice {
                    send_id: format!("call_yield:{key}"),
                    text,
                    wakes: true,
                }
            )
            .await
    );
    let sends: Vec<Value> = f.runner.store.read(&reference, |tx| tx.sends()).unwrap();
    assert_eq!(
        sends.iter().filter(|send| send["sender"] == "aft").count(),
        1,
        "a late-result retry after restart made a second send: {sends:?}"
    );
    assert!(f.runner.waiting_notices().unwrap().is_empty());
}

// The same on real hosts: a real OpenCode 2 server and a real Pi, against a
// loopback stand-in model and the stand-in tool provider, which declares `call-yield/v1`
// and `stop-session/v1` as core does.

use crate::runner::tests::fakes::FakeProvider;

/// Make a `bash` call of `provider`'s `aft` wait, as a `work` wait does, until it is
/// handed back or the returned gate gets a permit. Handed back, it ends on a held reply
/// marked `yielded` with interim text; released, on its real result. `aft` declares
/// `late_results`, serves `tool.yield` and, with `prefrontal-core`, `tool.stop_session`.
pub(crate) fn waiting_bash(provider: &FakeProvider) -> Arc<tokio::sync::Semaphore> {
    let bash = ("aft".to_owned(), "bash".to_owned());
    provider
        .result_formats
        .lock()
        .unwrap()
        .insert(bash.clone(), "tool-result/v1".into());
    provider.late_results.lock().unwrap().insert("aft".into());
    provider.call_yield.lock().unwrap().insert("aft".into());
    provider
        .stop_session
        .lock()
        .unwrap()
        .extend(["aft".to_owned(), "prefrontal-core".to_owned()]);
    provider.stop_replies.lock().unwrap().insert(
        "prefrontal-core".into(),
        json!({"items": [{"kind": "consult", "id": "consult-1", "label": "Asking the reviewer",
            "outcome": "paused"}]}),
    );
    provider.tool_replies.lock().unwrap().insert(
        bash.clone(),
        json!({"content": [{"type": "text", "text": "BASH_FINISHED"}]}),
    );
    provider.yield_replies.lock().unwrap().insert(
        bash,
        json!({"content": [{"type": "text", "text": "HANDED_BACK_INTERIM"}],
            "held": {"reason": "running", "yielded": true}}),
    );
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *provider.tool_gate.lock().unwrap() = Some(gate.clone());
    gate
}

/// `plan` with `bash` tagged `call.yield/v1`, and naming `app` as the sender that
/// carries the person's messages (with an app's Stop grant) and `aft` as a sender whose
/// notices may start a run.
pub(crate) fn yielding(mut plan: Value) -> Value {
    for provider in plan["composition"]["providers"].as_array_mut().unwrap() {
        if provider["provider"] != "aft" {
            continue;
        }
        for tool in provider["tools"].as_array_mut().unwrap() {
            if tool["name"] == "bash" {
                let tags = tool["capabilities"].as_array_mut().unwrap();
                tags.push(json!("call.yield/v1"));
                // A composition lists each tool's tags in order.
                tags.sort_by(|a, b| a.as_str().cmp(&b.as_str()));
            }
        }
    }
    plan["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &plan["composition"]
    )
    .unwrap());
    plan["senders"] = json!([
        PlanSender::new("app")
            .with_person()
            .with_interrupt()
            .with_idle_start(),
        PlanSender::new("aft").with_idle_start(),
    ]);
    plan
}

/// Wait up to `seconds` for `found` to answer something.
async fn until<T>(what: &str, seconds: u64, found: impl Fn() -> Option<T>) -> T {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(seconds);
    loop {
        if let Some(found) = found() {
            return found;
        }
        assert!(tokio::time::Instant::now() < deadline, "{what}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// The key of the `bash` call the provider received, once it did.
pub(crate) async fn bash_call_key(provider: &FakeProvider) -> String {
    until("the bash call never reached its provider", 60, || {
        provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .find(|(module, body)| module == "aft" && body["name"] == "bash")
            .and_then(|(_, body)| body["call_key"].as_str().map(str::to_owned))
    })
    .await
}

/// Wait until the provider was asked to hand call `key` back for the person's message.
async fn handed_back(provider: &FakeProvider, key: &str) {
    asked_to_hand_back(provider, key, "person_message", 30).await;
}

/// Wait up to `seconds` until the provider was asked to hand call `key` back for `reason`.
pub(crate) async fn asked_to_hand_back(
    provider: &FakeProvider,
    key: &str,
    reason: &str,
    seconds: u64,
) {
    until(
        "the waiting call was never asked to hand back",
        seconds,
        || {
            provider
                .requests
                .lock()
                .unwrap()
                .iter()
                .any(|(module, body)| {
                    module == "aft"
                        && *body
                            == json!({"name": "tool.yield",
                            "arguments": {"call_key": key, "reason": reason}})
                })
                .then_some(())
        },
    )
    .await
}

/// Publish the handed-back call `key`'s terminal result on the provider's late-results feed, under
/// the scope its route was opened with, as the provider does once the work finishes. The
/// custodian is the module this process runs as, which carried the call.
pub(crate) fn finish(provider: &FakeProvider, key: &str, text: &str) {
    let carrier = crate::MODULE_ID;
    let scope = provider
        .opened
        .lock()
        .unwrap()
        .iter()
        .find(|(module, _, _)| module == "aft")
        .map(|(_, _, scope)| scope.clone())
        .expect("a route to aft was opened");
    let owner = match &scope.owner {
        subc_protocol::Principal::Reserved { module_id } => format!("reserved:{module_id}"),
        other => panic!("{other:?}"),
    };
    let entry = cortexkit_role_tool_provider::late_results::LateEntry::new(
        "result",
        &owner,
        &scope.scope_ref,
        scope.epoch,
        format!("reserved:{carrier}"),
        key,
        format!("finished-{key}"),
        1_780_000_000_000,
    )
    .with_result(json!({"content": [{"type": "text", "text": text}]}));
    provider
        .late
        .lock()
        .unwrap()
        .push(serde_json::to_value(entry).unwrap());
}

/// The text of every captured model request, oldest first.
fn requests_text(captures: &[Value]) -> Vec<String> {
    captures
        .iter()
        .map(|request| request["body"].to_string())
        .collect()
}

/// Check that the step after the handed-back call carried its interim result and the
/// message containing `message` together, and that the call's real result later came as a
/// notice naming the call.
async fn check_handed_back_turn(captures: impl Fn() -> Vec<Value>, key: &str, message: &str) {
    let texts = requests_text(&captures());
    let after = texts
        .iter()
        .find(|text| text.contains("HANDED_BACK_INTERIM"))
        .unwrap_or_else(|| panic!("no request carried the interim result: {texts:#?}"));
    assert!(
        after.contains(message),
        "the message didn't go in beside the interim result: {after}"
    );
    assert!(
        !texts.iter().any(|text| text.contains("BASH_FINISHED")),
        "the call waited for its real result"
    );
    until(
        "the late result never reached the model as a notice",
        60,
        || {
            requests_text(&captures()).into_iter().find(|text| {
                text.contains("[HANDED-BACK CALL FINISHED]")
                    && text.contains(key)
                    && text.contains("LATE_WORK_DONE")
            })
        },
    )
    .await;
}

/// On a real OpenCode 2 server: while a waiting call is out, the person's steer asks its
/// provider to hand it back. The call ends on its interim content without the run
/// pausing, the person's message goes in at the next step boundary beside it, the run
/// completes, and when the work finishes its result reaches the model as a notice from
/// the provider naming the call.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_the_persons_steer_hands_back_a_waiting_call() {
    opencode2_person_hand_back(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.6 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_persons_steer_hands_back_a_call_that_starts_later() {
    opencode2_person_hand_back(true).await;
}

async fn opencode2_person_hand_back(steer_first: bool) {
    use crate::runner::tests_opencode2_real::{model, plan, Rig};
    let rig = Rig::start("real-opencode2-call-yield").await;
    let gate = waiting_bash(&rig.provider);
    let binding = rig.binding("ses_yield");
    if steer_first {
        rig.model_hold(true);
    }
    let started = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt": "TOOL_TURN, then wait on the worker.", "send_id": "yield-1",
                "model": model(), "plan": yielding(plan(&["aft", "prefrontal-core"]))}),
        )
        .await;
    let run_id = started["run_id"].clone();
    assert!(!run_id.is_null(), "{started}");
    if steer_first {
        until("the first model request never arrived", 30, || {
            (!rig.captures().is_empty()).then_some(())
        })
        .await;
    } else {
        bash_call_key(&rig.provider).await;
    }
    let mut person = binding.clone();
    person.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "app".into(),
    });
    rig.call(
        &person,
        "session.send",
        json!({"prompt": "PERSON_STEER: look at this first.", "send_id": "person-1",
            "delivery": "steer"}),
    )
    .await;
    if steer_first {
        rig.model_hold(false);
    }
    let key = bash_call_key(&rig.provider).await;
    handed_back(&rig.provider, &key).await;
    let status = crate::runner::tests::settle(&rig.runner, &binding, &run_id, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert!(
        status["held_calls"].as_array().is_none_or(Vec::is_empty),
        "{status}"
    );
    finish(&rig.provider, &key, "LATE_WORK_DONE");
    check_handed_back_turn(|| rig.captures(), &key, "PERSON_STEER").await;
    gate.add_permits(16);
}

/// `plan` with the owner's own sender entry, `owner`'s, marked `yields` (llm-runner
/// `notice_yield`), so its urgent messages may hand the waiting calls back.
pub(crate) fn with_urgent_owner(mut plan: Value, owner: &str) -> Value {
    plan["senders"]
        .as_array_mut()
        .unwrap()
        .push(json!(PlanSender::new(owner).with_yields()));
    plan
}

/// How long after the owner's urgent message its provider must have been asked to hand
/// the waiting call back: the yield goes out as soon as the message is stored, never
/// behind it, and well inside the five seconds the provider then has to answer.
const URGENT_ASK_SECONDS: u64 = cortexkit_role_tool_provider::CALL_YIELD_DEADLINE_MS / 1000;

/// On a real OpenCode 2 server: while a waiting call is out, the scope owner's urgent
/// message (`yield: true`, here also marked a notice) asks its provider to hand the call
/// back with reason `urgent_notice` within five seconds. The call ends on its interim
/// content without the run pausing, the message goes in at the next step boundary beside
/// it, the run completes, and when the work finishes its result reaches the model as a
/// notice from the provider naming the call.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_the_owners_urgent_message_hands_back_a_waiting_call() {
    use crate::runner::tests_opencode2_real::{model, plan, Rig};
    let rig = Rig::start("real-opencode2-notice-yield").await;
    let gate = waiting_bash(&rig.provider);
    let binding = rig.binding("ses_urgent");
    let started = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt": "TOOL_TURN, then wait on the worker.", "send_id": "urgent-start",
                "model": model(), "plan": with_urgent_owner(
                    yielding(plan(&["aft", "prefrontal-core"])), "prefrontal-core")}),
        )
        .await;
    let run_id = started["run_id"].clone();
    assert!(!run_id.is_null(), "{started}");
    let key = bash_call_key(&rig.provider).await;
    rig.call(
        &binding,
        "session.send",
        json!({"prompt": "URGENT_NOTICE: a worker asks which branch to use.",
            "send_id": "urgent-1", "delivery": "steer", "yield": true, "notice": true}),
    )
    .await;
    asked_to_hand_back(&rig.provider, &key, "urgent_notice", URGENT_ASK_SECONDS).await;
    let status = crate::runner::tests::settle(&rig.runner, &binding, &run_id, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert!(
        status["held_calls"].as_array().is_none_or(Vec::is_empty),
        "{status}"
    );
    finish(&rig.provider, &key, "LATE_WORK_DONE");
    check_handed_back_turn(|| rig.captures(), &key, "URGENT_NOTICE").await;
    gate.add_permits(16);
}

/// The published shape of a stop-all reply on a real host: the turn ended `cancelled`
/// first, the shell provider answered with no items, and the consult provider reported a pause.
fn check_stop_reply(reply: &Value) {
    assert_eq!(
        reply,
        &json!({"providers": [
            {"provider": "aft", "outcome": "answered", "items": []},
            {"provider": "prefrontal-core", "outcome": "answered", "items": [
                {"kind": "consult", "id": "consult-1", "label": "Asking the reviewer",
                    "outcome": "paused"}]},
        ], "runner": {"items": []}})
    );
}

/// On a real OpenCode 2 server: the app's `session.stop_all` ends the running turn while
/// a call is out, then asks each provider of the plan to stop its work, and a repeat of
/// the request answers the same reply without asking again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_stop_all_ends_the_turn_and_stops_every_provider() {
    use crate::runner::tests_opencode2_real::{model, plan, Rig};
    let rig = Rig::start("real-opencode2-stop-all").await;
    let gate = waiting_bash(&rig.provider);
    let binding = rig.binding("ses_stop_all");
    let started = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt": "TOOL_TURN, then wait on the worker.", "send_id": "stop-1",
                "model": model(), "plan": yielding(plan(&["aft", "prefrontal-core"]))}),
        )
        .await;
    let run_id = started["run_id"].clone();
    bash_call_key(&rig.provider).await;
    let mut app = binding.clone();
    app.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "app".into(),
    });
    let reply = rig
        .call(
            &app,
            "session.stop_all",
            json!({"request_id": "stop-everything-1"}),
        )
        .await;
    let status = rig
        .call(&binding, "run.status", json!({"run_id": run_id}))
        .await;
    assert_eq!(status["state"], "cancelled", "{status}");
    check_stop_reply(&reply);
    let asked = rig
        .provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, body)| body["name"] == "tool.stop_session")
        .count();
    assert_eq!(asked, 2);
    let repeat = rig
        .call(
            &app,
            "session.stop_all",
            json!({"request_id": "stop-everything-1"}),
        )
        .await;
    assert_eq!(repeat, reply);
    assert_eq!(
        rig.provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, body)| body["name"] == "tool.stop_session")
            .count(),
        asked
    );
    gate.add_permits(16);
}

/// A real Pi head, adopted by core, whose plan core then changes to one marking `app` as
/// the person's sender and `bash` as a tool that can hand back, to apply from the
/// next run.
async fn pi_head_with_person_plan() -> (
    crate::pi_head::open::tests::Fixture,
    crate::pi_head::open::tests::RealPi,
    Binding,
) {
    pi_head_with_plan(yielding).await
}

/// A real Pi head, adopted by core, whose plan core then changes to `change` of the plan it
/// was adopted with, to apply from the next run.
pub(crate) async fn pi_head_with_plan(
    change: impl FnOnce(Value) -> Value,
) -> (
    crate::pi_head::open::tests::Fixture,
    crate::pi_head::open::tests::RealPi,
    Binding,
) {
    use crate::pi_head::open::tests as pi;
    let f = pi::fixture();
    waiting_bash(&pi::provider(&f));
    let real = pi::start_real_pi(&f).await;
    let core = pi::head_binding(&real.session, "prefrontal-core");
    let runner = pi::runner(&f);
    let plan = pi::head_plan(false, false, false);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    pi::call_as(
        &runner,
        &core,
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan.clone()}),
    )
    .await
    .unwrap();
    let accepted = pi::call_as(
        &runner,
        &core,
        "session.refresh",
        json!({"plan": change(plan), "policy": "immediately", "generation": 1}),
    )
    .await
    .unwrap();
    assert_eq!(accepted["accepted_generation"], 1, "{accepted}");
    (f, real, core)
}

/// On real Pi: the person's steer hands back the waiting call, as on OpenCode 2.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_the_persons_steer_hands_back_a_waiting_call() {
    pi_person_hand_back(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_a_persons_steer_hands_back_a_call_that_starts_later() {
    pi_person_hand_back(true).await;
}

async fn pi_person_hand_back(steer_first: bool) {
    use crate::pi_head::open::tests as pi;
    use crate::runner::host::Host;
    let (f, real, core) = pi_head_with_person_plan().await;
    let runner = pi::runner(&f);
    let provider = pi::provider(&f);
    let prompt = if steer_first {
        "HOLD_FIRST_REPLY TOOL_TURN, then wait on the worker."
    } else {
        "TOOL_TURN, then wait on the worker."
    };
    // The send's reply names its run once the extension has claimed its prompt.
    let started = pi::went_out(
        &runner,
        &core,
        &json!({"send_id": "yield-1", "prompt": prompt}),
    )
    .await;
    if steer_first {
        until("the first model request never arrived", 30, || {
            (!pi::captures(real.port).is_empty()).then_some(())
        })
        .await;
    } else {
        bash_call_key(&provider).await;
    }
    let run_id = started["run_id"].clone();
    assert!(!run_id.is_null(), "{started}");
    let person = pi::head_binding(&real.session, "app");
    pi::call_as(
        &runner,
        &person,
        "session.send",
        json!({"send_id": "person-1", "prompt": "PERSON_STEER: look at this first.",
            "delivery": "steer"}),
    )
    .await
    .unwrap();
    if steer_first {
        let session = runner
            .session(&core.session_ref().unwrap())
            .unwrap()
            .unwrap();
        let send = runner
            .existing_send(&person, Some(&session), "person-1")
            .unwrap()
            .unwrap();
        until("Pi never claimed the person's steer", 10, || {
            pi::host(&f)
                .holds_handed(&session.key, &send.delivery_id)
                .then_some(())
        })
        .await;
        pi::release_held_reply(real.port);
    }
    let key = bash_call_key(&provider).await;
    handed_back(&provider, &key).await;
    let status = crate::runner::tests::settle(&runner, &core, &run_id, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    finish(&provider, &key, "LATE_WORK_DONE");
    let port = real.port;
    check_handed_back_turn(|| pi::captures(port), &key, "PERSON_STEER").await;
    drop(real);
}

/// On real Pi, a steer reaches the model only if Pi has queued it by the time the waiting
/// call's interim result comes back, and Pi queues it only once the module has given it
/// to Pi. So no waiting call is asked to hand back before Pi holds the steer. Here the
/// handoff is held at the module for a second and a half, far longer than a hand-back
/// takes. When the call was asked at once, it ended on its interim result while Pi didn't
/// hold the steer yet, and Pi's next request went out without the person's message.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_a_steer_hands_back_a_waiting_call_only_once_pi_holds_it() {
    use crate::pi_head::open::tests as pi;
    let (f, real, core) = pi_head_with_person_plan().await;
    let runner = pi::runner(&f);
    let provider = pi::provider(&f);
    let started = pi::went_out(
        &runner,
        &core,
        &json!({"send_id": "yield-1", "prompt": "TOOL_TURN, then wait on the worker."}),
    )
    .await;
    let key = bash_call_key(&provider).await;
    let run_id = started["run_id"].clone();
    assert!(!run_id.is_null(), "{started}");
    let handoffs = pi::host(&f).hold_handoffs_for_test();
    pi::call_as(
        &runner,
        &pi::head_binding(&real.session, "app"),
        "session.send",
        json!({"send_id": "person-1", "prompt": "PERSON_STEER: look at this first.",
            "delivery": "steer"}),
    )
    .await
    .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
    let asked = provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .any(|(module, body)| module == "aft" && body["name"] == "tool.yield");
    handoffs.close();
    assert!(
        !asked,
        "the waiting call was asked to hand back before Pi held the steer"
    );
    handed_back(&provider, &key).await;
    let status = crate::runner::tests::settle(&runner, &core, &run_id, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    finish(&provider, &key, "LATE_WORK_DONE");
    let port = real.port;
    check_handed_back_turn(|| pi::captures(port), &key, "PERSON_STEER").await;
    drop(real);
}
/// On real Pi: the scope owner's urgent message hands back the waiting call with reason
/// `urgent_notice`, as on OpenCode 2. A Pi head's scope belongs to `core`, whose sender
/// entry the plan marks `yields`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_the_owners_urgent_message_hands_back_a_waiting_call() {
    use crate::pi_head::open::tests as pi;
    let (f, real, core) = pi_head_with_plan(|plan| with_urgent_owner(yielding(plan), "core")).await;
    let runner = pi::runner(&f);
    let provider = pi::provider(&f);
    let started = pi::went_out(
        &runner,
        &core,
        &json!({"send_id": "urgent-start", "prompt": "TOOL_TURN, then wait on the worker."}),
    )
    .await;
    let key = bash_call_key(&provider).await;
    let run_id = started["run_id"].clone();
    assert!(!run_id.is_null(), "{started}");
    pi::call_as(
        &runner,
        &pi::head_binding(&real.session, "core"),
        "session.send",
        json!({"send_id": "urgent-1", "prompt": "URGENT_NOTICE: a worker asks which branch to use.",
            "delivery": "steer", "yield": true, "notice": true}),
    )
    .await
    .unwrap();
    asked_to_hand_back(&provider, &key, "urgent_notice", URGENT_ASK_SECONDS).await;
    let status = crate::runner::tests::settle(&runner, &core, &run_id, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    finish(&provider, &key, "LATE_WORK_DONE");
    let port = real.port;
    check_handed_back_turn(|| pi::captures(port), &key, "URGENT_NOTICE").await;
    drop(real);
}

/// How long a person's Stop may take on real Pi, from the request to the run's stored
/// end. Stopping takes Pi well under a second; the bound leaves room for a slow build
/// machine and stays well under the 30 s a model step waits on the module before Pi
/// gives up on it, which is what a Stop that waits on the step would take.
const PROMPT_STOP: std::time::Duration = std::time::Duration::from_secs(10);

/// On real Pi: a Stop while a plan tool call is out answers within seconds, and the run
/// ends `cancelled`. Stopping Pi waits for Pi to be idle, and Pi first starts its next
/// step, which hands Pi's new entries to the runner under the session's lock. A Stop that
/// held that lock while it waited made each wait on the other until the step's own 30 s
/// deadline ran out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_stop_with_a_tool_call_out_ends_the_turn_promptly() {
    use crate::pi_head::open::tests as pi;
    let (f, real, core) = pi_head_with_person_plan().await;
    let runner = pi::runner(&f);
    let provider = pi::provider(&f);
    let started = pi::went_out(
        &runner,
        &core,
        &json!({"send_id": "stop-1", "prompt": "TOOL_TURN, then wait on the worker."}),
    )
    .await;
    bash_call_key(&provider).await;
    let app = pi::head_binding(&real.session, "app");
    let asked = std::time::Instant::now();
    let reply = pi::call_as(
        &runner,
        &app,
        "run.cancel",
        json!({"run_id": started["run_id"], "at": "now"}),
    )
    .await
    .unwrap();
    let answered = asked.elapsed();
    assert_eq!(reply, "ack");
    let status = pi::run_end(&runner, &core, &started["run_id"]).await;
    let ended = asked.elapsed();
    assert_eq!(status["state"], "cancelled", "{status}");
    assert!(
        answered < PROMPT_STOP && ended < PROMPT_STOP,
        "the Stop answered after {answered:?} and the run ended after {ended:?}"
    );
    drop(real);
}

/// On real Pi: the app's `session.stop_all` ends the running turn and asks each provider
/// to stop, as on OpenCode 2.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_stop_all_ends_the_turn_and_stops_every_provider() {
    use crate::pi_head::open::tests as pi;
    let (f, real, core) = pi_head_with_person_plan().await;
    let runner = pi::runner(&f);
    let provider = pi::provider(&f);
    let started = pi::went_out(
        &runner,
        &core,
        &json!({"send_id": "stop-1", "prompt": "TOOL_TURN, then wait on the worker."}),
    )
    .await;
    bash_call_key(&provider).await;
    let app = pi::head_binding(&real.session, "app");
    let asked = std::time::Instant::now();
    let reply = pi::call_as(
        &runner,
        &app,
        "session.stop_all",
        json!({"request_id": "stop-everything-1"}),
    )
    .await
    .unwrap();
    let answered = asked.elapsed();
    let budget = std::time::Duration::from_millis(cortexkit_role_llm_runner::stop_all::BUDGET_MS);
    assert!(answered < budget, "answered after {answered:?}: {reply}");
    let status = pi::run_end(&runner, &core, &started["run_id"]).await;
    assert_eq!(status["state"], "cancelled", "{status}");
    check_stop_reply(&reply);
    let repeat = pi::call_as(
        &runner,
        &app,
        "session.stop_all",
        json!({"request_id": "stop-everything-1"}),
    )
    .await
    .unwrap();
    assert_eq!(repeat, reply);
    drop(real);
}

/// A legacy string send's entry carries the mode it went in as, the way a list send's does
/// (llm-runner §9.7: a string `delivery` stands for its list,
/// `delivery_order::legacy_equivalent`). Without it, a reader can't tell that the owner's
/// urgent message (`yield: true`, sent as the string `steer`) was delivered as a steer.
/// A legacy `steer` (no delivery order) that arrives after the host finished its turn but
/// before the runner recorded the run's end would be handed in as joining a turn that no
/// longer exists: it is refused as transient, naming the ending run, so the sender
/// retries once the end is recorded. While the host's turn still runs, it joins it.
#[tokio::test]
async fn a_legacy_steer_waits_while_the_run_it_would_join_is_ending() {
    let f = fixture();
    started(&f).await;
    let owner = owner();
    let steer = |send_id: &str| {
        f.call(
            &owner,
            "session.send",
            json!({"prompt": "also this", "send_id": send_id, "delivery": "steer"}),
        )
    };
    steer("while-running")
        .await
        .expect("a steer joins the turn the host is running");
    // The host's turn ends; the runner hasn't observed it yet, so its run is active.
    f.host.stop_turn(&f.host.only());
    let refused = steer("while-ending").await.unwrap_err();
    assert_eq!(
        refused.message,
        crate::runner::Runner::RUN_ENDING,
        "{refused:?}"
    );
    assert_eq!(
        refused,
        Refusal::transient(crate::runner::Runner::RUN_ENDING)
    );
}

/// The first prompt, queued, starts its run: `idle_start`. A `steer` that joins the
/// running turn: `steer`. A `steer` that finds the session idle starts a run:
/// `idle_start`. An interrupt keeps its own name: `interrupt`.
#[tokio::test]
async fn a_legacy_string_sends_entry_carries_the_mode_it_went_in_as() {
    let f = fixture();
    let reference = owner().session_ref().unwrap();
    started(&f).await;
    let owner = owner();
    let send = |prompt: &str, send_id: &str, delivery: &str| {
        f.call(
            &owner,
            "session.send",
            json!({"prompt": prompt, "send_id": send_id, "delivery": delivery}),
        )
    };
    send("joined while running", "joined", "steer")
        .await
        .unwrap();
    f.host.answer(&f.host.only(), "done");
    f.observe(&reference).await;
    send("steered while idle", "idle", "steer").await.unwrap();
    send("stop and do this", "interrupting", "interrupt")
        .await
        .unwrap();
    f.host.answer(&f.host.only(), "done again");
    f.observe(&reference).await;
    let page = f
        .call(
            &owner,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50}),
        )
        .await
        .unwrap();
    let delivered = |text: &str| {
        let entries: Vec<&Value> = page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|entry| entry["message"].to_string().contains(text))
            .collect();
        assert_eq!(entries.len(), 1, "{text}: {page}");
        entries[0]["delivered_as"].clone()
    };
    assert_eq!(delivered("work on it"), json!({"mode": "idle_start"}));
    assert_eq!(delivered("joined while running"), json!({"mode": "steer"}));
    assert_eq!(
        delivered("steered while idle"),
        json!({"mode": "idle_start"})
    );
    assert_eq!(delivered("stop and do this"), json!({"mode": "interrupt"}));
}
