use super::*;
use crate::runner::{
    stand_in::{fixture, fixture_for, owner, Fixture},
    tests::worker_plan,
    RunRecord,
};
use serde_json::json;

fn send(id: &str, tier: Option<Value>) -> Value {
    let mut value =
        json!({"send_id":id,"prompt":id,"model":{"provider":"openai","model":"gpt-5.5"}});
    if let Some(tier) = tier {
        value["service_tier"] = tier;
    }
    value
}

fn run(f: &Fixture, reply: &Value) -> RunRecord {
    f.runner
        .store
        .read(&owner().session_ref().unwrap(), |tx| {
            tx.run(reply["run_id"].as_str().unwrap())
        })
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn service_tier_refuses_undeclared_unknown_and_unsupported_without_launching() {
    for (enabled, tier, provider) in [
        (false, json!("fast"), "openai"),
        (false, json!("ultrafast"), "openai"),
        (true, json!("priority"), "openai"),
        (true, json!(17), "openai"),
        (true, json!("fast"), "anthropic"),
    ] {
        let f = fixture();
        f.runner.set_service_tier_for_test(enabled);
        let mut request = send("first", Some(tier));
        request["model"]["provider"] = json!(provider);
        let refusal = f.call(&owner(), "session.send", request).await.unwrap_err();
        assert_eq!(refusal.code, errors::INVALID_PARAMS);
        assert_eq!(
            refusal.detail,
            Some(json!({"field":"service_tier","reason":"unsupported_tier"}))
        );
        assert!(f.host.launches.lock().unwrap().is_empty());
        assert!(f
            .runner
            .session(&owner().session_ref().unwrap())
            .unwrap()
            .is_none());
    }
    let f = fixture();
    f.runner.set_service_tier_for_test(false);
    let reply = f
        .call(
            &owner(),
            "session.send",
            send("standard", Some(json!("standard"))),
        )
        .await
        .unwrap();
    assert_eq!(run(&f, &reply).requested_tier, ServiceTier::Standard);
}

#[tokio::test]
async fn service_tier_is_fixed_when_a_steer_joins() {
    let f = fixture();
    f.runner.set_service_tier_for_test(true);
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    let first = f
        .call(&binding, "session.send", send("first", Some(json!("fast"))))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    assert_eq!(run(&f, &first).state, "active");
    for tier in ["standard", "ultrafast"] {
        let refusal = f.call(&binding, "session.send", json!({"send_id":"changing","prompt":"change","delivery":"steer","service_tier":tier})).await.unwrap_err();
        assert_eq!(refusal.code, errors::INVALID_PARAMS);
        assert_eq!(
            refusal.detail,
            Some(json!({"field":"service_tier","reason":"run_tier_fixed"}))
        );
    }
    assert!(run(&f, &first).steers.is_empty());
    let joined = f
        .call(
            &binding,
            "session.send",
            json!({"send_id":"inherit","prompt":"inherit","delivery":"steer"}),
        )
        .await
        .unwrap();
    assert_eq!(first["run_id"], joined["run_id"]);
    assert_eq!(run(&f, &first).requested_tier, ServiceTier::Fast);
}

#[tokio::test]
async fn service_tier_default_delivery_queues_a_new_run_with_its_own_tier() {
    let f = fixture();
    f.runner.set_service_tier_for_test(true);
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    let first = f
        .call(&binding, "session.send", send("first", Some(json!("fast"))))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    assert_eq!(run(&f, &first).state, "active");
    let queued = f
        .call(
            &binding,
            "session.send",
            send("next", Some(json!("ultrafast"))),
        )
        .await
        .unwrap();
    assert_ne!(queued["run_id"], first["run_id"]);
    assert_eq!(run(&f, &first).requested_tier, ServiceTier::Fast);
    f.host.answer(&f.host.only(), "done");
    f.observe(&reference).await;
    f.handover_finished(&reference).await;
    let next = f
        .call(&binding, "session.send_status", json!({"send_id":"next"}))
        .await
        .unwrap();
    assert_eq!(run(&f, &next).requested_tier, ServiceTier::Ultrafast);
}

#[tokio::test]
async fn service_tier_delivery_list_checks_joiners_but_not_idle_start() {
    let f = fixture();
    f.runner.set_service_tier_for_test(true);
    let owner = owner();
    let reference = owner.session_ref().unwrap();
    let active = f
        .call(&owner, "session.send", send("first", Some(json!("fast"))))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    for delivery in [
        json!(["steer", "idle_start"]),
        json!(["tool_result", "idle_start"]),
    ] {
        let refusal = f.call(&owner, "session.send", json!({"send_id":"different","prompt":"change","delivery":delivery,"service_tier":"standard"})).await.unwrap_err();
        assert_eq!(
            refusal.detail,
            Some(json!({"field":"service_tier","reason":"run_tier_fixed"}))
        );
    }
    let queued = f.call(&owner, "session.send", json!({"send_id":"different","prompt":"next","delivery":["idle_start"],"service_tier":"ultrafast"})).await.unwrap();
    assert_eq!(queued["state"], "pending");
    f.host.answer(&f.host.only(), "done");
    f.observe(&reference).await;
    f.handover_finished(&reference).await;
    let next = f
        .call(
            &owner,
            "session.send_status",
            json!({"send_id":"different"}),
        )
        .await
        .unwrap();
    assert_ne!(next["run_id"], active["run_id"]);
    assert_eq!(run(&f, &next).requested_tier, ServiceTier::Ultrafast);
}

#[tokio::test]
async fn service_tier_waiting_send_joins_only_a_compatible_run() {
    let f = fixture();
    f.runner.set_service_tier_for_test(true);
    let owner = owner();
    let reference = owner.session_ref().unwrap();
    let model = json!({"provider":"openai","model":"gpt-5.5"});
    f.host
        .delivered_steers
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let initial = f
        .call(
            &owner,
            "session.send",
            send("first", Some(json!("standard"))),
        )
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    f.host.answer(&f.host.only(), "done");
    f.observe(&reference).await;
    assert_eq!(run(&f, &initial).state, "completed");
    for (id, tier) in [("wait-fast", Some("fast")), ("wait-any", None)] {
        let mut request = json!({"send_id":id,"prompt":id,"delivery":["steer"]});
        if let Some(tier) = tier {
            request["service_tier"] = json!(tier);
        }
        let queued = f.call(&owner, "session.send", request).await.unwrap();
        assert_eq!(queued["state"], "pending");
    }
    let mut start = send("ultrafast-run", Some(json!("ultrafast")));
    start["model"] = model;
    let active = f.call(&owner, "session.send", start).await.unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let running = run(&f, &active);
    assert_eq!(running.requested_tier, ServiceTier::Ultrafast);
    assert!(!running.steers.iter().any(|id| id.contains("wait-fast")));
    assert!(running.steers.iter().any(|id| id.contains("wait-any")));
    let waiting = f
        .call(
            &owner,
            "session.send_status",
            json!({"send_id":"wait-fast"}),
        )
        .await
        .unwrap();
    assert_eq!(waiting["state"], "pending");
    assert_ne!(waiting["run_id"], active["run_id"]);
}

#[tokio::test]
async fn service_tier_head_default_is_durable_and_an_explicit_send_wins() {
    for (explicit, expected) in [
        (None, ServiceTier::Ultrafast),
        (Some(json!("standard")), ServiceTier::Standard),
    ] {
        let f = fixture();
        f.runner.set_service_tier_for_test(true);
        let mut plan = worker_plan();
        plan["model"] = json!({"provider":"openai","model":"gpt-5.5","service_tier":"ultrafast"});
        let mut request = send("first", explicit);
        request["plan"] = plan;
        let reply = f.call(&owner(), "session.send", request).await.unwrap();
        assert_eq!(run(&f, &reply).requested_tier, expected);
        let head = f.call(&owner(), "session.head", json!({})).await.unwrap();
        assert_eq!(head["model"]["model"], "gpt-5.5");
        assert_eq!(head["service_tier"], "ultrafast");
    }
}

#[tokio::test]
async fn service_tier_is_declared_only_for_the_chatgpt_wire_on_supported_hosts() {
    for harness in [
        host::OPENCODE2,
        host::PI,
        host::CLAUDE_CODE,
        host::ANTIGRAVITY,
    ] {
        let f = fixture_for(harness);
        let mut binding = owner();
        binding.identity = subc_protocol::BindIdentity::new(harness, "s1");
        f.runner.set_service_tier_for_test(false);
        let off = f.call(&binding, "role.describe", json!({})).await.unwrap();
        assert!(off.get("service_tiers").is_none());
        f.runner.set_service_tier_for_test(true);
        let on = f.call(&binding, "role.describe", json!({})).await.unwrap();
        if matches!(harness, host::OPENCODE2 | host::PI) {
            assert!(on["capabilities"]
                .as_array()
                .unwrap()
                .contains(&json!("service_tier")));
            assert_eq!(
                on["service_tiers"],
                json!({"openai.chatgpt_responses":{"levels":["fast","ultrafast"],"served":"unknown"}})
            );
        } else {
            assert!(on.get("service_tiers").is_none());
        }
    }
}

#[test]
fn service_tier_usage_never_claims_the_chatgpt_served_level() {
    let usage = cortexkit_role_llm_runner::run::RunUsage::new();
    for (tier, expected) in [
        (ServiceTier::Standard, Value::Null),
        (ServiceTier::Fast, json!("fast")),
        (ServiceTier::Ultrafast, json!("ultrafast")),
    ] {
        let usage = serde_json::to_value(run_usage(usage.clone(), tier)).unwrap();
        assert_eq!(usage["service_tier_applied"], expected);
        assert!(usage.get("service_tier_served").is_none());
    }
}

#[tokio::test]
async fn service_tier_run_reads_report_applied_not_requested() {
    let f = fixture();
    f.runner.set_service_tier_for_test(true);
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    let reply = f
        .call(
            &binding,
            "session.send",
            send("first", Some(json!("ultrafast"))),
        )
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let mut run = run(&f, &reply);
    f.host.answer(&f.host.only(), "finished");
    run.applied_tier = Some(ServiceTier::Fast);
    f.runner
        .store
        .write(&reference, |tx| tx.put_run(&run.run_id, &run))
        .unwrap();
    f.observe(&reference).await;
    for method in ["run.result", "run.status"] {
        let answer = f
            .call(&binding, method, json!({"run_id": run.run_id}))
            .await
            .unwrap();
        assert_eq!(answer["usage"]["service_tier_applied"], "fast", "{method}");
        assert!(
            answer["usage"].get("service_tier_served").is_none(),
            "{method}"
        );
    }
}
