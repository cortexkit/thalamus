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

/// Which speeds the two harnesses take, by the account's provider.
fn offered() -> Value {
    let levels = |levels: &[&str]| json!({"levels": levels, "served": "unknown"});
    json!({
        "openai": {"openai.chatgpt_responses": levels(&["fast", "ultrafast"])},
        "openai-platform": {"openai.responses": levels(&["fast", "ultrafast"])},
        "anthropic-platform": {"anthropic.messages": levels(&["fast"])},
    })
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
    let mut samples = Vec::new();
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
        let refusal = f
            .call(&owner(), "session.send", request.clone())
            .await
            .unwrap_err();
        samples.push(json!({"declaration_enabled":enabled,"request":request,
            "error":{"code":refusal.code,"detail":refusal.detail}}));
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
    capture("session.send-refusals", &json!(samples));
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
        let request =
            json!({"send_id":"changing","prompt":"change","delivery":"steer","service_tier":tier});
        let refusal = f
            .call(&binding, "session.send", request.clone())
            .await
            .unwrap_err();
        assert_eq!(refusal.code, errors::INVALID_PARAMS);
        assert_eq!(
            refusal.detail,
            Some(json!({"field":"service_tier","reason":"run_tier_fixed"}))
        );
        capture(
            &format!("session.send-run_tier_fixed-{tier}"),
            &json!({"request":request,"error":{"code":refusal.code,"detail":refusal.detail}}),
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
async fn service_tiers_are_declared_only_on_the_hosts_that_can_send_them() {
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
        capture(&format!("role.describe-{harness}"), &on);
        if matches!(harness, host::OPENCODE2 | host::PI) {
            assert!(on["capabilities"]
                .as_array()
                .unwrap()
                .contains(&json!("service_tier")));
            assert_eq!(
                on["service_tiers"],
                json!({"openai.chatgpt_responses":{"levels":["fast","ultrafast"],"served":"unknown"}})
            );
            assert_eq!(on["service_tiers_by_provider"], offered());
        } else {
            assert!(on.get("service_tiers").is_none());
            assert!(on.get("service_tiers_by_provider").is_none());
        }
    }
}

/// Routing asks `role.describe` once per module, bound to its own name rather than a
/// harness. A module hosting Pi without OpenCode 2 must still name Pi's tiers there.
#[tokio::test]
async fn service_tier_harness_less_describe_names_pi_tiers_without_opencode2() {
    for (harness, declared) in [
        (host::PI, true),
        (host::OPENCODE2, true),
        (host::CLAUDE_CODE, false),
    ] {
        let f = fixture_for(harness);
        let mut binding = owner();
        binding.identity = subc_protocol::BindIdentity::new("striatum", "runner-service-tiers");
        let on = f.call(&binding, "role.describe", json!({})).await.unwrap();
        f.runner.set_service_tier_for_test(false);
        let off = f.call(&binding, "role.describe", json!({})).await.unwrap();
        assert!(off.get("service_tiers").is_none(), "{harness}");
        let mut expected = off;
        if declared {
            expected["capabilities"]
                .as_array_mut()
                .unwrap()
                .push(json!("service_tier"));
            expected["service_tiers"] = json!({"openai.chatgpt_responses":{"levels":["fast","ultrafast"],"served":"unknown"}});
            expected["service_tiers_by_provider"] = offered();
        }
        assert_eq!(on, expected, "{harness}");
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

#[test]
fn service_tier_payer_row_keeps_usage_members_flat() {
    use crate::payer::report::{Read, Report, Row};
    let Read::Billing(report) = Report::read(&json!({"kind":"billing","request_kind":"primary",
        "provider":"openai","model":"gpt-5.5","attempt_id":"attempt-test","credential_id":"example-key",
        "account_id":"example-account","outcome":"completed","usage":{"input":17,"output":4}}))
    else {
        panic!("the synthetic billing report is valid");
    };
    for (harness, tier) in [("opencode", "fast"), ("pi", "ultrafast")] {
        let mut row = Row::main(
            &report,
            harness,
            "example-session",
            Some("example-step".into()),
        );
        assert!(row.usage_json.is_none());
        row.record_applied_tier(tier).unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(row.usage_json.as_ref().unwrap()).unwrap(),
            json!({"service_tier_applied":tier})
        );
        capture(
            &format!("payer_record-{harness}"),
            &serde_json::to_value(row).unwrap(),
        );
    }
}

#[tokio::test]
async fn service_tiers_a_host_applies_are_admitted_and_exact_only_ones_refused() {
    for (harness, provider) in [(host::OPENCODE2, "openai"), (host::PI, "openai")] {
        for tier in ServiceTier::ALL {
            let f = fixture_for(harness);
            let mut binding = owner();
            binding.identity = subc_protocol::BindIdentity::new(harness, "s1");
            f.runner.set_service_tier_for_test(true);
            let mut request = send("example", Some(json!(tier)));
            request["model"]["provider"] = json!(provider);
            let reply = f.call(&binding, "session.send", request.clone()).await;
            let reference = binding.session_ref().unwrap();
            // No host applies the exact-only levels, so none is declared.
            if tier.is_exact_only() {
                assert_eq!(
                    reply.unwrap_err().detail.unwrap()["reason"],
                    "unsupported_tier"
                );
                assert!(f.runner.session(&reference).unwrap().is_none());
                continue;
            }
            let reply = reply.unwrap();
            let session = f.runner.session(&reference).unwrap().unwrap();
            let stored = f
                .runner
                .existing_send(&binding, Some(&session), "example")
                .unwrap()
                .unwrap();
            assert_eq!(stored.requested_tier, Some(*tier));
            capture(
                &format!("session.send-{harness}-{}", tier.as_str()),
                &json!({"request":request,"result":reply}),
            );
        }
    }
}

#[tokio::test]
async fn service_tier_cold_launch_refusal_does_not_keep_a_send_or_host() {
    use std::sync::atomic::Ordering;

    let f = fixture_for(host::PI);
    f.runner.set_service_tier_for_test(true);
    f.host.cold_models.store(true, Ordering::SeqCst);
    let mut binding = owner();
    binding.identity = subc_protocol::BindIdentity::new(host::PI, "s1");
    let reference = binding.session_ref().unwrap();
    let mut request = send("first", Some(json!("fast")));
    request["model"]["provider"] = json!("anthropic");
    let error = f.call(&binding, "session.send", request).await.unwrap_err();
    assert_eq!(
        error.detail,
        Some(json!({"field":"service_tier","reason":"unsupported_tier"}))
    );
    assert_eq!(f.host.launches.lock().unwrap().len(), 1);
    assert_eq!(f.host.live_session_count(), 0);
    assert!(f.runner.session(&reference).unwrap().is_none());
    assert!(f
        .runner
        .existing_send(&binding, None, "first")
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn service_tier_cold_launch_accepts_and_starts_a_supported_run() {
    use std::sync::atomic::Ordering;

    let f = fixture_for(host::PI);
    f.runner.set_service_tier_for_test(true);
    f.host.cold_models.store(true, Ordering::SeqCst);
    let mut binding = owner();
    binding.identity = subc_protocol::BindIdentity::new(host::PI, "s1");
    let reference = binding.session_ref().unwrap();
    f.call(
        &binding,
        "session.send",
        send("first", Some(json!("ultrafast"))),
    )
    .await
    .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    assert!(f.host.session(|host| host.busy));
    let reply = f
        .call(&binding, "session.send_status", json!({"send_id":"first"}))
        .await
        .unwrap();
    let stored: RunRecord = f
        .runner
        .store
        .read(&reference, |tx| tx.run(reply["run_id"].as_str().unwrap()))
        .unwrap()
        .unwrap();
    assert_eq!(stored.requested_tier, ServiceTier::Ultrafast);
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
        capture(method, &answer);
    }
}

/// An API key has the speeds that its provider sells, and a Claude subscription has none.
#[tokio::test]
async fn an_api_key_takes_the_speeds_of_its_provider() {
    for (provider, tier, taken) in [
        ("openai-platform", "fast", true),
        ("openai-platform", "ultrafast", true),
        ("anthropic-platform", "fast", true),
        ("anthropic-platform", "ultrafast", false),
        ("anthropic", "fast", false),
        ("google", "fast", false),
    ] {
        let f = fixture();
        f.runner.set_service_tier_for_test(true);
        let mut request = send("first", Some(json!(tier)));
        request["model"]["provider"] = json!(provider);
        match f.call(&owner(), "session.send", request).await {
            Ok(reply) => {
                assert!(taken, "{provider} {tier}");
                assert_eq!(json!(run(&f, &reply).requested_tier), tier);
            }
            Err(refusal) => {
                assert!(!taken, "{provider} {tier}: {}", refusal.code);
                let reason = &refusal.detail.unwrap()["reason"];
                assert_eq!(reason, "unsupported_tier", "{provider} {tier}");
            }
        }
    }
    use ServiceTier::{Fast, Standard, Ultrafast};
    assert_eq!(provider_value(Fast, "anthropic-platform"), Some("fast"));
    assert_eq!(provider_value(Fast, "openai-platform"), Some("priority"));
    assert_eq!(provider_value(Ultrafast, "openai"), Some("ultrafast"));
    assert_eq!(provider_value(Standard, "anthropic-platform"), None);
}

/// Pi's extension announces Claude's fast mode in a header, so its requests are told of it.
#[tokio::test]
async fn a_fast_run_on_an_anthropic_key_says_so_with_its_limits() {
    for (provider, told) in [("anthropic-platform", true), ("openai-platform", false)] {
        let f = fixture_for(host::PI);
        f.runner.set_service_tier_for_test(true);
        let mut binding = owner();
        binding.identity = subc_protocol::BindIdentity::new(host::PI, "s1");
        let mut request = send("first", Some(json!("fast")));
        request["model"]["provider"] = json!(provider);
        f.call(&binding, "session.send", request).await.unwrap();
        let reference = binding.session_ref().unwrap();
        f.handover_finished(&reference).await;
        f.observe(&reference).await;
        let limits = f.runner.step_limits(&reference).unwrap();
        let expected = if told { json!("fast") } else { Value::Null };
        assert_eq!(limits["service_tier"], expected, "{provider}: {limits}");
    }
}

#[test]
fn a_refused_speed_is_told_apart_from_a_full_or_a_refused_account() {
    use ServiceTier::{Fast, Standard, Ultrafast};
    for (tier, status, message, refused) in [
        (Fast, 400, "Invalid value for service_tier.", true),
        (
            Fast,
            403,
            "Fast mode is not enabled for your organization.",
            true,
        ),
        (Fast, 429, "Usage credits are required for fast mode.", true),
        (Fast, 429, "Fast mode rate limit reached, try again.", false),
        (Fast, 529, "Fast mode is overloaded.", false),
        (Fast, 401, "Fast mode: invalid x-api-key", false),
        (Fast, 400, "prompt is too long", false),
        (Ultrafast, 400, "Ultrafast mode isn't available here.", true),
        (
            Fast,
            400,
            "Ultrafast processing isn't available here.",
            false,
        ),
        (Standard, 400, "Invalid value for service_tier.", false),
    ] {
        let mut run: RunRecord = serde_json::from_value(json!({
            "run_id": "r", "send_id": "s", "state": "error", "lineage": "l",
            "error": {"class": "auth_required", "provider_code": "provider_error",
                "status": status, "message": message},
        }))
        .unwrap();
        run.applied_tier = Some(tier);
        assert_eq!(name_refusal(&mut run), refused, "{status} {message}");
        let error = run.error.unwrap();
        assert_eq!(error["message"], message);
        if refused {
            assert_eq!(error["class"], "permanent");
            assert_eq!(error["provider_code"], "service_tier_unavailable");
        } else {
            assert_eq!(error["provider_code"], "provider_error");
        }
    }
}
