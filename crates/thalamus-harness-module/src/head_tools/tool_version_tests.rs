use super::*;
use crate::bridge::shim_v4::Transport;
use crate::pi_head::open::tests::{call_as, head_binding, head_plan};
use crate::runner::Runner;
use crate::runner::{
    store::{tool_call_records::ToolCallRecord, Store},
    Binding, RunRecord,
};
use crate::sqlite_integer::read_u64;
use crate::{RunnerAssembly, StoreAssembly};
use cortexkit_role_tool_provider::catalog::{schema_digest, ToolVersion};
use serde_json::json;
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;

fn version(provider: &FakeProvider, tool: &str, major: u64, minor: u64) {
    provider.tool_versions.lock().unwrap().insert(
        ("aft".into(), tool.into()),
        ToolVersion::new(major, minor, 0),
    );
}

fn bash_schema(provider: &FakeProvider, option: &str) -> Value {
    let schema = json!({"type": "object", "required": ["command"], "additionalProperties": false,
        "properties": {"command": {"type": "string"}, (option): {"type": "boolean"}}});
    provider
        .tool_schemas
        .lock()
        .unwrap()
        .insert(("aft".into(), "bash".into()), schema.clone());
    schema
}

fn definition<'a>(surface: &'a Value, tool: &str) -> &'a Value {
    surface["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|definition| definition["name"] == tool)
        .unwrap()
}

fn assert_pin(hosted: &Hosted, key: &str, pin: &str) {
    let requests = hosted.provider.requests.lock().unwrap();
    let mut calls = requests
        .iter()
        .filter(|(_, request)| request["call_key"] == key);
    assert_eq!(
        calls.next().expect("the provider received the call").1["schema_pin"],
        pin
    );
    assert!(
        calls.next().is_none(),
        "the call reached the provider twice"
    );
    let record = hosted.record(key).expect("the call was recorded");
    assert_eq!(record.schema_pin, pin);
    assert_eq!(record.state, CallState::Done);
}

#[tokio::test]
async fn a_head_dispatches_a_no_properties_tool_with_the_served_schema_pin() {
    let schema = json!({"type":"object","additionalProperties":false});
    let hosted = hosted_with_catalog(
        |provider| Arc::new(Slow(provider)),
        |provider| {
            version(provider, "bash", 2, 3);
            provider
                .tool_schemas
                .lock()
                .unwrap()
                .insert(("aft".into(), "bash".into()), schema.clone());
        },
    )
    .await;
    let digest = schema_digest(&schema).unwrap();
    let tool = definition(&hosted.surface, "bash");
    assert_eq!(tool["input_schema"], schema);
    assert_eq!(tool["schema_digest"], digest);
    hosted.bash_answers(json!({"content": [{"type": "text", "text": "RAN"}]}));
    let result = hosted
        .execute(bash("no-properties", json!({})))
        .await
        .unwrap();
    assert_eq!(result["result"]["outcome"], "completed", "{result}");
    assert_pin(
        &hosted,
        "msg_1/no-properties",
        &format!("tp2:bash:{digest}:2"),
    );
}

#[tokio::test]
async fn a_mixed_catalog_chooses_the_pin_per_tool_and_keeps_legacy_pins() {
    let hosted = hosted_with_catalog(
        |provider| Arc::new(Slow(provider)),
        |provider| {
            version(provider, "bash", 2, 3);
            version(provider, "edit", 5, 1);
        },
    )
    .await;
    for (module, name, major) in [
        ("aft", "bash", Some(2)),
        ("aft", "edit", Some(5)),
        ("aft", "read", None),
        ("prefrontal-core", "knowhow", None),
    ] {
        hosted.provider.tool_replies.lock().unwrap().insert(
            (module.into(), name.into()),
            json!({"content": [{"type": "text", "text": "RAN"}]}),
        );
        let key = format!("mixed/{name}");
        let result = hosted
            .execute(json!({"call_id": name, "call_key": key, "tool": name, "args": {}}))
            .await
            .unwrap();
        assert_eq!(result["result"]["outcome"], "completed", "{result}");
        let pin = match major {
            Some(major) => {
                let digest = definition(&hosted.surface, name)["schema_digest"]
                    .as_str()
                    .unwrap();
                format!("tp2:{name}:{digest}:{major}")
            }
            None => format!("tp1:{name}:{}:1", "a".repeat(64)),
        };
        assert_pin(&hosted, &key, &pin);
    }
}

async fn versioned_bash() -> Hosted {
    let hosted = hosted_with_catalog(
        |provider| Arc::new(Slow(provider)),
        |provider| {
            version(provider, "bash", 2, 3);
            bash_schema(provider, "offered_option");
        },
    )
    .await;
    hosted.bash_answers(json!({"content": [{"type": "text", "text": "RAN"}]}));
    hosted
}

fn offered_bash_digest(hosted: &Hosted) -> &str {
    let tool = definition(&hosted.surface, "bash");
    assert_eq!(tool["version"], "2.3.0");
    assert!(tool["input_schema"]["properties"]
        .get("offered_option")
        .is_some());
    tool["schema_digest"].as_str().unwrap()
}

#[tokio::test]
async fn the_first_dispatch_uses_the_offered_pin_after_an_upgrade_or_rollback() {
    for live_minor in [4, 2] {
        let hosted = versioned_bash().await;
        let offered = offered_bash_digest(&hosted);
        // The next call opens a cold lane. The provider serves a different schema, but
        // the call supplies only the required command, which both schemas accept.
        version(&hosted.provider, "bash", 2, live_minor);
        let live = schema_digest(&bash_schema(&hosted.provider, "live_option")).unwrap();
        assert_ne!(offered, live);
        let reply = hosted
            .execute(bash("drift", json!({"command": "true"})))
            .await
            .unwrap();
        assert_eq!(reply["result"]["outcome"], "completed", "{reply}");
        assert_pin(&hosted, "msg_1/drift", &format!("tp2:bash:{offered}:2"));
    }
}

#[tokio::test]
async fn the_pin_changes_when_the_host_confirms_the_new_surface() {
    let hosted = versioned_bash().await;
    let plan = head_plan(false, false, false);
    let mut binding = head_binding(SESSION, "prefrontal-core");
    binding.stamp.as_mut().unwrap().scope_ref = "head-tools-test".into();
    call_as(
        &hosted.runner,
        &binding,
        "session.adopt",
        json!({"send_id": "adopt", "plan": plan}),
    )
    .await
    .unwrap();

    version(&hosted.provider, "bash", 2, 4);
    let live = schema_digest(&bash_schema(&hosted.provider, "live_option")).unwrap();
    let offered = offered_bash_digest(&hosted);
    assert_ne!(offered, live);
    call_as(
        &hosted.runner,
        &binding,
        "session.refresh",
        json!({"generation": 1, "policy": "immediately", "plan": plan}),
    )
    .await
    .unwrap();
    let install = hosted
        .runner
        .run_start_surface(&hosted.reference)
        .await
        .unwrap();
    assert_eq!(install["install"], true, "{install}");
    assert_eq!(definition(&install, "bash")["schema_digest"], live);
    let still_offered = hosted
        .runner
        .surface_in_effect(&hosted.reference)
        .await
        .unwrap();
    assert_eq!(definition(&still_offered, "bash")["schema_digest"], offered);
    hosted
        .execute(bash("before", json!({"command": "true"})))
        .await
        .unwrap();
    assert_pin(&hosted, "msg_1/before", &format!("tp2:bash:{offered}:2"));

    let applied = hosted
        .runner
        .confirm_surface(&hosted.reference, 1, true, "")
        .await
        .unwrap();
    assert_eq!(definition(&applied, "bash")["schema_digest"], live);
    hosted
        .execute(bash("after", json!({"command": "true"})))
        .await
        .unwrap();
    assert_pin(&hosted, "msg_1/after", &format!("tp2:bash:{live}:2"));
    assert_pin(&hosted, "msg_1/before", &format!("tp2:bash:{offered}:2"));
}

use crate::runner::plan_notes::{forms, First, RunStart};

fn plan_reads(hosted: &Hosted) -> Vec<(String, Value)> {
    hosted
        .provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, request)| {
            request["name"] == "tool.catalog" && request["arguments"]["composition"].is_object()
        })
        .map(|(provider, request)| (provider.clone(), request["arguments"].clone()))
        .collect()
}

async fn refresh_owner(hosted: &Hosted) -> (Binding, Value) {
    let plan = head_plan(false, false, false);
    let mut binding = head_binding(SESSION, "prefrontal-core");
    binding.stamp.as_mut().unwrap().scope_ref = "head-tools-test".into();
    call_as(
        &hosted.runner,
        &binding,
        "session.adopt",
        json!({"send_id": "adopt", "plan": plan}),
    )
    .await
    .unwrap();
    (binding, plan)
}

fn remove_aft_tool_item(plan: &mut Value, keep_provider: bool) {
    plan["tool_items"]
        .as_array_mut()
        .unwrap()
        .retain(|item| item["provider"] != "aft");
    let providers = plan["composition"]["providers"].as_array_mut().unwrap();
    if keep_provider {
        let aft = providers
            .iter_mut()
            .find(|item| item["provider"] == "aft")
            .unwrap();
        aft["tools"] = json!([]);
    } else {
        providers.retain(|item| item["provider"] != "aft");
    }
    plan["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &plan["composition"]
    )
    .unwrap());
}

#[tokio::test]
async fn refresh_refetch_validates_its_shape_and_the_replacement_plan() {
    let hosted = versioned_bash().await;
    let (owner, plan) = refresh_owner(&hosted).await;
    let refresh = |params| call_as(&hosted.runner, &owner, "session.refresh", params);
    let mut request = json!({"generation": 1, "policy": "immediately", "plan": plan});
    let before = plan_reads(&hosted);

    for invalid in [json!(["outside-the-plan"]), json!(null), json!("aft")] {
        request["refetch"] = invalid;
        let refused = refresh(request.clone()).await.unwrap_err();
        assert_eq!(refused.code, "invalid_params");
        assert_eq!(refused.detail, Some(json!({"field": "refetch"})));
    }
    assert_eq!(plan_reads(&hosted), before);

    request["refetch"] = json!([]);
    let accepted = refresh(request.clone()).await.unwrap();
    let before = plan_reads(&hosted);
    request.as_object_mut().unwrap().remove("refetch");
    assert_eq!(refresh(request).await.unwrap(), accepted);
    assert_eq!(plan_reads(&hosted), before);

    let mut replacement = plan;
    remove_aft_tool_item(&mut replacement, false);
    replacement["system_text_items"]
        .as_array_mut()
        .unwrap()
        .retain(|item| item["provider"] != "aft");
    let request = json!({"generation": 2, "policy": "immediately", "plan": replacement,
        "refetch": ["aft"]});
    let refused = refresh(request.clone()).await.unwrap_err();
    assert_eq!(refused.code, "invalid_params");
    assert_eq!(refused.detail, Some(json!({"field": "refetch"})));
    assert_eq!(plan_reads(&hosted), before);
    let mut request = request;
    request["refetch"] = json!(["prefrontal-core"]);
    assert_eq!(refresh(request).await.unwrap()["accepted_generation"], 2);
}

#[tokio::test]
async fn refresh_refetch_reads_each_item_once_and_repeats_only_the_same_request() {
    let hosted = versioned_bash().await;
    let (owner, plan) = refresh_owner(&hosted).await;
    let admission = plan_reads(&hosted);
    let admission = &admission[admission.len() - 2..];
    hosted
        .runner
        .warm_tool_catalogs_for_test(&hosted.reference, hosted.runner.now())
        .await;
    let before = plan_reads(&hosted).len();
    let refresh = |params| call_as(&hosted.runner, &owner, "session.refresh", params);
    let mut request = json!({"generation": 1, "policy": "immediately", "plan": plan,
        "refetch": ["aft"]});
    let accepted = refresh(request.clone()).await.unwrap();
    assert_eq!(accepted["applies_from_next_run"], true);
    assert_eq!(&plan_reads(&hosted)[before..], admission);

    assert_eq!(refresh(request.clone()).await.unwrap(), accepted);
    request["refetch"] = json!(["prefrontal-core"]);
    let refused = refresh(request).await.unwrap_err();
    assert_eq!(refused.code, "generation_stale");
    assert_eq!(&plan_reads(&hosted)[before..], admission);
}

#[tokio::test]
async fn refresh_refetch_keeps_the_pending_surface_when_a_named_read_fails() {
    let hosted = versioned_bash().await;
    let (owner, plan) = refresh_owner(&hosted).await;
    let refresh = |params| call_as(&hosted.runner, &owner, "session.refresh", params);
    version(&hosted.provider, "bash", 3, 0);
    let mut request = json!({"generation": 1, "policy": "on_prefix_rebuild", "plan": plan,
        "refetch": ["aft"]});
    refresh(request.clone()).await.unwrap();
    let before = hosted.runner.session(&hosted.reference).unwrap().unwrap();

    version(&hosted.provider, "bash", 4, 0);
    hosted
        .provider
        .full_catalog_down
        .lock()
        .unwrap()
        .insert("aft".into());
    request["generation"] = json!(2);
    let refused = refresh(request.clone()).await.unwrap_err();
    assert_eq!(refused.code, "fetch_unavailable");
    assert_eq!(refused.detail.unwrap()["provider"], "aft");
    let after = hosted.runner.session(&hosted.reference).unwrap().unwrap();
    assert_eq!(after.baseline, before.baseline);
    assert_eq!(after.change, before.change);
    assert_eq!(
        offered_bash_digest(&hosted),
        definition(
            &hosted
                .runner
                .surface_in_effect(&hosted.reference)
                .await
                .unwrap(),
            "bash"
        )["schema_digest"]
    );

    hosted.provider.full_catalog_down.lock().unwrap().clear();
    assert_eq!(refresh(request).await.unwrap()["accepted_generation"], 2);
}

#[tokio::test]
async fn refresh_refetch_reports_a_failed_named_optional_catalog() {
    let hosted = versioned_bash().await;
    let (owner, mut plan) = refresh_owner(&hosted).await;
    remove_aft_tool_item(&mut plan, true);
    let aft = plan["system_text_items"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|item| item["provider"] == "aft")
        .unwrap();
    aft["optional"] = json!(true);
    hosted
        .provider
        .full_catalog_down
        .lock()
        .unwrap()
        .insert("aft".into());

    let mut request = json!({"generation": 1, "policy": "immediately", "plan": plan,
        "refetch": ["aft"]});
    let refresh = |params| call_as(&hosted.runner, &owner, "session.refresh", params);
    let refused = refresh(request.clone()).await.unwrap_err();
    assert_eq!(refused.code, "fetch_unavailable");
    assert_eq!(refused.detail.unwrap()["provider"], "aft");
    request.as_object_mut().unwrap().remove("refetch");
    assert_eq!(refresh(request).await.unwrap()["accepted_generation"], 1);
}

#[tokio::test]
async fn tool_versions_preserves_legacy_schema_refresh() {
    let hosted = hosted_with_catalog(
        |provider| Arc::new(Slow(provider)),
        |provider| {
            bash_schema(provider, "old_option");
        },
    )
    .await;
    let (owner, plan) = refresh_owner(&hosted).await;
    let original = definition(&hosted.surface, "bash");
    assert!(original["version"].is_null());
    let fresh_schema = bash_schema(&hosted.provider, "new_option");
    assert_ne!(original["input_schema"], fresh_schema);
    let mut expected_tools = hosted.surface["tools"].clone();
    expected_tools
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|tool| tool["name"] == "bash")
        .unwrap()["input_schema"] = fresh_schema.clone();
    let expected_digest =
        cortexkit_role_tool_provider::catalog::composition_digest(&expected_tools).unwrap();

    let reply = call_as(
        &hosted.runner,
        &owner,
        "session.refresh",
        json!({"generation": 1, "policy": "on_prefix_rebuild", "plan": plan}),
    )
    .await
    .unwrap();

    let session = hosted.runner.session(&hosted.reference).unwrap().unwrap();
    let pending = session.change.pending.unwrap();
    let tools = pending.tool_definitions.as_deref().unwrap();
    let offered = json!({"tools": tools});
    let bash = definition(&offered, "bash");
    assert_eq!(bash["input_schema"], fresh_schema);
    assert!(bash["version"].is_null());
    assert_eq!(pending.tools_digest.unwrap(), expected_digest);
    assert!(pending.tools_changed);
    assert_eq!(reply["applies_from_next_run"], false);
}

#[tokio::test]
async fn refresh_refetch_takes_the_named_major_only_at_the_requested_rung() {
    let hosted = hosted_with_catalog(
        |provider| Arc::new(Slow(provider)),
        |provider| {
            version(provider, "bash", 2, 3);
            version(provider, "read", 2, 1);
            bash_schema(provider, "offered_option");
            for name in ["ask", "knowhow"] {
                provider.tool_versions.lock().unwrap().insert(
                    ("prefrontal-core".into(), name.into()),
                    ToolVersion::new(1, 0, 0),
                );
            }
        },
    )
    .await;
    hosted.bash_answers(json!({"content": [{"type": "text", "text": "RAN"}]}));
    let (owner, plan) = refresh_owner(&hosted).await;

    version(&hosted.provider, "bash", 3, 0);
    version(&hosted.provider, "edit", 1, 0);
    hosted
        .provider
        .tool_versions
        .lock()
        .unwrap()
        .remove(&("aft".into(), "read".into()));
    let accepted_schema =
        schema_digest(&bash_schema(&hosted.provider, "owner_authorized")).unwrap();
    for (name, major) in [("ask", 2), ("knowhow", 1)] {
        hosted.provider.tool_versions.lock().unwrap().insert(
            ("prefrontal-core".into(), name.into()),
            ToolVersion::new(major, 1, 0),
        );
    }

    let reply = call_as(
        &hosted.runner,
        &owner,
        "session.refresh",
        json!({"generation": 1, "policy": "on_prefix_rebuild", "plan": plan, "refetch": ["aft"]}),
    )
    .await
    .unwrap();
    assert_eq!(reply["applies_from_next_run"], false);
    let surface = || hosted.runner.run_start_surface(&hosted.reference);
    let waiting = surface().await.unwrap();
    assert!(waiting.get("install").is_none());
    assert_eq!(definition(&waiting, "bash")["version"], "2.3.0");

    version(&hosted.provider, "bash", 3, 1);
    bash_schema(&hosted.provider, "later_option");
    hosted
        .provider
        .catalog_salt
        .lock()
        .unwrap()
        .insert("aft".into(), "-later".into());
    let before = plan_reads(&hosted).len();
    // The refresh read the catalogs it admitted; probe as if one probe interval had passed.
    hosted.runner.age_catalog_probes_for_test(&hosted.reference);
    hosted
        .runner
        .warm_tool_catalogs_for_test(&hosted.reference, hosted.runner.now())
        .await;
    let reads = plan_reads(&hosted);
    assert_eq!(reads.len(), before + 1);
    assert_eq!(reads[before].0, "prefrontal-core");
    assert_eq!(reads[before].1["digest_only"], true);
    call_as(
        &hosted.runner,
        &owner,
        "session.flush_prefix",
        json!({"send_id": "apply-refetch"}),
    )
    .await
    .unwrap();
    assert!(hosted
        .runner
        .discover_run_start_surface(&hosted.reference)
        .await
        .unwrap()
        .is_none());
    let offered = surface().await.unwrap();
    assert_eq!(offered["install"], true);
    assert_eq!(definition(&offered, "bash")["version"], "3.0.0");
    assert_eq!(
        definition(&offered, "bash")["schema_digest"],
        accepted_schema
    );
    assert_eq!(definition(&offered, "edit")["version"], "1.0.0");
    assert!(definition(&offered, "read")["version"].is_null());
    assert_eq!(definition(&offered, "ask")["version"], "1.0.0");
    assert_eq!(definition(&offered, "knowhow")["version"], "1.1.0");

    hosted
        .runner
        .confirm_surface(&hosted.reference, 1, true, "")
        .await
        .unwrap();
    hosted
        .execute(bash("refetched", json!({"command": "true"})))
        .await
        .unwrap();
    assert_pin(
        &hosted,
        "msg_1/refetched",
        &format!("tp2:bash:{accepted_schema}:3"),
    );
}

async fn route_point(hosted: &Hosted, model: &str) -> bool {
    hosted
        .runner
        .run_start_reconcile(
            &hosted.reference,
            Some(model),
            Some(forms::SYSTEM),
            RunStart::Runner,
        )
        .await
        .unwrap()
}

fn advance_catalog(hosted: &Hosted) -> String {
    version(&hosted.provider, "bash", 2, 4);
    hosted
        .provider
        .catalog_salt
        .lock()
        .unwrap()
        .insert("aft".into(), "-next".into());
    schema_digest(&bash_schema(&hosted.provider, "fold_option")).unwrap()
}

#[tokio::test]
async fn reconcile_run_start_consumes_no_provider_traffic() {
    let hosted = versioned_bash().await;
    advance_catalog(&hosted);
    assert!(!route_point(&hosted, "p/first").await);
    assert!(route_point(&hosted, "p/second").await);
    let before = plan_reads(&hosted);
    let offered = hosted
        .runner
        .discover_run_start_surface(&hosted.reference)
        .await
        .unwrap();
    assert_eq!(
        plan_reads(&hosted),
        before,
        "the first request must not call a tool provider"
    );
    assert!(
        offered.is_none(),
        "a run without a ready evaluation keeps its surface"
    );
}

#[tokio::test]
async fn reconcile_discovery_a_hung_provider_does_not_delay_the_first_request() {
    use std::sync::atomic::Ordering;

    let hosted = versioned_bash().await;
    advance_catalog(&hosted);
    // Admission read the catalogs just now; probe as if one probe interval had passed.
    hosted.runner.age_catalog_probes_for_test(&hosted.reference);
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *hosted.provider.catalog_gate.lock().unwrap() = Some(gate.clone());
    let runner = hosted.runner.clone();
    let reference = hosted.reference.clone();
    let warm = tokio::spawn(async move {
        runner
            .warm_tool_catalogs_for_test(&reference, runner.now())
            .await;
    });
    tokio::time::timeout(Duration::from_secs(3), async {
        while hosted.provider.catalog_waits.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the background catalog is waiting for its provider");

    let surface = tokio::time::timeout(Duration::from_millis(500), async {
        assert!(!route_point(&hosted, "p/first").await);
        assert!(route_point(&hosted, "p/second").await);
        assert!(hosted
            .runner
            .discover_run_start_surface(&hosted.reference)
            .await
            .unwrap()
            .is_none());
        hosted
            .runner
            .run_start_surface(&hosted.reference)
            .await
            .unwrap()
    })
    .await
    .expect("run-start bookkeeping and the surface answer need no provider I/O");
    assert_eq!(
        definition(&surface, "bash")["schema_digest"],
        offered_bash_digest(&hosted)
    );
    assert!(!warm.is_finished(), "the provider still hasn't answered");
    gate.add_permits(3);
    warm.await.unwrap();
}

#[tokio::test]
async fn reconcile_discovery_uses_exact_requests_and_commits_pins_only_on_confirmation() {
    let hosted = versioned_bash().await;
    let admission = plan_reads(&hosted);
    let old_pin = format!("tp2:bash:{}:2", offered_bash_digest(&hosted));
    let original = hosted.runner.session(&hosted.reference).unwrap().unwrap();
    let new_schema = advance_catalog(&hosted);
    let new_pin = format!("tp2:bash:{new_schema}:2");
    // Admission read the catalogs just now; the first probe below comes one probe
    // interval later.
    hosted.runner.age_catalog_probes_for_test(&hosted.reference);
    let now = hosted.runner.now();
    let warm = |minutes: u64| {
        hosted
            .runner
            .warm_tool_catalogs_for_test(&hosted.reference, now + minutes * 60_000)
    };

    assert!(!route_point(&hosted, "p/first").await);
    assert!(!route_point(&hosted, "p/first").await);
    assert_eq!(plan_reads(&hosted), admission);

    let offer = |hosted: &Hosted| {
        let runner = hosted.runner.clone();
        let reference = hosted.reference.clone();
        async move { runner.discover_run_start_surface(&reference).await.unwrap() }
    };
    hosted
        .provider
        .full_catalog_down
        .lock()
        .unwrap()
        .insert("aft".into());
    warm(0).await;
    assert!(route_point(&hosted, "p/unavailable").await);
    assert!(offer(&hosted).await.is_none());
    let reads = plan_reads(&hosted);
    let reads = &reads[admission.len()..];
    assert_eq!(
        reads.len(),
        3,
        "two provider probes, one changed full read: {reads:?}"
    );
    for provider in ["aft", "prefrontal-core"] {
        let initial = admission.iter().find(|(id, _)| id == provider).unwrap();
        let mut probe = reads
            .iter()
            .find(|(id, req)| id == provider && req["digest_only"] == true)
            .unwrap()
            .1
            .clone();
        probe.as_object_mut().unwrap().remove("digest_only");
        assert_eq!(
            probe, initial.1,
            "probe must be the admitted catalog request"
        );
    }
    let aft_full = &reads
        .iter()
        .find(|(id, req)| id == "aft" && req["digest_only"].is_null())
        .unwrap()
        .1;
    assert_eq!(
        aft_full,
        &admission.iter().find(|(id, _)| id == "aft").unwrap().1
    );

    hosted.provider.full_catalog_down.lock().unwrap().clear();
    let before = plan_reads(&hosted).len();
    warm(59).await;
    assert_eq!(
        plan_reads(&hosted).len(),
        before,
        "failed reads also use the hourly probe allowance"
    );
    warm(60).await;
    assert!(route_point(&hosted, "p/failed_install").await);
    let offered = offer(&hosted)
        .await
        .expect("the same digest must be retried");
    let generation = original.baseline.applied_generation;
    assert_eq!(offered["generation"], generation);
    assert_eq!(offered["install"], true);
    assert_eq!(definition(&offered, "bash")["schema_digest"], new_schema);
    let current = hosted.runner.session(&hosted.reference).unwrap().unwrap();
    assert_eq!(current.change.tools_digest, original.change.tools_digest);
    hosted
        .execute(bash("unconfirmed", json!({"command":"true"})))
        .await
        .unwrap();
    assert_pin(&hosted, "msg_1/unconfirmed", &old_pin);

    let backed_out = hosted
        .runner
        .confirm_surface(&hosted.reference, generation, false, "not installed")
        .await
        .unwrap();
    assert_eq!(
        definition(&backed_out, "bash")["schema_digest"],
        offered_bash_digest(&hosted)
    );
    hosted
        .execute(bash("backed-out", json!({"command":"true"})))
        .await
        .unwrap();
    assert_pin(&hosted, "msg_1/backed-out", &old_pin);
    warm(120).await;
    assert!(route_point(&hosted, "p/confirmed").await);
    assert!(
        offer(&hosted).await.is_some(),
        "failed install must not advance the baseline"
    );
    let applied = hosted
        .runner
        .confirm_surface(&hosted.reference, generation, true, "")
        .await
        .unwrap();
    assert_eq!(definition(&applied, "bash")["schema_digest"], new_schema);
    hosted
        .execute(bash("new", json!({"command":"true"})))
        .await
        .unwrap();
    assert_pin(&hosted, "msg_1/new", &new_pin);
    assert_pin(&hosted, "msg_1/unconfirmed", &old_pin);
    let current = hosted.runner.session(&hosted.reference).unwrap().unwrap();
    assert_eq!(
        current.baseline, original.baseline,
        "discovery must spend no owner generation"
    );
    assert_ne!(current.change.tools_digest, original.change.tools_digest);

    let before = plan_reads(&hosted).len();
    warm(180).await;
    assert!(route_point(&hosted, "p/unchanged").await);
    assert!(offer(&hosted).await.is_none());
    let unchanged = plan_reads(&hosted);
    assert_eq!(unchanged.len(), before + 2);
    assert!(unchanged[before..]
        .iter()
        .all(|(_, read)| read["digest_only"] == true));
}

#[tokio::test]
async fn reconcile_discovery_skips_mid_run_unsaved_requests_and_claude_code() {
    let hosted = versioned_bash().await;
    bind_and_start_run(&hosted).await;
    route_point(&hosted, "p/original").await;
    let first = |mid: &str| First::Transcript {
        mid: Some(mid.into()),
    };
    hosted
        .runner
        .record_request_first(&hosted.reference, first("first"))
        .await
        .unwrap();
    advance_catalog(&hosted);
    let before = plan_reads(&hosted);
    assert!(!route_point(&hosted, "p/mid_run").await);
    assert!(!hosted
        .runner
        .reconcile_on_first_change(
            &hosted.reference,
            &first("changed"),
            RunStart::Runner,
            false
        )
        .await
        .unwrap());
    assert_eq!(plan_reads(&hosted), before);

    let store = Store::open(hosted.store.clone()).unwrap();
    let mut session = hosted.runner.session(&hosted.reference).unwrap().unwrap();
    let generation = session.baseline.applied_generation;
    store
        .write(&hosted.reference, |tx| {
            tx.save_tool_catalogs(true, generation, generation, &[], 0)
        })
        .unwrap();
    assert!(hosted
        .runner
        .reconcile_on_first_change(&hosted.reference, &first("changed"), RunStart::Host, false)
        .await
        .unwrap());
    hosted
        .runner
        .warm_tool_catalogs_for_test(&hosted.reference, hosted.runner.now())
        .await;
    assert!(hosted
        .runner
        .discover_run_start_surface(&hosted.reference)
        .await
        .unwrap()
        .is_none());
    assert_eq!(
        plan_reads(&hosted),
        before,
        "cannot guess the admitted request"
    );

    session.harness = crate::runner::host::CLAUDE_CODE.to_owned();
    hosted.runner.enable_tool_versions_for_test();
    store
        .write(&hosted.reference, |tx| {
            tx.put_session(&session, crate::now().0)
        })
        .unwrap();
    let surface = hosted.runner.surface_on_record(&hosted.reference).unwrap();
    hosted
        .runner
        .warm_tool_catalogs_for_test(&hosted.reference, hosted.runner.now())
        .await;
    assert!(!hosted
        .runner
        .reconcile_on_first_change(&hosted.reference, &first("changed"), RunStart::Host, false)
        .await
        .unwrap());
    assert!(hosted
        .runner
        .discover_run_start_surface(&hosted.reference)
        .await
        .unwrap()
        .is_none());
    assert_eq!(
        hosted.runner.surface_on_record(&hosted.reference).unwrap(),
        surface
    );
    assert_eq!(plan_reads(&hosted), before);
    let rows = store
        .snapshot(&hosted.reference, |tx| {
            Ok((
                tx.tool_catalogs(generation)?.len(),
                tx.has_tool_catalog_candidate()?,
            ))
        })
        .unwrap();
    assert_eq!(rows, (0, false));
}

const REFUSED_KEY: &str = "msg_1/incompatible";
const RUN: &str = "test-run";

async fn bind_and_start_run(hosted: &Hosted) -> Binding {
    let mut binding = head_binding(SESSION, "prefrontal-core");
    binding.stamp.as_mut().unwrap().scope_ref = "head-tools-test".into();
    call_as(
        &hosted.runner,
        &binding,
        "session.adopt",
        json!({"send_id": "adopt", "plan": head_plan(false, false, false)}),
    )
    .await
    .unwrap();
    // The stand-in drives the tool hook, not Pi's process. Start the run at the point
    // where the user's prompt has already landed and the tool can be called.
    let session = hosted.runner.session(&hosted.reference).unwrap().unwrap();
    let run: RunRecord = serde_json::from_value(json!({
        "run_id": RUN, "lineage": session.lineage, "send_id": "prompt", "state": "active",
        "start_message": "msg_user", "started_at": crate::now().0,
    }))
    .unwrap();
    Store::open(hosted.store.clone())
        .unwrap()
        .write(&hosted.reference, |tx| {
            tx.put_run(RUN, &run)?;
            tx.event(json!({"event": "run_started", "run_id": RUN}));
            Ok(())
        })
        .unwrap();
    assert_eq!(
        hosted.runner.active_run_id(&hosted.reference).as_deref(),
        Some(RUN)
    );
    binding
}

fn bump_bash(hosted: &Hosted) -> Value {
    let expected = format!("tp2:bash:{}:2", offered_bash_digest(hosted));
    version(&hosted.provider, "bash", 3, 0);
    let digest = schema_digest(&bash_schema(&hosted.provider, "major_three_option")).unwrap();
    let current = format!("tp2:bash:{digest}:3");
    json!({"tool": "bash", "expected": expected, "current": current})
}

fn refusal_is_done(hosted: &Hosted, reply: &Value, detail: &Value) {
    assert_eq!(reply["result"]["outcome"], "provider_error", "{reply}");
    assert_eq!(reply["result"]["code"], "tool_major_changed", "{reply}");
    assert_eq!(reply["result"]["detail"], *detail);
    assert_pin(hosted, REFUSED_KEY, detail["expected"].as_str().unwrap());
    let record = hosted.record(REFUSED_KEY).unwrap();
    assert_eq!(record.dispatches, 1);
    assert_eq!(record.outcome.as_ref(), reply.get("result"));
}

fn tool_changes(store: &cortexkit_store::SqliteStore) -> u64 {
    store
        .with_read(|conn| {
            conn.query_row(
                "SELECT count(*) FROM harness_runner_tool_change",
                [],
                |row| read_u64(row, 0),
            )
        })
        .unwrap()
}

fn expected_change(detail: &Value) -> Value {
    json!({"type": "tool_changed", "provider": "aft", "tool": "bash",
        "expected": detail["expected"], "current": detail["current"]})
}

fn changes(frames: Vec<Value>) -> Vec<Value> {
    frames
        .into_iter()
        .filter(|frame| frame["event"]["type"] == "tool_changed")
        .collect()
}

#[tokio::test]
async fn a_failed_tool_changed_insert_rolls_back_the_call_outcome() {
    let hosted = versioned_bash().await;
    bind_and_start_run(&hosted).await;
    let detail = bump_bash(&hosted);
    let record = ToolCallRecord {
        tool_route: None,
        call_key: REFUSED_KEY.into(),
        tool_call_id: "incompatible".into(),
        incarnation: "test-instance".into(),
        provider: "aft".into(),
        tool: "bash".into(),
        schema_pin: detail["expected"].as_str().unwrap().into(),
        args_digest: "args".into(),
        args: None,
        execution_mode: None,
        scope: "{}".into(),
        deadline_at: crate::now().0 + 60_000,
        state: CallState::Dispatched,
        outcome: None,
        provider_key: REFUSED_KEY.into(),
        dispatches: 1,
        withdrawal: None,
        pre_tool: None,
    };
    assert!(hosted
        .runner
        .record_tool_call(&hosted.reference, &record)
        .unwrap());
    hosted
        .store
        .with_conn_fenced(|tx| {
            tx.execute_batch(
                "CREATE TRIGGER reject_tool_changed BEFORE INSERT ON harness_runner_tool_change \
         BEGIN SELECT RAISE(ABORT,'injected tool_changed failure'); END",
            )
        })
        .unwrap();
    let outcome =
        json!({"outcome": "provider_error", "code": "tool_major_changed", "detail": detail});
    let settle = || {
        hosted.runner.settle_tool_call(
            &hosted.reference,
            REFUSED_KEY,
            &record.incarnation,
            1,
            &outcome,
        )
    };
    let error = settle().expect_err("the event insert must belong to the outcome transaction");
    assert!(
        error.to_string().contains("injected tool_changed failure"),
        "{error}"
    );
    assert_eq!(hosted.record(REFUSED_KEY).unwrap(), record);
    assert_eq!(tool_changes(&hosted.store), 0);
    hosted
        .store
        .with_conn_fenced(|tx| tx.execute_batch("DROP TRIGGER reject_tool_changed"))
        .unwrap();
    assert!(settle().unwrap());
    assert!(!settle().unwrap());
    let settled = hosted.record(REFUSED_KEY).unwrap();
    assert_eq!(settled.state, CallState::Done);
    assert_eq!(settled.outcome, Some(outcome));
    assert_eq!(tool_changes(&hosted.store), 1);
}

#[tokio::test]
async fn a_major_refusal_wakes_a_live_subscriber_with_one_tool_changed() {
    let hosted = versioned_bash().await;
    let binding = bind_and_start_run(&hosted).await;
    let detail = bump_bash(&hosted);
    let mut live = hosted.runner.subscribe(&binding, &json!({})).await.unwrap();
    let receive = async {
        loop {
            let frames = changes(hosted.runner.next_events(&mut live).await.unwrap());
            if !frames.is_empty() {
                return frames;
            }
        }
    };
    let call = bash("incompatible", json!({"command": "true"}));
    let (frames, first) = tokio::join!(
        tokio::time::timeout(Duration::from_secs(3), receive),
        hosted.execute(call.clone()),
    );
    let first = first.unwrap();
    refusal_is_done(&hosted, &first, &detail);
    let frames = frames.expect("a committed tool_changed must wake the live subscription");
    assert_eq!(frames.len(), 1, "{frames:?}");
    assert_eq!(frames[0]["kind"], "control");
    assert_eq!(frames[0]["event"], expected_change(&detail));
    assert!(frames[0]["cursor"].is_object());
    assert_eq!(hosted.execute(call).await.unwrap(), first);
    assert_eq!(hosted.runs("bash"), 1);
    assert_eq!(tool_changes(&hosted.store), 1);
    assert!(changes(hosted.runner.poll(&mut live).unwrap()).is_empty());
}

#[tokio::test]
async fn claude_code_without_tool_versions_refuses_refetch_and_keeps_major_refusals_private() {
    let hosted = versioned_bash().await;
    let binding = bind_and_start_run(&hosted).await;
    // Reuse the stand-in tool dispatch while exercising the shared runner's decisions
    // for a stored Claude Code session.
    let mut session = hosted.runner.session(&hosted.reference).unwrap().unwrap();
    session.harness = crate::runner::host::CLAUDE_CODE.to_owned();
    Store::open(hosted.store.clone())
        .unwrap()
        .write(&hosted.reference, |tx| {
            tx.put_session(&session, crate::now().0)
        })
        .unwrap();
    let before = plan_reads(&hosted);
    let refused = call_as(
        &hosted.runner,
        &binding,
        "session.refresh",
        json!({"generation": 1, "policy": "immediately", "plan": head_plan(false, false, false),
            "refetch": ["aft"]}),
    )
    .await
    .unwrap_err();
    assert_eq!(refused.code, "invalid_params");
    assert_eq!(refused.detail, Some(json!({"field": "refetch"})));
    assert_eq!(plan_reads(&hosted), before);

    let detail = bump_bash(&hosted);
    let mut live = hosted.runner.subscribe(&binding, &json!({})).await.unwrap();
    let cursor = live.after.as_ref().unwrap().to_head();
    let call = bash("incompatible", json!({"command": "true"}));
    let first = hosted.execute(call.clone()).await.unwrap();
    refusal_is_done(&hosted, &first, &detail);
    assert_eq!(hosted.execute(call).await.unwrap(), first);
    assert_eq!(hosted.runs("bash"), 1);
    assert_eq!(tool_changes(&hosted.store), 0);
    assert!(changes(hosted.runner.poll(&mut live).unwrap()).is_empty());
    let mut replay = hosted
        .runner
        .subscribe(&binding, &json!({"from": cursor}))
        .await
        .unwrap();
    assert!(changes(hosted.runner.poll(&mut replay).unwrap()).is_empty());
}

#[test]
fn a_major_refusal_is_done_and_never_resent_after_the_store_reopens() {
    let call = bash("incompatible", json!({"command": "true"}));
    let (dir, provider, reference, binding, cursor, first) = {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let hosted = versioned_bash().await;
            let binding = bind_and_start_run(&hosted).await;
            let cursor = hosted
                .runner
                .subscribe(&binding, &json!({}))
                .await
                .unwrap()
                .after
                .unwrap()
                .to_head();
            // Recovery is allowed to resend lost pure calls, but not a recorded refusal.
            hosted.bash_is(ExecutionMode::Pure);
            let detail = bump_bash(&hosted);
            let first = hosted.execute(call.clone()).await.unwrap();
            refusal_is_done(&hosted, &first, &detail);
            let record = hosted.record(REFUSED_KEY).unwrap();
            assert_eq!(record.execution_mode.as_deref(), Some("pure"));
            assert_eq!(hosted.execute(call.clone()).await.unwrap(), first);
            // Nobody polled a subscription before this module stopped.
            (
                hosted._dir,
                hosted.provider,
                hosted.reference,
                binding,
                cursor,
                first,
            )
        })
    };

    let path = dir.path().join("store.db");
    crate::tests::await_lease(&path, Duration::from_secs(30));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let (store, ledger) = crate::tests::open(&path);
        let host = Arc::new(crate::pi_head::PiHeadHost::new(ledger.clone()).unwrap());
        let runner = Runner::pi_heads_with(
            store.clone(),
            crate::high_water::test_handle(&store),
            ledger.clone(),
            host.clone(),
            Some(Arc::new(ProviderHandle(provider.clone()))),
        )
        .unwrap();
        let transport = Arc::new(Transport::default());
        transport.set_ingest(runner.clone());
        let tools = HeadTools::new(runner.clone(), transport, ledger, Some(host));
        assert_eq!(runner.active_run_id(&reference).as_deref(), Some(RUN));
        tools.resume();
        for op in [ToolOp::Wait, ToolOp::Execute] {
            let reply = tools
                .call(
                    tools.notice_target(&reference),
                    &reference,
                    SESSION,
                    op,
                    &call,
                )
                .await
                .unwrap();
            assert_eq!(reply, first);
        }
        let record = runner
            .tool_call_record(&reference, REFUSED_KEY)
            .unwrap()
            .unwrap();
        assert_eq!(record.state, CallState::Done);
        assert_eq!(
            record.schema_pin,
            first["result"]["detail"]["expected"].as_str().unwrap()
        );
        assert_eq!(record.dispatches, 1);
        assert_eq!(tool_changes(&store), 1);
        let mut replayed = None;
        for _ in 0..2 {
            let mut replay = runner.subscribe(&binding, &json!({"from": cursor})).await.unwrap();
            let frames = changes(runner.poll(&mut replay).unwrap());
            assert_eq!(frames.len(), 1, "one durable tool_changed must replay: {frames:?}");
            assert_eq!(frames[0]["event"], expected_change(&first["result"]["detail"]));
            assert!(changes(runner.poll(&mut replay).unwrap()).is_empty());
            if let Some(previous) = &replayed {
                assert_eq!(&frames, previous);
            }
            replayed = Some(frames);
        }
        assert_eq!(tool_changes(&store), 1);
        // Simulate a downgraded writer, which only allocates against the old log.
        // A client resuming from the tool change must still see that writer's event.
        store.with_conn_fenced(|tx| tx.execute(
            "INSERT INTO harness_runner_event (session_ref,wal_seq,sub_index,event) \
             VALUES (?1,(SELECT COALESCE(MAX(wal_seq),0)+1 FROM harness_runner_event \
             WHERE session_ref=?1),0,'{\"event\":{\"type\":\"message_finished\",\"mid\":\"older-writer\"}}')",
            [&reference],
        )).unwrap();
        let change_cursor = replayed.unwrap()[0]["cursor"].clone();
        let mut after_change = runner.subscribe(&binding, &json!({"from": change_cursor})).await.unwrap();
        let frames = runner.poll(&mut after_change).unwrap();
        assert_eq!(frames.len(), 1, "{frames:?}");
        assert_eq!(frames[0]["event"], json!({"type":"message_finished","mid":"older-writer"}));
        let requests = provider.requests.lock().unwrap();
        assert_eq!(
            requests
                .iter()
                .filter(|(_, request)| request["name"] == "bash")
                .count(),
            1
        );
    });
}

#[tokio::test]
#[ignore = "writes the private fixture for tests/tool_version_downgrade/run.sh"]
async fn write_store_for_tool_version_downgrade() {
    let out = std::path::PathBuf::from(
        std::env::var_os("THALAMUS_TOOL_VERSION_DOWNGRADE_DIR")
            .expect("run tests/tool_version_downgrade/run.sh to set up the private fixture"),
    );
    let hosted = versioned_bash().await;
    bind_and_start_run(&hosted).await;

    const LEGACY_KEY: &str = "msg_1/read";
    hosted.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "read".into()),
        json!({"content": [{"type": "text", "text": "RAN"}]}),
    );
    let legacy = hosted
        .execute(json!({"call_id": "read", "call_key": LEGACY_KEY, "tool": "read", "args": {}}))
        .await
        .unwrap();
    let legacy_pin = format!("tp1:read:{}:1", "a".repeat(64));
    assert_eq!(legacy["result"]["outcome"], "completed", "{legacy}");
    assert_pin(&hosted, LEGACY_KEY, &legacy_pin);

    let detail = bump_bash(&hosted);
    let refused = hosted
        .execute(bash("incompatible", json!({"command": "true"})))
        .await
        .unwrap();
    refusal_is_done(&hosted, &refused, &detail);
    assert_eq!(tool_changes(&hosted.store), 1);

    let session = hosted.runner.session(&hosted.reference).unwrap().unwrap();
    let store = Store::open(hosted.store.clone()).unwrap();
    let catalogs = store
        .read(&hosted.reference, |tx| {
            tx.tool_catalogs(session.baseline.applied_generation)
        })
        .unwrap();
    assert!(
        catalogs
            .iter()
            .any(|c| c.provider == "aft" && !c.digest.is_empty()),
        "the copied store must contain the session's tool catalog baseline"
    );

    // Snapshot the committed rows, including anything still in the SQLite WAL.
    rusqlite::Connection::open(hosted._dir.path().join("store.db"))
        .unwrap()
        .execute("VACUUM INTO ?1", [out.join("store.db").to_str().unwrap()])
        .unwrap();
    let expected = json!({
        "session_ref": hosted.reference, "run_id": RUN, "lineage": session.lineage,
        "legacy": {"key": LEGACY_KEY, "pin": legacy_pin, "result": legacy["result"]},
        "refused": {"key": REFUSED_KEY, "pin": detail["expected"], "result": refused["result"]},
    });
    std::fs::write(out.join("expected.json"), expected.to_string()).unwrap();
}
