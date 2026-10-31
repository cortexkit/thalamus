//! An item's `preset` is optional where the contracts make it optional, and never
//! invented.
//!
//! `tool-provider/v1` §3 takes a catalog request's `preset` as optional on tool items
//! ("Absent means the provider's default variant; an encoder omits the member rather than
//! sending `null`"), and `llm-runner/v1` §10.1 makes the compaction item's optional too
//! ("When `compaction_item` carries no `preset`, the runner's calls to that compaction
//! provider carry none either: it never invents one and never sends an empty string").
//! A preset-less `system_text` item also needs its provider to declare
//! `system-text-default/v1` (see `tests_admission`); step transforms are refused whole,
//! since hooks are undeclared.
use super::*;

/// The worker plan with the `preset` member removed from every tool item `provider`
/// accepts; `|_| true` removes them from all of them.
fn tool_items_without_preset(provider: impl Fn(&str) -> bool) -> Value {
    let mut plan = worker_plan();
    for item in plan["tool_items"].as_array_mut().unwrap() {
        if provider(item["provider"].as_str().unwrap()) {
            item.as_object_mut().unwrap().remove("preset");
        }
    }
    plan
}

/// Every provider request an admission made, as `(module, arguments)`.
fn catalog_requests(f: &Fixture) -> Vec<(String, Value)> {
    f.provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter_map(|(module, body)| {
            let arguments = body.get("arguments")?;
            arguments
                .get("params")
                .map(|_| (module.clone(), arguments.clone()))
        })
        .collect()
}

fn text_answers(f: &Fixture) {
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "You are a mason.".into());
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("aft".into(), "Use AFT tools.".into());
}

/// A plan's identity as admission computes it, without fetching anything.
fn plan_identity(plan: &Value) -> String {
    crate::runner::plan::identity(plan.as_object().unwrap())
        .unwrap_or_else(|refusal| panic!("{refusal:?}"))
}

#[tokio::test]
async fn tool_item_preset_is_optional_and_absent_stays_absent() {
    // Present: every tool request carries exactly the preset the plan named, and so does
    // every native-tool selection. The plan's own text items fetch by the same request, so
    // only a request without `system_text` is a tool request.
    let f = fixture();
    text_answers(&f);
    let mut params = send("hello", "with-presets");
    params["plan"] = worker_plan();
    f.call(&owner(), "session.send", params).await.unwrap();
    // Each provider's text item rides its tool request, so every request is a tool
    // request.
    let tool_requests: Vec<(String, Value)> = catalog_requests(&f);
    assert_eq!(tool_requests.len(), 2, "{tool_requests:?}");
    for (module, request) in tool_requests {
        assert_eq!(request["preset"], "worker", "{module}");
    }
    let launch = f.host.launches.lock().unwrap()[0].clone();
    assert!(launch
        .selections
        .iter()
        .all(|selection| selection.preset.as_deref() == Some("worker")));

    // Absent: admitted, with no preset reaching any tool request or selection. This test
    // drops the member from the provider `aft` only, so a decode that keeps the rule
    // provider-independent is what it depends on; the other item keeps its preset.
    let f = fixture();
    text_answers(&f);
    let mut params = send("hello", "without-tool-presets");
    params["plan"] = tool_items_without_preset(|provider| provider == "aft");
    let reply = f
        .call(&owner(), "session.send", params.clone())
        .await
        .unwrap_or_else(|refusal| panic!("a preset-less tool item was refused: {refusal:?}"));
    assert_eq!(reply["state"], "active");
    let tool_requests: Vec<(String, Value)> = catalog_requests(&f);
    // One tool request per tool item: the plan's own items, not merely some requests.
    assert_eq!(
        tool_requests.len(),
        params["plan"]["tool_items"].as_array().unwrap().len()
    );
    for (module, arguments) in tool_requests {
        // No `preset` key reaches the preset-less item's request: absent is not encoded as
        // `null`, `""` or a default the runner could have chosen. The item that named one
        // still carries exactly that, and the plan's text items keep theirs.
        if module == "aft" {
            assert!(
                arguments.get("preset").is_none(),
                "{module} was sent a preset its plan item never named: {arguments}"
            );
        } else {
            assert_eq!(arguments["preset"], "worker", "{module}");
        }
    }
    let launch = f.host.launches.lock().unwrap()[0].clone();
    assert_eq!(launch.selections.len(), 2);
    let preset_of = |module: &str| {
        launch
            .selections
            .iter()
            .find(|selection| selection.module_id == module)
            .unwrap_or_else(|| panic!("no selection for {module}"))
            .preset
            .clone()
    };
    assert_eq!(preset_of("aft"), None, "{launch:?}");
    assert_eq!(preset_of("prefrontal-core").as_deref(), Some("worker"));
    // The preset-less selection serializes with no `preset` member at all, not as `""`.
    let preset_less = launch
        .selections
        .iter()
        .find(|selection| selection.module_id == "aft")
        .unwrap();
    let serialized = serde_json::to_string(preset_less).unwrap();
    assert!(!serialized.contains("\"preset\""), "{serialized}");
    // The frozen baseline is the plan's own: the digest of the object as received, with
    // one tools item per tool item and no invented preset among them.
    let answer = f
        .call(&owner(), "session.baseline", json!({}))
        .await
        .unwrap();
    let baseline = &answer["baseline"];
    assert_eq!(
        baseline["composition_digest"], params["plan"]["composition_digest"],
        "{answer}"
    );
    let tools_items: Vec<&Value> = baseline["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|item| item["item"] == "tools")
        .collect();
    assert_eq!(tools_items.len(), 2, "{answer}");
    assert!(
        !serde_json::to_string(baseline).unwrap().contains("preset"),
        "{answer}"
    );
}

/// A provider's system text rides the same `tool.catalog` request as its tool item, so
/// the text's `tool_names` are the tools that reply serves. Fetched alone, the text gets
/// the provider's default variant, whose tools differ from the plan's preset: core's
/// head plan was refused `plan_stale` (`text_tool_names`, missing `browser_use`,
/// `computer_use`, `sidekick`) exactly that way.
#[tokio::test]
async fn system_text_rides_its_providers_tool_fetch() {
    let f = fixture();
    text_answers(&f);
    // Core's default variant leaves out one of the worker preset's tools.
    f.provider
        .default_variant_drops
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "sidekick".into());
    let mut params = send("hello", "one-fetch");
    params["plan"] = worker_plan();
    let reply = f
        .call(&owner(), "session.send", params)
        .await
        .unwrap_or_else(|refusal| panic!("the plan was refused: {refusal:?}"));
    assert_eq!(reply["state"], "active", "{reply}");
    let requests = catalog_requests(&f);
    let core: Vec<&Value> = requests
        .iter()
        .filter(|(module, _)| module == "prefrontal-core")
        .map(|(_, request)| request)
        .collect();
    assert_eq!(core.len(), 1, "one fetch from core: {core:?}");
    assert_eq!(core[0]["preset"], "worker", "{core:?}");
    assert!(core[0].get("system_text").is_some(), "{core:?}");
}

/// A step that runs under a preset-less plan: the launched session still answers a turn,
/// so the admitted plan is not merely recorded but usable. The same plan is decoded with
/// and without the member first: a plan's identity is computed over the object as
/// received, so the two differ, and the preset-less one is admitted rather than refused.
#[tokio::test]
async fn a_preset_less_plan_runs_a_step() {
    let with_presets = worker_plan();
    let without_presets = tool_items_without_preset(|_| true);
    let named = plan_identity(&with_presets);
    let absent = plan_identity(&without_presets);
    assert_ne!(
        named, absent,
        "a plan's identity must cover the preset members it carries"
    );
    // The preset-less plan is admitted: this send is the admitted one, and the step below
    // runs under it.
    let f = fixture();
    text_answers(&f);
    let mut params = send("hello", "preset-less-step");
    params["plan"] = without_presets;
    let reply = f
        .call(&owner(), "session.send", params)
        .await
        .unwrap_or_else(|refusal| panic!("a preset-less plan was refused: {refusal:?}"));
    let run_id = reply["run_id"].as_str().unwrap().to_owned();
    f.host
        .answer(&f.host.only(), "general kenobi", Some("call_1"));
    f.confirm_step().await;
    let result = f
        .call(&owner(), "run.result", json!({"run_id": run_id}))
        .await
        .unwrap();
    assert_eq!(result["state"], "completed", "{result}");
    assert_eq!(result["final_message"]["text"], "general kenobi");
}

#[tokio::test]
async fn a_step_transform_item_without_subscriptions_is_refused_by_its_index() {
    // A planned item carries its frozen subscriptions; one without them is malformed,
    // whether or not it names a preset, and is refused before anything is fetched.
    for preset in [Some("worker"), None] {
        let f = fixture();
        let mut plan = worker_plan();
        let mut item = json!({"provider": "aft", "params": {}});
        if let Some(preset) = preset {
            item["preset"] = json!(preset);
        }
        plan["step_transform_items"] = json!([item]);
        let mut params = send("hello", "hook");
        params["plan"] = plan;
        let refusal = f.call(&owner(), "session.send", params).await.unwrap_err();
        assert_eq!(refusal.code, errors::INVALID_PARAMS);
        assert_eq!(
            refusal.detail.unwrap()["field"],
            "plan.step_transform_items[0]",
            "{preset:?}"
        );
        assert_eq!(f.sessions_written(), 0);
    }
}

#[tokio::test]
async fn compaction_item_preset_is_optional_and_absent_stays_absent() {
    for preset in [Some("long-session"), None] {
        let h = compaction_tests::hosted();
        let mut plan = compaction_tests::plan();
        if preset.is_none() {
            plan["compaction_item"]
                .as_object_mut()
                .unwrap()
                .remove("preset");
        }
        let mut params = send("owner prompt", "compaction-item");
        params["plan"] = plan;
        let reply =
            h.f.call(&binding_as("broca"), "session.send", params)
                .await
                .unwrap_or_else(|refusal| {
                    panic!("a compaction item with preset {preset:?} was refused: {refusal:?}")
                });
        assert_eq!(reply["state"], "active");
        let session_ref = binding_as("broca").session_ref().unwrap();
        let record =
            h.f.runner
                .store
                .snapshot(&session_ref, |tx| tx.session::<SessionRecord>())
                .unwrap()
                .expect("the plan session was recorded");
        let item = record.compaction.expect("the plan's item was frozen").item;
        assert_eq!(item.provider, "magic-context");
        assert_eq!(item.preset.as_deref(), preset);
        if preset.is_none() {
            // An absent preset is never written back as `null`, `""` or a default.
            let stored = serde_json::to_string(&item).unwrap();
            assert!(!stored.contains("\"preset\""), "{stored}");
        }
    }
}
