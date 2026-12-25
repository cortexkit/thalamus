//! `session.plan_view` on the stand-in host: the applied plan's system text and tools as
//! the plan built them, the newest request handed over under it, a pending plan and its
//! note, and the refusals.
use crate::runner::stand_in::{fixture, owner, Fixture};
use crate::runner::tests::*;
use crate::runner::*;
use cortexkit_role_llm_runner::errors;
use serde_json::json;
use serde_json::Value;
use std::sync::atomic::Ordering;

fn key() -> String {
    owner().session_ref().unwrap()
}

async fn plan_view(f: &Fixture) -> Result<Value, Refusal> {
    f.call(&owner(), "session.plan_view", json!({})).await
}

/// A fixture whose host installs the plan's tools itself, as every real host does, and
/// whose plan providers each answer some system text.
fn in_place() -> Fixture {
    let f = fixture();
    f.host.in_place.store(true, Ordering::SeqCst);
    let mut texts = f.provider.texts.lock().unwrap();
    texts.insert("prefrontal-core".into(), "You are a worker.".into());
    texts.insert("aft".into(), "Edit with care.".into());
    drop(texts);
    f
}

async fn started(f: &Fixture, plan: Value) -> Value {
    let reply = f
        .call(
            &owner(),
            "session.send",
            json!({"prompt": "hello", "send_id": "first", "plan": plan}),
        )
        .await
        .unwrap();
    f.handover_finished(&key()).await;
    f.observe(&key()).await;
    f.host.answer(&f.host.only(), "hello back");
    f.observe(&key()).await;
    reply
}

/// The worker plan with `name` moved from provider `from` to `to`, and tool `added` given
/// to `to`.
fn changed_plan(name: &str, from: &str, to: &str, added: &str) -> Value {
    let mut plan = worker_plan();
    let mut capabilities = json!([]);
    for provider in plan["composition"]["providers"].as_array_mut().unwrap() {
        if provider["provider"] == from {
            let tools = provider["tools"].as_array_mut().unwrap();
            let at = tools.iter().position(|tool| tool["name"] == name).unwrap();
            capabilities = tools.remove(at)["capabilities"].clone();
        }
    }
    for provider in plan["composition"]["providers"].as_array_mut().unwrap() {
        if provider["provider"] == to {
            let tools = provider["tools"].as_array_mut().unwrap();
            tools.push(json!({"name": name, "capabilities": capabilities.clone()}));
            tools.push(json!({"name": added, "capabilities": []}));
            // A composition lists each provider's tools by name.
            tools.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
        }
    }
    plan["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &plan["composition"]
    )
    .unwrap());
    plan
}

/// Accept `plan` as the session's next generation and apply it at a run's start, as an
/// in-place host does: the runner offers it, and the host confirms it took it.
async fn applied(f: &Fixture, plan: Value, generation: u64) {
    let reply = f
        .call(
            &owner(),
            "session.refresh",
            json!({"plan": plan, "policy": "immediately", "generation": generation}),
        )
        .await
        .unwrap_or_else(|refusal| panic!("the refresh was refused: {refusal:?}"));
    assert_eq!(reply["accepted_generation"], generation, "{reply}");
    let offer = f.runner.run_start_surface(&key()).await.unwrap();
    assert_eq!(offer["generation"], generation, "{offer}");
    f.runner
        .confirm_surface(&key(), generation, true, "")
        .await
        .unwrap();
    let session = f.runner.session(&key()).unwrap().unwrap();
    assert_eq!(session.baseline.applied_generation, generation);
}

fn providers(view: &Value) -> Vec<(String, String)> {
    view["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| {
            (
                tool["name"].as_str().unwrap().to_owned(),
                tool["provider"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

#[tokio::test]
async fn the_view_uses_the_reported_order_and_requires_the_exact_tool_set() {
    let f = in_place();
    started(&f, worker_plan()).await;
    let session = f.runner.session(&key()).unwrap().unwrap();
    let view = |order: Option<&[String]>| {
        crate::runner::plan_view::plan_view_of(&session, None, None, order)
    };
    let mut names = [
        "read",
        "bash",
        "edit",
        "ask",
        "browser_use",
        "computer_use",
        "knowhow",
        "sidekick",
    ]
    .map(str::to_owned);
    let shown = serde_json::to_value(view(Some(&names)).unwrap()).unwrap();
    assert_eq!(
        providers(&shown)
            .into_iter()
            .map(|(name, _)| name)
            .collect::<Vec<_>>(),
        names
    );
    let assert_not_ready = |error: Refusal| {
        assert_eq!(error.code, errors::TRANSIENT);
        assert_eq!(
            error.detail,
            Some(json!({"cause": "awaiting_plan_applied"}))
        );
    };
    assert_not_ready(
        f.runner
            .installed_tool_order(&key(), session.baseline.applied_generation)
            .unwrap_err(),
    );
    assert_not_ready(view(Some(&names[..7])).unwrap_err());
    names[7] = "not_in_the_plan".into();
    assert_not_ready(view(Some(&names)).unwrap_err());
    names[7] = names[0].clone();
    assert_not_ready(view(Some(&names)).unwrap_err());
}

#[tokio::test]
async fn a_session_without_an_applied_plan_is_refused_no_plan() {
    let f = in_place();
    // No session at all.
    let refused = plan_view(&f).await.unwrap_err();
    assert_eq!(refused.code, errors::NO_PLAN, "{refused:?}");
    // A session a send started without a plan.
    f.call(
        &owner(),
        "session.send",
        json!({"prompt": "hello", "send_id": "planless"}),
    )
    .await
    .unwrap();
    let refused = plan_view(&f).await.unwrap_err();
    assert_eq!(refused.code, errors::NO_PLAN, "{refused:?}");
    // A request member: the request is the empty object.
    let refused = f
        .call(&owner(), "session.plan_view", json!({"session": "s1"}))
        .await
        .unwrap_err();
    assert_eq!(refused.code, errors::INVALID_PARAMS, "{refused:?}");
}

/// The view is what the host is handed for the session's requests: the plan's joined
/// system text and its tools in the plan's order, each with its description, schema and
/// the provider whose catalog answered it, and its offered-definition count. Nothing the runner
/// doesn't record is invented: no system ranges, no application time, no request yet.
#[tokio::test]
async fn the_view_is_the_applied_plans_system_text_and_tools() {
    let f = in_place();
    f.provider.tool_schemas.lock().unwrap().insert(
        ("aft".into(), "read".into()),
        json!({"type": "object", "properties": {"zeta": {"type": "string"}, "alpha": {"type": "integer"}}, "required": ["zeta"]}),
    );
    f.provider
        .tool_descriptions
        .lock()
        .unwrap()
        .insert(("aft".into(), "read".into()), "Read a file.".into());
    started(&f, worker_plan()).await;
    let raw = f
        .runner
        .dispatch(
            &owner(),
            json!({"method": "session.plan_view", "params": {}})
                .to_string()
                .as_bytes(),
        )
        .await
        .unwrap();
    let view: Value = serde_json::from_str(&raw).unwrap();
    let surface = f.runner.surface_in_effect(&key()).await.unwrap();
    let session = f.runner.session(&key()).unwrap().unwrap();
    assert_eq!(view["generation"], session.baseline.applied_generation);
    assert_eq!(view["as_planned"], true);
    assert_eq!(view["system"]["text"], surface["system_text"], "{view}");
    assert!(view["system"]["text"]
        .as_str()
        .is_some_and(|t| !t.is_empty()));
    assert!(view["system"].get("items").is_none(), "{view}");
    assert!(view.get("applied_at_ms").is_none(), "{view}");
    assert!(view.get("newest_step").is_none(), "{view}");
    assert!(view.get("pending").is_none(), "{view}");
    let handed = surface["tools"].as_array().unwrap();
    let tools = view["tools"].as_array().unwrap();
    let model = f.runner.request_model(&key(), &session).unwrap();
    let family = model
        .as_ref()
        .map(crate::neutral::counts::TokenFamily::for_model);
    assert_eq!(tools.len(), handed.len());
    for (tool, definition) in tools.iter().zip(handed) {
        assert_eq!(tool["name"], definition["name"]);
        assert_eq!(
            tool["description"],
            definition.get("description").cloned().unwrap_or(json!(""))
        );
        assert_eq!(tool["input_schema"], definition["input_schema"]);
        let offered = json!({"name":definition["name"], "description":definition["description"], "input_schema":definition["input_schema"]}).to_string();
        let measured = family.as_ref().and_then(|family| family.count(&offered));
        assert_eq!(
            tool["tokens"],
            json!({
                "count": measured.unwrap_or((offered.len() / 4) as u64),
            "exact": false
            })
        );
        // The schema's keys come back in the order the host was handed them.
        let schema = serde_json::to_string(&definition["input_schema"]).unwrap();
        assert!(
            raw.contains(&schema),
            "{schema} isn't in the reply as handed"
        );
    }
    assert_eq!(
        providers(&view),
        [
            ("bash", "aft"),
            ("edit", "aft"),
            ("read", "aft"),
            ("ask", "prefrontal-core"),
            ("browser_use", "prefrontal-core"),
            ("computer_use", "prefrontal-core"),
            ("knowhow", "prefrontal-core"),
            ("sidekick", "prefrontal-core"),
        ]
        .map(|(name, provider)| (name.to_owned(), provider.to_owned()))
    );
    let read = tools.iter().find(|tool| tool["name"] == "read").unwrap();
    assert_eq!(read["description"], "Read a file.");
}

#[tokio::test]
async fn a_plan_view_without_a_recorded_model_estimates_offered_tools() {
    let f = in_place();
    started(&f, worker_plan()).await;
    let mut session = f.runner.session(&key()).unwrap().unwrap();
    session.host_model = None;
    session.launch.model = None;
    f.runner
        .store
        .write(&key(), |tx| tx.put_session(&session, 1_000_000))
        .unwrap();
    assert!(f.runner.request_model(&key(), &session).unwrap().is_none());
    let view = plan_view(&f).await.unwrap();
    assert!(!view["tools"].as_array().unwrap().is_empty());
    for row in view["tools"].as_array().unwrap() {
        let offered = json!({"name":row["name"], "description":row["description"], "input_schema":row["input_schema"]});
        assert_eq!(
            row["tokens"],
            json!({"count":offered.to_string().len() / 4,"exact":false})
        );
    }
}

#[tokio::test]
async fn between_runs_the_head_selection_names_the_model_before_the_launch_model() {
    // A head launched on one model and switched to another still reports its launch
    // model as the host's model; sizing between runs follows the switch.
    let f = in_place();
    started(&f, worker_plan()).await;
    let mut session = f.runner.session(&key()).unwrap().unwrap();
    session.host_model = Some(crate::management::OpenModel {
        provider: "anthropic".into(),
        id: "claude-fable-5-2".into(),
    });
    f.runner
        .store
        .write(&key(), |tx| tx.put_session(&session, 1_000_000))
        .unwrap();
    assert_eq!(
        f.runner.request_model(&key(), &session).unwrap(),
        Some(cortexkit_role_compaction::setup::ModelRef::new(
            "anthropic",
            "claude-fable-5-2"
        )),
        "with no switch recorded, the host's model"
    );
    session.head_selection = serde_json::from_value(json!({"current": {
        "provider": "google",
        "model": "antigravity-gemini-4-neon",
        "variant": "xhigh",
        "at_ms": 1,
    }}))
    .unwrap();
    f.runner
        .store
        .write(&key(), |tx| tx.put_session(&session, 1_000_000))
        .unwrap();
    let mut expected =
        cortexkit_role_compaction::setup::ModelRef::new("google", "antigravity-gemini-4-neon");
    expected.variant = Some("xhigh".into());
    assert_eq!(
        f.runner.request_model(&key(), &session).unwrap(),
        Some(expected)
    );
}

#[tokio::test]
async fn plan_tool_counts_use_the_live_runs_model_before_the_hosts_model() {
    let f = in_place();
    f.call(
        &owner(),
        "session.send",
        json!({"prompt":"hello", "send_id":"first", "plan":worker_plan(),
        "model":{"provider":"anthropic","model":"claude-opus-5-5"}}),
    )
    .await
    .unwrap();
    let mut session = f.runner.session(&key()).unwrap().unwrap();
    session.host_model = Some(crate::management::OpenModel {
        provider: "openai".into(),
        id: "gpt-4o".into(),
    });
    f.runner
        .store
        .write(&key(), |tx| tx.put_session(&session, 1_000_000))
        .unwrap();
    let model = f.runner.request_model(&key(), &session).unwrap().unwrap();
    assert_eq!(
        model,
        cortexkit_role_compaction::setup::ModelRef::new("anthropic", "claude-opus-5-5")
    );
    let view = plan_view(&f).await.unwrap();
    let family = crate::neutral::counts::TokenFamily::for_model(&model);
    let host_family = crate::neutral::counts::TokenFamily::for_model(
        &cortexkit_role_compaction::setup::ModelRef::new("openai", "gpt-4o"),
    );
    let mut distinguishes_models = false;
    for row in view["tools"].as_array().unwrap() {
        let text = json!({"name":row["name"], "description":row["description"], "input_schema":row["input_schema"]}).to_string();
        let expected = family.count(&text).unwrap();
        distinguishes_models |= host_family.count(&text).unwrap() != expected;
        assert_eq!(row["tokens"]["count"], expected);
    }
    assert!(
        distinguishes_models,
        "the fixture must detect counting with the host model"
    );
}

/// `newest_step` names the newest request handed over under the plan in force: absent
/// before any, present with the runner's clock at hand-over, and absent again once a
/// newer plan applies, including while a run is under way, or after a restart, since
/// nothing was handed over under the new plan or by this process yet.
#[tokio::test]
async fn newest_step_names_the_newest_request_handed_over_under_the_plan_in_force() {
    let mut f = in_place();
    started(&f, worker_plan()).await;
    let generation = f
        .runner
        .session(&key())
        .unwrap()
        .unwrap()
        .baseline
        .applied_generation;
    assert!(plan_view(&f).await.unwrap().get("newest_step").is_none());
    f.clock.store(2_000_000, Ordering::SeqCst);
    f.runner.request_handed(&key(), generation);
    let view = plan_view(&f).await.unwrap();
    assert_eq!(view["newest_step"], json!({"at_ms": 2_000_000}), "{view}");

    // A run whose earlier step went out under the old plan, then a newer plan applies.
    f.call(
        &owner(),
        "session.send",
        json!({"prompt": "go on", "send_id": "second"}),
    )
    .await
    .unwrap();
    f.runner.request_handed(&key(), generation);
    applied(
        &f,
        changed_plan("read", "aft", "prefrontal-core", "plan_probe"),
        generation + 1,
    )
    .await;
    let view = plan_view(&f).await.unwrap();
    assert_eq!(view["generation"], generation + 1);
    assert!(view.get("newest_step").is_none(), "{view}");
    f.runner.request_handed(&key(), generation + 1);
    assert!(plan_view(&f).await.unwrap().get("newest_step").is_some());

    f.restart();
    f.host.in_place.store(true, Ordering::SeqCst);
    assert!(plan_view(&f).await.unwrap().get("newest_step").is_none());
}

/// After an in-place plan change that moves a tool to another provider and adds one, the
/// view names the new providers, and a call the model makes after the change is
/// attributed to the provider that now serves it.
#[tokio::test]
async fn a_plan_change_moves_the_tools_providers_and_their_calls() {
    let f = in_place();
    started(&f, worker_plan()).await;
    let generation = f
        .runner
        .session(&key())
        .unwrap()
        .unwrap()
        .baseline
        .applied_generation;
    applied(
        &f,
        changed_plan("read", "aft", "prefrontal-core", "plan_probe"),
        generation + 1,
    )
    .await;
    let sent = f
        .call(
            &owner(),
            "session.send",
            json!({"prompt": "read it", "send_id": "after-change"}),
        )
        .await
        .unwrap();
    f.handover_finished(&key()).await;
    f.observe(&key()).await;
    f.host.answer_calling(&f.host.only(), "done", "call-1");
    f.observe(&key()).await;
    let calls = f
        .call(
            &owner(),
            "run.tool_calls",
            json!({"run_id": sent["run_id"]}),
        )
        .await
        .unwrap();
    let call = calls["calls"]
        .as_array()
        .unwrap()
        .iter()
        .find(|call| call["name"] == "read")
        .unwrap_or_else(|| panic!("no read call: {calls}"))
        .clone();
    assert_eq!(call["dispatched_to"], "prefrontal-core", "{call}");
    let view = plan_view(&f).await.unwrap();
    let named = providers(&view);
    assert!(
        named.contains(&("read".into(), "prefrontal-core".into())),
        "{named:?}"
    );
    assert!(
        named.contains(&("plan_probe".into(), "prefrontal-core".into())),
        "{named:?}"
    );
}

/// A session record written before tool providers were recorded per plan states no
/// provider: the read is refused, retryably, until a plan change records them.
#[tokio::test]
async fn providers_recorded_for_another_plan_refuse_the_read_until_the_next_change() {
    let f = in_place();
    started(&f, worker_plan()).await;
    f.store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE harness_runner_session SET record=json_remove(record,'$.registrations_generation')",
                [],
            )
        })
        .unwrap();
    let session = f.runner.session(&key()).unwrap().unwrap();
    assert_eq!(session.registrations_generation, None);
    let refused = crate::runner::tests_opencode2_real::plan_view_record::call(
        &f.runner,
        &owner(),
        "06-awaiting-plan-applied",
    )
    .await
    .unwrap_err();
    assert_eq!(refused.code, errors::TRANSIENT, "{refused:?}");
    assert!(refused.message.contains("earlier plan"), "{refused:?}");
    // The cause an app maps to "not ready for this agent yet", without reading prose.
    assert_eq!(
        refused.detail,
        Some(json!({"cause": "awaiting_plan_applied"})),
        "{refused:?}"
    );
    applied(
        &f,
        changed_plan("read", "aft", "prefrontal-core", "plan_probe"),
        session.baseline.applied_generation + 1,
    )
    .await;
    plan_view(&f).await.unwrap();
}

/// A fixture as [`in_place`], whose host also renders compaction and whose compaction
/// provider answers: a session started on it keeps its plan's composition with its
/// compaction item, as every agent's session does.
fn compacting_in_place() -> Fixture {
    let f = in_place();
    f.host.compaction.store(true, Ordering::SeqCst);
    let mc = std::sync::Arc::new(crate::runner::test_providers::Mc::default());
    crate::runner::test_providers::attach_to_runner(&f.runner, &f.store, &mc);
    f
}

fn compacted(mut plan: Value) -> Value {
    plan["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    plan
}

/// A compacting session whose plan changed once (`read` moved to `prefrontal-core`,
/// `plan_probe` added), then put back into the state a build that didn't stamp
/// registrations left it in: the registrations of its admission, and no stamp. Answers
/// the session's record as it is then.
async fn changed_then_unstamped(f: &Fixture) -> Value {
    started(f, compacted(worker_plan())).await;
    let admitted = f.runner.session(&key()).unwrap().unwrap();
    let at_admission = serde_json::to_string(&admitted.registrations).unwrap();
    applied(
        f,
        compacted(changed_plan("read", "aft", "prefrontal-core", "plan_probe")),
        admitted.baseline.applied_generation + 1,
    )
    .await;
    f.store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE harness_runner_session SET record=json_set(
                    json_remove(record,'$.registrations_generation'),
                    '$.registrations', json(?1))",
                [&at_admission],
            )
        })
        .unwrap();
    let session = f.runner.session(&key()).unwrap().unwrap();
    assert_eq!(session.registrations_generation, None);
    assert_eq!(session.registrations, admitted.registrations);
    f.store
        .with_conn(|conn| {
            conn.query_row("SELECT record FROM harness_runner_session", [], |row| {
                row.get::<_, String>(0)
            })
        })
        .map(|record| serde_json::from_str::<Value>(&record).unwrap())
        .unwrap()
}

/// A session stored by a build that didn't stamp its registrations is served all the
/// same when it keeps its plan's composition: each tool's provider is the one the plan
/// in force lists, not the one its admission registered. Without that, every agent
/// older than the stamp would answer "not ready" until its next plan change.
#[tokio::test]
async fn an_unstamped_session_is_served_from_the_composition_of_the_plan_in_force() {
    let f = compacting_in_place();
    changed_then_unstamped(&f).await;
    let view = plan_view(&f).await.unwrap();
    let named = providers(&view);
    // The admission's registrations say `aft` runs `read` and know no `plan_probe`.
    assert!(
        named.contains(&("read".into(), "prefrontal-core".into())),
        "{named:?}"
    );
    assert!(
        named.contains(&("plan_probe".into(), "prefrontal-core".into())),
        "{named:?}"
    );
    assert_eq!(
        named.len(),
        view["tools"].as_array().unwrap().len(),
        "{view}"
    );
}

/// The composition counts only as the plan in force's: one whose digest isn't the digest
/// that plan was applied with states nothing, and neither does one that doesn't list a
/// tool the session offers. Either way the read is refused as for any session whose
/// providers the runner can't state.
#[tokio::test]
async fn a_composition_that_is_not_provably_the_plan_in_forces_states_no_provider() {
    let refused_as_not_ready = |refused: Refusal| {
        assert_eq!(refused.code, errors::TRANSIENT, "{refused:?}");
        assert_eq!(
            refused.detail,
            Some(json!({"cause": "awaiting_plan_applied"})),
            "{refused:?}"
        );
    };
    // Another plan's digest on the baseline.
    let f = compacting_in_place();
    changed_then_unstamped(&f).await;
    f.store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE harness_runner_session SET record=json_set(record,
                    '$.baseline.composition_digest', 'another plan')",
                [],
            )
        })
        .unwrap();
    refused_as_not_ready(plan_view(&f).await.unwrap_err());

    // A composition with the baseline's digest that doesn't list an offered tool.
    let f = compacting_in_place();
    let record = changed_then_unstamped(&f).await;
    let mut composition = record["compaction"]["composition"].clone();
    for provider in composition["providers"].as_array_mut().unwrap() {
        provider["tools"]
            .as_array_mut()
            .unwrap()
            .retain(|tool| tool["name"] != "plan_probe");
    }
    let digest = cortexkit_role_tool_provider::catalog::composition_digest(&composition).unwrap();
    f.store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE harness_runner_session SET record=json_set(record,
                    '$.compaction.composition', json(?1),
                    '$.baseline.composition_digest', ?2)",
                [&composition.to_string(), &digest],
            )
        })
        .unwrap();
    refused_as_not_ready(plan_view(&f).await.unwrap_err());
}

/// A newer plan accepted and not yet applied is named with its generation; with no
/// note listed for it, the model hasn't been told, so the view carries no note.
#[tokio::test]
async fn a_pending_plan_is_named_without_a_note_until_the_model_is_told() {
    let f = in_place();
    started(&f, worker_plan()).await;
    let generation = f
        .runner
        .session(&key())
        .unwrap()
        .unwrap()
        .baseline
        .applied_generation;
    f.call(
        &owner(),
        "session.refresh",
        json!({"plan": changed_plan("read", "aft", "prefrontal-core", "plan_probe"),
            "policy": "immediately", "generation": generation + 1}),
    )
    .await
    .unwrap();
    let view = plan_view(&f).await.unwrap();
    assert_eq!(view["generation"], generation);
    assert_eq!(
        view["pending"],
        json!({"generation": generation + 1}),
        "{view}"
    );
}

/// A note of several texts: each reached the model as a message of its own; the reply
/// lists them in that order, each byte for byte.
#[tokio::test]
async fn a_note_of_several_texts_is_served_in_the_order_the_model_got_them() {
    let f = in_place();
    started(&f, worker_plan()).await;
    let mut session = f.runner.session(&key()).unwrap().unwrap();
    let generation = session.baseline.applied_generation;
    f.call(
        &owner(),
        "session.refresh",
        json!({"plan": changed_plan("read", "aft", "prefrontal-core", "plan_probe"),
            "policy": "immediately", "generation": generation + 1}),
    )
    .await
    .unwrap();
    session = f.runner.session(&key()).unwrap().unwrap();
    let texts = vec![
        "The plan changed:  keep  going.\n".to_owned(),
        "The tool `read` is no longer available.".to_owned(),
    ];
    session
        .change
        .notes
        .push(crate::runner::plan_notes::PlanNote {
            generation: generation + 1,
            run_id: "run".into(),
            after: "m1".into(),
            texts: texts.clone(),
            form: "system".into(),
            route: "anthropic/claude-opus-5-5".into(),
            at_ms: 1,
            lost_at_ms: None,
        });
    let view = serde_json::to_value(
        crate::runner::plan_view::plan_view_of(&session, None, None, None).unwrap(),
    )
    .unwrap();
    assert_eq!(
        view["pending"],
        json!({"generation": generation + 1, "notes": [texts[0], texts[1]]}),
        "{view}"
    );
    // A note whose message a later request no longer carried (`lost_at_ms`) isn't
    // listed on requests any more, so the model isn't told.
    session.change.notes[0].lost_at_ms = Some(2);
    let view = serde_json::to_value(
        crate::runner::plan_view::plan_view_of(&session, None, None, None).unwrap(),
    )
    .unwrap();
    assert_eq!(
        view["pending"],
        json!({"generation": generation + 1}),
        "{view}"
    );
}

/// The whole reply as the frame carries it, the view inside its `{"result": …}` envelope
/// with the frame's 21-byte header, must fit the daemon's 4,194,304-byte frame: one that
/// fits exactly is served, one byte more is refused `too_large`, never truncated. A
/// check of the view's own bytes alone would pass a view the envelope takes over the
/// frame, which the daemon then refuses with its own error.
#[test]
fn a_reply_past_the_frame_limit_is_refused_too_large() {
    use cortexkit_role_llm_runner::plan_view::{PlanView, System};
    let sized = |text_len: usize| PlanView::new(1, System::new("x".repeat(text_len)), Vec::new());
    let body = |view: &str| crate::runner::runner_reply_body(view).unwrap().len();
    let overhead = body(&serde_json::to_string(&sized(0)).unwrap());
    let fitting = 4_194_304 - 21 - overhead;
    let served = crate::runner::plan_view::within_frame(&sized(fitting)).unwrap();
    assert_eq!(body(&served) + 21, 4_194_304);
    assert!(body(&served) > served.len(), "the envelope adds bytes");
    let refused = crate::runner::plan_view::within_frame(&sized(fitting + 1)).unwrap_err();
    assert_eq!(refused.code, errors::TOO_LARGE, "{refused:?}");
}

/// Published wire bodies must stay readable with the role version linked by the runner.
#[test]
fn committed_plan_view_samples_decode_with_the_pinned_role() {
    use cortexkit_role_llm_runner::plan_view::{PlanView, PlanViewRequest};
    let root = std::path::Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../thalamus-harness-module"
    ))
    .join("test-vectors/session-plan-view-v1");
    let cases = [
        ("01-opencode2-in-force", None),
        ("02-opencode2-pending", None),
        ("03-opencode2-applied", None),
        ("04-claude-code-in-force", None),
        ("05-no-plan", Some("no_plan")),
        ("06-awaiting-plan-applied", Some("transient")),
    ];
    let mut names = vec!["README.md".to_owned()];
    for (case, refusal) in cases {
        let params = format!("{case}.params.json");
        let body = format!("{case}.reply.json");
        let request = std::fs::read(root.join(&params)).unwrap();
        serde_json::from_slice::<PlanViewRequest>(&request)
            .unwrap_or_else(|error| panic!("{params}: {error}"));
        let bytes = std::fs::read(root.join(&body)).unwrap();
        if let Some(code) = refusal {
            // The role crate supplies refusal codes but no public refusal-body decoder.
            let value: Value = serde_json::from_slice(&bytes).unwrap();
            let object = value.as_object().expect("a refusal object");
            assert!(
                object
                    .keys()
                    .all(|key| matches!(key.as_str(), "code" | "message" | "detail")),
                "{body}: {value}"
            );
            assert_eq!(value["code"], code, "{body}");
            assert!(!value["message"].as_str().unwrap().is_empty(), "{body}");
            if code == "transient" {
                assert_eq!(
                    value["detail"],
                    json!({"cause": "awaiting_plan_applied"}),
                    "{body}"
                );
            } else {
                assert!(value.get("detail").is_none(), "{body}");
            }
        } else {
            let view = cortexkit_role_llm_runner::wire::read_reply::<PlanView>(&bytes)
                .unwrap_or_else(|error| panic!("{body}: {error}"));
            view.check()
                .unwrap_or_else(|member| panic!("{body}: {member}"));
        }
        names.extend([params, body]);
    }
    names.sort();
    let sums: String = names
        .iter()
        .map(|name| {
            let bytes = std::fs::read(root.join(name)).unwrap();
            format!(
                "{}  {name}\n",
                cortexkit_role_llm_runner::content_digest::sha256_hex(&bytes)
            )
        })
        .collect();
    assert_eq!(
        std::fs::read_to_string(root.join("SHA256SUMS")).unwrap(),
        sums
    );
    names.push("SHA256SUMS".into());
    names.sort();
    let mut present: Vec<String> = std::fs::read_dir(root)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    present.sort();
    assert_eq!(
        present, names,
        "the published set must not gain unpinned files"
    );
    eprintln!(
        "decoded 6 requests, 4 PlanView replies and 2 refusal objects; verified 13 SHA-256 pins"
    );
}
