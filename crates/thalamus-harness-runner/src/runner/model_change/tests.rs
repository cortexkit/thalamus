use super::super::model_change_costs::{model_basis_of, OP as MODEL_CHANGE_COSTS};
use super::super::stand_in::{fixture, owner, Fixture};
use super::super::tests::worker_plan;
use super::*;

const OLD: &str = "claude-old";
const NEW: &str = "claude-new";
const STEP: &str = "prior-model-reply";

fn spend_limit() -> cortexkit_role_budget::SpendLimit {
    use cortexkit_role_budget::{Period, Scope, SpendLimit};
    SpendLimit::new(Scope::Overall, Period::Day, 100, 100, 4_000_000_000_000)
}

struct Turn {
    fixture: Fixture,
    reference: String,
    run: String,
}

impl Turn {
    /// A turn whose prompt the host took, and that stored nothing yet.
    async fn taken(following: bool, enabled: bool) -> Self {
        let fixture = fixture();
        fixture.runner.set_mid_run_model(enabled);
        fixture
            .host
            .in_place
            .store(true, std::sync::atomic::Ordering::SeqCst);
        fixture
            .host
            .mid_run_apply
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let reference = owner().session_ref().unwrap();
        let mut send =
            json!({"prompt": "work through several steps", "send_id": "first", "plan": plan(OLD)});
        if !following {
            send["model"] = json!(wire_selection(&selection(OLD)));
        }
        let sent = fixture.call(&owner(), "session.send", send).await.unwrap();
        let run = sent["run_id"].as_str().unwrap().to_owned();
        fixture.handover_finished(&reference).await;
        Self {
            fixture,
            reference,
            run,
        }
    }

    async fn start(following: bool, enabled: bool) -> Self {
        let Self {
            fixture,
            reference,
            run,
        } = Self::taken(following, enabled).await;
        fixture.observe(&reference).await;
        assert_eq!(
            fixture.runner.active_run_id(&reference).as_deref(),
            Some(run.as_str())
        );
        let first = fixture.runner.transcript_first(&reference).unwrap();
        fixture
            .runner
            .record_request_first(&reference, first)
            .await
            .unwrap();
        let now = fixture.runner.now();
        fixture.host.push(json!({"id": STEP, "type": "assistant", "finish": "tool-calls",
            "model": {"providerID": "anthropic", "id": OLD},
            "tokens": {"input": 7, "output": 2},
            "time": {"created": now, "completed": now}, "content": [
                {"type": "reasoning", "text": "earlier signed thought", "native": {"signature": "old-signature"}},
                {"type": "tool",
                "id": "prior", "name": "bash", "state": {"status": "completed",
                    "input": {"command": "first"}, "content": [{"type": "text", "text": "result"}]}}]}));
        fixture.observe(&reference).await;
        Self {
            fixture,
            reference,
            run,
        }
    }

    fn runner(&self) -> &Runner {
        &self.fixture.runner
    }

    fn stored(&self) -> RunRecord {
        self.runner()
            .admitted_run(&self.reference)
            .unwrap()
            .unwrap()
    }

    fn basis(&self) -> String {
        model_basis_of(&self.run, &run_selection(&self.stored()).unwrap())
    }

    async fn costs(&self, model: &str) -> Value {
        self.fixture
            .call(
                &owner(),
                MODEL_CHANGE_COSTS,
                json!({"model": selection(model)}),
            )
            .await
            .unwrap()
    }

    async fn refresh(
        &self,
        generation: u64,
        plan: Value,
        moment: Option<&str>,
        basis: Option<&str>,
    ) -> Value {
        let mut params =
            json!({"generation": generation, "plan": plan, "policy": "on_history_rebuild"});
        if let Some(moment) = moment {
            params[MODEL_FROM] = json!(moment);
        }
        if let Some(basis) = basis {
            params[MODEL_BASIS] = json!(basis);
        }
        self.fixture
            .call(&owner(), "session.refresh", params)
            .await
            .unwrap()
    }

    async fn status(&self) -> Value {
        self.fixture
            .call(&owner(), "run.status", json!({"run_id": self.run}))
            .await
            .unwrap()
    }

    async fn offer(&self) -> RunModelOffer {
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            loop {
                if let Some(offer) = self
                    .fixture
                    .host
                    .model_offers
                    .lock()
                    .unwrap()
                    .get(&self.reference)
                    .cloned()
                {
                    return offer;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("stand-in host receives a model offer")
    }

    fn model_events(&self) -> Vec<Value> {
        self.runner()
            .store
            .events_after(&self.reference, None, 100)
            .unwrap()
            .into_iter()
            .filter_map(|(_, event)| {
                matches!(
                    event["event"]["type"].as_str(),
                    Some(MODEL_CHANGED | MODEL_CHANGE_FAILED)
                )
                .then(|| event["event"].clone())
            })
            .collect()
    }

    async fn failures(&self, count: usize) -> Vec<Value> {
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            loop {
                let events: Vec<_> = self
                    .model_events()
                    .into_iter()
                    .filter(|event| event["type"] == MODEL_CHANGE_FAILED)
                    .collect();
                if events.len() == count {
                    for event in &events {
                        assert_shared_causes(&event["causes"]);
                    }
                    return events;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the stand-in records the model change failure")
    }

    async fn reverted_to(&self, offer: &RunModelOffer) -> PlanModel {
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            loop {
                if let Some((number, model)) = self
                    .fixture
                    .host
                    .model_take_backs
                    .lock()
                    .unwrap()
                    .get(&self.reference)
                {
                    assert_eq!(*number, offer.generation);
                    return model.clone();
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the stand-in had its model restored")
    }

    /// A request as a host reports it.
    async fn begins(&self, model: &str) -> ModelRequest {
        let selection = selection(model);
        self.runner()
            .begin_model_request(
                &self.reference,
                &self.run,
                STEP,
                Some(&selection),
                AnswerSign::Messages,
            )
            .await
            .unwrap()
    }

    async fn main_request(&self, model: &str) -> ModelRequest {
        self.runner()
            .commit_run_model(&self.reference, &self.run, STEP, &selection(model))
            .await
            .unwrap()
    }
}

fn assert_shared_causes(value: &Value) {
    let list: cortexkit_causes::CauseList =
        serde_json::from_str(cortexkit_role_llm_runner::causes::CAUSES_JSON).unwrap();
    let causes = value.as_array().unwrap();
    assert!(!causes.is_empty());
    for cause in causes {
        let cause: cortexkit_causes::Cause = serde_json::from_value(cause.clone()).unwrap();
        list.allows(&cause)
            .unwrap_or_else(|error| panic!("{}: {error}", cause.code));
    }
}

#[tokio::test]
async fn the_model_change_failure_preserves_routings_cause_even_when_run_causes_are_off() {
    use super::super::causes;
    let mut origin = causes::RunnerCause::NoAccountYet.cause().to_json_value();
    origin["routing_evidence"] = json!({"feature_added_later": true});
    let supplied = json!([origin]);
    let classified = causes::without_causes_for_test(async {
        causes::model_change_failure(
            &json!({"provider_code": "auth_required", "detail": {"causes": supplied}}),
            None,
            None,
            Some("routing"),
        )
    })
    .await;
    assert_eq!(classified, supplied);
    assert_shared_causes(&classified);
}

fn selection(model: &str) -> PlanModel {
    PlanModel::new("anthropic", model)
}

fn plan(model: &str) -> Value {
    let mut plan = worker_plan();
    plan["model"] = json!(wire_selection(&selection(model)));
    plan
}

fn without_bash(model: &str) -> Value {
    let mut next = plan(model);
    next["composition"]["providers"][0]["tools"]
        .as_array_mut()
        .unwrap()
        .retain(|tool| tool["name"] != "bash");
    next["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &next["composition"]
    )
    .unwrap());
    next
}

#[tokio::test]
async fn the_module_and_each_session_say_that_a_turn_can_take_another_model() {
    for on in [false, true] {
        let turn = Turn::start(true, on).await;
        let binding = owner();
        let call = |op: &'static str| turn.fixture.call(&binding, op, json!({}));
        let described = call("role.describe").await.unwrap();
        let lists = |list: &Value, name: &str| list.as_array().unwrap().contains(&json!(name));
        let group = super::super::model_change_costs::GROUP;
        assert_eq!(lists(&described["capabilities"], group), on);
        assert_eq!(
            lists(&described["majors"][0]["ops"], MODEL_CHANGE_COSTS),
            on
        );
        for op in described["majors"][0]["ops"].as_array().unwrap() {
            assert!(
                crate::runner::serves(op.as_str().unwrap(), None),
                "{op} never gets here"
            );
        }
        let session = call("session.baseline").await.unwrap();
        let said = &session["baseline"]["session_capabilities"][group];
        assert_eq!(said.as_bool().unwrap_or_default(), on, "{session}");
        // An older build would go on saying what is stored.
        let stored = turn.runner().session(&turn.reference).unwrap().unwrap();
        assert!(!stored.baseline.session_capabilities.contains_key(group));
    }
}

#[tokio::test]
async fn a_turn_whose_first_request_is_out_can_already_take_another_model() {
    let turn = Turn::taken(true, true).await;
    let live = turn.stored();
    assert_eq!(live.state, "pending", "the premise of this test");
    assert_eq!(turn.status().await["state"], "active");
    let costs = turn.costs(NEW).await;
    assert_eq!(costs["run_id"], turn.run, "{costs}");
    let basis = costs["basis"].as_str().unwrap();
    let accepted = turn
        .refresh(1, plan(NEW), Some("next_step"), Some(basis))
        .await;
    assert_eq!(accepted[MODEL_FROM], "next_step", "{accepted}");
}

#[tokio::test]
async fn next_step_waits_for_the_named_request_and_reports_the_answering_model() {
    let turn = Turn::start(true, true).await;
    let basis = turn.basis();
    let accepted = turn
        .refresh(1, plan(NEW), Some(NEXT_STEP), Some(&basis))
        .await;
    assert_eq!(accepted[MODEL_FROM], NEXT_STEP);
    assert_eq!(turn.offer().await.selection.model, NEW);
    assert_eq!(turn.status().await[MODEL_CHANGE]["running"]["model"], OLD);
    assert_eq!(turn.main_request(OLD).await, ModelRequest::Unchanged);
    assert_eq!(turn.stored().model.unwrap().model, OLD);
    assert_eq!(turn.main_request(NEW).await, ModelRequest::Provisional);
    assert_eq!(turn.stored().model.unwrap().model, NEW);
    assert_eq!(turn.status().await[MODEL_CHANGE]["running"]["model"], OLD);
    assert!(turn.model_events().is_empty());
    assert!(turn
        .runner()
        .confirm_run_model(&turn.reference, &turn.run, STEP)
        .await
        .unwrap());
    assert_eq!(turn.status().await[MODEL_CHANGE], Value::Null);
    assert_eq!(
        turn.refresh(1, plan(NEW), Some(NEXT_STEP), Some(&basis))
            .await,
        accepted
    );
    assert_eq!(
        turn.model_events(),
        [json!({"type": MODEL_CHANGED, "run_id": turn.run,
        "model": {"provider": "anthropic", "model": NEW}})]
    );
    let native = turn.fixture.host.only();
    turn.fixture.host.answer(&native, "new model's answer");
    {
        let mut sessions = turn.fixture.host.sessions.lock().unwrap();
        let reply = sessions.get_mut(&native).unwrap().rows.last_mut().unwrap();
        reply["model"] = json!({"providerID": "anthropic", "id": NEW});
        reply["tokens"] = json!({"input": 13, "output": 3});
    }
    let page = turn
        .fixture
        .call(
            &owner(),
            "session.read",
            json!({"from_ordinal": 1,
        "include_display_facts": true}),
        )
        .await
        .unwrap();
    let models: Vec<_> = page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|row| row["reply_model"]["model"].as_str())
        .collect();
    assert_eq!(models, [OLD, NEW], "{page}");
    let usage = turn.status().await;
    let usage = usage["usage"]["by_model"].as_array().unwrap();
    assert!(
        usage
            .iter()
            .any(|entry| entry["model"] == OLD && entry["input_tokens"] == 7),
        "{usage:?}"
    );
    assert!(
        usage
            .iter()
            .any(|entry| entry["model"] == NEW && entry["input_tokens"] == 13),
        "{usage:?}"
    );
}

#[tokio::test]
async fn next_run_keeps_the_old_tools_and_later_tool_refresh_keeps_the_moment() {
    let turn = Turn::start(true, true).await;
    assert_eq!(
        turn.refresh(1, plan(NEW), Some(NEXT_RUN), None).await[MODEL_FROM],
        NEXT_RUN
    );
    let reply = turn.refresh(2, without_bash(NEW), None, None).await;
    assert!(reply.get(MODEL_FROM).is_none());
    assert_eq!(turn.status().await[MODEL_CHANGE]["from"], NEXT_RUN);
    assert!(turn
        .runner()
        .apply_mid_run(
            &turn.reference,
            &turn.run,
            STEP,
            super::super::session_change::Riding::History
        )
        .await
        .unwrap()
        .is_none());
    assert_eq!(turn.stored().model.unwrap().model, OLD);
    let session = turn.runner().session(&turn.reference).unwrap().unwrap();
    assert!(session
        .baseline
        .tool_names
        .iter()
        .any(|name| name == "bash"));
    assert!(turn.model_events().is_empty());
}

#[tokio::test]
async fn the_costs_basis_tracks_the_answering_selection_of_the_same_run() {
    const LAST: &str = "claude-latest";
    let turn = Turn::start(true, true).await;
    let first = turn.costs(NEW).await;
    assert_eq!(first["run_id"], turn.run);
    assert_eq!(first["current"]["model"], OLD);
    let old_basis = first["basis"].as_str().unwrap();
    let accepted = turn
        .refresh(1, plan(NEW), Some(NEXT_STEP), Some(old_basis))
        .await;
    assert_eq!(accepted[MODEL_FROM], NEXT_STEP);
    assert_eq!(turn.offer().await.selection.model, NEW);
    assert_eq!(turn.main_request(NEW).await, ModelRequest::Provisional);
    assert!(turn
        .runner()
        .confirm_run_model(&turn.reference, &turn.run, STEP)
        .await
        .unwrap());

    let next = turn.costs(LAST).await;
    assert_eq!(next["run_id"], turn.run);
    assert_eq!(next["current"]["model"], NEW);
    let new_basis = next["basis"].as_str().unwrap();
    assert_ne!(new_basis, old_basis);
    let stale = turn
        .refresh(2, plan(LAST), Some(NEXT_STEP), Some(old_basis))
        .await;
    assert_eq!(stale[MODEL_FROM], NEXT_RUN);
    turn.fixture
        .host
        .model_offers
        .lock()
        .unwrap()
        .remove(&turn.reference);
    let accepted = turn
        .refresh(3, plan(LAST), Some(NEXT_STEP), Some(new_basis))
        .await;
    assert_eq!(accepted[MODEL_FROM], NEXT_STEP);
    assert_eq!(turn.offer().await.selection.model, LAST);
}

#[tokio::test]
async fn system_notes_for_either_moment_never_reach_the_old_models_request() {
    const NOTE: &str = "Only the next model should receive the new system text.";
    for from in [NEXT_RUN, NEXT_STEP] {
        let turn = Turn::start(true, true).await;
        let mut session = turn.runner().session(&turn.reference).unwrap().unwrap();
        // Model the older request being assembled before its first history item is recorded.
        session.change.last_request = None;
        turn.runner()
            .store
            .write(&turn.reference, |tx| {
                tx.put_session(&session, turn.runner().now())
            })
            .unwrap();
        turn.fixture.provider.texts.lock().unwrap().insert(
            "prefrontal-core".into(),
            "a new system for the other model".into(),
        );
        let mut request = json!({"generation": 1, "plan": without_bash(NEW),
            "policy": "notes_until_rebuild", "system_note": NOTE, (MODEL_FROM): from});
        if from == NEXT_STEP {
            request[MODEL_BASIS] = json!(turn.basis());
        }
        let reply = turn
            .fixture
            .call(&owner(), "session.refresh", request)
            .await
            .unwrap();
        assert_eq!(reply[MODEL_FROM], from);
        let waiting = turn.runner().session(&turn.reference).unwrap().unwrap();
        assert_eq!(
            waiting
                .change
                .pending
                .as_ref()
                .unwrap()
                .system_note
                .as_deref(),
            Some(NOTE)
        );
        assert!(turn
            .runner()
            .pending_note_texts(&turn.reference, &waiting.change)
            .is_empty());
    }
}

#[tokio::test]
async fn an_old_basis_or_an_explicit_run_selection_cannot_move_a_turn() {
    let following = Turn::start(true, true).await;
    let wrong = model_basis_of("another-run", &selection(OLD));
    let accepted = following
        .refresh(1, plan(NEW), Some(NEXT_STEP), Some(&wrong))
        .await;
    assert_eq!(accepted[MODEL_FROM], NEXT_RUN);
    assert_eq!(
        following
            .refresh(1, plan(NEW), Some(NEXT_STEP), Some(&wrong))
            .await,
        accepted
    );
    let fixed = Turn::start(false, true).await;
    assert_eq!(
        fixed
            .refresh(1, plan(NEW), Some(NEXT_STEP), Some(&fixed.basis()))
            .await[MODEL_FROM],
        NEXT_RUN
    );
    assert_eq!(fixed.status().await[MODEL_CHANGE], Value::Null);
    assert_eq!(fixed.stored().model.unwrap().model, OLD);
}

#[tokio::test]
async fn withdrawing_an_offer_leaves_the_next_request_where_it_was() {
    let turn = Turn::start(true, true).await;
    turn.refresh(1, plan(NEW), Some(NEXT_STEP), Some(&turn.basis()))
        .await;
    let offer = turn.offer().await;
    assert_eq!(offer.selection.model, NEW);
    turn.refresh(2, plan(OLD), None, None).await;
    assert_eq!(turn.main_request(NEW).await, ModelRequest::Superseded);
    let built = turn.reverted_to(&offer).await;
    assert_eq!(built.model, OLD);
    use super::super::host::Host;
    turn.fixture
        .host
        .offer_run_model(&turn.reference, &offer)
        .await
        .unwrap();
    assert!(
        turn.fixture.host.model_offers.lock().unwrap().is_empty(),
        "the take-back defeats an offer delayed until after withdrawal"
    );
    assert_eq!(
        turn.runner()
            .commit_run_model(&turn.reference, &turn.run, STEP, &built)
            .await
            .unwrap(),
        ModelRequest::Unchanged
    );
    assert_eq!(turn.status().await[MODEL_CHANGE], Value::Null);
    assert!(turn.model_events().is_empty());
}

#[tokio::test]
async fn a_proved_first_request_refusal_discards_its_staged_tools_and_model() {
    let turn = Turn::start(true, true).await;
    let picked = turn
        .refresh(1, without_bash(NEW), Some(NEXT_STEP), Some(&turn.basis()))
        .await;
    assert_eq!(picked[MODEL_FROM], NEXT_STEP);
    let offer = turn.offer().await;
    assert_eq!(turn.main_request(NEW).await, ModelRequest::Provisional);
    let staged = turn
        .runner()
        .apply_mid_run(
            &turn.reference,
            &turn.run,
            STEP,
            super::super::session_change::Riding::History,
        )
        .await
        .unwrap()
        .expect("the new model rides with the model's plan");
    assert_eq!(staged.generation, 1);
    assert!(!staged.surface["tools"]
        .as_array()
        .unwrap()
        .iter()
        .any(|tool| tool["name"] == "bash"));
    let still_old = turn.runner().session(&turn.reference).unwrap().unwrap();
    assert_eq!(still_old.baseline.applied_generation, 0);
    assert!(still_old
        .baseline
        .tool_names
        .iter()
        .any(|tool| tool == "bash"));
    let causes = json!([super::super::causes::RunnerCause::NoAccountYet
        .cause()
        .to_json_value()]);
    let restored = turn
        .runner()
        .reject_run_model(&turn.reference, &turn.run, STEP, causes.clone())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(restored.model, OLD);
    let built = turn.reverted_to(&offer).await;
    assert_eq!(built.model, OLD);
    assert_eq!(
        turn.runner()
            .commit_run_model(&turn.reference, &turn.run, STEP, &built)
            .await
            .unwrap(),
        ModelRequest::Unchanged
    );
    assert_eq!(turn.stored().model.unwrap().model, OLD);
    assert_eq!(
        turn.status().await[MODEL_CHANGE]["failed"]["causes"],
        causes
    );
    let status = turn.status().await;
    assert_eq!(status[MODEL_CHANGE]["from"], NEXT_RUN);
    assert_eq!(turn.model_events()[0]["type"], MODEL_CHANGE_FAILED);
    if let Some(folder) = std::env::var_os("THALAMUS_MODEL_CHANGE_SAMPLES") {
        let folder = std::path::Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/../.."))
            .join(folder)
            .join("the_old_model_goes_on_after_a_refusal");
        std::fs::create_dir_all(&folder).unwrap();
        let head = turn.fixture.call(&owner(), "session.head", json!({})).await;
        for (name, body) in [("session.head", head.unwrap()), ("run.status", status)] {
            let text = format!("{}\n", serde_json::to_string_pretty(&body).unwrap());
            std::fs::write(folder.join(format!("{name}.json")), text).unwrap();
        }
    }
    assert_shared_causes(&turn.model_events()[0]["causes"]);
    assert!(turn
        .runner()
        .apply_mid_run(
            &turn.reference,
            &turn.run,
            STEP,
            super::super::session_change::Riding::History
        )
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn the_new_answer_commits_its_staged_surface_and_the_open_tool_loops_reasoning_floor() {
    let turn = Turn::start(true, true).await;
    let session = turn.runner().session(&turn.reference).unwrap().unwrap();
    let old_model = turn
        .runner()
        .request_model(&turn.reference, &session)
        .unwrap()
        .unwrap();
    assert!(turn
        .runner()
        .floor_drops(&turn.reference, None)
        .await
        .unwrap()
        .is_empty());
    turn.refresh(1, plan(NEW), Some(NEXT_STEP), Some(&turn.basis()))
        .await;
    turn.offer().await;
    let reply = turn.refresh(2, without_bash(NEW), None, None).await;
    assert_eq!(reply["accepted_generation"], 2);
    assert_eq!(turn.status().await[MODEL_CHANGE]["from"], NEXT_STEP);
    assert_eq!(turn.main_request(NEW).await, ModelRequest::Provisional);
    let session = turn.runner().session(&turn.reference).unwrap().unwrap();
    let new_route = turn
        .runner()
        .request_route(&turn.reference, &session)
        .unwrap();
    assert_eq!(
        crate::neutral::rides::selection_change(
            &old_model,
            &new_route.model.unwrap(),
            None,
            new_route.effort_change_cache
        ),
        Some(cortexkit_role_compaction::ride::RideCause::ModelChange)
    );
    let floor = turn
        .runner()
        .render_floor(&turn.reference, &session, None)
        .unwrap()
        .unwrap();
    assert_eq!(floor.through_mid, STEP);
    assert_eq!(
        turn.runner()
            .floor_drops(&turn.reference, None)
            .await
            .unwrap()
            .get(STEP),
        Some(&vec!["0".to_owned()])
    );
    assert!(turn
        .runner()
        .store
        .snapshot(&turn.reference, |tx| tx.signed_floor())
        .unwrap()
        .is_none());
    let staged = turn
        .runner()
        .apply_mid_run(
            &turn.reference,
            &turn.run,
            STEP,
            super::super::session_change::Riding::History,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(staged.generation, 2);
    assert!(turn
        .runner()
        .confirm_run_model(&turn.reference, &turn.run, STEP)
        .await
        .unwrap());
    let session = turn.runner().session(&turn.reference).unwrap().unwrap();
    assert_eq!(session.baseline.applied_generation, 2);
    assert!(!session
        .baseline
        .tool_names
        .iter()
        .any(|name| name == "bash"));
    assert_eq!(
        turn.runner()
            .store
            .snapshot(&turn.reference, |tx| tx.signed_floor())
            .unwrap()
            .unwrap()
            .through_mid,
        STEP
    );
    assert_eq!(turn.model_events()[0]["type"], MODEL_CHANGED);
}

#[tokio::test]
async fn a_host_refusal_fails_the_pick_but_leaves_the_turn_active() {
    let turn = Turn::start(true, true).await;
    turn.fixture
        .host
        .refuse_model_offer
        .store(true, std::sync::atomic::Ordering::SeqCst);
    turn.refresh(1, plan(NEW), Some(NEXT_STEP), Some(&turn.basis()))
        .await;
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        while turn.model_events().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(turn.model_events()[0]["type"], MODEL_CHANGE_FAILED);
    assert_eq!(turn.status().await[MODEL_CHANGE]["from"], NEXT_RUN);
    assert_eq!(turn.stored().model.unwrap().model, OLD);
    assert_eq!(turn.main_request(OLD).await, ModelRequest::Unchanged);
}

#[tokio::test]
async fn restart_repeats_an_asking_or_offered_admission_under_its_own_id() {
    for asking in [true, false] {
        let mut turn = Turn::start(true, true).await;
        turn.refresh(1, plan(NEW), Some(NEXT_STEP), Some(&turn.basis()))
            .await;
        let initial = turn.offer().await;
        if asking {
            let mut run = turn.stored();
            let open = run.model_change.as_mut().unwrap();
            open.stage = Stage::Asking;
            open.routing_cleanup = false;
            turn.runner()
                .store
                .write(&turn.reference, |tx| {
                    // The offer and its host restoration are written together. Neither
                    // has been saved if the process stops in Asking.
                    let mut session = tx.session::<SessionRecord>()?.unwrap();
                    session.head_selection.model_offer.restore = None;
                    tx.put_session(&session, turn.runner().now())?;
                    tx.put_run_state(&turn.run, &run)
                })
                .unwrap();
        }
        turn.fixture.restart();
        turn.fixture.runner.set_mid_run_model(true);
        turn.fixture.host.model_offers.lock().unwrap().clear();
        turn.fixture.observe(&turn.reference).await;
        let repeated = turn.offer().await;
        assert_eq!(repeated.admission_id, initial.admission_id);
        assert_eq!(repeated.selection.model, NEW);
        assert_eq!(turn.main_request(NEW).await, ModelRequest::Provisional);
    }
}

#[tokio::test]
async fn switch_off_keeps_the_old_wire_and_run_record() {
    let turn = Turn::start(true, false).await;
    let result = turn
        .fixture
        .call(
            &owner(),
            "session.refresh",
            json!({
                "plan": plan(NEW), "generation": 1, "policy": "on_history_rebuild",
                (MODEL_FROM): NEXT_STEP, (MODEL_BASIS): turn.basis(),
            }),
        )
        .await;
    match result {
        Ok(reply) => assert!(reply.get(MODEL_FROM).is_none()),
        Err(refusal) => assert_eq!(refusal.code, "invalid_params"),
    }
    assert!(turn.status().await.get(MODEL_CHANGE).is_none());
    assert!(json!(turn.stored()).get(MODEL_CHANGE).is_none());
    assert!(turn.model_events().is_empty());
    assert_eq!(turn.main_request(NEW).await, ModelRequest::Unchanged);
    assert_eq!(turn.stored().model.unwrap().model, OLD);
}

#[derive(Default)]
struct Router {
    calls: Mutex<Vec<(String, Value)>>,
    refuse: Option<&'static str>,
    refuse_after_offer: Option<&'static str>,
    refuse_budget: bool,
    holds: std::collections::BTreeMap<&'static str, &'static str>,
    paid_without_hold: bool,
    prices_requests: bool,
    block_first_pick: bool,
    entered: tokio::sync::Notify,
    resume: tokio::sync::Notify,
}

#[async_trait::async_trait]
impl crate::routing::Provider for Router {
    async fn discover(&self) -> Result<String, crate::routing::Undiscovered> {
        Ok("routing".into())
    }

    async fn discover_budget(&self) -> Result<String, crate::routing::CallFailure> {
        Ok("test-budget".into())
    }

    async fn lists_capability(
        &self,
        _: &str,
        _: &str,
    ) -> Result<bool, crate::routing::CallFailure> {
        Ok(true)
    }

    fn capabilities(&self, _: &str) -> Option<BTreeSet<String>> {
        let mut listed = BTreeSet::from([
            super::super::spend_limit::ACCOUNT_FOR_CARD.to_owned(),
            "route.account_release".into(),
        ]);
        if self.prices_requests {
            listed.insert(cortexkit_role_routing::capabilities::ACCOUNT_FIRST_STEP.into());
        }
        Some(listed)
    }

    fn cached_capabilities(&self, module: &str) -> Option<BTreeSet<String>> {
        self.capabilities(module)
    }

    async fn call_scoped(
        &self,
        _: &crate::management::SessionScope,
        module: &str,
        method: &str,
        body: Value,
    ) -> Result<Value, crate::routing::CallFailure> {
        self.call(module, method, body).await
    }

    async fn call(
        &self,
        _: &str,
        method: &str,
        body: Value,
    ) -> Result<Value, crate::routing::CallFailure> {
        let earlier = {
            let mut calls = self.calls.lock().unwrap();
            let earlier = calls
                .iter()
                .filter(|(op, past)| op == method && past["model"] == body["model"])
                .count();
            calls.push((method.to_owned(), body.clone()));
            earlier
        };
        if method == "budget.verdict" {
            return if self.refuse_budget {
                Ok(json!(cortexkit_role_budget::Verdict::Refuse {
                    limit: spend_limit()
                }))
            } else {
                Ok(json!(cortexkit_role_budget::Verdict::allow()))
            };
        }
        if method != "route.account_for" {
            return Ok(json!({"observation": {"duplicate": false}, "released": true}));
        }
        if body["model"] == NEW && self.block_first_pick {
            self.entered.notify_one();
            self.resume.notified().await;
        }
        if let Some(code) = self.refuse.or_else(|| {
            (earlier != 0 && body["model"] == NEW)
                .then_some(self.refuse_after_offer)
                .flatten()
        }) {
            return Err(crate::routing::CallFailure::Refused(
                json!({"code": code, "detail": {
                    "limit": spend_limit(),
                    "retry_after_ms": 60000,
                }}),
            ));
        }
        let model = body["model"].as_str().unwrap();
        let mut answer = json!({"account": {"account_id": format!("account-{model}-{earlier}"), "credential_id": format!("credential-{model}-{earlier}")}});
        if let Some(hold) = self.holds.get(model) {
            answer["budget_hold"] = json!({"hold_id": hold, "owner": "test-budget", "expires_at_ms": 4_000_000_000_000_u64});
        }
        answer["paid_credits"] = json!(self.holds.contains_key(model) || self.paid_without_hold);
        answer["account"]["method"] = if answer["paid_credits"] == true {
            json!("api_key")
        } else {
            json!("oauth")
        };
        Ok(crate::routing::tests::account_answer_with_echoes(
            answer, &body,
        ))
    }
}

#[tokio::test]
async fn routing_and_spending_refusals_return_the_new_question_without_opening_a_card() {
    for (code, cause) in [
        ("account_pool_exhausted", "plan_used_up"),
        ("spend_limit_reached", "spending_limit"),
    ] {
        let turn = Turn::start(true, true).await;
        let router = std::sync::Arc::new(Router {
            refuse: Some(code),
            ..Default::default()
        });
        turn.runner()
            .set_routing(crate::routing::Relay::new(router.clone()));
        let picked = turn
            .refresh(1, plan(NEW), Some(NEXT_STEP), Some(&turn.basis()))
            .await;
        assert_eq!(picked[MODEL_FROM], NEXT_STEP);
        let failures = turn.failures(1).await;
        let asked = router
            .calls
            .lock()
            .unwrap()
            .iter()
            .find(|(method, _)| method == "route.account_for")
            .unwrap()
            .1
            .clone();
        assert_eq!(asked["model"], NEW);
        assert_eq!(asked["card"], "never");
        assert_eq!(failures[0]["causes"][0]["code"], cause);
        assert_eq!(turn.main_request(OLD).await, ModelRequest::Unchanged);
        assert_eq!(turn.stored().model.unwrap().model, OLD);
        assert!(turn.fixture.host.model_offers.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn a_request_with_an_open_outcome_keeps_the_turn_on_the_new_model() {
    let turn = Turn::start(true, true).await;
    turn.refresh(1, plan(NEW), Some(NEXT_STEP), Some(&turn.basis()))
        .await;
    turn.offer().await;
    assert_eq!(turn.begins(NEW).await, ModelRequest::Provisional);
    let failed = turn
        .runner()
        .model_request_failed(&turn.reference, RequestFailure::Unknown);
    assert_eq!(failed.await.unwrap(), Refused::Stays);
    assert_eq!(turn.model_events().len(), 1);
    assert_eq!(turn.model_events()[0]["type"], MODEL_CHANGED);
    assert!(turn.status().await.get(MODEL_CHANGE).is_none());
    // The host tries the same request again, and a limit now doesn't undo the change.
    assert_eq!(turn.begins(NEW).await, ModelRequest::Unchanged);
    let limit =
        cortexkit_role_llm_runner::run::RunError::new("provider", "rate_limited", "used up");
    let failed = turn
        .runner()
        .model_request_failed(&turn.reference, RequestFailure::Refused(limit));
    assert_eq!(failed.await.unwrap(), Refused::Stays);
    assert_eq!(turn.stored().model.unwrap().model, NEW);
}

#[tokio::test]
async fn a_tools_result_waits_until_the_picked_model_is_decided() {
    let turn = Turn::start(true, true).await;
    let settled = || turn.runner().model_choice_settled(&turn.reference);
    // Nothing waits: no delay.
    settled().await;
    let router = std::sync::Arc::new(Router {
        block_first_pick: true,
        ..Default::default()
    });
    turn.runner()
        .set_routing(crate::routing::Relay::new(router.clone()));
    turn.refresh(1, plan(NEW), Some(NEXT_STEP), Some(&turn.basis()))
        .await;
    router.entered.notified().await;
    let mut waiting = Box::pin(settled());
    let a_while = std::time::Duration::from_millis(200);
    assert!(tokio::time::timeout(a_while, &mut waiting).await.is_err());
    router.resume.notify_one();
    waiting.await;
    assert_eq!(turn.offer().await.selection.model, NEW);
}

#[tokio::test]
async fn a_fresh_generation_can_retry_a_failed_pick_or_choose_a_different_model() {
    for next in [NEW, "claude-latest"] {
        let turn = Turn::start(true, true).await;
        turn.fixture
            .host
            .refuse_model_offer
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let basis = turn.basis();
        turn.refresh(1, plan(NEW), Some(NEXT_STEP), Some(&basis))
            .await;
        assert_eq!(
            turn.failures(1).await[0]["causes"][0]["code"],
            "runner_fault"
        );
        assert_eq!(turn.status().await[MODEL_CHANGE]["from"], NEXT_RUN);
        assert_eq!(turn.stored().model.unwrap().model, OLD);
        turn.fixture
            .host
            .refuse_model_offer
            .store(false, std::sync::atomic::Ordering::SeqCst);
        let reply = turn
            .refresh(2, plan(next), Some(NEXT_STEP), Some(&basis))
            .await;
        assert_eq!(reply[MODEL_FROM], NEXT_STEP);
        assert_eq!(turn.offer().await.selection.model, next);
        assert_eq!(turn.main_request(next).await, ModelRequest::Provisional);
        assert_eq!(turn.model_events().len(), 1);
    }
}

#[tokio::test]
async fn idle_observation_does_not_schedule_a_model_change() {
    let turn = Turn::start(true, true).await;
    let runner = turn.runner();
    let session = runner.session(&turn.reference).unwrap().unwrap();
    for i in 0..30 {
        runner.kick_observed_model_change(&format!("idle-{i}"), &session, &[]);
    }
    runner.kick_observed_model_change(&turn.reference, &session, &[turn.stored()]);
    assert_eq!(
        runner
            .model_change_flights
            .scheduled
            .load(std::sync::atomic::Ordering::SeqCst),
        0
    );
}

#[tokio::test]
async fn refreshing_the_waiting_choice_publishes_status_without_ending_the_wait() {
    let turn = Turn::start(true, true).await;
    let mut run = turn.stored();
    run.restart = Some(super::super::restart::Restart::for_plan(
        &run,
        Some(STEP.into()),
        turn.runner().now(),
        &json!({"provider_code": "account_limit_exhausted", "detail": {"reset_at_ms": turn.runner().now() + 60_000}}),
    ));
    turn.runner()
        .store
        .write(&turn.reference, |tx| tx.put_run_state(&turn.run, &run))
        .unwrap();
    let status_events = || {
        turn.runner()
            .store
            .events_after(&turn.reference, None, 100)
            .unwrap()
            .into_iter()
            .map(|(_, event)| event)
            .filter(|event| event["event"] == "run_status" && event["run_id"] == turn.run)
            .collect::<Vec<_>>()
    };
    let before = status_events().len();
    let mut watch = turn.runner().subscribe(&owner(), &json!({})).await.unwrap();
    let mut hints = || {
        turn.runner()
            .poll(&mut watch)
            .unwrap()
            .into_iter()
            .filter(|frame| frame["kind"] == "display" && frame["event"]["type"] == "run_status")
            .map(|frame| frame["event"]["awaits"].clone())
            .collect::<Vec<_>>()
    };
    let _ = hints();
    turn.refresh(1, plan(NEW), Some(NEXT_RUN), None).await;
    let accepted = status_events();
    assert_eq!(accepted.len(), before + 1);
    let last = accepted.last().unwrap();
    assert_eq!(last["state"], "paused");
    assert!(last["awaits"].is_object());
    assert_eq!(last["awaits"], turn.status().await["awaits"]);
    assert_eq!(hints(), [last["awaits"].clone()]);
    turn.refresh(1, plan(NEW), Some(NEXT_RUN), None).await;
    turn.refresh(2, without_bash(NEW), None, None).await;
    assert_eq!(
        status_events().len(),
        before + 1,
        "replays and tool refreshes do not move the model choice"
    );
    assert!(hints().is_empty());
    turn.refresh(3, plan(OLD), None, None).await;
    let withdrawn = status_events();
    assert_eq!(withdrawn.len(), before + 2);
    assert_eq!(withdrawn.last().unwrap()["awaits"], last["awaits"]);
    assert_eq!(hints(), [last["awaits"].clone()]);
}

async fn ask_account(turn: &Turn, model: &str, request_id: &str) -> crate::routing::Admission {
    turn.runner()
        .admit_account(
            &turn.reference,
            "anthropic",
            model,
            None,
            Some(request_id),
            true,
        )
        .await
}

#[tokio::test]
async fn routing_decision_model_change_asks_for_the_new_model_under_the_same_decision() {
    let turn = Turn::start(true, true).await;
    let runner = turn.runner();
    let mut run = turn.stored();
    run.route_decision_id = Some("caller-decision".into());
    let mut session = runner.session(&turn.reference).unwrap().unwrap();
    session.harness = super::super::host::CLAUDE_CODE.into();
    runner
        .store
        .write(&turn.reference, |tx| {
            tx.put_session(&session, runner.now())?;
            tx.put_run_state(&turn.run, &run)
        })
        .unwrap();
    let peer = crate::routing::tests::Fake::new();
    *peer.answer.lock().unwrap() = Err(json!({"code":"unknown_decision"}));
    let relay = crate::routing::Relay::new(peer.clone());
    let open = OpenChange {
        generation: 1,
        offer: RunModelOffer {
            run_id: turn.run.clone(),
            admission_id: "old-recorded-offer".into(),
            generation: 1,
            selection: selection(NEW),
        },
        requested_tier: Default::default(),
        question: json!({"provider":"anthropic","model":NEW,"admission_id":"old-recorded-offer",
            "conversation_key":turn.reference}),
        routing_cleanup: false,
        stage: Stage::Asking,
    };
    let answer = runner
        .ask_model_admission(
            &turn.reference,
            &run,
            &open,
            &relay,
            tokio::time::Instant::now() + std::time::Duration::from_secs(3),
        )
        .await;
    assert_eq!(answer.refused.as_deref(), Some("unknown_decision"));
    let questions = peer.account_requests();
    assert_eq!(questions[0]["decision_id"], "caller-decision");
    assert_eq!(questions[0]["model"], NEW);
    assert_eq!(turn.stored().model.unwrap().model, OLD);
}

#[tokio::test]
async fn another_models_question_counts_the_whole_chat_as_new_input() {
    for priced in [false, true] {
        let turn = Turn::start(true, true).await;
        let router = std::sync::Arc::new(Router {
            prices_requests: priced,
            ..Default::default()
        });
        let relay = crate::routing::Relay::new(router.clone());
        for _ in 0..100 {
            if relay.prices_requests() {
                break;
            }
            tokio::task::yield_now().await;
        }
        turn.runner().set_routing(relay);
        turn.refresh(1, plan(NEW), Some(NEXT_STEP), Some(&turn.basis()))
            .await;
        turn.offer().await;
        let calls = router.calls.lock().unwrap();
        let (_, question) = calls
            .iter()
            .find(|(method, body)| method == "route.account_for" && body["model"] == NEW)
            .unwrap();
        let typed: cortexkit_role_routing::account::AccountForRequest =
            serde_json::from_value(question.clone()).unwrap();
        assert_eq!(&serde_json::to_value(typed).unwrap(), question);
        let size = [
            "request_input_tokens",
            "expected_cache_read_tokens",
            "run_id",
        ]
        .map(|name| question[name].clone());
        let named = [json!(7), json!(0), json!(turn.run)];
        assert_eq!(size, if priced { named } else { Default::default() });
    }
}

#[tokio::test]
async fn a_trial_can_use_another_account_after_spending_its_reserved_choice() {
    let turn = Turn::start(true, true).await;
    let router = std::sync::Arc::new(Router::default());
    turn.runner()
        .set_routing(crate::routing::Relay::new(router.clone()));
    turn.runner().set_account_reuse(false);
    turn.refresh(1, plan(NEW), Some(NEXT_STEP), Some(&turn.basis()))
        .await;
    let offer = turn.offer().await;
    assert_eq!(turn.main_request(NEW).await, ModelRequest::Provisional);
    assert_eq!(
        ask_account(&turn, NEW, "trial-first").await.credential_id(),
        Some("credential-claude-new-0")
    );
    assert_eq!(
        ask_account(&turn, NEW, "trial-second")
            .await
            .credential_id(),
        Some("credential-claude-new-1")
    );
    let calls = router.calls.lock().unwrap();
    let questions: Vec<_> = calls
        .iter()
        .filter(|(method, _)| method == "route.account_for")
        .map(|(_, question)| question)
        .collect();
    assert_eq!(questions.len(), 2);
    assert_eq!(questions[0]["admission_id"], offer.admission_id);
    assert_ne!(questions[1]["admission_id"], offer.admission_id);
    assert_eq!(questions[1]["card"], "never");
}

#[tokio::test]
async fn an_account_refusal_before_any_answer_restores_the_model_and_stops_the_request() {
    for (code, cause) in [
        ("account_pool_exhausted", "plan_used_up"),
        ("auth_required", "sign_in_ended"),
    ] {
        let turn = Turn::start(true, true).await;
        let router = std::sync::Arc::new(Router {
            refuse_after_offer: Some(code),
            ..Default::default()
        });
        let relay = crate::routing::Relay::new(router);
        turn.runner().set_routing(relay);
        turn.runner().set_account_reuse(false);
        turn.refresh(1, plan(NEW), Some(NEXT_STEP), Some(&turn.basis()))
            .await;
        let offer = turn.offer().await;
        assert_eq!(turn.main_request(NEW).await, ModelRequest::Provisional);
        assert!(matches!(
            ask_account(&turn, NEW, "trial-first").await,
            crate::routing::Admission::Chosen(_)
        ));
        assert_eq!(
            ask_account(&turn, NEW, "refused").await,
            crate::routing::Admission::Refused(MODEL_CHANGE_FAILED.into())
        );
        assert_eq!(turn.failures(1).await[0]["causes"][0]["code"], cause);
        assert_eq!(turn.reverted_to(&offer).await.model, OLD);
        assert_eq!(turn.stored().state, "active");
        assert!(!turn.stored().is_spend_paused());
        assert!(!turn.stored().is_plan_paused());
    }
}

#[tokio::test]
async fn a_login_that_is_gone_before_the_first_request_restores_the_old_model() {
    use super::super::lost_login::LostLogin;
    for (lost, cause) in [
        (LostLogin::Removed, "no_account_yet"),
        (LostLogin::Ended, "sign_in_ended"),
    ] {
        let turn = Turn::start(true, true).await;
        turn.refresh(1, plan(NEW), Some(NEXT_STEP), Some(&turn.basis()))
            .await;
        let offer = turn.offer().await;
        assert_eq!(turn.main_request(NEW).await, ModelRequest::Provisional);
        let restored = lost
            .reject_model_request(turn.runner(), &turn.reference, &turn.run, STEP)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(restored.model, OLD);
        assert_eq!(turn.reverted_to(&offer).await.model, OLD);
        assert_eq!(turn.failures(1).await[0]["causes"][0]["code"], cause);
        assert_eq!(turn.stored().state, "active");
    }
}

#[tokio::test]
async fn paid_and_signed_in_steps_keep_their_own_budget_hold_and_credential() {
    use super::super::spend_check::Answer;
    for (old_paid, new_paid) in [(false, true), (true, true), (true, false)] {
        let turn = Turn::start(true, true).await;
        let holds = [(OLD, "old-hold", old_paid), (NEW, "new-hold", new_paid)]
            .into_iter()
            .filter_map(|(model, hold, paid)| paid.then_some((model, hold)))
            .collect();
        let router = std::sync::Arc::new(Router {
            holds,
            ..Default::default()
        });
        let relay = crate::routing::Relay::new(router.clone());
        turn.runner().set_routing(relay);
        let first = ask_account(&turn, OLD, "start").await;
        let old = first.credential_id().unwrap();
        for id in ["old-step-first", "old-step-later"] {
            assert!(matches!(
                turn.runner()
                    .check_claude_spend(&turn.reference, &turn.run, id, Some(old))
                    .await,
                Answer::Forward { .. }
            ));
        }
        assert_eq!(
            turn.stored()
                .budget_hold
                .as_ref()
                .map(|hold| hold.hold_id.as_str()),
            old_paid.then_some("old-hold")
        );
        turn.refresh(1, plan(NEW), Some(NEXT_STEP), Some(&turn.basis()))
            .await;
        let offer = turn.offer().await;
        assert_eq!(turn.main_request(NEW).await, ModelRequest::Provisional);
        let second = ask_account(&turn, NEW, "trial").await;
        let new = second.credential_id().unwrap();
        assert_ne!(old, new);
        let provisional = turn.stored();
        assert_eq!(
            provisional.budget_hold.as_ref().map(|hold| (
                &*hold.hold_id,
                &*hold.admission_id,
                hold.owner()
            )),
            new_paid.then_some(("new-hold", offer.admission_id.as_str(), "test-budget"))
        );
        assert!(turn.runner().store.next_budget_release().unwrap().is_none());
        for id in ["new-step-first", "new-step-later"] {
            assert!(matches!(
                turn.runner()
                    .check_claude_spend(&turn.reference, &turn.run, id, Some(new))
                    .await,
                Answer::Forward { .. }
            ));
        }
        assert!(turn
            .runner()
            .confirm_run_model(&turn.reference, &turn.run, STEP)
            .await
            .unwrap());
        let released = turn.runner().store.next_budget_release().unwrap();
        assert_eq!(
            released.as_ref().map(|release| release.hold_id.as_str()),
            old_paid.then_some("old-hold")
        );
        assert!(released.is_none_or(|release| release.ended_run_id.is_none()));
        let calls = router.calls.lock().unwrap();
        let verdicts: Vec<_> = calls
            .iter()
            .filter(|(method, _)| method == "budget.verdict")
            .map(|(_, question)| {
                (
                    question["hold_id"].as_str().unwrap(),
                    question["credential_id"].as_str().unwrap(),
                )
            })
            .collect();
        let expected: Vec<_> = [("old-hold", old, old_paid), ("new-hold", new, new_paid)]
            .into_iter()
            .filter_map(|(hold, credential, paid)| paid.then_some((hold, credential)))
            .collect();
        assert_eq!(verdicts, expected);
    }
}

#[tokio::test]
async fn a_spending_refusal_of_the_first_request_restores_the_old_model_without_a_card() {
    use super::super::spend_check::Answer;
    let turn = Turn::start(true, true).await;
    let router = std::sync::Arc::new(Router {
        refuse_budget: true,
        paid_without_hold: true,
        ..Default::default()
    });
    turn.runner()
        .set_routing(crate::routing::Relay::new(router.clone()));
    turn.refresh(1, plan(NEW), Some(NEXT_STEP), Some(&turn.basis()))
        .await;
    let offer = turn.offer().await;
    assert_eq!(turn.main_request(NEW).await, ModelRequest::Provisional);
    let chosen = ask_account(&turn, NEW, "trial").await;
    assert_eq!(
        turn.runner()
            .check_claude_spend(
                &turn.reference,
                &turn.run,
                "unheld-trial",
                chosen.credential_id()
            )
            .await,
        Answer::ModelChangeFailed
    );
    assert_eq!(turn.reverted_to(&offer).await.model, OLD);
    assert!(!turn.stored().is_spend_paused());
    assert_eq!(
        turn.failures(1).await[0]["causes"][0]["code"],
        "spending_limit"
    );
    let calls = router.calls.lock().unwrap();
    let verdict = calls
        .iter()
        .find(|(method, _)| method == "budget.verdict")
        .unwrap();
    assert_eq!(verdict.1["card"], "never");
}

#[tokio::test]
async fn proved_refusal_releases_both_retired_holds_and_the_old_model_can_ask_afresh() {
    let turn = Turn::start(true, true).await;
    let router = std::sync::Arc::new(Router {
        holds: [(OLD, "old-hold"), (NEW, "new-hold")].into(),
        ..Default::default()
    });
    turn.runner()
        .set_routing(crate::routing::Relay::new(router));
    let first = ask_account(&turn, OLD, "start").await;
    assert!(matches!(first, crate::routing::Admission::Chosen(_)));
    turn.refresh(1, plan(NEW), Some(NEXT_STEP), Some(&turn.basis()))
        .await;
    let offer = turn.offer().await;
    assert_eq!(turn.main_request(NEW).await, ModelRequest::Provisional);
    let trial = ask_account(&turn, NEW, "trial").await;
    assert!(matches!(trial, crate::routing::Admission::Chosen(_)));
    assert!(turn
        .runner()
        .reject_run_model(&turn.reference, &turn.run, STEP, json!([]))
        .await
        .unwrap()
        .is_some());
    assert_eq!(turn.reverted_to(&offer).await.model, OLD);
    assert!(turn.stored().budget_hold.is_none());
    let released = turn.runner().store.snapshot(&turn.reference, |tx| {
        tx.tx.prepare("SELECT hold_id, ended_run_id FROM harness_runner_budget_release ORDER BY hold_id")?
            .query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?)))?.collect::<rusqlite::Result<Vec<_>>>()
    }).unwrap();
    assert_eq!(
        released,
        [("new-hold".to_owned(), None), ("old-hold".to_owned(), None)]
    );
    let again = ask_account(&turn, OLD, "retry").await;
    assert_ne!(again.credential_id(), first.credential_id());
    assert!(matches!(again, crate::routing::Admission::Chosen(_)));
}

#[tokio::test]
async fn a_second_pick_wins_while_routing_checks_the_first() {
    const LAST: &str = "claude-latest";
    let turn = Turn::start(true, true).await;
    let router = std::sync::Arc::new(Router {
        block_first_pick: true,
        holds: [(NEW, "superseded-hold")].into(),
        ..Default::default()
    });
    let relay = crate::routing::Relay::new(router.clone());
    turn.runner().set_routing(relay.clone());
    let basis = turn.basis();
    turn.refresh(1, plan(NEW), Some(NEXT_STEP), Some(&basis))
        .await;
    tokio::time::timeout(std::time::Duration::from_secs(3), router.entered.notified())
        .await
        .unwrap();
    let asking = turn.stored().model_change.unwrap().offer.admission_id;
    turn.refresh(2, plan(LAST), Some(NEXT_STEP), Some(&basis))
        .await;
    assert_eq!(turn.offer().await.selection.model, LAST);
    router.resume.notify_one();
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        while turn
            .runner()
            .model_change_flights
            .asking
            .lock()
            .unwrap()
            .contains(&(turn.reference.clone(), asking.clone()))
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(!relay.has_model_admission(&turn.reference, &turn.run, &asking));
    let release = turn.runner().store.next_budget_release().unwrap().unwrap();
    assert_eq!(release.hold_id, "superseded-hold");
    assert!(release.ended_run_id.is_none());
    assert!(turn.model_events().is_empty());
    assert_eq!(turn.main_request(NEW).await, ModelRequest::Superseded);
    assert_eq!(turn.main_request(LAST).await, ModelRequest::Provisional);
}

#[tokio::test]
async fn an_account_paused_turn_reuses_its_run_and_continues_on_the_new_model() {
    let turn = Turn::start(true, true).await;
    let mut run = turn.stored();
    run.restart = Some(super::super::restart::Restart::for_plan(
        &run,
        Some(STEP.into()),
        turn.runner().now(),
        &json!({"provider_code": "account_limit_exhausted", "detail": {
            "reset_at_ms": turn.runner().now() + 60_000,
        }}),
    ));
    turn.runner()
        .store
        .write(&turn.reference, |tx| tx.put_run_state(&turn.run, &run))
        .unwrap();
    assert!(turn.stored().is_plan_paused());
    turn.refresh(1, plan(NEW), Some(NEXT_STEP), Some(&turn.basis()))
        .await;
    turn.offer().await;
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        while turn.stored().is_plan_paused() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(turn.stored().model.unwrap().model, NEW);
    assert_eq!(turn.stored().run_id, turn.run);
    assert_eq!(turn.main_request(NEW).await, ModelRequest::Provisional);
    assert!(turn.model_events().is_empty());
}

#[tokio::test]
async fn confirming_the_new_answer_finishes_only_the_old_admission() {
    let turn = Turn::start(true, true).await;
    let router = std::sync::Arc::new(Router::default());
    let relay = crate::routing::Relay::new(router.clone());
    turn.runner().set_routing(relay.clone());
    assert!(matches!(
        turn.runner()
            .admit_account(
                &turn.reference,
                "anthropic",
                OLD,
                None,
                Some("old-model-request"),
                true
            )
            .await,
        crate::routing::Admission::Chosen(_)
    ));
    let (_, old_id) = relay
        .recorded_choice(&turn.reference, &turn.run, "anthropic", OLD)
        .unwrap();
    turn.refresh(1, plan(NEW), Some(NEXT_STEP), Some(&turn.basis()))
        .await;
    let offered = turn.offer().await;
    assert_ne!(offered.admission_id, old_id);
    assert!(!relay.model_admission_started(&turn.reference, &turn.run, &offered.admission_id));
    assert_eq!(turn.main_request(NEW).await, ModelRequest::Provisional);
    let run = turn.stored();
    let admitted = turn
        .runner()
        .account_for_model_request(
            &turn.reference,
            &run,
            run.model_change.as_ref().unwrap(),
            &relay,
            None,
            tokio::time::Instant::now() + std::time::Duration::from_secs(2),
        )
        .await
        .unwrap();
    assert_eq!(
        admitted.admission_id.as_deref(),
        Some(offered.admission_id.as_str())
    );
    assert!(relay.model_admission_started(&turn.reference, &turn.run, &old_id));
    assert!(turn
        .runner()
        .confirm_run_model(&turn.reference, &turn.run, STEP)
        .await
        .unwrap());
    assert!(!relay.has_model_admission(&turn.reference, &turn.run, &old_id));
    assert!(relay.model_admission_started(&turn.reference, &turn.run, &offered.admission_id));
    assert!(!turn
        .runner()
        .confirm_run_model(&turn.reference, &turn.run, STEP)
        .await
        .unwrap());
    assert_eq!(turn.model_events().len(), 1);
    assert_eq!(
        router
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(method, _)| method == "route.account_for")
            .count(),
        2
    );
}

#[tokio::test]
async fn two_recovery_kicks_finish_a_settled_admission_only_once() {
    let turn = Turn::start(true, true).await;
    let router = std::sync::Arc::new(Router::default());
    let relay = crate::routing::Relay::new(router.clone());
    turn.runner().set_routing(relay.clone());
    assert!(matches!(
        ask_account(&turn, OLD, "old").await,
        crate::routing::Admission::Chosen(_)
    ));
    let (_, old_id) = relay
        .recorded_choice(&turn.reference, &turn.run, "anthropic", OLD)
        .unwrap();
    turn.refresh(1, plan(NEW), Some(NEXT_STEP), Some(&turn.basis()))
        .await;
    turn.offer().await;
    assert_eq!(turn.main_request(NEW).await, ModelRequest::Provisional);
    assert!(matches!(
        ask_account(&turn, NEW, "trial").await,
        crate::routing::Admission::Chosen(_)
    ));
    // Stop at the durable settlement, before the runner has queued its routing end.
    turn.runner()
        .store
        .write(&turn.reference, |tx| {
            let mut session = tx.session::<SessionRecord>()?.unwrap();
            let mut run = tx.run_state::<RunRecord>(&turn.run)?.unwrap();
            session.head_selection.model_change = None;
            session.head_selection.model_offer.restore = None;
            assert!(settle_model_request_in(tx, &session, &mut run, STEP)?);
            tx.put_run_state(&turn.run, &run)?;
            tx.put_session(&session, turn.runner().now())
        })
        .unwrap();
    assert!(turn.stored().model_change.unwrap().routing_cleanup);
    assert!(relay.has_model_admission(&turn.reference, &turn.run, &old_id));
    for _ in 0..2 {
        turn.runner()
            .offer_model_change(&turn.reference)
            .await
            .unwrap();
    }
    assert!(turn.stored().model_change.is_none());
    assert!(!relay.has_model_admission(&turn.reference, &turn.run, &old_id));
    relay
        .drain(tokio::time::Instant::now() + std::time::Duration::from_secs(2))
        .await;
    let calls = router.calls.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .filter(|(method, body)| method == "route.account_observe"
                && body["kind"] == "run_finished"
                && body["admission_id"] == old_id)
            .count(),
        1
    );
}

/// The name a sign-in plugin compares changes with the model and with the speed alone, and
/// comes back with the old model when the new one refuses. What an account granted, and a
/// request on the same model, leave it as it was.
#[tokio::test]
async fn the_account_choice_follows_the_model_and_speed_of_the_next_request() {
    let turn = Turn::start(true, true).await;
    let choice = || turn.runner().account_choice(&turn.reference).unwrap();
    let set = |change: &dyn Fn(&mut RunRecord)| {
        let mut run = turn.stored();
        change(&mut run);
        turn.runner()
            .store
            .write(&turn.reference, |tx| tx.put_run_state(&turn.run, &run))
            .unwrap();
    };
    let old = choice().expect("a running turn has a choice");
    assert!(old.len() <= 256);
    assert_eq!(turn.main_request(OLD).await, ModelRequest::Unchanged);
    assert_eq!(choice(), Some(old.clone()));

    set(&|run| run.applied_tier = Some(ServiceTier::Fast));
    assert_eq!(choice(), Some(old.clone()));
    set(&|run| run.requested_tier = ServiceTier::Fast);
    assert_ne!(choice(), Some(old.clone()));
    set(&|run| {
        run.requested_tier = ServiceTier::default();
        run.applied_tier = None;
    });
    assert_eq!(choice(), Some(old.clone()));

    turn.refresh(1, plan(NEW), Some(NEXT_STEP), Some(&turn.basis()))
        .await;
    turn.offer().await;
    // Offered isn't sent: the name changes with the request that takes the offer.
    assert_eq!(choice(), Some(old.clone()));
    assert_eq!(turn.main_request(NEW).await, ModelRequest::Provisional);
    assert_ne!(choice(), Some(old.clone()));
    let causes = json!([super::super::causes::RunnerCause::NoAccountYet
        .cause()
        .to_json_value()]);
    turn.runner()
        .reject_run_model(&turn.reference, &turn.run, STEP, causes)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(choice(), Some(old));

    let off = Turn::start(true, false).await;
    assert_eq!(off.runner().account_choice(&off.reference).unwrap(), None);
}

#[tokio::test]
async fn late_billing_rows_keep_the_tier_of_the_step_that_earned_them() {
    use crate::payer::report::{self, Read, Report};

    let turn = Turn::start(true, true).await;
    let mut run = turn.stored();
    run.applied_tier = Some(ServiceTier::Fast);
    turn.runner()
        .store
        .write(&turn.reference, |tx| tx.put_run_state(&turn.run, &run))
        .unwrap();
    turn.refresh(1, plan(NEW), Some(NEXT_STEP), Some(&turn.basis()))
        .await;
    turn.offer().await;
    assert_eq!(turn.main_request(NEW).await, ModelRequest::Provisional);
    assert!(turn
        .runner()
        .confirm_run_model(&turn.reference, &turn.run, STEP)
        .await
        .unwrap());

    const AFTER: &str = "new-model-billed-reply";
    let now = turn.runner().now();
    let new_reply = json!({"id": AFTER, "type": "assistant", "finish": "stop",
        "model": {"providerID": "anthropic", "id": NEW}, "tokens": {"input": 13, "output": 3},
        "time": {"created": now, "completed": now}, "content": [{"type": "text", "text": "done"}]});
    turn.fixture.host.push(new_reply);
    turn.fixture.observe(&turn.reference).await;

    let rows = turn
        .runner()
        .store
        .write(&turn.reference, |tx| {
            for (mid, model, input, output) in [(STEP, OLD, 7, 2), (AFTER, NEW, 13, 3)] {
                let mut wire = report::stand_in(mid, "primary", "completed");
                wire["model"] = json!(model);
                wire["usage"] = json!({"input": input, "output": output});
                let Read::Billing(report) = Report::read(&wire) else {
                    panic!("{wire}")
                };
                tx.take_billing(&report, now, None)?;
                tx.payer_on_step(
                    mid,
                    &json!({"tokens": {"input": input, "output": output}}),
                    Some(&turn.run),
                )?;
            }
            tx.payer_outbox(10)
        })
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].1.step_ref.as_deref(), Some(STEP));
    assert_eq!(rows[1].1.step_ref.as_deref(), Some(AFTER));
    assert_eq!(rows[0].1.model, OLD);
    assert_eq!(rows[1].1.model, NEW);
    let usage = |row: &report::Row| {
        row.usage_json
            .as_deref()
            .map_or(Value::Null, |usage| serde_json::from_str(usage).unwrap())
    };
    assert_eq!(usage(&rows[0].1)["service_tier_applied"], "fast");
    assert_eq!(usage(&rows[1].1)["service_tier_applied"], Value::Null);
    assert_eq!(
        turn.status().await["usage"]["service_tier_applied"],
        Value::Null
    );
}
