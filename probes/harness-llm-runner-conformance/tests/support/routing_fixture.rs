//! Account availability and budget replies for the scripted model of a single session.
use super::model::{self, Shared};
use super::rig::mid_run_model;
use cortexkit_role_harness::HarnessError;
use cortexkit_role_llm_runner::head_selection::PlanModel;
use cortexkit_role_llm_runner_conformance::{
    MidRunModelStage as Stage, SpendCheckActivity, SpendLimitPoint, SpendingUnsettledAnswer,
    SpendingUnsettledPoint,
};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::{Duration, Instant},
};

pub(super) const READY_FILE: &str = "conformance-routing.json";
pub(super) const EXPIRED_SELECTED_TURN_DECISION: &str = "conformance-expired-selection";

#[derive(Default)]
pub(super) struct Routing {
    pub refusal_sessions: BTreeSet<String>,
    pub account_limits: BTreeMap<String, Option<u64>>,
    pub budgets: BTreeMap<String, Budget>,
    pub spending: BTreeMap<String, Spending>,
    pub final_refusals: BTreeMap<(String, String), bool>,
    model_stages: BTreeMap<String, Stage>,
    observed_events: BTreeSet<String>,
}

pub(super) struct Budget {
    pub session: String,
    pub point: SpendLimitPoint,
    pub limit: Value,
    pub initial_requests: usize,
}

#[derive(Default)]
pub(super) struct Spending {
    pub outage: Option<SpendLimitPoint>,
    pub unsettled: Option<(SpendingUnsettledPoint, SpendingUnsettledAnswer)>,
    pub checks: usize,
    pub cards: usize,
    pub choices: Vec<Option<String>>,
    model_targets: Vec<(Option<&'static str>, String)>,
}

impl Spending {
    pub(super) fn before_receipt(&self) -> bool {
        self.outage == Some(SpendLimitPoint::BeforeFirstStep)
            || matches!(
                self.unsettled,
                Some((SpendingUnsettledPoint::BeforeReceipt, _))
            )
    }
}

pub(super) fn spending_case(case: &str) -> bool {
    case.starts_with("spend_check_wait_") || case.starts_with("spending_unsettled_")
}

pub(super) fn case_needs_routing(case: &str) -> bool {
    case.starts_with("wait_for_account_")
        || case.starts_with("on_spend_limit_")
        || spending_case(case)
        || mid_run_model::case_enabled(case)
        || (super::rig::selected_turn::case_enabled(case)
            && std::env::var_os("KIT_SELECTED_TURN_WRITER").is_some())
}

pub(super) fn spending<'a>(state: &'a mut model::State, session: &str) -> &'a mut Spending {
    let model = model::model_id(state, session);
    state.routing.spending.entry(model).or_default()
}

pub(super) fn activity(
    state: &mut model::State,
    session: &str,
) -> Result<SpendCheckActivity, HarnessError> {
    let observed = spending(state, session);
    let mut activity = SpendCheckActivity::default();
    activity.spending_checks = observed.checks;
    activity.cards_requested = observed.cards;
    activity.model_targets = observed
        .model_targets
        .iter()
        .map(|(account, model)| {
            let account = account.ok_or_else(|| {
                HarnessError::new("model request did not carry the fixture account's credential")
            })?;
            Ok((account.to_owned(), model.clone()))
        })
        .collect::<Result<_, HarnessError>>()?;
    Ok(activity)
}

pub(super) fn account() -> (&'static str, &'static str, &'static str) {
    // The Claude Code gateway signs with the one account of its test upstream.
    if std::env::var(super::host::HOST_ENV).as_deref() == Ok("claude-code") {
        ("acct-stand-in", "oauth:anthropic:stand-in", "oauth")
    } else {
        ("kit-account", "kit-credential", "chatgpt")
    }
}

pub(super) fn observe_model(state: &mut model::State, model: &str, headers: &[tiny_http::Header]) {
    let Some(spending) = state.routing.spending.get_mut(model) else {
        return;
    };
    let key = match super::host::Host::selected() {
        super::host::Host::OpenCode2 => "unused",
        super::host::Host::Pi => "local-test-only",
        super::host::Host::ClaudeCode => "thalamus-stand-in-token",
    };
    let matches = headers.iter().any(|header| {
        (header.field.equiv("authorization")
            && header.value.as_str().strip_prefix("Bearer ") == Some(key))
            || (header.field.equiv("x-api-key") && header.value.as_str() == key)
    });
    spending
        .model_targets
        .push((matches.then(|| account().0), model.to_owned()));
}

fn unsettled_refusal(choice: Option<&str>) -> Value {
    let mut detail = json!({"retry_after_ms":1000});
    if let Some(choice) = choice {
        detail["choice"] = json!(choice);
    }
    json!({"code":"spending_unsettled","message":"the earlier spending is not settled","detail":detail})
}

pub(super) fn stage_mid_run_model(
    shared: &Shared,
    model: &PlanModel,
    stage: Stage,
) -> Result<bool, HarnessError> {
    let mut state = shared.0.lock().unwrap();
    if state.mid_run_models.selection(&model.model) != Some(model) {
        return Err(HarnessError::new(
            "no router fixture for the selected model",
        ));
    }
    let stages = &mut state.routing.model_stages;
    match stage {
        Stage::WaitForAccount | Stage::RefuseAdmission | Stage::HoldAdmission => {
            stages.insert(model.model.clone(), stage);
        }
        Stage::ReleaseAdmission if stages.get(&model.model) == Some(&Stage::HoldAdmission) => {
            stages.remove(&model.model);
            shared.1.notify_all();
        }
        _ => return Ok(false),
    }
    Ok(true)
}

fn fixture_error(error: HarnessError) -> Value {
    json!({"code":"fixture_failed","message":error.to_string()})
}

/// A naked refusal is an error frame; successful answers are wrapped by the provider.
pub(super) fn answer(shared: &Shared, body: &Value) -> Result<Value, Value> {
    let mut state = shared.0.lock().unwrap();
    let params = &body["params"];
    let model = params["model"].as_str().unwrap_or_default();
    match body["method"].as_str() {
        Some("route.pool_block") => match state.routing.account_limits.get(model) {
            // Check the fixture again on the next sweep, rather than waiting until its reset.
            Some(reset) => Ok(json!({"blocked":true,"retry_after_secs":1,"resets_at_ms":reset})),
            None => Ok(json!({"blocked":false})),
        },
        Some("route.account_for") => {
            if params["decision_id"] == EXPIRED_SELECTED_TURN_DECISION {
                return Err(
                    json!({"code":"unknown_decision","message":"the fixture's decision expired"}),
                );
            }
            let provider = params["provider"].as_str().unwrap_or_default();
            if let Some(observed) = state
                .routing
                .final_refusals
                .get_mut(&(provider.into(), model.into()))
            {
                *observed = true;
                // This model has no authorized account, not a temporarily exhausted pool.
                return Err(
                    json!({"code":"account_not_authorized","message":"no account for the selected scripted model"}),
                );
            }
            state
                .mid_run_models
                .account_question(params)
                .map_err(fixture_error)?;
            match state.routing.model_stages.get(model) {
                Some(Stage::WaitForAccount) => {
                    return Err(json!({"code":"account_pool_exhausted",
                    "message":"every scripted account is used up", "detail":{"retry_after_s":300}}))
                }
                Some(Stage::RefuseAdmission) => {
                    state.routing.model_stages.remove(model);
                    return Err(
                        json!({"code":"account_pool_exhausted","message":"the scripted model has no available account"}),
                    );
                }
                Some(Stage::HoldAdmission) => {
                    let deadline = Instant::now() + Duration::from_secs(60);
                    while state.routing.model_stages.get(model) == Some(&Stage::HoldAdmission) {
                        let remaining = deadline.saturating_duration_since(Instant::now());
                        if remaining.is_zero() {
                            return Err(
                                json!({"code":"fixture_failed","message":"held admission timed out"}),
                            );
                        }
                        state = shared.1.wait_timeout(state, remaining).unwrap().0;
                    }
                }
                _ => {}
            }
            // A send that doesn't wait starts its run, and the run meets the same limit.
            if let Some(reset) = state.routing.account_limits.get(model) {
                return Err(json!({"code":"account_pool_exhausted",
                    "message":"every scripted account is used up",
                    "detail":{"retry_after_s":1,"reset_at_ms":reset}}));
            }
            if let Some(spending) = state.routing.spending.get_mut(model) {
                use SpendingUnsettledAnswer::{RoutingRejectsChoice, RoutingWait, Silent, Wait};
                use SpendingUnsettledPoint::{BeforeReceipt, BetweenSteps};
                if spending.outage == Some(SpendLimitPoint::BeforeFirstStep) {
                    spending.checks += 1;
                    return Err(json!({"code":"spend_check_unavailable",
                        "message":"the scripted Spending Tracker did not answer"}));
                }
                match &spending.unsettled {
                    Some((BeforeReceipt, Wait | Silent)) => {
                        spending.checks += 1;
                        if matches!(spending.unsettled, Some((_, Silent))) {
                            return Ok(Value::Null);
                        }
                        return Err(unsettled_refusal(Some("conformance-preflight-account")));
                    }
                    Some((BetweenSteps, RoutingWait { .. } | RoutingRejectsChoice))
                        if !spending.model_targets.is_empty() =>
                    {
                        spending.checks += 1;
                        spending
                            .choices
                            .push(params["choice"].as_str().map(str::to_owned));
                        return Err(match &spending.unsettled {
                            Some((_, RoutingWait { choice })) => {
                                unsettled_refusal(choice.as_deref())
                            }
                            _ => {
                                json!({"code":"invalid_request", "message":"unknown member choice",
                                "detail":{"field":"choice"}})
                            }
                        });
                    }
                    _ => {}
                }
            }
            let budget = state.routing.budgets.get(model);
            if let Some(budget) =
                budget.filter(|budget| budget.point == SpendLimitPoint::BeforeFirstStep)
            {
                return Err(
                    json!({"code":"spend_limit_reached","message":"the scripted spending limit was reached",
                    "detail":{"limit":budget.limit}}),
                );
            }
            let (account, credential, method) = account();
            let mut answer = json!({
                "account":{"account_id":account,"credential_id":credential,"method":method,"provider":params["provider"]},
                "admission":{"state":"committed","id":params["admission_id"]},
            });
            if let Some(tier) = params.get("service_tier") {
                answer["service_tier_chosen"] = tier.clone();
            }
            if let Some(budget) = budget {
                // Without its owner, the hold would count as the Spending Tracker's.
                answer["budget_hold"] = json!({"hold_id":format!("kit-{model}"),
                    "expires_at_ms":budget.limit["resets_at_ms"],"owner":"conformance-routing"});
            } else if state.routing.spending.contains_key(model) {
                answer["budget_hold"] = json!({"hold_id":format!("kit-{model}"),
                    "expires_at_ms":u64::MAX,"owner":"conformance-routing"});
            }
            Ok(answer)
        }
        Some("budget.verdict") => {
            let model = params["hold_id"]
                .as_str()
                .and_then(|id| id.strip_prefix("kit-"));
            let budget = model.and_then(|model| state.routing.budgets.get(model));
            let limit = budget
                .filter(|budget| {
                    model::observations(&state, &budget.session).len() > budget.initial_requests
                })
                .map(|budget| budget.limit.clone());
            if let Some(spending) = model.and_then(|model| state.routing.spending.get_mut(model)) {
                use SpendingUnsettledAnswer::{Silent, Wait};
                use SpendingUnsettledPoint::{AfterReceipt, BetweenSteps};
                spending.checks += 1;
                let after_model = !spending.model_targets.is_empty();
                if (after_model && spending.outage == Some(SpendLimitPoint::AfterToolResults))
                    || matches!(spending.unsettled, Some((AfterReceipt, Silent)))
                    || (after_model && matches!(spending.unsettled, Some((BetweenSteps, Silent))))
                {
                    return Ok(Value::Null);
                }
                if matches!(spending.unsettled, Some((AfterReceipt, Wait)))
                    || (after_model && matches!(spending.unsettled, Some((BetweenSteps, Wait))))
                {
                    return Ok(json!({"decision":"wait","retry_after_ms":1000}));
                }
                if let Some(limit) = limit.as_ref().filter(|_| params["card"] != "never") {
                    spending.cards += usize::from(spending.cards == 0);
                    return Ok(
                        json!({"decision":"pending","card_id":"fixture-limit-card","limit":limit}),
                    );
                }
            }
            // The first step (which calls the tool) is allowed. Only a later main
            // step, after the loopback model saw that first request, hits the limit.
            if let Some(limit) = limit {
                Ok(json!({"decision":"refuse","limit":limit}))
            } else {
                Ok(json!({"decision":"allow"}))
            }
        }
        Some("route.account_observe") => {
            let id = params["event_id"].as_str().ok_or_else(
                || json!({"code":"invalid_params","message":"the observation needs an event_id"}),
            )?;
            state
                .mid_run_models
                .account_observation(params)
                .map_err(fixture_error)?;
            // The runner drains later outbox entries only after this acknowledgement.
            let duplicate = !state.routing.observed_events.insert(id.to_owned());
            Ok(json!({"observation":{"duplicate":duplicate}}))
        }
        Some("route.account_release") => {
            let id = params["admission_id"].as_str().unwrap_or_default();
            let released = state.mid_run_models.account_release(id);
            Ok(
                json!({"release":{"admission_id":id,"released":released,"lease_ended":false,"state":null}}),
            )
        }
        _ => Err(json!({"code":"invalid_params","message":"unknown routing fixture method"})),
    }
}

#[test]
fn mid_run_model_router_acknowledges_observations_and_retries() {
    let shared = Shared::default();
    let observation = json!({"method":"route.account_observe","params":{
        "event_id":"started", "kind":"admission_started", "admission_id":"one", "run_id":"run"
    }});
    assert_eq!(
        answer(&shared, &observation),
        Ok(json!({"observation":{"duplicate":false}}))
    );
    assert_eq!(
        answer(&shared, &observation),
        Ok(json!({"observation":{"duplicate":true}}))
    );
}

#[test]
fn spending_dependency_waits_only_at_the_scripted_boundary() {
    let shared = Shared::default();
    let model = {
        let mut state = shared.0.lock().unwrap();
        let session = "spending-observation";
        spending(&mut state, session).outage = Some(SpendLimitPoint::AfterToolResults);
        model::model_id(&mut state, session)
    };
    let ask = json!({"method":"budget.verdict","params":{"hold_id":format!("kit-{model}")}});
    assert_eq!(answer(&shared, &ask), Ok(json!({"decision":"allow"})));
    {
        let mut state = shared.0.lock().unwrap();
        observe_model(&mut state, &model, &[]);
    }
    assert_eq!(answer(&shared, &ask), Ok(Value::Null));
    {
        let mut state = shared.0.lock().unwrap();
        let fixture = spending(&mut state, "spending-observation");
        assert_eq!(fixture.checks, 2);
        assert_eq!(fixture.cards, 0);
        fixture.outage = None;
    }
    assert_eq!(answer(&shared, &ask), Ok(json!({"decision":"allow"})));
}
