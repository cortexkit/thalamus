//! Account availability and budget replies for the scripted model of a single session.
use super::model::{self, State};
use cortexkit_role_llm_runner_conformance::SpendLimitPoint;
use serde_json::{json, Value};
use std::collections::BTreeMap;

pub(super) const READY_FILE: &str = "conformance-routing.json";

#[derive(Default)]
pub(super) struct Routing {
    pub refusal_sessions: std::collections::BTreeSet<String>,
    pub account_limits: BTreeMap<String, Option<u64>>,
    pub budgets: BTreeMap<String, Budget>,
}

pub(super) struct Budget {
    pub session: String,
    pub point: SpendLimitPoint,
    pub limit: Value,
    pub initial_requests: usize,
}

pub(super) fn case_needs_routing(case: &str) -> bool {
    case.starts_with("wait_for_account_") || case.starts_with("on_spend_limit_")
}

/// A naked refusal is an error frame; successful answers are wrapped by the provider.
pub(super) fn answer(state: &State, body: &Value) -> Result<Value, Value> {
    let params = &body["params"];
    let model = params["model"].as_str().unwrap_or_default();
    match body["method"].as_str() {
        Some("route.pool_block") => match state.routing.account_limits.get(model) {
            // Check the fixture again on the next sweep, rather than waiting until its reset.
            Some(reset) => Ok(json!({"blocked":true,"retry_after_secs":1,"resets_at_ms":reset})),
            None => Ok(json!({"blocked":false})),
        },
        Some("route.account_for") => {
            // A send that doesn't wait starts its run, and the run meets the same limit.
            if let Some(reset) = state.routing.account_limits.get(model) {
                return Err(json!({"code":"account_pool_exhausted",
                    "message":"every scripted account is used up",
                    "detail":{"retry_after_s":1,"reset_at_ms":reset}}));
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
            // Claude Code's gateway signs with the one account of the module's test build
            // (`claude_code::gateway::stand_in`) and can't use another.
            let (account, credential, method) =
                if std::env::var(super::host::HOST_ENV).as_deref() == Ok("claude-code") {
                    ("acct-stand-in", "oauth:anthropic:stand-in", "oauth")
                } else {
                    ("kit-account", "kit-credential", "chatgpt")
                };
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
            }
            Ok(answer)
        }
        Some("budget.verdict") => {
            let budget = params["hold_id"]
                .as_str()
                .and_then(|id| id.strip_prefix("kit-"))
                .and_then(|model| state.routing.budgets.get(model));
            // The first step (which calls the tool) is allowed. Only a later main
            // step, after the loopback model saw that first request, hits the limit.
            if let Some(budget) = budget.filter(|budget| {
                model::observations(state, &budget.session).len() > budget.initial_requests
            }) {
                Ok(json!({"decision":"refuse","limit":budget.limit}))
            } else {
                Ok(json!({"decision":"allow"}))
            }
        }
        _ => Err(json!({"code":"invalid_params","message":"unknown routing fixture method"})),
    }
}
