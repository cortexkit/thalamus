//! Frozen per-tool routing and federation refusal handling for plan calls.
use super::*;
use cortexkit_role_llm_runner::tool_routes::{ToolRoute, ToolRoutes};

const FROZEN: &str = "host_tool_routes";

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct OfferedRoute {
    pub routes: ToolRoutes,
    pub late_results: bool,
}

pub(crate) type OfferedRoutes = std::collections::BTreeMap<String, OfferedRoute>;

pub fn freeze(frozen: &mut serde_json::Map<String, Value>, routes: &OfferedRoutes) {
    if routes.is_empty() {
        frozen.remove(FROZEN);
    } else {
        frozen.insert(FROZEN.into(), json!(routes));
    }
}

pub fn frozen(frozen: &serde_json::Map<String, Value>) -> Result<OfferedRoutes, serde_json::Error> {
    frozen
        .get(FROZEN)
        .map(|value| serde_json::from_value(value.clone()))
        .transpose()
        .map(Option::unwrap_or_default)
}

/// Whether the module `provider` runs on another computer, reached over the federation link.
pub(crate) fn on_another_computer(provider: &str) -> bool {
    provider.starts_with("fed:")
}

pub(crate) struct Dispatch {
    pub facts: DispatchFacts,
    pub args: Value,
    pub choice: Option<RecordedRoute>,
}

/// The selection is kept even after the arguments are cleared. A selection of the item's own
/// provider still strips the argument, but it is not a routed call on the wire.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordedRoute {
    pub selected: ToolRoute,
    pub remote: bool,
}

impl RecordedRoute {
    pub(crate) fn remote(&self) -> Option<&ToolRoute> {
        self.remote.then_some(&self.selected)
    }
}

impl Lane {
    pub(crate) fn resolve_dispatch(&self, name: &str, args: &Value) -> Result<Dispatch, Outcome> {
        let mut facts = self.dispatch_facts(name, args).ok_or_else(not_selected)?;
        let Some(offered) = self.routes.get(name) else {
            return Ok(Dispatch {
                facts,
                args: args.clone(),
                choice: None,
            });
        };
        let (provider, stripped, route) =
            offered
                .routes
                .dispatch(&facts.module_id, args)
                .map_err(|_| Outcome::ProviderError {
                    code: "unknown_tool_route".into(),
                    message: offered
                        .routes
                        .unknown_value_text(&args[&offered.routes.argument]),
                    detail: Value::Null,
                })?;
        facts.deadline_ms = self
            .dispatch_facts(name, &stripped)
            .expect("tool is offered")
            .deadline_ms;
        facts.module_id = provider;
        let choice = args[&offered.routes.argument].as_str().map(|value| {
            let remote = route.is_some();
            let selected = route.unwrap_or_else(|| ToolRoute::new(&offered.routes.argument, value));
            RecordedRoute { selected, remote }
        });
        Ok(Dispatch {
            facts,
            args: stripped,
            choice,
        })
    }

    /// Reconstruct the transport from the committed tool definition, but never look up
    /// the selected computer in the current plan. A plan change can reuse its name.
    pub(crate) fn frozen_destination(
        &self,
        name: &str,
        args: &Value,
        provider: &str,
        pin: &str,
        route: Option<&ToolRoute>,
    ) -> Option<DispatchFacts> {
        let mut facts = self.dispatch_facts(name, args)?;
        if facts.schema_pin != pin || (route.is_none() && facts.module_id != provider) {
            return None;
        }
        facts.module_id = provider.to_owned();
        Some(facts)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn execute_routed(
        &self,
        runner: NoticeTarget,
        session: SessionHandle,
        name: &str,
        identity: CallIdentity<'_>,
        args: Value,
        destination: (&str, &ToolRoute),
        pure: bool,
    ) -> Intake {
        let (provider, route) = destination;
        let Some(default) = self
            .entries
            .iter()
            .find(|entry| entry.tools.iter().any(|tool| tool.name == name))
        else {
            return not_selected().into();
        };
        let key = (provider.to_owned(), name.to_owned());
        let entry = {
            let mut routed = self.routed.lock().unwrap();
            routed
                .entry(key)
                .or_insert_with(|| {
                    let tool = default
                        .tools
                        .iter()
                        .find(|tool| tool.name == name)
                        .expect("tool is offered");
                    let late_results = self
                        .routes
                        .get(name)
                        .map_or(default.late_results, |route| route.late_results);
                    Arc::new(OwnerLane {
                        away: default.away.clone(),
                        held: Default::default(),
                        tools: vec![tool.clone()],
                        module_id: provider.to_owned(),
                        preset: default.preset.clone(),
                        catalog_request: default.catalog_request.clone(),
                        provider: default.provider.clone(),
                        ledger: default.ledger.clone(),
                        route: Mutex::new(None),
                        calls: default.calls.clone(),
                        closed: default.closed.clone(),
                        scope: default.scope.clone(),
                        bind: default.bind.clone(),
                        carrier: default.carrier.clone(),
                        late_results,
                        // A routed call's frozen route records no custody declaration,
                        // so it keeps the ordinary route close behaviour.
                        reply_custody: false,
                    })
                })
                .clone()
        };
        if let Err(outcome) = entry.check_target().await {
            return outcome.into();
        }
        match entry
            .execute(runner, session, name, identity, args, Some((route, pure)))
            .await
        {
            Intake {
                outcome: Outcome::ProviderUnavailable { .. },
                ..
            } => unavailable_target(provider).into(),
            intake => intake,
        }
    }
}

impl OwnerLane {
    async fn check_target(&self) -> Result<(), Outcome> {
        let catalog: CatalogAnswer = tokio::time::timeout(
            Duration::from_millis(DISCOVERY_MS),
            fetch_catalog_inner(
                &self.provider,
                &self.module_id,
                self.bind.for_provider(&self.module_id),
                &self.scope,
                self.catalog_request.clone(),
                true,
            ),
        )
        .await
        .ok()
        .and_then(Result::ok)
        .ok_or_else(|| unavailable_target(&self.module_id))?;
        let tool = &self.tools[0];
        let late = catalog
            .declares(cortexkit_role_tool_provider::catalog::session_capabilities::LATE_RESULTS);
        let can_yield = call_yield::can_hand_back(tool, self.late_results);
        let target_can_yield = !can_yield
            || self
                .provider
                .modules_providing(cortexkit_role_tool_provider::CALL_YIELD_V1)
                .await
                .is_ok_and(|providers| providers.contains(&self.module_id));
        if target_can_yield
            && catalog.tools.iter().any(|target| {
                target.name == tool.name
                    && target.result_format == tool.result_format
                    && (!self.late_results || late)
                    && (!can_yield || call_yield::can_hand_back(target, late))
            })
        {
            Ok(())
        } else {
            Err(Outcome::ProviderError {
                code: "incompatible_tool_route".into(),
                message:
                    "The selected computer cannot serve this tool with its frozen reply transport."
                        .into(),
                detail: Value::Null,
            })
        }
    }
}

fn unavailable_target(provider: &str) -> Outcome {
    Outcome::ProviderError {
        code: "tool_route_unavailable".into(),
        message: format!("The selected tool provider is unavailable: {provider}"),
        detail: Value::Null,
    }
}

pub(crate) fn not_selected() -> Outcome {
    Outcome::ProviderError {
        code: "tool_not_selected".into(),
        message: "tool not selected at open".into(),
        detail: Value::Null,
    }
}

// Only these federation errors prove the remote module did not receive the call.
// Callosum fed-wire §8.8.1, “Error outcomes for local callers of a re-export”.
pub(crate) fn never_sent(code: &str) -> bool {
    matches!(
        code,
        "fed_bad_call"
            | "fed_bad_route"
            | "fed_busy"
            | "fed_claim_unsupported"
            | "fed_deferred_quota_full"
            | "fed_duplicate_effect"
            | "fed_effects_unsupported"
            | "fed_ledger_full"
            | "fed_limits_unsupported"
            | "fed_mutability_stale"
            | "fed_not_authorized"
            | "fed_not_deferrable"
            | "fed_not_ready"
            | "fed_not_sent"
            | "fed_payload_not_accepted"
            | "fed_payload_too_large"
            | "fed_peer_away"
            | "fed_subscription_limit"
            | "fed_subscription_unsupported"
            | "fed_tombstoned"
            | "fed_unknown_module"
    )
}

pub(super) fn federation_outcome(outcome: Outcome, pure: bool) -> Outcome {
    match outcome {
        Outcome::ProviderError {
            code,
            message,
            detail,
        } if !pure && code.starts_with("fed_") && !never_sent(&code) => {
            Outcome::unknown(code, json!({"message": message, "detail": detail}))
        }
        Outcome::OutcomeUnknown { code, detail, .. } if pure => Outcome::ProviderError {
            code,
            message: "No result was received from the computer. This read can be retried.".into(),
            detail,
        },
        Outcome::ProviderUnavailable { provider, .. } if pure => unavailable_target(&provider),
        Outcome::ProviderUnavailable { provider, .. } => {
            Outcome::unknown("provider_unavailable", json!({"provider":provider}))
        }
        other => other,
    }
}

/// Attach the location to a result a host is about to get, including when replayed from
/// its call record. The result becomes the model's part of the reply first, so no other
/// member of the reply is ever written into its text.
pub(crate) fn annotate(outcome: &mut Value, route: Option<&ToolRoute>) {
    let Some(route) = route else { return };
    if outcome["outcome"] != "completed" {
        return;
    }
    let part = json!({"type":"text", "text":ToolRoutes::ran_on_text(&route.value)});
    tool_result::project_outcome(outcome);
    let body = &mut outcome["result"];
    if let Some(text) = body["output"].as_str() {
        let content = json!([{"type":"text","text":text},part]);
        body.as_object_mut()
            .expect("output is a member")
            .remove("output");
        body["content"] = content;
    } else if let Some(content) = body.get_mut("content").and_then(Value::as_array_mut) {
        content.push(part);
    } else {
        let text = body
            .as_str()
            .map_or_else(|| body.to_string(), str::to_owned);
        *body = json!({"content":[{"type":"text","text":text},part]});
    }
}

#[cfg(any(test, feature = "test-seams"))]
#[test]
fn tool_routes_callosum_local_caller_outcomes() {
    let Some(path) = std::env::var_os("THALAMUS_CALLOSUM_CALLER_OUTCOMES") else {
        // Normal builds do not require the Callosum checkout or its wire samples.
        return;
    };
    let vectors: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let cases = vectors["cases"].as_array().unwrap();
    assert_eq!(
        cases
            .iter()
            .filter(|case| case["class"] == "never sent")
            .count(),
        21
    );
    for case in cases {
        let code = case["error"]["code"].as_str().unwrap();
        assert_eq!(never_sent(code), case["class"] == "never sent", "{code}");
    }
}
