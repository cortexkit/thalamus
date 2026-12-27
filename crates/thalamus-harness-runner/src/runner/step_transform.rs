//! Step-transform providers (`step-transform-provider/v2`): the plan's
//! `step_transform_items`, checked against each provider's current declaration when
//! the plan is admitted, and their hooks: `pre_user` ([`pre_user`]), called on a prompt before
//! the record holding it is written, `pre_tool` ([`pre_tool`]), called on a tool call before it goes to
//! its provider, and `post_tool` ([`post_tool`]), called on a tool's result before it is cut
//! and written. A hook is called on the provider's route bound to the session under its
//! scope, so the request names only the subject and the item.
//!
//! A plan subscribing any other hook, or a `pre_tool` phase that asks a person, is refused by
//! name, so a provider never believes a hook runs that this runner doesn't call.
use super::Refusal;
use crate::compaction::client::{self, Client};
use crate::neutral::provider::Route;
use cortexkit_role_llm_runner::errors;
use cortexkit_role_step_transform_provider::{
    answer::HookAnswer,
    grant::UserGrant,
    subscription::{
        check_item_with_optional_preset, Declaration, DeclareRequest, Hook, Phase, Subscription,
    },
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::time::Duration;

pub mod in_force;
pub(crate) mod post_tool;
pub mod pre_tool;
pub(crate) mod pre_user;
pub(crate) mod stored_grants;

/// The most time one hook of a tool call may take, whatever its subscription allows.
const HOOK_CAP_MS: u64 = 30_000;
const DECLARE_OP: &str = "transform.declare";
/// How long admission waits for one provider's `transform.declare`.
const DECLARE_BUDGET: Duration = Duration::from_secs(5);

/// One plan item: a provider with its preset, params and frozen subscriptions.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StepItem {
    pub provider: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preset: Option<String>,
    #[serde(default)]
    pub params: Map<String, Value>,
    pub subscriptions: Vec<Subscription>,
}

/// Whether `subscription` asks `hook` about calls of `tool`.
fn covers(subscription: &Subscription, hook: &Hook, tool: &str) -> bool {
    subscription.hook == *hook
        && subscription
            .tools
            .as_ref()
            .is_none_or(|tools| tools.iter().any(|name| name == tool))
}

/// How long the hooks of a call of `tool` may take together, before and after it runs.
fn budget_ms(items: &[StepItem], tool: &str) -> u64 {
    items
        .iter()
        .flat_map(|item| &item.subscriptions)
        .filter(|subscription| {
            covers(subscription, &Hook::PreTool, tool)
                || covers(subscription, &Hook::PostTool, tool)
        })
        .map(|subscription| subscription.budget_ms.min(HOOK_CAP_MS))
        .sum()
}

/// Whether a hook of `items` can change the text of a prompt before its host gets it.
pub(super) fn rewrites_prompts(items: &[StepItem]) -> bool {
    let mut subscriptions = items.iter().flat_map(|item| &item.subscriptions);
    subscriptions.any(|subscription| subscription.hook == Hook::PreUser)
}

fn invalid_item(index: usize, member: &str) -> Refusal {
    Refusal::invalid(format!("plan.step_transform_items[{index}]{member}"))
}

/// Decode the plan's `step_transform_items`, refusing a malformed item or a hook this
/// runner doesn't call.
pub(crate) fn decode(plan: &Map<String, Value>) -> Result<Vec<StepItem>, Refusal> {
    let items = plan
        .get("step_transform_items")
        .and_then(Value::as_array)
        .ok_or_else(|| Refusal::invalid("plan.step_transform_items"))?;
    let mut out = Vec::new();
    for (index, item) in items.iter().enumerate() {
        let item: StepItem =
            serde_json::from_value(item.clone()).map_err(|_| invalid_item(index, ""))?;
        if item.provider.is_empty() {
            return Err(invalid_item(index, ".provider"));
        }
        for (at, subscription) in item.subscriptions.iter().enumerate() {
            let refused = match subscription.hook {
                Hook::PreUser => None,
                // Nobody here can put an `approve` question to a person.
                Hook::PreTool
                    if !matches!(subscription.phase, Some(Phase::Mutate | Phase::Validate)) =>
                {
                    Some("phase")
                }
                Hook::PreTool if !subscription.ops.is_empty() => Some("ops"),
                Hook::PreTool => None,
                Hook::PostTool => None,
                _ => Some("hook"),
            };
            if let Some(member) = refused {
                let member = format!(".subscriptions[{at}].{member}");
                return Err(invalid_item(index, &member));
            }
        }
        out.push(item);
    }
    Ok(out)
}

/// At admission, check each item's frozen subscriptions against its provider's current
/// declaration. `reduction_owner` is the plan's compaction provider, and `grants` are the
/// user's permissions in the plan. Only that provider and one with a grant for messages may
/// plan to `replace` the text of a message.
pub(crate) async fn admit(
    items: &[StepItem],
    client: impl Fn(&str) -> Option<Client>,
    composition: &Map<String, Value>,
    reduction_owner: Option<&str>,
    grants: &[UserGrant],
) -> Result<(), Refusal> {
    for (index, item) in items.iter().enumerate() {
        let client = client(&item.provider).ok_or_else(|| unavailable(&item.provider))?;
        let mut request =
            DeclareRequest::new(item.params.clone()).with_composition(composition.clone());
        if let Some(preset) = &item.preset {
            request = request.with_preset(preset.clone());
        }
        let answer = client
            .step_transform(DECLARE_OP, &request, DECLARE_BUDGET)
            .await;
        let declaration = declared(&item.provider, answer)?;
        check_item_with_optional_preset(
            index,
            &item.provider,
            item.preset.as_deref(),
            declaration.as_ref(),
            &item.subscriptions,
            reduction_owner,
            grants,
        )
        .map_err(|refusal| {
            let body = refusal.refusal_body();
            Refusal::new(
                body["code"].as_str().unwrap_or("invalid_params"),
                "a step-transform item does not fit its provider's declaration",
                body.get("detail").cloned(),
            )
        })?;
    }
    Ok(())
}

/// What `provider` answered `transform.declare`: its declaration, or `None` when it doesn't
/// know the item's preset.
fn declared(
    provider: &str,
    answer: Result<Value, client::Error>,
) -> Result<Option<Declaration>, Refusal> {
    match answer {
        Ok(answer) => serde_json::from_value(answer).map(Some).map_err(|error| {
            tracing::warn!(target: "runner", %provider, %error, "a step-transform provider's declaration can't be read");
            refused(provider, "invalid_answer", None, None)
        }),
        Err(client::Error::Refused {
            code,
            message,
            detail,
        }) => {
            let field = detail.as_ref().and_then(|detail| detail["field"].as_str());
            if code == errors::INVALID_PARAMS && field == Some("preset") {
                return Ok(None);
            }
            tracing::warn!(target: "runner", %provider, %code, refusal_message = %message,
                "a step-transform provider refused its declaration");
            let refusal = refused(provider, &code, Some(&message), field);
            Err(match detail.as_ref() {
                Some(detail) => refusal.with_origin_causes(detail, provider),
                None => refusal,
            })
        }
        Err(client::Error::Malformed) => Err(refused(provider, "invalid_answer", None, None)),
        Err(_) => Err(unavailable(provider)),
    }
}

/// The most bytes of each of a provider's own words that a refusal repeats.
const PROVIDER_TEXT_BYTES: usize = 512;

/// The provider answered, and not with a declaration. The plan item could not be fetched, so
/// the code is that of a missed fetch, with Model Runner's detail: `retryable` says whether
/// asking the same again may help, and the rest is what the provider said.
fn refused(provider: &str, code: &str, message: Option<&str>, field: Option<&str>) -> Refusal {
    let mut detail = json!({"provider": provider, "reason": "refused", "op": DECLARE_OP,
        "retryable": errors::is_retryable(code)});
    let said = [
        ("provider_code", Some(code)),
        ("message", message),
        ("field", field),
    ];
    for (name, text) in said {
        let Some(text) = text else { continue };
        let end = text.floor_char_boundary(PROVIDER_TEXT_BYTES);
        detail[name] = json!(text[..end]);
        if end < text.len() {
            detail[format!("{name}_truncated")] = json!(true);
        }
    }
    let code = detail["provider_code"].as_str().unwrap_or_default();
    let sentence = format!("provider {provider} refused the fetch: {code}");
    Refusal::new(errors::FETCH_UNAVAILABLE, &sentence, Some(detail))
}

/// A provider that can't be reached, or doesn't answer `transform.declare` in time: the step
/// item, a required plan item, could not be fetched. Refused `fetch_unavailable`, the code
/// for any plan item whose provider didn't answer at admission (a tool provider's catalog,
/// say), which a caller retries: a provider that is restarting answers a moment later.
fn unavailable(provider: &str) -> Refusal {
    Refusal::new(
        errors::FETCH_UNAVAILABLE,
        "a step-transform provider did not answer its declaration",
        Some(json!({"provider": provider, "reason": "timeout"})),
    )
}

/// One `transform.hook` call on `route`, and its answer when it decodes. The answer may
/// come bare or as the role reply `{"result": answer}`.
async fn hook(
    route: &dyn Route,
    call: &impl Serialize,
    budget: Duration,
    upgrade: &super::daemon_upgrade::Upgrade,
) -> Option<HookAnswer> {
    let body = cortexkit_role_compaction::wire::encode(
        cortexkit_role_step_transform_provider::ops::TRANSFORM_HOOK,
        call,
    );
    let reply = upgrade
        .replay(
            super::daemon_upgrade::Budget::Attempt(budget),
            true,
            |remaining| {
                let attempt = route.hook_attempt(body.clone(), remaining);
                async move {
                    tokio::time::timeout(remaining, attempt)
                        .await
                        .map_err(|error| {
                            subc_client_rs::CallError::OutcomeUnknown(Box::new(error))
                        })?
                }
            },
        )
        .await
        .ok()?;
    let answer: Value = serde_json::from_slice(&reply).ok()?;
    let answer = match answer {
        Value::Object(mut object) if object.len() == 1 && object.contains_key("result") => {
            object.remove("result").unwrap_or(Value::Null)
        }
        other => other,
    };
    serde_json::from_value(answer).ok()
}

impl super::Runner {
    /// Module-level routes to step-transform providers, for their declarations at
    /// admission. None when the client service or canonical project root is missing.
    fn step_clients(
        &self,
        project_root: &str,
        scope: Option<&crate::management::SessionScope>,
    ) -> impl Fn(&str) -> Option<Client> {
        let compaction = self.compaction();
        let root = super::canonical_root(std::path::Path::new(project_root)).ok();
        let scope = scope.cloned();
        move |provider| {
            let compaction = compaction.as_ref()?;
            root.as_ref()?;
            Some(compaction.modules.client(provider, scope.as_ref()))
        }
    }

    /// The routes of session `id` on `harness` to its step-transform providers, for hooks.
    /// None for a session without a scope: a hook route must be bound to the session under it.
    fn hook_routes(
        &self,
        harness: &str,
        id: &str,
        scope: Option<crate::management::SessionScope>,
    ) -> impl Fn(&str) -> Option<Box<dyn Route>> {
        let compaction = self.compaction();
        let (harness, id) = (harness.to_owned(), id.to_owned());
        move |provider| {
            Some(
                compaction
                    .as_ref()?
                    .routes
                    .hooks(provider, &harness, &id, scope.clone()?),
            )
        }
    }

    /// Admission's check of the plan's step-transform items against their providers.
    pub(super) async fn admit_step_items(
        &self,
        spec: &super::plan::PlanSpec,
        project_root: &str,
        scope: Option<&crate::management::SessionScope>,
    ) -> Result<(), Refusal> {
        if spec.step_items.is_empty() {
            return Ok(());
        }
        admit(
            &spec.step_items,
            self.step_clients(project_root, scope),
            &spec.composition,
            spec.compaction.as_ref().map(|item| item.provider.as_str()),
            &spec.user_grants,
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn item(on_unavailable: &str) -> StepItem {
        serde_json::from_value(json!({
            "provider": "magic-context",
            "preset": "head",
            "params": {},
            "subscriptions": [{"hook": "pre_user", "ops": ["prepend", "append"],
                "on_unavailable": on_unavailable, "budget_ms": 1500}],
        }))
        .unwrap()
    }

    /// A send that would freeze a plan while a step-transform provider is away is
    /// refused with a code its caller retries, as for any other plan item that missed
    /// admission.
    #[tokio::test]
    async fn a_provider_that_is_away_at_admission_refuses_retryably() {
        let refusal = admit(&[item("pass")], |_| None, &Map::new(), None, &[])
            .await
            .unwrap_err();
        assert!(errors::is_retryable(&refusal.code), "{refusal:?}");
        assert_eq!(refusal.code, errors::FETCH_UNAVAILABLE);
        assert_eq!(
            refusal.detail,
            Some(json!({"provider": "magic-context", "reason": "timeout"}))
        );
    }

    struct Answers(Result<Vec<u8>, client::Error>);
    #[async_trait::async_trait]
    impl client::Transport for Answers {
        async fn request(&self, _: Vec<u8>, _: Duration) -> Result<Vec<u8>, client::Error> {
            self.0.clone()
        }
    }

    async fn refusal_for(answer: Result<Vec<u8>, client::Error>) -> Refusal {
        let provider = |_: &str| Some(Client::new(Arc::new(Answers(answer.clone()))));
        admit(&[item("pass")], provider, &Map::new(), None, &[])
            .await
            .unwrap_err()
    }

    fn declined(
        code: &str,
        message: &str,
        detail: Option<Value>,
    ) -> Result<Vec<u8>, client::Error> {
        Err(client::Error::Refused {
            code: code.into(),
            message: message.into(),
            detail,
        })
    }

    /// The caller must neither send the same plan again nor look for a provider that hangs.
    #[tokio::test]
    async fn a_refused_declaration_is_told_in_the_providers_words() {
        let detail = Some(json!({"field": "params.needs", "prompt": "not repeated"}));
        let message = "the plan lacks the provider this one needs";
        let refusal = refusal_for(declined("needs_other_provider", message, detail)).await;
        assert_eq!(refusal.code, errors::FETCH_UNAVAILABLE);
        assert_eq!(
            refusal.message,
            "provider magic-context refused the fetch: needs_other_provider"
        );
        assert_eq!(
            refusal.detail,
            Some(json!({
                "provider": "magic-context",
                "reason": "refused",
                "provider_code": "needs_other_provider",
                "op": "transform.declare",
                "message": message,
                "field": "params.needs",
                "retryable": false,
            }))
        );

        let long = "ü".repeat(300);
        let detail = refusal_for(declined("busy", &long, None))
            .await
            .detail
            .unwrap();
        assert_eq!(detail["message"], "ü".repeat(256));
        assert_eq!(detail["message_truncated"], true);

        for answer in [&b"{\"subscriptions\":3}"[..], b"not json"] {
            let detail = refusal_for(Ok(answer.to_vec())).await.detail.unwrap();
            assert_eq!(detail["reason"], "refused");
            assert_eq!(detail["provider_code"], "invalid_answer");
            assert_eq!(detail["retryable"], false);
        }
    }

    #[tokio::test]
    async fn a_refusal_that_may_pass_says_so_and_only_a_lost_answer_is_a_timeout() {
        let detail = refusal_for(declined("transient", "starting", None)).await;
        assert_eq!(detail.detail.unwrap()["retryable"], true);
        let lost = refusal_for(Err(client::Error::Unavailable)).await;
        assert_eq!(lost.code, errors::FETCH_UNAVAILABLE);
        assert_eq!(lost.detail.unwrap()["reason"], "timeout");
    }

    #[tokio::test]
    async fn a_preset_the_provider_no_longer_knows_makes_the_plan_stale() {
        let detail = Some(json!({"field": "preset"}));
        let refusal = refusal_for(declined("invalid_params", "unknown preset", detail)).await;
        assert_eq!(refusal.code, errors::PLAN_STALE);
        assert_eq!(
            refusal.detail,
            Some(json!({"differences": [
                {"kind": "preset_missing", "provider": "magic-context", "preset": "head"}
            ]}))
        );
    }

    #[test]
    fn a_plan_subscribing_a_hook_this_runner_does_not_call_is_refused() {
        let plan = json!({"step_transform_items": [{"provider": "p", "params": {},
            "subscriptions": [{"hook": "post_assistant", "ops": ["append"],
                "on_unavailable": "pass", "budget_ms": 100}]}]});
        let refusal = decode(plan.as_object().unwrap()).unwrap_err();
        assert!(
            serde_json::to_string(&refusal.detail)
                .unwrap()
                .contains("subscriptions[0].hook"),
            "{refusal:?}"
        );
        let plan = json!({"step_transform_items": [item("pass")]});
        assert_eq!(decode(plan.as_object().unwrap()).unwrap(), [item("pass")]);
    }

    /// `pre_tool` is taken with the two phases that need no person, and `post_tool` with its
    /// operations. Everything else about the first is refused with the exact member that is
    /// wrong.
    #[test]
    fn a_plan_may_name_rewrites_and_guards_of_tool_calls_and_hooks_on_results() {
        let decoded = |subscription: Value| {
            let plan = json!({"step_transform_items": [{"provider": "p", "params": {},
                "subscriptions": [subscription]}]});
            decode(plan.as_object().unwrap())
                .map(|items| items[0].subscriptions[0].phase.clone())
                .map_err(|refusal| refusal.detail.unwrap()["field"].clone())
        };
        let hook = |phase: Value, ops: Value| {
            let mut hook = json!({"hook": "pre_tool", "ops": ops, "tools": ["write"],
                "on_unavailable": "refuse", "budget_ms": 100});
            if !phase.is_null() {
                hook["phase"] = phase;
            }
            hook
        };
        assert_eq!(
            decoded(hook(json!("mutate"), json!([]))),
            Ok(Some(Phase::Mutate))
        );
        assert_eq!(
            decoded(hook(json!("validate"), json!([]))),
            Ok(Some(Phase::Validate))
        );
        let field = |member: &str| {
            Err(json!(format!(
                "plan.step_transform_items[0].subscriptions[0].{member}"
            )))
        };
        for phase in [json!("approve"), json!("later"), Value::Null] {
            assert_eq!(
                decoded(hook(phase.clone(), json!([]))),
                field("phase"),
                "{phase}"
            );
        }
        assert_eq!(
            decoded(hook(json!("mutate"), json!(["append"]))),
            field("ops")
        );
        let result = json!({"hook": "post_tool", "ops": ["append", "replace"],
            "tools": ["read"], "on_unavailable": "refuse", "budget_ms": 100});
        assert_eq!(decoded(result), Ok(None));
        for other in ["post_assistant", "on_start"] {
            let subscription = json!({"hook": other, "ops": ["append"],
                "on_unavailable": "pass", "budget_ms": 100});
            assert_eq!(decoded(subscription), field("hook"), "{other}");
        }
    }
}
