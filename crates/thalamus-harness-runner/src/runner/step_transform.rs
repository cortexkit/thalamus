//! Step-transform providers (`step-transform-provider/v2`): the plan's
//! `step_transform_items`, checked against each provider's current declaration when
//! the plan is admitted, and their hooks: `pre_user`, called on a prompt before the record
//! holding it is written, `pre_tool` ([`pre_tool`]), called on a tool call before it goes to
//! its provider, and `post_tool` ([`post_tool`]), called on a tool's result before it is cut
//! and written. A hook is called on the provider's route bound to the session under its
//! scope, so the request names only the subject and the item.
//!
//! A plan subscribing any other hook, or a `pre_tool` phase that asks a person, is refused by
//! name, so a provider never believes a hook runs that this runner doesn't call.
use super::Refusal;
use crate::compaction::client::Client;
use crate::neutral::provider::Route;
use cortexkit_role_llm_runner::errors;
use cortexkit_role_step_transform_provider::{
    answer::{apply_ops, check_answer, HookAnswer},
    hook::{HookCall, Subject},
    subscription::{
        check_item_with_optional_preset, Declaration, DeclareRequest, Hook, OnUnavailable, Phase,
        Subscription,
    },
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::time::Duration;

pub(crate) mod post_tool;
pub mod pre_tool;

/// Cap on each hook request attempt, excluding time waiting for daemon reconnection.
const ENGINE_HOOK_CAP_MS: u64 = 5_000;
/// The most time one hook of a tool call may take, whatever its subscription allows.
const HOOK_CAP_MS: u64 = 30_000;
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
/// declaration. `reduction_owner` is the plan's compaction provider, the one module
/// allowed to `replace`.
pub(crate) async fn admit(
    items: &[StepItem],
    client: impl Fn(&str) -> Option<Client>,
    composition: &Map<String, Value>,
    reduction_owner: Option<&str>,
) -> Result<(), Refusal> {
    for (index, item) in items.iter().enumerate() {
        let client = client(&item.provider).ok_or_else(|| unavailable(&item.provider))?;
        let mut request =
            DeclareRequest::new(item.params.clone()).with_composition(composition.clone());
        if let Some(preset) = &item.preset {
            request = request.with_preset(preset.clone());
        }
        let answer = client
            .step_transform("transform.declare", &request, DECLARE_BUDGET)
            .await
            .map_err(|_| unavailable(&item.provider))?;
        let declaration: Declaration =
            serde_json::from_value(answer).map_err(|_| unavailable(&item.provider))?;
        check_item_with_optional_preset(
            index,
            &item.provider,
            item.preset.as_deref(),
            Some(&declaration),
            &item.subscriptions,
            reduction_owner,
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

/// A provider that can't be reached, doesn't answer `transform.declare` in time, or
/// answers something that isn't a declaration: the step item, a required plan item, could
/// not be fetched. Refused `fetch_unavailable`, the code for any plan item whose provider
/// didn't answer at admission (a tool provider's catalog, say), which a caller retries: a
/// provider that is restarting answers a moment later.
fn unavailable(provider: &str) -> Refusal {
    Refusal::new(
        errors::FETCH_UNAVAILABLE,
        "a step-transform provider did not answer its declaration",
        Some(json!({"provider": provider, "reason": "timeout"})),
    )
}

/// What a prompt's `pre_user` hooks need about its session.
pub(crate) struct PreUser<'a> {
    /// The runner's name for the session, for the log.
    pub session: &'a str,
    /// `queue`, `steer` or `interrupt` for a sent prompt; absent for a person's own turn.
    pub delivery: Option<&'a str>,
    /// Runner-clock time sampled before any of the prompt's hooks run, not the host's
    /// message timestamp.
    pub at_ms: u64,
}

/// Run every `pre_user` subscription in plan order over `blocks`, each seeing the
/// previous one's output, and return the new blocks. A hook that is unavailable, too
/// slow, or answers outside its subscription passes the blocks on unchanged under
/// `on_unavailable: pass`; under `refuse` the prompt is refused `pre_user_unavailable`.
pub(crate) async fn pre_user(
    items: &[StepItem],
    route: impl Fn(&str) -> Option<Box<dyn Route>>,
    upgrade: &super::daemon_upgrade::Upgrade,
    context: PreUser<'_>,
    mut blocks: Vec<String>,
) -> Result<Vec<String>, Refusal> {
    for item in items {
        for subscription in item
            .subscriptions
            .iter()
            .filter(|s| s.hook == Hook::PreUser)
        {
            let subject = Subject::PreUser {
                blocks: blocks.clone(),
                mark: None,
                delivery: context.delivery.map(str::to_owned),
                at_ms: Some(context.at_ms),
            };
            let mut call = HookCall::new(subject.clone());
            call.preset = item.preset.clone();
            call.params = item.params.clone();
            let budget = Duration::from_millis(subscription.budget_ms.min(ENGINE_HOOK_CAP_MS));
            let started = std::time::Instant::now();
            let answer = match route(&item.provider) {
                Some(route) => hook(&*route, &call, budget, upgrade).await,
                None => None,
            };
            // Log each subscription's reply or unavailability, including a missing route.
            let answered = match &answer {
                Some(HookAnswer::Ops { ops }) => format!("ops:{}", ops.len()),
                Some(_) => "pass".to_owned(),
                None => "unavailable".to_owned(),
            };
            tracing::info!(target: "runner", provider = %item.provider, session = context.session,
                answered, elapsed_ms = started.elapsed().as_millis() as u64, "pre_user hook called");
            let applied = answer.and_then(|answer| {
                check_answer(&subject, &subscription.ops, None, &answer).ok()?;
                match answer {
                    HookAnswer::Ops { ops } => apply_ops(&blocks, &ops).ok(),
                    _ => Some(blocks.clone()),
                }
            });
            match applied {
                Some(next) => blocks = next,
                None if subscription.on_unavailable == OnUnavailable::Refuse => {
                    return Err(Refusal::new(
                        "pre_user_unavailable",
                        "a pre_user hook was unavailable",
                        Some(json!({"provider": item.provider})),
                    ));
                }
                None => {
                    tracing::info!(target: "runner", provider = %item.provider, session = context.session,
                        "a pre_user hook was unavailable; the prompt passes unchanged");
                }
            }
        }
    }
    Ok(blocks)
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
        )
        .await
    }

    /// `prompt` after the session's `pre_user` hooks, as one text block.
    pub(super) async fn pre_user_prompt(
        &self,
        session: &super::SessionRecord,
        prompt: String,
        delivery: Option<&str>,
    ) -> Result<String, Refusal> {
        if session.step_items.is_empty() {
            return Ok(prompt);
        }
        let blocks = pre_user(
            &session.step_items,
            self.hook_routes(
                &session.harness,
                &session.session,
                session.launch.scope.clone(),
            ),
            &self.daemon_upgrade,
            PreUser {
                session: &session.session,
                delivery,
                at_ms: self.now(),
            },
            vec![prompt],
        )
        .await?;
        self.check_upgrade_for_hook()?;
        Ok(blocks.into_iter().next().unwrap_or_default())
    }

    /// The text blocks of a message a person typed into the session's own host, after
    /// the session's `pre_user` hooks. A host plugin can ask before storing the message.
    /// This method returns blocks to that caller; it does not store or deduplicate them.
    pub(crate) async fn pre_user_typed(
        &self,
        session_ref: &str,
        blocks: Vec<String>,
    ) -> Result<Vec<String>, Refusal> {
        let Some(session) = self.session(session_ref)? else {
            return Ok(blocks);
        };
        if session.step_items.is_empty() {
            return Ok(blocks);
        }
        let transformed = pre_user(
            &session.step_items,
            self.hook_routes(
                &session.harness,
                &session.session,
                session.launch.scope.clone(),
            ),
            &self.daemon_upgrade,
            PreUser {
                session: &session.session,
                delivery: None,
                at_ms: self.now(),
            },
            blocks,
        )
        .await?;
        self.check_upgrade_for_hook()?;
        Ok(transformed)
    }

    fn check_upgrade_for_hook(&self) -> Result<(), Refusal> {
        if self.daemon_upgrade.stopping() {
            return Err(Refusal::new(
                "pre_user_unavailable",
                "the runner is stopping after a daemon upgrade",
                None,
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::neutral::provider::CallError;
    use std::sync::{Arc, Mutex};

    /// A provider's session route answering every `transform.hook` with `answer`,
    /// recording each request.
    struct Provider {
        answer: Option<Value>,
        seen: Mutex<Vec<Value>>,
    }
    #[async_trait::async_trait]
    impl Route for Arc<Provider> {
        async fn call(&self, body: Vec<u8>, _: Duration) -> Result<Vec<u8>, CallError> {
            self.seen
                .lock()
                .unwrap()
                .push(serde_json::from_slice(&body).unwrap());
            match &self.answer {
                Some(answer) => Ok(serde_json::to_vec(&json!({"result": answer})).unwrap()),
                None => Err(CallError::Failed("provider down".into())),
            }
        }
    }

    fn route(provider: &Arc<Provider>) -> impl Fn(&str) -> Option<Box<dyn Route>> + '_ {
        move |_| Some(Box::new(provider.clone()) as Box<dyn Route>)
    }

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

    fn context() -> PreUser<'static> {
        PreUser {
            session: "ses_1",
            delivery: Some("queue"),
            at_ms: 1_700_000_000_000,
        }
    }

    #[tokio::test]
    async fn a_prepend_and_an_append_reach_the_prompt() {
        let provider = Arc::new(Provider {
            answer: Some(json!({"answer": "ops", "ops": [
                {"op": "prepend", "block": 0, "text": "<!-- +15m --> "},
                {"op": "append", "block": 0, "text": "\n\nmemory hit"},
            ]})),
            seen: Mutex::default(),
        });
        let blocks = pre_user(
            &[item("pass")],
            route(&provider),
            &Default::default(),
            context(),
            vec!["hello".into()],
        )
        .await
        .unwrap();
        assert_eq!(blocks, ["<!-- +15m --> hello\n\nmemory hit"]);
        let seen = provider.seen.lock().unwrap();
        assert_eq!(seen[0]["method"], "transform.hook");
        assert_eq!(seen[0]["params"]["hook"], "pre_user");
        assert_eq!(seen[0]["params"]["blocks"], json!(["hello"]));
        // The route names the session; the request carries the item and the time.
        assert!(seen[0]["params"].get("session").is_none());
        assert_eq!(seen[0]["params"]["preset"], "head");
        assert_eq!(seen[0]["params"]["delivery"], "queue");
        assert_eq!(seen[0]["params"]["at_ms"], 1_700_000_000_000u64);
    }

    /// A send that would freeze a plan while a step-transform provider is away is
    /// refused with a code its caller retries, as for any other plan item that missed
    /// admission.
    #[tokio::test]
    async fn a_provider_that_is_away_at_admission_refuses_retryably() {
        let refusal = admit(&[item("pass")], |_| None, &Map::new(), None)
            .await
            .unwrap_err();
        assert!(errors::is_retryable(&refusal.code), "{refusal:?}");
        assert_eq!(refusal.code, errors::FETCH_UNAVAILABLE);
        assert_eq!(
            refusal.detail,
            Some(json!({"provider": "magic-context", "reason": "timeout"}))
        );
    }

    #[tokio::test]
    async fn an_unavailable_hook_passes_or_refuses_as_planned() {
        let provider = Arc::new(Provider {
            answer: None,
            seen: Mutex::default(),
        });
        let passed = pre_user(
            &[item("pass")],
            route(&provider),
            &Default::default(),
            context(),
            vec!["hello".into()],
        )
        .await
        .unwrap();
        assert_eq!(passed, ["hello"]);
        let refused = pre_user(
            &[item("refuse")],
            route(&provider),
            &Default::default(),
            context(),
            vec!["hello".into()],
        )
        .await
        .unwrap_err();
        assert_eq!(refused.code, "pre_user_unavailable");
    }

    #[tokio::test]
    async fn an_answer_outside_the_subscription_passes_the_prompt_unchanged() {
        // `replace` was never subscribed.
        let provider = Arc::new(Provider {
            answer: Some(
                json!({"answer": "ops", "ops": [{"op": "replace", "block": 0, "value": "x"}]}),
            ),
            seen: Mutex::default(),
        });
        let blocks = pre_user(
            &[item("pass")],
            route(&provider),
            &Default::default(),
            context(),
            vec!["hello".into()],
        )
        .await
        .unwrap();
        assert_eq!(blocks, ["hello"]);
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
