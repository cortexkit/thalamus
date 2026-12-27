//! The `pre_tool` hooks of one tool call: the providers a plan names look at the call before
//! it goes to its own provider, and rewrite its arguments (`mutate`) or refuse it
//! (`validate`).
//!
//! The hosts start a call when it arrives, not when its step is complete, so each call goes
//! through its own hooks. Every `mutate` runs first, in plan order, each on what the one
//! before left. The arguments they leave are checked against the tool's schema, and then
//! every `validate` sees them. The caller holds no session lock and no store transaction here:
//! a provider may take its whole budget.
use super::in_force::{HookSet, RunHooks};
use super::{budget_ms, covers, hook, StepItem, HOOK_CAP_MS};
use crate::neutral::provider::Route;
use crate::runner::daemon_upgrade::Upgrade;
use crate::runner::store::pre_tool::{Change, INVALID_ARGUMENTS};
use crate::runner::Runner;
use cortexkit_role_llm_runner::errors::tool_result_reasons::{
    PRE_TOOL_DENIED, PRE_TOOL_UNAVAILABLE,
};
use cortexkit_role_step_transform_provider::{
    answer::{check_answer, HookAnswer},
    hook::{HookCall, Subject},
    subscription::{Hook, OnUnavailable, Phase},
};
use serde_json::Value;
use std::time::Duration;

/// The reason of a call refused because one of its hooks couldn't be asked.
pub(crate) const UNAVAILABLE: &str = PRE_TOOL_UNAVAILABLE;
/// The most bytes of schema errors a refusal quotes. A model needs the first few to see what
/// was wrong, and one error can repeat a whole argument.
const SCHEMA_ERRORS_SHOWN: usize = 2_000;

/// The member of a surface that says how much longer each of its tools may take to answer,
/// because of the hooks before and after it. It is a member beside the tools: everything that compares tools or
/// takes their digest reads the tools as the plan offers them. [`serve_waits`] takes it out.
/// It is named for the first of the two hooks, because stored launches carry the name.
pub(in crate::runner) const WAITS: &str = "pre_tool_wait_ms";

/// Note on `surface` how long the hooks of `items` may take for each of its tools. A plan
/// without such hooks leaves it as it is.
pub(in crate::runner) fn note_waits(items: &[StepItem], surface: &mut Value) {
    let subscriptions = items.iter().flat_map(|item| &item.subscriptions);
    if !subscriptions
        .into_iter()
        .any(|s| matches!(s.hook, Hook::PreTool | Hook::PostTool))
    {
        return;
    }
    note_tool_waits(|tool| budget_ms(items, tool), surface);
}

/// Note on `surface` how long the hooks of each of its tools may take, by `budget` in
/// milliseconds.
pub(super) fn note_tool_waits(budget: impl Fn(&str) -> u64, surface: &mut Value) {
    let tools = surface["tools"].as_array().into_iter().flatten();
    let waits: serde_json::Map<String, Value> = tools
        .filter_map(|tool| tool["name"].as_str())
        .map(|name| (name.to_owned(), budget(name)))
        .filter(|(_, wait)| *wait > 0)
        .map(|(name, wait)| (name, wait.into()))
        .collect();
    if !waits.is_empty() {
        surface[WAITS] = Value::Object(waits);
    }
}

/// Make the tools of `surface` ready to hand to a host that counts a call's time itself, from
/// its first request: such a host ends a call at the tool's own reply limit, so the limit it
/// is told includes the time that the call's hooks may take. Nothing else about a tool changes.
/// The last step before the answer goes out, after everything that takes the tools' digest.
pub fn serve_waits(surface: &mut Value) {
    let Some(waits) = surface.as_object_mut().and_then(|s| s.remove(WAITS)) else {
        return;
    };
    let tools = surface["tools"].as_array_mut();
    for tool in tools.into_iter().flatten() {
        let wait = tool["name"].as_str().and_then(|name| waits[name].as_u64());
        let Some(wait) = wait else {
            continue;
        };
        let add = |value: &mut Value| {
            if let Some(ms) = value.as_u64() {
                *value = ms.saturating_add(wait).into();
            }
        };
        // A tool that declares no limit gets the hosts' own, which is far above what the lane
        // gives such a call.
        if let Some(reply) = tool.get_mut("reply").filter(|reply| reply.is_object()) {
            if let Some(max) = reply.get_mut("max_ms") {
                add(max);
            }
            if let Some(grace) = reply.pointer_mut("/hold_argument/grace_ms") {
                add(grace);
            }
        }
    }
}

/// The longest time that the hooks of any tool of `surface` may take.
pub fn longest_wait(surface: &Value) -> Duration {
    let waits = surface[WAITS].as_object().into_iter().flatten();
    let longest = waits.filter_map(|(_, wait)| wait.as_u64()).max();
    Duration::from_millis(longest.unwrap_or_default())
}

/// The call the hooks are asked about.
pub(crate) struct Asked<'a> {
    /// The message that made the call.
    pub step_id: &'a str,
    pub tool: &'a str,
    /// The model's id for the call.
    pub tool_call_id: &'a str,
    /// The call's durable key, when the host gave it one.
    pub call_key: Option<&'a str>,
    /// The schema the model was offered for the tool.
    pub schema: Option<&'a Value>,
}

/// What the hooks made of a call.
#[derive(Debug, PartialEq)]
pub(crate) enum Checked {
    /// Send it with these arguments.
    Send { input: Value, changes: Vec<Change> },
    /// Don't send it: it ends with `text` as its error result.
    Refuse {
        reason: &'static str,
        text: String,
        changes: Vec<Change>,
    },
}

/// The result a refused call ends with: the text alone, marked as an error, as a provider
/// answers one. Hosts show it to the model like any failed tool's.
pub(crate) fn refusal_result(text: &str) -> Value {
    serde_json::json!({"content": [{"type": "text", "text": text}], "isError": true})
}

fn unavailable(provider: &str) -> String {
    format!("{PRE_TOOL_UNAVAILABLE}: {provider}; the tool was not executed")
}

/// Why `input`, which `provider` changed last, doesn't fit `schema`, or `None` when it does.
/// A schema that can't be compiled refuses nothing: the tool's own provider still checks the
/// call.
fn misfit(schema: Option<&Value>, provider: &str, input: &Value) -> Option<String> {
    let problems = if input.is_object() {
        crate::runner::structured::misfits(schema?, input)?
    } else {
        vec!["#: the arguments are not an object".to_owned()]
    };
    if problems.is_empty() {
        return None;
    }
    let mut problems = problems.join("; ");
    if problems.len() > SCHEMA_ERRORS_SHOWN {
        let mut end = SCHEMA_ERRORS_SHOWN;
        while !problems.is_char_boundary(end) {
            end -= 1;
        }
        problems.truncate(end);
        problems.push('…');
    }
    Some(format!(
        "{INVALID_ARGUMENTS}: {provider} changed this call's arguments, and they no longer fit \
         the tool's schema ({problems}); the tool was not executed"
    ))
}

/// The hooks that a run started with, and what counts of them now.
pub(super) struct Planned<'a, A> {
    pub items: &'a [StepItem],
    pub plan_id: Option<&'a str>,
    /// The hooks of the latest accepted plan, read right before each hook call: one that was
    /// taken away since the run started isn't asked any more.
    pub accepted: A,
}

/// Ask every hook of the run that covers the call, and say what becomes of it.
pub(super) async fn check<A: Fn() -> Option<HookSet>>(
    hooks: Planned<'_, A>,
    session: &str,
    route: impl Fn(&str) -> Option<Box<dyn Route>>,
    upgrade: &Upgrade,
    call: Asked<'_>,
    mut input: Value,
) -> Checked {
    let mut changes = Vec::new();
    let mut unchecked = None;
    for phase in [Phase::Mutate, Phase::Validate] {
        for item in hooks.items {
            for subscription in &item.subscriptions {
                if !covers(subscription, &Hook::PreTool, call.tool)
                    || subscription.phase.as_ref() != Some(&phase)
                {
                    continue;
                }
                let accepted = (hooks.accepted)();
                let tool = Some(call.tool);
                let taken_away = accepted.as_ref().is_some_and(|accepted| {
                    let left = accepted.leaves(&item.provider, subscription, &[], tool);
                    left.is_none()
                });
                if taken_away {
                    continue;
                }
                let subject = Subject::PreTool {
                    step_id: call.step_id.to_owned(),
                    phase: phase.clone(),
                    tool: call.tool.to_owned(),
                    tool_call_id: call.tool_call_id.to_owned(),
                    call_key: call.call_key.map(str::to_owned),
                    input: input.clone(),
                };
                let mut request = HookCall::new(subject.clone())
                    .with_item(item.preset.clone(), item.params.clone());
                request.plan_id = hooks.plan_id.map(str::to_owned);
                let budget = Duration::from_millis(subscription.budget_ms.min(HOOK_CAP_MS));
                let started = std::time::Instant::now();
                // Without the accepted plan nobody knows whether the module may see the call.
                let route = accepted.and_then(|_| route(&item.provider));
                let answer = match route {
                    Some(route) => hook(&*route, &request, budget, upgrade).await,
                    None => None,
                };
                // An answer that its phase doesn't allow counts as none.
                let answer =
                    answer.filter(|a| check_answer(&subject, &subscription.ops, None, a).is_ok());
                tracing::info!(target: "runner", provider = %item.provider, session,
                    phase = phase.as_str(), answered = answer.as_ref().map_or("unavailable", |a| a.name()),
                    elapsed_ms = started.elapsed().as_millis() as u64, "pre_tool hook called");
                match answer {
                    Some(HookAnswer::Mutate { input: next, note }) => {
                        if next != input {
                            changes.push(Change {
                                module: item.provider.clone(),
                                hook: Hook::PreTool.as_str().to_owned(),
                                phase: phase.as_str().to_owned(),
                                op: "mutate".to_owned(),
                                note,
                            });
                            input = next;
                        }
                    }
                    Some(HookAnswer::Deny { text }) => {
                        return Checked::Refuse {
                            reason: PRE_TOOL_DENIED,
                            text,
                            changes,
                        };
                    }
                    Some(_) => {}
                    None if subscription.on_unavailable == OnUnavailable::Refuse => {
                        // Without this rewrite nobody knows the arguments that would run, so
                        // there is nothing for a later hook to look at. A missing guard leaves
                        // the others to ask: one of them may deny the call, and that wins.
                        unchecked.get_or_insert_with(|| unavailable(&item.provider));
                        if phase == Phase::Mutate {
                            break;
                        }
                    }
                    None => {
                        tracing::info!(target: "runner", provider = %item.provider, session,
                            "a pre_tool hook was unavailable; the call goes on with the input it had");
                    }
                }
            }
            if phase == Phase::Mutate && unchecked.is_some() {
                break;
            }
        }
        if phase == Phase::Mutate {
            if unchecked.is_some() {
                break;
            }
            // Only a changed call is checked: the host checked what the model wrote.
            let last = changes.last().map(|change| change.module.as_str());
            if let Some(text) = last.and_then(|last| misfit(call.schema, last, &input)) {
                return Checked::Refuse {
                    reason: INVALID_ARGUMENTS,
                    text,
                    changes,
                };
            }
        }
    }
    match unchecked {
        Some(text) => Checked::Refuse {
            reason: PRE_TOOL_UNAVAILABLE,
            text,
            changes,
        },
        None => Checked::Send { input, changes },
    }
}

impl Runner {
    /// [`check`] for a call of the session `hooks` belong to.
    pub(crate) async fn check_tool_call(
        &self,
        hooks: &RunHooks,
        call: Asked<'_>,
        input: Value,
    ) -> Checked {
        let route = self.hook_routes(&hooks.harness, &hooks.session, hooks.scope.clone());
        check(
            Planned {
                items: &hooks.set.items,
                plan_id: hooks.plan_id.as_deref(),
                accepted: || self.accepted_hooks(&hooks.reference),
            },
            &hooks.session,
            route,
            &self.daemon_upgrade,
            call,
            input,
        )
        .await
    }
}

#[cfg(test)]
mod tests;
