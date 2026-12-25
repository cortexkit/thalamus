//! The `post_tool` hooks of one tool call: the providers a plan names see the call's result
//! before the model and before anything of it is written, and add to its text or, with the
//! user's grant, replace it. A hook that asked for it also sees the result's structured data,
//! which is for programs and never reaches the model.
//!
//! A hook sees the result's whole text; the runner cuts what the hooks left to the model's
//! limits (`native_tools::result_intake`). While a hook is asked, the result is held in memory
//! only, and the caller holds no session lock and no store transaction.
//!
//! The hooks are those that the call's run started with. They are written down with the call
//! ([`CallHooks`]), so a result that comes after a restart passes the same ones. Right before
//! each of them is asked, the runner looks whether the latest accepted plan still has it.
use super::in_force::{HookSet, RunHooks};
use super::{covers, hook, StepItem, HOOK_CAP_MS};
use crate::head_tools::CheckTime;
use crate::native_tools::result_intake::hooked::HookedReply;
use crate::neutral::provider::Route;
use crate::runner::daemon_upgrade::Upgrade;
use crate::runner::store::post_tool::{Change, PostTool, Unavailable};
use crate::runner::Runner;
use cortexkit_role_llm_runner::{capabilities, errors::tool_result_reasons::POST_TOOL_UNAVAILABLE};
use cortexkit_role_step_transform_provider::{
    answer::{check_answer, check_post_tool_grant, HookAnswer},
    grant::UserGrant,
    hook::{HookCall, Subject},
    subscription::{hook_order, Hook, OnUnavailable, Op, Subscription},
};
use serde::{Deserialize, Serialize};
use std::sync::{Arc, Weak};
use std::time::Duration;

/// The hooks that a call's result passes, and what they are told about the call.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CallHooks {
    /// The message that made the call.
    step_id: String,
    tool: String,
    /// The model's id for the call.
    tool_call_id: String,
    call_key: String,
    /// The identity of the plan that the call was made under. Absent on a call recorded by a
    /// build that didn't send it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    plan_id: Option<String>,
    /// The plan's items with only their `post_tool` subscriptions for this tool.
    items: Vec<StepItem>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    grants: Vec<UserGrant>,
    /// The operations the tool accepts on its result; absent for all of them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    result_ops: Option<Vec<Op>>,
}

/// The call a result belongs to.
pub(crate) struct Called<'a> {
    pub step_id: &'a str,
    pub tool: &'a str,
    pub tool_call_id: &'a str,
    pub call_key: &'a str,
    pub result_ops: Option<&'a [String]>,
}

impl CallHooks {
    /// The hooks that `run` started with for the result of `call`, or `None` when it has none.
    pub(crate) fn of(run: &RunHooks, call: Called<'_>) -> Option<Self> {
        let set = &run.set;
        let items: Vec<StepItem> = set
            .items
            .iter()
            .filter_map(|item| {
                let subscriptions = item.subscriptions.iter();
                let subscriptions: Vec<_> = subscriptions
                    .filter(|subscription| covers(subscription, &Hook::PostTool, call.tool))
                    .cloned()
                    .collect();
                (!subscriptions.is_empty()).then(|| StepItem {
                    subscriptions,
                    ..item.clone()
                })
            })
            .collect();
        (!items.is_empty()).then(|| Self {
            step_id: call.step_id.to_owned(),
            tool: call.tool.to_owned(),
            tool_call_id: call.tool_call_id.to_owned(),
            call_key: call.call_key.to_owned(),
            plan_id: run.plan_id.clone(),
            grants: set
                .grants
                .iter()
                .filter(|grant| {
                    items
                        .iter()
                        .any(|item| grant.allows_post_tool_replace(&item.provider, call.tool))
                })
                .cloned()
                .collect(),
            result_ops: call
                .result_ops
                .map(|ops| ops.iter().cloned().map(Op::from).collect()),
            items,
        })
    }

    /// How long the hooks may take together, in milliseconds.
    pub(crate) fn budget_ms(&self) -> u64 {
        super::budget_ms(&self.items, &self.tool)
    }

    /// The subscriptions in the order in which they are asked: the plan's, with the providers
    /// that may replace this tool's results last, so that nothing is added behind them unseen.
    fn in_order(&self) -> impl Iterator<Item = (&StepItem, &Subscription)> {
        let providers: Vec<&str> = self.items.iter().map(|item| &*item.provider).collect();
        let order = hook_order(&providers, &Hook::PostTool, Some(&self.tool), &self.grants);
        let items = order.into_iter().map(|index| &self.items[index]);
        items.flat_map(|item| item.subscriptions.iter().map(move |asked| (item, asked)))
    }

    /// Ask every hook about `reply`, each about what the one before left. `sends_data` says
    /// whether the session's harness declares `hook_structured`: only then does a hook that
    /// reads structured data get it. `accepted` reads the hooks of the session's latest
    /// accepted plan.
    /// Never returns once `stopping` says why a hook could not be asked.
    #[allow(clippy::too_many_arguments)]
    async fn run(
        &self,
        reply: &mut HookedReply,
        failed: bool,
        kind: ResultKind,
        sends_data: bool,
        session: &str,
        route: impl Fn(&str) -> Option<Box<dyn Route>>,
        upgrade: &Upgrade,
        accepted: impl Fn() -> Option<HookSet>,
        stopping: impl Fn() -> bool,
    ) -> (Verdict, PostTool) {
        let mut done = PostTool::default();
        for (item, subscription) in self.in_order() {
            let tool = Some(&*self.tool);
            let left = match accepted() {
                Some(accepted) => {
                    match accepted.leaves(&item.provider, subscription, &self.grants, tool) {
                        Some(left) => Some(left),
                        // Taken away since the run started.
                        None => continue,
                    }
                }
                // Nobody can say whether the module may still see the result.
                None => None,
            };
            let started = std::time::Instant::now();
            let mut answer = None;
            let sent = left.as_ref().map(|left| {
                let reads_data = sends_data && left.reads_structured;
                reply.request(reads_data)
            });
            // Nothing of the result is for this hook.
            if let Some(Ok(None)) = sent {
                continue;
            }
            let sent = sent.and_then(Result::ok).flatten();
            if let Some((left, sent)) = left.zip(sent) {
                let subject = Subject::post_tool(
                    &self.step_id,
                    &self.tool,
                    &self.tool_call_id,
                    sent.blocks,
                    failed,
                )
                .with_call_key(&self.call_key)
                .with_cut(sent.cut)
                .with_structured(sent.structured, sent.structured_omitted);
                let mut request = HookCall::new(subject.clone())
                    .with_item(item.preset.clone(), item.params.clone());
                request.plan_id.clone_from(&self.plan_id);
                let budget = Duration::from_millis(subscription.budget_ms.min(HOOK_CAP_MS));
                if let Some(route) = route(&item.provider) {
                    answer = hook(&*route, &request, budget, upgrade).await;
                }
                // An answer that isn't allowed counts as none.
                answer = answer.filter(|answer| {
                    let ops = self.result_ops.as_deref();
                    check_answer(&subject, &left.ops, ops, answer).is_ok()
                        && check_post_tool_grant(&subject, &item.provider, &left.grants, answer)
                            .is_ok()
                        && match answer {
                            HookAnswer::Ops { ops } => reply.apply(ops).is_ok(),
                            _ => true,
                        }
                });
            }
            tracing::info!(target: "runner", provider = %item.provider, session,
                call_key = %self.call_key,
                answered = answer.as_ref().map_or("unavailable", |answer| answer.name()),
                elapsed_ms = started.elapsed().as_millis() as u64, "post_tool hook called");
            match answer {
                Some(HookAnswer::Ops { ops }) => {
                    done.changes.extend(ops.iter().map(|op| Change {
                        module: item.provider.clone(),
                        op: String::from(op.op()),
                        note: note(op),
                    }));
                }
                Some(_) => {}
                None if stopping() => {
                    // Nobody refused or missed anything: this module goes away. The result
                    // counts as not come, so nothing of it is written, and the next module
                    // asks the provider for it again, or ends the call as one whose reply
                    // was lost.
                    tracing::info!(target: "runner", session, call_key = %self.call_key,
                        "a result's hooks could not be asked because the module is stopping");
                    std::future::pending::<()>().await;
                }
                None => {
                    let withheld = subscription.on_unavailable == OnUnavailable::Refuse;
                    done.unavailable.push(Unavailable {
                        module: item.provider.clone(),
                        withheld,
                    });
                    if withheld {
                        return (Verdict::Withheld(kind.withheld_by(&item.provider)), done);
                    }
                }
            }
        }
        (Verdict::Answered, done)
    }
}

fn note(operation: &cortexkit_role_step_transform_provider::answer::Operation) -> Option<String> {
    use cortexkit_role_step_transform_provider::answer::Operation;
    match operation {
        Operation::Prepend { note, .. }
        | Operation::Append { note, .. }
        | Operation::Replace { note, .. }
        | Operation::ReplaceStructured { note, .. } => note.clone(),
        _ => None,
    }
}

/// What a text from a tool's provider is, for the sentence that stands in its place when it
/// is withheld.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ResultKind {
    /// The result of a call that was executed.
    Result,
    /// What a tool that is still running had to say when its call was handed back.
    Interim,
    /// The provider's refusal of the call.
    Refusal,
}

impl ResultKind {
    fn withheld_by(self, provider: &str) -> String {
        let withheld = match self {
            Self::Result => "the tool was executed, and its result was withheld",
            Self::Interim => "the tool is still running, and its interim result was withheld",
            Self::Refusal => "the tool answered with an error, and the error's text was withheld",
        };
        format!("{POST_TOOL_UNAVAILABLE}: {provider}; {withheld}")
    }
}

/// What a result's hooks decided.
#[derive(Debug, PartialEq)]
pub(crate) enum Verdict {
    /// The text goes on as the hooks left it.
    Answered,
    /// A hook that must be asked couldn't be: this text stands in place of the result.
    Withheld(String),
}

/// The hooks of one call's result, ready to be asked. Every way a provider's result can come
/// in takes one ([`crate::native_tools::result_intake`]).
#[derive(Clone, Default)]
pub(crate) struct ResultHooks(Hooks);

#[derive(Clone, Default)]
enum Hooks {
    /// The call's plan names none for it.
    #[default]
    None,
    /// Nobody can say whether there are any, so nothing of the result may go on.
    Unreadable,
    Bound(Arc<Bound>),
}

struct Bound {
    /// Weak: a task waiting for a late result must not keep a stopped module's runner.
    runner: Weak<Runner>,
    reference: String,
    hooks: CallHooks,
    /// Counts the time the hooks are out, for a host that ends a call at the tool's limit.
    clock: Option<Arc<CheckTime>>,
}

impl ResultHooks {
    /// The hooks of a call of session `reference`: `hooks` as they were written down when the
    /// call was sent, or none for a call of a plan that names none for it.
    pub(crate) fn new(runner: &Runner, reference: &str, hooks: Option<CallHooks>) -> Self {
        Self::with_clock(runner, reference, hooks, None)
    }

    /// [`Self::new`], with the time that the hooks are out counted on `clock`.
    pub(crate) fn with_clock(
        runner: &Runner,
        reference: &str,
        hooks: Option<CallHooks>,
        clock: Option<Arc<CheckTime>>,
    ) -> Self {
        Self(hooks.map_or(Hooks::None, |hooks| {
            Hooks::Bound(Arc::new(Bound {
                runner: runner.self_ref.clone(),
                reference: reference.to_owned(),
                hooks,
                clock,
            }))
        }))
    }

    /// For a call whose hooks can't be read back: its result is withheld.
    pub(crate) fn unreadable() -> Self {
        Self(Hooks::Unreadable)
    }

    pub(crate) fn any(&self) -> bool {
        !matches!(self.0, Hooks::None)
    }

    /// How long the hooks may take together, in milliseconds.
    pub(crate) fn budget_ms(&self) -> u64 {
        match &self.0 {
            Hooks::Bound(bound) => bound.hooks.budget_ms(),
            _ => 0,
        }
    }

    /// Ask the hooks about `reply`. Answers what they decided and what the call's record says
    /// about them.
    pub(crate) async fn ask(
        &self,
        reply: &mut HookedReply,
        failed: bool,
        kind: ResultKind,
    ) -> (Verdict, Option<PostTool>) {
        let bound = match &self.0 {
            Hooks::None => return (Verdict::Answered, None),
            Hooks::Unreadable => return (Verdict::Withheld(kind.withheld_by("the plan")), None),
            Hooks::Bound(bound) => bound,
        };
        let Some(runner) = bound.runner.upgrade() else {
            // The module is gone, and with it everyone who would take the result.
            return std::future::pending().await;
        };
        let _out = bound.clock.as_ref().map(CheckTime::begin);
        let session = runner.session(&bound.reference).ok().flatten();
        let sends_data = session.as_ref().is_some_and(|session| {
            crate::runner::declares_group(&session.harness, capabilities::HOOK_STRUCTURED)
        });
        let routes = session.as_ref().map(|session| {
            runner.hook_routes(
                &session.harness,
                &session.session,
                session.launch.scope.clone(),
            )
        });
        let (verdict, done) = bound
            .hooks
            .run(
                reply,
                failed,
                kind,
                sends_data,
                &bound.reference,
                |provider| routes.as_ref()?(provider),
                &runner.daemon_upgrade,
                || runner.accepted_hooks(&bound.reference),
                || {
                    runner.daemon_upgrade.stopping()
                        || runner.daemon_shutdown_fenced()
                        || runner.restarting_with_held_session(&bound.reference)
                },
            )
            .await;
        (verdict, Some(done))
    }
}

#[cfg(test)]
mod tests;
