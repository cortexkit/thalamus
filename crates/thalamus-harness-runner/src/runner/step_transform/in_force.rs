//! Which hooks count for a message, a run and a tool call (llm-runner §10.2, "Hooks at
//! acceptance").
//!
//! A refresh can wait a long time until its tools and system text apply. Its hooks don't wait:
//! from the moment it is accepted, new messages and new runs ask the hooks of the latest
//! accepted plan. A run that is going on keeps the hooks it started with, and loses at once
//! those that a later plan no longer has. So whoever takes a permission away stops the module
//! from seeing the chat at its next hook call, even in a run that takes hours.
//!
//! A run's record names the plan generation it started with. The session keeps the hooks of
//! that generation ([`HookGeneration`]) once a newer plan is accepted and the run still goes
//! on, so the rule holds after a restart too. A session without such a refresh stores nothing
//! for this, and its calls read nothing for it.
use super::{covers, StepItem, HOOK_CAP_MS};
use crate::management::SessionScope;
use crate::runner::{Error, RunRecord, Runner, SessionRecord};
use cortexkit_role_llm_runner::session_change::hooks_in_force;
use cortexkit_role_step_transform_provider::{
    grant::{plan_user_grants, UserGrant, USER_GRANTS_FIELD},
    subscription::{Hook, Op, Subscription},
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::collections::BTreeSet;

/// What one accepted plan says about hooks: its step-transform items and the user's grants.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct HookSet {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub items: Vec<StepItem>,
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        with = "super::stored_grants"
    )]
    pub grants: Vec<UserGrant>,
}

/// The hooks of an earlier plan generation, kept while a live run names it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct HookGeneration {
    pub generation: u64,
    #[serde(flatten)]
    pub hooks: HookSet,
}

/// What may still be asked of one subscription of a run's plan.
#[derive(Debug, PartialEq)]
pub(super) struct Asked {
    /// The operations that both plans allow.
    pub ops: Vec<Op>,
    /// Whether the provider gets a result's structured data under both plans.
    pub reads_structured: bool,
    /// The user's grants that both plans have.
    pub grants: Vec<UserGrant>,
}

impl HookSet {
    /// The two members of a plan that this set was read from, for the contract's functions.
    fn plan(&self) -> Map<String, Value> {
        let mut plan = Map::new();
        plan.insert("step_transform_items".into(), json!(self.items));
        plan.insert(USER_GRANTS_FIELD.into(), json!(self.grants));
        plan
    }

    /// Whether any hook of a tool call is in the set.
    fn on_tools(&self) -> bool {
        let mut subscriptions = self.items.iter().flat_map(|item| &item.subscriptions);
        subscriptions.any(|asked| matches!(asked.hook, Hook::PreTool | Hook::PostTool))
    }

    /// Whether the set asks `hook` about calls of `tool`.
    fn covers(&self, hook: &Hook, tool: &str) -> bool {
        let mut subscriptions = self.items.iter().flat_map(|item| &item.subscriptions);
        subscriptions.any(|subscription| covers(subscription, hook, tool))
    }

    /// What is left of `subscription`, which a run's plan has for `provider`, now that this
    /// set is that of the latest accepted plan. `None` when it isn't asked any more.
    /// `run_grants` are the grants of the run's plan.
    pub(super) fn leaves(
        &self,
        provider: &str,
        subscription: &Subscription,
        run_grants: &[UserGrant],
        tool: Option<&str>,
    ) -> Option<Asked> {
        let mut item = json!({ "provider": provider });
        item["subscriptions"] = json!([subscription]);
        let mut run = Map::new();
        run.insert("step_transform_items".into(), json!([item]));
        run.insert(USER_GRANTS_FIELD.into(), json!(run_grants));
        let accepted = self.plan();
        let hooks = hooks_in_force(&run, &accepted);
        let phase = subscription.phase.as_ref().map(|phase| phase.as_str());
        let asked = hooks.asked(subscription.hook.as_str(), phase, tool);
        asked.into_iter().next().map(|asked| Asked {
            ops: asked
                .ops
                .iter()
                .map(|op| Op::from((*op).to_owned()))
                .collect(),
            reads_structured: asked.reads_structured,
            // Both lists were checked when their plans were admitted.
            grants: plan_user_grants(&hooks.grants()).unwrap_or_default(),
        })
    }

    /// How long the hooks of a call of `tool` may take together, before and after it runs,
    /// in a run that started with `run` while `self` is the latest accepted set.
    fn budget_ms(&self, run: &HookSet, tool: &str) -> u64 {
        let mut budget = 0;
        for item in &run.items {
            for subscription in &item.subscriptions {
                let asked = [Hook::PreTool, Hook::PostTool]
                    .iter()
                    .any(|hook| covers(subscription, hook, tool));
                if asked
                    && self
                        .leaves(&item.provider, subscription, &[], Some(tool))
                        .is_some()
                {
                    budget += subscription.budget_ms.min(HOOK_CAP_MS);
                }
            }
        }
        budget
    }
}

impl SessionRecord {
    /// The items of the latest accepted plan: the pending one's while the rest of it waits.
    pub(crate) fn accepted_items(&self) -> &[StepItem] {
        match &self.change.pending {
            Some(pending) => &pending.step_items,
            None => &self.step_items,
        }
    }

    /// The hooks that count for a message accepted now and for a run that starts now.
    pub(crate) fn accepted_hooks(&self) -> HookSet {
        let grants = match &self.change.pending {
            Some(pending) => &pending.user_grants,
            None => &self.user_grants,
        };
        HookSet {
            items: self.accepted_items().to_vec(),
            grants: grants.clone(),
        }
    }

    /// The plan generation whose hooks a run that starts now keeps until it ends.
    pub(crate) fn hook_generation(&self) -> Option<u64> {
        Some(self.baseline.accepted_generation)
    }

    /// The hooks of `run`, as its plan had them when it started. A run recorded by a build
    /// that didn't name the generation used those of the plan in effect.
    fn hooks_of(&self, run: &RunRecord) -> HookSet {
        let generation = run.hook_generation;
        if generation == self.hook_generation() {
            return self.accepted_hooks();
        }
        let kept = self.change.run_hooks.iter();
        let mut kept = kept.filter(|kept| Some(kept.generation) == generation);
        kept.next().map_or_else(
            || HookSet {
                items: self.step_items.clone(),
                grants: self.user_grants.clone(),
            },
            |kept| kept.hooks.clone(),
        )
    }

    /// Before a newer plan is accepted: keep the hooks of the one accepted last for the live
    /// runs that started with it, and drop those that no live run names any more.
    pub(crate) fn keep_run_hooks(&mut self, live: &BTreeSet<u64>) {
        let current = self.baseline.accepted_generation;
        let kept = self.change.run_hooks.iter();
        let has_current = kept.map(|kept| kept.generation).any(|kept| kept == current);
        if live.contains(&current) && !has_current {
            let hooks = self.accepted_hooks();
            self.change.run_hooks.push(HookGeneration {
                generation: current,
                hooks,
            });
        }
        let kept = &mut self.change.run_hooks;
        kept.retain(|kept| live.contains(&kept.generation));
    }

    /// How long the hooks of a call of `tool` may take, in a run that starts now or in one
    /// that is going on.
    fn hook_budget_ms(&self, tool: &str) -> u64 {
        let accepted = self.accepted_hooks();
        let earlier = self.change.run_hooks.iter();
        let earlier = earlier.map(|kept| accepted.budget_ms(&kept.hooks, tool));
        super::budget_ms(&accepted.items, tool).max(earlier.max().unwrap_or_default())
    }

    /// Note on `surface` how long the hooks of each of its tools may take, which are those in
    /// force and not those of the plan that the tools come from.
    pub(crate) fn note_hook_waits(&self, surface: &mut Value) {
        let on_tools = |items: &[StepItem]| {
            let mut subscriptions = items.iter().flat_map(|item| &item.subscriptions);
            subscriptions.any(|asked| matches!(asked.hook, Hook::PreTool | Hook::PostTool))
        };
        if on_tools(self.accepted_items()) {
            super::pre_tool::note_tool_waits(|tool| self.hook_budget_ms(tool), surface);
        }
    }
}

/// The hooks that the tool calls of one run may meet, and the session they belong to.
#[derive(Clone, Debug)]
pub(crate) struct RunHooks {
    /// The hooks that the run started with. Whether one is still asked is looked up right
    /// before each call of it ([`Runner::accepted_hooks`]).
    pub(super) set: HookSet,
    /// The identity of the plan whose tools and system text the model sees.
    pub(super) plan_id: Option<String>,
    pub(super) reference: String,
    pub(super) harness: String,
    pub(super) session: String,
    pub(super) scope: Option<SessionScope>,
}

impl RunHooks {
    /// The hooks of a run of `session` that starts now.
    pub(crate) fn starting(reference: &str, session: &SessionRecord) -> Self {
        Self::with(reference, session, session.accepted_hooks())
    }

    fn with(reference: &str, session: &SessionRecord, set: HookSet) -> Self {
        Self {
            set,
            plan_id: session.plan_identity.clone(),
            reference: reference.to_owned(),
            harness: session.harness.clone(),
            session: session.session.clone(),
            scope: session.launch.scope.clone(),
        }
    }

    /// Whether any of them asks about calls of `tool` before they go out.
    pub(crate) fn check(&self, tool: &str) -> bool {
        self.set.covers(&Hook::PreTool, tool)
    }
}

impl Runner {
    /// The hooks of the run that is going on in `session`. Reads the store only when a plan
    /// was accepted during a run and there are hooks on tool calls at all.
    pub(crate) fn run_hooks(
        &self,
        reference: &str,
        session: &SessionRecord,
    ) -> Result<RunHooks, Error> {
        let accepted = session.accepted_hooks();
        let kept = &session.change.run_hooks;
        let earlier = kept.iter().any(|kept| kept.hooks.on_tools());
        if kept.is_empty() || !(earlier || accepted.on_tools()) {
            return Ok(RunHooks::with(reference, session, accepted));
        }
        let runs = self
            .store
            .read(reference, |tx| tx.live_runs::<RunRecord>())?;
        // The newest run whose prompt landed, or the one whose landing isn't noted yet.
        let runs = runs.iter().rev();
        let started = |run: &&RunRecord| run.state == "active" || run.is_spend_paused();
        let run = runs.clone().find(started).or(runs.clone().next());
        let set = run.map_or(accepted, |run| session.hooks_of(run));
        Ok(RunHooks::with(reference, session, set))
    }

    /// The hooks of the session's latest accepted plan, read now. `None` when they can't be
    /// read: then nobody can say whether a module may still be asked.
    pub(crate) fn accepted_hooks(&self, reference: &str) -> Option<HookSet> {
        let session = self.session(reference).ok().flatten()?;
        Some(session.accepted_hooks())
    }

    /// The plan generations that the session's live runs started with.
    pub(crate) fn live_hook_generations(&self, reference: &str) -> Result<BTreeSet<u64>, Error> {
        let runs = self
            .store
            .read(reference, |tx| tx.live_runs::<RunRecord>())?;
        Ok(runs.iter().filter_map(|run| run.hook_generation).collect())
    }
}
