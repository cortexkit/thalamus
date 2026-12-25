//! The `pre_user` hooks of a message: the providers a plan names see its text before anything of
//! it is written, in this runner's store or in the harness's own files, and add to it. One that
//! the user allowed to may also replace it, and so take out a word that must not go anywhere.
//!
//! Those providers are asked first (llm-runner §11.2). Their changes are made on the only copy
//! of the text ([`HookedMessage`]), and everybody else, the compaction provider included, sees
//! what they left. So nothing here can hand on a text from before them: this file logs no text,
//! and a refusal names the provider alone.
use super::in_force::HookSet;
use super::{hook, StepItem};
use crate::neutral::provider::Route;
use crate::runner::daemon_upgrade::Upgrade;
use crate::runner::{Refusal, Runner, SessionRecord};
use cortexkit_role_llm_runner::hooked_message::HookedMessage;
use cortexkit_role_step_transform_provider::{
    answer::{
        apply_ops, apply_to_message, check_answer, check_pre_user_grant, HookAnswer, Operation,
    },
    errors::runner_codes::PRE_USER_UNAVAILABLE,
    grant::is_granted,
    hook::{HookCall, Subject},
    subscription::{hook_order, Hook, OnUnavailable, Subscription},
};
use serde_json::json;
use std::time::Duration;

/// Cap on each hook request attempt, excluding time waiting for daemon reconnection.
const ENGINE_HOOK_CAP_MS: u64 = 5_000;

/// The text of a send as its hooks left it, and the modules that replaced something in it.
#[derive(Clone, Default)]
pub(crate) struct Prompt {
    pub text: String,
    /// In the order in which they changed it, as a read of the message serves them
    /// (llm-runner `changed_by`).
    pub changed_by: Vec<String>,
}

impl From<String> for Prompt {
    fn from(text: String) -> Self {
        Self {
            text,
            changed_by: Vec::new(),
        }
    }
}

/// What a message's hooks need about its session.
pub(super) struct Message<'a> {
    /// The runner's name for the session, for the log.
    pub session: &'a str,
    /// `queue`, `steer` or `interrupt` for a sent prompt; absent for a person's own turn.
    pub delivery: Option<&'a str>,
    /// The identity of the plan whose tools and system text the model sees.
    pub plan_id: Option<&'a str>,
    /// The session's compaction provider, which may replace text without a grant and is never
    /// named as one that changed a message.
    pub reduction_owner: Option<&'a str>,
    /// Runner-clock time sampled before any of the message's hooks run, not the host's
    /// message timestamp.
    pub at_ms: u64,
}

/// A message's text blocks after all of its hooks.
#[derive(Debug, PartialEq)]
pub(super) struct Hooked {
    pub blocks: Vec<String>,
    pub changed_by: Vec<String>,
}

/// Ask every `pre_user` subscription of `set` about `blocks`, each about what the one before
/// left: first the providers with the user's grant to replace a message, then all others, in
/// the plan's order. A hook that is unavailable, too slow, or answers what it may not, changes
/// nothing under `on_unavailable: pass`; under `refuse` the message is refused
/// `pre_user_unavailable`.
pub(super) async fn ask(
    set: &HookSet,
    route: impl Fn(&str) -> Option<Box<dyn Route>>,
    upgrade: &Upgrade,
    message: Message<'_>,
    blocks: Vec<String>,
) -> Result<Hooked, Refusal> {
    let providers: Vec<&str> = set.items.iter().map(|item| &*item.provider).collect();
    let order = hook_order(&providers, &Hook::PreUser, None, &set.grants);
    let asked = order.into_iter().map(|index| &set.items[index]);
    let asked = asked.flat_map(|item| item.subscriptions.iter().map(move |sub| (item, sub)));
    let asked = asked.filter(|(_, subscription)| subscription.hook == Hook::PreUser);
    let granted = |item: &StepItem| is_granted(&set.grants, &item.provider, &Hook::PreUser, None);
    let (first, others): (Vec<_>, Vec<_>) = asked.partition(|(item, _)| granted(item));

    let mut held = HookedMessage::new(blocks, |text| Some(text), message.reduction_owner);
    for (item, subscription) in first {
        let blocks = held.blocks_for_hook();
        if let Some(ops) =
            operations(set, item, subscription, &route, upgrade, &message, blocks).await?
        {
            // The answer was checked against these blocks.
            let _ = apply_to_message(&mut held, &item.provider, &ops);
        }
    }
    let finished = held.finish();
    let mut blocks = finished.parts;
    for (item, subscription) in others {
        let seen = blocks.clone();
        if let Some(ops) =
            operations(set, item, subscription, &route, upgrade, &message, seen).await?
        {
            blocks = apply_ops(&blocks, &ops).unwrap_or(blocks);
        }
    }
    Ok(Hooked {
        blocks,
        changed_by: finished.changed_by,
    })
}

/// Ask one hook about `blocks`. Answers what it changes, or `None` when the message goes on
/// without it.
async fn operations(
    set: &HookSet,
    item: &StepItem,
    subscription: &Subscription,
    route: &impl Fn(&str) -> Option<Box<dyn Route>>,
    upgrade: &Upgrade,
    message: &Message<'_>,
    blocks: Vec<String>,
) -> Result<Option<Vec<Operation>>, Refusal> {
    let subject = Subject::PreUser {
        blocks,
        mark: None,
        delivery: message.delivery.map(str::to_owned),
        at_ms: Some(message.at_ms),
    };
    let mut call =
        HookCall::new(subject.clone()).with_item(item.preset.clone(), item.params.clone());
    call.plan_id = message.plan_id.map(str::to_owned);
    let budget = Duration::from_millis(subscription.budget_ms.min(ENGINE_HOOK_CAP_MS));
    let started = std::time::Instant::now();
    let answer = match route(&item.provider) {
        Some(route) => hook(&*route, &call, budget, upgrade).await,
        None => None,
    };
    // An answer that isn't allowed counts as none.
    let answer = answer.filter(|answer| {
        check_answer(&subject, &subscription.ops, None, answer).is_ok()
            && check_pre_user_grant(
                &subject,
                &item.provider,
                message.reduction_owner,
                &set.grants,
                answer,
            )
            .is_ok()
    });
    // Log each subscription's reply or unavailability, including a missing route.
    let answered = match &answer {
        Some(HookAnswer::Ops { ops }) => format!("ops:{}", ops.len()),
        Some(_) => "pass".to_owned(),
        None => "unavailable".to_owned(),
    };
    tracing::info!(target: "runner", provider = %item.provider, session = message.session,
        answered, elapsed_ms = started.elapsed().as_millis() as u64, "pre_user hook called");
    match answer {
        Some(HookAnswer::Ops { ops }) => Ok(Some(ops)),
        Some(_) => Ok(None),
        None if subscription.on_unavailable == OnUnavailable::Refuse => Err(Refusal::new(
            PRE_USER_UNAVAILABLE,
            "a pre_user hook was unavailable",
            Some(json!({"provider": item.provider})),
        )),
        None => {
            tracing::info!(target: "runner", provider = %item.provider, session = message.session,
                "a pre_user hook was unavailable; the message goes on without it");
            Ok(None)
        }
    }
}

impl Runner {
    /// Ask the hooks of the latest accepted plan about a message of `session`. The record is
    /// read again: a send can wait for its host after it read it, and a plan accepted meanwhile
    /// may have taken a module away. A session that is only being admitted has no record yet.
    async fn ask_about_message(
        &self,
        session: &SessionRecord,
        delivery: Option<&str>,
        blocks: Vec<String>,
    ) -> Result<Hooked, Refusal> {
        let stored = self.session(&session.launch.session_ref)?;
        let stored = stored.filter(|stored| stored.lineage == session.lineage);
        let session = stored.as_ref().unwrap_or(session);
        let route = self.hook_routes(
            &session.harness,
            &session.session,
            session.launch.scope.clone(),
        );
        let message = Message {
            session: &session.session,
            delivery,
            plan_id: session.plan_identity.as_deref(),
            reduction_owner: session.compaction.as_ref().map(|item| &*item.provider),
            at_ms: self.now(),
        };
        let set = session.accepted_hooks();
        let hooked = ask(&set, route, &self.daemon_upgrade, message, blocks).await?;
        self.check_upgrade_for_hook()?;
        Ok(hooked)
    }

    /// `prompt` after the session's `pre_user` hooks, as one text block.
    pub(in crate::runner) async fn pre_user_prompt(
        &self,
        session: &SessionRecord,
        prompt: String,
        delivery: Option<&str>,
    ) -> Result<Prompt, Refusal> {
        if session.accepted_items().is_empty() {
            return Ok(prompt.into());
        }
        let hooked = self
            .ask_about_message(session, delivery, vec![prompt])
            .await?;
        Ok(Prompt {
            text: hooked.blocks.into_iter().next().unwrap_or_default(),
            changed_by: hooked.changed_by,
        })
    }

    /// The text blocks of a message a person typed into the session's own host, after
    /// the session's `pre_user` hooks. A host plugin can ask before storing the message, which
    /// it may name as `mid`. This method returns blocks to that caller; it does not store or
    /// deduplicate them. Such a message has no send whose record could say who changed it, so
    /// the log does.
    pub(crate) async fn pre_user_typed(
        &self,
        session_ref: &str,
        mid: Option<&str>,
        blocks: Vec<String>,
    ) -> Result<Vec<String>, Refusal> {
        let Some(session) = self.session(session_ref)? else {
            return Ok(blocks);
        };
        if session.accepted_items().is_empty() {
            return Ok(blocks);
        }
        let hooked = self.ask_about_message(&session, None, blocks).await?;
        if !hooked.changed_by.is_empty() {
            tracing::info!(target: "runner", session = %session.session,
                message = mid.unwrap_or("not named yet"), changed_by = ?hooked.changed_by,
                "modules that the user allowed to replaced text of a typed message");
        }
        Ok(hooked.blocks)
    }

    /// Whether a message must not go on when its hooks haven't answered. So it is also when
    /// nobody can say.
    pub(crate) fn message_hook_must_answer(&self, session_ref: &str) -> bool {
        let must = |subscription: &Subscription| {
            subscription.hook == Hook::PreUser
                && subscription.on_unavailable == OnUnavailable::Refuse
        };
        match self.session(session_ref) {
            Ok(session) => session.is_some_and(|session| {
                let items = session.accepted_items().iter();
                items.flat_map(|item| &item.subscriptions).any(must)
            }),
            Err(_) => true,
        }
    }

    fn check_upgrade_for_hook(&self) -> Result<(), Refusal> {
        if self.daemon_upgrade.stopping() {
            return Err(Refusal::new(
                PRE_USER_UNAVAILABLE,
                "the runner is stopping after a daemon upgrade",
                None,
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
