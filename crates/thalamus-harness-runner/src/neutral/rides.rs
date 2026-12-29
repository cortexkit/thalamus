//! When a step asks its compaction provider for a view first (contract W5.3, RD1-RD6).
//!
//! Rule ids such as W5.4 or RD2 name rules of the compaction contract; the `neutral`
//! module's doc says where they are defined.
//!
//! Before a model request that rewrites the provider's prompt cache anyway, or that
//! follows a model provider's length refusal no view has answered yet, the runner calls
//! `compaction.ride` with every cause that applies and waits up to a deadline. The causes
//! are decided here from what the runner knows about its own requests.
//!
//! The runner's own estimate of a request's size never decides a ride (compaction
//! contract RD4): it has no exact count, so `over_limit` is ridden only on the model
//! provider's own refusal, with the count the provider stated.

use cortexkit_role_compaction::ride::RideCause;
use cortexkit_role_compaction::setup::ModelRef;

/// How long a step waits for a ride's answer.
pub const DEADLINE_MS: u64 = 15_000;

/// How long the ride sent right after a model provider's length refusal may take. The
/// run that was refused has already ended, so nothing waits on it.
pub const REFUSAL_DEADLINE_MS: u64 = 30_000;

/// The causes our runners can always detect, which every session's compaction Setup
/// lists. The compaction contract has a runner list only causes it detects, and a provider
/// treat any other cause as unknown, never as "didn't happen". Our runners see every
/// request they send, its model, its system text and tools and its size. They leave out:
/// - `cache_expired`, except where [`detects`] adds it: the auth plugin, not the runner,
///   decides how long a prompt cache lives and may keep it warm, so only the plugin's own
///   reports say when it's gone. Where the plugin reads the session's cache policy and
///   reports every cache touch, warms included (`runner::cache_policy`, for a provider
///   the configuration lists), the runner keeps that clock and can prove expiry (RD3).
///   Anywhere else a guess would cost the provider a full rewrite of the history it
///   would otherwise keep cached.
/// - `chain_reset`: the runner can't see an auth plugin restart an OpenAI request chain.
/// - `account_change`: on most hosts the runner doesn't know the account that will
///   serve a request when it plans that request's history. Claude Code's gateway does:
///   it asks routing for the account before the step, so its sessions list it.
pub const DETECTS: [RideCause; 5] = [
    RideCause::ModelChange,
    RideCause::EffortChange,
    RideCause::TierChange,
    RideCause::SurfaceChange,
    RideCause::OverLimit,
];

/// The causes a session's Setup lists: [`DETECTS`], with `cache_expired` first when
/// `cache_expiry` says the session's auth plugin reports its cache touches to the runner,
/// so the runner's clock can prove expiry (the compaction contract's rule RD5), and
/// `account_change` last when `account_change` says the host names each request's
/// account before its step.
pub fn detects(cache_expiry: bool, account_change: bool) -> Vec<RideCause> {
    let mut causes = Vec::with_capacity(DETECTS.len() + 2);
    if cache_expiry {
        causes.push(RideCause::CacheExpired);
    }
    causes.extend(DETECTS);
    if account_change {
        causes.push(RideCause::AccountChange);
    }
    causes
}

/// Request thinking mode, independent of the selected effort level.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ThinkingMode {
    None,
    On,
    Adaptive,
    Enabled,
    Disabled,
}

impl ThinkingMode {
    pub(crate) fn from_level(level: Option<&str>) -> Self {
        match level {
            // OpenCode's default variant supplies no effort, like an omitted variant.
            None | Some("off" | "default" | "none") => Self::None,
            Some(_) => Self::On,
        }
    }
}

/// What the runner knows before a step's request.
#[derive(Clone, Debug)]
pub struct Before<'a> {
    pub now_ms: u64,
    /// The runner's own clock proves the provider's prompt cache expired by `now_ms`
    /// (RD3): it holds a cache touch for the session since it started, the newest one
    /// states a lifetime, and that lifetime has passed. Never set without such a touch,
    /// for an `implicit` one, or where Setup doesn't list `cache_expired`.
    pub cache_expired: bool,
    pub model: &'a ModelRef,
    /// The model of the previous request, `None` before the first. A one-step fallback
    /// to another model is not recorded here (RD6).
    pub previous_model: Option<&'a ModelRef>,
    /// Only a known pair proves a thinking-mode change.
    pub(crate) thinking_modes: Option<(ThinkingMode, ThinkingMode)>,
    /// The catalog fact frozen for this request's run.
    pub(crate) effort_change_cache: Option<bool>,
    /// Digests of the system text and tool definitions the request uses and the
    /// previous one used.
    pub surface: &'a str,
    pub previous_surface: Option<&'a str>,
    /// The routing relay answered with a different account than the previous request's.
    pub account_changed: bool,
    /// The runner's estimate of the request, and the model's usable window
    /// (`context_window - output_reserve`). They only inform (a ride's log line): no
    /// estimate decides a ride.
    pub request_tokens: u64,
    pub usable_tokens: u64,
    /// The model provider refused one of the session's requests as too long, no view has
    /// applied since, and this request is the one that rides on that refusal again
    /// (`over_limit`), with the provider's own count when it stated one.
    pub refused: Option<Refused>,
    /// The step is being planned a second time, over the whole transcript: its first
    /// plan, over the window after the applied view's cut, couldn't be used (the view
    /// stopped fitting, or a pending first view didn't apply). Only the log of a ride
    /// reads it, to say which plan its estimate came from.
    pub replanned: bool,
}

/// A model provider's length refusal a request rides on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Refused {
    /// The request's size the provider stated, `None` when it stated none.
    pub request_tokens: Option<u64>,
}

/// The ride a step makes, or `None` when the request neither rewrites the cache nor
/// follows a length refusal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Ride {
    pub causes: Vec<RideCause>,
    pub deadline_ms: u64,
    /// Set with `over_limit` when the model provider stated the refused request's size:
    /// that count, never the runner's estimate.
    pub request_tokens: Option<u64>,
}

pub fn ride(before: &Before<'_>) -> Option<Ride> {
    let mut causes = Vec::new();
    if before.cache_expired {
        causes.push(RideCause::CacheExpired);
    }
    if let Some(previous) = before.previous_model {
        if let Some(cause) = model_or_effort_change(
            previous,
            before.model,
            before.thinking_modes,
            before.effort_change_cache,
        ) {
            causes.push(cause);
        }
        if tier_changed(previous, before.model) {
            causes.push(RideCause::TierChange);
        }
    }
    if before.account_changed {
        causes.push(RideCause::AccountChange);
    }
    if before
        .previous_surface
        .is_some_and(|previous| previous != before.surface)
    {
        causes.push(RideCause::SurfaceChange);
    }
    if before.refused.is_some() {
        causes.push(RideCause::OverLimit);
    }
    if causes.is_empty() {
        return None;
    }
    Some(Ride {
        causes,
        deadline_ms: DEADLINE_MS,
        request_tokens: before.refused.and_then(|refused| refused.request_tokens),
    })
}

/// A pending plan and the cost preview need only one reason to rebuild. A ride
/// lists the priority change separately, even if the model also changed.
pub(crate) fn selection_change(
    previous: &ModelRef,
    next: &ModelRef,
    thinking_modes: Option<(ThinkingMode, ThinkingMode)>,
    effort_change_cache: Option<bool>,
) -> Option<RideCause> {
    model_or_effort_change(previous, next, thinking_modes, effort_change_cache)
        .or_else(|| tier_changed(previous, next).then_some(RideCause::TierChange))
}

fn tier_changed(previous: &ModelRef, next: &ModelRef) -> bool {
    fn tier(model: &ModelRef) -> &str {
        model.service_tier.as_deref().unwrap_or("standard")
    }
    tier(previous) != tier(next)
}

fn model_or_effort_change(
    previous: &ModelRef,
    next: &ModelRef,
    thinking_modes: Option<(ThinkingMode, ThinkingMode)>,
    effort_change_cache: Option<bool>,
) -> Option<RideCause> {
    if !same_model(previous, next) {
        Some(RideCause::ModelChange)
    } else if thinking_modes.is_some_and(|(previous, next)| previous != next)
        || (previous.variant != next.variant && effort_change_cache != Some(true))
    {
        Some(RideCause::EffortChange)
    } else {
        None
    }
}

/// Effort and service tier can change without switching to another model.
fn same_model(a: &ModelRef, b: &ModelRef) -> bool {
    a.provider == b.provider && a.model == b.model
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod step_deadline_tests {
    /// The deadline each host's extension gives the module's step answer, read from its
    /// source: the extensions ship as their TypeScript sources, so this is where the two sides meet.
    fn host_deadline_ms(source: &str, name: &str) -> u64 {
        let line = source
            .lines()
            .find(|line| line.contains(&format!("const {name} =")))
            .unwrap_or_else(|| panic!("{name} not found"));
        line.split('=')
            .nth(1)
            .unwrap()
            .trim()
            .trim_end_matches(';')
            .replace('_', "")
            .parse()
            .unwrap()
    }

    /// A step may wait on the provider's Setup answer and then on a ride's answer, each
    /// within the module's own bound, and maps the transcript besides. A host that gave up
    /// sooner would refuse a step the module was still allowed to finish, so each host's
    /// deadline must exceed both waits with room for the module's own work.
    #[test]
    fn hosts_wait_longer_than_a_step_may_take() {
        let waits = super::super::provider::ANSWER_DEADLINE.as_millis() as u64 + super::DEADLINE_MS;
        let room = 5_000;
        for (host, source, name) in [
            (
                "OpenCode 2",
                include_str!("../../../../opencode2-plugin/thalamus/index.ts"),
                "STEP_MS",
            ),
            (
                "Pi",
                include_str!("../../../../pi-extension/thalamus/head/step.ts"),
                "STEP_DEADLINE_MS",
            ),
        ] {
            let deadline = host_deadline_ms(source, name);
            assert!(
                deadline >= waits + room,
                "{host}'s step deadline {deadline} ms leaves no room past the module's {waits} ms of provider waits"
            );
        }
    }
}
