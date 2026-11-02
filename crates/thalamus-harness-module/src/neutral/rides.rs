//! When a step asks its compaction provider for a view first (contract W5.3, RD1-RD6).
//!
//! Rule ids such as W5.4 or RD2 name rules of the compaction contract; the `neutral`
//! module's doc says where they are defined.
//!
//! Before a model request that rewrites the provider's prompt cache anyway, or that
//! would not fit the model's usable window, the runner calls `compaction.ride` with every
//! cause that applies and waits up to a deadline. The causes are decided here from what
//! the runner knows about its own requests.

use cortexkit_role_compaction::ride::RideCause;
use cortexkit_role_compaction::setup::ModelRef;

/// How long a step waits for a ride's answer when the cache's state is known.
pub const DEADLINE_MS: u64 = 15_000;
/// How long it waits when the runner can't know whether the cache is warm (RD3): the
/// provider may first have to read the transcript.
pub const COLD_DEADLINE_MS: u64 = 60_000;

/// The causes our runners can detect, which the session's compaction Setup lists (RD5). They see every request
/// they send, its model, its system text and tools and its size, and the routing relay
/// sees the account an auth plugin asked for. They can't see an auth plugin restart an
/// OpenAI request chain, and they don't set a service tier, so `chain_reset` and
/// `tier_change` are unknown to the provider, never "didn't happen".
pub const DETECTS: [RideCause; 5] = [
    RideCause::CacheExpired,
    RideCause::ModelChange,
    RideCause::AccountChange,
    RideCause::SurfaceChange,
    RideCause::OverLimit,
];

/// What the runner knows before a step's request.
#[derive(Clone, Debug)]
pub struct Before<'a> {
    pub now_ms: u64,
    /// When the session's previous request was sent (keep-warm requests count), from
    /// the runner's own durable record; `None` when it has no record, such as after a
    /// restart that lost it.
    pub last_sent_ms: Option<u64>,
    /// The cache lifetime the runner requested.
    pub cache_ttl_ms: u64,
    pub model: &'a ModelRef,
    /// The model of the previous request, `None` before the first. A one-step fallback
    /// to another model is not recorded here (RD6).
    pub previous_model: Option<&'a ModelRef>,
    /// Digests of the system text and tool definitions the request uses and the
    /// previous one used.
    pub surface: &'a str,
    pub previous_surface: Option<&'a str>,
    /// The routing relay answered with a different account than the previous request's.
    pub account_changed: bool,
    /// The runner's estimate of the request, and the model's usable window
    /// (`context_window - output_reserve`).
    pub request_tokens: u64,
    pub usable_tokens: u64,
}

/// The ride a step makes, or `None` when the request neither rewrites the cache nor
/// would exceed the window.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Ride {
    pub causes: Vec<RideCause>,
    pub deadline_ms: u64,
    /// Set with `over_limit`: the estimate the provider is told.
    pub request_tokens: Option<u64>,
}

pub fn ride(before: &Before<'_>) -> Option<Ride> {
    let mut causes = Vec::new();
    // A session's first request has no cache to keep, so it rides only when it would
    // not fit; after that, an unknown last request means the cache may be cold.
    let first = before.previous_model.is_none() && before.last_sent_ms.is_none();
    let cold_unknown = !first && before.last_sent_ms.is_none();
    let expired = before
        .last_sent_ms
        .is_some_and(|sent| before.now_ms.saturating_sub(sent) > before.cache_ttl_ms);
    if expired || cold_unknown {
        causes.push(RideCause::CacheExpired);
    }
    if before
        .previous_model
        .is_some_and(|previous| !same_model(previous, before.model))
    {
        causes.push(RideCause::ModelChange);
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
    let over = before.request_tokens > before.usable_tokens;
    if over {
        causes.push(RideCause::OverLimit);
    }
    if causes.is_empty() {
        return None;
    }
    Some(Ride {
        causes,
        deadline_ms: if cold_unknown {
            COLD_DEADLINE_MS
        } else {
            DEADLINE_MS
        },
        request_tokens: over.then_some(before.request_tokens),
    })
}

/// Whether two requests use the same model. A service tier is left out: our runners
/// don't set one, and a change of it is `tier_change`, which they don't detect.
fn same_model(a: &ModelRef, b: &ModelRef) -> bool {
    a.provider == b.provider && a.model == b.model && a.variant == b.variant
}

#[cfg(test)]
mod tests;
