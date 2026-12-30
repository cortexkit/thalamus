//! The Setup a runner sends its compaction provider when it starts serving a session
//! (contract S1-S3): no content, only the session's model and limits, the rules its
//! route imposes, the ride causes it can detect (the events that make a step ask the
//! provider for a view before its request: see `rides`), the page ceilings its reads
//! get, the view it applies and the newest entry.
//!
//! Rule ids such as W5.4 or RD2 name rules of the compaction contract; the `neutral`
//! module's doc says where they are defined.
//!
//! A refused Setup never undoes a view: a session already rendering with a view keeps
//! it and calls Setup again at its next trigger. A session with no view never runs
//! unmanaged: `runner::steps::compaction_unavailable` ends its turn before any model
//! call with `compaction_unavailable`, and the next send tries Setup again.

use cortexkit_role_compaction::read::Cursor;
use cortexkit_role_compaction::rules::ProviderRules;
use cortexkit_role_compaction::setup::{ModelRef, SetupRequest};
use cortexkit_role_compaction::view::AppliedView;

use super::rides::detects;

/// What a session runs under, from its plan and the host's model limits.
#[derive(Clone, Debug)]
pub struct Session<'a> {
    pub preset: &'a str,
    pub model: &'a ModelRef,
    pub preserved_reasoning: Option<bool>,
    pub context_window: u64,
    pub output_reserve: u64,
    /// Whether the runner can prove the session's prompt cache expired, so Setup lists
    /// `cache_expired` ([`super::rides::detects`]).
    pub detects_cache_expiry: bool,
    /// Whether the host names each request's account before its step, so Setup lists
    /// `account_change` ([`super::rides::detects`]).
    pub detects_account_change: bool,
    /// The harness the provider binds for sessions it creates for this session's work,
    /// such as summarizer children (`child_harness`). Sent only when the session's
    /// own host can't create sessions; `None` leaves them on the session's own harness.
    pub child_harness: Option<&'a str>,
    /// Whether the session's host compacts by itself when a session gets full, so that the
    /// person can leave it to the host (`host_can_compact`).
    pub host_can_compact: bool,
    /// The session's signed floor, for a provider that declared
    /// `compaction-signed-floor/v1`; `None` for every other provider and for a session
    /// without a floor.
    pub signed_floor: Option<cortexkit_role_compaction::SignedFloor>,
}

pub fn request(
    session: &Session<'_>,
    applied_view: Option<AppliedView>,
    newest: Option<Cursor>,
    now_ms: u64,
) -> SetupRequest {
    let mut request = SetupRequest::new(
        session.preset,
        session.model.clone(),
        session.context_window,
        session.output_reserve,
        rules(&session.model.model, session.preserved_reasoning),
        detects(session.detects_cache_expiry, session.detects_account_change),
        now_ms,
    );
    if let Some(view) = applied_view {
        request = request.with_applied_view(view);
    }
    if let Some(harness) = session.child_harness {
        request = request.with_child_harness(harness);
    }
    if session.host_can_compact {
        request = request.with_host_can_compact(true);
    }
    if let Some(newest) = newest {
        request = request.with_newest(newest);
    }
    if let Some(floor) = &session.signed_floor {
        request = request.with_signed_floor(floor.clone(), true);
    }
    // The page ceilings a read `after` an ordinal gets, stated so the provider knows a
    // page may end early and continues from `next_after`. No cap on named reads and no
    // window budget is stated: this runner applies neither.
    request = request.with_limits(super::read::page_limits());
    // Opt in to anchored views (`view_anchor`): a provider then puts `built_through`
    // and `new_signed` in its views and their checksums only for a runner that says it
    // can verify them. This runner can: a view's checksum is checked with both members
    // (`View::verify` in `views::Views::accept_from`), and a view that says `new_signed:
    // "strip"` is planned through the view library's `render::plan_view` (`views::fits`,
    // `plan::host_plan`), from view library 0.1.8 on, as the flag requires.
    request.with_view_anchor(true)
}

/// The rules a model's route imposes on a view. Our runners can't tell whether an
/// auth plugin chains requests, so they never
/// override `history_edit_cost` to `full_resend`.
pub fn rules(model: &str, preserved_reasoning: Option<bool>) -> ProviderRules {
    cortexkit_compaction_view::rules::for_model(model, preserved_reasoning)
}

#[cfg(test)]
mod tests;
