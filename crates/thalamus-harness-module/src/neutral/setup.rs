//! The Setup a runner sends its compaction provider when it starts serving a session
//! (contract S1-S3): no content, only the session's model and limits, the rules its
//! route imposes, the ride causes it can detect (the events that make a step ask the
//! provider for a view before its request: see `rides`), the view it applies and the
//! newest entry.
//!
//! Rule ids such as W5.4 or RD2 name rules of the compaction contract; the `neutral`
//! module's doc says where they are defined.
//!
//! A refused Setup never undoes a view: a session already rendering with a view keeps
//! it and calls Setup again at its next trigger, and only a session with no view runs
//! without compaction until then.

use ck_contract_draft::read::Cursor;
use ck_contract_draft::rules::ProviderRules;
use ck_contract_draft::setup::{ModelRef, SetupRequest};
use ck_contract_draft::view::AppliedView;

use super::rides::DETECTS;

/// What a session runs under, from its plan and the host's model limits.
#[derive(Clone, Debug)]
pub struct Session<'a> {
    pub preset: &'a str,
    pub model: &'a ModelRef,
    pub context_window: u64,
    pub output_reserve: u64,
}

pub fn request(
    session: &Session<'_>,
    applied_view: Option<AppliedView>,
    newest: Option<Cursor>,
    now_ms: u64,
) -> SetupRequest {
    SetupRequest {
        preset: session.preset.to_owned(),
        model: session.model.clone(),
        context_window: session.context_window,
        output_reserve: session.output_reserve,
        rules: rules(session.model),
        detects: DETECTS.to_vec(),
        applied_view,
        newest,
        now: now_ms,
    }
}

/// The rules a model's route imposes on a view: the view library's defaults for the
/// model. Our runners can't tell whether an auth plugin chains requests, so they never
/// override `history_edit_cost` to `full_resend`.
pub fn rules(model: &ModelRef) -> ProviderRules {
    compaction_view::rules::defaults(&model.model)
}

#[cfg(test)]
mod tests;
