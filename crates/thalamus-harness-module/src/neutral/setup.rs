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
use ck_contract_draft::rules::{EditCost, ProviderRules, SignedParts};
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

/// The rules a model's route imposes on a view.
///
/// The contract (PR1) wants these defaults to come from the view library, so no runner
/// keeps its own table; until the library has them, this is the smallest version of
/// that table. Anthropic thinking on the current families binds signed parts to the
/// history before them (PR2); Gemini's rule is unmeasured, so it constrains nothing and
/// the provider never replaces a sealed part anyway (PR5). Edits cost a re-read from
/// the first changed byte: our runners can't tell whether an auth plugin chains
/// requests (PR4).
pub fn rules(model: &ModelRef) -> ProviderRules {
    let bound = model.provider == "anthropic"
        && [
            "claude-opus-5-5",
            "claude-sonnet-5-5",
            "claude-fable-5-1",
            "claude-haiku-5-5",
        ]
        .iter()
        .any(|family| model.model.starts_with(family));
    ProviderRules {
        signed_parts: if bound {
            SignedParts::Bound
        } else {
            SignedParts::None
        },
        history_edit_cost: EditCost::Suffix,
    }
}

#[cfg(test)]
mod tests;
