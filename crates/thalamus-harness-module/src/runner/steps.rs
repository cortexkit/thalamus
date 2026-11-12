//! Why a step or a turn ends before any model call when its plan's compaction provider
//! has no view in place.

use super::*;

/// Why a step or a turn ends before any model call when its plan names a compaction
/// provider and no view from that provider is in place.
pub(crate) const COMPACTION_UNAVAILABLE: &str = "compaction_unavailable";

/// An internal result for a model step or a tool call that needs a module which is only
/// away. A host whose turns survive a restart answers its plugin HTTP 503 with it, so the
/// plugin asks again; nothing is stored for the request. It is never sent as a runner
/// contract refusal code.
pub(crate) const RECOVERING: &str = "recovering";

/// The run error a session's turn ends with instead of reaching the model, if its plan
/// names a compaction provider and the provider manages no view of it: its Setup was
/// refused or unanswered and no view is applied (compaction contract W1.3a), or the
/// session's host can't render a view at all. Sending the host's whole history
/// unmanaged could cost a moved session millions of tokens, so such a turn never runs:
/// it ends `compaction_unavailable`, and the next send tries again.
pub(crate) fn compaction_unavailable(
    session: &SessionRecord,
) -> Option<cortexkit_role_llm_runner::run::RunError> {
    let provider = &session.compaction.as_ref()?.provider;
    let mut error = cortexkit_role_llm_runner::run::RunError::new(
        "compaction",
        format!("no compaction view from {provider}"),
        COMPACTION_UNAVAILABLE,
    );
    error.provider = Some(provider.clone());
    Some(error)
}
