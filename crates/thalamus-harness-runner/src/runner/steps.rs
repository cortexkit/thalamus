//! Run errors for steps blocked by compaction, and the internal retry signal for a
//! temporarily unavailable dependency.

use super::*;

/// A step could not use a compaction view required by its plan.
pub(crate) const COMPACTION_UNAVAILABLE: &str = "compaction_unavailable";

/// An internal result for a model step or tool call that needs a temporarily unavailable
/// module. The held OpenCode 2 and Pi plugin endpoints can return HTTP 503 with it so
/// the plugin can retry. It is not a runner contract refusal code.
pub(crate) const RECOVERING: &str = "recovering";

/// Build the run error for a configured compaction provider. Callers use it when the
/// host cannot apply compaction or a step could not obtain a usable view. Refusing the
/// step avoids sending unmanaged history to the model. This does not retry the send.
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
