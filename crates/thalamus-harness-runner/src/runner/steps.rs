//! Run errors for steps blocked by compaction, and the internal retry signal for a
//! temporarily unavailable dependency.

use super::*;

/// A step could not use a compaction view required by its plan.
pub const COMPACTION_UNAVAILABLE: &str = "compaction_unavailable";

/// Whether `code` is a refusal that kept the run's model request from ever going out, so
/// the run ends with it whatever the host made of the refused request.
pub(crate) fn never_sent(code: &str) -> bool {
    matches!(
        code,
        COMPACTION_UNAVAILABLE
            | super::catalog_trust::CATALOG_WITHDRAWN
            | super::catalog_trust::CATALOG_UNCHECKED
    )
}

/// An internal result for a model step or tool call that needs a temporarily unavailable
/// module. The held OpenCode 2 and Pi plugin endpoints can return HTTP 503 with it so
/// the plugin can retry. It is not a runner contract refusal code.
pub const RECOVERING: &str = "recovering";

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

/// Build the run error for a run whose model step was refused `compaction_unavailable`
/// and never sent: the session's compaction provider may well have a view, but the step
/// couldn't be rendered from it. `why` is the refusal's own reason when the runner still
/// holds it (it is kept in memory only, so a restarted runner has none), appended to
/// the message. `None` when the session's plan names no compaction provider.
pub(crate) fn compaction_step_refused(
    session: &SessionRecord,
    why: Option<&str>,
) -> Option<cortexkit_role_llm_runner::run::RunError> {
    let provider = &session.compaction.as_ref()?.provider;
    let mut message = format!(
        "a model step couldn't be rendered from the session's compaction view ({provider})"
    );
    if let Some(why) = why.filter(|why| !why.is_empty()) {
        message.push_str(": ");
        message.push_str(why);
    }
    let mut error = cortexkit_role_llm_runner::run::RunError::new(
        "compaction",
        message,
        COMPACTION_UNAVAILABLE,
    );
    error.provider = Some(provider.clone());
    Some(error)
}
