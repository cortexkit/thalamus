//! The model-step boundary of a runner-managed session as the host's system hook sees
//! it: the edits the runner makes itself (sends delivered with a tool result, calls a
//! crash recovery sealed), and the model limits the host reported.

use std::sync::Arc;

use super::*;

#[allow(dead_code)] // The step hook for OpenCode 1's bridge; see `crate::bridge`.
pub struct Steps(pub std::sync::Weak<Runner>);

#[async_trait::async_trait]
impl crate::bridge::shim::StepHook for Steps {
    fn enforces_run_limits(&self) -> bool {
        self.0.strong_count() > 0
    }

    async fn hold(&self, session_ref: &str) -> Result<crate::bridge::shim::View, &'static str> {
        let runner = self.0.upgrade().ok_or("runner_gone")?;
        // A step the person types into the host reaches the model only through here.
        let record: SessionRecord = runner
            .session(session_ref)
            .ok()
            .flatten()
            .ok_or(window::UNREADABLE)?;
        if compaction_unavailable(&record).is_some() {
            return Err(COMPACTION_UNAVAILABLE);
        }
        let edits = runner
            .store
            .snapshot(session_ref, |tx| {
                let record: SessionRecord = tx.session()?.ok_or(rusqlite::Error::InvalidQuery)?;
                let mut edits = tool_result::appends(
                    &tx.window_landings(&record.lineage)?,
                    &record.lineage,
                    tx,
                )?;
                recovery::hide_dropped(&tx.crash_edits()?, &mut edits);
                Ok(edits)
            })
            .map_err(|_| window::UNREADABLE)?;
        let version = if edits.is_empty() {
            0
        } else {
            tool_result::version(&edits)
        };
        Ok((version, Arc::new(edits)))
    }

    fn limits(&self, session_ref: &str, window: Option<u64>, output: Option<u64>) {
        if let Some(runner) = self.0.upgrade() {
            runner
                .model_limits
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert(session_ref.to_owned(), (window, output));
        }
    }
}

/// Why a step or a turn ends before any model call when its plan names a compaction
/// provider and no view from that provider is in place.
pub(crate) const COMPACTION_UNAVAILABLE: &str = "compaction_unavailable";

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
