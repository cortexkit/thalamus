//! The model-step boundary of a runner-managed session as the host's system hook sees
//! it: the edits the runner makes itself (sends delivered with a tool result, calls a
//! crash recovery sealed), and the model limits the host reported.

use std::sync::Arc;

use super::*;

pub struct Steps(pub std::sync::Weak<Runner>);

#[async_trait::async_trait]
impl crate::bridge::shim::StepHook for Steps {
    fn enforces_run_limits(&self) -> bool {
        self.0.strong_count() > 0
    }

    async fn hold(&self, session_ref: &str) -> Result<crate::bridge::shim::View, &'static str> {
        let runner = self.0.upgrade().ok_or("runner_gone")?;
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
