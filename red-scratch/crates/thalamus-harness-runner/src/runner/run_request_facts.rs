use super::*;
use store::run_request_facts::{Facts, RequestLimits};

impl Runner {
    pub fn run_request_facts(&self, reference: &str) -> Result<Option<Facts>, Error> {
        self.store.read(reference, |tx| tx.run_request_facts())
    }

    /// The newest OpenCode run's first-request fact and its last answered limits.
    pub fn opencode_request_guards(
        &self,
        reference: &str,
    ) -> Result<Option<(Facts, RequestLimits)>, Refusal> {
        let guards = self.store.read(reference, |tx| {
            let Some(facts) = tx.run_request_facts()? else {
                return Ok(None);
            };
            let limits = tx.answered_request_limits(&facts)?;
            Ok(Some((facts, limits)))
        })?;
        let Some((facts, answered)) = guards else {
            return Ok(None);
        };
        let limits = if let Some(answered) = answered {
            answered
        } else {
            // An older row may have no kept answer. A cap alone must never
            // turn its legacy final_step bit into a tool dispatch refusal.
            let current = self.step_limits(reference)?;
            let same_run = current["run_id"] == facts.run_id;
            let ended = current["run_id"].is_null();
            RequestLimits {
                final_step: facts.final_step
                    && current["max_steps"].is_u64()
                    && (ended || same_run && current["final_step"] == true),
                output_capped: (same_run || ended && facts.final_step)
                    && current["max_output_tokens"].is_u64(),
            }
        };
        Ok(Some((facts, limits)))
    }

    /// A kept answer from before request guards were stored can be replayed on upgrade.
    /// Fill a missing row only: replay must not re-arm a guard a new user prompt cleared.
    pub(super) fn restore_run_request_facts(
        &self,
        reference: &str,
        route: &str,
        answer: &Value,
    ) -> Result<(), Error> {
        if route != crate::runner::store::entry_codec::opencode2_protocol::SURFACE
            || answer["report"]["run_id"].as_str().is_none()
            || self.run_request_facts(reference)?.is_some()
        {
            return Ok(());
        }
        self.store.write(reference, |tx| {
            if tx.run_request_facts()?.is_none() {
                tx.keep_run_request_facts(answer, self.now())?;
            }
            Ok(())
        })
    }
}
