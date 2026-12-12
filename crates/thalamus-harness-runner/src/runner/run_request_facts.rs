use super::*;

impl Runner {
    pub(crate) fn run_request_facts(
        &self,
        reference: &str,
    ) -> Result<Option<store::run_request_facts::Facts>, Error> {
        self.store.read(reference, |tx| tx.run_request_facts())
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
