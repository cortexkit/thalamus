//! Proof of the format negotiated for one attempted dispatch. The older writer
//! neither knows nor updates the proof, so matching the whole attempt is required.

use super::*;
use crate::native_tools::result_intake::Format;
use crate::sqlite_integer::sql_i64;

pub(in crate::runner) struct ResultDispatch<'a> {
    pub incarnation: &'a str,
    pub dispatches: u64,
    pub provider_key: &'a str,
}

impl Tx<'_> {
    pub(in crate::runner) fn record_result_dispatch(
        &mut self,
        key: &str,
        module: &str,
        pin: &str,
        attempt: ResultDispatch<'_>,
        format: Format,
        at: u64,
    ) -> rusqlite::Result<()> {
        let changed = self.tx.execute(
            "INSERT INTO harness_runner_tool_result
              (session_ref,call_key,result_format,incarnation,dispatches,provider_key)
             SELECT session_ref,call_key,?3,incarnation,dispatches,provider_key
             FROM harness_runner_tool_call
             WHERE session_ref=?1 AND call_key=?2 AND incarnation=?4 AND dispatches=?5
               AND provider_key=?6 AND provider=?7 AND schema_pin=?8 AND state='dispatched'
             ON CONFLICT(session_ref,call_key) DO UPDATE SET
               result_format=excluded.result_format, incarnation=excluded.incarnation,
               dispatches=excluded.dispatches, provider_key=excluded.provider_key",
            params![
                self.session_ref,
                key,
                format.as_str(),
                attempt.incarnation,
                sql_i64(attempt.dispatches)?,
                attempt.provider_key,
                module,
                pin
            ],
        )?;
        if changed != 1 {
            return Err(rusqlite::Error::InvalidQuery);
        }
        // The existing dispatch fact and the format proof must commit together,
        // before polling the provider request for the first time.
        self.record_timed_call_dispatch(key, module, pin, at)
    }

    pub(in crate::runner) fn result_dispatch_format(
        &self,
        key: &str,
        attempt: ResultDispatch<'_>,
    ) -> rusqlite::Result<Format> {
        let format: Option<String> = self.tx.query_row(
            "SELECT result_format FROM harness_runner_tool_result
             WHERE session_ref=?1 AND call_key=?2 AND incarnation=?3 AND dispatches=?4 AND provider_key=?5",
            params![self.session_ref, key, attempt.incarnation, sql_i64(attempt.dispatches)?, attempt.provider_key],
            |row| row.get(0),
        ).optional()?;
        Ok(Format::from_stored(format.as_deref()))
    }

    pub(in crate::runner) fn forget_result_dispatch(&self, key: &str) -> rusqlite::Result<()> {
        self.tx.execute(
            "DELETE FROM harness_runner_tool_result WHERE session_ref=?1 AND call_key=?2 AND lines_omitted IS NULL",
            params![self.session_ref, key],
        )?;
        self.tx.execute(
            "UPDATE harness_runner_tool_result
             SET result_format=NULL,incarnation=NULL,dispatches=NULL,provider_key=NULL
             WHERE session_ref=?1 AND call_key=?2 AND result_format IS NOT NULL",
            params![self.session_ref, key],
        )?;
        Ok(())
    }
}
