//! Proof of the format negotiated for one attempted dispatch. The older writer
//! neither knows nor updates the proof, so matching the whole attempt is required.

use super::*;
use crate::native_tools::result_intake::Format;
use crate::sqlite_integer::sql_i64;
use cortexkit_role_llm_runner::tool_result_limit::ResultCut;
use std::collections::BTreeMap;

fn cut_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<ResultCut> {
    cut_from_row_at(row, 0)
}

fn cut_from_row_at(row: &rusqlite::Row<'_>, at: usize) -> rusqlite::Result<ResultCut> {
    let count = |index: usize| -> rusqlite::Result<usize> {
        usize::try_from(row.get::<_, i64>(index)?)
            .map_err(|_| rusqlite::Error::IntegralValueOutOfRange(index, i64::MIN))
    };
    Ok(ResultCut::new(count(at)?, count(at + 1)?))
}

pub(in crate::runner) struct ResultDispatch<'a> {
    pub incarnation: &'a str,
    pub dispatches: u64,
    pub provider_key: &'a str,
}

impl Tx<'_> {
    /// Only the first dispatch may reserve a host result slot. No counts are
    /// visible until that dispatch settles and the journal confirms the result.
    pub(in crate::runner) fn reserve_result_part(
        &self,
        slot: &crate::runner::ResultJoin,
    ) -> rusqlite::Result<()> {
        self.tx.execute(
            "INSERT INTO harness_runner_tool_result(session_ref,call_key,result_mid,result_part)
             VALUES (?1,?2,?3,?4)",
            params![self.session_ref, slot.call_key, slot.mid, slot.part],
        )?;
        Ok(())
    }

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

    /// Record what the runner's cut left out of call `key`'s answer, in the write that
    /// settles the call. The first applied answer owns the counts: a row that already
    /// holds counts is never changed.
    pub(in crate::runner) fn record_result_cut(
        &self,
        key: &str,
        cut: ResultCut,
    ) -> rusqlite::Result<()> {
        self.tx.execute(
            "INSERT INTO harness_runner_tool_result(session_ref,call_key,lines_omitted,bytes_omitted)
             VALUES (?1,?2,?3,?4)
             ON CONFLICT(session_ref,call_key) DO UPDATE SET
               lines_omitted=excluded.lines_omitted, bytes_omitted=excluded.bytes_omitted
             WHERE harness_runner_tool_result.lines_omitted IS NULL",
            params![
                self.session_ref,
                key,
                sql_i64(cut.lines_omitted as u64)?,
                sql_i64(cut.bytes_omitted as u64)?
            ],
        )?;
        Ok(())
    }

    /// A new record for call `key` starts without counts: a cut kept for an earlier call
    /// under the same key (its record pruned, or written before a rollback) is not this
    /// call's.
    pub(in crate::runner) fn forget_result_cut(&self, key: &str) -> rusqlite::Result<()> {
        self.tx.execute(
            "DELETE FROM harness_runner_tool_result WHERE session_ref=?1 AND call_key=?2",
            params![self.session_ref, key],
        )?;
        Ok(())
    }

    /// The counts recorded for call `key`, by its durable key.
    pub(in crate::runner) fn result_cut(&self, key: &str) -> rusqlite::Result<Option<ResultCut>> {
        self.tx
            .query_row(
                "SELECT lines_omitted,bytes_omitted FROM harness_runner_tool_result
                 WHERE session_ref=?1 AND call_key=?2 AND lines_omitted IS NOT NULL",
                params![self.session_ref, key],
                cut_from_row,
            )
            .optional()
    }

    /// Bind call `key`'s counts to the stored message `mid` and display part `part` that
    /// hold its result, as the host's intake proved them. A row already bound keeps its
    /// first binding; a call with no counts gets no row.
    pub(in crate::runner) fn bind_result_part(
        &self,
        key: &str,
        mid: &str,
        part: &str,
    ) -> rusqlite::Result<bool> {
        Ok(self.tx.execute(
            "UPDATE harness_runner_tool_result SET result_mid=?3, result_part=?4
             WHERE session_ref=?1 AND call_key=?2 AND lines_omitted IS NOT NULL
               AND result_mid IS NULL",
            params![self.session_ref, key, mid, part],
        )? == 1)
    }

    /// The stored message and display part call `key`'s counts are bound to: `None` for a
    /// call with no counts, `Some(None)` for counts not bound yet.
    pub(in crate::runner) fn result_binding(
        &self,
        key: &str,
    ) -> rusqlite::Result<Option<Option<(String, String)>>> {
        self.tx
            .query_row(
                "SELECT result_mid,result_part FROM harness_runner_tool_result
                 WHERE session_ref=?1 AND call_key=?2 AND lines_omitted IS NOT NULL",
                params![self.session_ref, key],
                |row| {
                    let mid: Option<String> = row.get(0)?;
                    let part: Option<String> = row.get(1)?;
                    Ok(mid.zip(part))
                },
            )
            .optional()
    }

    /// Call `key` turned out to have two stored results claiming it, so neither may show
    /// its counts: drop the counts and their binding, keeping only a format proof a late
    /// reply still needs. With no counts left, nothing can bind the call again.
    pub(in crate::runner) fn withdraw_result_cut(&self, key: &str) -> rusqlite::Result<()> {
        self.tx.execute(
            "DELETE FROM harness_runner_tool_result
             WHERE session_ref=?1 AND call_key=?2 AND result_format IS NULL",
            params![self.session_ref, key],
        )?;
        self.tx.execute(
            "UPDATE harness_runner_tool_result
             SET lines_omitted=NULL,bytes_omitted=NULL,result_mid=NULL,result_part=NULL
             WHERE session_ref=?1 AND call_key=?2",
            params![self.session_ref, key],
        )?;
        Ok(())
    }

    /// The counts bound to the results message `mid` holds, by display part key. One
    /// indexed lookup per message; a part bound twice is ambiguous and gets none.
    pub(in crate::runner) fn result_cuts_in(
        &self,
        mid: &str,
        codec: &dyn entry_codec::EntryCodec,
        message: &Value,
    ) -> rusqlite::Result<BTreeMap<String, ResultCut>> {
        let mut query = self.tx.prepare_cached(
            "SELECT result_part,lines_omitted,bytes_omitted,call_key FROM harness_runner_tool_result
             INDEXED BY harness_runner_tool_result_by_part
             WHERE session_ref=?1 AND result_mid=?2 AND lines_omitted IS NOT NULL",
        )?;
        let rows = query.query_map(params![self.session_ref, mid], |row| {
            let part = row.get::<_, String>(0)?;
            let key: String = row.get(3)?;
            let confirmed = codec.confirms_result(message, &part, &key);
            Ok((part, confirmed, cut_from_row_at(row, 1)?))
        })?;
        let mut found = BTreeMap::new();
        let mut ambiguous = Vec::new();
        for row in rows {
            let (part, confirmed, cut) = row?;
            if !confirmed || found.insert(part.clone(), cut).is_some() {
                ambiguous.push(part);
            }
        }
        for part in ambiguous {
            found.remove(&part);
        }
        Ok(found)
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
