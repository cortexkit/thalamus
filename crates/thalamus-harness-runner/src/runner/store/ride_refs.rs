//! The message a receipt names for a send that went out with a tool result: the stored
//! message that holds the result, by the id `session.read` serves it under.
//!
//! The send often lands before its host has stored that message. Its receipt then names only
//! the call, and the transaction that stores the message adds the id
//! ([`Tx::name_ride_rows`]). An id in a receipt never changes, whatever happens to the
//! message later. A message that an undo or a compaction takes away before it was stored
//! leaves the receipt without one.
//!
//! Builds before this one put the call's key where the id belongs. Those receipts were given
//! out and stay as they are. Nothing has to tell them apart: they have a `ref`, and only a
//! receipt without one is ever filled in.
use super::entry_codec::HeldResults;
use super::*;

impl Tx<'_> {
    /// Whether the session has a send that rode a tool result and names no message yet. It
    /// repeats the condition of its index (`ride_refs.sql`) word for word, which SQLite needs
    /// to use the index.
    pub(crate) const RIDES_WITHOUT_REF: &'static str =
        "SELECT EXISTS(SELECT 1 FROM harness_runner_send INDEXED BY harness_runner_ride_without_ref \
         WHERE session_ref=?1 \
         AND json_extract(record,'$.ordered.tool_result') IS NOT NULL \
         AND json_extract(record,'$.delivered.as')='step' \
         AND json_extract(record,'$.delivered.ref') IS NULL)";
    /// [`Self::RIDES_WITHOUT_REF`], those on the calls of the reply `?2`, each with its call.
    pub(crate) const RIDES_WITHOUT_REF_ON: &'static str =
        "SELECT send_id, json_extract(record,'$.ordered.tool_result.call_key') \
         FROM harness_runner_send INDEXED BY harness_runner_ride_without_ref \
         WHERE session_ref=?1 \
         AND json_extract(record,'$.ordered.tool_result.mid')=?2 \
         AND json_extract(record,'$.ordered.tool_result') IS NOT NULL \
         AND json_extract(record,'$.delivered.as')='step' \
         AND json_extract(record,'$.delivered.ref') IS NULL";

    /// The message `mid` was just stored at `ordinal` of `lineage` and holds the results
    /// `held`: name it in the receipts of the sends that rode on them. A message without a
    /// result reads nothing here, and one of a session where no send waits for its message
    /// reads one index entry.
    pub(super) fn name_ride_rows(
        &self,
        lineage: &str,
        ordinal: u64,
        mid: &str,
        held: &HeldResults<'_>,
    ) -> rusqlite::Result<()> {
        if held.calls.is_empty()
            || !self
                .tx
                .prepare_cached(Self::RIDES_WITHOUT_REF)?
                .query_row([self.session_ref], |row| row.get::<_, bool>(0))?
        {
            return Ok(());
        }
        let reply = if held.own {
            mid.to_owned()
        } else {
            match self.assistant_before(lineage, ordinal)? {
                Some(reply) => reply,
                None => return Ok(()),
            }
        };
        let rides = self
            .tx
            .prepare_cached(Self::RIDES_WITHOUT_REF_ON)?
            .query_map([self.session_ref, &reply], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for (send_id, call_key) in rides {
            // Some hosts' records name the call with its reply, others by its id alone.
            let call = call_key
                .strip_prefix(reply.as_str())
                .and_then(|rest| rest.strip_prefix('/'))
                .unwrap_or(&call_key);
            if !held.calls.contains(&call) {
                continue;
            }
            self.tx
                .prepare_cached(
                    "UPDATE harness_runner_send SET record=json_set(record,'$.delivered.ref',?3)
                     WHERE session_ref=?1 AND send_id=?2
                       AND json_extract(record,'$.delivered.ref') IS NULL",
                )?
                .execute(params![self.session_ref, send_id, mid])?;
            records::written(records::Kind::Send);
            // The send's status answer changed, which its sender hears of.
            self.notice_sends.borrow_mut().insert(send_id);
        }
        Ok(())
    }

    /// Name the message `result` in the receipts of `sends`, which are landing in this
    /// transaction on a result it holds, when `lineage` has it stored already. Otherwise
    /// they stay without a message until it is ([`Self::name_ride_rows`]).
    pub(in crate::runner) fn name_stored_result(
        &self,
        lineage: &str,
        result: &str,
        sends: &mut [crate::runner::SendRecord],
    ) -> rusqlite::Result<()> {
        if self.entry_ordinal(lineage, result)?.is_none() {
            return Ok(());
        }
        for delivered in sends.iter_mut().filter_map(|send| send.delivered.as_mut()) {
            delivered.r#ref = Some(result.to_owned());
        }
        Ok(())
    }
}
