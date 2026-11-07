//! The runner's side of the durable records of the plan tool calls a host plugin runs in
//! the module (`head_tools`, [`store::tool_call_records`]).
use super::*;
use store::entry_codec::{CallState as HostCallState, EntryCodec};
use store::tool_call_records::ToolCallRecord;

/// A finished host message was stored now: the calls whose results it holds no longer
/// need their outcomes kept ([`store::Tx::tombstone_tool_calls`]). OpenCode 2 keeps a
/// call's result in the assistant message's tool part, under the call's key; Pi keeps it
/// in a `toolResult` entry of its own, which names only the model's call id.
pub(super) fn results_stored(
    tx: &store::Tx<'_>,
    codec: &dyn EntryCodec,
    message: &Value,
    now: u64,
) -> rusqlite::Result<()> {
    let keys: Vec<String> = codec
        .tool_calls(message)
        .into_iter()
        .filter(|call| matches!(call.state, HostCallState::Completed | HostCallState::Failed))
        .filter_map(|call| call.call_key)
        .collect();
    let pi_result = call_identity::is_pi_entry(message)
        && message["type"] == "message"
        && message["message"]["role"] == "toolResult";
    let call_ids: Vec<String> = pi_result
        .then(|| message["message"]["toolCallId"].as_str())
        .flatten()
        .map(str::to_owned)
        .into_iter()
        .collect();
    tx.tombstone_tool_calls(&keys, &call_ids, now)
}

impl Runner {
    /// The session's record of call `key`, if one was written.
    pub(crate) fn tool_call_record(
        &self,
        session_ref: &str,
        key: &str,
    ) -> Result<Option<ToolCallRecord>, Error> {
        self.store
            .snapshot(session_ref, |tx| tx.tool_call_record(key))
    }

    /// Record a call about to be sent, unless its key is already recorded; answers
    /// whether it was recorded here ([`store::Tx::record_tool_call`]).
    pub(crate) fn record_tool_call(
        &self,
        session_ref: &str,
        record: &ToolCallRecord,
    ) -> Result<bool, Error> {
        self.store.write(session_ref, |tx| {
            tx.record_tool_call(record, crate::now().0)
        })
    }

    /// The provider holds call `key` ([`store::Tx::tool_call_held`]).
    pub(crate) fn tool_call_held(
        &self,
        session_ref: &str,
        key: &str,
        incarnation: &str,
        dispatches: u64,
    ) -> Result<bool, Error> {
        self.store.write(session_ref, |tx| {
            tx.tool_call_held(key, incarnation, dispatches, crate::now().0)
        })
    }

    /// Record call `key`'s outcome and take its stored late results, in one transaction
    /// ([`store::Tx::settle_tool_call`]).
    pub(crate) fn settle_tool_call(
        &self,
        session_ref: &str,
        key: &str,
        incarnation: &str,
        dispatches: u64,
        outcome: &Value,
    ) -> Result<bool, Error> {
        self.store.write(session_ref, |tx| {
            tx.settle_tool_call(key, incarnation, dispatches, outcome, crate::now().0)
        })
    }

    /// Call `key`'s result was lost ([`store::Tx::lose_tool_call`]).
    pub(crate) fn lose_tool_call(
        &self,
        session_ref: &str,
        key: &str,
        incarnation: &str,
        dispatches: u64,
    ) -> Result<bool, Error> {
        self.store.write(session_ref, |tx| {
            tx.lose_tool_call(key, incarnation, dispatches, crate::now().0)
        })
    }

    /// Send call `key` again ([`store::Tx::resend_tool_call`]).
    pub(crate) fn resend_tool_call(
        &self,
        session_ref: &str,
        key: &str,
        from: (&str, u64),
        incarnation: &str,
        deadline_at: u64,
    ) -> Result<Option<String>, Error> {
        self.store.write(session_ref, |tx| {
            tx.resend_tool_call(key, from, incarnation, deadline_at, crate::now().0)
        })
    }

    /// Every recorded call still waiting for its outcome, with its session reference.
    pub(crate) fn open_tool_calls(&self) -> Result<Vec<(String, ToolCallRecord)>, Error> {
        self.store.open_tool_calls()
    }

    /// Drop the tombstones of calls whose results the host has held for long enough.
    pub(crate) fn prune_tool_call_tombstones(&self) -> Result<usize, Error> {
        self.store.prune_tool_call_tombstones(crate::now().0)
    }

    /// End the session as its owner would, for tests.
    #[cfg(test)]
    pub(crate) fn end_session_for_test(&self, session_ref: &str) {
        self.store
            .write(session_ref, |tx| {
                let mut record = tx.session::<SessionRecord>()?.expect("a session");
                record.ended_reason = Some("closed".into());
                tx.put_session(&record, crate::now().0)
            })
            .unwrap();
    }

    /// Move call `key`'s answer deadline to `at`, as time passing would, for tests.
    #[cfg(test)]
    pub(crate) fn set_tool_call_deadline_for_test(&self, session_ref: &str, key: &str, at: u64) {
        self.store
            .write(session_ref, |tx| tx.set_tool_call_deadline(key, at))
            .unwrap();
    }
}
