//! The `post_tool` hooks of a call, written down when the call is sent, and what they did to
//! its result. A record never holds any text of the result, from before the hooks or after.
//!
//! The row does two things. A result that comes after a restart passes the hooks of the plan
//! its call was sent under. And the reader of the providers' late results, which knows only a
//! provider and a key, finds here that an entry must not be stored as it came
//! ([`LATE_HOOKED`]).
//!
//! A table of its own, because older builds copy and compare the call records column by
//! column. They ignore these rows.
use super::*;
use crate::runner::post_tool::CallHooks;
use serde::Deserialize;

/// What becomes of a late entry of the call that provider `?1` was sent under key `?2`: no
/// row for a call without hooks, `awaited` while the call or its notice still waits for the
/// result, `answered` when the call has its result, and `unsure` otherwise. A query for
/// [`thalamus_harness::ledger::Ledger::hold_late_results_of`].
pub(crate) const LATE_HOOKED: &str = "SELECT CASE \
     WHEN EXISTS(SELECT 1 FROM harness_runner_tool_call c \
       WHERE c.session_ref=h.session_ref AND c.call_key=h.call_key \
       AND c.provider_key=h.provider_key AND c.state IN ('dispatched','held')) \
     OR EXISTS(SELECT 1 FROM harness_runner_yielded_call y \
       WHERE y.session_ref=h.session_ref AND y.call_key=h.call_key \
       AND y.provider_key=h.provider_key AND y.noticed_at IS NULL) THEN 'awaited' \
     WHEN EXISTS(SELECT 1 FROM harness_runner_tool_call c \
       WHERE c.session_ref=h.session_ref AND c.call_key=h.call_key \
       AND (c.state='tombstone' OR (c.state='done' \
         AND json_extract(c.outcome,'$.outcome')!='outcome_unknown'))) THEN 'answered' \
     ELSE 'unsure' END \
     FROM harness_runner_post_tool h WHERE h.provider=?1 AND h.provider_key=?2";

/// One operation a hook made on a call's result.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Change {
    /// The provider that answered.
    pub module: String,
    pub op: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// A hook that gave no answer that could be used.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Unavailable {
    pub module: String,
    /// Whether the result was withheld for it, or went on without it.
    pub withheld: bool,
}

/// What the hooks did to one result.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct PostTool {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub changes: Vec<Change>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unavailable: Vec<Unavailable>,
}

#[derive(Serialize, Deserialize)]
struct Record {
    hooks: CallHooks,
    #[serde(flatten)]
    done: PostTool,
}

impl Tx<'_> {
    /// Write down the hooks of call `key`, which `provider` is sent under `provider_key`. In
    /// the write that records the sending: from then on a result can come.
    pub(in crate::runner) fn put_post_tool(
        &self,
        key: &str,
        (provider, provider_key): (&str, &str),
        hooks: &CallHooks,
    ) -> rusqlite::Result<()> {
        let record = Record {
            hooks: hooks.clone(),
            done: PostTool::default(),
        };
        self.tx.execute(
            "INSERT OR REPLACE INTO harness_runner_post_tool(provider,provider_key,session_ref,call_key,record) \
             VALUES (?1,?2,?3,?4,?5)",
            params![provider, provider_key, self.session_ref, key, encode(&record)?],
        )?;
        Ok(())
    }

    fn post_tool_record(&self, key: &str) -> rusqlite::Result<Option<Record>> {
        self.tx
            .query_row(
                "SELECT record FROM harness_runner_post_tool INDEXED BY harness_runner_post_tool_by_call \
                 WHERE session_ref=?1 AND call_key=?2 ORDER BY length(provider_key) DESC, provider_key DESC LIMIT 1",
                params![self.session_ref, key],
                |row| decode(&row.get::<_, String>(0)?),
            )
            .optional()
    }

    /// The hooks that call `key`'s result passes, if its plan named any.
    pub(in crate::runner) fn post_tool_hooks(
        &self,
        key: &str,
    ) -> rusqlite::Result<Option<CallHooks>> {
        Ok(self.post_tool_record(key)?.map(|record| record.hooks))
    }

    /// What the hooks did to call `key`'s result, once it is recorded.
    #[cfg(test)]
    pub(in crate::runner) fn post_tool_done(
        &self,
        key: &str,
    ) -> rusqlite::Result<Option<PostTool>> {
        Ok(self.post_tool_record(key)?.map(|record| record.done))
    }

    /// Call `key` is sent once more, as `provider_key`: a result under either key passes the
    /// call's hooks.
    pub(super) fn resend_post_tool(&self, key: &str, provider_key: &str) -> rusqlite::Result<()> {
        self.tx.execute(
            "INSERT OR IGNORE INTO harness_runner_post_tool(provider,provider_key,session_ref,call_key,record) \
             SELECT provider,?3,session_ref,call_key,record FROM harness_runner_post_tool \
             WHERE session_ref=?1 AND call_key=?2 LIMIT 1",
            params![self.session_ref, key, provider_key],
        )?;
        Ok(())
    }

    /// Record what the hooks did to call `key`'s result, in the write that records the
    /// result.
    pub(in crate::runner) fn settle_post_tool(
        &self,
        key: &str,
        done: &PostTool,
    ) -> rusqlite::Result<()> {
        let Some(mut record) = self.post_tool_record(key)? else {
            return Ok(());
        };
        record.done = done.clone();
        self.tx.execute(
            "UPDATE harness_runner_post_tool SET record=?3 WHERE session_ref=?1 AND call_key=?2",
            params![self.session_ref, key, encode(&record)?],
        )?;
        Ok(())
    }
}
