//! Calls handed back on the person's steer (llm-runner `call_yield`), kept with each call
//! so that its late result is still recognized, and sent to the session as a notice,
//! after a restart. Its own namespace, so a build without it still opens the store and
//! never reads it.
use super::*;
use crate::native_tools::result_intake::Format;
use crate::native_tools::HandedBack;

// The ledger keeps a stored late result however old it is while it belongs to a
// handed-back call whose notice hasn't been dealt with: the module may be down when the
// result comes, and the notice is sent once it starts again. That condition is part of
// `tool_call_records::LATE_KEPT_WHILE`.

/// A handed-back call whose notice hasn't been dealt with yet.
#[derive(Clone, Debug)]
pub struct WaitingNotice {
    pub session_ref: String,
    /// The host's key for the call.
    pub call_key: String,
    pub call: HandedBack,
    pub(crate) format: Format,
}

fn waiting_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<WaitingNotice> {
    let scope: String = row.get(6)?;
    Ok(WaitingNotice {
        session_ref: row.get(0)?,
        call_key: row.get(1)?,
        format: Format::from_stored(row.get::<_, Option<String>>(7)?.as_deref()),
        call: HandedBack {
            call: cortexkit_role_llm_runner::call_yield::YieldedCall::new(
                row.get::<_, String>(4)?,
                row.get::<_, String>(3)?,
            ),
            provider: row.get(2)?,
            tool: row.get(5)?,
            scope: serde_json::from_str(&scope).map_err(|e| {
                rusqlite::Error::FromSqlConversionFailure(
                    6,
                    rusqlite::types::Type::Text,
                    Box::new(e),
                )
            })?,
            dispatch_epoch: row
                .get::<_, Option<String>>(8)?
                .map(|_| super::tool_call_records::dispatch_epoch_from_row(row, 8))
                .transpose()?,
        },
    })
}

impl Tx<'_> {
    /// Record that call `key`, still waiting as sent the `dispatches`-th time by
    /// `incarnation`, was handed back as `call`, and record `outcome` (its interim result)
    /// as its outcome, in one transaction: the call's answer and the fact that its late
    /// result is still owed to the session are never apart. Unlike
    /// [`Tx::settle_tool_call`], the call's stored late results stay: they are the notice's
    /// content. Answers whether it was recorded here; when it wasn't, the record had
    /// already moved on and says what the call's answer is.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn settle_yielded_call(
        &self,
        key: &str,
        incarnation: &str,
        dispatches: u64,
        outcome: &Value,
        call: &HandedBack,
        now: u64,
    ) -> rusqlite::Result<bool> {
        self.owe_late_notice(
            key,
            incarnation,
            dispatches,
            outcome,
            call,
            now,
            "dispatched",
        )
    }

    /// The provider owns this call, but the cut host can no longer read its result.
    /// Keep the result owed to the session rather than clearing it with the old call.
    pub(crate) fn keep_cut_held_notice(
        &self,
        record: &super::tool_call_records::ToolCallRecord,
        outcome: &Value,
        call: &HandedBack,
        now: u64,
    ) -> rusqlite::Result<bool> {
        self.owe_late_notice(
            &record.call_key,
            &record.incarnation,
            record.dispatches,
            outcome,
            call,
            now,
            "held",
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn owe_late_notice(
        &self,
        key: &str,
        incarnation: &str,
        dispatches: u64,
        outcome: &Value,
        call: &HandedBack,
        now: u64,
        state: &str,
    ) -> rusqlite::Result<bool> {
        let changed = self.tx.execute(
            "UPDATE harness_runner_tool_call SET state='done', outcome=?5, args=NULL, changed_at=?6 \
             WHERE session_ref=?1 AND call_key=?2 AND state=?7 AND incarnation=?3 AND dispatches=?4",
             params![self.session_ref, key, incarnation, dispatches as i64, outcome.to_string(), now as i64, state],
        )? == 1;
        if changed {
            self.record_call_answered_at(key, now)?;
            self.tx.execute(
                "INSERT OR REPLACE INTO harness_runner_yielded_call(session_ref,call_key,provider,provider_key,carrier,tool,scope,yielded_at,noticed_at) \
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8,NULL)",
                params![
                    self.session_ref,
                    key,
                    call.provider,
                    call.call.call_key,
                    call.call.carrier,
                    call.tool,
                    serde_json::to_string(&call.scope).expect("a scope is JSON"),
                    now as i64,
                ],
            )?;
        }
        Ok(changed)
    }

    /// An answer for this key carried interim content, even if its late notice has arrived.
    pub(crate) fn was_handed_back(&self, key: &str) -> rusqlite::Result<bool> {
        self.tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM harness_runner_yielded_call WHERE session_ref=?1 AND call_key=?2)",
            params![self.session_ref, key],
            |row| row.get(0),
        )
    }

    /// No late result is owed to the session as a notice any more.
    pub(in crate::runner) fn drop_late_notices(&self, now: u64) -> rusqlite::Result<()> {
        let owed = self
            .tx
            .prepare(
                "SELECT call_key FROM harness_runner_yielded_call
                 WHERE session_ref=?1 AND noticed_at IS NULL",
            )?
            .query_map([self.session_ref], |row| row.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for key in owed {
            self.yielded_call_noticed(&key, now)?;
        }
        Ok(())
    }

    /// The handed-back call `key`'s notice was stored, or can never be: its late result is
    /// no longer owed to the session.
    pub(crate) fn yielded_call_noticed(&self, key: &str, now: u64) -> rusqlite::Result<()> {
        self.tx.execute(
            "UPDATE harness_runner_yielded_call SET noticed_at=?3 \
             WHERE session_ref=?1 AND call_key=?2 AND noticed_at IS NULL",
            params![self.session_ref, key, now as i64],
        )?;
        self.forget_result_dispatch(key)?;
        Ok(())
    }
}

impl Store {
    /// Every handed-back call whose notice hasn't been dealt with, in every session.
    pub(crate) fn waiting_notices(&self) -> Result<Vec<WaitingNotice>, Error> {
        Ok(self.db.with_read(|connection| {
            let mut query = connection.prepare(
                "SELECT y.session_ref,y.call_key,y.provider,y.provider_key,y.carrier,y.tool,y.scope,f.result_format,e.scope_epoch
                 FROM harness_runner_yielded_call y
                 LEFT JOIN harness_runner_tool_call c
                   ON c.session_ref=y.session_ref AND c.call_key=y.call_key
                   AND c.provider=y.provider AND c.provider_key=y.provider_key
                 LEFT JOIN harness_runner_tool_result f
                   ON f.session_ref=c.session_ref AND f.call_key=c.call_key AND f.provider_key=c.provider_key
                   AND f.incarnation=c.incarnation AND f.dispatches=c.dispatches
                 LEFT JOIN harness_runner_late_dispatch_epoch e
                   ON e.session_ref=c.session_ref AND e.call_key=c.call_key AND e.provider=c.provider
                   AND e.provider_key=c.provider_key AND e.incarnation=c.incarnation AND e.dispatches=c.dispatches
                 WHERE y.noticed_at IS NULL ORDER BY y.session_ref,y.call_key",
            )?;
            let rows = query.query_map([], waiting_from_row)?.collect();
            rows
        })?)
    }
}
