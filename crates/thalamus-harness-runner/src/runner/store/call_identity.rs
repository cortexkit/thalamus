//! Dispatch facts live beside calls, not inside host message bodies. This namespace
//! is independent so older builds can still open the store after a rollback.
use super::*;

impl Tx<'_> {
    /// A dispatch survives expiry of the call's outcome. A prepared call can
    /// have its durable intent before its dispatch has been recorded.
    pub(crate) fn recorded_call_key(&self, key: &str) -> rusqlite::Result<bool> {
        self.tx.prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM harness_runner_call_dispatch WHERE session_ref=?1 AND call_key=?2)
                 OR EXISTS(SELECT 1 FROM harness_runner_tool_call WHERE session_ref=?1 AND call_key=?2)"
        )?.query_row(params![self.session_ref, key], |row| row.get(0))
    }

    pub fn record_timed_call_dispatch(
        &mut self,
        key: &str,
        module: &str,
        pin: &str,
        at: u64,
    ) -> rusqlite::Result<()> {
        self.record_call_dispatch(key, module, pin)?;
        match self.entry_harness()?.as_deref() {
            // These hosts store no time of their own for a call, so the dispatch time the
            // lane records here is the call's `started_at` on reads, display rows and live
            // `tool_started`. Antigravity runs its plan tools on Claude Code's MCP lane.
            Some(
                crate::runner::host::PI
                | crate::runner::host::CLAUDE_CODE
                | crate::runner::host::ANTIGRAVITY,
            ) => {
                self.record_call_dispatched_at(key, at)?;
            }
            Some(crate::runner::host::OPENCODE2) => {}
            _ => return Ok(()),
        }
        super::super::subscribe::call_times::dispatched(self, key)
    }

    /// Freeze the provider definition before sending the dispatch intent. A retry
    /// must name the same definition; it cannot overwrite an earlier call's pin.
    pub fn record_call_dispatch(&self, key: &str, module: &str, pin: &str) -> rusqlite::Result<()> {
        self.tx.execute("INSERT OR IGNORE INTO harness_runner_call_dispatch(session_ref,call_key,module_id,schema_pin) VALUES (?1,?2,?3,?4)", params![self.session_ref,key,module,pin])?;
        if self.call_dispatch(key)? != Some((module.to_owned(), pin.to_owned())) {
            return Err(rusqlite::Error::InvalidQuery);
        }
        Ok(())
    }

    pub fn call_dispatch(&self, key: &str) -> rusqlite::Result<Option<(String, String)>> {
        self.tx.query_row("SELECT module_id,schema_pin FROM harness_runner_call_dispatch WHERE session_ref=?1 AND call_key=?2", params![self.session_ref,key], |row| Ok((row.get(0)?,row.get(1)?))).optional()
    }

    /// Where call `key` was dispatched and the schema pin it ran under, or why the plan's
    /// checks kept it from being dispatched. `None` for a call this session doesn't know.
    pub(crate) fn dispatch_or_refusal(&self, key: &str) -> rusqlite::Result<Option<Dispatched>> {
        self.tx
            .prepare_cached(&format!(
                "SELECT d.module_id,d.schema_pin,{} FROM (SELECT 1)
                 LEFT JOIN harness_runner_call_dispatch d ON d.session_ref=?1 AND d.call_key=?2",
                super::pre_tool::REFUSED
            ))?
            .query_row(params![self.session_ref, key], |row| {
                let to: Option<String> = row.get(0)?;
                Ok(match (to, row.get::<_, Option<String>>(2)?) {
                    (Some(module), _) => Some(Dispatched::To(module, row.get(1)?)),
                    (None, Some(why)) => Some(Dispatched::Refused(why)),
                    (None, None) => None,
                })
            })
    }
}

/// What became of a call on its way to its provider.
pub(crate) enum Dispatched {
    /// Sent to this module under this schema pin.
    To(String, String),
    /// Refused by a check for this reason, and never sent.
    Refused(String),
}
