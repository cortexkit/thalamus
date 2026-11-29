//! Durable `tool_changed` controls, separate from the event log older builds read.

use super::*;

pub(crate) const NAMESPACE: &str = "runner_tool_changes";
pub(crate) const VERSION: u32 = 1;
const MIGRATIONS: &[cortexkit_store::Migration] = &[cortexkit_store::Migration {
    version: VERSION,
    statements: "CREATE TABLE harness_runner_tool_change (
        session_ref TEXT NOT NULL,
        call_key TEXT NOT NULL,
        wal_seq INTEGER NOT NULL,
        sub_index INTEGER NOT NULL,
        event TEXT NOT NULL,
        PRIMARY KEY(session_ref,call_key),
        UNIQUE(session_ref,wal_seq,sub_index)
    ) WITHOUT ROWID;
    CREATE VIEW harness_runner_subscribe_event AS
        SELECT session_ref,wal_seq,sub_index,event FROM harness_runner_event
        UNION ALL
        SELECT session_ref,wal_seq,sub_index,event FROM harness_runner_tool_change;",
}];

pub(super) fn enable(db: &SqliteStore) -> Result<(), Error> {
    if db.migrate(NAMESPACE, MIGRATIONS)?.store_ahead() {
        return Err("runner tool changes schema ahead".into());
    }
    Ok(())
}

impl Tx<'_> {
    /// Append the control only from the transaction that settled the call. The stored
    /// provider is the one selected by the plan for that dispatch, even if the plan
    /// was replaced while the call was out.
    pub(crate) fn record_tool_change(
        &mut self,
        key: &str,
        outcome: &Value,
        enabled: impl FnOnce(&str) -> bool,
    ) -> rusqlite::Result<()> {
        if outcome["outcome"] != "provider_error" || outcome["code"] != "tool_major_changed" {
            return Ok(());
        }
        let detail = &outcome["detail"];
        let (Some(tool), Some(expected), Some(current)) = (
            detail["tool"].as_str(),
            detail["expected"].as_str(),
            detail["current"].as_str(),
        ) else {
            return Ok(());
        };
        if !self.entry_harness()?.as_deref().is_some_and(enabled) {
            return Ok(());
        }
        let (provider, routed): (String, bool) = self.tx.query_row(
            "SELECT provider, COALESCE(json_extract(tool_route,'$.remote'),0) \
             FROM harness_runner_tool_call WHERE session_ref=?1 AND call_key=?2",
            params![self.session_ref, key],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        if routed {
            // The target refused the pin, but the default provider's catalog did not change.
            return Ok(());
        }
        let event = serde_json::json!({"event": {
            "type": "tool_changed", "provider": provider, "tool": tool,
            "expected": expected, "current": current,
        }});
        // Extend the current event batch rather than reserving its successor. An older
        // writer sees only the legacy log, so it can still allocate the next wal_seq
        // without reusing our position or overtaking a control that already committed.
        let (wal_seq, sub_index) = self
            .tx
            .query_row(
                "SELECT wal_seq,sub_index FROM harness_runner_subscribe_event \
                 WHERE session_ref=?1 ORDER BY wal_seq DESC,sub_index DESC LIMIT 1",
                [self.session_ref],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
            )
            .optional()?
            .unwrap_or((0, -1));
        self.extra_control_appended |= self.tx.execute(
            "INSERT INTO harness_runner_tool_change(session_ref,call_key,wal_seq,sub_index,event) \
             VALUES (?1,?2,?3,?4,?5) ON CONFLICT(session_ref,call_key) DO NOTHING",
            params![
                self.session_ref,
                key,
                wal_seq,
                sub_index + 1,
                encode(&event)?
            ],
        )? == 1;
        Ok(())
    }
}
