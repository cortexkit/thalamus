//! The first reply to each `session.stop_all` request (llm-runner `stop_all`), kept per
//! session and request id so a repeated request is answered with it unchanged, without
//! asking any provider again. Its own namespace, so a build without it still opens the
//! store and never reads it.
use super::*;

pub(crate) const NAMESPACE: &str = "runner_stop_all";
pub(crate) const VERSION: u32 = 1;
pub(crate) const MIGRATIONS: &[cortexkit_store::Migration] = &[cortexkit_store::Migration {
    version: VERSION,
    statements: "CREATE TABLE harness_runner_stop_all (session_ref TEXT NOT NULL, request_id TEXT NOT NULL CHECK(length(request_id) BETWEEN 1 AND 128), reply TEXT NOT NULL, stored_at INTEGER NOT NULL, PRIMARY KEY(session_ref,request_id)) WITHOUT ROWID;",
}];

pub(crate) fn enable(db: &SqliteStore) -> Result<(), Error> {
    if db.migrate(NAMESPACE, MIGRATIONS)?.store_ahead() {
        return Err("runner stop-all schema ahead".into());
    }
    Ok(())
}

impl Tx<'_> {
    /// The reply stored for the session's stop request `request_id`, if one was.
    pub(crate) fn stop_all_reply(&self, request_id: &str) -> rusqlite::Result<Option<Value>> {
        let stored: Option<String> = self
            .tx
            .query_row(
                "SELECT reply FROM harness_runner_stop_all WHERE session_ref=?1 AND request_id=?2",
                params![self.session_ref, request_id],
                |r| r.get(0),
            )
            .optional()?;
        stored
            .map(|reply| {
                serde_json::from_str(&reply).map_err(|e| {
                    rusqlite::Error::FromSqlConversionFailure(
                        0,
                        rusqlite::types::Type::Text,
                        Box::new(e),
                    )
                })
            })
            .transpose()
    }

    /// Keep `reply` as the session's answer to stop request `request_id`, unless one is
    /// kept already: then that first one stays, and is answered.
    pub(crate) fn keep_stop_all_reply(
        &self,
        request_id: &str,
        reply: &Value,
        now: u64,
    ) -> rusqlite::Result<Value> {
        self.tx.execute(
            "INSERT OR IGNORE INTO harness_runner_stop_all(session_ref,request_id,reply,stored_at) VALUES (?1,?2,?3,?4)",
            params![self.session_ref, request_id, reply.to_string(), now as i64],
        )?;
        Ok(self
            .stop_all_reply(request_id)?
            .unwrap_or_else(|| reply.clone()))
    }
}
