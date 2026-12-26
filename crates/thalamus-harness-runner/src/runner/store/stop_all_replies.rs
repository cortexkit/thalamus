//! The first stored `session.stop_all` reply per session and request ID. An admitted
//! request that finds this reply returns it without asking providers again. A repeat waits
//! for the request in progress; insertion preserves the first stored reply all the same.
//! Older builds can still open the store without reading this table.
use super::*;

impl Tx<'_> {
    /// The reply stored for the session's stop request `request_id`, if one was.
    pub fn stop_all_reply(&self, request_id: &str) -> rusqlite::Result<Option<Value>> {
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
