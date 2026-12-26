//! The first stored `session.stop_all` reply per session and request ID. An admitted
//! request that finds this reply returns it without asking providers again. A repeat waits
//! for the request in progress; insertion preserves the first stored reply all the same.
//! Older builds can still open the store without reading this table.
use super::*;
use sha2::{Digest, Sha256};

/// The key of the row that names the run which stop request `request_id` is for, from before that
/// run is stopped until the request has its reply. It is a digest because the column takes no
/// more than 128 characters. An older build never asks for it.
fn stopping(request_id: &str) -> String {
    format!("stopping:{:x}", Sha256::digest(request_id))
}

impl Tx<'_> {
    /// The run that stop request `request_id` was refused for, because it didn't end in time.
    pub(crate) fn stopping_run(&self, request_id: &str) -> rusqlite::Result<Option<String>> {
        let row = self.stop_all_reply(&stopping(request_id))?;
        Ok(row.and_then(|row| Some(row["run_id"].as_str()?.to_owned())))
    }

    pub(crate) fn note_stopping_run(
        &self,
        request_id: &str,
        run_id: &str,
        now: u64,
    ) -> rusqlite::Result<()> {
        self.keep_stop_all_reply(
            &stopping(request_id),
            &serde_json::json!({"run_id": run_id}),
            now,
        )?;
        Ok(())
    }

    /// Whether the harness was given another turn after `run_id`, also one that has ended since.
    /// A run that isn't there any more can't tell.
    pub(crate) fn turn_since(&self, run_id: &str) -> rusqlite::Result<bool> {
        self.tx.query_row(
            "SELECT NOT EXISTS(SELECT 1 FROM harness_runner_run WHERE session_ref=?1 AND run_id=?2)
                 OR EXISTS(SELECT 1 FROM harness_runner_run
                   WHERE session_ref=?1
                     AND seq > (SELECT seq FROM harness_runner_run WHERE session_ref=?1 AND run_id=?2)
                     AND json_extract(summary,'$.state') NOT IN ('pending','retracted'))",
            params![self.session_ref, run_id],
            |row| row.get(0),
        )
    }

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
        self.tx.execute(
            "DELETE FROM harness_runner_stop_all WHERE session_ref=?1 AND request_id=?2",
            params![self.session_ref, stopping(request_id)],
        )?;
        Ok(self
            .stop_all_reply(request_id)?
            .unwrap_or_else(|| reply.clone()))
    }
}
