//! The first stored `session.stop_all` reply per session and request ID. An admitted
//! request that finds this reply returns it without asking providers again. A repeat waits
//! for the request in progress; insertion preserves the first stored reply all the same.
//! Older builds can still open the store without reading this table.
use super::*;
use sha2::{Digest, Sha256};

/// The key of the row that says what stop request `request_id` is for, from before anything is
/// stopped until the request has its reply. It is a digest because the column takes no more than
/// 128 characters. An older build never asks for it.
fn stopping(request_id: &str) -> String {
    format!("stopping:{:x}", Sha256::digest(request_id))
}

/// What a stop request acts on, as it was when it acted for the first time.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct StopStart {
    /// The run that it ends.
    #[serde(default)]
    pub run_id: Option<String>,
    /// The place of the session's newest turn, 0 before its first one. A row of an earlier build
    /// lacks it.
    #[serde(default)]
    pub newest: Option<i64>,
}

impl Tx<'_> {
    /// What stop request `request_id` was for, if it acted before and has no reply.
    pub(crate) fn stop_start(&self, request_id: &str) -> rusqlite::Result<Option<StopStart>> {
        let row = self.stop_all_reply(&stopping(request_id))?;
        // A row that can't be read can't tell which turn was the newest.
        let unknown = StopStart {
            run_id: None,
            newest: None,
        };
        Ok(row.map(|row| serde_json::from_value(row).unwrap_or(unknown)))
    }

    /// Say what stop request `request_id` is for, before it acts for the first time: it ends
    /// `run_id`, and the session's newest turn is the one that is there now.
    pub(crate) fn note_stop_start(
        &self,
        request_id: &str,
        run_id: Option<&str>,
        now: u64,
    ) -> rusqlite::Result<()> {
        // The run to end can still read as pending although its host has the prompt.
        let newest = self.tx.query_row(
            "SELECT coalesce(max(seq),0) FROM harness_runner_run WHERE session_ref=?1
               AND (run_id=?2 OR json_extract(summary,'$.state') NOT IN ('pending','retracted'))",
            params![self.session_ref, run_id],
            |row| row.get(0),
        )?;
        let start = StopStart {
            run_id: run_id.map(str::to_owned),
            newest: Some(newest),
        };
        let start = serde_json::to_value(start).expect("a stop's start is JSON");
        self.keep_stop_all_reply(&stopping(request_id), &start, now)?;
        Ok(())
    }

    /// Whether the session has begun a turn since the stop that `start` tells of acted for the
    /// first time, also one that has ended since. `current` is the run that a stop would end now.
    /// Without the place of the newest turn nobody can tell, which counts as one.
    pub(crate) fn turn_since(
        &self,
        start: &StopStart,
        current: Option<&str>,
    ) -> rusqlite::Result<bool> {
        let newest = match (start.newest, &start.run_id) {
            (Some(newest), _) => Some(newest),
            (None, Some(run_id)) => self
                .tx
                .query_row(
                    "SELECT seq FROM harness_runner_run WHERE session_ref=?1 AND run_id=?2",
                    params![self.session_ref, run_id],
                    |row| row.get(0),
                )
                .optional()?,
            (None, None) => None,
        };
        let Some(newest) = newest else {
            return Ok(true);
        };
        self.tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM harness_runner_run WHERE session_ref=?1 AND seq>?2
               AND (run_id=?3 OR json_extract(summary,'$.state') NOT IN ('pending','retracted')))",
            params![self.session_ref, newest, current],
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
