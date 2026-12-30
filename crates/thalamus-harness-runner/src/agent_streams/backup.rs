//! Durable backup status, and the producer's clock for work Engram hasn't taken.
use crate::sqlite_integer::{optional_sql_i64, read_u64, sql_i64};
use cortexkit_causes::{Cause, Group};
use cortexkit_role_llm_runner::causes::LlmRunnerCause;
use cortexkit_role_llm_runner::head_backup::{states, HeadBackup};
use cortexkit_store::SqliteStore;
use rusqlite::{params, Connection, OptionalExtension};
use std::collections::BTreeMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::time::Instant;

const BEHIND_AFTER: Duration = Duration::from_secs(15 * 60);

/// A monotonic clock for measuring delays, with an epoch time for the head.
pub(super) struct Clock(Instant, u64);

impl Clock {
    pub(super) fn new() -> Self {
        Self(
            Instant::now(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64,
        )
    }

    pub(super) fn ms(&self, at: Instant) -> u64 {
        self.1 + at.saturating_duration_since(self.0).as_millis() as u64
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Status {
    state: String,
    code: Option<String>,
    since_ms: u64,
}

#[derive(Default)]
pub(super) struct Progress {
    end: u64,
    waiting_since: Option<Instant>,
    pub(super) refused_at: Option<Instant>,
    pub(super) retrying: bool,
}

impl Progress {
    pub(super) fn start_waiting(&mut self, now: Instant) {
        self.waiting_since.get_or_insert(now);
    }

    pub(super) fn observe(&mut self, waiting: bool, end: u64, now: Instant) -> bool {
        let advanced = end > self.end;
        self.end = end;
        if !waiting || advanced {
            self.waiting_since = None;
        }
        if waiting {
            self.waiting_since.get_or_insert(now);
        }
        advanced
    }

    pub(super) fn status(
        &self,
        old: Option<&Status>,
        stop: Option<&str>,
        retry: Option<&str>,
        advanced: bool,
        now: Instant,
        clock: &Clock,
    ) -> Option<Status> {
        let found = if let Some(code) = stop {
            let state = if super::refusals::held_elsewhere(code) {
                states::ELSEWHERE
            } else {
                states::STOPPED
            };
            (state, Some(code), self.refused_at.unwrap_or(now))
        } else {
            let since = self.waiting_since?;
            // A probe after a restart or an ownership stop may not have answered yet.
            // Don't take away a published warning until the producer finds progress or
            // finds that there is nothing to send.
            if !advanced && now.duration_since(since) < BEHIND_AFTER {
                let old = old?;
                return Some(Status {
                    state: old.state.clone(),
                    code: if old.state == states::BEHIND {
                        retry.map(str::to_owned).or_else(|| old.code.clone())
                    } else {
                        old.code.clone()
                    },
                    since_ms: old.since_ms,
                });
            }
            if now.duration_since(since) < BEHIND_AFTER {
                return None;
            }
            (states::BEHIND, retry, since)
        };
        let (state, code, since) = found;
        Some(Status {
            state: state.into(),
            code: code.map(str::to_owned),
            since_ms: old
                .filter(|old| old.state == state)
                .map_or_else(|| clock.ms(since), |old| old.since_ms),
        })
    }
}

/// The same name is used in the producer's health text and the head's structured cause.
pub(super) fn cause(code: &str, retrying: bool) -> Cause {
    if code == "unavailable" {
        return LlmRunnerCause::ProviderUnreachable { provider: None }.cause();
    }
    let remote = retrying
        || super::refusals::STREAM_REFUSALS
            .iter()
            .chain(super::refusals::RETENTION_REFUSALS)
            .any(|row| row.code == code);
    Cause::new(code, Group::OTHER).with_module(if remote { "engram" } else { "thalamus-harness" })
}

pub(super) fn load(db: &SqliteStore) -> Result<BTreeMap<String, Status>, crate::Error> {
    Ok(db.with_read(|conn| {
        conn.prepare("SELECT session_ref, state, code, since_ms FROM harness_runner_head_backup WHERE state IS NOT NULL")?
            .query_map([], |row| {
                Ok((
                    row.get(0)?,
                    Status { state: row.get(1)?, code: row.get(2)?, since_ms: read_u64(row, 3)? },
                ))
            })?
            .collect()
    })?)
}

pub(super) fn save(
    db: &SqliteStore,
    key: &str,
    status: Option<&Status>,
    now_ms: u64,
) -> Result<bool, crate::Error> {
    Ok(db.with_conn(|conn| {
        // A release can erase the row, or a move can freeze the chat, after discovery.
        // Neither one should have a late producer pass recreate the warning.
        conn.execute(
            "INSERT INTO harness_runner_head_backup(session_ref, state, code, since_ms, updated_at)
             SELECT ?1, ?2, ?3, ?4, max(?5, coalesce(json_extract(record, '$.last_activity'), 0) + 1)
             FROM harness_runner_session WHERE session_ref=?1
               AND json_extract(record, '$.expired_at') IS NULL
               AND NOT EXISTS (SELECT 1 FROM runner_move_freeze WHERE session_ref=?1)
             ON CONFLICT(session_ref) DO UPDATE SET
               state=excluded.state, code=excluded.code, since_ms=excluded.since_ms,
               updated_at=max(harness_runner_head_backup.updated_at + 1, excluded.updated_at)
             WHERE state IS NOT excluded.state OR code IS NOT excluded.code",
            params![
                key,
                status.map(|value| &value.state),
                status.and_then(|value| value.code.as_deref()),
                optional_sql_i64(status.map(|value| value.since_ms))?,
                sql_i64(now_ms)?,
            ],
        )
        .map(|changed| changed != 0)
    })?)
}

pub(crate) struct HeadState {
    pub updated_at: u64,
    pub backup: Option<HeadBackup>,
}

pub(crate) fn read(conn: &Connection, key: &str) -> rusqlite::Result<Option<HeadState>> {
    // Hide the warning during hand-over, but keep the head's time. If the move is
    // aborted, the warning and its original start time are still there.
    let read = conn
        .prepare_cached(
            "SELECT updated_at, CASE WHEN NOT EXISTS (
                 SELECT 1 FROM runner_move_freeze WHERE session_ref=?1
             ) THEN state END, code, since_ms FROM harness_runner_head_backup
             WHERE session_ref=?1",
        )?
        .query_row([key], |row| {
            let state: Option<String> = row.get(1)?;
            let backup = if let Some(state) = state {
                let code: Option<String> = row.get(2)?;
                let why = code
                    .as_deref()
                    .map(|code| cause(code, state == states::BEHIND));
                let backup = HeadBackup::new(state, read_u64(row, 3)?);
                Some(
                    if let Some(why) = why.filter(|entry| entry.check().is_ok()) {
                        backup.with_causes(serde_json::Value::Array(vec![why.to_json_value()]))
                    } else {
                        backup
                    },
                )
            } else {
                None
            };
            Ok(HeadState {
                updated_at: read_u64(row, 0)?,
                backup,
            })
        })
        .optional()?;
    let mut read = read;
    if let Some(status) = &mut read {
        if status.backup.is_some()
            && crate::agent_data::receive::handoff::fenced_in(conn, key, true)?
        {
            status.backup = None;
        }
    }
    Ok(read)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn head_backup_delay_restarts_after_a_durable_admit() {
        let start = Instant::now();
        let clock = Clock(start, 1_000_000);
        let mut progress = Progress::default();
        progress.observe(true, 12, start);
        let before = start + Duration::from_secs(899);
        assert!(progress
            .status(None, None, None, false, before, &clock)
            .is_none());
        let threshold = start + Duration::from_secs(900);
        let behind = progress
            .status(None, None, None, false, threshold, &clock)
            .unwrap();
        assert_eq!(behind.since_ms, 1_000_000);

        let admitted = threshold + Duration::from_secs(1);
        let advanced = progress.observe(true, 20, admitted);
        assert!(progress
            .status(Some(&behind), None, None, advanced, admitted, &clock)
            .is_none());
        let still_waiting = admitted + Duration::from_secs(900);
        let again = progress
            .status(None, None, None, false, still_waiting, &clock)
            .unwrap();
        assert_eq!(again.since_ms, 1_901_000);
    }
}
