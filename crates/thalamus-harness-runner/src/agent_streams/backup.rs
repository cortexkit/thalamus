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

    #[cfg(test)]
    pub(super) fn anchored(at: Instant, epoch_ms: u64) -> Self {
        Self(at, epoch_ms)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Status {
    state: String,
    code: Option<String>,
    since_ms: u64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Wait {
    since_ms: u64,
    end: u64,
}

#[derive(Default, PartialEq, Eq)]
pub(super) struct Kept {
    pub(super) status: Option<Status>,
    pub(super) wait: Option<Wait>,
}

#[derive(Default)]
pub(super) struct Progress {
    end: u64,
    waiting_since: Option<u64>,
    pub(super) refused_at: Option<Instant>,
    pub(super) retrying: bool,
}

impl Progress {
    pub(super) fn seed(&mut self, end: u64, kept: Option<Wait>) {
        self.end = end;
        // A restart doesn't count as progress. Reuse the time only if Engram's last accepted
        // byte offset still matches; the next observation clears it if no work still waits.
        self.waiting_since = kept
            .filter(|wait| wait.end == end)
            .map(|wait| wait.since_ms);
    }

    pub(super) fn start_waiting(&mut self, now_ms: u64) {
        self.waiting_since.get_or_insert(now_ms);
    }

    pub(super) fn waiting(&self) -> Option<Wait> {
        self.waiting_since.map(|since_ms| Wait {
            since_ms,
            end: self.end,
        })
    }

    pub(super) fn observe(&mut self, waiting: bool, end: u64, now_ms: u64) -> bool {
        let advanced = end != self.end;
        self.end = end;
        if !waiting || advanced {
            self.waiting_since = None;
        }
        if waiting {
            self.start_waiting(now_ms);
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
            (state, Some(code), clock.ms(self.refused_at.unwrap_or(now)))
        } else {
            let since = self.waiting_since?;
            let elapsed = Duration::from_millis(clock.ms(now).saturating_sub(since));
            // A probe after a restart or an ownership stop may not have answered yet.
            // Don't take away a published warning until the producer finds progress or
            // finds that there is nothing to send.
            if !advanced && elapsed < BEHIND_AFTER {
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
            if elapsed < BEHIND_AFTER {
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
                .map_or(since, |old| old.since_ms),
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

pub(super) fn load(db: &SqliteStore) -> Result<BTreeMap<String, Kept>, crate::Error> {
    Ok(db.with_read(|conn| {
        conn.prepare(
            "SELECT session_ref, state, code, since_ms, waiting_since_ms, waiting_end
             FROM harness_runner_head_backup WHERE state IS NOT NULL OR waiting_since_ms IS NOT NULL",
        )?
        .query_map([], |row| {
            let status = if let Some(state) = row.get(1)? {
                Some(Status { state, code: row.get(2)?, since_ms: read_u64(row, 3)? })
            } else {
                None
            };
            let wait = if row.get::<_, Option<i64>>(4)?.is_some() {
                Some(Wait { since_ms: read_u64(row, 4)?, end: read_u64(row, 5)? })
            } else {
                None
            };
            Ok((row.get(0)?, Kept { status, wait }))
        })?
        .collect()
    })?)
}

pub(super) fn save(
    db: &SqliteStore,
    key: &str,
    next: &Kept,
    status_changed: bool,
    now_ms: u64,
) -> Result<bool, crate::Error> {
    let status = next.status.as_ref();
    Ok(db.with_conn(|conn| {
        // A release can erase the row, or a move can freeze the chat, after discovery.
        // Neither one should have a late producer pass recreate the warning.
        // The waiting clock is private; only a published status raises the head's time.
        conn.execute(
            "INSERT INTO harness_runner_head_backup(session_ref, state, code, since_ms,
                                                    waiting_since_ms, waiting_end, updated_at)
             SELECT ?1, ?2, ?3, ?4, ?5, ?6,
                    CASE WHEN ?7 THEN max(?8, coalesce(json_extract(record, '$.last_activity'), 0) + 1)
                         ELSE 0 END
             FROM harness_runner_session WHERE session_ref=?1
               AND json_extract(record, '$.expired_at') IS NULL
               AND NOT EXISTS (SELECT 1 FROM runner_move_freeze WHERE session_ref=?1)
             ON CONFLICT(session_ref) DO UPDATE SET
                 state=excluded.state, code=excluded.code, since_ms=excluded.since_ms,
                waiting_since_ms=excluded.waiting_since_ms, waiting_end=excluded.waiting_end,
                updated_at=CASE WHEN state IS NOT excluded.state OR code IS NOT excluded.code
                           THEN max(harness_runner_head_backup.updated_at + 1, excluded.updated_at)
                           ELSE harness_runner_head_backup.updated_at END
              WHERE state IS NOT excluded.state OR code IS NOT excluded.code
                 OR waiting_since_ms IS NOT excluded.waiting_since_ms OR waiting_end IS NOT excluded.waiting_end",
            params![
                key,
                status.map(|value| &value.state),
                status.and_then(|value| value.code.as_deref()),
                optional_sql_i64(status.map(|value| value.since_ms))?,
                optional_sql_i64(next.wait.map(|wait| wait.since_ms))?,
                optional_sql_i64(next.wait.map(|wait| wait.end))?,
                status_changed,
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
        progress.observe(true, 12, clock.ms(start));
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
        let advanced = progress.observe(true, 20, clock.ms(admitted));
        assert!(progress
            .status(Some(&behind), None, None, advanced, admitted, &clock)
            .is_none());
        let still_waiting = admitted + Duration::from_secs(900);
        let again = progress
            .status(None, None, None, false, still_waiting, &clock)
            .unwrap();
        assert_eq!(again.since_ms, 1_901_000);
    }

    /// Bytes that Engram took just before the module stopped are progress, although the time
    /// kept with the older end wasn't cleared any more.
    #[test]
    fn a_wait_goes_on_over_a_restart_only_if_engram_took_nothing_since() {
        let kept = Wait {
            since_ms: 1_000_000,
            end: 12,
        };
        for (end, since_ms) in [(12, 1_000_000), (20, 1_500_000)] {
            let mut progress = Progress::default();
            progress.seed(end, Some(kept));
            assert!(!progress.observe(true, end, 1_500_000));
            let wait = progress.waiting().unwrap();
            assert_eq!((wait.end, wait.since_ms), (end, since_ms));
        }
    }
}
