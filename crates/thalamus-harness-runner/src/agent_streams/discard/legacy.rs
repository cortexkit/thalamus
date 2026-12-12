use super::{discard_stops, read_time, retry_delay, sql_time, Worker, CLOSED_POLL_MS};
use crate::agent_streams::{door::DoorError, ContainerNaming};
use cortexkit_store::SqliteStore;
use rusqlite::{params, OptionalExtension};
use std::time::Duration;
use tokio::time::{timeout_at, Instant};

const PACE_MS: u64 = 60_000;
const DOOR_BUDGET: Duration = Duration::from_secs(5);

#[derive(PartialEq, Eq)]
struct Candidate {
    session: String,
    old: String,
    new: String,
    first_fill_end: u64,
    failures: u32,
    due: Option<u64>,
}

impl Candidate {
    fn find(store: &SqliteStore, session: Option<&str>) -> Result<Option<Self>, crate::Error> {
        Ok(store.with_read(|conn| {
            conn.query_row(
                "SELECT l.session_ref, l.container, m.container, m.first_fill_end,
                        coalesce(d.failures, 0), d.due_at_ms
                 FROM harness_runner_agent_stream l
                 JOIN harness_runner_move_stream m ON m.session_ref=l.session_ref
                 LEFT JOIN harness_runner_legacy_discard d
                    ON d.head_ref=l.session_ref AND d.container=l.container
                 WHERE l.container<>m.container
                   AND m.first_fill_end BETWEEN 0 AND m.stream_end
                   AND NOT EXISTS (SELECT 1 FROM runner_move_freeze f WHERE f.session_ref=l.session_ref)
                   AND NOT EXISTS (SELECT 1 FROM harness_runner_stream_discard r WHERE r.session_ref=l.session_ref)
                   AND (?1 IS NULL OR l.session_ref=?1)
                   AND (d.head_ref IS NULL OR d.due_at_ms IS NOT NULL)
                 ORDER BY coalesce(d.due_at_ms, 0), l.session_ref LIMIT 1",
                [session],
                |row| {
                    let first_fill = row.get::<_, i64>(3)?;
                    Ok(Self {
                        session: row.get(0)?,
                        old: row.get(1)?,
                        new: row.get(2)?,
                        first_fill_end: u64::try_from(first_fill)
                            .map_err(|_| rusqlite::Error::IntegralValueOutOfRange(3, first_fill))?,
                        failures: row.get(4)?,
                        due: read_time(row, 5)?,
                    })
                },
            )
            .optional()
        })?)
    }

    fn save(
        &self,
        store: &SqliteStore,
        attempted_at: u64,
        discarded: bool,
    ) -> Result<(), crate::Error> {
        store.with_conn_fenced(|tx| {
            tx.execute(
                "INSERT INTO harness_runner_legacy_discard
                    (head_ref, container, attempted_at_ms, due_at_ms, failures, discarded)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                 ON CONFLICT(head_ref, container) DO UPDATE SET
                    attempted_at_ms=excluded.attempted_at_ms, due_at_ms=excluded.due_at_ms,
                    failures=excluded.failures, discarded=excluded.discarded",
                params![
                    self.session,
                    self.old,
                    sql_time(attempted_at),
                    self.due.map(sql_time),
                    self.failures,
                    discarded,
                ],
            )?;
            Ok(())
        })?;
        Ok(())
    }
}

pub(super) fn was_discarded(
    store: &SqliteStore,
    session: &str,
    container: &str,
) -> Result<bool, crate::Error> {
    Ok(store.with_read(|conn| {
        conn.query_row(
            "SELECT discarded FROM harness_runner_legacy_discard WHERE head_ref=?1 AND container=?2",
            params![session, container],
            |row| row.get::<_, bool>(0),
        )
        .optional()
        .map(|done| done.unwrap_or(false))
    })?)
}

impl Worker {
    pub(super) async fn one_legacy(&self) -> Result<u64, crate::Error> {
        let Some(runner) = self.runner.as_ref().and_then(std::sync::Weak::upgrade) else {
            return Ok(CLOSED_POLL_MS);
        };
        let now = (self.clock)();
        let last_attempt = self.store.with_read(|conn| {
            conn.query_row(
                "SELECT max(attempted_at_ms) FROM harness_runner_legacy_discard",
                [],
                |row| read_time(row, 0),
            )
        })?;
        if let Some(next) = last_attempt.map(|last| last.saturating_add(PACE_MS)) {
            if next > now {
                return Ok(next - now);
            }
        }
        let Some(mut candidate) = Candidate::find(&self.store, None)? else {
            return Ok(CLOSED_POLL_MS);
        };
        if let Some(due) = candidate.due.filter(|due| *due > now) {
            return Ok(due - now);
        }
        // Persist pacing and the next check before a door call can be interrupted.
        candidate.due = Some(now.saturating_add(CLOSED_POLL_MS));
        candidate.save(&self.store, now, false)?;
        if candidate.old != ContainerNaming::Legacy.container(&candidate.session) {
            return Ok(PACE_MS);
        }

        let deadline = Instant::now() + DOOR_BUDGET;
        let Ok(moves) = timeout_at(
            deadline,
            runner.move_receive_gates([candidate.session.as_str()]),
        )
        .await
        else {
            return Ok(PACE_MS);
        };
        let Ok(prepare) = runner.enter_legacy_discard(&candidate.session) else {
            return Ok(PACE_MS);
        };
        let Ok(Ok(offsets)) = timeout_at(deadline, self.door.offsets(&candidate.new)).await else {
            return Ok(PACE_MS);
        };
        if !offsets.cloud_backup
            || offsets.cloud_offset != offsets.durable_offset
            || offsets.durable_offset < candidate.first_fill_end
            // The producer can still rewind its cursor while the move gates are held.
            || Candidate::find(&self.store, Some(&candidate.session))?.as_ref() != Some(&candidate)
            || Instant::now() >= deadline
        {
            return Ok(PACE_MS);
        }

        let result = timeout_at(deadline, self.door.discard(&candidate.old))
            .await
            .unwrap_or_else(|_| Err(DoorError::new("unavailable", "legacy discard timed out")));
        drop((prepare, moves));
        match result {
            // Engram returns the first available byte offset even when there were no bytes left to discard.
            Ok(_) => {
                candidate.due = None;
                candidate.save(&self.store, now, true)?;
                let session = candidate.session.get(..8).unwrap_or(&candidate.session);
                tracing::info!(target: "agent_streams", session, old_container = %candidate.old,
                    durable_offset = offsets.durable_offset, cloud_offset = offsets.cloud_offset,
                    "discarded superseded head backup");
            }
            Err(error) => {
                candidate.failures += 1;
                let stop = discard_stops(&error);
                candidate.due = retry_delay(candidate.failures, stop)
                    .map(|delay| (self.clock)().saturating_add(delay));
                candidate.save(&self.store, now, false)?;
                if candidate.due.is_none() {
                    tracing::warn!(target: "agent_streams", session = %candidate.session,
                        old_container = %candidate.old, code = %error.code, stop,
                        "superseded head backup cleanup stopped");
                }
            }
        }
        Ok(PACE_MS)
    }
}
