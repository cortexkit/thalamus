//! A release is not proof of retirement: a merge also releases the old session.
//! Journal the check with the release, and persist the proof before fencing the writer.

use super::{
    door::{Door, DoorError, Transport},
    producer::Cover,
    refusals::{self, Next},
    ContainerNaming,
};
use cortexkit_store::SqliteStore;
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::Value;
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::Notify;

const CONFIRM_MS: u64 = 60_000;
const MAX_FAILURES: u32 = 12;
const FIRST_BACKOFF_MS: u64 = 5_000;
const MAX_BACKOFF_MS: u64 = 300_000;

pub(crate) fn enqueue(
    tx: &Connection,
    session: &str,
    agent: &str,
    naming: ContainerNaming,
    now: u64,
) -> rusqlite::Result<()> {
    let active = naming.container(session);
    tx.execute(
        "INSERT INTO harness_runner_stream_discard
             (session_ref, agent_id, active_container, legacy_container, due_at_ms)
         VALUES (?1, ?2, ?3, (SELECT container FROM harness_runner_agent_stream
                              WHERE session_ref = ?1 AND container <> ?3), ?4)
         ON CONFLICT(session_ref) DO NOTHING",
        params![session, agent, active, sql_time(now)],
    )?;
    Ok(())
}

fn sql_time(ms: u64) -> i64 {
    i64::try_from(ms).unwrap_or(i64::MAX)
}

fn read_time(row: &rusqlite::Row<'_>, column: usize) -> rusqlite::Result<Option<u64>> {
    row.get::<_, Option<i64>>(column)?
        .map(|ms| {
            u64::try_from(ms).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(column, ms))
        })
        .transpose()
}

pub(super) fn fenced(store: &SqliteStore) -> Result<BTreeSet<String>, crate::Error> {
    Ok(store.with_read(|conn| {
        conn.prepare("SELECT session_ref FROM harness_runner_stream_discard WHERE confirmed = 1")?
            .query_map([], |row| row.get(0))?
            .collect()
    })?)
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Resolution {
    Deleted,
    Live,
    Merged,
    Unknown,
}

impl Resolution {
    pub(super) fn from_result(result: &Value) -> Self {
        let gone = &result["gone"];
        match (result["status"].as_str(), gone["reason"].as_str()) {
            (Some("retired"), Some("deleted")) => Self::Deleted,
            (Some("live"), None) if gone.is_null() => Self::Live,
            (Some("merged"), Some("merged")) => Self::Merged,
            _ => Self::Unknown,
        }
    }
}

#[async_trait::async_trait]
pub(crate) trait Resolver: Send + Sync {
    async fn resolve(&self, agent: &str) -> Result<Resolution, DoorError>;
}

struct Pending {
    session: String,
    agent: String,
    active: Option<String>,
    legacy: Option<String>,
    first_deleted_at: Option<u64>,
    confirmed: bool,
    failures: u32,
    due: Option<u64>,
    warning: Option<String>,
}

impl Pending {
    fn next(store: &SqliteStore) -> Result<Option<Self>, crate::Error> {
        Ok(store.with_read(|conn| {
            conn.query_row(
                "SELECT session_ref, agent_id, active_container, legacy_container,
                        first_deleted_at_ms, confirmed, failures, due_at_ms, warning
                 FROM harness_runner_stream_discard WHERE due_at_ms IS NOT NULL
                 ORDER BY due_at_ms, session_ref LIMIT 1",
                [],
                |row| {
                    Ok(Self {
                        session: row.get(0)?,
                        agent: row.get(1)?,
                        active: row.get(2)?,
                        legacy: row.get(3)?,
                        first_deleted_at: read_time(row, 4)?,
                        confirmed: row.get(5)?,
                        failures: row.get(6)?,
                        due: read_time(row, 7)?,
                        warning: row.get(8)?,
                    })
                },
            )
            .optional()
        })?)
    }

    fn save(&self, store: &SqliteStore) -> Result<(), crate::Error> {
        store.with_conn_fenced(|tx| {
            tx.execute(
                "UPDATE harness_runner_stream_discard SET active_container=?2, legacy_container=?3,
                     first_deleted_at_ms=?4, confirmed=?5, failures=?6, due_at_ms=?7, warning=?8
                 WHERE session_ref=?1",
                params![
                    self.session,
                    self.active,
                    self.legacy,
                    self.first_deleted_at.map(sql_time),
                    self.confirmed,
                    self.failures,
                    self.due.map(sql_time),
                    self.warning,
                ],
            )?;
            Ok(())
        })?;
        Ok(())
    }

    fn refused(&mut self, now: u64, op: &str, error: &DoorError, stop: bool) {
        self.failures += 1;
        if stop || self.failures >= MAX_FAILURES {
            let reason = if stop {
                "refused"
            } else {
                "retry limit reached"
            };
            if stop {
                tracing::error!(target: "agent_streams", session = %self.session, op, code = %error.code, "stream discard stopped");
            } else {
                tracing::warn!(target: "agent_streams", session = %self.session, op, code = %error.code, "stream discard retry limit reached");
            }
            self.warning = Some(format!(
                "{op} {reason} for {}: {}",
                self.session, error.code
            ));
            if self.confirmed {
                self.finish_container(now);
            } else {
                self.due = None;
            }
        } else {
            let delay = (FIRST_BACKOFF_MS << (self.failures - 1)).min(MAX_BACKOFF_MS);
            self.due = Some(now.saturating_add(delay));
            tracing::info!(target: "agent_streams", session = %self.session, op, code = %error.code, delay, "stream discard will retry");
        }
    }

    fn finish_container(&mut self, now: u64) {
        if self.active.take().is_none() {
            self.legacy = None;
        }
        self.due = self.legacy.as_ref().map(|_| now);
        self.failures = 0;
    }
}

pub(crate) struct Service {
    task: tokio::task::JoinHandle<()>,
    pub(crate) warning: Arc<Mutex<Option<String>>>,
}

impl Drop for Service {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Service {
    pub(crate) fn start(
        store: Arc<SqliteStore>,
        door: Arc<dyn Transport>,
        resolver: Arc<dyn Resolver>,
        cover: Cover,
        runner: Arc<crate::runner::Runner>,
    ) -> Self {
        let warning = Arc::default();
        let wake = runner.stream_discard_wake.clone();
        let worker = Worker {
            store,
            door: Door::new(door),
            resolver,
            cover,
            clock: Arc::new(move || runner.now()),
            warning: Arc::clone(&warning),
        };
        Self {
            task: tokio::spawn(worker.run(wake)),
            warning,
        }
    }
}

struct Worker {
    store: Arc<SqliteStore>,
    door: Door<dyn Transport>,
    resolver: Arc<dyn Resolver>,
    cover: Cover,
    clock: Arc<dyn Fn() -> u64 + Send + Sync>,
    warning: Arc<Mutex<Option<String>>>,
}

impl Worker {
    async fn run(self, wake: Arc<Notify>) {
        loop {
            let result = match self.one().await {
                Ok(delay) => self.refresh_warning().map(|()| delay),
                Err(error) => Err(error),
            };
            let delay = match result {
                Ok(Some(0)) => {
                    tokio::task::yield_now().await;
                    continue;
                }
                Ok(delay) => delay,
                Err(error) => {
                    tracing::warn!(target: "agent_streams", %error, "couldn't process the stream discard journal");
                    self.warn(Some("stream discard journal unavailable".into()));
                    Some(FIRST_BACKOFF_MS)
                }
            };
            tokio::select! {
                _ = wake.notified() => {}
                _ = async {
                    match delay {
                        Some(ms) => tokio::time::sleep(Duration::from_millis(ms)).await,
                        None => std::future::pending().await,
                    }
                } => {}
            }
        }
    }

    /// Run one due action; return the delay until another action can be taken.
    async fn one(&self) -> Result<Option<u64>, crate::Error> {
        let Some(mut pending) = Pending::next(&self.store)? else {
            return Ok(None);
        };
        let now = (self.clock)();
        let due = pending
            .due
            .expect("only rows with scheduled work are selected");
        if due > now {
            return Ok(Some(due - now));
        }

        if pending.confirmed {
            self.discard(&mut pending).await;
        } else {
            match self.resolver.resolve(&pending.agent).await {
                Ok(Resolution::Deleted) => {
                    let now = (self.clock)();
                    let first = *pending.first_deleted_at.get_or_insert(now);
                    let ready_at = first.saturating_add(CONFIRM_MS);
                    if now >= ready_at {
                        pending.confirmed = true;
                        pending.failures = 0;
                        pending.due = Some(now);
                    } else {
                        pending.due = Some(ready_at);
                    }
                }
                Ok(status @ (Resolution::Live | Resolution::Merged)) => {
                    tracing::info!(target: "agent_streams", session = %pending.session, ?status, "released head is not retired; keeping its stream");
                    self.store.with_conn_fenced(|tx| {
                        tx.execute(
                            "DELETE FROM harness_runner_stream_discard WHERE session_ref=?1",
                            [&pending.session],
                        )?;
                        Ok(())
                    })?;
                    return Ok(Some(0));
                }
                outcome => {
                    let error = match outcome {
                        Err(error) => error,
                        Ok(_) => DoorError::new("unknown", "Entorhinal did not resolve the agent"),
                    };
                    // A missing second answer is not confirmation. Start the pair again
                    // when Entorhinal can answer, while retaining the retry budget.
                    pending.first_deleted_at = None;
                    let stop = error.code == "invalid_request";
                    pending.refused((self.clock)(), "agent.resolve", &error, stop);
                }
            }
        }

        pending.save(&self.store)?;
        Ok(Some(0))
    }

    async fn discard(&self, pending: &mut Pending) {
        let container = pending
            .active
            .as_ref()
            .or(pending.legacy.as_ref())
            .expect("only a remaining container has scheduled work");
        let result = match self.cover.quiesce(&pending.session).await {
            Ok(true) => self.door.discard(container).await,
            Ok(false) => Err(DoorError::new(
                "stream_draining",
                "an existing cover is still in flight",
            )),
            Err(error) => Err(error),
        };
        let now = (self.clock)();
        match result {
            Ok(floor) => {
                tracing::info!(target: "agent_streams", session = %pending.session, floor, "retired head's stream discarded");
                pending.finish_container(now);
            }
            Err(error) => {
                let stop = refusals::next("session.discard", &error.code) == Next::Stop;
                pending.refused(now, "session.discard", &error, stop);
            }
        }
    }

    fn refresh_warning(&self) -> Result<(), crate::Error> {
        let warning = self.store.with_read(|conn| {
            conn.query_row(
                "SELECT warning FROM harness_runner_stream_discard WHERE warning IS NOT NULL
                 ORDER BY session_ref LIMIT 1",
                [],
                |row| row.get(0),
            )
            .optional()
        })?;
        self.warn(warning);
        Ok(())
    }

    fn warn(&self, warning: Option<String>) {
        *self.warning.lock().unwrap_or_else(|p| p.into_inner()) = warning;
    }
}

#[cfg(test)]
mod tests;
