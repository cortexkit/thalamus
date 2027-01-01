//! The end of a stream: `session.discard` for a chat that is gone.
//!
//! A release of an agent's head is not proof of retirement: a merge also releases the old
//! session. Journal the check with the release, and persist the proof before fencing the
//! writer. A session that is streamed because its starter asked for it has no agent to ask
//! about ([`owe`]). Its stream goes once the session is erased here, and only if Engram says
//! that no other computer has the chat: a restored store can hold a chat that went on elsewhere
//! after the store was copied.

use super::{
    door::{Door, DoorError, Place, Transport},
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

mod fragments;
mod legacy;
mod watch;

const CONFIRM_MS: u64 = 60_000;
const CLOSED_POLL_MS: u64 = 3_600_000;
const MAX_FAILURES: u32 = 12;
const FIRST_BACKOFF_MS: u64 = 5_000;
const MAX_BACKOFF_MS: u64 = 300_000;
/// How long a retired head's stream waits for the next try after [`MAX_FAILURES`].
const LATE_RETRY_MS: u64 = 3_600_000;
/// How a warning says that the tries go on. It goes once one succeeds; a warning of a refusal for
/// good stays.
const TRIES_GO_ON: &str = "still fails and is tried again every hour";

fn retry_delay(failures: u32, stop: bool) -> Option<u64> {
    (!stop && failures < MAX_FAILURES)
        .then(|| (FIRST_BACKOFF_MS << (failures - 1)).min(MAX_BACKOFF_MS))
}

fn discard_stops(error: &DoorError) -> bool {
    refusals::next("session.discard", &error.code) == Next::Stop
}

pub(crate) fn enqueue(
    tx: &Connection,
    session: &str,
    agent: &str,
    naming: ContainerNaming,
    now: u64,
) -> rusqlite::Result<()> {
    let active = naming.container(session);
    let inserted = tx.execute(
        "INSERT INTO harness_runner_stream_discard
             (session_ref, agent_id, active_container, legacy_container, due_at_ms)
         VALUES (?1, ?2, ?3, (SELECT container FROM harness_runner_agent_stream
                              WHERE session_ref = ?1 AND container <> ?3), ?4)
         ON CONFLICT(session_ref) DO NOTHING",
        params![session, agent, active, sql_time(now)],
    )?;
    if inserted != 0 && fragments::available(tx)? {
        if let Some(record) = crate::runner::store::fragment_session(tx, session)? {
            // The same name can be admitted again before retirement is confirmed.
            fragments::owe(tx, session, &record.incarnation())?;
        }
    }
    Ok(())
}

pub(crate) fn enqueue_closed(
    tx: &Connection,
    session: &str,
    agent: &str,
    now: u64,
) -> rusqlite::Result<()> {
    let jitter = session
        .get(..8)
        .and_then(|prefix| u64::from_str_radix(prefix, 16).ok())
        .unwrap_or_default()
        % CLOSED_POLL_MS;
    enqueue(
        tx,
        session,
        agent,
        ContainerNaming::SessionRef,
        now.saturating_add(jitter),
    )
}

/// Owe the discard of a stream that ends with its session. Called in the transaction that
/// retires the session, also when a removals journal is replayed onto an older copy of the
/// store: a copy from before this table existed has no such stream.
///
/// The row names no agent, so none is asked about. It is deleted with the stream's cursor once
/// the container is empty: a session of the same name can be started again and is then streamed
/// from its beginning.
///
/// `ours` says that the container is known to be this computer's to empty. Otherwise the row
/// waits, also over a restart, until Engram has said where the chat is ([`Worker::is_ours`]).
pub(crate) fn owe(tx: &Connection, session: &str, ours: bool, now: u64) -> rusqlite::Result<()> {
    let known: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='harness_runner_stream_discard')",
        [],
        |row| row.get(0),
    )?;
    if known {
        tx.execute(
            "INSERT INTO harness_runner_stream_discard
                 (session_ref, agent_id, active_container, confirmed, due_at_ms)
             VALUES (?1, '', ?2, ?3, ?4)
             ON CONFLICT(session_ref) DO UPDATE SET
                 agent_id='', active_container=excluded.active_container,
                 confirmed=excluded.confirmed, due_at_ms=excluded.due_at_ms, failures=0,
                 warning=NULL",
            params![
                session,
                ContainerNaming::SessionRef.container(session),
                ours,
                sql_time(now)
            ],
        )?;
    }
    Ok(())
}

/// Only deleting the chat itself tells other computers to forget its lifetime. A move can
/// discard a container used to send part of a chat without deleting the chat.
pub(crate) fn owe_chat(
    tx: &Connection,
    session: &str,
    lifetime: &str,
    now: u64,
) -> rusqlite::Result<()> {
    owe(tx, session, false, now)?;
    if fragments::available(tx)? {
        tx.execute(
            "UPDATE harness_runner_stream_discard SET legacy_container=(
                 SELECT container FROM harness_runner_agent_stream
                 WHERE session_ref=?1 AND container<>active_container)
             WHERE session_ref=?1",
            [session],
        )?;
        fragments::owe(tx, session, lifetime)?;
    }
    Ok(())
}

/// A returning chat is not proof of deletion. Drop the old copy's candidate,
/// without canceling completed ownership checks for a retired lifetime.
pub(crate) fn cancel_unconfirmed(tx: &Connection, session: &str) -> rusqlite::Result<()> {
    tx.execute(
        "DELETE FROM harness_runner_fragment_delete
         WHERE session_ref=?1 AND linked=1 AND eligible=0",
        [session],
    )?;
    Ok(())
}

/// Take up again what an older build gave up: a row that names no agent, because that build asked
/// Agents and Projects about it and stopped at the refusal, and one that failed for half an hour.
/// The latter build took the container's name out of a confirmed row as if it were empty.
pub(super) fn take_up_stopped(store: &SqliteStore) -> Result<(), crate::Error> {
    store.with_conn_fenced(|tx| {
        tx.execute(
            "UPDATE harness_runner_stream_discard SET due_at_ms=0, failures=0, warning=NULL
             WHERE agent_id='' AND confirmed=0 AND due_at_ms IS NULL",
            [],
        )?;
        let given_up: Vec<String> = tx
            .prepare(
                "SELECT session_ref FROM harness_runner_stream_discard
                 WHERE due_at_ms IS NULL AND warning LIKE '%retry limit reached%'",
            )?
            .query_map([], |row| row.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        for session in given_up {
            tx.execute(
                "UPDATE harness_runner_stream_discard SET due_at_ms=0, failures=0, warning=NULL,
                     active_container=COALESCE(active_container,?2) WHERE session_ref=?1",
                [
                    &session,
                    &crate::agent_data::STREAM_NAMING.container(&session),
                ],
            )?;
        }
        Ok(())
    })?;
    Ok(())
}

/// The sessions whose container is still to be emptied, also those of which Engram hasn't said
/// yet whether they are this computer's.
pub(super) fn owed(store: &SqliteStore) -> Result<BTreeSet<String>, crate::Error> {
    Ok(store.with_read(|conn| {
        conn.prepare(
            "SELECT session_ref FROM harness_runner_stream_discard
             WHERE due_at_ms IS NOT NULL AND (confirmed = 1 OR agent_id = '')",
        )?
        .query_map([], |row| row.get(0))?
        .collect()
    })?)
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
pub enum Resolution {
    Deleted,
    Live,
    Archived,
    Merged,
    Unknown,
}

impl Resolution {
    pub(super) fn from_result(result: &Value) -> Self {
        let gone = &result["gone"];
        match (result["status"].as_str(), gone["reason"].as_str()) {
            (Some("retired"), Some("deleted")) => Self::Deleted,
            (Some("live"), None) if gone.is_null() => Self::Live,
            (Some("archived"), _) => Self::Archived,
            (Some("merged"), Some("merged")) => Self::Merged,
            _ => Self::Unknown,
        }
    }
}

#[async_trait::async_trait]
pub trait Resolver: Send + Sync {
    async fn resolve(&self, agent: &str) -> Result<Resolution, DoorError>;

    async fn watch_fleet(
        &self,
        _token: Option<String>,
        _notices: tokio::sync::mpsc::Sender<Value>,
    ) -> Result<(), DoorError> {
        std::future::pending().await
    }

    async fn fleet(&self) -> Result<Value, DoorError> {
        Err(DoorError::new(
            "unavailable",
            "fleet identity is unavailable",
        ))
    }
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
    closed: bool,
}

impl Pending {
    /// The stream ends with its session: no agent is behind it.
    fn ends_with_session(&self) -> bool {
        self.agent.is_empty()
    }

    fn next(store: &SqliteStore) -> Result<Option<Self>, crate::Error> {
        Ok(store.with_read(|conn| {
            conn.query_row(
                "SELECT session_ref, agent_id, active_container, legacy_container,
                        first_deleted_at_ms, confirmed, failures, due_at_ms, warning
                 FROM harness_runner_stream_discard WHERE due_at_ms IS NOT NULL
                 ORDER BY due_at_ms, session_ref LIMIT 1",
                [],
                |row| {
                    let session: String = row.get(0)?;
                    let closed = crate::agent_data::cuts::is_closed(conn, &session)?;
                    Ok(Self {
                        session,
                        agent: row.get(1)?,
                        active: row.get(2)?,
                        legacy: row.get(3)?,
                        first_deleted_at: read_time(row, 4)?,
                        confirmed: row.get(5)?,
                        failures: row.get(6)?,
                        due: read_time(row, 7)?,
                        warning: row.get(8)?,
                        closed,
                    })
                },
            )
            .optional()
        })?)
    }

    fn save(&self, store: &SqliteStore) -> Result<(), crate::Error> {
        store.with_conn_fenced(|tx| {
            let newly_confirmed = if self.confirmed && !self.ends_with_session() {
                tx.prepare(
                    "SELECT session_ref FROM harness_runner_stream_discard
                     WHERE agent_id=?1 AND confirmed=0 AND (session_ref=?2 OR session_ref IN (
                         SELECT f.session_ref FROM runner_move_freeze f JOIN runner_move_cut c
                         ON c.cut_id=f.cut_id WHERE c.step='released'))",
                )?
                .query_map(params![self.agent, self.session], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?
            } else {
                Vec::new()
            };
            tx.execute(
                "UPDATE harness_runner_stream_discard SET active_container=?2, legacy_container=?3,
                     first_deleted_at_ms=?4, confirmed=?5, failures=?6, due_at_ms=?7, warning=?8
                     WHERE session_ref=?1 AND (confirmed=0 OR ?5)",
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
            if self.confirmed && !self.ends_with_session() {
                tx.execute(
                    "UPDATE harness_runner_stream_discard SET confirmed=1, due_at_ms=?2, failures=0
                     WHERE agent_id=?1 AND confirmed=0 AND session_ref IN (
                     SELECT f.session_ref FROM runner_move_freeze f JOIN runner_move_cut c ON c.cut_id=f.cut_id
                     WHERE c.step='released')",
                    params![self.agent, sql_time(self.first_deleted_at.unwrap_or_default().saturating_add(CONFIRM_MS))],
                )?;
            }
            for session in newly_confirmed {
                fragments::confirm_agent(tx, &session, &self.agent)?;
            }
            fragments::detach(tx, &self.session, self.active.as_deref(), self.legacy.as_deref())?;
            Ok(())
        })?;
        Ok(())
    }

    fn refused(&mut self, now: u64, op: &str, error: &DoorError, stop: bool) {
        self.failures += 1;
        let mut delay = retry_delay(self.failures, stop);
        if delay.is_none() && !stop {
            // Nobody else would ever remove what the person deleted here.
            delay = Some(if self.ends_with_session() {
                MAX_BACKOFF_MS
            } else {
                self.drop_retry_warning();
                if self.warning.is_none() {
                    self.warning = Some(format!(
                        "{op} {TRIES_GO_ON} for {}: {}",
                        self.session, error.code
                    ));
                }
                LATE_RETRY_MS
            });
        }
        if let Some(delay) = delay {
            let delay = if error.code == refusals::RESTORE_RECOVERY_PENDING {
                delay.max(refusals::RESTORE_RETRY_MS)
            } else {
                delay
            };
            self.due = Some(now.saturating_add(delay));
            tracing::info!(target: "agent_streams", session = %self.session, op, code = %error.code, delay, "stream discard will retry");
        } else {
            tracing::error!(target: "agent_streams", session = %self.session, op, code = %error.code, "stream discard stopped");
            self.warning = Some(format!("{op} refused for {}: {}", self.session, error.code));
            if self.confirmed {
                self.finish_container(now);
            } else {
                self.due = None;
            }
        }
    }

    /// A try succeeded, or a newer failure is about to be told: the warning that tries fail goes.
    fn drop_retry_warning(&mut self) {
        if self
            .warning
            .as_ref()
            .is_some_and(|warning| warning.contains(TRIES_GO_ON))
        {
            self.warning = None;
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

pub struct Service {
    task: tokio::task::JoinHandle<()>,
    pub warning: Arc<Mutex<Option<String>>>,
}

impl Drop for Service {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Service {
    pub fn start(
        store: Arc<SqliteStore>,
        door: Arc<dyn Transport>,
        resolver: Arc<dyn Resolver>,
        cover: Cover,
        runner: Arc<crate::runner::Runner>,
    ) -> Self {
        let warning = Arc::default();
        let wake = runner.stream_discard_wake.clone();
        let watch_wake = runner.stream_discard_watch_wake.clone();
        let worker = Worker {
            store,
            door: Door::new(door),
            resolver,
            cover,
            runner: Some(Arc::downgrade(&runner)),
            clock: Arc::new(move || runner.now()),
            warning: Arc::clone(&warning),
            fragment_refusals: Default::default(),
        };
        Self {
            task: tokio::spawn(async move {
                tokio::select! {
                    _ = worker.run(&wake) => {},
                    _ = worker.watch_fleet(&wake, &watch_wake) => {},
                }
            }),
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
    runner: Option<std::sync::Weak<crate::runner::Runner>>,
    fragment_refusals: Mutex<fragments::Refusals>,
}

impl Worker {
    async fn run(&self, wake: &Notify) {
        loop {
            let fragments = self.door.fragment_capability();
            let result = match self.step(crate::agent_data::STREAM_NAMING).await {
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
                _ = self.door.fragment_capability_changed(&fragments) => {}
                _ = async {
                    match delay {
                        Some(ms) => tokio::time::sleep(Duration::from_millis(ms)).await,
                        None => std::future::pending().await,
                    }
                } => {}
            }
        }
    }

    async fn step(&self, naming: ContainerNaming) -> Result<Option<u64>, crate::Error> {
        let retire = self.one().await?;
        if retire == Some(0) {
            return Ok(Some(0));
        }
        let fragments = self.one_fragment().await?;
        if fragments == Some(0) {
            return Ok(Some(0));
        }
        let legacy = if naming == ContainerNaming::SessionRef {
            Some(self.one_legacy().await?)
        } else {
            None
        };
        Ok([retire, fragments, legacy].into_iter().flatten().min())
    }

    /// Run one due retirement action; return the delay until another can be taken.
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

        if pending.confirmed || pending.ends_with_session() {
            if pending.ends_with_session() && !self.erased(&pending.session)? {
                // The harness's copy goes first; its removal wakes this worker.
                pending.due = Some(now.saturating_add(CONFIRM_MS));
                pending.save(&self.store)?;
                return Ok(Some(0));
            }
            // The answer counts for this try alone, also when the module stops in the middle.
            let asked = !pending.confirmed;
            if asked && !self.is_ours(&mut pending).await? {
                return Ok(Some(0));
            }
            if pending.closed {
                if let Some(runner) = self.runner.as_ref().and_then(std::sync::Weak::upgrade) {
                    match runner.erase_closed_move(&pending.session).await {
                        Ok(true) => {}
                        Ok(false) => {
                            pending.due = Some(now.saturating_add(CONFIRM_MS));
                            pending.save(&self.store)?;
                            return Ok(Some(0));
                        }
                        Err(error) => {
                            tracing::warn!(target: "agent_streams", session = %pending.session, %error, "closed copy erasure will retry");
                            pending.due = Some(now.saturating_add(CONFIRM_MS));
                            pending.save(&self.store)?;
                            return Ok(Some(0));
                        }
                    }
                }
            }
            pending.confirmed = true;
            self.discard(&mut pending).await?;
            // Another computer can take the stream before the next try.
            pending.confirmed = !asked || pending.active.is_none();
            if pending.ends_with_session()
                && pending.active.is_none()
                && pending.legacy.is_none()
                && pending.warning.is_none()
            {
                self.forget(&pending.session, false)?;
                self.cover.resume(&pending.session).await;
                return Ok(Some(0));
            }
        } else {
            match self.resolver.resolve(&pending.agent).await {
                Ok(Resolution::Deleted) => {
                    pending.drop_retry_warning();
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
                Ok(Resolution::Live | Resolution::Archived) if pending.closed => {
                    pending.drop_retry_warning();
                    pending.first_deleted_at = None;
                    pending.failures = 0;
                    pending.due = Some(now.saturating_add(CLOSED_POLL_MS));
                }
                Ok(status @ (Resolution::Live | Resolution::Merged | Resolution::Archived)) => {
                    tracing::info!(target: "agent_streams", session = %pending.session, ?status, "released head is not retired; keeping its stream");
                    self.store.with_conn_fenced(|tx| {
                        fragments::not_ours(tx, &pending.session)?;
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
                    if pending.closed && pending.due.is_none() {
                        pending.due = Some(now.saturating_add(CLOSED_POLL_MS));
                        pending.failures = 0;
                    }
                }
            }
        }

        pending.save(&self.store)?;
        if pending.confirmed {
            if let Some(runner) = self.runner.as_ref().and_then(std::sync::Weak::upgrade) {
                runner.stream_discard_watch_wake.notify_one();
            }
        }
        Ok(Some(0))
    }

    /// Whether nothing of the retired session is left on this computer that can be deleted now.
    /// A record that isn't expired is a later session of the same name.
    fn erased(&self, session: &str) -> Result<bool, crate::Error> {
        let Some(runner) = self.runner.as_ref().and_then(std::sync::Weak::upgrade) else {
            return Ok(true);
        };
        match runner.session(session).map_err(|why| why.message)? {
            Some(record) if record.expired_at.is_some() => {
                runner.erased_as_far_as_possible(session, &record)
            }
            _ => Ok(true),
        }
    }

    /// Whether the stream of a session that was deleted here is this computer's to discard, as
    /// Engram knows it. Asked right before every try, because Engram discards a stream without
    /// looking at who has it now. The stream of a chat that another computer has is forgotten
    /// here and never discarded; without an answer the question is asked again later.
    async fn is_ours(&self, pending: &mut Pending) -> Result<bool, crate::Error> {
        let container = pending
            .active
            .as_ref()
            .expect("an unconfirmed stream still has its container");
        match self.owns_container(container).await {
            Ok(true) => {
                self.store
                    .with_conn_fenced(|tx| fragments::confirm_ours(tx, &pending.session))?;
                Ok(true)
            }
            Ok(false) => {
                tracing::info!(target: "agent_streams", session = %pending.session, "the deleted chat is in use on another computer; keeping its stream");
                self.forget(&pending.session, true)?;
                Ok(false)
            }
            Err(error) => {
                pending.refused((self.clock)(), "session.status", &error, false);
                pending.save(&self.store)?;
                Ok(false)
            }
        }
    }

    async fn owns_container(&self, container: &str) -> Result<bool, DoorError> {
        let place = match self.door.place(container).await? {
            // The computer that had the chat last still uses it.
            status if status.place == Place::Free && status.in_use => Place::AnotherComputer,
            status => status.place,
        };
        match place {
            Place::ThisComputer | Place::Free | Place::None => Ok(true),
            Place::AnotherComputer | Place::MovedAway => Ok(false),
            Place::Unavailable => Err(DoorError::new(
                "unavailable",
                "Engram can't say yet which computer has the chat",
            )),
        }
    }

    /// Forget a stream that ended with its session: its container is empty, or another
    /// computer's.
    fn forget(&self, session: &str, elsewhere: bool) -> Result<(), crate::Error> {
        Ok(self.store.with_conn_fenced(|tx| {
            if elsewhere {
                fragments::not_ours(tx, session)?;
            } else {
                fragments::detach(tx, session, None, None)?;
            }
            for table in [
                "harness_runner_stream_discard",
                "harness_runner_move_stream",
                "harness_runner_move_stream_id",
                "harness_runner_journal_position",
                "harness_runner_stream_version",
            ] {
                tx.execute(
                    &format!("DELETE FROM {table} WHERE session_ref=?1"),
                    [session],
                )?;
            }
            Ok(())
        })?)
    }

    async fn discard(&self, pending: &mut Pending) -> Result<(), crate::Error> {
        let container = pending
            .active
            .as_ref()
            .or(pending.legacy.as_ref())
            .expect("only a remaining container has scheduled work");
        if let Some(due) = self.before_discard(&pending.session, container).await? {
            pending.due = Some(due);
            return Ok(());
        }
        // A part's container is filled again when its chat moves again. The copy waits until a
        // discard that is on its way has ended, and none begins before the move is over.
        let runner = self.runner.as_ref().and_then(std::sync::Weak::upgrade);
        let _alone = match &runner {
            Some(runner) if pending.ends_with_session() => Some(runner.part_discards.lock().await),
            _ => None,
        };
        if pending.ends_with_session()
            && self
                .store
                .with_read(|conn| crate::agent_data::parts::is_sending(conn, container))?
        {
            pending.due = Some((self.clock)().saturating_add(CONFIRM_MS));
            return Ok(());
        }
        let result = match self.cover.quiesce(&pending.session).await {
            Ok(true) => {
                if self.fragment_precedes_discard(&pending.session, container)? {
                    pending.due = Some((self.clock)());
                    return Ok(());
                }
                if pending.active.is_none()
                    && legacy::was_discarded(&self.store, &pending.session, container)?
                {
                    pending.finish_container((self.clock)());
                    return Ok(());
                }
                self.door.discard(container).await
            }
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
                pending.drop_retry_warning();
                pending.finish_container(now);
            }
            Err(error) => {
                pending.refused(now, "session.discard", &error, discard_stops(&error));
            }
        }
        Ok(())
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
