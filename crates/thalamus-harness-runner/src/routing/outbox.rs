//! The routing outbox. Every `route.account_observe` and `route.account_release`
//! the relay sends is stored here first, keyed by its event id, and is
//! deleted after an eligible bus publication is acknowledged or a direct call gets a
//! definitive answer from routing, including a duplicate answer or refusal. A daemon
//! refusal does not delete the row. Rows survive a stop or crash; on the next start
//! the sender tries the remaining rows directly, oldest first.
//!
//! The relay holds only the outbox's oldest rows in memory, at most [`QUEUE_CAPACITY`]
//! of them, in the order they were stored. Rows stored while that many are held stay in
//! the store alone and are read back, in order, once the ones held are sent.
use super::{account_release, admissions::Change, Queued, SessionScope, QUEUE_CAPACITY};
#[cfg(any(test, feature = "test-seams"))]
use crate::sqlite_integer::read_u64;
use crate::Error;
use cortexkit_store::SqliteStore;
use rusqlite::{params, types::ValueRef, OptionalExtension};
use serde_json::Value;
use std::{
    collections::VecDeque,
    ops::RangeInclusive,
    sync::{
        atomic::{AtomicI64, AtomicU64, Ordering},
        Arc, Mutex, MutexGuard, RwLock, Weak,
    },
};

/// An outbox holding more rows than this is logged at warning with its row count, at
/// the start and each time the count passes another multiple of it while it grows.
/// Nothing is dropped to keep it under this.
pub(super) const WARN_ROWS: u64 = 10_000;
const REPLY_RETRY_PREFIX: &str = "unreadable_answer_retry:";
const REPLY_RETRY_FIRST: u64 = 60_000;
const REPLY_RETRY_MAX: u64 = 60 * REPLY_RETRY_FIRST;
const REPLY_RETRY_LIFETIME: u64 = 24 * REPLY_RETRY_MAX;

fn retry_pattern() -> String {
    format!("{REPLY_RETRY_PREFIX}*")
}

/// Hears the outbox's parked rows for the module's health: a reason naming how many
/// rows are parked and the event id of the oldest, or `None` once none is.
pub(crate) type ParkedSink = Arc<dyn Fn(Option<String>) + Send + Sync>;

/// One stored observation, as the sending task takes it.
#[derive(Clone)]
pub(super) struct Row {
    /// Where the row stands in the outbox: rows are sent in this order.
    pub seq: i64,
    pub observation: Queued,
    /// Why a send parked the row in an earlier run, when one did.
    pub parked: Option<String>,
    /// Whether the row couldn't be read back as the relay stored it: its parameters
    /// aren't JSON, or a text column isn't text. Such a row is never sent.
    pub unreadable: bool,
    pub stored_at_ms: u64,
    /// Resolved from the run record when the sender takes the row, not persisted in the outbox.
    pub scope: Option<Arc<SessionScope>>,
}

impl Row {
    fn read(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        let event_id = text(row, 1)?;
        let module = text(row, 2)?;
        let kind = text(row, 3)?;
        // A row that doesn't read back the way the relay stored it is never sent.
        let params = match row.get_ref(4)? {
            ValueRef::Text(json) => serde_json::from_slice::<Value>(json).ok(),
            _ => None,
        };
        let unreadable =
            event_id.is_none() || module.is_none() || kind.is_none() || params.is_none();
        Ok(Row {
            seq: row.get(0)?,
            observation: Queued {
                event_id: event_id.unwrap_or_default(),
                module: module.unwrap_or_default(),
                kind: kind.unwrap_or_default(),
                params: params.unwrap_or(Value::Null),
                session: None,
            },
            parked: text(row, 5)?,
            unreadable,
            stored_at_ms: row.get::<_, i64>(6).unwrap_or(0).max(0) as u64,
            scope: None,
        })
    }

    fn reply_retry(&self) -> Option<(u64, u64, u64)> {
        let value = self.parked.as_deref()?.strip_prefix(REPLY_RETRY_PREFIX)?;
        let (due, rest) = value.split_once(':')?;
        let (expires, delay) = rest.split_once(':')?;
        Some((
            due.parse().ok()?,
            expires.parse().ok()?,
            delay.parse().ok()?,
        ))
    }

    pub(super) fn reply_retry_expired(&self, now: u64) -> bool {
        self.reply_retry()
            .is_some_and(|(_, expires, _)| now >= expires)
    }
}

const STORED_RUN_SCOPE: &str =
    "SELECT json_extract(summary,'$.scope') FROM harness_runner_run WHERE run_id=?1 LIMIT 2";

fn run_scope(
    conn: &rusqlite::Connection,
    observation: &Queued,
) -> rusqlite::Result<Option<SessionScope>> {
    // Account-state reports without a run, and observations of pre-upgrade or
    // erased runs (including late finishes for retired runs), have no saved run
    // scope. Never use the session's current scope: its owner or epoch may differ.
    let Some(run) = observation.params["run_id"].as_str() else {
        return Ok(None);
    };
    let scope: Option<String> = if let Some(session) = &observation.session {
        conn.query_row(
            "SELECT json_extract(summary,'$.scope') FROM harness_runner_run WHERE session_ref=?1 AND run_id=?2",
            params![session, run],
            |row| row.get::<_, Option<String>>(0),
        ).optional()?.flatten()
    } else {
        // The on-disk outbox predates scoped delivery and has no session key. Run
        // IDs include the session when generated; refuse to guess on a collision.
        let mut stmt = conn.prepare_cached(STORED_RUN_SCOPE)?;
        let mut rows = stmt.query([run])?;
        let scope = rows
            .next()?
            .map(|row| row.get::<_, Option<String>>(0))
            .transpose()?
            .flatten();
        if rows.next()?.is_some() {
            return Err(rusqlite::Error::InvalidQuery);
        }
        scope
    };
    scope
        .map(|scope| {
            serde_json::from_str(&scope).map_err(|error| {
                rusqlite::Error::FromSqlConversionFailure(
                    0,
                    rusqlite::types::Type::Text,
                    Box::new(error),
                )
            })
        })
        .transpose()
}

/// What storing an observation did.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Pushed {
    /// Stored, behind every row stored before it.
    Stored,
    /// Stored after a stop closed the outbox: the stop's drain may still send it, and
    /// otherwise the next start does.
    StoredAfterStop,
    /// The outbox already holds an observation with the same event id: the same report
    /// came twice while the first was still unsent, and routing needs it once.
    Repeat,
}

/// What the sending task does next.
pub(super) enum Next {
    /// Send this row, the oldest still unsent. It stays the oldest until it is removed or
    /// parked.
    Send(Row),
    /// Nothing is left to send: wait until another observation is stored.
    Wait(Option<tokio::time::Instant>),
    /// A stop closed the outbox and nothing is left to send.
    Done,
}

struct Pending {
    /// The oldest unsent rows, in the order they were stored, at most
    /// [`QUEUE_CAPACITY`].
    rows: VecDeque<Row>,
    /// The `seq` of the newest row `rows` has taken: rows after it that the store holds
    /// were stored while `rows` was full, or before this run began.
    last_seq: i64,
    /// Whether the store may hold unsent rows after `last_seq`.
    spilled: bool,
    /// Whether a stop has closed the outbox.
    closed: bool,
    /// Only rows stored during this run's stream-capable intervals may wait for
    /// an ack. Restored rows retain the direct-delivery contract they were stored under.
    stream_ranges: Vec<RangeInclusive<i64>>,
    stream_range_open: bool,
    stream_mode: Option<bool>,
    /// Next check for a delayed reply, or zero to read the schedule after opening.
    reply_retry_at: Option<u64>,
}

pub(super) struct Outbox {
    store: Arc<SqliteStore>,
    /// Taken while a row is stored, so the rows held in memory keep the store's order.
    pending: Mutex<Pending>,
    /// How many rows the store holds, parked ones included. Read without the lock above,
    /// so a health report never waits on a write.
    held: AtomicU64,
    /// How many stored rows are parked, changed only after a park or a delete has
    /// committed. It saves `report_parked` a count over the whole outbox on each call,
    /// which a start that sends many parked rows again makes once per row. Read without
    /// the lock above, like `held`.
    parked: AtomicU64,
    /// Wakes the sending task when a row is stored or the outbox is closed.
    stored: tokio::sync::Notify,
    /// Wakes account questions waiting for rows from their own run to be answered.
    removed: tokio::sync::Notify,
    /// Highest row this sender has disposed of. Parked rows left by an earlier sender
    /// are still eligible for replay; those this sender advanced past no longer block it.
    advanced: AtomicI64,
    parked_sink: Option<ParkedSink>,
    events: RwLock<Weak<crate::fact_events::Publisher>>,
    clock: (u64, tokio::time::Instant),
}

impl Outbox {
    pub(super) fn store(&self) -> &SqliteStore {
        &self.store
    }

    /// SQLite operations may block on another store user. The async sender and its
    /// shutdown deadline must remain pollable while that happens.
    pub(super) async fn storage<T: Send + 'static>(
        self: &Arc<Self>,
        op: impl FnOnce(&Self) -> Result<T, Error> + Send + 'static,
    ) -> Result<T, Error> {
        let outbox = self.clone();
        tokio::task::spawn_blocking(move || op(&outbox)).await?
    }

    /// The outbox in `store`. Every row an earlier run left is
    /// sent before any this run stores, parked rows included: each start gives a parked
    /// row one more try.
    pub(super) fn open(
        store: Arc<SqliteStore>,
        parked_sink: Option<ParkedSink>,
    ) -> Result<Self, Error> {
        crate::store_schema::migrate_main(&store)?;
        let (held, parked, delayed): (i64, i64, i64) = store.with_read(|connection| {
            connection.query_row(
                "SELECT count(*), count(parked) FILTER (WHERE NOT (kind=?1 AND parked GLOB ?2)),
                        count(parked) FILTER (WHERE parked GLOB ?2) FROM harness_runner_routing_outbox",
                params![account_release::KIND, retry_pattern()],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
        })?;
        let held = held as u64;
        if held > WARN_ROWS {
            tracing::warn!(target: "routing", held, "the routing observation outbox holds more than 10,000 observations");
        }
        if held > 0 {
            tracing::info!(target: "routing", held, "account observations an earlier run left unsent are sent first");
        }
        let outbox = Self {
            store,
            pending: Mutex::new(Pending {
                rows: VecDeque::new(),
                last_seq: 0,
                spilled: true,
                closed: false,
                stream_ranges: Vec::new(),
                stream_range_open: false,
                stream_mode: None,
                reply_retry_at: (delayed > 0).then_some(0),
            }),
            held: AtomicU64::new(held),
            parked: AtomicU64::new(parked as u64),
            stored: tokio::sync::Notify::new(),
            removed: tokio::sync::Notify::new(),
            advanced: AtomicI64::new(0),
            parked_sink,
            events: RwLock::new(Weak::new()),
            clock: (crate::now().0, tokio::time::Instant::now()),
        };
        outbox.report_parked();
        Ok(outbox)
    }

    /// Lock the queue. Its holder stores rows, which takes the store's writer, so it is
    /// never locked inside a store write: a thread there waiting for it while its holder
    /// waits for the writer would deadlock.
    fn lock(&self) -> MutexGuard<'_, Pending> {
        debug_assert!(
            !crate::runner::store::holds_writer(),
            "the routing outbox's queue locked inside a store write"
        );
        self.pending.lock().unwrap_or_else(|p| p.into_inner())
    }

    pub(super) fn attach_events(&self, publisher: &Arc<crate::fact_events::Publisher>) {
        *self.events.write().unwrap_or_else(|p| p.into_inner()) = Arc::downgrade(publisher);
    }

    /// Do not let a normal push advance the memory cursor past rows committed by the
    /// runner's transaction. External rows use direct delivery in the same FIFO.
    pub(super) fn commit_external<T>(
        &self,
        commit: impl FnOnce() -> Result<(T, usize), Error>,
    ) -> Result<T, Error> {
        let mut pending = self.lock();
        let (result, inserted) = commit()?;
        if inserted != 0 {
            pending.spilled = true;
            pending.stream_range_open = false;
            self.held.fetch_add(inserted as u64, Ordering::Relaxed);
            self.stored.notify_one();
        }
        Ok(result)
    }

    /// Store `observation` behind every row stored before it, in one short transaction
    /// of its own, and wake the sending task. The memory queue takes it only while it
    /// has room and no older row waits in the store alone.
    pub(super) fn push(
        &self,
        observation: &Queued,
        now_ms: u64,
        advertised: bool,
        require_router_reply: bool,
        change: Change<'_>,
    ) -> Result<Pushed, Error> {
        let mut pending = self.lock();
        let events = self
            .events
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .upgrade();
        let running = events.as_ref().is_some_and(|p| p.is_running());
        let (seq, scoped) = self.store.with_conn_fenced(|tx| {
            let scoped = run_scope(tx, observation)?.is_some();
            let inserted = tx.execute(
                "INSERT OR IGNORE INTO harness_runner_routing_outbox(event_id,module,kind,params,stored_at_ms) VALUES (?1,?2,?3,?4,?5)",
                params![
                    observation.event_id,
                    observation.module,
                    observation.kind,
                    observation.params.to_string(),
                    now_ms as i64
                ],
            )?;
            let seq = tx.last_insert_rowid();
            // The bus has no run carrier. Even a twin of a direct scoped send
            // could reach routing first and be applied without the scope the daemon supplies.
            if inserted == 1 && running && !scoped {
                crate::fact_events::route(tx, &observation.event_id, "route.account_observe", &observation.params)?;
            }
            let seq = (inserted == 1).then_some(seq);
            change.apply(tx, seq)?;
            Ok((seq, scoped))
        })?;
        let stream = advertised && running;
        if !advertised {
            pending.stream_range_open = false;
        }
        if pending.stream_mode != Some(stream) {
            pending.stream_mode = Some(stream);
            let reason = if !advertised {
                "route_fact_stream absent or unknown"
            } else if !running {
                "bus publisher not attached or not running"
            } else {
                "routing reads route_fact_stream; direct twins are duplicates"
            };
            tracing::info!(target: "routing", mode = if stream { "stream_only" } else { "direct" }, reason, "routing observation delivery mode changed");
        }
        let Some(seq) = seq else {
            return Ok(Pushed::Repeat);
        };
        // A fact publisher's acknowledgement does not tell us routing has applied
        // a plugin's limit. Keep the stream copy, but wait for the direct reply.
        if scoped || require_router_reply {
            pending.stream_range_open = false;
        } else if advertised {
            // Ignored duplicate inserts can consume sequence numbers. Only a mode
            // change closes a range; gaps with no stored row do not need metadata.
            let extend = pending.stream_range_open;
            if let Some(range) = pending.stream_ranges.last_mut().filter(|_| extend) {
                *range = *range.start()..=seq;
            } else {
                pending.stream_ranges.push(seq..=seq);
            }
            pending.stream_range_open = true;
        }
        let held = self.held.fetch_add(1, Ordering::Relaxed) + 1;
        if held > WARN_ROWS && held % WARN_ROWS == 1 {
            tracing::warn!(target: "routing", held, "the routing observation outbox holds more than 10,000 observations");
        }
        if !pending.spilled && pending.rows.len() < QUEUE_CAPACITY {
            pending.rows.push_back(Row {
                seq,
                observation: observation.clone(),
                parked: None,
                unreadable: false,
                stored_at_ms: now_ms,
                scope: None,
            });
            pending.last_seq = seq;
        } else {
            pending.spilled = true;
        }
        let closed = pending.closed;
        drop(pending);
        self.stored.notify_one();
        Ok(if closed {
            Pushed::StoredAfterStop
        } else {
            Pushed::Stored
        })
    }

    /// The row to send next: the oldest unsent one, read back from the store when the
    /// memory queue has run dry and the store holds more.
    pub(super) fn next(&self) -> Result<Next, Error> {
        let mut pending = self.lock();
        let delayed = if pending
            .reply_retry_at
            .is_some_and(|due| due <= self.now_ms())
        {
            let first = self.store.with_read(|connection| {
                connection
                    .query_row(
                        "SELECT seq,event_id,module,kind,params,parked,stored_at_ms
                     FROM harness_runner_routing_outbox WHERE parked GLOB ?1
                     ORDER BY parked,seq LIMIT 1",
                        [retry_pattern()],
                        Row::read,
                    )
                    .optional()
            })?;
            match first {
                Some(row)
                    if row
                        .reply_retry()
                        .is_some_and(|(due, _, _)| due > self.now_ms()) =>
                {
                    pending.reply_retry_at = row.reply_retry().map(|(due, _, _)| due);
                    None
                }
                Some(row) => Some(row),
                None => {
                    pending.reply_retry_at = None;
                    None
                }
            }
        } else {
            None
        };
        let is_release = |row: &Row| row.observation.kind == account_release::KIND;
        if delayed.as_ref().is_none_or(is_release) && pending.rows.is_empty() && pending.spilled {
            let after = pending.last_seq;
            let rows: Vec<Row> = self.store.with_read(|connection| {
                connection
                    .prepare(
                        "SELECT seq,event_id,module,kind,params,parked,stored_at_ms FROM harness_runner_routing_outbox \
                         WHERE seq>?1 AND (parked IS NULL OR parked NOT GLOB ?3)
                         ORDER BY seq LIMIT ?2",
                    )?
                    .query_map(params![after, QUEUE_CAPACITY as i64, retry_pattern()], Row::read)?
                    .collect()
            })?;
            pending.spilled = rows.len() == QUEUE_CAPACITY;
            if let Some(last) = rows.last() {
                pending.last_seq = last.seq;
            }
            pending.rows.extend(rows);
        }
        // A scheduled release may become due during a restart with older rows
        // still in the FIFO. Unlike observation retries, it cannot pass them.
        let front = pending.rows.front();
        let delayed =
            delayed.filter(|row| !is_release(row) || front.is_none_or(|first| first.seq > row.seq));
        let Some(mut row) = delayed.or_else(|| front.cloned()) else {
            return Ok(if pending.closed {
                Next::Done
            } else {
                Next::Wait(pending.reply_retry_at.map(|due| {
                    self.clock.1
                        + std::time::Duration::from_millis(due.saturating_sub(self.clock.0))
                }))
            });
        };
        drop(pending);
        if !row.unreadable && !is_release(&row) && row.observation.params["run_id"].is_string() {
            row.scope = self
                .store
                .with_read(|conn| run_scope(conn, &row.observation))?
                .map(Arc::new);
        }
        Ok(Next::Send(row))
    }

    /// Delete `row`, the one [`Outbox::next`] gave, once routing has it or refused it, and
    /// move on to the row after it. The memory queue moves on even when the delete fails:
    /// the row then stays in the store, and the next start sends it again, which routing
    /// answers as a duplicate.
    pub(super) fn remove(&self, row: &Row) -> Result<(), Error> {
        let deleted = self.store.with_conn_fenced(|tx| {
            tx.query_row(
                "DELETE FROM harness_runner_routing_outbox WHERE seq=?1
                 RETURNING parked IS NOT NULL AND NOT (kind=?2 AND parked GLOB ?3)",
                params![row.seq, account_release::KIND, retry_pattern()],
                |row| row.get::<_, bool>(0),
            )
            .optional()
        });
        self.pop(row);
        if let Ok(Some(parked)) = deleted {
            self.held.fetch_sub(1, Ordering::Relaxed);
            if parked {
                self.parked.fetch_sub(1, Ordering::Relaxed);
            }
        }
        if row.parked.is_some() || matches!(deleted, Ok(Some(true))) {
            self.report_parked();
        }
        deleted?;
        Ok(())
    }

    /// Set `row`, the one [`Outbox::next`] gave, aside: it stays in the store marked with
    /// `reason`, and sending moves on to the row after it. The next start sends it again.
    pub(super) fn park(&self, row: &Row, reason: &str) -> Result<(), Error> {
        let marked = self.mark_parked(row, reason);
        self.pop(row);
        self.report_parked();
        marked
    }

    /// Delay a row with an unusable reply, preserving its original event id and the
    /// retry horizon even if the process restarts. Older builds still see a parked row.
    pub(super) fn defer_reply(&self, row: &Row) -> Result<(), Error> {
        let now = self.now_ms();
        let (expires, delay) = row.reply_retry().map_or_else(
            || (now + REPLY_RETRY_LIFETIME, REPLY_RETRY_FIRST),
            |(_, expires, delay)| (expires, delay.saturating_mul(2).min(REPLY_RETRY_MAX)),
        );
        let due = (now + delay).min(expires);
        // The fixed-width deadline lets SQLite pick the earliest retry without decoding rows.
        self.defer(row, due, expires, delay)
    }

    /// Once the first release has an answer, keep the same row for the one
    /// release sent after the account question's deadline. A planned delay
    /// is not an observation delivery failure.
    pub(super) fn defer_release(
        &self,
        row: &Row,
        due: u64,
        acknowledged: bool,
    ) -> Result<(), Error> {
        let marker = format!("{REPLY_RETRY_PREFIX}{due:020}:{}:0", u64::MAX);
        self.store.with_conn_fenced(|tx| {
            tx.execute("UPDATE harness_runner_routing_outbox SET parked=?2,
                     params=CASE WHEN ?3 THEN json_remove(params,'$.repeat_after_ms') ELSE params END
                     WHERE seq=?1", params![row.seq, marker, acknowledged])
        })?;
        self.track_retry(row, due);
        Ok(())
    }

    /// An earlier observation for this run might have been taken out of the
    /// FIFO because its reply was unreadable. Let that observation retry first.
    pub(super) fn earlier_reply_retry(&self, row: &Row) -> Result<Option<u64>, Error> {
        let Some(run) = row.observation.params["run_id"].as_str() else {
            return Ok(None);
        };
        Ok(self.store.with_read(|tx| {
            tx.query_row("SELECT parked FROM harness_runner_routing_outbox WHERE seq<?1 AND kind<>?2
                          AND parked GLOB ?3 AND CASE WHEN json_valid(params) THEN json_extract(params,'$.run_id') END=?4
                          ORDER BY parked,seq LIMIT 1",
                params![row.seq, account_release::KIND, retry_pattern(), run], |row| row.get::<_, String>(0))
                .optional().map(|marker| marker.and_then(|marker| {
                    let (due, _) = marker.strip_prefix(REPLY_RETRY_PREFIX)?.split_once(':')?;
                    due.parse().ok()
                }))
        })?)
    }

    fn defer(&self, row: &Row, due: u64, expires: u64, delay: u64) -> Result<(), Error> {
        let marker = format!("{REPLY_RETRY_PREFIX}{due:020}:{expires}:{delay}");
        self.mark_parked(row, &marker)?;
        self.track_retry(row, due);
        self.report_parked();
        Ok(())
    }

    fn track_retry(&self, row: &Row, due: u64) {
        {
            let mut pending = self.lock();
            pending.reply_retry_at = Some(pending.reply_retry_at.map_or(due, |old| old.min(due)));
        }
        self.pop(row);
    }

    fn mark_parked(&self, row: &Row, reason: &str) -> Result<(), Error> {
        let marked = self.store.with_conn_fenced(|tx| {
            let was_parked = tx
                .query_row(
                    "SELECT parked IS NOT NULL AND NOT (kind=?2 AND parked GLOB ?3)
                     FROM harness_runner_routing_outbox WHERE seq=?1",
                    params![row.seq, account_release::KIND, retry_pattern()],
                    |row| row.get::<_, bool>(0),
                )
                .optional()?;
            tx.execute(
                "UPDATE harness_runner_routing_outbox SET parked=?2 WHERE seq=?1",
                params![row.seq, reason],
            )?;
            Ok(was_parked == Some(false))
        });
        if matches!(marked, Ok(true)) {
            self.parked.fetch_add(1, Ordering::Relaxed);
        }
        marked?;
        Ok(())
    }

    fn pop(&self, row: &Row) {
        let mut pending = self.lock();
        pending.stream_ranges.retain(|range| *range.end() > row.seq);
        if pending
            .rows
            .front()
            .is_some_and(|front| front.seq == row.seq)
        {
            pending.rows.pop_front();
        }
        if row.reply_retry().is_none() {
            self.advanced.fetch_max(row.seq, Ordering::Release);
        }
        self.removed.notify_waiters();
    }

    /// Close the outbox for a stop: once nothing is left to send, [`Outbox::next`]
    /// answers [`Next::Done`] instead of [`Next::Wait`]. Rows are still stored after it.
    pub(super) fn close(&self) {
        self.lock().closed = true;
        self.stored.notify_one();
    }

    /// Resolves once a row has been stored, or the outbox closed, since the sending task
    /// last waited here.
    pub(super) async fn stored(&self) {
        self.stored.notified().await;
    }

    /// Wait on the durable rows, including a send in flight or rows spilled from
    /// memory. The admission prefix is part of every observation's event id.
    pub(super) async fn wait_for_admissions(
        self: &Arc<Self>,
        ids: Vec<String>,
    ) -> Result<(), Error> {
        let ranges: Arc<[_]> = ids
            .into_iter()
            .map(|id| (format!("{id}:"), format!("{id};")))
            .collect();
        loop {
            let removed = self.removed.notified();
            let outbox = self.clone();
            let ranges = ranges.clone();
            let pending = tokio::task::spawn_blocking(move || {
                outbox.store.with_read(|connection| {
                    let mut query = connection.prepare_cached(
                        "SELECT EXISTS(SELECT 1 FROM harness_runner_routing_outbox \
                         WHERE event_id >= ?1 AND event_id < ?2 AND seq > ?3
                           AND (parked IS NULL OR parked NOT GLOB ?4))",
                    )?;
                    let advanced = outbox.advanced.load(Ordering::Acquire);
                    for (start, end) in ranges.iter() {
                        if query
                            .query_row(params![start, end, advanced, retry_pattern()], |row| {
                                row.get::<_, bool>(0)
                            })?
                        {
                            return Ok(true);
                        }
                    }
                    Ok(false)
                })
            })
            .await??;
            if !pending {
                return Ok(());
            }
            removed.await;
        }
    }

    /// How many rows the store holds, parked ones included.
    pub(super) fn held(&self) -> u64 {
        self.held.load(Ordering::Relaxed)
    }

    pub(super) fn delivery(&self, row: &Row) -> Result<crate::fact_events::Delivery, Error> {
        let publisher = self
            .events
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .upgrade();
        publisher.map_or(Ok(crate::fact_events::Delivery::Unavailable), |publisher| {
            publisher.delivery(&row.observation.event_id)
        })
    }

    pub(super) fn delivery_changes(&self) -> Option<tokio::sync::watch::Receiver<()>> {
        self.events
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .upgrade()
            .map(|publisher| publisher.delivery_changes())
    }

    /// The outbox clock for stream and reply retry deadlines. It is not a clock for facts
    /// from other modules.
    pub(super) fn now_ms(&self) -> u64 {
        // Anchor stored wall-clock timestamps to a monotonic clock so wall-clock
        // corrections cannot extend the unacknowledged-publish wait beyond 30 seconds.
        self.clock
            .0
            .saturating_add(self.clock.1.elapsed().as_millis() as u64)
    }

    /// Set this outbox's clock back, as a sleep of `ms` leaves it.
    #[cfg(test)]
    pub(super) fn sleep_for_test(&mut self, ms: u64) {
        self.clock.0 -= ms;
    }

    pub(super) fn stream_deadline(&self, row: &Row) -> Option<tokio::time::Instant> {
        if row.scope.is_some() {
            return None;
        }
        self.lock()
            .stream_ranges
            .iter()
            .any(|range| range.contains(&row.seq))
            .then(|| {
                self.clock.1
                    + std::time::Duration::from_millis(
                        row.stored_at_ms
                            .saturating_sub(self.clock.0)
                            .saturating_add(30_000),
                    )
            })
    }

    /// How many rows the memory queue holds.
    #[cfg(any(test, feature = "test-seams"))]
    pub(super) fn in_memory(&self) -> usize {
        self.lock().rows.len()
    }

    /// Tell the module's health how many rows are parked, naming the oldest and why.
    fn report_parked(&self) {
        let Some(sink) = &self.parked_sink else {
            return;
        };
        let count = self.parked.load(Ordering::Relaxed);
        if count == 0 {
            sink(None);
            return;
        }
        let parked = self.store.with_read(|connection| {
            let oldest = connection
                .query_row(
                    "SELECT event_id, parked FROM harness_runner_routing_outbox \
                     WHERE parked IS NOT NULL AND NOT (kind=?1 AND parked GLOB ?2) ORDER BY seq LIMIT 1",
                    params![account_release::KIND, retry_pattern()],
                    |row| Ok((text(row, 0)?, text(row, 1)?)),
                )
                .optional()?;
            Ok((count, oldest))
        });
        match parked {
            Ok((count, oldest)) => {
                let (event_id, reason) = oldest.unwrap_or_default();
                let reason = reason.as_deref().unwrap_or_default();
                let reason = if reason.starts_with(REPLY_RETRY_PREFIX) {
                    "unusable acknowledgement, retry scheduled"
                } else {
                    reason
                };
                sink(Some(format!(
                    "{count} routing observations parked; first {} ({reason})",
                    event_id.unwrap_or_default()
                )))
            }
            Err(error) => {
                tracing::warn!(target: "routing", %error, "could not count the parked routing observations");
            }
        }
    }
}

/// Column `index` of `row`, which the relay always writes as text: `None` when it holds
/// anything else, so one such row can't fail the read of every row around it.
fn text(row: &rusqlite::Row<'_>, index: usize) -> rusqlite::Result<Option<String>> {
    Ok(match row.get_ref(index)? {
        ValueRef::Text(bytes) => std::str::from_utf8(bytes).ok().map(str::to_owned),
        _ => None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stored_report_seeks_by_run_and_rejects_duplicate_owners() {
        let dir = tempfile::tempdir().unwrap();
        let (store, _) = crate::tests::open(&dir.path().join("store.db"));
        let observation = Queued {
            session: None,
            module: "router".into(),
            event_id: "finish".into(),
            kind: "run_finished".into(),
            params: serde_json::json!({"run_id":"duplicate"}),
        };
        store.with_conn_fenced(|tx| {
            let plan: String = tx.query_row(&format!("EXPLAIN QUERY PLAN {STORED_RUN_SCOPE}"), ["duplicate"], |row| row.get(3))?;
            assert!(plan.contains("SEARCH harness_runner_run USING INDEX harness_runner_run_by_id (run_id=?)"), "{plan}");
            for session in ["first", "second"] {
                tx.execute("INSERT INTO harness_runner_run(session_ref,run_id,seq,record,summary) VALUES (?1,'duplicate',1,'{}','{}')", [session])?;
            }
            assert!(matches!(run_scope(tx, &observation), Err(rusqlite::Error::InvalidQuery)));
            Ok(())
        }).unwrap();
    }

    #[test]
    fn routing_scope_outbox_never_publishes_a_scoped_twin_and_sends_orphan_unscoped() {
        use serde_json::json;
        let store = crate::routing::tests::scratch_store("route-scoped-bus");
        let outbox = Outbox::open(store.clone(), None).unwrap();
        let publisher =
            crate::fact_events::Publisher::open(store.clone(), crate::session_events::ROUTE_FACT)
                .unwrap();
        publisher.set_running_for_test(true);
        outbox.attach_events(&publisher);
        let scope = SessionScope {
            owner: subc_protocol::Principal::Reserved {
                module_id: "head-owner".into(),
            },
            scope_ref: "head-ref".into(),
            epoch: 2,
            project_id: Some("head-project".into()),
        };
        let record = json!({"scope":scope,"state":"completed"}).to_string();
        store.with_conn_fenced(|tx| tx.execute(
            "INSERT INTO harness_runner_run(session_ref,run_id,seq,record,summary) VALUES ('head','kept-run',1,?1,?1)",
            [&record],
        )).unwrap();
        for (id, kind, body) in [
            ("finish", "run_finished", json!({"run_id":"kept-run"})),
            (
                "exhausted",
                "account_limit_exhausted",
                json!({"limit_window":"five_hour"}),
            ),
        ] {
            outbox
                .push(
                    &Queued {
                        session: Some("head".into()),
                        module: "router".into(),
                        event_id: id.into(),
                        kind: kind.into(),
                        params: body,
                    },
                    100,
                    true,
                    false,
                    Change::None,
                )
                .unwrap();
        }
        let Next::Send(head) = outbox.next().unwrap() else {
            panic!("missing scoped row")
        };
        assert_eq!(head.scope.as_deref(), Some(&scope));
        assert!(outbox.stream_deadline(&head).is_none());
        assert_eq!(
            publisher.snapshot()["pending"],
            1,
            "only the account-state report gets a bus twin"
        );
        drop(outbox);

        store
            .with_conn_fenced(|tx| {
                tx.execute("DELETE FROM harness_runner_run WHERE run_id='kept-run'", [])
            })
            .unwrap();
        let replayed = Outbox::open(store, None).unwrap();
        let Next::Send(orphan) = replayed.next().unwrap() else {
            panic!("missing orphaned row")
        };
        assert_eq!(orphan.scope, None);
        assert_eq!(orphan.observation.params, json!({"run_id":"kept-run"}));
        replayed.remove(&orphan).unwrap();
        let Next::Send(account_state) = replayed.next().unwrap() else {
            panic!("missing account-state row")
        };
        assert_eq!(account_state.scope, None);
        assert_eq!(account_state.observation.event_id, "exhausted");
    }

    #[test]
    fn stream_sequence_ranges_grow_with_mode_changes_not_duplicate_sequence_gaps() {
        let store = crate::routing::tests::scratch_store("route-stream-sequence-ranges");
        let outbox = Outbox::open(store, None).unwrap();
        let observation = Queued {
            event_id: "first".into(),
            module: "router".into(),
            kind: "attempt".into(),
            params: serde_json::json!({}),
            session: None,
        };
        let now = outbox.now_ms();
        assert_eq!(
            outbox
                .push(&observation, now, true, false, Change::None)
                .unwrap(),
            Pushed::Stored
        );
        for _ in 0..1025 {
            assert_eq!(
                outbox
                    .push(&observation, now, true, false, Change::None)
                    .unwrap(),
                Pushed::Repeat
            );
        }
        for (id, advertised) in [("second", true), ("direct", false), ("fourth", true)] {
            let next = Queued {
                event_id: id.into(),
                ..observation.clone()
            };
            assert_eq!(
                outbox
                    .push(&next, now, advertised, false, Change::None)
                    .unwrap(),
                Pushed::Stored
            );
        }
        assert_eq!(outbox.lock().stream_ranges.len(), 2);
        for eligible in [true, true, false, true] {
            let Next::Send(row) = outbox.next().unwrap() else {
                panic!("missing row")
            };
            assert_eq!(outbox.stream_deadline(&row).is_some(), eligible);
            outbox.remove(&row).unwrap();
        }
        assert!(outbox.lock().stream_ranges.is_empty());
    }

    #[test]
    fn routing_facts_queue_only_with_an_attached_running_drainer() {
        let store = crate::routing::tests::scratch_store("route-bus-attached");
        let outbox = Outbox::open(store.clone(), None).unwrap();
        let push = |id: &str| {
            outbox
                .push(
                    &Queued {
                        module: "routing".into(),
                        event_id: id.into(),
                        kind: "attempt".into(),
                        params: serde_json::json!({"event_id":id,"kind":"attempt"}),
                        session: None,
                    },
                    100,
                    false,
                    false,
                    Change::None,
                )
                .unwrap()
        };
        assert_eq!(push("unattached"), Pushed::Stored);
        let publisher =
            crate::fact_events::Publisher::open(store.clone(), crate::session_events::ROUTE_FACT)
                .unwrap();
        outbox.attach_events(&publisher);
        assert_eq!(push("not-started"), Pushed::Stored);
        assert_eq!(publisher.snapshot()["pending"], 0);
        publisher.set_running_for_test(true);
        assert_eq!(push("running"), Pushed::Stored);
        assert_eq!(publisher.snapshot()["pending"], 1);
        publisher.set_running_for_test(false);
        assert_eq!(push("stopped"), Pushed::Stored);
        assert_eq!(publisher.snapshot()["pending"], 1);
        drop(publisher);
        assert_eq!(push("detached"), Pushed::Stored);
        assert_eq!(outbox.held(), 5);
        let queued: u64 = store
            .with_read(|conn| {
                conn.query_row("SELECT count(*) FROM harness_fact_outbox", [], |r| {
                    read_u64(r, 0)
                })
            })
            .unwrap();
        assert_eq!(queued, 1);
    }

    #[test]
    fn routing_fact_and_direct_outbox_commit_together_without_duplicate_events() {
        let store = crate::routing::tests::scratch_store("route-bus-commit");
        let outbox = Outbox::open(store.clone(), None).unwrap();
        let publisher =
            crate::fact_events::Publisher::open(store.clone(), crate::session_events::ROUTE_FACT)
                .unwrap();
        publisher.set_running_for_test(true);
        outbox.attach_events(&publisher);
        let observation = Queued {
            module: "routing".into(),
            event_id: "admission:1:attempt".into(),
            kind: "attempt".into(),
            params: serde_json::json!({"event_id":"admission:1:attempt","kind":"attempt","admission_id":"admission"}),
            session: None,
        };
        assert_eq!(
            outbox
                .push(&observation, 100, false, false, Change::None)
                .unwrap(),
            Pushed::Stored
        );
        assert_eq!(
            outbox
                .push(&observation, 101, false, false, Change::None)
                .unwrap(),
            Pushed::Repeat
        );
        let body: String = store
            .with_read(|conn| {
                conn.query_row("SELECT body FROM harness_fact_outbox", [], |r| r.get(0))
            })
            .unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&body).unwrap(),
            serde_json::json!({"op":"route.account_observe","params":observation.params})
        );
        store.with_conn_fenced(|tx| {
            tx.execute_batch("CREATE TRIGGER reject_route BEFORE INSERT ON harness_runner_routing_outbox WHEN NEW.event_id='reject' BEGIN SELECT RAISE(ABORT,'rejected'); END;")
        }).unwrap();
        let rejected = Queued {
            event_id: "reject".into(),
            ..observation.clone()
        };
        assert!(outbox
            .push(&rejected, 102, false, false, Change::None)
            .is_err());
        let counts: (u64,u64) = store.with_read(|conn| conn.query_row("SELECT (SELECT count(*) FROM harness_runner_routing_outbox),(SELECT count(*) FROM harness_fact_outbox)", [], |r| Ok((read_u64(r, 0)?,read_u64(r, 1)?)))).unwrap();
        assert_eq!(counts, (1, 1));
        let mut large = observation.clone();
        large.event_id = "large".into();
        large.params["run_id"] = serde_json::json!("x".repeat(4096));
        assert_eq!(
            outbox
                .push(&large, 103, false, false, Change::None)
                .unwrap(),
            Pushed::Stored
        );
        assert_eq!(outbox.held(), 2);
        assert_eq!(
            store
                .with_read(|conn| conn.query_row(
                    "SELECT count(*) FROM harness_fact_outbox",
                    [],
                    |r| read_u64(r, 0)
                ))
                .unwrap(),
            1
        );
    }

    #[test]
    fn parked_counts_follow_only_committed_changes_and_survive_reopen() {
        let store = crate::routing::tests::scratch_store("parked-count-cache");
        let heard = Arc::new(Mutex::new(None));
        let sink: ParkedSink = {
            let heard = heard.clone();
            Arc::new(move |reason| *heard.lock().unwrap() = reason)
        };
        let outbox = Outbox::open(store.clone(), Some(sink.clone())).unwrap();
        let mut rows = Vec::new();
        for id in ["first", "second", "failed"] {
            outbox
                .push(
                    &Queued {
                        event_id: id.into(),
                        module: "router".into(),
                        kind: "run_finished".into(),
                        params: serde_json::json!({}),
                        session: None,
                    },
                    100,
                    false,
                    false,
                    Change::None,
                )
                .unwrap();
            let Next::Send(row) = outbox.next().unwrap() else {
                panic!("missing queued row")
            };
            outbox.park(&row, "unreadable").unwrap();
            outbox.park(&row, "unreadable").unwrap();
            rows.push(row);
        }
        assert_eq!(outbox.parked.load(Ordering::Relaxed), 3);
        assert_eq!(
            heard.lock().unwrap().as_deref(),
            Some("3 routing observations parked; first first (unreadable)")
        );
        store
            .with_conn(|conn| {
                conn.execute_batch(
            "CREATE TRIGGER refuse_outbox_delete BEFORE DELETE ON harness_runner_routing_outbox
             BEGIN SELECT RAISE(ABORT, 'injected delete failure'); END;"
        )
            })
            .unwrap();
        assert!(outbox.remove(&rows[0]).is_err());
        assert_eq!(outbox.parked.load(Ordering::Relaxed), 3);
        store
            .with_conn(|conn| conn.execute_batch("DROP TRIGGER refuse_outbox_delete"))
            .unwrap();
        outbox.remove(&rows[0]).unwrap();
        assert_eq!(
            heard.lock().unwrap().as_deref(),
            Some("2 routing observations parked; first second (unreadable)")
        );
        drop(outbox);
        let reopened = Outbox::open(store, Some(sink)).unwrap();
        assert_eq!(reopened.parked.load(Ordering::Relaxed), 2);
        for row in &rows[1..] {
            reopened.remove(row).unwrap();
        }
        assert_eq!(reopened.parked.load(Ordering::Relaxed), 0);
        assert!(heard.lock().unwrap().is_none());
    }
}
