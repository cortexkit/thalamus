use std::fmt;
use std::sync::{Arc, Mutex};

use cortexkit_store::{Migration, SqliteStore, StoreError};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};

pub const COMMAND_QUEUE_CAPACITY: i64 = 1024;
pub const BIND_WINDOW_MS: i64 = 15 * 60 * 1000;
pub const PLAN_BACKSTOP_MS: i64 = (1500 + 30) * 1000;
pub const MAX_WRAPUP_REQUEST_BUDGET_SECS: u64 = 3800;
pub const ATTEMPT_LEASE_MS: i64 = MAX_WRAPUP_REQUEST_BUDGET_SECS as i64 * 1000;
pub const AUTO_DELIVERY_WINDOW_MS: i64 = 7600 * 1000;

pub(crate) const COMMAND_NAMESPACE: &str = "deferred_commands";
const COMMAND_KIND_WRAPUP: &str = "wrapup";
pub(crate) const MIGRATIONS: &[Migration] = &[
    Migration {
        version: 1,
        statements: "
            CREATE TABLE pending_instance_commands (
              instance_token TEXT NOT NULL,
              command_kind TEXT NOT NULL,
              command_id TEXT NOT NULL UNIQUE,
              args_json TEXT NOT NULL,
              clamped INTEGER NOT NULL,
              state TEXT NOT NULL,
              created_at_ms INTEGER NOT NULL,
              bind_deadline_ms INTEGER NOT NULL,
              enqueue_boot_id TEXT NOT NULL,
              min_request_sequence INTEGER NOT NULL,
              bound_scope_key TEXT,
              bound_project_root TEXT,
              bound_harness TEXT,
              bound_at_ms INTEGER,
              attempt_count INTEGER NOT NULL DEFAULT 0,
              next_attempt_at_ms INTEGER,
              attempt_lease_until_ms INTEGER,
              delivery_deadline_ms INTEGER,
              last_error TEXT,
              updated_at_ms INTEGER NOT NULL,
              PRIMARY KEY (instance_token, command_kind)
            );
            CREATE INDEX pending_instance_commands_due
              ON pending_instance_commands(state, next_attempt_at_ms);
        ",
    },
    Migration {
        version: 2,
        statements: "
            CREATE INDEX pending_instance_commands_expiry
              ON pending_instance_commands(state, bind_deadline_ms);
        ",
    },
];

#[derive(Debug)]
pub enum CommandStoreError {
    Store(StoreError),
    QueueFull,
    CasMiss,
    InvalidRow(String),
}

impl fmt::Display for CommandStoreError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Store(error) => write!(formatter, "{error:?}"),
            Self::QueueFull => formatter.write_str("command queue is full"),
            Self::CasMiss => formatter.write_str("command state changed before update"),
            Self::InvalidRow(error) => write!(formatter, "invalid command row: {error}"),
        }
    }
}

impl std::error::Error for CommandStoreError {}

impl From<StoreError> for CommandStoreError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

#[derive(Debug, Clone)]
pub struct EnqueueCommand {
    pub instance_token: String,
    pub command_id: String,
    pub keep: i64,
    pub clamped: bool,
    pub created_at_ms: i64,
    pub enqueue_boot_id: String,
    pub min_request_sequence: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnqueueResult {
    pub queued: bool,
    pub command_id: String,
    pub keep: i64,
    pub clamped: bool,
    pub expires_at_ms: i64,
}

#[derive(Debug, Clone)]
pub struct CommandBindRequest<'a> {
    pub instance_token: &'a str,
    pub request_boot_id: &'a str,
    pub request_sequence: u64,
    pub scope_key: &'a str,
    pub project_root: &'a str,
    pub harness: &'a str,
    pub now_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoundCommand {
    pub command_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BindOutcome {
    pub bound: Option<BoundCommand>,
    pub expired_unbound: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimedCommand {
    pub command_id: String,
    pub attempt_count: i64,
    pub scope_key: String,
    pub project_root: String,
    pub harness: String,
    pub keep: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttemptResult {
    Completed,
    NothingToCompact,
    AlreadyInProgress,
    Failed,
    Retry,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct StateGauge {
    pub count: u64,
    pub oldest_age_ms: Option<u64>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct CommandSnapshot {
    pub awaiting_trigger: StateGauge,
    pub bound_waiting_current: StateGauge,
    pub retry_pending: StateGauge,
    pub in_flight: StateGauge,
    pub delivered: StateGauge,
    pub retained_failed: StateGauge,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct CommandRuntimeSnapshot {
    /// Every enqueue this boot attempted, whatever became of it: the denominator for the
    /// counters below.
    ///
    /// They record only the two outcomes that reached the queue -- a fresh insert and a
    /// duplicate -- so a boot that refused every enqueue against a full queue reports the
    /// same zeros as a boot nothing was ever queued on. Those are opposite states, and the
    /// first one is a gateway silently dropping the commands it exists to deliver.
    ///
    /// Counted before the outcome is known rather than summed from the outcomes, so a
    /// refusal that increments nothing still moves it. `attempts - queued - duplicate` is
    /// then the number of enqueues the queue turned away, which no counter here reports
    /// directly and which is the one worth noticing.
    pub enqueue_attempts: u64,
    pub queued: u64,
    pub duplicate: u64,
    pub bound: u64,
    pub completed: u64,
    pub unbound_expired: u64,
    pub failed_attempts: u64,
    pub reconciler_alive: bool,
    pub last_successful_scan_at_ms: Option<u64>,
    pub last_error: Option<String>,
    pub last_error_at_ms: Option<u64>,
}

#[derive(Debug, Default)]
pub struct CommandStats {
    inner: Mutex<CommandRuntimeSnapshot>,
}

impl CommandStats {
    pub fn snapshot(&self) -> CommandRuntimeSnapshot {
        self.record().clone()
    }

    /// Take the record, including after a thread panicked while holding it.
    ///
    /// Substituting a default on a poisoned lock is what this replaces, and the default is
    /// not a neutral answer: every counter reads zero, the last error reads as no error, and
    /// the last scan reads as never scanned. That is a plausible record of a store nothing
    /// has happened to yet, so a reader cannot tell it from one -- and the recorded error it
    /// discards is likelier to matter than usual, since whatever poisoned the lock is the
    /// kind of event the record exists to describe. Each field is written whole, so a panic
    /// can leave an update missing but never half-applied.
    fn record(&self) -> std::sync::MutexGuard<'_, CommandRuntimeSnapshot> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn update(&self, update: impl FnOnce(&mut CommandRuntimeSnapshot)) {
        update(&mut self.record());
    }

    pub fn set_reconciler_alive(&self, alive: bool) {
        self.update(|snapshot| snapshot.reconciler_alive = alive);
    }

    /// Mark the reconciler running until the returned value is dropped.
    ///
    /// Clearing the flag on the way out of the loop is not enough, because the flag exists
    /// to report the reconciler dying UNEXPECTEDLY and a panic unwinds straight past that
    /// line. It would then read as running forever: correct after the clean shutdown nobody
    /// needs to be told about, wrong in exactly the case it was added for. Tying it to a
    /// value the runtime drops on every exit path makes the two agree by construction.
    pub fn reconciler_running(self: &Arc<Self>) -> ReconcilerLiveness {
        self.set_reconciler_alive(true);
        ReconcilerLiveness {
            stats: Arc::clone(self),
        }
    }

    pub fn record_scan(&self, now_ms: i64) {
        self.update(|snapshot| {
            snapshot.last_successful_scan_at_ms = Some(now_ms.max(0) as u64);
        });
    }

    pub fn record_error(&self, error: impl Into<String>, now_ms: i64) {
        self.update(|snapshot| {
            snapshot.last_error = Some(error.into());
            snapshot.last_error_at_ms = Some(now_ms.max(0) as u64);
        });
    }
}

/// Clears the reconciler's liveness flag however its task ends.
pub struct ReconcilerLiveness {
    stats: Arc<CommandStats>,
}

impl Drop for ReconcilerLiveness {
    fn drop(&mut self) {
        self.stats.set_reconciler_alive(false);
    }
}

/// A hint only. Durable indexed scans remain the correctness source.
pub trait CommandWakeSink: Send + Sync {
    fn wake(&self, command_id: &str);
}

#[derive(Clone)]
pub struct DeferredCommandStore {
    store: Arc<SqliteStore>,
    stats: Arc<CommandStats>,
}

impl DeferredCommandStore {
    pub fn from_shared(store: Arc<SqliteStore>) -> Result<Self, StoreError> {
        store.migrate(COMMAND_NAMESPACE, MIGRATIONS)?;
        Ok(Self {
            store,
            stats: Arc::new(CommandStats::default()),
        })
    }

    pub fn stats(&self) -> Arc<CommandStats> {
        Arc::clone(&self.stats)
    }

    pub fn enqueue(&self, command: EnqueueCommand) -> Result<EnqueueResult, CommandStoreError> {
        #[derive(Debug)]
        enum TransactionResult {
            Existing(EnqueueResult),
            Inserted(EnqueueResult),
            Full,
        }

        let min_sequence = i64::try_from(command.min_request_sequence).map_err(|_| {
            CommandStoreError::InvalidRow("request sequence exceeds SQLite INTEGER".into())
        })?;
        let bind_deadline_ms = command.created_at_ms.saturating_add(BIND_WINDOW_MS);
        let transaction = self.store.with_conn_fenced(|conn| {
            self.purge_expired_in_conn(conn, command.created_at_ms)?;
            let existing = conn
                .query_row(
                    "SELECT command_id, args_json, clamped, state, bind_deadline_ms
                     FROM pending_instance_commands
                     WHERE instance_token=?1 AND command_kind=?2",
                    params![command.instance_token, COMMAND_KIND_WRAPUP],
                    |row| {
                        let command_id: String = row.get(0)?;
                        let args_json: String = row.get(1)?;
                        let clamped: i64 = row.get(2)?;
                        let state: String = row.get(3)?;
                        let bind_deadline_ms: i64 = row.get(4)?;
                        Ok((command_id, args_json, clamped, state, bind_deadline_ms))
                    },
                )
                .optional()?;
            if let Some((command_id, args_json, clamped, state, deadline)) = existing {
                if state == "failed" {
                    let changed = conn.execute(
                        "DELETE FROM pending_instance_commands
                         WHERE instance_token=?1 AND command_kind=?2 AND command_id=?3
                           AND state='failed'",
                        params![command.instance_token, COMMAND_KIND_WRAPUP, command_id],
                    )?;
                    if changed != 1 {
                        return Err(rusqlite::Error::InvalidQuery);
                    }
                } else {
                    let keep = parse_keep(&args_json)?;
                    return Ok(TransactionResult::Existing(EnqueueResult {
                        queued: false,
                        command_id,
                        keep,
                        clamped: clamped != 0,
                        expires_at_ms: if state == "awaiting_trigger" {
                            deadline
                        } else {
                            0
                        },
                    }));
                }
            }

            let count: i64 = conn.query_row(
                "SELECT COUNT(*) FROM pending_instance_commands",
                [],
                |row| row.get(0),
            )?;
            if count >= COMMAND_QUEUE_CAPACITY {
                return Ok(TransactionResult::Full);
            }
            let args_json = serde_json::to_string(&WrapupArgs { keep: command.keep })
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
            let changed = conn.execute(
                "INSERT INTO pending_instance_commands (
                    instance_token, command_kind, command_id, args_json, clamped, state,
                    created_at_ms, bind_deadline_ms, enqueue_boot_id, min_request_sequence,
                    next_attempt_at_ms, updated_at_ms
                 ) VALUES (?1, ?2, ?3, ?4, ?5, 'awaiting_trigger', ?6, ?7, ?8, ?9, NULL, ?6)",
                params![
                    command.instance_token,
                    COMMAND_KIND_WRAPUP,
                    command.command_id,
                    args_json,
                    i64::from(command.clamped),
                    command.created_at_ms,
                    bind_deadline_ms,
                    command.enqueue_boot_id,
                    min_sequence,
                ],
            )?;
            if changed != 1 {
                return Err(rusqlite::Error::InvalidQuery);
            }
            Ok(TransactionResult::Inserted(EnqueueResult {
                queued: true,
                command_id: command.command_id,
                keep: command.keep,
                clamped: command.clamped,
                expires_at_ms: bind_deadline_ms,
            }))
        })?;

        self.stats.update(|snapshot| snapshot.enqueue_attempts += 1);
        match transaction {
            TransactionResult::Full => Err(CommandStoreError::QueueFull),
            TransactionResult::Existing(result) => {
                self.stats.update(|snapshot| snapshot.duplicate += 1);
                Ok(result)
            }
            TransactionResult::Inserted(result) => {
                self.stats.update(|snapshot| snapshot.queued += 1);
                Ok(result)
            }
        }
    }

    fn purge_expired_in_conn(&self, conn: &Connection, now_ms: i64) -> rusqlite::Result<u64> {
        let expired = conn.execute(
            "DELETE FROM pending_instance_commands
             WHERE state='awaiting_trigger' AND bind_deadline_ms < ?1",
            params![now_ms],
        )? as u64;
        if expired > 0 {
            self.stats
                .update(|snapshot| snapshot.unbound_expired += expired);
        }
        Ok(expired)
    }

    pub(crate) fn bind_in_conn(
        &self,
        conn: &Connection,
        request: &CommandBindRequest<'_>,
    ) -> rusqlite::Result<BindOutcome> {
        let expired = self.purge_expired_in_conn(conn, request.now_ms)?;

        let pending = conn
            .query_row(
                "SELECT command_id, enqueue_boot_id, min_request_sequence, bind_deadline_ms
                 FROM pending_instance_commands
                 WHERE instance_token=?1 AND command_kind=?2 AND state='awaiting_trigger'",
                params![request.instance_token, COMMAND_KIND_WRAPUP],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, i64>(2)?,
                        row.get::<_, i64>(3)?,
                    ))
                },
            )
            .optional()?;

        let mut bound = None;
        if let Some((command_id, enqueue_boot_id, min_sequence, bind_deadline)) = pending {
            let causally_after = request.request_sequence != 0
                && (enqueue_boot_id != request.request_boot_id
                    || i64::try_from(request.request_sequence)
                        .ok()
                        .is_some_and(|sequence| sequence >= min_sequence));
            if causally_after && bind_deadline >= request.now_ms {
                let next_attempt_at_ms = request.now_ms.saturating_add(PLAN_BACKSTOP_MS);
                let changed = conn.execute(
                    "UPDATE pending_instance_commands SET
                        state='bound_waiting_current', bound_scope_key=?1,
                        bound_project_root=?2, bound_harness=?3, bound_at_ms=?4,
                        next_attempt_at_ms=?5, updated_at_ms=?4
                     WHERE command_id=?6 AND state='awaiting_trigger'",
                    params![
                        request.scope_key,
                        request.project_root,
                        request.harness,
                        request.now_ms,
                        next_attempt_at_ms,
                        command_id,
                    ],
                )?;
                if changed != 1 {
                    return Err(rusqlite::Error::InvalidQuery);
                }
                bound = Some(BoundCommand { command_id });
            }
        }

        if bound.is_some() {
            self.stats.update(|snapshot| snapshot.bound += 1);
        }
        Ok(BindOutcome {
            bound,
            expired_unbound: expired,
        })
    }

    pub fn publish_ready(&self, command_id: &str, now_ms: i64) -> Result<bool, StoreError> {
        let deadline = now_ms.saturating_add(AUTO_DELIVERY_WINDOW_MS);
        self.store.with_conn_fenced(|conn| {
            let changed = conn.execute(
                "UPDATE pending_instance_commands SET state='retry_pending',
                    next_attempt_at_ms=?1,
                    delivery_deadline_ms=COALESCE(delivery_deadline_ms, ?2),
                    updated_at_ms=?1
                 WHERE command_id=?3 AND state='bound_waiting_current'",
                params![now_ms, deadline, command_id],
            )?;
            Ok(changed == 1)
        })
    }

    /// A restart proves no prior transform can still publish, so all bound rows are ready.
    pub fn promote_waiting_on_boot(&self, now_ms: i64) -> Result<u64, StoreError> {
        let deadline = now_ms.saturating_add(AUTO_DELIVERY_WINDOW_MS);
        self.store.with_conn_fenced(|conn| {
            let mut statement = conn.prepare(
                "SELECT command_id FROM pending_instance_commands
                 WHERE state='bound_waiting_current'",
            )?;
            let ids = statement
                .query_map([], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            drop(statement);
            let mut promoted = 0;
            for command_id in ids {
                let changed = conn.execute(
                    "UPDATE pending_instance_commands SET state='retry_pending',
                        next_attempt_at_ms=?1,
                        delivery_deadline_ms=COALESCE(delivery_deadline_ms, ?2),
                        updated_at_ms=?1
                     WHERE command_id=?3 AND state='bound_waiting_current'",
                    params![now_ms, deadline, command_id],
                )?;
                if changed != 1 {
                    return Err(rusqlite::Error::InvalidQuery);
                }
                promoted += 1;
            }
            Ok(promoted)
        })
    }

    /// Promote backstops, recover expired leases, expire deadlines, then list due IDs.
    pub fn reconcile_due(&self, now_ms: i64, limit: usize) -> Result<Vec<String>, StoreError> {
        let deadline = now_ms.saturating_add(AUTO_DELIVERY_WINDOW_MS);
        self.store.with_conn_fenced(|conn| {
            self.purge_expired_in_conn(conn, now_ms)?;
            let waiting = select_ids(
                conn,
                "SELECT command_id FROM pending_instance_commands
                 WHERE state='bound_waiting_current' AND next_attempt_at_ms <= ?1",
                now_ms,
            )?;
            for command_id in waiting {
                let changed = conn.execute(
                    "UPDATE pending_instance_commands SET state='retry_pending',
                        next_attempt_at_ms=?1,
                        delivery_deadline_ms=COALESCE(delivery_deadline_ms, ?2),
                        updated_at_ms=?1
                     WHERE command_id=?3 AND state='bound_waiting_current'",
                    params![now_ms, deadline, command_id],
                )?;
                if changed != 1 {
                    return Err(rusqlite::Error::InvalidQuery);
                }
            }

            let expired_leases = select_attempts(
                conn,
                "SELECT command_id, attempt_count FROM pending_instance_commands
                 WHERE state='in_flight' AND attempt_lease_until_ms <= ?1",
                now_ms,
            )?;
            for (command_id, attempt_count) in expired_leases {
                let delivery_deadline: i64 = conn
                    .query_row(
                        "SELECT delivery_deadline_ms FROM pending_instance_commands
                         WHERE command_id=?1 AND state='in_flight' AND attempt_count=?2",
                        params![command_id, attempt_count],
                        |row| row.get(0),
                    )
                    .optional()?
                    .flatten()
                    .ok_or(rusqlite::Error::InvalidQuery)?;
                let (state, next_attempt) = if delivery_deadline <= now_ms {
                    ("failed", None)
                } else {
                    ("retry_pending", Some(now_ms))
                };
                let changed = conn.execute(
                    "UPDATE pending_instance_commands SET state=?1,
                        next_attempt_at_ms=?2, attempt_lease_until_ms=NULL,
                        last_error='attempt lease expired', updated_at_ms=?3
                     WHERE command_id=?4 AND state='in_flight' AND attempt_count=?5",
                    params![state, next_attempt, now_ms, command_id, attempt_count],
                )?;
                if changed != 1 {
                    return Err(rusqlite::Error::InvalidQuery);
                }
            }

            let expired_ready = select_ids(
                conn,
                "SELECT command_id FROM pending_instance_commands
                 WHERE state IN ('retry_pending','delivered')
                   AND delivery_deadline_ms <= ?1",
                now_ms,
            )?;
            for command_id in expired_ready {
                let changed = conn.execute(
                    "UPDATE pending_instance_commands SET state='failed',
                        next_attempt_at_ms=NULL, last_error='delivery deadline expired',
                        updated_at_ms=?1
                     WHERE command_id=?2 AND state IN ('retry_pending','delivered')
                       AND delivery_deadline_ms <= ?1",
                    params![now_ms, command_id],
                )?;
                if changed != 1 {
                    return Err(rusqlite::Error::InvalidQuery);
                }
            }

            let mut statement = conn.prepare(
                "SELECT command_id FROM pending_instance_commands
                 WHERE state IN ('retry_pending','delivered')
                   AND next_attempt_at_ms <= ?1
                   AND delivery_deadline_ms > ?1
                 ORDER BY next_attempt_at_ms, created_at_ms LIMIT ?2",
            )?;
            let rows = statement
                .query_map(params![now_ms, limit as i64], |row| row.get(0))?
                .collect();
            rows
        })
    }

    pub fn claim(
        &self,
        command_id: &str,
        now_ms: i64,
    ) -> Result<Option<ClaimedCommand>, CommandStoreError> {
        let claimed = self.store.with_conn_fenced(|conn| {
            let row = conn
                .query_row(
                    "SELECT state, attempt_count, next_attempt_at_ms, delivery_deadline_ms,
                            bound_scope_key, bound_project_root, bound_harness, args_json
                     FROM pending_instance_commands WHERE command_id=?1",
                    params![command_id],
                    |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, i64>(1)?,
                            row.get::<_, Option<i64>>(2)?,
                            row.get::<_, Option<i64>>(3)?,
                            row.get::<_, Option<String>>(4)?,
                            row.get::<_, Option<String>>(5)?,
                            row.get::<_, Option<String>>(6)?,
                            row.get::<_, String>(7)?,
                        ))
                    },
                )
                .optional()?;
            let Some((
                state,
                attempt_count,
                next_attempt_at_ms,
                delivery_deadline,
                scope,
                root,
                harness,
                args,
            )) = row
            else {
                return Ok(None);
            };
            if !matches!(state.as_str(), "retry_pending" | "delivered")
                || next_attempt_at_ms.is_none_or(|next| next > now_ms)
                || delivery_deadline.is_none_or(|deadline| deadline <= now_ms)
            {
                return Ok(None);
            }
            let Some(scope_key) = scope else {
                return Ok(None);
            };
            let Some(project_root) = root else {
                return Ok(None);
            };
            let Some(harness) = harness else {
                return Ok(None);
            };
            let keep = parse_keep(&args)?;
            let next_attempt = attempt_count.saturating_add(1);
            let lease_until = now_ms.saturating_add(ATTEMPT_LEASE_MS);
            let changed = conn.execute(
                "UPDATE pending_instance_commands SET state='in_flight',
                    attempt_count=?1, attempt_lease_until_ms=?2,
                    next_attempt_at_ms=?2, updated_at_ms=?3
                 WHERE command_id=?4 AND state=?5 AND attempt_count=?6
                   AND next_attempt_at_ms <= ?3 AND delivery_deadline_ms > ?3",
                params![
                    next_attempt,
                    lease_until,
                    now_ms,
                    command_id,
                    state,
                    attempt_count
                ],
            )?;
            if changed != 1 {
                return Ok(None);
            }
            Ok(Some(ClaimedCommand {
                command_id: command_id.to_string(),
                attempt_count: next_attempt,
                scope_key,
                project_root,
                harness,
                keep,
            }))
        })?;
        Ok(claimed)
    }

    pub fn finish_attempt(
        &self,
        command_id: &str,
        attempt_count: i64,
        result: AttemptResult,
        now_ms: i64,
        error: Option<&str>,
    ) -> Result<bool, StoreError> {
        let changed = self.store.with_conn_fenced(|conn| match result {
            AttemptResult::Completed | AttemptResult::NothingToCompact => conn.execute(
                "DELETE FROM pending_instance_commands
                 WHERE command_id=?1 AND state='in_flight' AND attempt_count=?2",
                params![command_id, attempt_count],
            ),
            AttemptResult::Failed => conn.execute(
                "UPDATE pending_instance_commands SET state='failed',
                    next_attempt_at_ms=NULL, attempt_lease_until_ms=NULL,
                    last_error=?1, updated_at_ms=?2
                 WHERE command_id=?3 AND state='in_flight' AND attempt_count=?4",
                params![
                    error.unwrap_or("magic-context reported failed"),
                    now_ms,
                    command_id,
                    attempt_count
                ],
            ),
            AttemptResult::AlreadyInProgress => {
                let next = now_ms.saturating_add(retry_delay_ms(attempt_count));
                conn.execute(
                    "UPDATE pending_instance_commands SET state='delivered',
                        next_attempt_at_ms=?1, attempt_lease_until_ms=NULL,
                        last_error=NULL, updated_at_ms=?2
                     WHERE command_id=?3 AND state='in_flight' AND attempt_count=?4",
                    params![next, now_ms, command_id, attempt_count],
                )
            }
            AttemptResult::Retry => {
                let next = now_ms.saturating_add(retry_delay_ms(attempt_count));
                conn.execute(
                    "UPDATE pending_instance_commands SET state='retry_pending',
                        next_attempt_at_ms=?1, attempt_lease_until_ms=NULL,
                        last_error=?2, updated_at_ms=?3
                     WHERE command_id=?4 AND state='in_flight' AND attempt_count=?5",
                    params![
                        next,
                        error.unwrap_or("delivery attempt failed"),
                        now_ms,
                        command_id,
                        attempt_count
                    ],
                )
            }
        })?;
        let applied = changed == 1;
        if applied {
            match result {
                AttemptResult::Completed | AttemptResult::NothingToCompact => {
                    self.stats.update(|snapshot| snapshot.completed += 1);
                }
                AttemptResult::AlreadyInProgress | AttemptResult::Failed | AttemptResult::Retry => {
                    self.stats.update(|snapshot| snapshot.failed_attempts += 1);
                }
            }
        }
        Ok(applied)
    }

    pub fn snapshot(&self, now_ms: i64) -> Result<CommandSnapshot, StoreError> {
        self.store.with_conn(|conn| {
            let mut statement = conn.prepare(
                "SELECT state, COUNT(*), MIN(created_at_ms)
                 FROM pending_instance_commands GROUP BY state",
            )?;
            let rows = statement
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, i64>(2)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let mut snapshot = CommandSnapshot::default();
            for (state, count, oldest_created) in rows {
                let gauge = StateGauge {
                    count: count.max(0) as u64,
                    oldest_age_ms: Some(now_ms.saturating_sub(oldest_created).max(0) as u64),
                };
                match state.as_str() {
                    "awaiting_trigger" => snapshot.awaiting_trigger = gauge,
                    "bound_waiting_current" => snapshot.bound_waiting_current = gauge,
                    "retry_pending" => snapshot.retry_pending = gauge,
                    "in_flight" => snapshot.in_flight = gauge,
                    "delivered" => snapshot.delivered = gauge,
                    "failed" => snapshot.retained_failed = gauge,
                    _ => {}
                }
            }
            Ok(snapshot)
        })
    }

    #[cfg(test)]
    fn state_and_attempt(&self, command_id: &str) -> Option<(String, i64)> {
        self.store
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT state, attempt_count FROM pending_instance_commands WHERE command_id=?1",
                    params![command_id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()
            })
            .ok()
            .flatten()
    }
}

#[derive(Debug, Deserialize, Serialize)]
struct WrapupArgs {
    keep: i64,
}

fn parse_keep(args_json: &str) -> rusqlite::Result<i64> {
    serde_json::from_str::<WrapupArgs>(args_json)
        .map(|args| args.keep)
        .map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(
                0,
                rusqlite::types::Type::Text,
                Box::new(error),
            )
        })
}

fn select_ids(conn: &Connection, sql: &str, now_ms: i64) -> rusqlite::Result<Vec<String>> {
    let mut statement = conn.prepare(sql)?;
    let rows = statement
        .query_map(params![now_ms], |row| row.get(0))?
        .collect();
    rows
}

fn select_attempts(
    conn: &Connection,
    sql: &str,
    now_ms: i64,
) -> rusqlite::Result<Vec<(String, i64)>> {
    let mut statement = conn.prepare(sql)?;
    let rows = statement
        .query_map(params![now_ms], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect();
    rows
}

fn retry_delay_ms(attempt_count: i64) -> i64 {
    let exponent = attempt_count.saturating_sub(1).clamp(0, 6) as u32;
    (1000_i64.saturating_mul(1_i64 << exponent)).min(60_000)
}

#[cfg(test)]
mod tests {

    use super::*;
    use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};
    use std::path::PathBuf;

    fn descriptor(path: &std::path::Path, label: &str) -> StorageDescriptor {
        StorageDescriptor {
            module_id: "thalamus".to_string(),
            storage_namespace: format!("commands-{label}"),
            isolation: Isolation::Module,
            backend: StorageBackend::Sqlite {
                path: path.display().to_string(),
            },
        }
    }

    fn store(label: &str) -> (PathBuf, Arc<SqliteStore>, DeferredCommandStore) {
        let path = crate::test_scratch_dir("command");
        let descriptor = descriptor(&path, label);
        let shared = Arc::new(cortexkit_store::open_sqlite(&descriptor).unwrap());
        let commands = DeferredCommandStore::from_shared(Arc::clone(&shared)).unwrap();
        (path, shared, commands)
    }

    /// The reconciler's liveness flag clears however its task ends.
    ///
    /// The flag answers "is the reconciler running", and the answer that matters is the one
    /// given after it dies unexpectedly -- a clean shutdown needs no reporting. Clearing it
    /// on the way out of the loop covers only the second case, since a panic unwinds past
    /// that line and leaves the flag reading as running.
    ///
    /// The first two assertions are the known-positive: without them, a flag that was never
    /// set would satisfy the rest.
    #[test]
    fn the_reconciler_flag_clears_however_its_task_ends() {
        let (_p, _shared, commands) = store("liveness");
        let stats = commands.stats();

        {
            let _running = stats.reconciler_running();
            assert!(
                stats.snapshot().reconciler_alive,
                "the flag was not raised, so its clearing proves nothing"
            );
        }
        assert!(
            !stats.snapshot().reconciler_alive,
            "the flag survived an ordinary return"
        );

        let held = Arc::clone(&stats);
        let panicked = std::thread::spawn(move || {
            let _running = held.reconciler_running();
            assert!(held.snapshot().reconciler_alive, "the flag was not raised");
            panic!("the reconciler task panicked");
        })
        .join();
        assert!(panicked.is_err(), "the thread did not panic");
        assert!(
            !stats.snapshot().reconciler_alive,
            "the flag reports a running reconciler whose task is gone, which is the one \
             case it exists to report"
        );
    }

    /// A panic elsewhere does not erase the recorded run state.
    ///
    /// Substituting a default here would not read as unavailable: every counter would read
    /// zero, the last error would read as no error, and the last scan as never scanned --
    /// a plausible record of a store nothing has happened to yet. The discarded error is
    /// also likelier than usual to matter, since whatever poisoned the lock is the kind of
    /// event the record exists to describe.
    #[test]
    fn a_panic_elsewhere_does_not_erase_the_recorded_run_state() {
        let (_p, _shared, commands) = store("stats-poison");
        let stats = commands.stats();
        stats.record_scan(5_000);
        stats.record_error("the reason the reconciler stopped", 6_000);
        assert_eq!(
            stats.snapshot().last_error.as_deref(),
            Some("the reason the reconciler stopped"),
            "nothing was recorded, so nothing can be survived"
        );

        let held = Arc::clone(&stats);
        let panicked = std::thread::spawn(move || {
            let _guard = held.record();
            panic!("a task panicked while holding the record");
        })
        .join();
        assert!(panicked.is_err(), "the thread did not panic");

        let after = stats.snapshot();
        assert_eq!(
            after.last_error.as_deref(),
            Some("the reason the reconciler stopped"),
            "the recorded error was replaced by a record of nothing having happened"
        );
        assert_eq!(after.last_successful_scan_at_ms, Some(5_000));

        stats.record_scan(9_000);
        assert_eq!(
            stats.snapshot().last_successful_scan_at_ms,
            Some(9_000),
            "later updates were silently dropped"
        );
    }

    fn enqueue(commands: &DeferredCommandStore, token: &str, id: &str, now: i64) -> EnqueueResult {
        commands
            .enqueue(EnqueueCommand {
                instance_token: token.into(),
                command_id: id.into(),
                keep: 20,
                clamped: false,
                created_at_ms: now,
                enqueue_boot_id: "boot-a".into(),
                min_request_sequence: 2,
            })
            .unwrap()
    }

    fn bind(commands: &DeferredCommandStore, token: &str, id: &str, now: i64) {
        let outcome = commands
            .store
            .with_conn_fenced(|conn| {
                commands.bind_in_conn(
                    conn,
                    &CommandBindRequest {
                        instance_token: token,
                        request_boot_id: "boot-a",
                        request_sequence: 2,
                        scope_key: "session-key",
                        project_root: "/tmp",
                        harness: "claude-code",
                        now_ms: now,
                    },
                )
            })
            .unwrap();
        assert_eq!(outcome.bound.unwrap().command_id, id);
    }

    #[test]
    fn migration_reopens_and_duplicate_keeps_first_args() {
        let (path, shared, commands) = store("reopen");
        assert!(enqueue(&commands, "token", "cmd-1", 10).queued);
        let duplicate = commands
            .enqueue(EnqueueCommand {
                instance_token: "token".into(),
                command_id: "cmd-2".into(),
                keep: 99,
                clamped: true,
                created_at_ms: 11,
                enqueue_boot_id: "boot-a".into(),
                min_request_sequence: 3,
            })
            .unwrap();
        assert!(!duplicate.queued);
        assert_eq!(duplicate.command_id, "cmd-1");
        assert_eq!(duplicate.keep, 20);
        drop(commands);
        let reopened = DeferredCommandStore::from_shared(shared).unwrap();
        assert_eq!(reopened.snapshot(12).unwrap().awaiting_trigger.count, 1);
        let expiry_index_count: i64 = reopened
            .store
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT COUNT(*) FROM sqlite_master
                     WHERE type='index' AND name='pending_instance_commands_expiry'",
                    [],
                    |row| row.get(0),
                )
            })
            .unwrap();
        assert_eq!(expiry_index_count, 1);
        drop(reopened);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn fresh_store_reopen_preserves_bound_state_for_boot_promotion() {
        let label = "fresh-bound-reopen";
        let (path, shared, commands) = store(label);
        let mids = crate::MidStore::from_shared(Arc::clone(&shared)).unwrap();
        enqueue(&commands, "token", "cmd", 10);
        let fps = [crate::MessageFps {
            content_fp: "content".into(),
            identity_fp: Some("identity".into()),
        }];
        let (_, bound) = mids
            .resolve_and_assign_fps_with_command(
                "session",
                None,
                &fps,
                11,
                Some((
                    &commands,
                    crate::AtomicCommandBind {
                        instance_token: "token",
                        request_boot_id: "boot-a",
                        request_sequence: 2,
                        project_root: "/tmp",
                        harness: "claude-code",
                        now_ms: 11,
                    },
                )),
                None,
            )
            .unwrap();
        assert_eq!(bound.unwrap().command_id, "cmd");
        drop(commands);
        drop(mids);
        drop(shared);

        let reopened_store =
            Arc::new(cortexkit_store::open_sqlite(&descriptor(&path, label)).unwrap());
        let reopened_mids = crate::MidStore::from_shared(Arc::clone(&reopened_store)).unwrap();
        let reopened_commands =
            DeferredCommandStore::from_shared(Arc::clone(&reopened_store)).unwrap();
        assert_eq!(
            reopened_commands
                .snapshot(12)
                .unwrap()
                .bound_waiting_current
                .count,
            1
        );
        assert_eq!(reopened_commands.promote_waiting_on_boot(13).unwrap(), 1);
        assert_eq!(
            reopened_commands.snapshot(13).unwrap().retry_pending.count,
            1
        );
        drop(reopened_commands);
        drop(reopened_mids);
        drop(reopened_store);
        let _ = std::fs::remove_file(path);
    }

    /// A refused enqueue is visible, rather than looking like an idle boot.
    ///
    /// `queued` and `duplicate` between them cover only the enqueues that REACHED the
    /// queue. A full queue increments neither, so a boot dropping every command it was
    /// asked to deliver publishes the same two zeros as a boot nothing was asked of --
    /// and the first is the failure this queue exists to make impossible. The attempt
    /// count is what separates them, and the refusals are recoverable from it by
    /// subtraction.
    #[test]
    fn enqueues_the_queue_turned_away_are_still_counted() {
        let (_path, _shared, commands) = store("attempts");

        assert_eq!(
            commands.stats().snapshot().enqueue_attempts,
            0,
            "a boot that has been asked for nothing must say so"
        );

        assert!(enqueue(&commands, "token-a", "cmd-a", 10).queued);
        assert!(!enqueue(&commands, "token-a", "cmd-a-again", 10).queued);

        // Fill to capacity so the next enqueue is refused outright.
        commands
            .store
            .with_conn_fenced(|conn| {
                for index in 0..COMMAND_QUEUE_CAPACITY {
                    conn.execute(
                        "INSERT INTO pending_instance_commands (
                            instance_token, command_kind, command_id, args_json, clamped,
                            state, created_at_ms, bind_deadline_ms, enqueue_boot_id,
                            min_request_sequence, updated_at_ms
                         ) VALUES (?1, 'wrapup', ?2, '{\"keep\":20}', 0,
                            'awaiting_trigger', 1, 1000, 'boot-a', 1, 1)",
                        params![format!("fill-{index}"), format!("fill-cmd-{index}")],
                    )?;
                }
                Ok(())
            })
            .unwrap();

        let refused = commands.enqueue(EnqueueCommand {
            instance_token: "overflow".into(),
            command_id: "overflow-command".into(),
            keep: 20,
            clamped: false,
            created_at_ms: 3,
            enqueue_boot_id: "boot-a".into(),
            min_request_sequence: 1,
        });
        assert!(matches!(refused, Err(CommandStoreError::QueueFull)));

        let stats = commands.stats().snapshot();
        assert_eq!(
            stats.enqueue_attempts, 3,
            "every attempt counts, including the one the queue refused"
        );
        assert_eq!(stats.queued, 1);
        assert_eq!(stats.duplicate, 1);
        assert_eq!(
            stats.enqueue_attempts - stats.queued - stats.duplicate,
            1,
            "the refused enqueue must be recoverable by subtraction"
        );
    }

    #[test]
    fn duplicate_at_capacity_is_admitted_but_newest_is_rejected() {
        let (_path, _shared, commands) = store("capacity");
        commands
            .store
            .with_conn_fenced(|conn| {
                for index in 0..COMMAND_QUEUE_CAPACITY {
                    conn.execute(
                        "INSERT INTO pending_instance_commands (
                            instance_token, command_kind, command_id, args_json, clamped,
                            state, created_at_ms, bind_deadline_ms, enqueue_boot_id,
                            min_request_sequence, updated_at_ms
                         ) VALUES (?1, 'wrapup', ?2, '{\"keep\":20}', 0,
                            'awaiting_trigger', 1, 1000, 'boot-a', 1, 1)",
                        params![format!("token-{index}"), format!("cmd-{index}")],
                    )?;
                }
                Ok(())
            })
            .unwrap();
        let duplicate = enqueue(&commands, "token-0", "different", 2);
        assert!(!duplicate.queued);
        assert_eq!(duplicate.command_id, "cmd-0");
        let full = commands.enqueue(EnqueueCommand {
            instance_token: "new-token".into(),
            command_id: "new-command".into(),
            keep: 20,
            clamped: false,
            created_at_ms: 2,
            enqueue_boot_id: "boot-a".into(),
            min_request_sequence: 1,
        });
        assert!(matches!(full, Err(CommandStoreError::QueueFull)));
        assert_eq!(commands.snapshot(2).unwrap().awaiting_trigger.count, 1024);
    }

    #[test]
    fn pre_enqueue_stamp_cannot_bind_but_next_stamp_can() {
        let (_path, _shared, commands) = store("causal");
        let allocator = crate::IngressAllocator::with_boot_id("boot-a");
        let paused_before_enqueue = allocator.allocate().unwrap();
        assert_eq!(allocator.next_sequence(), Some(2));
        enqueue(&commands, "token", "cmd", 10);
        let before = commands
            .store
            .with_conn_fenced(|conn| {
                commands.bind_in_conn(
                    conn,
                    &CommandBindRequest {
                        instance_token: "token",
                        request_boot_id: "boot-a",
                        request_sequence: paused_before_enqueue.request_sequence,
                        scope_key: "old",
                        project_root: "/tmp",
                        harness: "claude-code",
                        now_ms: 11,
                    },
                )
            })
            .unwrap();
        assert!(before.bound.is_none());
        assert_eq!(allocator.allocate().unwrap().request_sequence, 2);
        bind(&commands, "token", "cmd", 12);
        assert_eq!(
            commands.state_and_attempt("cmd").unwrap().0,
            "bound_waiting_current"
        );
    }

    #[test]
    fn enqueue_replaces_only_an_expired_unbound_command() {
        let (_path, _shared, commands) = store("enqueue-expiry");
        enqueue(&commands, "token", "old", 0);
        let replacement = enqueue(&commands, "token", "new", BIND_WINDOW_MS + 1);
        assert!(replacement.queued);
        assert_eq!(replacement.command_id, "new");
        assert_eq!(commands.stats().snapshot().unbound_expired, 1);
    }

    #[test]
    fn different_boot_binds_regardless_of_old_sequence() {
        let (_path, _shared, commands) = store("new-boot");
        enqueue(&commands, "token", "cmd", 10);
        let outcome = commands
            .store
            .with_conn_fenced(|conn| {
                commands.bind_in_conn(
                    conn,
                    &CommandBindRequest {
                        instance_token: "token",
                        request_boot_id: "boot-b",
                        request_sequence: 1,
                        scope_key: "new",
                        project_root: "/tmp",
                        harness: "claude-code",
                        now_ms: 11,
                    },
                )
            })
            .unwrap();
        assert!(outcome.bound.is_some());
    }

    #[test]
    fn purge_deletes_only_expired_awaiting_rows_and_reports_count() {
        let (_path, _shared, commands) = store("expiry");
        enqueue(&commands, "expired", "cmd-expired", 0);
        enqueue(&commands, "live", "cmd-live", 1);
        enqueue(&commands, "bound", "cmd-bound", 1);
        bind(&commands, "bound", "cmd-bound", 2);
        let outcome = commands
            .store
            .with_conn_fenced(|conn| {
                commands.bind_in_conn(
                    conn,
                    &CommandBindRequest {
                        instance_token: "none",
                        request_boot_id: "boot-a",
                        request_sequence: 3,
                        scope_key: "none",
                        project_root: "/tmp",
                        harness: "claude-code",
                        now_ms: BIND_WINDOW_MS + 1,
                    },
                )
            })
            .unwrap();
        assert_eq!(outcome.expired_unbound, 1);
        assert_eq!(commands.state_and_attempt("cmd-expired"), None);
        assert_eq!(
            commands.state_and_attempt("cmd-live").unwrap().0,
            "awaiting_trigger"
        );
        assert_eq!(
            commands.state_and_attempt("cmd-bound").unwrap().0,
            "bound_waiting_current"
        );
    }

    #[test]
    fn crash_after_bind_boot_promotion_sets_delivery_deadline_once() {
        let (_path, _shared, commands) = store("boot-promotion");
        enqueue(&commands, "token", "cmd", 10);
        bind(&commands, "token", "cmd", 11);
        assert_eq!(commands.promote_waiting_on_boot(20).unwrap(), 1);
        assert_eq!(commands.promote_waiting_on_boot(30).unwrap(), 0);
        assert_eq!(commands.reconcile_due(20, 10).unwrap(), vec!["cmd"]);
    }

    #[test]
    fn backstop_promotes_cancelled_transform() {
        let (_path, _shared, commands) = store("backstop");
        enqueue(&commands, "token", "cmd", 10);
        bind(&commands, "token", "cmd", 11);
        assert!(commands
            .reconcile_due(11 + PLAN_BACKSTOP_MS - 1, 10)
            .unwrap()
            .is_empty());
        assert_eq!(
            commands.reconcile_due(11 + PLAN_BACKSTOP_MS, 10).unwrap(),
            vec!["cmd"]
        );
    }

    /// A command already in flight is not handed to a second worker.
    ///
    /// Delivery is at-most-once per attempt, and the attempt number is what every later
    /// decision is keyed on: a result carrying a stale attempt is ignored, and a lease is
    /// recovered by number. Two live attempts break that accounting -- whichever reports
    /// first retires the row, and the other's result then applies to a command that has
    /// already been settled.
    ///
    /// Three separate conditions refuse it: the state check, the ready-time check, and the
    /// claiming update's own ready-time clause. Any one suffices, so this asserts the
    /// PROPERTY rather than any of them -- removing one changes nothing observable, and
    /// removing all three hands the same command out twice.
    ///
    /// The first two assertions are the known-positive: without a claim that succeeds, a
    /// refused second claim would prove nothing.
    #[test]
    fn a_command_in_flight_is_not_handed_to_a_second_worker() {
        let (_path, _shared, commands) = store("no-double-claim");
        enqueue(&commands, "token", "cmd", 10);
        bind(&commands, "token", "cmd", 11);
        commands.publish_ready("cmd", 12).unwrap();

        let first = commands.claim("cmd", 12).unwrap();
        assert!(
            first.is_some(),
            "no attempt was claimed, so a refused second claim proves nothing"
        );
        assert_eq!(
            commands.state_and_attempt("cmd"),
            Some(("in_flight".into(), 1))
        );

        assert!(
            commands.claim("cmd", 13).unwrap().is_none(),
            "the same command was handed to a second worker while the first attempt was \
             still in flight"
        );
        assert_eq!(
            commands.state_and_attempt("cmd"),
            Some(("in_flight".into(), 1)),
            "the refused claim still advanced the attempt, so the first worker's result \
             will be discarded as stale"
        );
    }

    #[test]
    fn late_attempt_results_cannot_mutate_the_next_generation() {
        for result in [
            AttemptResult::Completed,
            AttemptResult::NothingToCompact,
            AttemptResult::AlreadyInProgress,
            AttemptResult::Failed,
            AttemptResult::Retry,
        ] {
            let (_path, _shared, commands) = store(&format!("aba-{result:?}"));
            enqueue(&commands, "token", "cmd", 10);
            bind(&commands, "token", "cmd", 11);
            commands.publish_ready("cmd", 12).unwrap();
            let first = commands.claim("cmd", 12).unwrap().unwrap();
            commands.reconcile_due(12 + ATTEMPT_LEASE_MS, 10).unwrap();
            let second = commands
                .claim("cmd", 12 + ATTEMPT_LEASE_MS)
                .unwrap()
                .unwrap();
            assert_eq!(first.attempt_count, 1);
            assert_eq!(second.attempt_count, 2);
            assert!(!commands
                .finish_attempt("cmd", first.attempt_count, result, 20, Some("late"))
                .unwrap());
            assert_eq!(
                commands.state_and_attempt("cmd"),
                Some(("in_flight".into(), 2))
            );
        }
    }

    #[test]
    fn reconciler_due_query_is_bounded() {
        let (_path, _shared, commands) = store("bounded-due");
        for index in 0..3 {
            let token = format!("token-{index}");
            let command_id = format!("cmd-{index}");
            enqueue(&commands, &token, &command_id, 10);
            bind(&commands, &token, &command_id, 11);
            commands.publish_ready(&command_id, 12).unwrap();
        }
        let due = commands.reconcile_due(12, 2).unwrap();
        assert_eq!(due.len(), 2);
    }

    #[test]
    fn bind_lookup_uses_the_primary_key_index() {
        let (_path, _shared, commands) = store("bind-index");
        let detail = commands
            .store
            .with_conn(|conn| {
                let mut statement = conn.prepare(
                    "EXPLAIN QUERY PLAN SELECT command_id FROM pending_instance_commands
                     WHERE instance_token=?1 AND command_kind='wrapup' AND state='awaiting_trigger'",
                )?;
                let details = statement
                    .query_map(params!["token"], |row| row.get::<_, String>(3))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(details.join(" "))
            })
            .unwrap();
        assert!(
            detail.contains("USING INDEX sqlite_autoindex_pending_instance_commands_")
                && detail.contains("instance_token=? AND command_kind=?"),
            "bind query must use the composite primary-key index: {detail}"
        );
    }

    #[test]
    fn expiry_purge_uses_state_deadline_index() {
        let (_path, _shared, commands) = store("expiry-index");
        let detail = commands
            .store
            .with_conn(|conn| {
                let mut statement = conn.prepare(
                    "EXPLAIN QUERY PLAN DELETE FROM pending_instance_commands
                     WHERE state='awaiting_trigger' AND bind_deadline_ms < ?1",
                )?;
                let details = statement
                    .query_map(params![0], |row| row.get::<_, String>(3))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(details.join(" "))
            })
            .unwrap();
        assert!(
            detail.contains("USING INDEX pending_instance_commands_expiry")
                && detail.contains("state=? AND bind_deadline_ms<?"),
            "expiry purge must use the state/deadline index: {detail}"
        );
    }

    #[test]
    fn retryable_outcome_survives_store_reopen() {
        let (_path, shared, commands) = store("retry-reopen");
        enqueue(&commands, "token", "cmd", 10);
        bind(&commands, "token", "cmd", 11);
        commands.publish_ready("cmd", 12).unwrap();
        let claimed = commands.claim("cmd", 12).unwrap().unwrap();
        assert!(commands
            .finish_attempt(
                "cmd",
                claimed.attempt_count,
                AttemptResult::Retry,
                13,
                Some("outcome unknown"),
            )
            .unwrap());
        drop(commands);
        let reopened = DeferredCommandStore::from_shared(shared).unwrap();
        assert!(reopened.reconcile_due(1012, 1).unwrap().is_empty());
        assert_eq!(reopened.reconcile_due(1013, 1).unwrap(), vec!["cmd"]);
    }

    #[test]
    fn explicit_failed_command_is_replaced_by_a_fresh_bindable_command() {
        let (_path, _shared, commands) = store("replace-explicit-failed");
        enqueue(&commands, "token", "old", 10);
        bind(&commands, "token", "old", 11);
        commands.publish_ready("old", 12).unwrap();
        let claimed = commands.claim("old", 12).unwrap().unwrap();
        assert!(commands
            .finish_attempt(
                "old",
                claimed.attempt_count,
                AttemptResult::Failed,
                13,
                Some("terminal failure"),
            )
            .unwrap());
        assert_eq!(commands.snapshot(14).unwrap().retained_failed.count, 1);

        let replacement = enqueue(&commands, "token", "new", 14);
        assert!(replacement.queued);
        assert_eq!(replacement.command_id, "new");
        assert_eq!(replacement.expires_at_ms, 14 + BIND_WINDOW_MS);
        assert_eq!(commands.stats().snapshot().queued, 2);
        assert_eq!(commands.state_and_attempt("old"), None);
        assert_eq!(
            commands.state_and_attempt("new"),
            Some(("awaiting_trigger".into(), 0))
        );
        assert_eq!(commands.snapshot(14).unwrap().retained_failed.count, 0);

        bind(&commands, "token", "new", 15);
        assert!(!commands
            .finish_attempt(
                "old",
                claimed.attempt_count,
                AttemptResult::Completed,
                16,
                None,
            )
            .unwrap());
        assert_eq!(
            commands.state_and_attempt("new"),
            Some(("bound_waiting_current".into(), 0))
        );
    }

    #[test]
    fn active_commands_remain_deduplicated() {
        let (_path, _shared, commands) = store("active-dedup");
        enqueue(&commands, "token", "active", 10);

        let awaiting_duplicate = enqueue(&commands, "token", "awaiting-duplicate", 11);
        assert!(!awaiting_duplicate.queued);
        assert_eq!(awaiting_duplicate.command_id, "active");
        assert_eq!(
            commands.state_and_attempt("active"),
            Some(("awaiting_trigger".into(), 0))
        );

        bind(&commands, "token", "active", 12);
        commands.publish_ready("active", 13).unwrap();
        commands.claim("active", 13).unwrap().unwrap();
        let in_flight_duplicate = enqueue(&commands, "token", "in-flight-duplicate", 14);
        assert!(!in_flight_duplicate.queued);
        assert_eq!(in_flight_duplicate.command_id, "active");
        assert_eq!(
            commands.state_and_attempt("active"),
            Some(("in_flight".into(), 1))
        );
        assert_eq!(commands.stats().snapshot().duplicate, 2);
    }

    #[test]
    fn deadline_failed_command_is_replaced_by_a_fresh_bindable_command() {
        let (_path, _shared, commands) = store("deadline");
        enqueue(&commands, "token", "old", 10);
        bind(&commands, "token", "old", 11);
        commands.publish_ready("old", 12).unwrap();
        let after_deadline = 12 + AUTO_DELIVERY_WINDOW_MS;
        let claim_at = after_deadline - 1;
        let claimed = commands.claim("old", claim_at).unwrap().unwrap();
        assert!(commands
            .reconcile_due(after_deadline, 10)
            .unwrap()
            .is_empty());
        assert_eq!(commands.state_and_attempt("old").unwrap().0, "in_flight");
        let failed_at = claim_at + ATTEMPT_LEASE_MS;
        commands.reconcile_due(failed_at, 10).unwrap();
        assert_eq!(claimed.attempt_count, 1);
        assert_eq!(commands.state_and_attempt("old").unwrap().0, "failed");

        let replacement = enqueue(&commands, "token", "new", failed_at + 1);
        assert!(replacement.queued);
        assert_eq!(replacement.command_id, "new");
        assert_eq!(commands.state_and_attempt("old"), None);
        assert_eq!(
            commands.state_and_attempt("new"),
            Some(("awaiting_trigger".into(), 0))
        );
        bind(&commands, "token", "new", failed_at + 2);
    }

    /// Why the gateway's store keeps no removals journal. A completed wrap-up deletes
    /// its row, so a copy of the store taken while the command was in flight brings it
    /// back, and the copy's next start delivers it again. That is harmless only because
    /// it goes out under the same `command_id`: Magic Context records each terminal
    /// `session.wrapup` result by session and command id and answers a repeat with the
    /// recorded result, without compacting again. If a restored command were ever
    /// delivered under a new id, it would run a second time, and the deleted row would
    /// then need the removals journal.
    #[test]
    fn a_completed_command_restored_from_an_older_copy_is_resent_under_its_original_id() {
        let (path, shared, commands) = store("restored-command");
        enqueue(&commands, "token", "cmd-1", 1_000);
        bind(&commands, "token", "cmd-1", 2_000);
        assert!(commands.publish_ready("cmd-1", 3_000).unwrap());
        let first = commands.claim("cmd-1", 3_000).unwrap().unwrap();

        // A consistent copy taken while the attempt is in flight, standing in for an
        // Engram backup of the store.
        let copy = path.with_extension("restored");
        shared
            .with_conn(|conn| {
                conn.execute("VACUUM INTO ?1", [copy.to_string_lossy().as_ref()])
                    .map(|_| ())
            })
            .unwrap();
        assert!(commands
            .finish_attempt(
                "cmd-1",
                first.attempt_count,
                AttemptResult::Completed,
                4_000,
                None
            )
            .unwrap());
        assert_eq!(
            commands.state_and_attempt("cmd-1"),
            None,
            "completion deletes the row"
        );
        drop(commands);
        drop(shared);

        let restored =
            Arc::new(cortexkit_store::open_sqlite(&descriptor(&copy, "restored-command")).unwrap());
        let commands = DeferredCommandStore::from_shared(restored).unwrap();
        let after_lease = 3_000 + ATTEMPT_LEASE_MS;
        assert_eq!(
            commands.reconcile_due(after_lease, 10).unwrap(),
            ["cmd-1"],
            "the restored in-flight attempt is due again once its lease runs out"
        );
        let again = commands.claim("cmd-1", after_lease).unwrap().unwrap();
        assert_eq!(
            again.command_id, first.command_id,
            "a resent wrap-up must carry the id Magic Context deduplicates on"
        );
    }
}
