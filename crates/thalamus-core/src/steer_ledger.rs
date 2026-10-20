//! The durable ledger of messages sent into a running Claude Code conversation.
//!
//! Prefrontal can send a message to a Claude Code agent while it works: a `steer`, which
//! should reach the model inside the turn that is running, or a `queue`, which should
//! start the next turn. Claude Code has no door for that on the wire, so the gateway
//! keeps each accepted send here and the Thalamus Claude Code plugin collects it through
//! the loopback steer endpoints (see [`crate::proxy`]) and writes it into Claude Code's
//! own history: appended beside a tool result for a steer inside a turn, or submitted as
//! a new turn otherwise. Writing it into Claude Code's own history is what makes it
//! persist, survive a resume, and read like any other row to Magic Context.
//!
//! A send moves through four states:
//!
//! - `accepted`: durable here, not yet handed to the plugin;
//! - `taken`: handed to the plugin, which is writing it into the conversation;
//! - `delivered`: the plugin reported where it went (`as` a step or a turn, with the
//!   stored row's id when it has one);
//! - `unknown`: the plugin cannot tell whether it went in, for instance after a crash
//!   between taking it and reporting.
//!
//! A `taken` send whose write Claude Code refused before storing anything can be
//! released back to `accepted`. No other state goes backwards, and a send is handed to
//! the plugin by exactly one take, which is what keeps delivery at most once.
//!
//! The ledger lives in the module's shared store under its own migration namespace, like
//! the cut records in [`crate::hook_cut`]: an older binary ignores a namespace it does
//! not know instead of refusing the whole store.

use std::fmt;
use std::sync::Arc;

use cortexkit_store::{Migration, SqliteStore, StoreError};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// The migration namespace for the steer ledger.
///
/// A namespace of its own so that rolling back to a binary that predates steering still
/// opens the store: unknown namespaces are ignored, while a raised version of a chain
/// the older binary knows would make it refuse the store.
pub const STEER_NAMESPACE: &str = "steer_ledger";

pub(crate) const MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: "
        CREATE TABLE steer_send (
            session_id       TEXT NOT NULL,
            agent_id         TEXT NOT NULL,
            send_id          TEXT NOT NULL,
            delivery         TEXT NOT NULL,
            text             TEXT NOT NULL,
            identity_digest  TEXT NOT NULL,
            state            TEXT NOT NULL,
            accept_seq       INTEGER NOT NULL,
            delivered_as     TEXT,
            row_ref          TEXT,
            accepted_at_ms   INTEGER NOT NULL,
            updated_at_ms    INTEGER NOT NULL,
            PRIMARY KEY (session_id, agent_id, send_id)
        );
        CREATE UNIQUE INDEX steer_send_accept_order ON steer_send(accept_seq);
        CREATE INDEX steer_send_by_state ON steer_send(session_id, agent_id, state, accept_seq);
    ",
}];

/// The highest `steer_ledger` migration version this build applies.
pub fn highest_migration_version() -> u32 {
    MIGRATIONS.iter().map(|m| m.version).max().unwrap_or(0)
}

/// How a send should reach the conversation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SendDelivery {
    /// Into the running turn at its next step boundary; as a new turn when none runs.
    Steer,
    /// As the next turn, after the running one ends.
    Queue,
}

impl SendDelivery {
    pub fn as_str(self) -> &'static str {
        match self {
            SendDelivery::Steer => "steer",
            SendDelivery::Queue => "queue",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "steer" => Some(SendDelivery::Steer),
            "queue" => Some(SendDelivery::Queue),
            _ => None,
        }
    }
}

/// Where a delivered send went.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveredAs {
    /// Appended inside a running turn, read by the model at that turn's next request.
    Step,
    /// Submitted as the words of a new turn.
    Turn,
}

impl DeliveredAs {
    pub fn as_str(self) -> &'static str {
        match self {
            DeliveredAs::Step => "step",
            DeliveredAs::Turn => "turn",
        }
    }

    fn parse(value: &str) -> Option<Self> {
        match value {
            "step" => Some(DeliveredAs::Step),
            "turn" => Some(DeliveredAs::Turn),
            _ => None,
        }
    }
}

/// Where a send is in its life. See the module documentation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SteerState {
    Accepted,
    Taken,
    Delivered,
    Unknown,
}

impl SteerState {
    pub fn as_str(self) -> &'static str {
        match self {
            SteerState::Accepted => "accepted",
            SteerState::Taken => "taken",
            SteerState::Delivered => "delivered",
            SteerState::Unknown => "unknown",
        }
    }

    fn parse(value: &str) -> Option<Self> {
        match value {
            "accepted" => Some(SteerState::Accepted),
            "taken" => Some(SteerState::Taken),
            "delivered" => Some(SteerState::Delivered),
            "unknown" => Some(SteerState::Unknown),
            _ => None,
        }
    }
}

/// One send as the ledger holds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SteerRecord {
    pub send_id: String,
    pub delivery: SendDelivery,
    /// The exact text to write into the conversation.
    pub text: String,
    pub state: SteerState,
    /// Increases with every accepted send; the order sends are handed out in.
    pub accept_seq: u64,
    /// Set once delivered.
    pub delivered_as: Option<DeliveredAs>,
    /// The id of the stored row the send became, when the plugin had one to report.
    pub row_ref: Option<String>,
}

/// What the plugin is handed: everything it needs to write the send, nothing more.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingSend {
    pub send_id: String,
    pub delivery: SendDelivery,
    pub text: String,
}

/// The answer to an accepted send.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AcceptedSend {
    /// The send as recorded now: a retry gets the existing row, in whatever state it is.
    pub record: SteerRecord,
    /// False when this call found the send already recorded.
    pub created: bool,
}

/// What the owner of a send is told about it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SendStatus {
    /// Not delivered yet. Includes a send the plugin took but never reported: until a
    /// report arrives nothing says it reached the conversation.
    Pending,
    Delivered {
        delivered_as: DeliveredAs,
        row_ref: Option<String>,
    },
    /// The plugin could not tell whether it reached the conversation.
    Unknown,
}

/// The request field a reused `send_id` differs in, named as `session.send` names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReuseField {
    /// The text (`prompt` on the `session.send` wire).
    Prompt,
    Delivery,
}

impl ReuseField {
    pub fn as_str(self) -> &'static str {
        match self {
            ReuseField::Prompt => "prompt",
            ReuseField::Delivery => "delivery",
        }
    }
}

/// Why the ledger refused an operation. Nothing was written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SteerRefusal {
    /// The `send_id` is already recorded for this conversation with a different text or
    /// delivery mode. One `send_id` names one send; the delivery mode is part of it.
    SendIdReuse { field: ReuseField },
    /// No send with this id is recorded for this conversation.
    NotFound,
    /// The send is not in a state this report can come from: a report or release only
    /// follows a take.
    NotTaken { state: SteerState },
    /// The send already has an outcome recorded, and this report says something else.
    ConflictingReport { recorded: String },
}

impl fmt::Display for SteerRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SteerRefusal::SendIdReuse { field } => write!(
                f,
                "send_id_reuse: the send_id is recorded with a different {}",
                field.as_str()
            ),
            SteerRefusal::NotFound => write!(f, "no send with this send_id is recorded"),
            SteerRefusal::NotTaken { state } => write!(
                f,
                "the send is {}, and only a taken send can be reported or released",
                state.as_str()
            ),
            SteerRefusal::ConflictingReport { recorded } => {
                write!(f, "the send is already recorded as {recorded}")
            }
        }
    }
}

#[derive(Debug)]
pub enum SteerLedgerError {
    Store(StoreError),
    Refused(SteerRefusal),
}

impl fmt::Display for SteerLedgerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SteerLedgerError::Store(error) => write!(f, "steer ledger store: {error:?}"),
            SteerLedgerError::Refused(refusal) => refusal.fmt(f),
        }
    }
}

impl std::error::Error for SteerLedgerError {}

impl From<StoreError> for SteerLedgerError {
    fn from(error: StoreError) -> Self {
        SteerLedgerError::Store(error)
    }
}

/// The key a conversation is filed under: the main conversation's agent is empty.
fn agent_key(agent_id: Option<&str>) -> &str {
    agent_id.unwrap_or("")
}

/// A digest of what makes two sends with one `send_id` the same send: the delivery mode
/// and the exact text. Each part is length-prefixed so no two different pairs can join
/// into the same bytes.
fn identity_digest(delivery: SendDelivery, text: &str) -> String {
    let mut hasher = Sha256::new();
    let mode = delivery.as_str();
    hasher.update((mode.len() as u64).to_be_bytes());
    hasher.update(mode.as_bytes());
    hasher.update((text.len() as u64).to_be_bytes());
    hasher.update(text.as_bytes());
    hasher
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or_default()
}

fn corrupt(column: usize, what: &str, value: &str) -> rusqlite::Error {
    rusqlite::Error::FromSqlConversionFailure(
        column,
        rusqlite::types::Type::Text,
        Box::new(std::io::Error::other(format!("unknown {what} {value:?}"))),
    )
}

const RECORD_COLUMNS: &str = "send_id, delivery, text, state, accept_seq, delivered_as, row_ref";

fn read_record(row: &rusqlite::Row<'_>) -> rusqlite::Result<SteerRecord> {
    let delivery: String = row.get(1)?;
    let state: String = row.get(3)?;
    let delivered_as: Option<String> = row.get(5)?;
    Ok(SteerRecord {
        send_id: row.get(0)?,
        delivery: SendDelivery::parse(&delivery)
            .ok_or_else(|| corrupt(1, "delivery", &delivery))?,
        text: row.get(2)?,
        state: SteerState::parse(&state).ok_or_else(|| corrupt(3, "state", &state))?,
        accept_seq: row.get::<_, i64>(4)? as u64,
        delivered_as: match delivered_as {
            Some(value) => {
                Some(DeliveredAs::parse(&value).ok_or_else(|| corrupt(5, "delivered_as", &value))?)
            }
            None => None,
        },
        row_ref: row.get(6)?,
    })
}

fn load_record(
    conn: &Connection,
    session_id: &str,
    agent: &str,
    send_id: &str,
) -> rusqlite::Result<Option<SteerRecord>> {
    conn.query_row(
        &format!(
            "SELECT {RECORD_COLUMNS} FROM steer_send \
             WHERE session_id = ?1 AND agent_id = ?2 AND send_id = ?3"
        ),
        params![session_id, agent, send_id],
        read_record,
    )
    .optional()
}

fn load_in_state(
    conn: &Connection,
    session_id: &str,
    agent: &str,
    state: SteerState,
    only: Option<SendDelivery>,
) -> rusqlite::Result<Vec<SteerRecord>> {
    let mut statement = conn.prepare(&format!(
        "SELECT {RECORD_COLUMNS} FROM steer_send \
         WHERE session_id = ?1 AND agent_id = ?2 AND state = ?3 \
           AND (?4 IS NULL OR delivery = ?4) \
         ORDER BY accept_seq ASC"
    ))?;
    let rows = statement.query_map(
        params![
            session_id,
            agent,
            state.as_str(),
            only.map(SendDelivery::as_str)
        ],
        read_record,
    )?;
    rows.collect()
}

fn describe_outcome(record: &SteerRecord) -> String {
    match (record.state, record.delivered_as) {
        (SteerState::Delivered, Some(delivered_as)) => match &record.row_ref {
            Some(row_ref) => format!("delivered as {} (row {row_ref})", delivered_as.as_str()),
            None => format!("delivered as {}", delivered_as.as_str()),
        },
        (state, _) => state.as_str().to_string(),
    }
}

fn pending(record: SteerRecord) -> PendingSend {
    PendingSend {
        send_id: record.send_id,
        delivery: record.delivery,
        text: record.text,
    }
}

/// The steer ledger over the module's shared store.
#[derive(Clone)]
pub struct SteerLedger {
    store: Arc<SqliteStore>,
    take_policy: Option<Arc<dyn SteerTakePolicy>>,
}

/// Optional delivery restrictions evaluated inside the transaction that takes a send.
/// The caller must not re-enter the store while holding this transaction.
pub trait SteerTakePolicy: Send + Sync {
    fn allows(
        &self,
        conn: &Connection,
        record: &SteerRecord,
        only: Option<SendDelivery>,
        now_ms: i64,
    ) -> rusqlite::Result<bool>;
}

impl SteerLedger {
    /// Attach the ledger to the shared store, applying its migration chain.
    ///
    /// Refuses a store whose recorded chain is ahead of this binary: a newer layout could
    /// hold states this build would misread, and misreading one could hand a delivered
    /// send out again.
    pub fn from_shared(store: Arc<SqliteStore>) -> Result<Self, StoreError> {
        let outcome = store.migrate(STEER_NAMESPACE, MIGRATIONS)?;
        if outcome.store_ahead() {
            return Err(StoreError::Io(std::io::Error::other(format!(
                "steer ledger schema version {} is ahead of binary migration chain {}",
                outcome.recorded, outcome.chain_max
            ))));
        }
        Ok(Self {
            store,
            take_policy: None,
        })
    }

    /// Record a send for one conversation (`agent_id` `None` is the main one).
    ///
    /// Idempotent: the same `send_id` with the same delivery and text answers the
    /// existing record, whatever state it has reached, so a retried send looks like
    /// success. The same `send_id` with a different text or delivery is refused naming
    /// the field, text first, as `session.send` refuses a reused `send_id`.
    pub fn accept(
        &self,
        session_id: &str,
        agent_id: Option<&str>,
        send_id: &str,
        delivery: SendDelivery,
        text: &str,
    ) -> Result<AcceptedSend, SteerLedgerError> {
        let outcome = self.store.with_conn_fenced(|tx| {
            Self::accept_in_transaction(tx, session_id, agent_id, send_id, delivery, text, now_ms())
        })?;
        outcome.map_err(SteerLedgerError::Refused)
    }

    /// Record a send on an existing transaction so related metadata commits atomically
    /// with the ledger row. The caller must commit or roll back the transaction.
    pub fn accept_in_transaction(
        tx: &Connection,
        session_id: &str,
        agent_id: Option<&str>,
        send_id: &str,
        delivery: SendDelivery,
        text: &str,
        now: i64,
    ) -> rusqlite::Result<Result<AcceptedSend, SteerRefusal>> {
        let agent = agent_key(agent_id);
        let digest = identity_digest(delivery, text);
        if let Some(existing) = load_record(tx, session_id, agent, send_id)? {
            let recorded_digest: String = tx.query_row(
                "SELECT identity_digest FROM steer_send \
                     WHERE session_id = ?1 AND agent_id = ?2 AND send_id = ?3",
                params![session_id, agent, send_id],
                |row| row.get(0),
            )?;
            if recorded_digest == digest {
                return Ok(Ok(AcceptedSend {
                    record: existing,
                    created: false,
                }));
            }
            let field = if existing.text != text {
                ReuseField::Prompt
            } else {
                ReuseField::Delivery
            };
            return Ok(Err(SteerRefusal::SendIdReuse { field }));
        }
        let accept_seq: i64 = tx.query_row(
            "SELECT COALESCE(MAX(accept_seq), 0) + 1 FROM steer_send",
            [],
            |row| row.get(0),
        )?;
        tx.execute(
            "INSERT INTO steer_send (session_id, agent_id, send_id, delivery, text, \
                    identity_digest, state, accept_seq, delivered_as, row_ref, \
                    accepted_at_ms, updated_at_ms) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'accepted', ?7, NULL, NULL, ?8, ?8)",
            params![
                session_id,
                agent,
                send_id,
                delivery.as_str(),
                text,
                digest,
                accept_seq,
                now
            ],
        )?;
        Ok(Ok(AcceptedSend {
            record: SteerRecord {
                send_id: send_id.to_string(),
                delivery,
                text: text.to_string(),
                state: SteerState::Accepted,
                accept_seq: accept_seq as u64,
                delivered_as: None,
                row_ref: None,
            },
            created: true,
        }))
    }

    /// Install additional restrictions without changing ordinary sends or their rows.
    pub fn with_take_policy(mut self, policy: Arc<dyn SteerTakePolicy>) -> Self {
        self.take_policy = Some(policy);
        self
    }

    /// Hand every accepted send of one conversation to the caller, in accept order, and
    /// mark them taken in the same transaction.
    ///
    /// Each send is handed out once: a later call, or a concurrent one, never receives a
    /// send an earlier call received, unless it was released. `only` limits the take to
    /// one delivery mode, so a step boundary inside a turn can take steers and leave
    /// queued sends for the turn's end.
    pub fn take(
        &self,
        session_id: &str,
        agent_id: Option<&str>,
        only: Option<SendDelivery>,
    ) -> Result<Vec<PendingSend>, SteerLedgerError> {
        let agent = agent_key(agent_id);
        let taken = self.store.with_conn_fenced(|tx| {
            let now = now_ms();
            let candidates = load_in_state(tx, session_id, agent, SteerState::Accepted, only)?;
            let mut rows = Vec::new();
            for row in candidates {
                if let Some(policy) = &self.take_policy {
                    if !policy.allows(tx, &row, only, now)? {
                        continue;
                    }
                }
                rows.push(row);
            }
            for row in &rows {
                tx.execute(
                    "UPDATE steer_send SET state = 'taken', updated_at_ms = ?4 \
                     WHERE session_id = ?1 AND agent_id = ?2 AND send_id = ?3 \
                       AND state = 'accepted'",
                    params![session_id, agent, row.send_id, now],
                )?;
            }
            Ok(rows)
        })?;
        Ok(taken.into_iter().map(pending).collect())
    }

    /// Record that a taken send reached the conversation.
    ///
    /// Repeating the report already recorded succeeds and changes nothing, so a plugin
    /// that lost the answer to its report can safely send it again. Any other outcome
    /// already recorded is refused, as is a send that was never taken.
    pub fn report_delivered(
        &self,
        session_id: &str,
        agent_id: Option<&str>,
        send_id: &str,
        delivered_as: DeliveredAs,
        row_ref: Option<&str>,
    ) -> Result<(), SteerLedgerError> {
        let agent = agent_key(agent_id);
        let now = now_ms();
        let outcome = self.store.with_conn_fenced(|tx| {
            let Some(record) = load_record(tx, session_id, agent, send_id)? else {
                return Ok(Err(SteerRefusal::NotFound));
            };
            match record.state {
                SteerState::Taken => {
                    tx.execute(
                        "UPDATE steer_send SET state = 'delivered', delivered_as = ?4, \
                            row_ref = ?5, updated_at_ms = ?6 \
                         WHERE session_id = ?1 AND agent_id = ?2 AND send_id = ?3 \
                           AND state = 'taken'",
                        params![
                            session_id,
                            agent,
                            send_id,
                            delivered_as.as_str(),
                            row_ref,
                            now
                        ],
                    )?;
                    Ok(Ok(()))
                }
                SteerState::Delivered
                    if record.delivered_as == Some(delivered_as)
                        && record.row_ref.as_deref() == row_ref =>
                {
                    Ok(Ok(()))
                }
                SteerState::Delivered | SteerState::Unknown => {
                    Ok(Err(SteerRefusal::ConflictingReport {
                        recorded: describe_outcome(&record),
                    }))
                }
                SteerState::Accepted => Ok(Err(SteerRefusal::NotTaken {
                    state: record.state,
                })),
            }
        })?;
        outcome.map_err(SteerLedgerError::Refused)
    }

    /// Record that the plugin cannot tell whether a taken send reached the conversation.
    ///
    /// Repeating it succeeds; a send already recorded as delivered is refused.
    pub fn report_unknown(
        &self,
        session_id: &str,
        agent_id: Option<&str>,
        send_id: &str,
    ) -> Result<(), SteerLedgerError> {
        let agent = agent_key(agent_id);
        let now = now_ms();
        let outcome = self.store.with_conn_fenced(|tx| {
            let Some(record) = load_record(tx, session_id, agent, send_id)? else {
                return Ok(Err(SteerRefusal::NotFound));
            };
            match record.state {
                SteerState::Taken => {
                    tx.execute(
                        "UPDATE steer_send SET state = 'unknown', updated_at_ms = ?4 \
                         WHERE session_id = ?1 AND agent_id = ?2 AND send_id = ?3 \
                           AND state = 'taken'",
                        params![session_id, agent, send_id, now],
                    )?;
                    Ok(Ok(()))
                }
                SteerState::Unknown => Ok(Ok(())),
                SteerState::Delivered => Ok(Err(SteerRefusal::ConflictingReport {
                    recorded: describe_outcome(&record),
                })),
                SteerState::Accepted => Ok(Err(SteerRefusal::NotTaken {
                    state: record.state,
                })),
            }
        })?;
        outcome.map_err(SteerLedgerError::Refused)
    }

    /// Put a taken send back to accepted, for when Claude Code refused to store it and
    /// so nothing reached the conversation. The next take hands it out again.
    ///
    /// A send that is already accepted answers success without a change: that is what a
    /// repeated release finds after the first one landed and its answer was lost. A send
    /// with an outcome recorded is refused, since it may already be in the conversation.
    pub fn release(
        &self,
        session_id: &str,
        agent_id: Option<&str>,
        send_id: &str,
    ) -> Result<(), SteerLedgerError> {
        let agent = agent_key(agent_id);
        let now = now_ms();
        let outcome = self.store.with_conn_fenced(|tx| {
            let Some(record) = load_record(tx, session_id, agent, send_id)? else {
                return Ok(Err(SteerRefusal::NotFound));
            };
            match record.state {
                SteerState::Taken => {
                    tx.execute(
                        "UPDATE steer_send SET state = 'accepted', updated_at_ms = ?4 \
                         WHERE session_id = ?1 AND agent_id = ?2 AND send_id = ?3 \
                           AND state = 'taken'",
                        params![session_id, agent, send_id, now],
                    )?;
                    Ok(Ok(()))
                }
                SteerState::Accepted => Ok(Ok(())),
                SteerState::Delivered | SteerState::Unknown => {
                    Ok(Err(SteerRefusal::ConflictingReport {
                        recorded: describe_outcome(&record),
                    }))
                }
            }
        })?;
        outcome.map_err(SteerLedgerError::Refused)
    }

    /// Every send of one conversation that was taken and never reported, in accept
    /// order: what the plugin reconciles after a restart.
    pub fn unreported(
        &self,
        session_id: &str,
        agent_id: Option<&str>,
    ) -> Result<Vec<PendingSend>, StoreError> {
        let agent = agent_key(agent_id);
        let rows = self
            .store
            .with_conn(|conn| load_in_state(conn, session_id, agent, SteerState::Taken, None))?;
        Ok(rows.into_iter().map(pending).collect())
    }

    /// The whole record of one send, if it is recorded.
    pub fn record(
        &self,
        session_id: &str,
        agent_id: Option<&str>,
        send_id: &str,
    ) -> Result<Option<SteerRecord>, StoreError> {
        let agent = agent_key(agent_id);
        self.store
            .with_conn(|conn| load_record(conn, session_id, agent, send_id))
    }

    /// What the owner of a send is told about it, or `None` if it is not recorded.
    pub fn status(
        &self,
        session_id: &str,
        agent_id: Option<&str>,
        send_id: &str,
    ) -> Result<Option<SendStatus>, StoreError> {
        Ok(self
            .record(session_id, agent_id, send_id)?
            .map(|record| status_of(&record)))
    }
}

/// A send's status as its owner sees it. A taken send is still pending: the plugin has
/// it, but nothing has said it reached the conversation.
fn status_of(record: &SteerRecord) -> SendStatus {
    match (record.state, record.delivered_as) {
        (SteerState::Accepted | SteerState::Taken, _) => SendStatus::Pending,
        (SteerState::Delivered, Some(delivered_as)) => SendStatus::Delivered {
            delivered_as,
            row_ref: record.row_ref.clone(),
        },
        // A delivered row always records how; one that does not cannot be vouched for.
        (SteerState::Delivered, None) | (SteerState::Unknown, _) => SendStatus::Unknown,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};

    fn descriptor(label: &str) -> StorageDescriptor {
        let dir = crate::test_scratch_dir(&format!("steer-ledger-{label}"));
        std::fs::create_dir_all(&dir).unwrap();
        StorageDescriptor {
            module_id: "thalamus".to_string(),
            storage_namespace: "thalamus".to_string(),
            isolation: Isolation::Module,
            backend: StorageBackend::Sqlite {
                path: dir.join("store.db").to_string_lossy().into_owned(),
            },
        }
    }

    fn open(descriptor: &StorageDescriptor) -> SteerLedger {
        let shared = Arc::new(cortexkit_store::open_sqlite(descriptor).unwrap());
        SteerLedger::from_shared(shared).unwrap()
    }

    fn ledger(label: &str) -> SteerLedger {
        open(&descriptor(label))
    }

    fn ids(sends: &[PendingSend]) -> Vec<&str> {
        sends.iter().map(|s| s.send_id.as_str()).collect()
    }

    fn refusal(error: SteerLedgerError) -> SteerRefusal {
        match error {
            SteerLedgerError::Refused(refusal) => refusal,
            other => panic!("expected a refusal, got {other}"),
        }
    }

    #[test]
    fn accepting_the_same_send_twice_answers_the_existing_record() {
        let ledger = ledger("idempotent");
        let first = ledger
            .accept("s", None, "x", SendDelivery::Steer, "look at the tests")
            .unwrap();
        assert!(first.created);
        assert_eq!(first.record.state, SteerState::Accepted);
        let again = ledger
            .accept("s", None, "x", SendDelivery::Steer, "look at the tests")
            .unwrap();
        assert!(!again.created);
        assert_eq!(again.record, first.record);
        // A retry after the send moved on answers where it is now, and adds no row.
        ledger.take("s", None, None).unwrap();
        let later = ledger
            .accept("s", None, "x", SendDelivery::Steer, "look at the tests")
            .unwrap();
        assert!(!later.created);
        assert_eq!(later.record.state, SteerState::Taken);
        assert!(ledger.take("s", None, None).unwrap().is_empty());
    }

    #[test]
    fn a_reused_send_id_is_refused_naming_the_field_that_differs() {
        let ledger = ledger("reuse");
        ledger
            .accept("s", None, "x", SendDelivery::Steer, "one")
            .unwrap();
        let text = ledger
            .accept("s", None, "x", SendDelivery::Steer, "two")
            .unwrap_err();
        assert_eq!(
            refusal(text),
            SteerRefusal::SendIdReuse {
                field: ReuseField::Prompt
            }
        );
        let delivery = ledger
            .accept("s", None, "x", SendDelivery::Queue, "one")
            .unwrap_err();
        assert_eq!(
            refusal(delivery),
            SteerRefusal::SendIdReuse {
                field: ReuseField::Delivery
            }
        );
        assert_eq!(ReuseField::Prompt.as_str(), "prompt");
        assert_eq!(ReuseField::Delivery.as_str(), "delivery");
        // Nothing was written by either refusal.
        let record = ledger.record("s", None, "x").unwrap().unwrap();
        assert_eq!(
            (record.delivery, record.text.as_str()),
            (SendDelivery::Steer, "one")
        );
        assert_eq!(ids(&ledger.take("s", None, None).unwrap()), vec!["x"]);
    }

    #[test]
    fn a_take_hands_each_send_out_once_in_accept_order() {
        let ledger = ledger("take-once");
        for (id, text) in [("c", "third"), ("a", "first"), ("b", "second")] {
            ledger
                .accept("s", None, id, SendDelivery::Steer, text)
                .unwrap();
        }
        // Another conversation's sends are not this one's.
        ledger
            .accept(
                "s",
                Some("agent-1"),
                "a",
                SendDelivery::Steer,
                "for the agent",
            )
            .unwrap();
        let taken = ledger.take("s", None, None).unwrap();
        assert_eq!(ids(&taken), vec!["c", "a", "b"]);
        assert_eq!(taken[1].text, "first");
        assert!(ledger.take("s", None, None).unwrap().is_empty());
        let agent = ledger.take("s", Some("agent-1"), None).unwrap();
        assert_eq!(agent[0].text, "for the agent");
        // A send accepted after a take is the only one the next take hands out.
        ledger
            .accept("s", None, "d", SendDelivery::Queue, "fourth")
            .unwrap();
        assert_eq!(ids(&ledger.take("s", None, None).unwrap()), vec!["d"]);
    }

    #[test]
    fn a_take_limited_to_steers_leaves_queued_sends_for_later() {
        let ledger = ledger("take-only");
        ledger
            .accept("s", None, "q", SendDelivery::Queue, "next turn")
            .unwrap();
        ledger
            .accept("s", None, "st", SendDelivery::Steer, "now")
            .unwrap();
        let steers = ledger.take("s", None, Some(SendDelivery::Steer)).unwrap();
        assert_eq!(ids(&steers), vec!["st"]);
        assert_eq!(ids(&ledger.take("s", None, None).unwrap()), vec!["q"]);
    }

    #[test]
    fn two_concurrent_takers_never_receive_the_same_send() {
        const SENDS: usize = 200;
        let ledger = ledger("take-concurrent");
        let barrier = std::sync::Barrier::new(3);
        let (first, second) = std::thread::scope(|scope| {
            let taker = || {
                barrier.wait();
                let mut got = Vec::new();
                for _ in 0..SENDS {
                    got.extend(ledger.take("s", None, None).unwrap());
                }
                got
            };
            let first = scope.spawn(taker);
            let second = scope.spawn(taker);
            // Sends keep arriving while both takers run.
            barrier.wait();
            for i in 0..SENDS {
                ledger
                    .accept("s", None, &format!("m{i}"), SendDelivery::Steer, "x")
                    .unwrap();
            }
            (first.join().unwrap(), second.join().unwrap())
        });
        let rest = ledger.take("s", None, None).unwrap();
        let mut all: Vec<String> = first
            .iter()
            .chain(&second)
            .chain(&rest)
            .map(|s| s.send_id.clone())
            .collect();
        let handed_out = all.len();
        all.sort();
        all.dedup();
        assert_eq!(handed_out, SENDS, "a send was handed out more than once");
        assert_eq!(all.len(), SENDS);
    }

    #[test]
    fn a_repeated_report_succeeds_and_a_conflicting_one_changes_nothing() {
        let ledger = ledger("report");
        ledger
            .accept("s", None, "x", SendDelivery::Steer, "t")
            .unwrap();
        // A report before the take is refused.
        assert_eq!(
            refusal(
                ledger
                    .report_delivered("s", None, "x", DeliveredAs::Step, Some("u1"))
                    .unwrap_err()
            ),
            SteerRefusal::NotTaken {
                state: SteerState::Accepted
            }
        );
        ledger.take("s", None, None).unwrap();
        ledger
            .report_delivered("s", None, "x", DeliveredAs::Step, Some("u1"))
            .unwrap();
        ledger
            .report_delivered("s", None, "x", DeliveredAs::Step, Some("u1"))
            .unwrap();
        let recorded = ledger.record("s", None, "x").unwrap().unwrap();
        for conflicting in [
            ledger.report_delivered("s", None, "x", DeliveredAs::Step, Some("u2")),
            ledger.report_delivered("s", None, "x", DeliveredAs::Turn, None),
            ledger.report_unknown("s", None, "x"),
            ledger.release("s", None, "x"),
        ] {
            assert!(matches!(
                refusal(conflicting.unwrap_err()),
                SteerRefusal::ConflictingReport { .. }
            ));
        }
        assert_eq!(ledger.record("s", None, "x").unwrap().unwrap(), recorded);
        assert_eq!(
            ledger.status("s", None, "x").unwrap(),
            Some(SendStatus::Delivered {
                delivered_as: DeliveredAs::Step,
                row_ref: Some("u1".to_string())
            })
        );
        assert_eq!(
            refusal(
                ledger
                    .report_delivered("s", None, "nope", DeliveredAs::Turn, None)
                    .unwrap_err()
            ),
            SteerRefusal::NotFound
        );
    }

    #[test]
    fn an_unknown_report_is_final_and_repeatable() {
        let ledger = ledger("unknown");
        ledger
            .accept("s", None, "x", SendDelivery::Queue, "t")
            .unwrap();
        ledger.take("s", None, None).unwrap();
        ledger.report_unknown("s", None, "x").unwrap();
        ledger.report_unknown("s", None, "x").unwrap();
        assert!(matches!(
            refusal(
                ledger
                    .report_delivered("s", None, "x", DeliveredAs::Turn, None)
                    .unwrap_err()
            ),
            SteerRefusal::ConflictingReport { .. }
        ));
        assert_eq!(
            ledger.status("s", None, "x").unwrap(),
            Some(SendStatus::Unknown)
        );
    }

    #[test]
    fn a_released_send_is_handed_out_again() {
        let ledger = ledger("release");
        ledger
            .accept("s", None, "a", SendDelivery::Steer, "first")
            .unwrap();
        ledger
            .accept("s", None, "b", SendDelivery::Steer, "second")
            .unwrap();
        assert_eq!(ids(&ledger.take("s", None, None).unwrap()), vec!["a", "b"]);
        ledger.release("s", None, "a").unwrap();
        // The answer to the first release was lost and the plugin sends it again.
        ledger.release("s", None, "a").unwrap();
        assert_eq!(ids(&ledger.unreported("s", None).unwrap()), vec!["b"]);
        assert_eq!(ids(&ledger.take("s", None, None).unwrap()), vec!["a"]);
        ledger
            .report_delivered("s", None, "a", DeliveredAs::Step, Some("u"))
            .unwrap();
    }

    #[test]
    fn a_taken_send_without_a_report_is_pending() {
        let ledger = ledger("status");
        assert_eq!(ledger.status("s", None, "x").unwrap(), None);
        ledger
            .accept("s", None, "x", SendDelivery::Steer, "t")
            .unwrap();
        assert_eq!(
            ledger.status("s", None, "x").unwrap(),
            Some(SendStatus::Pending)
        );
        ledger.take("s", None, None).unwrap();
        assert_eq!(
            ledger.record("s", None, "x").unwrap().unwrap().state,
            SteerState::Taken
        );
        assert_eq!(
            ledger.status("s", None, "x").unwrap(),
            Some(SendStatus::Pending),
            "a send the plugin took but never reported has not reached the conversation"
        );
        assert_eq!(ids(&ledger.unreported("s", None).unwrap()), vec!["x"]);
        ledger
            .report_delivered("s", None, "x", DeliveredAs::Turn, None)
            .unwrap();
        assert_eq!(
            ledger.status("s", None, "x").unwrap(),
            Some(SendStatus::Delivered {
                delivered_as: DeliveredAs::Turn,
                row_ref: None
            })
        );
        assert!(ledger.unreported("s", None).unwrap().is_empty());
    }

    #[test]
    fn every_state_survives_closing_and_reopening_the_store() {
        let descriptor = descriptor("reopen");
        {
            let ledger = open(&descriptor);
            for id in ["accepted", "taken", "delivered", "unknown"] {
                ledger
                    .accept("s", Some("ag"), id, SendDelivery::Steer, id)
                    .unwrap();
            }
            ledger
                .accept("s", Some("ag"), "later", SendDelivery::Queue, "later")
                .unwrap();
            // Take the first four, then put the first back.
            let taken = ledger
                .take("s", Some("ag"), Some(SendDelivery::Steer))
                .unwrap();
            assert_eq!(taken.len(), 4);
            ledger.release("s", Some("ag"), "accepted").unwrap();
            ledger
                .report_delivered("s", Some("ag"), "delivered", DeliveredAs::Step, Some("u9"))
                .unwrap();
            ledger.report_unknown("s", Some("ag"), "unknown").unwrap();
        }
        let ledger = open(&descriptor);
        let state = |id: &str| ledger.record("s", Some("ag"), id).unwrap().unwrap().state;
        assert_eq!(state("accepted"), SteerState::Accepted);
        assert_eq!(state("taken"), SteerState::Taken);
        assert_eq!(state("delivered"), SteerState::Delivered);
        assert_eq!(state("unknown"), SteerState::Unknown);
        assert_eq!(
            ledger.status("s", Some("ag"), "delivered").unwrap(),
            Some(SendStatus::Delivered {
                delivered_as: DeliveredAs::Step,
                row_ref: Some("u9".to_string())
            })
        );
        assert_eq!(
            ids(&ledger.unreported("s", Some("ag")).unwrap()),
            vec!["taken"]
        );
        // Accept order survives too: the released send was accepted before the queued one.
        assert_eq!(
            ids(&ledger.take("s", Some("ag"), None).unwrap()),
            vec!["accepted", "later"]
        );
        // So does the reuse rule.
        assert!(matches!(
            refusal(
                ledger
                    .accept("s", Some("ag"), "taken", SendDelivery::Queue, "taken")
                    .unwrap_err()
            ),
            SteerRefusal::SendIdReuse {
                field: ReuseField::Delivery
            }
        ));
    }

    #[test]
    fn the_build_reports_the_steer_ledger_chain() {
        assert!(crate::migration_chains().contains(&(STEER_NAMESPACE, highest_migration_version())));
        assert_eq!(highest_migration_version(), 1);
    }
}
