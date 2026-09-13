//! Durable gateway-owned D5 state in the module's leased SQLite store.
//!
//! This is the only D5 schema owner in core. All writes run through
//! [`with_d5_txn`], which delegates to the same lease-guarded transaction path as
//! the MID allocator; there is no second writer or test-only connection surface.

use crate::d5_protocol::{AdmissionTicket, AttemptKey, MaterialFingerprint, NeverSendProof};
use crate::mid::store::MidStore;
use cortexkit_store::{Migration, SqliteStore, StoreError};
use rand::RngCore;
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use std::fmt;

const D5_NAMESPACE: &str = "d5_gateway";

const D5_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: "
        CREATE TABLE d5_allocations (
            predecessor_key TEXT NOT NULL,
            agent TEXT NOT NULL,
            incarnation INTEGER NOT NULL,
            material_json TEXT NOT NULL,
            allocation_id TEXT NOT NULL,
            canonical_attempt_id TEXT NOT NULL,
            allocation_json TEXT NOT NULL,
            created_at_ms INTEGER NOT NULL,
            PRIMARY KEY (predecessor_key, agent, incarnation, material_json),
            UNIQUE (allocation_id)
        );
        CREATE TABLE d5_attempts (
            predecessor_key TEXT NOT NULL,
            agent TEXT NOT NULL,
            incarnation INTEGER NOT NULL,
            attempt_id TEXT NOT NULL,
            material_json TEXT NOT NULL,
            lineage_id TEXT NOT NULL,
            ingress_ownership_id TEXT NOT NULL,
            allocation_id TEXT NOT NULL,
            admission_ticket_json TEXT,
            receipt_id TEXT,
            outcome TEXT NOT NULL,
            may_have_replied INTEGER NOT NULL,
            send_state TEXT NOT NULL,
            release_attempt_id TEXT,
            revocation_id TEXT,
            fence_generation INTEGER NOT NULL,
            created_at_ms INTEGER NOT NULL,
            updated_at_ms INTEGER NOT NULL,
            PRIMARY KEY (predecessor_key, agent, incarnation, attempt_id)
        );
        CREATE TABLE d5_attempt_aliases (
            predecessor_key TEXT NOT NULL,
            agent TEXT NOT NULL,
            incarnation INTEGER NOT NULL,
            canonical_attempt_id TEXT NOT NULL,
            alias_attempt_id TEXT NOT NULL,
            is_open INTEGER NOT NULL,
            may_have_replied INTEGER NOT NULL,
            PRIMARY KEY (predecessor_key, agent, incarnation, alias_attempt_id)
        );
        CREATE TABLE d5_send_retries (
            predecessor_key TEXT NOT NULL,
            agent TEXT NOT NULL,
            incarnation INTEGER NOT NULL,
            attempt_id TEXT NOT NULL,
            retry_id TEXT NOT NULL,
            in_flight INTEGER NOT NULL,
            may_have_replied INTEGER NOT NULL,
            PRIMARY KEY (predecessor_key, agent, incarnation, attempt_id, retry_id)
        );
        CREATE TABLE d5_ingress_ownership (
            predecessor_key TEXT NOT NULL,
            agent TEXT NOT NULL,
            incarnation INTEGER NOT NULL,
            boot_id TEXT NOT NULL,
            watermark INTEGER NOT NULL,
            sequence_seen INTEGER NOT NULL,
            ownership_id TEXT NOT NULL,
            fence_generation INTEGER NOT NULL,
            acquired_at_ms INTEGER NOT NULL,
            PRIMARY KEY (predecessor_key, agent, incarnation)
        );
        CREATE TABLE d5_envelope_slots (
            predecessor_key TEXT NOT NULL,
            agent TEXT NOT NULL,
            lineage_id TEXT NOT NULL,
            incarnation INTEGER NOT NULL,
            state TEXT NOT NULL,
            boot_id TEXT NOT NULL,
            ingress_sequence INTEGER NOT NULL,
            record_json TEXT,
            unusable_reason TEXT,
            PRIMARY KEY (predecessor_key, agent, lineage_id, incarnation)
        );
        CREATE TABLE d5_envelope_pending (
            predecessor_key TEXT NOT NULL,
            agent TEXT NOT NULL,
            lineage_id TEXT NOT NULL,
            incarnation INTEGER NOT NULL,
            boot_id TEXT NOT NULL,
            ingress_sequence INTEGER NOT NULL,
            PRIMARY KEY (predecessor_key, agent, lineage_id, incarnation)
        );
        CREATE TABLE d5_fences (
            predecessor_key TEXT NOT NULL,
            agent TEXT NOT NULL,
            incarnation INTEGER NOT NULL,
            fence_generation INTEGER NOT NULL,
            PRIMARY KEY (predecessor_key, agent, incarnation)
        );
    ",
}];

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum D5StoreError {
    SealMaterialMismatch,
    SendRevoked,
    AliasOpen,
    RetryInFlight,
    NewerUnusable,
    PersistenceFailed(String),
    Unknown,
    TicketAlreadyBound,
    MayHaveReplied,
    InvalidInput(String),
}

impl fmt::Display for D5StoreError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SealMaterialMismatch => formatter.write_str("seal_material_mismatch"),
            Self::SendRevoked => formatter.write_str("send authority was revoked"),
            Self::AliasOpen => formatter.write_str("an attempt alias is still open"),
            Self::RetryInFlight => formatter.write_str("a send retry is still in flight"),
            Self::NewerUnusable => formatter.write_str("newer envelope evidence is unusable"),
            Self::PersistenceFailed(message) => {
                write!(formatter, "D5 persistence failed: {message}")
            }
            Self::Unknown => formatter.write_str("D5 durable state is unknown"),
            Self::TicketAlreadyBound => formatter.write_str("attempt has another bound ticket"),
            Self::MayHaveReplied => formatter.write_str("an alias may already have replied"),
            Self::InvalidInput(message) => write!(formatter, "invalid D5 store input: {message}"),
        }
    }
}

impl std::error::Error for D5StoreError {}

impl From<StoreError> for D5StoreError {
    fn from(error: StoreError) -> Self {
        Self::PersistenceFailed(error.to_string())
    }
}

impl From<rusqlite::Error> for D5StoreError {
    fn from(error: rusqlite::Error) -> Self {
        Self::PersistenceFailed(error.to_string())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AttemptScope {
    pub predecessor_key: String,
    pub agent: String,
    pub incarnation: u64,
}

impl AttemptScope {
    pub fn from_key(key: &AttemptKey) -> Self {
        Self {
            predecessor_key: key.predecessor_key.clone(),
            agent: key.agent.clone(),
            incarnation: key.incarnation,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PositionalIdentity {
    pub source_position: u64,
    pub mid: String,
    pub ordinal: u64,
    pub source_digest: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PositionalAllocation {
    pub allocation_id: String,
    pub messages: Vec<PositionalIdentity>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LocalAttemptOutcome {
    Unknown,
    Sealed,
    Refused,
    Redeemed,
    Released,
}

impl LocalAttemptOutcome {
    fn as_sql(&self) -> &'static str {
        match self {
            Self::Unknown => "unknown",
            Self::Sealed => "sealed",
            Self::Refused => "refused",
            Self::Redeemed => "redeemed",
            Self::Released => "released",
        }
    }

    fn from_sql(value: &str) -> Result<Self, D5StoreError> {
        match value {
            "unknown" => Ok(Self::Unknown),
            "sealed" => Ok(Self::Sealed),
            "refused" => Ok(Self::Refused),
            "redeemed" => Ok(Self::Redeemed),
            "released" => Ok(Self::Released),
            _ => Err(D5StoreError::Unknown),
        }
    }

    fn can_advance_to(&self, next: &Self) -> bool {
        self == next
            || matches!(
                (self, next),
                (Self::Unknown, Self::Sealed | Self::Refused)
                    | (Self::Sealed, Self::Redeemed | Self::Released)
            )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SendState {
    Open,
    ReleaseIntent,
    NeverSend,
}

impl SendState {
    fn from_sql(value: &str) -> Result<Self, D5StoreError> {
        match value {
            "open" => Ok(Self::Open),
            "release_intent" => Ok(Self::ReleaseIntent),
            "never_send" => Ok(Self::NeverSend),
            _ => Err(D5StoreError::Unknown),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct D5AttemptRecord {
    pub key: AttemptKey,
    pub lineage_id: String,
    pub ingress_ownership_id: String,
    pub allocation: PositionalAllocation,
    pub admission_ticket: Option<AdmissionTicket>,
    pub receipt_id: Option<String>,
    pub outcome: LocalAttemptOutcome,
    pub may_have_replied: bool,
    pub send_state: SendState,
    pub alias_open: bool,
    pub fence_generation: u64,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SendAuthority {
    pub receipt_id: String,
    pub alias_attempt_id: String,
    pub retry_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NeverSendAuthorization {
    pub release_attempt_id: String,
    pub proof: NeverSendProof,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IngressOwnership {
    pub scope: AttemptScope,
    pub boot_id: String,
    pub watermark: u64,
    pub sequence_seen: u64,
    pub ownership_id: String,
    pub fence_generation: u64,
    pub acquired_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EnvelopeScope {
    pub predecessor_key: String,
    pub agent: String,
    pub lineage_id: String,
    pub incarnation: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EnvelopeKind {
    ManagedNormal,
    Summary,
    Rejected,
    Unmanaged,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReserveAccounting {
    OnceCarved,
    NoneDeclared,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EnvelopeGeometry {
    pub usable_soft: u64,
    pub usable_hard: u64,
    pub absolute_wall: Option<u64>,
    pub derivation: String,
    pub reserve_accounting: ReserveAccounting,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EnvelopeRecord {
    pub scope: EnvelopeScope,
    pub schema_version: u64,
    pub envelope_id: String,
    pub request_id: String,
    pub request_sha256: String,
    pub captured_at_ms: i64,
    pub model: String,
    pub system_bytes: Vec<u8>,
    pub tools_bytes: Vec<u8>,
    pub geometry: EnvelopeGeometry,
    pub profile: String,
    pub guidance_surface: String,
    pub tool_surface: String,
    pub system_surface: String,
    pub session_id: String,
    pub gateway_boot_id: String,
    pub ingress_sequence: u64,
    pub reserve_accounting: ReserveAccounting,
    pub kind: EnvelopeKind,
    pub forwarded_retry: bool,
}

/// Register the complete D5 migration chain on the leased store.
pub fn register_d5_migrations(store: &SqliteStore) -> Result<(), StoreError> {
    let outcome = store.migrate(D5_NAMESPACE, D5_MIGRATIONS)?;
    if outcome.store_ahead() {
        return Err(StoreError::Io(std::io::Error::other(format!(
            "D5 schema version {} is ahead of binary migration chain {}",
            outcome.recorded, outcome.chain_max
        ))));
    }
    Ok(())
}

/// Execute one D5 operation through the MID store's lease-guarded transaction.
/// This is a production extension seam for operations that must compose multiple
/// D5 rows atomically; defining-module crash-cut tests use this same entry point.
pub fn with_d5_txn<T>(
    store: &MidStore,
    operation: impl FnOnce(&Transaction<'_>) -> rusqlite::Result<T>,
) -> Result<T, D5StoreError> {
    store.with_leased_transaction(operation).map_err(Into::into)
}

/// Persist an attempt before ticket sampling. Existing same-F aliases can bind
/// only the byte-identical positional allocation already chosen for that scope.
pub fn persist_attempt(
    store: &MidStore,
    attempt: &D5AttemptRecord,
) -> Result<D5AttemptRecord, D5StoreError> {
    validate_attempt(attempt)?;
    let material_json = serde_json::to_string(&attempt.key.material_fingerprint)
        .map_err(|error| D5StoreError::PersistenceFailed(error.to_string()))?;
    let allocation_json = serde_json::to_string(&attempt.allocation)
        .map_err(|error| D5StoreError::PersistenceFailed(error.to_string()))?;
    let ticket_json = attempt
        .admission_ticket
        .as_ref()
        .map(serde_json::to_string)
        .transpose()
        .map_err(|error| D5StoreError::PersistenceFailed(error.to_string()))?;
    let scope = AttemptScope::from_key(&attempt.key);

    let result = with_d5_txn(store, |conn| {
        let allocation = conn
            .query_row(
                "SELECT allocation_id, canonical_attempt_id, allocation_json
                 FROM d5_allocations
                 WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3 AND material_json=?4",
                params![
                    scope.predecessor_key,
                    scope.agent,
                    u64_to_i64(scope.incarnation)?,
                    material_json
                ],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                    ))
                },
            )
            .optional()?;
        let (allocation_id, canonical_attempt_id) =
            if let Some((allocation_id, canonical, existing)) = allocation {
                if existing != allocation_json || allocation_id != attempt.allocation.allocation_id
                {
                    return Ok(Err(D5StoreError::SealMaterialMismatch));
                }
                (allocation_id, canonical)
            } else {
                conn.execute(
                    "INSERT INTO d5_allocations (
                    predecessor_key,agent,incarnation,material_json,allocation_id,
                    canonical_attempt_id,allocation_json,created_at_ms
                 ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
                    params![
                        scope.predecessor_key,
                        scope.agent,
                        u64_to_i64(scope.incarnation)?,
                        material_json,
                        attempt.allocation.allocation_id,
                        attempt.key.attempt_id,
                        allocation_json,
                        attempt.created_at_ms,
                    ],
                )?;
                (
                    attempt.allocation.allocation_id.clone(),
                    attempt.key.attempt_id.clone(),
                )
            };

        let existing = conn
            .query_row(
                "SELECT material_json,allocation_id,receipt_id,outcome,send_state
                 FROM d5_attempts
                 WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3 AND attempt_id=?4",
                params![
                    scope.predecessor_key,
                    scope.agent,
                    u64_to_i64(scope.incarnation)?,
                    attempt.key.attempt_id
                ],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, Option<String>>(2)?,
                        row.get::<_, String>(3)?,
                        row.get::<_, String>(4)?,
                    ))
                },
            )
            .optional()?;
        if let Some((existing_material, existing_allocation, receipt_id, outcome, send_state)) =
            existing
        {
            let existing_outcome = LocalAttemptOutcome::from_sql(&outcome).map_err(domain_sql)?;
            let existing_send = SendState::from_sql(&send_state).map_err(domain_sql)?;
            if existing_material != material_json
                || existing_allocation != allocation_id
                || receipt_id.is_some() && receipt_id != attempt.receipt_id
                || !existing_outcome.can_advance_to(&attempt.outcome)
                || existing_send != attempt.send_state
            {
                return Ok(Err(D5StoreError::SealMaterialMismatch));
            }
            conn.execute(
                "UPDATE d5_attempts SET
                    admission_ticket_json=COALESCE(admission_ticket_json,?5),
                    receipt_id=COALESCE(receipt_id,?6),outcome=?7,
                    may_have_replied=MAX(may_have_replied,?8),updated_at_ms=?9
                 WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3 AND attempt_id=?4",
                params![
                    scope.predecessor_key,
                    scope.agent,
                    u64_to_i64(scope.incarnation)?,
                    attempt.key.attempt_id,
                    ticket_json,
                    attempt.receipt_id,
                    attempt.outcome.as_sql(),
                    bool_i64(attempt.may_have_replied),
                    attempt.updated_at_ms,
                ],
            )?;
        } else {
            conn.execute(
                "INSERT INTO d5_attempts (
                    predecessor_key,agent,incarnation,attempt_id,material_json,lineage_id,
                    ingress_ownership_id,allocation_id,admission_ticket_json,receipt_id,outcome,
                    may_have_replied,send_state,release_attempt_id,revocation_id,
                    fence_generation,created_at_ms,updated_at_ms
                 ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,'open',NULL,NULL,?13,?14,?15)",
                params![
                    scope.predecessor_key,
                    scope.agent,
                    u64_to_i64(scope.incarnation)?,
                    attempt.key.attempt_id,
                    material_json,
                    attempt.lineage_id,
                    attempt.ingress_ownership_id,
                    allocation_id,
                    ticket_json,
                    attempt.receipt_id,
                    attempt.outcome.as_sql(),
                    bool_i64(attempt.may_have_replied),
                    u64_to_i64(attempt.fence_generation)?,
                    attempt.created_at_ms,
                    attempt.updated_at_ms,
                ],
            )?;
        }
        conn.execute(
            "INSERT INTO d5_attempt_aliases (
                predecessor_key,agent,incarnation,canonical_attempt_id,alias_attempt_id,is_open,may_have_replied
             ) VALUES (?1,?2,?3,?4,?5,?6,?7)
             ON CONFLICT(predecessor_key,agent,incarnation,alias_attempt_id) DO UPDATE SET
                is_open=excluded.is_open,
                may_have_replied=MAX(d5_attempt_aliases.may_have_replied,excluded.may_have_replied)",
            params![
                scope.predecessor_key,
                scope.agent,
                u64_to_i64(scope.incarnation)?,
                canonical_attempt_id,
                attempt.key.attempt_id,
                bool_i64(attempt.alias_open),
                bool_i64(attempt.may_have_replied),
            ],
        )?;
        conn.execute(
            "INSERT INTO d5_fences (predecessor_key,agent,incarnation,fence_generation)
             VALUES (?1,?2,?3,?4)
             ON CONFLICT(predecessor_key,agent,incarnation) DO UPDATE SET
                fence_generation=MAX(d5_fences.fence_generation,excluded.fence_generation)",
            params![
                scope.predecessor_key,
                scope.agent,
                u64_to_i64(scope.incarnation)?,
                u64_to_i64(attempt.fence_generation)?
            ],
        )?;
        Ok(Ok(()))
    })?;
    result?;
    load_attempt_by_id(store, &attempt.key)?.ok_or(D5StoreError::Unknown)
}

/// Load the newest nonterminal attempt for exact predecessor/agent/incarnation scope.
pub fn load_attempt(
    store: &MidStore,
    scope: &AttemptScope,
) -> Result<Option<D5AttemptRecord>, D5StoreError> {
    with_d5_txn(store, |conn| {
        conn.query_row(
            "SELECT attempt_id FROM d5_attempts
             WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3
               AND outcome IN ('unknown','sealed')
             ORDER BY updated_at_ms DESC, attempt_id ASC LIMIT 1",
            params![
                scope.predecessor_key,
                scope.agent,
                u64_to_i64(scope.incarnation)?
            ],
            |row| row.get::<_, String>(0),
        )
        .optional()
    })?
    .map(|attempt_id| {
        let key = AttemptKey {
            predecessor_key: scope.predecessor_key.clone(),
            agent: scope.agent.clone(),
            material_fingerprint: MaterialFingerprint {
                digest: String::new(),
                normalization_version: 0,
                excluded_additions: Vec::new(),
            },
            attempt_id,
            incarnation: scope.incarnation,
        };
        load_attempt_by_id(store, &key)?.ok_or(D5StoreError::Unknown)
    })
    .transpose()
}

fn load_attempt_by_id(
    store: &MidStore,
    key: &AttemptKey,
) -> Result<Option<D5AttemptRecord>, D5StoreError> {
    let row = with_d5_txn(store, |conn| {
        conn.query_row(
            "SELECT material_json,lineage_id,ingress_ownership_id,allocation_id,
                    admission_ticket_json,receipt_id,outcome,may_have_replied,send_state,
                    fence_generation,created_at_ms,updated_at_ms
             FROM d5_attempts
             WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3 AND attempt_id=?4",
            params![
                key.predecessor_key,
                key.agent,
                u64_to_i64(key.incarnation)?,
                key.attempt_id
            ],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, Option<String>>(4)?,
                    row.get::<_, Option<String>>(5)?,
                    row.get::<_, String>(6)?,
                    row.get::<_, i64>(7)?,
                    row.get::<_, String>(8)?,
                    row.get::<_, i64>(9)?,
                    row.get::<_, i64>(10)?,
                    row.get::<_, i64>(11)?,
                ))
            },
        )
        .optional()
    })?;
    let Some((
        material_json,
        lineage_id,
        ingress_ownership_id,
        allocation_id,
        ticket_json,
        receipt_id,
        outcome,
        may,
        send_state,
        fence,
        created,
        updated,
    )) = row
    else {
        return Ok(None);
    };
    let material_fingerprint: MaterialFingerprint = serde_json::from_str(&material_json)
        .map_err(|error| D5StoreError::PersistenceFailed(error.to_string()))?;
    let allocation_json = with_d5_txn(store, |conn| {
        conn.query_row(
            "SELECT allocation_json FROM d5_allocations WHERE allocation_id=?1",
            params![allocation_id],
            |row| row.get::<_, String>(0),
        )
    })?;
    let allocation = serde_json::from_str(&allocation_json)
        .map_err(|error| D5StoreError::PersistenceFailed(error.to_string()))?;
    let admission_ticket = ticket_json
        .map(|value| serde_json::from_str(&value))
        .transpose()
        .map_err(|error| D5StoreError::PersistenceFailed(error.to_string()))?;
    Ok(Some(D5AttemptRecord {
        key: AttemptKey {
            predecessor_key: key.predecessor_key.clone(),
            agent: key.agent.clone(),
            material_fingerprint,
            attempt_id: key.attempt_id.clone(),
            incarnation: key.incarnation,
        },
        lineage_id,
        ingress_ownership_id,
        allocation,
        admission_ticket,
        receipt_id,
        outcome: LocalAttemptOutcome::from_sql(&outcome)?,
        may_have_replied: may != 0,
        send_state: SendState::from_sql(&send_state)?,
        alias_open: alias_open(store, key)?,
        fence_generation: i64_to_u64(fence)?,
        created_at_ms: created,
        updated_at_ms: updated,
    }))
}

fn alias_open(store: &MidStore, key: &AttemptKey) -> Result<bool, D5StoreError> {
    with_d5_txn(store, |conn| {
        conn.query_row(
            "SELECT is_open FROM d5_attempt_aliases
             WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3 AND alias_attempt_id=?4",
            params![
                key.predecessor_key,
                key.agent,
                u64_to_i64(key.incarnation)?,
                key.attempt_id
            ],
            |row| row.get::<_, i64>(0),
        )
    })
    .map(|value| value != 0)
}

/// Scope-matched durable compare-and-set for the one ticket dispatched to prepare.
pub fn bind_ticket_cas(
    store: &MidStore,
    key: &AttemptKey,
    ticket: &AdmissionTicket,
) -> Result<(), D5StoreError> {
    if key.predecessor_key != ticket.predecessor_key
        || key.agent != ticket.agent
        || key.incarnation != ticket.incarnation
    {
        return Err(D5StoreError::InvalidInput(
            "ticket scope does not match attempt".to_owned(),
        ));
    }
    let material_json = serde_json::to_string(&key.material_fingerprint)
        .map_err(|error| D5StoreError::PersistenceFailed(error.to_string()))?;
    let ticket_json = serde_json::to_string(ticket)
        .map_err(|error| D5StoreError::PersistenceFailed(error.to_string()))?;
    with_d5_txn(store, |conn| {
        let row = conn
            .query_row(
                "SELECT material_json,admission_ticket_json FROM d5_attempts
                 WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3 AND attempt_id=?4",
                params![
                    key.predecessor_key,
                    key.agent,
                    u64_to_i64(key.incarnation)?,
                    key.attempt_id
                ],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?)),
            )
            .optional()?;
        let Some((stored_material, bound)) = row else {
            return Ok(Err(D5StoreError::Unknown));
        };
        if stored_material != material_json {
            return Ok(Err(D5StoreError::SealMaterialMismatch));
        }
        if let Some(bound) = bound {
            return Ok(if bound == ticket_json {
                Ok(())
            } else {
                Err(D5StoreError::TicketAlreadyBound)
            });
        }
        let changed = conn.execute(
            "UPDATE d5_attempts SET admission_ticket_json=?5,updated_at_ms=MAX(updated_at_ms,created_at_ms)
             WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3 AND attempt_id=?4
               AND admission_ticket_json IS NULL",
            params![key.predecessor_key, key.agent, u64_to_i64(key.incarnation)?, key.attempt_id, ticket_json],
        )?;
        Ok(if changed == 1 {
            Ok(())
        } else {
            Err(D5StoreError::RetryInFlight)
        })
    })?
}

pub fn record_ingress_ownership(
    store: &MidStore,
    ownership: &IngressOwnership,
) -> Result<(), D5StoreError> {
    with_d5_txn(store, |conn| {
        let prior = conn
            .query_row(
                "SELECT sequence_seen,ownership_id FROM d5_ingress_ownership
                 WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3",
                params![
                    ownership.scope.predecessor_key,
                    ownership.scope.agent,
                    u64_to_i64(ownership.scope.incarnation)?
                ],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?)),
            )
            .optional()?;
        if let Some((sequence, owner)) = prior {
            let sequence = i64_to_u64_sql(sequence)?;
            if sequence > ownership.sequence_seen {
                return Ok(Err(D5StoreError::NewerUnusable));
            }
            if sequence == ownership.sequence_seen && owner != ownership.ownership_id {
                return Ok(Err(D5StoreError::Unknown));
            }
        }
        conn.execute(
            "INSERT INTO d5_ingress_ownership (
                predecessor_key,agent,incarnation,boot_id,watermark,sequence_seen,
                ownership_id,fence_generation,acquired_at_ms
             ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)
             ON CONFLICT(predecessor_key,agent,incarnation) DO UPDATE SET
                boot_id=excluded.boot_id,watermark=excluded.watermark,
                sequence_seen=excluded.sequence_seen,ownership_id=excluded.ownership_id,
                fence_generation=excluded.fence_generation,acquired_at_ms=excluded.acquired_at_ms",
            params![
                ownership.scope.predecessor_key,
                ownership.scope.agent,
                u64_to_i64(ownership.scope.incarnation)?,
                ownership.boot_id,
                u64_to_i64(ownership.watermark)?,
                u64_to_i64(ownership.sequence_seen)?,
                ownership.ownership_id,
                u64_to_i64(ownership.fence_generation)?,
                ownership.acquired_at_ms,
            ],
        )?;
        conn.execute(
            "INSERT INTO d5_fences (predecessor_key,agent,incarnation,fence_generation)
             VALUES (?1,?2,?3,?4)
             ON CONFLICT(predecessor_key,agent,incarnation) DO UPDATE SET
                fence_generation=MAX(d5_fences.fence_generation,excluded.fence_generation)",
            params![
                ownership.scope.predecessor_key,
                ownership.scope.agent,
                u64_to_i64(ownership.scope.incarnation)?,
                u64_to_i64(ownership.fence_generation)?
            ],
        )?;
        Ok(Ok(()))
    })?
}

pub fn current_fence_generation(
    store: &MidStore,
    scope: &AttemptScope,
) -> Result<u64, D5StoreError> {
    let generation = with_d5_txn(store, |conn| {
        conn.query_row(
            "SELECT fence_generation FROM d5_fences
             WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3",
            params![
                scope.predecessor_key,
                scope.agent,
                u64_to_i64(scope.incarnation)?
            ],
            |row| row.get::<_, i64>(0),
        )
        .optional()
    })?;
    generation
        .map(i64_to_u64)
        .transpose()
        .map(|value| value.unwrap_or(0))
}

pub fn envelope_mark_pending(
    store: &MidStore,
    scope: &EnvelopeScope,
    boot_id: &str,
    ingress_sequence: u64,
) -> Result<(), D5StoreError> {
    with_d5_txn(store, |conn| {
        let prior = envelope_slot_sequence(conn, scope)?;
        if prior.is_some_and(|prior| prior > ingress_sequence) {
            return Ok(Err(D5StoreError::NewerUnusable));
        }
        conn.execute(
            "INSERT INTO d5_envelope_slots (
                predecessor_key,agent,lineage_id,incarnation,state,boot_id,
                ingress_sequence,record_json,unusable_reason
             ) VALUES (?1,?2,?3,?4,'newer_unusable',?5,?6,NULL,'pending')
             ON CONFLICT(predecessor_key,agent,lineage_id,incarnation) DO UPDATE SET
                state='newer_unusable',boot_id=excluded.boot_id,
                ingress_sequence=excluded.ingress_sequence,unusable_reason='pending'",
            envelope_scope_params(scope, boot_id, ingress_sequence)?,
        )?;
        conn.execute(
            "INSERT INTO d5_envelope_pending (
                predecessor_key,agent,lineage_id,incarnation,boot_id,ingress_sequence
             ) VALUES (?1,?2,?3,?4,?5,?6)
             ON CONFLICT(predecessor_key,agent,lineage_id,incarnation) DO UPDATE SET
                boot_id=excluded.boot_id,ingress_sequence=excluded.ingress_sequence",
            envelope_scope_params(scope, boot_id, ingress_sequence)?,
        )?;
        Ok(Ok(()))
    })?
}

pub fn envelope_record(store: &MidStore, record: &EnvelopeRecord) -> Result<(), D5StoreError> {
    if record.schema_version != 1 || record.kind != EnvelopeKind::ManagedNormal {
        return Err(D5StoreError::InvalidInput(
            "only schema-1 managed normal committed sends are envelope evidence".to_owned(),
        ));
    }
    let record_json = serde_json::to_string(record)
        .map_err(|error| D5StoreError::PersistenceFailed(error.to_string()))?;
    with_d5_txn(store, |conn| {
        if pending_marker(conn, &record.scope)?
            != Some((record.gateway_boot_id.clone(), record.ingress_sequence))
        {
            return Ok(Err(D5StoreError::NewerUnusable));
        }
        let changed = conn.execute(
            "UPDATE d5_envelope_slots SET state='available',record_json=?7,unusable_reason=NULL
             WHERE predecessor_key=?1 AND agent=?2 AND lineage_id=?3 AND incarnation=?4
               AND boot_id=?5 AND ingress_sequence=?6",
            params![
                record.scope.predecessor_key,
                record.scope.agent,
                record.scope.lineage_id,
                u64_to_i64(record.scope.incarnation)?,
                record.gateway_boot_id,
                u64_to_i64(record.ingress_sequence)?,
                record_json,
            ],
        )?;
        Ok(if changed == 1 {
            Ok(())
        } else {
            Err(D5StoreError::NewerUnusable)
        })
    })?
}

pub fn envelope_clear(
    store: &MidStore,
    scope: &EnvelopeScope,
    boot_id: &str,
    ingress_sequence: u64,
) -> Result<(), D5StoreError> {
    with_d5_txn(store, |conn| {
        if pending_marker(conn, scope)? != Some((boot_id.to_owned(), ingress_sequence)) {
            return Ok(Err(D5StoreError::NewerUnusable));
        }
        let available: Option<String> = conn
            .query_row(
                "SELECT state FROM d5_envelope_slots
                 WHERE predecessor_key=?1 AND agent=?2 AND lineage_id=?3 AND incarnation=?4
                   AND boot_id=?5 AND ingress_sequence=?6",
                params![
                    scope.predecessor_key,
                    scope.agent,
                    scope.lineage_id,
                    u64_to_i64(scope.incarnation)?,
                    boot_id,
                    u64_to_i64(ingress_sequence)?
                ],
                |row| row.get(0),
            )
            .optional()?;
        if available.as_deref() != Some("available") {
            return Ok(Err(D5StoreError::NewerUnusable));
        }
        let changed = conn.execute(
            "DELETE FROM d5_envelope_pending
             WHERE predecessor_key=?1 AND agent=?2 AND lineage_id=?3 AND incarnation=?4
               AND boot_id=?5 AND ingress_sequence=?6",
            params![
                scope.predecessor_key,
                scope.agent,
                scope.lineage_id,
                u64_to_i64(scope.incarnation)?,
                boot_id,
                u64_to_i64(ingress_sequence)?
            ],
        )?;
        Ok(if changed == 1 {
            Ok(())
        } else {
            Err(D5StoreError::NewerUnusable)
        })
    })?
}

pub fn load_latest_envelope(
    store: &MidStore,
    scope: &EnvelopeScope,
) -> Result<Option<EnvelopeRecord>, D5StoreError> {
    let row = with_d5_txn(store, |conn| {
        let pending: i64 = conn.query_row(
            "SELECT COUNT(*) FROM d5_envelope_pending
             WHERE predecessor_key=?1 AND agent=?2 AND lineage_id=?3 AND incarnation=?4",
            envelope_scope_key(scope)?,
            |row| row.get(0),
        )?;
        if pending != 0 {
            return Ok(Err(D5StoreError::NewerUnusable));
        }
        let slot = conn
            .query_row(
                "SELECT state,record_json FROM d5_envelope_slots
                 WHERE predecessor_key=?1 AND agent=?2 AND lineage_id=?3 AND incarnation=?4",
                envelope_scope_key(scope)?,
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?)),
            )
            .optional()?;
        let Some((state, record)) = slot else {
            return Ok(Ok(None));
        };
        if state != "available" {
            return Ok(Err(D5StoreError::NewerUnusable));
        }
        Ok(Ok(record))
    })??;
    row.map(|json| {
        serde_json::from_str(&json)
            .map_err(|error| D5StoreError::PersistenceFailed(error.to_string()))
    })
    .transpose()
}

pub fn acquire_send_authority(
    store: &MidStore,
    key: &AttemptKey,
    receipt_id: &str,
    alias_attempt_id: &str,
    retry_id: &str,
) -> Result<SendAuthority, D5StoreError> {
    with_d5_txn(store, |conn| {
        let attempt = conn
            .query_row(
                "SELECT receipt_id,send_state FROM d5_attempts
                 WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3 AND attempt_id=?4",
                params![
                    key.predecessor_key,
                    key.agent,
                    u64_to_i64(key.incarnation)?,
                    key.attempt_id
                ],
                |row| Ok((row.get::<_, Option<String>>(0)?, row.get::<_, String>(1)?)),
            )
            .optional()?;
        let Some((stored_receipt, send_state)) = attempt else {
            return Ok(Err(D5StoreError::Unknown));
        };
        if stored_receipt.as_deref() != Some(receipt_id) {
            return Ok(Err(D5StoreError::SealMaterialMismatch));
        }
        if send_state != "open" {
            return Ok(Err(D5StoreError::SendRevoked));
        }
        let alias_open = conn
            .query_row(
                "SELECT is_open FROM d5_attempt_aliases
                 WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3 AND alias_attempt_id=?4",
                params![
                    key.predecessor_key,
                    key.agent,
                    u64_to_i64(key.incarnation)?,
                    alias_attempt_id
                ],
                |row| row.get::<_, i64>(0),
            )
            .optional()?;
        if alias_open != Some(1) {
            return Ok(Err(D5StoreError::Unknown));
        }
        let inserted = conn.execute(
            "INSERT INTO d5_send_retries (
                predecessor_key,agent,incarnation,attempt_id,retry_id,in_flight,may_have_replied
             ) VALUES (?1,?2,?3,?4,?5,1,1)
             ON CONFLICT(predecessor_key,agent,incarnation,attempt_id,retry_id) DO NOTHING",
            params![
                key.predecessor_key,
                key.agent,
                u64_to_i64(key.incarnation)?,
                key.attempt_id,
                retry_id
            ],
        )?;
        if inserted != 1 {
            return Ok(Err(D5StoreError::RetryInFlight));
        }
        conn.execute(
            "UPDATE d5_attempt_aliases SET may_have_replied=1
             WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3 AND alias_attempt_id=?4",
            params![
                key.predecessor_key,
                key.agent,
                u64_to_i64(key.incarnation)?,
                alias_attempt_id
            ],
        )?;
        conn.execute(
            "UPDATE d5_attempts SET may_have_replied=1
             WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3 AND attempt_id=?4",
            params![
                key.predecessor_key,
                key.agent,
                u64_to_i64(key.incarnation)?,
                key.attempt_id
            ],
        )?;
        Ok(Ok(SendAuthority {
            receipt_id: receipt_id.to_owned(),
            alias_attempt_id: alias_attempt_id.to_owned(),
            retry_id: retry_id.to_owned(),
        }))
    })?
}

pub fn close_alias(
    store: &MidStore,
    key: &AttemptKey,
    alias_attempt_id: &str,
) -> Result<(), D5StoreError> {
    with_d5_txn(store, |conn| {
        let may = conn
            .query_row(
                "SELECT may_have_replied FROM d5_attempt_aliases
                 WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3 AND alias_attempt_id=?4",
                params![
                    key.predecessor_key,
                    key.agent,
                    u64_to_i64(key.incarnation)?,
                    alias_attempt_id
                ],
                |row| row.get::<_, i64>(0),
            )
            .optional()?;
        match may {
            None => Ok(Err(D5StoreError::Unknown)),
            Some(1) => Ok(Err(D5StoreError::MayHaveReplied)),
            Some(_) => {
                conn.execute(
                    "UPDATE d5_attempt_aliases SET is_open=0
                     WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3 AND alias_attempt_id=?4",
                    params![key.predecessor_key, key.agent, u64_to_i64(key.incarnation)?, alias_attempt_id],
                )?;
                Ok(Ok(()))
            }
        }
    })?
}

pub fn complete_send_retry(
    store: &MidStore,
    key: &AttemptKey,
    retry_id: &str,
) -> Result<(), D5StoreError> {
    let changed = with_d5_txn(store, |conn| {
        conn.execute(
            "UPDATE d5_send_retries SET in_flight=0
             WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3 AND attempt_id=?4 AND retry_id=?5",
            params![key.predecessor_key, key.agent, u64_to_i64(key.incarnation)?, key.attempt_id, retry_id],
        )
    })?;
    if changed == 1 {
        Ok(())
    } else {
        Err(D5StoreError::Unknown)
    }
}

/// Durably block new sends at RELEASE_INTENT, then finalize NEVER_SEND. If the
/// second commit is interrupted, retry reuses both stored identities and finishes
/// the transition before returning a proof.
pub fn revoke_to_never_send(
    store: &MidStore,
    key: &AttemptKey,
    receipt_id: &str,
) -> Result<NeverSendAuthorization, D5StoreError> {
    let mut generated_release = [0_u8; 16];
    let mut generated_revocation = [0_u8; 16];
    rand::thread_rng().fill_bytes(&mut generated_release);
    rand::thread_rng().fill_bytes(&mut generated_revocation);
    let generated_release = hex_bytes(&generated_release);
    let generated_revocation = hex_bytes(&generated_revocation);

    let intent = with_d5_txn(store, |conn| {
        let row = conn
            .query_row(
                "SELECT receipt_id,send_state,release_attempt_id,revocation_id,allocation_id
                 FROM d5_attempts
                 WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3 AND attempt_id=?4",
                params![
                    key.predecessor_key,
                    key.agent,
                    u64_to_i64(key.incarnation)?,
                    key.attempt_id
                ],
                |row| {
                    Ok((
                        row.get::<_, Option<String>>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, Option<String>>(2)?,
                        row.get::<_, Option<String>>(3)?,
                        row.get::<_, String>(4)?,
                    ))
                },
            )
            .optional()?;
        let Some((stored_receipt, send_state, stored_release, stored_revocation, allocation_id)) =
            row
        else {
            return Ok(Err(D5StoreError::Unknown));
        };
        if stored_receipt.as_deref() != Some(receipt_id) {
            return Ok(Err(D5StoreError::SealMaterialMismatch));
        }
        let canonical_attempt_id: String = conn.query_row(
            "SELECT canonical_attempt_id FROM d5_allocations WHERE allocation_id=?1",
            params![allocation_id],
            |row| row.get(0),
        )?;

        let open_aliases: i64 = conn.query_row(
            "SELECT COUNT(*) FROM d5_attempt_aliases
             WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3
               AND canonical_attempt_id=?4 AND is_open=1",
            params![
                key.predecessor_key,
                key.agent,
                u64_to_i64(key.incarnation)?,
                canonical_attempt_id
            ],
            |row| row.get(0),
        )?;
        if open_aliases != 0 {
            return Ok(Err(D5StoreError::AliasOpen));
        }
        let in_flight: i64 = conn.query_row(
            "SELECT COUNT(*) FROM d5_send_retries
             WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3 AND in_flight=1
               AND attempt_id IN (
                   SELECT attempt_id FROM d5_attempts
                   WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3 AND allocation_id=?4
               )",
            params![
                key.predecessor_key,
                key.agent,
                u64_to_i64(key.incarnation)?,
                allocation_id
            ],
            |row| row.get(0),
        )?;
        if in_flight != 0 {
            return Ok(Err(D5StoreError::RetryInFlight));
        }
        let may: i64 = conn.query_row(
            "SELECT COUNT(*) FROM d5_attempt_aliases
             WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3
               AND canonical_attempt_id=?4 AND may_have_replied=1",
            params![
                key.predecessor_key,
                key.agent,
                u64_to_i64(key.incarnation)?,
                canonical_attempt_id
            ],
            |row| row.get(0),
        )?;
        if may != 0 {
            return Ok(Err(D5StoreError::MayHaveReplied));
        }

        let release = stored_release.unwrap_or_else(|| generated_release.clone());
        let revocation = stored_revocation.unwrap_or_else(|| generated_revocation.clone());
        if send_state == "open" {
            conn.execute(
                "UPDATE d5_attempts SET send_state='release_intent',release_attempt_id=?5,revocation_id=?6
                 WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3 AND attempt_id=?4 AND send_state='open'",
                params![key.predecessor_key, key.agent, u64_to_i64(key.incarnation)?, key.attempt_id, release, revocation],
            )?;
        } else if send_state != "release_intent" && send_state != "never_send" {
            return Ok(Err(D5StoreError::Unknown));
        }
        Ok(Ok((
            release,
            revocation,
            canonical_attempt_id,
            allocation_id,
        )))
    })??;

    with_d5_txn(store, |conn| {
        conn.execute(
            "UPDATE d5_attempts SET send_state='never_send'
             WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3 AND attempt_id=?4
               AND send_state='release_intent'",
            params![
                key.predecessor_key,
                key.agent,
                u64_to_i64(key.incarnation)?,
                key.attempt_id
            ],
        )
    })?;

    let aliases = with_d5_txn(store, |conn| {
        let mut statement = conn.prepare(
            "SELECT alias_attempt_id FROM d5_attempt_aliases
             WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3 AND canonical_attempt_id=?4
             ORDER BY alias_attempt_id",
        )?;
        let rows = statement
            .query_map(
                params![
                    key.predecessor_key,
                    key.agent,
                    u64_to_i64(key.incarnation)?,
                    &intent.2
                ],
                |row| row.get::<_, String>(0),
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    })?;
    let retries = with_d5_txn(store, |conn| {
        let mut statement = conn.prepare(
            "SELECT retry_id FROM d5_send_retries
             WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3
               AND attempt_id IN (
                   SELECT attempt_id FROM d5_attempts
                   WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3 AND allocation_id=?4
               )
             ORDER BY retry_id",
        )?;
        let rows = statement
            .query_map(
                params![
                    key.predecessor_key,
                    key.agent,
                    u64_to_i64(key.incarnation)?,
                    &intent.3
                ],
                |row| row.get::<_, String>(0),
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    })?;
    Ok(NeverSendAuthorization {
        release_attempt_id: intent.0,
        proof: NeverSendProof {
            receipt_id: receipt_id.to_owned(),
            incarnation: key.incarnation,
            aliases,
            retries,
            revocation_id: intent.1,
        },
    })
}

fn validate_attempt(attempt: &D5AttemptRecord) -> Result<(), D5StoreError> {
    if attempt.allocation.allocation_id.is_empty()
        || attempt.key.attempt_id.is_empty()
        || attempt.key.material_fingerprint.digest.is_empty()
    {
        return Err(D5StoreError::InvalidInput(
            "attempt, material and allocation identities must be nonempty".to_owned(),
        ));
    }
    if attempt.allocation.messages.windows(2).any(|messages| {
        messages[0].source_position >= messages[1].source_position
            || messages[0].ordinal >= messages[1].ordinal
    }) {
        return Err(D5StoreError::InvalidInput(
            "source positions and issued ordinals must be strictly increasing".to_owned(),
        ));
    }
    let mut mids = attempt
        .allocation
        .messages
        .iter()
        .map(|message| &message.mid)
        .collect::<Vec<_>>();
    mids.sort();
    if mids.windows(2).any(|mids| mids[0] == mids[1]) {
        return Err(D5StoreError::InvalidInput(
            "issued positional MIDs must be distinct".to_owned(),
        ));
    }
    Ok(())
}

fn envelope_slot_sequence(
    conn: &Connection,
    scope: &EnvelopeScope,
) -> rusqlite::Result<Option<u64>> {
    conn.query_row(
        "SELECT ingress_sequence FROM d5_envelope_slots
         WHERE predecessor_key=?1 AND agent=?2 AND lineage_id=?3 AND incarnation=?4",
        envelope_scope_key(scope)?,
        |row| i64_to_u64_sql(row.get(0)?),
    )
    .optional()
}

fn pending_marker(
    conn: &Connection,
    scope: &EnvelopeScope,
) -> rusqlite::Result<Option<(String, u64)>> {
    conn.query_row(
        "SELECT boot_id,ingress_sequence FROM d5_envelope_pending
         WHERE predecessor_key=?1 AND agent=?2 AND lineage_id=?3 AND incarnation=?4",
        envelope_scope_key(scope)?,
        |row| Ok((row.get(0)?, i64_to_u64_sql(row.get(1)?)?)),
    )
    .optional()
}

fn envelope_scope_key(scope: &EnvelopeScope) -> rusqlite::Result<[rusqlite::types::Value; 4]> {
    Ok([
        scope.predecessor_key.clone().into(),
        scope.agent.clone().into(),
        scope.lineage_id.clone().into(),
        u64_to_i64(scope.incarnation)?.into(),
    ])
}

fn envelope_scope_params(
    scope: &EnvelopeScope,
    boot_id: &str,
    sequence: u64,
) -> rusqlite::Result<[rusqlite::types::Value; 6]> {
    Ok([
        scope.predecessor_key.clone().into(),
        scope.agent.clone().into(),
        scope.lineage_id.clone().into(),
        u64_to_i64(scope.incarnation)?.into(),
        boot_id.to_owned().into(),
        u64_to_i64(sequence)?.into(),
    ])
}

fn u64_to_i64(value: u64) -> rusqlite::Result<i64> {
    i64::try_from(value).map_err(|_| {
        rusqlite::Error::ToSqlConversionFailure(Box::new(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("{value} exceeds SQLite INTEGER"),
        )))
    })
}

fn i64_to_u64(value: i64) -> Result<u64, D5StoreError> {
    u64::try_from(value).map_err(|_| D5StoreError::Unknown)
}

fn i64_to_u64_sql(value: i64) -> rusqlite::Result<u64> {
    u64::try_from(value).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(0, value))
}

fn bool_i64(value: bool) -> i64 {
    i64::from(value)
}

fn domain_sql(error: D5StoreError) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(error))
}

fn hex_bytes(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut result = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        result.push(HEX[(byte >> 4) as usize] as char);
        result.push(HEX[(byte & 0x0f) as usize] as char);
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::d5_protocol::ProvenanceTag;
    use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};
    use std::sync::Arc;

    fn store(label: &str) -> MidStore {
        let n = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir =
            std::env::temp_dir().join(format!("thalamus-d5-{label}-{}-{n}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let descriptor = StorageDescriptor {
            module_id: "thalamus".to_owned(),
            storage_namespace: "thalamus".to_owned(),
            isolation: Isolation::Module,
            backend: StorageBackend::Sqlite {
                path: dir.join("store.db").to_string_lossy().into_owned(),
            },
        };
        MidStore::from_shared(Arc::new(cortexkit_store::open_sqlite(&descriptor).unwrap())).unwrap()
    }

    fn fingerprint(digest: &str) -> MaterialFingerprint {
        MaterialFingerprint {
            digest: digest.to_owned(),
            normalization_version: 1,
            excluded_additions: vec![ProvenanceTag::Native],
        }
    }

    fn attempt(id: &str, allocation_id: &str) -> D5AttemptRecord {
        D5AttemptRecord {
            key: AttemptKey {
                predecessor_key: "p".to_owned(),
                agent: "agent".to_owned(),
                material_fingerprint: fingerprint("f"),
                attempt_id: id.to_owned(),
                incarnation: 1,
            },
            lineage_id: "lineage".to_owned(),
            ingress_ownership_id: "owner".to_owned(),
            allocation: PositionalAllocation {
                allocation_id: allocation_id.to_owned(),
                messages: vec![
                    PositionalIdentity {
                        source_position: 0,
                        mid: "ccm-7".to_owned(),
                        ordinal: 7,
                        source_digest: "same-text".to_owned(),
                    },
                    PositionalIdentity {
                        source_position: 1,
                        mid: "ccm-8".to_owned(),
                        ordinal: 8,
                        source_digest: "same-text".to_owned(),
                    },
                ],
            },
            admission_ticket: None,
            receipt_id: None,
            outcome: LocalAttemptOutcome::Unknown,
            may_have_replied: false,
            send_state: SendState::Open,
            alias_open: true,
            fence_generation: 4,
            created_at_ms: 10,
            updated_at_ms: 10,
        }
    }

    fn sealed_closed(id: &str) -> D5AttemptRecord {
        let mut attempt = attempt(id, "allocation");
        attempt.receipt_id = Some("receipt".to_owned());
        attempt.outcome = LocalAttemptOutcome::Sealed;
        attempt.alias_open = false;
        attempt
    }

    fn envelope_scope() -> EnvelopeScope {
        EnvelopeScope {
            predecessor_key: "p".to_owned(),
            agent: "agent".to_owned(),
            lineage_id: "lineage".to_owned(),
            incarnation: 1,
        }
    }

    fn envelope(sequence: u64) -> EnvelopeRecord {
        EnvelopeRecord {
            scope: envelope_scope(),
            schema_version: 1,
            envelope_id: format!("envelope-{sequence}"),
            request_id: format!("request-{sequence}"),
            request_sha256: format!("sha-{sequence}"),
            captured_at_ms: sequence as i64,
            model: "claude".to_owned(),
            system_bytes: b"system".to_vec(),
            tools_bytes: b"tools".to_vec(),
            geometry: EnvelopeGeometry {
                usable_soft: 167_000,
                usable_hard: 200_000,
                absolute_wall: None,
                derivation: "test".to_owned(),
                reserve_accounting: ReserveAccounting::NoneDeclared,
            },
            profile: "default".to_owned(),
            guidance_surface: "guidance".to_owned(),
            tool_surface: "tools".to_owned(),
            system_surface: "system".to_owned(),
            session_id: "session".to_owned(),
            gateway_boot_id: "boot".to_owned(),
            ingress_sequence: sequence,
            reserve_accounting: ReserveAccounting::NoneDeclared,
            kind: EnvelopeKind::ManagedNormal,
            forwarded_retry: sequence > 1,
        }
    }

    fn commit_envelope(store: &MidStore, record: &EnvelopeRecord) {
        envelope_mark_pending(
            store,
            &record.scope,
            &record.gateway_boot_id,
            record.ingress_sequence,
        )
        .unwrap();
        envelope_record(store, record).unwrap();
        envelope_clear(
            store,
            &record.scope,
            &record.gateway_boot_id,
            record.ingress_sequence,
        )
        .unwrap();
    }

    #[test]
    fn d5_same_f_aliases_reuse_positional_allocation() {
        let store = store("aliases");
        let first = persist_attempt(&store, &attempt("a1", "allocation")).unwrap();
        assert_ne!(
            first.allocation.messages[0].mid,
            first.allocation.messages[1].mid
        );
        assert_eq!(
            first.allocation.messages[0].source_digest,
            first.allocation.messages[1].source_digest
        );
        let alias = persist_attempt(&store, &attempt("a2", "allocation")).unwrap();
        assert_eq!(alias.allocation, first.allocation);

        let mut mismatch = attempt("loser", "different-allocation");
        mismatch.allocation.messages[0].mid = "ccm-900".to_owned();
        assert_eq!(
            persist_attempt(&store, &mismatch),
            Err(D5StoreError::SealMaterialMismatch)
        );
        let losing_rows: i64 = with_d5_txn(&store, |conn| {
            conn.query_row(
                "SELECT COUNT(*) FROM d5_attempts WHERE attempt_id='loser'",
                [],
                |row| row.get(0),
            )
        })
        .unwrap();
        assert_eq!(losing_rows, 0);

        let loaded = load_attempt(&store, &AttemptScope::from_key(&first.key))
            .unwrap()
            .unwrap();
        assert_eq!(loaded.allocation.messages[0].mid, "ccm-7");
        assert_eq!(
            current_fence_generation(&store, &AttemptScope::from_key(&first.key)).unwrap(),
            4
        );
    }

    #[test]
    fn d5_store_attempt_ingress_and_ticket_cuts_are_durable() {
        let store = store("attempt-cuts");
        let saved = persist_attempt(&store, &attempt("a1", "allocation")).unwrap();
        let ticket = AdmissionTicket {
            resolve_generation: 4,
            predecessor_key: "p".to_owned(),
            agent: "agent".to_owned(),
            incarnation: 1,
        };
        with_d5_txn(&store, |conn| {
            conn.execute_batch(
                "CREATE TRIGGER d5_test_fail_ticket
                 BEFORE UPDATE OF admission_ticket_json ON d5_attempts
                 BEGIN SELECT RAISE(FAIL, 'cut ticket'); END;",
            )
        })
        .unwrap();
        assert!(matches!(
            bind_ticket_cas(&store, &saved.key, &ticket),
            Err(D5StoreError::PersistenceFailed(_))
        ));
        assert!(load_attempt(&store, &AttemptScope::from_key(&saved.key))
            .unwrap()
            .unwrap()
            .admission_ticket
            .is_none());
        with_d5_txn(&store, |conn| {
            conn.execute_batch("DROP TRIGGER d5_test_fail_ticket;")
        })
        .unwrap();
        bind_ticket_cas(&store, &saved.key, &ticket).unwrap();
        bind_ticket_cas(&store, &saved.key, &ticket).unwrap();
        let mut other_ticket = ticket.clone();
        other_ticket.resolve_generation += 1;
        assert_eq!(
            bind_ticket_cas(&store, &saved.key, &other_ticket),
            Err(D5StoreError::TicketAlreadyBound)
        );

        let ownership = IngressOwnership {
            scope: AttemptScope::from_key(&saved.key),
            boot_id: "boot".to_owned(),
            watermark: 6,
            sequence_seen: 7,
            ownership_id: "owner-7".to_owned(),
            fence_generation: 9,
            acquired_at_ms: 20,
        };
        record_ingress_ownership(&store, &ownership).unwrap();
        assert_eq!(
            current_fence_generation(&store, &ownership.scope).unwrap(),
            9
        );
        let mut stale = ownership;
        stale.sequence_seen = 6;
        stale.ownership_id = "owner-6".to_owned();
        assert_eq!(
            record_ingress_ownership(&store, &stale),
            Err(D5StoreError::NewerUnusable)
        );
    }

    #[test]
    fn d5_release_revokes_cached_reply_permission() {
        let store = store("release");
        let saved = persist_attempt(&store, &sealed_closed("a1")).unwrap();
        let first = revoke_to_never_send(&store, &saved.key, "receipt").unwrap();
        let replay = revoke_to_never_send(&store, &saved.key, "receipt").unwrap();
        assert_eq!(first, replay);
        assert_eq!(first.proof.aliases, vec!["a1"]);
        assert_eq!(
            acquire_send_authority(&store, &saved.key, "receipt", "a1", "retry"),
            Err(D5StoreError::SendRevoked)
        );
        assert_eq!(
            load_attempt(&store, &AttemptScope::from_key(&saved.key))
                .unwrap()
                .unwrap()
                .send_state,
            SendState::NeverSend
        );
    }

    #[test]
    fn d5_release_trigger_requires_closed_never_replied_aliases() {
        let store = store("release-guards");
        let mut open = sealed_closed("a1");
        open.alias_open = true;
        let saved = persist_attempt(&store, &open).unwrap();
        assert_eq!(
            revoke_to_never_send(&store, &saved.key, "receipt"),
            Err(D5StoreError::AliasOpen)
        );
        close_alias(&store, &saved.key, "a1").unwrap();
        with_d5_txn(&store, |conn| {
            conn.execute(
                "INSERT INTO d5_send_retries VALUES ('p','agent',1,'a1','retry',1,0)",
                [],
            )?;
            Ok(())
        })
        .unwrap();
        assert_eq!(
            revoke_to_never_send(&store, &saved.key, "receipt"),
            Err(D5StoreError::RetryInFlight)
        );
    }

    #[test]
    fn d5_envelope_forwarded_retry_is_latest_normal() {
        let store = store("envelope-retry");
        commit_envelope(&store, &envelope(1));
        commit_envelope(&store, &envelope(2));
        let latest = load_latest_envelope(&store, &envelope_scope())
            .unwrap()
            .unwrap();
        assert_eq!(latest.ingress_sequence, 2);
        assert!(latest.forwarded_retry);
        let mut summary = envelope(3);
        summary.kind = EnvelopeKind::Summary;
        assert!(matches!(
            envelope_record(&store, &summary),
            Err(D5StoreError::InvalidInput(_))
        ));
    }

    #[test]
    fn d5_envelope_older_completion_cannot_overwrite() {
        let store = store("envelope-late-completion");
        commit_envelope(&store, &envelope(1));
        envelope_mark_pending(&store, &envelope_scope(), "boot", 3).unwrap();
        assert_eq!(
            envelope_record(&store, &envelope(2)),
            Err(D5StoreError::NewerUnusable)
        );
        envelope_record(&store, &envelope(3)).unwrap();
        envelope_clear(&store, &envelope_scope(), "boot", 3).unwrap();
        assert_eq!(
            load_latest_envelope(&store, &envelope_scope())
                .unwrap()
                .unwrap()
                .ingress_sequence,
            3
        );
    }

    #[test]
    fn d5_envelope_newer_unusable_refuses_old_evidence() {
        let store = store("envelope-newer");
        commit_envelope(&store, &envelope(1));
        envelope_mark_pending(&store, &envelope_scope(), "boot", 2).unwrap();
        assert_eq!(
            load_latest_envelope(&store, &envelope_scope()),
            Err(D5StoreError::NewerUnusable)
        );
    }

    #[test]
    fn d5_envelope_rollback_limits_are_honest() {
        let store = store("envelope-identity");
        commit_envelope(&store, &envelope(1));
        let mut foreign = envelope_scope();
        foreign.incarnation = 2;
        assert_eq!(load_latest_envelope(&store, &foreign).unwrap(), None);
        assert_eq!(
            load_latest_envelope(&store, &envelope_scope())
                .unwrap()
                .unwrap()
                .ingress_sequence,
            1
        );
    }

    #[test]
    fn d5_envelope_pending_marker_crash_tombstones_slot() {
        let store = store("envelope-cuts");
        commit_envelope(&store, &envelope(1));

        envelope_mark_pending(&store, &envelope_scope(), "boot", 2).unwrap();
        assert_eq!(
            load_latest_envelope(&store, &envelope_scope()),
            Err(D5StoreError::NewerUnusable)
        );
        envelope_record(&store, &envelope(2)).unwrap();
        assert_eq!(
            load_latest_envelope(&store, &envelope_scope()),
            Err(D5StoreError::NewerUnusable)
        );
        envelope_clear(&store, &envelope_scope(), "boot", 2).unwrap();
        assert_eq!(
            load_latest_envelope(&store, &envelope_scope())
                .unwrap()
                .unwrap()
                .ingress_sequence,
            2
        );

        with_d5_txn(&store, |conn| {
            conn.execute_batch(
                "CREATE TRIGGER d5_test_fail_pending
                 BEFORE INSERT ON d5_envelope_pending
                 BEGIN SELECT RAISE(FAIL, 'cut pending'); END;
                 CREATE TRIGGER d5_test_fail_pending_update
                 BEFORE UPDATE ON d5_envelope_pending
                 BEGIN SELECT RAISE(FAIL, 'cut pending'); END;",
            )
        })
        .unwrap();
        assert!(matches!(
            envelope_mark_pending(&store, &envelope_scope(), "boot", 3),
            Err(D5StoreError::PersistenceFailed(_))
        ));
        assert_eq!(
            load_latest_envelope(&store, &envelope_scope())
                .unwrap()
                .unwrap()
                .ingress_sequence,
            2
        );

        with_d5_txn(&store, |conn| {
            conn.execute_batch(
                "DROP TRIGGER d5_test_fail_pending;
                 DROP TRIGGER d5_test_fail_pending_update;",
            )
        })
        .unwrap();
        envelope_mark_pending(&store, &envelope_scope(), "boot", 3).unwrap();
        with_d5_txn(&store, |conn| {
            conn.execute_batch(
                "CREATE TRIGGER d5_test_fail_record
                 BEFORE UPDATE OF record_json ON d5_envelope_slots
                 BEGIN SELECT RAISE(FAIL, 'cut record'); END;",
            )
        })
        .unwrap();
        assert!(matches!(
            envelope_record(&store, &envelope(3)),
            Err(D5StoreError::PersistenceFailed(_))
        ));
        assert_eq!(
            load_latest_envelope(&store, &envelope_scope()),
            Err(D5StoreError::NewerUnusable)
        );
        with_d5_txn(&store, |conn| {
            conn.execute_batch("DROP TRIGGER d5_test_fail_record;")
        })
        .unwrap();
        envelope_record(&store, &envelope(3)).unwrap();

        with_d5_txn(&store, |conn| {
            conn.execute_batch(
                "CREATE TRIGGER d5_test_fail_clear
                 BEFORE DELETE ON d5_envelope_pending
                 BEGIN SELECT RAISE(FAIL, 'cut clear'); END;",
            )
        })
        .unwrap();
        assert!(matches!(
            envelope_clear(&store, &envelope_scope(), "boot", 3),
            Err(D5StoreError::PersistenceFailed(_))
        ));
        assert_eq!(
            load_latest_envelope(&store, &envelope_scope()),
            Err(D5StoreError::NewerUnusable)
        );
        with_d5_txn(&store, |conn| {
            conn.execute_batch("DROP TRIGGER d5_test_fail_clear;")
        })
        .unwrap();
        envelope_clear(&store, &envelope_scope(), "boot", 3).unwrap();
        assert_eq!(
            load_latest_envelope(&store, &envelope_scope())
                .unwrap()
                .unwrap()
                .ingress_sequence,
            3
        );
    }
}
