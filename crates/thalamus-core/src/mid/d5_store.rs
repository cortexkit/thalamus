//! Durable gateway-owned D5 state in the module's leased SQLite store.
//!
//! This is the only D5 schema owner in core. All writes run through
//! [`with_d5_txn`], which delegates to the same lease-guarded transaction path as
//! the MID allocator; there is no second writer or test-only connection surface.

use crate::d5_protocol::{
    AdmissionTicket, AttemptId, AttemptKey, AttemptOutcome, Digest, LineageEdge,
    MaterialFingerprint, NeverSendProof, OwnershipId, ReceiptId, ReceiptState, ReceiptV1,
    RetryIdentity,
};
use crate::mid::store::MidStore;
use cortexkit_store::{Migration, SqliteStore, StoreError};
use rand::RngCore;
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use std::fmt;

const D5_NAMESPACE: &str = "d5_gateway";

const D5_MIGRATIONS: &[Migration] = &[
    Migration {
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
    },
    Migration {
        version: 2,
        statements: "
            ALTER TABLE d5_allocations ADD COLUMN admission_ticket_json TEXT;
            ALTER TABLE d5_allocations ADD COLUMN attempt_outcome_json TEXT;
            ALTER TABLE d5_allocations ADD COLUMN redeemed_edge_json TEXT;
            ALTER TABLE d5_allocations ADD COLUMN outstanding_json TEXT;
            ALTER TABLE d5_allocations ADD COLUMN send_state TEXT NOT NULL DEFAULT 'open';
            ALTER TABLE d5_allocations ADD COLUMN may_have_replied INTEGER NOT NULL DEFAULT 0;
            ALTER TABLE d5_allocations ADD COLUMN release_attempt_id TEXT;
            ALTER TABLE d5_allocations ADD COLUMN revocation_id TEXT;
            ALTER TABLE d5_allocations ADD COLUMN fence_generation INTEGER NOT NULL DEFAULT 0;
            ALTER TABLE d5_allocations ADD COLUMN updated_at_ms INTEGER NOT NULL DEFAULT 0;
            CREATE TABLE d5_ingress_boots (
                predecessor_key TEXT NOT NULL,
                agent TEXT NOT NULL,
                incarnation INTEGER NOT NULL,
                boot_id TEXT NOT NULL,
                boot_epoch INTEGER NOT NULL,
                durable_watermark INTEGER NOT NULL,
                PRIMARY KEY(predecessor_key,agent,incarnation)
            );
            ALTER TABLE d5_envelope_slots ADD COLUMN boot_epoch INTEGER NOT NULL DEFAULT 0;
            ALTER TABLE d5_envelope_slots ADD COLUMN request_id TEXT;
            ALTER TABLE d5_envelope_slots ADD COLUMN request_sha256 TEXT;
            ALTER TABLE d5_envelope_pending ADD COLUMN boot_epoch INTEGER NOT NULL DEFAULT 0;
            ALTER TABLE d5_envelope_pending ADD COLUMN request_id TEXT;
            ALTER TABLE d5_envelope_pending ADD COLUMN request_sha256 TEXT;
        ",
    },
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum D5StoreError {
    SealMaterialMismatch,
    SendRevoked,
    AliasOpen,
    RetryInFlight,
    NewerUnusable,
    CausalConflict,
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
            Self::CausalConflict => {
                formatter.write_str("causal identity conflicts with durable state")
            }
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

impl From<serde_json::Error> for D5StoreError {
    fn from(error: serde_json::Error) -> Self {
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
            predecessor_key: key.predecessor_key.to_string(),
            agent: key.agent.to_string(),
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
    pub attempt_outcome: Option<AttemptOutcome>,
    pub redeemed_edge: Option<LineageEdge>,
    pub outstanding_carry: Option<OutstandingCarry>,
    pub aliases: Vec<AttemptId>,
    pub may_have_replied: bool,
    pub send_state: SendState,
    pub alias_open: bool,
    pub fence_generation: u64,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OutstandingCarry {
    pub receipt_id: ReceiptId,
    pub manifest_digest: Digest,
    pub edge: LineageEdge,
    pub discharged: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SendAuthority {
    pub receipt: ReceiptV1,
    pub admission_ticket: AdmissionTicket,
    pub material_fingerprint: MaterialFingerprint,
    pub alias_attempt_id: AttemptId,
    pub retry_id: RetryIdentity,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NeverSendAuthorization {
    pub release_attempt_id: crate::d5_protocol::ReleaseAttemptId,
    pub proof: NeverSendProof,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IngressBootRegistration {
    pub boot_id: String,
    pub boot_epoch: u64,
    pub durable_watermark: u64,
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnvelopeScope {
    pub predecessor_key: crate::d5_protocol::SessionKey,
    pub agent: crate::d5_protocol::AgentId,
    pub lineage_id: crate::d5_protocol::LineageId,
    pub incarnation: u64,
}

impl EnvelopeScope {
    pub fn from_record(record: &crate::d5_protocol::EnvelopeRecordV1) -> Self {
        Self {
            predecessor_key: record.predecessor_key.clone(),
            agent: record.agent.clone(),
            lineage_id: record.lineage_id.clone(),
            incarnation: record.incarnation,
        }
    }
}

pub type EnvelopeRecord = crate::d5_protocol::EnvelopeRecordV1;
pub type EnvelopeGeometry = crate::d5_protocol::GeometryV1;
pub type ReserveAccounting = crate::d5_protocol::ReserveAccounting;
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

fn with_domain_txn<T>(
    store: &MidStore,
    operation: impl FnOnce(&Transaction<'_>) -> Result<T, D5StoreError>,
) -> Result<T, D5StoreError> {
    with_d5_txn(store, |transaction| {
        transaction.execute_batch("SAVEPOINT d5_domain_operation")?;
        match operation(transaction) {
            Ok(value) => {
                transaction.execute_batch("RELEASE d5_domain_operation")?;
                Ok(Ok(value))
            }
            Err(error) => {
                transaction.execute_batch(
                    "ROLLBACK TO d5_domain_operation; RELEASE d5_domain_operation",
                )?;
                Ok(Err(error))
            }
        }
    })?
}

fn validate_authoritative_allocation(
    connection: &Connection,
    predecessor_key: &str,
    allocation: &PositionalAllocation,
) -> Result<(), D5StoreError> {
    #[derive(Deserialize)]
    struct IssuedPin {
        ordinal: u64,
        identity_fp: Option<String>,
    }
    let row: Option<(String, i64)> = connection
        .query_row(
            "SELECT pins_json,next_ordinal FROM mid_sidecar WHERE session_id=?1",
            params![predecessor_key],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let Some((pins_json, next_ordinal)) = row else {
        return Err(D5StoreError::InvalidInput(
            "positional allocation has no authoritative MID sidecar".to_owned(),
        ));
    };
    let next_ordinal = i64_to_u64(next_ordinal)?;
    let pins: Vec<IssuedPin> = serde_json::from_str(&pins_json)?;
    for identity in &allocation.messages {
        let pin = pins.get(identity.source_position as usize).ok_or_else(|| {
            D5StoreError::InvalidInput("MID source position was not issued".to_owned())
        })?;
        if pin.ordinal != identity.ordinal
            || identity.ordinal >= next_ordinal
            || identity.mid != crate::mid::mid_for_ordinal(identity.ordinal)
            || pin.identity_fp.as_deref() != Some(identity.source_digest.as_str())
        {
            return Err(D5StoreError::InvalidInput(
                "positional identity does not match authoritative MID issuance".to_owned(),
            ));
        }
    }
    Ok(())
}

/// Persist a newly observed attempt before ticket sampling. The positional
/// allocation is accepted only when every MID is already authoritative in the
/// shared MID sidecar. Mutable authority fields must start empty.
pub fn persist_attempt(
    store: &MidStore,
    attempt: &D5AttemptRecord,
) -> Result<D5AttemptRecord, D5StoreError> {
    validate_attempt(attempt)?;
    if attempt.admission_ticket.is_some()
        || attempt.receipt_id.is_some()
        || attempt.outcome != LocalAttemptOutcome::Unknown
        || attempt.attempt_outcome.is_some()
        || attempt.redeemed_edge.is_some()
        || attempt.outstanding_carry.is_some()
        || attempt.may_have_replied
        || attempt.send_state != SendState::Open
    {
        return Err(D5StoreError::InvalidInput(
            "new attempts cannot carry ticket, terminal, receipt, or send authority".to_owned(),
        ));
    }
    let material_json = serde_json::to_string(&attempt.key.material_fingerprint)?;
    let allocation_json = serde_json::to_string(&attempt.allocation)?;
    let scope = AttemptScope::from_key(&attempt.key);

    with_domain_txn(store, |conn| {
        validate_authoritative_allocation(conn, &scope.predecessor_key, &attempt.allocation)?;

        let existing_attempt: Option<(String, String)> = conn
            .query_row(
                "SELECT material_json,allocation_id FROM d5_attempts
                 WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3 AND attempt_id=?4",
                params![
                    scope.predecessor_key,
                    scope.agent,
                    u64_to_i64(scope.incarnation)?,
                    attempt.key.attempt_id
                ],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        if let Some((existing_material, existing_allocation)) = existing_attempt {
            if existing_material != material_json
                || existing_allocation != attempt.allocation.allocation_id
            {
                return Err(D5StoreError::SealMaterialMismatch);
            }
            return Ok(());
        }

        let allocation: Option<(String, String, String, String)> = conn
            .query_row(
                "SELECT allocation_id,canonical_attempt_id,allocation_json,send_state
                 FROM d5_allocations
                 WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3 AND material_json=?4",
                params![
                    scope.predecessor_key,
                    scope.agent,
                    u64_to_i64(scope.incarnation)?,
                    material_json
                ],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .optional()?;
        let canonical_attempt_id = if let Some((allocation_id, canonical, existing, state)) =
            allocation
        {
            if state != "open" {
                return Err(D5StoreError::SendRevoked);
            }
            if existing != allocation_json || allocation_id != attempt.allocation.allocation_id {
                return Err(D5StoreError::SealMaterialMismatch);
            }
            canonical
        } else {
            conn.execute(
                "INSERT INTO d5_allocations(
                    predecessor_key,agent,incarnation,material_json,allocation_id,
                    canonical_attempt_id,allocation_json,created_at_ms,send_state,
                    may_have_replied,fence_generation,updated_at_ms)
                 VALUES(?1,?2,?3,?4,?5,?6,?7,?8,'open',0,?9,?10)",
                params![
                    scope.predecessor_key,
                    scope.agent,
                    u64_to_i64(scope.incarnation)?,
                    material_json,
                    attempt.allocation.allocation_id,
                    attempt.key.attempt_id,
                    allocation_json,
                    attempt.created_at_ms,
                    u64_to_i64(attempt.fence_generation)?,
                    attempt.updated_at_ms
                ],
            )?;
            attempt.key.attempt_id.to_string()
        };

        conn.execute(
            "INSERT INTO d5_attempts(
                predecessor_key,agent,incarnation,attempt_id,material_json,lineage_id,
                ingress_ownership_id,allocation_id,admission_ticket_json,receipt_id,outcome,
                may_have_replied,send_state,release_attempt_id,revocation_id,
                fence_generation,created_at_ms,updated_at_ms)
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8,NULL,NULL,'unknown',0,'open',NULL,NULL,?9,?10,?11)",
            params![
                scope.predecessor_key,
                scope.agent,
                u64_to_i64(scope.incarnation)?,
                attempt.key.attempt_id,
                material_json,
                attempt.lineage_id,
                attempt.ingress_ownership_id,
                attempt.allocation.allocation_id,
                u64_to_i64(attempt.fence_generation)?,
                attempt.created_at_ms,
                attempt.updated_at_ms
            ],
        )?;
        conn.execute(
            "INSERT INTO d5_attempt_aliases(
                predecessor_key,agent,incarnation,canonical_attempt_id,alias_attempt_id,is_open,may_have_replied)
             VALUES(?1,?2,?3,?4,?5,?6,0)",
            params![scope.predecessor_key,scope.agent,u64_to_i64(scope.incarnation)?,canonical_attempt_id,
                attempt.key.attempt_id,bool_i64(attempt.alias_open)],
        )?;
        conn.execute(
            "INSERT INTO d5_fences(predecessor_key,agent,incarnation,fence_generation)
             VALUES(?1,?2,?3,?4)
             ON CONFLICT(predecessor_key,agent,incarnation) DO UPDATE SET
               fence_generation=MAX(fence_generation,excluded.fence_generation)",
            params![
                scope.predecessor_key,
                scope.agent,
                u64_to_i64(scope.incarnation)?,
                u64_to_i64(attempt.fence_generation)?
            ],
        )?;
        Ok(())
    })?;
    load_attempt_by_key(store, &attempt.key)?.ok_or(D5StoreError::Unknown)
}

/// Load the recovery-relevant attempt for an exact scope. A bound group is
/// preferred over newer unbound aliases, and terminal/outstanding state remains visible.
pub fn load_attempt(
    store: &MidStore,
    scope: &AttemptScope,
) -> Result<Option<D5AttemptRecord>, D5StoreError> {
    let selected = with_d5_txn(store, |conn| {
        conn.query_row(
            "SELECT canonical_attempt_id,material_json FROM d5_allocations
             WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3
             ORDER BY (admission_ticket_json IS NOT NULL) DESC,updated_at_ms DESC,
                      canonical_attempt_id ASC LIMIT 1",
            params![
                scope.predecessor_key,
                scope.agent,
                u64_to_i64(scope.incarnation)?
            ],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
        )
        .optional()
    })?;
    let Some((attempt_id, material_json)) = selected else {
        return Ok(None);
    };
    let key = AttemptKey {
        predecessor_key: crate::d5_protocol::SessionKey::new(scope.predecessor_key.clone())
            .map_err(|error| D5StoreError::InvalidInput(error.to_string()))?,
        agent: crate::d5_protocol::AgentId::new(scope.agent.clone())
            .map_err(|error| D5StoreError::InvalidInput(error.to_string()))?,
        material_fingerprint: serde_json::from_str(&material_json)?,
        attempt_id: AttemptId::new(attempt_id)
            .map_err(|error| D5StoreError::InvalidInput(error.to_string()))?,
        incarnation: scope.incarnation,
    };
    load_attempt_by_key(store, &key)
}

pub fn load_recovery_attempts(
    store: &MidStore,
    scope: &AttemptScope,
) -> Result<Vec<D5AttemptRecord>, D5StoreError> {
    let keys = with_d5_txn(store, |conn| {
        let mut statement = conn.prepare(
            "SELECT attempt_id,material_json FROM d5_attempts
             WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3
             ORDER BY updated_at_ms,attempt_id",
        )?;
        let rows = statement
            .query_map(
                params![
                    scope.predecessor_key,
                    scope.agent,
                    u64_to_i64(scope.incarnation)?
                ],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    })?;
    keys.into_iter()
        .map(|(attempt_id, material_json)| {
            let key = AttemptKey {
                predecessor_key: crate::d5_protocol::SessionKey::new(scope.predecessor_key.clone())
                    .map_err(|error| D5StoreError::InvalidInput(error.to_string()))?,
                agent: crate::d5_protocol::AgentId::new(scope.agent.clone())
                    .map_err(|error| D5StoreError::InvalidInput(error.to_string()))?,
                material_fingerprint: serde_json::from_str(&material_json)?,
                attempt_id: AttemptId::new(attempt_id)
                    .map_err(|error| D5StoreError::InvalidInput(error.to_string()))?,
                incarnation: scope.incarnation,
            };
            load_attempt_by_key(store, &key)?.ok_or(D5StoreError::Unknown)
        })
        .collect()
}

pub fn load_attempt_by_key(
    store: &MidStore,
    key: &AttemptKey,
) -> Result<Option<D5AttemptRecord>, D5StoreError> {
    with_domain_txn(store, |conn| {
        let row = conn
            .query_row(
                "SELECT a.material_json,a.lineage_id,a.ingress_ownership_id,a.allocation_id,
                    g.admission_ticket_json,a.receipt_id,a.outcome,g.may_have_replied,g.send_state,
                    MAX(a.fence_generation,g.fence_generation),a.created_at_ms,
                    MAX(a.updated_at_ms,g.updated_at_ms),g.allocation_json,
                    g.attempt_outcome_json,g.redeemed_edge_json,g.outstanding_json,
                    aa.is_open
             FROM d5_attempts a
             JOIN d5_allocations g ON g.allocation_id=a.allocation_id
             JOIN d5_attempt_aliases aa ON aa.predecessor_key=a.predecessor_key
                AND aa.agent=a.agent AND aa.incarnation=a.incarnation
                AND aa.alias_attempt_id=a.attempt_id
             WHERE a.predecessor_key=?1 AND a.agent=?2 AND a.incarnation=?3 AND a.attempt_id=?4",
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
                        row.get::<_, String>(12)?,
                        row.get::<_, Option<String>>(13)?,
                        row.get::<_, Option<String>>(14)?,
                        row.get::<_, Option<String>>(15)?,
                        row.get::<_, i64>(16)?,
                    ))
                },
            )
            .optional()?;
        let Some((
            material_json,
            lineage_id,
            ingress_ownership_id,
            _allocation_id,
            ticket_json,
            legacy_receipt,
            legacy_outcome,
            may,
            send_state,
            fence,
            created,
            updated,
            allocation_json,
            outcome_json,
            edge_json,
            outstanding_json,
            alias_open,
        )) = row
        else {
            return Ok(None);
        };
        let material_fingerprint: MaterialFingerprint =
            serde_json::from_str(&material_json).map_err(json_sql)?;
        if material_fingerprint != key.material_fingerprint {
            return Err(D5StoreError::SealMaterialMismatch);
        }
        let attempt_outcome: Option<AttemptOutcome> = outcome_json
            .map(|json| serde_json::from_str(&json).map_err(json_sql))
            .transpose()?;
        let receipt_id = match &attempt_outcome {
            Some(AttemptOutcome::Sealed { receipt }) => Some(receipt.receipt_id.to_string()),
            Some(AttemptOutcome::Redeemed { receipt_id, .. })
            | Some(AttemptOutcome::Released { receipt_id }) => Some(receipt_id.to_string()),
            _ => legacy_receipt,
        };
        let outcome = attempt_outcome.as_ref().map_or_else(
            || LocalAttemptOutcome::from_sql(&legacy_outcome),
            |outcome| {
                Ok(match outcome {
                    AttemptOutcome::Sealed { .. } => LocalAttemptOutcome::Sealed,
                    AttemptOutcome::Refused { .. } => LocalAttemptOutcome::Refused,
                    AttemptOutcome::Redeemed { .. } => LocalAttemptOutcome::Redeemed,
                    AttemptOutcome::Released { .. } => LocalAttemptOutcome::Released,
                })
            },
        )?;
        let aliases = {
            let mut statement = conn.prepare(
                "SELECT alias_attempt_id FROM d5_attempt_aliases
                 WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3
                   AND canonical_attempt_id=(SELECT canonical_attempt_id FROM d5_allocations WHERE allocation_id=?4)
                 ORDER BY alias_attempt_id",
            )?;
            let aliases = statement
                .query_map(
                    params![
                        key.predecessor_key,
                        key.agent,
                        u64_to_i64(key.incarnation)?,
                        _allocation_id
                    ],
                    |row| row.get::<_, String>(0),
                )?
                .map(|row| {
                    row.and_then(|value| {
                        AttemptId::new(value).map_err(|error| {
                            domain_sql(D5StoreError::InvalidInput(error.to_string()))
                        })
                    })
                })
                .collect::<rusqlite::Result<Vec<_>>>()?;
            aliases
        };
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
            allocation: serde_json::from_str(&allocation_json).map_err(json_sql)?,
            admission_ticket: ticket_json
                .map(|json| serde_json::from_str(&json).map_err(json_sql))
                .transpose()?,
            receipt_id,
            outcome,
            attempt_outcome,
            redeemed_edge: edge_json
                .map(|json| serde_json::from_str(&json).map_err(json_sql))
                .transpose()?,
            outstanding_carry: outstanding_json
                .map(|json| serde_json::from_str(&json).map_err(json_sql))
                .transpose()?,
            aliases,
            may_have_replied: may != 0,
            send_state: SendState::from_sql(&send_state)?,
            alias_open: alias_open != 0,
            fence_generation: i64_to_u64_sql(fence)?,
            created_at_ms: created,
            updated_at_ms: updated,
        }))
    })
}

/// Scope-matched durable compare-and-set for the canonical group's one ticket.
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
    let material_json = serde_json::to_string(&key.material_fingerprint)?;
    let ticket_json = serde_json::to_string(ticket)?;
    with_domain_txn(store, |conn| {
        let row: Option<(String, String)> = conn
            .query_row(
                "SELECT material_json,allocation_id FROM d5_attempts
             WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3 AND attempt_id=?4",
                params![
                    key.predecessor_key,
                    key.agent,
                    u64_to_i64(key.incarnation)?,
                    key.attempt_id
                ],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        let Some((stored_material, allocation_id)) = row else {
            return Err(D5StoreError::Unknown);
        };
        if stored_material != material_json {
            return Err(D5StoreError::SealMaterialMismatch);
        }
        let bound: Option<String> = conn.query_row(
            "SELECT admission_ticket_json FROM d5_allocations WHERE allocation_id=?1",
            params![allocation_id],
            |row| row.get(0),
        )?;
        if let Some(bound) = bound {
            return if bound == ticket_json {
                Ok(())
            } else {
                Err(D5StoreError::TicketAlreadyBound)
            };
        }
        let changed = conn.execute(
            "UPDATE d5_allocations SET admission_ticket_json=?2,updated_at_ms=MAX(updated_at_ms,created_at_ms)
             WHERE allocation_id=?1 AND admission_ticket_json IS NULL",
            params![allocation_id,ticket_json],
        )?;
        if changed != 1 {
            return Err(D5StoreError::RetryInFlight);
        }
        conn.execute(
            "UPDATE d5_attempts SET admission_ticket_json=?2 WHERE allocation_id=?1",
            params![allocation_id, ticket_json],
        )?;
        Ok(())
    })
}

fn allocation_for_key(
    connection: &Connection,
    key: &AttemptKey,
) -> Result<(String, String, String), D5StoreError> {
    let material_json = serde_json::to_string(&key.material_fingerprint)?;
    let row: Option<(String, String, String, String)> = connection
        .query_row(
            "SELECT a.allocation_id,a.material_json,g.canonical_attempt_id,a.lineage_id
         FROM d5_attempts a JOIN d5_allocations g ON g.allocation_id=a.allocation_id
         WHERE a.predecessor_key=?1 AND a.agent=?2 AND a.incarnation=?3 AND a.attempt_id=?4",
            params![
                key.predecessor_key,
                key.agent,
                u64_to_i64(key.incarnation)?,
                key.attempt_id
            ],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional()?;
    let Some((allocation, stored_material, canonical, lineage)) = row else {
        return Err(D5StoreError::Unknown);
    };
    if stored_material != material_json {
        return Err(D5StoreError::SealMaterialMismatch);
    }
    Ok((allocation, canonical, lineage))
}

fn aliases_for_allocation(
    connection: &Connection,
    key: &AttemptKey,
    allocation_id: &str,
) -> Result<Vec<AttemptId>, D5StoreError> {
    let canonical: String = connection.query_row(
        "SELECT canonical_attempt_id FROM d5_allocations WHERE allocation_id=?1",
        params![allocation_id],
        |row| row.get(0),
    )?;
    let mut statement = connection.prepare(
        "SELECT alias_attempt_id FROM d5_attempt_aliases
         WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3 AND canonical_attempt_id=?4
         ORDER BY alias_attempt_id",
    )?;
    let aliases = statement
        .query_map(
            params![
                key.predecessor_key,
                key.agent,
                u64_to_i64(key.incarnation)?,
                canonical
            ],
            |row| row.get::<_, String>(0),
        )?
        .map(|row| {
            row.map_err(D5StoreError::from).and_then(|value| {
                AttemptId::new(value).map_err(|error| D5StoreError::InvalidInput(error.to_string()))
            })
        })
        .collect();
    aliases
}

pub fn record_attempt_outcome(
    store: &MidStore,
    key: &AttemptKey,
    outcome: &AttemptOutcome,
) -> Result<D5AttemptRecord, D5StoreError> {
    let outcome_json = serde_json::to_string(outcome)?;
    with_domain_txn(store, |conn| {
        let (allocation_id, canonical, lineage_id) = allocation_for_key(conn, key)?;
        let ticket_json: Option<String> = conn.query_row(
            "SELECT admission_ticket_json FROM d5_allocations WHERE allocation_id=?1",
            params![allocation_id],
            |row| row.get(0),
        )?;
        let ticket: AdmissionTicket =
            serde_json::from_str(&ticket_json.ok_or(D5StoreError::Unknown)?)?;
        let existing: Option<String> = conn.query_row(
            "SELECT attempt_outcome_json FROM d5_allocations WHERE allocation_id=?1",
            params![allocation_id],
            |row| row.get(0),
        )?;
        if existing.as_deref() == Some(outcome_json.as_str()) {
            return Ok(());
        }
        if let Some(existing) = existing {
            let existing: AttemptOutcome = serde_json::from_str(&existing)?;
            let compatible_alias_refresh = matches!(
                (&existing,outcome),
                (AttemptOutcome::Sealed { receipt: old },AttemptOutcome::Sealed { receipt: new })
                    if old.receipt_id == new.receipt_id
                    && old.material_fingerprint == new.material_fingerprint
                    && old.admission_ticket == new.admission_ticket
            );
            if !compatible_alias_refresh {
                return Err(D5StoreError::SealMaterialMismatch);
            }
        }
        let (state, receipt_id) = match outcome {
            AttemptOutcome::Sealed { receipt } => {
                if receipt.schema_version != 1
                    || receipt.state != ReceiptState::Sealed
                    || receipt.attempt_id.as_str() != canonical
                    || receipt.predecessor_key != key.predecessor_key
                    || receipt.agent != key.agent
                    || receipt.incarnation != key.incarnation
                    || receipt.material_fingerprint != key.material_fingerprint
                    || receipt.lineage_id.as_str() != lineage_id
                    || receipt.admission_ticket != ticket
                {
                    return Err(D5StoreError::SealMaterialMismatch);
                }
                let aliases = aliases_for_allocation(conn, key, &allocation_id)?;
                let mut receipt_aliases = receipt
                    .aliases
                    .iter()
                    .map(|alias| alias.attempt_id.clone())
                    .collect::<Vec<_>>();
                receipt_aliases.sort();
                if receipt_aliases != aliases
                    || receipt.aliases.iter().any(|alias| alias.ticket != ticket)
                {
                    return Err(D5StoreError::SealMaterialMismatch);
                }
                ("sealed", Some(receipt.receipt_id.to_string()))
            }
            AttemptOutcome::Refused { .. } => ("refused", None),
            AttemptOutcome::Redeemed { .. } => {
                return Err(D5StoreError::InvalidInput(
                    "use record_redeemed_edge to persist the exact edge".to_owned(),
                ))
            }
            AttemptOutcome::Released { .. } => {
                return Err(D5StoreError::InvalidInput(
                    "use record_released to persist release".to_owned(),
                ))
            }
        };
        conn.execute(
            "UPDATE d5_allocations SET attempt_outcome_json=?2,updated_at_ms=MAX(updated_at_ms,created_at_ms)
             WHERE allocation_id=?1",
            params![allocation_id,outcome_json])?;
        conn.execute(
            "UPDATE d5_attempts SET outcome=?2,receipt_id=?3 WHERE allocation_id=?1",
            params![allocation_id, state, receipt_id],
        )?;
        Ok(())
    })?;
    load_attempt_by_key(store, key)?.ok_or(D5StoreError::Unknown)
}

pub fn record_redeemed_edge(
    store: &MidStore,
    key: &AttemptKey,
    edge: &LineageEdge,
) -> Result<D5AttemptRecord, D5StoreError> {
    with_domain_txn(store, |conn| {
        let (allocation_id, _, lineage_id) = allocation_for_key(conn, key)?;
        let current_json: Option<String> = conn.query_row(
            "SELECT attempt_outcome_json FROM d5_allocations WHERE allocation_id=?1",
            params![allocation_id],
            |row| row.get(0),
        )?;
        let current: AttemptOutcome =
            serde_json::from_str(&current_json.ok_or(D5StoreError::Unknown)?)?;
        let AttemptOutcome::Sealed { receipt } = current else {
            let stored_edge: Option<String> = conn.query_row(
                "SELECT redeemed_edge_json FROM d5_allocations WHERE allocation_id=?1",
                params![allocation_id],
                |row| row.get(0),
            )?;
            let expected = serde_json::to_string(edge)?;
            return if stored_edge.as_deref() == Some(expected.as_str()) {
                Ok(())
            } else {
                Err(D5StoreError::SealMaterialMismatch)
            };
        };
        if edge.predecessor_key != key.predecessor_key
            || edge.agent != key.agent
            || edge.material_fingerprint != key.material_fingerprint
            || edge.lineage_id.as_str() != lineage_id
            || edge.continuation_identity.receipt_id != receipt.receipt_id
        {
            return Err(D5StoreError::SealMaterialMismatch);
        }
        let manifest_digest = receipt
            .refs
            .as_ref()
            .map(|refs| refs.manifest_digest.clone())
            .ok_or_else(|| {
                D5StoreError::InvalidInput("sealed carry receipt has no manifest digest".to_owned())
            })?;
        let outcome = AttemptOutcome::Redeemed {
            receipt_id: receipt.receipt_id.clone(),
            successor_key: edge.successor_key.clone(),
        };
        let outstanding = OutstandingCarry {
            receipt_id: receipt.receipt_id.clone(),
            manifest_digest,
            edge: edge.clone(),
            discharged: false,
        };
        conn.execute(
            "UPDATE d5_allocations SET attempt_outcome_json=?2,redeemed_edge_json=?3,
                 outstanding_json=?4,updated_at_ms=MAX(updated_at_ms,created_at_ms)
             WHERE allocation_id=?1",
            params![
                allocation_id,
                serde_json::to_string(&outcome)?,
                serde_json::to_string(edge)?,
                serde_json::to_string(&outstanding)?
            ],
        )?;
        conn.execute(
            "UPDATE d5_attempts SET outcome='redeemed',receipt_id=?2 WHERE allocation_id=?1",
            params![allocation_id, receipt.receipt_id.to_string()],
        )?;
        Ok(())
    })?;
    load_attempt_by_key(store, key)?.ok_or(D5StoreError::Unknown)
}

pub fn mark_outstanding_carry_discharged(
    store: &MidStore,
    key: &AttemptKey,
) -> Result<D5AttemptRecord, D5StoreError> {
    with_domain_txn(store, |conn| {
        let (allocation_id, _, _) = allocation_for_key(conn, key)?;
        let json: Option<String> = conn.query_row(
            "SELECT outstanding_json FROM d5_allocations WHERE allocation_id=?1",
            params![allocation_id],
            |row| row.get(0),
        )?;
        let mut outstanding: OutstandingCarry =
            serde_json::from_str(&json.ok_or(D5StoreError::Unknown)?)?;
        outstanding.discharged = true;
        conn.execute(
            "UPDATE d5_allocations SET outstanding_json=?2 WHERE allocation_id=?1",
            params![allocation_id, serde_json::to_string(&outstanding)?],
        )?;
        Ok(())
    })?;
    load_attempt_by_key(store, key)?.ok_or(D5StoreError::Unknown)
}

pub fn register_ingress_boot(
    store: &MidStore,
    scope: &AttemptScope,
    boot_id: &str,
) -> Result<IngressBootRegistration, D5StoreError> {
    if boot_id.is_empty() {
        return Err(D5StoreError::InvalidInput("boot id is empty".to_owned()));
    }
    with_domain_txn(store, |conn| {
        let current: Option<(String, i64, i64)> = conn
            .query_row(
                "SELECT boot_id,boot_epoch,durable_watermark FROM d5_ingress_boots
             WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3",
                params![
                    scope.predecessor_key,
                    scope.agent,
                    u64_to_i64(scope.incarnation)?
                ],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()?;
        let (epoch, watermark) = match current {
            Some((current, epoch, watermark)) if current == boot_id => {
                (i64_to_u64(epoch)?, i64_to_u64(watermark)?)
            }
            Some((_, epoch, watermark)) => (
                i64_to_u64(epoch)?
                    .checked_add(1)
                    .ok_or_else(|| D5StoreError::InvalidInput("boot epoch exhausted".to_owned()))?,
                i64_to_u64(watermark)?,
            ),
            None => (0, 0),
        };
        conn.execute(
            "INSERT INTO d5_ingress_boots(predecessor_key,agent,incarnation,boot_id,boot_epoch,durable_watermark)
             VALUES(?1,?2,?3,?4,?5,?6)
             ON CONFLICT(predecessor_key,agent,incarnation) DO UPDATE SET boot_id=excluded.boot_id,boot_epoch=excluded.boot_epoch",
            params![scope.predecessor_key,scope.agent,u64_to_i64(scope.incarnation)?,boot_id,u64_to_i64(epoch)?,u64_to_i64(watermark)?])?;
        Ok(IngressBootRegistration {
            boot_id: boot_id.to_owned(),
            boot_epoch: epoch,
            durable_watermark: watermark,
        })
    })
}

pub fn load_ingress_ownership(
    store: &MidStore,
    scope: &AttemptScope,
) -> Result<Option<IngressOwnership>, D5StoreError> {
    with_d5_txn(store, |conn| {
        conn.query_row(
            "SELECT boot_id,watermark,sequence_seen,ownership_id,fence_generation,acquired_at_ms
             FROM d5_ingress_ownership WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3",
            params![
                scope.predecessor_key,
                scope.agent,
                u64_to_i64(scope.incarnation)?
            ],
            |row| {
                Ok(IngressOwnership {
                    scope: scope.clone(),
                    boot_id: row.get(0)?,
                    watermark: i64_to_u64_sql(row.get(1)?)?,
                    sequence_seen: i64_to_u64_sql(row.get(2)?)?,
                    ownership_id: row.get(3)?,
                    fence_generation: i64_to_u64_sql(row.get(4)?)?,
                    acquired_at_ms: row.get(5)?,
                })
            },
        )
        .optional()
    })
}

pub fn record_ingress_ownership(
    store: &MidStore,
    ownership: &IngressOwnership,
) -> Result<(), D5StoreError> {
    with_domain_txn(store, |conn| {
        let registration: Option<(String, i64, i64)> = conn
            .query_row(
                "SELECT boot_id,boot_epoch,durable_watermark FROM d5_ingress_boots
             WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3",
                params![
                    ownership.scope.predecessor_key,
                    ownership.scope.agent,
                    u64_to_i64(ownership.scope.incarnation)?
                ],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()?;
        let Some((boot_id, _boot_epoch, durable_watermark)) = registration else {
            return Err(D5StoreError::Unknown);
        };
        if boot_id != ownership.boot_id
            || i64_to_u64(durable_watermark)? != ownership.watermark
            || ownership.sequence_seen == 0
        {
            return Err(D5StoreError::NewerUnusable);
        }
        let prior: Option<IngressOwnership> = conn.query_row(
            "SELECT boot_id,watermark,sequence_seen,ownership_id,fence_generation,acquired_at_ms
             FROM d5_ingress_ownership WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3",
            params![ownership.scope.predecessor_key,ownership.scope.agent,u64_to_i64(ownership.scope.incarnation)?],
            |row| Ok(IngressOwnership { scope:ownership.scope.clone(),boot_id:row.get(0)?,
                watermark:i64_to_u64_sql(row.get(1)?)?,sequence_seen:i64_to_u64_sql(row.get(2)?)?,
                ownership_id:row.get(3)?,fence_generation:i64_to_u64_sql(row.get(4)?)?,acquired_at_ms:row.get(5)? }),
        ).optional()?;
        if let Some(prior) = prior {
            if prior.boot_id == ownership.boot_id && prior.sequence_seen > ownership.sequence_seen {
                return Err(D5StoreError::NewerUnusable);
            }
            if prior.boot_id == ownership.boot_id && prior.sequence_seen == ownership.sequence_seen
            {
                return if prior == *ownership {
                    Ok(())
                } else {
                    Err(D5StoreError::CausalConflict)
                };
            }
        }
        conn.execute(
            "INSERT INTO d5_ingress_ownership(predecessor_key,agent,incarnation,boot_id,watermark,
                sequence_seen,ownership_id,fence_generation,acquired_at_ms)
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)
             ON CONFLICT(predecessor_key,agent,incarnation) DO UPDATE SET
               boot_id=excluded.boot_id,watermark=excluded.watermark,sequence_seen=excluded.sequence_seen,
               ownership_id=excluded.ownership_id,fence_generation=excluded.fence_generation,
               acquired_at_ms=excluded.acquired_at_ms",
            params![ownership.scope.predecessor_key,ownership.scope.agent,u64_to_i64(ownership.scope.incarnation)?,
                ownership.boot_id,u64_to_i64(ownership.watermark)?,u64_to_i64(ownership.sequence_seen)?,
                ownership.ownership_id,u64_to_i64(ownership.fence_generation)?,ownership.acquired_at_ms],
        )?;
        conn.execute(
            "UPDATE d5_ingress_boots SET durable_watermark=MAX(durable_watermark,?4)
             WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3",
            params![
                ownership.scope.predecessor_key,
                ownership.scope.agent,
                u64_to_i64(ownership.scope.incarnation)?,
                u64_to_i64(ownership.sequence_seen)?
            ],
        )?;
        conn.execute(
            "INSERT INTO d5_fences(predecessor_key,agent,incarnation,fence_generation) VALUES(?1,?2,?3,?4)
             ON CONFLICT(predecessor_key,agent,incarnation) DO UPDATE SET fence_generation=MAX(fence_generation,excluded.fence_generation)",
            params![ownership.scope.predecessor_key,ownership.scope.agent,u64_to_i64(ownership.scope.incarnation)?,u64_to_i64(ownership.fence_generation)?])?;
        Ok(())
    })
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
    request_id: &str,
    request_sha256: &str,
) -> Result<(), D5StoreError> {
    with_domain_txn(store, |conn| {
        let registration: Option<(String, i64)> = conn
            .query_row(
                "SELECT boot_id,boot_epoch FROM d5_ingress_boots
             WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3",
                params![
                    scope.predecessor_key,
                    scope.agent,
                    u64_to_i64(scope.incarnation)?
                ],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        let Some((registered_boot, boot_epoch)) = registration else {
            return Err(D5StoreError::Unknown);
        };
        if registered_boot != boot_id {
            return Err(D5StoreError::NewerUnusable);
        }
        let prior: Option<(i64,i64,Option<String>,Option<String>)> = conn.query_row(
            "SELECT boot_epoch,ingress_sequence,request_id,request_sha256 FROM d5_envelope_slots
             WHERE predecessor_key=?1 AND agent=?2 AND lineage_id=?3 AND incarnation=?4",
            envelope_scope_key(scope)?,
            |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?)),
        ).optional()?;
        let causal = (i64_to_u64(boot_epoch)?, ingress_sequence);
        if let Some((prior_epoch, prior_sequence, prior_id, prior_sha)) = prior {
            let prior_causal = (i64_to_u64(prior_epoch)?, i64_to_u64(prior_sequence)?);
            if prior_causal > causal {
                return Err(D5StoreError::NewerUnusable);
            }
            if prior_causal == causal {
                return if prior_id.as_deref() == Some(request_id)
                    && prior_sha.as_deref() == Some(request_sha256)
                {
                    Ok(())
                } else {
                    Err(D5StoreError::CausalConflict)
                };
            }
        }
        conn.execute(
            "INSERT INTO d5_envelope_slots(predecessor_key,agent,lineage_id,incarnation,state,boot_id,
                ingress_sequence,record_json,unusable_reason,boot_epoch,request_id,request_sha256)
             VALUES(?1,?2,?3,?4,'newer_unusable',?5,?6,NULL,'pending',?7,?8,?9)
             ON CONFLICT(predecessor_key,agent,lineage_id,incarnation) DO UPDATE SET
               state='newer_unusable',boot_id=excluded.boot_id,ingress_sequence=excluded.ingress_sequence,
               record_json=NULL,unusable_reason='pending',boot_epoch=excluded.boot_epoch,
               request_id=excluded.request_id,request_sha256=excluded.request_sha256",
            params![scope.predecessor_key,scope.agent,scope.lineage_id,u64_to_i64(scope.incarnation)?,boot_id,
                u64_to_i64(ingress_sequence)?,boot_epoch,request_id,request_sha256])?;
        conn.execute(
            "INSERT INTO d5_envelope_pending(predecessor_key,agent,lineage_id,incarnation,boot_id,
                ingress_sequence,boot_epoch,request_id,request_sha256)
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)
             ON CONFLICT(predecessor_key,agent,lineage_id,incarnation) DO UPDATE SET
               boot_id=excluded.boot_id,ingress_sequence=excluded.ingress_sequence,
               boot_epoch=excluded.boot_epoch,request_id=excluded.request_id,request_sha256=excluded.request_sha256",
            params![scope.predecessor_key,scope.agent,scope.lineage_id,u64_to_i64(scope.incarnation)?,boot_id,
                u64_to_i64(ingress_sequence)?,boot_epoch,request_id,request_sha256])?;
        Ok(())
    })
}

pub fn envelope_record(store: &MidStore, record: &EnvelopeRecord) -> Result<(), D5StoreError> {
    if record.schema_version != 1 {
        return Err(D5StoreError::InvalidInput(
            "only schema-1 managed normal committed sends are envelope evidence".to_owned(),
        ));
    }
    let scope = EnvelopeScope::from_record(record);
    let record_json = serde_json::to_string(record)?;
    with_domain_txn(store, |conn| {
        let pending: Option<(String, i64, Option<String>, Option<String>)> = conn
            .query_row(
                "SELECT boot_id,ingress_sequence,request_id,request_sha256 FROM d5_envelope_pending
             WHERE predecessor_key=?1 AND agent=?2 AND lineage_id=?3 AND incarnation=?4",
                envelope_scope_key(&scope)?,
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .optional()?;
        let expected_sequence = u64_to_i64(record.ingress_sequence)?;
        let matches_pending = matches!(pending,
            Some((ref boot,sequence,ref request_id,ref sha))
                if boot == record.gateway_boot_id.as_str()
                && sequence == expected_sequence
                && request_id.as_deref() == Some(record.request_id.as_str())
                && sha.as_deref() == Some(record.request_sha256.as_str()));
        if !matches_pending {
            let committed: Option<String> = conn.query_row(
                "SELECT record_json FROM d5_envelope_slots WHERE predecessor_key=?1 AND agent=?2
                 AND lineage_id=?3 AND incarnation=?4 AND state='available'",
                envelope_scope_key(&scope)?,|row|row.get(0)).optional()?;
            return if committed.as_deref() == Some(record_json.as_str()) {
                Ok(())
            } else {
                Err(D5StoreError::CausalConflict)
            };
        }
        let changed = conn.execute(
            "UPDATE d5_envelope_slots SET state='available',record_json=?7,unusable_reason=NULL
             WHERE predecessor_key=?1 AND agent=?2 AND lineage_id=?3 AND incarnation=?4
               AND boot_id=?5 AND ingress_sequence=?6 AND request_id=?8 AND request_sha256=?9",
            params![
                scope.predecessor_key,
                scope.agent,
                scope.lineage_id,
                u64_to_i64(scope.incarnation)?,
                record.gateway_boot_id,
                u64_to_i64(record.ingress_sequence)?,
                record_json,
                record.request_id,
                record.request_sha256.as_str()
            ],
        )?;
        if changed == 1 {
            Ok(())
        } else {
            Err(D5StoreError::NewerUnusable)
        }
    })
}

pub fn envelope_clear(store: &MidStore, record: &EnvelopeRecord) -> Result<(), D5StoreError> {
    let scope = EnvelopeScope::from_record(record);
    with_domain_txn(store, |conn| {
        let available: Option<String> = conn
            .query_row(
                "SELECT record_json FROM d5_envelope_slots WHERE predecessor_key=?1 AND agent=?2
             AND lineage_id=?3 AND incarnation=?4 AND state='available'",
                envelope_scope_key(&scope)?,
                |row| row.get(0),
            )
            .optional()?;
        let record_json = serde_json::to_string(record)?;
        if available.as_deref() != Some(record_json.as_str()) {
            return Err(D5StoreError::CausalConflict);
        }
        let changed = conn.execute(
            "DELETE FROM d5_envelope_pending WHERE predecessor_key=?1 AND agent=?2
             AND lineage_id=?3 AND incarnation=?4 AND boot_id=?5 AND ingress_sequence=?6
             AND request_id=?7 AND request_sha256=?8",
            params![
                scope.predecessor_key,
                scope.agent,
                scope.lineage_id,
                u64_to_i64(scope.incarnation)?,
                record.gateway_boot_id,
                u64_to_i64(record.ingress_sequence)?,
                record.request_id,
                record.request_sha256.as_str()
            ],
        )?;
        if changed == 1 || available.is_some() {
            Ok(())
        } else {
            Err(D5StoreError::NewerUnusable)
        }
    })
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
    ticket: &AdmissionTicket,
    receipt: &ReceiptV1,
    alias_attempt_id: &AttemptId,
    retry_id: &RetryIdentity,
) -> Result<SendAuthority, D5StoreError> {
    with_domain_txn(store, |conn| {
        let (allocation_id, canonical, _) = allocation_for_key(conn, key)?;
        let row: (Option<String>, Option<String>, String) = conn.query_row(
            "SELECT admission_ticket_json,attempt_outcome_json,send_state
             FROM d5_allocations WHERE allocation_id=?1",
            params![allocation_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )?;
        let stored_ticket: AdmissionTicket =
            serde_json::from_str(&row.0.ok_or(D5StoreError::Unknown)?)?;
        let stored_outcome: AttemptOutcome =
            serde_json::from_str(&row.1.ok_or(D5StoreError::Unknown)?)?;
        let AttemptOutcome::Sealed {
            receipt: stored_receipt,
        } = stored_outcome
        else {
            return Err(D5StoreError::Unknown);
        };
        if stored_ticket != *ticket
            || stored_receipt.as_ref() != receipt
            || receipt.material_fingerprint != key.material_fingerprint
            || !receipt
                .aliases
                .iter()
                .any(|alias| alias.attempt_id == *alias_attempt_id)
            || row.2 != "open"
        {
            return Err(if row.2 != "open" {
                D5StoreError::SendRevoked
            } else {
                D5StoreError::SealMaterialMismatch
            });
        }
        let alias: Option<(i64, String)> = conn
            .query_row(
                "SELECT aa.is_open,a.allocation_id FROM d5_attempt_aliases aa
             JOIN d5_attempts a ON a.predecessor_key=aa.predecessor_key AND a.agent=aa.agent
               AND a.incarnation=aa.incarnation AND a.attempt_id=aa.alias_attempt_id
             WHERE aa.predecessor_key=?1 AND aa.agent=?2 AND aa.incarnation=?3
               AND aa.canonical_attempt_id=?4 AND aa.alias_attempt_id=?5",
                params![
                    key.predecessor_key,
                    key.agent,
                    u64_to_i64(key.incarnation)?,
                    canonical,
                    alias_attempt_id
                ],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        if alias != Some((1, allocation_id.clone())) {
            return Err(D5StoreError::Unknown);
        }
        let inserted = conn.execute(
            "INSERT INTO d5_send_retries(predecessor_key,agent,incarnation,attempt_id,retry_id,in_flight,may_have_replied)
             VALUES(?1,?2,?3,?4,?5,1,1)
             ON CONFLICT(predecessor_key,agent,incarnation,attempt_id,retry_id) DO NOTHING",
            params![key.predecessor_key,key.agent,u64_to_i64(key.incarnation)?,alias_attempt_id,retry_id],
        )?;
        if inserted != 1 {
            return Err(D5StoreError::RetryInFlight);
        }
        conn.execute(
            "UPDATE d5_attempt_aliases SET may_have_replied=1
             WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3 AND canonical_attempt_id=?4",
            params![
                key.predecessor_key,
                key.agent,
                u64_to_i64(key.incarnation)?,
                canonical
            ],
        )?;
        conn.execute(
            "UPDATE d5_attempts SET may_have_replied=1 WHERE allocation_id=?1",
            params![allocation_id],
        )?;
        conn.execute(
            "UPDATE d5_allocations SET may_have_replied=1 WHERE allocation_id=?1",
            params![allocation_id],
        )?;
        Ok(SendAuthority {
            receipt: receipt.clone(),
            admission_ticket: ticket.clone(),
            material_fingerprint: key.material_fingerprint.clone(),
            alias_attempt_id: alias_attempt_id.clone(),
            retry_id: retry_id.clone(),
        })
    })
}

pub fn close_alias(
    store: &MidStore,
    key: &AttemptKey,
    alias_attempt_id: &AttemptId,
) -> Result<(), D5StoreError> {
    with_domain_txn(store, |conn| {
        let (allocation_id, canonical, _) = allocation_for_key(conn, key)?;
        let changed = conn.execute(
            "UPDATE d5_attempt_aliases SET is_open=0
             WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3
               AND canonical_attempt_id=?4 AND alias_attempt_id=?5
               AND EXISTS(SELECT 1 FROM d5_attempts a WHERE a.predecessor_key=?1
                  AND a.agent=?2 AND a.incarnation=?3 AND a.attempt_id=?5 AND a.allocation_id=?6)",
            params![
                key.predecessor_key,
                key.agent,
                u64_to_i64(key.incarnation)?,
                canonical,
                alias_attempt_id,
                allocation_id
            ],
        )?;
        if changed == 1 {
            Ok(())
        } else {
            Err(D5StoreError::Unknown)
        }
    })
}

pub fn complete_send_retry(
    store: &MidStore,
    key: &AttemptKey,
    retry_id: &RetryIdentity,
) -> Result<(), D5StoreError> {
    with_domain_txn(store, |conn| {
        let (allocation_id, _, _) = allocation_for_key(conn, key)?;
        let changed = conn.execute(
            "UPDATE d5_send_retries SET in_flight=0
             WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3 AND retry_id=?4
               AND attempt_id IN (SELECT attempt_id FROM d5_attempts WHERE allocation_id=?5)",
            params![
                key.predecessor_key,
                key.agent,
                u64_to_i64(key.incarnation)?,
                retry_id,
                allocation_id
            ],
        )?;
        if changed == 1 {
            Ok(())
        } else {
            Err(D5StoreError::Unknown)
        }
    })
}

/// Atomically snapshot the alias/retry set and revoke registration and send
/// authority for the entire canonical allocation group.
pub fn revoke_to_never_send(
    store: &MidStore,
    key: &AttemptKey,
    receipt_id: &ReceiptId,
) -> Result<NeverSendAuthorization, D5StoreError> {
    let mut release_bytes = [0_u8; 16];
    let mut revocation_bytes = [0_u8; 16];
    rand::thread_rng().fill_bytes(&mut release_bytes);
    rand::thread_rng().fill_bytes(&mut revocation_bytes);
    let generated_release = crate::d5_protocol::ReleaseAttemptId::new(hex_bytes(&release_bytes))
        .map_err(|error| D5StoreError::InvalidInput(error.to_string()))?;
    let generated_revocation = OwnershipId::new(hex_bytes(&revocation_bytes))
        .map_err(|error| D5StoreError::InvalidInput(error.to_string()))?;

    with_domain_txn(store, |conn| {
        let (allocation_id, canonical, _) = allocation_for_key(conn, key)?;
        let row: (Option<String>,String,Option<String>,Option<String>,i64) = conn.query_row(
            "SELECT attempt_outcome_json,send_state,release_attempt_id,revocation_id,may_have_replied
             FROM d5_allocations WHERE allocation_id=?1",
            params![allocation_id], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?,row.get(4)?)))?;
        let outcome: AttemptOutcome = serde_json::from_str(&row.0.ok_or(D5StoreError::Unknown)?)?;
        let AttemptOutcome::Sealed { receipt } = outcome else {
            return Err(D5StoreError::Unknown);
        };
        if receipt.receipt_id != *receipt_id {
            return Err(D5StoreError::SealMaterialMismatch);
        }
        let aliases = aliases_for_allocation(conn, key, &allocation_id)?;
        let open_aliases: i64 = conn.query_row(
            "SELECT COUNT(*) FROM d5_attempt_aliases WHERE predecessor_key=?1 AND agent=?2
             AND incarnation=?3 AND canonical_attempt_id=?4 AND is_open=1",
            params![
                key.predecessor_key,
                key.agent,
                u64_to_i64(key.incarnation)?,
                canonical
            ],
            |row| row.get(0),
        )?;
        if open_aliases != 0 {
            return Err(D5StoreError::AliasOpen);
        }
        let mut statement = conn.prepare(
            "SELECT retry_id,in_flight,may_have_replied FROM d5_send_retries
             WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3
               AND attempt_id IN (SELECT attempt_id FROM d5_attempts WHERE allocation_id=?4)
             ORDER BY retry_id",
        )?;
        let retry_rows = statement
            .query_map(
                params![
                    key.predecessor_key,
                    key.agent,
                    u64_to_i64(key.incarnation)?,
                    allocation_id
                ],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, i64>(2)?,
                    ))
                },
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        if retry_rows.iter().any(|row| row.1 != 0) {
            return Err(D5StoreError::RetryInFlight);
        }
        if row.4 != 0 || retry_rows.iter().any(|row| row.2 != 0) {
            return Err(D5StoreError::MayHaveReplied);
        }
        let retries = retry_rows
            .into_iter()
            .map(|row| {
                RetryIdentity::new(row.0)
                    .map_err(|error| D5StoreError::InvalidInput(error.to_string()))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let release = row
            .2
            .map(crate::d5_protocol::ReleaseAttemptId::new)
            .transpose()
            .map_err(|error| D5StoreError::InvalidInput(error.to_string()))?
            .unwrap_or_else(|| generated_release.clone());
        let revocation = row
            .3
            .map(OwnershipId::new)
            .transpose()
            .map_err(|error| D5StoreError::InvalidInput(error.to_string()))?
            .unwrap_or_else(|| generated_revocation.clone());
        if row.1 == "open" {
            conn.execute("UPDATE d5_allocations SET send_state='release_intent',release_attempt_id=?2,revocation_id=?3 WHERE allocation_id=?1 AND send_state='open'",
                params![allocation_id,release,revocation])?;
        } else if row.1 != "release_intent" && row.1 != "never_send" {
            return Err(D5StoreError::Unknown);
        }
        conn.execute("UPDATE d5_allocations SET send_state='never_send' WHERE allocation_id=?1 AND send_state IN ('release_intent','never_send')",
            params![allocation_id])?;
        conn.execute("UPDATE d5_attempts SET send_state='never_send',release_attempt_id=?2,revocation_id=?3 WHERE allocation_id=?1",
            params![allocation_id,release,revocation])?;
        Ok(NeverSendAuthorization {
            release_attempt_id: release,
            proof: NeverSendProof {
                receipt_id: receipt_id.clone(),
                incarnation: key.incarnation,
                aliases,
                retries,
                revocation_id: revocation,
            },
        })
    })
}

pub fn record_released(
    store: &MidStore,
    key: &AttemptKey,
    receipt_id: &ReceiptId,
) -> Result<D5AttemptRecord, D5StoreError> {
    with_domain_txn(store, |conn| {
        let (allocation_id, _, _) = allocation_for_key(conn, key)?;
        let (state, current): (String, Option<String>) = conn.query_row(
            "SELECT send_state,attempt_outcome_json FROM d5_allocations WHERE allocation_id=?1",
            params![allocation_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        if state != "never_send" {
            return Err(D5StoreError::SendRevoked);
        }
        let current: AttemptOutcome = serde_json::from_str(&current.ok_or(D5StoreError::Unknown)?)?;
        let current_receipt = match current {
            AttemptOutcome::Sealed { receipt } => receipt.receipt_id,
            AttemptOutcome::Released { receipt_id } => receipt_id,
            _ => return Err(D5StoreError::Unknown),
        };
        if current_receipt != *receipt_id {
            return Err(D5StoreError::SealMaterialMismatch);
        }
        let released = AttemptOutcome::Released {
            receipt_id: receipt_id.clone(),
        };
        conn.execute(
            "UPDATE d5_allocations SET attempt_outcome_json=?2 WHERE allocation_id=?1",
            params![allocation_id, serde_json::to_string(&released)?],
        )?;
        conn.execute(
            "UPDATE d5_attempts SET outcome='released',receipt_id=?2 WHERE allocation_id=?1",
            params![allocation_id, receipt_id.to_string()],
        )?;
        Ok(())
    })?;
    load_attempt_by_key(store, key)?.ok_or(D5StoreError::Unknown)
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

fn envelope_scope_key(scope: &EnvelopeScope) -> rusqlite::Result<[rusqlite::types::Value; 4]> {
    Ok([
        scope.predecessor_key.to_string().into(),
        scope.agent.to_string().into(),
        scope.lineage_id.to_string().into(),
        u64_to_i64(scope.incarnation)?.into(),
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

fn json_sql(error: serde_json::Error) -> rusqlite::Error {
    rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(error))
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
    use crate::d5_protocol::*;
    use crate::mid::MessageFps;
    use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};
    use serde_json::json;

    fn descriptor(path: &std::path::Path) -> StorageDescriptor {
        StorageDescriptor {
            module_id: "thalamus".to_owned(),
            storage_namespace: "thalamus".to_owned(),
            isolation: Isolation::Module,
            backend: StorageBackend::Sqlite {
                path: path.to_string_lossy().into_owned(),
            },
        }
    }

    fn new_store() -> (tempfile::TempDir, StorageDescriptor, MidStore) {
        let directory = tempfile::tempdir().unwrap();
        let descriptor = descriptor(&directory.path().join("store.db"));
        let store = MidStore::open(&descriptor).unwrap();
        (directory, descriptor, store)
    }

    fn digest(byte: &str) -> Digest {
        Digest::new(byte.repeat(32)).unwrap()
    }

    fn fingerprint(byte: &str) -> MaterialFingerprint {
        MaterialFingerprint {
            digest: digest(byte),
            normalization_version: 1,
            excluded_additions: vec![],
        }
    }

    fn issue(store: &MidStore, count: usize) -> Vec<PositionalIdentity> {
        let fps = (0..count)
            .map(|index| MessageFps {
                content_fp: format!("content-{index}"),
                identity_fp: Some(format!("source-{index}")),
            })
            .collect::<Vec<_>>();
        store
            .assign_and_persist_fps("p", &fps, 1)
            .unwrap()
            .into_iter()
            .enumerate()
            .map(|(position, assigned)| PositionalIdentity {
                source_position: position as u64,
                mid: assigned.mid,
                ordinal: assigned.ordinal,
                source_digest: format!("source-{position}"),
            })
            .collect()
    }

    fn attempt(
        id: &str,
        f: &str,
        allocation_id: &str,
        messages: Vec<PositionalIdentity>,
    ) -> D5AttemptRecord {
        D5AttemptRecord {
            key: AttemptKey {
                predecessor_key: SessionKey::new("p").unwrap(),
                agent: AgentId::new("agent").unwrap(),
                material_fingerprint: fingerprint(f),
                attempt_id: AttemptId::new(id).unwrap(),
                incarnation: 1,
            },
            lineage_id: "lineage".to_owned(),
            ingress_ownership_id: "owner".to_owned(),
            allocation: PositionalAllocation {
                allocation_id: allocation_id.to_owned(),
                messages,
            },
            admission_ticket: None,
            receipt_id: None,
            outcome: LocalAttemptOutcome::Unknown,
            attempt_outcome: None,
            redeemed_edge: None,
            outstanding_carry: None,
            aliases: vec![],
            may_have_replied: false,
            send_state: SendState::Open,
            alias_open: true,
            fence_generation: 4,
            created_at_ms: 10,
            updated_at_ms: 10,
        }
    }

    fn ticket(generation: u64) -> AdmissionTicket {
        AdmissionTicket {
            resolve_generation: generation,
            predecessor_key: SessionKey::new("p").unwrap(),
            agent: AgentId::new("agent").unwrap(),
            incarnation: 1,
        }
    }

    fn sealed_receipt(record: &D5AttemptRecord, ticket: &AdmissionTicket) -> ReceiptV1 {
        let aliases = record
            .aliases
            .iter()
            .map(|attempt_id| json!({"attempt_id":attempt_id,"ticket":ticket}))
            .collect::<Vec<_>>();
        serde_json::from_value(json!({
            "schema_version":1,
            "receipt_id":"0f5c2d7e-1234-4abc-8def-0123456789ab",
            "attempt_id":record.aliases.first().unwrap(),
            "predecessor_key":"p","successor_key":null,"lineage_id":"lineage","owner_key":"p",
            "agent":"agent","incarnation":1,"aliases":aliases,"F":record.key.material_fingerprint,
            "recognition_token":"aaisem2ekvthpcezvk5q","admission_ticket":ticket,
            "sealed_state":null,
            "ingress":{"boot_id":"boot","watermark":0,"sequence_seen":1,"ownership_id":"owner"},
            "frontiers":null,"representation":"carry",
            "budget":{"schema_version":1,
                "geometry_wire":{"usable_soft":10,"usable_hard":20,"absolute_wall":null,"derivation":"test","reserve_accounting":"once_carved"},
                "reserve_accounting":"once_carved","output_reserve_mc":{"kind":"unknown","reason":"test"},
                "policy_reserve":{"kind":"unknown","reason":"test"},"estimator":{"kind":"unknown","reason":"test"},
                "envelope_id":null,"request_sha256":null,"budget_evidence":{"kind":"unknown","reason":"test"},
                "estimates":{"system":{"kind":"unknown","reason":"test"},"tools":{"kind":"unknown","reason":"test"},
                    "m0":{"kind":"unknown","reason":"test"},"m1":{"kind":"unknown","reason":"test"},
                    "carry":{"kind":"unknown","reason":"test"},"policy":{"kind":"unknown","reason":"test"},
                    "total_input_X":{"kind":"unknown","reason":"test"}},
                "soft_declared":{"kind":"unknown","reason":"test"},"hard_declared":{"kind":"unknown","reason":"test"},
                "soft_bounded":{"kind":"unknown","reason":"test"},"fit_soft":{"kind":"unknown","reason":"test"},
                "hard_required":{"kind":"unknown","reason":"test"},"clamp_applied":{"kind":"unknown","reason":"test"},
                "soft_ok":{"kind":"unknown","reason":"test"},"hard_ok":{"kind":"unknown","reason":"test"},
                "encoded_bytes":{"kind":"unknown","reason":"test"},"failed_caps":[],"unknown_inputs":[]},
            "manifest":{"schema_version":1,"normalization_version":1,"encoding_version":1,"messages":[]},
            "refs":{"archive_id":"archive","manifest_digest":digest("22"),"applied_state_hash":digest("33")},
            "pending_drops":[],"post_seal_drops":[],"post_redeem":null,"state":"SEALED",
            "refusal":null,"negative":null,"edge":null,"sealed_at":"2026-09-14T00:00:00Z",
            "released_at":null,"cancelled_before_delivery":null
        })).unwrap()
    }

    fn seal(store: &MidStore, key: &AttemptKey, ticket: &AdmissionTicket) -> ReceiptV1 {
        bind_ticket_cas(store, key, ticket).unwrap();
        let record = load_attempt_by_key(store, key).unwrap().unwrap();
        let receipt = sealed_receipt(&record, ticket);
        record_attempt_outcome(
            store,
            key,
            &AttemptOutcome::Sealed {
                receipt: Box::new(receipt.clone()),
            },
        )
        .unwrap();
        receipt
    }

    fn edge(record: &D5AttemptRecord, receipt: &ReceiptV1) -> LineageEdge {
        LineageEdge {
            edge_id: EdgeId::new("edge").unwrap(),
            predecessor_key: record.key.predecessor_key.clone(),
            successor_key: SessionKey::new("successor").unwrap(),
            agent: record.key.agent.clone(),
            material_fingerprint: record.key.material_fingerprint.clone(),
            lineage_id: LineageId::new("lineage").unwrap(),
            continuation_identity: RecognitionIdentity {
                receipt_id: receipt.receipt_id.clone(),
                recognition_token: receipt.recognition_token.clone(),
            },
            native_continuation_identity: BlockIdentity {
                mid: Mid::new("ccm-successor").unwrap(),
                index: 0,
                ordinal: 99,
            },
        }
    }

    #[test]
    fn d5_authority_requires_exact_seal_ticket_material_and_alias() {
        let (_dir, _descriptor, store) = new_store();
        let created =
            persist_attempt(&store, &attempt("a1", "11", "allocation", issue(&store, 1))).unwrap();
        let ticket = ticket(1);
        let fake_receipt = sealed_receipt(&created, &ticket);
        assert!(acquire_send_authority(
            &store,
            &created.key,
            &ticket,
            &fake_receipt,
            &created.key.attempt_id,
            &RetryIdentity::new("retry").unwrap()
        )
        .is_err());
        let receipt = seal(&store, &created.key, &ticket);
        let authority = acquire_send_authority(
            &store,
            &created.key,
            &ticket,
            &receipt,
            &created.key.attempt_id,
            &RetryIdentity::new("retry").unwrap(),
        )
        .unwrap();
        assert_eq!(authority.receipt, receipt);
        assert_eq!(
            authority.material_fingerprint,
            created.key.material_fingerprint
        );
    }

    #[test]
    fn d5_revoked_group_rejects_new_alias_registration() {
        let (_dir, _descriptor, store) = new_store();
        let messages = issue(&store, 1);
        let created =
            persist_attempt(&store, &attempt("a1", "11", "allocation", messages.clone())).unwrap();
        let receipt = seal(&store, &created.key, &ticket(1));
        close_alias(&store, &created.key, &created.key.attempt_id).unwrap();
        revoke_to_never_send(&store, &created.key, &receipt.receipt_id).unwrap();
        assert_eq!(
            persist_attempt(&store, &attempt("a2", "11", "allocation", messages)),
            Err(D5StoreError::SendRevoked)
        );
    }

    #[test]
    fn d5_same_f_aliases_reuse_positional_allocation() {
        let (_dir, _descriptor, store) = new_store();
        let messages = issue(&store, 2);
        let first =
            persist_attempt(&store, &attempt("a1", "11", "allocation", messages.clone())).unwrap();
        let second = persist_attempt(&store, &attempt("a2", "11", "allocation", messages)).unwrap();
        assert_eq!(first.allocation, second.allocation);
        assert_eq!(
            second.aliases,
            vec![AttemptId::new("a1").unwrap(), AttemptId::new("a2").unwrap()]
        );
    }

    #[test]
    fn d5_crash_after_dispatch_recovers_durable_attempt() {
        let (_dir, descriptor, store) = new_store();
        let created =
            persist_attempt(&store, &attempt("a1", "11", "allocation", issue(&store, 1))).unwrap();
        drop(store);
        let reopened = MidStore::open(&descriptor).unwrap();
        assert_eq!(
            load_attempt_by_key(&reopened, &created.key)
                .unwrap()
                .unwrap(),
            created
        );
    }

    #[test]
    fn d5_rejected_material_rebind_rolls_back_all_writes() {
        let (_dir, _descriptor, store) = new_store();
        let messages = issue(&store, 1);
        let created =
            persist_attempt(&store, &attempt("a1", "11", "allocation", messages.clone())).unwrap();
        let before: i64 = with_d5_txn(&store, |tx| {
            tx.query_row("SELECT COUNT(*) FROM d5_allocations", [], |row| row.get(0))
        })
        .unwrap();
        let rejected = attempt("a1", "22", "allocation-2", messages);
        let rejected_result = persist_attempt(&store, &rejected);
        let after: i64 = with_d5_txn(&store, |tx| {
            tx.query_row("SELECT COUNT(*) FROM d5_allocations", [], |row| row.get(0))
        })
        .unwrap();
        assert_eq!(after, before);
        assert_eq!(rejected_result, Err(D5StoreError::SealMaterialMismatch));
        assert_eq!(
            load_attempt_by_key(&store, &created.key)
                .unwrap()
                .unwrap()
                .allocation
                .allocation_id,
            "allocation"
        );
    }

    #[test]
    fn d5_unissued_mid_cannot_become_durable() {
        let (_dir, _descriptor, store) = new_store();
        let invented = PositionalIdentity {
            source_position: 0,
            mid: "ccm-900".to_owned(),
            ordinal: 900,
            source_digest: "invented".to_owned(),
        };
        assert!(matches!(
            persist_attempt(&store, &attempt("a1", "11", "allocation", vec![invented])),
            Err(D5StoreError::InvalidInput(_))
        ));
        assert!(load_attempt(
            &store,
            &AttemptScope {
                predecessor_key: "p".to_owned(),
                agent: "agent".to_owned(),
                incarnation: 1
            }
        )
        .unwrap()
        .is_none());
    }

    #[test]
    fn d5_one_group_has_one_ticket_and_recovers_canonical_bound_attempt() {
        let (_dir, descriptor, store) = new_store();
        let messages = issue(&store, 2);
        let first =
            persist_attempt(&store, &attempt("a1", "11", "allocation", messages.clone())).unwrap();
        persist_attempt(&store, &attempt("a2", "11", "allocation", messages)).unwrap();
        bind_ticket_cas(&store, &first.key, &ticket(1)).unwrap();
        let mut alias_key = first.key.clone();
        alias_key.attempt_id = AttemptId::new("a2").unwrap();
        assert_eq!(
            bind_ticket_cas(&store, &alias_key, &ticket(2)),
            Err(D5StoreError::TicketAlreadyBound)
        );
        persist_attempt(
            &store,
            &attempt("a3", "22", "allocation-2", issue(&store, 2)),
        )
        .unwrap();
        drop(store);
        let reopened = MidStore::open(&descriptor).unwrap();
        let recovered = load_attempt(&reopened, &AttemptScope::from_key(&first.key))
            .unwrap()
            .unwrap();
        assert_eq!(recovered.key.attempt_id, "a1");
        assert_eq!(recovered.admission_ticket, Some(ticket(1)));
        assert_eq!(recovered.aliases.len(), 2);
    }

    #[test]
    fn d5_new_alias_requires_receipt_membership_before_send() {
        let (_dir, _descriptor, store) = new_store();
        let messages = issue(&store, 1);
        let first =
            persist_attempt(&store, &attempt("a1", "11", "allocation", messages.clone())).unwrap();
        let ticket = ticket(1);
        let old_receipt = seal(&store, &first.key, &ticket);
        let second = persist_attempt(&store, &attempt("a2", "11", "allocation", messages)).unwrap();
        assert_eq!(
            acquire_send_authority(
                &store,
                &second.key,
                &ticket,
                &old_receipt,
                &second.key.attempt_id,
                &RetryIdentity::new("retry-before-alias-ack").unwrap()
            ),
            Err(D5StoreError::SealMaterialMismatch)
        );
        let updated = load_attempt_by_key(&store, &second.key).unwrap().unwrap();
        let updated_receipt = sealed_receipt(&updated, &ticket);
        record_attempt_outcome(
            &store,
            &second.key,
            &AttemptOutcome::Sealed {
                receipt: Box::new(updated_receipt.clone()),
            },
        )
        .unwrap();
        assert!(acquire_send_authority(
            &store,
            &second.key,
            &ticket,
            &updated_receipt,
            &second.key.attempt_id,
            &RetryIdentity::new("retry-after-alias-ack").unwrap()
        )
        .is_ok());
    }

    #[test]
    fn d5_foreign_alias_cannot_acquire_group_authority() {
        let (_dir, _descriptor, store) = new_store();
        let messages = issue(&store, 1);
        let first = persist_attempt(
            &store,
            &attempt("a1", "11", "allocation-1", messages.clone()),
        )
        .unwrap();
        let second =
            persist_attempt(&store, &attempt("a2", "22", "allocation-2", messages)).unwrap();
        let receipt = seal(&store, &first.key, &ticket(1));
        assert!(acquire_send_authority(
            &store,
            &first.key,
            &ticket(1),
            &receipt,
            &second.key.attempt_id,
            &RetryIdentity::new("retry").unwrap()
        )
        .is_err());
        let retries: i64 = with_d5_txn(&store, |tx| {
            tx.query_row("SELECT COUNT(*) FROM d5_send_retries", [], |row| row.get(0))
        })
        .unwrap();
        assert_eq!(retries, 0);
    }

    #[test]
    fn d5_redeemed_edge_and_outstanding_carry_survive_reopen() {
        let (_dir, descriptor, store) = new_store();
        let created =
            persist_attempt(&store, &attempt("a1", "11", "allocation", issue(&store, 1))).unwrap();
        let receipt = seal(&store, &created.key, &ticket(1));
        let edge = edge(&created, &receipt);
        record_redeemed_edge(&store, &created.key, &edge).unwrap();
        drop(store);
        let reopened = MidStore::open(&descriptor).unwrap();
        let recovered = load_attempt_by_key(&reopened, &created.key)
            .unwrap()
            .unwrap();
        assert_eq!(recovered.outcome, LocalAttemptOutcome::Redeemed);
        assert_eq!(recovered.redeemed_edge, Some(edge.clone()));
        assert_eq!(recovered.outstanding_carry.as_ref().unwrap().edge, edge);
        assert!(!recovered.outstanding_carry.unwrap().discharged);
    }

    #[test]
    fn d5_release_refuses_may_have_replied() {
        let (_dir, _descriptor, store) = new_store();
        let created =
            persist_attempt(&store, &attempt("a1", "11", "allocation", issue(&store, 1))).unwrap();
        let ticket = ticket(1);
        let receipt = seal(&store, &created.key, &ticket);
        let retry = RetryIdentity::new("retry").unwrap();
        acquire_send_authority(
            &store,
            &created.key,
            &ticket,
            &receipt,
            &created.key.attempt_id,
            &retry,
        )
        .unwrap();
        complete_send_retry(&store, &created.key, &retry).unwrap();
        close_alias(&store, &created.key, &created.key.attempt_id).unwrap();
        assert_eq!(
            revoke_to_never_send(&store, &created.key, &receipt.receipt_id),
            Err(D5StoreError::MayHaveReplied)
        );
    }

    #[test]
    fn d5_release_revokes_cached_reply_permission() {
        let (_dir, _descriptor, store) = new_store();
        let created =
            persist_attempt(&store, &attempt("a1", "11", "allocation", issue(&store, 1))).unwrap();
        let ticket = ticket(1);
        let receipt = seal(&store, &created.key, &ticket);
        close_alias(&store, &created.key, &created.key.attempt_id).unwrap();
        revoke_to_never_send(&store, &created.key, &receipt.receipt_id).unwrap();
        assert_eq!(
            acquire_send_authority(
                &store,
                &created.key,
                &ticket,
                &receipt,
                &created.key.attempt_id,
                &RetryIdentity::new("cached-retry").unwrap()
            ),
            Err(D5StoreError::SendRevoked)
        );
    }

    #[test]
    fn d5_release_proof_is_atomic_stable_and_group_wide() {
        let (_dir, _descriptor, store) = new_store();
        let messages = issue(&store, 1);
        let first =
            persist_attempt(&store, &attempt("a1", "11", "allocation", messages.clone())).unwrap();
        let mut alias_key = first.key.clone();
        alias_key.attempt_id = AttemptId::new("a2").unwrap();
        persist_attempt(&store, &attempt("a2", "11", "allocation", messages)).unwrap();
        let receipt = seal(&store, &first.key, &ticket(1));
        close_alias(&store, &first.key, &first.key.attempt_id).unwrap();
        close_alias(&store, &alias_key, &alias_key.attempt_id).unwrap();
        let first_proof = revoke_to_never_send(&store, &first.key, &receipt.receipt_id).unwrap();
        let replay = revoke_to_never_send(&store, &alias_key, &receipt.receipt_id).unwrap();
        assert_eq!(first_proof, replay);
        assert_eq!(
            first_proof.proof.aliases,
            vec![AttemptId::new("a1").unwrap(), AttemptId::new("a2").unwrap()]
        );
    }

    fn envelope(sequence: u64, boot: &str, request: &str) -> EnvelopeRecord {
        let request_digest = if request == "a" {
            digest("44")
        } else {
            digest("55")
        };
        EnvelopeRecord {
            schema_version: 1,
            envelope_id: EnvelopeId::new(format!("envelope-{request}")).unwrap(),
            request_id: RequestId::new(request).unwrap(),
            request_sha256: request_digest,
            captured_at: "2026-09-14T00:00:00Z".to_owned(),
            model: ModelId::new("model").unwrap(),
            system_bytes: KnownBytes::Present {
                bytes: b"system".to_vec(),
                sha256: digest("66"),
            },
            tools_bytes: KnownBytes::Present {
                bytes: b"tools".to_vec(),
                sha256: digest("77"),
            },
            geometry: EnvelopeGeometry {
                usable_soft: 10,
                usable_hard: 20,
                absolute_wall: None,
                derivation: "test".to_owned(),
                reserve_accounting: super::ReserveAccounting::OnceCarved,
            },
            profile: ProfileId::new("profile").unwrap(),
            guidance_surface: digest("88"),
            tool_surface: digest("99"),
            system_surface: digest("aa"),
            session_id: SessionId::new("session").unwrap(),
            agent: AgentId::new("agent").unwrap(),
            lineage_id: LineageId::new("lineage").unwrap(),
            predecessor_key: SessionKey::new("p").unwrap(),
            incarnation: 1,
            gateway_boot_id: BootId::new(boot).unwrap(),
            ingress_sequence: sequence,
            reserve_accounting: super::ReserveAccounting::OnceCarved,
        }
    }

    fn ingress(store: &MidStore, boot: &str, sequence: u64, owner: &str) -> IngressOwnership {
        let scope = AttemptScope {
            predecessor_key: "p".to_owned(),
            agent: "agent".to_owned(),
            incarnation: 1,
        };
        let registration = register_ingress_boot(store, &scope, boot).unwrap();
        IngressOwnership {
            scope,
            boot_id: boot.to_owned(),
            watermark: registration.durable_watermark,
            sequence_seen: sequence,
            ownership_id: owner.to_owned(),
            fence_generation: 4,
            acquired_at_ms: 10,
        }
    }

    #[test]
    fn d5_ingress_cross_boot_uses_durable_causality() {
        let (_dir, _descriptor, store) = new_store();
        let first = ingress(&store, "boot-a", 100, "owner-a");
        record_ingress_ownership(&store, &first).unwrap();
        let second = ingress(&store, "boot-b", 1, "owner-b");
        assert_eq!(second.watermark, 100);
        record_ingress_ownership(&store, &second).unwrap();
        assert_eq!(
            load_ingress_ownership(&store, &second.scope).unwrap(),
            Some(second)
        );
        assert_eq!(
            record_ingress_ownership(&store, &first),
            Err(D5StoreError::NewerUnusable)
        );
    }

    #[test]
    fn d5_envelope_same_cause_is_idempotent_or_conflicting() {
        let (_dir, _descriptor, store) = new_store();
        let ownership = ingress(&store, "boot", 7, "owner");
        record_ingress_ownership(&store, &ownership).unwrap();
        let record = envelope(7, "boot", "a");
        envelope_mark_pending(
            &store,
            &EnvelopeScope::from_record(&record),
            "boot",
            7,
            &record.request_id,
            &record.request_sha256,
        )
        .unwrap();
        envelope_record(&store, &record).unwrap();
        envelope_clear(&store, &record).unwrap();
        envelope_mark_pending(
            &store,
            &EnvelopeScope::from_record(&record),
            "boot",
            7,
            &record.request_id,
            &record.request_sha256,
        )
        .unwrap();
        envelope_record(&store, &record).unwrap();
        envelope_clear(&store, &record).unwrap();
        let conflict = envelope(7, "boot", "b");
        assert_eq!(
            envelope_mark_pending(
                &store,
                &EnvelopeScope::from_record(&conflict),
                "boot",
                7,
                &conflict.request_id,
                &conflict.request_sha256
            ),
            Err(D5StoreError::CausalConflict)
        );
        assert_eq!(
            load_latest_envelope(&store, &EnvelopeScope::from_record(&record)).unwrap(),
            Some(record)
        );
    }

    #[test]
    fn d5_envelope_newer_unusable_refuses_old_evidence() {
        let (_dir, _descriptor, store) = new_store();
        let ownership = ingress(&store, "boot", 1, "owner");
        record_ingress_ownership(&store, &ownership).unwrap();
        let first = envelope(1, "boot", "a");
        envelope_mark_pending(
            &store,
            &EnvelopeScope::from_record(&first),
            "boot",
            1,
            &first.request_id,
            &first.request_sha256,
        )
        .unwrap();
        envelope_record(&store, &first).unwrap();
        envelope_clear(&store, &first).unwrap();
        let newer = envelope(2, "boot", "b");
        envelope_mark_pending(
            &store,
            &EnvelopeScope::from_record(&newer),
            "boot",
            2,
            &newer.request_id,
            &newer.request_sha256,
        )
        .unwrap();
        assert_eq!(
            load_latest_envelope(&store, &EnvelopeScope::from_record(&newer)),
            Err(D5StoreError::NewerUnusable)
        );
    }

    #[test]
    fn d5_envelope_forwarded_retry_is_latest_normal() {
        let (_dir, _descriptor, store) = new_store();
        let ownership = ingress(&store, "boot", 1, "owner");
        record_ingress_ownership(&store, &ownership).unwrap();
        let first = envelope(1, "boot", "a");
        let first_scope = EnvelopeScope::from_record(&first);
        envelope_mark_pending(
            &store,
            &first_scope,
            "boot",
            1,
            &first.request_id,
            &first.request_sha256,
        )
        .unwrap();
        envelope_record(&store, &first).unwrap();
        envelope_clear(&store, &first).unwrap();
        let retry = envelope(2, "boot", "b");
        let retry_scope = EnvelopeScope::from_record(&retry);
        envelope_mark_pending(
            &store,
            &retry_scope,
            "boot",
            2,
            &retry.request_id,
            &retry.request_sha256,
        )
        .unwrap();
        envelope_record(&store, &retry).unwrap();
        envelope_clear(&store, &retry).unwrap();
        assert_eq!(
            load_latest_envelope(&store, &retry_scope).unwrap(),
            Some(retry)
        );
    }

    #[test]
    fn d5_envelope_older_completion_cannot_overwrite() {
        let (_dir, _descriptor, store) = new_store();
        let ownership = ingress(&store, "boot", 1, "owner");
        record_ingress_ownership(&store, &ownership).unwrap();
        let older = envelope(1, "boot", "a");
        let scope = EnvelopeScope::from_record(&older);
        envelope_mark_pending(
            &store,
            &scope,
            "boot",
            1,
            &older.request_id,
            &older.request_sha256,
        )
        .unwrap();
        let newer = envelope(2, "boot", "b");
        envelope_mark_pending(
            &store,
            &scope,
            "boot",
            2,
            &newer.request_id,
            &newer.request_sha256,
        )
        .unwrap();
        assert!(matches!(
            envelope_record(&store, &older),
            Err(D5StoreError::CausalConflict | D5StoreError::NewerUnusable)
        ));
        assert_eq!(
            load_latest_envelope(&store, &scope),
            Err(D5StoreError::NewerUnusable)
        );
    }

    #[test]
    fn d5_envelope_unpersistable_request_not_forwarded() {
        let (_dir, _descriptor, store) = new_store();
        let ownership = ingress(&store, "boot", 1, "owner");
        record_ingress_ownership(&store, &ownership).unwrap();
        with_d5_txn(&store, |tx| {
            tx.execute_batch(
                "CREATE TRIGGER d5_fail_both BEFORE INSERT ON d5_envelope_slots
             BEGIN SELECT RAISE(FAIL,'cut all envelope persistence'); END;",
            )
        })
        .unwrap();
        let record = envelope(1, "boot", "a");
        let scope = EnvelopeScope::from_record(&record);
        let persisted = envelope_mark_pending(
            &store,
            &scope,
            "boot",
            1,
            &record.request_id,
            &record.request_sha256,
        );
        assert!(matches!(persisted, Err(D5StoreError::PersistenceFailed(_))));
        assert_eq!(load_latest_envelope(&store, &scope).unwrap(), None);
    }

    #[test]
    fn d5_envelope_persistence_cuts_fail_closed() {
        let (_dir, _descriptor, store) = new_store();
        let ownership = ingress(&store, "boot", 1, "owner");
        record_ingress_ownership(&store, &ownership).unwrap();
        with_d5_txn(&store, |tx| {
            tx.execute_batch(
                "CREATE TRIGGER d5_fail_pending BEFORE INSERT ON d5_envelope_pending
             BEGIN SELECT RAISE(FAIL,'cut pending'); END;",
            )
        })
        .unwrap();
        let record = envelope(1, "boot", "a");
        assert!(matches!(
            envelope_mark_pending(
                &store,
                &EnvelopeScope::from_record(&record),
                "boot",
                1,
                &record.request_id,
                &record.request_sha256
            ),
            Err(D5StoreError::PersistenceFailed(_))
        ));
        assert_eq!(
            load_latest_envelope(&store, &EnvelopeScope::from_record(&record)).unwrap(),
            None
        );
        with_d5_txn(&store, |tx| {
            tx.execute_batch("DROP TRIGGER d5_fail_pending")
        })
        .unwrap();
        envelope_mark_pending(
            &store,
            &EnvelopeScope::from_record(&record),
            "boot",
            1,
            &record.request_id,
            &record.request_sha256,
        )
        .unwrap();
        with_d5_txn(&store, |tx| {
            tx.execute_batch(
                "CREATE TRIGGER d5_fail_record BEFORE UPDATE OF record_json ON d5_envelope_slots
             BEGIN SELECT RAISE(FAIL,'cut record'); END;",
            )
        })
        .unwrap();
        assert!(matches!(
            envelope_record(&store, &record),
            Err(D5StoreError::PersistenceFailed(_))
        ));
        assert_eq!(
            load_latest_envelope(&store, &EnvelopeScope::from_record(&record)),
            Err(D5StoreError::NewerUnusable)
        );
        with_d5_txn(&store, |tx| tx.execute_batch("DROP TRIGGER d5_fail_record")).unwrap();
        envelope_record(&store, &record).unwrap();
        with_d5_txn(&store, |tx| {
            tx.execute_batch(
                "CREATE TRIGGER d5_fail_clear BEFORE DELETE ON d5_envelope_pending
             BEGIN SELECT RAISE(FAIL,'cut clear'); END;",
            )
        })
        .unwrap();
        assert!(matches!(
            envelope_clear(&store, &record),
            Err(D5StoreError::PersistenceFailed(_))
        ));
        assert_eq!(
            load_latest_envelope(&store, &EnvelopeScope::from_record(&record)),
            Err(D5StoreError::NewerUnusable)
        );
    }
}
