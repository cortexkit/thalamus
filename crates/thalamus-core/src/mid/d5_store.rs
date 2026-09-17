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
use sha2::{Digest as ShaDigest, Sha256};
use std::fmt;

const D5_NAMESPACE: &str = "d5_gateway";

const D5_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: "
        CREATE TABLE d5_allocations (
            live INTEGER NOT NULL DEFAULT 1,
            receipt_id TEXT UNIQUE,
            updated_at_ms INTEGER NOT NULL DEFAULT 0,
            fence_generation INTEGER NOT NULL DEFAULT 0,
            revocation_id TEXT,
            release_attempt_id TEXT,
            may_have_replied INTEGER NOT NULL DEFAULT 0,
            send_state TEXT NOT NULL DEFAULT 'open',
            outstanding_json TEXT,
            redeemed_edge_json TEXT,
            attempt_outcome_json TEXT,
            retired INTEGER NOT NULL DEFAULT 0,
            release_proof_json TEXT,
            accepted_carry_json TEXT,
            sealed_receipt_json TEXT,
            admission_ticket_json TEXT,
            predecessor_key TEXT NOT NULL,
            agent TEXT NOT NULL,
            incarnation INTEGER NOT NULL,
            material_json TEXT NOT NULL,
            allocation_id TEXT NOT NULL,
            canonical_attempt_id TEXT NOT NULL,
            allocation_json TEXT NOT NULL,
            created_at_ms INTEGER NOT NULL,
            PRIMARY KEY (allocation_id)
        );
        CREATE UNIQUE INDEX d5_live_material ON d5_allocations(predecessor_key,agent,incarnation,material_json) WHERE live=1;
        CREATE INDEX d5_redeemed_successor ON d5_allocations(agent,json_extract(redeemed_edge_json,'$.successor_key')) WHERE redeemed_edge_json IS NOT NULL;
        CREATE TABLE d5_attempts (
            attempt_outcome_json TEXT,
            admission_bytes INTEGER NOT NULL DEFAULT 0,
            ingress_json TEXT,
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
            request_sha256 TEXT,
            request_id TEXT,
            boot_epoch INTEGER NOT NULL DEFAULT 0,
            pending_record_json TEXT,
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
            request_sha256 TEXT,
            request_id TEXT,
            boot_epoch INTEGER NOT NULL DEFAULT 0,
            record_json TEXT,
            predecessor_key TEXT NOT NULL,
            agent TEXT NOT NULL,
            lineage_id TEXT NOT NULL,
            incarnation INTEGER NOT NULL,
            boot_id TEXT NOT NULL,
            ingress_sequence INTEGER NOT NULL,
            PRIMARY KEY (predecessor_key, agent, lineage_id, incarnation)
        );
        CREATE TABLE d5_fences (
            fence_json TEXT,
            predecessor_key TEXT NOT NULL,
            agent TEXT NOT NULL,
            incarnation INTEGER NOT NULL,
            fence_generation INTEGER NOT NULL,
            PRIMARY KEY (predecessor_key, agent, incarnation)
        );
            CREATE TABLE d5_ingress_boots (
                predecessor_key TEXT NOT NULL,
                agent TEXT NOT NULL,
                incarnation INTEGER NOT NULL,
                boot_id TEXT NOT NULL,
                boot_epoch INTEGER NOT NULL,
                durable_watermark INTEGER NOT NULL,
                causal_base INTEGER NOT NULL,
                PRIMARY KEY(predecessor_key,agent,incarnation)
            );
        ",
}, Migration { version: 2, statements: "
ALTER TABLE d5_allocations ADD COLUMN redeem_request_json TEXT;
ALTER TABLE d5_allocations ADD COLUMN local_transfer_json TEXT;
CREATE INDEX d5_outgoing_owner ON d5_allocations(agent,predecessor_key);
CREATE TABLE d5_ordinary_heads (predecessor_key TEXT NOT NULL, agent TEXT NOT NULL, active_boot_id TEXT NOT NULL, active_process_id TEXT NOT NULL, owner_boot_epoch INTEGER NOT NULL CHECK(owner_boot_epoch>=0), last_epoch INTEGER, last_sequence INTEGER, current_binding TEXT, retired_uncertainty INTEGER NOT NULL, PRIMARY KEY(predecessor_key,agent));
" }];

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum D5StoreError {
    SealMaterialMismatch,
    CarryProofMissing,
    PreservationUnavailable(String),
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
            Self::CarryProofMissing => formatter.write_str("current carry proof is missing"),
            Self::PreservationUnavailable(reason) => {
                write!(formatter, "preservation unavailable: {reason}")
            }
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
    /// A source coordinate, never the serving MID reservation counter.
    pub ordinal: u64,
    pub source_digest: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PositionalAllocation {
    pub allocation_id: String,
    /// Source MIDs and ordinals remain stable across release-separated carries.
    pub messages: Vec<PositionalIdentity>,
    /// A store-owned MID reservation, not a source ordinal or a wire field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reservation_start: Option<u64>,
}

impl PositionalAllocation {
    /// Resolve a serving MID while keeping the source ordinal and identity intact.
    pub fn native_mid(
        &self,
        source_position: u64,
    ) -> Result<crate::d5_protocol::Mid, D5StoreError> {
        let index = self
            .messages
            .iter()
            .position(|message| message.source_position == source_position)
            .ok_or_else(|| D5StoreError::InvalidInput("unknown source position".to_owned()))?;
        let mid = match self.reservation_start {
            Some(start) => {
                crate::mid::mid_for_ordinal(start.checked_add(index as u64).ok_or_else(|| {
                    D5StoreError::InvalidInput("MID reservation exhausted".to_owned())
                })?)
            }
            None => self.messages[index].mid.clone(),
        };
        crate::d5_protocol::Mid::new(mid)
            .map_err(|error| D5StoreError::InvalidInput(error.to_string()))
    }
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
    /// Shared custody can exist even when this particular attempt was refused.
    pub sealed_receipt: Option<ReceiptV1>,
    pub release_authorization: Option<NeverSendAuthorization>,
    pub key: AttemptKey,
    pub lineage_id: String,
    pub ingress_ownership_id: String,
    pub allocation: PositionalAllocation,
    pub admission_ticket: Option<AdmissionTicket>,
    pub receipt_id: Option<String>,
    pub outcome: LocalAttemptOutcome,
    /// This attempt's own outcome; a sibling's positive never replaces its refusal.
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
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

type PriorEnvelopeRow = (i64, i64, Option<String>, Option<String>, Option<String>);
type PendingEnvelopeRow = (String, i64, Option<String>, Option<String>, String, i64);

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
/// Typed operations and defining-module crash-cut tests share this private seam.
fn with_d5_txn<T>(
    store: &MidStore,
    operation: impl FnOnce(&Transaction<'_>) -> rusqlite::Result<T>,
) -> Result<T, D5StoreError> {
    store.with_leased_transaction(operation).map_err(Into::into)
}

pub(crate) fn with_domain_txn<T>(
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

fn with_attempt_txn(
    store: &MidStore,
    key: &AttemptKey,
    operation: impl FnOnce(&Transaction<'_>) -> Result<(), D5StoreError>,
) -> Result<D5AttemptRecord, D5StoreError> {
    with_domain_txn(store, |conn| {
        operation(conn)?;
        load_attempt_on(conn, key)?.ok_or(D5StoreError::Unknown)
    })
}

fn validate_authoritative_sources(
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

/// Required runtime policy; no implicit gateway quota is selected by storage.
#[derive(Debug, Clone, Copy)]
pub struct AdmissionLimits {
    pub attempts: std::num::NonZeroU64,
    pub bytes: std::num::NonZeroU64,
}

/// Persist a newly observed attempt before ticket sampling. The positional
/// allocation is accepted only when every MID is already authoritative in the
/// shared MID sidecar. Mutable authority fields must start empty.
pub fn persist_attempt(
    store: &MidStore,
    attempt: &D5AttemptRecord,
    limits: AdmissionLimits,
) -> Result<D5AttemptRecord, D5StoreError> {
    validate_attempt(attempt)?;
    if attempt.admission_ticket.is_some()
        || attempt.receipt_id.is_some()
        || attempt.sealed_receipt.is_some()
        || attempt.release_authorization.is_some()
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
    let scope = AttemptScope::from_key(&attempt.key);
    let material_json = serde_json::to_string(&attempt.key.material_fingerprint)?;
    with_attempt_txn(store, &attempt.key, |conn| {
        if let Some(existing) = load_attempt_on(conn, &attempt.key)? {
            if existing.lineage_id != attempt.lineage_id
                || existing.ingress_ownership_id != attempt.ingress_ownership_id
                || !same_allocation_proposal(&attempt.allocation, &existing.allocation)
            {
                return Err(D5StoreError::SealMaterialMismatch);
            }
            return Ok(());
        }
        validate_authoritative_sources(conn, &scope.predecessor_key, &attempt.allocation)?;
        require_fence(conn, &scope, attempt.fence_generation)?;
        let ownership_json: Option<String> = conn.query_row(
            "SELECT json_object('scope',json_object('predecessor_key',predecessor_key,'agent',agent,'incarnation',incarnation),'boot_id',boot_id,'watermark',watermark,'sequence_seen',sequence_seen,'ownership_id',ownership_id,'fence_generation',fence_generation,'acquired_at_ms',acquired_at_ms) FROM d5_ingress_ownership WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3 AND ownership_id=?4",
            params![scope.predecessor_key,scope.agent,u64_to_i64(scope.incarnation)?,attempt.ingress_ownership_id], |row| row.get(0)).optional()?;
        let ownership_json = ownership_json.ok_or(D5StoreError::Unknown)?;
        let ownership: IngressOwnership = serde_json::from_str(&ownership_json)?;
        if ownership.scope != scope || ownership.ownership_id != attempt.ingress_ownership_id {
            return Err(D5StoreError::SealMaterialMismatch);
        }
        let live: Option<(String,String,String)> = conn.query_row(
            "SELECT allocation_id,canonical_attempt_id,CASE WHEN retired=1 THEN 'retired' ELSE send_state END FROM d5_allocations WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3 AND material_json=?4 AND live=1",
            params![scope.predecessor_key,scope.agent,u64_to_i64(scope.incarnation)?,material_json], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?))).optional()?;
        let mut allocation = attempt.allocation.clone();
        let mut reserve_end = None;
        let (canonical, new_group) = if let Some((allocation_id, canonical, state)) = live {
            if state != "open" {
                return Err(D5StoreError::SendRevoked);
            }
            let (stored, lineage, outcome): (String,String,Option<String>) = conn.query_row(
                "SELECT g.allocation_json,a.lineage_id,g.attempt_outcome_json FROM d5_allocations g JOIN d5_attempts a ON a.allocation_id=g.allocation_id AND a.attempt_id=g.canonical_attempt_id WHERE g.allocation_id=?1",
                params![allocation_id], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?)))?;
            let stored: PositionalAllocation = serde_json::from_str(&stored)?;
            if !same_allocation_proposal(&allocation, &stored) || lineage != attempt.lineage_id {
                return Err(D5StoreError::SealMaterialMismatch);
            }
            if outcome
                .map(|json| serde_json::from_str::<AttemptOutcome>(&json))
                .transpose()?
                .is_some_and(|outcome| !matches!(outcome, AttemptOutcome::Sealed { .. }))
            {
                return Err(D5StoreError::SendRevoked);
            }
            allocation = stored;
            (canonical, false)
        } else {
            let reused: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM d5_allocations WHERE allocation_id=?1)",
                params![allocation.allocation_id],
                |row| row.get(0),
            )?;
            if reused {
                return Err(D5StoreError::SendRevoked);
            }
            if allocation.reservation_start.is_some() {
                return Err(D5StoreError::InvalidInput(
                    "new groups cannot supply a MID reservation".to_owned(),
                ));
            }
            let mut history = conn.prepare("SELECT allocation_json,attempt_outcome_json,release_proof_json,fence_generation FROM d5_allocations WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3 AND material_json=?4")?;
            let prior = history
                .query_map(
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
                            row.get::<_, Option<String>>(2)?,
                            row.get::<_, i64>(3)?,
                        ))
                    },
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            if !prior.is_empty() {
                let known_none: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM d5_fences WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3 AND fence_generation=?4 AND fence_json=?5)", params![scope.predecessor_key,scope.agent,u64_to_i64(scope.incarnation)?,u64_to_i64(attempt.fence_generation)?,serde_json::to_string(&crate::d5_protocol::PFence::None)?], |row| row.get(0))?;
                if !known_none {
                    return Err(D5StoreError::SendRevoked);
                }
                for (source, outcome, release, generation) in prior {
                    let source: PositionalAllocation = serde_json::from_str(&source)?;
                    if source.messages != allocation.messages
                        || !matches!(
                            serde_json::from_str::<AttemptOutcome>(&outcome)?,
                            AttemptOutcome::Released { .. }
                        )
                        || release.is_none()
                        || attempt.fence_generation < i64_to_u64(generation)?
                    {
                        return Err(D5StoreError::SealMaterialMismatch);
                    }
                }
                let start: i64 = conn.query_row(
                    "SELECT next_ordinal FROM mid_sidecar WHERE session_id=?1",
                    params![scope.predecessor_key],
                    |row| row.get(0),
                )?;
                let start = i64_to_u64(start)?;
                let end = start
                    .checked_add(allocation.messages.len() as u64)
                    .ok_or_else(|| {
                        D5StoreError::InvalidInput("MID high-water exhausted".to_owned())
                    })?;
                u64_to_i64(end)?;
                allocation.reservation_start = Some(start);
                reserve_end = Some(end);
            }
            (attempt.key.attempt_id.to_string(), true)
        };
        let mut admitted = attempt.clone();
        admitted.allocation = allocation.clone();
        let admission_bytes = serde_json::to_vec(&admitted)?.len() + ownership_json.len();
        let (count, bytes): (i64,i64) = conn.query_row("SELECT COUNT(*),COALESCE(SUM(admission_bytes),0) FROM d5_attempts WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3", params![scope.predecessor_key,scope.agent,u64_to_i64(scope.incarnation)?], |row| Ok((row.get(0)?,row.get(1)?)))?;
        if count >= u64_to_i64(limits.attempts.get())?
            || i64_to_u64(bytes)?.saturating_add(admission_bytes as u64) > limits.bytes.get()
        {
            return Err(D5StoreError::InvalidInput(
                "admission quota exhausted".to_owned(),
            ));
        }
        if let Some(end) = reserve_end {
            let changed = conn.execute(
                "UPDATE mid_sidecar SET next_ordinal=?2 WHERE session_id=?1 AND next_ordinal=?3",
                params![
                    scope.predecessor_key,
                    u64_to_i64(end)?,
                    u64_to_i64(allocation.reservation_start.ok_or(D5StoreError::Unknown)?)?
                ],
            )?;
            if changed != 1 {
                return Err(D5StoreError::RetryInFlight);
            }
        }
        if new_group {
            conn.execute("INSERT INTO d5_allocations(predecessor_key,agent,incarnation,material_json,allocation_id,canonical_attempt_id,allocation_json,created_at_ms,fence_generation,updated_at_ms) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)", params![scope.predecessor_key,scope.agent,u64_to_i64(scope.incarnation)?,material_json,allocation.allocation_id,canonical,serde_json::to_string(&allocation)?,attempt.created_at_ms,u64_to_i64(attempt.fence_generation)?,attempt.updated_at_ms])?;
        }
        conn.execute("INSERT INTO d5_attempts(predecessor_key,agent,incarnation,attempt_id,material_json,lineage_id,ingress_ownership_id,allocation_id,admission_ticket_json,receipt_id,outcome,may_have_replied,send_state,release_attempt_id,revocation_id,fence_generation,created_at_ms,updated_at_ms,ingress_json,admission_bytes) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,NULL,NULL,'unknown',0,'open',NULL,NULL,?9,?10,?11,?12,?13)", params![scope.predecessor_key,scope.agent,u64_to_i64(scope.incarnation)?,attempt.key.attempt_id,material_json,attempt.lineage_id,attempt.ingress_ownership_id,allocation.allocation_id,u64_to_i64(attempt.fence_generation)?,attempt.created_at_ms,attempt.updated_at_ms,ownership_json,u64_to_i64(admission_bytes as u64)?])?;
        conn.execute("INSERT INTO d5_attempt_aliases(predecessor_key,agent,incarnation,canonical_attempt_id,alias_attempt_id,is_open,may_have_replied) VALUES(?1,?2,?3,?4,?5,?6,0)", params![scope.predecessor_key,scope.agent,u64_to_i64(scope.incarnation)?,canonical,attempt.key.attempt_id,bool_i64(attempt.alias_open)])?;
        Ok(())
    })
}

fn same_allocation_proposal(
    proposed: &PositionalAllocation,
    stored: &PositionalAllocation,
) -> bool {
    proposed.allocation_id == stored.allocation_id
        && proposed.messages == stored.messages
        && proposed
            .reservation_start
            .is_none_or(|start| Some(start) == stored.reservation_start)
}

/// Load the recovery-relevant attempt for an exact scope. A bound group is
/// preferred over newer unbound aliases, and terminal/outstanding state remains visible.
pub fn load_attempt(
    store: &MidStore,
    scope: &AttemptScope,
) -> Result<Option<D5AttemptRecord>, D5StoreError> {
    let selected = with_d5_txn(store, |conn| {
        conn.query_row(
            "SELECT a.attempt_id,a.material_json FROM d5_attempts a JOIN d5_allocations g ON g.allocation_id=a.allocation_id
             WHERE a.predecessor_key=?1 AND a.agent=?2 AND a.incarnation=?3 AND g.retired=0
             ORDER BY (a.outcome IN ('sealed','redeemed')) DESC,
                      (a.admission_ticket_json IS NOT NULL AND a.outcome='unknown') DESC,
                      (a.admission_ticket_json IS NOT NULL) DESC,g.updated_at_ms DESC,
                      (a.attempt_id=g.canonical_attempt_id) DESC,a.attempt_id ASC LIMIT 1",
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

/// Discover retained recovery work before adopting newly opened scope facts.
/// This read never selects or changes an incarnation. Callers must reconcile each
/// original identity and must not treat the new scope's empty slice as absence.
pub fn load_owner_recovery_attempts(
    store: &MidStore,
    predecessor_key: &crate::d5_protocol::SessionKey,
    agent: &crate::d5_protocol::AgentId,
) -> Result<Vec<D5AttemptRecord>, D5StoreError> {
    let keys = with_d5_txn(store, |conn| {
        let mut statement = conn.prepare(
            "SELECT a.incarnation,a.attempt_id,a.material_json FROM d5_attempts a JOIN d5_allocations g ON g.allocation_id=a.allocation_id
             WHERE a.predecessor_key=?1 AND a.agent=?2 AND g.retired=0
             ORDER BY a.incarnation,a.updated_at_ms,a.attempt_id",
        )?;
        let rows = statement
            .query_map(params![predecessor_key, agent], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    })?;
    keys.into_iter()
        .map(|(incarnation, attempt_id, material_json)| {
            let key = AttemptKey {
                predecessor_key: predecessor_key.clone(),
                agent: agent.clone(),
                material_fingerprint: serde_json::from_str(&material_json)?,
                attempt_id: AttemptId::new(attempt_id)
                    .map_err(|error| D5StoreError::InvalidInput(error.to_string()))?,
                incarnation: i64_to_u64(incarnation)?,
            };
            load_attempt_by_key(store, &key)?.ok_or(D5StoreError::Unknown)
        })
        .collect()
}

/// Final read-only decision for the explicitly uninstalled-client baseline.
/// Both directions are read under one lease: no preliminary empty lookup may
/// conceal incoming custody or an original attempt retained across incarnations.
/// This is not D5 send authority or evidence of physical non-delivery.
pub fn require_no_client_custody(
    store: &MidStore,
    owner: &crate::d5_protocol::SessionKey,
    agent: &crate::d5_protocol::AgentId,
) -> Result<(), D5StoreError> {
    with_domain_txn(store, |conn| {
        let mut statement = conn.prepare("SELECT incarnation,attempt_id,material_json FROM d5_attempts WHERE predecessor_key=?1 AND agent=?2 ORDER BY incarnation,attempt_id")?;
        let rows = statement
            .query_map(params![owner, agent], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for (incarnation, attempt_id, material_json) in rows {
            let key = AttemptKey {
                predecessor_key: owner.clone(),
                agent: agent.clone(),
                incarnation: i64_to_u64(incarnation)?,
                attempt_id: AttemptId::new(attempt_id)
                    .map_err(|error| D5StoreError::InvalidInput(error.to_string()))?,
                material_fingerprint: serde_json::from_str(&material_json)?,
            };
            let record = load_attempt_on(conn, &key)?.ok_or(D5StoreError::Unknown)?;
            if record.sealed_receipt.is_some()
                || (record.outcome == LocalAttemptOutcome::Unknown
                    && record.admission_ticket.is_some())
            {
                return Err(D5StoreError::Unknown);
            }
        }
        match crate::d5_local_transfer::requirements_on(conn, owner, agent)? {
            crate::d5_local_transfer::CustodyRequirements::None => Ok(()),
            _ => Err(D5StoreError::Unknown),
        }
    })
}

/// Find every retained original attempt whose durable redeemed edge targets this
/// successor and agent. This includes aliases and discharged records: callers
/// must inspect the original obligation, not infer one from the result count.
/// Source identities and incarnation are retained unchanged; no cache or legacy
/// descent hop participates in this discovery.
pub fn load_successor_carry_attempts(
    store: &MidStore,
    successor_key: &crate::d5_protocol::SessionKey,
    agent: &crate::d5_protocol::AgentId,
) -> Result<Vec<D5AttemptRecord>, D5StoreError> {
    with_domain_txn(store, |conn| {
        let mut statement = conn.prepare(
            "SELECT a.predecessor_key,a.incarnation,a.attempt_id,a.material_json FROM d5_attempts a JOIN d5_allocations g ON g.allocation_id=a.allocation_id
             WHERE g.agent=?1 AND g.redeemed_edge_json IS NOT NULL AND json_extract(g.redeemed_edge_json,'$.successor_key')=?2
             ORDER BY a.predecessor_key,a.incarnation,a.attempt_id",
        )?;
        let keys = statement
            .query_map(params![agent, successor_key], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        drop(statement);
        keys.into_iter()
            .map(|(predecessor, incarnation, attempt_id, material_json)| {
                let key = AttemptKey {
                    predecessor_key: crate::d5_protocol::SessionKey::new(predecessor)
                        .map_err(|error| D5StoreError::InvalidInput(error.to_string()))?,
                    agent: agent.clone(),
                    incarnation: i64_to_u64(incarnation)?,
                    attempt_id: AttemptId::new(attempt_id)
                        .map_err(|error| D5StoreError::InvalidInput(error.to_string()))?,
                    material_fingerprint: serde_json::from_str(&material_json)?,
                };
                let record = load_attempt_on(conn, &key)?.ok_or(D5StoreError::Unknown)?;
                let edge = record
                    .redeemed_edge
                    .as_ref()
                    .ok_or(D5StoreError::SealMaterialMismatch)?;
                if &edge.successor_key != successor_key
                    || &edge.agent != agent
                    || record.outstanding_carry.is_none()
                {
                    return Err(D5StoreError::SealMaterialMismatch);
                }
                Ok(record)
            })
            .collect()
    })
}

pub fn load_recovery_attempts(
    store: &MidStore,
    scope: &AttemptScope,
) -> Result<Vec<D5AttemptRecord>, D5StoreError> {
    let keys = with_d5_txn(store, |conn| {
        let mut statement = conn.prepare(
            "SELECT a.attempt_id,a.material_json FROM d5_attempts a JOIN d5_allocations g ON g.allocation_id=a.allocation_id
             WHERE a.predecessor_key=?1 AND a.agent=?2 AND a.incarnation=?3 AND g.retired=0
             ORDER BY a.updated_at_ms,a.attempt_id",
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
    with_domain_txn(store, |conn| load_attempt_on(conn, key))
}

pub(crate) fn load_attempt_on(
    conn: &Connection,
    key: &AttemptKey,
) -> Result<Option<D5AttemptRecord>, D5StoreError> {
    let row = conn
        .query_row(
            "SELECT a.material_json,a.lineage_id,a.ingress_ownership_id,a.allocation_id,
                    a.admission_ticket_json,a.receipt_id,a.outcome,g.may_have_replied,g.send_state,
                    (SELECT f.fence_generation FROM d5_fences f WHERE f.predecessor_key=a.predecessor_key AND f.agent=a.agent AND f.incarnation=a.incarnation),a.created_at_ms,
                    MAX(a.updated_at_ms,g.updated_at_ms),g.allocation_json,
                    a.attempt_outcome_json,g.redeemed_edge_json,g.outstanding_json,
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
        local_receipt,
        local_outcome,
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
        _ => local_receipt,
    };
    let outcome = attempt_outcome.as_ref().map_or_else(
        || LocalAttemptOutcome::from_sql(&local_outcome),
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
                    AttemptId::new(value)
                        .map_err(|error| domain_sql(D5StoreError::InvalidInput(error.to_string())))
                })
            })
            .collect::<rusqlite::Result<Vec<_>>>()?;
        aliases
    };
    let (sealed, release): (Option<String>, Option<String>) = conn.query_row(
        "SELECT sealed_receipt_json,release_proof_json FROM d5_allocations WHERE allocation_id=?1",
        params![_allocation_id],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    Ok(Some(D5AttemptRecord {
        sealed_receipt: sealed.map(|json| serde_json::from_str(&json)).transpose()?,
        release_authorization: release
            .map(|json| serde_json::from_str(&json))
            .transpose()?,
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
}

/// Scope-matched durable compare-and-set for one attempt's original ticket.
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
            "SELECT admission_ticket_json FROM d5_attempts WHERE allocation_id=?1 AND attempt_id=?2",
            params![allocation_id, key.attempt_id],
            |row| row.get(0),
        )?;
        if let Some(bound) = bound {
            return if bound == ticket_json {
                Ok(())
            } else {
                Err(D5StoreError::TicketAlreadyBound)
            };
        }
        let state: (String,String) = conn.query_row("SELECT g.send_state,a.outcome FROM d5_allocations g JOIN d5_attempts a ON a.allocation_id=g.allocation_id WHERE g.allocation_id=?1 AND a.attempt_id=?2", params![allocation_id,key.attempt_id], |row| Ok((row.get(0)?,row.get(1)?)))?;
        if state.0 != "open" || !matches!(state.1.as_str(), "unknown" | "sealed") {
            return Err(D5StoreError::SendRevoked);
        }
        let changed = conn.execute(
            "UPDATE d5_attempts SET admission_ticket_json=?2 WHERE allocation_id=?1 AND attempt_id=?3 AND admission_ticket_json IS NULL",
            params![allocation_id,ticket_json,key.attempt_id],
        )?;
        if changed != 1 {
            return Err(D5StoreError::RetryInFlight);
        }
        conn.execute(
            "UPDATE d5_allocations SET admission_ticket_json=?2 WHERE allocation_id=?1 AND canonical_attempt_id=?3",
            params![allocation_id, ticket_json, key.attempt_id],
        )?;
        Ok(())
    })
}

pub(crate) fn allocation_for_key(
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

fn validate_sealed_budget(budget: &crate::d5_protocol::BudgetRecord) -> Result<(), D5StoreError> {
    use crate::d5_protocol::{BudgetEvidenceState, Known};
    fn known<T>(value: &Known<T>) -> bool {
        matches!(value, Known::Known { .. })
    }
    let estimates = &budget.estimates;
    if budget.schema_version != 1
        || budget.geometry_wire.usable_soft == 0
        || budget.geometry_wire.usable_hard == 0
        || budget.reserve_accounting != budget.geometry_wire.reserve_accounting
        || budget.envelope_id.is_none()
        || budget.request_sha256.is_none()
        || !matches!(
            budget.budget_evidence,
            BudgetEvidenceState::Fresh | BudgetEvidenceState::Aged { .. }
        )
        || !known(&budget.output_reserve_mc)
        || !known(&budget.policy_reserve)
        || !known(&budget.estimator)
        || !known(&estimates.system)
        || !known(&estimates.tools)
        || !known(&estimates.m0)
        || !known(&estimates.m1)
        || !known(&estimates.carry)
        || !known(&estimates.policy)
        || !known(&estimates.total_input_x)
        || !known(&budget.soft_declared)
        || !known(&budget.hard_declared)
        || !known(&budget.soft_bounded)
        || !known(&budget.fit_soft)
        || !known(&budget.hard_required)
        || !known(&budget.clamp_applied)
        || !known(&budget.encoded_bytes)
        || budget.soft_ok != (Known::Known { value: true })
        || budget.hard_ok != (Known::Known { value: true })
        || !budget.failed_caps.is_empty()
        || !budget.unknown_inputs.is_empty()
    {
        return Err(D5StoreError::SealMaterialMismatch);
    }
    fn value<T>(known: &Known<T>) -> Result<&T, D5StoreError> {
        match known {
            Known::Known { value } => Ok(value),
            Known::Unknown { .. } => Err(D5StoreError::SealMaterialMismatch),
        }
    }
    let mismatch = D5StoreError::SealMaterialMismatch;
    let soft = budget.geometry_wire.usable_soft;
    let hard = budget.geometry_wire.usable_hard;
    let bounded = soft.min(hard);
    let reserve = value(&budget.output_reserve_mc)?.tokens;
    let input = *value(&estimates.total_input_x)?;
    if reserve > bounded {
        return Err(mismatch);
    }
    let fit_soft = match budget.reserve_accounting {
        crate::d5_protocol::ReserveAccounting::OnceCarved => bounded,
        crate::d5_protocol::ReserveAccounting::NoneDeclared => {
            bounded.checked_sub(reserve).ok_or(mismatch.clone())?
        }
    };
    let hard_required = input.checked_add(reserve).ok_or(mismatch.clone())?;
    if *value(&budget.soft_declared)? != soft
        || *value(&budget.hard_declared)? != hard
        || *value(&budget.soft_bounded)? != bounded
        || *value(&budget.fit_soft)? != fit_soft
        || *value(&budget.hard_required)? != hard_required
        || input > fit_soft
        || hard_required > hard
    {
        return Err(mismatch);
    }
    Ok(())
}

fn immutable_receipt_matches(old: &ReceiptV1, new: &ReceiptV1) -> bool {
    let mut comparable = new.clone();
    comparable.aliases = old.aliases.clone();
    comparable == *old && old.aliases.iter().all(|alias| new.aliases.contains(alias))
}

pub(crate) fn validate_sealed_custody(
    conn: &Connection,
    key: &AttemptKey,
    allocation_id: &str,
    receipt: &ReceiptV1,
) -> Result<(), D5StoreError> {
    use crate::d5_protocol::Representation;
    let mismatch = D5StoreError::SealMaterialMismatch;
    let sealed = receipt.sealed_state.as_ref().ok_or(mismatch.clone())?;
    let refs = receipt.refs.as_ref().ok_or(mismatch.clone())?;
    let manifest = receipt.manifest.as_ref().ok_or(mismatch.clone())?;
    if receipt.state != ReceiptState::Sealed
        || receipt.schema_version != 1
        || receipt.owner_key != key.predecessor_key
        || receipt.predecessor_key != key.predecessor_key
        || receipt.agent != key.agent
        || receipt.incarnation != key.incarnation
        || receipt.material_fingerprint != key.material_fingerprint
        || receipt.successor_key.is_some()
        || receipt.representation != Representation::Carry
        || receipt.frontiers.is_none()
        || receipt.sealed_at.is_none()
        || receipt.released_at.is_some()
        || receipt.refusal.is_some()
        || receipt.negative.is_some()
        || receipt.edge.is_some()
        || receipt.post_redeem.is_some()
        || manifest.schema_version != 1
        || manifest.encoding_version != 1
        || manifest.normalization_version != 1
        || sealed.applied_state_hash != refs.applied_state_hash
        || sealed.epoch_after <= sealed.epoch_before
        || receipt.aliases.is_empty()
    {
        return Err(mismatch);
    }
    validate_sealed_budget(&receipt.budget)?;
    if Digest::new(refs.archive_id.as_str()).is_err()
        || refs.manifest_digest != manifest_digest(manifest)
    {
        return Err(mismatch);
    }
    let allocation: String = conn.query_row(
        "SELECT allocation_json FROM d5_allocations WHERE allocation_id=?1",
        params![allocation_id],
        |row| row.get(0),
    )?;
    let allocation: PositionalAllocation = serde_json::from_str(&allocation)?;
    if let Some(start) = allocation.reservation_start {
        let high_water: i64 = conn.query_row(
            "SELECT next_ordinal FROM mid_sidecar WHERE session_id=?1",
            params![key.predecessor_key],
            |row| row.get(0),
        )?;
        let end = start
            .checked_add(allocation.messages.len() as u64)
            .ok_or(mismatch.clone())?;
        if end > i64_to_u64(high_water)? {
            return Err(mismatch);
        }
    }
    for position in &allocation.messages {
        let native_mid = allocation.native_mid(position.source_position)?;
        if !manifest.messages.iter().any(|message| {
            message.native_mid == native_mid
                && message.ordinal == position.ordinal
                && message.native_position == Some(position.source_position)
                && message.blocks.iter().all(|block| {
                    block.predecessor_identity.mid.as_str() == position.mid
                        && block.predecessor_identity.ordinal == position.ordinal
                })
        }) {
            return Err(mismatch);
        }
    }
    let reused_receipt: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM d5_allocations WHERE receipt_id=?1 AND allocation_id!=?2)",
        params![receipt.receipt_id.as_str(), allocation_id],
        |row| row.get(0),
    )?;
    if reused_receipt {
        return Err(mismatch);
    }
    if allocation.reservation_start.is_some() {
        let mut prior = conn.prepare("SELECT sealed_receipt_json FROM d5_allocations WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3 AND material_json=?4 AND allocation_id!=?5 AND sealed_receipt_json IS NOT NULL")?;
        let receipts = prior
            .query_map(
                params![
                    key.predecessor_key,
                    key.agent,
                    u64_to_i64(key.incarnation)?,
                    serde_json::to_string(&key.material_fingerprint)?,
                    allocation_id
                ],
                |row| row.get::<_, String>(0),
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for old in receipts {
            let old: ReceiptV1 = serde_json::from_str(&old)?;
            if old.recognition_token == receipt.recognition_token
                || old
                    .refs
                    .as_ref()
                    .is_some_and(|old| old.archive_id == refs.archive_id)
                || old.sealed_state.as_ref().is_some_and(|old| {
                    sealed.epoch_before < old.epoch_after
                        || sealed.fence_generation <= old.fence_generation
                })
            {
                return Err(mismatch);
            }
        }
    }
    for (index, message) in manifest.messages.iter().enumerate() {
        if message.blocks.is_empty()
            || manifest.messages[..index]
                .iter()
                .any(|old| old.native_mid == message.native_mid || old.ordinal >= message.ordinal)
        {
            return Err(mismatch);
        }
        for (index, block) in message.blocks.iter().enumerate() {
            if block.index != index as u64 || block.predecessor_identity.ordinal != message.ordinal
            {
                return Err(mismatch);
            }
        }
    }
    for (index, alias) in receipt.aliases.iter().enumerate() {
        if receipt.aliases[..index]
            .iter()
            .any(|prior| prior.attempt_id == alias.attempt_id)
        {
            return Err(mismatch);
        }
        let row: Option<(String, String, Option<String>)> = conn.query_row(
            "SELECT lineage_id,ingress_json,admission_ticket_json FROM d5_attempts WHERE allocation_id=?1 AND attempt_id=?2 AND outcome!='refused'",
            params![allocation_id, alias.attempt_id], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?))).optional()?;
        let (lineage, ingress, ticket) = row.ok_or(mismatch.clone())?;
        let ownership: IngressOwnership = serde_json::from_str(&ingress)?;
        let ticket: AdmissionTicket = serde_json::from_str(&ticket.ok_or(mismatch.clone())?)?;
        if lineage != receipt.lineage_id.as_str()
            || ownership.scope != AttemptScope::from_key(key)
            || alias.ticket != ticket
        {
            return Err(mismatch);
        }
        if alias.attempt_id == receipt.attempt_id
            && (ownership.ownership_id != receipt.ingress.ownership_id.as_str()
                || ownership.boot_id != receipt.ingress.boot_id.as_str()
                || ownership.watermark != receipt.ingress.watermark
                || ownership.sequence_seen != receipt.ingress.sequence_seen
                || ticket != receipt.admission_ticket)
        {
            return Err(mismatch);
        }
    }
    Ok(())
}

pub fn record_prepare_result(
    store: &MidStore,
    key: &AttemptKey,
    result: &crate::d5_protocol::PrepareResult,
) -> Result<D5AttemptRecord, D5StoreError> {
    record_outcome(
        store,
        key,
        &result.attempt_outcome,
        result.fence_generation,
        &result.p_fence,
    )
}

/// Persist a bound attempt's authoritative resolution. Redeemed resolution without
/// a locally stored edge requires the MC redeem replay, never a fabricated edge.
pub fn record_resolve_result(
    store: &MidStore,
    key: &AttemptKey,
    result: &crate::d5_protocol::ResolveResult,
) -> Result<D5AttemptRecord, D5StoreError> {
    let crate::d5_protocol::ResolveResult::Resolved {
        attempt_outcome: Some(outcome),
        p_fence,
        fence_generation,
        ..
    } = result
    else {
        return Err(D5StoreError::InvalidInput(
            "expected bound attempt resolution".to_owned(),
        ));
    };
    record_outcome(store, key, outcome, *fence_generation, p_fence)
}

fn record_outcome(
    store: &MidStore,
    key: &AttemptKey,
    outcome: &AttemptOutcome,
    fence_generation: u64,
    p_fence: &crate::d5_protocol::PFence,
) -> Result<D5AttemptRecord, D5StoreError> {
    if let AttemptOutcome::Sealed { receipt } = outcome {
        if !matches!(p_fence, crate::d5_protocol::PFence::Sealed { receipt_id } if receipt_id == &receipt.receipt_id)
        {
            return Err(D5StoreError::SealMaterialMismatch);
        }
    }
    let outcome_json = serde_json::to_string(outcome)?;
    with_attempt_txn(store, key, |conn| {
        let (allocation_id, _, lineage_id) = allocation_for_key(conn, key)?;
        if !matches!(outcome, AttemptOutcome::Released { .. }) {
            persist_fence(
                conn,
                &AttemptScope::from_key(key),
                fence_generation,
                p_fence,
            )?;
        }
        let ticket_json: Option<String> = conn.query_row(
            "SELECT admission_ticket_json FROM d5_attempts WHERE allocation_id=?1 AND attempt_id=?2",
            params![allocation_id, key.attempt_id],
            |row| row.get(0),
        )?;
        let ticket: AdmissionTicket =
            serde_json::from_str(&ticket_json.ok_or(D5StoreError::Unknown)?)?;
        let local: Option<String> = conn.query_row(
            "SELECT attempt_outcome_json FROM d5_attempts WHERE allocation_id=?1 AND attempt_id=?2",
            params![allocation_id, key.attempt_id],
            |row| row.get(0),
        )?;
        if let Some(local) = &local {
            if matches!(
                serde_json::from_str::<AttemptOutcome>(local)?,
                AttemptOutcome::Refused { .. }
            ) {
                return if local == &outcome_json {
                    Ok(())
                } else {
                    Err(D5StoreError::SealMaterialMismatch)
                };
            }
        }
        // Negative authority belongs to the original ticketed attempt, not to F.
        if let AttemptOutcome::Refused { negative, .. } = outcome {
            if local.is_some() {
                return Err(D5StoreError::SealMaterialMismatch);
            }
            let bound = match negative {
                crate::d5_protocol::NegativeProof::TombstoneRow {
                    attempt_id,
                    incarnation,
                } => attempt_id == &key.attempt_id && *incarnation == key.incarnation,
                crate::d5_protocol::NegativeProof::GenerationFence {
                    incarnation,
                    invalidated_ticket_generation,
                    fenced_by,
                } => {
                    *incarnation == key.incarnation
                        && *invalidated_ticket_generation == ticket.resolve_generation
                        && Some(*fenced_by) == ticket.resolve_generation.checked_add(1)
                }
            };
            if !bound {
                return Err(D5StoreError::SealMaterialMismatch);
            }
            conn.execute("UPDATE d5_attempts SET outcome='refused',attempt_outcome_json=?3,receipt_id=NULL WHERE allocation_id=?1 AND attempt_id=?2", params![allocation_id,key.attempt_id,outcome_json])?;
            return Ok(());
        }
        let existing: Option<String> = conn.query_row(
            "SELECT attempt_outcome_json FROM d5_allocations WHERE allocation_id=?1",
            params![allocation_id],
            |row| row.get(0),
        )?;
        if let AttemptOutcome::Released { receipt_id } = outcome {
            let state: String = conn.query_row(
                "SELECT send_state FROM d5_allocations WHERE allocation_id=?1",
                params![allocation_id],
                |row| row.get(0),
            )?;
            let prior: AttemptOutcome =
                serde_json::from_str(existing.as_deref().ok_or(D5StoreError::Unknown)?)?;
            let matching = match prior {
                AttemptOutcome::Sealed { receipt } => receipt.receipt_id == *receipt_id,
                AttemptOutcome::Released { receipt_id: prior } => prior == *receipt_id,
                _ => false,
            };
            if state != "never_send" || !matching {
                return Err(D5StoreError::SealMaterialMismatch);
            }
            conn.execute(
                "UPDATE d5_allocations SET attempt_outcome_json=?2,live=0,fence_generation=MAX(fence_generation,?3) WHERE allocation_id=?1",
                params![allocation_id, outcome_json,u64_to_i64(fence_generation)?],
            )?;
            conn.execute(
                "UPDATE d5_attempts SET outcome='released',receipt_id=?2,attempt_outcome_json=?3 WHERE allocation_id=?1 AND outcome IN ('sealed','released')",
                params![allocation_id, receipt_id.as_str(),outcome_json],
            )?;
            persist_fence(
                conn,
                &AttemptScope::from_key(key),
                fence_generation,
                p_fence,
            )?;
            return Ok(());
        }
        if existing.as_deref() == Some(outcome_json.as_str()) {
            return Ok(());
        }
        if let Some(existing) = existing {
            let existing: AttemptOutcome = serde_json::from_str(&existing)?;
            if let (
                AttemptOutcome::Sealed { receipt: old },
                AttemptOutcome::Sealed { receipt: new },
            ) = (&existing, outcome)
            {
                if immutable_receipt_matches(new, old) {
                    return Ok(());
                }
            }
            let compatible_alias_refresh = matches!(
                (&existing,outcome),
                (AttemptOutcome::Sealed { receipt: old },AttemptOutcome::Sealed { receipt: new })
                    if immutable_receipt_matches(old, new)
            );
            if !compatible_alias_refresh {
                return Err(D5StoreError::SealMaterialMismatch);
            }
        }
        let (state, receipt_id) = match outcome {
            AttemptOutcome::Sealed { receipt } => {
                if receipt.schema_version != 1
                    || receipt.state != ReceiptState::Sealed
                    || receipt.predecessor_key != key.predecessor_key
                    || receipt.agent != key.agent
                    || receipt.incarnation != key.incarnation
                    || receipt.material_fingerprint != key.material_fingerprint
                    || receipt.lineage_id.as_str() != lineage_id
                    || (receipt.attempt_id == key.attempt_id && receipt.admission_ticket != ticket)
                {
                    return Err(D5StoreError::SealMaterialMismatch);
                }
                validate_sealed_custody(conn, key, &allocation_id, receipt)?;
                if !receipt
                    .aliases
                    .iter()
                    .any(|alias| alias.attempt_id == key.attempt_id)
                    || !receipt.aliases.iter().any(|alias| {
                        alias.attempt_id == receipt.attempt_id
                            && alias.ticket == receipt.admission_ticket
                    })
                {
                    return Err(D5StoreError::SealMaterialMismatch);
                }
                ("sealed", Some(receipt.receipt_id.to_string()))
            }
            AttemptOutcome::Refused { .. } => {
                unreachable!("attempt-local refusal was handled before shared custody")
            }
            AttemptOutcome::Redeemed { .. } => {
                return Err(D5StoreError::InvalidInput(
                    "use record_redeem_result to persist the exact edge".to_owned(),
                ))
            }
            AttemptOutcome::Released { .. } => {
                return Err(D5StoreError::InvalidInput(
                    "use record_release_result to persist release".to_owned(),
                ))
            }
        };
        if let AttemptOutcome::Sealed { receipt } = outcome {
            conn.execute(
                "UPDATE d5_allocations SET sealed_receipt_json=?2,receipt_id=?3 WHERE allocation_id=?1",
                params![allocation_id, serde_json::to_string(receipt)?,receipt.receipt_id.as_str()],
            )?;
        }
        conn.execute(
            "UPDATE d5_allocations SET attempt_outcome_json=?2,updated_at_ms=MAX(updated_at_ms,created_at_ms)
             WHERE allocation_id=?1",
            params![allocation_id,outcome_json])?;
        if let AttemptOutcome::Sealed { receipt } = outcome {
            for alias in &receipt.aliases {
                conn.execute("UPDATE d5_attempts SET outcome=?2,receipt_id=?3,attempt_outcome_json=?4 WHERE allocation_id=?1 AND attempt_id=?5", params![allocation_id,state,receipt_id,outcome_json,alias.attempt_id])?;
            }
        }
        Ok(())
    })
}

pub fn record_redeem_result(
    store: &MidStore,
    key: &AttemptKey,
    result: &crate::d5_protocol::RedeemResult,
) -> Result<D5AttemptRecord, D5StoreError> {
    let crate::d5_protocol::RedeemResult::Redeemed {
        receipt_id,
        edge,
        fence_generation,
        ..
    } = result
    else {
        return Err(D5StoreError::InvalidInput(
            "redeem did not succeed".to_owned(),
        ));
    };
    let edge = edge.as_ref();
    if edge.continuation_identity.receipt_id != *receipt_id {
        return Err(D5StoreError::SealMaterialMismatch);
    }
    with_attempt_txn(store, key, |conn| {
        let (allocation_id, _, lineage_id) = allocation_for_key(conn, key)?;
        let (prior_edge, saved_request): (Option<String>, Option<String>) = conn.query_row(
            "SELECT redeemed_edge_json,redeem_request_json FROM d5_allocations WHERE allocation_id=?1", [&allocation_id], |row| Ok((row.get(0)?, row.get(1)?)))?;
        if prior_edge.is_none() || saved_request.is_some() {
            crate::d5_local_transfer::require_redeem_request_on(conn, key, edge)?;
        }
        persist_fence(
            conn,
            &AttemptScope::from_key(key),
            *fence_generation,
            &crate::d5_protocol::PFence::Redeemed {
                successor_key: edge.successor_key.clone(),
            },
        )?;
        let send_state: String = conn.query_row(
            "SELECT send_state FROM d5_allocations WHERE allocation_id=?1",
            params![allocation_id],
            |row| row.get(0),
        )?;
        if send_state != "open" {
            return Err(D5StoreError::SendRevoked);
        }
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
            let stored_edge: Option<LineageEdge> = stored_edge
                .map(|json| serde_json::from_str(&json))
                .transpose()?;
            return if stored_edge.as_ref() == Some(edge) {
                crate::d5_local_transfer::ensure_redeemed_on(conn, &allocation_id)
            } else {
                Err(D5StoreError::SealMaterialMismatch)
            };
        };
        if edge.predecessor_key != key.predecessor_key
            || edge.agent != key.agent
            || edge.material_fingerprint != key.material_fingerprint
            || edge.lineage_id.as_str() != lineage_id
            || edge.continuation_identity.receipt_id != receipt.receipt_id
            || edge.continuation_identity.recognition_token != receipt.recognition_token
            || receipt.frontiers.as_ref().is_none_or(|frontiers| {
                frontiers.native_continuation_identity != edge.native_continuation_identity
            })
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
            "UPDATE d5_attempts SET outcome='redeemed',receipt_id=?2,attempt_outcome_json=?3 WHERE allocation_id=?1 AND outcome='sealed'",
            params![allocation_id, receipt.receipt_id.to_string(),serde_json::to_string(&outcome)?],
        )?;
        crate::d5_local_transfer::ensure_redeemed_on(conn, &allocation_id)
    })
}

/// Validate and publish local carry evidence atomically with its obligation state.
/// MC owns applied state; this store does not materialize or verify MC history.
/// Call only after the independent native/provider checks have accepted this pass.
/// `returned` is the canonical pre-gateway-marker message array, not archive originals.
/// Ordinary callers must check local outstanding custody before constructing this
/// view or calling this method. With no retained carry, this method is write-free
/// and does not inspect the view. An explicit proof replay for retained, discharged
/// custody still validates current bytes and versions; discharge is not a waiver.
pub fn accept_carry_pass(
    store: &MidStore,
    key: &AttemptKey,
    proof: &crate::d5_protocol::CarryProjectionV1,
    returned: &[crate::d5_returned::ReturnedMessageViewV1],
    folded_frontier: Option<u64>,
) -> Result<D5AttemptRecord, D5StoreError> {
    with_attempt_txn(store, key, |conn| {
        accept_carry_pass_on(conn, key, proof, returned, folded_frontier)
    })
}

pub(crate) fn accept_carry_pass_on(
    conn: &Connection,
    key: &AttemptKey,
    proof: &crate::d5_protocol::CarryProjectionV1,
    returned: &[crate::d5_returned::ReturnedMessageViewV1],
    folded_frontier: Option<u64>,
) -> Result<(), D5StoreError> {
    let current = load_attempt_on(conn, key)?.ok_or(D5StoreError::SealMaterialMismatch)?;
    if current.outstanding_carry.is_none() {
        return Ok(());
    }
    let (allocation_id, _, _) = allocation_for_key(conn, key)?;
    let (custody, edge, outstanding, accepted): (String, String, String, Option<String>) = conn.query_row(
            "SELECT sealed_receipt_json,redeemed_edge_json,outstanding_json,accepted_carry_json FROM d5_allocations WHERE allocation_id=?1 AND attempt_outcome_json IS NOT NULL",
            params![allocation_id], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?)))?;
    let receipt: ReceiptV1 = serde_json::from_str(&custody)?;
    let edge: LineageEdge = serde_json::from_str(&edge)?;
    let mut outstanding: OutstandingCarry = serde_json::from_str(&outstanding)?;
    let previous: Option<AcceptedCarryState> = accepted
        .map(|json| serde_json::from_str(&json))
        .transpose()?;
    if (outstanding.discharged && previous.is_none())
        || previous.as_ref().is_some_and(|old| {
            matches!(
                old.proof.coverage_proof.as_slice(),
                [crate::d5_protocol::CoverageProofV1::Discharged { .. }]
            ) != outstanding.discharged
        })
    {
        return Err(D5StoreError::Unknown);
    }
    crate::d5_local_transfer::require_completion_version_on(
        conn,
        &allocation_id,
        &receipt,
        &edge,
        proof,
        folded_frontier,
    )?;
    let discharged = validate_carry_pass(
        conn,
        &receipt,
        &edge,
        previous.as_ref(),
        proof,
        returned,
        folded_frontier,
    )?;
    if outstanding.discharged && !discharged {
        return Err(D5StoreError::SealMaterialMismatch);
    }
    let mut units = previous
        .as_ref()
        .map(|old| old.units.clone())
        .unwrap_or_default();
    for unit in &proof.projection_digest.units {
        units.retain(|old| old.record.unit != unit.unit);
        units.push(AcceptedUnit {
            row_version: proof.row_version,
            record: unit.clone(),
        });
    }
    let accepted = AcceptedCarryState {
        proof: proof.clone(),
        units,
        folded_frontier,
    };
    if previous
        .as_ref()
        .is_some_and(|old| old.proof.row_version == proof.row_version && old != &accepted)
    {
        return Err(D5StoreError::SealMaterialMismatch);
    }
    conn.execute(
        "UPDATE d5_allocations SET accepted_carry_json=?2 WHERE allocation_id=?1",
        params![allocation_id, serde_json::to_string(&accepted)?],
    )?;
    outstanding.discharged = discharged;
    conn.execute(
        "UPDATE d5_allocations SET outstanding_json=?2 WHERE allocation_id=?1",
        params![allocation_id, serde_json::to_string(&outstanding)?],
    )?;
    Ok(())
}

pub fn register_ingress_boot(
    store: &MidStore,
    scope: &AttemptScope,
    boot_id: &str,
) -> Result<IngressBootRegistration, D5StoreError> {
    with_domain_txn(store, |conn| register_ingress_boot_on(conn, scope, boot_id))
}

pub(crate) fn register_ingress_boot_on(
    conn: &Connection,
    scope: &AttemptScope,
    boot_id: &str,
) -> Result<IngressBootRegistration, D5StoreError> {
    if boot_id.is_empty() {
        return Err(D5StoreError::InvalidInput("boot id is empty".to_owned()));
    }
    let current: Option<(String, i64, i64, i64)> = conn
        .query_row(
            "SELECT boot_id,boot_epoch,durable_watermark,causal_base FROM d5_ingress_boots
             WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3",
            params![
                scope.predecessor_key,
                scope.agent,
                u64_to_i64(scope.incarnation)?
            ],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional()?;
    let (epoch, watermark) = match current {
        Some((current, epoch, _, watermark)) if current == boot_id => {
            (i64_to_u64(epoch)?, i64_to_u64(watermark)?)
        }
        Some((_, epoch, watermark, _)) => (
            i64_to_u64(epoch)?
                .checked_add(1)
                .ok_or_else(|| D5StoreError::InvalidInput("boot epoch exhausted".to_owned()))?,
            i64_to_u64(watermark)?,
        ),
        None => (0, 0),
    };
    conn.execute(
            "INSERT INTO d5_ingress_boots(predecessor_key,agent,incarnation,boot_id,boot_epoch,durable_watermark,causal_base)
             VALUES(?1,?2,?3,?4,?5,?6,?6)
             ON CONFLICT(predecessor_key,agent,incarnation) DO UPDATE SET boot_id=excluded.boot_id,boot_epoch=excluded.boot_epoch,causal_base=excluded.causal_base",
            params![scope.predecessor_key,scope.agent,u64_to_i64(scope.incarnation)?,boot_id,u64_to_i64(epoch)?,u64_to_i64(watermark)?])?;
    Ok(IngressBootRegistration {
        boot_id: boot_id.to_owned(),
        boot_epoch: epoch,
        durable_watermark: watermark,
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
        require_fence(conn, &ownership.scope, ownership.fence_generation)?;
        let registration: Option<(String, i64, i64)> = conn
            .query_row(
                "SELECT boot_id,boot_epoch,causal_base FROM d5_ingress_boots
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
                u64_to_i64(
                    ownership
                        .watermark
                        .checked_add(ownership.sequence_seen)
                        .ok_or_else(|| D5StoreError::InvalidInput(
                            "ingress watermark exhausted".to_owned()
                        ))?
                )?
            ],
        )?;
        Ok(())
    })
}

pub(crate) fn require_fence(
    conn: &Connection,
    scope: &AttemptScope,
    generation: u64,
) -> Result<(), D5StoreError> {
    let known: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM d5_fences WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3 AND fence_generation=?4 AND fence_json IS NOT NULL)", params![scope.predecessor_key,scope.agent,u64_to_i64(scope.incarnation)?,u64_to_i64(generation)?], |row| row.get(0))?;
    if known {
        Ok(())
    } else {
        Err(D5StoreError::Unknown)
    }
}

fn persist_fence(
    conn: &Connection,
    scope: &AttemptScope,
    generation: u64,
    fence: &crate::d5_protocol::PFence,
) -> Result<(), D5StoreError> {
    let json = serde_json::to_string(fence)?;
    let prior: Option<(i64,Option<String>)> = conn.query_row("SELECT fence_generation,fence_json FROM d5_fences WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3", params![scope.predecessor_key,scope.agent,u64_to_i64(scope.incarnation)?], |row| Ok((row.get(0)?,row.get(1)?))).optional()?;
    if let Some((old, old_json)) = prior {
        if generation < i64_to_u64(old)? {
            // A late positive contradicts cached freedom. Keep the high-water,
            // but require reconciliation rather than returning that freedom.
            if !matches!(fence, crate::d5_protocol::PFence::None)
                && old_json
                    .as_deref()
                    .map(serde_json::from_str::<crate::d5_protocol::PFence>)
                    .transpose()?
                    == Some(crate::d5_protocol::PFence::None)
            {
                conn.execute("UPDATE d5_fences SET fence_json=NULL WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3", params![scope.predecessor_key,scope.agent,u64_to_i64(scope.incarnation)?])?;
            }
            return Ok(());
        }
        if generation == i64_to_u64(old)? && old_json.as_ref().is_some_and(|old| &json != old) {
            return Err(D5StoreError::CausalConflict);
        }
    }
    if matches!(fence, crate::d5_protocol::PFence::None) {
        let mut statement = conn.prepare("SELECT attempt_outcome_json FROM d5_allocations WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3 AND attempt_outcome_json IS NOT NULL")?;
        let outcomes = statement
            .query_map(
                params![
                    scope.predecessor_key,
                    scope.agent,
                    u64_to_i64(scope.incarnation)?
                ],
                |row| row.get::<_, String>(0),
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for outcome in outcomes {
            if matches!(
                serde_json::from_str::<AttemptOutcome>(&outcome)?,
                AttemptOutcome::Sealed { .. } | AttemptOutcome::Redeemed { .. }
            ) {
                return Err(D5StoreError::CausalConflict);
            }
        }
    }
    conn.execute("INSERT INTO d5_fences(predecessor_key,agent,incarnation,fence_generation,fence_json) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(predecessor_key,agent,incarnation) DO UPDATE SET fence_generation=excluded.fence_generation,fence_json=excluded.fence_json", params![scope.predecessor_key,scope.agent,u64_to_i64(scope.incarnation)?,u64_to_i64(generation)?,json])?;
    Ok(())
}

fn persist_unknown_fence(
    conn: &Connection,
    scope: &AttemptScope,
    generation: u64,
) -> Result<(), D5StoreError> {
    conn.execute("INSERT INTO d5_fences(predecessor_key,agent,incarnation,fence_generation,fence_json) VALUES(?1,?2,?3,?4,NULL) ON CONFLICT(predecessor_key,agent,incarnation) DO UPDATE SET fence_generation=excluded.fence_generation,fence_json=NULL WHERE excluded.fence_generation>d5_fences.fence_generation", params![scope.predecessor_key,scope.agent,u64_to_i64(scope.incarnation)?,u64_to_i64(generation)?])?;
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResponseFence {
    pub generation: u64,
    /// Release replies carry a generation but no P fence; resolve before admission.
    pub p_fence: Option<crate::d5_protocol::PFence>,
}

pub fn load_response_fence(
    store: &MidStore,
    scope: &AttemptScope,
) -> Result<Option<ResponseFence>, D5StoreError> {
    with_domain_txn(store, |conn| {
        let row: Option<(i64,Option<String>)> = conn.query_row("SELECT fence_generation,fence_json FROM d5_fences WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3", params![scope.predecessor_key,scope.agent,u64_to_i64(scope.incarnation)?], |row| Ok((row.get(0)?,row.get(1)?))).optional()?;
        row.map(|(generation, json)| {
            Ok(ResponseFence {
                generation: i64_to_u64(generation)?,
                p_fence: json.map(|json| serde_json::from_str(&json)).transpose()?,
            })
        })
        .transpose()
    })
}

/// Persist an authenticated restart resolve snapshot with no attempt outcome.
/// The transport owner must supply the response for this exact requested scope.
pub fn record_restart_fence(
    store: &MidStore,
    scope: &AttemptScope,
    result: &crate::d5_protocol::ResolveResult,
) -> Result<(), D5StoreError> {
    let crate::d5_protocol::ResolveResult::Resolved {
        attempt_outcome: None,
        p_fence,
        fence_generation,
        ..
    } = result
    else {
        return Err(D5StoreError::InvalidInput(
            "expected restart fence snapshot".to_owned(),
        ));
    };
    with_domain_txn(store, |conn| {
        persist_fence(conn, scope, *fence_generation, p_fence)
    })
}

pub fn current_fence_generation(
    store: &MidStore,
    scope: &AttemptScope,
) -> Result<u64, D5StoreError> {
    let generation = with_d5_txn(store, |conn| {
        conn.query_row(
            "SELECT fence_generation FROM d5_fences
             WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3 AND fence_json IS NOT NULL",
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
        .and_then(|value| value.ok_or(D5StoreError::Unknown))
}

pub fn envelope_mark_pending(
    store: &MidStore,
    record: &EnvelopeRecord,
    expected_boot_epoch: u64,
) -> Result<(), D5StoreError> {
    let scope = &EnvelopeScope::from_record(record);
    let boot_id = record.gateway_boot_id.as_str();
    let ingress_sequence = record.ingress_sequence;
    let request_id = record.request_id.as_str();
    let request_sha256 = record.request_sha256.as_str();
    let full_record = serde_json::to_string(record)?;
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
        if registered_boot != boot_id || i64_to_u64(boot_epoch)? != expected_boot_epoch {
            return Err(D5StoreError::NewerUnusable);
        }
        let prior: Option<PriorEnvelopeRow> = conn.query_row(
            "SELECT boot_epoch,ingress_sequence,request_id,request_sha256,pending_record_json FROM d5_envelope_slots
             WHERE predecessor_key=?1 AND agent=?2 AND lineage_id=?3 AND incarnation=?4",
            envelope_scope_key(scope)?,
            |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?,row.get(4)?)),
        ).optional()?;
        let causal = (i64_to_u64(boot_epoch)?, ingress_sequence);
        if let Some((prior_epoch, prior_sequence, prior_id, prior_sha, prior_record)) = prior {
            let prior_causal = (i64_to_u64(prior_epoch)?, i64_to_u64(prior_sequence)?);
            if prior_causal > causal {
                return Err(D5StoreError::NewerUnusable);
            }
            if prior_causal == causal {
                return if prior_id.as_deref() == Some(request_id)
                    && prior_sha.as_deref() == Some(request_sha256)
                    && prior_record.as_deref() == Some(full_record.as_str())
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
        conn.execute("UPDATE d5_envelope_slots SET pending_record_json=?5 WHERE predecessor_key=?1 AND agent=?2 AND lineage_id=?3 AND incarnation=?4", params![scope.predecessor_key,scope.agent,scope.lineage_id,u64_to_i64(scope.incarnation)?,full_record])?;
        conn.execute("UPDATE d5_envelope_pending SET record_json=?5 WHERE predecessor_key=?1 AND agent=?2 AND lineage_id=?3 AND incarnation=?4", params![scope.predecessor_key,scope.agent,scope.lineage_id,u64_to_i64(scope.incarnation)?,full_record])?;
        Ok(())
    })
}

pub fn envelope_record(
    store: &MidStore,
    record: &EnvelopeRecord,
    boot_epoch: u64,
) -> Result<(), D5StoreError> {
    with_domain_txn(store, |conn| envelope_record_on(conn, record, boot_epoch))
}

pub(crate) fn envelope_record_on(
    conn: &Connection,
    record: &EnvelopeRecord,
    boot_epoch: u64,
) -> Result<(), D5StoreError> {
    if record.schema_version != 1 {
        return Err(D5StoreError::InvalidInput(
            "only schema-1 managed normal committed sends are envelope evidence".to_owned(),
        ));
    }
    let scope = EnvelopeScope::from_record(record);
    let record_json = serde_json::to_string(record)?;
    validate_envelope_epoch(conn, &scope, record, boot_epoch)?;
    let pending: Option<PendingEnvelopeRow> = conn
            .query_row(
                "SELECT boot_id,ingress_sequence,request_id,request_sha256,record_json,boot_epoch FROM d5_envelope_pending
             WHERE predecessor_key=?1 AND agent=?2 AND lineage_id=?3 AND incarnation=?4",
                envelope_scope_key(&scope)?,
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?)),
            )
            .optional()?;
    let expected_sequence = u64_to_i64(record.ingress_sequence)?;
    let matches_pending = matches!(pending,
            Some((ref boot,sequence,ref request_id,ref sha,ref full,epoch))
                if boot == record.gateway_boot_id.as_str()
                && sequence == expected_sequence
                && request_id.as_deref() == Some(record.request_id.as_str())
                && sha.as_deref() == Some(record.request_sha256.as_str()) && full == &record_json && epoch == u64_to_i64(boot_epoch)?);
    if !matches_pending {
        let committed: Option<String> = conn
            .query_row(
                "SELECT record_json FROM d5_envelope_slots WHERE predecessor_key=?1 AND agent=?2
                 AND lineage_id=?3 AND incarnation=?4 AND state='available'",
                envelope_scope_key(&scope)?,
                |row| row.get(0),
            )
            .optional()?;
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
}

pub(crate) fn validate_envelope_epoch(
    conn: &Connection,
    scope: &EnvelopeScope,
    record: &EnvelopeRecord,
    epoch: u64,
) -> Result<(), D5StoreError> {
    let matches: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM d5_ingress_boots WHERE predecessor_key=?1 AND agent=?2 AND incarnation=?3 AND boot_id=?4 AND boot_epoch=?5)", params![scope.predecessor_key,scope.agent,u64_to_i64(scope.incarnation)?,record.gateway_boot_id,u64_to_i64(epoch)?], |row| row.get(0))?;
    if matches {
        Ok(())
    } else {
        Err(D5StoreError::NewerUnusable)
    }
}

pub fn envelope_clear(
    store: &MidStore,
    record: &EnvelopeRecord,
    boot_epoch: u64,
) -> Result<(), D5StoreError> {
    with_domain_txn(store, |conn| envelope_clear_on(conn, record, boot_epoch))
}

pub(crate) fn envelope_clear_on(
    conn: &Connection,
    record: &EnvelopeRecord,
    boot_epoch: u64,
) -> Result<(), D5StoreError> {
    let scope = EnvelopeScope::from_record(record);
    validate_envelope_epoch(conn, &scope, record, boot_epoch)?;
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
            "SELECT a.admission_ticket_json,g.attempt_outcome_json,g.send_state
             FROM d5_allocations g JOIN d5_attempts a ON a.allocation_id=g.allocation_id WHERE g.allocation_id=?1 AND a.attempt_id=?2",
            params![allocation_id, alias_attempt_id],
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
        validate_sealed_custody(conn, key, &allocation_id, receipt)?;
        if stored_ticket != *ticket
            || stored_receipt.as_ref() != receipt
            || receipt.material_fingerprint != key.material_fingerprint
            || !receipt
                .aliases
                .iter()
                .any(|alias| alias.attempt_id == *alias_attempt_id && alias.ticket == *ticket)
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
        if let AttemptOutcome::Released {
            receipt_id: released,
        } = &outcome
        {
            if released != receipt_id {
                return Err(D5StoreError::SealMaterialMismatch);
            }
            let proof: String = conn.query_row(
                "SELECT release_proof_json FROM d5_allocations WHERE allocation_id=?1",
                params![allocation_id],
                |row| row.get(0),
            )?;
            return Ok(serde_json::from_str(&proof)?);
        }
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
        let authorization = NeverSendAuthorization {
            release_attempt_id: release,
            proof: NeverSendProof {
                receipt_id: receipt_id.clone(),
                incarnation: key.incarnation,
                aliases,
                retries,
                revocation_id: revocation,
            },
        };
        conn.execute(
            "UPDATE d5_allocations SET release_proof_json=?2 WHERE allocation_id=?1",
            params![allocation_id, serde_json::to_string(&authorization)?],
        )?;
        Ok(authorization)
    })
}

pub fn record_release_result(
    store: &MidStore,
    key: &AttemptKey,
    result: &crate::d5_protocol::ReleaseResult,
) -> Result<D5AttemptRecord, D5StoreError> {
    let crate::d5_protocol::ReleaseResult::Released {
        receipt_id,
        fence_generation,
        ..
    } = result
    else {
        return Err(D5StoreError::InvalidInput(
            "release did not succeed".to_owned(),
        ));
    };
    with_attempt_txn(store, key, |conn| {
        persist_unknown_fence(conn, &AttemptScope::from_key(key), *fence_generation)?;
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
            "UPDATE d5_allocations SET attempt_outcome_json=?2,live=0,fence_generation=MAX(fence_generation,?3) WHERE allocation_id=?1",
            params![allocation_id, serde_json::to_string(&released)?,u64_to_i64(*fence_generation)?],
        )?;
        conn.execute(
            "UPDATE d5_attempts SET outcome='released',receipt_id=?2,attempt_outcome_json=?3 WHERE allocation_id=?1 AND outcome IN ('sealed','released')",
            params![allocation_id, receipt_id.to_string(),serde_json::to_string(&released)?],
        )?;
        Ok(())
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
    // Legacy source fixtures predate the separate observed-output boundary.
    // Keep this conversion test-only; production must use actual returned stamps.
    pub(super) fn accept_carry_pass(
        store: &super::MidStore,
        key: &crate::d5_protocol::AttemptKey,
        proof: &crate::d5_protocol::CarryProjectionV1,
        returned: &[crate::d5_protocol::NativeMessage],
        folded_frontier: Option<u64>,
    ) -> Result<super::D5AttemptRecord, super::D5StoreError> {
        let returned = returned
            .iter()
            .map(|message| crate::d5_returned::ReturnedMessageViewV1 {
                harness_id: Some(message.mid.clone()),
                ordinal: Some(message.ordinal),
                synthetic: false,
                role: message.role.clone(),
                blocks: message
                    .blocks
                    .iter()
                    .map(|block| crate::d5_returned::ReturnedBlockV1 {
                        index: block.index,
                        kind: block.kind.clone(),
                        bytes: block.bytes.clone(),
                    })
                    .collect(),
            })
            .collect::<Vec<_>>();
        super::accept_carry_pass(store, key, proof, &returned, folded_frontier)
    }
    use super::*;
    use crate::d5_protocol::*;
    use crate::mid::MessageFps;
    use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};
    use serde_json::json;

    pub(super) fn limits() -> AdmissionLimits {
        AdmissionLimits {
            attempts: std::num::NonZeroU64::new(100).unwrap(),
            bytes: std::num::NonZeroU64::new(1_000_000).unwrap(),
        }
    }
    pub(super) fn persist_attempt(
        store: &MidStore,
        attempt: &D5AttemptRecord,
    ) -> Result<D5AttemptRecord, D5StoreError> {
        let mut attempt = attempt.clone();
        attempt.fence_generation =
            current_fence_generation(store, &AttemptScope::from_key(&attempt.key))?;
        super::persist_attempt(store, &attempt, limits())
    }
    pub(super) fn record_attempt_outcome(
        store: &MidStore,
        key: &AttemptKey,
        outcome: &AttemptOutcome,
    ) -> Result<D5AttemptRecord, D5StoreError> {
        let fence = match outcome {
            AttemptOutcome::Sealed { receipt } => crate::d5_protocol::PFence::Sealed {
                receipt_id: receipt.receipt_id.clone(),
            },
            _ => crate::d5_protocol::PFence::None,
        };
        super::record_prepare_result(
            store,
            key,
            &crate::d5_protocol::PrepareResult {
                attempt_outcome: outcome.clone(),
                p_fence: fence,
                fence_generation: 5,
            },
        )
    }
    pub(super) fn save_redeem_request(
        store: &MidStore,
        key: &AttemptKey,
        edge: &LineageEdge,
    ) -> Result<(), D5StoreError> {
        let text = format!(
            "tail\n mc-d5:{}:{}",
            edge.continuation_identity.receipt_id, edge.continuation_identity.recognition_token
        );
        let mut content = vec![
            serde_json::json!({"type":"image"});
            edge.native_continuation_identity.index as usize
        ];
        content.push(serde_json::json!({"type":"text","text":text}));
        let scan = crate::d5_recognition::scan_receipt_markers(
            &[serde_json::json!({"role":"user", "content":content})],
            &[crate::mid::AssignedMid {
                mid: edge.native_continuation_identity.mid.to_string(),
                ordinal: edge.native_continuation_identity.ordinal,
            }],
        );
        crate::d5_local_transfer::record_redeem_request(
            store,
            key,
            &crate::d5_protocol::RedeemRequest {
                predecessor_key: key.predecessor_key.clone(),
                agent: key.agent.clone(),
                incarnation: key.incarnation,
                observation: scan.into_observation(true, None),
                candidate: Some(crate::d5_protocol::SuccessorCandidate {
                    successor_key: edge.successor_key.clone(),
                    native_continuation_identity: edge.native_continuation_identity.clone(),
                    continuation_identity: edge.continuation_identity.clone(),
                }),
            },
        )
    }
    pub(super) fn record_redeemed_edge(
        store: &MidStore,
        key: &AttemptKey,
        edge: &LineageEdge,
    ) -> Result<D5AttemptRecord, D5StoreError> {
        save_redeem_request(store, key, edge)?;
        super::record_redeem_result(
            store,
            key,
            &crate::d5_protocol::RedeemResult::Redeemed {
                receipt_id: edge.continuation_identity.receipt_id.clone(),
                edge: Box::new(edge.clone()),
                existing: false,
                fence_generation: 6,
                lineage_adopted_from: None,
            },
        )
    }
    pub(super) fn record_released(
        store: &MidStore,
        key: &AttemptKey,
        receipt_id: &ReceiptId,
    ) -> Result<D5AttemptRecord, D5StoreError> {
        super::record_release_result(
            store,
            key,
            &crate::d5_protocol::ReleaseResult::Released {
                receipt_id: receipt_id.clone(),
                already_released: false,
                fence_generation: 6,
            },
        )
    }
    pub(super) fn envelope_epoch(store: &MidStore) -> u64 {
        with_d5_txn(store, |conn| {
            conn.query_row(
                "SELECT boot_epoch FROM d5_ingress_boots WHERE predecessor_key='p'",
                [],
                |row| i64_to_u64_sql(row.get(0)?),
            )
        })
        .unwrap()
    }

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

    pub(super) fn new_store() -> (tempfile::TempDir, StorageDescriptor, MidStore) {
        let directory = tempfile::tempdir().unwrap();
        let descriptor = descriptor(&directory.path().join("store.db"));
        let store = MidStore::open(&descriptor).unwrap();
        let scope = AttemptScope {
            predecessor_key: "p".to_owned(),
            agent: "agent".to_owned(),
            incarnation: 1,
        };
        record_restart_fence(
            &store,
            &scope,
            &crate::d5_protocol::ResolveResult::Resolved {
                attempt_outcome: None,
                p_fence: crate::d5_protocol::PFence::None,
                fence_generation: 4,
                resolve_generation: 1,
            },
        )
        .unwrap();
        (directory, descriptor, store)
    }

    pub(super) fn digest(byte: &str) -> Digest {
        Digest::new(byte.repeat(32)).unwrap()
    }

    pub(super) fn fingerprint(byte: &str) -> MaterialFingerprint {
        MaterialFingerprint {
            digest: digest(byte),
            normalization_version: 1,
            excluded_additions: vec![],
        }
    }

    pub(super) fn issue(store: &MidStore, count: usize) -> Vec<PositionalIdentity> {
        let scope = AttemptScope {
            predecessor_key: "p".to_owned(),
            agent: "agent".to_owned(),
            incarnation: 1,
        };
        if load_ingress_ownership(store, &scope).unwrap().is_none() {
            let ownership = ingress(store, "boot", 1, "owner");
            record_ingress_ownership(store, &ownership).unwrap();
        }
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

    pub(super) fn attempt(
        id: &str,
        f: &str,
        allocation_id: &str,
        messages: Vec<PositionalIdentity>,
    ) -> D5AttemptRecord {
        D5AttemptRecord {
            sealed_receipt: None,
            release_authorization: None,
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
                reservation_start: None,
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

    pub(super) fn ticket(generation: u64) -> AdmissionTicket {
        AdmissionTicket {
            resolve_generation: generation,
            predecessor_key: SessionKey::new("p").unwrap(),
            agent: AgentId::new("agent").unwrap(),
            incarnation: 1,
        }
    }

    pub(super) fn sealed_receipt(record: &D5AttemptRecord, ticket: &AdmissionTicket) -> ReceiptV1 {
        let aliases = record
            .aliases
            .iter()
            .map(|attempt_id| json!({"attempt_id":attempt_id,"ticket":ticket}))
            .collect::<Vec<_>>();
        let mut receipt: ReceiptV1 = serde_json::from_value(json!({
            "schema_version":1,
            "receipt_id":"0f5c2d7e-1234-4abc-8def-0123456789ab",
            "attempt_id":record.aliases.first().unwrap(),
            "predecessor_key":"p","successor_key":null,"lineage_id":"lineage","owner_key":"p",
            "agent":"agent","incarnation":1,"aliases":aliases,"F":record.key.material_fingerprint,
            "recognition_token":"aaisem2ekvthpcezvk5q","admission_ticket":ticket,
            "sealed_state":{"P_state_version":1,"projection_key":"projection","applied_state_hash":digest("33"),"epoch_before":0,"epoch_after":1,"fence_generation":5,"resolve_generation":2},
            "ingress":{"boot_id":"boot","watermark":0,"sequence_seen":1,"ownership_id":"owner"},
            "frontiers":{"folded_frontier":null,"first_inherited_ordinal":null,"source_frontier":null,"lineage_anchor":99,"rebase_base":98,"coverage_identity":null,"native_continuation_identity":{"mid":"ccm-successor","index":0,"ordinal":99}},"representation":"carry",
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
            "refs":{"archive_id":digest("88"),"manifest_digest":digest("22"),"applied_state_hash":digest("33")},
            "pending_drops":[],"post_seal_drops":[],"post_redeem":null,"state":"SEALED",
            "refusal":null,"negative":null,"edge":null,"sealed_at":"2026-09-14T00:00:00.000Z",
            "released_at":null,"cancelled_before_delivery":null
        })).unwrap();
        let messages = record.allocation.messages.iter().map(|position| json!({
            "ordinal":position.ordinal,"native_mid":record.allocation.native_mid(position.source_position).unwrap(),"native_position":position.source_position,"role":"user",
            "blocks":[{"index":0,"kind":"text","predecessor_identity":{"mid":position.mid,"index":0,"ordinal":position.ordinal},
                "provenance":{"kind":"native","attempt_id":receipt.attempt_id,"predecessor_key":"p","message_position":position.source_position},
                "source":{"len":5,"sha256":"bad00fe6025619b775e52c3ad8a6aef1c5a15b04916b17c6e29fc5e1649d626d"},"served":{"len":5,"sha256":"6ccf580d213ba5843f6c4073d3f9a3885be25a84ce8c26ba1e68765f9b97bd55"},"applied_unit":null,"tool_links":[]}]
        })).collect::<Vec<_>>();
        let manifest = serde_json::from_value(json!({"schema_version":1,"normalization_version":1,"encoding_version":1,"messages":messages})).unwrap();
        receipt.refs.as_mut().unwrap().manifest_digest = manifest_digest(&manifest);
        receipt.manifest = Some(manifest);
        let known = |value: serde_json::Value| json!({"kind":"known","value":value});
        let count = record.allocation.messages.len() as u64;
        receipt.budget = serde_json::from_value(json!({
            "schema_version":1,"geometry_wire":{"usable_soft":10000,"usable_hard":20000,"absolute_wall":null,"derivation":"synthetic-estimator","reserve_accounting":"once_carved"},"reserve_accounting":"once_carved",
            "output_reserve_mc":known(json!({"model":"model","tokens":10,"source":"config","units":"tokens"})),
            "policy_reserve":known(json!({"tokens_estimate":561,"reminder_tokens":100,"recognition_suffix_tokens":20,"recognition_suffix_bytes":64,"recognition_suffix_sha256":"7a677cf4b3833d9718f75e0a5703ef003216b33d675ad8d532ac4526a1ced678","estimator":{"name":"mc-tokenizer","version":"fixture"},"model":"model","profile":"profile","fixture_manifest_sha256":digest("66"),"margin":{"numerator":3,"denominator":20},"supported_profiles":["profile"],"dynamic_field_limits":[{"field":"transcript_path","limit":512}],"source":"fixtures"})),
            "estimator":known(json!({"identity":"mc-tokenizer","version":"fixture","model":"model","units":"tokens"})),
            "envelope_id":"envelope","request_sha256":digest("77"),"budget_evidence":{"kind":"fresh"},
            "estimates":{"system":known(json!(1)),"tools":known(json!(1)),"m0":known(json!(1)),"m1":known(json!(1)),"carry":known(json!(count*2)),"policy":known(json!(561)),"total_input_X":known(json!(565+count*2))},
            "soft_declared":known(json!(10000)),"hard_declared":known(json!(20000)),"soft_bounded":known(json!(10000)),"fit_soft":known(json!(10000)),"hard_required":known(json!(575+count*2)),"clamp_applied":known(json!(false)),"soft_ok":known(json!(true)),"hard_ok":known(json!(true)),
            "encoded_bytes":known(json!({"archive":1000,"carry_frame":1000,"gateway_limit":1048576,"mc_frame_page_limit":67108864,"configured_archive_limit":1048576})),"failed_caps":[],"unknown_inputs":[]
        })).unwrap();
        receipt
    }

    pub(super) fn seal(store: &MidStore, key: &AttemptKey, ticket: &AdmissionTicket) -> ReceiptV1 {
        bind_ticket_cas(store, key, ticket).unwrap();
        for alias in load_recovery_attempts(store, &AttemptScope::from_key(key)).unwrap() {
            if alias.allocation.allocation_id
                == load_attempt_by_key(store, key)
                    .unwrap()
                    .unwrap()
                    .allocation
                    .allocation_id
                && alias.admission_ticket.is_none()
            {
                bind_ticket_cas(store, &alias.key, ticket).unwrap();
            }
        }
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

    pub(super) fn edge(record: &D5AttemptRecord, receipt: &ReceiptV1) -> LineageEdge {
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
    fn d5_per_alias_tickets_preserve_original_and_recover_canonical_attempt() {
        let (_dir, descriptor, store) = new_store();
        let messages = issue(&store, 2);
        let first =
            persist_attempt(&store, &attempt("a1", "11", "allocation", messages.clone())).unwrap();
        persist_attempt(&store, &attempt("a2", "11", "allocation", messages)).unwrap();
        bind_ticket_cas(&store, &first.key, &ticket(1)).unwrap();
        let mut alias_key = first.key.clone();
        alias_key.attempt_id = AttemptId::new("a2").unwrap();
        bind_ticket_cas(&store, &alias_key, &ticket(2)).unwrap();
        assert_eq!(
            bind_ticket_cas(&store, &first.key, &ticket(2)),
            Err(D5StoreError::TicketAlreadyBound)
        );
        assert_eq!(
            load_attempt_by_key(&store, &alias_key)
                .unwrap()
                .unwrap()
                .admission_ticket,
            Some(ticket(2))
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
        bind_ticket_cas(&store, &second.key, &ticket).unwrap();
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

    pub(super) fn envelope(sequence: u64, boot: &str, request: &str) -> EnvelopeRecord {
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
            captured_at: "2026-09-14T00:00:00.000Z".to_owned(),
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

    pub(super) fn ingress(
        store: &MidStore,
        boot: &str,
        sequence: u64,
        owner: &str,
    ) -> IngressOwnership {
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
        super::envelope_mark_pending(&store, &record, envelope_epoch(&store)).unwrap();
        super::envelope_record(&store, &record, envelope_epoch(&store)).unwrap();
        super::envelope_clear(&store, &record, envelope_epoch(&store)).unwrap();
        super::envelope_mark_pending(&store, &record, envelope_epoch(&store)).unwrap();
        super::envelope_record(&store, &record, envelope_epoch(&store)).unwrap();
        super::envelope_clear(&store, &record, envelope_epoch(&store)).unwrap();
        let conflict = envelope(7, "boot", "b");
        assert_eq!(
            super::envelope_mark_pending(&store, &conflict, envelope_epoch(&store)),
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
        super::envelope_mark_pending(&store, &first, envelope_epoch(&store)).unwrap();
        super::envelope_record(&store, &first, envelope_epoch(&store)).unwrap();
        super::envelope_clear(&store, &first, envelope_epoch(&store)).unwrap();
        let newer = envelope(2, "boot", "b");
        super::envelope_mark_pending(&store, &newer, envelope_epoch(&store)).unwrap();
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
        super::envelope_mark_pending(&store, &first, envelope_epoch(&store)).unwrap();
        super::envelope_record(&store, &first, envelope_epoch(&store)).unwrap();
        super::envelope_clear(&store, &first, envelope_epoch(&store)).unwrap();
        let retry = envelope(2, "boot", "b");
        let retry_scope = EnvelopeScope::from_record(&retry);
        super::envelope_mark_pending(&store, &retry, envelope_epoch(&store)).unwrap();
        super::envelope_record(&store, &retry, envelope_epoch(&store)).unwrap();
        super::envelope_clear(&store, &retry, envelope_epoch(&store)).unwrap();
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
        super::envelope_mark_pending(&store, &older, envelope_epoch(&store)).unwrap();
        let newer = envelope(2, "boot", "b");
        super::envelope_mark_pending(&store, &newer, envelope_epoch(&store)).unwrap();
        assert!(matches!(
            super::envelope_record(&store, &older, envelope_epoch(&store)),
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
        let persisted = super::envelope_mark_pending(&store, &record, envelope_epoch(&store));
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
            super::envelope_mark_pending(&store, &record, envelope_epoch(&store)),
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
        super::envelope_mark_pending(&store, &record, envelope_epoch(&store)).unwrap();
        with_d5_txn(&store, |tx| {
            tx.execute_batch(
                "CREATE TRIGGER d5_fail_record BEFORE UPDATE OF record_json ON d5_envelope_slots
             BEGIN SELECT RAISE(FAIL,'cut record'); END;",
            )
        })
        .unwrap();
        assert!(matches!(
            super::envelope_record(&store, &record, envelope_epoch(&store)),
            Err(D5StoreError::PersistenceFailed(_))
        ));
        assert_eq!(
            load_latest_envelope(&store, &EnvelopeScope::from_record(&record)),
            Err(D5StoreError::NewerUnusable)
        );
        with_d5_txn(&store, |tx| tx.execute_batch("DROP TRIGGER d5_fail_record")).unwrap();
        super::envelope_record(&store, &record, envelope_epoch(&store)).unwrap();
        with_d5_txn(&store, |tx| {
            tx.execute_batch(
                "CREATE TRIGGER d5_fail_clear BEFORE DELETE ON d5_envelope_pending
             BEGIN SELECT RAISE(FAIL,'cut clear'); END;",
            )
        })
        .unwrap();
        assert!(matches!(
            super::envelope_clear(&store, &record, envelope_epoch(&store)),
            Err(D5StoreError::PersistenceFailed(_))
        ));
        assert_eq!(
            load_latest_envelope(&store, &EnvelopeScope::from_record(&record)),
            Err(D5StoreError::NewerUnusable)
        );
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AcceptedUnit {
    pub row_version: u64,
    pub record: crate::d5_protocol::UnitRecordV1,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AcceptedCarryState {
    pub proof: crate::d5_protocol::CarryProjectionV1,
    pub units: Vec<AcceptedUnit>,
    pub folded_frontier: Option<u64>,
}

pub fn load_accepted_carry(
    store: &MidStore,
    key: &AttemptKey,
) -> Result<Option<AcceptedCarryState>, D5StoreError> {
    with_domain_txn(store, |conn| {
        let (allocation, _, _) = allocation_for_key(conn, key)?;
        let json: Option<String> = conn.query_row(
            "SELECT accepted_carry_json FROM d5_allocations WHERE allocation_id=?1",
            params![allocation],
            |row| row.get(0),
        )?;
        Ok(json.map(|json| serde_json::from_str(&json)).transpose()?)
    })
}

pub(crate) fn served_digest(bytes: &[u8]) -> Digest {
    let mut payload = Vec::new();
    crate::d5_protocol::push_bytes(&mut payload, bytes);
    Digest::from_hash(&Sha256::digest(crate::d5_protocol::domain_preimage(
        "mc.d5.block.served.v1",
        1,
        &payload,
    )))
}

pub(crate) fn validate_carry_pass(
    conn: &Connection,
    receipt: &ReceiptV1,
    edge: &LineageEdge,
    previous: Option<&AcceptedCarryState>,
    proof: &crate::d5_protocol::CarryProjectionV1,
    returned: &[crate::d5_returned::ReturnedMessageViewV1],
    folded_frontier: Option<u64>,
) -> Result<bool, D5StoreError> {
    use crate::d5_protocol::{
        AggregateUnit, CarryMemberValidationV1 as Member, CoverageProofV1 as Coverage,
        DischargeByV1 as Discharge, UnitKindV1 as Kind,
    };
    let mismatch = D5StoreError::SealMaterialMismatch;
    let refs = receipt.refs.as_ref().ok_or(mismatch.clone())?;
    let manifest = receipt.manifest.as_ref().ok_or(mismatch.clone())?;
    if proof.schema_version != 1
        || proof.receipt_id != receipt.receipt_id
        || proof.manifest_digest != refs.manifest_digest
        || proof.archive_id != refs.archive_id.as_str()
        || proof.native_continuation_identity != edge.native_continuation_identity
        || proof.projection_digest.row_version != proof.row_version
        || previous.is_some_and(|old| proof.row_version < old.proof.row_version)
    {
        return Err(mismatch);
    }
    let mut seen_mids = std::collections::BTreeSet::new();
    for message in returned {
        let mid = message.harness_id.as_ref().ok_or(mismatch.clone())?;
        if !seen_mids.insert(mid) {
            return Err(mismatch);
        }
        if let Some(named) = manifest
            .messages
            .iter()
            .find(|entry| &entry.native_mid == mid)
        {
            if message.synthetic || message.ordinal != Some(named.ordinal) {
                return Err(mismatch);
            }
        } else if message.synthetic == message.ordinal.is_some() {
            return Err(mismatch);
        }
        for (position, block) in message.blocks.iter().enumerate() {
            if block.index != u64::try_from(position).map_err(|_| mismatch.clone())? {
                return Err(mismatch);
            }
        }
    }
    let mut blocks = Vec::new();
    for message in returned {
        // Identity validation above accounts for empty messages as well as blocks.
        let mid = message.harness_id.as_ref().map_or("", |mid| mid.as_str());
        for block in &message.blocks {
            if blocks.iter().any(|(mid, index, _): &(&str, u64, &[u8])| {
                *mid == message.harness_id.as_ref().map_or("", |mid| mid.as_str())
                    && *index == block.index
            }) {
                return Err(mismatch);
            }
            blocks.push((mid, block.index, block.bytes.as_slice()));
        }
    }
    let locate = |mid: &str, index: u64| {
        blocks
            .iter()
            .position(|entry| entry.0 == mid && entry.1 == index)
    };
    let units = &proof.projection_digest.units;
    let mut aggregate = Vec::new();
    for (index, unit) in units.iter().enumerate() {
        if units[..index].iter().any(|prior| prior.unit == unit.unit)
            || unit.coverage.start > unit.coverage.end
        {
            return Err(mismatch);
        }
        let bytes = match &unit.locator {
            Some(locator) => blocks[locate(&locator.mid, locator.index).ok_or(mismatch.clone())?].2,
            None => &[],
        };
        if matches!(unit.kind, Kind::Compartment { .. })
            && (bytes.is_empty()
                || unit.locator.as_ref().is_none_or(|locator| {
                    returned
                        .iter()
                        .find(|message| message.harness_id.as_ref() == Some(&locator.mid))
                        .is_none_or(|message| {
                            message.role != crate::d5_protocol::Role::User
                                || !message.synthetic
                                || message.ordinal.is_some()
                                || manifest
                                    .messages
                                    .iter()
                                    .any(|entry| entry.native_mid == locator.mid)
                        })
                }))
        {
            return Err(mismatch);
        }
        if crate::d5_protocol::unit_projection_digest(unit.unit.as_str(), proof.row_version, bytes)
            != unit.sha256
        {
            return Err(mismatch);
        }
        if let Some(old) =
            previous.and_then(|old| old.units.iter().find(|old| old.record.unit == unit.unit))
        {
            if proof.row_version < old.row_version
                || (proof.row_version == old.row_version
                    && (unit.kind != old.record.kind || unit.coverage != old.record.coverage))
            {
                return Err(mismatch);
            }
        }
        aggregate.push(AggregateUnit {
            unit: unit.unit.as_str(),
            kind: &unit.kind,
            coverage: &unit.coverage,
            bytes,
        });
    }
    if crate::d5_protocol::aggregate_projection_digest(proof.row_version, &aggregate)
        != proof.projection_digest.sha256
    {
        return Err(mismatch);
    }
    let obligation = manifest
        .messages
        .iter()
        .flat_map(|message| message.blocks.iter().map(move |block| (message, block)))
        .collect::<Vec<_>>();
    if proof.members.len() != obligation.len()
        || proof
            .members
            .iter()
            .zip(&obligation)
            .any(|(member, (_, block))| member.identity != block.predecessor_identity)
    {
        return Err(mismatch);
    }
    let unit_for = |key: &crate::d5_protocol::UnitKey| {
        units
            .iter()
            .find(|unit| unit.unit == *key)
            .ok_or(mismatch.clone())
    };
    let covers = |unit: &crate::d5_protocol::UnitRecordV1, ordinal: u64| {
        unit.coverage.start <= ordinal && ordinal <= unit.coverage.end
    };
    let member_valid = |index: usize| -> Result<Option<usize>, D5StoreError> {
        let (message, block) = obligation[index];
        let position = locate(message.native_mid.as_str(), block.index);
        match &proof.members[index].validation {
            Member::Frozen { served_sha256 } => {
                let pos = position.ok_or(mismatch.clone())?;
                let observed_kind = returned
                    .iter()
                    .find(|entry| entry.harness_id.as_ref() == Some(&message.native_mid))
                    .and_then(|entry| entry.blocks.iter().find(|entry| entry.index == block.index))
                    .map(|entry| &entry.kind);
                if observed_kind != Some(&block.kind)
                    || block.served.len != blocks[pos].2.len() as u64
                    || *served_sha256 != block.served.sha256
                    || served_digest(blocks[pos].2) != *served_sha256
                {
                    return Err(mismatch.clone());
                }
                Ok(Some(pos))
            }
            Member::Projected {
                unit,
                row_version,
                sha256,
            } => {
                let unit = unit_for(unit)?;
                if unit.kind != Kind::Reduction
                    || !covers(unit, block.predecessor_identity.ordinal)
                    || *row_version != proof.row_version
                    || *sha256 != unit.sha256
                {
                    return Err(mismatch.clone());
                }
                let unit_pos = unit
                    .locator
                    .as_ref()
                    .and_then(|locator| locate(&locator.mid, locator.index));
                if position.is_some() && position != unit_pos {
                    return Err(mismatch.clone());
                }
                Ok(unit_pos)
            }
        }
    };
    let mut covered = Vec::new();
    let mut member_locations = vec![None; obligation.len()];
    let mut discharged = false;
    for coverage in &proof.coverage_proof {
        match coverage {
            Coverage::ReceiptBacked {
                covered: identities,
            }
            | Coverage::RealCompartment {
                covered: identities,
                ..
            } => {
                for identity in identities {
                    let index = obligation
                        .iter()
                        .position(|(_, block)| &block.predecessor_identity == identity)
                        .ok_or(mismatch.clone())?;
                    if covered.contains(&index) {
                        return Err(mismatch);
                    }
                    covered.push(index);
                    if let Coverage::RealCompartment { unit, .. } = coverage {
                        let unit = unit_for(unit)?;
                        if folded_frontier.is_none_or(|frontier| {
                            proof
                                .coverage_identity
                                .as_ref()
                                .is_none_or(|identity| identity.ordinal < frontier)
                        }) {
                            return Err(mismatch);
                        }
                        let (message, block) = obligation[index];
                        if !matches!(unit.kind, Kind::Compartment { .. })
                            || !covers(unit, identity.ordinal)
                            || locate(message.native_mid.as_str(), block.index).is_some()
                        {
                            return Err(mismatch);
                        }
                    } else {
                        member_locations[index] = member_valid(index)?;
                    }
                }
            }
            Coverage::Discharged { by } => {
                if proof.coverage_proof.len() != 1 {
                    return Err(mismatch);
                }
                match by {
                    Discharge::Fold { units: cited } => {
                        let validated =
                            cited.iter().map(unit_for).collect::<Result<Vec<_>, _>>()?;
                        if validated.is_empty()
                            || validated
                                .iter()
                                .any(|unit| !matches!(unit.kind, Kind::Compartment { .. }))
                            || obligation.iter().any(|(_, block)| {
                                !validated
                                    .iter()
                                    .any(|unit| covers(unit, block.predecessor_identity.ordinal))
                            })
                            || folded_frontier
                                != validated.iter().map(|unit| unit.coverage.end).max()
                            || obligation.iter().any(|(message, block)| {
                                locate(message.native_mid.as_str(), block.index).is_some()
                            })
                        {
                            return Err(mismatch);
                        }
                    }
                    Discharge::Reduction { units: cited } => {
                        if cited.is_empty() || cited.iter().any(|key| !matches!(unit_for(key), Ok(unit) if unit.kind == Kind::Reduction)) { return Err(mismatch); }
                        for (index, member) in proof.members.iter().enumerate() {
                            if !matches!(&member.validation, Member::Projected { unit, .. } if cited.contains(unit))
                            {
                                return Err(mismatch);
                            }
                            member_locations[index] = member_valid(index)?;
                        }
                    }
                    Discharge::CustodyTransfer {
                        transferee_receipt_id,
                        edge_id,
                        origin,
                    } => {
                        if origin.receipt_id != receipt.receipt_id
                            || origin.predecessor_key != receipt.predecessor_key
                            || origin.lineage_id != receipt.lineage_id.as_str()
                            || origin.manifest_digest != refs.manifest_digest
                        {
                            return Err(mismatch);
                        }
                        let mut statement = conn.prepare("SELECT sealed_receipt_json,redeemed_edge_json FROM d5_allocations WHERE receipt_id=?1 AND redeemed_edge_json IS NOT NULL")?;
                        let candidates = statement
                            .query_map([transferee_receipt_id.as_str()], |row| {
                                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                            })?
                            .collect::<rusqlite::Result<Vec<_>>>()?;
                        let mut held = false;
                        for (json, edge_json) in candidates {
                            let next: ReceiptV1 = serde_json::from_str(&json)?;
                            let next_edge: LineageEdge = serde_json::from_str(&edge_json)?;
                            if next.receipt_id != *transferee_receipt_id {
                                continue;
                            }
                            if next.lineage_id != receipt.lineage_id
                                || next.predecessor_key != edge.successor_key
                                || &next_edge.edge_id != edge_id
                            {
                                return Err(mismatch);
                            }
                            crate::d5_local_transfer::validate_mc_transfer_on(
                                conn, receipt, &next, returned,
                            )?;
                            held = true;
                        }
                        if !held {
                            return Err(mismatch);
                        }
                        for (index, (message, block)) in obligation.iter().enumerate() {
                            if locate(message.native_mid.as_str(), block.index).is_some() {
                                member_locations[index] = member_valid(index)?;
                            }
                        }
                    }
                }
                discharged = true;
            }
        }
    }
    if !discharged && covered.len() != obligation.len() {
        return Err(mismatch);
    }
    validate_manifest_run(manifest, returned, &member_locations)?;
    Ok(discharged)
}

/// Returned order comes from the sealed manifest, never a proof's covered list.
/// Named messages may lose proved members, but cannot gain blocks, split into
/// duplicate messages, or interleave unrelated messages into their carry run.
fn validate_manifest_run(
    manifest: &crate::d5_protocol::ManifestV1,
    returned: &[crate::d5_returned::ReturnedMessageViewV1],
    member_locations: &[Option<usize>],
) -> Result<(), D5StoreError> {
    let mismatch = D5StoreError::SealMaterialMismatch;
    let mut ordered = member_locations
        .iter()
        .flatten()
        .copied()
        .collect::<Vec<_>>();
    ordered.dedup();
    if ordered.windows(2).any(|pair| pair[0] >= pair[1]) {
        return Err(mismatch);
    }
    let mut flat_position = 0;
    let mut last_manifest_message = None;
    let mut used_messages = Vec::new();
    for (message_index, message) in returned.iter().enumerate() {
        let named = manifest
            .messages
            .iter()
            .position(|entry| Some(&entry.native_mid) == message.harness_id.as_ref());
        if let Some(index) = named {
            if last_manifest_message.is_some_and(|prior| prior >= index)
                || message.role != manifest.messages[index].role
                || message.blocks.is_empty()
            {
                return Err(mismatch);
            }
            last_manifest_message = Some(index);
            let mut prior_block = None;
            for (offset, block) in message.blocks.iter().enumerate() {
                let block_index = manifest.messages[index]
                    .blocks
                    .iter()
                    .position(|entry| entry.index == block.index)
                    .ok_or(mismatch.clone())?;
                if prior_block.is_some_and(|prior| prior >= block_index)
                    || !ordered.contains(&(flat_position + offset))
                {
                    return Err(mismatch);
                }
                prior_block = Some(block_index);
            }
        }
        if ordered.iter().any(|position| {
            *position >= flat_position && *position < flat_position + message.blocks.len()
        }) {
            used_messages.push(message_index);
        }
        flat_position += message.blocks.len();
    }
    if used_messages.windows(2).any(|pair| pair[0] + 1 != pair[1]) {
        return Err(mismatch);
    }
    Ok(())
}

pub(crate) fn manifest_digest(manifest: &crate::d5_protocol::ManifestV1) -> Digest {
    use crate::d5_protocol::{
        push_option, push_text, push_u32, push_u64, BlockKind, ManifestProvenance, Role,
    };
    fn identity(out: &mut Vec<u8>, value: &crate::d5_protocol::BlockIdentity) {
        crate::d5_protocol::push_text(out, value.mid.as_str());
        crate::d5_protocol::push_u64(out, value.index);
        crate::d5_protocol::push_u64(out, value.ordinal);
    }
    fn digest(out: &mut Vec<u8>, value: &Digest) {
        for pair in value.as_str().as_bytes().as_chunks::<2>().0 {
            let nibble = |byte: u8| {
                if byte <= b'9' {
                    byte - b'0'
                } else {
                    byte - b'a' + 10
                }
            };
            out.push(nibble(pair[0]) * 16 + nibble(pair[1]));
        }
    }
    let mut out = Vec::new();
    push_u64(&mut out, manifest.schema_version);
    push_u64(&mut out, manifest.normalization_version);
    push_u64(&mut out, manifest.encoding_version);
    push_u64(&mut out, manifest.messages.len() as u64);
    for message in &manifest.messages {
        push_u64(&mut out, message.ordinal);
        push_text(&mut out, message.native_mid.as_str());
        push_option(&mut out, message.native_position.as_ref(), |out, value| {
            push_u64(out, *value)
        });
        match &message.role {
            Role::User => push_u32(&mut out, 0),
            Role::Assistant => push_u32(&mut out, 1),
            Role::System => push_u32(&mut out, 2),
            Role::Tool => push_u32(&mut out, 3),
            Role::Other { wire_role } => {
                push_u32(&mut out, 4);
                push_text(&mut out, wire_role);
            }
        }
        push_u64(&mut out, message.blocks.len() as u64);
        for block in &message.blocks {
            push_u64(&mut out, block.index);
            match &block.kind {
                BlockKind::Text => push_u32(&mut out, 0),
                BlockKind::Reasoning => push_u32(&mut out, 1),
                BlockKind::RedactedReasoning => push_u32(&mut out, 2),
                BlockKind::ToolUse => push_u32(&mut out, 3),
                BlockKind::ToolResult => push_u32(&mut out, 4),
                BlockKind::Image => push_u32(&mut out, 5),
                BlockKind::Document => push_u32(&mut out, 6),
                BlockKind::Other { wire_kind } => {
                    push_u32(&mut out, 7);
                    push_text(&mut out, wire_kind);
                }
            }
            identity(&mut out, &block.predecessor_identity);
            match &block.provenance {
                ManifestProvenance::Native {
                    attempt_id,
                    predecessor_key,
                    message_position,
                } => {
                    push_u32(&mut out, 0);
                    push_text(&mut out, attempt_id.as_str());
                    push_text(&mut out, predecessor_key.as_str());
                    push_u64(&mut out, *message_position);
                }
                ManifestProvenance::InheritedFrom {
                    receipt_id,
                    origin_identity,
                } => {
                    push_u32(&mut out, 1);
                    push_text(&mut out, receipt_id.as_str());
                    identity(&mut out, origin_identity);
                }
            }
            push_u64(&mut out, block.source.len);
            digest(&mut out, &block.source.sha256);
            push_u64(&mut out, block.served.len);
            digest(&mut out, &block.served.sha256);
            push_option(&mut out, block.applied_unit.as_ref(), |out, value| {
                push_text(out, value.as_str())
            });
            push_u64(&mut out, block.tool_links.len() as u64);
            for link in &block.tool_links {
                push_text(&mut out, &link.tool_use_id);
                push_option(&mut out, link.use_identity.as_ref(), identity);
                push_option(&mut out, link.result_identity.as_ref(), identity);
            }
        }
    }
    Digest::from_hash(&Sha256::digest(crate::d5_protocol::domain_preimage(
        "mc.d5.manifest.v1",
        1,
        &out,
    )))
}

/// Retire at most `limit` terminal allocation groups from recovery enumeration at
/// an explicit incarnation boundary. Evidence rows, release proofs and issued MID
/// high-water remain intact; retirement does not reclaim admission quota or custody.
pub fn retire_terminal_groups(
    store: &MidStore,
    scope: &AttemptScope,
    current_incarnation: u64,
    limit: std::num::NonZeroU64,
) -> Result<usize, D5StoreError> {
    if current_incarnation <= scope.incarnation {
        return Err(D5StoreError::InvalidInput(
            "retirement requires a later incarnation".to_owned(),
        ));
    }
    with_domain_txn(store, |conn| {
        let mut statement = conn.prepare("SELECT g.allocation_id FROM d5_allocations g WHERE g.predecessor_key=?1 AND g.agent=?2 AND g.incarnation=?3 AND g.retired=0 AND g.may_have_replied=0 AND (g.outstanding_json IS NULL) AND EXISTS(SELECT 1 FROM d5_attempts a WHERE a.allocation_id=g.allocation_id AND a.outcome IN ('refused','released')) AND NOT EXISTS(SELECT 1 FROM d5_attempts a WHERE a.allocation_id=g.allocation_id AND a.outcome NOT IN ('refused','released')) AND NOT EXISTS(SELECT 1 FROM d5_attempt_aliases aa WHERE aa.predecessor_key=g.predecessor_key AND aa.agent=g.agent AND aa.incarnation=g.incarnation AND aa.canonical_attempt_id=g.canonical_attempt_id AND (aa.is_open=1 OR aa.may_have_replied=1)) AND NOT EXISTS(SELECT 1 FROM d5_send_retries r JOIN d5_attempts a ON a.attempt_id=r.attempt_id AND a.predecessor_key=r.predecessor_key AND a.agent=r.agent AND a.incarnation=r.incarnation WHERE a.allocation_id=g.allocation_id AND (r.in_flight=1 OR r.may_have_replied=1)) ORDER BY g.created_at_ms,g.allocation_id LIMIT ?4")?;
        let groups = statement
            .query_map(
                params![
                    scope.predecessor_key,
                    scope.agent,
                    u64_to_i64(scope.incarnation)?,
                    u64_to_i64(limit.get())?
                ],
                |row| row.get::<_, String>(0),
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for group in &groups {
            conn.execute(
                "UPDATE d5_allocations SET retired=1 WHERE allocation_id=?1",
                params![group],
            )?;
        }
        Ok(groups.len())
    })
}

#[cfg(test)]
mod closure_tests {
    use super::tests::accept_carry_pass;
    use super::tests::{
        attempt, edge, envelope, ingress, issue, limits, new_store, record_attempt_outcome,
        record_redeemed_edge, record_released, seal, ticket,
    };
    use super::*;
    use crate::d5_protocol::*;

    fn admitted(store: &MidStore, id: &str, count: usize) -> D5AttemptRecord {
        tests::persist_attempt(store, &attempt(id, "11", "allocation", issue(store, count)))
            .unwrap()
    }

    #[test]
    fn d5_release_wins_redeem_and_domain_error_rolls_back_written_fence() {
        let (_dir, descriptor, store) = new_store();
        let attempt = admitted(&store, "a1", 1);
        let receipt = seal(&store, &attempt.key, &ticket(1));
        close_alias(&store, &attempt.key, &attempt.key.attempt_id).unwrap();
        let authorization =
            revoke_to_never_send(&store, &attempt.key, &receipt.receipt_id).unwrap();
        let before = load_attempt_by_key(&store, &attempt.key).unwrap();
        assert_eq!(
            record_redeemed_edge(&store, &attempt.key, &edge(&attempt, &receipt)),
            Err(D5StoreError::SendRevoked)
        );
        assert_eq!(
            current_fence_generation(&store, &AttemptScope::from_key(&attempt.key)).unwrap(),
            5
        );
        assert_eq!(load_attempt_by_key(&store, &attempt.key).unwrap(), before);
        record_released(&store, &attempt.key, &receipt.receipt_id).unwrap();
        drop(store);
        let reopened = MidStore::open(&descriptor).unwrap();
        let loaded = load_attempt_by_key(&reopened, &attempt.key)
            .unwrap()
            .unwrap();
        assert_eq!(loaded.sealed_receipt, Some(receipt.clone()));
        assert_eq!(loaded.release_authorization, Some(authorization.clone()));
        assert_eq!(
            revoke_to_never_send(&reopened, &attempt.key, &receipt.receipt_id).unwrap(),
            authorization
        );
        assert!(record_redeemed_edge(&reopened, &attempt.key, &edge(&attempt, &receipt)).is_err());
    }

    #[test]
    fn d5_same_id_custody_replacement_never_mutates_receipt() {
        let (_dir, _descriptor, store) = new_store();
        let attempt = admitted(&store, "a1", 1);
        let receipt = seal(&store, &attempt.key, &ticket(1));
        let before = load_attempt_by_key(&store, &attempt.key).unwrap();
        let mut token = receipt.clone();
        token.recognition_token = RecognitionToken::new("baisem2ekvthpcezvk5q").unwrap();
        let mut manifest = receipt.clone();
        manifest.manifest.as_mut().unwrap().messages[0].role = Role::Assistant;
        manifest.refs.as_mut().unwrap().manifest_digest =
            manifest_digest(manifest.manifest.as_ref().unwrap());
        let mut owner = receipt.clone();
        owner.owner_key = SessionKey::new("foreign").unwrap();
        let mut ingress = receipt.clone();
        ingress.ingress.sequence_seen += 1;
        for changed in [token, manifest, owner, ingress] {
            assert_eq!(
                record_attempt_outcome(
                    &store,
                    &attempt.key,
                    &AttemptOutcome::Sealed {
                        receipt: Box::new(changed)
                    }
                ),
                Err(D5StoreError::SealMaterialMismatch)
            );
            assert_eq!(load_attempt_by_key(&store, &attempt.key).unwrap(), before);
        }
    }

    #[test]
    fn d5_incomplete_sealed_custody_cannot_obtain_send_authority() {
        let (_dir, _descriptor, store) = new_store();
        let attempt = admitted(&store, "a1", 1);
        bind_ticket_cas(&store, &attempt.key, &ticket(1)).unwrap();
        let loaded = load_attempt_by_key(&store, &attempt.key).unwrap().unwrap();
        let receipt = tests::sealed_receipt(&loaded, &ticket(1));
        let mut no_state = receipt.clone();
        no_state.sealed_state = None;
        let mut no_manifest = receipt.clone();
        no_manifest.manifest = None;
        let mut no_refs = receipt.clone();
        no_refs.refs = None;
        let mut refused = receipt.clone();
        refused.representation = Representation::Refused;
        let mut invalid_archive = receipt.clone();
        invalid_archive.refs.as_mut().unwrap().archive_id =
            ArchiveId::new("not-an-archive-digest").unwrap();
        let mut no_budget = receipt.clone();
        no_budget.budget.hard_ok = Known::Unknown {
            reason: "not established".to_owned(),
        };
        for invalid in [
            no_state,
            no_manifest,
            no_refs,
            refused,
            no_budget,
            invalid_archive,
        ] {
            assert!(record_attempt_outcome(
                &store,
                &attempt.key,
                &AttemptOutcome::Sealed {
                    receipt: Box::new(invalid.clone())
                }
            )
            .is_err());
            assert!(acquire_send_authority(
                &store,
                &attempt.key,
                &ticket(1),
                &invalid,
                &attempt.key.attempt_id,
                &RetryIdentity::new("retry").unwrap()
            )
            .is_err());
            assert_eq!(
                load_attempt_by_key(&store, &attempt.key).unwrap(),
                Some(loaded.clone())
            );
        }
    }

    #[test]
    fn d5_same_f_foreign_lineage_and_ingress_are_write_free() {
        let (_dir, _descriptor, store) = new_store();
        let first = admitted(&store, "a1", 1);
        for (lineage, owner) in [("foreign", "owner"), ("lineage", "foreign")] {
            let mut alias = attempt("a2", "11", "allocation", first.allocation.messages.clone());
            alias.lineage_id = lineage.to_owned();
            alias.ingress_ownership_id = owner.to_owned();
            assert!(super::persist_attempt(&store, &alias, limits()).is_err());
            assert!(load_attempt_by_key(&store, &alias.key).unwrap().is_none());
        }
        assert_eq!(
            load_recovery_attempts(&store, &AttemptScope::from_key(&first.key))
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn d5_post_seal_alias_owns_new_ticket_original_retry_keeps_old() {
        let (_dir, _descriptor, store) = new_store();
        let original = attempt("a1", "11", "allocation", issue(&store, 1));
        let first = super::persist_attempt(&store, &original, limits()).unwrap();
        let mut receipt = seal(&store, &first.key, &ticket(1));
        let mut new = attempt("a2", "11", "allocation", first.allocation.messages.clone());
        new.fence_generation = 5;
        let alias = super::persist_attempt(&store, &new, limits()).unwrap();
        bind_ticket_cas(&store, &alias.key, &ticket(2)).unwrap();
        receipt.aliases.push(ReceiptAlias {
            attempt_id: alias.key.attempt_id.clone(),
            ticket: ticket(2),
        });
        record_attempt_outcome(
            &store,
            &alias.key,
            &AttemptOutcome::Sealed {
                receipt: Box::new(receipt.clone()),
            },
        )
        .unwrap();
        assert_eq!(
            super::persist_attempt(&store, &original, limits())
                .unwrap()
                .admission_ticket,
            Some(ticket(1))
        );
        assert_eq!(
            bind_ticket_cas(&store, &first.key, &ticket(2)),
            Err(D5StoreError::TicketAlreadyBound)
        );
        assert!(acquire_send_authority(
            &store,
            &alias.key,
            &ticket(1),
            &receipt,
            &alias.key.attempt_id,
            &RetryIdentity::new("wrong").unwrap()
        )
        .is_err());
        acquire_send_authority(
            &store,
            &alias.key,
            &ticket(2),
            &receipt,
            &alias.key.attempt_id,
            &RetryIdentity::new("right").unwrap(),
        )
        .unwrap();
    }

    #[test]
    fn d5_redeem_binds_full_recognition_and_reopens_full_custody() {
        let (_dir, descriptor, store) = new_store();
        let attempt = admitted(&store, "a1", 1);
        let receipt = seal(&store, &attempt.key, &ticket(1));
        let expected = edge(&attempt, &receipt);
        let mut token = expected.clone();
        token.continuation_identity.recognition_token =
            RecognitionToken::new("baisem2ekvthpcezvk5q").unwrap();
        let mut native = expected.clone();
        native.native_continuation_identity.index = 1;
        for bad in [token, native] {
            assert!(record_redeemed_edge(&store, &attempt.key, &bad).is_err());
        }
        record_redeemed_edge(&store, &attempt.key, &expected).unwrap();
        drop(store);
        let reopened = MidStore::open(&descriptor).unwrap();
        let loaded = load_attempt_by_key(&reopened, &attempt.key)
            .unwrap()
            .unwrap();
        assert_eq!(loaded.sealed_receipt, Some(receipt));
        assert_eq!(loaded.redeemed_edge, Some(expected));
        let alias = attempt_with_key(&loaded, "a2");
        assert!(super::persist_attempt(&reopened, &alias, limits()).is_err());
    }

    fn attempt_with_key(record: &D5AttemptRecord, id: &str) -> D5AttemptRecord {
        let mut new = attempt(id, "11", "allocation", record.allocation.messages.clone());
        new.fence_generation = 6;
        new
    }

    #[test]
    fn d5_one_boot_registration_accepts_second_sequence() {
        let (_dir, _descriptor, store) = new_store();
        let first = ingress(&store, "boot", 1, "owner");
        record_ingress_ownership(&store, &first).unwrap();
        let mut second = first.clone();
        second.sequence_seen = 2;
        second.ownership_id = "owner-2".to_owned();
        record_ingress_ownership(&store, &second).unwrap();
        assert_eq!(
            register_ingress_boot(&store, &first.scope, "boot")
                .unwrap()
                .durable_watermark,
            0
        );
        assert_eq!(
            load_ingress_ownership(&store, &first.scope).unwrap(),
            Some(second)
        );
        assert_eq!(
            register_ingress_boot(&store, &first.scope, "boot-2")
                .unwrap()
                .durable_watermark,
            2
        );
    }

    #[test]
    fn d5_pending_full_envelope_and_epoch_are_immutable() {
        let (_dir, _descriptor, store) = new_store();
        let ownership = ingress(&store, "boot", 1, "owner");
        record_ingress_ownership(&store, &ownership).unwrap();
        let original = envelope(1, "boot", "request");
        envelope_mark_pending(&store, &original, 0).unwrap();
        let mut conflict = original.clone();
        conflict.model = ModelId::new("different-model").unwrap();
        assert_eq!(
            envelope_mark_pending(&store, &conflict, 0),
            Err(D5StoreError::CausalConflict)
        );
        assert_eq!(
            envelope_record(&store, &conflict, 0),
            Err(D5StoreError::CausalConflict)
        );
        envelope_record(&store, &original, 0).unwrap();
        assert_eq!(
            envelope_record(&store, &conflict, 0),
            Err(D5StoreError::CausalConflict)
        );
        envelope_clear(&store, &original, 0).unwrap();
        register_ingress_boot(&store, &ownership.scope, "new-boot").unwrap();
        register_ingress_boot(&store, &ownership.scope, "boot").unwrap();
        assert_eq!(
            envelope_mark_pending(&store, &original, 0),
            Err(D5StoreError::NewerUnusable)
        );
        assert_eq!(
            envelope_record(&store, &original, 0),
            Err(D5StoreError::NewerUnusable)
        );
    }

    fn carry_fixture(
        receipt: &ReceiptV1,
        edge: &LineageEdge,
    ) -> (CarryProjectionV1, Vec<NativeMessage>) {
        let manifest = receipt.manifest.as_ref().unwrap();
        let members = manifest
            .messages
            .iter()
            .flat_map(|message| {
                message.blocks.iter().map(|block| CarryMemberV1 {
                    identity: block.predecessor_identity.clone(),
                    validation: CarryMemberValidationV1::Frozen {
                        served_sha256: block.served.sha256.clone(),
                    },
                })
            })
            .collect::<Vec<_>>();
        let returned = manifest
            .messages
            .iter()
            .enumerate()
            .map(|(position, message)| NativeMessage {
                position: position as u64,
                ordinal: message.ordinal,
                mid: message.native_mid.clone(),
                role: message.role.clone(),
                blocks: message
                    .blocks
                    .iter()
                    .map(|block| NativeBlock {
                        index: block.index,
                        kind: block.kind.clone(),
                        bytes: b"tail\n".to_vec(),
                        provenance: ProvenanceTag::Native,
                        tool_links: vec![],
                    })
                    .collect(),
            })
            .collect();
        let proof = CarryProjectionV1 {
            schema_version: 1,
            receipt_id: receipt.receipt_id.clone(),
            archive_id: receipt.refs.as_ref().unwrap().archive_id.clone(),
            manifest_digest: receipt.refs.as_ref().unwrap().manifest_digest.clone(),
            row_version: 1,
            coverage_identity: None,
            native_continuation_identity: edge.native_continuation_identity.clone(),
            coverage_proof: vec![CoverageProofV1::ReceiptBacked {
                covered: members
                    .iter()
                    .map(|member| member.identity.clone())
                    .collect(),
            }],
            members,
            projection_digest: ProjectionDigestV1 {
                sha256: aggregate_projection_digest(1, &[]),
                row_version: 1,
                units: vec![],
            },
        };
        (proof, returned)
    }

    #[test]
    fn d5_rejected_carry_pass_publishes_nothing_and_keeps_custody() {
        let (_dir, descriptor, store) = new_store();
        let attempt = admitted(&store, "a1", 2);
        let receipt = seal(&store, &attempt.key, &ticket(1));
        let edge = edge(&attempt, &receipt);
        record_redeemed_edge(&store, &attempt.key, &edge).unwrap();
        let (proof, returned) = carry_fixture(&receipt, &edge);

        accept_carry_pass(&store, &attempt.key, &proof, &returned, None).unwrap();
        let accepted = load_accepted_carry(&store, &attempt.key).unwrap();
        let custody = load_attempt_by_key(&store, &attempt.key).unwrap();
        assert!(
            !custody
                .as_ref()
                .unwrap()
                .outstanding_carry
                .as_ref()
                .unwrap()
                .discharged
        );
        for changed in [
            vec![],
            returned[..1].to_vec(),
            vec![returned[1].clone(), returned[0].clone()],
        ] {
            assert!(accept_carry_pass(&store, &attempt.key, &proof, &changed, None).is_err());
            assert_eq!(load_accepted_carry(&store, &attempt.key).unwrap(), accepted);
            assert_eq!(load_attempt_by_key(&store, &attempt.key).unwrap(), custody);
        }
        let mut forged = proof.clone();
        forged.coverage_proof = vec![CoverageProofV1::Discharged {
            by: DischargeByV1::Fold {
                units: vec![UnitKey::new("unknown").unwrap()],
            },
        }];
        assert!(accept_carry_pass(&store, &attempt.key, &forged, &[], Some(99)).is_err());
        drop(store);
        let reopened = MidStore::open(&descriptor).unwrap();
        assert_eq!(
            load_accepted_carry(&reopened, &attempt.key).unwrap(),
            accepted
        );
        assert_eq!(
            load_attempt_by_key(&reopened, &attempt.key).unwrap(),
            custody
        );
    }

    #[test]
    fn d5_carry_current_units_discharge_atomically_and_prior_units_never_authorize() {
        let (_dir, _descriptor, store) = new_store();
        let attempt = admitted(&store, "a1", 2);
        let receipt = seal(&store, &attempt.key, &ticket(1));
        let edge = edge(&attempt, &receipt);
        acquire_send_authority(
            &store,
            &attempt.key,
            &ticket(1),
            &receipt,
            &attempt.key.attempt_id,
            &RetryIdentity::new("delivered").unwrap(),
        )
        .unwrap();
        record_redeemed_edge(&store, &attempt.key, &edge).unwrap();
        let (mut proof, _) = carry_fixture(&receipt, &edge);
        proof.row_version = 2;
        proof.projection_digest.row_version = 2;
        let unit = UnitRecordV1 {
            unit: UnitKey::new("fold").unwrap(),
            kind: UnitKindV1::Compartment {
                compartment_sequence: 1,
            },
            coverage: UnitCoverageV1 { start: 0, end: 1 },
            locator: Some(UnitLocatorV1 {
                mid: crate::d5_protocol::Mid::new("fold-mid").unwrap(),
                index: 0,
            }),
            sha256: unit_projection_digest("fold", 2, b"fold"),
        };
        proof.projection_digest.units = vec![unit.clone()];
        proof.projection_digest.sha256 = aggregate_projection_digest(
            2,
            &[AggregateUnit {
                unit: "fold",
                kind: &unit.kind,
                coverage: &unit.coverage,
                bytes: b"fold",
            }],
        );
        proof.coverage_proof = vec![CoverageProofV1::Discharged {
            by: DischargeByV1::Fold {
                units: vec![unit.unit.clone()],
            },
        }];
        let returned = vec![crate::d5_returned::ReturnedMessageViewV1 {
            ordinal: None,
            synthetic: true,
            harness_id: Some(Mid::new("fold-mid").unwrap()),
            role: Role::User,
            blocks: vec![crate::d5_returned::ReturnedBlockV1 {
                index: 0,
                kind: BlockKind::Text,
                bytes: b"fold".to_vec(),
            }],
        }];

        let mut tampered = returned.clone();
        tampered[0].blocks[0].bytes = b"tampered".to_vec();
        assert!(
            super::accept_carry_pass(&store, &attempt.key, &proof, &tampered, Some(1)).is_err()
        );
        assert!(load_accepted_carry(&store, &attempt.key).unwrap().is_none());
        let accepted =
            super::accept_carry_pass(&store, &attempt.key, &proof, &returned, Some(1)).unwrap();
        assert!(accepted.outstanding_carry.unwrap().discharged);
        let previous = load_accepted_carry(&store, &attempt.key).unwrap();
        let mut absent = proof.clone();
        absent.projection_digest.units.clear();
        absent.projection_digest.sha256 = aggregate_projection_digest(2, &[]);
        assert!(super::accept_carry_pass(&store, &attempt.key, &absent, &[], Some(1)).is_err());
        let mut regression = proof.clone();
        regression.row_version = 1;
        regression.projection_digest.row_version = 1;
        assert!(
            super::accept_carry_pass(&store, &attempt.key, &regression, &returned, Some(1))
                .is_err()
        );
        assert_eq!(load_accepted_carry(&store, &attempt.key).unwrap(), previous);
    }

    #[test]
    fn d5_real_compartment_requires_current_bytes_and_coverage_identity() {
        let (_dir, _descriptor, store) = new_store();
        let attempt = admitted(&store, "a1", 2);
        let receipt = seal(&store, &attempt.key, &ticket(1));
        let edge = edge(&attempt, &receipt);
        acquire_send_authority(
            &store,
            &attempt.key,
            &ticket(1),
            &receipt,
            &attempt.key.attempt_id,
            &RetryIdentity::new("delivered").unwrap(),
        )
        .unwrap();
        record_redeemed_edge(&store, &attempt.key, &edge).unwrap();
        let (mut proof, _) = carry_fixture(&receipt, &edge);
        let unit = UnitRecordV1 {
            unit: UnitKey::new("fold").unwrap(),
            kind: UnitKindV1::Compartment {
                compartment_sequence: 1,
            },
            coverage: UnitCoverageV1 { start: 0, end: 1 },
            locator: Some(UnitLocatorV1 {
                mid: crate::d5_protocol::Mid::new("fold-mid").unwrap(),
                index: 0,
            }),
            sha256: unit_projection_digest("fold", 1, b"fold"),
        };
        proof.projection_digest.units = vec![unit.clone()];
        proof.projection_digest.sha256 = aggregate_projection_digest(
            1,
            &[AggregateUnit {
                unit: "fold",
                kind: &unit.kind,
                coverage: &unit.coverage,
                bytes: b"fold",
            }],
        );
        proof.coverage_proof = vec![CoverageProofV1::RealCompartment {
            covered: proof
                .members
                .iter()
                .map(|member| member.identity.clone())
                .collect(),
            unit: unit.unit.clone(),
        }];
        let returned = vec![crate::d5_returned::ReturnedMessageViewV1 {
            ordinal: None,
            synthetic: true,
            harness_id: Some(Mid::new("fold-mid").unwrap()),
            role: Role::User,
            blocks: vec![crate::d5_returned::ReturnedBlockV1 {
                index: 0,
                kind: BlockKind::Text,
                bytes: b"fold".to_vec(),
            }],
        }];

        assert!(
            super::accept_carry_pass(&store, &attempt.key, &proof, &returned, Some(1)).is_err()
        );
        assert!(load_accepted_carry(&store, &attempt.key).unwrap().is_none());
        proof.coverage_identity = Some(BlockIdentity {
            mid: Mid::new("fold-mid").unwrap(),
            index: 0,
            ordinal: 2,
        });
        assert!(
            !super::accept_carry_pass(&store, &attempt.key, &proof, &returned, Some(1))
                .unwrap()
                .outstanding_carry
                .unwrap()
                .discharged
        );
        assert!(super::accept_carry_pass(&store, &attempt.key, &proof, &[], Some(1)).is_err());
    }

    #[test]
    fn d5_empty_reduction_is_valid_discharge_but_never_a_fold() {
        let (_dir, _descriptor, store) = new_store();
        let attempt = admitted(&store, "a1", 2);
        let receipt = seal(&store, &attempt.key, &ticket(1));
        let edge = edge(&attempt, &receipt);
        acquire_send_authority(
            &store,
            &attempt.key,
            &ticket(1),
            &receipt,
            &attempt.key.attempt_id,
            &RetryIdentity::new("delivered").unwrap(),
        )
        .unwrap();
        record_redeemed_edge(&store, &attempt.key, &edge).unwrap();
        let (mut proof, _) = carry_fixture(&receipt, &edge);
        let unit = UnitRecordV1 {
            unit: UnitKey::new("reduction").unwrap(),
            kind: UnitKindV1::Reduction,
            coverage: UnitCoverageV1 { start: 0, end: 1 },
            locator: None,
            sha256: unit_projection_digest("reduction", 1, &[]),
        };
        for member in &mut proof.members {
            member.validation = CarryMemberValidationV1::Projected {
                unit: unit.unit.clone(),
                row_version: 1,
                sha256: unit.sha256.clone(),
            };
        }
        proof.projection_digest.units = vec![unit.clone()];
        proof.projection_digest.sha256 = aggregate_projection_digest(
            1,
            &[AggregateUnit {
                unit: "reduction",
                kind: &unit.kind,
                coverage: &unit.coverage,
                bytes: &[],
            }],
        );

        proof.coverage_proof = vec![CoverageProofV1::Discharged {
            by: DischargeByV1::Fold {
                units: vec![unit.unit.clone()],
            },
        }];
        assert!(accept_carry_pass(&store, &attempt.key, &proof, &[], Some(1)).is_err());
        proof.coverage_proof = vec![CoverageProofV1::Discharged {
            by: DischargeByV1::Reduction {
                units: vec![unit.unit.clone()],
            },
        }];
        assert!(
            accept_carry_pass(&store, &attempt.key, &proof, &[], None)
                .unwrap()
                .outstanding_carry
                .unwrap()
                .discharged
        );
    }

    #[test]
    fn d5_canonical_manifest_and_served_bytes_match_independent_ce1_control() {
        let (_dir, _descriptor, store) = new_store();
        let attempt = admitted(&store, "a1", 1);
        let receipt = seal(&store, &attempt.key, &ticket(1));
        // Independently encoded with Python struct.pack U32/U64 big endian and hashlib.
        assert_eq!(
            receipt.refs.unwrap().manifest_digest.as_str(),
            "5fccc3b6db6050959fa6c1624c069cf7fd230f7e7ab883dbf0a53fba578997c0"
        );
        assert_eq!(
            served_digest(b"tail\n").as_str(),
            "6ccf580d213ba5843f6c4073d3f9a3885be25a84ce8c26ba1e68765f9b97bd55"
        );
    }

    #[test]
    fn d5_conflicting_pending_record_cannot_replace_durable_envelope() {
        let (_dir, _descriptor, store) = new_store();
        let ownership = ingress(&store, "boot", 1, "owner");
        record_ingress_ownership(&store, &ownership).unwrap();
        let original = envelope(1, "boot", "request");
        envelope_mark_pending(&store, &original, 0).unwrap();
        let mut conflict = original.clone();
        conflict.model = ModelId::new("foreign").unwrap();
        let result = envelope_record(&store, &conflict, 0);
        let persisted: Option<String> = with_d5_txn(&store, |conn| {
            conn.query_row("SELECT record_json FROM d5_envelope_slots", [], |row| {
                row.get(0)
            })
        })
        .unwrap();
        assert_eq!(persisted, None);
        assert_eq!(result, Err(D5StoreError::CausalConflict));
        envelope_record(&store, &original, 0).unwrap();
        envelope_clear(&store, &original, 0).unwrap();
        assert_eq!(
            load_latest_envelope(&store, &EnvelopeScope::from_record(&original)).unwrap(),
            Some(original)
        );
    }

    #[test]
    fn d5_later_fence_never_erases_valid_late_sealed_custody() {
        let (_dir, _descriptor, store) = new_store();
        let first = admitted(&store, "a1", 1);
        bind_ticket_cas(&store, &first.key, &ticket(1)).unwrap();
        let receipt = tests::sealed_receipt(
            &load_attempt_by_key(&store, &first.key).unwrap().unwrap(),
            &ticket(1),
        );
        let scope = AttemptScope::from_key(&first.key);
        record_restart_fence(
            &store,
            &scope,
            &ResolveResult::Resolved {
                attempt_outcome: None,
                p_fence: PFence::Sealed {
                    receipt_id: receipt.receipt_id.clone(),
                },
                fence_generation: 8,
                resolve_generation: 5,
            },
        )
        .unwrap();
        let loaded = record_attempt_outcome(
            &store,
            &first.key,
            &AttemptOutcome::Sealed {
                receipt: Box::new(receipt.clone()),
            },
        )
        .unwrap();
        assert_eq!(loaded.sealed_receipt, Some(receipt));
        assert_eq!(current_fence_generation(&store, &scope).unwrap(), 8);
        assert_eq!(loaded.admission_ticket, Some(ticket(1)));
    }

    #[test]
    fn d5_release_reply_without_p_fence_requires_authoritative_resolve() {
        let (_dir, _descriptor, store) = new_store();
        let first = admitted(&store, "a1", 1);
        let receipt = seal(&store, &first.key, &ticket(1));
        let scope = AttemptScope::from_key(&first.key);
        close_alias(&store, &first.key, &first.key.attempt_id).unwrap();
        revoke_to_never_send(&store, &first.key, &receipt.receipt_id).unwrap();
        record_released(&store, &first.key, &receipt.receipt_id).unwrap();
        assert_eq!(
            load_response_fence(&store, &scope).unwrap(),
            Some(ResponseFence {
                generation: 6,
                p_fence: None
            })
        );
        assert_eq!(
            current_fence_generation(&store, &scope),
            Err(D5StoreError::Unknown)
        );
        let mut new = attempt(
            "new",
            "22",
            "allocation-new",
            first.allocation.messages.clone(),
        );
        new.fence_generation = 6;
        assert!(super::persist_attempt(&store, &new, limits()).is_err());
        record_resolve_result(
            &store,
            &first.key,
            &ResolveResult::Resolved {
                attempt_outcome: Some(AttemptOutcome::Released {
                    receipt_id: receipt.receipt_id,
                }),
                p_fence: PFence::None,
                fence_generation: 6,
                resolve_generation: 2,
            },
        )
        .unwrap();
        assert_eq!(current_fence_generation(&store, &scope).unwrap(), 6);
        super::persist_attempt(&store, &new, limits()).unwrap();
    }

    #[test]
    fn d5_bound_alias_can_own_seal_while_first_observation_is_unbound() {
        let (_dir, _descriptor, store) = new_store();
        let first = admitted(&store, "a1", 1);
        let alias = tests::persist_attempt(
            &store,
            &attempt("a2", "11", "allocation", first.allocation.messages.clone()),
        )
        .unwrap();
        bind_ticket_cas(&store, &alias.key, &ticket(2)).unwrap();
        let loaded = load_attempt(&store, &AttemptScope::from_key(&first.key))
            .unwrap()
            .unwrap();
        assert_eq!(loaded.key.attempt_id, alias.key.attempt_id);
        let mut receipt = tests::sealed_receipt(&loaded, &ticket(2));
        receipt.attempt_id = alias.key.attempt_id.clone();
        receipt.aliases = vec![ReceiptAlias {
            attempt_id: alias.key.attempt_id.clone(),
            ticket: ticket(2),
        }];
        for message in &mut receipt.manifest.as_mut().unwrap().messages {
            for block in &mut message.blocks {
                if let ManifestProvenance::Native { attempt_id, .. } = &mut block.provenance {
                    *attempt_id = alias.key.attempt_id.clone();
                }
            }
        }
        receipt.refs.as_mut().unwrap().manifest_digest =
            manifest_digest(receipt.manifest.as_ref().unwrap());
        record_attempt_outcome(
            &store,
            &alias.key,
            &AttemptOutcome::Sealed {
                receipt: Box::new(receipt.clone()),
            },
        )
        .unwrap();
        assert!(load_attempt_by_key(&store, &first.key)
            .unwrap()
            .unwrap()
            .admission_ticket
            .is_none());
        acquire_send_authority(
            &store,
            &alias.key,
            &ticket(2),
            &receipt,
            &alias.key.attempt_id,
            &RetryIdentity::new("reply").unwrap(),
        )
        .unwrap();
    }

    #[test]
    fn d5_initial_schema_refuses_ahead_without_changing_mid_data() {
        let (_dir, _descriptor, store) = new_store();
        let assigned = issue(&store, 2);
        let shared = store.shared_store();
        shared.migrate(D5_NAMESPACE,&[Migration{version:1,statements:""},Migration{version:2,statements:""},Migration{version:3,statements:"CREATE TABLE future_d5_evidence(value TEXT); INSERT INTO future_d5_evidence VALUES('retained');"}]).unwrap();
        assert!(register_d5_migrations(&shared).is_err());
        assert_eq!(issue(&store, 2), assigned);
        let retained: String = with_d5_txn(&store, |conn| {
            conn.query_row("SELECT value FROM future_d5_evidence", [], |row| row.get(0))
        })
        .unwrap();
        assert_eq!(retained, "retained");
    }

    #[test]
    fn d5_unknown_or_stale_fences_never_become_admission_authority() {
        let (_dir, _descriptor, store) = new_store();
        let messages = issue(&store, 1);
        let mut new = attempt("a1", "11", "allocation", messages);
        new.fence_generation = 900;
        assert!(super::persist_attempt(&store, &new, limits()).is_err());
        new.fence_generation = 3;
        assert!(super::persist_attempt(&store, &new, limits()).is_err());
        let scope = AttemptScope::from_key(&new.key);
        assert_eq!(current_fence_generation(&store, &scope).unwrap(), 4);
        let unknown = AttemptScope {
            predecessor_key: "absent".to_owned(),
            ..scope
        };
        assert_eq!(
            current_fence_generation(&store, &unknown),
            Err(D5StoreError::Unknown)
        );
    }

    #[test]
    fn d5_admission_limits_count_aliases_not_retries_and_never_block_positive_custody() {
        let (_dir, _descriptor, store) = new_store();
        let messages = issue(&store, 1);
        let new = attempt("a1", "11", "allocation", messages.clone());
        let first = super::persist_attempt(&store, &new, limits()).unwrap();
        let bytes: i64 = with_d5_txn(&store, |conn| {
            conn.query_row("SELECT admission_bytes FROM d5_attempts", [], |row| {
                row.get(0)
            })
        })
        .unwrap();
        let exact = AdmissionLimits {
            attempts: std::num::NonZeroU64::new(1).unwrap(),
            bytes: std::num::NonZeroU64::new(bytes as u64).unwrap(),
        };
        assert!(super::persist_attempt(&store, &new, exact).is_ok());
        let alias = attempt("a2", "11", "allocation", messages);
        assert!(super::persist_attempt(
            &store,
            &alias,
            AdmissionLimits {
                bytes: limits().bytes,
                ..exact
            }
        )
        .is_err());
        let (_byte_dir, _byte_descriptor, byte_store) = new_store();
        issue(&byte_store, 1);
        let too_small = AdmissionLimits {
            attempts: limits().attempts,
            bytes: std::num::NonZeroU64::new(bytes as u64 - 1).unwrap(),
        };
        assert!(super::persist_attempt(&byte_store, &new, too_small).is_err());
        assert!(load_attempt_by_key(&byte_store, &new.key)
            .unwrap()
            .is_none());
        super::persist_attempt(&byte_store, &new, exact).unwrap();
        let receipt = seal(&store, &first.key, &ticket(1));
        println!(
            "sizing minimal attempt admission_bytes={bytes}; complete receipt JSON bytes={}",
            serde_json::to_vec(&receipt).unwrap().len()
        );
        let specimen: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../docs/contracts/d5-preservation/855193ccd/expected-manifest-v1.json"
        ))
        .unwrap();
        let blocks: usize = specimen["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|message| message["blocks"].as_array().unwrap().len())
            .sum();
        let (_sizing_dir, _sizing_descriptor, sizing_store) = new_store();
        let sizing_attempt = admitted(&sizing_store, "a1", blocks);
        let representative = seal(&sizing_store, &sizing_attempt.key, &ticket(1));
        let representative_admission: i64 = with_d5_txn(&sizing_store, |conn| {
            conn.query_row("SELECT admission_bytes FROM d5_attempts", [], |row| {
                row.get(0)
            })
        })
        .unwrap();
        println!("sizing representative admission_bytes={representative_admission}");
        println!("sizing retained manifest blocks={blocks}; representative complete receipt JSON bytes={}",serde_json::to_vec(&representative).unwrap().len());
        close_alias(&store, &first.key, &first.key.attempt_id).unwrap();
        let authorization = revoke_to_never_send(&store, &first.key, &receipt.receipt_id).unwrap();
        record_released(&store, &first.key, &receipt.receipt_id).unwrap();
        assert_eq!(
            retire_terminal_groups(
                &store,
                &AttemptScope::from_key(&first.key),
                2,
                std::num::NonZeroU64::new(1).unwrap()
            )
            .unwrap(),
            1
        );
        let loaded = load_attempt_by_key(&store, &first.key).unwrap().unwrap();
        assert_eq!(loaded.sealed_receipt, Some(receipt));
        assert_eq!(loaded.release_authorization, Some(authorization));
        assert!(
            load_recovery_attempts(&store, &AttemptScope::from_key(&first.key))
                .unwrap()
                .is_empty()
        );
    }
}

#[cfg(test)]
mod custody_transfer_tests {
    use super::tests::accept_carry_pass;
    use super::*;
    use crate::d5_protocol::*;
    use crate::mid::MessageFps;
    use cortexkit_store::StorageDescriptor;
    use serde_json::json;

    // These proof digests were derived independently with Python struct.pack
    // big-endian CE1 preimages and hashlib, not the validator's digest functions.
    const UNIT_RED_V7: &str = "3dc9079367264990f8614660b3f0a1f5ab3b133c4ed3e841bff793f38a84f90a";
    const AGGREGATE_RED_V7: &str =
        "773ec8d53e2414222fff9f75b72c4d9d5292af1945d128358761381c36035667";
    const AGGREGATE_EMPTY_V8: &str =
        "738d8a9c7ccec11b0a0376c3523c89e6e77d6bd00ac5ea99ecbbd4592e534513";
    const AGGREGATE_EMPTY_V1: &str =
        "9a1f6b40b573a877279f33c6e43539088ac62c4b4d52c1e949651400a71b959e";
    const SERVED_RED: &str = "fccfc13eb1d300ab2a452804e86cf5c313d231443e2fe244cba40baee909e8a7";

    struct HeldReceipt {
        key: AttemptKey,
        sealed: ReceiptV1,
        edge: LineageEdge,
    }

    struct ReceiptSetup<'a> {
        predecessor: &'a str,
        successor: &'a str,
        attempt_id: &'a str,
        receipt_id: &'a str,
        inherited: Option<(&'a HeldReceipt, usize)>,
    }

    fn hold_receipt(store: &MidStore, setup: ReceiptSetup<'_>) -> HeldReceipt {
        hold_receipt_with_manifest(store, setup, |_| {})
    }

    fn hold_receipt_with_manifest(
        store: &MidStore,
        setup: ReceiptSetup<'_>,
        amend: impl FnOnce(&mut crate::d5_protocol::ManifestV1),
    ) -> HeldReceipt {
        hold_receipt_in_incarnation(store, setup, 1, amend)
    }

    fn hold_receipt_in_incarnation(
        store: &MidStore,
        setup: ReceiptSetup<'_>,
        incarnation: u64,
        amend: impl FnOnce(&mut crate::d5_protocol::ManifestV1),
    ) -> HeldReceipt {
        hold_receipt_mode(store, setup, incarnation, amend, true)
    }

    fn hold_receipt_mode(
        store: &MidStore,
        setup: ReceiptSetup<'_>,
        incarnation: u64,
        amend: impl FnOnce(&mut crate::d5_protocol::ManifestV1),
        redeem: bool,
    ) -> HeldReceipt {
        let scope = AttemptScope {
            predecessor_key: setup.predecessor.to_owned(),
            agent: "agent".to_owned(),
            incarnation,
        };
        record_restart_fence(
            store,
            &scope,
            &ResolveResult::Resolved {
                attempt_outcome: None,
                p_fence: PFence::None,
                fence_generation: 4,
                resolve_generation: 1,
            },
        )
        .unwrap();
        let registration = register_ingress_boot(store, &scope, "boot").unwrap();
        record_ingress_ownership(
            store,
            &IngressOwnership {
                scope: scope.clone(),
                boot_id: registration.boot_id,
                watermark: registration.durable_watermark,
                sequence_seen: 1,
                ownership_id: "owner".to_owned(),
                fence_generation: 4,
                acquired_at_ms: 10,
            },
        )
        .unwrap();
        let fps = (0..2)
            .map(|index| MessageFps {
                content_fp: format!("content-{index}"),
                identity_fp: Some(format!("source-{index}")),
            })
            .collect::<Vec<_>>();
        let issued = store
            .assign_and_persist_fps(setup.predecessor, &fps, 1)
            .unwrap();
        let positions = issued
            .into_iter()
            .enumerate()
            .map(|(index, assigned)| PositionalIdentity {
                source_position: index as u64,
                mid: assigned.mid,
                ordinal: assigned.ordinal,
                source_digest: format!("source-{index}"),
            })
            .collect();
        let mut observed = tests::attempt(
            setup.attempt_id,
            "11",
            &format!("allocation-{}", setup.attempt_id),
            positions,
        );
        observed.key.predecessor_key = SessionKey::new(setup.predecessor).unwrap();
        observed.key.incarnation = incarnation;
        let admitted = persist_attempt(store, &observed, tests::limits()).unwrap();
        let ticket = AdmissionTicket {
            predecessor_key: admitted.key.predecessor_key.clone(),
            agent: admitted.key.agent.clone(),
            incarnation: admitted.key.incarnation,
            resolve_generation: 1,
        };
        bind_ticket_cas(store, &admitted.key, &ticket).unwrap();
        let mut sealed = tests::sealed_receipt(
            &load_attempt_by_key(store, &admitted.key).unwrap().unwrap(),
            &ticket,
        );
        sealed.receipt_id = ReceiptId::new(setup.receipt_id).unwrap();
        sealed.predecessor_key = admitted.key.predecessor_key.clone();
        sealed.owner_key = admitted.key.predecessor_key.clone();
        sealed.incarnation = admitted.key.incarnation;
        let winner_ingress = load_ingress_ownership(store, &AttemptScope::from_key(&admitted.key))
            .unwrap()
            .unwrap();
        sealed.ingress = crate::d5_protocol::IngressEvidence {
            boot_id: crate::d5_protocol::BootId::new(winner_ingress.boot_id).unwrap(),
            watermark: winner_ingress.watermark,
            sequence_seen: winner_ingress.sequence_seen,
            ownership_id: crate::d5_protocol::OwnershipId::new(winner_ingress.ownership_id)
                .unwrap(),
        };
        sealed.recognition_token = RecognitionToken::new(if setup.inherited.is_some() {
            "baisem2ekvthpcezvk5q"
        } else {
            "aaisem2ekvthpcezvk5q"
        })
        .unwrap();
        for (index, message) in sealed
            .manifest
            .as_mut()
            .unwrap()
            .messages
            .iter_mut()
            .enumerate()
        {
            for block in &mut message.blocks {
                block.provenance = ManifestProvenance::Native {
                    attempt_id: admitted.key.attempt_id.clone(),
                    predecessor_key: admitted.key.predecessor_key.clone(),
                    message_position: index as u64,
                };
                if let Some((origin, count)) = setup.inherited {
                    if index < count {
                        block.provenance = ManifestProvenance::InheritedFrom {
                            receipt_id: origin.sealed.receipt_id.clone(),
                            origin_identity: BlockIdentity {
                                mid: origin.sealed.manifest.as_ref().unwrap().messages[index]
                                    .native_mid
                                    .clone(),
                                index: origin.sealed.manifest.as_ref().unwrap().messages[index]
                                    .blocks[0]
                                    .index,
                                ordinal: origin.sealed.manifest.as_ref().unwrap().messages[index]
                                    .ordinal,
                            },
                        };
                        // The first original member was already reduced before the
                        // successor sealed: transfer its red projection, not its tail.
                        if index == 0 {
                            block.served.len = 3;
                            block.served.sha256 = Digest::new(SERVED_RED).unwrap();
                            block.applied_unit = Some(UnitKey::new("u1").unwrap());
                        }
                    }
                }
            }
        }
        amend(sealed.manifest.as_mut().unwrap());
        bind_fixture_archive(&mut sealed);
        let marker = format!(" mc-d5:{}:{}", sealed.receipt_id, sealed.recognition_token);
        let mut marker_payload = Vec::new();
        crate::d5_protocol::push_bytes(&mut marker_payload, marker.as_bytes());
        let Known::Known { value: reserve } = &mut sealed.budget.policy_reserve else {
            unreachable!()
        };
        reserve.recognition_suffix_sha256 = Digest::from_hash(&Sha256::digest(
            crate::d5_protocol::domain_preimage("mc.d5.recognition-suffix.v1", 1, &marker_payload),
        ));
        record_prepare_result(
            store,
            &admitted.key,
            &PrepareResult {
                attempt_outcome: AttemptOutcome::Sealed {
                    receipt: Box::new(sealed.clone()),
                },
                p_fence: PFence::Sealed {
                    receipt_id: sealed.receipt_id.clone(),
                },
                fence_generation: 5,
            },
        )
        .unwrap();
        let mut edge = tests::edge(&admitted, &sealed);
        edge.edge_id = EdgeId::new(format!("edge-{}", setup.attempt_id)).unwrap();
        edge.successor_key = SessionKey::new(setup.successor).unwrap();
        if !redeem {
            return HeldReceipt {
                key: admitted.key,
                sealed,
                edge,
            };
        }
        let retry = RetryIdentity::new(format!("send-{}", setup.attempt_id)).unwrap();
        acquire_send_authority(
            store,
            &admitted.key,
            &ticket,
            &sealed,
            &admitted.key.attempt_id,
            &retry,
        )
        .unwrap();
        complete_send_retry(store, &admitted.key, &retry).unwrap();
        tests::save_redeem_request(store, &admitted.key, &edge).unwrap();
        record_redeem_result(
            store,
            &admitted.key,
            &RedeemResult::Redeemed {
                receipt_id: sealed.receipt_id.clone(),
                edge: Box::new(edge.clone()),
                existing: false,
                fence_generation: 6,
                lineage_adopted_from: None,
            },
        )
        .unwrap();
        HeldReceipt {
            key: admitted.key,
            sealed,
            edge,
        }
    }

    // This deliberately small independent CE1 encoder covers the text and paired-tool
    // archives used below. It builds real hash-bound fixture refs, rather than
    // reusing a synthetic archive identity for different inherited manifests.
    pub(super) fn bind_fixture_archive(receipt: &mut ReceiptV1) {
        fn text(out: &mut Vec<u8>, value: &str) {
            out.extend_from_slice(&(value.len() as u64).to_be_bytes());
            out.extend_from_slice(value.as_bytes());
        }
        fn number(out: &mut Vec<u8>, value: u64) {
            out.extend_from_slice(&value.to_be_bytes());
        }
        fn identity(out: &mut Vec<u8>, value: &BlockIdentity) {
            text(out, value.mid.as_str());
            number(out, value.index);
            number(out, value.ordinal);
        }
        fn digest(out: &mut Vec<u8>, value: &Digest) {
            for pair in value.as_str().as_bytes().as_chunks::<2>().0 {
                out.push(u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap());
            }
        }
        fn hash(tag: &str, payload: &[u8]) -> Digest {
            let mut preimage = (tag.len() as u32).to_be_bytes().to_vec();
            preimage.extend_from_slice(tag.as_bytes());
            preimage.extend_from_slice(&1_u32.to_be_bytes());
            preimage.extend_from_slice(payload);
            Digest::from_hash(&Sha256::digest(preimage))
        }
        let manifest = receipt.manifest.as_ref().unwrap();
        let mut encoded = Vec::new();
        for version in [
            manifest.schema_version,
            manifest.normalization_version,
            manifest.encoding_version,
        ] {
            number(&mut encoded, version);
        }
        number(&mut encoded, manifest.messages.len() as u64);
        let mut projected = Vec::new();
        number(&mut projected, manifest.messages.len() as u64);
        let mut applied_units = Vec::new();
        for message in &manifest.messages {
            number(&mut encoded, message.ordinal);
            text(&mut encoded, message.native_mid.as_str());
            encoded.push(u8::from(message.native_position.is_some()));
            if let Some(position) = message.native_position {
                number(&mut encoded, position);
            }
            let role_tag: u32 = match &message.role {
                Role::User => 0,
                Role::Assistant => 1,
                Role::System => 2,
                Role::Tool => 3,
                Role::Other { .. } => 4,
            };
            encoded.extend_from_slice(&role_tag.to_be_bytes());
            if let Role::Other { wire_role } = &message.role {
                text(&mut encoded, wire_role);
            }
            assert_eq!(message.blocks.len(), 1);
            number(&mut encoded, 1);
            let block = &message.blocks[0];
            number(&mut encoded, block.index);
            let kind_tag: u32 = match &block.kind {
                BlockKind::Text => 0,
                BlockKind::ToolUse => 3,
                BlockKind::ToolResult => 4,
                _ => panic!("fixture kind needs an explicit CE1 tag"),
            };
            encoded.extend_from_slice(&kind_tag.to_be_bytes());
            identity(&mut encoded, &block.predecessor_identity);
            match &block.provenance {
                ManifestProvenance::Native {
                    attempt_id,
                    predecessor_key,
                    message_position,
                } => {
                    encoded.extend_from_slice(&0_u32.to_be_bytes());
                    text(&mut encoded, attempt_id.as_str());
                    text(&mut encoded, predecessor_key.as_str());
                    number(&mut encoded, *message_position);
                }
                ManifestProvenance::InheritedFrom {
                    receipt_id,
                    origin_identity,
                } => {
                    encoded.extend_from_slice(&1_u32.to_be_bytes());
                    text(&mut encoded, receipt_id.as_str());
                    identity(&mut encoded, origin_identity);
                }
            }
            number(&mut encoded, block.source.len);
            digest(&mut encoded, &block.source.sha256);
            number(&mut encoded, block.served.len);
            digest(&mut encoded, &block.served.sha256);
            encoded.push(u8::from(block.applied_unit.is_some()));
            if let Some(unit) = &block.applied_unit {
                text(&mut encoded, unit.as_str());
                applied_units.push(json!({"unit":unit,"row_version":7,"bytes":"red"}));
            }
            number(&mut encoded, block.tool_links.len() as u64);
            for arc in &block.tool_links {
                text(&mut encoded, &arc.tool_use_id);
                for endpoint in [&arc.use_identity, &arc.result_identity] {
                    encoded.push(u8::from(endpoint.is_some()));
                    if let Some(endpoint) = endpoint {
                        identity(&mut encoded, endpoint);
                    }
                }
            }
            let content = if block.kind == BlockKind::Text {
                json!(if block.applied_unit.is_some() {
                    "red"
                } else {
                    "tail\n"
                })
            } else {
                json!([fixture_tool_block(&block.kind)])
            };
            let bytes = crate::canonical::canonical_json_bytes(
                &json!({"role":message.role,"content":content}),
            );
            number(&mut projected, bytes.len() as u64);
            projected.extend_from_slice(&bytes);
        }
        let state_payload = crate::canonical::canonical_json_bytes(
            &json!({"drops":[],"ledger":[],"tags":[],"units":applied_units}),
        );
        let mut applied = Vec::new();
        number(&mut applied, 1);
        number(&mut applied, state_payload.len() as u64);
        applied.extend_from_slice(&state_payload);
        let mut archive = Vec::new();
        number(&mut archive, 1);
        number(&mut archive, 1);
        archive.extend_from_slice(&encoded);
        archive.extend_from_slice(&projected);
        archive.extend_from_slice(&applied);
        let applied_hash = hash("mc.d5.applied.v1", &applied);
        receipt.sealed_state.as_mut().unwrap().applied_state_hash = applied_hash.clone();
        receipt.refs = Some(TransferRefs {
            archive_id: ArchiveId::new(hash("mc.d5.archive.v1", &archive).to_string()).unwrap(),
            manifest_digest: hash("mc.d5.manifest.v1", &encoded),
            applied_state_hash: applied_hash,
        });
        let Known::Known { value: caps } = &mut receipt.budget.encoded_bytes else {
            unreachable!()
        };
        caps.archive = archive.len() as u64;
        caps.carry_frame = projected.len() as u64;
    }

    fn frozen_pass(held: &HeldReceipt) -> (CarryProjectionV1, Vec<NativeMessage>) {
        let manifest = held.sealed.manifest.as_ref().unwrap();
        let members = manifest
            .messages
            .iter()
            .flat_map(|message| {
                message.blocks.iter().map(|block| CarryMemberV1 {
                    identity: block.predecessor_identity.clone(),
                    validation: CarryMemberValidationV1::Frozen {
                        served_sha256: block.served.sha256.clone(),
                    },
                })
            })
            .collect::<Vec<_>>();
        let returned = manifest
            .messages
            .iter()
            .enumerate()
            .map(|(index, message)| NativeMessage {
                position: index as u64,
                ordinal: message.ordinal,
                mid: message.native_mid.clone(),
                role: message.role.clone(),
                blocks: message
                    .blocks
                    .iter()
                    .map(|block| NativeBlock {
                        index: block.index,
                        kind: block.kind.clone(),
                        bytes: fixture_block_bytes(block),
                        provenance: match &block.provenance {
                            ManifestProvenance::Native { .. } => ProvenanceTag::Native,
                            ManifestProvenance::InheritedFrom {
                                receipt_id,
                                origin_identity,
                            } => ProvenanceTag::Inherited {
                                receipt_id: receipt_id.clone(),
                                origin_identity: origin_identity.clone(),
                            },
                        },
                        tool_links: vec![],
                    })
                    .collect(),
            })
            .collect();
        (
            CarryProjectionV1 {
                schema_version: 1,
                receipt_id: held.sealed.receipt_id.clone(),
                archive_id: held.sealed.refs.as_ref().unwrap().archive_id.clone(),
                manifest_digest: held.sealed.refs.as_ref().unwrap().manifest_digest.clone(),
                row_version: 1,
                coverage_identity: None,
                native_continuation_identity: held.edge.native_continuation_identity.clone(),
                coverage_proof: vec![CoverageProofV1::ReceiptBacked {
                    covered: members
                        .iter()
                        .map(|member| member.identity.clone())
                        .collect(),
                }],
                members,
                projection_digest: ProjectionDigestV1 {
                    sha256: Digest::new(AGGREGATE_EMPTY_V1).unwrap(),
                    row_version: 1,
                    units: vec![],
                },
            },
            returned,
        )
    }

    fn seed_recorded_projection(store: &MidStore, held: &HeldReceipt) {
        let (mut proof, mut returned) = frozen_pass(held);
        returned[0].blocks[0].bytes = b"red".to_vec();
        proof.row_version = 7;
        proof.members[0].validation = CarryMemberValidationV1::Projected {
            sha256: Digest::new(UNIT_RED_V7).unwrap(),
            unit: UnitKey::new("u1").unwrap(),
            row_version: 7,
        };
        proof.projection_digest = ProjectionDigestV1 {
            row_version: 7,
            sha256: Digest::new(AGGREGATE_RED_V7).unwrap(),
            units: vec![UnitRecordV1 {
                unit: UnitKey::new("u1").unwrap(),
                kind: UnitKindV1::Reduction,
                coverage: UnitCoverageV1 { start: 0, end: 0 },
                locator: Some(UnitLocatorV1 {
                    mid: returned[0].mid.clone(),
                    index: 0,
                }),
                sha256: Digest::new(UNIT_RED_V7).unwrap(),
            }],
        };
        accept_carry_pass(store, &held.key, &proof, &returned, None).unwrap();
    }

    struct TransferFixture {
        _directory: tempfile::TempDir,
        descriptor: StorageDescriptor,
        store: MidStore,
        origin: HeldReceipt,
        target: HeldReceipt,
    }

    fn transfer_fixture(inherited_count: usize) -> TransferFixture {
        transfer_fixture_with_manifest(inherited_count, |_| {})
    }

    fn transfer_fixture_with_manifest(
        inherited_count: usize,
        amend: impl FnOnce(&mut crate::d5_protocol::ManifestV1),
    ) -> TransferFixture {
        let (directory, descriptor, store) = tests::new_store();
        let origin = hold_receipt(
            &store,
            ReceiptSetup {
                predecessor: "p",
                successor: "successor",
                attempt_id: "origin",
                receipt_id: "0f5c2d7e-1234-4abc-8def-0123456789ab",
                inherited: None,
            },
        );
        seed_recorded_projection(&store, &origin);
        let target = hold_receipt_with_manifest(
            &store,
            ReceiptSetup {
                predecessor: "successor",
                successor: "descendant",
                attempt_id: "target",
                receipt_id: "1f5c2d7e-1234-4abc-8def-0123456789ab",
                inherited: Some((&origin, inherited_count)),
            },
            amend,
        );
        seed_recorded_projection(&store, &target);
        TransferFixture {
            _directory: directory,
            descriptor,
            store,
            origin,
            target,
        }
    }

    fn transfer_pass(origin: &HeldReceipt, target: &HeldReceipt) -> CarryProjectionV1 {
        let (mut proof, _) = frozen_pass(origin);
        proof.row_version = 8;
        proof.projection_digest = ProjectionDigestV1 {
            row_version: 8,
            sha256: Digest::new(AGGREGATE_EMPTY_V8).unwrap(),
            units: vec![],
        };
        proof.members[0].validation = CarryMemberValidationV1::Projected {
            sha256: Digest::new(UNIT_RED_V7).unwrap(),
            unit: UnitKey::new("u1").unwrap(),
            row_version: 7,
        };
        proof.coverage_proof = vec![CoverageProofV1::Discharged {
            by: DischargeByV1::CustodyTransfer {
                transferee_receipt_id: target.sealed.receipt_id.clone(),
                edge_id: target.edge.edge_id.clone(),
                origin: TransferOriginV1 {
                    receipt_id: origin.sealed.receipt_id.clone(),
                    predecessor_key: origin.key.predecessor_key.clone(),
                    lineage_id: origin.sealed.lineage_id.clone(),
                    manifest_digest: origin.sealed.refs.as_ref().unwrap().manifest_digest.clone(),
                },
            },
        }];
        proof
    }

    #[derive(Debug, PartialEq, Eq)]
    struct CompleteSnapshot {
        attempts: Vec<D5AttemptRecord>,
        accepted: Vec<Option<AcceptedCarryState>>,
        fences: Vec<Option<ResponseFence>>,
        ingress: Vec<Option<IngressOwnership>>,
        journals: Vec<Option<String>>,
    }

    fn snapshot(store: &MidStore, held: &[&HeldReceipt]) -> CompleteSnapshot {
        CompleteSnapshot {
            journals: held
                .iter()
                .map(|receipt| {
                    with_domain_txn(store, |conn| {
                        let (allocation, _, _) = allocation_for_key(conn, &receipt.key)?;
                        Ok(conn.query_row(
                            "SELECT local_transfer_json FROM d5_allocations WHERE allocation_id=?1",
                            [allocation],
                            |row| row.get(0),
                        )?)
                    })
                    .unwrap()
                })
                .collect(),
            attempts: held
                .iter()
                .map(|receipt| load_attempt_by_key(store, &receipt.key).unwrap().unwrap())
                .collect(),
            accepted: held
                .iter()
                .map(|receipt| load_accepted_carry(store, &receipt.key).unwrap())
                .collect(),
            fences: held
                .iter()
                .map(|receipt| {
                    load_response_fence(store, &AttemptScope::from_key(&receipt.key)).unwrap()
                })
                .collect(),
            ingress: held
                .iter()
                .map(|receipt| {
                    load_ingress_ownership(store, &AttemptScope::from_key(&receipt.key)).unwrap()
                })
                .collect(),
        }
    }

    fn assert_transfer_refused(
        fixture: &TransferFixture,
        proof: &CarryProjectionV1,
        held: &[&HeldReceipt],
    ) {
        let before = snapshot(&fixture.store, held);
        assert!(!before.accepted[0].as_ref().unwrap().units.is_empty());
        let result = accept_carry_pass(&fixture.store, &fixture.origin.key, proof, &[], None);
        assert_eq!(
            snapshot(&fixture.store, held),
            before,
            "rejected transfer published accepted state, recorded units, or custody"
        );
        assert_eq!(result, Err(D5StoreError::SealMaterialMismatch));
    }

    #[test]
    fn successor_lookup_preserves_all_original_scopes_across_reopen() {
        let (_directory, descriptor, store) = tests::new_store();
        let first = hold_receipt_in_incarnation(
            &store,
            ReceiptSetup {
                predecessor: "lookup-origin-one",
                successor: "lookup-successor",
                attempt_id: "lookup-one",
                receipt_id: "00000000-0000-4000-8000-000000000041",
                inherited: None,
            },
            1,
            |_| {},
        );
        let second = hold_receipt_in_incarnation(
            &store,
            ReceiptSetup {
                predecessor: "lookup-origin-two",
                successor: "lookup-successor",
                attempt_id: "lookup-two",
                receipt_id: "00000000-0000-4000-8000-000000000042",
                inherited: None,
            },
            2,
            |_| {},
        );
        let successor = SessionKey::new("lookup-successor").unwrap();
        let agent = AgentId::new("agent").unwrap();
        assert!(load_owner_recovery_attempts(&store, &successor, &agent)
            .unwrap()
            .is_empty());
        let records = load_successor_carry_attempts(&store, &successor, &agent).unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(
            records.iter().map(|r| r.key.clone()).collect::<Vec<_>>(),
            vec![first.key.clone(), second.key.clone()]
        );
        assert_eq!(records[0].key.incarnation, 1);
        assert_eq!(records[1].key.incarnation, 2);
        assert!(records
            .iter()
            .all(|r| r.outstanding_carry.as_ref().is_some_and(|o| !o.discharged)));
        assert!(load_successor_carry_attempts(
            &store,
            &SessionKey::new("unrelated").unwrap(),
            &agent
        )
        .unwrap()
        .is_empty());
        assert!(load_successor_carry_attempts(
            &store,
            &successor,
            &AgentId::new("unrelated-agent").unwrap()
        )
        .unwrap()
        .is_empty());
        drop(store);
        let reopened = MidStore::open(&descriptor).unwrap();
        assert_eq!(
            load_successor_carry_attempts(&reopened, &successor, &agent).unwrap(),
            records
        );
    }

    #[test]
    fn d5_custody_transfer_all_obligations_survive_reopen() {
        let fixture = transfer_fixture(2);
        let before = snapshot(&fixture.store, &[&fixture.origin, &fixture.target]);
        let empty_view_proof = transfer_pass(&fixture.origin, &fixture.target);
        assert!(accept_carry_pass(
            &fixture.store,
            &fixture.origin.key,
            &empty_view_proof,
            &[],
            None
        )
        .is_err());
        assert_eq!(
            snapshot(&fixture.store, &[&fixture.origin, &fixture.target]),
            before
        );
        let (_, returned) = frozen_pass(&fixture.target);
        let mut proof = empty_view_proof.clone();
        let unit = UnitRecordV1 {
            unit: UnitKey::new("u1").unwrap(),
            kind: UnitKindV1::Reduction,
            coverage: UnitCoverageV1 { start: 0, end: 0 },
            locator: Some(UnitLocatorV1 {
                mid: returned[0].mid.clone(),
                index: 0,
            }),
            sha256: crate::d5_protocol::unit_projection_digest("u1", 8, b"red"),
        };
        proof.members[0].validation = CarryMemberValidationV1::Projected {
            unit: unit.unit.clone(),
            row_version: 8,
            sha256: unit.sha256.clone(),
        };
        proof.projection_digest.sha256 = crate::d5_protocol::aggregate_projection_digest(
            8,
            &[crate::d5_protocol::AggregateUnit {
                unit: "u1",
                kind: &unit.kind,
                coverage: &unit.coverage,
                bytes: b"red",
            }],
        );
        proof.projection_digest.units = vec![unit.clone()];
        let accepted =
            accept_carry_pass(&fixture.store, &fixture.origin.key, &proof, &returned, None)
                .unwrap();
        assert!(accepted.outstanding_carry.as_ref().unwrap().discharged);
        assert_eq!(
            accepted.sealed_receipt.as_ref(),
            Some(&fixture.origin.sealed)
        );
        let after = snapshot(&fixture.store, &[&fixture.origin, &fixture.target]);
        assert_eq!(after.accepted[0].as_ref().unwrap().proof, proof);
        assert_eq!(
            after.accepted[0].as_ref().unwrap().units,
            vec![AcceptedUnit {
                row_version: 8,
                record: unit
            }]
        );
        assert_eq!(after.accepted[0].as_ref().unwrap().proof, proof);
        let mut expected_origin = before.attempts[0].clone();
        expected_origin
            .outstanding_carry
            .as_mut()
            .unwrap()
            .discharged = true;
        assert_eq!(after.attempts[0], expected_origin);
        assert_eq!(after.attempts[1], before.attempts[1]);
        assert_eq!(after.accepted[1], before.accepted[1]);
        assert_eq!(after.fences, before.fences);
        assert_eq!(after.ingress, before.ingress);
        let inherited = fixture
            .target
            .sealed
            .manifest
            .as_ref()
            .unwrap()
            .messages
            .iter()
            .flat_map(|message| &message.blocks)
            .map(|block| &block.provenance)
            .collect::<Vec<_>>();
        for (index, provenance) in inherited.iter().enumerate() {
            assert_eq!(
                **provenance,
                ManifestProvenance::InheritedFrom {
                    receipt_id: fixture.origin.sealed.receipt_id.clone(),
                    origin_identity: BlockIdentity {
                        mid: fixture.origin.sealed.manifest.as_ref().unwrap().messages[index]
                            .native_mid
                            .clone(),
                        index: fixture.origin.sealed.manifest.as_ref().unwrap().messages[index]
                            .blocks[0]
                            .index,
                        ordinal: fixture.origin.sealed.manifest.as_ref().unwrap().messages[index]
                            .ordinal,
                    },
                }
            );
        }
        assert_eq!(inherited.len(), 2);
        assert_eq!(
            fixture.target.sealed.manifest.as_ref().unwrap().messages[0].blocks[0]
                .served
                .sha256
                .as_str(),
            SERVED_RED
        );
        drop(fixture.store);
        let reopened = MidStore::open(&fixture.descriptor).unwrap();
        assert_eq!(
            snapshot(&reopened, &[&fixture.origin, &fixture.target]),
            after
        );
        assert!(
            accept_carry_pass(&reopened, &fixture.origin.key, &empty_view_proof, &[], None)
                .is_err()
        );
        assert_eq!(
            snapshot(&reopened, &[&fixture.origin, &fixture.target]),
            after
        );
        accept_carry_pass(&reopened, &fixture.origin.key, &proof, &returned, None).unwrap();
        assert_eq!(
            snapshot(&reopened, &[&fixture.origin, &fixture.target]),
            after
        );
    }

    #[test]
    fn d5_custody_transfer_unrelated_transferee_preserves_complete_state() {
        let fixture = transfer_fixture(2);
        let unrelated = hold_receipt(
            &fixture.store,
            ReceiptSetup {
                predecessor: "unrelated",
                successor: "unrelated-child",
                attempt_id: "other",
                receipt_id: "2f5c2d7e-1234-4abc-8def-0123456789ab",
                inherited: None,
            },
        );
        let proof = transfer_pass(&fixture.origin, &unrelated);
        assert_transfer_refused(
            &fixture,
            &proof,
            &[&fixture.origin, &fixture.target, &unrelated],
        );
    }

    #[test]
    fn d5_custody_transfer_wrong_origin_or_edge_preserves_complete_state() {
        let fixture = transfer_fixture(2);
        let valid = transfer_pass(&fixture.origin, &fixture.target);
        for field in 0..5 {
            let mut proof = valid.clone();
            let CoverageProofV1::Discharged {
                by:
                    DischargeByV1::CustodyTransfer {
                        origin, edge_id, ..
                    },
            } = &mut proof.coverage_proof[0]
            else {
                unreachable!()
            };
            match field {
                0 => origin.receipt_id = fixture.target.sealed.receipt_id.clone(),
                1 => origin.predecessor_key = fixture.target.key.predecessor_key.clone(),
                2 => origin.lineage_id = LineageId::new("foreign-lineage").unwrap(),
                3 => origin.manifest_digest = Digest::new("99".repeat(32)).unwrap(),
                4 => *edge_id = fixture.origin.edge.edge_id.clone(),
                _ => unreachable!(),
            }
            assert_transfer_refused(&fixture, &proof, &[&fixture.origin, &fixture.target]);
        }
    }

    #[test]
    fn d5_custody_transfer_duplicate_inheritance_preserves_complete_state() {
        let fixture = transfer_fixture_with_manifest(2, |manifest| {
            let first = manifest.messages[0].blocks[0].provenance.clone();
            manifest.messages[1].blocks[0].provenance = first;
        });
        let proof = transfer_pass(&fixture.origin, &fixture.target);
        assert_transfer_refused(&fixture, &proof, &[&fixture.origin, &fixture.target]);
    }

    #[test]
    fn d5_custody_transfer_reordered_inheritance_preserves_complete_state() {
        let fixture = transfer_fixture_with_manifest(2, |manifest| {
            let first = manifest.messages[0].blocks[0].provenance.clone();
            let second = manifest.messages[1].blocks[0].provenance.clone();
            manifest.messages[0].blocks[0].provenance = second;
            manifest.messages[1].blocks[0].provenance = first;
        });
        let proof = transfer_pass(&fixture.origin, &fixture.target);
        assert_transfer_refused(&fixture, &proof, &[&fixture.origin, &fixture.target]);
    }

    #[test]
    fn d5_custody_transfer_incomplete_inheritance_preserves_complete_state() {
        let fixture = transfer_fixture(1);
        let proof = transfer_pass(&fixture.origin, &fixture.target);
        assert_transfer_refused(&fixture, &proof, &[&fixture.origin, &fixture.target]);
    }
    include!("d5_local_completion_tests.rs");
}

#[cfg(test)]
mod final_audit_tests {
    use super::tests::accept_carry_pass;
    use super::*;
    use crate::d5_protocol::*;

    #[derive(Debug, PartialEq, Eq)]
    struct CompleteState {
        attempts: Vec<D5AttemptRecord>,
        accepted: Vec<Option<AcceptedCarryState>>,
        fence: Option<ResponseFence>,
        ingress: Option<IngressOwnership>,
    }

    fn complete_state(store: &MidStore, keys: &[&AttemptKey]) -> CompleteState {
        let scope = AttemptScope::from_key(keys[0]);
        CompleteState {
            attempts: keys
                .iter()
                .map(|key| load_attempt_by_key(store, key).unwrap().unwrap())
                .collect(),
            accepted: keys
                .iter()
                .map(|key| load_accepted_carry(store, key).unwrap())
                .collect(),
            fence: load_response_fence(store, &scope).unwrap(),
            ingress: load_ingress_ownership(store, &scope).unwrap(),
        }
    }

    pub(super) fn frozen_proof(
        receipt: &ReceiptV1,
        edge: &LineageEdge,
        version: u64,
    ) -> CarryProjectionV1 {
        // Independently encoded empty aggregate CE1 controls for versions 1 and 2.
        let aggregate = match version {
            1 => "9a1f6b40b573a877279f33c6e43539088ac62c4b4d52c1e949651400a71b959e",
            2 => "40c29853bf09ba32a5bb47b34946b7ecd47c9724dbacf649002b4da4c1b52619",
            _ => unreachable!(),
        };
        let members = receipt
            .manifest
            .as_ref()
            .unwrap()
            .messages
            .iter()
            .flat_map(|message| {
                message.blocks.iter().map(|block| CarryMemberV1 {
                    identity: block.predecessor_identity.clone(),
                    validation: CarryMemberValidationV1::Frozen {
                        served_sha256: block.served.sha256.clone(),
                    },
                })
            })
            .collect::<Vec<_>>();
        CarryProjectionV1 {
            schema_version: 1,
            receipt_id: receipt.receipt_id.clone(),
            archive_id: receipt.refs.as_ref().unwrap().archive_id.clone(),
            manifest_digest: receipt.refs.as_ref().unwrap().manifest_digest.clone(),
            row_version: version,
            coverage_identity: None,
            native_continuation_identity: edge.native_continuation_identity.clone(),
            coverage_proof: vec![CoverageProofV1::ReceiptBacked {
                covered: members
                    .iter()
                    .map(|member| member.identity.clone())
                    .collect(),
            }],
            members,
            projection_digest: ProjectionDigestV1 {
                sha256: Digest::new(aggregate).unwrap(),
                row_version: version,
                units: vec![],
            },
        }
    }

    pub(super) fn returned_messages(receipt: &ReceiptV1) -> Vec<NativeMessage> {
        receipt
            .manifest
            .as_ref()
            .unwrap()
            .messages
            .iter()
            .enumerate()
            .map(|(position, message)| NativeMessage {
                position: position as u64,
                ordinal: message.ordinal,
                mid: message.native_mid.clone(),
                role: message.role.clone(),
                blocks: message
                    .blocks
                    .iter()
                    .map(|block| NativeBlock {
                        index: block.index,
                        kind: block.kind.clone(),
                        bytes: b"tail\n".to_vec(),
                        provenance: ProvenanceTag::Native,
                        tool_links: vec![],
                    })
                    .collect(),
            })
            .collect()
    }

    fn held_carry(
        store: &MidStore,
        two_blocks_one_message: bool,
    ) -> (D5AttemptRecord, ReceiptV1, LineageEdge) {
        let observed = tests::attempt(
            "a1",
            "11",
            "allocation",
            tests::issue(store, if two_blocks_one_message { 1 } else { 2 }),
        );
        let attempt = persist_attempt(store, &observed, tests::limits()).unwrap();
        bind_ticket_cas(store, &attempt.key, &tests::ticket(1)).unwrap();
        let mut receipt = tests::sealed_receipt(
            &load_attempt_by_key(store, &attempt.key).unwrap().unwrap(),
            &tests::ticket(1),
        );
        if two_blocks_one_message {
            let message = &mut receipt.manifest.as_mut().unwrap().messages[0];
            let mut second = message.blocks[0].clone();
            second.index = 1;
            second.predecessor_identity.index = 1;
            message.blocks.push(second);
            receipt.refs.as_mut().unwrap().manifest_digest =
                manifest_digest(receipt.manifest.as_ref().unwrap());
        }
        tests::record_attempt_outcome(
            store,
            &attempt.key,
            &AttemptOutcome::Sealed {
                receipt: Box::new(receipt.clone()),
            },
        )
        .unwrap();
        acquire_send_authority(
            store,
            &attempt.key,
            &tests::ticket(1),
            &receipt,
            &attempt.key.attempt_id,
            &RetryIdentity::new("delivered").unwrap(),
        )
        .unwrap();
        let edge = tests::edge(&attempt, &receipt);
        tests::record_redeemed_edge(store, &attempt.key, &edge).unwrap();
        accept_carry_pass(
            store,
            &attempt.key,
            &frozen_proof(&receipt, &edge, 1),
            &returned_messages(&receipt),
            None,
        )
        .unwrap();
        (attempt, receipt, edge)
    }

    fn assert_rejected_then_valid_advance(
        store: &MidStore,
        attempt: &D5AttemptRecord,
        receipt: &ReceiptV1,
        edge: &LineageEdge,
        invalid: &CarryProjectionV1,
        returned: &[NativeMessage],
    ) {
        let before = complete_state(store, &[&attempt.key]);
        let result = accept_carry_pass(store, &attempt.key, invalid, returned, None);
        assert_eq!(
            complete_state(store, &[&attempt.key]),
            before,
            "invalid carry span published state"
        );
        assert_eq!(result, Err(D5StoreError::SealMaterialMismatch));
        let valid = frozen_proof(receipt, edge, 2);
        accept_carry_pass(
            store,
            &attempt.key,
            &valid,
            &returned_messages(receipt),
            None,
        )
        .unwrap();
        assert_eq!(
            load_accepted_carry(store, &attempt.key)
                .unwrap()
                .unwrap()
                .proof,
            valid
        );
    }

    #[test]
    fn d5_current_pass_records_projection_not_mc_applied_state() {
        let (_dir, _descriptor, store) = tests::new_store();
        let (attempt, receipt, edge) = held_carry(&store, false);
        let returned = returned_messages(&receipt);
        let prior = load_accepted_carry(&store, &attempt.key).unwrap().unwrap();
        let custody = load_attempt_by_key(&store, &attempt.key)
            .unwrap()
            .unwrap()
            .sealed_receipt;
        let next = frozen_proof(&receipt, &edge, 2);
        accept_carry_pass(&store, &attempt.key, &next, &returned, None).unwrap();
        let accepted = load_accepted_carry(&store, &attempt.key).unwrap().unwrap();
        assert_eq!(accepted.proof.row_version, 2);
        assert_eq!(accepted.units, prior.units);
        assert!(serde_json::to_value(&accepted)
            .unwrap()
            .get("applied_state")
            .is_none());
        assert_eq!(
            load_attempt_by_key(&store, &attempt.key)
                .unwrap()
                .unwrap()
                .sealed_receipt,
            custody
        );
        let before = complete_state(&store, &[&attempt.key]);
        assert!(accept_carry_pass(&store, &attempt.key, &prior.proof, &returned, None).is_err());
        assert_eq!(complete_state(&store, &[&attempt.key]), before);
        let mut conflicting = next.clone();
        let CoverageProofV1::ReceiptBacked { covered, .. } = &mut conflicting.coverage_proof[0]
        else {
            panic!("expected frozen carry proof");
        };
        assert_eq!(covered.len(), 2);
        covered.reverse();
        assert!(accept_carry_pass(&store, &attempt.key, &conflicting, &returned, None).is_err());
        assert_eq!(complete_state(&store, &[&attempt.key]), before);
        conflicting.row_version = 3;
        conflicting.projection_digest.row_version = 3;
        assert!(conflicting.projection_digest.units.is_empty());
        let payload = [3_u64.to_be_bytes(), 0_u64.to_be_bytes()].concat();
        conflicting.projection_digest.sha256 =
            Digest::from_hash(&<sha2::Sha256 as sha2::Digest>::digest(
                crate::d5_protocol::domain_preimage("mc.d5.projection.v1", 1, &payload),
            ));
        accept_carry_pass(&store, &attempt.key, &conflicting, &returned, None).unwrap();
    }

    #[test]
    fn d5_extra_block_under_manifest_mid_cannot_publish() {
        let (_dir, _descriptor, store) = tests::new_store();
        let (attempt, receipt, edge) = held_carry(&store, false);
        let proof = frozen_proof(&receipt, &edge, 2);
        let mut returned = returned_messages(&receipt);
        returned[0].blocks.push(NativeBlock {
            index: 1,
            kind: BlockKind::Text,
            bytes: b"unproved provider-visible text".to_vec(),
            provenance: ProvenanceTag::Native,
            tool_links: vec![],
        });
        assert_rejected_then_valid_advance(&store, &attempt, &receipt, &edge, &proof, &returned);
    }

    #[test]
    fn d5_coordinated_proof_and_returned_reorder_cannot_publish_at_new_version() {
        let (_dir, _descriptor, store) = tests::new_store();
        let (attempt, receipt, edge) = held_carry(&store, false);
        let mut proof = frozen_proof(&receipt, &edge, 2);
        let mut returned = returned_messages(&receipt);
        returned.reverse();
        for (position, message) in returned.iter_mut().enumerate() {
            message.position = position as u64;
        }
        let CoverageProofV1::ReceiptBacked { covered } = &mut proof.coverage_proof[0] else {
            unreachable!()
        };
        covered.reverse();
        assert_rejected_then_valid_advance(&store, &attempt, &receipt, &edge, &proof, &returned);
    }

    #[test]
    fn d5_manifest_message_role_is_not_redefined_by_returned_metadata() {
        let (_dir, _descriptor, store) = tests::new_store();
        let (attempt, receipt, edge) = held_carry(&store, false);
        let proof = frozen_proof(&receipt, &edge, 2);
        let mut returned = returned_messages(&receipt);
        returned[0].role = Role::Assistant;
        assert_rejected_then_valid_advance(&store, &attempt, &receipt, &edge, &proof, &returned);
    }

    #[test]
    fn d5_manifest_message_cannot_split_into_duplicate_mid_messages() {
        let (_dir, _descriptor, store) = tests::new_store();
        let (attempt, receipt, edge) = held_carry(&store, true);
        let proof = frozen_proof(&receipt, &edge, 2);
        let mut returned = returned_messages(&receipt);
        let mut second = returned[0].clone();
        second.position = 1;
        second.blocks = vec![returned[0].blocks.pop().unwrap()];
        returned.push(second);
        assert_rejected_then_valid_advance(&store, &attempt, &receipt, &edge, &proof, &returned);
    }

    #[test]
    fn d5_unrelated_message_cannot_interrupt_manifest_carry_run() {
        let (_dir, _descriptor, store) = tests::new_store();
        let (attempt, receipt, edge) = held_carry(&store, false);
        let proof = frozen_proof(&receipt, &edge, 2);
        let mut returned = returned_messages(&receipt);
        let mut unrelated = returned[0].clone();
        unrelated.mid = Mid::new("unrelated-native").unwrap();
        returned.insert(1, unrelated);
        for (position, message) in returned.iter_mut().enumerate() {
            message.position = position as u64;
        }
        assert_rejected_then_valid_advance(&store, &attempt, &receipt, &edge, &proof, &returned);
    }

    fn refused(attempt: &D5AttemptRecord) -> AttemptOutcome {
        AttemptOutcome::Refused {
            refusal: Refusal {
                reason: RefusalReason::ResolvedAbsent,
                receipt_id: None,
                details: RefusalDetails::ResolvedAbsent {
                    attempt_id: attempt.key.attempt_id.clone(),
                    incarnation: 1,
                },
            },
            negative: NegativeProof::GenerationFence {
                incarnation: 1,
                invalidated_ticket_generation: 1,
                fenced_by: 2,
            },
        }
    }

    fn refused_resolve(attempt: &D5AttemptRecord, receipt: Option<&ReceiptV1>) -> ResolveResult {
        ResolveResult::Resolved {
            attempt_outcome: Some(refused(attempt)),
            p_fence: receipt.map_or(PFence::None, |receipt| PFence::Sealed {
                receipt_id: receipt.receipt_id.clone(),
            }),
            fence_generation: if receipt.is_some() { 5 } else { 4 },
            resolve_generation: if receipt.is_some() { 3 } else { 2 },
        }
    }

    fn refusal_and_sibling_seal(seal_first: bool) {
        let (_dir, descriptor, store) = tests::new_store();
        let messages = tests::issue(&store, 2);
        let a = persist_attempt(
            &store,
            &tests::attempt("a", "11", "allocation", messages.clone()),
            tests::limits(),
        )
        .unwrap();
        let b = persist_attempt(
            &store,
            &tests::attempt("b", "11", "allocation", messages),
            tests::limits(),
        )
        .unwrap();
        bind_ticket_cas(&store, &a.key, &tests::ticket(1)).unwrap();
        bind_ticket_cas(&store, &b.key, &tests::ticket(2)).unwrap();
        let mut receipt = tests::sealed_receipt(
            &load_attempt_by_key(&store, &b.key).unwrap().unwrap(),
            &tests::ticket(2),
        );
        receipt.attempt_id = b.key.attempt_id.clone();
        receipt.aliases = vec![ReceiptAlias {
            attempt_id: b.key.attempt_id.clone(),
            ticket: tests::ticket(2),
        }];
        receipt.sealed_state.as_mut().unwrap().resolve_generation = 3;
        for message in &mut receipt.manifest.as_mut().unwrap().messages {
            for block in &mut message.blocks {
                if let ManifestProvenance::Native { attempt_id, .. } = &mut block.provenance {
                    *attempt_id = b.key.attempt_id.clone();
                }
            }
        }
        receipt.refs.as_mut().unwrap().manifest_digest =
            manifest_digest(receipt.manifest.as_ref().unwrap());
        let seal = PrepareResult {
            attempt_outcome: AttemptOutcome::Sealed {
                receipt: Box::new(receipt.clone()),
            },
            p_fence: PFence::Sealed {
                receipt_id: receipt.receipt_id.clone(),
            },
            fence_generation: 5,
        };
        if seal_first {
            record_prepare_result(&store, &b.key, &seal).unwrap();
            record_resolve_result(&store, &a.key, &refused_resolve(&a, Some(&receipt))).unwrap();
        } else {
            let b_before = load_attempt_by_key(&store, &b.key).unwrap();
            record_resolve_result(&store, &a.key, &refused_resolve(&a, None)).unwrap();
            assert_eq!(
                load_attempt_by_key(&store, &b.key).unwrap(),
                b_before,
                "A's refusal changed sibling B"
            );
            record_prepare_result(&store, &b.key, &seal).unwrap();
        }
        let before = complete_state(&store, &[&a.key, &b.key]);
        assert_eq!(before.attempts[0].attempt_outcome, Some(refused(&a)));
        assert_eq!(before.attempts[0].outcome, LocalAttemptOutcome::Refused);
        assert_eq!(
            before.attempts[1].attempt_outcome,
            Some(seal.attempt_outcome.clone())
        );
        assert_eq!(before.attempts[1].outcome, LocalAttemptOutcome::Sealed);
        assert_eq!(before.attempts[0].admission_ticket, Some(tests::ticket(1)));
        assert_eq!(before.attempts[1].admission_ticket, Some(tests::ticket(2)));
        assert_eq!(
            before.fence,
            Some(ResponseFence {
                generation: 5,
                p_fence: Some(seal.p_fence.clone())
            })
        );
        assert_eq!(
            load_attempt(&store, &AttemptScope::from_key(&a.key))
                .unwrap()
                .unwrap()
                .key,
            b.key
        );
        let result = acquire_send_authority(
            &store,
            &a.key,
            &tests::ticket(1),
            &receipt,
            &a.key.attempt_id,
            &RetryIdentity::new("refused-a").unwrap(),
        );
        assert!(result.is_err());
        assert_eq!(complete_state(&store, &[&a.key, &b.key]), before);
        let mut revival = receipt.clone();
        revival.aliases.insert(
            0,
            ReceiptAlias {
                attempt_id: a.key.attempt_id.clone(),
                ticket: tests::ticket(1),
            },
        );
        assert!(record_prepare_result(
            &store,
            &b.key,
            &PrepareResult {
                attempt_outcome: AttemptOutcome::Sealed {
                    receipt: Box::new(revival)
                },
                ..seal.clone()
            }
        )
        .is_err());
        assert_eq!(complete_state(&store, &[&a.key, &b.key]), before);
        record_resolve_result(&store, &a.key, &refused_resolve(&a, Some(&receipt))).unwrap();
        assert_eq!(complete_state(&store, &[&a.key, &b.key]), before);
        drop(store);
        let reopened = MidStore::open(&descriptor).unwrap();
        assert_eq!(complete_state(&reopened, &[&a.key, &b.key]), before);
        acquire_send_authority(
            &reopened,
            &b.key,
            &tests::ticket(2),
            &receipt,
            &b.key.attempt_id,
            &RetryIdentity::new("sealed-b").unwrap(),
        )
        .unwrap();
    }

    #[test]
    fn d5_refused_attempt_cannot_poison_later_sibling_seal() {
        refusal_and_sibling_seal(false);
    }

    #[test]
    fn d5_sibling_seal_cannot_erase_attempt_local_refusal() {
        refusal_and_sibling_seal(true);
    }

    #[test]
    fn d5_matching_release_resolve_can_clear_positive_fence() {
        let (_dir, _descriptor, store) = tests::new_store();
        let observed = tests::attempt("a1", "11", "allocation", tests::issue(&store, 1));
        let attempt = persist_attempt(&store, &observed, tests::limits()).unwrap();
        let receipt = tests::seal(&store, &attempt.key, &tests::ticket(1));
        let scope = AttemptScope::from_key(&attempt.key);
        close_alias(&store, &attempt.key, &attempt.key.attempt_id).unwrap();
        let proof = revoke_to_never_send(&store, &attempt.key, &receipt.receipt_id).unwrap();
        let before = complete_state(&store, &[&attempt.key]);
        assert!(record_restart_fence(
            &store,
            &scope,
            &ResolveResult::Resolved {
                attempt_outcome: None,
                p_fence: PFence::None,
                fence_generation: 6,
                resolve_generation: 3
            }
        )
        .is_err());
        assert_eq!(complete_state(&store, &[&attempt.key]), before);
        let released = record_resolve_result(
            &store,
            &attempt.key,
            &ResolveResult::Resolved {
                attempt_outcome: Some(AttemptOutcome::Released {
                    receipt_id: receipt.receipt_id.clone(),
                }),
                p_fence: PFence::None,
                fence_generation: 6,
                resolve_generation: 3,
            },
        )
        .unwrap();
        assert_eq!(released.outcome, LocalAttemptOutcome::Released);
        assert_eq!(released.sealed_receipt, Some(receipt));
        assert_eq!(released.release_authorization, Some(proof));
        assert_eq!(
            load_response_fence(&store, &scope).unwrap(),
            Some(ResponseFence {
                generation: 6,
                p_fence: Some(PFence::None)
            })
        );
    }

    #[test]
    fn d5_late_seal_contradicts_newer_none_without_losing_custody() {
        let (_dir, _descriptor, store) = tests::new_store();
        let observed = tests::attempt("a1", "11", "allocation", tests::issue(&store, 1));
        let attempt = persist_attempt(&store, &observed, tests::limits()).unwrap();
        bind_ticket_cas(&store, &attempt.key, &tests::ticket(1)).unwrap();
        let receipt = tests::sealed_receipt(
            &load_attempt_by_key(&store, &attempt.key).unwrap().unwrap(),
            &tests::ticket(1),
        );
        let scope = AttemptScope::from_key(&attempt.key);
        record_restart_fence(
            &store,
            &scope,
            &ResolveResult::Resolved {
                attempt_outcome: None,
                p_fence: PFence::None,
                fence_generation: 6,
                resolve_generation: 3,
            },
        )
        .unwrap();
        tests::record_attempt_outcome(
            &store,
            &attempt.key,
            &AttemptOutcome::Sealed {
                receipt: Box::new(receipt.clone()),
            },
        )
        .unwrap();
        assert_eq!(
            load_response_fence(&store, &scope).unwrap(),
            Some(ResponseFence {
                generation: 6,
                p_fence: None
            })
        );
        assert_eq!(
            current_fence_generation(&store, &scope),
            Err(D5StoreError::Unknown)
        );
        assert_eq!(
            load_attempt_by_key(&store, &attempt.key)
                .unwrap()
                .unwrap()
                .sealed_receipt,
            Some(receipt.clone())
        );
        record_resolve_result(
            &store,
            &attempt.key,
            &ResolveResult::Resolved {
                attempt_outcome: Some(AttemptOutcome::Sealed {
                    receipt: Box::new(receipt.clone()),
                }),
                p_fence: PFence::Sealed {
                    receipt_id: receipt.receipt_id,
                },
                fence_generation: 7,
                resolve_generation: 4,
            },
        )
        .unwrap();
        assert_eq!(current_fence_generation(&store, &scope).unwrap(), 7);
    }

    #[test]
    fn d5_higher_none_fence_cannot_erase_sealed_or_redeemed_authority() {
        let (_dir, descriptor, store) = tests::new_store();
        let observed = tests::attempt("a1", "11", "allocation", tests::issue(&store, 1));
        let attempt = persist_attempt(&store, &observed, tests::limits()).unwrap();
        let receipt = tests::seal(&store, &attempt.key, &tests::ticket(1));
        let scope = AttemptScope::from_key(&attempt.key);
        for redeemed in [false, true] {
            if redeemed {
                acquire_send_authority(
                    &store,
                    &attempt.key,
                    &tests::ticket(1),
                    &receipt,
                    &attempt.key.attempt_id,
                    &RetryIdentity::new("delivered").unwrap(),
                )
                .unwrap();
                tests::record_redeemed_edge(&store, &attempt.key, &tests::edge(&attempt, &receipt))
                    .unwrap();
            }
            let before = complete_state(&store, &[&attempt.key]);
            let result = record_restart_fence(
                &store,
                &scope,
                &ResolveResult::Resolved {
                    attempt_outcome: None,
                    p_fence: PFence::None,
                    fence_generation: 100,
                    resolve_generation: 100,
                },
            );
            assert_eq!(
                complete_state(&store, &[&attempt.key]),
                before,
                "a larger none fence erased positive authority"
            );
            assert_eq!(result, Err(D5StoreError::CausalConflict));
        }
        let before = complete_state(&store, &[&attempt.key]);
        drop(store);
        let reopened = MidStore::open(&descriptor).unwrap();
        assert_eq!(complete_state(&reopened, &[&attempt.key]), before);
    }
}

#[cfg(test)]
mod release_allocation_tests {
    use super::tests::accept_carry_pass;
    use super::*;
    use crate::d5_protocol::*;
    use rusqlite::types::Value;

    fn rows(store: &MidStore, table: &str) -> Vec<Vec<Value>> {
        with_d5_txn(store, |conn| {
            let mut statement = conn.prepare(&format!("SELECT * FROM {table} ORDER BY rowid"))?;
            let columns = statement.column_count();
            let result = statement
                .query_map([], |row| (0..columns).map(|index| row.get(index)).collect())?
                .collect();
            result
        })
        .unwrap()
    }

    fn complete_database(store: &MidStore) -> Vec<Vec<Vec<Value>>> {
        [
            "d5_allocations",
            "d5_attempts",
            "d5_attempt_aliases",
            "d5_send_retries",
            "d5_ingress_ownership",
            "d5_fences",
            "mid_sidecar",
        ]
        .iter()
        .map(|table| rows(store, table))
        .collect()
    }

    fn source_sidecar(store: &MidStore) -> (String, u64) {
        with_d5_txn(store, |conn| {
            conn.query_row(
                "SELECT pins_json,next_ordinal FROM mid_sidecar WHERE session_id='p'",
                [],
                |row| Ok((row.get(0)?, i64_to_u64_sql(row.get(1)?)?)),
            )
        })
        .unwrap()
    }

    fn allocation_evidence(store: &MidStore, allocation_id: &str) -> Vec<Value> {
        with_d5_txn(store, |conn| {
            let mut statement =
                conn.prepare("SELECT * FROM d5_allocations WHERE allocation_id=?1")?;
            let columns = statement.column_count();
            statement.query_row(params![allocation_id], |row| {
                (0..columns).map(|index| row.get(index)).collect()
            })
        })
        .unwrap()
    }

    pub(super) fn fresh_receipt(
        store: &MidStore,
        key: &AttemptKey,
        ticket: &AdmissionTicket,
        identity: (&str, &str),
        epoch: u64,
        fence: u64,
    ) -> ReceiptV1 {
        let mut receipt =
            tests::sealed_receipt(&load_attempt_by_key(store, key).unwrap().unwrap(), ticket);
        receipt.receipt_id = ReceiptId::new(identity.0).unwrap();
        receipt.recognition_token = RecognitionToken::new(identity.1).unwrap();
        let sealed = receipt.sealed_state.as_mut().unwrap();
        sealed.epoch_before = epoch;
        sealed.epoch_after = epoch + 1;
        sealed.p_state_version = epoch + 1;
        sealed.fence_generation = fence;
        sealed.resolve_generation = ticket.resolve_generation + 1;
        let ownership = load_ingress_ownership(store, &AttemptScope::from_key(key))
            .unwrap()
            .unwrap();
        receipt.ingress = IngressEvidence {
            boot_id: BootId::new(ownership.boot_id).unwrap(),
            watermark: ownership.watermark,
            sequence_seen: ownership.sequence_seen,
            ownership_id: OwnershipId::new(ownership.ownership_id).unwrap(),
        };
        super::custody_transfer_tests::bind_fixture_archive(&mut receipt);
        let suffix = format!(
            " mc-d5:{}:{}",
            receipt.receipt_id, receipt.recognition_token
        );
        let mut payload = Vec::new();
        crate::d5_protocol::push_bytes(&mut payload, suffix.as_bytes());
        let Known::Known { value } = &mut receipt.budget.policy_reserve else {
            unreachable!()
        };
        value.recognition_suffix_sha256 = Digest::from_hash(&Sha256::digest(
            crate::d5_protocol::domain_preimage("mc.d5.recognition-suffix.v1", 1, &payload),
        ));
        receipt
    }

    pub(super) fn record_seal(
        store: &MidStore,
        key: &AttemptKey,
        receipt: &ReceiptV1,
        fence: u64,
    ) -> Result<D5AttemptRecord, D5StoreError> {
        record_prepare_result(
            store,
            key,
            &PrepareResult {
                attempt_outcome: AttemptOutcome::Sealed {
                    receipt: Box::new(receipt.clone()),
                },
                p_fence: PFence::Sealed {
                    receipt_id: receipt.receipt_id.clone(),
                },
                fence_generation: fence,
            },
        )
    }

    #[test]
    fn d5_release_separated_same_f_uses_fresh_serving_mids_not_source_ordinals() {
        let (_dir, descriptor, store) = tests::new_store();
        tests::issue(&store, 10);
        let sources = tests::issue(&store, 1);
        assert_eq!(sources[0].mid, "ccm-0");
        assert_eq!(sources[0].ordinal, 0);
        let original = tests::attempt("a1", "11", "allocation", sources.clone());
        let old = persist_attempt(&store, &original, tests::limits()).unwrap();
        bind_ticket_cas(&store, &old.key, &tests::ticket(1)).unwrap();
        let old_receipt = fresh_receipt(
            &store,
            &old.key,
            &tests::ticket(1),
            (
                "0f5c2d7e-1234-4abc-8def-0123456789ab",
                "aaisem2ekvthpcezvk5q",
            ),
            0,
            5,
        );
        record_seal(&store, &old.key, &old_receipt, 5).unwrap();
        close_alias(&store, &old.key, &old.key.attempt_id).unwrap();
        let release = revoke_to_never_send(&store, &old.key, &old_receipt.receipt_id).unwrap();
        record_release_result(
            &store,
            &old.key,
            &ReleaseResult::Released {
                receipt_id: old_receipt.receipt_id.clone(),
                already_released: false,
                fence_generation: 6,
            },
        )
        .unwrap();
        let old_evidence = allocation_evidence(&store, "allocation");
        let source_before = source_sidecar(&store);
        assert_eq!(source_before.1, 10);
        let mut next = tests::attempt("b1", "11", "allocation2", sources.clone());
        next.fence_generation = 6;
        let before = complete_database(&store);
        assert!(persist_attempt(&store, &next, tests::limits()).is_err());
        assert_eq!(complete_database(&store), before);
        let scope = AttemptScope::from_key(&old.key);
        record_restart_fence(
            &store,
            &scope,
            &ResolveResult::Resolved {
                attempt_outcome: None,
                p_fence: PFence::None,
                fence_generation: 6,
                resolve_generation: 3,
            },
        )
        .unwrap();
        let mut ownership = tests::ingress(&store, "boot", 2, "owner2");
        ownership.fence_generation = 6;
        record_ingress_ownership(&store, &ownership).unwrap();
        next.ingress_ownership_id = "owner2".to_owned();
        let before = complete_database(&store);
        let mut forged = next.clone();
        forged.allocation.reservation_start = Some(0);
        assert!(persist_attempt(&store, &forged, tests::limits()).is_err());
        assert_eq!(complete_database(&store), before);
        let mut old_group = next.clone();
        old_group.allocation.allocation_id = "allocation".to_owned();
        assert!(persist_attempt(&store, &old_group, tests::limits()).is_err());
        assert_eq!(complete_database(&store), before);
        let mut wrong_source = next.clone();
        wrong_source.allocation.messages[0].source_digest = "different bytes".to_owned();
        assert!(persist_attempt(&store, &wrong_source, tests::limits()).is_err());
        assert_eq!(complete_database(&store), before);
        assert!(persist_attempt(
            &store,
            &next,
            AdmissionLimits {
                attempts: std::num::NonZeroU64::new(1).unwrap(),
                bytes: tests::limits().bytes
            }
        )
        .is_err());
        assert_eq!(complete_database(&store), before);
        let fresh = persist_attempt(&store, &next, tests::limits()).unwrap();
        assert_eq!(fresh.allocation.messages, sources);
        assert_eq!(fresh.allocation.reservation_start, Some(10));
        assert_eq!(fresh.allocation.native_mid(0).unwrap().as_str(), "ccm-10");
        assert_eq!(fresh.key.material_fingerprint, old.key.material_fingerprint);
        assert!(
            fresh.sealed_receipt.is_none()
                && fresh.attempt_outcome.is_none()
                && fresh.redeemed_edge.is_none()
                && fresh.outstanding_carry.is_none()
                && fresh.release_authorization.is_none()
        );
        assert_eq!(source_sidecar(&store), (source_before.0.clone(), 11));
        assert_eq!(allocation_evidence(&store, "allocation"), old_evidence);
        let after_admission = complete_database(&store);
        assert_eq!(
            persist_attempt(&store, &next, tests::limits())
                .unwrap()
                .allocation,
            fresh.allocation
        );
        assert_eq!(complete_database(&store), after_admission);
        bind_ticket_cas(&store, &fresh.key, &tests::ticket(3)).unwrap();
        let new_receipt = fresh_receipt(
            &store,
            &fresh.key,
            &tests::ticket(3),
            (
                "1f5c2d7e-1234-4abc-8def-0123456789ab",
                "baisem2ekvthpcezvk5q",
            ),
            1,
            7,
        );
        let old_message = &old_receipt.manifest.as_ref().unwrap().messages[0];
        let new_message = &new_receipt.manifest.as_ref().unwrap().messages[0];
        assert_eq!(old_message.ordinal, 0);
        assert_eq!(new_message.ordinal, 0);
        assert_eq!(new_message.native_position, Some(0));
        assert_eq!(
            new_message.blocks[0].predecessor_identity,
            old_message.blocks[0].predecessor_identity
        );
        assert_eq!(new_message.native_mid.as_str(), "ccm-10");
        assert_ne!(new_message.native_mid, old_message.native_mid);
        assert_ne!(
            new_receipt.refs.as_ref().unwrap().archive_id,
            old_receipt.refs.as_ref().unwrap().archive_id
        );
        let before_seal = complete_database(&store);
        let mut wrong_mid = new_receipt.clone();
        wrong_mid.manifest.as_mut().unwrap().messages[0].native_mid =
            old_message.native_mid.clone();
        super::custody_transfer_tests::bind_fixture_archive(&mut wrong_mid);
        let mut wrong_ordinal = new_receipt.clone();
        wrong_ordinal.manifest.as_mut().unwrap().messages[0].ordinal = 10;
        super::custody_transfer_tests::bind_fixture_archive(&mut wrong_ordinal);
        let mut old_receipt_id = new_receipt.clone();
        old_receipt_id.receipt_id = old_receipt.receipt_id.clone();
        let mut old_archive = new_receipt.clone();
        old_archive.refs.as_mut().unwrap().archive_id =
            old_receipt.refs.as_ref().unwrap().archive_id.clone();
        let mut old_token = new_receipt.clone();
        old_token.recognition_token = old_receipt.recognition_token.clone();
        for invalid in [
            wrong_mid,
            wrong_ordinal,
            old_receipt_id,
            old_archive,
            old_token,
        ] {
            assert!(record_seal(&store, &fresh.key, &invalid, 7).is_err());
            assert_eq!(complete_database(&store), before_seal);
        }
        record_seal(&store, &fresh.key, &new_receipt, 7).unwrap();
        assert_eq!(allocation_evidence(&store, "allocation"), old_evidence);
        let mut alias = next.clone();
        alias.key.attempt_id = AttemptId::new("b2").unwrap();
        alias.fence_generation = 7;
        let alias = persist_attempt(&store, &alias, tests::limits()).unwrap();
        assert_eq!(alias.allocation, fresh.allocation);
        assert_eq!(source_sidecar(&store).1, 11);
        bind_ticket_cas(&store, &alias.key, &tests::ticket(4)).unwrap();
        let mut refreshed = new_receipt.clone();
        refreshed.aliases.push(ReceiptAlias {
            attempt_id: alias.key.attempt_id.clone(),
            ticket: tests::ticket(4),
        });
        record_seal(&store, &alias.key, &refreshed, 7).unwrap();
        let old_retry = persist_attempt(&store, &original, tests::limits()).unwrap();
        assert_eq!(old_retry.outcome, LocalAttemptOutcome::Released);
        assert_eq!(old_retry.release_authorization, Some(release));
        assert_eq!(old_retry.sealed_receipt, Some(old_receipt.clone()));
        assert_eq!(old_retry.allocation, old.allocation);
        let before_send = complete_database(&store);
        assert!(acquire_send_authority(
            &store,
            &old.key,
            &tests::ticket(1),
            &old_receipt,
            &old.key.attempt_id,
            &RetryIdentity::new("revoked-old").unwrap()
        )
        .is_err());
        assert_eq!(complete_database(&store), before_send);
        acquire_send_authority(
            &store,
            &fresh.key,
            &tests::ticket(3),
            &refreshed,
            &fresh.key.attempt_id,
            &RetryIdentity::new("new-send").unwrap(),
        )
        .unwrap();
        let edge = tests::edge(&fresh, &refreshed);
        tests::save_redeem_request(&store, &fresh.key, &edge).unwrap();
        record_redeem_result(
            &store,
            &fresh.key,
            &RedeemResult::Redeemed {
                receipt_id: refreshed.receipt_id.clone(),
                edge: Box::new(edge.clone()),
                existing: false,
                fence_generation: 8,
                lineage_adopted_from: None,
            },
        )
        .unwrap();
        let proof = super::final_audit_tests::frozen_proof(&refreshed, &edge, 1);
        let returned = super::final_audit_tests::returned_messages(&refreshed);
        assert_eq!(returned[0].position, 0);
        assert_eq!(returned[0].ordinal, 0);
        assert_eq!(returned[0].mid.as_str(), "ccm-10");

        accept_carry_pass(&store, &fresh.key, &proof, &returned, None).unwrap();
        assert_eq!(allocation_evidence(&store, "allocation"), old_evidence);
        let before_reopen = complete_database(&store);
        let bytes: i64 = with_d5_txn(&store, |conn| {
            conn.query_row(
                "SELECT admission_bytes FROM d5_attempts WHERE attempt_id='b1'",
                [],
                |row| row.get(0),
            )
        })
        .unwrap();
        println!("R24 fresh admission bytes={bytes}; reservation_start=10; source ordinal=0; high-water=11");
        drop(store);
        let reopened = MidStore::open(&descriptor).unwrap();
        assert_eq!(complete_database(&reopened), before_reopen);
        accept_carry_pass(&reopened, &fresh.key, &proof, &returned, None).unwrap();
        assert_eq!(complete_database(&reopened), before_reopen);
        assert_eq!(allocation_evidence(&reopened, "allocation"), old_evidence);
        assert_eq!(source_sidecar(&reopened), (source_before.0, 11));
    }
}

#[cfg(test)]
mod bootstrap_lookup_tests {
    use super::*;

    #[test]
    fn new_scope_incarnation_cannot_hide_original_recovery_identity() {
        let (_dir, descriptor, store) = super::tests::new_store();
        let positions = super::tests::issue(&store, 1);
        let proposal = super::tests::attempt("old-attempt", "11", "old-allocation", positions);
        let retained = super::tests::persist_attempt(&store, &proposal).unwrap();
        let mut newer_proposal = proposal.clone();
        newer_proposal.key.attempt_id = AttemptId::new("newer-attempt").unwrap();
        newer_proposal.key.incarnation += 1;
        newer_proposal.allocation.allocation_id = "newer-allocation".to_owned();
        let newer_scope = AttemptScope::from_key(&newer_proposal.key);
        record_restart_fence(
            &store,
            &newer_scope,
            &crate::d5_protocol::ResolveResult::Resolved {
                attempt_outcome: None,
                p_fence: crate::d5_protocol::PFence::None,
                fence_generation: 4,
                resolve_generation: 1,
            },
        )
        .unwrap();
        let boot = register_ingress_boot(&store, &newer_scope, "newer-boot").unwrap();
        record_ingress_ownership(
            &store,
            &IngressOwnership {
                scope: newer_scope,
                boot_id: boot.boot_id,
                watermark: boot.durable_watermark,
                sequence_seen: 1,
                ownership_id: newer_proposal.ingress_ownership_id.clone(),
                fence_generation: 4,
                acquired_at_ms: 1,
            },
        )
        .unwrap();
        let newer = super::tests::persist_attempt(&store, &newer_proposal).unwrap();
        let mut newly_opened = AttemptScope::from_key(&newer.key);
        newly_opened.incarnation += 1;
        assert!(load_recovery_attempts(&store, &newly_opened)
            .unwrap()
            .is_empty());
        let before = load_attempt_by_key(&store, &retained.key).unwrap().unwrap();
        assert_eq!(
            load_owner_recovery_attempts(
                &store,
                &retained.key.predecessor_key,
                &retained.key.agent
            )
            .unwrap(),
            vec![before.clone(), newer.clone()]
        );
        assert!(load_owner_recovery_attempts(
            &store,
            &crate::d5_protocol::SessionKey::new("other-owner").unwrap(),
            &retained.key.agent
        )
        .unwrap()
        .is_empty());
        assert!(load_owner_recovery_attempts(
            &store,
            &retained.key.predecessor_key,
            &crate::d5_protocol::AgentId::new("other-agent").unwrap()
        )
        .unwrap()
        .is_empty());
        assert_eq!(
            load_attempt_by_key(&store, &retained.key).unwrap(),
            Some(before.clone())
        );
        drop(store);
        let reopened = MidStore::open(&descriptor).unwrap();
        assert_eq!(
            load_owner_recovery_attempts(
                &reopened,
                &retained.key.predecessor_key,
                &retained.key.agent
            )
            .unwrap(),
            vec![before, newer]
        );
    }
}

#[cfg(test)]
mod returned_identity_tests {
    use super::*;
    use crate::d5_protocol::*;
    use crate::d5_returned::{ReturnedBlockV1, ReturnedMessageViewV1};
    use serde_json::{json, Value};

    fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../../docs/contracts/d5-preservation/46696059/output-identity-vectors-v1.json"
        ))
        .unwrap()
    }

    fn bytes(value: &Value) -> Vec<u8> {
        serde_json::from_value::<WireBytes>(value.clone())
            .unwrap()
            .0
    }

    fn array(fixture: &Value, id: &str) -> Vec<Value> {
        let record = fixture["returned_arrays"]
            .as_array()
            .unwrap()
            .iter()
            .find(|v| v["id"] == id)
            .unwrap();
        let own = record["messages"].as_array().unwrap().clone();
        if let Some(base) = record["base"].as_str() {
            let mut messages = array(fixture, base);
            let position = record["insert_before_position"].as_u64().unwrap() as usize;
            messages.splice(position..position, own);
            messages
        } else {
            own
        }
    }

    fn observe(messages: &[Value]) -> Vec<ReturnedMessageViewV1> {
        messages
            .iter()
            .map(|message| {
                let meta = &message["meta"];
                ReturnedMessageViewV1 {
                    harness_id: serde_json::from_value(meta["harness_id"].clone()).unwrap(),
                    ordinal: serde_json::from_value(meta["ordinal"].clone()).unwrap(),
                    synthetic: serde_json::from_value(meta["synthetic"].clone()).unwrap(),
                    role: serde_json::from_value(message["role"].clone()).unwrap(),
                    blocks: message["blocks"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|block| ReturnedBlockV1 {
                            index: block["index"].as_u64().unwrap(),
                            kind: serde_json::from_value(block["kind"].clone()).unwrap(),
                            bytes: bytes(&block["bytes_base64"]),
                        })
                        .collect(),
                }
            })
            .collect()
    }

    fn mutate(messages: &mut [Value], mutations: &Value) {
        for mutation in mutations.as_array().unwrap() {
            let pos = mutation["position"].as_u64().unwrap_or(0) as usize;
            match mutation["kind"].as_str().unwrap() {
                "remove_harness_id" => {
                    messages[pos]["meta"]
                        .as_object_mut()
                        .unwrap()
                        .remove("harness_id");
                }
                "duplicate_mid" => {
                    let from = mutation["from_position"].as_u64().unwrap() as usize;
                    let to = mutation["to_position"].as_u64().unwrap() as usize;
                    messages[to]["meta"]["harness_id"] =
                        messages[from]["meta"]["harness_id"].clone();
                }
                "set_stamp" => {
                    for field in ["harness_id", "ordinal", "synthetic"] {
                        messages[pos]["meta"][field] = mutation[field].clone();
                    }
                }
                "alter_bytes" => {
                    let block = messages[pos]["blocks"]
                        .as_array_mut()
                        .unwrap()
                        .iter_mut()
                        .find(|b| b["index"] == mutation["index"])
                        .unwrap();
                    block["bytes_base64"] = mutation["bytes_base64"].clone();
                }
                "swap_mids" => {
                    let first = mutation["first_position"].as_u64().unwrap() as usize;
                    let second = mutation["second_position"].as_u64().unwrap() as usize;
                    let mid = messages[first]["meta"]["harness_id"].clone();
                    messages[first]["meta"]["harness_id"] =
                        messages[second]["meta"]["harness_id"].clone();
                    messages[second]["meta"]["harness_id"] = mid;
                }
                other => panic!("unhandled fixture mutation {other}"),
            }
        }
    }

    fn held(store: &MidStore, fixture: &Value) -> (AttemptKey, ReceiptV1, LineageEdge) {
        let positions = tests::issue(store, 1825).into_iter().skip(1823).collect();
        let attempt = tests::persist_attempt(
            store,
            &tests::attempt("returned", "11", "returned", positions),
        )
        .unwrap();
        bind_ticket_cas(store, &attempt.key, &tests::ticket(1)).unwrap();
        let mut receipt = tests::sealed_receipt(
            &load_attempt_by_key(store, &attempt.key).unwrap().unwrap(),
            &tests::ticket(1),
        );
        // Only the sealed fixture is assembled here. Observed output below is read
        // independently from the specimen array, never from this receipt or proof.
        let source = observe(&array(fixture, "specimen-main"));
        for (message, observed) in receipt
            .manifest
            .as_mut()
            .unwrap()
            .messages
            .iter_mut()
            .zip(&source[2..4])
        {
            assert_eq!(Some(&message.native_mid), observed.harness_id.as_ref());
            assert_eq!(Some(message.ordinal), observed.ordinal);
            message.role = observed.role.clone();
            message.blocks[0].served.len = observed.blocks[0].bytes.len() as u64;
            message.blocks[0].served.sha256 = served_digest(&observed.blocks[0].bytes);
        }
        receipt.refs.as_mut().unwrap().manifest_digest =
            manifest_digest(receipt.manifest.as_ref().unwrap());
        tests::record_attempt_outcome(
            store,
            &attempt.key,
            &AttemptOutcome::Sealed {
                receipt: Box::new(receipt.clone()),
            },
        )
        .unwrap();
        let edge = tests::edge(&attempt, &receipt);
        tests::record_redeemed_edge(store, &attempt.key, &edge).unwrap();
        (attempt.key, receipt, edge)
    }

    fn proof(
        receipt: &ReceiptV1,
        edge: &LineageEdge,
        fixture: &Value,
        vector: &Value,
    ) -> CarryProjectionV1 {
        let mut proof = super::final_audit_tests::frozen_proof(receipt, edge, 1);
        if let Some(id) = vector["unit_locator"].as_str() {
            let locator = fixture["unit_locators"]
                .as_array()
                .unwrap()
                .iter()
                .find(|v| v["id"] == id)
                .unwrap();
            let committed = bytes(&locator["expected_bytes_base64"]);
            let unit = UnitRecordV1 {
                unit: UnitKey::new(locator["unit"].as_str().unwrap()).unwrap(),
                kind: UnitKindV1::Reduction,
                coverage: UnitCoverageV1 {
                    start: 1823,
                    end: 1824,
                },
                locator: Some(UnitLocatorV1 {
                    mid: serde_json::from_value(locator["mid"].clone()).unwrap(),
                    index: locator["index"].as_u64().unwrap(),
                }),
                sha256: unit_projection_digest(locator["unit"].as_str().unwrap(), 1, &committed),
            };
            proof.projection_digest.sha256 = aggregate_projection_digest(
                1,
                &[AggregateUnit {
                    unit: unit.unit.as_str(),
                    kind: &unit.kind,
                    coverage: &unit.coverage,
                    bytes: &committed,
                }],
            );
            proof.projection_digest.units.push(unit);
        }
        proof
    }

    #[test]
    fn returned_unit_locator_cannot_use_a_false_block_index() {
        let fixture = fixture();
        let vector = fixture["vectors"]
            .as_array()
            .unwrap()
            .iter()
            .find(|v| v["id"].as_str().unwrap().starts_with("V06"))
            .unwrap();
        let (_dir, _descriptor, store) = tests::new_store();
        let (key, receipt, edge) = held(&store, &fixture);
        let proof = proof(&receipt, &edge, &fixture, vector);
        let mut returned = observe(&array(&fixture, vector["array"].as_str().unwrap()));
        accept_carry_pass(&store, &key, &proof, &returned, None).unwrap();
        let before = load_accepted_carry(&store, &key).unwrap();
        let locator = proof.projection_digest.units[0].locator.as_ref().unwrap();
        let message = returned
            .iter_mut()
            .find(|m| m.harness_id.as_ref() == Some(&locator.mid))
            .unwrap();
        assert!(message.synthetic);
        assert_eq!(message.blocks.len(), 1);
        assert_eq!(message.blocks[0].index, 0);
        message.blocks.insert(
            0,
            ReturnedBlockV1 {
                index: 99,
                kind: BlockKind::Text,
                bytes: br#"{"type":"text","text":"different actual block zero"}"#.to_vec(),
            },
        );
        assert!(
            accept_carry_pass(&store, &key, &proof, &returned, None).is_err(),
            "unit locator zero must not select block one merely because it is labeled zero"
        );
        assert_eq!(load_accepted_carry(&store, &key).unwrap(), before);
    }

    fn run_vector(id: &str) {
        let fixture = fixture();
        let vector = fixture["vectors"]
            .as_array()
            .unwrap()
            .iter()
            .find(|v| v["id"] == id)
            .unwrap();
        let (_dir, descriptor, store) = tests::new_store();
        let (key, receipt, edge) = held(&store, &fixture);
        let proof = proof(&receipt, &edge, &fixture, vector);
        let mut messages = array(&fixture, vector["array"].as_str().unwrap());
        mutate(&mut messages, &vector["mutations"]);
        let returned = observe(&messages);
        let before = load_attempt_by_key(&store, &key).unwrap();
        let result = super::accept_carry_pass(&store, &key, &proof, &returned, None);
        if vector["expected"]["outcome"] == "accepted" {
            result.unwrap();
            let positions = returned.iter().enumerate().map(|(position, message)| json!({"position":position,"mid":message.harness_id,"ordinal":message.ordinal,"synthetic":message.synthetic})).collect::<Vec<_>>();
            assert_eq!(json!(positions), vector["expected"]["positions"]);
            assert_eq!(
                load_accepted_carry(&store, &key).unwrap().unwrap().proof,
                proof
            );
        } else {
            assert_eq!(result, Err(D5StoreError::SealMaterialMismatch), "{id}");
            assert_eq!(load_attempt_by_key(&store, &key).unwrap(), before);
            assert!(load_accepted_carry(&store, &key).unwrap().is_none());
        }
        let accepted = load_accepted_carry(&store, &key).unwrap();
        let custody = load_attempt_by_key(&store, &key).unwrap();
        drop(store);
        let reopened = MidStore::open(&descriptor).unwrap();
        assert_eq!(load_accepted_carry(&reopened, &key).unwrap(), accepted);
        assert_eq!(load_attempt_by_key(&reopened, &key).unwrap(), custody);
    }

    macro_rules! vector_test {
        ($name:ident, $id:literal) => {
            #[test]
            fn $name() {
                run_vector($id);
            }
        };
    }
    vector_test!(returned_v01_positive, "V01_well_formed");
    vector_test!(returned_v02_missing, "V02_unstamped");
    vector_test!(returned_v03_duplicate, "V03_duplicate_mid");
    vector_test!(returned_v04_synthetic_carry, "V04_carry_claims_synthetic");
    vector_test!(returned_v05_source_ordinal, "V05_carry_wrong_ordinal");
    vector_test!(
        returned_v06_synthetic_unit_positive,
        "V06_synthetic_todo_locator"
    );
    vector_test!(
        returned_v07_actual_unit_bytes,
        "V07_synthetic_todo_locator_altered"
    );
    vector_test!(returned_v08_rebased, "V08_descent_rebased_ordinal");
    vector_test!(returned_v09_synthetic_ordinal, "V09_synthetic_with_ordinal");
    vector_test!(
        returned_v10_missing_before_duplicate,
        "V10_precedence_unstamped_before_later_duplicate"
    );
    vector_test!(returned_v11_swapped, "V11_swapped_carry_mids");

    #[test]
    fn returned_v12_no_outstanding_carry_no_view() {
        let fixture = fixture();
        let (_dir, _, store) = tests::new_store();
        let positions = tests::issue(&store, 1);
        let attempt = tests::persist_attempt(
            &store,
            &tests::attempt("no-carry", "11", "no-carry", positions),
        )
        .unwrap();
        let receipt = tests::sealed_receipt(&attempt, &tests::ticket(1));
        let edge = tests::edge(&attempt, &receipt);
        let proof = super::final_audit_tests::frozen_proof(&receipt, &edge, 1);
        let mut returned = observe(&array(&fixture, "no-outstanding-carry"));
        for missing in [false, true] {
            if missing {
                returned[0].harness_id = None;
            }
            assert_eq!(
                super::accept_carry_pass(&store, &attempt.key, &proof, &returned, None).unwrap(),
                attempt
            );
            assert!(load_accepted_carry(&store, &attempt.key).unwrap().is_none());
        }
    }

    #[test]
    fn returned_missing_noncarry_stamp_cannot_disappear() {
        extra_identity_defect(|returned| returned[0].harness_id = None);
    }

    #[test]
    fn returned_empty_duplicate_cannot_disappear() {
        extra_identity_defect(|returned| {
            let mut duplicate = returned[0].clone();
            duplicate.blocks.clear();
            returned.insert(1, duplicate);
        });
    }

    #[test]
    fn returned_native_ordinal_is_required() {
        extra_identity_defect(|returned| returned[4].ordinal = None);
    }

    #[test]
    fn returned_manifest_order_uses_actual_positions() {
        extra_identity_defect(|returned| returned.swap(2, 3));
    }

    fn extra_identity_defect(change: impl FnOnce(&mut Vec<ReturnedMessageViewV1>)) {
        let fixture = fixture();
        let (_dir, _, store) = tests::new_store();
        let (key, receipt, edge) = held(&store, &fixture);
        let proof = super::final_audit_tests::frozen_proof(&receipt, &edge, 1);
        let mut returned = observe(&array(&fixture, "specimen-main"));
        let before = load_attempt_by_key(&store, &key).unwrap();
        change(&mut returned);
        assert_eq!(
            super::accept_carry_pass(&store, &key, &proof, &returned, None),
            Err(D5StoreError::SealMaterialMismatch)
        );
        assert_eq!(load_attempt_by_key(&store, &key).unwrap(), before);
        assert!(load_accepted_carry(&store, &key).unwrap().is_none());
    }
}

#[cfg(test)]
mod alias_ingress_tests {
    use super::*;
    use crate::d5_protocol::*;

    fn admit(
        store: &MidStore,
        id: &str,
        sequence: u64,
        fence: u64,
    ) -> (D5AttemptRecord, IngressOwnership) {
        let positions = tests::issue(store, 1);
        let mut proposal = tests::attempt(id, "11", "shared-ingress-allocation", positions);
        proposal.ingress_ownership_id = format!("owner-{id}");
        proposal.fence_generation = fence;
        proposal.created_at_ms = (sequence * 10) as i64;
        proposal.updated_at_ms = proposal.created_at_ms;
        let scope = AttemptScope::from_key(&proposal.key);
        let boot = register_ingress_boot(store, &scope, "boot").unwrap();
        let ingress = IngressOwnership {
            scope,
            boot_id: boot.boot_id,
            watermark: boot.durable_watermark,
            sequence_seen: sequence,
            ownership_id: proposal.ingress_ownership_id.clone(),
            fence_generation: fence,
            acquired_at_ms: proposal.created_at_ms,
        };
        record_ingress_ownership(store, &ingress).unwrap();
        let record = persist_attempt(store, &proposal, tests::limits()).unwrap();
        (record, ingress)
    }

    fn ingress_evidence(ingress: &IngressOwnership) -> crate::d5_protocol::IngressEvidence {
        serde_json::from_value(serde_json::json!({"boot_id":ingress.boot_id,"watermark":ingress.watermark,"sequence_seen":ingress.sequence_seen,"ownership_id":ingress.ownership_id})).unwrap()
    }

    fn receipt_for(
        store: &MidStore,
        winner: &D5AttemptRecord,
        ingress: &IngressOwnership,
        keys: &[&AttemptKey],
    ) -> ReceiptV1 {
        let record = load_attempt_by_key(store, &winner.key).unwrap().unwrap();
        let mut receipt = tests::sealed_receipt(&record, record.admission_ticket.as_ref().unwrap());
        receipt.attempt_id = winner.key.attempt_id.clone();
        receipt.ingress = ingress_evidence(ingress);
        let aliases = keys.iter().map(|key| {
            let record = load_attempt_by_key(store, key).unwrap().unwrap();
            serde_json::json!({"attempt_id":key.attempt_id,"ticket":record.admission_ticket.unwrap()})
        }).collect::<Vec<_>>();
        receipt.aliases = serde_json::from_value(serde_json::json!(aliases)).unwrap();
        let mut manifest = serde_json::to_value(receipt.manifest.as_ref().unwrap()).unwrap();
        for message in manifest["messages"].as_array_mut().unwrap() {
            for block in message["blocks"].as_array_mut().unwrap() {
                block["provenance"]["attempt_id"] =
                    serde_json::to_value(&winner.key.attempt_id).unwrap();
            }
        }
        receipt.manifest = Some(serde_json::from_value(manifest).unwrap());
        receipt.refs.as_mut().unwrap().manifest_digest =
            manifest_digest(receipt.manifest.as_ref().unwrap());
        receipt
    }

    fn publish(
        store: &MidStore,
        key: &AttemptKey,
        receipt: ReceiptV1,
        generation: u64,
    ) -> Result<D5AttemptRecord, D5StoreError> {
        record_prepare_result(
            store,
            key,
            &PrepareResult {
                p_fence: PFence::Sealed {
                    receipt_id: receipt.receipt_id.clone(),
                },
                attempt_outcome: AttemptOutcome::Sealed {
                    receipt: Box::new(receipt),
                },
                fence_generation: generation,
            },
        )
    }

    #[test]
    fn either_alias_can_seal_and_newer_observer_keeps_its_own_ingress() {
        for later_wins in [false, true] {
            let (_dir, descriptor, store) = tests::new_store();
            let (a, ia) = admit(&store, "a", 2, 4);
            let (b, ib) = admit(&store, "b", 3, 4);
            bind_ticket_cas(&store, &a.key, &tests::ticket(1)).unwrap();
            bind_ticket_cas(&store, &b.key, &tests::ticket(2)).unwrap();
            let (winner, ingress) = if later_wins { (&b, &ib) } else { (&a, &ia) };
            let receipt = receipt_for(&store, winner, ingress, &[&a.key, &b.key]);
            publish(&store, &winner.key, receipt.clone(), 5).unwrap();
            let observer = if later_wins { &a } else { &b };
            publish(&store, &observer.key, receipt.clone(), 5).unwrap();
            let scope = AttemptScope::from_key(&a.key);
            record_restart_fence(
                &store,
                &scope,
                &ResolveResult::Resolved {
                    attempt_outcome: None,
                    p_fence: PFence::Sealed {
                        receipt_id: receipt.receipt_id.clone(),
                    },
                    fence_generation: 6,
                    resolve_generation: 3,
                },
            )
            .unwrap();
            let (c, ic) = admit(&store, "c", 4, 6);
            bind_ticket_cas(&store, &c.key, &tests::ticket(4)).unwrap();
            let mut observed = receipt.clone();
            let c_record = load_attempt_by_key(&store, &c.key).unwrap().unwrap();
            observed.aliases.push(serde_json::from_value(serde_json::json!({"attempt_id":c.key.attempt_id,"ticket":c_record.admission_ticket})).unwrap());
            publish(&store, &c.key, observed.clone(), 6).unwrap();
            let before = load_attempt_by_key(&store, &c.key).unwrap().unwrap();
            let mut rewritten = observed;
            rewritten.ingress = ingress_evidence(&ic);
            assert_eq!(
                publish(&store, &c.key, rewritten, 6),
                Err(D5StoreError::SealMaterialMismatch)
            );
            assert_eq!(
                load_attempt_by_key(&store, &c.key).unwrap().unwrap(),
                before
            );
            for (record, ownership) in [(&a, &ia), (&b, &ib), (&c, &ic)] {
                let loaded = load_attempt_by_key(&store, &record.key).unwrap().unwrap();
                assert_eq!(loaded.ingress_ownership_id, ownership.ownership_id);
                assert_eq!(
                    loaded.sealed_receipt.as_ref().unwrap().ingress,
                    ingress_evidence(ingress)
                );
            }
            drop(store);
            let reopened = MidStore::open(&descriptor).unwrap();
            assert_eq!(
                load_attempt_by_key(&reopened, &c.key).unwrap().unwrap(),
                before
            );
        }
    }

    #[test]
    fn seal_winner_must_be_represented_and_match_its_own_ingress() {
        let (_dir, _descriptor, store) = tests::new_store();
        let (a, ia) = admit(&store, "a", 2, 4);
        let (b, ib) = admit(&store, "b", 3, 4);
        bind_ticket_cas(&store, &a.key, &tests::ticket(1)).unwrap();
        bind_ticket_cas(&store, &b.key, &tests::ticket(2)).unwrap();
        let receipt = receipt_for(&store, &b, &ib, &[&a.key, &b.key]);
        let before = load_attempt_by_key(&store, &a.key).unwrap();
        let mut wrong_ingress = receipt.clone();
        wrong_ingress.ingress = ingress_evidence(&ia);
        assert_eq!(
            publish(&store, &a.key, wrong_ingress, 5),
            Err(D5StoreError::SealMaterialMismatch)
        );
        assert_eq!(load_attempt_by_key(&store, &a.key).unwrap(), before);
        let mut missing_winner = receipt.clone();
        missing_winner
            .aliases
            .retain(|alias| alias.attempt_id != b.key.attempt_id);
        assert_eq!(
            publish(&store, &a.key, missing_winner, 5),
            Err(D5StoreError::SealMaterialMismatch)
        );
        assert_eq!(load_attempt_by_key(&store, &a.key).unwrap(), before);
        publish(&store, &a.key, receipt, 5).unwrap();
    }

    #[test]
    fn later_same_material_request_retains_its_own_ingress() {
        let (_dir, descriptor, store) = tests::new_store();
        let positions = tests::issue(&store, 1);
        let mut first =
            tests::attempt("ingress-a", "11", "ingress-allocation-a", positions.clone());
        first.ingress_ownership_id = "owner-a".to_owned();
        let scope = AttemptScope::from_key(&first.key);
        record_restart_fence(
            &store,
            &scope,
            &ResolveResult::Resolved {
                attempt_outcome: None,
                p_fence: PFence::None,
                fence_generation: 4,
                resolve_generation: 0,
            },
        )
        .unwrap();
        let boot = register_ingress_boot(&store, &scope, "boot").unwrap();
        for (id, sequence, at) in [("owner-a", 2, 20), ("owner-b", 3, 30)] {
            record_ingress_ownership(
                &store,
                &IngressOwnership {
                    scope: scope.clone(),
                    boot_id: boot.boot_id.clone(),
                    watermark: boot.durable_watermark,
                    sequence_seen: sequence,
                    ownership_id: id.to_owned(),
                    fence_generation: 4,
                    acquired_at_ms: at,
                },
            )
            .unwrap();
            if id == "owner-a" {
                persist_attempt(&store, &first, tests::limits()).unwrap();
            }
        }
        let mut second = tests::attempt("ingress-b", "11", "ingress-allocation-a", positions);
        second.ingress_ownership_id = "owner-b".to_owned();
        second.created_at_ms = 30;
        second.updated_at_ms = 30;
        let later = persist_attempt(&store, &second, tests::limits())
            .expect("a later alias must retain its truthful new ingress");
        let original = load_attempt_by_key(&store, &first.key).unwrap().unwrap();
        assert_eq!(original.ingress_ownership_id, "owner-a");
        assert_eq!(later.ingress_ownership_id, "owner-b");
        assert_eq!(original.allocation, later.allocation);
        drop(store);
        let reopened = MidStore::open(&descriptor).unwrap();
        assert_eq!(
            load_attempt_by_key(&reopened, &first.key).unwrap().unwrap(),
            original
        );
        assert_eq!(
            load_attempt_by_key(&reopened, &second.key)
                .unwrap()
                .unwrap(),
            later
        );
    }
    include!("d5_alias_transfer_tests.rs");
}

#[cfg(test)]
mod sealed_budget_tests {
    use super::*;
    use crate::d5_protocol::ReserveAccounting;
    use crate::d5_protocol::*;

    fn candidate(store: &MidStore, mode: ReserveAccounting) -> (D5AttemptRecord, ReceiptV1) {
        let positions = tests::issue(store, 1);
        let record = tests::persist_attempt(
            store,
            &tests::attempt("geometry", "11", "geometry-allocation", positions),
        )
        .unwrap();
        let ticket = tests::ticket(1);
        bind_ticket_cas(store, &record.key, &ticket).unwrap();
        let record = load_attempt_by_key(store, &record.key).unwrap().unwrap();
        let mut receipt = tests::sealed_receipt(&record, &ticket);
        let budget = &mut receipt.budget;
        budget.geometry_wire.usable_soft = 250_000;
        budget.geometry_wire.usable_hard = 200_000;
        budget.geometry_wire.reserve_accounting = mode.clone();
        budget.reserve_accounting = mode.clone();
        budget.soft_declared = Known::Known { value: 250_000 };
        budget.hard_declared = Known::Known { value: 200_000 };
        budget.soft_bounded = Known::Known { value: 200_000 };
        budget.fit_soft = Known::Known {
            value: if mode == ReserveAccounting::OnceCarved {
                200_000
            } else {
                199_990
            },
        };
        (record, receipt)
    }

    fn publish(
        store: &MidStore,
        key: &AttemptKey,
        receipt: ReceiptV1,
    ) -> Result<D5AttemptRecord, D5StoreError> {
        record_prepare_result(
            store,
            key,
            &PrepareResult {
                p_fence: PFence::Sealed {
                    receipt_id: receipt.receipt_id.clone(),
                },
                attempt_outcome: AttemptOutcome::Sealed {
                    receipt: Box::new(receipt),
                },
                fence_generation: 5,
            },
        )
    }

    #[test]
    fn declared_soft_above_hard_seals_without_rewriting_geometry() {
        for mode in [
            ReserveAccounting::OnceCarved,
            ReserveAccounting::NoneDeclared,
        ] {
            let (_dir, descriptor, store) = tests::new_store();
            let (record, receipt) = candidate(&store, mode);
            let expected = receipt.clone();
            publish(&store, &record.key, receipt).unwrap();
            drop(store);
            let reopened = MidStore::open(&descriptor).unwrap();
            assert_eq!(
                load_attempt_by_key(&reopened, &record.key)
                    .unwrap()
                    .unwrap()
                    .sealed_receipt,
                Some(expected)
            );
        }
    }

    #[test]
    fn inconsistent_bounded_budget_cannot_publish_seal_or_fence() {
        for defect in 0..6 {
            let (_dir, _descriptor, store) = tests::new_store();
            let (record, mut receipt) = candidate(&store, ReserveAccounting::NoneDeclared);
            match defect {
                0 => receipt.budget.soft_bounded = Known::Known { value: 250_000 },
                1 => receipt.budget.fit_soft = Known::Known { value: 200_000 },
                2 => receipt.budget.hard_required = Known::Known { value: 567 },
                3 => {
                    receipt.budget.estimates.total_input_x = Known::Known { value: 199_991 };
                    receipt.budget.hard_required = Known::Known { value: 200_001 };
                }
                4 => receipt.budget.estimates.total_input_x = Known::Known { value: u64::MAX },
                5 => {
                    let Known::Known { value } = &mut receipt.budget.output_reserve_mc else {
                        unreachable!()
                    };
                    value.tokens = 200_001;
                }
                _ => unreachable!(),
            }
            let scope = AttemptScope::from_key(&record.key);
            let before = load_attempt_by_key(&store, &record.key).unwrap();
            let fence = load_response_fence(&store, &scope).unwrap();
            assert_eq!(
                publish(&store, &record.key, receipt),
                Err(D5StoreError::SealMaterialMismatch),
                "defect {defect}"
            );
            assert_eq!(load_attempt_by_key(&store, &record.key).unwrap(), before);
            assert_eq!(load_response_fence(&store, &scope).unwrap(), fence);
        }
    }
}

#[cfg(test)]
#[path = "../../tests/support/d5_canonical_transfer_bridge.rs"]
mod d5_canonical_transfer_bridge;

#[cfg(test)]
#[path = "d5_transfer_tests.rs"]
mod local_transfer_tests;

#[cfg(test)]
#[path = "d5_authorization_tests.rs"]
mod local_authorization_tests;
