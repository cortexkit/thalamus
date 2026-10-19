//! A caller-provided leased SQLite store, immutable deliveries, and an atomic receipt outbox.
use crate::contract::*;
use cortexkit_store::{Migration, SqliteStore, StoreError};
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::sync::Arc;

pub mod delete;
pub mod llm_runner;
pub mod open;

pub const HARNESS_LEDGER_NAMESPACE: &str = "harness_ledger";
pub const MIGRATION_VERSION: u32 = 5;
pub const MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("schema.sql"),
}, Migration {
    version: 2,
    statements: "CREATE TABLE harness_callback_refusal (sequence INTEGER PRIMARY KEY REFERENCES harness_outbox(sequence), code TEXT NOT NULL, refused_at INTEGER NOT NULL);",
}, Migration {
    version: 3,
    statements: "CREATE TABLE harness_adapter_checkpoint (adapter TEXT NOT NULL, session TEXT NOT NULL, checkpoint TEXT NOT NULL, PRIMARY KEY(adapter, session));",
}, Migration {
    // Replace the forward-only trigger to add exactly one edge: an `outcome_unknown`
    // delivery may become `not_sent` only when a dead host's history proves it never
    // landed. Every other edge is unchanged, so SQLite keeps refusing any other way out of
    // `outcome_unknown` even if the Rust check is bypassed. Rollback consequence: a build
    // that supports only version 3 refuses a store migrated to this version (SchemaAhead).
    version: 4,
    statements: "DROP TRIGGER harness_forward_only;
CREATE TRIGGER harness_forward_only BEFORE UPDATE OF state ON harness_delivery
WHEN NOT (
    (OLD.state = 'accepted' AND NEW.state IN ('handed_to_host', 'not_sent')) OR
    (OLD.state = 'handed_to_host' AND NEW.state IN ('landed', 'not_sent', 'outcome_unknown')) OR
    (OLD.state = 'outcome_unknown' AND NEW.state = 'landed' AND json_extract(NEW.receipt, '$.state.evidence.evidence') = 'host_history') OR
    (OLD.state = 'outcome_unknown' AND NEW.state = 'not_sent' AND json_extract(NEW.receipt, '$.state.reason.reason') = 'host_exited_before_landing')
)
BEGIN SELECT RAISE(ABORT, 'harness_invalid_transition'); END;",
}, Migration {
    version: 5,
    statements: include_str!("agent_data.sql"),
}];

/// Milliseconds in the caller's clock domain. The ledger never reads wall time.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Timestamp(pub u64);
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct HoldLimit(pub u64);
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "caller", rename_all = "snake_case")]
pub enum DeliveryCaller {
    Core,
    Provider {
        provider: ProviderId,
        delivery_id: String,
        scope: ScopeId,
    },
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeliveryRequest {
    /// Core's effect id, or the module's tracking id for a provider delivery.
    pub delivery_id: DeliveryId,
    pub session: SessionId,
    pub class: DeliveryClass,
    pub origin: DeliveryOrigin,
    pub text: String,
    pub caller: DeliveryCaller,
    pub hold_limit: Option<HoldLimit>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "evidence", rename_all = "snake_case")]
pub enum LandedEvidence {
    HostHistory { message_id: MessageId },
    EmulatedProviderCompletion { request_id: RequestId },
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "reason", rename_all = "snake_case")]
pub enum NotSentReason {
    RecheckUnavailable,
    NoLongerCurrent,
    AdapterRefused {
        refusal: DeliverError,
    },
    /// The host was handed the delivery, then an interrupt removed it from the host's
    /// pending queue before it reached the model. The host's withdrawal report is the
    /// evidence that it did not land.
    WithdrawnByInterrupt,
    /// The host process is confirmed dead and its history after the recorded anchor does
    /// not contain the delivery, so it can never land. This is the only reason that may
    /// settle `outcome_unknown`.
    HostExitedBeforeLanding,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum ReceiptState {
    Accepted,
    HandedToHost,
    Landed {
        via: LandedVia,
        evidence: LandedEvidence,
    },
    NotSent {
        reason: NotSentReason,
    },
    OutcomeUnknown,
}
impl ReceiptState {
    fn name(&self) -> &'static str {
        match self {
            Self::Accepted => "accepted",
            Self::HandedToHost => "handed_to_host",
            Self::Landed { .. } => "landed",
            Self::NotSent { .. } => "not_sent",
            Self::OutcomeUnknown => "outcome_unknown",
        }
    }
    pub fn has_callback(&self) -> bool {
        matches!(
            self,
            Self::Landed { .. } | Self::NotSent { .. } | Self::OutcomeUnknown
        )
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Receipt {
    pub request: DeliveryRequest,
    pub state: ReceiptState,
    pub accepted_at: Timestamp,
    pub hold_deadline: Timestamp,
    pub updated_at: Timestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_metadata: Option<HostDeliveryMetadata>,
}
/// Store the message/part IDs and their encoding version before a host write. Recovery
/// must look up those same IDs even if a later adapter uses a different encoding.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostDeliveryMetadata {
    pub encoding: String,
    pub message_id: MessageId,
    pub part_id: String,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Admission {
    pub receipt: Receipt,
    pub created: bool,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "recipient", rename_all = "snake_case")]
pub enum CallbackRecipient {
    Core {
        effect_id: DeliveryId,
    },
    Provider {
        provider: ProviderId,
        delivery_id: String,
    },
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Callback {
    pub sequence: i64,
    pub recipient: CallbackRecipient,
    pub receipt: Receipt,
    /// True when this callback reports host-history evidence correcting a previous
    /// `outcome_unknown` receipt: a landing found in history, or a dead host whose
    /// history lacks the delivery. The outbox retains that earlier receipt before this one.
    pub resolution: bool,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CallbackRefusal {
    pub sequence: i64,
    pub code: String,
    pub refused_at: Timestamp,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TailAnchor {
    pub after_message: MessageId,
    /// The host's append order, not an index in Magic Context's rewritten history.
    pub host_sequence: u64,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EmulatedSteer {
    pub delivery_id: DeliveryId,
    pub session: SessionId,
    pub message_id: MessageId,
    pub bytes: Vec<u8>,
    pub anchor: TailAnchor,
    pub handed_over: bool,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LedgerRefusal {
    SessionMoving {
        holder: Option<String>,
    },
    DeliveryIdTextMismatch,
    DeliveryIdMetadataMismatch,
    CallerIdReuse,
    NotFound,
    InvalidTransition {
        from: ReceiptState,
        to: ReceiptState,
    },
    InvalidLandingEvidence,
    InvalidHoldLimit,
    ProviderTargetNotCalled,
    EmulationRequiresSteer,
    EmulationConflict,
    EmulationNotFound,
    AlreadyHandedOver,
    CallbackNotFound,
    SchemaAhead {
        recorded: u32,
        supported: u32,
    },
}
#[derive(Debug)]
pub enum LedgerError {
    Store(StoreError),
    Sqlite(rusqlite::Error),
    Encoding(serde_json::Error),
    Refused(LedgerRefusal),
}
impl std::fmt::Display for LedgerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "harness ledger: {self:?}")
    }
}
impl std::error::Error for LedgerError {}
impl From<StoreError> for LedgerError {
    fn from(value: StoreError) -> Self {
        Self::Store(value)
    }
}
impl From<rusqlite::Error> for LedgerError {
    fn from(value: rusqlite::Error) -> Self {
        Self::Sqlite(value)
    }
}
impl From<serde_json::Error> for LedgerError {
    fn from(value: serde_json::Error) -> Self {
        Self::Encoding(value)
    }
}
impl From<LedgerRefusal> for LedgerError {
    fn from(value: LedgerRefusal) -> Self {
        Self::Refused(value)
    }
}
type Result<T> = std::result::Result<T, LedgerError>;

/// Every mutation uses an immediate transaction; receipt and callbacks commit together.
/// File selection, lease ownership, and per-session host locks belong to the caller.
pub struct Ledger {
    pub(crate) store: Arc<SqliteStore>,
    default_hold_limit: HoldLimit,
}
impl Ledger {
    /// Attach to the caller's store and record migration versions in `cortexkit_schema_version`,
    /// where deployment checks can detect schemas an older rollback build cannot open.
    pub fn open(store: Arc<SqliteStore>, default_hold_limit: HoldLimit) -> Result<Self> {
        let outcome = store.migrate(HARNESS_LEDGER_NAMESPACE, MIGRATIONS)?;
        if outcome.store_ahead() {
            return Err(LedgerRefusal::SchemaAhead {
                recorded: outcome.recorded,
                supported: outcome.chain_max,
            }
            .into());
        }
        Ok(Self {
            store,
            default_hold_limit,
        })
    }

    pub(crate) fn read<T>(&self, operation: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        self.store
            .with_conn(|connection| Ok(operation(connection)))?
    }

    pub(crate) fn fenced<T>(
        &self,
        operation: impl FnOnce(&Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        let mut failure = None;
        let outcome = self.store.with_conn_fenced(|tx| match operation(tx) {
            Ok(value) => Ok(value),
            Err(error) => {
                // A domain or encoding error must roll back just like an SQL error.
                // Keep the original typed error while signaling failure to the store.
                failure = Some(error);
                Err(rusqlite::Error::InvalidQuery)
            }
        });
        match failure {
            Some(error) => Err(error),
            None => outcome.map_err(Into::into),
        }
    }

    pub fn record(&self, id: &DeliveryId) -> Result<Option<Receipt>> {
        self.read(|connection| {
            let receipt = load_receipt(connection, id)?;
            match receipt {
                Some(ref receipt)
                    if matches!(
                        crate::agent_data::writable(connection, &receipt.request.session),
                        Err(LedgerError::Refused(LedgerRefusal::SessionMoving {
                            holder: Some(_)
                        }))
                    ) =>
                {
                    Ok(None)
                }
                _ => Ok(receipt),
            }
        })
    }

    pub fn accept(&mut self, request: DeliveryRequest, now: Timestamp) -> Result<Admission> {
        self.fenced(|tx| {
        crate::agent_data::writable(tx, &request.session)?;
        if let DeliveryCaller::Provider {
            provider, scope, ..
        } = &request.caller
        {
            let called: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM harness_provider_target WHERE provider = ?1 AND session = ?2 AND scope = ?3)", params![provider.0, request.session.0, scope.0], |r| r.get(0))?;
            if !called {
                return Err(LedgerRefusal::ProviderTargetNotCalled.into());
            }
        }
        if let Some(existing) = load_receipt(tx, &request.delivery_id)? {
            if existing.request.text.as_bytes() != request.text.as_bytes() {
                return Err(LedgerRefusal::DeliveryIdTextMismatch.into());
            }
            // A retry cannot retarget an id or change its origin, callback owner, or hold policy.
            if existing.request.session != request.session
                || existing.request.class != request.class
                || existing.request.origin != request.origin
                || existing.request.caller != request.caller
                || existing.request.hold_limit != request.hold_limit
            {
                return Err(LedgerRefusal::DeliveryIdMetadataMismatch.into());
            }
            return Ok(Admission {
                receipt: existing,
                created: false,
            });
        }
        let (namespace, caller_id) = caller_key(&request)?;
        let reused: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM harness_delivery WHERE caller_namespace = ?1 AND caller_id = ?2)", params![namespace, caller_id], |r| r.get(0))?;
        if reused {
            return Err(LedgerRefusal::CallerIdReuse.into());
        }
        let limit = request.hold_limit.unwrap_or(self.default_hold_limit);
        let deadline = now
            .0
            .checked_add(limit.0)
            .filter(|v| *v <= i64::MAX as u64)
            .ok_or(LedgerRefusal::InvalidHoldLimit)?;
        let receipt = Receipt {
            request,
            state: ReceiptState::Accepted,
            accepted_at: now,
            updated_at: now,
            hold_deadline: Timestamp(deadline),
            host_metadata: None,
        };
        tx.execute("INSERT INTO harness_delivery (id, session, state, receipt, caller_namespace, caller_id) VALUES (?1, ?2, 'accepted', ?3, ?4, ?5)", params![receipt.request.delivery_id.0, receipt.request.session.0, serde_json::to_string(&receipt)?, namespace, caller_id])?;
        Ok(Admission {
            receipt,
            created: true,
        })
        })
    }

    /// The scope is the daemon-attributed scope on the tool call, not a provider's claimed target.
    pub fn record_provider_call(
        &mut self,
        provider: &ProviderId,
        session: &SessionId,
        scope: &ScopeId,
    ) -> Result<()> {
        self.fenced(|tx| {
            crate::agent_data::writable(tx, session)?;
            tx.execute(
                "INSERT OR IGNORE INTO harness_provider_target VALUES (?1, ?2, ?3)",
                params![provider.0, session.0, scope.0],
            )?;
            Ok(())
        })
    }

    /// Once set, message/part IDs and encoding cannot change on recovery or retry.
    pub fn bind_host_metadata(
        &mut self,
        id: &DeliveryId,
        metadata: HostDeliveryMetadata,
    ) -> Result<Receipt> {
        self.fenced(|tx| {
            let mut receipt = load_receipt(tx, id)?.ok_or(LedgerRefusal::NotFound)?;
            crate::agent_data::writable(tx, &receipt.request.session)?;
            if let Some(existing) = &receipt.host_metadata {
                if existing != &metadata {
                    return Err(LedgerRefusal::DeliveryIdMetadataMismatch.into());
                }
                return Ok(receipt);
            }
            if receipt.state != ReceiptState::Accepted {
                return Err(LedgerRefusal::DeliveryIdMetadataMismatch.into());
            }
            receipt.host_metadata = Some(metadata);
            tx.execute(
                "UPDATE harness_delivery SET receipt = ?2 WHERE id = ?1",
                params![id.0, serde_json::to_string(&receipt)?],
            )?;
            Ok(receipt)
        })
    }

    /// Read persisted receipts in acceptance order for queue scheduling and recovery.
    /// Callers must not maintain a second delivery-deduplication store.
    pub fn session_receipts(&self, session: &SessionId) -> Result<Vec<Receipt>> {
        self.read(|connection| {
            let mut query = connection.prepare(
                "SELECT receipt FROM harness_delivery WHERE session = ?1 AND NOT EXISTS (SELECT 1 FROM harness_agent_fence WHERE session=?1 AND holder IS NOT NULL) ORDER BY rowid",
            )?;
            let rows = query.query_map([&session.0], |r| r.get::<_, String>(0))?;
            rows.map(|row| Ok(serde_json::from_str(&row?)?)).collect()
        })
    }

    /// Retain adapter event sequences and active-turn state across restarts. Checkpoints
    /// do not replace delivery receipts or their atomic callback outbox.
    pub fn adapter_checkpoint<T: serde::de::DeserializeOwned>(
        &self,
        adapter: &str,
        session: &SessionId,
    ) -> Result<Option<T>> {
        self.read(|connection| {
            let json: Option<String> = connection.query_row("SELECT checkpoint FROM harness_adapter_checkpoint WHERE adapter = ?1 AND session = ?2", params![adapter, session.0], |r| r.get(0)).optional()?;
            json.map(|value| Ok(serde_json::from_str(&value)?)).transpose()
        })
    }

    pub fn save_adapter_checkpoint<T: Serialize>(
        &mut self,
        adapter: &str,
        session: &SessionId,
        checkpoint: &T,
    ) -> Result<()> {
        self.fenced(|tx| {
            crate::agent_data::writable(tx, session)?;
            tx.execute("INSERT INTO harness_adapter_checkpoint VALUES (?1, ?2, ?3) ON CONFLICT(adapter, session) DO UPDATE SET checkpoint = excluded.checkpoint", params![adapter, session.0, serde_json::to_string(checkpoint)?])?;
            Ok(())
        })
    }

    /// Refusals roll back without changing the stored record or its outbox.
    pub fn transition(
        &mut self,
        id: &DeliveryId,
        to: ReceiptState,
        now: Timestamp,
    ) -> Result<Receipt> {
        self.fenced(|tx| {
            let receipt = transition_in(tx, id, to, now)?;
            Ok(receipt)
        })
    }

    /// Only accepted deliveries are held; expiry never relabels a delivery already in flight.
    pub fn expire_held(&mut self, now: Timestamp) -> Result<Vec<Receipt>> {
        self.fenced(|tx| {
            let held = receipts_in(tx, "accepted")?;
            let mut expired = Vec::new();
            for receipt in held {
                if crate::agent_data::writable(tx, &receipt.request.session).is_ok()
                    && now.0 > receipt.hold_deadline.0
                {
                    expired.push(transition_in(
                        tx,
                        &receipt.request.delivery_id,
                        ReceiptState::NotSent {
                            reason: NotSentReason::RecheckUnavailable,
                        },
                        now,
                    )?);
                }
            }
            Ok(expired)
        })
    }

    /// This sweep records uncertainty, never returning deliveries for another send.
    pub fn restart_sweep(&mut self, now: Timestamp) -> Result<Vec<Receipt>> {
        self.fenced(|tx| {
            let in_flight = receipts_in(tx, "handed_to_host")?;
            let mut swept = Vec::new();
            for receipt in in_flight {
                swept.push(transition_in(
                    tx,
                    &receipt.request.delivery_id,
                    ReceiptState::OutcomeUnknown,
                    now,
                )?);
            }
            Ok(swept)
        })
    }

    pub fn pending_callbacks(&self) -> Result<Vec<Callback>> {
        self.read(|connection| {
        let mut statement = connection.prepare("SELECT sequence, recipient, receipt, resolution FROM harness_outbox WHERE acknowledged = 0 AND NOT EXISTS (SELECT 1 FROM harness_agent_fence f WHERE f.session=json_extract(harness_outbox.receipt,'$.request.session') AND f.holder IS NOT NULL) ORDER BY sequence")?;
        let rows = statement.query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, bool>(3)?,
            ))
        })?;
        rows.map(|row| {
            let (sequence, recipient, receipt, resolution) = row?;
            Ok(Callback {
                sequence,
                recipient: serde_json::from_str(&recipient)?,
                receipt: serde_json::from_str(&receipt)?,
                resolution,
            })
        })
        .collect()
        })
    }

    /// Sequence plus recipient identifies one callback revision, not every callback for an id.
    pub fn acknowledge(&mut self, sequence: i64, recipient: &CallbackRecipient) -> Result<()> {
        self.fenced(|tx| {
            let changed = tx.execute(
                "UPDATE harness_outbox SET acknowledged = 1 WHERE sequence = ?1 AND recipient = ?2",
                params![sequence, serde_json::to_string(recipient)?],
            )?;
            if changed != 1 {
                return Err(LedgerRefusal::CallbackNotFound.into());
            }
            Ok(())
        })
    }

    /// A terminal receiver refusal is retained separately from acknowledgement, so restart
    /// cannot turn a protocol conflict into an endless delivery loop or a claimed success.
    pub fn stop_callback(&mut self, callback: &Callback, code: &str, now: Timestamp) -> Result<()> {
        self.fenced(|tx| {
            let exists: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM harness_outbox WHERE sequence = ?1 AND recipient = ?2 AND acknowledged = 0)", params![callback.sequence, serde_json::to_string(&callback.recipient)?], |r| r.get(0))?;
            if !exists {
                return Err(LedgerRefusal::CallbackNotFound.into());
            }
            tx.execute("INSERT OR IGNORE INTO harness_callback_refusal VALUES (?1, ?2, ?3)", params![callback.sequence, code, now.0])?;
            Ok(())
        })
    }

    pub fn callback_refusals(&self) -> Result<Vec<CallbackRefusal>> {
        self.read(|connection| {
            let mut statement = connection.prepare("SELECT r.sequence, r.code, r.refused_at FROM harness_callback_refusal r JOIN harness_outbox o USING (sequence) WHERE o.acknowledged = 0 ORDER BY r.sequence")?;
            let rows = statement.query_map([], |row| Ok(CallbackRefusal {
                sequence: row.get(0)?, code: row.get(1)?, refused_at: Timestamp(row.get(2)?),
            }))?;
            rows.collect::<std::result::Result<Vec<_>, _>>().map_err(Into::into)
        })
    }
}

impl Ledger {
    /// The adapter supplies the exact rendered message bytes and the newest host message's id.
    /// Repeating insertion returns the original record; neither bytes nor anchor can change.
    pub fn record_emulated(
        &mut self,
        id: &DeliveryId,
        bytes: &[u8],
        anchor: TailAnchor,
    ) -> Result<EmulatedSteer> {
        self.fenced(|tx| {
        let receipt = load_receipt(tx, id)?.ok_or(LedgerRefusal::NotFound)?;
        crate::agent_data::writable(tx, &receipt.request.session)?;
        if receipt.request.class != DeliveryClass::Steer {
            return Err(LedgerRefusal::EmulationRequiresSteer.into());
        }
        if let Some(existing) = load_emulated(tx, id)? {
            if existing.bytes != bytes || existing.anchor != anchor {
                return Err(LedgerRefusal::EmulationConflict.into());
            }
            return Ok(existing);
        }
        if !matches!(
            receipt.state,
            ReceiptState::Accepted | ReceiptState::HandedToHost
        ) {
            return Err(LedgerRefusal::EmulationConflict.into());
        }
        let order =
            i64::try_from(anchor.host_sequence).map_err(|_| LedgerRefusal::EmulationConflict)?;
        let record = EmulatedSteer {
            delivery_id: id.clone(),
            session: receipt.request.session,
            message_id: emulated_message_id(id),
            bytes: bytes.to_vec(),
            anchor,
            handed_over: false,
        };
        tx.execute("INSERT INTO harness_emulated_steer (delivery_id, session, host_sequence, record) VALUES (?1, ?2, ?3, ?4)", params![id.0, record.session.0, order, serde_json::to_string(&record)?])?;
        Ok(record)
        })
    }

    pub fn emulated_record(&self, id: &DeliveryId) -> Result<Option<EmulatedSteer>> {
        self.read(|connection| load_emulated(connection, id))
    }

    /// A read-back of the same host message resolves a crash between host write and ledger update.
    /// Recording the hand-over twice is refused, even if the caller repeats the same bytes.
    pub fn hand_over(
        &mut self,
        id: &DeliveryId,
        message_id: &MessageId,
        stored_bytes: &[u8],
    ) -> Result<EmulatedSteer> {
        self.fenced(|tx| {
            let mut record = load_emulated(tx, id)?.ok_or(LedgerRefusal::EmulationNotFound)?;
            crate::agent_data::writable(tx, &record.session)?;
            if record.handed_over {
                return Err(LedgerRefusal::AlreadyHandedOver.into());
            }
            if record.message_id != *message_id || record.bytes != stored_bytes {
                return Err(LedgerRefusal::EmulationConflict.into());
            }
            record.handed_over = true;
            tx.execute(
                "UPDATE harness_emulated_steer SET record = ?2 WHERE delivery_id = ?1",
                params![id.0, serde_json::to_string(&record)?],
            )?;
            Ok(record)
        })
    }

    pub fn steers_to_reinsert(&self, session: &SessionId) -> Result<Vec<EmulatedSteer>> {
        self.read(|connection| {
            Ok(emulated_for_session(connection, session)?
                .into_iter()
                .filter(|s| !s.handed_over)
                .collect())
        })
    }

    /// Supply the complete retained host branch, not transformed or paged history.
    /// Steers whose host anchor was reverted disappear; receipts and callbacks remain durable.
    pub fn revert_to_branch(
        &mut self,
        session: &SessionId,
        retained_host_messages: &[MessageId],
    ) -> Result<usize> {
        self.fenced(|tx| {
            crate::agent_data::writable(tx, session)?;
            let records = emulated_for_session(tx, session)?;
            let mut removed = 0;
            for record in records {
                if !retained_host_messages.contains(&record.anchor.after_message) {
                    removed += tx.execute(
                        "DELETE FROM harness_emulated_steer WHERE delivery_id = ?1",
                        [record.delivery_id.0],
                    )?;
                }
            }
            Ok(removed)
        })
    }
}

/// A domain-separated hash yields a stable id without host-specific escaping or truncation.
pub fn emulated_message_id(id: &DeliveryId) -> MessageId {
    let mut hash = Sha256::new();
    hash.update(b"thalamus-harness/emulated-steer/v1\0");
    hash.update(id.0.as_bytes());
    MessageId(format!("msg_harness_{:x}", hash.finalize()))
}
pub(crate) fn caller_key(request: &DeliveryRequest) -> Result<(String, String)> {
    match &request.caller {
        DeliveryCaller::Core => Ok(("core".into(), request.delivery_id.0.clone())),
        DeliveryCaller::Provider {
            provider,
            delivery_id,
            ..
        } => Ok((
            serde_json::to_string(&("provider", provider))?,
            delivery_id.clone(),
        )),
    }
}
fn load_receipt(connection: &Connection, id: &DeliveryId) -> Result<Option<Receipt>> {
    let json: Option<String> = connection
        .query_row(
            "SELECT receipt FROM harness_delivery WHERE id = ?1",
            [&id.0],
            |r| r.get(0),
        )
        .optional()?;
    json.map(|v| serde_json::from_str(&v).map_err(Into::into))
        .transpose()
}
fn receipts_in(connection: &Connection, state: &str) -> Result<Vec<Receipt>> {
    let mut statement = connection
        .prepare("SELECT receipt FROM harness_delivery WHERE state = ?1 ORDER BY rowid")?;
    let rows = statement.query_map([state], |r| r.get::<_, String>(0))?;
    rows.map(|row| Ok(serde_json::from_str(&row?)?)).collect()
}
fn load_emulated(connection: &Connection, id: &DeliveryId) -> Result<Option<EmulatedSteer>> {
    let json: Option<String> = connection
        .query_row(
            "SELECT record FROM harness_emulated_steer WHERE delivery_id = ?1",
            [&id.0],
            |r| r.get(0),
        )
        .optional()?;
    json.map(|v| serde_json::from_str(&v).map_err(Into::into))
        .transpose()
}
fn emulated_for_session(
    connection: &Connection,
    session: &SessionId,
) -> Result<Vec<EmulatedSteer>> {
    let mut statement = connection.prepare("SELECT record FROM harness_emulated_steer WHERE session = ?1 ORDER BY host_sequence, sequence")?;
    let rows = statement.query_map([&session.0], |r| r.get::<_, String>(0))?;
    rows.map(|row| Ok(serde_json::from_str(&row?)?)).collect()
}
fn transition_in(
    tx: &Transaction<'_>,
    id: &DeliveryId,
    to: ReceiptState,
    now: Timestamp,
) -> Result<Receipt> {
    let mut receipt = load_receipt(tx, id)?.ok_or(LedgerRefusal::NotFound)?;
    crate::agent_data::writable(tx, &receipt.request.session)?;
    // Uncertainty is settled only by host evidence: a landing found in history, or a dead
    // host whose history lacks the delivery. Keep this list equal to the SQL trigger's.
    let allowed = matches!(
        (&receipt.state, &to),
        (
            ReceiptState::Accepted,
            ReceiptState::HandedToHost | ReceiptState::NotSent { .. }
        ) | (
            ReceiptState::HandedToHost,
            ReceiptState::Landed { .. }
                | ReceiptState::NotSent { .. }
                | ReceiptState::OutcomeUnknown
        ) | (
            ReceiptState::OutcomeUnknown,
            ReceiptState::Landed {
                evidence: LandedEvidence::HostHistory { .. },
                ..
            } | ReceiptState::NotSent {
                reason: NotSentReason::HostExitedBeforeLanding
            }
        )
    );
    if !allowed {
        return Err(LedgerRefusal::InvalidTransition {
            from: receipt.state,
            to,
        }
        .into());
    }
    if let ReceiptState::Landed {
        via,
        evidence: LandedEvidence::EmulatedProviderCompletion { .. },
    } = &to
    {
        if *via != LandedVia::Emulated
            || receipt.request.class != DeliveryClass::Steer
            || load_emulated(tx, id)?.is_none()
        {
            return Err(LedgerRefusal::InvalidLandingEvidence.into());
        }
    }
    let resolution = receipt.state == ReceiptState::OutcomeUnknown;
    receipt.state = to;
    receipt.updated_at = now;
    let json = serde_json::to_string(&receipt)?;
    tx.execute(
        "UPDATE harness_delivery SET state = ?2, receipt = ?3 WHERE id = ?1",
        params![id.0, receipt.state.name(), json],
    )?;
    if receipt.state.has_callback() {
        let mut recipients = vec![CallbackRecipient::Core {
            effect_id: id.clone(),
        }];
        if let DeliveryCaller::Provider {
            provider,
            delivery_id,
            ..
        } = &receipt.request.caller
        {
            recipients.push(CallbackRecipient::Provider {
                provider: provider.clone(),
                delivery_id: delivery_id.clone(),
            });
        }
        for recipient in recipients {
            tx.execute(
                "INSERT INTO harness_outbox (recipient, receipt, resolution) VALUES (?1, ?2, ?3)",
                params![serde_json::to_string(&recipient)?, json, resolution],
            )?;
        }
    }
    Ok(receipt)
}

#[cfg(test)]
mod tests;
