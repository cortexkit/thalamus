//! A caller-provided leased SQLite store, immutable deliveries and their receipts.
//!
//! Schema versions 1 and 2 created `harness_outbox` and `harness_callback_refusal`, a
//! callback outbox drained to an outside receiver. Nothing receives those callbacks any
//! more, so the ledger neither writes nor reads them; the tables stay so that the
//! schema, and a rollback build that still reads them, are unchanged. A caller that
//! wants to follow receipt changes registers [`Ledger::on_receipt_change`].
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
/// The index of deliveries by the message each wrote (`harness_delivery_message`), so a
/// runner finds which of a window's messages a send wrote without reading every send of
/// the session. Its own namespace, so a build without it still opens the store.
pub const DELIVERY_MESSAGE_NAMESPACE: &str = "harness_delivery_message";
pub const DELIVERY_MESSAGE_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: "CREATE INDEX harness_delivery_message \
        ON harness_delivery(json_extract(receipt,'$.host_metadata.message_id'));",
}];
/// The index of deliveries handed to their host and not yet settled
/// (`harness_delivery_handed`), so a runner checks for one without reading every send of
/// the session. Its own namespace, like the message index.
pub const DELIVERY_HANDED_NAMESPACE: &str = "harness_delivery_handed";
pub const DELIVERY_HANDED_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: "CREATE INDEX harness_delivery_handed \
        ON harness_delivery(state) WHERE state = 'handed_to_host';",
}];
/// The pending work for landed receipt text conversion. An empty index makes checking
/// for legacy text cheap even when the ledger has years of landed receipts.
pub const DELIVERY_LANDED_TEXT_NAMESPACE: &str = "harness_delivery_landed_text";
pub const DELIVERY_LANDED_TEXT_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements:
        "CREATE INDEX harness_delivery_landed_text ON harness_delivery(id) \
        WHERE state = 'landed' AND json_extract(receipt,'$.request.text_sha256') IS NULL \
        AND json_type(receipt,'$.request.text') = 'text' AND receipt -> '$.request.text' <> '\"\"';",
}];
/// The late results tool providers report to this module (`harness_late_results`). A
/// provider keeps one feed of late results for each module that calls it, across every
/// session, and erases what the module acknowledges. So the module reads each provider's
/// feed with one cursor, stores every entry here before acknowledging, and each waiting
/// call or command reads its own entries from here. Its own namespace, so a build without
/// it still opens the store.
pub const LATE_RESULTS_NAMESPACE: &str = "harness_late_results";
pub const LATE_RESULTS_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements:
        "CREATE TABLE harness_late_result (provider TEXT NOT NULL, event_id TEXT NOT NULL, \
            call_key TEXT NOT NULL, entry TEXT NOT NULL, stored_at INTEGER NOT NULL, \
            PRIMARY KEY(provider, event_id));
        CREATE INDEX harness_late_result_call ON harness_late_result(provider, call_key);
        CREATE TABLE harness_late_cursor (provider TEXT PRIMARY KEY, cursor TEXT NOT NULL);",
}];
/// How long a stored late result waits for the call or command it belongs to: an hour,
/// the longest either waits (a person's command is cut off after an hour, and no tool
/// declares a longer reply limit). One nobody took in that time is dropped. Stored entries
/// aren't tied to a session, so this also bounds how long a late result outlives an
/// erased session.
pub const LATE_RESULT_KEPT_MS: u64 = 60 * 60 * 1000;

/// Drop `provider`'s stored late-results entries for `call_key` in the caller's
/// transaction, so a caller that records what it took from them commits both at once.
pub fn forget_late_in(
    connection: &Connection,
    provider: &str,
    call_key: &str,
) -> rusqlite::Result<usize> {
    connection.execute(
        "DELETE FROM harness_late_result WHERE provider = ?1 AND call_key = ?2",
        params![provider, call_key],
    )
}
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
    /// The caller's delivery id (ids the llm-runner assigns start with `llmr:`), or the
    /// module's own tracking id for a tool provider's delivery.
    pub delivery_id: DeliveryId,
    pub session: SessionId,
    pub class: DeliveryClass,
    pub origin: DeliveryOrigin,
    pub text: String,
    /// The exact UTF-8 text's digest, stored instead of the words after landing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text_sha256: Option<String>,
    /// The id of the plan template `text` was rendered from, if any. A host that stores
    /// template text in its own form (Pi stores it as an extension message) delivers it
    /// that way.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub template: Option<String>,
    pub caller: DeliveryCaller,
    pub hold_limit: Option<HoldLimit>,
    /// The model the run this delivery starts runs under, for a host that keeps a model
    /// on the session itself: it switches the session to this model before it posts the
    /// text, and a switch to the model already in effect changes nothing. `None` for a
    /// delivery that starts no run, and on a host that takes the model elsewhere.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<RunModel>,
}

/// Lowercase hex SHA-256 of the exact words, without whitespace or Unicode normalization.
pub fn delivery_text_sha256(text: &str) -> String {
    format!("{:x}", Sha256::digest(text.as_bytes()))
}

/// A model a run runs under: a provider's model, with the variant the provider offers
/// it in, if one was chosen.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunModel {
    pub provider: String,
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub variant: Option<String>,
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

/// Proof that a particular hand-over never forwarded the prompt to its host. Kept beside
/// an ordinary adapter refusal so older readers still understand the receipt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NotForwarded {
    pub cause: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked_by: Option<DeliveryId>,
}

pub mod not_forwarded_causes {
    pub const HOST_UNREACHABLE: &str = "host_unreachable";
    pub const NOT_FORWARDED: &str = "not_forwarded";
    pub const BLOCKED: &str = "blocked";
    pub const NOTHING_WRITTEN: &str = "nothing_written";
    pub const NO_STDIN: &str = "no_stdin";
}

/// A stored attachment could not be read before the prompt was handed over.
pub const ATTACHMENT_UNREADABLE: &str = "attachment_unreadable";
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
    /// Whether this state records how the handoff ended: landed, not sent, or unknown.
    pub fn reports_outcome(&self) -> bool {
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
    /// A retryable hand-over refusal, written only beside `NotSent(AdapterRefused)`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub not_forwarded: Option<NotForwarded>,
    /// A permanent refusal's run error code, instead of a retryable no-forward proof.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_error: Option<String>,
    /// The host's own words for that refusal, which the run's error message carries
    /// (for example which managed setting refused the launch). Absent when the code says
    /// all there is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_error_detail: Option<String>,
    /// The process handing prompts to the host acknowledged that the earlier input
    /// named by `blocked_by` is resolved. Its delivery may still have an unknown outcome.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub blocker_resolved: bool,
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
/// One committed receipt change, as [`Ledger::on_receipt_change`] reports it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReceiptChange {
    /// The state the receipt left.
    pub from: ReceiptState,
    /// The receipt as committed, in its new state.
    pub receipt: Receipt,
}
impl ReceiptChange {
    /// True when the change settles an earlier `outcome_unknown` with host evidence: a
    /// landing found in history, or a dead host whose history lacks the delivery.
    pub fn resolves_unknown(&self) -> bool {
        self.from == ReceiptState::OutcomeUnknown
    }
}
/// Called after each committed receipt change; see [`Ledger::on_receipt_change`].
pub type ReceiptListener = Arc<dyn Fn(&ReceiptChange) + Send + Sync>;

/// A receipt observer that may append durable work in the receipt's transaction.
/// Returning an error rolls back the receipt and the observer's writes together.
pub type ReceiptCommitHook =
    Arc<dyn Fn(&Transaction<'_>, &Receipt) -> rusqlite::Result<()> + Send + Sync>;

/// A receipt transition awaiting its caller-owned transaction's commit. Dropping
/// it publishes nothing, so a rolled-back transaction cannot wake a reader.
#[must_use = "publish after commit, or drop on rollback"]
pub struct ReceiptNotification {
    change: ReceiptChange,
    listener: Option<ReceiptListener>,
}
impl ReceiptNotification {
    /// Call only after the transaction has committed. Consuming the notification
    /// prevents a caller from publishing the same transition twice.
    pub fn publish(self) -> Receipt {
        if let Some(listener) = self.listener {
            listener(&self.change);
        }
        self.change.receipt
    }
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

/// Reads of delivery receipts that need neither a hold on the [`Ledger`] nor the store's
/// writer ([`Ledger::receipts`]). Each runs on one of the store's pooled read
/// connections and sees every receipt change committed before it began. A caller that
/// must act on a receipt without another change landing in between holds the ledger and
/// reads it there.
#[derive(Clone)]
pub struct Receipts {
    store: Arc<SqliteStore>,
}

impl Receipts {
    /// The receipt of delivery `id`, as [`Ledger::record`] reads it.
    pub fn record(&self, id: &DeliveryId) -> Result<Option<Receipt>> {
        receipt_record(&self.store, id)
    }

    /// Which of `message_ids` a landed receipt of `session` names as the host message it
    /// landed as, under host encoding `encoding`. Each is looked up through the index of
    /// deliveries by the message they wrote (`harness_delivery_message`), so the cost
    /// follows how many are asked about, not the session's history of receipts. Nothing
    /// for a session being moved to another holder, as [`Ledger::session_receipts`]
    /// answers.
    pub fn landed_messages(
        &self,
        session: &SessionId,
        encoding: &str,
        message_ids: &[String],
    ) -> Result<std::collections::BTreeSet<String>> {
        if message_ids.is_empty() {
            return Ok(Default::default());
        }
        read_committed(&self.store, |connection| {
            let moving: bool = connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM harness_agent_fence WHERE session = ?1 AND holder IS NOT NULL)",
                [&session.0],
                |r| r.get(0),
            )?;
            let mut landed = std::collections::BTreeSet::new();
            if moving {
                return Ok(landed);
            }
            let mut query = connection.prepare(
                "SELECT receipt FROM harness_delivery INDEXED BY harness_delivery_message \
                 WHERE json_extract(receipt, '$.host_metadata.message_id') = ?2 \
                 AND session = ?1 AND state = 'landed'",
            )?;
            for id in message_ids {
                let rows = query.query_map(params![session.0, id], |r| r.get::<_, String>(0))?;
                for row in rows {
                    let receipt: Receipt = serde_json::from_str(&row?)?;
                    if let Some(metadata) = receipt.host_metadata.filter(|m| m.encoding == encoding)
                    {
                        landed.insert(metadata.message_id.0);
                    }
                }
            }
            Ok(landed)
        })
    }
}

fn read_committed<T>(
    store: &SqliteStore,
    operation: impl FnOnce(&Connection) -> Result<T>,
) -> Result<T> {
    store.with_read(|connection| Ok(operation(connection)))?
}

/// The receipt of delivery `id`, or `None` when there is none or its session is being
/// moved to another holder.
fn receipt_record(store: &SqliteStore, id: &DeliveryId) -> Result<Option<Receipt>> {
    #[cfg(feature = "test-support")]
    crate::test_support::count_ledger_receipt_read();
    read_committed(store, |connection| {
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

/// Every mutation uses an immediate transaction. File selection, lease ownership, and
/// per-session host locks belong to the caller.
pub struct Ledger {
    pub(crate) store: Arc<SqliteStore>,
    default_hold_limit: HoldLimit,
    listener: Option<ReceiptListener>,
    receipt_commit_hook: Option<ReceiptCommitHook>,
    high_water: Option<Arc<thalamus_high_water::HighWater>>,
    /// A condition on a `harness_late_result` row under which it is kept past
    /// [`LATE_RESULT_KEPT_MS`] ([`Ledger::keep_late_results_while`]).
    late_kept_while: Option<&'static str>,
    #[cfg(feature = "test-support")]
    receipts_read: std::sync::atomic::AtomicUsize,
}
impl Ledger {
    /// Identify the shared store for the dispatcher's per-reference lock domain.
    pub fn agent_data_store(&self) -> &Arc<SqliteStore> {
        &self.store
    }
    /// Agent-data operations do not publish delivery receipts. Give them an
    /// independent handle so native/door I/O never holds the delivery mutex;
    /// receipt listeners remain ordered on the original handle. Checked
    /// reservations stay shared so event numbers for a session moved from
    /// another machine are still counted on the original store's clock.
    pub fn agent_data_handle(&self) -> Self {
        Self {
            store: self.store.clone(),
            default_hold_limit: self.default_hold_limit,
            listener: None,
            receipt_commit_hook: None,
            high_water: self.high_water.clone(),
            late_kept_while: self.late_kept_while,
            #[cfg(feature = "test-support")]
            receipts_read: Default::default(),
        }
    }
    /// Attach to the caller's store and record migration versions in `cortexkit_schema_version`,
    /// where deployment checks can detect schemas an older rollback build cannot open.
    pub fn open(store: Arc<SqliteStore>, default_hold_limit: HoldLimit) -> Result<Self> {
        for (namespace, migrations) in [
            (HARNESS_LEDGER_NAMESPACE, MIGRATIONS),
            (DELIVERY_MESSAGE_NAMESPACE, DELIVERY_MESSAGE_MIGRATIONS),
            (DELIVERY_HANDED_NAMESPACE, DELIVERY_HANDED_MIGRATIONS),
            (
                DELIVERY_LANDED_TEXT_NAMESPACE,
                DELIVERY_LANDED_TEXT_MIGRATIONS,
            ),
            (LATE_RESULTS_NAMESPACE, LATE_RESULTS_MIGRATIONS),
        ] {
            let outcome = store.migrate(namespace, migrations)?;
            if outcome.store_ahead() {
                return Err(LedgerRefusal::SchemaAhead {
                    recorded: outcome.recorded,
                    supported: outcome.chain_max,
                }
                .into());
            }
        }
        Ok(Self {
            store,
            default_hold_limit,
            listener: None,
            receipt_commit_hook: None,
            high_water: None,
            late_kept_while: None,
            #[cfg(feature = "test-support")]
            receipts_read: Default::default(),
        })
    }

    /// Keep every stored late result for which the SQL `condition` holds past
    /// [`LATE_RESULT_KEPT_MS`], however old it is. The condition is evaluated on the
    /// `harness_late_result` row being pruned, and may name the tables of the store's
    /// other owners: the runner keeps the late results of the calls it still waits on,
    /// whose waiters may be away for longer than an hour (the module was stopped).
    pub fn keep_late_results_while(&mut self, condition: &'static str) {
        self.late_kept_while = Some(condition);
    }

    /// Install the module's checked reservations before a sweep or adapter can write.
    pub fn with_high_water(mut self, handle: Arc<thalamus_high_water::HighWater>) -> Self {
        self.high_water = Some(handle);
        self
    }

    pub fn high_water(&self) -> Option<Arc<thalamus_high_water::HighWater>> {
        self.high_water.clone()
    }

    /// A session absent from a restored checkpoint table must not restart at zero.
    pub fn adapter_sequence_floor(&self) -> u64 {
        self.high_water
            .as_ref()
            .map_or(0, |h| h.floor(crate::high_water::SESSION_EVENT.name))
    }

    /// Version-one snapshots omit source checkpoints. A clock floor is best-effort
    /// recovery, not proof against skew or a prior clock-based jump. Reserve the
    /// chosen jump when the checkpoint is saved. A later snapshot must carry the
    /// source checkpoint to recover its exact sequence.
    pub fn adapter_sequence_floor_for(&self, session: &SessionId) -> Result<u64> {
        let moved = self.read(|conn| Ok(crate::high_water::is_moved(conn, &session.0)?))?;
        Ok(if moved {
            self.adapter_sequence_floor()
                .max(thalamus_high_water::now_ms())
        } else {
            self.adapter_sequence_floor()
        })
    }

    /// Imported records and adapter handles use different local ids. Resolve the
    /// snapshot's bind reference before loading a checkpoint or emitting an event,
    /// not only when the manager later registers the returned handle.
    pub fn prepare_adapter_session(
        &self,
        session: &crate::SessionHandle,
        harness: &crate::HarnessIdentity,
        project_root: Option<&str>,
    ) -> Result<()> {
        // Without a root, conservatively match any imported record for this native
        // identity. A reused native id may skip event numbers, which the bus contract
        // permits; missing a match could repeat ids and silently drop events. Tag
        // rendering still checks the exact bind reference, never this broader alias.
        let records = if let Some(root) = project_root {
            vec![crate::agent_data::SessionRecord {
                harness: *harness,
                native_id: session.native_id.clone(),
                project_root: root.into(),
                lane: String::new(),
            }]
        } else {
            self.agent_session_records()?
                .into_iter()
                .filter(|record| {
                    record.harness == *harness && record.native_id == session.native_id
                })
                .collect()
        };
        self.fenced(|tx| {
            for reference in records
                .iter()
                .filter_map(crate::agent_data::SessionRecord::reference)
            {
                if crate::high_water::is_moved_reference(tx, &reference.r#ref)? {
                    crate::high_water::mark_moved(tx, &session.id.0)?;
                    break;
                }
            }
            Ok(())
        })
    }

    /// Call `listener` with every receipt change this ledger commits, after the commit,
    /// in commit order. It replaces any listener registered before. The listener runs
    /// on the writing thread while the caller still holds the ledger, so it must be
    /// quick and must not call back into the ledger.
    ///
    /// A change committed while no listener is registered, or before a crash, is never
    /// reported; a listener that must not miss one reads the receipts it cares about
    /// with [`Ledger::record`] when it starts.
    pub fn on_receipt_change(&mut self, listener: ReceiptListener) {
        self.listener = Some(listener);
    }

    /// Replace the optional transactional receipt observer. It runs on the writing
    /// thread after a state transition, before commit, including caller-owned writes.
    /// It must use only the supplied transaction: no bus I/O or ledger re-entry.
    /// Without an observer, ledger behavior and storage are unchanged.
    pub fn before_receipt_commit(&mut self, hook: ReceiptCommitHook) {
        self.receipt_commit_hook = Some(hook);
    }

    fn transition_in(
        &self,
        tx: &Transaction<'_>,
        id: &DeliveryId,
        to: ReceiptState,
        now: Timestamp,
    ) -> Result<ReceiptChange> {
        self.observe_in(tx, transition_in(tx, id, to, now)?)
    }

    fn observe_in(&self, tx: &Transaction<'_>, change: ReceiptChange) -> Result<ReceiptChange> {
        if let Some(hook) = &self.receipt_commit_hook {
            hook(tx, &change.receipt)?;
        }
        Ok(change)
    }

    fn report(&self, changes: &[ReceiptChange]) {
        if let Some(listener) = &self.listener {
            changes.iter().for_each(|change| listener(change));
        }
    }

    /// A read of committed ledger state on one of the store's pooled read connections, so
    /// it neither waits behind the store's single writer nor holds it up. Every ledger
    /// write commits before it returns, so a read sees every one made before it began.
    pub(crate) fn read<T>(&self, operation: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        read_committed(&self.store, operation)
    }

    /// A handle that reads delivery receipts without this ledger: it needs neither the
    /// caller's exclusive hold on the ledger nor the store's writer.
    pub fn receipts(&self) -> Receipts {
        Receipts {
            store: self.store.clone(),
        }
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
        receipt_record(&self.store, id)
    }

    pub fn accept(&mut self, request: DeliveryRequest, now: Timestamp) -> Result<Admission> {
        self.fenced(|tx| self.accept_in_transaction(tx, request, now))
    }

    /// Accept alongside a caller-owned fenced write to this ledger's store. This lets
    /// a runner retire a delivery before a delayed adapter first records it, atomically
    /// with the send's ending. Acceptance keeps the same identity checks as `accept`.
    pub fn accept_in_transaction(
        &self,
        tx: &Transaction<'_>,
        mut request: DeliveryRequest,
        now: Timestamp,
    ) -> Result<Admission> {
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
            let same_text = match existing.request.text_sha256.as_deref() {
                Some(digest) => digest == delivery_text_sha256(&request.text),
                None => existing.request.text == request.text,
            };
            if !same_text {
                return Err(LedgerRefusal::DeliveryIdTextMismatch.into());
            }
            // A retry cannot retarget an id or change its origin, caller, or hold policy.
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
        // The digest is ledger evidence, not part of an incoming request.
        request.text_sha256 = None;
        let receipt = Receipt {
            request,
            state: ReceiptState::Accepted,
            accepted_at: now,
            updated_at: now,
            hold_deadline: Timestamp(deadline),
            host_metadata: None,
            not_forwarded: None,
            run_error: None,
            run_error_detail: None,
            blocker_resolved: false,
        };
        tx.execute("INSERT INTO harness_delivery (id, session, state, receipt, caller_namespace, caller_id) VALUES (?1, ?2, 'accepted', ?3, ?4, ?5)", params![receipt.request.delivery_id.0, receipt.request.session.0, serde_json::to_string(&receipt)?, namespace, caller_id])?;
        Ok(Admission {
            receipt,
            created: true,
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
            rows.map(|row| self.decode_session_receipt(row)).collect()
        })
    }

    /// Delivery identities in acceptance order, without decoding their requests.
    pub fn session_delivery_ids(&self, session: &SessionId) -> Result<Vec<DeliveryId>> {
        self.read(|connection| {
            let mut query = connection.prepare(
                "SELECT id FROM harness_delivery WHERE session=?1 AND NOT EXISTS \
                 (SELECT 1 FROM harness_agent_fence WHERE session=?1 AND holder IS NOT NULL) ORDER BY rowid",
            )?;
            let rows = query.query_map([&session.0], |row| row.get(0).map(DeliveryId))?;
            Ok(rows.collect::<rusqlite::Result<_>>()?)
        })
    }

    /// Find the delivery whose bound message is `message`, including unsettled handoffs.
    /// An ambiguous message in this session does not identify a delivery.
    pub fn unique_delivery_for_message(
        &self,
        session: &SessionId,
        message: &str,
    ) -> Result<Option<DeliveryId>> {
        self.read(|connection| {
            let mut query = connection.prepare(
                "SELECT id FROM harness_delivery INDEXED BY harness_delivery_message \
                 WHERE json_extract(receipt,'$.host_metadata.message_id')=?2 AND session=?1 \
                 AND NOT EXISTS (SELECT 1 FROM harness_agent_fence WHERE session=?1 AND holder IS NOT NULL) LIMIT 2",
            )?;
            let mut rows = query.query(params![session.0, message])?;
            let Some(first) = rows.next()?.map(|row| row.get(0).map(DeliveryId)).transpose()? else {
                return Ok(None);
            };
            Ok(rows.next()?.is_none().then_some(first))
        })
    }

    /// Read only unsettled hand-offs for this session, in acceptance order. The
    /// `harness_delivery_handed` index lets SQLite skip terminal receipts.
    pub fn handed_session_receipts(&self, session: &SessionId) -> Result<Vec<Receipt>> {
        self.read(|connection| {
            let mut query = connection.prepare(
                "SELECT receipt FROM harness_delivery WHERE state = 'handed_to_host' AND session = ?1 \
                 AND NOT EXISTS (SELECT 1 FROM harness_agent_fence WHERE session=?1 AND holder IS NOT NULL) ORDER BY rowid",
            )?;
            let rows = query.query_map([&session.0], |r| r.get::<_, String>(0))?;
            rows.map(|row| self.decode_session_receipt(row)).collect()
        })
    }

    fn decode_session_receipt(&self, row: rusqlite::Result<String>) -> Result<Receipt> {
        #[cfg(feature = "test-support")]
        self.receipts_read
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(serde_json::from_str(&row?)?)
    }

    #[cfg(feature = "test-support")]
    pub fn session_receipts_read(&self) -> usize {
        self.receipts_read
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Where this module last read `provider`'s late-results feed (its opaque cursor, as
    /// JSON), or `None` before the first read.
    pub fn late_cursor(&self, provider: &str) -> Result<Option<String>> {
        self.read(|connection| {
            Ok(connection
                .query_row(
                    "SELECT cursor FROM harness_late_cursor WHERE provider = ?1",
                    [provider],
                    |r| r.get(0),
                )
                .optional()?)
        })
    }

    /// Store one page of `provider`'s late-results feed and the cursor after it, in one
    /// transaction, so the page can then be acknowledged: every entry is kept until the
    /// call or command it belongs to reads it. `entries` are `(event_id, call_key, entry
    /// JSON)`; an entry already stored is kept as it was. Entries stored longer than
    /// [`LATE_RESULT_KEPT_MS`] before `now_ms` are dropped, except the ones
    /// [`Ledger::keep_late_results_while`] keeps.
    pub fn store_late_page(
        &mut self,
        provider: &str,
        entries: &[(String, String, String)],
        cursor: &str,
        now_ms: u64,
    ) -> Result<()> {
        self.fenced(|tx| {
            for (event, call_key, entry) in entries {
                tx.execute(
                    "INSERT OR IGNORE INTO harness_late_result VALUES (?1, ?2, ?3, ?4, ?5)",
                    params![provider, event, call_key, entry, now_ms as i64],
                )?;
            }
            tx.execute(
                "INSERT INTO harness_late_cursor VALUES (?1, ?2) \
                 ON CONFLICT(provider) DO UPDATE SET cursor = excluded.cursor",
                params![provider, cursor],
            )?;
            let prune = match self.late_kept_while {
                Some(kept) => format!(
                    "DELETE FROM harness_late_result WHERE provider = ?1 AND stored_at < ?2 \
                     AND NOT ({kept})"
                ),
                None => "DELETE FROM harness_late_result WHERE provider = ?1 AND stored_at < ?2"
                    .to_owned(),
            };
            tx.execute(
                &prune,
                params![provider, now_ms.saturating_sub(LATE_RESULT_KEPT_MS) as i64],
            )?;
            Ok(())
        })
    }

    /// The stored late-results entries for `call_key` from `provider`, as JSON, in the
    /// order they were stored.
    pub fn late_entries(&self, provider: &str, call_key: &str) -> Result<Vec<String>> {
        self.read(|connection| {
            let mut query = connection.prepare(
                "SELECT entry FROM harness_late_result WHERE provider = ?1 AND call_key = ?2 \
                 ORDER BY rowid",
            )?;
            let rows = query.query_map([provider, call_key], |r| r.get::<_, String>(0))?;
            Ok(rows.collect::<std::result::Result<Vec<_>, _>>()?)
        })
    }

    /// Drop `provider`'s stored entries for `call_key`, once its call or command has
    /// taken what it needs.
    pub fn forget_late(&mut self, provider: &str, call_key: &str) -> Result<()> {
        self.fenced(|tx| {
            forget_late_in(tx, provider, call_key)?;
            Ok(())
        })
    }

    /// Retain adapter event sequences and active-turn state across restarts. Checkpoints
    /// do not replace delivery receipts.
    pub fn adapter_checkpoint<T: serde::de::DeserializeOwned>(
        &self,
        adapter: &str,
        session: &SessionId,
    ) -> Result<Option<T>> {
        self.fenced(|tx| {
            let json: Option<String> = tx.query_row("SELECT checkpoint FROM harness_adapter_checkpoint WHERE adapter = ?1 AND session = ?2", params![adapter, session.0], |r| r.get(0)).optional()?;
            let Some(mut json) = json else { return Ok(None); };
            if let Some(handle) = &self.high_water {
                if crate::high_water::is_moved(tx, &session.0)? {
                    crate::agent_data::writable(tx, session)?;
                    let mut value: serde_json::Value = serde_json::from_str(&json)?;
                    if let Some(old) = value.get("sequence").and_then(serde_json::Value::as_u64) {
                        let next = old.max(handle.floor(crate::high_water::SESSION_EVENT.name)).max(thalamus_high_water::now_ms());
                        handle.admit(tx, crate::high_water::SESSION_EVENT.name, next - old)
                            .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
                        value["sequence"] = next.into();
                        json = value.to_string();
                        tx.execute("UPDATE harness_adapter_checkpoint SET checkpoint=?3 WHERE adapter=?1 AND session=?2", params![adapter,session.0,json])?;
                    }
                }
            }
            Ok(Some(serde_json::from_str(&json)?))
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
            if let Some(handle) = &self.high_water {
                let value = serde_json::to_value(checkpoint)?;
                if let Some(next) = value.get("sequence").and_then(serde_json::Value::as_u64) {
                    let old = tx.query_row("SELECT COALESCE(json_extract(checkpoint,'$.sequence'),0) FROM harness_adapter_checkpoint WHERE adapter=?1 AND session=?2", params![adapter,session.0], |r| {
                        let sequence: i64 = r.get(0)?;
                        u64::try_from(sequence).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(0, sequence))
                    }).optional()?.unwrap_or(handle.floor(crate::high_water::SESSION_EVENT.name));
                    let count = next.checked_sub(old).ok_or(rusqlite::Error::InvalidQuery)?;
                    handle.admit(tx, crate::high_water::SESSION_EVENT.name, count)
                        .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
                }
            }
            tx.execute("INSERT INTO harness_adapter_checkpoint VALUES (?1, ?2, ?3) ON CONFLICT(adapter, session) DO UPDATE SET checkpoint = excluded.checkpoint", params![adapter, session.0, serde_json::to_string(checkpoint)?])?;
            Ok(())
        })
    }

    /// Refusals roll back without changing the stored record.
    pub fn transition(
        &mut self,
        id: &DeliveryId,
        to: ReceiptState,
        now: Timestamp,
    ) -> Result<Receipt> {
        let change = self.fenced(|tx| self.transition_in(tx, id, to, now))?;
        self.report(std::slice::from_ref(&change));
        Ok(change.receipt)
    }

    /// Record the adapter's refusal and its no-forward proof in the same write. A late
    /// answer cannot replace uncertainty or a landing already recorded for this delivery.
    pub fn refuse_not_forwarded(
        &mut self,
        id: &DeliveryId,
        refusal: DeliverError,
        proof: NotForwarded,
        now: Timestamp,
    ) -> Result<Receipt> {
        let to = ReceiptState::NotSent {
            reason: NotSentReason::AdapterRefused { refusal },
        };
        let change = self.fenced(|tx| {
            self.observe_in(
                tx,
                transition_with_proof_in(tx, id, to, now, Some(proof), None)?,
            )
        })?;
        self.report(std::slice::from_ref(&change));
        Ok(change.receipt)
    }

    /// Record a permanent refusal and the run's error code together, so recovery ends
    /// the run with the same error even when the adapter's original answer was lost.
    pub fn refuse_for_good(
        &mut self,
        id: &DeliveryId,
        refusal: DeliverError,
        code: &str,
        detail: Option<&str>,
        now: Timestamp,
    ) -> Result<Receipt> {
        let to = ReceiptState::NotSent {
            reason: NotSentReason::AdapterRefused { refusal },
        };
        let change = self.fenced(|tx| {
            self.observe_in(
                tx,
                transition_with_proof_in(
                    tx,
                    id,
                    to,
                    now,
                    None,
                    Some((code.to_owned(), detail.map(str::to_owned))),
                )?,
            )
        })?;
        self.report(std::slice::from_ref(&change));
        Ok(change.receipt)
    }

    /// Release deliveries refused behind `blocker` only after the process handing prompts
    /// to the host acknowledged that the earlier input operation is resolved. Store that
    /// fact on every blocked receipt so a module restart need not guess its outcome.
    pub fn resolve_blocked_by(
        &mut self,
        blocker: &DeliveryId,
        now: Timestamp,
    ) -> Result<Vec<Receipt>> {
        let changes = self.fenced(|tx| {
            let mut statement = tx.prepare("SELECT receipt FROM harness_delivery WHERE state = 'not_sent' AND json_extract(receipt, '$.not_forwarded.blocked_by') = ?1")?;
            let rows = statement.query_map([&blocker.0], |row| row.get::<_, String>(0))?;
            let mut changes = Vec::new();
            for row in rows {
                let mut receipt: Receipt = serde_json::from_str(&row?)?;
                if receipt.blocker_resolved || !matches!(receipt.state, ReceiptState::NotSent { reason: NotSentReason::AdapterRefused { .. } }) || receipt.not_forwarded.as_ref().is_none_or(|proof| proof.cause != not_forwarded_causes::BLOCKED) {
                    continue;
                }
                crate::agent_data::writable(tx, &receipt.request.session)?;
                receipt.blocker_resolved = true;
                receipt.updated_at = now;
                tx.execute("UPDATE harness_delivery SET receipt = ?2 WHERE id = ?1", params![receipt.request.delivery_id.0, serde_json::to_string(&receipt)?])?;
                changes.push(ReceiptChange { from: receipt.state.clone(), receipt });
            }
            Ok(changes)
        })?;
        self.report(&changes);
        Ok(changes.into_iter().map(|change| change.receipt).collect())
    }

    /// Transition a receipt alongside another write. Open the transaction with
    /// this ledger's store's `with_conn_fenced`, which refuses writes after another
    /// process takes ownership of the store. Publish the returned notification
    /// only after commit; on rollback drop it without publishing.
    pub fn transition_in_transaction(
        &self,
        tx: &Transaction<'_>,
        id: &DeliveryId,
        to: ReceiptState,
        now: Timestamp,
    ) -> Result<ReceiptNotification> {
        Ok(ReceiptNotification {
            change: self.transition_in(tx, id, to, now)?,
            listener: self.listener.clone(),
        })
    }

    /// [`Ledger::refuse_not_forwarded`] alongside another write, opened as for
    /// [`Ledger::transition_in_transaction`]: the receipt's refusal and its no-forward
    /// proof commit or roll back with the caller's own changes. Publish the returned
    /// notification only after commit.
    pub fn refuse_not_forwarded_in_transaction(
        &self,
        tx: &Transaction<'_>,
        id: &DeliveryId,
        refusal: DeliverError,
        proof: NotForwarded,
        now: Timestamp,
    ) -> Result<ReceiptNotification> {
        let to = ReceiptState::NotSent {
            reason: NotSentReason::AdapterRefused { refusal },
        };
        Ok(ReceiptNotification {
            change: self.observe_in(
                tx,
                transition_with_proof_in(tx, id, to, now, Some(proof), None)?,
            )?,
            listener: self.listener.clone(),
        })
    }

    /// The receipt of delivery `id` as the caller's open transaction `tx` sees it, so a
    /// write that ends a send can check, in that same write, what the ledger holds for it.
    pub fn record_in_transaction(tx: &Transaction<'_>, id: &DeliveryId) -> Result<Option<Receipt>> {
        load_receipt(tx, id)
    }

    /// Record a landing on a host that names the stored message only after writing it,
    /// such as a person-started Pi head: the message id is bound and the receipt moves
    /// from handed-to-host to landed in one transaction. Hosts that choose the id before
    /// writing bind it with [`Ledger::bind_host_metadata`] instead. Repeating the same
    /// landing returns the stored receipt; a different message id is refused.
    pub fn land_named(
        &mut self,
        id: &DeliveryId,
        metadata: HostDeliveryMetadata,
        now: Timestamp,
    ) -> Result<Receipt> {
        let change = self.fenced(|tx| {
            let mut receipt = load_receipt(tx, id)?.ok_or(LedgerRefusal::NotFound)?;
            if let Some(existing) = &receipt.host_metadata {
                if existing != &metadata {
                    return Err(LedgerRefusal::DeliveryIdMetadataMismatch.into());
                }
                if matches!(receipt.state, ReceiptState::Landed { .. }) {
                    return Ok(None);
                }
            }
            crate::agent_data::writable(tx, &receipt.request.session)?;
            if receipt.state != ReceiptState::HandedToHost {
                return Err(LedgerRefusal::InvalidTransition {
                    from: receipt.state,
                    to: ReceiptState::Landed {
                        via: LandedVia::Native,
                        evidence: LandedEvidence::HostHistory {
                            message_id: metadata.message_id,
                        },
                    },
                }
                .into());
            }
            let message_id = metadata.message_id.clone();
            receipt.host_metadata = Some(metadata);
            tx.execute(
                "UPDATE harness_delivery SET receipt = ?2 WHERE id = ?1",
                params![id.0, serde_json::to_string(&receipt)?],
            )?;
            self.transition_in(
                tx,
                id,
                ReceiptState::Landed {
                    via: LandedVia::Native,
                    evidence: LandedEvidence::HostHistory { message_id },
                },
                now,
            )
            .map(Some)
        })?;
        match change {
            Some(change) => {
                self.report(std::slice::from_ref(&change));
                Ok(change.receipt)
            }
            None => self
                .record(id)?
                .ok_or_else(|| LedgerRefusal::NotFound.into()),
        }
    }

    /// Only accepted deliveries are held; expiry never relabels a delivery already in flight.
    pub fn expire_held(&mut self, now: Timestamp) -> Result<Vec<Receipt>> {
        let expired = self.fenced(|tx| {
            let held = receipts_in(tx, "accepted")?;
            let mut expired = Vec::new();
            for receipt in held {
                if crate::agent_data::writable(tx, &receipt.request.session).is_ok()
                    && now.0 > receipt.hold_deadline.0
                {
                    expired.push(self.transition_in(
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
        })?;
        self.report(&expired);
        Ok(expired.into_iter().map(|change| change.receipt).collect())
    }

    /// This sweep records uncertainty, never returning deliveries for another send.
    pub fn restart_sweep(&mut self, now: Timestamp) -> Result<Vec<Receipt>> {
        self.restart_sweep_except(now, |_| false)
    }

    /// [`Self::restart_sweep`] for every in-flight delivery but those `kept` names, which
    /// stay `handed_to_host`: a delivery handed to a host that outlives the module's
    /// restart settles from that host's own evidence instead.
    pub fn restart_sweep_except(
        &mut self,
        now: Timestamp,
        kept: impl Fn(&Receipt) -> bool,
    ) -> Result<Vec<Receipt>> {
        let swept = self.fenced(|tx| {
            let in_flight = receipts_in(tx, "handed_to_host")?;
            let mut swept = Vec::new();
            for receipt in in_flight.into_iter().filter(|receipt| !kept(receipt)) {
                swept.push(self.transition_in(
                    tx,
                    &receipt.request.delivery_id,
                    ReceiptState::OutcomeUnknown,
                    now,
                )?);
            }
            Ok(swept)
        })?;
        self.report(&swept);
        Ok(swept.into_iter().map(|change| change.receipt).collect())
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
    /// Steers whose host anchor was reverted disappear; receipts remain durable.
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
) -> Result<ReceiptChange> {
    transition_with_proof_in(tx, id, to, now, None, None)
}

fn transition_with_proof_in(
    tx: &Transaction<'_>,
    id: &DeliveryId,
    to: ReceiptState,
    now: Timestamp,
    proof: Option<NotForwarded>,
    run_error: Option<(String, Option<String>)>,
) -> Result<ReceiptChange> {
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
    let from = std::mem::replace(&mut receipt.state, to);
    receipt.not_forwarded = proof;
    let (run_error, run_error_detail) = run_error.unzip();
    receipt.run_error = run_error;
    receipt.run_error_detail = run_error_detail.flatten();
    receipt.updated_at = now;
    tx.execute(
        "UPDATE harness_delivery SET state = ?2, receipt = ?3 WHERE id = ?1",
        params![id.0, receipt.state.name(), serde_json::to_string(&receipt)?],
    )?;
    Ok(ReceiptChange { from, receipt })
}

#[cfg(test)]
mod tests;
