//! Immutable native ingest and publication write-ahead state for Claude Code.
//!
//! The native codec supplies normalized ingest bytes and original wire provenance;
//! rendered tags, replacements and cache markers must never enter this ledger as
//! ingest. Identity is message-local, not a hash of the preceding rendered array.
//! A resolved MID epoch and project define a lineage. Existing MID classification
//! and the descent hop log remain authoritative; this store never retires a hop.
//!
//! Keep the actor closure open through provider response-header admission. SQLite
//! transactions protect durable edits, while the actor permit protects the ordering
//! of RPCs and sends between those edits. Pending hooks retain their original request
//! fence so recovery can fetch Magic Context's committed answer instead of allocating
//! tags again. Magic Context (MC) is the external step-transform provider.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex};

use cortexkit_store::{Migration, SqliteStore, StoreError};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[path = "cc_step_state/source.rs"]
mod source;
#[path = "cc_step_state/store.rs"]
mod store;
pub use source::same_source;
#[cfg(test)]
#[path = "cc_step_state/tests.rs"]
mod tests;

pub const NAMESPACE: &str = "cc_step_state";
pub const MIGRATIONS: &[Migration] = &[
    Migration {
        version: 1,
        // One lineage row makes source admission, hook freezing and publication intent
        // atomic. A separate namespace lets the previous binary still open its legacy
        // MID, deferred-command and descent tables without seeing newer chain versions.
        statements: "CREATE TABLE cc_step_lineage (
        lineage_id TEXT PRIMARY KEY,
        state_json TEXT NOT NULL
    );",
    },
    Migration {
        version: 2,
        // Which step lineage a conversation key currently serves. A history edit that
        // the MID store keeps under one conversation key (a trailing edit) cannot rewrite
        // immutable ingest, so the key is pointed at a fresh lineage instead; this row
        // persists that mapping across restarts.
        statements: "CREATE TABLE cc_step_head (
        conversation_key TEXT PRIMARY KEY,
        state_json TEXT NOT NULL
    );",
    },
    Migration {
        version: 3,
        // One row per source message, hook record and publication. With everything in
        // the lineage row, each edit rewrote the whole conversation: 211 ms per admitted
        // message at 3,000 messages on an M-series Mac. The lineage row keeps only the
        // scope, the ordinal high-water mark and the delivery state; every edit still
        // runs in one transaction under the lineage actor.
        statements: "CREATE TABLE cc_step_source (
        lineage_id TEXT NOT NULL,
        ordinal INTEGER NOT NULL,
        mid TEXT NOT NULL,
        ingest BLOB NOT NULL,
        provenance BLOB NOT NULL,
        PRIMARY KEY (lineage_id, ordinal)
    );
    CREATE UNIQUE INDEX cc_step_source_mid ON cc_step_source (lineage_id, mid);
    CREATE TABLE cc_step_record (
        lineage_id TEXT NOT NULL,
        source_mid TEXT NOT NULL,
        request_id TEXT NOT NULL,
        record_json TEXT NOT NULL,
        PRIMARY KEY (lineage_id, source_mid)
    );
    CREATE UNIQUE INDEX cc_step_record_request ON cc_step_record (lineage_id, request_id);
    CREATE TABLE cc_step_publication (
        lineage_id TEXT NOT NULL,
        request_id TEXT NOT NULL,
        publication_json TEXT NOT NULL,
        envelope BLOB NOT NULL,
        PRIMARY KEY (lineage_id, request_id)
    );",
    },
    Migration {
        version: 4,
        // Dispatch changes only metadata. Keeping the envelope in another row avoids
        // rewriting its overflow pages when the publication is marked dispatched.
        statements: "ALTER TABLE cc_step_publication RENAME TO cc_step_publication_old;
        CREATE TABLE cc_step_publication (
            lineage_id TEXT NOT NULL,
            request_id TEXT NOT NULL,
            publication_json TEXT NOT NULL,
            PRIMARY KEY (lineage_id, request_id)
        );
        INSERT INTO cc_step_publication SELECT lineage_id, request_id, publication_json
            FROM cc_step_publication_old;
        CREATE TABLE cc_step_envelope (
            lineage_id TEXT NOT NULL,
            request_id TEXT NOT NULL,
            envelope BLOB NOT NULL,
            PRIMARY KEY (lineage_id, request_id),
            FOREIGN KEY (lineage_id, request_id)
                REFERENCES cc_step_publication (lineage_id, request_id) ON DELETE CASCADE
        );
        INSERT INTO cc_step_envelope SELECT lineage_id, request_id, envelope
            FROM cc_step_publication_old;
        DROP TABLE cc_step_publication_old;",
    },
    Migration {
        version: 5,
        // Older complete provider-request blobs remain readable. New requests are
        // reconstructed by joining immutable source ranges and hash-addressed chunks
        // for shared tools, system text, guidance and replacement-view fragments.
        statements: "CREATE TABLE cc_step_recipe (
            lineage_id TEXT NOT NULL,
            request_id TEXT NOT NULL,
            recipe_json TEXT NOT NULL,
            PRIMARY KEY (lineage_id, request_id),
            FOREIGN KEY (lineage_id, request_id)
                REFERENCES cc_step_publication (lineage_id, request_id) ON DELETE CASCADE
        );
        CREATE TABLE cc_step_asset (digest TEXT PRIMARY KEY, bytes BLOB NOT NULL);
        CREATE TABLE cc_step_asset_ref (
            lineage_id TEXT NOT NULL,
            request_id TEXT NOT NULL,
            digest TEXT NOT NULL REFERENCES cc_step_asset (digest),
            PRIMARY KEY (lineage_id, request_id, digest),
            FOREIGN KEY (lineage_id, request_id)
                REFERENCES cc_step_recipe (lineage_id, request_id) ON DELETE CASCADE
        );",
    },
    Migration {
        version: 6,
        // The counter outlives completion retention, so a restart cannot reuse a
        // dispatch sequence that belonged to a pruned side request.
        statements: "CREATE TABLE cc_step_service (
            lineage_id TEXT PRIMARY KEY,
            served_through_ordinal INTEGER,
            next_dispatch_seq INTEGER NOT NULL
        );
        CREATE TABLE cc_step_completion (
            lineage_id TEXT NOT NULL,
            request_id TEXT NOT NULL,
            dispatch_seq INTEGER NOT NULL,
            boot_id TEXT NOT NULL,
            carried_through INTEGER NOT NULL,
            state TEXT NOT NULL CHECK (state IN ('opened', 'clean', 'unclean')),
            failed_before_headers INTEGER NOT NULL CHECK (failed_before_headers IN (0, 1)),
            reconciled INTEGER NOT NULL CHECK (reconciled IN (0, 1)),
            PRIMARY KEY (lineage_id, request_id),
            UNIQUE (lineage_id, dispatch_seq)
        );",
    },
    Migration {
        version: 7,
        // Admission times describe durable history, not the time a read or retry
        // happened. Existing rows remain unknown rather than inventing a timestamp.
        statements: "ALTER TABLE cc_step_source ADD COLUMN admitted_at_ms INTEGER;
        ALTER TABLE cc_step_lineage ADD COLUMN updated_at_ms INTEGER;",
    },
    Migration {
        version: 8,
        statements: "ALTER TABLE cc_step_completion ADD COLUMN updates_served INTEGER NOT NULL DEFAULT 1 CHECK (updates_served IN (0,1));",
    },
];

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Scope {
    pub project: String,
    /// The resolved conversation key includes the subagent identity, when present.
    pub conversation_key: String,
    pub epoch: u64,
}

impl Scope {
    pub fn lineage_id(&self) -> String {
        format!(
            "ccl-{}",
            digest_fields(&[
                self.project.as_bytes(),
                self.conversation_key.as_bytes(),
                &self.epoch.to_be_bytes(),
            ])
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceMessage {
    pub mid: String,
    pub ordinal: u64,
    pub ingest: Vec<u8>,
    /// First-seen raw native bytes, retained even when an equivalent render returns.
    pub provenance: Vec<u8>,
}

impl SourceMessage {
    /// Allocate using a durable ordinal, never an index renumbered after a cut.
    /// Equal content at different ordinals represents two distinct occurrences.
    pub fn native(ordinal: u64, ingest: Vec<u8>, provenance: Vec<u8>) -> Self {
        let mid = format!("ccs-{}", digest_fields(&[&ordinal.to_be_bytes(), &ingest]));
        Self {
            mid,
            ordinal,
            ingest,
            provenance,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Admission {
    pub source: SourceMessage,
    /// Only a first admission is new ingest; returning messages are replay evidence.
    pub newly_admitted: bool,
}

/// Import evidence must be calculated from the original message with the legacy
/// codec, not copied from a pin or from a tagged render. The native codec separately
/// supplies `source.ingest`; the two normalization schemes are deliberately distinct.
#[derive(Debug, Clone)]
pub struct ImportMessage {
    pub source: SourceMessage,
    pub legacy_identity_fp: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ViewGeneration {
    pub compaction_id: String,
    pub version: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepFence {
    pub request_id: String,
    pub source_mid: String,
    pub input_digest: String,
    pub declaration_generation: String,
    pub view: ViewGeneration,
    /// Ordered subject parts for one whole message, including tool-use IDs.
    pub parts: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubjectOutcome {
    pub part: String,
    pub operations: Vec<u8>,
    pub tags: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MessageOutcome {
    Applied(Vec<SubjectOutcome>),
    /// Unavailability covers the whole message, never just its failing subject.
    Unavailable {
        reason: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FrozenAnswer {
    /// Preserve the provider's exact answer bytes, without parse/serialize replay.
    pub wire: Vec<u8>,
    pub outcome: MessageOutcome,
}

/// Exact upstream message bytes, without transport metadata such as cache markers,
/// retained so retries and later turns send the same message.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServedMessage {
    /// Store UTF-8 as text so whole messages do not expand into JSON number arrays.
    pub bytes: String,
    pub digest: String,
}

impl ServedMessage {
    pub fn new(source_mid: &str, bytes: String) -> Self {
        let digest = Self::digest_for(source_mid, bytes.as_bytes());
        Self { bytes, digest }
    }

    /// Length-prefix both fields so moving bytes between the MID and message cannot
    /// preserve the digest. Source identity itself still uses only original ingest.
    pub fn digest_for(source_mid: &str, bytes: &[u8]) -> String {
        digest_fields(&[source_mid.as_bytes(), bytes])
    }
}

fn legacy_step_format() -> u32 {
    1
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepRecord {
    /// When the format field is absent, replay operations as before rather than
    /// replaying stored served bytes.
    #[serde(default = "legacy_step_format")]
    pub format: u32,
    pub fence: StepFence,
    pub answer: Option<FrozenAnswer>,
    #[serde(default)]
    pub served: Option<ServedMessage>,
    /// Whether this message's undelivered subjects have already been queued for
    /// reporting. Several failed sends must not report the same message again.
    #[serde(default)]
    pub reported: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicationIntent {
    pub request_id: String,
    pub input_digest: String,
    pub view: ViewGeneration,
    pub source_mids: Vec<String>,
    pub final_messages_digest: String,
    /// Exact finalized provider envelope, after marker and guidance composition.
    pub envelope: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum DispatchState {
    Prepared,
    Dispatched,
    Terminal(Vec<u8>),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Publication {
    pub intent: PublicationIntent,
    pub envelope_digest: String,
    pub answer_digests: Vec<String>,
    pub dispatch: DispatchState,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CompletionState {
    Opened,
    Clean,
    Unclean,
}

/// A provider send, independent of request observation stamps and publications.
/// Response headers alone cannot prove that the full response was delivered
/// successfully; only a terminal outcome can supply that evidence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Completion {
    pub request_id: String,
    pub dispatch_seq: u64,
    pub boot_id: String,
    pub carried_through: u64,
    pub state: CompletionState,
    pub failed_before_headers: bool,
    pub reconciled: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompletionOutcome {
    Clean,
    Unclean { failed_before_headers: bool },
}

/// This row is never pruned, even when no completion rows remain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServiceState {
    pub served_through_ordinal: Option<u64>,
    pub next_dispatch_seq: u64,
}

impl Default for ServiceState {
    fn default() -> Self {
        Self {
            served_through_ordinal: None,
            next_dispatch_seq: 1,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refusal {
    IdentityMismatch,
    OrdinalReuse,
    UnknownSource,
    FenceMismatch,
    PartialOutcome,
    MissingServedMessage,
    InvalidServedUtf8,
    UnfrozenSource,
    PublicationMismatch,
    NotDispatched,
    InvalidImport,
    ScopeMismatch,
    ExhaustedOrdinal,
    CompletionExists,
    ExhaustedDispatchSequence,
}

#[derive(Debug)]
pub enum Error {
    Store(StoreError),
    Refused(Refusal),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Store(error) => write!(f, "{error}"),
            Self::Refused(reason) => write!(f, "CC step refused: {reason:?}"),
        }
    }
}
impl std::error::Error for Error {}
impl From<StoreError> for Error {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

/// Magic Context's frozen view as the gateway last applied it. `bytes` are the exact
/// raw replacement messages served for `[range_from, range_to)`; they are never
/// rebuilt from a host representation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppliedView {
    pub compaction_id: String,
    pub version: u64,
    pub view_id: String,
    pub byte_length: u64,
    pub sha256: String,
    pub range_from: u64,
    pub range_to: u64,
    pub bytes: String,
}

impl AppliedView {
    pub fn generation(&self) -> ViewGeneration {
        ViewGeneration {
            compaction_id: self.compaction_id.clone(),
            version: self.version,
        }
    }
}

/// A view Magic Context sent that the gateway recorded but could not apply.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NotAppliedView {
    pub compaction_id: String,
    pub version: u64,
    pub reason: String,
}

/// A context-pressure notice armed by Magic Context. It is re-served on every turn
/// until a dispatch receipt for it has been reported back and accepted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingNotice {
    pub directive_id: String,
    pub text: String,
    pub armed_at_ms: u64,
}

/// Proof that a notice reached the provider in a request the provider accepted (a
/// 2xx response header). It is reported in the next status and cleared only after
/// Magic Context answers that status, so a lost answer reports it again.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NoticeAck {
    pub delivered_id: String,
    /// The role's dispatch receipt, kept as its JSON encoding so this crate does not
    /// depend on the role schema.
    pub receipt_json: String,
}

/// The source layout of the last provider request admitted under this lineage: an
/// installed synthetic head (`prefix`, Magic Context's text a compaction hook put in
/// Claude Code's transcript) followed by the sources from `first_ordinal` onward. The
/// compaction hook aligns its transcript against this layout; matching message text
/// instead could pick the wrong one of two identical messages.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireSnapshot {
    pub prefix: Vec<Vec<u8>>,
    pub first_ordinal: u64,
}

/// Per-lineage delivery state for the step lane, persisted with the ledger row so it
/// shares the lineage's transaction and actor.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LaneState {
    #[serde(default)]
    pub last_rendered_view: Option<ViewGeneration>,
    /// The last ordinal Magic Context received in an answered status.
    pub cursor: Option<u64>,
    pub applied: Option<AppliedView>,
    pub not_applied: Option<NotAppliedView>,
    pub notice: Option<PendingNotice>,
    pub notice_ack: Option<NoticeAck>,
    pub snapshot: Option<WireSnapshot>,
    /// The last status sent on a wire turn, without messages, so the compaction hook
    /// reports the same geometry and usage instead of computing its own.
    pub status_template: Option<String>,
    /// Undelivered hook subjects to report until a later hook or compaction call
    /// carrying them has its answer recorded. The queue survives process restarts.
    #[serde(default)]
    pub unserved_subjects: Vec<UnservedSubject>,
}

/// Identifies the message and optional tool-result part whose hook output was not
/// delivered. The lane translates this stored identity into the role's wire type.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct UnservedSubject {
    pub subject_mid: String,
    pub hook: UnservedHook,
    pub subject_part: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UnservedHook {
    PreUser,
    PostAssistant,
    PostTool,
}

impl LaneState {
    /// Remove only subjects sent on the answered call. Subjects added since that
    /// call was made still need a later report and must remain queued.
    pub fn acknowledge_unserved(&mut self, subjects: &[UnservedSubject]) {
        let subjects: HashSet<_> = subjects.iter().collect();
        self.unserved_subjects
            .retain(|subject| !subjects.contains(subject));
    }
}

/// Which lineage (project and fork number) a conversation key currently serves; stored
/// in `cc_step_head`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Head {
    pub project: String,
    pub fork: u64,
}

/// The lineage row. Sources, hook records and publications have their own tables
/// (migration 3); the `legacy_*` members only read rows written before that split, and
/// are moved into those tables the first time such a row is loaded.
#[derive(Debug, Serialize, Deserialize)]
struct LineageState {
    scope: Scope,
    next_ordinal: u64,
    #[serde(skip)]
    updated_at_ms: Option<i64>,
    #[serde(default, rename = "sources", skip_serializing)]
    legacy_sources: BTreeMap<String, SourceMessage>,
    #[serde(default, rename = "steps", skip_serializing)]
    legacy_steps: BTreeMap<String, StepRecord>,
    #[serde(default, rename = "publications", skip_serializing)]
    legacy_publications: BTreeMap<String, Publication>,
    // Absent in rows written before the lane existed; those start with no delivery state.
    #[serde(default)]
    lane: LaneState,
}

impl LineageState {
    fn new(scope: Scope) -> Self {
        Self {
            scope,
            next_ordinal: 0,
            updated_at_ms: None,
            legacy_sources: BTreeMap::new(),
            legacy_steps: BTreeMap::new(),
            legacy_publications: BTreeMap::new(),
            lane: LaneState::default(),
        }
    }
}

/// One owner per leased store. Share this handle across requests so all sends for
/// a lineage use the same permit; main-agent and subagent permits are independent.
pub struct StepLedger {
    store: Arc<SqliteStore>,
    high_water: Option<Arc<thalamus_high_water::HighWater>>,
    actors: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
}

pub struct LineageActor<'a> {
    ledger: &'a StepLedger,
    scope: &'a Scope,
    _permit: Permit<'a>,
}

/// The actor either owns its permit or borrows one a [`HeldActor`] keeps, so the same
/// edit API serves both short scoped actors and actors held through provider dispatch.
enum Permit<'a> {
    Owned(#[allow(dead_code)] tokio::sync::OwnedMutexGuard<()>),
    Held(#[allow(dead_code)] &'a tokio::sync::OwnedMutexGuard<()>),
}

/// An owned lineage actor. A wire turn keeps it from identity admission until the
/// provider's response headers arrive, so a compaction hook or a concurrent turn on
/// the same lineage cannot interleave with the send it is about to make.
pub struct HeldActor {
    ledger: Arc<StepLedger>,
    scope: Scope,
    permit: tokio::sync::OwnedMutexGuard<()>,
}

impl HeldActor {
    pub fn actor(&self) -> LineageActor<'_> {
        LineageActor {
            ledger: &self.ledger,
            scope: &self.scope,
            _permit: Permit::Held(&self.permit),
        }
    }

    pub fn scope(&self) -> &Scope {
        &self.scope
    }

    pub fn ledger(&self) -> &Arc<StepLedger> {
        &self.ledger
    }
}

fn digest_fields(fields: &[&[u8]]) -> String {
    let mut digest = Sha256::new();
    for field in fields {
        digest.update((field.len() as u64).to_be_bytes());
        digest.update(field);
    }
    digest
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}
