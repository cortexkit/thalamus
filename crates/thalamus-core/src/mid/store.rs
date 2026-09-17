//! Durable persistence for the per-session mid sidecar.
//!
//! Holds one row per session: the pinned per-message identities (as JSON) and the
//! next free monotonic ordinal. Owns the module's leased [`SqliteStore`], retaining
//! the writer lease for its lifetime.
//!
//! The pin is first-seen-authoritative: a resolution loads the prior pins, runs the
//! pure [`assign_mids`] common-prefix match, and writes the advanced state back in
//! one call, so a message's first-seen `{mid, ordinal}` survives across passes (the
//! no-churn half of the contract) and retired ordinals are never reused (the
//! no-reuse half).
//!
//! Requests arrive through [`MidStore::resolve_and_assign_fps_with_command`], which
//! also resolves the conversation's lineage and, on the same transaction, binds a
//! queued command and publishes the instance mapping. The narrower entry points
//! delegate to it, so every path shares one serialized region.

use std::{
    collections::VecDeque,
    sync::{
        atomic::{AtomicU32, AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::Instant,
};

use cortexkit_store::{Migration, SqliteStore, StorageDescriptor, StoreError};
use rusqlite::{types::Type, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::conversation_key::conversation_key;
use crate::deferred_command::{BoundCommand, CommandBindRequest, DeferredCommandStore};
use crate::instance_map::InstanceMap;
use crate::mid::assign::{
    assign_mids, content_fingerprint, AssignError, AssignedMid, HistoricalPin, MessageFps,
    MidAssignment, PinnedMid,
};

/// The outcome of resolving a request's lineage: the composite conversation key to
/// use for durable message identity, usage, and the MC bind, the
/// assigned mids for this pass, the resolved epoch, and whether this request was a
/// lineage switch (a `/clear` / native-compaction that minted a new epoch).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedLineage {
    pub conversation_key: String,
    pub assigned: Vec<AssignedMid>,
    pub epoch: u64,
    pub switched: bool,
    /// The conversation this one replaced, present only on a switch.
    ///
    /// This immediate result is absent on retries. The local native-transition journal
    /// retains both ends atomically for discovery after a crash or a later switch.
    pub prior: Option<PriorLineage>,
}

/// The conversation a switch replaced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PriorLineage {
    pub conversation_key: String,
    pub epoch: u64,
}

/// One durable, local native switch, not an MC edge, receipt, or send authority.
/// Historical links remain true even after a consumer redeems them elsewhere.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeTransition {
    pub session_id: String,
    pub native_agent_id: Option<String>,
    pub prior: PriorLineage,
    pub resolved: PriorLineage,
    pub observed_at_ms: i64,
}

/// Metadata needed to bind a parent command to the lineage resolved by this request.
#[derive(Debug, Clone, Copy)]
pub struct AtomicCommandBind<'a> {
    pub instance_token: &'a str,
    pub request_boot_id: &'a str,
    pub request_sequence: u64,
    pub project_root: &'a str,
    pub harness: &'a str,
    pub now_ms: i64,
}

/// Maximum number of recent samples retained for percentile calculation. The running
/// count and maximum remain lifetime values even as old samples leave the ring.
pub const MID_LATENCY_SAMPLE_CAP: usize = 4096;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct MidLatencyMetricSnapshot {
    pub p50_us: u32,
    pub p99_us: u32,
    pub max_us: u32,
    pub count: u64,
}

#[derive(Debug, Clone, Copy, Default, Serialize)]
pub struct MidLatencySnapshot {
    pub resolve_lock_wait_us: MidLatencyMetricSnapshot,
    pub fence_us: MidLatencyMetricSnapshot,
}

struct MidLatencyMetric {
    samples: Mutex<VecDeque<u32>>,
    count: AtomicU64,
    max: AtomicU32,
}

impl Default for MidLatencyMetric {
    fn default() -> Self {
        Self {
            samples: Mutex::new(VecDeque::with_capacity(MID_LATENCY_SAMPLE_CAP)),
            count: AtomicU64::new(0),
            max: AtomicU32::new(0),
        }
    }
}

impl MidLatencyMetric {
    fn record(&self, sample: u32) {
        if let Ok(mut samples) = self.samples.lock() {
            if samples.len() == MID_LATENCY_SAMPLE_CAP {
                samples.pop_front();
            }
            samples.push_back(sample);
        }
        self.count.fetch_add(1, Ordering::Relaxed);
        self.max.fetch_max(sample, Ordering::Relaxed);
    }

    fn snapshot(&self) -> MidLatencyMetricSnapshot {
        let mut samples = self
            .samples
            .lock()
            .map(|samples| samples.iter().copied().collect::<Vec<_>>())
            .unwrap_or_default();
        samples.sort_unstable();
        let percentile = |percentage: usize| {
            if samples.is_empty() {
                return 0;
            }
            let rank = (samples.len() * percentage).div_ceil(100).max(1) - 1;
            samples[rank]
        };
        MidLatencyMetricSnapshot {
            p50_us: percentile(50),
            p99_us: percentile(99),
            max_us: self.max.load(Ordering::Relaxed),
            count: self.count.load(Ordering::Relaxed),
        }
    }
}

struct MidLatencyStatsInner {
    resolve_lock_wait_us: MidLatencyMetric,
    fence_us: MidLatencyMetric,
}

/// Shared rolling resolve-latency measurements exposed by `proxy.status`.
#[derive(Clone)]
pub struct MidLatencyStats {
    inner: Arc<MidLatencyStatsInner>,
}

impl Default for MidLatencyStats {
    fn default() -> Self {
        Self {
            inner: Arc::new(MidLatencyStatsInner {
                resolve_lock_wait_us: MidLatencyMetric::default(),
                fence_us: MidLatencyMetric::default(),
            }),
        }
    }
}

impl MidLatencyStats {
    pub fn record(&self, resolve_lock_wait: std::time::Duration, fence: std::time::Duration) {
        self.inner
            .resolve_lock_wait_us
            .record(duration_us(resolve_lock_wait));
        self.inner.fence_us.record(duration_us(fence));
    }

    pub fn snapshot(&self) -> MidLatencySnapshot {
        MidLatencySnapshot {
            resolve_lock_wait_us: self.inner.resolve_lock_wait_us.snapshot(),
            fence_us: self.inner.fence_us.snapshot(),
        }
    }
}

fn duration_us(duration: std::time::Duration) -> u32 {
    duration.as_micros().min(u32::MAX as u128) as u32
}

const MID_NAMESPACE: &str = "mid";

// MID high-water marks and lineage epochs are durable identity state. They must not
// be deleted independently: a missing row defaults to zero, which could reuse an old
// conversation key or message ordinal. Any future retention policy must retire the
// complete bare-session group atomically behind a new epoch.

const MIGRATIONS: &[Migration] = &[
    Migration {
        version: 1,
        statements: "
        CREATE TABLE mid_sidecar (
            session_id    TEXT PRIMARY KEY,
            next_ordinal  INTEGER NOT NULL,
            pins_json     TEXT NOT NULL,
            updated_at_ms INTEGER NOT NULL
        );
    ",
    },
    Migration {
        version: 2,
        // The parent-lineage epoch: one row per CC `session_id`, holding the current
        // lineage generation. Bumped only by a parent `/clear` / native-compaction
        // (a non-prefix array rewrite); read by BOTH parent and subagent key
        // derivation so a parent `/clear` advances future subagent keys too. Keyed by
        // `session_id` alone (NOT the composite) precisely because it is the shared
        // per-session generation counter. The `mid_sidecar.session_id` column now
        // holds the full conversation_key (a bare parent at epoch 0 == the raw
        // session_id, so existing rows remain valid — the backward-compat no-op).
        statements: "
        CREATE TABLE lineage_epoch (
            session_id    TEXT PRIMARY KEY,
            current_epoch INTEGER NOT NULL,
            updated_at_ms INTEGER NOT NULL
        );
    ",
    },
    Migration {
        version: 3,
        // Historical (superseded) pins for leave-and-return mid recovery: a message
        // displaced from its position (spinner side-request swap, prefix truncation)
        // keeps its retired pin here so byte-identical content returning at the SAME
        // position recovers its original ordinal instead of re-minting. Rides the
        // sidecar row so restart behavior is inherited. Existing rows get an empty
        // history.
        statements: "
        ALTER TABLE mid_sidecar ADD COLUMN history_json TEXT NOT NULL DEFAULT '[]';
    ",
    },
    Migration {
        version: 4,
        // Transform output depends on durable Magic Context state that is not encoded
        // in the raw request. Cached output can therefore resurrect removed context.
        statements: "
        DROP TABLE IF EXISTS lkg;
    ",
    },
    Migration {
        version: 5,
        // Partial indexes preserve the distinction between a parent NULL and every
        // subagent string, including the empty string, without NULL uniqueness gaps.
        statements: "
        CREATE TABLE mid_native_transition (
            session_id TEXT NOT NULL,
            native_agent_id TEXT,
            prior_key TEXT NOT NULL,
            prior_epoch INTEGER NOT NULL CHECK(prior_epoch >= 0),
            resolved_key TEXT NOT NULL,
            resolved_epoch INTEGER NOT NULL CHECK(resolved_epoch > prior_epoch),
            observed_at_ms INTEGER NOT NULL
        );
        CREATE UNIQUE INDEX mid_native_transition_parent
            ON mid_native_transition(resolved_key) WHERE native_agent_id IS NULL;
        CREATE UNIQUE INDEX mid_native_transition_agent
            ON mid_native_transition(resolved_key, native_agent_id)
            WHERE native_agent_id IS NOT NULL;
    ",
    },
];

/// A serializable pinned entry (the on-disk form of [`PinnedMid`]). `identity_fp`
/// is optional for backward compatibility with rows persisted before the history
/// mechanism (those deserialize as `None` and are backfilled on the next reuse).
#[derive(Debug, Clone, Serialize, Deserialize)]
struct PinRow {
    ordinal: u64,
    content_fp: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    identity_fp: Option<String>,
}

impl From<&PinnedMid> for PinRow {
    fn from(p: &PinnedMid) -> Self {
        Self {
            ordinal: p.ordinal,
            content_fp: p.content_fp.clone(),
            identity_fp: p.identity_fp.clone(),
        }
    }
}

impl From<PinRow> for PinnedMid {
    fn from(r: PinRow) -> Self {
        Self {
            ordinal: r.ordinal,
            content_fp: r.content_fp,
            identity_fp: r.identity_fp,
        }
    }
}

/// The on-disk form of [`HistoricalPin`] (see `history_json`).
#[derive(Debug, Clone, Serialize, Deserialize)]
struct HistoryRow {
    index: u64,
    ordinal: u64,
    content_fp: String,
    identity_fp: String,
}

impl From<&HistoricalPin> for HistoryRow {
    fn from(h: &HistoricalPin) -> Self {
        Self {
            index: h.index,
            ordinal: h.ordinal,
            content_fp: h.content_fp.clone(),
            identity_fp: h.identity_fp.clone(),
        }
    }
}

impl From<HistoryRow> for HistoricalPin {
    fn from(r: HistoryRow) -> Self {
        Self {
            index: r.index,
            ordinal: r.ordinal,
            content_fp: r.content_fp,
            identity_fp: r.identity_fp,
        }
    }
}

/// The mid sidecar, over a shared leased sqlite store.
pub struct MidStore {
    store: Arc<SqliteStore>,
    /// Serializes durable lineage commit plus its immediately-following map publish.
    resolve_publish_lock: Mutex<()>,
    latency_stats: MidLatencyStats,
}

impl MidStore {
    /// Open the module's leased store and apply the MID migrations. The returned sidecar
    /// owns the store handle and therefore retains the single-writer lease.
    pub fn open(descriptor: &StorageDescriptor) -> Result<Self, StoreError> {
        Self::from_shared(Arc::new(cortexkit_store::open_sqlite(descriptor)?))
    }

    /// Attach the mid sidecar to an already-open shared store, applying its
    /// migration. The store's single-writer lease is held by whoever opened it.
    pub fn from_shared(store: Arc<SqliteStore>) -> Result<Self, StoreError> {
        let outcome = store.migrate(MID_NAMESPACE, MIGRATIONS)?;
        // The MID chain removed the lkg table in migration 4, so schema changes are not
        // always additive. Refuse a recorded version above this binary's chain maximum
        // before exposing an identity writer that may not understand the newer layout.
        if outcome.store_ahead() {
            return Err(StoreError::Io(std::io::Error::other(format!(
                "MID schema version {} is ahead of binary migration chain {}",
                outcome.recorded, outcome.chain_max
            ))));
        }
        crate::mid::d5_store::register_d5_migrations(&store)?;
        let result = Self {
            store,
            resolve_publish_lock: Mutex::new(()),
            latency_stats: MidLatencyStats::default(),
        };
        crate::d5_local_transfer::backfill(&result)
            .map_err(|error| StoreError::Io(std::io::Error::other(error.to_string())))?;
        Ok(result)
    }

    /// Clone the leased store handle so another repository can share the same writer.
    pub fn shared_store(&self) -> Arc<SqliteStore> {
        Arc::clone(&self.store)
    }

    /// Run a transaction through the store handle that owns the writer lease.
    /// D5 composes its rows here rather than opening another SQLite writer.
    pub(crate) fn with_leased_transaction<T>(
        &self,
        operation: impl FnOnce(&rusqlite::Transaction<'_>) -> rusqlite::Result<T>,
    ) -> Result<T, StoreError> {
        self.store.with_conn_fenced(operation)
    }

    /// Clone the shared resolve-latency measurements for status reporting.
    pub fn latency_stats(&self) -> MidLatencyStats {
        self.latency_stats.clone()
    }

    /// Assign mids from the current messages' pre-computed content fingerprints
    /// (in array order), persisting the advanced pin state under `key` (the
    /// conversation key). This is the primary interface: the caller computes
    /// fingerprints on whatever representation it holds, so mid assignment can share
    /// one fingerprint basis with the caller's other content checks. Atomic (load +
    /// compute + store under the store mutex).
    pub fn assign_and_persist_fps(
        &self,
        key: &str,
        current: &[MessageFps],
        now_ms: i64,
    ) -> Result<Vec<AssignedMid>, StoreError> {
        self.store.with_conn(|conn| {
            let next_ordinal = load_next_ordinal(conn, key)?;
            let prior = load_pins(conn, key, next_ordinal)?;
            let history = load_history(conn, key, next_ordinal);
            let result = assign_mids(&prior, &history, current, next_ordinal)
                .map_err(assign_error_to_sqlite)?;
            persist_pins(conn, key, &result, now_ms)?;
            Ok(result.assigned)
        })
    }

    /// Resolve lineage and assign message identities in one atomic store transaction.
    pub fn resolve_and_assign_fps(
        &self,
        session_id: &str,
        agent_id: Option<&str>,
        current: &[MessageFps],
        now_ms: i64,
    ) -> Result<ResolvedLineage, StoreError> {
        self.resolve_and_assign_fps_with_command(session_id, agent_id, current, now_ms, None, None)
            .map(|(lineage, _)| lineage)
    }

    /// Resolve lineage and durably commit before publishing the parent instance mapping.
    ///
    /// The outer resolve lock spans both the fenced transaction and post-commit map
    /// insert. It prevents a later resolution from committing and publishing between an
    /// earlier commit and its publish, while `?` prevents any publish when commit fails.
    /// Lock order is `resolve_publish_lock` first; the connection and InstanceMap mutexes
    /// are leaf locks acquired sequentially, never simultaneously.
    ///
    /// The SQLite connection already serializes every resolution. This lock extends that
    /// existing serialized region only through one in-memory map insert, so it adds no
    /// meaningful hot-path contention. Bare resolves use this same method and lock even
    /// when they request no publication, so an epoch bump cannot bypass ordering.
    pub fn resolve_and_assign_fps_with_command(
        &self,
        session_id: &str,
        agent_id: Option<&str>,
        current: &[MessageFps],
        now_ms: i64,
        command: Option<(&DeferredCommandStore, AtomicCommandBind<'_>)>,
        instance_publish: Option<(&InstanceMap, &str)>,
    ) -> Result<(ResolvedLineage, Option<BoundCommand>), StoreError> {
        let lock_wait_started = Instant::now();
        let resolve_guard = self
            .resolve_publish_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let lock_wait = lock_wait_started.elapsed();
        let fence_started = Instant::now();
        // The connection-mutex wait is inside cortexkit-store's with_conn_fenced, so
        // fence_us folds that wait into the one duration observable from this layer.
        let fenced = self.store.with_conn_fenced(|conn| {
            let epoch = load_epoch(conn, session_id)?;

            let resolved = if let Some(agent_id) = agent_id {
                let key = conversation_key(session_id, Some(agent_id), epoch);
                let next_ordinal = load_next_ordinal(conn, &key)?;
                let prior = load_pins(conn, &key, next_ordinal)?;
                let history = load_history(conn, &key, next_ordinal);
                let result = assign_mids(&prior, &history, current, next_ordinal)
                    .map_err(assign_error_to_sqlite)?;
                persist_pins(conn, &key, &result, now_ms)?;
                ResolvedLineage {
                    conversation_key: key,
                    assigned: result.assigned,
                    epoch,
                    switched: false,
                    prior: None,
                }
            } else {
                let key_current = conversation_key(session_id, None, epoch);
                let next_ordinal = load_next_ordinal(conn, &key_current)?;
                let prior = load_pins(conn, &key_current, next_ordinal)?;
                let history = load_history(conn, &key_current, next_ordinal);
                let result = assign_mids(&prior, &history, current, next_ordinal)
                    .map_err(assign_error_to_sqlite)?;

                // A trailing replacement preserves every earlier message and is a side
                // request or edit, not a new parent lineage. The prior length floor keeps
                // a one-message total rewrite from being mistaken for this case.
                let is_trailing_side_request = result.prior_len >= 2
                    && current.len() >= result.prior_len
                    && result.match_len == result.prior_len - 1;
                let is_switch = result.match_len < result.prior_len
                    && result.match_len < current.len()
                    && !is_trailing_side_request;
                if !is_switch {
                    persist_pins(conn, &key_current, &result, now_ms)?;
                    ResolvedLineage {
                        conversation_key: key_current,
                        assigned: result.assigned,
                        epoch,
                        switched: false,
                        prior: None,
                    }
                } else {
                    let new_epoch = next_lineage_epoch(epoch, now_ms)?;
                    persist_epoch(conn, session_id, new_epoch, now_ms)?;
                    let key_new = conversation_key(session_id, None, new_epoch);
                    // Counting on from where the replaced conversation stopped, rather than
                    // restarting at zero.
                    //
                    // The messages are new to this conversation, so they carry no pins and no
                    // history. But a consumer may carry the replaced conversation's state
                    // forward, and then it holds coverage expressed in the earlier numbering
                    // while these messages claim numbers the earlier conversation already
                    // used. Continuing the count keeps one number meaning one message for as
                    // long as the session lasts, so the two can be compared at all.
                    let fresh = assign_mids(&[], &[], current, next_ordinal)
                        .map_err(assign_error_to_sqlite)?;
                    persist_pins(conn, &key_new, &fresh, now_ms)?;
                    // Discovery must commit with the switch, before any publication.
                    conn.execute(
                        "INSERT INTO mid_native_transition
                         (session_id, native_agent_id, prior_key, prior_epoch,
                          resolved_key, resolved_epoch, observed_at_ms)
                         VALUES (?1, NULL, ?2, ?3, ?4, ?5, ?6)",
                        (session_id, &key_current, epoch, &key_new, new_epoch, now_ms),
                    )?;
                    ResolvedLineage {
                        conversation_key: key_new,
                        assigned: fresh.assigned,
                        epoch: new_epoch,
                        switched: true,
                        prior: Some(PriorLineage {
                            conversation_key: key_current,
                            epoch,
                        }),
                    }
                }
            };

            let bound = if agent_id.is_none() {
                if let Some((commands, candidate)) = command {
                    commands
                        .bind_in_conn(
                            conn,
                            &CommandBindRequest {
                                instance_token: candidate.instance_token,
                                request_boot_id: candidate.request_boot_id,
                                request_sequence: candidate.request_sequence,
                                scope_key: &resolved.conversation_key,
                                project_root: candidate.project_root,
                                harness: candidate.harness,
                                now_ms: candidate.now_ms,
                            },
                        )?
                        .bound
                } else {
                    None
                }
            } else {
                None
            };

            Ok((resolved, bound))
        });
        let fence = fence_started.elapsed();

        let (resolved, bound) = match fenced {
            Ok(result) => result,
            Err(error) => {
                drop(resolve_guard);
                self.latency_stats.record(lock_wait, fence);
                return Err(error);
            }
        };

        if agent_id.is_none() {
            if let Some((map, token)) = instance_publish {
                // `with_conn_fenced` committed before returning above. Publish only its
                // committed result while the outer resolve lock still excludes later
                // resolve/commit/publish sequences.
                map.upsert_parent(token, &resolved.conversation_key, resolved.epoch, now_ms);
            }
        }
        drop(resolve_guard);
        self.latency_stats.record(lock_wait, fence);
        Ok((resolved, bound))
    }

    /// Assign mids directly from message `Value`s (fingerprints them with the
    /// core marker-insensitive [`content_fingerprint`]). Convenience over
    /// [`Self::assign_and_persist_fps`] for callers holding serde values. No
    /// identity fingerprints → prefix reuse only, never history recovery.
    pub fn assign_and_persist(
        &self,
        session_id: &str,
        messages: &[Value],
        now_ms: i64,
    ) -> Result<Vec<AssignedMid>, StoreError> {
        let current: Vec<MessageFps> = messages
            .iter()
            .map(|m| MessageFps {
                content_fp: content_fingerprint(m),
                identity_fp: None,
            })
            .collect();
        self.assign_and_persist_fps(session_id, &current, now_ms)
    }

    /// The current conversation key WITHOUT switch-detection — a read-only lookup of
    /// the session's current epoch composed into the key.
    ///
    /// Used for best-effort diagnostics on pre-lineage failures where no fingerprints
    /// exist for switch detection. Never mutates the epoch.
    pub fn current_conversation_key(
        &self,
        session_id: &str,
        agent_id: Option<&str>,
    ) -> Result<String, StoreError> {
        self.store.with_conn(|conn| {
            let epoch = load_epoch(conn, session_id)?;
            Ok(conversation_key(session_id, agent_id, epoch))
        })
    }

    /// Load exactly one incoming local switch at this key and exact agent address.
    /// Missing history stays missing; callers may follow prior keys one hop at a time
    /// under their own deadline. This lookup grants no MC or send authority.
    pub fn load_native_transition(
        &self,
        current_key: &str,
        native_agent_id: Option<&str>,
    ) -> Result<Option<NativeTransition>, StoreError> {
        self.store.with_conn(|conn| {
            let transition = conn
                .query_row(
                    native_transition_lookup_sql(native_agent_id),
                    rusqlite::params_from_iter(std::iter::once(current_key).chain(native_agent_id)),
                    |row| {
                        Ok(NativeTransition {
                            session_id: row.get(0)?,
                            native_agent_id: row.get(1)?,
                            prior: PriorLineage {
                                conversation_key: row.get(2)?,
                                epoch: row.get(3)?,
                            },
                            resolved: PriorLineage {
                                conversation_key: row.get(4)?,
                                epoch: row.get(5)?,
                            },
                            observed_at_ms: row.get(6)?,
                        })
                    },
                )
                .optional()?;
            if let Some(t) = &transition {
                // Only parent switches are minted. Refuse fabricated subagent events,
                // ambiguous identities, and inconsistent or non-increasing ancestry.
                if t.native_agent_id.is_some()
                    || t.native_agent_id.as_deref() != native_agent_id
                    || t.session_id.contains(crate::conversation_key::KEY_DELIM)
                    || t.resolved.conversation_key != current_key
                    || t.resolved.epoch <= t.prior.epoch
                    || conversation_key(&t.session_id, None, t.prior.epoch)
                        != t.prior.conversation_key
                    || conversation_key(&t.session_id, None, t.resolved.epoch)
                        != t.resolved.conversation_key
                {
                    return Err(rusqlite::Error::FromSqlConversionFailure(
                        0,
                        Type::Text,
                        Box::new(std::io::Error::other("inconsistent native transition")),
                    ));
                }
            }
            Ok(transition)
        })
    }

    /// The pinned entries for a conversation key (for tests / observability).
    ///
    /// Reads the high-water mark first so this reports exactly what a resolve would see,
    /// including refusing the same damaged rows.
    pub fn pins(&self, key: &str) -> Result<Vec<PinnedMid>, StoreError> {
        self.store.with_conn(|conn| {
            let next_ordinal = load_next_ordinal(conn, key)?;
            load_pins(conn, key, next_ordinal)
        })
    }
}

// SQLite cannot infer a partial index's NULL predicate from `IS ?2`. Separate
// parent and agent forms make both exact-address lookups use their unique index
// rather than scan the append-only journal as historical transitions accumulate.
fn native_transition_lookup_sql(native_agent_id: Option<&str>) -> &'static str {
    match native_agent_id {
        None => {
            "SELECT session_id, native_agent_id, prior_key, prior_epoch,
                        resolved_key, resolved_epoch, observed_at_ms
                 FROM mid_native_transition
                 WHERE resolved_key = ?1 AND native_agent_id IS NULL"
        }
        Some(_) => {
            "SELECT session_id, native_agent_id, prior_key, prior_epoch,
                           resolved_key, resolved_epoch, observed_at_ms
                    FROM mid_native_transition
                    WHERE resolved_key = ?1 AND native_agent_id = ?2"
        }
    }
}

/// Load the active pins for a conversation key, bounded by the high-water mark.
///
/// Unlike history, these are AUTHORITATIVE: the prefix-reuse path copies their ordinals
/// straight through, so an empty result would silently re-mint the whole conversation and
/// churn every identity. Damage is therefore an error, not a skipped optimisation.
///
/// A pin at or above the mark was never durably minted -- pins and mark are written
/// together, and the mark is always one past the highest ordinal handed out. Reusing one
/// hands out an identity from beyond the end of the conversation, and because the mark does
/// not move, the NEXT pass mints below it and the ordinal sequence comes out decreasing.
/// That is caught, but it refuses EVERY later pass: the conversation is wedged for good
/// rather than degraded once. Refusing at the read keeps the damage recoverable and names
/// the offending pin instead of describing its consequence.
fn load_pins(
    conn: &rusqlite::Connection,
    session_id: &str,
    next_ordinal: u64,
) -> rusqlite::Result<Vec<PinnedMid>> {
    let json: Option<String> = conn
        .query_row(
            "SELECT pins_json FROM mid_sidecar WHERE session_id = ?1",
            (session_id,),
            |r| r.get(0),
        )
        .optional()?;
    let Some(json) = json else {
        return Ok(Vec::new());
    };
    let rows: Vec<PinRow> = serde_json::from_str(&json)
        .map_err(|e| rusqlite::Error::FromSqlConversionFailure(0, Type::Text, Box::new(e)))?;
    let pins: Vec<PinnedMid> = rows.into_iter().map(PinnedMid::from).collect();
    if let Some(beyond) = pins.iter().find(|p| p.ordinal >= next_ordinal) {
        return Err(rusqlite::Error::IntegralValueOutOfRange(
            0,
            beyond.ordinal as i64,
        ));
    }
    Ok(pins)
}

fn load_next_ordinal(conn: &rusqlite::Connection, key: &str) -> rusqlite::Result<u64> {
    let n: Option<i64> = conn
        .query_row(
            "SELECT next_ordinal FROM mid_sidecar WHERE session_id = ?1",
            (key,),
            |r| r.get(0),
        )
        .optional()?;
    // A negative ordinal cannot come from this code, which only ever counts upward from
    // zero, so a stored one means the row was damaged from outside. Refused here rather
    // than downstream: casting it yields the top of the range, and the next assignment
    // then reports the ordinal space as exhausted, describing a conversation long enough
    // to run out of identities rather than a damaged row.
    match n.unwrap_or(0) {
        stored if stored < 0 => Err(rusqlite::Error::IntegralValueOutOfRange(0, stored)),
        stored => Ok(stored as u64),
    }
}

/// Persist the advanced pin state (active pins + evolved history) for a
/// conversation key, in the same row write.
fn persist_pins(
    conn: &rusqlite::Connection,
    key: &str,
    result: &MidAssignment,
    now_ms: i64,
) -> rusqlite::Result<()> {
    let rows: Vec<PinRow> = result.pinned.iter().map(PinRow::from).collect();
    let pins_json = serde_json::to_string(&rows)
        .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
    let history_rows: Vec<HistoryRow> = result.history.iter().map(HistoryRow::from).collect();
    let history_json = serde_json::to_string(&history_rows)
        .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
    conn.execute(
        "INSERT INTO mid_sidecar (session_id, next_ordinal, pins_json, history_json, updated_at_ms) \
         VALUES (?1, ?2, ?3, ?4, ?5) \
         ON CONFLICT(session_id) DO UPDATE SET \
           next_ordinal = excluded.next_ordinal, \
           pins_json = excluded.pins_json, \
           history_json = excluded.history_json, \
           updated_at_ms = excluded.updated_at_ms",
        (key, result.next_ordinal, &pins_json, &history_json, now_ms),
    )?;
    Ok(())
}

/// Load the historical pins for a conversation key, VALIDATED for recovery use.
///
/// History is advisory (a recovery source), never authoritative, so every failure
/// mode here returns an EMPTY set (recovery skipped, fresh minting — today's
/// behavior) rather than an error: malformed JSON, a duplicate `(index,
/// content_fp, identity_fp)` key mapping to different ordinals, one ordinal
/// claimed by two identities, or an ordinal at/above the high-water mark (which
/// was therefore never durably minted). A wrong recovery is the catastrophic
/// direction; a missed one is the status quo.
fn load_history(conn: &rusqlite::Connection, key: &str, next_ordinal: u64) -> Vec<HistoricalPin> {
    let json: Option<String> = conn
        .query_row(
            "SELECT history_json FROM mid_sidecar WHERE session_id = ?1",
            (key,),
            |r| r.get(0),
        )
        .optional()
        .ok()
        .flatten();
    let Some(json) = json else {
        return Vec::new();
    };
    let Ok(rows) = serde_json::from_str::<Vec<HistoryRow>>(&json) else {
        return Vec::new();
    };
    let history: Vec<HistoricalPin> = rows.into_iter().map(HistoricalPin::from).collect();

    // Validate: unique key → ordinal, unique ordinal → identity, all below the mark.
    let mut by_key: std::collections::HashMap<(u64, &str, &str), u64> =
        std::collections::HashMap::new();
    let mut by_ordinal: std::collections::HashMap<u64, (&str, &str)> =
        std::collections::HashMap::new();
    for h in &history {
        if h.ordinal >= next_ordinal {
            return Vec::new();
        }
        let key = (h.index, h.content_fp.as_str(), h.identity_fp.as_str());
        if *by_key.entry(key).or_insert(h.ordinal) != h.ordinal {
            return Vec::new();
        }
        let ident = (h.content_fp.as_str(), h.identity_fp.as_str());
        if *by_ordinal.entry(h.ordinal).or_insert(ident) != ident {
            return Vec::new();
        }
    }
    history
}

/// Load the current parent-lineage epoch for a session (0 = never switched).
fn load_epoch(conn: &rusqlite::Connection, session_id: &str) -> rusqlite::Result<u64> {
    let n: Option<i64> = conn
        .query_row(
            "SELECT current_epoch FROM lineage_epoch WHERE session_id = ?1",
            (session_id,),
            |r| r.get(0),
        )
        .optional()?;
    // A negative epoch cannot come from this code: the column is only ever written a
    // wall-clock millisecond, and the driver refuses anything above the signed range. A
    // stored negative therefore means the row was damaged from outside -- an interrupted
    // write, a manual edit, a future migration. Casting it would produce a colossal epoch,
    // silently relocating the conversation to a lineage holding none of its history, which
    // reads downstream as a conversation that simply began. Refusing forwards the request
    // unchanged instead, costing that turn's compaction and nothing more.
    match n.unwrap_or(0) {
        stored if stored < 0 => Err(rusqlite::Error::IntegralValueOutOfRange(0, stored)),
        stored => Ok(stored as u64),
    }
}

/// Persist the parent-lineage epoch for a session.
fn persist_epoch(
    conn: &rusqlite::Connection,
    session_id: &str,
    epoch: u64,
    now_ms: i64,
) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO lineage_epoch (session_id, current_epoch, updated_at_ms) \
         VALUES (?1, ?2, ?3) \
         ON CONFLICT(session_id) DO UPDATE SET \
           current_epoch = excluded.current_epoch, \
           updated_at_ms = excluded.updated_at_ms",
        (session_id, epoch, now_ms),
    )?;
    Ok(())
}

fn assign_error_to_sqlite(err: AssignError) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(err))
}

fn next_lineage_epoch(epoch: u64, now_ms: i64) -> rusqlite::Result<u64> {
    let next_epoch = epoch.checked_add(1).ok_or_else(|| {
        rusqlite::Error::ToSqlConversionFailure(Box::new(std::io::Error::other(
            "lineage epoch overflowed",
        )))
    })?;
    // Negative clocks must not cast to u64::MAX and wedge every future bump for the session.
    let now_u64 = now_ms.max(0) as u64;
    Ok(std::cmp::max(now_u64, next_epoch))
}

#[cfg(test)]
mod tests {
    use super::*;
    use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};
    use serde_json::json;

    fn temp_store(label: &str) -> Arc<SqliteStore> {
        let n = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir =
            std::env::temp_dir().join(format!("thalamus-mid-{label}-{}-{n}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let descriptor = StorageDescriptor {
            module_id: "thalamus".to_string(),
            storage_namespace: "thalamus".to_string(),
            isolation: Isolation::Module,
            backend: StorageBackend::Sqlite {
                path: dir.join("store.db").to_string_lossy().into_owned(),
            },
        };
        Arc::new(cortexkit_store::open_sqlite(&descriptor).unwrap())
    }

    fn msg(text: &str) -> Value {
        json!({"role": "user", "content": text})
    }

    /// Fingerprint pairs for a list of message texts (the caller's basis). The
    /// identity fp is derived from the content fp, so identical text == identical
    /// exact identity, mirroring the real caller's two fingerprint bases.
    fn fps(texts: &[&str]) -> Vec<MessageFps> {
        texts
            .iter()
            .map(|t| {
                let content_fp = content_fingerprint(&msg(t));
                let identity_fp = Some(format!("id-{content_fp}"));
                MessageFps {
                    content_fp,
                    identity_fp,
                }
            })
            .collect()
    }

    fn transition_count(store: &MidStore) -> i64 {
        store
            .store
            .with_conn(|conn| {
                conn.query_row("SELECT count(*) FROM mid_native_transition", [], |r| {
                    r.get(0)
                })
            })
            .unwrap()
    }

    #[test]
    fn native_transition_persists_and_traverses_after_reopen() {
        let shared = temp_store("native-reopen");
        let path: String = shared
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT file FROM pragma_database_list WHERE name = 'main'",
                    [],
                    |r| r.get(0),
                )
            })
            .unwrap();
        let store = MidStore::from_shared(shared).unwrap();
        let p = store
            .resolve_and_assign_fps("sid", None, &fps(&["p"]), 10)
            .unwrap();
        assert!(store
            .load_native_transition(&p.conversation_key, None)
            .unwrap()
            .is_none());
        store
            .resolve_and_assign_fps("sid", None, &fps(&["p", "append"]), 11)
            .unwrap();
        assert_eq!(transition_count(&store), 0);
        let s = store
            .resolve_and_assign_fps("sid", None, &fps(&["s"]), 20)
            .unwrap();
        let expected = NativeTransition {
            session_id: "sid".into(),
            native_agent_id: None,
            prior: PriorLineage {
                conversation_key: "sid".into(),
                epoch: 0,
            },
            resolved: PriorLineage {
                conversation_key: "sid\u{241f}20".into(),
                epoch: 20,
            },
            observed_at_ms: 20,
        };
        assert_eq!(
            store
                .load_native_transition(&s.conversation_key, None)
                .unwrap(),
            Some(expected.clone())
        );
        drop(store);
        let store = MidStore::open(&StorageDescriptor {
            module_id: "thalamus".into(),
            storage_namespace: "thalamus".into(),
            isolation: Isolation::Module,
            backend: StorageBackend::Sqlite { path },
        })
        .unwrap();
        let retry = store
            .resolve_and_assign_fps("sid", None, &fps(&["s"]), 21)
            .unwrap();
        assert_eq!(retry.prior, None);
        assert_eq!(transition_count(&store), 1);
        assert_eq!(
            store
                .load_native_transition(&s.conversation_key, None)
                .unwrap(),
            Some(expected.clone())
        );
        let t = store
            .resolve_and_assign_fps("sid", None, &fps(&["t"]), 30)
            .unwrap();
        let ts = store
            .load_native_transition(&t.conversation_key, None)
            .unwrap()
            .unwrap();
        assert_eq!(ts.prior, expected.resolved);
        assert_eq!(
            store
                .load_native_transition(&ts.prior.conversation_key, None)
                .unwrap(),
            Some(expected)
        );
        assert_eq!(
            store
                .load_native_transition(&p.conversation_key, None)
                .unwrap(),
            None
        );
        assert_eq!(transition_count(&store), 2);
    }

    #[test]
    fn native_transition_lookup_uses_exact_address_indexes() {
        let store = MidStore::from_shared(temp_store("native-plan")).unwrap();
        store
            .resolve_and_assign_fps("sid", None, &fps(&["p"]), 10)
            .unwrap();
        let switched = store
            .resolve_and_assign_fps("sid", None, &fps(&["s"]), 20)
            .unwrap();
        store
            .store
            .with_conn(|conn| {
                for (agent, index) in [
                    (None, "mid_native_transition_parent"),
                    (Some("aa"), "mid_native_transition_agent"),
                    (Some(""), "mid_native_transition_agent"),
                ] {
                    let mut stmt = conn.prepare(&format!(
                        "EXPLAIN QUERY PLAN {}",
                        native_transition_lookup_sql(agent)
                    ))?;
                    let plans = stmt
                        .query_map(
                            rusqlite::params_from_iter(
                                std::iter::once(switched.conversation_key.as_str()).chain(agent),
                            ),
                            |r| r.get::<_, String>(3),
                        )?
                        .collect::<rusqlite::Result<Vec<_>>>()?;
                    println!("SQLite {}, agent {agent:?}: {plans:?}", rusqlite::version());
                    assert_eq!(plans.len(), 1, "unexpected lookup plan: {plans:?}");
                    assert!(
                        plans[0]
                            .contains(&format!("SEARCH mid_native_transition USING INDEX {index}")),
                        "lookup must seek its exact-address index, not scan: {plans:?}"
                    );
                    assert!(plans[0].contains("resolved_key=?"), "{plans:?}");
                    if agent.is_some() {
                        assert!(plans[0].contains("native_agent_id=?"), "{plans:?}");
                    }
                }
                Ok(())
            })
            .unwrap();
        assert!(store
            .load_native_transition(&switched.conversation_key, None)
            .unwrap()
            .is_some());
        for agent in ["aa", ""] {
            assert_eq!(
                store
                    .load_native_transition(&switched.conversation_key, Some(agent))
                    .unwrap(),
                None
            );
        }
    }

    #[test]
    fn native_transition_exact_addresses_and_no_subagent_events() {
        let store = MidStore::from_shared(temp_store("native-isolation")).unwrap();
        for sid in ["one", "two"] {
            store
                .resolve_and_assign_fps(sid, None, &fps(&["p"]), 10)
                .unwrap();
            store
                .resolve_and_assign_fps(sid, None, &fps(&["s"]), 20)
                .unwrap();
            let key = conversation_key(sid, None, 20);
            let row = store.load_native_transition(&key, None).unwrap().unwrap();
            assert_eq!(row.session_id, sid);
            assert_eq!(row.prior.conversation_key, sid);
            for agent in ["", "aa", "bb"] {
                assert_eq!(
                    store.load_native_transition(&key, Some(agent)).unwrap(),
                    None
                );
                store
                    .resolve_and_assign_fps(sid, Some(agent), &fps(&["a"]), 21)
                    .unwrap();
                let sub = store
                    .resolve_and_assign_fps(sid, Some(agent), &fps(&["b"]), 22)
                    .unwrap();
                assert!(!sub.switched);
                assert_eq!(
                    store
                        .load_native_transition(&sub.conversation_key, Some(agent))
                        .unwrap(),
                    None
                );
                assert_eq!(
                    store
                        .load_native_transition(&sub.conversation_key, None)
                        .unwrap(),
                    None
                );
            }
        }
        assert_eq!(store.load_native_transition("missing", None).unwrap(), None);
        assert_eq!(transition_count(&store), 2);
    }

    #[test]
    fn native_transition_insert_failure_rolls_back_switch_and_publication() {
        let shared = temp_store("native-atomic");
        let store = MidStore::from_shared(Arc::clone(&shared)).unwrap();
        let instances = InstanceMap::new();
        store
            .resolve_and_assign_fps_with_command(
                "sid",
                None,
                &fps(&["p"]),
                10,
                None,
                Some((&instances, "token")),
            )
            .unwrap();
        let mapping = instances.resolve("token");
        let pins = store.pins("sid").unwrap();
        shared
            .with_conn(|conn| {
                conn.execute_batch(
                    "CREATE TRIGGER abort_native BEFORE INSERT ON mid_native_transition
             BEGIN SELECT RAISE(ABORT, 'native journal failure'); END;",
                )
            })
            .unwrap();
        let error = store
            .resolve_and_assign_fps_with_command(
                "sid",
                None,
                &fps(&["s"]),
                20,
                None,
                Some((&instances, "token")),
            )
            .unwrap_err();
        assert!(error.to_string().contains("native journal failure"));
        assert_eq!(store.current_conversation_key("sid", None).unwrap(), "sid");
        assert_eq!(store.pins("sid").unwrap(), pins);
        assert!(store.pins("sid\u{241f}20").unwrap().is_empty());
        assert_eq!(instances.resolve("token"), mapping);
        assert_eq!(transition_count(&store), 0);
        assert_eq!(
            shared
                .with_conn(|conn| load_next_ordinal(conn, "sid"))
                .unwrap(),
            1
        );
        shared
            .with_conn(|conn| conn.execute_batch("DROP TRIGGER abort_native;"))
            .unwrap();
        let retry = store
            .resolve_and_assign_fps("sid", None, &fps(&["s"]), 20)
            .unwrap();
        assert_eq!(retry.assigned[0].ordinal, 1);
        assert!(store
            .load_native_transition(&retry.conversation_key, None)
            .unwrap()
            .is_some());
    }

    #[test]
    fn native_transition_migrates_v4_without_inventing_history() {
        let shared = temp_store("native-v4");
        shared.migrate(MID_NAMESPACE, &MIGRATIONS[..4]).unwrap();
        shared
            .with_conn(|conn| {
                persist_epoch(conn, "sid", 10, 10)?;
                conn.execute(
                    "INSERT INTO mid_sidecar
                (session_id, next_ordinal, pins_json, history_json, updated_at_ms)
                VALUES ('sid', 42, '[]', '[]', 1)",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        let store = MidStore::from_shared(Arc::clone(&shared)).unwrap();
        assert_eq!(transition_count(&store), 0);
        assert_eq!(
            store.load_native_transition("sid\u{241f}10", None).unwrap(),
            None
        );
        assert_eq!(
            shared
                .with_conn(|conn| load_next_ordinal(conn, "sid"))
                .unwrap(),
            42
        );
        drop(store);
        let store = MidStore::from_shared(shared).unwrap();
        assert_eq!(transition_count(&store), 0);
    }

    #[test]
    fn native_transition_refuses_corruption_and_duplicate_incoming_links() {
        let shared = temp_store("native-corruption");
        let store = MidStore::from_shared(Arc::clone(&shared)).unwrap();
        store
            .resolve_and_assign_fps("sid", None, &fps(&["p"]), 10)
            .unwrap();
        let s = store
            .resolve_and_assign_fps("sid", None, &fps(&["s"]), 20)
            .unwrap();
        assert!(shared
            .with_conn(|conn| conn.execute_batch(
                "INSERT INTO mid_native_transition SELECT * FROM mid_native_transition;"
            ))
            .is_err());
        assert!(shared
            .with_conn(|conn| conn
                .execute_batch("UPDATE mid_native_transition SET resolved_epoch = prior_epoch;"))
            .is_err());
        for damage in [
            "prior_key = 'unrelated'",
            "session_id = 'other'",
            "prior_epoch = -1",
            "prior_epoch = 20, prior_key = resolved_key",
            "prior_epoch = 30",
            "resolved_epoch = 21",
        ] {
            shared
                .with_conn(|conn| {
                    conn.execute_batch(&format!(
                        "PRAGMA ignore_check_constraints = ON;
                 UPDATE mid_native_transition SET {damage};"
                    ))
                })
                .unwrap();
            assert!(
                store
                    .load_native_transition(&s.conversation_key, None)
                    .is_err(),
                "{damage}"
            );
            shared
                .with_conn(|conn| {
                    conn.execute_batch(
                        "UPDATE mid_native_transition SET session_id = 'sid', prior_key = 'sid',
                 prior_epoch = 0, resolved_epoch = 20;
                 PRAGMA ignore_check_constraints = OFF;",
                    )
                })
                .unwrap();
        }
        shared
            .with_conn(|conn| {
                conn.execute_batch("UPDATE mid_native_transition SET native_agent_id = 'aa';")
            })
            .unwrap();
        assert_eq!(
            store
                .load_native_transition(&s.conversation_key, None)
                .unwrap(),
            None
        );
        assert!(store
            .load_native_transition(&s.conversation_key, Some("aa"))
            .is_err());
        assert!(shared
            .with_conn(|conn| conn.execute_batch(
                "INSERT INTO mid_native_transition SELECT * FROM mid_native_transition;"
            ))
            .is_err());
    }

    #[test]
    fn latency_snapshot_computes_percentiles_max_and_count() {
        let stats = MidLatencyStats::default();
        for sample in 1..=100 {
            stats.record(
                std::time::Duration::from_micros(sample),
                std::time::Duration::from_micros(sample * 2),
            );
        }

        let snapshot = stats.snapshot();
        assert_eq!(
            snapshot.resolve_lock_wait_us,
            MidLatencyMetricSnapshot {
                p50_us: 50,
                p99_us: 99,
                max_us: 100,
                count: 100,
            }
        );
        assert_eq!(snapshot.fence_us.p50_us, 100);
        assert_eq!(snapshot.fence_us.p99_us, 198);
        assert_eq!(snapshot.fence_us.max_us, 200);
        assert_eq!(snapshot.fence_us.count, 100);
    }

    #[test]
    fn latency_sample_ring_is_bounded_but_count_and_max_are_lifetime_values() {
        let stats = MidLatencyStats::default();
        for sample in 1..=(MID_LATENCY_SAMPLE_CAP as u32 + 7) {
            stats.record(
                std::time::Duration::from_micros(sample as u64),
                std::time::Duration::ZERO,
            );
        }

        let snapshot = stats.snapshot().resolve_lock_wait_us;
        assert_eq!(snapshot.count, (MID_LATENCY_SAMPLE_CAP + 7) as u64);
        assert_eq!(snapshot.max_us, (MID_LATENCY_SAMPLE_CAP + 7) as u32);
        assert_eq!(
            stats
                .inner
                .resolve_lock_wait_us
                .samples
                .lock()
                .unwrap()
                .len(),
            MID_LATENCY_SAMPLE_CAP
        );
    }

    #[test]
    fn newer_mid_schema_refuses_without_changing_the_stored_ordinal() {
        let db = temp_store("ahead-mid-schema");
        let current = MidStore::from_shared(Arc::clone(&db)).unwrap();
        drop(current);
        db.with_conn(|conn| {
            conn.execute_batch("INSERT INTO mid_sidecar (session_id, next_ordinal, pins_json, history_json, updated_at_ms) VALUES ('ahead-sentinel', 42, '[]', '[]', 1);")?;
            Ok(())
        }).unwrap();
        db.migrate(
            MID_NAMESPACE,
            &[Migration {
                version: 6,
                statements: "SELECT 1;",
            }],
        )
        .unwrap();
        let error = match MidStore::from_shared(Arc::clone(&db)) {
            Ok(_) => panic!("a newer MID schema must not expose an identity writer"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("version 6"));
        assert!(error.to_string().contains("chain 5"));
        let ordinal: i64 = db
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT next_ordinal FROM mid_sidecar WHERE session_id = 'ahead-sentinel'",
                    [],
                    |row| row.get(0),
                )
            })
            .unwrap();
        assert_eq!(ordinal, 42);
    }

    #[test]
    fn migration_removes_retired_transform_output_cache() {
        let db = temp_store("retired-transform-cache");
        db.with_conn(|conn| {
            conn.execute_batch(
                "CREATE TABLE lkg (
                    session_id TEXT NOT NULL,
                    request_hash TEXT NOT NULL,
                    body BLOB NOT NULL
                );",
            )?;
            Ok(())
        })
        .unwrap();

        MidStore::from_shared(Arc::clone(&db)).unwrap();

        let remains: i64 = db
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'lkg'",
                    [],
                    |row| row.get(0),
                )
            })
            .unwrap();
        assert_eq!(remains, 0, "retired transform output cache must be deleted");
    }

    #[test]
    fn negative_now_ms_does_not_wedge_lineage_epoch() {
        assert_eq!(next_lineage_epoch(5, -1).unwrap(), 6);
        assert_eq!(next_lineage_epoch(5, i64::MIN).unwrap(), 6);
        assert!(next_lineage_epoch(u64::MAX, 1000).is_err());
        assert_eq!(next_lineage_epoch(0, -1_000).unwrap(), 1);
    }

    #[test]
    fn loaders_return_defaults_only_for_missing_rows() {
        let shared = temp_store("loader-defaults");
        let store = MidStore::from_shared(Arc::clone(&shared)).unwrap();
        shared
            .with_conn(|conn| {
                assert!(load_pins(conn, "sid", 0)?.is_empty());
                assert_eq!(load_next_ordinal(conn, "sid")?, 0);
                assert_eq!(load_epoch(conn, "sid")?, 0);
                Ok(())
            })
            .unwrap();
        drop(store);
    }

    #[test]
    fn loaders_propagate_missing_table_errors() {
        let shared = temp_store("loader-errors");
        let store = MidStore::from_shared(Arc::clone(&shared)).unwrap();
        shared
            .with_conn(|conn| {
                conn.execute_batch("DROP TABLE mid_sidecar; DROP TABLE lineage_epoch;")?;
                assert!(load_pins(conn, "sid", 100).is_err());
                assert!(load_next_ordinal(conn, "sid").is_err());
                assert!(load_epoch(conn, "sid").is_err());
                Ok(())
            })
            .unwrap();
        drop(store);
    }

    #[test]
    fn corrupt_pins_json_is_an_error_not_an_empty_state() {
        let shared = temp_store("pins-json");
        let store = MidStore::from_shared(Arc::clone(&shared)).unwrap();
        shared
            .with_conn(|conn| {
                conn.execute(
                    "INSERT INTO mid_sidecar (session_id, next_ordinal, pins_json, updated_at_ms) \
                     VALUES (?1, ?2, ?3, ?4)",
                    ("sid", 1_i64, "{not valid json", 1000_i64),
                )?;
                assert!(load_pins(conn, "sid", 100).is_err());
                Ok(())
            })
            .unwrap();
        assert!(store.pins("sid").is_err());
    }

    #[test]
    fn parent_lineage_resolution_atomically_captures_exact_command_route() {
        use crate::deferred_command::{DeferredCommandStore, EnqueueCommand};

        let shared = temp_store("atomic-command-bind");
        let mids = MidStore::from_shared(Arc::clone(&shared)).unwrap();
        let commands = DeferredCommandStore::from_shared(shared).unwrap();
        let instances = InstanceMap::new();
        commands
            .enqueue(EnqueueCommand {
                instance_token: "token".into(),
                command_id: "cmd".into(),
                keep: 20,
                clamped: false,
                created_at_ms: 10,
                enqueue_boot_id: "boot-a".into(),
                min_request_sequence: 2,
            })
            .unwrap();
        let (resolved, bound) = mids
            .resolve_and_assign_fps_with_command(
                "session",
                None,
                &fps(&["one"]),
                11,
                Some((
                    &commands,
                    AtomicCommandBind {
                        instance_token: "token",
                        request_boot_id: "boot-a",
                        request_sequence: 2,
                        project_root: "/tmp",
                        harness: "claude-code",
                        now_ms: 11,
                    },
                )),
                Some((&instances, "token")),
            )
            .unwrap();
        assert_eq!(bound.unwrap().command_id, "cmd");
        commands.publish_ready("cmd", 12).unwrap();
        let claimed = commands.claim("cmd", 12).unwrap().unwrap();
        assert_eq!(claimed.scope_key, resolved.conversation_key);
        let published = instances.resolve("token").unwrap();
        assert_eq!(published.conversation_key, resolved.conversation_key);
        assert_eq!(published.epoch, resolved.epoch);
        assert_eq!(claimed.project_root, "/tmp");
        assert_eq!(claimed.harness, "claude-code");
    }

    #[test]
    fn commit_failure_returns_without_publishing_instance_mapping() {
        let shared = temp_store("instance-publish-commit-failure");
        let mids = MidStore::from_shared(Arc::clone(&shared)).unwrap();
        let instances = InstanceMap::new();
        shared
            .with_conn(|conn| {
                conn.execute_batch(
                    "CREATE TABLE commit_parent (id INTEGER PRIMARY KEY);
                     CREATE TABLE commit_child (
                         parent_id INTEGER NOT NULL,
                         FOREIGN KEY(parent_id) REFERENCES commit_parent(id)
                             DEFERRABLE INITIALLY DEFERRED
                     );
                     CREATE TRIGGER fail_mid_commit AFTER INSERT ON mid_sidecar
                     BEGIN
                         INSERT INTO commit_child(parent_id) VALUES (1);
                     END;",
                )?;
                Ok(())
            })
            .unwrap();

        let error = mids
            .resolve_and_assign_fps_with_command(
                "session",
                None,
                &fps(&["a"]),
                100,
                None,
                Some((&instances, "token")),
            )
            .unwrap_err();

        assert!(error.to_string().contains("FOREIGN KEY constraint failed"));
        assert_eq!(instances.resolve("token"), None);
        assert!(mids.pins("session").unwrap().is_empty());
    }

    #[test]
    fn resumed_old_request_re_resolves_before_atomic_instance_publish() {
        let mids = MidStore::from_shared(temp_store("atomic-instance-publish")).unwrap();
        let instances = InstanceMap::new();

        // Model a delayed resolver that observed epoch zero but has not published.
        // A newer request switches and publishes a newer epoch first.
        let stale_snapshot = mids
            .resolve_and_assign_fps("session", None, &fps(&["a", "b"]), 100)
            .unwrap();
        let (newer, _) = mids
            .resolve_and_assign_fps_with_command(
                "session",
                None,
                &fps(&["x", "y"]),
                200,
                None,
                Some((&instances, "token")),
            )
            .unwrap();
        assert!(newer.epoch > stale_snapshot.epoch);
        assert_eq!(instances.resolve("token").unwrap().epoch, newer.epoch);

        // Reproduce the old completion-order bug directly: a delayed stale publish
        // runs after the newer publish. The live-entry monotonic belt rejects it.
        instances.upsert_parent(
            "token",
            &stale_snapshot.conversation_key,
            stale_snapshot.epoch,
            201,
        );
        assert_eq!(instances.resolve("token").unwrap().epoch, newer.epoch);

        // Even after primary-map eviction removes that belt, the resumed operation
        // enters the outer lock and fence again, then publishes committed durable state.
        assert_eq!(instances.sweep_idle(202, 0), 1);
        let (resumed, _) = mids
            .resolve_and_assign_fps_with_command(
                "session",
                None,
                &fps(&["a", "b", "c"]),
                300,
                None,
                Some((&instances, "token")),
            )
            .unwrap();

        let published = instances.resolve("token").unwrap();
        assert!(resumed.epoch >= newer.epoch);
        assert!(resumed.epoch > stale_snapshot.epoch);
        assert_eq!(published.epoch, resumed.epoch);
        assert_eq!(published.conversation_key, resumed.conversation_key);
    }

    #[test]
    fn subagent_resolution_cannot_bind_parent_command() {
        use crate::deferred_command::{DeferredCommandStore, EnqueueCommand};

        let shared = temp_store("subagent-command-bind");
        let mids = MidStore::from_shared(Arc::clone(&shared)).unwrap();
        let commands = DeferredCommandStore::from_shared(shared).unwrap();
        let instances = InstanceMap::new();
        commands
            .enqueue(EnqueueCommand {
                instance_token: "token".into(),
                command_id: "cmd".into(),
                keep: 20,
                clamped: false,
                created_at_ms: 10,
                enqueue_boot_id: "boot-a".into(),
                min_request_sequence: 1,
            })
            .unwrap();
        let (_, bound) = mids
            .resolve_and_assign_fps_with_command(
                "session",
                Some("abc"),
                &fps(&["one"]),
                11,
                Some((
                    &commands,
                    AtomicCommandBind {
                        instance_token: "token",
                        request_boot_id: "boot-a",
                        request_sequence: 1,
                        project_root: "/tmp",
                        harness: "claude-code",
                        now_ms: 11,
                    },
                )),
                Some((&instances, "token")),
            )
            .unwrap();
        assert!(bound.is_none());
        assert_eq!(instances.resolve("token"), None);
        assert_eq!(commands.snapshot(12).unwrap().awaiting_trigger.count, 1);
    }

    #[test]
    fn parent_append_does_not_switch_epoch() {
        let store = MidStore::from_shared(temp_store("append")).unwrap();
        let r1 = store
            .resolve_and_assign_fps("sid", None, &fps(&["a", "b"]), 1000)
            .unwrap();
        assert!(!r1.switched);
        assert_eq!(r1.epoch, 0);
        // Bare session_id at epoch 0 (backward-compat).
        assert_eq!(r1.conversation_key, "sid");

        // Append: prior is a prefix of current → no switch, key unchanged.
        let r2 = store
            .resolve_and_assign_fps("sid", None, &fps(&["a", "b", "c"]), 1001)
            .unwrap();
        assert!(!r2.switched);
        assert_eq!(r2.conversation_key, "sid");
        assert_eq!(
            r2.assigned.iter().map(|a| a.ordinal).collect::<Vec<_>>(),
            vec![0, 1, 2]
        );
    }

    #[test]
    fn prefix_preserving_revert_does_not_switch() {
        let store = MidStore::from_shared(temp_store("revert")).unwrap();
        store
            .resolve_and_assign_fps("sid", None, &fps(&["a", "b", "c"]), 1000)
            .unwrap();
        // Revert: current [a,b] IS a prefix of prior [a,b,c] → NOT a switch (MC's
        // surviving-prefix arm handles it).
        let r = store
            .resolve_and_assign_fps("sid", None, &fps(&["a", "b"]), 1001)
            .unwrap();
        assert!(!r.switched, "a prefix-preserving revert must not switch");
        assert_eq!(r.epoch, 0);
        assert_eq!(r.conversation_key, "sid");
    }

    #[test]
    fn non_prefix_rewrite_switches_epoch_and_forks_key() {
        let store = MidStore::from_shared(temp_store("clear")).unwrap();
        store
            .resolve_and_assign_fps("sid", None, &fps(&["a", "b", "c"]), 1000)
            .unwrap();
        // /clear: new array [x] shares NO prefix with [a,b,c] → switch. Epoch bumps
        // to max(now_ms, 1) = now_ms, and the key forks to the new epoch.
        let now = 1_783_420_000_000_i64;
        let r = store
            .resolve_and_assign_fps("sid", None, &fps(&["x"]), now)
            .unwrap();
        assert!(r.switched, "a non-prefix rewrite must switch");
        assert_eq!(r.epoch, now as u64);
        assert_eq!(r.conversation_key, format!("sid\u{241f}{now}"));
        // The replaced conversation used 0, 1 and 2, so the message replacing them is 3.
        // Restarting at 0 would give two different messages the same name within one
        // session, which anything holding the earlier numbering cannot then interpret.
        assert_eq!(
            r.assigned.iter().map(|a| a.ordinal).collect::<Vec<_>>(),
            vec![3]
        );

        // The old-key pins are untouched: re-resolving the OLD key (epoch 0, i.e.
        // bare "sid") would still see [a,b,c]'s state, proving nothing was written
        // under it during the switch. The new epoch is now durable.
        let epoch_after = store
            .resolve_and_assign_fps("sid", None, &fps(&["x", "y"]), now + 1)
            .unwrap();
        assert!(
            !epoch_after.switched,
            "extending the new lineage is an append"
        );
        assert_eq!(
            epoch_after.epoch, now as u64,
            "epoch persisted across passes"
        );
        assert_eq!(epoch_after.conversation_key, format!("sid\u{241f}{now}"));
    }

    /// A switch is the only moment both ends of the link exist together: the previous
    /// epoch is overwritten in the same transaction that mints the new one. Whoever
    /// wants to carry the earlier conversation's history forward has to be handed both
    /// keys here or reconstruct them from state that no longer exists.
    #[test]
    fn a_switch_names_the_conversation_it_replaced() {
        let store = MidStore::from_shared(temp_store("prior")).unwrap();
        let first = store
            .resolve_and_assign_fps("sid", None, &fps(&["a", "b", "c"]), 1000)
            .unwrap();
        assert_eq!(first.prior, None, "an ordinary pass replaces nothing");

        let now = 1_783_420_000_000_i64;
        let switched = store
            .resolve_and_assign_fps("sid", None, &fps(&["x"]), now)
            .unwrap();

        let prior = switched.prior.expect("a switch replaced a conversation");
        assert_eq!(
            prior.conversation_key, first.conversation_key,
            "the replaced key is the one the previous pass resolved under"
        );
        assert_eq!(prior.epoch, first.epoch);
        assert_ne!(
            prior.conversation_key, switched.conversation_key,
            "the two ends of the link must be different conversations"
        );

        let extended = store
            .resolve_and_assign_fps("sid", None, &fps(&["x", "y"]), now + 1)
            .unwrap();
        assert_eq!(
            extended.prior, None,
            "extending a lineage replaces nothing, so there is no link to report"
        );
    }

    /// A subagent reads the parent's epoch and never switches, so it can never report a
    /// replacement: doing so would offer a parent's conversation as a subagent's
    /// ancestor.
    #[test]
    fn a_subagent_never_reports_a_replacement() {
        let store = MidStore::from_shared(temp_store("prior-sub")).unwrap();
        let resolved = store
            .resolve_and_assign_fps("sid", Some("agent-a"), &fps(&["a"]), 1000)
            .unwrap();
        assert_eq!(resolved.prior, None);

        let rewritten = store
            .resolve_and_assign_fps("sid", Some("agent-a"), &fps(&["z"]), 2000)
            .unwrap();
        assert!(!rewritten.switched);
        assert_eq!(rewritten.prior, None);
    }

    #[test]
    fn trailing_swap_side_request_does_not_switch_epoch() {
        // Reproduces the Claude Code spinner side-request fork: a real N-message array,
        // then a side-request that reuses the first N-1 messages and swaps ONLY the last
        // (equal length, match_len == prior_len-1). The real turn after it presents the
        // same shape. Neither must fork the lineage.
        let store = MidStore::from_shared(temp_store("trailing-swap")).unwrap();
        // Real turn: [a,b,c,d] (4 msgs).
        store
            .resolve_and_assign_fps("sid", None, &fps(&["a", "b", "c", "d"]), 1000)
            .unwrap();
        // SPINNER side-request: [a,b,c,SPIN] — reuses a,b,c, swaps the last. Equal
        // length, only the last differs → trailing swap, NOT a switch.
        let spin = store
            .resolve_and_assign_fps("sid", None, &fps(&["a", "b", "c", "SPIN"]), 1001)
            .unwrap();
        assert!(
            !spin.switched,
            "a spinner trailing-swap must not fork the lineage"
        );
        assert_eq!(
            spin.conversation_key, "sid",
            "key stays on the base lineage"
        );
        // Next REAL turn: [a,b,c,REAL] — again a trailing swap vs the spinner's pins.
        // Must self-heal: no fork, and the real last message re-mints a fresh ordinal
        // (superseding the spinner's ephemeral pin), never reusing the SPIN mid.
        let real = store
            .resolve_and_assign_fps("sid", None, &fps(&["a", "b", "c", "REAL"]), 1002)
            .unwrap();
        assert!(
            !real.switched,
            "the real turn after a spinner must not fork either"
        );
        assert_eq!(real.conversation_key, "sid");
        // Then a genuine APPEND continues cleanly on the same lineage.
        let cont = store
            .resolve_and_assign_fps("sid", None, &fps(&["a", "b", "c", "REAL", "e"]), 1003)
            .unwrap();
        assert!(
            !cont.switched,
            "appending after the healed swap is a normal append"
        );
        assert_eq!(cont.conversation_key, "sid");
    }

    #[test]
    fn single_message_total_rewrite_still_switches_not_a_trailing_swap() {
        // The prior_len<=1 floor: at prior_len==1, "match_len == prior_len-1" is
        // match_len==0 = TOTAL divergence ([a] -> [b], no shared prefix). That is a
        // legitimate lineage rewrite that MUST switch — it is NOT a trailing swap (a
        // trailing swap requires a real preserved prefix, prior_len>=2).
        let store = MidStore::from_shared(temp_store("single-rewrite")).unwrap();
        store
            .resolve_and_assign_fps("sid", None, &fps(&["a"]), 1000)
            .unwrap();
        let now = 1_783_420_000_000_i64;
        let r = store
            .resolve_and_assign_fps("sid", None, &fps(&["b"]), now)
            .unwrap();
        assert!(
            r.switched,
            "a single-message total rewrite (no shared prefix) must switch, not be excused as a trailing swap"
        );
        assert_eq!(r.conversation_key, format!("sid\u{241f}{now}"));
    }

    #[test]
    fn two_message_last_only_swap_is_a_trailing_swap_not_a_switch() {
        // The boundary case of the floor: prior_len==2, match_len==1 (first message
        // preserved, second swapped) IS a trailing swap — a real 1-message prefix
        // survives, so it must not switch.
        let store = MidStore::from_shared(temp_store("two-msg-swap")).unwrap();
        store
            .resolve_and_assign_fps("sid", None, &fps(&["a", "b"]), 1000)
            .unwrap();
        let r = store
            .resolve_and_assign_fps("sid", None, &fps(&["a", "c"]), 1001)
            .unwrap();
        assert!(
            !r.switched,
            "prior_len==2 with the first message preserved is a trailing swap, not a switch"
        );
        assert_eq!(r.conversation_key, "sid");
    }

    #[test]
    fn swap_plus_append_side_request_does_not_switch() {
        // The ex183 real shape: a spinner drops prior's ephemeral last message AND appends
        // (a <system-reminder> + a nudge) → match_len==prior_len-1 with current_len>prior_len.
        // prior [a,b,c,d] → side-request [a,b,c,X,Y]: match_len=3, prior_len=4, current_len=5.
        let store = MidStore::from_shared(temp_store("swap-append")).unwrap();
        store
            .resolve_and_assign_fps("sid", None, &fps(&["a", "b", "c", "d"]), 1000)
            .unwrap();
        let r = store
            .resolve_and_assign_fps("sid", None, &fps(&["a", "b", "c", "X", "Y"]), 1001)
            .unwrap();
        assert!(
            !r.switched,
            "swap+append side-request (match_len==prior_len-1) must not fork"
        );
        assert_eq!(r.conversation_key, "sid");
    }

    #[test]
    fn swap_plus_multi_append_does_not_switch_generalization() {
        // The structural generalization (current_len >= prior_len): prior's full
        // [0..prior_len-1] prefix is preserved, last swapped, TWO appended. Still a
        // trailing side-request, still must not fork. prior [a,b,c] → [a,b,X,Y,Z]:
        // match_len=2, prior_len=3, current_len=5.
        let store = MidStore::from_shared(temp_store("swap-multi-append")).unwrap();
        store
            .resolve_and_assign_fps("sid", None, &fps(&["a", "b", "c"]), 1000)
            .unwrap();
        let r = store
            .resolve_and_assign_fps("sid", None, &fps(&["a", "b", "X", "Y", "Z"]), 1001)
            .unwrap();
        assert!(
            !r.switched,
            "any current_len>=prior_len with match_len==prior_len-1 preserves the full prior prefix → not a switch"
        );
        assert_eq!(r.conversation_key, "sid");
    }

    #[test]
    fn deeper_divergence_still_switches_not_a_trailing_side_request() {
        // The negative boundary of the generalization: a divergence that drops MORE than
        // just prior's last message (match_len < prior_len-1) is NOT a trailing side-
        // request and must still switch. prior [a,b,c,d] → [a,b,W,Z]: match_len=2,
        // prior_len=4 (match_len=2 != prior_len-1=3), current_len=4. A real non-prefix
        // rewrite of the tail-2 → switch.
        let store = MidStore::from_shared(temp_store("deeper-diverge")).unwrap();
        store
            .resolve_and_assign_fps("sid", None, &fps(&["a", "b", "c", "d"]), 1000)
            .unwrap();
        let now = 1_783_420_000_000_i64;
        let r = store
            .resolve_and_assign_fps("sid", None, &fps(&["a", "b", "W", "Z"]), now)
            .unwrap();
        assert!(
            r.switched,
            "a divergence deeper than prior's last message (match_len < prior_len-1) must still switch"
        );
        assert_eq!(r.conversation_key, format!("sid\u{241f}{now}"));
    }

    #[test]
    fn append_then_trailing_swap_both_stay_on_lineage() {
        // The real cap129→130→131 sequencing: a real turn, then a SPINNER that APPENDS
        // (match_len == prior_len, an extend the base condition already excludes from
        // switch), then a real turn that TRAILING-SWAPS the spinner's last message.
        // Neither the append nor the swap may fork the lineage.
        let store = MidStore::from_shared(temp_store("append-then-swap")).unwrap();
        let r1 = store
            .resolve_and_assign_fps("sid", None, &fps(&["a", "b", "c", "d"]), 1000)
            .unwrap();
        assert!(!r1.switched);
        // Spinner APPENDS 2 messages (a,b,c,d preserved + e + SPIN): match_len==prior_len=4.
        let r2 = store
            .resolve_and_assign_fps("sid", None, &fps(&["a", "b", "c", "d", "e", "SPIN"]), 1001)
            .unwrap();
        assert!(
            !r2.switched,
            "an append (even a spinner's) is an extend, not a switch"
        );
        assert_eq!(r2.conversation_key, "sid");
        // Real turn TRAILING-SWAPS the spinner's last (a,b,c,d,e preserved, SPIN→REAL).
        let r3 = store
            .resolve_and_assign_fps("sid", None, &fps(&["a", "b", "c", "d", "e", "REAL"]), 1002)
            .unwrap();
        assert!(
            !r3.switched,
            "the trailing swap after the append must not fork"
        );
        assert_eq!(r3.conversation_key, "sid");
    }

    #[test]
    fn spinner_swap_mints_fresh_ordinal_never_reuses_spinner_ordinal() {
        // Self-heal at the ORDINAL level: after a spinner mints an ordinal for its
        // ephemeral last message, the real turn that swaps it must mint a FRESH ordinal,
        // never reuse the spinner's — so the spinner's ephemeral mid is dropped, not
        // resurrected onto real content (the consumer-audit concern).
        let store = MidStore::from_shared(temp_store("swap-ordinal")).unwrap();
        // Real [a,b,c] → ordinals 0,1,2; next_ordinal = 3.
        store
            .resolve_and_assign_fps("sid", None, &fps(&["a", "b", "c"]), 1000)
            .unwrap();
        // Spinner [a,b,SPIN] → reuse 0,1 for a,b; mint ordinal 3 for SPIN.
        let spin = store
            .resolve_and_assign_fps("sid", None, &fps(&["a", "b", "SPIN"]), 1001)
            .unwrap();
        assert!(!spin.switched);
        let spin_last_ord = spin.assigned.last().unwrap().ordinal;
        // Real swap [a,b,REAL] → reuse 0,1; mint a FRESH ordinal (4) for REAL.
        let real = store
            .resolve_and_assign_fps("sid", None, &fps(&["a", "b", "REAL"]), 1002)
            .unwrap();
        assert!(!real.switched);
        let real_last_ord = real.assigned.last().unwrap().ordinal;
        assert_ne!(
            real_last_ord, spin_last_ord,
            "the real turn must mint a fresh ordinal, never reuse the spinner's ephemeral ordinal"
        );
        assert!(
            real_last_ord > spin_last_ord,
            "ordinals are monotonic; the real turn's mid is strictly newer than the spinner's"
        );
        // The reused prefix [a,b] keeps ordinals 0,1 on both passes.
        assert_eq!(real.assigned[0].ordinal, 0);
        assert_eq!(real.assigned[1].ordinal, 1);
    }

    #[test]
    fn switch_rolls_back_epoch_when_the_new_pin_write_fails() {
        let shared = temp_store("switch-atomic");
        let store = MidStore::from_shared(Arc::clone(&shared)).unwrap();
        store
            .resolve_and_assign_fps("sid", None, &fps(&["a", "b"]), 1000)
            .unwrap();

        let now = 1_783_420_000_000_i64;
        let switched_key = format!("sid\u{241f}{now}");
        shared
            .with_conn(|conn| {
                conn.execute_batch(&format!(
                    "CREATE TRIGGER fail_switch_pin_write \
                     BEFORE INSERT ON mid_sidecar \
                     WHEN NEW.session_id = '{switched_key}' \
                     BEGIN \
                         SELECT RAISE(FAIL, 'block new lineage pin write'); \
                     END;"
                ))?;
                Ok(())
            })
            .unwrap();

        let err = store
            .resolve_and_assign_fps("sid", None, &fps(&["z"]), now)
            .unwrap_err();
        assert!(
            err.to_string().contains("block new lineage pin write"),
            "the forced pin-write failure must reach the caller"
        );
        assert_eq!(
            store.current_conversation_key("sid", None).unwrap(),
            "sid",
            "the epoch bump must roll back when the fresh pin write fails"
        );
        assert_eq!(store.pins("sid").unwrap().len(), 2);
        assert!(store.pins(&switched_key).unwrap().is_empty());
    }

    /// A damaged stored epoch is refused, and nothing downstream is published.
    ///
    /// The valuable half is the second assertion: a resolution that fails must leave no
    /// trace, because the instance mapping is what later requests use to find this
    /// conversation, and one published for a resolution that did not happen would point at
    /// a lineage that does not exist.
    ///
    /// This once reached the epoch-overflow backstop by storing a negative value, which
    /// loaded as the top of the range. That value is now refused where it is read, so the
    /// backstop is no longer reachable from stored state: an epoch is a wall-clock
    /// millisecond, the driver refuses to write anything above the signed range, and adding
    /// one to the largest storable value still fits. The backstop stays as a backstop; this
    /// test asserts the behaviour that actually occurs.
    #[test]
    fn switch_fails_closed_when_the_epoch_is_already_exhausted() {
        let shared = temp_store("epoch-overflow");
        let store = MidStore::from_shared(Arc::clone(&shared)).unwrap();
        let instances = InstanceMap::new();
        let corrupt_epoch = u64::MAX;
        let corrupt_key = conversation_key("sid", None, corrupt_epoch);
        let pins_json = serde_json::to_string(&vec![PinRow {
            ordinal: 0,
            content_fp: fps(&["a"])[0].content_fp.clone(),
            identity_fp: None,
        }])
        .unwrap();

        shared
            .with_conn(|conn| {
                conn.execute(
                    "INSERT INTO lineage_epoch (session_id, current_epoch, updated_at_ms) \
                     VALUES (?1, ?2, ?3)",
                    ("sid", -1_i64, 1000_i64),
                )?;
                conn.execute(
                    "INSERT INTO mid_sidecar (session_id, next_ordinal, pins_json, updated_at_ms) \
                     VALUES (?1, ?2, ?3, ?4)",
                    (&corrupt_key, 1_i64, &pins_json, 1000_i64),
                )?;
                Ok(())
            })
            .unwrap();

        let err = store
            .resolve_and_assign_fps_with_command(
                "sid",
                None,
                &fps(&["z"]),
                2000,
                None,
                Some((&instances, "token")),
            )
            .unwrap_err();
        assert!(
            err.to_string().contains("-1"),
            "the refusal must name the offending value so it points at the damaged row: {err}"
        );
        assert_eq!(
            instances.resolve("token"),
            None,
            "a rejected resolution must not publish an instance mapping"
        );
    }

    #[test]
    fn subagent_reads_parent_epoch_and_never_switches() {
        let store = MidStore::from_shared(temp_store("subagent")).unwrap();
        // Parent /clear first → parent epoch is now `now`.
        let now = 1_783_420_000_000_i64;
        store
            .resolve_and_assign_fps("sid", None, &fps(&["a", "b"]), 1000)
            .unwrap();
        let sw = store
            .resolve_and_assign_fps("sid", None, &fps(&["z"]), now)
            .unwrap();
        assert!(sw.switched);

        // A subagent keyed under the SAME session reads the parent's current epoch,
        // and even a non-prefix subagent array does NOT bump (subagents can't /clear).
        let sub = store
            .resolve_and_assign_fps("sid", Some("a4668d5e"), &fps(&["sub1"]), now + 1)
            .unwrap();
        assert!(!sub.switched, "a subagent never switches the lineage epoch");
        assert_eq!(sub.epoch, now as u64, "subagent reads the parent's epoch");
        assert_eq!(
            sub.conversation_key,
            format!("sid\u{241f}a4668d5e\u{241f}{now}"),
            "subagent key carries the parent's current epoch"
        );

        // A second, distinct subagent gets a distinct key at the same epoch.
        let sub2 = store
            .resolve_and_assign_fps("sid", Some("ab31d7e1"), &fps(&["sub2"]), now + 2)
            .unwrap();
        assert_ne!(sub.conversation_key, sub2.conversation_key);
    }

    #[test]
    fn epoch_persists_across_store_reopen() {
        // The epoch must survive a proxy restart (it's the durable generation the MC
        // bind depends on). Reopen the same on-disk store and confirm the epoch and
        // key are recovered, not reset.
        let shared = temp_store("reopen");
        let now = 1_783_420_000_000_i64;
        {
            let store = MidStore::from_shared(Arc::clone(&shared)).unwrap();
            store
                .resolve_and_assign_fps("sid", None, &fps(&["a", "b"]), 1000)
                .unwrap();
            let sw = store
                .resolve_and_assign_fps("sid", None, &fps(&["q"]), now)
                .unwrap();
            assert!(sw.switched);
        }
        // Re-attach (same Arc'd store handle stands in for a reopen of the same db).
        let store2 = MidStore::from_shared(shared).unwrap();
        let r = store2
            .resolve_and_assign_fps("sid", None, &fps(&["q", "r"]), now + 5)
            .unwrap();
        assert_eq!(r.epoch, now as u64, "epoch recovered, not reset to 0");
        assert_eq!(r.conversation_key, format!("sid\u{241f}{now}"));
    }

    #[test]
    fn assigns_and_persists_across_passes() {
        let store = MidStore::from_shared(temp_store("persist")).unwrap();
        let t1 = store
            .assign_and_persist("s1", &[msg("a"), msg("b")], 1000)
            .unwrap();
        assert_eq!(t1.iter().map(|a| a.ordinal).collect::<Vec<_>>(), vec![0, 1]);

        // Next pass appends; a/b keep their mids, c is fresh — proving the pin
        // survived the round-trip through sqlite.
        let t2 = store
            .assign_and_persist("s1", &[msg("a"), msg("b"), msg("c")], 1001)
            .unwrap();
        assert_eq!(
            t2.iter().map(|a| a.ordinal).collect::<Vec<_>>(),
            vec![0, 1, 2]
        );
    }

    #[test]
    fn marker_relocation_does_not_churn_persisted_mid() {
        let store = MidStore::from_shared(temp_store("marker")).unwrap();
        let marked = json!({"role":"user","content":[{"type":"text","text":"t","cache_control":{"type":"ephemeral"}}]});
        let unmarked = json!({"role":"user","content":[{"type":"text","text":"t"}]});
        // Turn 1: message carries the marker (it's last).
        let t1 = store
            .assign_and_persist("s1", &[msg("u0"), marked], 1000)
            .unwrap();
        // Turn 2: a newer message arrives, the marker relocates off the prior last.
        let t2 = store
            .assign_and_persist("s1", &[msg("u0"), unmarked, msg("u2")], 1001)
            .unwrap();
        assert_eq!(
            t2[1].ordinal, t1[1].ordinal,
            "prior last message keeps its mid"
        );
        assert_eq!(t2[2].ordinal, 2);
    }

    /// End-to-end through the store: the spinner-displacement recovery persists —
    /// the returning message recovers its original mid across separate calls (and
    /// therefore across restarts, since state round-trips through SQLite each call).
    #[test]
    fn store_spinner_return_recovers_original_mid() {
        let store = MidStore::from_shared(temp_store("spinner-recovery")).unwrap();
        store
            .resolve_and_assign_fps("sid", None, &fps(&["a", "b", "c", "d"]), 1000)
            .unwrap();
        let spin = store
            .resolve_and_assign_fps("sid", None, &fps(&["a", "b", "c", "SPIN"]), 1001)
            .unwrap();
        assert!(!spin.switched);
        assert_eq!(spin.assigned[3].ordinal, 4, "spinner mints fresh");
        let real = store
            .resolve_and_assign_fps("sid", None, &fps(&["a", "b", "c", "d", "e"]), 1002)
            .unwrap();
        assert!(!real.switched);
        assert_eq!(
            real.assigned.iter().map(|a| a.ordinal).collect::<Vec<_>>(),
            vec![0, 1, 2, 3, 5],
            "d recovers its pre-spinner ordinal through the persisted history"
        );
        assert_eq!(real.assigned[3].mid, "ccm-3");
    }

    /// A lineage switch starts the new key with EMPTY history: content from the old
    /// epoch never recovers across the fork.
    #[test]
    fn switch_starts_with_empty_history() {
        let store = MidStore::from_shared(temp_store("switch-empty-history")).unwrap();
        store
            .resolve_and_assign_fps("sid", None, &fps(&["a", "b", "c"]), 1000)
            .unwrap();
        // Non-prefix rewrite → switch.
        let switched = store
            .resolve_and_assign_fps("sid", None, &fps(&["x", "y"]), 2000)
            .unwrap();
        assert!(switched.switched);
        // The replaced conversation used 0, 1 and 2, so the two messages replacing them
        // are 3 and 4.
        assert_eq!(
            switched
                .assigned
                .iter()
                .map(|a| a.ordinal)
                .collect::<Vec<_>>(),
            vec![3, 4]
        );
        // "a" was the replaced conversation's first message and now returns as the third
        // message of this one. It must be treated as new rather than recovering what it
        // was called before, since the two conversations share no history.
        let ret = store
            .resolve_and_assign_fps("sid", None, &fps(&["x", "y", "a"]), 2001)
            .unwrap();
        assert!(!ret.switched);
        assert_eq!(
            ret.assigned[2].ordinal, 5,
            "old-epoch content never recovers across a switch"
        );
        assert_ne!(
            ret.assigned[2].ordinal, 0,
            "recovering the replaced conversation's name would carry its history across"
        );
    }

    /// A replacement continues the session's numbering instead of restarting it.
    ///
    /// Both directions are pinned together because they look like the same rule from
    /// either side alone: a conversation that replaces another counts on from where that
    /// one stopped, and a conversation with nothing behind it starts at the beginning.
    /// Restarting in the first case gives two messages the same name within one session,
    /// which anything holding the earlier numbering reads as a message it already knows.
    #[test]
    fn a_replacement_counts_on_and_a_first_conversation_does_not() {
        let store = MidStore::from_shared(temp_store("switch-base")).unwrap();

        let first = store
            .resolve_and_assign_fps("sid", None, &fps(&["a", "b", "c", "d"]), 1000)
            .unwrap();
        assert!(!first.switched, "nothing precedes the first conversation");
        assert_eq!(
            first.assigned.first().map(|a| a.ordinal),
            Some(0),
            "a conversation with nothing behind it starts at the beginning"
        );

        let replaced = store
            .resolve_and_assign_fps("sid", None, &fps(&["x", "y"]), 2000)
            .unwrap();
        assert!(replaced.switched);
        assert_eq!(
            replaced
                .assigned
                .iter()
                .map(|a| a.ordinal)
                .collect::<Vec<_>>(),
            vec![4, 5],
            "four messages were used, so the replacement starts at the fifth"
        );
        assert!(
            replaced.assigned.iter().all(|a| a.ordinal >= 4),
            "no message may reuse a name the replaced conversation already used"
        );

        // And a second replacement continues from the first one's end rather than from
        // the original conversation's, so the numbering never goes backwards however
        // many times the history is replaced.
        let again = store
            .resolve_and_assign_fps("sid", None, &fps(&["p"]), 3000)
            .unwrap();
        assert!(again.switched);
        assert_eq!(again.assigned.first().map(|a| a.ordinal), Some(6));
    }

    /// A damaged lineage epoch is refused rather than followed.
    ///
    /// The column holds a wall-clock millisecond and is only ever written by this code, so
    /// a negative value means the row was damaged from outside. Following it would relocate
    /// the conversation to a lineage holding none of its history, which is indistinguishable
    /// downstream from a conversation that has only just begun -- the damage would be
    /// invisible precisely because the result looks ordinary. Refusing leaves the request to
    /// be forwarded unchanged, which loses compaction for that turn and nothing else.
    ///
    /// Asserting the error alone would not fence this: the value must not be USED. So the
    /// test also proves the conversation is still where it was.
    #[test]
    fn a_damaged_lineage_epoch_is_refused_rather_than_followed() {
        let shared = temp_store("damaged-epoch");
        let store = MidStore::from_shared(Arc::clone(&shared)).unwrap();
        let fps = vec![MessageFps {
            content_fp: "a".into(),
            identity_fp: None,
        }];
        let healthy = store
            .resolve_and_assign_fps_with_command("sess", None, &fps, 1, None, None)
            .unwrap()
            .0;

        // Resolution works on this store before the damage, so a refusal afterwards is
        // attributable to the damage rather than to a store that never resolved anything.
        assert_eq!(healthy.conversation_key, "sess");

        store
            .store
            .with_conn(|conn| {
                conn.execute(
                    "INSERT INTO lineage_epoch (session_id, current_epoch, updated_at_ms) \
                     VALUES (?1, -1, 1) \
                     ON CONFLICT(session_id) DO UPDATE SET current_epoch = -1",
                    ("sess",),
                )?;
                Ok(())
            })
            .unwrap();

        let result = store.resolve_and_assign_fps_with_command("sess", None, &fps, 2, None, None);
        assert!(
            result.is_err(),
            "a damaged epoch was accepted and produced key {:?}",
            result.map(|(r, _)| r.conversation_key)
        );

        // The effect, not the report: nothing was written under a fabricated lineage.
        let stray = store
            .pins("sess\u{241f}18446744073709551615")
            .expect("reading pins must still work");
        assert!(
            stray.is_empty(),
            "the conversation was relocated to a lineage minted from the damaged value"
        );
    }

    /// A damaged ordinal high-water mark is refused where it is read.
    ///
    /// Unlike the epoch, this value is never silently followed: casting it produces a
    /// number the rest of the path cannot use, so the request fails either way. What the
    /// guard buys is the DESCRIPTION. Refused at the read, the error names a value out of
    /// range; left to fail downstream it surfaces as an arithmetic or conversion failure
    /// somewhere in assignment, which reads as a conversation of impossible length rather
    /// than a damaged row, and sends an operator looking for the wrong thing.
    ///
    /// So this asserts that the error NAMES THE OFFENDING VALUE. Outcome alone cannot tell
    /// the two apart, both being failures; the value is what points at the row.
    #[test]
    fn a_damaged_ordinal_high_water_is_refused_where_it_is_read() {
        let shared = temp_store("damaged-ordinal");
        let store = MidStore::from_shared(Arc::clone(&shared)).unwrap();
        let fps = vec![MessageFps {
            content_fp: "a".into(),
            identity_fp: None,
        }];
        store
            .resolve_and_assign_fps_with_command("sess", None, &fps, 1, None, None)
            .unwrap();

        store
            .store
            .with_conn(|conn| {
                conn.execute("UPDATE mid_sidecar SET next_ordinal = -1", ())?;
                Ok(())
            })
            .unwrap();

        let err = store
            .resolve_and_assign_fps_with_command("sess", None, &fps, 2, None, None)
            .expect_err("a damaged ordinal was accepted");
        let described = format!("{err:?}");
        assert!(
            described.contains("-1"),
            "the error does not name the offending value, so it describes the consequence \
             rather than the damage: {described}"
        );
    }

    /// An identity the store never minted is refused where the pin is read.
    ///
    /// The prefix-reuse path copies pinned ordinals straight through without consulting the
    /// high-water mark, so a damaged pin beyond it is handed out as though it were real.
    /// Worse than the wrong identity is what follows: the mark does not move, so the next
    /// pass mints BELOW the reused ordinal, the sequence comes out decreasing, and every
    /// later pass is refused. The conversation is wedged permanently rather than degraded
    /// for one turn, which is why this is refused at the read.
    ///
    /// The first assertion resolves an undamaged conversation on the same store, since a
    /// refusal afterwards would prove nothing if resolution never worked here at all.
    #[test]
    fn an_identity_beyond_the_high_water_mark_is_refused_where_it_is_read() {
        let store = MidStore::from_shared(temp_store("pins-beyond-mark")).unwrap();
        store
            .resolve_and_assign_fps("sid", None, &fps(&["a", "b"]), 1000)
            .unwrap();
        assert!(
            store
                .resolve_and_assign_fps("sid", None, &fps(&["a", "b"]), 1001)
                .is_ok(),
            "an undamaged conversation did not resolve, so a later refusal proves nothing"
        );

        // Stand in for a row damaged from outside: move the active pins beyond the mark
        // while leaving the mark itself intact, which is the state this refuses.
        let forged = store
            .store
            .with_conn_fenced(|conn| {
                let pins: String = conn.query_row(
                    "SELECT pins_json FROM mid_sidecar WHERE session_id='sid'",
                    [],
                    |r| r.get(0),
                )?;
                let bumped = pins
                    .replace("\"ordinal\":0", "\"ordinal\":90")
                    .replace("\"ordinal\":1", "\"ordinal\":91");
                conn.execute(
                    "UPDATE mid_sidecar SET pins_json=?1 WHERE session_id='sid'",
                    (&bumped,),
                )
            })
            .unwrap();
        assert_eq!(forged, 1, "the damage was not written");
        assert!(
            store.pins("sid").is_err(),
            "the damaged pin survived to be read, so the assertion below is meaningless"
        );

        let refused = store.resolve_and_assign_fps("sid", None, &fps(&["a", "b"]), 1002);
        let err = refused.expect_err("an identity the store never minted was handed out");
        let described = format!("{err:?}");
        assert!(
            described.contains("90"),
            "the error does not name the offending pin, so it describes the consequence \
             rather than the damage: {described}"
        );
    }

    /// Two different messages must never be given the same identity.
    ///
    /// Identities are stable so that a message keeps one name across turns; the whole
    /// mechanism is worthless if a name can refer to two different messages, and worse
    /// than worthless downstream, where a consumer that has seen both will hold a record
    /// of a message whose content changed under a fixed name.
    ///
    /// Reaching that state requires a damaged row -- pins carrying identities at or above
    /// the high-water mark, so the next mint hands out one that is already in use. The test
    /// writes exactly that row, then requires the assignment to be refused.
    ///
    /// The undamaged assignment runs FIRST on the same store, because "no duplicate
    /// identities were produced" is also true of a store that produced nothing at all.
    #[test]
    fn two_messages_are_never_given_the_same_identity() {
        let shared = temp_store("duplicate-identity");
        let store = MidStore::from_shared(Arc::clone(&shared)).unwrap();

        let healthy = store
            .resolve_and_assign_fps("sid", None, &fps(&["a", "b"]), 1000)
            .unwrap();
        let names: Vec<String> = healthy.assigned.iter().map(|a| a.mid.clone()).collect();
        assert_eq!(
            names.len(),
            2,
            "the apparatus assigned nothing, so the absence checked below proves nothing"
        );
        assert_ne!(names[0], names[1], "healthy assignment reused an identity");

        // Damage: the pins keep identities 0 and 1 while the high-water mark is rewound to
        // 1, so the next message minted would be handed the identity already held by the
        // second one.
        shared
            .with_conn(|conn| {
                let rows = conn.execute(
                    "UPDATE mid_sidecar SET next_ordinal = 1 WHERE session_id = ?1",
                    ("sid",),
                )?;
                assert_eq!(rows, 1, "the damage did not apply, so this proves nothing");
                Ok(())
            })
            .unwrap();

        let result = store.resolve_and_assign_fps("sid", None, &fps(&["a", "b", "c"]), 2000);
        let assigned = result
            .as_ref()
            .map(|r| r.assigned.iter().map(|a| a.mid.clone()).collect::<Vec<_>>())
            .unwrap_or_default();
        let mut distinct = assigned.clone();
        distinct.sort();
        distinct.dedup();
        assert_eq!(
            assigned.len(),
            distinct.len(),
            "two messages were given the same identity: {assigned:?}"
        );
        assert!(
            result.is_err(),
            "a damaged high-water mark was accepted rather than refused"
        );
    }

    /// A message is never given an identity the store does not know it issued.
    ///
    /// Recovery exists so a message that leaves its position and returns unchanged keeps
    /// its original name. It draws candidates from an archive of superseded pins, and a
    /// damaged archive can offer an identity at or beyond the high-water mark -- one that
    /// was never durably minted. Handing it out would leave the store free to mint the same
    /// identity again later for different content, which is the duplicate-identity failure
    /// arrived at from the other side.
    ///
    /// Two separate places refuse such a candidate: the archive loader discards the whole
    /// archive when any entry sits at or beyond the mark, and recovery bounds each candidate
    /// it considers. Either alone is sufficient, so this asserts the PROPERTY rather than
    /// either check -- removing one changes nothing observable, which is what redundancy
    /// means, while removing both hands out the forged identity.
    #[test]
    fn no_message_is_given_an_identity_that_was_never_minted() {
        let shared = temp_store("unminted-identity");
        let store = MidStore::from_shared(Arc::clone(&shared)).unwrap();
        let base = fps(&["a", "b"]);
        store
            .resolve_and_assign_fps("sid", None, &base, 1000)
            .unwrap();

        // Drop the second message, which archives its pin, then damage the archive. The
        // order matters: archiving rewrites the column, so damaging it first proves nothing.
        store
            .resolve_and_assign_fps("sid", None, &fps(&["a"]), 2000)
            .unwrap();

        let forged = serde_json::json!([{
            "index": 1,
            "ordinal": 99,
            "content_fp": base[1].content_fp,
            "identity_fp": format!("id-{}", base[1].content_fp),
        }])
        .to_string();
        let high_water = shared
            .with_conn(|conn| {
                let rows = conn.execute(
                    "UPDATE mid_sidecar SET history_json = ?2 WHERE session_id = ?1",
                    ("sid", &forged),
                )?;
                assert_eq!(rows, 1, "the damage did not apply, so this proves nothing");
                let stored: String = conn.query_row(
                    "SELECT history_json FROM mid_sidecar WHERE session_id = ?1",
                    ("sid",),
                    |r| r.get(0),
                )?;
                assert!(
                    stored.contains("99"),
                    "the forged archive was overwritten before it could be read: {stored}"
                );
                let hw: i64 = conn.query_row(
                    "SELECT next_ordinal FROM mid_sidecar WHERE session_id = ?1",
                    ("sid",),
                    |r| r.get(0),
                )?;
                Ok(hw as u64)
            })
            .unwrap();

        // The message returns unchanged, which is what drives recovery.
        let resolved = store
            .resolve_and_assign_fps("sid", None, &base, 3000)
            .expect("a damaged archive must not fail the pass");

        let issued: Vec<u64> = resolved.assigned.iter().map(|a| a.ordinal).collect();
        assert_eq!(
            issued.len(),
            2,
            "nothing was assigned, so the bound checked below proves nothing"
        );
        assert!(
            high_water > 0,
            "the mark was never advanced, so every ordinal would satisfy the bound trivially"
        );
        // Every identity handed out must be one the store has actually issued, so none may
        // sit beyond the mark it had reached before this pass except by being minted now,
        // in order, from that mark.
        let mut minted = high_water;
        for ordinal in issued {
            assert!(
                ordinal < high_water || ordinal == minted,
                "an identity was handed out that the store never minted: {ordinal} against a \
                 high-water mark of {high_water}"
            );
            if ordinal >= high_water {
                minted += 1;
            }
        }
    }

    /// Corrupt history JSON is advisory state: it disables recovery (fresh mint) but
    /// never errors the assignment.
    #[test]
    fn corrupt_history_json_disables_recovery_without_failing() {
        let store = MidStore::from_shared(temp_store("corrupt-history")).unwrap();
        store
            .resolve_and_assign_fps("sid", None, &fps(&["a", "b"]), 1000)
            .unwrap();
        store
            .resolve_and_assign_fps("sid", None, &fps(&["a", "SPIN"]), 1001)
            .unwrap();
        store
            .store
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE mid_sidecar SET history_json = 'not json' WHERE session_id = 'sid'",
                    (),
                )?;
                Ok(())
            })
            .unwrap();
        let ret = store
            .resolve_and_assign_fps("sid", None, &fps(&["a", "b"]), 1002)
            .unwrap();
        assert_eq!(
            ret.assigned[1].ordinal, 3,
            "corrupt history → recovery skipped, fresh mint, no error"
        );
    }

    /// Migration v3 upgrade: a pre-history row (no identity_fp in pins_json, no
    /// history awareness) loads cleanly and continues operating; its legacy pins
    /// reuse by prefix but never recover from history.
    #[test]
    fn legacy_row_without_identity_fp_upgrades_cleanly() {
        let shared = temp_store("legacy-upgrade");
        let store = MidStore::from_shared(Arc::clone(&shared)).unwrap();
        // Simulate a legacy row: pins_json WITHOUT identity_fp fields (the v2-era
        // shape) written directly.
        let legacy_pins =
            r#"[{"ordinal":0,"content_fp":"CFP-a"},{"ordinal":1,"content_fp":"CFP-b"}]"#;
        shared
            .with_conn(|conn| {
                conn.execute(
                    "INSERT INTO mid_sidecar (session_id, next_ordinal, pins_json, updated_at_ms) \
                     VALUES ('sid', 2, ?1, 1000)",
                    (legacy_pins,),
                )?;
                Ok(())
            })
            .unwrap();
        let current = vec![
            MessageFps {
                content_fp: "CFP-a".into(),
                identity_fp: Some("id-a".into()),
            },
            MessageFps {
                content_fp: "CFP-b".into(),
                identity_fp: Some("id-b".into()),
            },
            MessageFps {
                content_fp: "CFP-c".into(),
                identity_fp: Some("id-c".into()),
            },
        ];
        let r = store
            .resolve_and_assign_fps("sid", None, &current, 1001)
            .unwrap();
        assert_eq!(
            r.assigned.iter().map(|a| a.ordinal).collect::<Vec<_>>(),
            vec![0, 1, 2],
            "legacy pins reuse by prefix; the append mints"
        );
    }

    #[test]
    fn historical_recovery_survives_store_reopen() {
        let shared = temp_store("history-reopen");
        let original_mid = {
            let store = MidStore::from_shared(Arc::clone(&shared)).unwrap();
            let real = store
                .resolve_and_assign_fps("sid", None, &fps(&["a", "b", "c", "d"]), 1000)
                .unwrap();
            store
                .resolve_and_assign_fps("sid", None, &fps(&["a", "b", "c", "SPIN"]), 1001)
                .unwrap();
            real.assigned[3].mid.clone()
        };

        // Re-attach to the same SQLite store after the first MidStore has been dropped.
        let reopened = MidStore::from_shared(shared).unwrap();
        let returned = reopened
            .resolve_and_assign_fps("sid", None, &fps(&["a", "b", "c", "d", "e"]), 1002)
            .unwrap();
        assert_eq!(
            returned.assigned[3].mid, original_mid,
            "the archived pin survives the SQLite round-trip and store reopen"
        );
    }

    #[test]
    fn subagent_history_recovers_without_touching_parent_history() {
        let shared = temp_store("subagent-history");
        let store = MidStore::from_shared(Arc::clone(&shared)).unwrap();

        // Give the parent key its own history so isolation checks cover both pins and
        // archived entries rather than merely checking an otherwise empty parent row.
        store
            .resolve_and_assign_fps("sid", None, &fps(&["p0", "p1", "p2"]), 1000)
            .unwrap();
        let parent = store
            .resolve_and_assign_fps("sid", None, &fps(&["p0", "p1", "PARENT-SPIN"]), 1001)
            .unwrap();
        let parent_pins = store.pins(&parent.conversation_key).unwrap();
        let parent_history = shared
            .with_conn(|conn| {
                let next = load_next_ordinal(conn, &parent.conversation_key)?;
                Ok(load_history(conn, &parent.conversation_key, next))
            })
            .unwrap();
        assert!(
            !parent_history.is_empty(),
            "the parent has archived state to protect"
        );

        let sub_first = store
            .resolve_and_assign_fps("sid", Some("abc123"), &fps(&["a", "b", "c", "d"]), 1002)
            .unwrap();
        let sub_spin = store
            .resolve_and_assign_fps("sid", Some("abc123"), &fps(&["a", "b", "c", "SPIN"]), 1003)
            .unwrap();
        let sub_return = store
            .resolve_and_assign_fps(
                "sid",
                Some("abc123"),
                &fps(&["a", "b", "c", "d", "e"]),
                1004,
            )
            .unwrap();

        assert_ne!(sub_first.conversation_key, parent.conversation_key);
        assert_eq!(sub_return.conversation_key, sub_first.conversation_key);
        assert_eq!(
            sub_return.assigned[3].mid, sub_first.assigned[3].mid,
            "the subagent's composite key recovers its own archived pin"
        );
        assert_eq!(
            store.pins(&parent.conversation_key).unwrap(),
            parent_pins,
            "subagent persistence leaves the parent pins unchanged"
        );
        let parent_history_after = shared
            .with_conn(|conn| {
                let next = load_next_ordinal(conn, &parent.conversation_key)?;
                Ok(load_history(conn, &parent.conversation_key, next))
            })
            .unwrap();
        assert_eq!(
            parent_history_after, parent_history,
            "subagent persistence leaves the parent history unchanged"
        );
        assert!(!sub_spin.switched && !sub_return.switched);
    }

    #[test]
    fn repeated_migration_keeps_existing_history_intact() {
        let shared = temp_store("migration-idempotent");
        let first = MidStore::from_shared(Arc::clone(&shared)).unwrap();
        first
            .resolve_and_assign_fps("sid", None, &fps(&["a", "b"]), 1000)
            .unwrap();
        first
            .resolve_and_assign_fps("sid", None, &fps(&["a", "SPIN"]), 1001)
            .unwrap();
        let history_before: String = shared
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT history_json FROM mid_sidecar WHERE session_id = 'sid'",
                    (),
                    |row| row.get(0),
                )
            })
            .unwrap();
        assert_ne!(
            history_before, "[]",
            "the row contains history before re-migrating"
        );

        // A second attachment applies the already-recorded migrations without error.
        let second = MidStore::from_shared(Arc::clone(&shared)).unwrap();
        let history_after: String = shared
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT history_json FROM mid_sidecar WHERE session_id = 'sid'",
                    (),
                    |row| row.get(0),
                )
            })
            .unwrap();
        assert_eq!(
            history_after, history_before,
            "the v3 history column keeps its data"
        );
        let returned = second
            .resolve_and_assign_fps("sid", None, &fps(&["a", "b"]), 1002)
            .unwrap();
        assert_eq!(
            returned.assigned[1].ordinal, 1,
            "preserved history still recovers"
        );
    }

    #[test]
    fn v2_style_row_gets_default_empty_history_and_continues() {
        let shared = temp_store("v2-row-upgrade");
        let store = MidStore::from_shared(Arc::clone(&shared)).unwrap();
        let first_fps = fps(&["a"]);
        let legacy_pins = serde_json::to_string(&[PinRow {
            ordinal: 0,
            content_fp: first_fps[0].content_fp.clone(),
            identity_fp: first_fps[0].identity_fp.clone(),
        }])
        .unwrap();
        // Omit history_json just as a v2 writer would. Migration v3's default must
        // backfill a parseable empty array rather than losing the existing pin row.
        shared
            .with_conn(|conn| {
                conn.execute(
                    "INSERT INTO mid_sidecar (session_id, next_ordinal, pins_json, updated_at_ms) \
                     VALUES ('sid', 1, ?1, 1000)",
                    (&legacy_pins,),
                )?;
                Ok(())
            })
            .unwrap();
        drop(store);

        let reopened = MidStore::from_shared(Arc::clone(&shared)).unwrap();
        let history_json: String = shared
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT history_json FROM mid_sidecar WHERE session_id = 'sid'",
                    (),
                    |row| row.get(0),
                )
            })
            .unwrap();
        let history: Vec<HistoryRow> = serde_json::from_str(&history_json).unwrap();
        assert!(
            history.is_empty(),
            "the v2-style row gets an empty v3 history value"
        );

        let continued = reopened
            .resolve_and_assign_fps("sid", None, &fps(&["a", "b"]), 1001)
            .unwrap();
        assert_eq!(
            continued
                .assigned
                .iter()
                .map(|a| a.ordinal)
                .collect::<Vec<_>>(),
            vec![0, 1],
            "the existing pin is preserved and the next message can be assigned"
        );
    }

    #[test]
    fn separate_sessions_are_isolated() {
        let store = MidStore::from_shared(temp_store("iso")).unwrap();
        store.assign_and_persist("s1", &[msg("a")], 1000).unwrap();
        let s2 = store.assign_and_persist("s2", &[msg("z")], 1000).unwrap();
        // s2 starts its own ordinal sequence at 0.
        assert_eq!(s2[0].ordinal, 0);
        assert_eq!(store.pins("s1").unwrap().len(), 1);
        assert_eq!(store.pins("s2").unwrap().len(), 1);
    }
}
