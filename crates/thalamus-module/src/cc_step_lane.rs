//! The Claude Code step lane uses Magic Context (MC) to decide when to compact
//! admitted conversation history while the gateway preserves provider-bound bytes.
//!
//! For each managed turn, under its conversation's lineage lock:
//!
//! 1. Ingest native message bytes. If a request contains a previously published
//!    compaction-hook head, match it against the saved cut record and restore the source
//!    history represented by that head.
//! 2. Use the gateway's message-ID store to classify `/clear`, rewinds, and subagents;
//!    bind deferred commands and instance identity; and admit new messages to the
//!    immutable step ledger with stable IDs.
//! 3. Send each newly admitted message's subjects through `transform.hook` once and
//!    freeze each answer before publication, so later requests replay the same bytes.
//! 4. Page raw messages, request geometry, the previous-input estimate, the native
//!    continuation hint, and any provider-delivery receipt through `compaction.step`.
//!    Omit `fill` until MC can verify the evidence behind that usage value, and verify
//!    any returned view before applying it.
//! 5. Render MC's view with the surviving messages and frozen hook edits, plan cache
//!    markers, and validate the result before forwarding it to the provider.
//!
//! Every failure refuses the turn; the client's untransformed request is never
//! forwarded as a fallback. MC's terminal `protected_tool_results_over_limit` becomes
//! the proxy's verbatim 400; every other refusal is a retryable 503.

use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use cortexkit_role_step_transform_provider::claude_code::ClaudeCodeCapabilities;
use thalamus_core::{
    compaction_observation::CompactionObservations,
    descent_edge::DescentEdgeStore,
    hook_cut::{CutEndpoint, CutJournal, CutRequest, CutResponse},
    mid::{cc_step_state::StepLedger, provider_context::ProviderContexts},
    CommandWakeSink, DeferredCommandStore, MidStore, ResponseObservationStore, Transform,
    TransformInput, TransformOutcome, TransformResult, TransformSurfaceState, UsageStore,
};

use crate::ck_map::TtlDecision;
use crate::step_contract::{Failure, StepClient, StepTransport};

#[cfg(test)]
mod benchmark;
mod cut;
mod delivery;
mod message_cache;
pub(crate) mod profile;
mod reduce_delivery;
mod render;
mod source;
pub(crate) mod status;
pub use status::StepStats;
#[cfg(test)]
mod tests;
mod tool_names;
mod turn;

/// The harness every Claude Code route and status names.
pub const HARNESS_CLAUDE_CODE: &str = "claude-code";
/// The provider message codec this lane declares.
pub const SERIALIZER_PROFILE: &str = "claude-code-anthropic";

/// Command state shared with the lane without coupling core to subc transport.
pub struct CommandIntegration {
    pub commands: Arc<DeferredCommandStore>,
    pub wake: Arc<dyn CommandWakeSink>,
    pub response_observations: ResponseObservationStore,
}

/// Role-call time limits. The hook budget is further capped by each subscription's
/// declared `budget_ms`.
#[derive(Debug, Clone, Copy)]
pub struct Budgets {
    pub attach: Duration,
    pub hook: Duration,
    pub step: Duration,
    pub cut: Duration,
}

impl Default for Budgets {
    fn default() -> Self {
        Self {
            attach: Duration::from_secs(30),
            hook: Duration::from_millis(1_500),
            // Per `compaction.step` call, on wire turns and in the compaction hook: a hard
            // fold may take a while, but a wedged peer must not hold the conversation's
            // actor indefinitely.
            step: Duration::from_secs(120),
            cut: Duration::from_secs(120),
        }
    }
}

/// Role calls that ran out of time, for `proxy.status`.
#[derive(Debug, Default)]
pub struct DeadlineStats {
    nonemergency_trips: std::sync::atomic::AtomicU64,
    emergency_trips: std::sync::atomic::AtomicU64,
}

impl DeadlineStats {
    /// `(ordinary, emergency)` trips. The step lane has a single tier, so every trip
    /// is ordinary; the pair is kept because `proxy.status` readers parse both names.
    pub fn snapshot(&self) -> (u64, u64) {
        use std::sync::atomic::Ordering;
        (
            self.nonemergency_trips.load(Ordering::Relaxed),
            self.emergency_trips.load(Ordering::Relaxed),
        )
    }

    fn record(&self) {
        self.nonemergency_trips
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}

/// What became of the cache lifetime on rendered turns, for `proxy.status`.
#[derive(Debug, Default)]
pub struct TtlStats {
    pub authored: std::sync::atomic::AtomicU64,
    pub provider_default: std::sync::atomic::AtomicU64,
    pub inherited: std::sync::atomic::AtomicU64,
    pub rejected: std::sync::atomic::AtomicU64,
    last_rejected: Mutex<Option<String>>,
    last_authored: Mutex<Option<String>>,
}

impl TtlStats {
    fn record(&self, decision: TtlDecision) {
        use std::sync::atomic::Ordering;
        match decision {
            TtlDecision::Authored(ttl) => {
                self.authored.fetch_add(1, Ordering::Relaxed);
                if let Ok(mut slot) = self.last_authored.lock() {
                    *slot = Some(ttl.to_string());
                }
            }
            TtlDecision::ProviderDefault => {
                self.provider_default.fetch_add(1, Ordering::Relaxed);
            }
            TtlDecision::Inherit => {
                self.inherited.fetch_add(1, Ordering::Relaxed);
            }
            TtlDecision::Rejected(reason) => {
                self.rejected.fetch_add(1, Ordering::Relaxed);
                if let Ok(mut slot) = self.last_rejected.lock() {
                    *slot = Some(reason.to_string());
                }
            }
        }
    }

    pub fn last_rejected(&self) -> Option<String> {
        self.last_rejected.lock().ok().and_then(|slot| slot.clone())
    }

    pub fn last_authored(&self) -> Option<String> {
        self.last_authored.lock().ok().and_then(|slot| slot.clone())
    }
}

/// Everything the lane's transform and its compaction-hook endpoint share.
pub(crate) struct LaneInner {
    transport: Arc<dyn StepTransport>,
    module_id: String,
    mids: Arc<MidStore>,
    ledger: Arc<StepLedger>,
    provider_contexts: ProviderContexts,
    journal: CutJournal,
    usage_store: UsageStore,
    commands: CommandIntegration,
    descent: Option<(CompactionObservations, Arc<DescentEdgeStore>)>,
    /// The operator-selected Claude Code capability bundle (generations, epochs, caps).
    /// At attach it must equal what both the step-transform and compaction roles
    /// describe; the gateway never substitutes its own values.
    expected_bundle: ClaudeCodeCapabilities,
    budgets: Budgets,
    /// One declared and set-up role client per lineage. A client is never shared
    /// between lineages: its frozen plan and setup belong to one conversation.
    clients: Mutex<HashMap<String, Arc<tokio::sync::Mutex<StepClient>>>>,
    reduce_queue: reduce_delivery::Queue,
    deadline_stats: Arc<DeadlineStats>,
    ttl_stats: Arc<TtlStats>,
    step_stats: Arc<StepStats>,
    message_cache: Mutex<message_cache::MessageCache>,
    /// Bind verification to the exact immutable bytes, not just a mutable stored digest.
    verified_served: Arc<Mutex<VerifiedServedCache>>,
}

struct VerifiedServed {
    bytes: Arc<serde_json::value::RawValue>,
    digest: String,
    last_used: u64,
}

// Long-lived gateways serve many sessions; bound retained message payloads so replay
// verification cannot keep their entire histories resident for the process lifetime.
const MAX_VERIFIED_SERVED_BYTES: usize = 256 * 1024 * 1024;

struct VerifiedServedCache {
    entries: HashMap<String, VerifiedServed>,
    recency: BTreeMap<u64, String>,
    next_use: u64,
    bytes: usize,
    max_bytes: usize,
}

impl Default for VerifiedServedCache {
    fn default() -> Self {
        Self {
            entries: HashMap::new(),
            recency: BTreeMap::new(),
            next_use: 0,
            bytes: 0,
            max_bytes: MAX_VERIFIED_SERVED_BYTES,
        }
    }
}

impl VerifiedServedCache {
    fn clear(&mut self) {
        self.entries.clear();
        self.recency.clear();
        self.bytes = 0;
        self.next_use = 0;
    }

    fn next_use(&mut self) -> u64 {
        if self.next_use == u64::MAX {
            self.clear();
        }
        let next = self.next_use;
        self.next_use += 1;
        next
    }

    fn contains_key(&self, mid: &str) -> bool {
        self.entries.contains_key(mid)
    }

    fn get(&mut self, mid: &str) -> Option<&VerifiedServed> {
        if !self.contains_key(mid) {
            return None;
        }
        let next = self.next_use();
        let entry = self.entries.get_mut(mid)?;
        self.recency.remove(&entry.last_used);
        entry.last_used = next;
        self.recency.insert(next, mid.to_owned());
        Some(entry)
    }

    fn insert(&mut self, mid: String, mut verified: VerifiedServed) {
        let size = verified.bytes.get().len();
        if size > self.max_bytes {
            return;
        }
        verified.last_used = self.next_use();
        if let Some(previous) = self.entries.remove(&mid) {
            self.recency.remove(&previous.last_used);
            self.bytes -= previous.bytes.get().len();
        }
        // A miss only repeats verification, so evict cold payloads instead of growing
        // memory or discarding the frequently replayed part of other sessions.
        while self.bytes + size > self.max_bytes {
            let (_, oldest) = self.recency.pop_first().expect("nonempty served cache");
            let previous = self.entries.remove(&oldest).expect("cached served MID");
            self.bytes -= previous.bytes.get().len();
        }
        self.bytes += size;
        self.recency.insert(verified.last_used, mid.clone());
        self.entries.insert(mid, verified);
    }
}

impl std::ops::Index<&String> for VerifiedServedCache {
    type Output = VerifiedServed;

    fn index(&self, mid: &String) -> &Self::Output {
        &self.entries[mid]
    }
}

/// The lane as installed in the proxy's transform pipeline.
#[cfg_attr(feature = "replay-harness", derive(Clone))]
pub struct StepLane {
    inner: Arc<LaneInner>,
}

pub struct StepLaneConfig {
    pub reduce_stats: Arc<thalamus_core::ReduceStats>,
    pub transport: Arc<dyn StepTransport>,
    pub module_id: String,
    pub mids: Arc<MidStore>,
    pub usage_store: UsageStore,
    pub commands: CommandIntegration,
    pub expected_bundle: ClaudeCodeCapabilities,
    pub budgets: Budgets,
}

impl StepLane {
    #[cfg(feature = "replay-harness")]
    pub async fn replay_mc_session_status(
        &self,
        lineage_id: &str,
    ) -> Result<(String, Vec<u8>), crate::ManagementError> {
        let client = self
            .inner
            .clients
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(lineage_id)
            .cloned()
            .ok_or_else(|| crate::ManagementError {
                code: "lineage_unknown",
                message: "lineage has no cached step client".into(),
            })?;
        let reply = client.lock().await.replay_session_status().await;
        reply.map_err(|error| crate::ManagementError {
            code: "mc_unavailable",
            message: error.to_string(),
        })
    }

    /// Open the step ledger and cut journal on the MID store's leased handle, so all
    /// conversation state lives in one database under one writer lease.
    pub fn new(config: StepLaneConfig) -> Result<Self, String> {
        #[cfg(feature = "replay-harness")]
        crate::step_contract::hook_tee::init();
        let shared = config.mids.shared_store();
        let ledger = StepLedger::from_shared(Arc::clone(&shared)).map_err(|e| e.to_string())?;
        let provider_contexts =
            ProviderContexts::from_shared(Arc::clone(&shared)).map_err(|e| e.to_string())?;
        let journal = CutJournal::from_shared(shared)?;
        let verified_served = Arc::new(Mutex::new(VerifiedServedCache::default()));
        let step_stats = Arc::new(StepStats::with_served_cache(Arc::clone(&verified_served)));
        Ok(Self {
            inner: Arc::new(LaneInner {
                transport: config.transport,
                module_id: config.module_id,
                mids: config.mids,
                ledger: Arc::new(ledger),
                provider_contexts,
                journal,
                usage_store: config.usage_store,
                commands: config.commands,
                descent: None,
                expected_bundle: config.expected_bundle,
                budgets: config.budgets,
                clients: Mutex::new(HashMap::new()),
                reduce_queue: reduce_delivery::Queue::new(config.reduce_stats),
                deadline_stats: Arc::new(DeadlineStats::default()),
                ttl_stats: Arc::new(TtlStats::default()),
                step_stats,
                message_cache: Mutex::new(message_cache::MessageCache::default()),
                verified_served,
            }),
        })
    }

    /// Record which conversation keys replaced earlier ones for local diagnosis.
    /// This log does not authorize provider history inheritance: only source
    /// messages retained byte-identically at the same ordinals can be inherited.
    pub fn with_descent(
        mut self,
        observations: CompactionObservations,
        edges: Arc<DescentEdgeStore>,
    ) -> Self {
        if let Some(inner) = Arc::get_mut(&mut self.inner) {
            inner.descent = Some((observations, edges));
        }
        self
    }

    pub fn deadline_stats(&self) -> Arc<DeadlineStats> {
        Arc::clone(&self.inner.deadline_stats)
    }

    pub fn ttl_stats(&self) -> Arc<TtlStats> {
        Arc::clone(&self.inner.ttl_stats)
    }

    pub fn step_stats(&self) -> Arc<StepStats> {
        Arc::clone(&self.inner.step_stats)
    }
}

#[async_trait]
impl Transform for StepLane {
    async fn apply(&self, input: &TransformInput) -> TransformResult {
        turn::apply(&self.inner, input).await
    }

    fn compaction_cut(&self) -> Option<Arc<dyn CutEndpoint>> {
        Some(Arc::new(CutHandler(Arc::clone(&self.inner))))
    }
}

struct CutHandler(Arc<LaneInner>);

#[async_trait]
impl CutEndpoint for CutHandler {
    async fn cut(&self, request: CutRequest) -> CutResponse {
        cut::cut(&self.0, request).await
    }
}

/// Map a role failure to the proxy's outcome. Only Magic Context's terminal
/// `protected_tool_results_over_limit` refusal reaches the user as a 400; everything else, including other terminal
/// codes, is a retryable refusal. None of these forwards the client's own request.
pub(crate) fn failure_outcome(stage: &str, failure: Failure) -> TransformOutcome {
    match failure {
        Failure::Terminal { code, message } if code == "protected_tool_results_over_limit" => {
            TransformOutcome::PeerRefused { code, message }
        }
        Failure::Terminal { code, message } | Failure::Unavailable { code, message } => {
            TransformOutcome::Unavailable(format!("{stage}: {code}: {message}"))
        }
        Failure::Refused { code, message, .. } => {
            TransformOutcome::RawOnlyFence(format!("{stage}: {code}: {message}"))
        }
    }
}

pub(crate) fn refusal(
    outcome: TransformOutcome,
    key: Option<String>,
    resolved: Option<String>,
) -> TransformResult {
    TransformResult {
        outcome,
        conversation_key: key,
        resolved_conversation_key: resolved,
        surface_state: TransformSurfaceState::Inactive,
        row_version: None,
        send_permit: None,
        lineage_request: None,
        channel2_directive: None,
        dispatch_observer: None,
        response_reduce_sink: None,
    }
}

pub(crate) fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}
