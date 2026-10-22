//! The Claude Code gateway's compaction lane. The gateway stores each message once,
//! exactly as Claude Code sent it, and assigns the tag numbers added to its text.
//! Magic Context, the context-management module, prepares compacted views of that
//! history in the background, off the request path; the gateway applies a view only
//! while it builds a request. If Magic Context is unreachable, a session keeps using
//! its last applied view, and a request that needs Magic Context (a new session's
//! Setup, or a view to fit the context window) is refused: Claude Code's raw history
//! is never forwarded unmanaged.
use crate::async_compaction::{
    self,
    bus::Bus,
    provider::{RoleClient, Transport},
    Binding, Session,
};
use async_trait::async_trait;
use serde_json::Value;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use thalamus_core::{
    compaction_observation::CompactionObservations,
    descent_edge::DescentEdgeStore,
    hook_cut::{CutEndpoint, CutJournal, CutRequest, CutResponse},
    mid::{cc_step_state::StepLedger, provider_context::ProviderContexts},
    CommandWakeSink, DeferredCommandStore, MidStore, ResponseObservationStore, Transform,
    TransformInput, TransformOutcome, TransformResult, TransformSurfaceState, UsageStore,
};
use thalamus_runner_core::TagLedger;
mod cut;
mod delivery;
pub mod message_cache;
pub(crate) mod profile;
#[cfg(feature = "replay-harness")]
mod replay;
pub(crate) mod status;
// The step lane's test doubles are shared with the gateway's start test in main.rs.
#[cfg(test)]
pub(crate) mod tests;
mod turn;
pub use status::StepStats;
#[cfg(test)]
pub(crate) use turn::notice_message;
pub const HARNESS_CLAUDE_CODE: &str = "claude-code";
pub const SERIALIZER_PROFILE: &str = async_compaction::SERIALIZER_PROFILE;
pub struct CommandIntegration {
    pub commands: Arc<DeferredCommandStore>,
    pub wake: Arc<dyn CommandWakeSink>,
    pub response_observations: ResponseObservationStore,
}
#[derive(Debug, Clone, Copy)]
pub struct Budgets {
    pub attach: Duration,
    pub cut: Duration,
}
impl Default for Budgets {
    fn default() -> Self {
        Self {
            attach: Duration::from_secs(30),
            cut: Duration::from_secs(120),
        }
    }
}
#[derive(Debug, Default)]
pub struct DeadlineStats(std::sync::atomic::AtomicU64);
impl DeadlineStats {
    pub fn snapshot(&self) -> (u64, u64) {
        (self.0.load(std::sync::atomic::Ordering::Relaxed), 0)
    }
    fn record(&self) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}
#[derive(Debug, Default)]
pub struct TtlStats(std::sync::atomic::AtomicU64);
impl TtlStats {
    pub fn snapshot(&self) -> Value {
        serde_json::json!({"policy":"request_markers","requests":self.0.load(std::sync::atomic::Ordering::Relaxed)})
    }
    fn record(&self) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}
pub(crate) struct RuntimeSession {
    pub reference: String,
    pub session: Arc<Session>,
    pub provider: Arc<RoleClient>,
    pub binding: Mutex<Binding>,
    pub turn: Arc<tokio::sync::Mutex<()>>,
    pub ready: tokio::sync::Notify,
    pub bus_gate: tokio::sync::Mutex<()>,
}
pub(crate) struct LaneInner {
    high_water: Arc<thalamus_high_water::HighWater>,
    transport: Arc<dyn Transport>,
    module_id: String,
    bus: Arc<dyn Bus>,
    mids: Arc<MidStore>,
    ledger: Arc<StepLedger>,
    tags: TagLedger,
    provider_contexts: ProviderContexts,
    journal: CutJournal,
    usage_store: UsageStore,
    commands: CommandIntegration,
    descent: Mutex<Option<(CompactionObservations, Arc<DescentEdgeStore>)>>,
    budgets: Budgets,
    sessions: Mutex<HashMap<String, Arc<RuntimeSession>>>,
    deadline_stats: Arc<DeadlineStats>,
    ttl_stats: Arc<TtlStats>,
    step_stats: Arc<StepStats>,
    message_cache: Mutex<message_cache::MessageCache>,
    /// Woken when a turn records an advance notice, so the publisher sends it now.
    notice_wake: Arc<tokio::sync::Notify>,
    #[cfg(feature = "replay-harness")]
    replay_notices: Mutex<HashMap<String, replay::NoticeGate>>,
}
#[derive(Clone)]
pub struct StepLane {
    inner: Arc<LaneInner>,
}
pub struct StepLaneConfig {
    pub high_water: Arc<thalamus_high_water::HighWater>,
    pub transport: Arc<dyn Transport>,
    pub bus: Arc<dyn Bus>,
    pub module_id: String,
    pub mids: Arc<MidStore>,
    pub usage_store: UsageStore,
    pub commands: CommandIntegration,
    pub budgets: Budgets,
}

impl LaneInner {
    pub(crate) fn begin_sidecar_recovery(
        &self,
        lost: &thalamus_runner_core::high_water::LostSession,
    ) -> Result<(), String> {
        let Some(runtime) = self.stored_runtime(&lost.session)? else {
            return Ok(());
        };
        let binding = runtime
            .binding
            .lock()
            .map_err(|_| "session binding poisoned")?
            .clone();
        runtime
            .session
            .begin_state_loss(
                &binding.scope,
                async_compaction::RecoveryFloors {
                    tags: lost.tag_floor,
                    lineage_generation: self
                        .high_water
                        .floor(thalamus_high_water::LINEAGES.name)
                        .max(binding.scope.epoch)
                        .saturating_add(1),
                    notice_seq: lost.notice_seq_floor,
                },
            )
            .map_err(|e| e.to_string())
    }
    fn runtime(&self, reference: &str, binding: Binding) -> Result<Arc<RuntimeSession>, String> {
        let mut sessions = self
            .sessions
            .lock()
            .map_err(|_| "session registry poisoned")?;
        if let Some(session) = sessions.get(reference) {
            return Ok(session.clone());
        }
        if binding.provider != self.module_id {
            return Err("compaction_provider_changed: start a new native session".into());
        }
        if Session::bindings(&self.mids.shared_store())
            .map_err(|e| e.to_string())?
            .iter()
            .any(|(key, old)| key == reference && old.provider != binding.provider)
        {
            return Err("compaction_provider_changed: start a new native session".into());
        }
        let session = Arc::new(
            Session::open(self.mids.shared_store(), self.high_water.clone(), reference)
                .map_err(|e| e.to_string())?,
        );
        let provider = Arc::new(RoleClient::new(
            self.transport.clone(),
            self.module_id.clone(),
            binding.project.clone(),
            binding.session.clone(),
        ));
        let runtime = Arc::new(RuntimeSession {
            reference: reference.into(),
            session,
            provider,
            binding: Mutex::new(binding),
            turn: Arc::new(tokio::sync::Mutex::new(())),
            ready: tokio::sync::Notify::new(),
            bus_gate: tokio::sync::Mutex::new(()),
        });
        sessions.insert(reference.into(), runtime.clone());
        Ok(runtime)
    }
    fn stored_runtime(&self, reference: &str) -> Result<Option<Arc<RuntimeSession>>, String> {
        if let Some(runtime) = self
            .sessions
            .lock()
            .map_err(|_| "session registry poisoned")?
            .get(reference)
        {
            return Ok(Some(runtime.clone()));
        }
        let binding = Session::bindings(&self.mids.shared_store())
            .map_err(|e| e.to_string())?
            .into_iter()
            .find(|(key, _)| key == reference);
        binding
            .map(|(_, binding)| self.runtime(reference, binding))
            .transpose()
    }
}
impl StepLane {
    #[cfg(feature = "replay-harness")]
    pub(crate) fn replay_session_status(
        &self,
        lineage: &str,
    ) -> Result<(String, Vec<u8>), crate::ManagementError> {
        let bindings = Session::bindings(&self.inner.mids.shared_store()).map_err(|error| {
            crate::ManagementError {
                code: "store_unavailable",
                message: error.to_string(),
            }
        })?;
        let (reference, binding) = bindings
            .into_iter()
            .find(|(_, binding)| binding.scope.lineage_id() == lineage)
            .ok_or_else(|| crate::ManagementError {
                code: "lineage_unknown",
                message: "no async session owns this lineage".into(),
            })?;
        let high_water =
            self.inner
                .tags
                .high_water(&reference)
                .map_err(|error| crate::ManagementError {
                    code: "store_unavailable",
                    message: error.to_string(),
                })?;
        let bytes=serde_json::to_vec(&serde_json::json!({"admission_tags":{"enabled":true,"reason":"enabled"},"tag_high_water":high_water})).map_err(|error|crate::ManagementError{code:"store_unavailable",message:error.to_string()})?;
        Ok((binding.session, bytes))
    }
    pub async fn recover_startup(&self) -> Result<(), String> {
        thalamus_runner_core::high_water::settle_lost_sessions(
            &self.inner.mids.shared_store(),
            &self.inner.high_water,
            &mut crate::high_water::Transition(&self.inner),
        )
        .map_err(|e| e.to_string())?;
        let bindings =
            Session::bindings(&self.inner.mids.shared_store()).map_err(|e| e.to_string())?;
        for (reference, binding) in bindings {
            let runtime = self.inner.runtime(&reference, binding)?;
            let _turn = runtime.turn.lock().await;
            turn::recover_state_loss(&self.inner, &runtime).await?;
            for affected in self
                .inner
                .high_water
                .affected(crate::high_water::PRESERVE)
                .map_err(|e| e.to_string())?
                .into_iter()
                .filter(|a| a.subject == reference)
            {
                self.inner
                    .high_water
                    .settle(crate::high_water::PRESERVE, &affected)
                    .map_err(|e| e.to_string())?;
            }
        }
        Ok(())
    }
    pub fn new(config: StepLaneConfig) -> Result<Self, String> {
        let shared = config.mids.shared_store();
        for (namespace, migrations) in [
            (async_compaction::NAMESPACE, async_compaction::MIGRATIONS),
            (
                thalamus_runner_core::compaction::store::NAMESPACE,
                thalamus_runner_core::compaction::store::MIGRATIONS,
            ),
            // Admission writes each message's descriptor record.
            (
                crate::runner_read::media::NAMESPACE,
                crate::runner_read::media::MIGRATIONS,
            ),
        ] {
            if shared
                .migrate(namespace, migrations)
                .map_err(|e| e.to_string())?
                .store_ahead()
            {
                return Err(format!("{namespace} schema is ahead of this binary"));
            }
        }
        config
            .usage_store
            .attach_persistence(shared.clone())
            .map_err(|error| error.to_string())?;
        let inner = Arc::new(LaneInner {
            high_water: config.high_water.clone(),
            transport: config.transport,
            module_id: config.module_id,
            bus: config.bus,
            ledger: Arc::new(
                StepLedger::from_shared(shared.clone())
                    .map_err(|e| e.to_string())?
                    .with_high_water(config.high_water.clone()),
            ),
            tags: TagLedger::from_shared(shared.clone(), config.high_water)
                .map_err(|e| e.to_string())?,
            provider_contexts: ProviderContexts::from_shared(shared.clone())
                .map_err(|e| e.to_string())?,
            journal: CutJournal::from_shared(shared)?,
            mids: config.mids,
            usage_store: config.usage_store,
            commands: config.commands,
            descent: Mutex::new(None),
            budgets: config.budgets,
            sessions: Mutex::new(HashMap::new()),
            deadline_stats: Arc::default(),
            ttl_stats: Arc::default(),
            step_stats: Arc::default(),
            message_cache: Mutex::default(),
            notice_wake: Arc::default(),
            #[cfg(feature = "replay-harness")]
            replay_notices: Mutex::default(),
        });
        thalamus_runner_core::high_water::settle_lost_sessions(
            &inner.mids.shared_store(),
            &inner.high_water,
            &mut crate::high_water::Transition(&inner),
        )
        .map_err(|e| e.to_string())?;
        tokio::spawn(bus_publisher(
            Arc::downgrade(&inner),
            inner.notice_wake.clone(),
        ));
        tokio::spawn(bus_intake(Arc::downgrade(&inner)));
        Ok(Self { inner })
    }
    pub fn with_descent(
        self,
        observations: CompactionObservations,
        edges: Arc<DescentEdgeStore>,
    ) -> Self {
        *self.inner.descent.lock().unwrap_or_else(|e| e.into_inner()) = Some((observations, edges));
        self
    }
    pub fn deadline_stats(&self) -> Arc<DeadlineStats> {
        self.inner.deadline_stats.clone()
    }
    pub fn ttl_stats(&self) -> Arc<TtlStats> {
        self.inner.ttl_stats.clone()
    }
    pub fn step_stats(&self) -> Arc<StepStats> {
        self.inner.step_stats.clone()
    }

    /// Recovers a session whose stored state was lost, for example after the database
    /// was restored from an older backup. With every request for the session stopped,
    /// it resets the session's view state to its recorded Setup and moves its history
    /// to a new lineage that doesn't claim to continue the old one, so Magic Context
    /// reads it again from scratch.
    ///
    /// `floors` gives, for each number that must never be reused (tag numbers, the
    /// notice sequence and the lineage generation), a value proven to be above anything
    /// already handed out. They come from the store high-water sidecar, because a
    /// restored database can lack numbers handed out after its backup was taken. Until
    /// the sidecar is wired in at startup, no production code calls this. An ordinary
    /// process restart is never treated as lost state.
    pub async fn runner_state_lost(
        &self,
        reference: &str,
        floors: async_compaction::RecoveryFloors,
    ) -> Result<(), String> {
        let runtime = self
            .inner
            .stored_runtime(reference)?
            .ok_or("unknown async session")?;
        let _gate = runtime.turn.lock().await;
        turn::state_lost(&self.inner, &runtime, floors).await
    }
}
#[async_trait]
impl Transform for StepLane {
    async fn apply(&self, input: &TransformInput) -> TransformResult {
        turn::apply(&self.inner, input).await
    }
    fn compaction_cut(&self) -> Option<Arc<dyn CutEndpoint>> {
        Some(Arc::new(CutHandler(self.inner.clone())))
    }
    fn owns_guidance(&self) -> bool {
        true
    }
}
struct CutHandler(Arc<LaneInner>);
#[async_trait]
impl CutEndpoint for CutHandler {
    async fn cut(&self, request: CutRequest) -> CutResponse {
        cut::cut(&self.0, request).await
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
        .unwrap_or_default()
        .as_millis() as u64
}

/// The last failure reason seen on one bus path. A new failure reason is logged
/// at `warn` with its cause, repeats of it at `debug`, and the recovery at `info`,
/// so a persistent failure names itself without a warning every loop.
#[derive(Default)]
struct BusHealth(Option<String>);
impl BusHealth {
    fn failed(&mut self, path: &'static str, reason: &str) {
        if self.0.as_deref() == Some(reason) {
            tracing::debug!(path, reason, "compaction bus still failing");
        } else {
            tracing::warn!(
                path,
                reason,
                "compaction bus failing; a ceiling ride remains the fallback"
            );
            self.0 = Some(reason.to_string());
        }
    }
    fn ok(&mut self, path: &'static str) {
        if let Some(reason) = self.0.take() {
            tracing::info!(path, previous = %reason, "compaction bus recovered");
        }
    }
}

/// Publish recorded advance notices as soon as a turn records one. A provider
/// reads the transcript only after a notice, and the model may call a tool on a
/// tag it was just shown, so the notice must not wait behind a view_ready fetch.
/// A failed publish is retried on a one-second period, from the durable outbox.
async fn bus_publisher(weak: Weak<LaneInner>, wake: Arc<tokio::sync::Notify>) {
    let mut publish = BusHealth::default();
    loop {
        let Some(lane) = weak.upgrade() else {
            return;
        };
        let runtimes: Vec<_> = lane
            .sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .cloned()
            .collect();
        for runtime in runtimes {
            let _bus = runtime.bus_gate.lock().await;
            #[cfg(feature = "replay-harness")]
            if replay::hold_notice(&lane, &runtime.reference) {
                continue;
            }
            if runtime
                .session
                .pending_state_loss()
                .map_or(true, |pending| pending.is_some())
                || runtime
                    .session
                    .pending_branch()
                    .map_or(true, |pending| pending.is_some())
            {
                continue;
            }
            match runtime.session.publish_pending(lane.bus.as_ref()).await {
                Ok(_) => publish.ok("advance_notice_publish"),
                Err(error) => publish.failed("advance_notice_publish", &error.to_string()),
            }
        }
        drop(lane);
        tokio::select! {
            _ = wake.notified() => {}
            _ = tokio::time::sleep(Duration::from_secs(1)) => {}
        }
    }
}

/// Fetch view_ready deliveries from the provisioned durable and intake them.
async fn bus_intake(weak: Weak<LaneInner>) {
    let mut intake = BusHealth::default();
    loop {
        let Some(lane) = weak.upgrade() else {
            return;
        };
        let delivery = match lane.bus.receive().await {
            Ok(delivery) => {
                intake.ok("view_ready_intake");
                delivery
            }
            Err(error) => {
                intake.failed("view_ready_intake", &error);
                None
            }
        };
        if let Some(delivery) = delivery {
            if let Ok(ready) =
                async_compaction::contract::notice::ViewReady::from_headers(&delivery.headers)
            {
                match lane.stored_runtime(&ready.session_ref) {
                    Ok(Some(runtime)) => {
                        if let Err(error) = consume_ready(&lane, &runtime, &delivery).await {
                            tracing::warn!(reason=%error,"view-ready intake failed; left for redelivery");
                        }
                    }
                    Ok(None) => {
                        tracing::info!(session_ref=%ready.session_ref, view_version=ready.view_version, "view_ready for a session this gateway does not hold; acknowledged and dropped");
                        let _ = lane.bus.ack(&delivery.receipt).await;
                    }
                    Err(error) => {
                        tracing::warn!(%error,"view-ready registry read failed; left for redelivery")
                    }
                }
            } else {
                tracing::info!(receipt=%delivery.receipt, "compaction event without view_ready headers; acknowledged and dropped");
                let _ = lane.bus.ack(&delivery.receipt).await;
            }
        }
        drop(lane);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
async fn consume_ready(
    lane: &LaneInner,
    runtime: &RuntimeSession,
    delivery: &async_compaction::bus::Delivery,
) -> Result<(), String> {
    let _bus = runtime.bus_gate.lock().await;
    if runtime
        .session
        .pending_state_loss()
        .map_err(|e| e.to_string())?
        .is_some()
    {
        return Err("runner state-loss recovery pending".into());
    }
    if runtime
        .session
        .pending_branch()
        .map_err(|e| e.to_string())?
        .is_some()
    {
        return Err("runner branch recovery pending".into());
    }
    let binding = runtime
        .binding
        .lock()
        .map_err(|_| "session binding poisoned")?
        .clone();
    let sources = lane
        .ledger
        .snapshot_sources(&binding.scope)
        .map_err(|e| e.to_string())?;
    let transcript = async_compaction::model::transcript(&sources).map_err(|e| e.to_string())?;
    runtime
        .session
        .consume(
            delivery,
            runtime.provider.as_ref(),
            lane.bus.as_ref(),
            &binding.scope.lineage_id(),
            &transcript,
        )
        .await
        .map_err(|e| e.to_string())?;
    runtime.ready.notify_one();
    Ok(())
}
