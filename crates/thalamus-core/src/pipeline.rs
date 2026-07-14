//! The transform pipeline: transform → degrade decision → forward → record.
//!
//! Ties the P1 pieces into the request path. Two phases, because the last-known-
//! good record needs the upstream's response status:
//!
//!   1. [`TransformPipeline::plan`] (pre-forward): run the transform, resolve the
//!      degrade decision (consulting LKG only when the transform is unavailable),
//!      and return the bytes to forward plus whether the result is LKG-eligible.
//!   2. [`TransformPipeline::record`] (post-forward, on a successful upstream
//!      response): if the plan was LKG-eligible, write the forwarded bytes as the
//!      new last-known-good for this identity.
//!
//! Stays transport-agnostic: it holds a `dyn Transform` (the module supplies the
//! real subc-backed one) and an optional [`LkgStore`]. When no transform is
//! configured the pipeline is a pure pass-through (P0 behavior), so wiring it in
//! never changes the byte path unless a transform is present.

use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex,
};

use crate::{
    identity::RequestIdentity,
    lkg::{decide_forward, identity_hash, ForwardDecision, LkgStore},
    transform::{Transform, TransformInput, TransformOutcome, TransformResult},
};

/// The forwarding plan produced before the upstream call.
#[derive(Debug, Clone)]
pub struct ForwardPlan {
    /// The exact bytes to forward upstream.
    pub bytes: Vec<u8>,
    /// The identity hash for this request (the per-request LKG row key within a
    /// scope), computed once and reused for the post-forward record.
    pub identity_hash: String,
    /// The LKG scope key for this request: the exact composite lineage when resolved,
    /// otherwise a best-effort current key or bare session id. Only LKG lookup and
    /// recording may use this fallback; mutable conversation effects require
    /// `resolved_scope_key`.
    pub scope_key: String,
    /// Exact lineage resolved by this request. Effects that can mutate conversation
    /// state must use this key and skip when it is absent; `scope_key` may be only an
    /// LKG fallback from before switch detection.
    pub resolved_scope_key: Option<String>,
    /// True when a successful forward of `bytes` should be recorded as LKG (the
    /// bytes came from a healthy transform decision).
    pub record_lkg: bool,
    /// True when the transform reported unavailable (for the durable failure
    /// state / observability). The plan still forwards (degrade), never fails.
    pub degraded: bool,
    /// The outcome's stable label (`rewritten` / `passthrough` / `unavailable` /
    /// `raw_only_fence`) for the durable decision log.
    pub outcome_label: &'static str,
    /// The degrade reason (the step reached is encoded in it), for the decision log.
    /// `None` on a healthy outcome.
    pub outcome_reason: Option<String>,
}

impl ForwardPlan {
    /// Whether this plan carries transformed bytes that require final outbound
    /// validation after guidance append.
    pub fn is_rewritten(&self) -> bool {
        self.outcome_label == "rewritten"
    }

    /// Downgrade a late-failing rewrite to the current raw request. This preserves
    /// the resolved scope/hash for decision logging while structurally disabling LKG
    /// record and replay for the correctness-fence pass.
    pub fn fence_to_raw(&mut self, raw: &[u8], reason: String) {
        self.bytes = raw.to_vec();
        self.record_lkg = false;
        self.degraded = true;
        self.outcome_label = "raw_only_fence";
        self.outcome_reason = Some(reason);
    }
}

/// Per-outcome counters for observability — so a live drive can PROVE the
/// transform was actually reached (a `rewritten` or `passthrough` count > 0) and
/// distinguish "transform declined to fold" (`passthrough`) from "transform
/// unreachable → degrade" (`unavailable`). Without this a raw-forwarded request is
/// indistinguishable from a degrade at the cache layer, so the counts are what
/// make a passthrough drive non-vacuous. Reported via `proxy.status`.
#[derive(Debug, Default)]
pub struct TransformStats {
    /// Healthy transform returned rewritten (compacted) bytes.
    pub rewritten: AtomicU64,
    /// Healthy transform declined to change the request (no fold this pass).
    pub passthrough: AtomicU64,
    /// Transform unavailable → degrade (LKG replay or raw pass-through).
    pub unavailable: AtomicU64,
    /// Transform response failed a structural or response-integrity fence → forward
    /// raw without consulting LKG.
    pub raw_only_fence: AtomicU64,
    /// The reason string from the most recent `RawOnlyFence` outcome. Kept separate
    /// from outages so a malformed transform response cannot hide in transport noise.
    last_raw_only_fence_reason: Mutex<Option<String>>,
    /// The reason string from the most recent `Unavailable` outcome. A degrade is
    /// non-fatal (the proxy forwards raw), so the reason is otherwise easy to lose —
    /// but "the transform is silently degrading, and here is why" is exactly what a
    /// live operator needs. Kept as the latest reason (not a log) so `proxy.status`
    /// stays a bounded snapshot. `None` until the first degrade.
    last_unavailable_reason: Mutex<Option<String>>,
}

impl TransformStats {
    fn record_plan(&self, plan: &ForwardPlan) {
        let counter = match plan.outcome_label {
            "rewritten" => &self.rewritten,
            "passthrough" => &self.passthrough,
            "unavailable" => {
                if let Ok(mut slot) = self.last_unavailable_reason.lock() {
                    *slot = plan.outcome_reason.clone();
                }
                &self.unavailable
            }
            "raw_only_fence" => {
                if let Ok(mut slot) = self.last_raw_only_fence_reason.lock() {
                    *slot = plan.outcome_reason.clone();
                }
                &self.raw_only_fence
            }
            other => {
                debug_assert!(false, "unknown transform outcome label: {other}");
                &self.raw_only_fence
            }
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    /// A snapshot `(rewritten, passthrough, unavailable, raw_only_fence)` for
    /// `proxy.status`.
    pub fn snapshot(&self) -> (u64, u64, u64, u64) {
        (
            self.rewritten.load(Ordering::Relaxed),
            self.passthrough.load(Ordering::Relaxed),
            self.unavailable.load(Ordering::Relaxed),
            self.raw_only_fence.load(Ordering::Relaxed),
        )
    }

    /// The most recent degrade reason, for `proxy.status`. `None` until a transform
    /// has degraded at least once.
    pub fn last_unavailable_reason(&self) -> Option<String> {
        self.last_unavailable_reason
            .lock()
            .ok()
            .and_then(|slot| slot.clone())
    }

    /// The most recent raw-only response-integrity fence detail, for `proxy.status`.
    /// `None` until the fence has tripped at least once.
    pub fn last_raw_only_fence_reason(&self) -> Option<String> {
        self.last_raw_only_fence_reason
            .lock()
            .ok()
            .and_then(|slot| slot.clone())
    }
}

/// Last-known-good store counters for `proxy.status`. All four are consulted only
/// on the degrade path (the transform being unavailable), so they double as a
/// degrade-health monitor:
///   - `hit` / `miss`: a degrade found (or did not find) a stored replay for the
///     request identity. A run of degrades with `hit` near zero while retries are
///     replay-eligible is the empirical signal that the request-identity key is not
///     matching across retries as expected (e.g. a marker-stability assumption is
///     wrong) — the free real-traffic tripwire that replaces a synthetic retry test.
///   - `get_fail` / `put_fail`: the store errored on read / write. Non-fatal (the
///     proxy forwards raw and continues), but a store silently erroring is exactly
///     what an operator needs to see.
#[derive(Debug, Default)]
pub struct LkgStats {
    pub hit: AtomicU64,
    pub miss: AtomicU64,
    pub get_fail: AtomicU64,
    pub put_fail: AtomicU64,
}

impl LkgStats {
    /// A snapshot `(hit, miss, get_fail, put_fail)` for `proxy.status`.
    pub fn snapshot(&self) -> (u64, u64, u64, u64) {
        (
            self.hit.load(Ordering::Relaxed),
            self.miss.load(Ordering::Relaxed),
            self.get_fail.load(Ordering::Relaxed),
            self.put_fail.load(Ordering::Relaxed),
        )
    }
}

/// The transform pipeline. Holds the transform seam and the optional LKG store.
///
/// The LKG store is shared (`Arc`) because the module's serve loop also holds it
/// to keep the single-writer lease alive; the pipeline is one reader/writer of
/// that same leased connection.
pub struct TransformPipeline {
    transform: Box<dyn Transform>,
    lkg: Option<Arc<LkgStore>>,
    stats: Arc<TransformStats>,
    lkg_stats: Arc<LkgStats>,
}

impl TransformPipeline {
    /// Build a pipeline from a transform and an optional shared LKG store.
    pub fn new(transform: Box<dyn Transform>, lkg: Option<Arc<LkgStore>>) -> Self {
        Self {
            transform,
            lkg,
            stats: Arc::new(TransformStats::default()),
            lkg_stats: Arc::new(LkgStats::default()),
        }
    }

    /// Record the FINAL plan after all proxy-side wire mutations and validity gates.
    pub fn record_final_plan(&self, plan: &ForwardPlan) {
        self.stats.record_plan(plan);
    }

    /// The shared outcome counters (for `proxy.status` observability).
    pub fn stats(&self) -> Arc<TransformStats> {
        Arc::clone(&self.stats)
    }

    /// The shared LKG store counters (for `proxy.status` observability).
    pub fn lkg_stats(&self) -> Arc<LkgStats> {
        Arc::clone(&self.lkg_stats)
    }

    /// Phase 1: run the transform and resolve the forward decision.
    ///
    /// `raw` is the gateway request body; `identity` is its extracted
    /// compaction identity (session-id key + project-root scope); `usage` is the
    /// freshest token-pressure signal for the session (the transform's fold input,
    /// `None` on turn 1). `now_ms` stamps an LKG read's recency.
    pub async fn plan(
        &self,
        raw: &[u8],
        identity: &RequestIdentity,
        _body_json: &serde_json::Value,
        guidance_hash16: &str,
        now_ms: i64,
    ) -> ForwardPlan {
        let hash = identity_hash(raw);
        let TransformResult {
            outcome,
            conversation_key,
            resolved_conversation_key,
        } = self
            .transform
            .apply(&TransformInput {
                body: raw.to_vec(),
                session_id: identity.session_id.clone(),
                agent_id: identity.agent.agent_id().map(str::to_string),
                project_root: identity.project_root.clone(),
                guidance_hash16: guidance_hash16.to_string(),
            })
            .await;
        // Both non-healthy outcomes forward something other than the transform's
        // intended fold, so both are degrades for the durable failure state.
        let degraded = matches!(
            outcome,
            TransformOutcome::Unavailable(_) | TransformOutcome::RawOnlyFence(_)
        );
        let outcome_label = outcome.label();
        let outcome_reason = outcome.reason().map(str::to_string);

        // The LKG/record scope key is the lineage key the transform resolved (so a
        // subagent and a post-`/clear` lineage key on their own state), falling back
        // to the bare session-id when the transform resolves no lineage (identity
        // transform / no store) — byte-identical to the pre-composite scheme.
        let scope_key = conversation_key.unwrap_or_else(|| identity.session_id.clone());

        // On the degrade path, look up an exact LKG match for this scope key, and
        // record the outcome (hit / miss / read-error) for the degrade-health
        // monitor. The closure runs only when the transform is unavailable, so these
        // counters count degrade lookups, not every request.
        let lkg_lookup = || {
            let store = self.lkg.as_ref()?;
            match store.get(&scope_key, &hash, now_ms) {
                Ok(Some(entry)) => {
                    self.lkg_stats.hit.fetch_add(1, Ordering::Relaxed);
                    Some(entry)
                }
                Ok(None) => {
                    self.lkg_stats.miss.fetch_add(1, Ordering::Relaxed);
                    None
                }
                Err(_) => {
                    self.lkg_stats.get_fail.fetch_add(1, Ordering::Relaxed);
                    None
                }
            }
        };
        let decision = decide_forward(outcome, raw, lkg_lookup);
        let ForwardDecision::Forward { bytes, record_lkg } = decision;

        ForwardPlan {
            bytes,
            identity_hash: hash,
            scope_key,
            resolved_scope_key: resolved_conversation_key,
            record_lkg,
            degraded,
            outcome_label,
            outcome_reason,
        }
    }

    /// Phase 2: after a successful upstream forward, record the plan's bytes as
    /// the new last-known-good — but only when the plan is LKG-eligible, the store
    /// is configured, and the upstream ACCEPTED the request (2xx). A degrade-path
    /// forward is never recorded, and a body the upstream rejected (4xx/5xx) must
    /// never become last-known-good: replaying a known-bad body under transform-down
    /// would turn a transient outage into a persistent failure for that identity.
    /// Keys on the plan's own `scope_key` (the exact or best-effort LKG scope), so a record can
    /// never land under a different key than the lookup used.
    pub fn record(&self, plan: &ForwardPlan, upstream_status: u16, now_ms: i64) {
        if !plan.record_lkg {
            return;
        }
        if !(200..300).contains(&upstream_status) {
            return;
        }
        if let Some(store) = self.lkg.as_ref() {
            if store
                .put(
                    &plan.scope_key,
                    &plan.identity_hash,
                    &plan.bytes,
                    upstream_status,
                    now_ms,
                )
                .is_err()
            {
                self.lkg_stats.put_fail.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transform::TransformOutcome;
    use async_trait::async_trait;
    use serde_json::json;

    /// A transform that returns a fixed outcome, for driving the pipeline.
    struct FixedTransform(TransformOutcome);

    #[async_trait]
    impl Transform for FixedTransform {
        async fn apply(&self, _input: &TransformInput) -> TransformResult {
            // Resolves no lineage → the pipeline falls back to the bare session-id
            // key, so these tests key on "s1" (a parent at epoch 0).
            TransformResult {
                outcome: self.0.clone(),
                conversation_key: None,
                resolved_conversation_key: None,
            }
        }
    }

    pub(super) struct UnresolvedFallbackTransform;

    #[async_trait]
    impl Transform for UnresolvedFallbackTransform {
        async fn apply(&self, _input: &TransformInput) -> TransformResult {
            TransformResult {
                outcome: TransformOutcome::Unavailable("decode failed before lineage".to_string()),
                conversation_key: Some("s1␟old".to_string()),
                resolved_conversation_key: None,
            }
        }
    }

    pub(super) fn identity() -> RequestIdentity {
        RequestIdentity {
            session_id: "s1".to_string(),
            agent: crate::identity::AgentClass::Parent,
            project_root: Some("/w/p".to_string()),
        }
    }

    pub(super) fn body() -> serde_json::Value {
        json!({"model": "m", "messages": [{"role": "user", "content": "hi"}]})
    }

    fn body_bytes() -> Vec<u8> {
        serde_json::to_vec(&body()).unwrap()
    }

    fn temp_store(label: &str) -> Arc<LkgStore> {
        use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};
        let n = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir =
            std::env::temp_dir().join(format!("thalamus-pipe-{label}-{}-{n}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let descriptor = StorageDescriptor {
            module_id: "thalamus".to_string(),
            storage_namespace: "thalamus".to_string(),
            isolation: Isolation::Module,
            backend: StorageBackend::Sqlite {
                path: dir.join("store.db").to_string_lossy().into_owned(),
            },
        };
        Arc::new(LkgStore::open(&descriptor).unwrap())
    }

    #[tokio::test]
    async fn healthy_passthrough_forwards_raw_and_records_on_success() {
        let store = temp_store("healthy");
        let pipe = TransformPipeline::new(
            Box::new(FixedTransform(TransformOutcome::Passthrough)),
            Some(store),
        );
        let raw = b"raw-bytes";
        let plan = pipe.plan(raw, &identity(), &body(), "0", 1000).await;
        assert_eq!(plan.bytes, raw);
        assert!(plan.record_lkg);
        assert!(!plan.degraded);
        // A parent at epoch 0 keys on the bare session-id (backward-compat).
        assert_eq!(plan.scope_key, "s1");
        assert_eq!(plan.resolved_scope_key, None);

        // After a successful forward, the bytes are recorded as LKG.
        pipe.record(&plan, 200, 1000);
        let got = pipe
            .lkg
            .as_ref()
            .unwrap()
            .get("s1", &plan.identity_hash, 1001)
            .unwrap();
        assert_eq!(got.unwrap().transformed, raw);
    }

    #[tokio::test]
    async fn record_skips_non_2xx_upstream_status() {
        // A body the upstream rejected must never become last-known-good: replaying
        // a known-bad body under transform-down would make a transient outage a
        // persistent failure for that identity.
        let store = temp_store("non2xx");
        let pipe = TransformPipeline::new(
            Box::new(FixedTransform(TransformOutcome::Passthrough)),
            Some(store),
        );
        let raw = b"raw-bytes";
        let plan = pipe.plan(raw, &identity(), &body(), "0", 1000).await;
        assert!(plan.record_lkg);

        // 4xx/5xx forwards are LKG-eligible by plan but must not be stored.
        pipe.record(&plan, 400, 1000);
        pipe.record(&plan, 503, 1000);
        let got = pipe
            .lkg
            .as_ref()
            .unwrap()
            .get("s1", &plan.identity_hash, 1001)
            .unwrap();
        assert!(got.is_none(), "a non-2xx response must not become LKG");
    }

    #[tokio::test]
    async fn lkg_stats_count_degrade_hit_and_miss() {
        // Seed one identity via a healthy record, then drive two degrades: one for
        // the seeded identity (a hit) and one for a different body (a miss). The
        // degrade-health monitor must reflect both.
        let store = temp_store("lkgstats");
        // First, a healthy pass to record LKG for this raw request body.
        let healthy = TransformPipeline::new(
            Box::new(FixedTransform(TransformOutcome::Rewritten(
                b"compacted".to_vec(),
            ))),
            Some(Arc::clone(&store)),
        );
        let raw = body_bytes();
        let plan = healthy.plan(&raw, &identity(), &body(), "0", 1000).await;
        healthy.record(&plan, 200, 1000);

        // Now a pipeline whose transform is down, sharing the same store.
        let degrading = TransformPipeline::new(
            Box::new(FixedTransform(TransformOutcome::Unavailable("down".into()))),
            Some(store),
        );
        // Degrade on the SEEDED identity → hit.
        let _ = degrading.plan(&raw, &identity(), &body(), "0", 1001).await;
        // Degrade on a DIFFERENT body → miss.
        let other = json!({"model": "m", "messages": [{"role": "user", "content": "different"}]});
        let other_raw = serde_json::to_vec(&other).unwrap();
        let _ = degrading
            .plan(&other_raw, &identity(), &other, "0", 1002)
            .await;

        let (hit, miss, get_fail, put_fail) = degrading.lkg_stats().snapshot();
        assert_eq!(hit, 1, "the seeded identity is a hit");
        assert_eq!(miss, 1, "the different body is a miss");
        assert_eq!(get_fail, 0);
        assert_eq!(put_fail, 0);
    }

    #[tokio::test]
    async fn degrade_reason_is_surfaced_for_observability() {
        // A degrade is non-fatal, so its reason is easy to lose — but it is exactly
        // what an operator needs. The pipeline must expose the latest reason.
        let pipe = TransformPipeline::new(
            Box::new(FixedTransform(TransformOutcome::Unavailable(
                "transform error: transform_failed — block identity drift".to_string(),
            ))),
            None,
        );
        assert_eq!(pipe.stats().last_unavailable_reason(), None);
        let plan = pipe.plan(b"raw", &identity(), &body(), "0", 1000).await;
        assert!(plan.degraded);
        pipe.record_final_plan(&plan);
        assert_eq!(
            pipe.stats().last_unavailable_reason().as_deref(),
            Some("transform error: transform_failed — block identity drift")
        );
    }

    #[tokio::test]
    async fn raw_only_fence_is_degraded_and_tracks_its_reason() {
        let pipe = TransformPipeline::new(
            Box::new(FixedTransform(TransformOutcome::RawOnlyFence(
                "fingerprint echo mismatch".to_string(),
            ))),
            None,
        );
        assert_eq!(pipe.stats().last_raw_only_fence_reason(), None);
        let plan = pipe.plan(b"raw", &identity(), &body(), "0", 1000).await;
        assert_eq!(plan.bytes, b"raw");
        assert!(!plan.record_lkg);
        assert!(plan.degraded);
        pipe.record_final_plan(&plan);
        let (_, _, unavailable, raw_only_fence) = pipe.stats().snapshot();
        assert_eq!(unavailable, 0);
        assert_eq!(raw_only_fence, 1);
        assert_eq!(
            pipe.stats().last_raw_only_fence_reason().as_deref(),
            Some("fingerprint echo mismatch")
        );
    }

    #[tokio::test]
    async fn rewritten_forwards_transformed_and_records() {
        let store = temp_store("rewritten");
        let pipe = TransformPipeline::new(
            Box::new(FixedTransform(TransformOutcome::Rewritten(
                b"compacted".to_vec(),
            ))),
            Some(store),
        );
        let plan = pipe.plan(b"raw", &identity(), &body(), "0", 1000).await;
        assert_eq!(plan.bytes, b"compacted");
        assert!(plan.record_lkg);
        pipe.record(&plan, 200, 1000);
        let got = pipe
            .lkg
            .as_ref()
            .unwrap()
            .get("s1", &plan.identity_hash, 1001)
            .unwrap();
        assert_eq!(got.unwrap().transformed, b"compacted");
    }

    #[tokio::test]
    async fn unavailable_with_lkg_match_replays_and_does_not_record() {
        let store = temp_store("replay");
        // Pre-seed a last-known-good for this identity.
        let raw = body_bytes();
        let hash = identity_hash(&raw);
        store
            .put("s1", &hash, b"last-good-compacted", 200, 500)
            .unwrap();
        let pipe = TransformPipeline::new(
            Box::new(FixedTransform(TransformOutcome::Unavailable("down".into()))),
            Some(store),
        );
        let plan = pipe.plan(&raw, &identity(), &body(), "0", 1000).await;
        assert_eq!(plan.bytes, b"last-good-compacted", "should replay LKG");
        assert!(!plan.record_lkg, "degrade path must not record");
        assert!(plan.degraded);
    }

    #[tokio::test]
    async fn unavailable_without_lkg_match_passes_through_raw_and_does_not_record() {
        let store = temp_store("nomatch");
        let pipe = TransformPipeline::new(
            Box::new(FixedTransform(TransformOutcome::Unavailable("down".into()))),
            Some(store),
        );
        let plan = pipe
            .plan(b"raw-fallback", &identity(), &body(), "0", 1000)
            .await;
        assert_eq!(plan.bytes, b"raw-fallback", "should pass through raw");
        assert!(!plan.record_lkg);
        assert!(plan.degraded);
        // record() is a no-op for a degrade plan even if called.
        pipe.record(&plan, 200, 1000);
        assert!(pipe
            .lkg
            .as_ref()
            .unwrap()
            .get("s1", &plan.identity_hash, 1001)
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn no_store_healthy_still_forwards() {
        // A pipeline without an LKG store still forwards (record is a no-op).
        let pipe = TransformPipeline::new(
            Box::new(FixedTransform(TransformOutcome::Passthrough)),
            None,
        );
        let plan = pipe.plan(b"raw", &identity(), &body(), "0", 1000).await;
        assert_eq!(plan.bytes, b"raw");
        assert!(plan.record_lkg);
        pipe.record(&plan, 200, 1000); // no panic, no store
    }
}

#[cfg(test)]
mod exact_scope_tests {
    use super::tests::{body, identity, UnresolvedFallbackTransform};
    use super::*;

    #[tokio::test]
    async fn pre_lineage_failure_keeps_lkg_fallback_but_exposes_no_effect_scope() {
        let pipeline = TransformPipeline::new(Box::new(UnresolvedFallbackTransform), None);
        let plan = pipeline.plan(b"raw", &identity(), &body(), "0", 1).await;

        assert_eq!(plan.scope_key, "s1␟old");
        assert_eq!(plan.resolved_scope_key, None);
    }
}
