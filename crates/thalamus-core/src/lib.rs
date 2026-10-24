#![forbid(unsafe_code)]

//! thalamus-core — the byte-honest local gateway spine plus the pure logic the
//! thalamus module wraps. Wire-agnostic: this crate has no dependency on the
//! module's wire transport, so it is unit-testable in isolation (core = pure
//! logic).
//!
//! Responsibilities:
//! - [`proxy`] accept a Claude Code request on a plain-HTTP loopback listener,
//!   forward it verbatim to the upstream over TLS, stream the SSE response back
//!   unchanged (byte-honest forwarding).
//! - [`capture`] dump every gateway exchange to disk verbatim, so a reviewer
//!   can prove byte-verbatim pass-through.
//! - [`failure`] durable self-reporting failure state (the module's stderr is
//!   invisible under process supervision).
//! - [`identity`] wire-request → compaction identity (session-id key +
//!   project_root scope) for the downstream route binding.
//! - [`transform`] the transform boundary (rewrite / passthrough / unavailable)
//!   that the compaction transform wires into; ships the identity impl.
//! - [`channel2`] write a context-pressure notice into the request bound for the
//!   provider, without disturbing the bytes around it.

#[cfg(test)]
#[path = "../../../tests/support/tracing.rs"]
mod test_tracing;

pub mod cache_probe;
pub mod canonical;
pub mod capture;
pub mod channel2;
pub mod channel2_ledger;
pub mod compaction;
pub mod compaction_observation;
pub mod conversation_key;
pub mod decision_log;
pub mod deferred_command;
pub mod descent_edge;
pub mod failure;
pub mod guidance;
pub mod hook_cut;
pub mod identity;
pub mod ingress;
pub mod instance_map;
pub mod legacy_hook_cut;
pub mod lineage_cohort;
pub mod message_array;
pub mod mid;
pub mod outbound;
pub mod pipeline;
pub mod plugin_auth;
pub mod private_fs;
pub mod proxy;
pub mod reduce_intercept;
pub mod response_observation;
pub mod row_version;
pub mod steer_ledger;
pub mod thinking_binding;
mod token_estimate;
pub mod tool_surface;
pub mod transcript_read;
pub mod transform;
pub mod turn_phase;
pub use token_estimate::{counted_request_bytes, EstimateBasis, RequestEstimate};
pub mod upstream_credential;
pub mod usage_store;

pub use cache_probe::{
    decode_body, parse_message_start_usage, usage_from_capture, CacheReport, TurnRow, Usage,
};
pub use canonical::canonical_json_bytes;
pub use capture::CaptureSink;
pub use channel2_ledger::Channel2Ledger;
pub use conversation_key::{conversation_key, KEY_DELIM};
pub use decision_log::{DecisionLog, DecisionRow};
pub use deferred_command::{
    AttemptResult, BindOutcome, BoundCommand, ClaimedCommand, CommandRuntimeSnapshot,
    CommandSnapshot, CommandStats, CommandStoreError, CommandWakeSink, DeferredCommandStore,
    EnqueueCommand, EnqueueResult, ATTEMPT_LEASE_MS, AUTO_DELIVERY_WINDOW_MS, BIND_WINDOW_MS,
    COMMAND_QUEUE_CAPACITY, MAX_WRAPUP_REQUEST_BUDGET_SECS, PLAN_BACKSTOP_MS,
};
pub use failure::{FailureSink, FailureState};
pub use guidance::{
    append_system_block, consolidate_system_anchor, consolidated_system_marker_count,
    AppendOutcome, GuidanceMaterial, GuidanceProvider, GuidanceVariant,
};
pub use identity::{
    conversation_session, exact_instance_token_from_headers, extract_identity,
    is_valid_instance_token, AgentClass, ProjectScope, RequestIdentity, UnresolvedRoot,
    HARNESS_CLAUDE_CODE, INSTANCE_TOKEN_HEADER,
};
pub use ingress::{IngressAllocator, RequestStamp, MAX_REQUEST_SEQUENCE};
pub use instance_map::{
    InstanceEntry, InstanceMap, ToolUseRecorder, ToolUseResolution, UnresolvedReason,
};
pub use legacy_hook_cut::{
    CompactionCutService, CutRecord, CutRequest, CutResponse, CutState, FoldBoundary,
    FoldBoundarySource, WireAlignments,
};
pub use lineage_cohort::{
    BeginTicket, LineageCohort, LineageRequest, LINEAGE_COHORT_IDLE_TTL_MS,
    LINEAGE_COHORT_REAP_TTL_MS,
};
pub use message_array::{replace_messages_array, MessageArrayError};
pub use mid::{
    assign_mids, content_fingerprint, AssignedMid, AtomicCommandBind, HistoricalPin, MessageFps,
    MidLatencyMetricSnapshot, MidLatencySnapshot, MidLatencyStats, MidStore, PassFps, PinnedMid,
    MID_LATENCY_SAMPLE_CAP,
};
pub use outbound::{
    encoded_messages_cache_control_count, latest_message_cache_control,
    preserved_cache_control_count, preserved_markers_and_message_policy,
    validate_anthropic_outbound,
};
pub use pipeline::{ForwardPlan, TransformPipeline, TransformStats};
pub use proxy::{
    build_upstream_client, default_connection_semaphore, empty_guidance_slot, empty_pipeline_slot,
    empty_reduce_sink_slot, parse_listen_addr, run_listener, GuidanceSlot, PipelineSlot,
    ProxyState, ReduceSinkSlot, Upstream, UpstreamClient,
};
pub use reduce_intercept::{
    is_reduce_tool, parse_reduce_calls, ReduceCall, ReduceQueueError, ReduceSink, ReduceStats,
    ReduceStatsSnapshot, REDUCE_DROP_ARG,
};
pub use response_observation::ResponseObservationStore;
pub use row_version::{LineageSendPermit, RowVersionObservation, RowVersionTracker};
pub use steer_ledger::{
    AcceptedSend, DeliveredAs, PendingSend, ReuseField, SendDelivery, SendStatus, SteerLedger,
    SteerLedgerError, SteerRecord, SteerRefusal, SteerState,
};
pub use tool_surface::{
    authorized_ctx_reduce_tool, classify_ctx_reduce_tool, ReduceToolSurface, CTX_REDUCE_TOOL_NAME,
};
pub use transform::{
    Channel2Directive, IdentityTransform, Transform, TransformGeometry, TransformInput,
    TransformOutcome, TransformResult, TransformSurfaceState, TransformUsage,
};
pub use usage_store::{UsageRecordCausality, UsageStore};

/// Every migration chain this build applies to `store.db`, with the highest version of
/// each, sorted by namespace.
///
/// A deploy reads this from the staged binary (`ck-thalamus --migration-chains`) before
/// placing it, because migrations are a one-way door: the store refuses a namespace
/// version newer than the running binary knows, so a build that raises a chain the
/// rollback binary also owns leaves that rollback unable to open the store. Taken from
/// the same constants the stores migrate with, not written out by hand, so it cannot
/// report a chain the binary does not apply.
pub fn migration_chains() -> Vec<(&'static str, u32)> {
    migration_sets()
        .into_iter()
        .map(|(namespace, migrations)| {
            (
                namespace,
                migrations.iter().map(|m| m.version).max().unwrap_or(0),
            )
        })
        .collect()
}

/// The migration chains behind [`migration_chains`], sorted by namespace. A restored
/// copy of `store.db` is migrated with these before it is placed, so a copy this build
/// cannot open is refused while the live store is still in place.
pub fn migration_sets() -> Vec<(&'static str, &'static [cortexkit_store::Migration])> {
    let mut sets: Vec<(&'static str, &'static [cortexkit_store::Migration])> = vec![
        (
            deferred_command::COMMAND_NAMESPACE,
            deferred_command::MIGRATIONS,
        ),
        (usage_store::RATIO_NAMESPACE, usage_store::RATIO_MIGRATIONS),
        (descent_edge::DESCENT_NAMESPACE, descent_edge::MIGRATIONS),
        (mid::store::MID_NAMESPACE, mid::store::MIGRATIONS),
        (
            mid::provider_context::NAMESPACE,
            mid::provider_context::MIGRATIONS,
        ),
        (
            mid::cc_step_state::NAMESPACE,
            mid::cc_step_state::MIGRATIONS,
        ),
        (hook_cut::NAMESPACE, hook_cut::MIGRATIONS),
        (
            legacy_hook_cut::HOOK_CUT_NAMESPACE,
            legacy_hook_cut::MIGRATIONS,
        ),
        (steer_ledger::STEER_NAMESPACE, steer_ledger::MIGRATIONS),
    ];
    sets.sort_by_key(|(namespace, _)| *namespace);
    sets
}

/// Apply `update` to `atomic` until it sticks, with the semantics of the standard
/// `fetch_update`: `Ok(previous)` once a new value is stored, or `Err(current)` as soon as
/// `update` returns `None`.
///
/// Rust 1.99 deprecates `fetch_update` in favour of `try_update`, which 1.98 does not
/// have, so neither can be called by code that has to build on both. This loop is what
/// `fetch_update` does, written out.
pub fn atomic_try_update(
    atomic: &std::sync::atomic::AtomicU64,
    set_order: std::sync::atomic::Ordering,
    fetch_order: std::sync::atomic::Ordering,
    mut update: impl FnMut(u64) -> Option<u64>,
) -> Result<u64, u64> {
    let mut previous = atomic.load(fetch_order);
    while let Some(next) = update(previous) {
        match atomic.compare_exchange_weak(previous, next, set_order, fetch_order) {
            Ok(stored_over) => return Ok(stored_over),
            Err(current) => previous = current,
        }
    }
    Err(previous)
}

/// A directory for one test's scratch, under a single directory this project owns.
///
/// Tests here leave their scratch behind: most build a store or a capture directory
/// and hand back something that is not a guard, so there is nothing to clean up on
/// drop. That is survivable on its own and was not survivable in the shared temp
/// root, where every name sat at the top level -- a full suite left thousands of
/// entries there, and the directory is a commons. Anything that walks it, including
/// other projects' cache sweeps, pays for every entry in it.
///
/// Rooting the scratch under one owned directory makes this project's share of that
/// walk a single entry, and makes the whole of it removable in one step. It does not
/// make the scratch self-cleaning, which would need each caller to hold a guard.
pub fn test_scratch_dir(label: &str) -> std::path::PathBuf {
    let root = std::env::temp_dir().join("thalamus-tests");
    // Scratch can contain credentials and process state, so it must not inherit a
    // group-writable mode from a runner's umask. Callers still create their own leaf.
    #[cfg(unix)]
    {
        use std::os::unix::fs::{DirBuilderExt, PermissionsExt};

        let mut builder = std::fs::DirBuilder::new();
        builder.recursive(true).mode(0o700);
        let _ = builder.create(&root);
        let _ = std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700));
    }
    #[cfg(not(unix))]
    let _ = std::fs::create_dir_all(&root);
    // A counter as well as the clock, because the clock alone was not enough here.
    //
    // Observed: two runs of the module suite, two DIFFERENT tests, both failing in this
    // helper's caller with `Migration("table mid_sidecar already exists")` -- which is
    // two stores opening one SQLite file, so two calls composed one path. With the
    // counter, six consecutive runs are clean against two of two failing before it.
    //
    // THE MECHANISM IS NOT CONFIRMED. The obvious candidate is clock resolution being
    // coarser than the nanosecond unit suggests, but 64 threads composing this name
    // concurrently produced no duplicate, so that explanation is unsupported by the one
    // test available for it. The counter is a guarantee rather than a fix for a named
    // cause: within a process it cannot repeat, whatever the clock does.
    //
    // The clock stays so a directory left behind can still be dated.
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let seq = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or_default();
    root.join(format!("{label}-{}-{unique}-{seq}", std::process::id()))
}

#[cfg(test)]
mod atomic_try_update_tests {
    use super::atomic_try_update;
    use std::sync::atomic::{AtomicU64, Ordering};

    #[test]
    fn returns_the_value_it_replaced_and_refuses_without_writing() {
        let counter = AtomicU64::new(7);
        let take = |v: u64| v.checked_add(1);
        assert_eq!(
            atomic_try_update(&counter, Ordering::SeqCst, Ordering::SeqCst, take),
            Ok(7)
        );
        assert_eq!(counter.load(Ordering::SeqCst), 8);

        let full = AtomicU64::new(u64::MAX);
        assert_eq!(
            atomic_try_update(&full, Ordering::SeqCst, Ordering::SeqCst, take),
            Err(u64::MAX)
        );
        assert_eq!(full.load(Ordering::SeqCst), u64::MAX);
    }

    /// Every caller gets a distinct previous value and none is lost, which is what the
    /// identifier allocators built on it depend on.
    #[test]
    fn concurrent_increments_are_neither_lost_nor_repeated() {
        const THREADS: u64 = 8;
        const EACH: u64 = 5_000;
        let counter = AtomicU64::new(0);
        let mut seen: Vec<u64> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..THREADS)
                .map(|_| {
                    scope.spawn(|| {
                        (0..EACH)
                            .map(|_| {
                                atomic_try_update(
                                    &counter,
                                    Ordering::Relaxed,
                                    Ordering::Relaxed,
                                    |v| v.checked_add(1),
                                )
                                .unwrap()
                            })
                            .collect::<Vec<_>>()
                    })
                })
                .collect();
            handles
                .into_iter()
                .flat_map(|h| h.join().unwrap())
                .collect()
        });
        seen.sort_unstable();
        assert_eq!(counter.load(Ordering::Relaxed), THREADS * EACH);
        assert_eq!(seen, (0..THREADS * EACH).collect::<Vec<_>>());
    }
}
