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
//! - [`lkg`] last-known-good replay + the degrade decision, keyed on full request
//!   identity ([`canonical`] gives the deterministic bytes the key hashes).

pub mod cache_probe;
pub mod canonical;
pub mod capture;
pub mod conversation_key;
pub mod decision_log;
pub mod failure;
pub mod guidance;
pub mod identity;
pub mod instance_map;
pub mod lkg;
pub mod message_array;
pub mod mid;
pub mod outbound;
pub mod pipeline;
pub mod proxy;
pub mod reduce_intercept;
pub mod transform;
pub mod usage_store;

pub use cache_probe::{
    decode_body, parse_message_start_usage, usage_from_capture, CacheReport, TurnRow, Usage,
};
pub use canonical::canonical_json_bytes;
pub use capture::CaptureSink;
pub use conversation_key::{conversation_key, KEY_DELIM};
pub use decision_log::{DecisionLog, DecisionRow};
pub use failure::{FailureSink, FailureState};
pub use guidance::{append_system_block, AppendOutcome, GuidanceMaterial, GuidanceProvider};
pub use identity::{
    extract_identity, instance_token_from_headers, AgentClass, RequestIdentity,
    HARNESS_CLAUDE_CODE, INSTANCE_TOKEN_HEADER,
};
pub use instance_map::{InstanceEntry, InstanceMap};
pub use lkg::{decide_forward, identity_hash, ForwardDecision, LkgEntry, LkgStore};
pub use message_array::{replace_messages_array, MessageArrayError};
pub use mid::{
    assign_mids, content_fingerprint, AssignedMid, HistoricalPin, MessageFps, MidStore, PinnedMid,
};
pub use outbound::{
    encoded_messages_cache_control_count, latest_message_cache_control,
    preserved_cache_control_count, validate_anthropic_outbound,
};
pub use pipeline::{ForwardPlan, LkgStats, TransformPipeline, TransformStats};
pub use proxy::{
    build_upstream_client, default_connection_semaphore, empty_guidance_slot, empty_pipeline_slot,
    empty_reduce_sink_slot, parse_listen_addr, run_listener, GuidanceSlot, PipelineSlot,
    ProxyState, ReduceSinkSlot, Upstream, UpstreamClient,
};
pub use reduce_intercept::{
    is_reduce_tool, parse_reduce_calls, ReduceCall, ReduceQueueError, ReduceSink, ReduceStats,
    ReduceStatsSnapshot, REDUCE_DROP_ARG, REDUCE_TOOL_SUFFIX,
};
pub use transform::{
    IdentityTransform, Transform, TransformInput, TransformOutcome, TransformResult, TransformUsage,
};
pub use usage_store::UsageStore;
