//! Per-message identity (`mid`) synthesis for the CC positional array.
//!
//! [`assign`] is the pure identity logic (content-anchored, monotonic,
//! marker-insensitive fingerprint); [`store`] is the durable per-session sidecar
//! that pins first-seen identities across passes in the module's leased SQLite store.

pub mod assign;
pub mod provider_context;
pub mod store;

// The Claude Code step lane's immutable ingest and publication ledger. It shares the
// MID store's lease but owns its own migration namespace.
#[path = "../cc_step_state.rs"]
pub mod cc_step_state;

pub use assign::{
    assign_mids, content_fingerprint, mid_for_ordinal, AssignedMid, HistoricalPin, MessageFps,
    MidAssignment, PinnedMid,
};
pub use store::{
    AtomicCommandBind, MidLatencyMetricSnapshot, MidLatencySnapshot, MidLatencyStats, MidStore,
    PassFps, MID_LATENCY_SAMPLE_CAP,
};
