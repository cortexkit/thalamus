//! Per-message identity (`mid`) synthesis for the CC positional array.
//!
//! [`assign`] is the pure identity logic (content-anchored, monotonic,
//! marker-insensitive fingerprint); [`store`] is the durable per-session sidecar
//! that pins first-seen identities across passes, sharing the module's leased
//! sqlite store with the LKG table.

pub mod assign;
pub mod store;

pub use assign::{
    assign_mids, content_fingerprint, mid_for_ordinal, AssignedMid, HistoricalPin, MessageFps,
    MidAssignment, PinnedMid,
};
pub use store::MidStore;
