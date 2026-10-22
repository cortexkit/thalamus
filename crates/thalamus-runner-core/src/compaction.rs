//! Asynchronous compaction without transport or host-message decoding.
//!
//! The contract crate owns wire validation and digests. The runner owns the durable
//! acknowledgement, boundary timing, and provider-specific safety decisions.

mod edits;
pub mod notice;
pub mod plan;
pub mod rides;
pub mod source;
pub mod store;

pub use cortexkit_role_compaction_provider as contract;
pub use plan::{Edit, Harness, Part, Plan, PlanOutcome, SignedPolicy, TagRender, Transcript};
pub use source::Source;
pub use store::{Boundary, Engine, Error, NoticeInput, SourceStep};

#[cfg(test)]
mod performance;
#[cfg(test)]
mod restore_tests;
#[cfg(test)]
pub(crate) mod tests;
#[cfg(test)]
mod vectors;
