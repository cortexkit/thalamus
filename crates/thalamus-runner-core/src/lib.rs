#![forbid(unsafe_code)]

//! Runner-owned part tags and asynchronous compaction, shared by every thalamus LLM
//! runner.
//!
//! A tag (`§N§`) is the short name a part shows the model. The runner renders the
//! transcript, so the runner numbers its parts: Magic Context and any other consumer
//! only read the numbers. This crate is the one implementation both runners use (the
//! OpenCode and Pi harness module, and the Claude Code gateway), so the numbering
//! rules and the rendered bytes cannot drift between them.
//!
//! - [`computed`] works a part's number out from the transcript: the checkpoint plus
//!   the part's position among the counted parts in rendered order from the cut, by the
//!   llm-runner contract's helpers. No number is stored per part; durable state is
//!   keyed by the host's identity.
//! - [`TagStore`] keeps what numbering needs durably: each session's anchor (checkpoint
//!   and cut) and the highest number it exposed, a coarse bound for restores.
//! - [`render`] produces the canonical `§N§ ` prefix: the same bytes the Claude Code
//!   gateway inserts after a text field's opening quote when it tags a message.
//!
//! - [`high_water`] keeps exposed tag numbers and notice sequence numbers bounded after
//!   the store is restored from an older copy: both are counted on the store's
//!   high-water clock, and the open check's scrub repairs a rewound store.
//!
//! The crate depends on neither subc nor Magic Context.

pub mod compaction;
pub mod computed;
pub mod high_water;
mod kind;
pub mod media;
pub mod retention;
mod tag;
mod tag_state;

#[cfg(test)]
pub(crate) mod test_support;
#[cfg(test)]
mod vector_tests;

pub use kind::{InvalidPartKind, PartKind};
pub use tag::{render, InvalidTag, Tag};
pub use tag_state::{part_digest, TagError, TagStore, MIGRATIONS, NAMESPACE};
