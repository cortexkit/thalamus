#![forbid(unsafe_code)]

//! Runner-owned part tags, shared by every thalamus LLM runner.
//!
//! A tag (`§N§`) is a stable, short, per-session address for one part of one message.
//! The runner owns the transcript, so the runner owns the tags: Magic Context and any
//! other consumer only read them. This crate is the one implementation every runner
//! uses (the OpenCode and Pi harness module now, the Claude Code gateway later), so the
//! numbering rules and the rendered bytes cannot drift between runners.
//!
//! - [`TagLedger`] assigns numbers durably, keyed by `(message id, part index)`, and
//!   keeps each part's exact text so [`TagLedger::resolve`] can return it later. For a
//!   host that stores messages itself, "write time" is the runner's first ingest of
//!   the part: the number is assigned then, recorded here, and rendered into the
//!   outgoing view, while the host's stored bytes stay untouched.
//! - [`render`] produces the canonical `§N§ ` prefix: the same bytes the Claude Code
//!   gateway inserts after a text field's opening quote when it tags a message.
//!   [`strip_model_tags`] removes tags the model wrote itself, so a forged tag never
//!   reaches a view.
//! - [`TagRow`] is the ledger's record of one part, `{mid, part, tag, kind, digest}`.
//!   A compaction notification's side table carries only [`WireTagRow`], `{part, tag}`,
//!   one per part.
//!
//! - [`high_water`] keeps tag numbers and notice sequence numbers unused after the
//!   store is restored from an older copy: both are counted on the store's high-water
//!   clock as they are handed out, and the open check's scrub repairs a rewound store.
//!
//! The crate depends on neither subc nor Magic Context.

pub mod compaction;
pub mod high_water;
mod kind;
mod ledger;
pub mod media;
pub mod retention;
mod tag;

#[cfg(test)]
pub(crate) mod test_support;
#[cfg(test)]
mod vector_tests;

pub use kind::{InvalidPartKind, PartKind};
pub use ledger::{
    part_digest, ForkOutcome, NewPart, Resolved, TagError, TagLedger, TagRow, WireTagRow,
    MIGRATIONS, NAMESPACE,
};
pub use tag::{render, render_for_run, strip_model_tags, InvalidTag, Tag};
