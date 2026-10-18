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
//! - [`render`] produces the canonical `§N§ ` prefix, byte-identical to the Claude
//!   Code gateway's admission splice. [`strip_model_tags`] removes tags the model
//!   wrote itself, so a forged tag never reaches a view.
//! - [`TagRow`] is the per-part side-table row a compaction notification carries:
//!   `{mid, part, tag, kind, origin, digest}`.
//!
//! The crate depends on neither subc nor Magic Context.

mod ledger;
mod origin;
mod tag;

#[cfg(test)]
mod vector_tests;

pub use ledger::{
    part_digest, ForkOutcome, NewPart, Resolved, TagError, TagLedger, TagRow, MIGRATIONS, NAMESPACE,
};
pub use origin::{InvalidOrigin, InvalidPartKind, Origin, PartKind};
pub use tag::{render, render_for_run, strip_model_tags, InvalidTag, Tag};
