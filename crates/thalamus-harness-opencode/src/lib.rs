//! OpenCode adapter for the harness module, as designed in docs/harness-step2-opencode.md.
//!
//! Two halves, kept in separate modules so they can be built and reviewed independently:
//! `host` owns the private `opencode serve` process (spawn, version check, credential,
//! process inventory and identity-checked shutdown), and `runner` drives sessions on that
//! server over its v1 HTTP and event API and records every delivery in the receipt ledger.

pub mod host;
pub mod runner;
