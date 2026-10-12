//! Pi adapter for the harness module, as designed in docs/harness-step3-pi.md.
//!
//! Three parts, kept in separate modules so they can be built and reviewed independently:
//! `host` owns one private Pi RPC child per session (agent directory, environment,
//! version check, process identity and the stop ladder), `rpc` is the JSONL client over
//! that child's stdio, and `runner` drives sessions through it and records every
//! delivery in the receipt ledger.

pub mod host;
pub mod rpc;
pub mod runner;
