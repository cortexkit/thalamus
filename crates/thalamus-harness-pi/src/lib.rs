//! The Pi adapter gives each session a private agent directory and child process, sends the
//! bridge credential through a pipe, and closes stdin before escalating shutdown. A module can
//! die while a child process group remains; the next startup uses the saved child/owner start
//! identities to find that orphan without signalling a reused PID. These lifecycle observations
//! are documented in `.cortexkit/internal-docs/investigations/harness-step3-pi.md` (Pi 1.1.0)
//! and re-measured for the pinned Pi 1.3.0 in
//! `.cortexkit/internal-docs/investigations/harness-pi-1.3.0.md`.
//!
//! Three parts, kept in separate modules so they can be built and reviewed independently:
//! `host` owns one private Pi RPC child per session (agent directory, environment,
//! version check, process identity and the stop ladder), `rpc` is the JSONL client over
//! that child's stdio, and `runner` drives sessions through it and records every
//! delivery in the receipt ledger.

pub mod host;
pub mod rpc;
pub mod runner;
pub mod supervised;
