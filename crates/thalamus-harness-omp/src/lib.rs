//! Launch a private, exact-version OMP child and decode its RPC protocol.
//! This crate is deliberately not registered in the harness module.
//!
//! It does not yet implement the shared runner, transform history with Magic Context,
//! prove durable message delivery, or establish a reliable whole-turn outcome.

#[cfg(unix)]
pub mod host;
pub mod rpc;
pub mod runner;
