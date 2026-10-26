//! Launch a private, exact-version OMP child and decode its RPC protocol.
//! This crate is deliberately not registered in the harness module.
//!
//! Host launch and RPC transport do not by themselves provide Magic Context history
//! transforms, durable delivery receipts, or reliable whole-turn outcomes.

#[cfg(unix)]
pub mod host;
pub mod rpc;
