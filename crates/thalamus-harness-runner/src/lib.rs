#![forbid(unsafe_code)]
// A `test-seams` build compiles the runner's test-only code for the harness module's
// tests, which use only part of it, so these lints there report nothing useful. Shipped
// builds and the runner's own tests keep them.
#![cfg_attr(
    all(feature = "test-seams", not(test)),
    allow(dead_code, unused_imports, unused_variables, unused_mut)
)]
//! The Thalamus harness runner: sessions and the runner store, and the areas that share the
//! runner store's transactions with it (agent data and streams, routing, payers, session
//! events, snapshots, removals, the store's migration chain, and the high-water file that
//! keeps the store's counters from reusing numbers after an older copy is restored).
//!
//! The runner reaches each host only through traits the harness module implements
//! (`runner::host::Host`, `runner::move_hosts::MoveHosts`,
//! `runner::store::harness_content::ContentAdapters`, the agent-data and agent-stream host
//! traits), so this crate depends on no host crate. The module keeps every moved item's
//! old path through re-exports.

// The named crash points (`runner::crash_hook`) stop the process with SIGSTOP or park it
// forever when a test rig arms them through an environment variable, and the same feature
// captures every model input. A build that ships must never contain them, so the feature
// compiles only into a build with debug assertions, which no shipping build has.
#[cfg(all(feature = "runner-crash-hooks", not(debug_assertions)))]
compile_error!(
    "the `runner-crash-hooks` feature is for test builds only: it compiles named crash points \
     that a set environment variable arms, so it can't be built without debug assertions \
     (a release build)"
);

#[cfg(any(test, feature = "test-support", feature = "test-seams"))]
#[path = "../../../tests/support/tracing.rs"]
pub mod test_tracing;

pub mod agent_data;
pub mod agent_streams;
pub mod bridge;
pub mod compaction;
pub mod engram_catalog;
pub mod fact_events;
pub mod head_tools;
pub mod health;
pub mod high_water;
pub mod host_db;
pub mod logging;
pub mod move_sessions;
pub mod moved_view;
pub mod native_tools;
pub mod neutral;
pub mod payer;
mod remote_outage;
pub mod removals;
pub mod routing;
pub mod runner;
pub mod runner_snapshot;
pub mod scope_epochs;
pub mod session_events;
pub mod store_schema;
pub mod stream_digest;
mod tool_result;

pub(crate) use thalamus_harness_support::{
    absent, management, module_identity, now, private_fs, sqlite_integer, Error, MODULE_ID,
};

#[cfg(any(test, feature = "test-seams"))]
pub mod step_cost;
#[cfg(any(test, feature = "test-seams"))]
pub mod test_assembly;
#[cfg(any(test, feature = "test-seams"))]
pub mod test_seams;
#[cfg(any(test, feature = "test-seams"))]
use test_assembly::{RunnerAssembly, StoreAssembly};
#[cfg(any(test, feature = "test-seams"))]
pub mod tests;

/// `future`'s result as a future on the heap. The calls of the runner and its hosts are deep chains
/// of large futures, which together can fill the stack of the thread that runs them. A function of
/// its own, so that the caller's stack frame has no room set aside for the whole future.
#[inline(never)]
pub fn on_heap<F: std::future::Future>(future: impl FnOnce() -> F) -> std::pin::Pin<Box<F>> {
    Box::pin(future())
}
