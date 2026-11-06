#![forbid(unsafe_code)]

/// Use the same compiled provenance as --version, not the currently installed
/// file, which an atomic deploy can replace while this module is still running.
pub fn supervisor_build_identity() -> String {
    format!(
        "{}:{}:{}",
        thalamus_host_supervisor::SUPERVISOR_PROTOCOL,
        env!("CK_THALAMUS_HARNESS_BUILD_GIT_SHA"),
        env!("CK_THALAMUS_HARNESS_BUILD_TREE_STATE")
    )
}

pub fn supervisor_entry() -> Option<i32> {
    thalamus_host_supervisor::supervisor_entry(&supervisor_build_identity())
}

pub mod logging;

#[cfg(test)]
#[path = "../../../tests/support/tracing.rs"]
mod test_tracing;

// OpenCode 1's host, its loopback bridge (whose window routes Pi heads also use) and
// the runner's step hook for that bridge are no longer started by the module; they stay
// only as the host the shared runner's tests drive, until the OpenCode 2 host replaces
// them.
#[allow(dead_code)]
pub mod bridge;
pub mod claude_code;
pub mod cli;
pub mod compaction;
pub mod config;
pub mod engram_catalog;
pub mod gateway_client;
pub(crate) mod head_tools;
pub mod health;
pub mod high_water;
pub(crate) mod host_db;
mod lanes;
pub mod management;
pub mod moved_view;
pub mod native_tools;
pub mod neutral;
#[allow(dead_code)]
pub mod opencode;
pub mod opencode2;
pub mod pi_head;
pub mod pi_hosted;
pub mod removals;
pub mod restore_install;
mod routing;
pub mod runner;
pub mod session_events;
pub mod session_rows;
mod stream_digest;
pub mod wire;

pub const MODULE_ID: &str = "thalamus-harness";
pub const PI_MODULE_ID: &str = "thalamus-pi";

/// The module id of the runner that hosts sessions of `harness`: Pi heads run on
/// `thalamus-pi`, every other harness on `thalamus-harness`. A session's llm-runner
/// reference is computed over it (as every reader computes it), so everything this binary
/// publishes about a session (its turn events, step hints) names it the same way.
pub fn runner_module(harness: &str) -> &'static str {
    if harness == "pi" {
        PI_MODULE_ID
    } else {
        MODULE_ID
    }
}
pub type Error = Box<dyn std::error::Error + Send + Sync>;

pub fn now() -> thalamus_harness::ledger::Timestamp {
    thalamus_harness::ledger::Timestamp(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis()
            .min(i64::MAX as u128) as u64,
    )
}

#[cfg(test)]
pub(crate) mod step_cost;
#[cfg(test)]
mod tests;
pub use thalamus_harness::process_identity;
