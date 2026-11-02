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
pub mod moved_session;

#[cfg(test)]
#[path = "../../../tests/support/tracing.rs"]
mod test_tracing;

pub mod agent_data;
pub mod agent_data_files;
pub mod bridge;
pub mod cli;
pub mod compaction;
pub mod config;
pub mod engram_catalog;
pub mod engram_door;
pub mod gateway_client;
pub mod head_backup;
pub mod health;
pub mod high_water;
mod lanes;
pub mod ledger_ui;
pub mod management;
pub mod mc_ui;
pub mod native_tools;
pub mod neutral;
pub mod opencode;
pub mod opencode_rows;
pub mod pi_head;
pub mod removals;
pub mod restore_install;
mod routing;
pub mod runner;
pub mod session_events;
mod spool_digest;
mod stream_digest;
pub mod wire;

pub const MODULE_ID: &str = "thalamus-harness";
pub const PI_MODULE_ID: &str = "thalamus-pi";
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
mod agent_data_tests;
pub mod app_reader;
#[cfg(test)]
pub(crate) mod step_cost;
#[cfg(test)]
mod tests;
pub use thalamus_harness::process_identity;
