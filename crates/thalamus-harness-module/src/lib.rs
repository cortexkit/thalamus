#![forbid(unsafe_code)]
// The futures of the longest real-program tests nest deeper than the compiler follows by itself.
// On Windows the test build ends with "queries overflow the depth limit" without this.
#![cfg_attr(test, recursion_limit = "256")]

// The named crash points (`runner::crash_hook`) stop the module with SIGSTOP or park it
// forever when a test rig arms them through an environment variable, and the same feature
// captures every model input. A build that ships must never contain them, so the feature
// compiles only into a build with debug assertions, which no shipping build has.
#[cfg(all(feature = "runner-crash-hooks", not(debug_assertions)))]
compile_error!(
    "the `runner-crash-hooks` feature is for test builds only: it compiles named crash points \
     that a set environment variable arms, so it can't be built without debug assertions \
     (a release build)"
);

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

#[cfg(not(windows))]
pub fn supervisor_entry() -> Option<i32> {
    thalamus_host_supervisor::supervisor_entry(&supervisor_build_identity())
}

#[cfg(windows)]
pub fn supervisor_entry() -> Option<i32> {
    thalamus_host_supervisor::windows_supervisor_entry(
        &supervisor_build_identity(),
        thalamus_holder::windows_keeper_entry,
    )
}

pub mod logging;

#[cfg(test)]
use thalamus_harness_runner::test_tracing;

use thalamus_harness_runner::agent_data;
pub mod agent_streams;
pub mod antigravity;
pub mod archive_key;
mod billing_roots;
mod causes;
pub use thalamus_harness_runner::bridge;
pub mod claude_code;
pub mod cli;
pub use thalamus_harness_runner::compaction;
pub mod config;
#[doc(hidden)]
pub mod doctor;
mod settings;
pub use settings::user_path;
pub(crate) mod drain;
pub use thalamus_harness_runner::engram_catalog;
pub(crate) mod fact_events;
mod fork_base_file;
pub mod harness_command;
pub mod harness_discovery;
pub mod harness_install;
pub mod harness_move_command;
pub mod harness_ops;
pub(crate) mod harness_programs;
pub(crate) mod harness_sign_ins;
pub mod harness_versions;
pub(crate) use thalamus_harness_runner::head_tools;
pub mod health;
mod held_exit;
pub use thalamus_harness_runner::high_water;
pub mod holder_launch;
pub(crate) use thalamus_harness_runner::host_db;
mod catalog_trust;
mod journal_hosts;
mod kept_requests;
mod listed_logins;
pub mod model_facts;
pub mod module_secrets;
pub mod move_sessions;
pub mod moved_rows;
pub mod moved_view;
pub use thalamus_harness_runner::native_tools;
pub use thalamus_harness_runner::neutral;
pub mod opencode2;
pub(crate) use thalamus_harness_runner::payer;
mod personal;
pub mod pi_head;
pub mod pi_hosted;
pub(crate) mod pi_program;
pub mod preflight;
#[cfg(target_os = "linux")]
pub mod process_name;
#[cfg(test)]
mod program_only_data;
mod publish_new;
pub mod reclaim_lines;
pub mod repair_hidden_pi_replies;
pub use thalamus_harness_runner::removals;
pub mod restore_install;
pub mod retention_apply_command;
use thalamus_harness_runner::routing;
#[cfg(all(test, feature = "test-support", target_os = "linux"))]
#[path = "runner/person_store_real.rs"]
mod person_store_real;
pub mod runner;
mod runner_assembly;
pub use runner_assembly::{RunnerAssembly, StoreAssembly};
pub use thalamus_harness_runner::runner_snapshot;
mod proxy_change;
mod proxy_env;
pub use thalamus_harness_runner::scope_epochs;
pub mod runtime_trees;
pub(crate) mod scenario_copy;
pub use thalamus_harness_runner::session_events;
pub mod session_rows;
pub mod staging;
mod told_models;
mod upload;
mod upstream_tls;
use thalamus_harness_runner::store_schema;
pub mod vault_relay;
pub mod wire;

#[cfg(test)]
pub(crate) use thalamus_harness_support::absent;
pub use thalamus_harness_support::{management, now, Error, MODULE_ID};
pub(crate) use thalamus_harness_support::{module_identity, private_fs, sqlite_integer};

#[cfg(test)]
pub(crate) use thalamus_harness_runner::step_cost;
#[cfg(test)]
mod runner_tests;
#[cfg(test)]
mod tests;
pub use thalamus_harness::process_identity;
mod plugin_swap;
