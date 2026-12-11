#![forbid(unsafe_code)]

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

mod absent;
pub mod logging;

#[cfg(test)]
#[path = "../../../tests/support/tracing.rs"]
mod test_tracing;

mod agent_data;
pub mod agent_streams;
mod billing_roots;
pub mod bridge;
pub mod claude_code;
pub mod cli;
pub mod compaction;
pub mod config;
mod settings;
pub use settings::user_path;
pub(crate) mod drain;
pub mod engram_catalog;
pub(crate) mod fact_events;
pub mod harness_move_command;
pub(crate) mod head_tools;
pub mod health;
pub mod high_water;
pub mod holder_launch;
pub(crate) mod host_db;
pub mod management;
mod module_identity;
pub mod module_secrets;
pub mod move_sessions;
pub mod moved_rows;
pub mod moved_view;
pub mod native_tools;
pub mod neutral;
pub mod opencode2;
pub(crate) mod payer;
pub mod pi_head;
pub mod pi_hosted;
pub mod preflight;
mod private_fs;
pub mod reclaim_lines;
mod remote_outage;
pub mod removals;
pub mod restore_install;
pub mod retention_apply_command;
mod routing;
pub mod runner;
mod runner_assembly;
pub mod runner_snapshot;
pub(crate) mod scenario_copy;
pub mod session_events;
pub mod session_rows;
pub mod staging;
mod store_schema;
mod stream_digest;
pub mod vault_relay;
pub mod wire;

pub const MODULE_ID: &str = "thalamus-harness";

/// The module id of the runner that hosts sessions of `harness`: this module hosts every
/// harness's sessions (OpenCode 2, Pi and Claude Code). A session's llm-runner reference
/// is computed over it (as every reader computes it), so everything this binary publishes
/// about a session (its turn events, step hints) names it the same way.
pub fn runner_module(_harness: &str) -> &'static str {
    MODULE_ID
}
pub type Error = Box<dyn std::error::Error + Send + Sync>;

mod sqlite_integer {
    use rusqlite::{Error, Result, Row};
    use std::num::TryFromIntError;

    pub(crate) fn sql_i64(value: impl TryInto<i64, Error = TryFromIntError>) -> Result<i64> {
        value
            .try_into()
            .map_err(|err| Error::ToSqlConversionFailure(Box::new(err)))
    }

    pub(crate) fn optional_sql_i64(value: Option<u64>) -> Result<Option<i64>> {
        value.map(sql_i64).transpose()
    }

    fn unsigned<T: TryFrom<i64>>(value: i64, column: usize) -> Result<T> {
        T::try_from(value).map_err(|_| Error::IntegralValueOutOfRange(column, value))
    }

    pub(crate) fn read_u64(row: &Row<'_>, column: usize) -> Result<u64> {
        unsigned(row.get(column)?, column)
    }

    pub(crate) fn read_optional_u64(row: &Row<'_>, column: usize) -> Result<Option<u64>> {
        row.get::<_, Option<i64>>(column)?
            .map(|value| unsigned(value, column))
            .transpose()
    }

    pub(crate) fn read_usize(row: &Row<'_>, column: usize) -> Result<usize> {
        unsigned(row.get(column)?, column)
    }
}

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
mod plugin_swap;
