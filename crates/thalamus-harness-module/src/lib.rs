#![forbid(unsafe_code)]

pub mod logging;

pub mod agent_data;
pub mod agent_data_files;
pub mod bridge;
pub mod claude;
mod claude_workers;
pub mod cli;
pub mod core_client;
pub mod engram_catalog;
pub mod engram_door;
pub mod gateway_client;
pub mod health;
mod lanes;
pub mod ledger_ui;
pub mod management;
pub mod mc_dreamer;
pub mod mc_historian;
pub mod mc_relay;
pub mod mc_ui;
pub mod native_tools;
pub mod opencode;
pub mod opencode_rows;
mod pi;
pub mod runner;
pub mod session_events;
pub mod user_bridge;
pub mod wire;

pub const MODULE_ID: &str = "thalamus-harness";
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
#[cfg(test)]
mod tests;
