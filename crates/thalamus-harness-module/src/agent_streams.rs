//! The runner's agent streams (`thalamus_harness_runner::agent_streams`), with the module's
//! `restore-agents` command and `round_trip`, the rig its real-host tests share: it streams
//! the runner's sessions to a stand-in session door and restores their harness data from
//! those streams.
pub use thalamus_harness_runner::agent_streams::*;

pub mod command;
pub mod kept_part_file;
#[cfg(test)]
pub(crate) mod round_trip;
