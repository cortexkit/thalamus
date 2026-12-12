//! The runner's agent streams (`thalamus_harness_runner::agent_streams`), with the module's
//! `restore-agents` command and the move rig its real-host tests share.
pub use thalamus_harness_runner::agent_streams::*;

pub mod command;
#[cfg(test)]
pub(crate) mod round_trip;
