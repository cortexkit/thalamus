//! Opt-in Codex 0.144.0 app-server transport and lifecycle runner, not yet connected to
//! the module.
//!
//! Launches require a new adapter-owned workspace because project files can load
//! extra skills, instructions and rules. The runner tracks message delivery in the
//! shared harness receipt ledger, but nothing registers its sessions with the module
//! yet. The transcript reader reads Codex's own rollout files. This crate does not supply
//! gateway credentials or replace every native tool. Those features require separate
//! module integrations.

pub mod config;
pub mod host;
pub mod protocol;
pub mod runner;
pub mod transcript;

pub type Result<T> = std::result::Result<T, String>;
