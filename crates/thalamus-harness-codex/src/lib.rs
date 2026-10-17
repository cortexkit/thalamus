//! Opt-in Codex 0.144.0 app-server transport, not yet connected to the module.
//!
//! Launches require a new adapter-owned workspace because project files can load
//! extra skills, instructions and rules. This crate does not register sessions,
//! track durable message delivery, supply gateway credentials or replace every
//! native tool. Those features require separate module integrations.

pub mod config;
pub mod host;
pub mod protocol;
pub mod transcript;

pub type Result<T> = std::result::Result<T, String>;
