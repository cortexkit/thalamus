//! Opt-in Codex 0.144.0 app-server transport and lifecycle runner, not yet connected to
//! the module.
//!
//! Launches require a new adapter-owned workspace because project files can load
//! extra skills, instructions and rules. The runner tracks message delivery in the
//! shared harness receipt ledger. The transcript reader reads Codex's own rollout files.
//! Module tools reach Codex through a per-session authenticated MCP front (`mcp`); Codex
//! keeps its own `apply_patch` and shell tools under its workspace-write sandbox with
//! network off. Approval and question requests are refused (`approvals`).
//!
//! Model traffic goes through the Thalamus gateway's `/codex/` route, which attaches
//! a ChatGPT subscription account's credentials; Codex itself only ever holds a
//! placeholder key. Each launch registers with the gateway before spawn, binds its
//! thread once Codex has chosen it, and reports admission (`gateway`). The registry
//! itself is a seam (`gateway::GatewayRegistry`) that the module implements.

pub mod approvals;
pub mod config;
pub mod gateway;
pub mod host;
pub mod mcp;
pub mod protocol;
pub mod runner;
pub mod transcript;

pub type Result<T> = std::result::Result<T, String>;
