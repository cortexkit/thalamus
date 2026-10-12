//! Claude Code adapter for the harness module, as designed in docs/harness-step3-claude-code.md.
//!
//! The module launches Claude Code headless and drives its stream-json protocol directly, one
//! process per session. Each part is its own module so the parts can be built and reviewed
//! independently: `host` owns the process (argv, private settings, version check, process
//! identity and the stop ladder), `protocol` is the stream-json codec, `runner` drives sessions
//! and records every delivery in the receipt ledger, `transcript` reads Claude Code's session
//! file, and `mcp` is the per-session loopback MCP front for module tools.

pub mod host;
pub mod mcp;
pub mod protocol;
pub mod runner;
pub mod transcript;
