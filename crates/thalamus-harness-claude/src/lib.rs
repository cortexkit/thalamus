//! Claude Code adapter for the harness module. It launches one isolated headless process per
//! session, encodes Claude Code's stream-json protocol, and reads native session files.
//!
//! Each part is its own module so the parts can be built and reviewed independently:
//! `host` owns the process (argv, private settings, version check, process identity and the
//! stop ladder), `protocol` is the stream-json codec, `transcript` reads Claude Code's session
//! file, and `mcp` is the per-session loopback MCP front for module tools.

pub mod host;
pub mod mcp;
pub mod protocol;
pub mod transcript;
