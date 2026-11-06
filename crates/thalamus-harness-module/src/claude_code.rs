//! Claude Code sessions hosted on the runner.
//!
//! Each session runs as its own headless `claude -p` process driven over stream-json. The
//! module serves the plan's tools to it over one MCP server, and every model request it
//! makes goes through the module's loopback gateway, which owns the request's bytes on the
//! way to Anthropic. Its history is read from Claude Code's own session file (the request
//! journal Claude Code writes there), never copied. The design and the measurements behind
//! it are in `.cortexkit/internal-docs/designs/claude-code-runner.md`.

pub mod gateway;
pub mod mcp;
pub mod tool_names;
