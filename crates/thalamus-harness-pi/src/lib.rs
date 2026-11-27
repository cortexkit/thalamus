//! The Pi adapter gives each session a private agent directory and child process, sends the
//! bridge credential through a pipe, and closes stdin before escalating shutdown. A module can
//! die while a child process group remains; the next startup uses the saved child/owner start
//! identities to find that orphan without signalling a reused PID. Launch and shutdown behavior
//! was measured on Pi 1.1.0 and again on the pinned Pi 1.3.0.
//!
//! Host-facing parts are kept in separate modules:
//! `host` owns one private Pi RPC child per session (agent directory, environment,
//! version check, process identity and the stop ladder) and starts hosted heads on a
//! person's own session file, `rpc` is the JSONL client over that child's stdio,
//! `session_file` reads a session file's header without writing it, and `supervised`
//! supplies host lifecycle control for the generic runner.

pub mod content;
pub mod history;
#[cfg(unix)]
pub mod host;
pub mod rpc;
pub mod session_file;
#[cfg(unix)]
pub mod supervised;
