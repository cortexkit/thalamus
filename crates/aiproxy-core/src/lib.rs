#![forbid(unsafe_code)]

//! aiproxy-core — the byte-honest MITM proxy spine plus the pure logic the
//! ai-proxy module wraps. Wire-agnostic: this crate has no dependency on the
//! module's wire transport, so it is unit-testable in isolation (core = pure
//! logic).
//!
//! Responsibilities:
//! - [`proxy`] accept a Claude Code request on a plain-HTTP loopback listener,
//!   forward it verbatim to the upstream over TLS, stream the SSE response back
//!   unchanged (byte-honest forwarding).
//! - [`capture`] dump every intercepted exchange to disk verbatim, so a reviewer
//!   can prove byte-verbatim pass-through.
//! - [`failure`] durable self-reporting failure state (the module's stderr is
//!   invisible under process supervision).
//! - [`identity`] wire-request → compaction identity (session-id key +
//!   project_root scope) for the downstream route binding.
//!
//! Later work (last-known-good replay, transform splice, restart persistence)
//! builds on this spine.

pub mod capture;
pub mod failure;
pub mod identity;
pub mod proxy;

pub use capture::CaptureSink;
pub use failure::{FailureSink, FailureState};
pub use identity::{extract_identity, RequestIdentity, HARNESS_CLAUDE_CODE};
pub use proxy::{
    build_upstream_client, parse_listen_addr, run_listener, ProxyState, Upstream, UpstreamClient,
};
