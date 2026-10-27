//! The harness adapter launches private OpenCode 1 and 2 servers and verifies their versions.
//! The OpenCode 1 runner uses its HTTP/event API, session admission and receipts to
//! confirm deliveries. Host-specific launch and recovery details are recorded in
//! `.cortexkit/internal-docs/investigations/harness-step2-opencode.md` and
//! `.cortexkit/internal-docs/investigations/harness-step3-opencode2.md`.
//!
//! The halves are kept in separate modules so they can be built and reviewed independently:
//! `host` owns the private `opencode serve` process (spawn, version check, credential,
//! process inventory and identity-checked shutdown) for both versions, while `runner` drives
//! sessions on an OpenCode 1.x server over its v1 HTTP and event API and records deliveries
//! in the receipt ledger.

mod history_projection;
pub mod host;
pub mod runner;

/// OpenCode 1 canonicalizes its directory on create; keep the caller's accepted
/// spelling while verifying that the stored directory names the same project.
pub fn same_project_root(requested: &str, actual: &str) -> bool {
    requested == actual
        || std::fs::canonicalize(requested)
            .ok()
            .zip(std::fs::canonicalize(actual).ok())
            .is_some_and(|(a, b)| a == b)
}
