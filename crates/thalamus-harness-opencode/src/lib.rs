//! OpenCode 1 and 2 use different server and event APIs, so the harness adapter keeps
//! separate runners: v1 uses the legacy HTTP/event API, while v2 uses session and event routes.
//! The launcher verifies the host version; both runners use session admission and receipts to
//! confirm deliveries. Host-specific launch and recovery details are recorded in
//! `.cortexkit/internal-docs/investigations/harness-step2-opencode.md` and
//! `.cortexkit/internal-docs/investigations/harness-step3-opencode2.md`.
//!
//! The halves are kept in separate modules so they can be built and reviewed independently:
//! `host` owns the private `opencode serve` process (spawn, version check, credential,
//! process inventory and identity-checked shutdown), `runner` drives sessions on an
//! OpenCode 1.x server over its v1 HTTP and event API, and `runner_v2` drives sessions on an
//! OpenCode 2 server over its `/api/session` API. Both runners record every delivery in the
//! receipt ledger and take the same constructor inputs, so the module can hold either.

mod history_projection;
pub mod host;
pub mod runner;
pub mod runner_v2;

/// OpenCode 1 canonicalizes its directory on create; keep the caller's accepted
/// spelling while verifying that the stored directory names the same project.
pub fn same_project_root(requested: &str, actual: &str) -> bool {
    requested == actual
        || std::fs::canonicalize(requested)
            .ok()
            .zip(std::fs::canonicalize(actual).ok())
            .is_some_and(|(a, b)| a == b)
}
