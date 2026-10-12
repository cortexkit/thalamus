//! OpenCode adapter for the harness module, as designed in docs/harness-step2-opencode.md
//! and, for the OpenCode 2 host, docs/harness-step3-opencode2.md.
//!
//! The halves are kept in separate modules so they can be built and reviewed independently:
//! `host` owns the private `opencode serve` process (spawn, version check, credential,
//! process inventory and identity-checked shutdown), `runner` drives sessions on an
//! OpenCode 1.x server over its v1 HTTP and event API, and `runner_v2` drives sessions on an
//! OpenCode 2 server over its `/api/session` API. Both runners record every delivery in the
//! receipt ledger and take the same constructor inputs, so the module can hold either.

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
