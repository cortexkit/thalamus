//! The harness adapter launches private OpenCode 1 and 2 servers and verifies their versions.
//! The OpenCode 1 runner uses its HTTP/event API, session admission and receipts to
//! confirm deliveries. Host-specific launch and recovery details are recorded in
//! `.cortexkit/internal-docs/investigations/harness-step2-opencode.md` and
//! `.cortexkit/internal-docs/investigations/harness-step3-opencode2.md`.
//!
//! The halves are kept in separate modules so they can be built and reviewed independently:
//! `host` owns the private `opencode serve` process (spawn, version check, credential,
//! process inventory and identity-checked shutdown) for both versions, `runner` drives
//! sessions on an OpenCode 1.x server over its v1 HTTP and event API and records deliveries
//! in the receipt ledger, and `v2` drives sessions on a shared OpenCode 2 server.

mod history_projection;
pub mod host;
pub mod runner;
pub mod v2;

/// OpenCode 1 canonicalizes its directory on create; keep the caller's accepted
/// spelling while verifying that the stored directory names the same project.
pub fn same_project_root(requested: &str, actual: &str) -> bool {
    requested == actual
        || std::fs::canonicalize(requested)
            .ok()
            .zip(std::fs::canonicalize(actual).ok())
            .is_some_and(|(a, b)| a == b)
}

/// A fresh scratch directory for one test, under one owner-only root in the system
/// temp folder, so a suite leaves a single entry there. The name joins the process id
/// and a per-process counter, so two tests never share a path.
#[cfg(test)]
pub(crate) fn test_scratch_dir(label: &str) -> std::path::PathBuf {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let root = std::env::temp_dir().join("thalamus-tests");
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        let _ = std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&root);
    }
    #[cfg(not(unix))]
    let _ = std::fs::create_dir_all(&root);
    root.join(format!(
        "{label}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ))
}
