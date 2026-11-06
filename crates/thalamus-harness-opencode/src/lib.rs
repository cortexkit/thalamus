//! The harness adapter for OpenCode 2: it launches the private shared OpenCode 2 server,
//! verifies its version, and drives its sessions over the server's HTTP API. Launch and
//! recovery details are recorded in
//! `.cortexkit/internal-docs/investigations/harness-step3-opencode2.md`.
//!
//! `host` owns the private `opencode serve` process (spawn, version check, credential,
//! process inventory and identity-checked shutdown), `http` is the authenticated
//! loopback client every call goes through, and `v2` drives sessions on the server.

pub mod host;
pub mod http;
pub mod v2;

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
