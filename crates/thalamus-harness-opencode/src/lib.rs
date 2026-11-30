//! The harness adapter for OpenCode 2: it prepares private OpenCode 2 servers and
//! provides a client for their HTTP API.
//!
//! `host` checks the executable version and prepares launch settings and inventory.
//! In production the harness module's holder launches and owns `opencode serve`.
//! `v2` drives sessions through the authenticated loopback client in `http`.

pub mod host;
pub mod http;
pub mod v2;

/// A fresh scratch directory for one test, under one owner-only root in the system
/// temp folder, so a suite leaves a single entry there. The name joins the process id
/// and a per-process counter, so two tests never share a path.
#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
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
    root.join(format!(
        "{label}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ))
}
