use std::{
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

static RUN: AtomicU64 = AtomicU64::new(0);

/// Create a fresh directory for one daemon run and keep it after the test, including
/// runs that fail during setup, so a failure can be examined afterwards.
pub fn new_run(label: &str) -> PathBuf {
    let parent = PathBuf::from(
        std::env::var_os("HOME").expect("HOME is required for durable test evidence"),
    )
    .join(".local/share/cortexkit/thalamus/verification/real-daemon");
    std::fs::create_dir_all(&parent).unwrap();
    let root = parent.join(format!(
        "{label}-{}-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
        RUN.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&root).expect("test evidence directory must be new");
    root
}
