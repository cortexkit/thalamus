use std::{
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};

/// Put scratch below thalamus-tests, like thalamus_core::test_scratch_dir, so
/// thousands of test runs leave only one entry in the shared temporary root.
/// This helper avoids a dependency on the gateway implementation just for tests.
pub fn scratch(label: &str) -> PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let root = std::env::temp_dir().join("thalamus-tests");
    std::fs::create_dir_all(&root).expect("project scratch root");
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let path = root.join(format!(
        "harness-{label}-{}-{nanos}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&path).expect("test scratch directory");
    path
}
