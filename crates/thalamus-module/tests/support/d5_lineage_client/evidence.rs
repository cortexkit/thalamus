use std::{
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

static RUN: AtomicU64 = AtomicU64::new(0);

/// The directory every run of this rig lives under, and the only `--subc` path a
/// sweep may treat as belonging to a test. A supervised gateway is launched from
/// the installed binary against a connection file under `cortexkit/run`, so no
/// production process can be named by a path beneath this one.
pub fn runs_root() -> PathBuf {
    PathBuf::from(std::env::var_os("HOME").expect("HOME is required for durable test evidence"))
        .join(".local/share/cortexkit/thalamus/verification/d5-lineage-client")
}

/// Retain each daemon run independently, including runs that fail setup.
pub fn new_run(label: &str) -> PathBuf {
    let parent = runs_root();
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
