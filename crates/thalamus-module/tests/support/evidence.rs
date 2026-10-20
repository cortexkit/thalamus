use std::{
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

static RUN: AtomicU64 = AtomicU64::new(0);

/// The directory every run of this harness is created in. Everything under it belongs
/// to this harness, which is what lets the startup sweep tell its own leftover daemons
/// from anyone else's. It sits under the system temp directory, never the operator's
/// HOME, so a test run cannot write into the operator's application data.
pub fn runs_root() -> PathBuf {
    std::env::temp_dir().join("thalamus-tests/real-daemon")
}

/// Create a fresh directory for one daemon run and keep it after the test, including
/// runs that fail during setup, so a failure can be examined afterwards.
pub fn new_run(label: &str) -> PathBuf {
    new_run_owned_by(label, std::process::id())
}

/// Like [`new_run`], but names `owner` as the test process the run belongs to.
///
/// The directory name is `<label>-<owner pid>-<nanos>-<counter>`, and the startup
/// sweep reads the owner pid back out of it: a daemon whose owner is no longer running
/// was left behind by a harness that died. Naming a stand-in owner is how a test stages
/// such an orphan without killing itself.
pub fn new_run_owned_by(label: &str, owner: u32) -> PathBuf {
    let parent = runs_root();
    crate::common::create_private_dir_all(&parent).unwrap();
    let root = parent.join(format!(
        "{label}-{owner}-{}-{}",
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
        RUN.fetch_add(1, Ordering::Relaxed)
    ));
    crate::common::create_private_dir_all(&root).expect("test evidence directory must be new");
    root
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn evidence_stays_in_private_scratch_not_operator_home() {
        let home = PathBuf::from(std::env::var_os("HOME").expect("HOME"));
        let scratch = std::env::temp_dir();
        // A build runner may give the job a private HOME that holds its temp
        // directory; only there may the scratch evidence root sit under HOME.
        let home_holds_scratch = scratch.starts_with(&home);
        let root = runs_root();
        // Check the actual destination before creating it, so a regression cannot
        // write into the operator's application data while testing the guard.
        assert!(
            root.starts_with(&scratch),
            "test evidence would land outside private scratch: {}",
            root.display()
        );
        assert!(
            !root.starts_with(&home) || home_holds_scratch,
            "test evidence would land under the operator HOME: {}",
            root.display()
        );
        let run = new_run("scratch-location-proof");
        assert!(run.starts_with(&root));
        assert!(!run.starts_with(&home) || home_holds_scratch);
        std::fs::write(run.join("evidence-marker"), "private").unwrap();
    }
}
