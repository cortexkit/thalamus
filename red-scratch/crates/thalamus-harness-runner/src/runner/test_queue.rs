//! Private queue parking for conformance adapters, absent from shipping builds.
//!
//! A marker borrows the runner's idle-start selection gate: accepted sends remain
//! durable and observable without creating a run. Removing it lets ordinary
//! observation choose their next turn, as for §9.24's parked session.

use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};

pub const HOLD_DIRECTORY_ENV: &str = "THALAMUS_TEST_IDLE_QUEUE_HOLD_DIR";

/// A session-specific marker inside an adapter's private instance directory.
pub fn marker(directory: &Path, session_ref: &str) -> PathBuf {
    directory.join(format!("{:x}", Sha256::digest(session_ref.as_bytes())))
}

pub(super) fn held(session_ref: &str) -> bool {
    std::env::var_os(HOLD_DIRECTORY_ENV)
        .is_some_and(|directory| marker(Path::new(&directory), session_ref).is_file())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn queue_hold_markers_are_private_to_a_session_and_instance() {
        let directory = tempfile::tempdir().unwrap();
        let held = marker(directory.path(), "session-one");
        std::fs::write(&held, b"").unwrap();
        assert!(held.is_file());
        assert!(!marker(directory.path(), "session-two").exists());
        let other = tempfile::tempdir().unwrap();
        assert!(!marker(other.path(), "session-one").exists());
        std::fs::remove_file(held).unwrap();
        assert!(!marker(directory.path(), "session-one").exists());
    }
}
