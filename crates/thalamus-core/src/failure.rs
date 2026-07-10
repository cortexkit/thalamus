//! Durable self-reporting failure state.
//!
//! The module runs as a child process supervised by a daemon that owns its
//! stdio, so the module's stderr is invisible. Every failure path must instead
//! write a readable reason into a file the operator can inspect. The state is a
//! small JSON document the module rewrites atomically: the last failure reason,
//! a running failure count, and the timestamp of the last successful exchange.
//!
//! The state is intentionally coarse: it records the LAST failure and a running
//! count, not a ring buffer. The capture directory ([`crate::capture`]) holds the
//! full byte-level forensics; this file answers "is the proxy healthy, and if
//! not, why" at a glance.

use std::{
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

use serde::{Deserialize, Serialize};

/// A durable, atomically-rewritten record of the module's health.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct FailureState {
    /// Total failures observed since the state file was created.
    pub failure_count: u64,
    /// Human-readable reason for the most recent failure, `None` when healthy.
    pub last_error: Option<String>,
    /// Unix-millis timestamp of the most recent failure, `None` when healthy.
    pub last_failure_at_ms: Option<u64>,
    /// Unix-millis timestamp of the last successful proxied exchange, if any.
    pub last_ok_at_ms: Option<u64>,
}

impl FailureState {
    /// Record a failure with a readable reason, bumping the count and timestamp.
    pub fn record_failure(&mut self, reason: impl Into<String>) {
        self.failure_count += 1;
        self.last_error = Some(reason.into());
        self.last_failure_at_ms = Some(now_ms());
    }

    /// Record a successful exchange. Does not clear the failure history (the
    /// count and last_error remain for post-mortem); only stamps last_ok.
    pub fn record_ok(&mut self) {
        self.last_ok_at_ms = Some(now_ms());
    }
}

/// A handle that owns the on-disk failure-state file and keeps an in-memory copy.
///
/// Writes are atomic (write-temp-then-rename) so a reader never sees a torn
/// document even if the module is killed mid-write.
#[derive(Debug)]
pub struct FailureSink {
    path: PathBuf,
    state: FailureState,
}

impl FailureSink {
    /// Open (or create) the failure-state file at `path`, loading any prior state.
    /// A missing or unreadable file starts from a clean default (and the first
    /// write repairs it) — reporting must never itself be a failure path.
    pub fn open(path: impl Into<PathBuf>) -> Self {
        let path = path.into();
        let state = std::fs::read(&path)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<FailureState>(&bytes).ok())
            .unwrap_or_default();
        Self { path, state }
    }

    /// The current in-memory state.
    pub fn state(&self) -> &FailureState {
        &self.state
    }

    /// Record a failure and flush it durably.
    pub fn fail(&mut self, reason: impl Into<String>) {
        self.state.record_failure(reason);
        self.flush();
    }

    /// Record a success and flush it durably.
    pub fn ok(&mut self) {
        self.state.record_ok();
        self.flush();
    }

    /// Atomically persist the current state. A write error is swallowed (stderr is
    /// invisible under supervision and failing to write the failure file must not
    /// crash the proxy) — the next flush retries.
    fn flush(&self) {
        let Ok(bytes) = serde_json::to_vec_pretty(&self.state) else {
            return;
        };
        write_atomic(&self.path, &bytes);
    }
}

/// Write `bytes` to `path` atomically: write a sibling temp file then rename over
/// the target, so a concurrent reader sees either the old or the new document,
/// never a partial one.
fn write_atomic(path: &Path, bytes: &[u8]) {
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    let tmp = path.with_extension("tmp");
    if std::fs::write(&tmp, bytes).is_ok() {
        let _ = std::fs::rename(&tmp, path);
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmp_path(label: &str) -> PathBuf {
        let n = std::time::SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!(
            "thalamus-failure-{label}-{}-{n}.json",
            std::process::id()
        ))
    }

    #[test]
    fn records_and_persists_failure() {
        let path = tmp_path("fail");
        {
            let mut sink = FailureSink::open(&path);
            assert_eq!(sink.state().failure_count, 0);
            sink.fail("upstream connect refused");
        }
        // A fresh handle reloads the persisted state.
        let reopened = FailureSink::open(&path);
        assert_eq!(reopened.state().failure_count, 1);
        assert_eq!(
            reopened.state().last_error.as_deref(),
            Some("upstream connect refused")
        );
        assert!(reopened.state().last_failure_at_ms.is_some());
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn ok_stamps_without_clearing_history() {
        let path = tmp_path("ok");
        let mut sink = FailureSink::open(&path);
        sink.fail("boom");
        sink.ok();
        assert_eq!(sink.state().failure_count, 1);
        assert_eq!(sink.state().last_error.as_deref(), Some("boom"));
        assert!(sink.state().last_ok_at_ms.is_some());
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn missing_file_starts_clean() {
        let path = tmp_path("missing");
        let sink = FailureSink::open(&path);
        assert_eq!(*sink.state(), FailureState::default());
    }
}
