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

// Live status reads the in-memory state; only bound the staleness of the diagnostic file.
const OK_FLUSH_MIN_INTERVAL_MS: u64 = 60_000;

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
        self.record_failure_at(reason, now_ms());
    }

    fn record_failure_at(&mut self, reason: impl Into<String>, at_ms: u64) {
        self.failure_count += 1;
        self.last_error = Some(reason.into());
        self.last_failure_at_ms = Some(at_ms);
    }

    /// Record a successful exchange. Does not clear the failure history (the
    /// count and last_error remain for post-mortem); only stamps last_ok.
    pub fn record_ok(&mut self) {
        self.record_ok_at(now_ms());
    }

    fn record_ok_at(&mut self, at_ms: u64) {
        self.last_ok_at_ms = Some(at_ms);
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
    last_flush_at_ms: Option<u64>,
    #[cfg(test)]
    write_count: usize,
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
        let last_flush_at_ms = state.last_ok_at_ms.max(state.last_failure_at_ms);
        let legacy_lkg_error = state
            .last_error
            .as_deref()
            .is_some_and(|error| error.to_ascii_lowercase().contains("lkg"));
        let mut sink = Self {
            path,
            state,
            last_flush_at_ms,
            #[cfg(test)]
            write_count: 0,
        };
        if legacy_lkg_error {
            // The LKG subsystem was removed; this one-time migration retires its
            // forensic residue so proxy.status and disk state stop surfacing a deleted
            // subsystem error while preserving the failure history timestamps and count.
            sink.state.last_error = None;
            let _ = sink.flush();
        }
        sink
    }

    /// The current in-memory state.
    pub fn state(&self) -> &FailureState {
        &self.state
    }

    /// Record a failure and flush it durably.
    pub fn fail(&mut self, reason: impl Into<String>) {
        self.fail_at(reason, now_ms());
    }

    fn fail_at(&mut self, reason: impl Into<String>, at_ms: u64) {
        self.state.record_failure_at(reason, at_ms);
        if self.flush() {
            self.last_flush_at_ms = Some(at_ms);
        }
    }

    /// Record a success immediately in memory and periodically persist the latest stamp.
    pub fn ok(&mut self) {
        self.ok_at(now_ms());
    }

    fn ok_at(&mut self, at_ms: u64) {
        self.state.record_ok_at(at_ms);
        let flush_due = match self.last_flush_at_ms {
            Some(last_flush) => {
                at_ms < last_flush || at_ms.saturating_sub(last_flush) >= OK_FLUSH_MIN_INTERVAL_MS
            }
            None => true,
        };
        if flush_due && self.flush() {
            self.last_flush_at_ms = Some(at_ms);
        }
    }

    /// Atomically persist the current state. A write error is swallowed (stderr is
    /// invisible under supervision and failing to write the failure file must not
    /// crash the proxy) — the next flush retries.
    fn flush(&mut self) -> bool {
        let Ok(bytes) = serde_json::to_vec_pretty(&self.state) else {
            return false;
        };
        #[cfg(test)]
        {
            self.write_count += 1;
        }
        write_atomic(&self.path, &bytes)
    }
}

/// Write `bytes` to `path` atomically: write a sibling temp file then rename over
/// the target, so a concurrent reader sees either the old or the new document,
/// never a partial one.
fn write_atomic(path: &Path, bytes: &[u8]) -> bool {
    if let Some(parent) = path.parent() {
        let _ = crate::private_fs::create_private_dir_all(parent);
    }
    let tmp = path.with_extension("tmp");
    if crate::private_fs::write_private(&tmp, bytes).is_err() {
        return false;
    }
    std::fs::rename(&tmp, path).is_ok()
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
        crate::test_scratch_dir(&format!("failure-{label}"))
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
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(path.parent().unwrap())
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o700
            );
            assert_eq!(
                std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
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
    fn repeated_ok_calls_coalesce_disk_writes() {
        let path = tmp_path("ok-throttle");
        let mut sink = FailureSink::open(&path);

        for _ in 0..100 {
            sink.ok_at(1_000);
        }
        assert_eq!(sink.write_count, 1);
        assert_eq!(FailureSink::open(&path).state().last_ok_at_ms, Some(1_000));

        sink.ok_at(1_000 + OK_FLUSH_MIN_INTERVAL_MS - 1);
        assert_eq!(sink.write_count, 1);
        sink.ok_at(1_000 + OK_FLUSH_MIN_INTERVAL_MS);
        assert_eq!(sink.write_count, 2);
        assert_eq!(
            FailureSink::open(&path).state().last_ok_at_ms,
            Some(1_000 + OK_FLUSH_MIN_INTERVAL_MS)
        );
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn failure_flushes_immediately_inside_ok_interval() {
        let path = tmp_path("fail-after-ok");
        let mut sink = FailureSink::open(&path);

        sink.ok_at(10_000);
        sink.ok_at(10_001);
        assert_eq!(sink.write_count, 1);

        sink.fail_at("first", 10_002);
        assert_eq!(sink.write_count, 2);
        let persisted = FailureSink::open(&path);
        assert_eq!(persisted.state().failure_count, 1);
        assert_eq!(persisted.state().last_error.as_deref(), Some("first"));
        assert_eq!(persisted.state().last_failure_at_ms, Some(10_002));
        assert_eq!(persisted.state().last_ok_at_ms, Some(10_001));

        sink.fail_at("second", 10_003);
        assert_eq!(sink.write_count, 3);
        let persisted = FailureSink::open(&path);
        assert_eq!(persisted.state().failure_count, 2);
        assert_eq!(persisted.state().last_error.as_deref(), Some("second"));
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn open_retires_legacy_lkg_error_without_resetting_failure_history() {
        let path = tmp_path("legacy-lkg");
        let prior = FailureState {
            failure_count: 2,
            last_error: Some("lkg store boot: lkg self-check read did not match write".into()),
            last_failure_at_ms: Some(10),
            last_ok_at_ms: Some(20),
        };
        std::fs::write(&path, serde_json::to_vec(&prior).unwrap()).unwrap();

        let sink = FailureSink::open(&path);
        assert_eq!(
            sink.write_count, 1,
            "the migration must rewrite the file once"
        );
        assert_eq!(sink.state().last_error, None);
        assert_eq!(sink.state().failure_count, 2);
        assert_eq!(sink.state().last_failure_at_ms, prior.last_failure_at_ms);
        assert_eq!(sink.state().last_ok_at_ms, prior.last_ok_at_ms);

        let persisted: FailureState =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(persisted.last_error, None);
        assert_eq!(persisted.failure_count, 2);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn open_preserves_non_lkg_error_without_rewriting() {
        let path = tmp_path("non-lkg");
        let prior = FailureState {
            failure_count: 3,
            last_error: Some("transform_failed: provider returned invalid bytes".into()),
            last_failure_at_ms: Some(30),
            last_ok_at_ms: Some(40),
        };
        let encoded = serde_json::to_vec(&prior).unwrap();
        std::fs::write(&path, &encoded).unwrap();

        let sink = FailureSink::open(&path);
        assert_eq!(
            sink.write_count, 0,
            "normal boots must not rewrite the file"
        );
        assert_eq!(sink.state(), &prior);
        assert_eq!(std::fs::read(&path).unwrap(), encoded);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn missing_file_starts_clean() {
        let path = tmp_path("missing");
        let sink = FailureSink::open(&path);
        assert_eq!(*sink.state(), FailureState::default());
    }
}
