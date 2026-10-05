//! Byte-level request/response capture to a dump directory.
//!
//! Every gateway exchange is dumped to disk verbatim so a reviewer can diff
//! the exact bytes the proxy forwarded against what the harness sent, and prove
//! byte-verbatim pass-through. The capture is deliberately dumb — raw bytes plus
//! a small JSON sidecar of metadata — so it never rewrites the wire.
//!
//! Layout, per exchange `NNN` (monotonic, zero-padded):
//!   NNN-req-meta.json     method, path, headers, body length, timestamps
//!   NNN-req-body          the raw request body bytes (verbatim)
//!   NNN-resp-meta.json    status, headers, streamed byte count
//!   NNN-resp-body         the raw response body bytes (verbatim, incl. gzip/SSE)
//!
//! Capture is opt-in via a directory: when no dir is configured the sink is a
//! no-op and costs nothing on the hot path.

use std::{
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::{SystemTime, UNIX_EPOCH},
};

use serde::Serialize;

/// A monotonic exchange-id allocator plus the target directory. Cloneable and
/// shared across concurrent exchanges; each exchange gets a unique id.
#[derive(Debug, Clone)]
pub struct CaptureSink {
    inner: Option<Arc<CaptureInner>>,
}

#[derive(Debug)]
struct CaptureInner {
    dir: PathBuf,
    counter: AtomicU64,
    /// Writes that failed after the sink opened successfully.
    ///
    /// Every write here discards its error, because a capture failure must never
    /// affect the request being served. That makes a sink which opened cleanly and
    /// then fails every write indistinguishable from one with nothing to record: it
    /// reports a real directory, and the directory is empty. Counting the failures is
    /// what separates "nothing happened" from "nothing was written".
    write_failures: AtomicU64,
}

impl CaptureInner {
    /// Write a capture file, counting a failure rather than surfacing it.
    ///
    /// The error is deliberately not propagated: a capture failure must never affect
    /// the request being served. The count is what makes it observable anyway.
    fn write(&self, path: &Path, bytes: &[u8]) {
        if crate::private_fs::write_private(path, bytes).is_err() {
            self.write_failures.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// Metadata sidecar for a captured request.
#[derive(Debug, Serialize)]
pub struct RequestMeta<'a> {
    pub exchange_id: u64,
    pub method: &'a str,
    pub path: &'a str,
    /// Header name/value pairs in wire order.
    pub headers: &'a [(String, String)],
    pub body_len: usize,
    pub received_at_ms: u64,
}

/// Metadata sidecar for a captured response.
#[derive(Debug, Serialize)]
pub struct ResponseMeta<'a> {
    pub exchange_id: u64,
    pub status: u16,
    pub headers: &'a [(String, String)],
    /// Total bytes streamed back to the client.
    pub body_len: usize,
    pub completed_at_ms: u64,
}

impl CaptureSink {
    /// A disabled sink: every method is a cheap no-op.
    pub fn disabled() -> Self {
        Self { inner: None }
    }

    /// Enable capture into `dir`, creating it if needed. On a create failure the
    /// sink degrades to disabled (capture must never crash the proxy).
    ///
    /// The exchange counter is SEEDED past the highest existing `NNN-req-meta.json`
    /// in the directory, so a module restart continues numbering instead of resetting
    /// to `000` and overwriting an earlier run's captures in the same directory. This
    /// keeps the dump a flat, append-only sequence (no per-launch subdir) that a
    /// restart cannot clobber — captures are the primary post-hoc diagnostic, so a
    /// restart mid-incident must not erase the evidence.
    pub fn to_dir(dir: impl Into<PathBuf>) -> Self {
        let dir = dir.into();
        if crate::private_fs::create_private_dir_all(&dir).is_err() {
            return Self::disabled();
        }
        let Some(start) = next_id_after_existing(&dir) else {
            return Self::disabled();
        };
        Self {
            inner: Some(Arc::new(CaptureInner {
                dir,
                counter: AtomicU64::new(start),
                write_failures: AtomicU64::new(0),
            })),
        }
    }

    /// Writes that failed since this sink opened. Zero on a disabled sink, which has
    /// nothing to fail: read it alongside [`Self::dir`], since a `None` directory and
    /// a zero count mean different things.
    pub fn write_failures(&self) -> u64 {
        self.inner
            .as_ref()
            .map(|i| i.write_failures.load(Ordering::Relaxed))
            .unwrap_or(0)
    }

    /// True when capture is active.
    pub fn is_enabled(&self) -> bool {
        self.inner.is_some()
    }

    /// Allocate the next exchange id (monotonic across concurrent exchanges).
    /// Returns `None` when disabled or exhausted; exhaustion never wraps.
    pub fn next_exchange(&self) -> Option<u64> {
        crate::atomic_try_update(
            &self.inner.as_ref()?.counter,
            Ordering::Relaxed,
            Ordering::Relaxed,
            |next| next.checked_add(1),
        )
        .ok()
    }

    /// Persist a request's metadata + verbatim body bytes.
    pub fn write_request(&self, meta: &RequestMeta<'_>, body: &[u8]) {
        let Some(inner) = &self.inner else { return };
        let stem = format!("{:03}", meta.exchange_id);
        write_json(
            inner,
            &inner.dir.join(format!("{stem}-req-meta.json")),
            meta,
        );
        // Capture is opt-in debug plumbing, so a simple synchronous write is acceptable
        // here even though a slow disk can briefly stall the async runtime.
        inner.write(&inner.dir.join(format!("{stem}-req-body")), body);
    }

    /// Persist the exact bytes FORWARDED upstream for an exchange (post-transform,
    /// post-guidance-append), meaning what actually reached the provider, distinct from
    /// the `-req-body` which is what the harness SENT. This is the only on-disk view of
    /// the outbound wire, so a reviewer can prove the forwarded bytes byte-for-byte
    /// (e.g. that the guidance block is present as the leading system block, or that a
    /// degrade forwarded the original array).
    ///
    /// A second write for the same exchange keeps BOTH: the newer bytes take the usual
    /// name and the previous ones move aside under `-fwd-body-rejected`. Kept for the
    /// same reason as the marking below -- a body the provider refused exists nowhere
    /// else, so an overwrite destroys the only copy.
    pub fn write_forwarded(&self, exchange_id: u64, body: &[u8]) {
        let Some(inner) = &self.inner else { return };
        let stem = format!("{exchange_id:03}");
        let path = inner.dir.join(format!("{stem}-fwd-body"));
        if path.exists() {
            let _ = std::fs::rename(&path, inner.dir.join(format!("{stem}-fwd-body-rejected")));
        }
        inner.write(&path, body);
    }

    /// Mark an already-captured forwarded body as the one the provider refused.
    ///
    /// A refused rewrite is no longer re-sent, so nothing overwrites its capture and the
    /// file keeps the ordinary name. Every other durable record of that pass reads as a
    /// success -- the decision row is written before the send and says `rewritten` -- so
    /// without this the refusal is a bare counter with no bytes attached, and the bytes
    /// are the whole diagnosis.
    ///
    /// Renames rather than copies: one filesystem operation, and the body is large.
    pub fn mark_forwarded_rejected(&self, exchange_id: u64, status: u16) {
        let Some(inner) = &self.inner else { return };
        let stem = format!("{exchange_id:03}");
        let from = inner.dir.join(format!("{stem}-fwd-body"));
        if !from.exists() {
            return;
        }
        let _ = std::fs::rename(&from, inner.dir.join(format!("{stem}-fwd-body-rejected")));
        inner.write(
            &inner.dir.join(format!("{stem}-fwd-refusal.json")),
            format!("{{\"upstream_status\":{status},\"outcome\":\"refused\"}}\n").as_bytes(),
        );
    }

    /// Persist a response's metadata + verbatim body bytes.
    pub fn write_response(&self, meta: &ResponseMeta<'_>, body: &[u8]) {
        let Some(inner) = &self.inner else { return };
        let stem = format!("{:03}", meta.exchange_id);
        write_json(
            inner,
            &inner.dir.join(format!("{stem}-resp-meta.json")),
            meta,
        );
        // Capture is opt-in debug plumbing, so a simple synchronous write is acceptable
        // here even though a slow disk can briefly stall the async runtime.
        inner.write(&inner.dir.join(format!("{stem}-resp-body")), body);
    }

    /// The capture directory, when enabled.
    pub fn dir(&self) -> Option<&Path> {
        self.inner.as_ref().map(|i| i.dir.as_path())
    }
}

/// The next exchange id to use in `dir`: one past the highest `NNN-req-meta.json`
/// stem already present, or 0 for an empty/new directory. Returns `None` when no
/// larger id exists, so a restart never wraps and overwrites prior captures.
fn next_id_after_existing(dir: &Path) -> Option<u64> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Some(0);
    };
    let mut max_seen: Option<u64> = None;
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        // Match the `NNN-req-meta.json` sidecar (one per exchange); parse its stem.
        if let Some(stem) = name.strip_suffix("-req-meta.json") {
            if let Ok(id) = stem.parse::<u64>() {
                max_seen = Some(max_seen.map_or(id, |m| m.max(id)));
            }
        }
    }
    match max_seen {
        Some(max_seen) => max_seen.checked_add(1),
        None => Some(0),
    }
}

fn write_json<T: Serialize>(inner: &CaptureInner, path: &Path, value: &T) {
    match serde_json::to_vec_pretty(value) {
        Ok(bytes) => inner.write(path, &bytes),
        // A value that will not serialise is as much a lost record as a failed write,
        // and counting it here keeps the two indistinguishable to a reader who only
        // cares that something is missing.
        Err(_) => {
            inner.write_failures.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// Unix-millis now, for capture timestamps.
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmp_dir(label: &str) -> PathBuf {
        crate::test_scratch_dir(&format!("capture-{label}"))
    }

    #[test]
    fn counter_seeds_past_existing_captures_across_restart() {
        let dir = tmp_dir("restart-seed");
        std::fs::create_dir_all(&dir).unwrap();
        // First launch writes exchanges 0 and 1.
        let s1 = CaptureSink::to_dir(&dir);
        let id0 = s1.next_exchange().unwrap();
        s1.write_request(
            &RequestMeta {
                exchange_id: id0,
                method: "POST",
                path: "/",
                headers: &[],
                body_len: 0,
                received_at_ms: 0,
            },
            b"",
        );
        let id1 = s1.next_exchange().unwrap();
        s1.write_request(
            &RequestMeta {
                exchange_id: id1,
                method: "POST",
                path: "/",
                headers: &[],
                body_len: 0,
                received_at_ms: 0,
            },
            b"",
        );
        assert_eq!((id0, id1), (0, 1));
        // A restart opens the SAME dir: the next id must continue at 2, not reset to 0
        // (which would overwrite 000-req-meta.json).
        let s2 = CaptureSink::to_dir(&dir);
        assert_eq!(
            s2.next_exchange(),
            Some(2),
            "restart must not overwrite prior captures"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn exhausted_exchange_counter_never_wraps() {
        let dir = tmp_dir("counter-exhaustion");
        std::fs::create_dir_all(&dir).unwrap();
        let sink = CaptureSink {
            inner: Some(Arc::new(CaptureInner {
                dir: dir.clone(),
                counter: AtomicU64::new(u64::MAX),
                write_failures: AtomicU64::new(0),
            })),
        };
        assert_eq!(sink.next_exchange(), None);
        assert_eq!(sink.next_exchange(), None);
        assert_eq!(
            sink.inner.as_ref().unwrap().counter.load(Ordering::Relaxed),
            u64::MAX
        );
        std::fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn disabled_sink_is_noop() {
        let sink = CaptureSink::disabled();
        assert!(!sink.is_enabled());
        assert_eq!(sink.next_exchange(), None);
        // Writing through a disabled sink must not panic or create anything.
        sink.write_request(
            &RequestMeta {
                exchange_id: 0,
                method: "POST",
                path: "/v1/messages",
                headers: &[],
                body_len: 0,
                received_at_ms: 0,
            },
            b"",
        );
    }

    #[test]
    fn a_refused_forward_keeps_its_bytes_under_a_name_that_says_so() {
        let dir = tmp_dir("refused");
        let sink = CaptureSink::to_dir(&dir);
        let id = sink.next_exchange().unwrap();
        sink.write_forwarded(id, b"the exact bytes the provider rejected");

        sink.mark_forwarded_rejected(id, 400);

        // The bytes must survive, and under the rejected name: a refusal is the one pass
        // whose body is worth having, and every other durable record of it reads as a
        // success.
        assert_eq!(
            std::fs::read(dir.join("000-fwd-body-rejected")).unwrap(),
            b"the exact bytes the provider rejected"
        );
        assert!(!dir.join("000-fwd-body").exists());
        let refusal = std::fs::read_to_string(dir.join("000-fwd-refusal.json")).unwrap();
        assert!(refusal.contains("\"upstream_status\":400"), "got {refusal}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn marking_a_pass_that_forwarded_nothing_invents_no_evidence() {
        let dir = tmp_dir("refused-none");
        let sink = CaptureSink::to_dir(&dir);
        let id = sink.next_exchange().unwrap();

        // A pass refused before anything was forwarded has no body to keep. Writing a
        // refusal record anyway would leave a marker with no bytes behind it, which reads
        // as evidence that was lost rather than never taken.
        sink.mark_forwarded_rejected(id, 422);

        assert!(!dir.join("000-fwd-body-rejected").exists());
        assert!(!dir.join("000-fwd-refusal.json").exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn captures_request_and_response_bytes() {
        let dir = tmp_dir("rt");
        let sink = CaptureSink::to_dir(&dir);
        let id = sink.next_exchange().unwrap();
        assert_eq!(id, 0);
        let headers = vec![("content-type".to_string(), "application/json".to_string())];
        sink.write_request(
            &RequestMeta {
                exchange_id: id,
                method: "POST",
                path: "/v1/messages?beta=true",
                headers: &headers,
                body_len: 4,
                received_at_ms: now_ms(),
            },
            b"body",
        );
        sink.write_response(
            &ResponseMeta {
                exchange_id: id,
                status: 200,
                headers: &headers,
                body_len: 3,
                completed_at_ms: now_ms(),
            },
            b"sse",
        );

        assert_eq!(std::fs::read(dir.join("000-req-body")).unwrap(), b"body");
        assert_eq!(std::fs::read(dir.join("000-resp-body")).unwrap(), b"sse");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(&dir).unwrap().permissions().mode() & 0o777,
                0o700
            );
            assert_eq!(
                std::fs::metadata(dir.join("000-req-body"))
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o600
            );
        }
        let meta = std::fs::read_to_string(dir.join("000-req-meta.json")).unwrap();
        assert!(meta.contains("/v1/messages?beta=true"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn captures_forwarded_body_distinct_from_received() {
        // The forwarded body (post-transform, post-guidance) is a SEPARATE artifact from
        // the received `-req-body`, so a reviewer can prove the outbound wire bytes.
        let dir = tmp_dir("fwd");
        let sink = CaptureSink::to_dir(&dir);
        let id = sink.next_exchange().unwrap();
        sink.write_request(
            &RequestMeta {
                exchange_id: id,
                method: "POST",
                path: "/v1/messages",
                headers: &[],
                body_len: 8,
                received_at_ms: 0,
            },
            b"received",
        );
        sink.write_forwarded(id, b"forwarded-with-guidance");
        // Both exist and differ — the forwarded view is not the received view.
        assert_eq!(
            std::fs::read(dir.join("000-req-body")).unwrap(),
            b"received"
        );
        assert_eq!(
            std::fs::read(dir.join("000-fwd-body")).unwrap(),
            b"forwarded-with-guidance"
        );
        // A raw retry keeps both: the retry takes the usual name and the rejected bytes
        // move aside. Asserting the rejected copy specifically, because it is the one a
        // reader needs and the one an overwrite destroys -- the retry's own bytes are
        // reconstructible from the request, while the refused body exists nowhere else.
        sink.write_forwarded(id, b"raw-retry-original");
        assert_eq!(
            std::fs::read(dir.join("000-fwd-body")).unwrap(),
            b"raw-retry-original"
        );
        assert_eq!(
            std::fs::read(dir.join("000-fwd-body-rejected")).unwrap(),
            b"forwarded-with-guidance"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn an_exchange_that_was_never_retried_leaves_no_rejected_copy() {
        // Without this, a rejected copy appearing on every exchange would satisfy the
        // test above while making the file meaningless: its presence is the signal that
        // the provider refused something, so it must be absent on an ordinary pass.
        let dir = tmp_dir("fwd-once");
        let sink = CaptureSink::to_dir(&dir);
        let id = sink.next_exchange().unwrap();
        sink.write_forwarded(id, b"only-attempt");
        assert_eq!(
            std::fs::read(dir.join("000-fwd-body")).unwrap(),
            b"only-attempt"
        );
        assert!(!dir.join("000-fwd-body-rejected").exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn exchange_ids_are_monotonic() {
        let dir = tmp_dir("mono");
        let sink = CaptureSink::to_dir(&dir);
        assert_eq!(sink.next_exchange(), Some(0));
        assert_eq!(sink.next_exchange(), Some(1));
        assert_eq!(sink.next_exchange(), Some(2));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A sink that opened and can no longer write says so.
    ///
    /// Write errors are swallowed on purpose, so this is otherwise indistinguishable
    /// from a gateway that captured nothing because nothing happened: the sink still
    /// names a real directory and the directory is still empty.
    #[test]
    fn writes_that_fail_after_opening_are_counted() {
        let dir = tmp_dir("write-fail");
        let sink = CaptureSink::to_dir(&dir);
        let id = sink.next_exchange().unwrap();

        // The healthy half first, so the count below is about failure rather than
        // about the counter never moving at all.
        sink.write_forwarded(id, b"body");
        assert_eq!(sink.write_failures(), 0);
        assert!(dir.join("000-fwd-body").exists());

        // Removing the directory leaves the sink open with every path unwritable,
        // which is the shape of a root that disappeared under a running gateway.
        std::fs::remove_dir_all(&dir).unwrap();
        let next = sink.next_exchange().unwrap();
        sink.write_forwarded(next, b"lost");
        assert_eq!(
            sink.write_failures(),
            1,
            "a failed write must be counted, not silently dropped"
        );
    }
}
