//! Test-only, process-wide counters for measuring runner work during batch ingest.
//!
//! Unlike the store's thread-local `runner::store::entries::Visits`, these totals can
//! include work from Tokio workers and blocking threads. A measurement captures how
//! much the totals changed while the batch ran.
//!
//! The counters are only compiled in test builds or with the `test-seams` feature.
//! Nothing is counted until a test calls [`start`].
//!
//! A measurement can include unrelated runner work in the same process.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

/// Running totals since [`start`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Totals {
    /// Runner store entry bodies read, and their stored bytes.
    pub store_rows_read: u64,
    pub store_bytes_read: u64,
    /// Runner store entry bodies written, and their bytes.
    pub store_rows_written: u64,
    pub store_bytes_written: u64,
    /// Entries visited while rebuilding derived state.
    pub store_rebuild_rows: u64,
    /// Run-summary rows written.
    pub store_projection_writes: u64,
    /// Media descriptor records read.
    pub store_media_rows: u64,
    /// Write (and read-through-write) transactions on the runner store.
    pub store_write_transactions: u64,
    /// Send, run, and call records touched at the metadata store seams.
    pub metadata_decoded: [u64; 3],
    pub metadata_encoded: [u64; 3],
    pub metadata_written: [u64; 3],
    pub view_decoded_bytes: u64,
    pub view_encoded_bytes: u64,
}

impl Totals {
    /// How far each total moved from `before`. Saturating, so a restart of the recording
    /// in between reads as no movement rather than a panic.
    fn since(self, before: Totals) -> Totals {
        let moved = |after: u64, before: u64| after.saturating_sub(before);
        Totals {
            store_rows_read: moved(self.store_rows_read, before.store_rows_read),
            store_bytes_read: moved(self.store_bytes_read, before.store_bytes_read),
            store_rows_written: moved(self.store_rows_written, before.store_rows_written),
            store_bytes_written: moved(self.store_bytes_written, before.store_bytes_written),
            store_rebuild_rows: moved(self.store_rebuild_rows, before.store_rebuild_rows),
            store_projection_writes: moved(
                self.store_projection_writes,
                before.store_projection_writes,
            ),
            store_media_rows: moved(self.store_media_rows, before.store_media_rows),
            store_write_transactions: moved(
                self.store_write_transactions,
                before.store_write_transactions,
            ),
            metadata_decoded: std::array::from_fn(|i| {
                moved(self.metadata_decoded[i], before.metadata_decoded[i])
            }),
            metadata_encoded: std::array::from_fn(|i| {
                moved(self.metadata_encoded[i], before.metadata_encoded[i])
            }),
            metadata_written: std::array::from_fn(|i| {
                moved(self.metadata_written[i], before.metadata_written[i])
            }),
            view_decoded_bytes: moved(self.view_decoded_bytes, before.view_decoded_bytes),
            view_encoded_bytes: moved(self.view_encoded_bytes, before.view_encoded_bytes),
        }
    }
}

/// The recording state. One process-wide instance serves the module; the unit test below
/// uses its own, so other tests running in the same process cannot disturb it.
pub(crate) struct Recorder {
    recording: AtomicBool,
    totals: Mutex<Totals>,
}

const ZERO: Totals = Totals {
    store_rows_read: 0,
    store_bytes_read: 0,
    store_rows_written: 0,
    store_bytes_written: 0,
    store_rebuild_rows: 0,
    store_projection_writes: 0,
    store_media_rows: 0,
    store_write_transactions: 0,
    metadata_decoded: [0; 3],
    metadata_encoded: [0; 3],
    metadata_written: [0; 3],
    view_decoded_bytes: 0,
    view_encoded_bytes: 0,
};

static GLOBAL: Recorder = Recorder::new();

/// Held by every test that records with the module's process-wide recorder, so two of them
/// never start or finish each other's recording.
pub static EXCLUSIVE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

impl Recorder {
    pub(crate) const fn new() -> Self {
        Self {
            recording: AtomicBool::new(false),
            totals: Mutex::new(ZERO),
        }
    }

    /// Zero the totals and begin recording.
    pub(crate) fn start(&self) {
        *self.totals.lock().unwrap_or_else(|e| e.into_inner()) = ZERO;
        self.recording.store(true, Ordering::SeqCst);
    }

    /// Stop recording.
    pub(crate) fn finish(&self) {
        self.recording.store(false, Ordering::SeqCst);
    }

    /// Add work to the totals; does nothing unless recording.
    pub(crate) fn add(&self, f: impl FnOnce(&mut Totals)) {
        if self.recording.load(Ordering::Relaxed) {
            f(&mut self.totals.lock().unwrap_or_else(|e| e.into_inner()));
        }
    }

    fn totals(&self) -> Totals {
        *self.totals.lock().unwrap_or_else(|e| e.into_inner())
    }

    async fn record_batch<T>(&self, batch: impl std::future::Future<Output = T>) -> (T, Totals) {
        if !self.recording.load(Ordering::Relaxed) {
            return (batch.await, ZERO);
        }
        let before = self.totals();
        let out = batch.await;
        (out, self.totals().since(before))
    }
}

/// The module's recorder: see [`Recorder::start`].
pub fn start() {
    GLOBAL.start()
}

/// See [`Recorder::finish`].
pub fn finish() {
    GLOBAL.finish()
}

/// Add work to the module's totals; does nothing unless a test is recording.
pub(crate) fn add(f: impl FnOnce(&mut Totals)) {
    GLOBAL.add(f)
}

/// The time spent in each named phase of the compaction steps run since
/// [`start_phases`], in nanoseconds, in the order the phases first ended; `None` while
/// nothing records. Spans (`crate::neutral::session::timing`) add to it.
static PHASES: Mutex<Option<Vec<(&'static str, u64)>>> = Mutex::new(None);

/// Begin recording phase times, forgetting any recorded before.
pub(crate) fn start_phases() {
    *PHASES.lock().unwrap_or_else(|e| e.into_inner()) = Some(Vec::new());
}

/// Stop recording phase times and return them: each phase's total since
/// [`start_phases`].
pub(crate) fn finish_phases() -> Vec<(&'static str, u64)> {
    PHASES
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .take()
        .unwrap_or_default()
}

/// Add `elapsed` to phase `name`'s total; does nothing unless a test records phases.
pub(crate) fn phase(name: &'static str, elapsed: std::time::Duration) {
    let mut phases = PHASES.lock().unwrap_or_else(|e| e.into_inner());
    let Some(phases) = phases.as_mut() else {
        return;
    };
    let nanos = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
    match phases.iter_mut().find(|(phase, _)| *phase == name) {
        Some((_, total)) => *total += nanos,
        None => phases.push((name, nanos)),
    }
}

/// Return the batch's result and the counter changes while it ran, or zero counts
/// if recording is off.
pub async fn record_batch<T>(batch: impl std::future::Future<Output = T>) -> (T, Totals) {
    GLOBAL.record_batch(batch).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn records_only_the_work_inside_a_batch_while_started() {
        let r = &Recorder::new();
        let batch = || async move {
            r.add(|t| t.store_rows_read += 2);
            "ack"
        };
        assert_eq!(r.record_batch(batch()).await, ("ack", Totals::default()));
        assert_eq!(r.totals(), Totals::default(), "counted before start");

        r.start();
        r.add(|t| t.store_rows_read += 7);
        assert_eq!(
            r.record_batch(batch()).await,
            (
                "ack",
                Totals {
                    store_rows_read: 2,
                    ..Totals::default()
                }
            )
        );
        r.finish();
        assert_eq!(r.record_batch(batch()).await, ("ack", Totals::default()));
        assert_eq!(r.totals().store_rows_read, 9, "counted after finish");

        r.start();
        assert_eq!(r.totals(), Totals::default(), "did not reset totals");
    }
}
