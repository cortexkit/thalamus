//! Test-only, process-wide counters of the work the module does for each model step of an
//! OpenCode session, for the scaling benchmark (`runner::scaling_tests`).
//!
//! The store's own cost counters (`runner::store::entries::Visits`) are thread-local, which
//! suits a unit test that calls the store on its own thread, but a real step arrives as a
//! bridge request whose work hops between tokio workers and blocking threads. These totals
//! add every thread's work into one place, and the bridge's shim step route records, per
//! request, how much each total moved while that request was being served.
//!
//! The counters sit at seams meant to outlast a rebuild of the runner: the bytes the
//! plugin's shim sends for a step (the bridge route), and the runner store's entry rows
//! read and written (the store's own row reader and writer). The read of OpenCode's whole
//! history (`Host::rows`, counted where the runner calls it) is counted only while the
//! runner still makes it.
//!
//! None of this exists outside `cfg(test)`: shipped builds compile no counter and no
//! recording. Inside test builds nothing is recorded until a test calls [`start`].
//!
//! The totals are process-wide, so a step's movement also includes any other module work
//! that ran while the step was being served (the runner's history watcher, say). The
//! benchmark runs one session, so that is the same session's background work.

use serde::Serialize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

/// Running totals since [`start`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub(crate) struct Totals {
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
    /// Reads of the host's whole message list, with no page limit. The next two totals
    /// count the rows and bytes they returned, which is where a step whose work grows
    /// with session length shows.
    pub host_history_reads: u64,
    pub host_rows_read: u64,
    pub host_bytes_read: u64,
    /// Calls from the model-step hook that wait for the module's reply.
    pub shim_sync_calls: u64,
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
            host_history_reads: moved(self.host_history_reads, before.host_history_reads),
            host_rows_read: moved(self.host_rows_read, before.host_rows_read),
            host_bytes_read: moved(self.host_bytes_read, before.host_bytes_read),
            shim_sync_calls: moved(self.shim_sync_calls, before.shim_sync_calls),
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

    /// No runner work at all: no store row or transaction and no host read. A shim
    /// request by itself does not prove that the runner counters are connected.
    pub(crate) fn is_idle(&self) -> bool {
        let mut work = *self;
        work.shim_sync_calls = 0;
        work == Totals::default()
    }
}

/// One shim step request the bridge served while recording.
#[derive(Clone, Debug, Serialize)]
pub(crate) struct StepRecord {
    /// Wall-clock start, in Unix nanoseconds, so it lines up with the model's and the
    /// plugin's clocks on the same machine.
    pub start_ns: u64,
    pub elapsed_ns: u64,
    /// The request was a step's last page: the one that runs the runner's step.
    #[serde(rename = "final")]
    pub last: bool,
    /// The request body the plugin's shim sent, in bytes.
    pub request_bytes: u64,
    /// The bridge's answer: its HTTP status and body size.
    pub status: u16,
    pub response_bytes: u64,
    pub counters: Totals,
}

/// The indexes of `steps` that ran a model step to completion (a final page the bridge
/// answered 200) yet recorded no runner work. Today's runner reads the host's history on
/// every step and a step always stores at least the messages it was sent, so such a step
/// means the counters are not connected to the step path, and every counter in the run is
/// then meaningless.
pub(crate) fn unwired(steps: &[StepRecord]) -> Vec<usize> {
    steps
        .iter()
        .enumerate()
        .filter(|(_, step)| step.last && step.status == 200 && step.counters.is_idle())
        .map(|(index, _)| index)
        .collect()
}

/// The recording state. One process-wide instance serves the module; the unit test below
/// uses its own, so other tests running in the same process cannot disturb it.
pub(crate) struct Recorder {
    recording: AtomicBool,
    totals: Mutex<Totals>,
    steps: Mutex<Vec<StepRecord>>,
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
    host_history_reads: 0,
    host_rows_read: 0,
    host_bytes_read: 0,
    shim_sync_calls: 0,
    metadata_decoded: [0; 3],
    metadata_encoded: [0; 3],
    metadata_written: [0; 3],
    view_decoded_bytes: 0,
    view_encoded_bytes: 0,
};

static GLOBAL: Recorder = Recorder::new();

/// Bridge requests by path and plugin events by type, counted while recording: work the
/// module does outside a step, which the per-step totals don't attribute.
static TALLY: Mutex<std::collections::BTreeMap<String, u64>> =
    Mutex::new(std::collections::BTreeMap::new());

/// Count one occurrence of `key` while recording; nothing otherwise.
pub(crate) fn tally(key: impl FnOnce() -> String) {
    if GLOBAL.recording.load(Ordering::Relaxed) {
        *TALLY
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(key())
            .or_insert(0) += 1;
    }
}

/// The counts since the last call, which clears them.
pub(crate) fn take_tally() -> std::collections::BTreeMap<String, u64> {
    std::mem::take(&mut *TALLY.lock().unwrap_or_else(|e| e.into_inner()))
}

/// Held by every test that records with the module's process-wide recorder, so two of them
/// never start or finish each other's recording.
pub(crate) static EXCLUSIVE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

impl Recorder {
    pub(crate) const fn new() -> Self {
        Self {
            recording: AtomicBool::new(false),
            totals: Mutex::new(ZERO),
            steps: Mutex::new(Vec::new()),
        }
    }

    /// Zero the totals, forget earlier steps, and begin recording.
    pub(crate) fn start(&self) {
        *self.totals.lock().unwrap_or_else(|e| e.into_inner()) = ZERO;
        self.steps.lock().unwrap_or_else(|e| e.into_inner()).clear();
        self.recording.store(true, Ordering::SeqCst);
    }

    /// Stop recording and return the steps recorded since [`Recorder::start`].
    pub(crate) fn finish(&self) -> Vec<StepRecord> {
        self.recording.store(false, Ordering::SeqCst);
        self.take()
    }

    /// The steps recorded so far, leaving recording on: lets a long run save its evidence
    /// as it goes, so a run stopped from outside still leaves what it measured.
    pub(crate) fn snapshot(&self) -> Vec<StepRecord> {
        self.steps.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    fn take(&self) -> Vec<StepRecord> {
        std::mem::take(&mut *self.steps.lock().unwrap_or_else(|e| e.into_inner()))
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

    /// Serve one shim step request of `request_bytes` through `serve`, recording its time,
    /// the answer `answer` reads off the result (status and body bytes), and how far the
    /// totals moved while it ran.
    pub(crate) async fn record_step<T>(
        &self,
        request_bytes: usize,
        last: bool,
        serve: impl std::future::Future<Output = T>,
        answer: impl FnOnce(&T) -> (u16, u64),
    ) -> T {
        self.record_work(request_bytes, last, true, serve, answer)
            .await
    }

    async fn record_work<T>(
        &self,
        request_bytes: usize,
        last: bool,
        synchronous: bool,
        serve: impl std::future::Future<Output = T>,
        answer: impl FnOnce(&T) -> (u16, u64),
    ) -> T {
        if !self.recording.load(Ordering::Relaxed) {
            return serve.await;
        }
        let start_ns = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64;
        let before = self.totals();
        if synchronous {
            self.add(|totals| totals.shim_sync_calls += 1);
        }
        let started = Instant::now();
        let out = serve.await;
        let elapsed_ns = started.elapsed().as_nanos() as u64;
        let (status, response_bytes) = answer(&out);
        let record = StepRecord {
            start_ns,
            elapsed_ns,
            last,
            request_bytes: request_bytes as u64,
            status,
            response_bytes,
            counters: self.totals().since(before),
        };
        self.steps
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(record);
        out
    }
}

/// The module's recorder: see [`Recorder::start`].
pub(crate) fn start() {
    GLOBAL.start()
}

/// See [`Recorder::finish`].
pub(crate) fn finish() -> Vec<StepRecord> {
    GLOBAL.finish()
}

/// See [`Recorder::snapshot`]. Only the Linux-only scaling benchmark reads it.
#[cfg(target_os = "linux")]
pub(crate) fn snapshot() -> Vec<StepRecord> {
    GLOBAL.snapshot()
}

/// Add work to the module's totals; does nothing unless a test is recording.
pub(crate) fn add(f: impl FnOnce(&mut Totals)) {
    GLOBAL.add(f)
}

/// See [`Recorder::record_step`].
pub(crate) async fn record_step<T>(
    request_bytes: usize,
    last: bool,
    serve: impl std::future::Future<Output = T>,
    answer: impl FnOnce(&T) -> (u16, u64),
) -> T {
    GLOBAL.record_step(request_bytes, last, serve, answer).await
}

/// An asynchronously drained batch records ingest work, not a model-hook wait.
pub(crate) async fn record_batch<T>(
    request_bytes: usize,
    serve: impl std::future::Future<Output = T>,
    answer: impl FnOnce(&T) -> (u16, u64),
) -> T {
    GLOBAL
        .record_work(request_bytes, true, false, serve, answer)
        .await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn none(_: &()) -> (u16, u64) {
        (200, 0)
    }

    #[tokio::test]
    async fn records_only_while_started_and_only_the_movement_inside_a_step() {
        let r = Recorder::new();
        r.add(|t| t.store_rows_read += 5);
        r.start();
        assert_eq!(r.totals(), Totals::default(), "work before start counted");
        r.add(|t| t.host_rows_read += 7);
        r.record_step(
            300,
            true,
            async {
                r.add(|t| {
                    t.store_rows_read += 2;
                    t.host_bytes_read += 100;
                });
            },
            none,
        )
        .await;
        r.record_step(40, false, async {}, |_| (503, 9)).await;
        assert_eq!(r.snapshot().len(), 2, "a snapshot drained the steps");
        let steps = r.finish();
        assert_eq!(steps.len(), 2);
        assert!(steps[0].last && !steps[1].last);
        assert_eq!((steps[0].request_bytes, steps[0].status), (300, 200));
        assert_eq!(
            (
                steps[1].request_bytes,
                steps[1].status,
                steps[1].response_bytes
            ),
            (40, 503, 9)
        );
        assert_eq!(steps[0].counters.store_rows_read, 2);
        assert_eq!(steps[0].counters.host_bytes_read, 100);
        assert_eq!(steps[0].counters.shim_sync_calls, 1);
        assert_eq!(
            steps[0].counters.host_rows_read, 0,
            "work before the step counted"
        );
        let mut second_step = steps[1].counters;
        assert_eq!(second_step.shim_sync_calls, 1);
        second_step.shim_sync_calls = 0;
        assert_eq!(second_step, Totals::default());
        r.record_step(1, true, async { r.add(|t| t.store_rows_read += 1) }, none)
            .await;
        assert!(r.finish().is_empty(), "recorded after finish");
        assert_eq!(r.totals().store_rows_read, 2, "counted after finish");
    }

    #[test]
    fn a_completed_step_without_runner_work_is_unwired() {
        let step = |last: bool, status: u16, rows: u64| StepRecord {
            start_ns: 0,
            elapsed_ns: 0,
            last,
            request_bytes: 10,
            status,
            response_bytes: 10,
            counters: Totals {
                store_rows_written: rows,
                ..Totals::default()
            },
        };
        let steps = [
            step(true, 200, 1),
            step(true, 200, 0),
            step(false, 200, 0),
            step(true, 503, 0),
        ];
        assert_eq!(unwired(&steps), [1]);
    }
}
