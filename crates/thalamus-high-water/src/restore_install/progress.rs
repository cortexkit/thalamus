//! Progress lines for `restore --json` while its long phases run.
//!
//! A line after a phase's first must show that work went on since the previous line,
//! never just that time passed: a disk or database that hangs has to stay silent so
//! the service watching us can stop it.

use super::Refusal;
use cortexkit_store::SqliteStore;
use rusqlite::Connection;
use serde_json::json;
use std::fs;
use std::io::{self, Write};
use std::path::Path;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

/// What a copy's progress lines count: bytes, with `done` and `total`.
pub const BYTES: &str = "bytes";
/// What an integrity check's or a migration's progress lines count: work done, with
/// `done` counting up and no `total` (how much remains is not known).
pub const CHECKS: &str = "checks";

/// Longest quiet interval allowed while work goes on.
const INTERVAL: Duration = Duration::from_secs(10);
/// Virtual machine instructions between SQLite progress callbacks. Often enough
/// that a small store's integrity check still reports, rare enough to cost almost nothing.
const SQLITE_STEPS: i32 = 1_000;
/// Below this size a copy takes milliseconds even on a slow disk, so no watcher is needed.
const WATCH_FROM: u64 = 1024 * 1024;

/// Receives phase starts and work counters. `total` is `None` when it isn't known.
pub trait Reporter {
    fn begin(&mut self, what: &'static str, total: Option<u64>);
    fn report(&mut self, done: u64);
}

pub type SharedReporter = Arc<Mutex<dyn Reporter + Send>>;

pub(crate) fn lock<'a>(
    reporter: &'a SharedReporter,
) -> MutexGuard<'a, dyn Reporter + Send + 'static> {
    reporter.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A reporter that does nothing, for calls without `--json`.
pub fn silent() -> SharedReporter {
    struct Silent;
    impl Reporter for Silent {
        fn begin(&mut self, _: &'static str, _: Option<u64>) {}
        fn report(&mut self, _: u64) {}
    }
    Arc::new(Mutex::new(Silent))
}

/// A reporter writing JSON lines to stdout, and a way to take its first error after the work.
pub(super) fn json_lines() -> (SharedReporter, impl FnOnce() -> Option<io::Error>) {
    let started = Instant::now();
    let reporter = Arc::new(Mutex::new(LineReporter::new(io::stdout(), move || {
        started.elapsed()
    })));
    let shared = reporter.clone();
    (shared, move || {
        reporter
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .error
            .take()
    })
}

/// Formats and throttles progress lines. Takes its output and clock so tests can drive
/// it without real waiting.
pub struct LineReporter<W: Write, C: FnMut() -> Duration> {
    out: W,
    clock: C,
    what: &'static str,
    total: Option<u64>,
    last: Option<(Duration, u64)>,
    error: Option<io::Error>,
}

impl<W: Write, C: FnMut() -> Duration> LineReporter<W, C> {
    pub fn new(out: W, clock: C) -> Self {
        Self {
            out,
            clock,
            what: BYTES,
            total: None,
            last: None,
            error: None,
        }
    }

    fn emit(&mut self, done: u64) {
        if self.error.is_some() {
            return;
        }
        let mut progress = json!({"what": self.what, "done": done});
        if let Some(total) = self.total {
            progress["total"] = json!(total);
        }
        let line = json!({"progress": progress});
        self.error = self
            .out
            .write_all(format!("{line}\n").as_bytes())
            .and_then(|()| self.out.flush())
            .err();
    }
}

impl<W: Write, C: FnMut() -> Duration> Reporter for LineReporter<W, C> {
    fn begin(&mut self, what: &'static str, total: Option<u64>) {
        self.what = what;
        self.total = total;
        let now = (self.clock)();
        self.last = Some((now, 0));
        self.emit(0);
    }

    fn report(&mut self, done: u64) {
        let Some((at, previous)) = self.last else {
            return;
        };
        let now = (self.clock)();
        if now.saturating_sub(at) >= INTERVAL && done > previous {
            self.last = Some((now, done));
            self.emit(done);
        }
    }
}

fn step_handler(reporter: &SharedReporter) -> impl FnMut() -> bool + Send + 'static {
    let shared = Arc::clone(reporter);
    let mut done = 0_u64;
    move || {
        done += 1;
        lock(&shared).report(done);
        false
    }
}

/// Run `work` on `conn` with SQLite's progress handler on that connection, taking it
/// off again afterwards, also when `work` returns an error.
pub fn conn_phase<T>(
    conn: &mut Connection,
    reporter: &SharedReporter,
    work: impl FnOnce(&Connection) -> rusqlite::Result<T>,
) -> rusqlite::Result<T> {
    lock(reporter).begin(CHECKS, None);
    let installed = conn
        .progress_handler(SQLITE_STEPS, Some(step_handler(reporter)))
        .is_ok();
    let result = work(conn);
    if installed {
        let _ = conn.progress_handler(0, None::<fn() -> bool>);
    }
    result
}

/// Like [`conn_phase`] for the writer connection of a [`SqliteStore`]. The handler is
/// installed and removed in short locked calls, so `work` can take the store's lock.
pub(crate) fn store_phase<T>(
    store: &SqliteStore,
    reporter: &SharedReporter,
    work: impl FnOnce() -> Result<T, Refusal>,
) -> Result<T, Refusal> {
    lock(reporter).begin(CHECKS, None);
    let installed = store
        .with_conn_mut(|conn| conn.progress_handler(SQLITE_STEPS, Some(step_handler(reporter))))
        .is_ok();
    let result = work();
    if installed {
        let _ = store.with_conn_mut(|conn| conn.progress_handler(0, None::<fn() -> bool>));
    }
    result
}

/// Copy `from` to `to` with `fs::copy`, which keeps the clones APFS and Linux make, and
/// report bytes written through `report`. For a large file a watcher reads the size of
/// the file being written while `fs::copy` runs; a small one reports once at the end.
pub(crate) fn copy_bytes(
    from: &Path,
    to: &Path,
    total: u64,
    report: &(dyn Fn(u64) + Send + Sync),
) -> io::Result<()> {
    if total < WATCH_FROM {
        fs::copy(from, to)?;
        report(total);
        return Ok(());
    }
    let pair = Arc::new((Mutex::new(false), Condvar::new()));
    std::thread::scope(|scope| {
        let watcher_pair = Arc::clone(&pair);
        let handle = scope.spawn(move || {
            let (mutex, wake) = &*watcher_pair;
            loop {
                {
                    let done = mutex.lock().unwrap_or_else(PoisonError::into_inner);
                    let (guard, _) = wake
                        .wait_timeout(done, Duration::from_millis(200))
                        .unwrap_or_else(PoisonError::into_inner);
                    if *guard {
                        return;
                    }
                }
                if let Ok(meta) = fs::metadata(to) {
                    report(meta.len());
                }
            }
        });
        let result = fs::copy(from, to);
        {
            let (mutex, wake) = &*pair;
            *mutex.lock().unwrap_or_else(PoisonError::into_inner) = true;
            wake.notify_all();
        }
        let _ = handle.join();
        result.map(|_| ())
    })?;
    report(total);
    Ok(())
}
