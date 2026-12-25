//! Opt-in wall-clock accounting for a measurement of a long history's intake: how long
//! each named part ran, and how long the store's writer and its read connections were
//! used, by the source line that used them. Until a measurement calls [`start`], every
//! hook is one atomic load.
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// How often a part ran, and for how long.
#[derive(Clone, Copy, Debug, Default)]
pub struct Spent {
    pub calls: u64,
    pub total: Duration,
    pub longest: Duration,
}

impl Spent {
    fn add(&mut self, took: Duration) {
        self.calls += 1;
        self.total += took;
        self.longest = self.longest.max(took);
    }
}

static ON: AtomicBool = AtomicBool::new(false);
static SPENT: Mutex<BTreeMap<String, Spent>> = Mutex::new(BTreeMap::new());

fn note(name: String, took: Duration) {
    SPENT
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .entry(name)
        .or_default()
        .add(took);
}

/// Start counting from nothing.
pub fn start() {
    SPENT.lock().unwrap_or_else(|p| p.into_inner()).clear();
    ON.store(true, Ordering::SeqCst);
}

/// Stop counting, answering what was spent since [`start`].
pub fn stop() -> BTreeMap<String, Spent> {
    ON.store(false, Ordering::SeqCst);
    std::mem::take(&mut *SPENT.lock().unwrap_or_else(|p| p.into_inner()))
}

fn counting() -> bool {
    ON.load(Ordering::Relaxed)
}

/// Times the part `name` until it is dropped. Parts may lie inside one another, so their
/// times don't add up to the whole.
pub struct Part(&'static str, Instant);

pub fn part(name: &'static str) -> Option<Part> {
    counting().then(|| Part(name, Instant::now()))
}

impl Drop for Part {
    fn drop(&mut self) {
        note(format!("part {}", self.0), self.1.elapsed());
    }
}

/// Note one write transaction opened at `caller`: the time it waited for the writer, and
/// the time from its callback's start to the end of the commit, which held it.
pub(super) fn wrote(
    caller: &std::panic::Location<'_>,
    waited: Duration,
    callback: Duration,
    committed: Duration,
) {
    if counting() {
        let at = format!("{}:{}", caller.file(), caller.line());
        note(format!("writer wait {at}"), waited);
        note(format!("writer held {at}"), callback + committed);
        note(format!("writer commit {at}"), committed);
    }
}

/// Times one read of the store made at the caller's line.
pub(super) struct Read(&'static std::panic::Location<'static>, Instant);

#[track_caller]
pub(super) fn read() -> Option<Read> {
    let caller = std::panic::Location::caller();
    counting().then(|| Read(caller, Instant::now()))
}

impl Drop for Read {
    fn drop(&mut self) {
        note(
            format!("read {}:{}", self.0.file(), self.0.line()),
            self.1.elapsed(),
        );
    }
}
