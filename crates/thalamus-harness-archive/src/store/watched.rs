//! A store's real files, watched: how much is read, and a stop of the whole process at one write.

use std::cell::Cell;
use std::ops::Range;
use std::path::PathBuf;

use broca_session_store::backend::{
    BackendError, LocalBackend, SessionAddr, SessionBackend, Version,
};
use broca_session_store::codec::Id128;

thread_local! {
    static READS: Cell<(usize, usize)> = const { Cell::new((0, 0)) };
    static STOP_AT: Cell<Option<usize>> = const { Cell::new(None) };
    static WRITES: Cell<usize> = const { Cell::new(0) };
}

/// The reads on this thread since the last call, and the bytes they brought.
pub(crate) fn take_reads() -> (usize, usize) {
    READS.replace((0, 0))
}

/// Stop the process at write `at` of this thread, counting from 0. Every write has two places to
/// stop at: before it, and right after it.
pub(crate) fn stop_at(at: usize) {
    STOP_AT.set(Some(at));
}

/// How many places to stop at this thread has passed.
pub(crate) fn passed() -> usize {
    WRITES.get()
}

fn step() {
    let at = WRITES.get();
    if STOP_AT.get() == Some(at) {
        // Nothing is cleaned up or flushed, as in a kill.
        std::process::abort();
    }
    WRITES.set(at + 1);
}

pub(crate) struct Files(LocalBackend);

impl Files {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self(LocalBackend::new(root))
    }

    fn read<T>(&self, read: T, size: impl FnOnce(&T) -> usize) -> T {
        let (reads, bytes) = READS.get();
        READS.set((reads + 1, bytes + size(&read)));
        read
    }
}

macro_rules! write {
    ($written:expr) => {{
        step();
        let written = $written.await;
        step();
        written
    }};
}

type Done<T> = Result<T, BackendError>;

fn len(read: &Done<Option<Vec<u8>>>) -> usize {
    let bytes = read.as_ref().ok().and_then(Option::as_ref);
    bytes.map_or(0, Vec::len)
}

impl SessionBackend for Files {
    fn require_features(&self, features: &[&str]) -> Done<()> {
        step();
        let done = self.0.require_features(features);
        step();
        done
    }
    async fn read_head(&self, s: &SessionAddr) -> Done<Option<(Vec<u8>, Version)>> {
        let head = self.0.read_head(s).await;
        self.read(head, |head| match head {
            Ok(Some((bytes, _))) => bytes.len(),
            _ => 0,
        })
    }
    async fn write_head(
        &self,
        s: &SessionAddr,
        head: &[u8],
        expected: Option<Version>,
        next: Version,
    ) -> Done<Version> {
        write!(self.0.write_head(s, head, expected, next))
    }
    async fn create_log(&self, s: &SessionAddr, log: &Id128, at: Version) -> Done<()> {
        write!(self.0.create_log(s, log, at))
    }
    async fn read_log(&self, s: &SessionAddr, log: &Id128, range: Range<u64>) -> Done<Vec<u8>> {
        let read = self.0.read_log(s, log, range).await;
        self.read(read, |read| read.as_ref().map_or(0, Vec::len))
    }
    async fn log_end(&self, s: &SessionAddr, log: &Id128) -> Done<u64> {
        self.0.log_end(s, log).await
    }
    async fn append_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        bytes: &[u8],
        expected_end: u64,
        at: Version,
        barrier: bool,
    ) -> Done<u64> {
        write!(self.0.append_log(s, log, bytes, expected_end, at, barrier))
    }
    async fn truncate_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        to: u64,
        expected_end: u64,
        at: Version,
    ) -> Done<()> {
        write!(self.0.truncate_log(s, log, to, expected_end, at))
    }
    async fn delete_log(&self, s: &SessionAddr, log: &Id128, at: Version) -> Done<()> {
        write!(self.0.delete_log(s, log, at))
    }
    async fn put_object(&self, s: &SessionAddr, name: &str, bytes: &[u8], at: Version) -> Done<()> {
        write!(self.0.put_object(s, name, bytes, at))
    }
    async fn sync_objects(&self, s: &SessionAddr, change: &Id128, at: Version) -> Done<()> {
        write!(self.0.sync_objects(s, change, at))
    }
    async fn get_object(&self, s: &SessionAddr, name: &str) -> Done<Option<Vec<u8>>> {
        let read = self.0.get_object(s, name).await;
        self.read(read, len)
    }
    async fn object_size(&self, s: &SessionAddr, name: &str) -> Done<Option<u64>> {
        let size = self.0.object_size(s, name).await;
        self.read(size, |_| 0)
    }
    async fn get_object_range(
        &self,
        s: &SessionAddr,
        name: &str,
        range: Range<u64>,
    ) -> Done<Option<Vec<u8>>> {
        let read = self.0.get_object_range(s, name, range).await;
        self.read(read, len)
    }
    async fn delete_object(&self, s: &SessionAddr, name: &str, at: Version) -> Done<()> {
        write!(self.0.delete_object(s, name, at))
    }
    async fn delete_change(&self, s: &SessionAddr, change: &Id128, at: Version) -> Done<()> {
        write!(self.0.delete_change(s, change, at))
    }
    async fn delete_session(&self, s: &SessionAddr, at: Version) -> Done<()> {
        write!(self.0.delete_session(s, at))
    }
    async fn put_setup(&self, name: &str, bytes: &[u8]) -> Done<()> {
        write!(self.0.put_setup(name, bytes))
    }
    async fn get_setup(&self, name: &str) -> Done<Option<Vec<u8>>> {
        let read = self.0.get_setup(name).await;
        self.read(read, len)
    }
    async fn list_setup(&self) -> Done<Vec<String>> {
        self.0.list_setup().await
    }
}
