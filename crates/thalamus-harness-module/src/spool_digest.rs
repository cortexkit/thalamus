//! Pending-only chunk spools and persisted whole-stream SHA-256 checkpoints.
//! The base is the prefix Engram has acknowledged holding durably; logical
//! sources never read below it. Chunk bytes below the base stay on disk until
//! Engram reports its cloud copy reaches them, and are removed then.
use crate::{opencode_rows::Segment, stream_digest::State};
use cortexkit_store::{Migration, SqliteStore};
use rusqlite::{params, OptionalExtension};
use std::{
    collections::HashMap,
    fs::{File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
};
use thalamus_harness::agent_data::CutSource;

pub(crate) const CHUNK: u64 = 1_048_576;
type Result<T> = std::result::Result<T, crate::Error>;

#[derive(Clone)]
pub(crate) struct Cache {
    inner: Arc<Inner>,
}

/// Device numbers identify mounts, not files, and can change after a reboot.
/// Unix uses inode plus birth time (macOS birthtime / Linux statx btime).
/// Filesystems without birth time fall back to inode alone. Windows uses
/// creation time: NTFS tunneling can preserve it on replacement, so identity
/// is only a pre-check; header and tail guards must still validate the bytes.
#[derive(Clone)]
struct FileIdentity {
    #[allow(dead_code)] // Kept in the test seam to model mount renumbering.
    device: u64,
    inode: Option<u64>,
    birth: Option<std::time::SystemTime>,
}
impl FileIdentity {
    fn encode(&self) -> String {
        let birth = self.birth.map_or_else(
            || "unknown".into(),
            |time| match time.duration_since(std::time::UNIX_EPOCH) {
                Ok(duration) => format!("{}.{:09}", duration.as_secs(), duration.subsec_nanos()),
                Err(error) => format!(
                    "-{}.{:09}",
                    error.duration().as_secs(),
                    error.duration().subsec_nanos()
                ),
            },
        );
        match self.inode {
            Some(inode) => format!("v2:unix:{inode}:{birth}"),
            None => format!("v2:creation:{birth}"),
        }
    }
}
#[cfg(test)]
thread_local! {
    static IDENTITY_OVERRIDE: std::cell::RefCell<Option<FileIdentity>> = const { std::cell::RefCell::new(None) };
}
#[cfg(test)]
pub(crate) fn identity_seam(device: u64, inode: u64) {
    IDENTITY_OVERRIDE.with(|slot| {
        *slot.borrow_mut() = Some(FileIdentity {
            device,
            inode: Some(inode),
            birth: Some(std::time::UNIX_EPOCH),
        })
    });
}
#[cfg(test)]
pub(crate) fn clear_identity_seam() {
    IDENTITY_OVERRIDE.with(|slot| *slot.borrow_mut() = None);
}
struct Inner {
    store: Arc<SqliteStore>,
    hashed: AtomicU64,
    read: AtomicU64,
    // These guard counters track bytes read and hashed by native-session header
    // and tail checks. Existing read/hash totals count checkpoints and spools,
    // not these bounded historical probes.
    guard_read: AtomicU64,
    guard_hashed: AtomicU64,
    write_guard: Mutex<Option<WriteGuard>>,
    quarantine: Mutex<HashMap<PathBuf, String>>,
}
type WriteGuard = Arc<dyn Fn(&str) -> Result<()> + Send + Sync>;
struct Meta {
    base: u64,
    end: u64,
    durable: State,
    state: State,
}
#[derive(Clone)]
struct Chunk {
    start: u64,
    end: u64,
    file: PathBuf,
}

fn sql_error(error: crate::Error) -> io::Error {
    io::Error::other(error.to_string())
}
fn path_text(path: &Path) -> Result<&str> {
    path.to_str().ok_or_else(|| "spool_non_utf8_path".into())
}

impl Cache {
    pub(crate) fn open(store: Arc<SqliteStore>) -> Result<Self> {
        if store
            .migrate(
                "harness_head_backup_spool",
                &[Migration {
                    version: 1,
                    statements: include_str!("spool_schema.sql"),
                }],
            )?
            .store_ahead()
        {
            return Err("head_backup_spool_schema_ahead".into());
        }
        let cache = Self {
            inner: Arc::new(Inner {
                store,
                hashed: AtomicU64::new(0),
                read: AtomicU64::new(0),
                guard_read: AtomicU64::new(0),
                guard_hashed: AtomicU64::new(0),
                write_guard: Mutex::new(None),
                quarantine: Mutex::new(HashMap::new()),
            }),
        };
        if cache.inner.store.migrate("harness_head_backup_admission", &[Migration {
            version: 1,
            statements: "CREATE TABLE hs_admit(path TEXT PRIMARY KEY,from_offset INTEGER NOT NULL,end_offset INTEGER NOT NULL,batch_end INTEGER NOT NULL,batch_digest TEXT NOT NULL);",
        }])?.store_ahead() { return Err("head_backup_admission_schema_ahead".into()); }
        let paths: Vec<String> = cache.connection(|c| {
            let mut q = c.prepare("SELECT path FROM hs_spool")?;
            let rows = q.query_map([], |r| r.get(0))?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })?;
        for path in paths {
            let path = Path::new(&path);
            let result = (|| -> Result<()> {
                if !path.exists() {
                    let meta = cache.meta(path)?;
                    if meta.base != meta.end {
                        return Err("spool_pending_bytes_missing".into());
                    }
                    std::fs::create_dir(path)?;
                }
                cache.clean_files(path)?;
                Ok(())
            })();
            if let Err(error) = result {
                cache
                    .inner
                    .quarantine
                    .lock()
                    .unwrap()
                    .insert(path.into(), error.to_string());
                tracing::warn!(path = %path.display(), %error, "backup spool quarantined; other streams remain available");
            }
        }
        Ok(cache)
    }
    fn connection<T>(&self, op: impl FnOnce(&rusqlite::Connection) -> Result<T>) -> Result<T> {
        self.inner.store.with_conn(|c| Ok(op(c)))?
    }
    fn meta(&self, path: &Path) -> Result<Meta> {
        if let Some(reason) = self.inner.quarantine.lock().unwrap().get(path) {
            return Err(format!("spool_quarantined: {reason}").into());
        }
        if path.is_file() {
            return Err("legacy_stream_unsupported".into());
        }
        let row: (u64, u64, String, String) = self.connection(|c| {
            Ok(c.query_row(
                "SELECT base,end,durable,state FROM hs_spool WHERE path=?1",
                [path_text(path)?],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )?)
        })?;
        Ok(Meta {
            base: row.0,
            end: row.1,
            durable: State::load(&row.2)?,
            state: State::load(&row.3)?,
        })
    }
    fn chunks(&self, path: &Path) -> Result<Vec<Chunk>> {
        self.connection(|c| {
            let mut q =
                c.prepare("SELECT start,end,file FROM hs_chunk WHERE spool=?1 ORDER BY start")?;
            let rows = q.query_map([path_text(path)?], |r| {
                Ok(Chunk {
                    start: r.get(0)?,
                    end: r.get(1)?,
                    file: PathBuf::from(r.get::<_, String>(2)?),
                })
            })?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
    }
    fn checkpoint(&self, path: &Path, offset: u64) -> Result<State> {
        let value: Option<String> = self.connection(|c| {
            Ok(c.query_row(
                "SELECT state FROM hs_checkpoint WHERE path=?1 AND offset=?2",
                params![path_text(path)?, offset],
                |r| r.get(0),
            )
            .optional()?)
        })?;
        let state = State::load(&value.ok_or("stream_digest_checkpoint_missing")?)?;
        if state.len() != offset {
            return Err("stream_digest_checkpoint_length".into());
        }
        Ok(state)
    }
    /// The persisted hash state of a spool's stream at `offset`, read from the
    /// store alone. Recovery uses it to resume verification from a restored
    /// store's own end even when the spool's chunk files are gone.
    pub(crate) fn state_at(&self, path: &Path, offset: u64) -> Result<State> {
        self.checkpoint(path, offset)
    }
    pub(crate) fn set_write_guard(&self, guard: WriteGuard) {
        *self.inner.write_guard.lock().unwrap() = Some(guard);
    }
    pub(crate) fn writer_for(
        &self,
        path: &Path,
        previous: Option<&Segment>,
        reference: &str,
    ) -> Result<Writer> {
        let guard = self
            .inner
            .write_guard
            .lock()
            .map_err(|_| "spool_write_guard_poisoned")?
            .clone();
        if let Some(guard) = guard {
            guard(reference)?;
        }
        self.writer(path, previous)
    }
    pub(crate) fn writer(&self, path: &Path, previous: Option<&Segment>) -> Result<Writer> {
        if let Some(previous) = previous {
            if previous.path != path {
                return Err("spool_prefix_copy_forbidden".into());
            }
            let meta = self.meta(path)?;
            if previous.length < meta.base {
                return Err("spool_rewind_below_durable".into());
            }
            let state = self.checkpoint(path, previous.length)?;
            if state.hex() != previous.sha256 {
                return Err("spool_digest_prefix_mismatch".into());
            }
            self.rewind(path, previous.length, &state)?;
            Ok(Writer {
                cache: self.clone(),
                path: path.into(),
                state,
                active: None,
                written: Vec::new(),
            })
        } else {
            std::fs::create_dir(path)?;
            File::open(path.parent().ok_or("spool_parent_missing")?)?.sync_all()?;
            let state = State::default();
            let encoded = state.save()?;
            self.connection(|c| {
                let tx = c.unchecked_transaction()?;
                tx.execute(
                    "INSERT INTO hs_spool VALUES (?1,0,0,?2,?2)",
                    params![path_text(path)?, encoded],
                )?;
                tx.execute(
                    "INSERT INTO hs_checkpoint VALUES (?1,0,?2)",
                    params![path_text(path)?, encoded],
                )?;
                tx.commit()?;
                Ok(())
            })?;
            Ok(Writer {
                cache: self.clone(),
                path: path.into(),
                state,
                active: None,
                written: Vec::new(),
            })
        }
    }
    fn rewind(&self, path: &Path, end: u64, state: &State) -> Result<()> {
        let mut remove = Vec::new();
        self.connection(|c| {
            let tx = c.unchecked_transaction()?;
            for chunk in self.chunks_unlocked(&tx, path)? {
                if chunk.start >= end {
                    tx.execute(
                        "DELETE FROM hs_chunk WHERE spool=?1 AND start=?2",
                        params![path_text(path)?, chunk.start],
                    )?;
                    remove.push(chunk.file);
                } else if chunk.end > end {
                    tx.execute(
                        "UPDATE hs_chunk SET end=?3 WHERE spool=?1 AND start=?2",
                        params![path_text(path)?, chunk.start, end],
                    )?;
                }
            }
            tx.execute(
                "UPDATE hs_spool SET end=?2,state=?3 WHERE path=?1",
                params![path_text(path)?, end, state.save()?],
            )?;
            tx.execute(
                "DELETE FROM hs_checkpoint WHERE path=?1 AND offset>?2",
                params![path_text(path)?, end],
            )?;
            tx.commit()?;
            Ok(())
        })?;
        for file in remove {
            let _ = std::fs::remove_file(file);
        }
        self.clean_files(path)
    }
    fn chunks_unlocked(&self, c: &rusqlite::Connection, path: &Path) -> Result<Vec<Chunk>> {
        let mut q =
            c.prepare("SELECT start,end,file FROM hs_chunk WHERE spool=?1 ORDER BY start")?;
        let rows = q.query_map([path_text(path)?], |r| {
            Ok(Chunk {
                start: r.get(0)?,
                end: r.get(1)?,
                file: PathBuf::from(r.get::<_, String>(2)?),
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }
    pub(crate) fn read_at(
        &self,
        path: &Path,
        end: u64,
        offset: u64,
        buffer: &mut [u8],
    ) -> Result<usize> {
        let meta = self.meta(path)?;
        if offset < meta.base {
            return Err("spool_read_below_durable".into());
        }
        if offset > end || end > meta.end {
            return Err("spool_read_outside_cut".into());
        }
        if offset == end || buffer.is_empty() {
            return Ok(0);
        }
        let chunk:Chunk=self.connection(|c|Ok(c.query_row("SELECT start,end,file FROM hs_chunk WHERE spool=?1 AND start<=?2 ORDER BY start DESC LIMIT 1",params![path_text(path)?,offset],|r|Ok(Chunk {start:r.get(0)?,end:r.get(1)?,file:PathBuf::from(r.get::<_,String>(2)?)}))?))?;
        if offset >= chunk.end {
            return Err("spool_chunk_gap".into());
        }
        let mut file = File::open(chunk.file)?;
        file.seek(SeekFrom::Start(offset - chunk.start))?;
        let limit = (chunk.end.min(end) - offset).min(buffer.len() as u64) as usize;
        let n = file.read(&mut buffer[..limit])?;
        if n == 0 {
            return Err("spool_chunk_truncated".into());
        }
        self.inner.read.fetch_add(n as u64, Ordering::Relaxed);
        Ok(n)
    }
    pub(crate) fn source(&self, segment: &Segment) -> Result<Source> {
        let meta = self.meta(&segment.path)?;
        if meta.state.len() != meta.end {
            return Err("spool_state_length_mismatch".into());
        }
        if segment.length > meta.end {
            return Err("spool_cut_ahead".into());
        }
        Ok(Source {
            cache: self.clone(),
            segment: segment.clone(),
        })
    }
    pub(crate) fn durable(&self, path: &Path, offset: u64) -> Result<()> {
        let meta = self.meta(path)?;
        if offset < meta.base {
            return Err("door_durable_behind_spool".into());
        }
        if offset == meta.base {
            return Ok(());
        }
        if offset > meta.end {
            return Err("spool_durable_ahead".into());
        }
        let mut state = meta.durable;
        let mut from = meta.base;
        let mut buffer = vec![0; CHUNK as usize];
        while from < offset {
            let limit = (offset - from).min(CHUNK) as usize;
            let n = self.read_at(path, meta.end, from, &mut buffer[..limit])?;
            state.update(&buffer[..n]);
            from += n as u64;
            self.inner.hashed.fetch_add(n as u64, Ordering::Relaxed);
        }
        if offset == meta.end && state.hex() != meta.state.hex() {
            return Err("spool_durable_digest_mismatch".into());
        }
        self.connection(|c| {
            let tx = c.unchecked_transaction()?;
            tx.execute(
                "UPDATE hs_spool SET base=?2,durable=?3 WHERE path=?1",
                params![path_text(path)?, offset, state.save()?],
            )?;
            tx.execute(
                "INSERT OR REPLACE INTO hs_checkpoint VALUES (?1,?2,?3)",
                params![path_text(path)?, offset, state.save()?],
            )?;
            tx.execute(
                "DELETE FROM hs_checkpoint WHERE path=?1 AND offset<?2",
                params![path_text(path)?, offset],
            )?;
            tx.execute(
                "DELETE FROM hs_admit WHERE path=?1 AND end_offset<=?2",
                params![path_text(path)?, offset],
            )?;
            tx.commit()?;
            Ok(())
        })?;
        Ok(())
    }
    /// Delete the local chunk bytes below `offset`, the point Engram reports
    /// its cloud copy has reached. `durable` alone keeps them: Engram holding
    /// bytes on this machine does not yet put them in the cloud. The release
    /// never passes the recorded durable base, so bytes this spool has not
    /// seen Engram acknowledge stay readable whatever the cloud reports.
    pub(crate) fn release(&self, path: &Path, offset: u64) -> Result<()> {
        let offset = offset.min(self.meta(path)?.base);
        let mut keep = Vec::new();
        let mut remove = Vec::new();
        let candidates: Vec<Chunk> = self.connection(|c| {
            let mut q = c.prepare(
                "SELECT start,end,file FROM hs_chunk WHERE spool=?1 AND start<?2 ORDER BY start",
            )?;
            let rows = q.query_map(params![path_text(path)?, offset], |r| {
                Ok(Chunk {
                    start: r.get(0)?,
                    end: r.get(1)?,
                    file: PathBuf::from(r.get::<_, String>(2)?),
                })
            })?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })?;
        if candidates.is_empty() {
            return Ok(());
        }
        for chunk in candidates {
            if chunk.end <= offset {
                remove.push(chunk);
            } else if chunk.start < offset {
                let file = path.join(format!("{offset:020}.chunk"));
                let mut input = File::open(&chunk.file)?;
                input.seek(SeekFrom::Start(offset - chunk.start))?;
                let mut output = File::create(&file)?;
                io::copy(&mut input.take(chunk.end - offset), &mut output)?;
                output.sync_all()?;
                keep.push(Chunk {
                    start: offset,
                    end: chunk.end,
                    file,
                });
                remove.push(chunk);
            }
        }
        File::open(path)?.sync_all()?;
        self.connection(|c| {
            let tx = c.unchecked_transaction()?;
            for chunk in &remove {
                tx.execute(
                    "DELETE FROM hs_chunk WHERE spool=?1 AND start=?2",
                    params![path_text(path)?, chunk.start],
                )?;
            }
            for chunk in &keep {
                tx.execute(
                    "INSERT INTO hs_chunk VALUES (?1,?2,?3,?4)",
                    params![
                        path_text(path)?,
                        chunk.start,
                        chunk.end,
                        path_text(&chunk.file)?
                    ],
                )?;
            }
            tx.commit()?;
            Ok(())
        })?;
        for chunk in remove {
            match std::fs::remove_file(chunk.file) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }
    pub(crate) fn clean_files(&self, path: &Path) -> Result<()> {
        let chunks = self.chunks(path)?;
        let live: std::collections::HashMap<_, _> = chunks
            .into_iter()
            .map(|c| (c.file, c.end - c.start))
            .collect();
        for (file, length) in &live {
            let actual = match std::fs::metadata(file) {
                Ok(meta) => meta.len(),
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    return Err("spool_pending_chunk_missing".into());
                }
                Err(e) => return Err(e.into()),
            };
            if actual < *length {
                return Err("spool_pending_chunk_truncated".into());
            }
        }
        for entry in std::fs::read_dir(path)? {
            let entry = entry?;
            if !entry.file_type()?.is_file() {
                continue;
            }
            if let Some(length) = live.get(&entry.path()) {
                // A failed publication may leave extra bytes, but missing bytes
                // must never be replaced with zeros and admitted to the door.
                if entry.metadata()?.len() > *length {
                    OpenOptions::new()
                        .write(true)
                        .open(entry.path())?
                        .set_len(*length)?;
                }
            } else {
                std::fs::remove_file(entry.path())?;
            }
        }
        Ok(())
    }
    pub(crate) fn imported(&self, path: &Path, length: u64, state: State) -> Result<Segment> {
        if state.len() != length {
            return Err("spool_import_length_mismatch".into());
        }
        std::fs::create_dir(path)?;
        File::open(path.parent().ok_or("spool_parent_missing")?)?.sync_all()?;
        let encoded = state.save()?;
        self.connection(|c| {
            let tx = c.unchecked_transaction()?;
            tx.execute(
                "INSERT INTO hs_spool VALUES (?1,?2,?2,?3,?3)",
                params![path_text(path)?, length, encoded],
            )?;
            tx.execute(
                "INSERT INTO hs_checkpoint VALUES (?1,?2,?3)",
                params![path_text(path)?, length, encoded],
            )?;
            tx.commit()?;
            Ok(())
        })?;
        Ok(Segment {
            path: path.into(),
            length,
            sha256: state.hex(),
        })
    }
    pub(crate) fn forget(&self, path: &Path) -> Result<()> {
        self.connection(|c| {
            let tx = c.unchecked_transaction()?;
            tx.execute("DELETE FROM hs_chunk WHERE spool=?1", [path_text(path)?])?;
            tx.execute(
                "DELETE FROM hs_checkpoint WHERE path=?1",
                [path_text(path)?],
            )?;
            tx.execute("DELETE FROM hs_spool WHERE path=?1", [path_text(path)?])?;
            tx.execute("DELETE FROM hs_admit WHERE path=?1", [path_text(path)?])?;
            tx.commit()?;
            Ok(())
        })
    }
    #[cfg(test)]
    pub(crate) fn native_identity(path: &Path) -> Result<String> {
        let metadata = std::fs::metadata(path)?;
        Self::metadata_identity(&metadata)
    }
    pub(crate) fn metadata_identity(metadata: &std::fs::Metadata) -> Result<String> {
        #[cfg(test)]
        if let Some(identity) = IDENTITY_OVERRIDE.with(|slot| slot.borrow().clone()) {
            return Ok(identity.encode());
        }
        let birth = metadata.created().ok();
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            Ok(FileIdentity {
                device: metadata.dev(),
                inode: Some(metadata.ino()),
                birth,
            }
            .encode())
        }
        #[cfg(not(unix))]
        {
            Ok(FileIdentity {
                device: 0,
                inode: None,
                birth,
            }
            .encode())
        }
    }
    pub(crate) fn identity_matches(saved: &str, current: &str) -> bool {
        saved == current || Self::legacy_identity_matches(saved, current)
    }
    pub(crate) fn legacy_identity_matches(saved: &str, current: &str) -> bool {
        let Some((device, inode)) = saved.split_once(':') else {
            return false;
        };
        device.parse::<u64>().is_ok()
            && inode.parse::<u64>().ok().is_some_and(|inode| {
                current
                    .strip_prefix("v2:unix:")
                    .and_then(|rest| rest.split_once(':'))
                    .and_then(|(value, _)| value.parse::<u64>().ok())
                    == Some(inode)
            })
    }
    pub(crate) fn native_append(
        &self,
        file: &mut File,
        range: std::ops::Range<u64>,
        checkpoint: Option<&str>,
        identity: Option<&str>,
        output: &mut impl Write,
        mut tail: Vec<u8>,
    ) -> Result<(State, String, String)> {
        let (offset, end) = (range.start, range.end);
        let actual_identity = Self::metadata_identity(&file.metadata()?)?;
        let mut state = if offset == 0 {
            State::default()
        } else {
            if !identity.is_some_and(|saved| Self::identity_matches(saved, &actual_identity)) {
                return Err("native_digest_identity_missing_or_changed".into());
            }
            if identity.is_some_and(|saved| Self::legacy_identity_matches(saved, &actual_identity))
            {
                self.verify_native_file(
                    file,
                    checkpoint.ok_or("native_digest_checkpoint_missing")?,
                )?;
            }
            State::load(checkpoint.ok_or("native_digest_checkpoint_missing")?)?
        };
        if state.len() != offset {
            return Err("native_digest_checkpoint_length".into());
        }
        if file.metadata()?.len() < end || end < offset {
            return Err("pi_session_truncated".into());
        }
        file.seek(SeekFrom::Start(offset))?;
        let mut left = end - offset;
        let mut buffer = [0; 64 * 1024];
        while left > 0 {
            let limit = left.min(buffer.len() as u64) as usize;
            let n = file.read(&mut buffer[..limit])?;
            if n == 0 {
                return Err("pi_session_truncated".into());
            }
            output.write_all(&buffer[..n])?;
            state.update(&buffer[..n]);
            if n >= 4096 {
                tail.clear();
                tail.extend_from_slice(&buffer[n - 4096..n]);
            } else {
                tail.extend_from_slice(&buffer[..n]);
                if tail.len() > 4096 {
                    tail.drain(..tail.len() - 4096);
                }
            }
            self.inner.hashed.fetch_add(n as u64, Ordering::Relaxed);
            self.inner.read.fetch_add(n as u64, Ordering::Relaxed);
            left -= n as u64;
        }
        self.guard_hashed(tail.len());
        Ok((
            state,
            actual_identity,
            thalamus_harness::agent_data::digest(&tail),
        ))
    }
    pub(crate) fn verify_native(&self, path: &Path, checkpoint: &str) -> Result<String> {
        self.verify_native_file(&mut File::open(path)?, checkpoint)
    }
    pub(crate) fn verify_native_file(&self, file: &mut File, checkpoint: &str) -> Result<String> {
        let expected = State::load(checkpoint)?;
        let mut state = State::default();
        file.seek(SeekFrom::Start(0))?;
        let mut prefix = file.take(expected.len());
        let mut buffer = [0; 64 * 1024];
        loop {
            let n = prefix.read(&mut buffer)?;
            if n == 0 {
                break;
            }
            state.update(&buffer[..n]);
            self.inner.read.fetch_add(n as u64, Ordering::Relaxed);
            self.inner.hashed.fetch_add(n as u64, Ordering::Relaxed);
        }
        if state.len() != expected.len() || state.hex() != expected.hex() {
            return Err("pi_native_prefix_mismatch".into());
        }
        Self::metadata_identity(&prefix.into_inner().metadata()?)
    }
    pub(crate) fn guard_read(&self, bytes: usize) {
        self.inner
            .guard_read
            .fetch_add(bytes as u64, Ordering::Relaxed);
    }
    pub(crate) fn guard_hashed(&self, bytes: usize) {
        self.inner
            .guard_hashed
            .fetch_add(bytes as u64, Ordering::Relaxed);
    }
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn guard_bytes(&self) -> (u64, u64) {
        (
            self.inner.guard_read.load(Ordering::Relaxed),
            self.inner.guard_hashed.load(Ordering::Relaxed),
        )
    }
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn disk_bytes(&self, path: &Path) -> Result<u64> {
        Ok(std::fs::read_dir(path)?
            .map(|entry| {
                let entry = entry?;
                Ok(if entry.file_type()?.is_file() {
                    entry.metadata()?.len()
                } else {
                    0
                })
            })
            .collect::<io::Result<Vec<u64>>>()?
            .into_iter()
            .sum())
    }
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn bytes_hashed(&self) -> u64 {
        self.inner.hashed.load(Ordering::Relaxed)
    }
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn bytes_read(&self) -> u64 {
        self.inner.read.load(Ordering::Relaxed)
    }
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn base(&self, path: &Path) -> Result<u64> {
        Ok(self.meta(path)?.base)
    }
    pub(crate) fn fully_durable(&self, segment: &Segment) -> Result<bool> {
        let meta = self.meta(&segment.path)?;
        Ok(meta.base == meta.end
            && meta.end == segment.length
            && meta.state.hex() == segment.sha256)
    }
}

pub(crate) struct Writer {
    cache: Cache,
    path: PathBuf,
    state: State,
    active: Option<(Chunk, File)>,
    written: Vec<Chunk>,
}
impl Write for Writer {
    fn write(&mut self, mut bytes: &[u8]) -> io::Result<usize> {
        let total = bytes.len();
        while !bytes.is_empty() {
            if self
                .active
                .as_ref()
                .is_some_and(|(c, _)| c.end - c.start == CHUNK)
            {
                let (chunk, file) = self.active.take().unwrap();
                file.sync_all()?;
                self.written.push(chunk);
            }
            if self.active.is_none() {
                let start = self.state.len();
                let file = self.path.join(format!("{start:020}.chunk"));
                let handle = File::create(&file)?;
                self.active = Some((
                    Chunk {
                        start,
                        end: start,
                        file,
                    },
                    handle,
                ));
            }
            let (chunk, file) = self.active.as_mut().unwrap();
            let count = (CHUNK - (chunk.end - chunk.start)).min(bytes.len() as u64) as usize;
            file.write_all(&bytes[..count])?;
            self.state.update(&bytes[..count]);
            chunk.end += count as u64;
            self.cache
                .inner
                .hashed
                .fetch_add(count as u64, Ordering::Relaxed);
            bytes = &bytes[count..];
        }
        Ok(total)
    }
    fn flush(&mut self) -> io::Result<()> {
        if let Some((_, file)) = &mut self.active {
            file.flush()?;
        }
        Ok(())
    }
}
impl Writer {
    pub(crate) fn finish(mut self) -> Result<Segment> {
        if let Some((chunk, file)) = self.active.take() {
            file.sync_all()?;
            self.written.push(chunk);
        }
        File::open(&self.path)?.sync_all()?;
        let end = self.state.len();
        let encoded = self.state.save()?;
        self.cache.connection(|c| {
            let tx = c.unchecked_transaction()?;
            for chunk in &self.written {
                tx.execute(
                    "INSERT OR REPLACE INTO hs_chunk VALUES (?1,?2,?3,?4)",
                    params![
                        path_text(&self.path)?,
                        chunk.start,
                        chunk.end,
                        path_text(&chunk.file)?
                    ],
                )?;
            }
            tx.execute(
                "UPDATE hs_spool SET end=?2,state=?3 WHERE path=?1",
                params![path_text(&self.path)?, end, encoded],
            )?;
            tx.execute(
                "INSERT OR REPLACE INTO hs_checkpoint VALUES (?1,?2,?3)",
                params![path_text(&self.path)?, end, encoded],
            )?;
            tx.commit()?;
            Ok(())
        })?;
        Ok(Segment {
            path: self.path,
            length: end,
            sha256: self.state.hex(),
        })
    }
}

pub(crate) struct Source {
    cache: Cache,
    segment: Segment,
}
impl CutSource for Source {
    fn len(&self) -> u64 {
        self.segment.length
    }
    fn digest(&self) -> &str {
        &self.segment.sha256
    }
    fn read_at(&self, offset: u64, buffer: &mut [u8]) -> io::Result<usize> {
        self.cache
            .read_at(&self.segment.path, self.segment.length, offset, buffer)
            .map_err(sql_error)
    }
    fn confirmed(&self, offset: u64) -> io::Result<()> {
        self.cache
            .durable(&self.segment.path, offset)
            .map_err(sql_error)
    }
    fn cloud_confirmed(&self, offset: u64) -> io::Result<()> {
        self.cache
            .release(&self.segment.path, offset)
            .map_err(sql_error)
    }
    fn durable_prefix(&self) -> io::Result<Option<thalamus_harness::agent_data::CutRange>> {
        let meta = self.cache.meta(&self.segment.path).map_err(sql_error)?;
        Ok(Some(thalamus_harness::agent_data::CutRange {
            end_offset: meta.base,
            digest: meta.durable.hex(),
        }))
    }
    fn inflight_end(&self) -> io::Result<Option<u64>> {
        self.cache.connection(|c| Ok(c.query_row(
            "SELECT end_offset FROM hs_admit WHERE path=?1 AND batch_end=?2 AND batch_digest=?3",
            params![path_text(&self.segment.path)?,self.segment.length,self.segment.sha256], |r|r.get(0)
        ).optional()?)).map_err(sql_error)
    }
    fn admitting(&self, from: u64, end: u64) -> io::Result<()> {
        self.cache
            .connection(|c| {
                c.execute(
                    "INSERT OR REPLACE INTO hs_admit VALUES (?1,?2,?3,?4,?5)",
                    params![
                        path_text(&self.segment.path)?,
                        from,
                        end,
                        self.segment.length,
                        self.segment.sha256
                    ],
                )?;
                Ok(())
            })
            .map_err(sql_error)
    }
    fn digest_at(&self, end: u64) -> io::Result<String> {
        let meta = self.cache.meta(&self.segment.path).map_err(sql_error)?;
        if end < meta.base || end > self.segment.length {
            return Err(io::Error::other("head_backup_stream_diverged"));
        }
        let mut state = meta.durable;
        let mut from = meta.base;
        let mut buffer = vec![0; CHUNK as usize];
        while from < end {
            let limit = (end - from).min(CHUNK) as usize;
            let n = self.read_at(from, &mut buffer[..limit])?;
            if n == 0 {
                return Err(io::Error::other("spool_chunk_truncated"));
            }
            state.update(&buffer[..n]);
            from += n as u64;
        }
        Ok(state.hex())
    }
}
