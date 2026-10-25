use super::*;
use std::{
    fs,
    io::{Read, Seek, SeekFrom, Write},
    path::Path,
};

pub(super) const FORMAT: &str = "pi-session-envelope:1";
const MAGIC: &[u8; 8] = b"PIMOVE\0\x01";
const HEADER_CAP: u64 = 16 * 1024 * 1024;
const LINE_CAP: usize = 64 * 1024;
const TAIL_BYTES: usize = 4096;
#[cfg(test)]
thread_local! { static HEADER_READS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) }; }
#[cfg(test)]
thread_local! { static AFTER_COPY: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) }; }
#[cfg(test)]
pub(super) fn after_copy(hook: impl FnOnce() + 'static) {
    AFTER_COPY.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
}
#[cfg(test)]
pub(super) fn header_reads() -> u64 {
    HEADER_READS.with(std::cell::Cell::get)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Guards {
    header_sha256: String,
    tail_sha256: String,
    header_len: usize,
    terminated: bool,
}
struct Capture {
    guards: Guards,
    line: Vec<u8>,
    tail: Vec<u8>,
}
fn line(file: &mut File, cache: Option<&crate::spool_digest::Cache>) -> Result<Vec<u8>> {
    file.seek(SeekFrom::Start(0))?;
    let mut line = Vec::new();
    let mut buffer = [0; 4096];
    while line.len() < LINE_CAP {
        let limit = (LINE_CAP - line.len()).min(buffer.len());
        let n = file.read(&mut buffer[..limit])?;
        if let Some(cache) = cache {
            cache.guard_read(n);
        }
        if n == 0 {
            break;
        }
        let end = buffer[..n]
            .iter()
            .position(|b| *b == b'\n')
            .map_or(n, |p| p + 1);
        line.extend_from_slice(&buffer[..end]);
        if line.last() == Some(&b'\n') {
            break;
        }
    }
    if line.len() == LINE_CAP && line.last() != Some(&b'\n') {
        return Err("pi_session_header_too_large".into());
    }
    Ok(line)
}
impl Guards {
    fn capture(
        file: &mut File,
        offset: u64,
        cache: Option<&crate::spool_digest::Cache>,
    ) -> Result<Capture> {
        let line = line(file, cache)?;
        if file.metadata()?.len() < offset {
            return Err("pi_session_rewritten: native length below recorded offset".into());
        }
        let length = offset.min(TAIL_BYTES as u64) as usize;
        let mut tail = vec![0; length];
        file.seek(SeekFrom::Start(offset - length as u64))?;
        file.read_exact(&mut tail)?;
        if let Some(cache) = cache {
            cache.guard_read(length);
            cache.guard_hashed(line.len() + length);
        }
        Ok(Capture {
            guards: Self {
                header_sha256: thalamus_harness::agent_data::digest(&line),
                tail_sha256: thalamus_harness::agent_data::digest(&tail),
                header_len: line.len(),
                terminated: line.last() == Some(&b'\n'),
            },
            line,
            tail,
        })
    }
    fn header_matches(
        &self,
        current: &Capture,
        cache: Option<&crate::spool_digest::Cache>,
    ) -> bool {
        if self.terminated {
            self.header_sha256 == current.guards.header_sha256
        } else if current.line.len() >= self.header_len {
            // An EOF header may gain a newline through a valid append. Compare
            // its previously recorded bytes before adopting the longer line.
            if let Some(cache) = cache {
                cache.guard_hashed(self.header_len);
            }
            self.header_sha256
                == thalamus_harness::agent_data::digest(&current.line[..self.header_len])
        } else {
            false
        }
    }
    fn matches(&self, current: &Capture, cache: Option<&crate::spool_digest::Cache>) -> bool {
        self.header_matches(current, cache) && self.tail_sha256 == current.guards.tail_sha256
    }
}

#[derive(Clone, Deserialize)]
struct SessionHeader {
    #[serde(rename = "type")]
    kind: String,
    id: String,
    cwd: String,
}
fn session_header(path: &Path) -> Result<Option<SessionHeader>> {
    use std::os::unix::fs::MetadataExt;
    type Key = (u64, u64, u64, i64, i64);
    type Cache = std::collections::HashMap<PathBuf, (Key, Option<SessionHeader>)>;
    static HEADERS: std::sync::OnceLock<Mutex<Cache>> = std::sync::OnceLock::new();
    let metadata = fs::metadata(path)?;
    let key = (
        metadata.dev(),
        metadata.ino(),
        metadata.len(),
        metadata.mtime(),
        metadata.mtime_nsec(),
    );
    let cache = HEADERS.get_or_init(Default::default);
    if let Some((old, header)) = cache.lock().unwrap().get(path) {
        if *old == key {
            return Ok(header.clone());
        }
    }
    let mut file = File::open(path)?;
    #[cfg(test)]
    HEADER_READS.with(|count| count.set(count.get() + 1));
    let bytes = line(&mut file, None)?;
    let header = serde_json::from_slice::<SessionHeader>(&bytes).ok();
    let metadata = file.metadata()?;
    let actual = (
        metadata.dev(),
        metadata.ino(),
        metadata.len(),
        metadata.mtime(),
        metadata.mtime_nsec(),
    );
    if actual != key {
        return Err("pi_session_changed_during_read".into());
    }
    let mut cache = cache.lock().unwrap();
    if cache.len() >= 1024 {
        cache.clear();
    }
    cache.insert(path.into(), (key, header.clone()));
    Ok(header)
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Header {
    offset: u64,
    length: u64,
    ledger: Vec<u8>,
}

pub(super) fn project_directory(root: &Path, project: &str) -> PathBuf {
    let encoded = project
        .trim_start_matches(['/', '\\'])
        .replace(['/', '\\', ':'], "-");
    root.join(format!("--{encoded}--"))
}

fn stamp(metadata: &fs::Metadata) -> Result<String> {
    Ok(format!(
        "{}:{}",
        metadata.len(),
        metadata
            .modified()?
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos()
    ))
}
pub(super) fn check_known(
    root: &Path,
    head: &Head,
    state: &State,
    cache: Option<&crate::spool_digest::Cache>,
) -> Result<Option<String>> {
    let Some(path) = &state.native_file else {
        return Ok(None);
    };
    if path.parent() != Some(project_directory(root, &head.project_root).as_path()) {
        return Err("pi_session_rewritten: native directory changed".into());
    }
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let identity = crate::spool_digest::Cache::metadata_identity(&metadata)?;
    if !metadata.file_type().is_file()
        || !state
            .native_identity
            .as_deref()
            .is_some_and(|saved| crate::spool_digest::Cache::identity_matches(saved, &identity))
    {
        return Err("pi_session_rewritten: native identity changed or not a regular file".into());
    }
    // Migrating an identity requires content evidence even when the stamp is
    // unchanged. Birth time can also be absent or reused (NTFS tunneling).
    let migrating = state.native_identity.as_deref() != Some(identity.as_str());
    if migrating
        || cfg!(windows)
        || identity.ends_with(":unknown")
        || stamp(&metadata)? != state.native_stamp
    {
        if let Some(guards) = &state.native_guards {
            let capture = Guards::capture(&mut File::open(path)?, state.native_offset, cache)
                .map_err(|error| {
                    if error.to_string() == "pi_session_header_too_large" {
                        "pi_session_rewritten: session header too large".into()
                    } else {
                        error
                    }
                })?;
            if !guards.matches(&capture, cache) {
                return Err("pi_session_rewritten: header or tail guard mismatch".into());
            }
        } else if migrating {
            return Err("pi_session_rewritten: content guards missing".into());
        }
    }
    Ok(Some(identity))
}

pub(crate) fn find(root: &Path, head: &Head) -> Result<PathBuf> {
    let directory = project_directory(root, &head.project_root);
    let entries = match fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Err("head_session_missing".into())
        }
        Err(e) => return Err(e.into()),
    };
    let mut found = None;
    for entry in entries {
        let entry = entry?;
        if !entry.file_type()?.is_file()
            || entry.path().extension().and_then(|s| s.to_str()) != Some("jsonl")
        {
            continue;
        }
        let header = match session_header(&entry.path()) {
            Ok(header) => header,
            Err(error) if error.to_string() == "pi_session_header_too_large" => continue,
            Err(error) => return Err(error),
        };
        let Some(header) = header else {
            continue;
        };
        if header.kind != "session"
            || header.id != head.native_id
            || header.cwd != head.project_root
        {
            continue;
        }
        if found.replace(entry.path()).is_some() {
            return Err("pi_session_ambiguous".into());
        }
    }
    found.ok_or_else(|| "head_session_missing".into())
}

impl Backup {
    pub(super) fn seed_pi_guards(&self, path: &Path, head: &Head, state: &mut State) -> Result<()> {
        let mut file = File::open(path)?;
        let identity = crate::spool_digest::Cache::metadata_identity(&file.metadata()?)?;
        if state
            .native_identity
            .as_ref()
            .is_some_and(|old| !crate::spool_digest::Cache::identity_matches(old, &identity))
        {
            return Err("pi_session_rewritten: seed identity changed".into());
        }
        let capture = Guards::capture(&mut file, state.native_offset, Some(&self.digests))?;
        if state
            .native_guards
            .as_ref()
            .is_some_and(|guards| !guards.matches(&capture, Some(&self.digests)))
        {
            return Err("pi_session_rewritten: header or tail guard mismatch".into());
        }
        let header: SessionHeader = serde_json::from_slice(&capture.line)?;
        if header.kind != "session"
            || header.id != head.native_id
            || header.cwd != head.project_root
        {
            return Err("pi_session_rewritten: seed session header identity changed".into());
        }
        state.native_identity = Some(identity);
        state.native_file = Some(path.into());
        state.native_guards = Some(capture.guards);
        Ok(())
    }
    pub(super) fn append_pi(
        &self,
        head: &Head,
        old: Option<State>,
        ledger: Vec<u8>,
        now: u64,
    ) -> Result<State> {
        self.append_pi_bounded(head, old, ledger, now, u64::MAX)
    }
    pub(super) fn append_pi_bounded(
        &self,
        head: &Head,
        old: Option<State>,
        ledger: Vec<u8>,
        now: u64,
        limit: u64,
    ) -> Result<State> {
        self.disk_room()?;
        let root = self
            .config
            .pi_sessions
            .as_deref()
            .ok_or("head_backup_pi_unconfigured")?;
        if let Some(old) = &old {
            check_known(root, head, old, Some(&self.digests))?;
        }
        let path = find(root, head)?;
        let mut input = File::open(&path)?;
        let metadata = input.metadata()?;
        let identity = crate::spool_digest::Cache::metadata_identity(&metadata)?;
        let complete_length = metadata.len();
        let native_stamp = stamp(&metadata)?;
        let offset = old.as_ref().map_or(0, |s| s.native_offset);
        if let Some(old) = &old {
            if old
                .native_identity
                .as_ref()
                .is_some_and(|id| !crate::spool_digest::Cache::identity_matches(id, &identity))
                || complete_length < offset
                || (complete_length == offset
                    && !old.native_stamp.is_empty()
                    && old.native_stamp != native_stamp)
            {
                return Err(
                    "pi_session_rewritten: append identity, length or same-length stamp changed"
                        .into(),
                );
            }
            if ledger.is_empty() && old.native_stamp == native_stamp && old.native_guards.is_some()
            {
                let mut old = old.clone();
                if old.native_file.as_ref() != Some(&path)
                    || old.native_identity.as_ref() != Some(&identity)
                {
                    old.native_file = Some(path);
                    old.native_identity = Some(identity);
                    self.save(&head.reference(), &old)?;
                }
                return Ok(old);
            }
            if old.native_guards.is_none() || old.native_identity.is_none() {
                self.digests
                    .verify_native_file(
                        &mut input,
                        old.native_checkpoint
                            .as_deref()
                            .ok_or("native_digest_checkpoint_missing")?,
                    )
                    .map_err(|_| "pi_session_rewritten: native prefix digest mismatch")?;
            }
        }
        let before = Guards::capture(&mut input, offset, Some(&self.digests))?;
        let header = serde_json::from_slice::<SessionHeader>(&before.line)
            .map_err(|_| "pi_session_rewritten: invalid session header")?;
        if header.kind != "session"
            || header.id != head.native_id
            || header.cwd != head.project_root
        {
            return Err("pi_session_rewritten: session header identity changed".into());
        }
        if old
            .as_ref()
            .and_then(|s| s.native_guards.as_ref())
            .is_some_and(|guards| !guards.matches(&before, Some(&self.digests)))
        {
            return Err("pi_session_rewritten: header or tail guard mismatch before append".into());
        }
        let length = complete_length.min(offset.saturating_add(limit.saturating_sub(4096)));
        if length == offset && ledger.is_empty() {
            if let Some(mut old) = old {
                old.native_stamp = native_stamp;
                old.native_identity = Some(identity);
                old.native_file = Some(path);
                old.native_guards = Some(before.guards);
                self.save(&head.reference(), &old)?;
                return Ok(old);
            }
        }
        let header = serde_json::to_vec(&Header {
            offset,
            length: length - offset,
            ledger,
        })?;
        if header.len() as u64 > HEADER_CAP {
            return Err("pi_envelope_header_too_large".into());
        }
        let size = length - offset
            + header.len() as u64
            + 8
            + if old.is_none() { MAGIC.len() as u64 } else { 0 };
        if size > limit {
            return Err("head_backup_backpressure".into());
        }
        let stream_path = old
            .as_ref()
            .map_or_else(|| self.scratch(), |s| s.stream.path.clone());
        let mut writer = self.digests.writer_for(
            &stream_path,
            old.as_ref().map(|s| &s.stream),
            &head.reference(),
        )?;
        let result = (|| -> Result<_> {
            if old.is_none() {
                writer.write_all(MAGIC)?;
            }
            writer.write_all(&(header.len() as u64).to_be_bytes())?;
            writer.write_all(&header)?;
            // Hash and copy through the same file descriptor and byte buffers.
            // A rename cannot pair one file's checksum with another file's bytes.
            let (native_state, identity, tail) = self.digests.native_append(
                &mut input,
                offset..length,
                old.as_ref().and_then(|s| s.native_checkpoint.as_deref()),
                Some(&identity),
                &mut writer,
                before.tail.clone(),
            )?;
            #[cfg(test)]
            if let Some(hook) = AFTER_COPY.with(|slot| slot.borrow_mut().take()) {
                hook();
            }
            let unchanged = Guards::capture(&mut input, offset, Some(&self.digests))?;
            let after = Guards::capture(&mut input, length, Some(&self.digests))?;
            if !before.guards.matches(&unchanged, Some(&self.digests))
                || !before.guards.header_matches(&after, Some(&self.digests))
                || after.guards.tail_sha256 != tail
            {
                return Err("pi_session_rewritten: content guards changed during append".into());
            }
            Ok((writer.finish()?, native_state, identity, after.guards))
        })();
        let (stream, native_state, native_identity, native_guards) = match result {
            Ok(value) => value,
            Err(error) => {
                self.digests.clean_files(&stream_path)?;
                return Err(if error.to_string() == "pi_session_truncated" {
                    "pi_session_rewritten: native file truncated during append".into()
                } else {
                    error
                });
            }
        };
        let state = State {
            stream,
            uploaded: old.as_ref().map_or(0, |s| s.uploaded),
            pending_since: old
                .as_ref()
                .filter(|s| s.stream.length > s.uploaded)
                .map_or(now, |s| s.pending_since),
            native_offset: length,
            native_digest: native_state.hex(),
            native_checkpoint: Some(native_state.save()?),
            native_identity: Some(native_identity),
            native_file: Some(path),
            native_guards: Some(native_guards),
            native_stamp: if length == complete_length {
                native_stamp
            } else {
                String::new()
            },
            prepared: None,
        };
        self.save(&head.reference(), &state)?;
        Ok(state)
    }
}

pub(super) fn unwrap(stream: &Segment, native: &mut dyn Write) -> Result<Vec<u8>> {
    let result = (|| -> Result<Vec<u8>> {
        let mut file = stream.reader()?;
        let mut magic = [0; 8];
        file.read_exact(&mut magic)?;
        if &magic != MAGIC {
            return Err("pi_envelope_unknown_version".into());
        }
        let mut native_offset = 0u64;
        let mut ledger = Vec::new();
        while file.stream_position()? < stream.length {
            let mut bytes = [0; 8];
            file.read_exact(&mut bytes)?;
            let length = u64::from_be_bytes(bytes);
            if length > HEADER_CAP || length > stream.length.saturating_sub(file.stream_position()?)
            {
                return Err("pi_envelope_malformed".into());
            }
            let mut bytes = vec![0; length as usize];
            file.read_exact(&mut bytes)?;
            let header: Header = serde_json::from_slice(&bytes)?;
            if header.offset != native_offset
                || header.length > stream.length.saturating_sub(file.stream_position()?)
            {
                return Err("pi_envelope_malformed".into());
            }
            if std::io::copy(&mut (&mut file).take(header.length), native)? != header.length {
                return Err("pi_envelope_malformed".into());
            }
            native_offset = native_offset
                .checked_add(header.length)
                .ok_or("pi_envelope_malformed")?;
            if !header.ledger.is_empty() {
                ledger = header.ledger;
            }
        }
        Ok(ledger)
    })();
    result.map_err(|e| match e.to_string().as_str() {
        "pi_envelope_unknown_version" => e,
        _ => "pi_envelope_malformed".into(),
    })
}

/// Reads a Pi stream's envelope a piece at a time, applying the same rules as
/// `unwrap`, so head backup can learn how many native bytes a recovered stream
/// carries, and their SHA-256, while it verifies Engram's copy page by page.
///
/// Only the state at a frame boundary or inside a frame's native bytes is
/// persisted (`at_rest`). The magic, a frame's length and its header are
/// collected in memory and never saved half-read: progress saved part-way
/// through one resumes from where that piece began, and every piece fits in
/// one recovery pass because a header (at most `HEADER_CAP`, 16 MiB, plus its
/// 8-byte length) is smaller than the per-pass budget `Limits::head` (64 MiB).
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Envelope {
    /// Whether the stream's leading magic has been read.
    magic: bool,
    /// Native bytes still to come in the current frame.
    payload_left: u64,
    /// The native bytes the stream carries so far, which is also the offset
    /// the next frame's header must name.
    pub(super) native_len: u64,
    /// SHA-256 state of those native bytes.
    pub(super) native: crate::stream_digest::State,
    /// Magic, length or header bytes collected so far; never persisted.
    #[serde(skip)]
    pending: Vec<u8>,
    /// The length of the header being collected; never persisted.
    #[serde(skip)]
    header_len: Option<u64>,
}

impl Envelope {
    /// The state before a stream's first byte.
    pub(super) fn start() -> Self {
        Self {
            magic: false,
            payload_left: 0,
            native_len: 0,
            native: crate::stream_digest::State::default(),
            pending: Vec::new(),
            header_len: None,
        }
    }

    /// The state at a frame boundary of a stream whose frames so far carried
    /// `native_len` native bytes hashing to `native`.
    pub(super) fn at_frame(native_len: u64, native: crate::stream_digest::State) -> Self {
        Self {
            magic: true,
            ..Self::start()
        }
        .with_native(native_len, native)
    }

    fn with_native(mut self, native_len: u64, native: crate::stream_digest::State) -> Self {
        self.native_len = native_len;
        self.native = native;
        self
    }

    /// Whether nothing is collected in memory, so this state may be saved.
    pub(super) fn at_rest(&self) -> bool {
        self.pending.is_empty() && self.header_len.is_none()
    }

    /// Consume one piece of `bytes`, which start at stream offset `position`
    /// of a stream `stream_end` bytes long, and return how many bytes it took
    /// (at least one). Anything `unwrap` would refuse is
    /// `pi_envelope_malformed`.
    pub(super) fn step(&mut self, bytes: &[u8], position: u64, stream_end: u64) -> Result<usize> {
        let malformed = |why: &str| -> crate::Error {
            format!("pi_envelope_malformed: {why} at stream offset {position}").into()
        };
        if bytes.is_empty() {
            return Err(malformed("no bytes to read"));
        }
        if !self.magic {
            let take = (MAGIC.len() - self.pending.len()).min(bytes.len());
            self.pending.extend_from_slice(&bytes[..take]);
            if self.pending.len() == MAGIC.len() {
                if self.pending != MAGIC {
                    return Err(malformed("unknown envelope version"));
                }
                self.magic = true;
                self.pending.clear();
            }
            return Ok(take);
        }
        if self.payload_left > 0 {
            let take = self.payload_left.min(bytes.len() as u64) as usize;
            self.native.update(&bytes[..take]);
            self.native_len = self
                .native_len
                .checked_add(take as u64)
                .ok_or_else(|| malformed("native offset overflows"))?;
            self.payload_left -= take as u64;
            return Ok(take);
        }
        let after = |take: usize| position + take as u64;
        match self.header_len {
            None => {
                let take = (8 - self.pending.len()).min(bytes.len());
                self.pending.extend_from_slice(&bytes[..take]);
                if self.pending.len() == 8 {
                    let length = u64::from_be_bytes(self.pending[..].try_into().expect("8 bytes"));
                    self.pending.clear();
                    if length == 0
                        || length > HEADER_CAP
                        || length > stream_end.saturating_sub(after(take))
                    {
                        return Err(malformed("invalid header length"));
                    }
                    self.header_len = Some(length);
                }
                Ok(take)
            }
            Some(length) => {
                let take = (length as usize - self.pending.len()).min(bytes.len());
                self.pending.extend_from_slice(&bytes[..take]);
                if self.pending.len() as u64 == length {
                    let header: Header = serde_json::from_slice(&self.pending)
                        .map_err(|_| malformed("invalid frame header"))?;
                    if header.offset != self.native_len
                        || header.length > stream_end.saturating_sub(after(take))
                    {
                        return Err(malformed("frame does not continue the native file"));
                    }
                    self.payload_left = header.length;
                    self.pending.clear();
                    self.header_len = None;
                }
                Ok(take)
            }
        }
    }

    /// Refuse a stream that ends part-way through its magic or a frame.
    pub(super) fn finish(&self, end: u64) -> Result<()> {
        if !self.magic || !self.at_rest() || self.payload_left > 0 {
            return Err(
                format!("pi_envelope_malformed: the stream ends inside a frame at {end}").into(),
            );
        }
        Ok(())
    }
}
