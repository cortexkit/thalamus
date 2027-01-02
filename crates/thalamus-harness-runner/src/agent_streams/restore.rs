//! Reading a stream back from Engram: to check a cursor after our store was restored, and
//! to rebuild a session's missing harness data (`agent_streams.restore`).
use super::cursor::{Cursor, Cursors, Partial, Position, Put, Unconfirmed, WINDOW};
use super::door::{Digest, Door, DoorError, Transport, PAYLOAD_CAP};
use super::frame::{self, Decoder, Frame, Kind};
use super::hash;
use super::sources::{Source, SourceError};
use super::version;
use super::writer::{Outcome, Writer};
use crate::runner::returning::Placed;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::{Read, Seek, SeekFrom};
use std::sync::{Arc, OnceLock, Weak};
use tokio::time::Instant;

pub(crate) mod held;

/// A stream read back and verified against Engram's digest.
pub struct ReadBack {
    /// Engram's durable end, which the bytes reach.
    pub end: u64,
    /// The committed trim floor the bytes start at.
    pub floor: u64,
    /// SHA-256 state over the whole stream `[0, end)`.
    pub state: hash::State,
}

/// Read our stream in `container` from its floor to Engram's durable end, page by page,
/// handing each decoded frame to `sink`, and check the bytes against `session.digest`: the
/// hash resumes from the midstate at the floor, so it covers the original `[0, end)`.
pub async fn read_stream<T: Transport + ?Sized>(
    door: &Door<T>,
    container: &str,
    sink: impl FnMut(Frame) -> Result<(), String>,
) -> Result<ReadBack, Outcome> {
    let digest = stream_digest(door, container).await?;
    let mut read = FrameRead::from_floor(digest)?;
    read.read(door, container, sink).await?;
    read.decoder
        .finish()
        .map_err(|error| Outcome::stop(error.code(), error.to_string()))?;
    Ok(ReadBack {
        end: read.digest.end,
        floor: read.digest.floor,
        state: read.state,
    })
}

async fn stream_digest<T: Transport + ?Sized>(
    door: &Door<T>,
    container: &str,
) -> Result<Digest, Outcome> {
    door.digest(container, None)
        .await
        .map_err(|error| Outcome::refused("session.digest", error))
}

/// A read pinned to one digest. Only cursor recovery can keep an incomplete frame.
struct FrameRead {
    digest: Digest,
    start: u64,
    state: hash::State,
    boundary_state: hash::State,
    decoder: Decoder,
    pages: u64,
}

impl FrameRead {
    fn from_floor(digest: Digest) -> Result<Self, Outcome> {
        let state = hash::from_midstate(&digest.midstate, digest.floor)
            .map_err(|error| Outcome::stop("agent_stream_midstate_invalid", error.to_string()))?;
        Ok(Self::at(digest, state))
    }

    fn at(digest: Digest, state: hash::State) -> Self {
        let start = state.len();
        Self {
            digest,
            start,
            boundary_state: state.clone(),
            state,
            decoder: Decoder::new(start),
            pages: 0,
        }
    }

    async fn read<T: Transport + ?Sized>(
        &mut self,
        door: &Door<T>,
        container: &str,
        mut sink: impl FnMut(Frame) -> Result<(), String>,
    ) -> Result<(), Outcome> {
        while self.state.len() < self.digest.end {
            let from = self.state.len();
            let limit = (self.digest.end - from).min(PAYLOAD_CAP as u64);
            let page = door
                .read(container, from, limit)
                .await
                .map_err(|error| Outcome::refused("session.read", error))?;
            if page.stream_end < self.digest.end {
                // A shortened stream no longer holds the digest we are reading towards.
                return Err(Outcome::Retry(DoorError::new(
                    "unavailable",
                    "Engram's stream shortened during read-back",
                )));
            }
            for frame in self
                .decoder
                .feed(&page.bytes)
                .map_err(|error| Outcome::stop(error.code(), error.to_string()))?
            {
                sink(frame).map_err(|why| Outcome::stop("agent_stream_replay_refused", why))?;
            }
            // Save the last complete frame's hash in case Engram loses the incomplete tail.
            let boundary = self.decoder.offset().saturating_sub(from) as usize;
            if boundary != 0 {
                self.state.update(&page.bytes[..boundary]);
                self.boundary_state = self.state.clone();
            }
            self.state.update(&page.bytes[boundary..]);
            self.pages += 1;
            tokio::task::yield_now().await;
        }
        if self.state.hex() != self.digest.digest {
            return Err(Outcome::stop(
                "agent_stream_read_digest_mismatch",
                format!(
                    "the bytes read through {} don't match Engram's digest",
                    self.digest.end
                ),
            ));
        }
        Ok(())
    }
}

/// Read a whole backed-up stream, also one that this computer never held, and hand each
/// decoded frame to `sink`.
///
/// Only `session.read` reaches the cloud's copy. `session.digest` answers from what this
/// computer holds: on a new computer that is an empty stream, though the cloud has the chat.
/// So the page read says where the stream ends, and the digest is compared where this
/// computer has one for the same end. A stream without a byte is refused: it must never
/// pass for a chat without messages.
async fn read_backup<T: Transport + ?Sized>(
    door: &Door<T>,
    container: &str,
    mut sink: impl FnMut(Frame) -> Result<(), String>,
) -> Result<(), Outcome> {
    let local = stream_digest(door, container).await?;
    let mut state = Some(hash::State::default());
    let mut at = 0;
    if local.end > 0 {
        at = local.floor;
        state = hash::from_midstate(&local.midstate, local.floor).ok();
    }
    let mut decoder = Decoder::new(at);
    let mut end = None;
    let mut read = false;
    let end = loop {
        let page = match door.read(container, at, PAYLOAD_CAP as u64).await {
            Ok(page) => page,
            Err(error) if error.code == "below_floor" && !read => {
                let Some(floor) = error.detail_u64("floor").filter(|floor| *floor > at) else {
                    return Err(Outcome::refused("session.read", error));
                };
                at = floor;
                state = None;
                decoder = Decoder::new(at);
                continue;
            }
            Err(error) => return Err(Outcome::refused("session.read", error)),
        };
        if *end.get_or_insert(page.stream_end) != page.stream_end {
            return Err(Outcome::Retry(DoorError::new(
                "unavailable",
                "the stream changed while it was read back",
            )));
        }
        read |= !page.bytes.is_empty();
        let frames = decoder
            .feed(&page.bytes)
            .map_err(|error| Outcome::stop(error.code(), error.to_string()))?;
        for frame in frames {
            sink(frame).map_err(|why| Outcome::stop("agent_stream_replay_refused", why))?;
        }
        if let Some(state) = &mut state {
            state.update(&page.bytes);
        }
        at = page.end_offset;
        if at >= page.stream_end {
            break page.stream_end;
        }
        tokio::task::yield_now().await;
    };
    if !read {
        return Err(if end > 0 {
            Outcome::stop(DISCARDED, "the backup of this chat was deleted")
        } else {
            Outcome::stop(EMPTY, "the backup gives no byte of this chat")
        });
    }
    decoder
        .finish()
        .map_err(|error| Outcome::stop(error.code(), error.to_string()))?;
    let Some(state) = state else { return Ok(()) };
    match door.digest(container, Some(at)).await {
        Ok(digest) if digest.digest != state.hex() => Err(Outcome::stop(
            "agent_stream_read_digest_mismatch",
            format!("the bytes read through {at} don't match Engram's digest"),
        )),
        // This computer's part of the stream ends elsewhere, so it has nothing to compare.
        _ => Ok(()),
    }
}

/// A stream that gives nothing. It can be one that this computer can't read now.
const EMPTY: &str = "agent_stream_empty";
/// A stream that held something and was emptied for good.
const DISCARDED: &str = "agent_stream_discarded";

/// What a stream's frames rebuild.
#[derive(Debug, Default)]
pub struct Replay {
    pub header: Option<Value>,
    /// Pi or Claude Code: the session file's bytes.
    pub file: Vec<u8>,
    /// OpenCode 2: the session's info, as last sent.
    pub info: Option<Vec<u8>>,
    /// OpenCode 2: each record's newest payload, in the order the stream first put it.
    pub records: Vec<(String, Vec<u8>)>,
    index: HashMap<String, usize>,
    /// OpenCode 2: blob hashes the stream holds.
    pub blobs: BTreeSet<String>,
    /// Where the last snapshot frame started, if the stream holds one.
    pub snapshot_at: Option<u64>,
    /// OpenCode 2: the newest server version that the stream says wrote it.
    version: Option<String>,
    /// OpenCode 2: a stream offset, and the records that the stream held up to it, once a
    /// frame behind it was applied.
    counted: Option<(u64, Option<Vec<String>>)>,
}

impl Replay {
    pub fn apply(&mut self, frame: Frame) -> Result<(), String> {
        if let Some((end, held @ None)) = &mut self.counted {
            if frame.start >= *end {
                *held = Some(self.records.iter().map(|(id, _)| id.clone()).collect());
            }
        }
        match frame.kind {
            Kind::Header => {
                let header: Value = serde_json::from_slice(&frame.payload)
                    .map_err(|error| format!("header frame: {error}"))?;
                if let Some(version) = header["host_version"].as_str() {
                    self.wrote(version.to_owned());
                }
                self.header = Some(header);
            }
            Kind::SessionInfo => self.info = Some(frame.payload),
            Kind::RecordPut => {
                let id = put_id(&frame)?;
                self.put(id, frame.payload);
            }
            Kind::RecordRemove => {
                if let Some(version) = version::noted(&frame.payload) {
                    self.wrote(version);
                }
                let gone: BTreeSet<String> = removed_ids(&frame)?.into_iter().collect();
                self.records.retain(|(id, _)| !gone.contains(id));
                self.reindex();
            }
            Kind::Blob => {
                self.blobs.insert(blob_hash(&frame)?);
            }
            Kind::RecordSnapshot => {
                let snapshot = snapshot(&frame)?;
                self.info = Some(snapshot.info.get().as_bytes().to_vec());
                self.records.clear();
                self.index.clear();
                self.blobs.clear();
                for message in snapshot.messages {
                    let id = serde_json::from_str::<RecordId>(message.get())
                        .map_err(|error| format!("record_snapshot message: {error}"))?
                        .id;
                    self.put(id, message.get().as_bytes().to_vec());
                }
                self.snapshot_at = Some(frame.start);
            }
            Kind::FileAppend | Kind::FileSnapshot => {
                if frame.kind == Kind::FileSnapshot {
                    self.snapshot_at = Some(frame.start);
                }
                super::files::replay(&mut self.file, frame.kind, &frame.payload);
            }
            // A move's runner rows travel with a move, never into the harness data.
            Kind::RunnerState => {}
        }
        Ok(())
    }

    fn wrote(&mut self, version: String) {
        self.version = Some(version::newest(self.version.take(), version));
    }

    fn put(&mut self, id: String, payload: Vec<u8>) {
        match self.index.get(&id) {
            Some(&at) => self.records[at].1 = payload,
            None => {
                self.index.insert(id.clone(), self.records.len());
                self.records.push((id, payload));
            }
        }
    }

    fn reindex(&mut self) {
        self.index = self
            .records
            .iter()
            .enumerate()
            .map(|(at, (id, _))| (id.clone(), at))
            .collect();
    }
}

#[derive(serde::Deserialize)]
struct RecordId {
    id: String,
}

fn put_id(frame: &Frame) -> Result<String, String> {
    serde_json::from_slice::<RecordId>(&frame.payload)
        .map(|record| record.id)
        .map_err(|error| format!("record_put frame at {}: {error}", frame.start))
}

fn removed_ids(frame: &Frame) -> Result<Vec<String>, String> {
    #[derive(serde::Deserialize)]
    struct Ids {
        ids: Vec<String>,
    }
    serde_json::from_slice::<Ids>(&frame.payload)
        .map(|removed| removed.ids)
        .map_err(|error| format!("record_remove frame at {}: {error}", frame.start))
}

fn blob_hash(frame: &Frame) -> Result<String, String> {
    blob(frame).map(|(hash, _)| hash)
}

/// A `blob` frame's hash, and the file it names if it belongs to a chat kept in a database.
fn blob(frame: &Frame) -> Result<(String, Option<String>), String> {
    #[derive(serde::Deserialize)]
    struct Blob {
        hash: String,
        #[serde(default)]
        name: Option<String>,
    }
    serde_json::from_slice::<Blob>(&frame.payload)
        .map(|blob| (blob.hash, blob.name))
        .map_err(|error| format!("blob frame at {}: {error}", frame.start))
}

#[derive(serde::Deserialize)]
struct Snapshot<'a> {
    #[serde(borrow)]
    info: &'a serde_json::value::RawValue,
    #[serde(borrow)]
    messages: Vec<&'a serde_json::value::RawValue>,
}

fn snapshot(frame: &Frame) -> Result<Snapshot<'_>, String> {
    serde_json::from_slice(&frame.payload)
        .map_err(|error| format!("record_snapshot frame at {}: {error}", frame.start))
}

/// Check a cursor against Engram: `Done` when Engram's end and digest are ours, `Rewound`
/// when Engram lost bytes past an end this stream recorded and holds that end's digest,
/// and `Reread` for anything else: the stream must then be read back.
pub(crate) async fn verify<T: Transport + ?Sized>(
    writer: &Writer<T>,
    cursor: &mut Cursor,
) -> Outcome {
    let offsets = match writer.door.offsets(&cursor.container).await {
        Ok(offsets) => offsets,
        Err(error) => return Outcome::refused("session.offsets", error),
    };
    let durable = offsets.durable_offset;
    if durable > cursor.end {
        return Outcome::Reread;
    }
    if durable < cursor.end {
        if !cursor.unconfirmed.iter().any(|entry| entry.end == durable) {
            return Outcome::Reread;
        }
        return match writer.rewind(cursor, durable).await {
            Outcome::Stop { code, .. } if code == "agent_stream_digest_mismatch" => Outcome::Reread,
            other => other,
        };
    }
    if cursor.end == 0 {
        return Outcome::Done;
    }
    let theirs = match writer
        .door
        .digest(&cursor.container, Some(cursor.end))
        .await
    {
        Ok(digest) => digest.digest,
        Err(error) => return Outcome::refused("session.digest", error),
    };
    match hash::load(&cursor.hash) {
        Ok(ours) if ours.hex() == theirs => writer.poll(cursor).await,
        _ => Outcome::Reread,
    }
}

/// Only what the producer needs to resume: a file hash and window, or the active record
/// versions and their metadata. Recovery doesn't need to retain the frame payloads.
#[derive(Default)]
struct CursorReplay {
    file: hash::State,
    window: Vec<u8>,
    puts: HashMap<String, Put>,
    info: Option<String>,
    blobs: BTreeSet<String>,
    files: BTreeMap<String, String>,
    snapshot_at: u64,
}

impl CursorReplay {
    fn seed(
        cursors: &Cursors,
        cursor: &Cursor,
        source: &Source,
    ) -> Result<Option<Self>, crate::Error> {
        match (&cursor.position, source) {
            (
                Position::File {
                    offset,
                    prefix,
                    window,
                },
                Source::File { path },
            ) => {
                let Ok(file) = hash::load(prefix) else {
                    return Ok(None);
                };
                let tail = || -> std::io::Result<Vec<u8>> {
                    let start = offset.saturating_sub(WINDOW);
                    let mut tail = vec![0; (offset - start) as usize];
                    if !tail.is_empty() {
                        let mut local = std::fs::File::open(path)?;
                        local.seek(SeekFrom::Start(start))?;
                        local.read_exact(&mut tail)?;
                    }
                    Ok(tail)
                };
                Ok(tail()
                    .ok()
                    .filter(|tail| file.len() == *offset && hash::digest_hex(tail) == *window)
                    .map(|window| Self {
                        file,
                        window,
                        ..Self::default()
                    }))
            }
            (
                Position::Records {
                    count,
                    info,
                    since_snapshot,
                    blobs,
                    ..
                },
                Source::Records { .. },
            ) => {
                let puts = cursors.active_puts(&cursor.session_ref)?;
                Ok((puts.len() as u64 == *count).then(|| Self {
                    puts,
                    info: info.clone(),
                    blobs: blobs.clone(),
                    snapshot_at: cursor.end.saturating_sub(*since_snapshot),
                    ..Self::default()
                }))
            }
            (
                Position::Journal {
                    count,
                    info,
                    since_snapshot,
                    files,
                    ..
                },
                Source::Journal { .. },
            ) => {
                let puts = cursors.active_puts(&cursor.session_ref)?;
                Ok((puts.len() as u64 == *count).then(|| Self {
                    puts,
                    info: info.clone(),
                    files: files.clone(),
                    snapshot_at: cursor.end.saturating_sub(*since_snapshot),
                    ..Self::default()
                }))
            }
            _ => Ok(None),
        }
    }

    fn apply(&mut self, frame: Frame) -> Result<(), String> {
        match frame.kind {
            Kind::Header => {
                serde_json::from_slice::<Value>(&frame.payload)
                    .map_err(|error| format!("header frame: {error}"))?;
            }
            Kind::SessionInfo => self.info = Some(hash::digest_hex(&frame.payload)),
            Kind::RecordPut => self.put(put_id(&frame)?, &frame.payload),
            Kind::RecordRemove => {
                for id in removed_ids(&frame)? {
                    self.puts.remove(&id);
                }
            }
            Kind::Blob => match blob(&frame)? {
                (hash, Some(name)) => {
                    self.files.insert(name, hash);
                }
                (hash, None) => {
                    self.blobs.insert(hash);
                }
            },
            Kind::RecordSnapshot => {
                let snapshot = snapshot(&frame)?;
                self.info = Some(hash::digest_hex(snapshot.info.get().as_bytes()));
                self.puts.clear();
                self.blobs.clear();
                self.snapshot_at = frame.start;
                for message in snapshot.messages {
                    let id = serde_json::from_str::<RecordId>(message.get())
                        .map_err(|error| format!("record_snapshot message: {error}"))?
                        .id;
                    self.put(id, message.get().as_bytes());
                }
            }
            Kind::FileAppend | Kind::FileSnapshot => {
                if frame.kind == Kind::FileSnapshot {
                    self.file = hash::State::default();
                    self.window.clear();
                    self.snapshot_at = frame.start;
                }
                self.file.update(&frame.payload);
                let tail = &frame.payload[frame.payload.len().saturating_sub(WINDOW as usize)..];
                let drop = (self.window.len() + tail.len()).saturating_sub(WINDOW as usize);
                self.window.drain(..drop);
                self.window.extend_from_slice(tail);
            }
            Kind::RunnerState => {}
        }
        Ok(())
    }

    fn put(&mut self, id: String, payload: &[u8]) {
        let put = Put {
            id: id.clone(),
            bytes: payload.len() as u64,
            digest: hash::digest_hex(payload),
        };
        self.puts.insert(id, put);
    }
}

/// In-memory recovery progress. Until the pinned digest matches, none of it reaches the cursor.
pub(super) struct Recovery {
    read: FrameRead,
    replay: CursorReplay,
    mode: &'static str,
    started: Instant,
}

impl Recovery {
    async fn start<T: Transport + ?Sized>(
        writer: &Writer<T>,
        cursor: &Cursor,
        source: &Source,
    ) -> Result<Self, Outcome> {
        let started = Instant::now();
        let digest = stream_digest(&writer.door, &cursor.container).await?;
        let boundary =
            digest.end > cursor.end && digest.floor <= cursor.end && cursor.partial.is_none();
        let saved = if boundary {
            hash::load(&cursor.hash)
                .ok()
                .filter(|state| state.len() == cursor.end)
        } else {
            None
        };
        if let Some(state) = saved {
            let (cursors, cursor, source) =
                (writer.cursors.clone(), cursor.clone(), source.clone());
            let seed =
                tokio::task::spawn_blocking(move || CursorReplay::seed(&cursors, &cursor, &source))
                    .await
                    .map_err(recovery_unavailable)?
                    .map_err(recovery_unavailable)?;
            if let Some(replay) = seed {
                return Ok(Self {
                    read: FrameRead::at(digest, state),
                    replay,
                    mode: "forward",
                    started,
                });
            }
        }
        let replay = CursorReplay {
            snapshot_at: digest.floor,
            ..CursorReplay::default()
        };
        Ok(Self {
            read: FrameRead::from_floor(digest)?,
            replay,
            mode: "full",
            started,
        })
    }

    fn log(&self, cursor: &Cursor, outcome: &Outcome) {
        tracing::info!(target: "agent_streams", session = %cursor.session_ref, mode = self.mode,
            from = self.read.start, to = self.read.digest.end, pages = self.read.pages,
            elapsed_ms = self.started.elapsed().as_millis() as u64,
            stop_code = match outcome { Outcome::Stop { code, .. } => code.as_str(), _ => "" },
            "stream read-back recovery finished");
    }
}

fn recovery_unavailable(error: impl std::fmt::Display) -> Outcome {
    Outcome::Retry(DoorError::new("unavailable", error.to_string()))
}

/// Stand the cursor at Engram's verified end, retaining progress on a retryable refusal.
pub(super) async fn reread<T: Transport + ?Sized>(
    writer: &Writer<T>,
    cursor: &mut Cursor,
    source: &Source,
    recovery: &mut Option<Box<Recovery>>,
) -> Outcome {
    let offsets = match writer.door.offsets(&cursor.container).await {
        Ok(offsets) => offsets,
        Err(error) => {
            let outcome = Outcome::refused("session.offsets", error);
            if matches!(outcome, Outcome::Stop { .. }) {
                if let Some(progress) = recovery.take() {
                    progress.log(cursor, &outcome);
                }
            }
            return outcome;
        }
    };
    if recovery
        .as_ref()
        .is_some_and(|progress| offsets.durable_offset < progress.read.digest.end)
    {
        // A lost suffix invalidates the target digest, not a page timeout.
        *recovery = None;
    }
    if recovery.is_none() {
        match Recovery::start(writer, cursor, source).await {
            Ok(progress) => *recovery = Some(Box::new(progress)),
            Err(outcome) => return outcome,
        }
    }
    let progress = recovery.as_mut().expect("recovery initialized");
    let outcome = match progress
        .read
        .read(&writer.door, &cursor.container, |frame| {
            progress.replay.apply(frame)
        })
        .await
    {
        Ok(()) => finish_recovery(writer, cursor, source, progress, offsets.covered()).await,
        Err(outcome) => outcome,
    };
    if !matches!(outcome, Outcome::Retry(_)) {
        progress.log(cursor, &outcome);
        *recovery = None;
    }
    outcome
}

async fn finish_recovery<T: Transport + ?Sized>(
    writer: &Writer<T>,
    cursor: &mut Cursor,
    source: &Source,
    progress: &Recovery,
    covered: u64,
) -> Outcome {
    let Recovery { read, replay, .. } = progress;
    let end = read.digest.end;
    let (position, puts) = match source {
        Source::File { .. } => (
            Position::File {
                offset: replay.file.len(),
                prefix: hash::save(&replay.file),
                window: hash::digest_hex(&replay.window),
            },
            Vec::new(),
        ),
        Source::Records {
            database, native, ..
        } => {
            let puts: Vec<Put> = replay.puts.values().cloned().collect();
            let digests: HashMap<String, String> = puts
                .iter()
                .map(|put| (put.id.clone(), put.digest.clone()))
                .collect();
            let (database, native) = (database.clone(), native.clone());
            let (seq, time_updated) =
                tokio::task::spawn_blocking(move || held_prefix(&database, &native, &digests))
                    .await
                    .unwrap_or((i64::MIN, i64::MIN));
            (
                Position::Records {
                    seq,
                    time_updated,
                    count: puts.len() as u64,
                    info: replay.info.clone(),
                    since_snapshot: end - replay.snapshot_at,
                    blobs: replay.blobs.clone(),
                },
                puts,
            )
        }
        // Without its keys the position sends the producer through every row again. It
        // compares each with the record ids, and sends what differs.
        Source::Journal { .. } => {
            let puts: Vec<Put> = replay.puts.values().cloned().collect();
            (
                Position::Journal {
                    keys: BTreeMap::new(),
                    count: puts.len() as u64,
                    info: replay.info.clone(),
                    since_snapshot: end - replay.snapshot_at,
                    files: replay.files.clone(),
                },
                puts,
            )
        }
    };
    let partial =
        match recover_partial(source, &position, cursor.partial.as_ref(), &read.decoder).await {
            Ok(partial) => partial,
            Err(outcome) => return outcome,
        };
    let mut next = cursor.clone();
    next.end = end;
    next.hash = hash::save(&read.state);
    next.position = position.clone();
    next.unconfirmed = vec![Unconfirmed {
        end: read.decoder.offset(),
        hash: hash::save(&read.boundary_state),
        position,
    }];
    next.cloud = covered.min(end);
    next.forget_uncovered_fill();
    next.partial = partial;
    next.retention = None;
    if let Err(error) = writer.cursors.reset(&next, &puts) {
        return Outcome::Retry(DoorError::new(
            "unavailable",
            format!("cursor write failed: {error}"),
        ));
    }
    *cursor = next;
    Outcome::Done
}

async fn recover_partial(
    source: &Source,
    position: &Position,
    known: Option<&Partial>,
    decoder: &Decoder,
) -> Result<Option<Partial>, Outcome> {
    let Err(truncated) = decoder.finish() else {
        return Ok(None);
    };
    let Source::File { path } = source else {
        return Err(Outcome::stop(truncated.code(), truncated.to_string()));
    };
    if decoder.tail().len() < frame::HEADER_LEN {
        return Err(Outcome::stop(truncated.code(), truncated.to_string()));
    }
    let start = decoder.offset();
    let (kind, len) = frame::parse_header(decoder.tail(), start)
        .map_err(|error| Outcome::stop(error.code(), error.to_string()))?;
    if !matches!(kind, Kind::FileAppend | Kind::FileSnapshot) {
        return Err(Outcome::stop(truncated.code(), truncated.to_string()));
    }
    let path = path.clone();
    let position = position.clone();
    let admitted = decoder.tail()[frame::HEADER_LEN..].to_vec();
    let partial = tokio::task::spawn_blocking(move || {
        super::files::recover_partial(&path, &position, start, kind, len, &admitted)
    })
    .await
    .map_err(|error| Outcome::Retry(DoorError::new("unavailable", error.to_string())))?;
    let partial = partial.and_then(|partial| {
        if known.is_some_and(|known| known.start == start && known != &partial) {
            Err(super::files::partial_changed(start))
        } else {
            Ok(partial)
        }
    });
    match partial {
        Ok(partial) => Ok(Some(partial)),
        Err(SourceError::Busy(why)) => Err(Outcome::Retry(DoorError::new("unavailable", why))),
        Err(SourceError::Unsupported { code, message }) => Err(Outcome::stop(code, message)),
        Err(SourceError::MoveFileMissing) => unreachable!("partial recovery does not cover moves"),
    }
}

/// Recover the sizes and digests of the versions held at a verified rewind end.
pub(crate) async fn rewind_index<T: Transport + ?Sized>(
    door: &Door<T>,
    cursor: &Cursor,
    digest: &str,
) -> Result<Vec<Put>, Outcome> {
    let mut replay = CursorReplay::default();
    let read = read_stream(door, &cursor.container, |frame| replay.apply(frame)).await?;
    if read.end != cursor.end || read.state.hex() != digest {
        return Err(Outcome::Retry(DoorError::new(
            "unavailable",
            "Engram's end changed while rebuilding the record index",
        )));
    }
    Ok(replay.puts.into_values().collect())
}

/// The `(seq, time_updated)` cursor of the longest run of the session's rows, in `seq`
/// order, whose payloads the stream holds as they are now. Rows past it are sent again.
fn held_prefix(
    database: &std::path::Path,
    native: &str,
    digests: &HashMap<String, String>,
) -> (i64, i64) {
    let read = || -> Result<(i64, i64), crate::Error> {
        let reader = crate::host_db::open_readonly(database)?;
        reader.read(|conn| {
            let mut statement = conn.prepare(
                "SELECT id, type, seq, time_updated, data FROM session_message
                 WHERE session_id = ?1 ORDER BY seq",
            )?;
            let mut rows = statement.query([native])?;
            let (mut seq, mut time_updated) = (i64::MIN, i64::MIN);
            while let Some(row) = rows.next()? {
                let (id, kind, at, updated, data): (String, String, i64, i64, String) = (
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                );
                let payload = super::records::record(&id, &kind, &data);
                if digests.get(&id) != Some(&hash::digest_hex(&payload)) {
                    break;
                }
                seq = at;
                time_updated = time_updated.max(updated);
            }
            Ok((seq, time_updated))
        })
    };
    read().unwrap_or((i64::MIN, i64::MIN))
}

/// The OpenCode 2 server a restore imports into.
#[async_trait::async_trait]
pub trait ImportHost: Send + Sync {
    /// Whether the server whose state folder is `server` holds session `native`; `Err` when
    /// it can't answer.
    async fn holds(&self, server: &str, native: &str) -> Result<bool, String>;
    /// The version of the server whose state folder is `server`.
    async fn version(&self, server: &str) -> Result<String, String>;
    /// `POST /api/experimental/session/import` with `body`, the request's JSON text, to
    /// the server whose state folder is `server`; the reply's `data`.
    async fn import(&self, server: &str, body: Vec<u8>) -> Result<Value, String>;
    fn supports_import_file(&self) -> bool {
        false
    }
    async fn import_file(
        &self,
        _server: &str,
        _body: std::fs::File,
        _len: u64,
    ) -> Result<Value, String> {
        Err("this server cannot import a staged session".into())
    }
    /// Start the server whose state folder is `server`, unless it runs.
    async fn start(&self, server: &str) -> Result<(), String>;
    /// Delete session `native`.
    async fn remove(&self, server: &str, native: &str) -> Result<(), String>;
    /// The folder that session `native` works in, `None` when the server doesn't say.
    async fn folder(&self, _server: &str, _native: &str) -> Result<Option<String>, String> {
        Ok(None)
    }
}

/// Why messages that the stream holds can't be read back from the server's database after an
/// import, `None` when all of them can.
fn lacking(
    database: &std::path::Path,
    native: &str,
    records: &[(String, Vec<u8>)],
) -> Result<Option<String>, crate::Error> {
    let reader = crate::host_db::open_readonly(database)?;
    let held: BTreeSet<String> = reader.read(|conn| {
        let mut statement =
            conn.prepare("SELECT id, data FROM session_message WHERE session_id=?1")?;
        let mut rows = statement.query([native])?;
        let mut held = BTreeSet::new();
        while let Some(row) = rows.next()? {
            let data: String = row.get(1)?;
            if serde_json::from_str::<serde::de::IgnoredAny>(&data).is_ok() {
                held.insert(row.get(0)?);
            }
        }
        Ok(held)
    })?;
    let missing = records.iter().filter(|(id, _)| !held.contains(id)).count();
    Ok((missing > 0).then(|| {
        format!(
            "{missing} of {} messages can't be read back after the import",
            records.len()
        )
    }))
}

/// Another native chat still owns one of the ids that this import would write.
fn import_collision(
    database: &std::path::Path,
    native: &str,
    records: &[(String, Vec<u8>)],
) -> Result<bool, crate::Error> {
    let ids = serde_json::to_string(&records.iter().map(|(id, _)| id).collect::<Vec<_>>())?;
    crate::host_db::open_readonly(database)?.read(|conn| {
        Ok(conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM session_message
                            WHERE session_id<>?1 AND id IN (SELECT value FROM json_each(?2)))",
            rusqlite::params![native, ids],
            |row| row.get(0),
        )?)
    })
}

/// The newest sequence number that the server's database gives one of the messages `ids`.
fn newest_seq(
    database: &std::path::Path,
    native: &str,
    ids: &[String],
) -> Result<Option<u64>, crate::Error> {
    let ids = serde_json::to_string(ids)?;
    crate::host_db::open_readonly(database)?.read(|conn| {
        let seq: Option<i64> = conn.query_row(
            "SELECT MAX(seq) FROM session_message
             WHERE session_id=?1 AND id IN (SELECT value FROM json_each(?2))",
            [native, &ids],
            |row| row.get(0),
        )?;
        Ok(seq.map(|seq| seq.max(0) as u64))
    })
}

/// `agent_streams.restore`: rebuild the harness data of streamed sessions whose data is
/// missing, by replaying their streams. A dry run lists what would be rebuilt; a session
/// whose harness data is present is left alone and said so.
pub struct Restorer {
    pub door: Door<dyn Transport>,
    pub cursors: Arc<Cursors>,
    pub move_cursors: Option<Arc<Cursors>>,
    pub heads: Arc<dyn RestoreHeads>,
    pub opencode2: Option<Arc<dyn ImportHost>>,
    /// The host that keeps each chat in a database of its own.
    pub journals: Option<Arc<dyn super::journal::ChatFolders>>,
    /// Who says where an agent's chat lives, once the task that brings chats back has started.
    pub residence: OnceLock<Arc<dyn super::bring_back::Residence>>,
}

/// Where each streamed session's harness data belongs, from the runner's records.
#[async_trait::async_trait]
pub trait RestoreHeads: Send + Sync {
    fn head(&self, session_ref: &str) -> Option<super::producer::Head>;

    fn begin_restore(
        &self,
        _session_ref: &str,
    ) -> Result<Option<crate::agent_data::freeze::Activity>, (String, String)> {
        Ok(None)
    }

    /// The record of a session that waits for its data after a restore of the store.
    fn waiting(
        &self,
        _session_ref: &str,
    ) -> Result<Option<crate::runner::SessionRecord>, (String, String)> {
        Ok(None)
    }

    fn held_files(&self, _session_ref: &str) -> Result<bool, crate::Error> {
        Ok(false)
    }

    /// Whether an earlier import of the session was started and never found whole.
    fn importing(&self, _session_ref: &str) -> Result<bool, crate::Error> {
        Ok(false)
    }

    /// An import of the session starts now.
    fn begin_import(&self, _session_ref: &str) -> Result<(), crate::Error> {
        Ok(())
    }

    /// Record the path observed absent before publishing any restored data there.
    fn record_fetch(&self, _head: &super::producer::Head) -> Result<(), crate::Error> {
        Ok(())
    }

    /// The session's harness data are there.
    fn restored(&self, _session_ref: &str) -> Result<(), crate::Error> {
        Ok(())
    }

    /// Give a chat that waits for its data its places on this computer. Any other chat's data
    /// belong where its record says.
    async fn place(&self, _session_ref: &str) -> Result<Placed, (String, String)> {
        Ok(Placed::Here)
    }

    /// Take in what the data of a chat that waited for them hold beyond the runner's index.
    async fn settle(&self, _session_ref: &str) -> Result<(), (String, String)> {
        Ok(())
    }

    /// Make the data of a chat, about to be written, name the folder it works in.
    fn fit_to_folder(&self, _session_ref: &str, _data: &mut Vec<u8>) {}

    /// Up to which stream offset the usage of conversation `native` was counted on the
    /// computer that a move brought the chat from, for a server whose usage is read by
    /// sequence numbers.
    fn counted_end(&self, _session_ref: &str, _native: &str) -> Result<Option<u64>, crate::Error> {
        Ok(None)
    }

    /// The last message counted there has the sequence number `seq` now.
    fn recount(&self, _session_ref: &str, _seq: u64) -> Result<(), crate::Error> {
        Ok(())
    }
}

pub struct RunnerRecords(pub Weak<crate::runner::Runner>);

#[async_trait::async_trait]
impl RestoreHeads for RunnerRecords {
    fn record_fetch(&self, head: &super::producer::Head) -> Result<(), crate::Error> {
        let runner = self
            .0
            .upgrade()
            .ok_or("the runner stopped before the fetch")?;
        let root = runner.move_root().ok();
        let at = runner.now();
        runner
            .db()
            .with_conn_fenced(|tx| super::fetched::record(tx, root, head, at))?;
        Ok(())
    }

    fn held_files(&self, session_ref: &str) -> Result<bool, crate::Error> {
        let Some(runner) = self.0.upgrade() else {
            return Ok(false);
        };
        Ok(runner
            .db()
            .with_read(|conn| super::bring_back::held_files_since(conn, session_ref))?
            .is_some())
    }

    async fn place(&self, session_ref: &str) -> Result<Placed, (String, String)> {
        match self.0.upgrade() {
            Some(runner) if runner.is_returning(session_ref) => {
                runner.place_returning(session_ref).await
            }
            _ => Ok(Placed::Here),
        }
    }

    fn waiting(
        &self,
        session_ref: &str,
    ) -> Result<Option<crate::runner::SessionRecord>, (String, String)> {
        match self.0.upgrade() {
            Some(runner) if runner.is_returning(session_ref) => runner
                .session(session_ref)
                .map_err(|refusal| (refusal.code, refusal.message)),
            _ => Ok(None),
        }
    }

    async fn settle(&self, session_ref: &str) -> Result<(), (String, String)> {
        self.can_settle(session_ref)?;
        match self.0.upgrade() {
            Some(runner) if runner.is_returning(session_ref) => {
                runner.settle_return(session_ref).await
            }
            _ => Ok(()),
        }
    }

    fn fit_to_folder(&self, session_ref: &str, data: &mut Vec<u8>) {
        if let Some(runner) = self.0.upgrade() {
            if runner.is_returning(session_ref) {
                runner.fit_to_folder(session_ref, data);
            }
        }
    }

    fn counted_end(&self, session_ref: &str, native: &str) -> Result<Option<u64>, crate::Error> {
        let Some(runner) = self.0.upgrade() else {
            return Ok(None);
        };
        let find = |conn: &rusqlite::Connection| {
            crate::agent_data::receive::counted_end(conn, session_ref, native)
        };
        Ok(runner.db().with_read(find)?)
    }

    fn recount(&self, session_ref: &str, seq: u64) -> Result<(), crate::Error> {
        if let Some(runner) = self.0.upgrade() {
            runner
                .db()
                .with_conn_fenced(|tx| crate::agent_data::receive::recount(tx, session_ref, seq))?;
        }
        Ok(())
    }

    fn begin_restore(
        &self,
        session_ref: &str,
    ) -> Result<Option<crate::agent_data::freeze::Activity>, (String, String)> {
        let runner = self.0.upgrade().ok_or_else(|| {
            (
                "unavailable".into(),
                "the runner stopped before the restore".into(),
            )
        })?;
        let activity = runner
            .enter_return(session_ref)
            .map_err(|refusal| (refusal.code, refusal.message))?;
        // Check after entering: a residence check may have installed the hold while
        // the operator was asking whether the chat belongs here.
        self.can_settle(session_ref)?;
        Ok(Some(activity))
    }

    fn importing(&self, session_ref: &str) -> Result<bool, crate::Error> {
        match self.0.upgrade() {
            Some(runner) => super::bring_back::importing(runner.db(), session_ref),
            None => Ok(false),
        }
    }

    fn begin_import(&self, session_ref: &str) -> Result<(), crate::Error> {
        match self.0.upgrade() {
            Some(runner) => super::bring_back::begin_import(&runner, session_ref),
            None => Ok(()),
        }
    }

    fn restored(&self, session_ref: &str) -> Result<(), crate::Error> {
        match self.0.upgrade() {
            Some(runner) if runner.is_returning(session_ref) => {
                super::bring_back::finish(runner.db(), &runner, session_ref)
            }
            _ => Ok(()),
        }
    }

    fn head(&self, session_ref: &str) -> Option<super::producer::Head> {
        let runner = self.0.upgrade()?;
        let record = runner.session(session_ref).ok()??;
        let (source, native) = Source::of(record.content.as_ref()?)?;
        Some(super::producer::Head {
            session_ref: session_ref.to_owned(),
            harness: record.harness.clone(),
            native,
            source,
            project_root: record.project_root.clone(),
            last_activity: record.last_activity,
        })
    }
}

impl RunnerRecords {
    fn can_settle(&self, session: &str) -> Result<(), (String, String)> {
        let held = self
            .held_files(session)
            .map_err(|why| ("unavailable".into(), why.to_string()))?;
        if held {
            return Err(held_by_recovery());
        }
        Ok(())
    }
}

fn held_by_recovery() -> (String, String) {
    (
        "session_restoring".into(),
        "the background restore is checking the chat before replacing its local copy".into(),
    )
}

/// The code of a chat that waits until its folder on this computer is known.
pub(crate) const NEEDS_FOLDER: &str = "needs_folder";

/// Why a chat couldn't be brought back.
#[derive(Debug)]
pub(super) struct Refused {
    pub code: String,
    pub message: String,
    /// The backup gave nothing, and this computer knows of nothing that it should hold.
    pub nothing_backed_up: bool,
}

impl Refused {
    pub(super) fn new(code: &str, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            nothing_backed_up: false,
        }
    }
}

/// The operation's parameters.
#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestoreRequest {
    #[serde(default)]
    pub dry_run: bool,
    /// Restrict to these session references; every streamed session when absent.
    #[serde(default)]
    pub sessions: Option<Vec<String>>,
}

impl Restorer {
    pub fn new(
        store: Arc<cortexkit_store::SqliteStore>,
        door: Arc<dyn Transport>,
        runner: &Arc<crate::runner::Runner>,
        opencode2: Option<Arc<dyn ImportHost>>,
    ) -> Result<Self, crate::Error> {
        Ok(Self {
            door: Door::new(door),
            cursors: Arc::new(Cursors::for_naming(store, super::ContainerNaming::Legacy)?),
            move_cursors: None,
            heads: Arc::new(RunnerRecords(Arc::downgrade(runner))),
            opencode2,
            journals: None,
            residence: OnceLock::new(),
        })
    }

    pub fn with_journals(mut self, journals: Option<Arc<dyn super::journal::ChatFolders>>) -> Self {
        self.journals = journals;
        self
    }

    pub fn with_move_cursors(
        mut self,
        store: Arc<cortexkit_store::SqliteStore>,
    ) -> Result<Self, crate::Error> {
        self.move_cursors = Some(Arc::new(Cursors::for_naming(
            store,
            super::ContainerNaming::SessionRef,
        )?));
        Ok(self)
    }

    pub async fn run(&self, request: RestoreRequest) -> Result<Value, crate::Error> {
        let cursors = self.cursors.all()?;
        let cursors = if let Some(move_cursors) = &self.move_cursors {
            // A partial first fill cannot rebuild the complete history. Keep using the
            // legacy backup until the producer has recorded a complete replacement.
            let mut candidates: BTreeMap<_, _> = cursors
                .into_iter()
                .map(|cursor| (cursor.session_ref.clone(), cursor))
                .collect();
            for cursor in move_cursors.all()? {
                if cursor.first_fill_end.is_some() {
                    candidates.insert(cursor.session_ref.clone(), cursor);
                }
            }
            candidates.into_values().collect()
        } else {
            cursors
        };
        let named: Option<BTreeSet<String>> = request
            .sessions
            .map(|sessions| sessions.into_iter().collect());
        let mut sessions = Vec::new();
        if let Some(named) = &named {
            for missing in named
                .iter()
                .filter(|name| !cursors.iter().any(|cursor| &&cursor.session_ref == name))
            {
                sessions.push(json!({"session_ref": missing, "refused": {
                    "code": "agent_stream_unknown_session",
                    "message": "no stream is recorded for this session"}}));
            }
        }
        for cursor in cursors {
            if named
                .as_ref()
                .is_some_and(|named| !named.contains(&cursor.session_ref))
            {
                continue;
            }
            let entry = json!({
                "session_ref": cursor.session_ref,
                "harness": cursor.harness,
                "native_session": cursor.native_session,
                "stream_end": cursor.end,
            });
            let entry = match self.set_aside(&cursor.session_ref) {
                Some(aside) => with(entry, "set_aside", json!(aside)),
                None => entry,
            };
            let restored = if request.dry_run {
                self.one(&cursor, true).await
            } else {
                self.bring_one(&cursor).await
            };
            sessions.push(match restored {
                Ok(action) => with(entry, "action", json!(action)),
                Err((code, message)) => {
                    with(entry, "refused", json!({"code": code, "message": message}))
                }
            });
        }
        Ok(json!({"dry_run": request.dry_run, "sessions": sessions}))
    }

    /// Rebuild the data of the cursor's session as an operator asked for it, also if it waits
    /// for its data anyway. One that waits because its chat goes on elsewhere stays closed.
    async fn bring_one(&self, cursor: &Cursor) -> Result<&'static str, (String, String)> {
        let session = &cursor.session_ref;
        if self
            .heads
            .held_files(session)
            .map_err(|why| ("unavailable".into(), why.to_string()))?
        {
            return Err(held_by_recovery());
        }
        if let Some(record) = self.heads.waiting(session)? {
            super::bring_back::check_may_return(self, session, &record).await?;
        }
        let _still_here = self.heads.begin_restore(session)?;
        if let Placed::NoFolder(folder) = self.heads.place(session).await? {
            return Err((
                NEEDS_FOLDER.to_owned(),
                format!("the chat's folder isn't chosen on this computer yet; it was {folder}"),
            ));
        }
        let action = self.one(cursor, false).await?;
        self.heads.settle(session).await?;
        self.heads
            .restored(session)
            .map_err(|error| ("unavailable".to_owned(), error.to_string()))?;
        Ok(action)
    }

    /// Give the waiting chat its places on this computer ([`RestoreHeads::place`]).
    pub(super) async fn place(&self, session_ref: &str) -> Result<Placed, Refused> {
        let placed = self.heads.place(session_ref).await;
        placed.map_err(|(code, message)| Refused::new(&code, message))
    }

    /// The chat's data are there: take in what they hold beyond the runner's index
    /// ([`RestoreHeads::settle`]). They are read through the server they lie on, if any.
    pub(super) async fn settle(&self, session_ref: &str) -> Result<(), Refused> {
        let refuse = |(code, message): (String, String)| Refused::new(&code, message);
        self.start_server(&self.stream_head(session_ref)?)
            .await
            .map_err(refuse)?;
        self.heads.settle(session_ref).await.map_err(refuse)
    }

    /// Start the server that the chat's data belong on, if they belong on one.
    async fn start_server(&self, head: &super::producer::Head) -> Result<(), (String, String)> {
        let Source::Records { server, .. } = &head.source else {
            return Ok(());
        };
        self.import_host()?
            .start(server)
            .await
            .map_err(|why| ("opencode2_unavailable".to_owned(), why))
    }

    /// The streams that may hold one chat, the best one first, also when this computer has no
    /// cursor for any. The store can be older than the cloud: a legacy stream that it still
    /// prefers may have been replaced and discarded since.
    pub(super) fn streams(&self, session_ref: &str) -> Result<Vec<Cursor>, Refused> {
        let unavailable = |error: crate::Error| Refused::new("unavailable", error.to_string());
        let named = match &self.move_cursors {
            Some(cursors) => cursors.load(session_ref).map_err(unavailable)?,
            None => None,
        };
        let named = match named {
            Some(cursor) if cursor.first_fill_end.is_some() => return Ok(vec![cursor]),
            Some(cursor) => cursor,
            None => {
                let head = self.stream_head(session_ref)?;
                let container = super::producer::move_container(session_ref);
                Cursor::first(&head, container, version::UNKNOWN.into())
            }
        };
        let legacy = self.cursors.load(session_ref).map_err(unavailable)?;
        Ok(legacy.into_iter().chain([named]).collect())
    }

    fn stream_head(&self, session_ref: &str) -> Result<super::producer::Head, Refused> {
        self.heads.head(session_ref).ok_or_else(|| {
            Refused::new(
                "agent_stream_no_session_record",
                "the runner holds no record of where this session's data lives",
            )
        })
    }

    /// Bring one chat back from the first of its `streams` that holds something, as
    /// [`Self::run`] does it.
    pub(super) async fn bring_back(&self, streams: &[Cursor]) -> Result<(), Refused> {
        let mut nothing = Refused::new(EMPTY, "the chat has no stream");
        nothing.nothing_backed_up = true;
        for cursor in streams {
            match self.bring_back_from(cursor).await {
                Err(refused) if refused.nothing_backed_up => nothing = refused,
                done => return done,
            }
        }
        Err(nothing)
    }

    async fn bring_back_from(&self, cursor: &Cursor) -> Result<(), Refused> {
        self.start_server(&self.stream_head(&cursor.session_ref)?)
            .await
            .map_err(|(code, message)| Refused::new(&code, message))?;
        match self.one(cursor, false).await {
            Ok(_) => Ok(()),
            Err((code, message)) => Err(Refused {
                nothing_backed_up: code == DISCARDED || (code == EMPTY && cursor.end == 0),
                code,
                message,
            }),
        }
    }

    /// Earlier copies of the session's chat that a restore renamed. A restore never deletes
    /// one, and one can be all that is left of a chat when a restore was cut short.
    fn set_aside(&self, session_ref: &str) -> Option<Vec<std::path::PathBuf>> {
        let head = self.heads.head(session_ref)?;
        let Source::Journal { file, .. } = &head.source else {
            return None;
        };
        let folder = self.journals.as_ref()?.folder(file)?;
        Some(super::journal::write::set_aside(&folder)).filter(|found| !found.is_empty())
    }

    async fn one(&self, cursor: &Cursor, dry_run: bool) -> Result<&'static str, (String, String)> {
        let refuse = |code: &str, message: String| (code.to_owned(), message);
        let head = self.heads.head(&cursor.session_ref).ok_or_else(|| {
            refuse(
                "agent_stream_no_session_record",
                "the runner holds no record of where this session's data lives".into(),
            )
        })?;
        let present = match &head.source {
            Source::File { path } => path.exists(),
            Source::Records { native, server, .. } => self
                .import_host()?
                .holds(server, native)
                .await
                .map_err(|why| refuse("opencode2_unavailable", why))?,
            Source::Journal { file, .. } => {
                let steps = self.journal_host()?.steps();
                let newest = match &cursor.position {
                    Position::Journal { keys, .. } => keys.get(steps).cloned(),
                    _ => None,
                };
                let file = file.clone();
                blocking(move || {
                    super::journal::write::whole(&file, steps, newest.as_ref())
                        .map_err(|why| ("agent_stream_chat_unreadable".to_owned(), why))
                })
                .await?
            }
        };
        let unavailable = |error: crate::Error| refuse("unavailable", error.to_string());
        // Only an import can stop half way; a file or a database is put in its place whole.
        let half = present
            && matches!(head.source, Source::Records { .. })
            && self
                .heads
                .importing(&cursor.session_ref)
                .map_err(unavailable)?;
        if present && !half {
            return Ok("present");
        }
        if dry_run {
            return Ok("rebuild");
        }
        let _move_activity = self.heads.begin_restore(&cursor.session_ref)?;
        if let Source::Journal { file, native, .. } = &head.source {
            self.write_chat(cursor, file, native, &head).await?;
            tracing::info!(target: "agent_streams", session = %cursor.session_ref, container = %cursor.container, harness = %cursor.harness,
                "rebuilt a session's harness data from its stream");
            return Ok("rebuilt");
        }
        let mut replay = Replay::default();
        if let Source::Records { native, .. } = &head.source {
            let end = self
                .heads
                .counted_end(&cursor.session_ref, native)
                .map_err(unavailable)?;
            replay.counted = end.map(|end| (end, None));
        }
        read_backup(&self.door, &cursor.container, |frame| replay.apply(frame))
            .await
            .map_err(read_refusal)?;
        match &head.source {
            Source::Journal { .. } => unreachable!("written above"),
            Source::File { path } => {
                if replay.file.is_empty() {
                    return Err(refuse(EMPTY, "the backup holds no message of it".into()));
                }
                self.heads
                    .fit_to_folder(&cursor.session_ref, &mut replay.file);
                self.heads.record_fetch(&head).map_err(unavailable)?;
                write_journal(path, |file| std::io::Write::write_all(file, &replay.file))
                    .map_err(|error| refuse("agent_stream_write_failed", error.to_string()))?;
            }
            Source::Records {
                native,
                server,
                database,
            } => {
                let host = self.import_host()?;
                let records = std::mem::take(&mut replay.records);
                if !replay.blobs.is_empty() {
                    return Err(refuse(
                        "agent_stream_blob_restore_unsupported",
                        "the stream holds media by reference, which OpenCode's import doesn't take"
                            .into(),
                    ));
                }
                let streamed_version = replay
                    .version
                    .take()
                    .unwrap_or_else(|| cursor.host_version.clone());
                let version = host
                    .version(server)
                    .await
                    .map_err(|why| refuse("opencode2_unavailable", why))?;
                if !version::admits(&version, &streamed_version) {
                    return Err(refuse(
                        "agent_stream_host_version_differs",
                        format!("the stream was written by OpenCode {streamed_version}; this server is {version}"),
                    ));
                }
                let info = replay.info.as_deref().ok_or_else(|| {
                    refuse(
                        "agent_stream_no_session_info",
                        "the stream holds no session info".into(),
                    )
                })?;
                let check = |records: Vec<(String, Vec<u8>)>| {
                    let (database, native) = (database.clone(), native.clone());
                    blocking(move || {
                        let lacking = lacking(&database, &native, &records)
                            .map_err(|error| ("unavailable".to_owned(), error.to_string()))?;
                        Ok((lacking, records))
                    })
                };
                let take_back = || async {
                    host.remove(server, native)
                        .await
                        .map_err(|why| refuse("opencode2_unavailable", why))
                };
                // The import may number the messages otherwise than the old server did.
                let counted = replay.counted.take().map(|(_, held)| {
                    held.unwrap_or_else(|| records.iter().map(|(id, _)| id.clone()).collect())
                });
                let recount = || {
                    let (database, native) = (database.clone(), native.clone());
                    let counted = counted.clone().filter(|ids| !ids.is_empty());
                    async move {
                        let Some(ids) = counted else { return Ok(()) };
                        let seq = blocking(move || {
                            newest_seq(&database, &native, &ids)
                                .map_err(|error| ("unavailable".to_owned(), error.to_string()))
                        })
                        .await?;
                        match seq {
                            Some(seq) => self
                                .heads
                                .recount(&cursor.session_ref, seq)
                                .map_err(|error| ("unavailable".to_owned(), error.to_string())),
                            None => Ok(()),
                        }
                    }
                };
                let mut records = records;
                if half {
                    let (lacking, checked) = check(records).await?;
                    // The folder may have been chosen anew since that import began.
                    let folder = host
                        .folder(server, native)
                        .await
                        .map_err(|why| refuse("opencode2_unavailable", why))?;
                    let moved = folder.is_some_and(|folder| folder != head.project_root);
                    if lacking.is_none() && !moved {
                        recount().await?;
                        return Ok("rebuilt");
                    }
                    take_back().await?;
                    records = checked;
                }
                let body = import_body(info, &records, &head.project_root)
                    .map_err(|error| refuse("agent_stream_replay_refused", error.to_string()))?;
                // Two imports can retain the same source message ids under different session
                // ids. OpenCode can store only one such copy. Leave the local owner's chat
                // alone and retry when the owner has released it and cleanup has finished.
                let collision = {
                    let (database, native) = (database.clone(), native.clone());
                    blocking(move || {
                        let collision = import_collision(&database, &native, &records)
                            .map_err(|error| ("opencode2_unavailable".into(), error.to_string()))?;
                        Ok((collision, records))
                    })
                    .await?
                };
                let (collision, records) = collision;
                if collision {
                    return Err(refuse(
                        "opencode2_import_collision",
                        "another chat still holds messages from the same import".into(),
                    ));
                }
                self.heads
                    .begin_import(&cursor.session_ref)
                    .map_err(unavailable)?;
                if !present {
                    self.heads.record_fetch(&head).map_err(unavailable)?;
                }
                let imported = host
                    .import(server, body)
                    .await
                    .map_err(|why| refuse("opencode2_import_refused", why))?;
                if imported["id"].as_str() != Some(native.as_str()) {
                    return Err(refuse(
                        "opencode2_import_refused",
                        format!("the import answered {imported}"),
                    ));
                }
                if let (Some(why), _) = check(records).await? {
                    // Nobody may go on in half a chat.
                    take_back().await?;
                    return Err(refuse("agent_stream_import_incomplete", why));
                }
                recount().await?;
            }
        }
        tracing::info!(target: "agent_streams", session = %cursor.session_ref, container = %cursor.container, harness = %cursor.harness,
            "rebuilt a session's harness data from its stream");
        Ok("rebuilt")
    }

    /// Write a chat kept in a database back to the folder it had. The stream is taken apart
    /// on disk beside that folder, so the chat is never held in memory.
    async fn write_chat(
        &self,
        cursor: &Cursor,
        file: &std::path::Path,
        native: &str,
        head: &super::producer::Head,
    ) -> Result<(), (String, String)> {
        use super::journal::write;
        use crate::agent_data::receive::spool::{self, Records};
        let host = self.journal_host()?.clone();
        let refuse = |why: String| ("agent_stream_write_failed".to_owned(), why);
        let place = host
            .folder(file)
            .ok_or_else(|| refuse("the session's record names no chat folder".into()))?;
        host.idle(&place)
            .map_err(|why| ("agent_stream_chat_runs".to_owned(), why))?;
        let root = host.root().to_owned();
        let mut records = blocking(move || {
            write::make_dirs(&root).map_err(|why| (why.code.to_owned(), why.message))?;
            Records::create(&root).map_err(|error| refuse(error.message))
        })
        .await?;
        let mut info = None;
        read_backup(&self.door, &cursor.container, |frame| {
            write::take(&mut records, &mut info, frame).map_err(|error| error.message)
        })
        .await
        .map_err(read_refusal)?;
        let info = info.ok_or_else(|| {
            (
                "agent_stream_no_session_info".to_owned(),
                "the stream holds no session info".to_owned(),
            )
        })?;
        let native = native.to_owned();
        let (heads, head) = (self.heads.clone(), head.clone());
        blocking(move || {
            let records = records.finish().map_err(|error| refuse(error.message))?;
            let mut records = spool::lock(&records);
            heads
                .record_fetch(&head)
                .map_err(|error| ("unavailable".into(), error.to_string()))?;
            write::write(
                &write::Order {
                    host: host.as_ref(),
                    native: &native,
                    place: &place,
                    earlier: None,
                    info: &info,
                },
                &mut records,
            )
            .map(|_| ())
            .map_err(|why| (why.code.to_owned(), why.message))
        })
        .await
    }

    fn journal_host(&self) -> Result<&Arc<dyn super::journal::ChatFolders>, (String, String)> {
        self.journals.as_ref().ok_or_else(|| {
            (
                "agent_stream_host_unavailable".to_owned(),
                "this module doesn't host the chat's agent".to_owned(),
            )
        })
    }

    fn import_host(&self) -> Result<&Arc<dyn ImportHost>, (String, String)> {
        self.opencode2.as_ref().ok_or_else(|| {
            (
                "opencode2_unavailable".to_owned(),
                "this module hosts no OpenCode 2 server".to_owned(),
            )
        })
    }
}

fn read_refusal(outcome: Outcome) -> (String, String) {
    match outcome {
        Outcome::Stop { code, message } => (code, message),
        Outcome::Retry(error) => (error.code, error.message),
        other => ("agent_stream_read_failed".to_owned(), format!("{other:?}")),
    }
}

async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, (String, String)> + Send + 'static,
) -> Result<T, (String, String)> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|error| ("unavailable".to_owned(), error.to_string()))?
}

fn with(mut entry: Value, key: &str, value: Value) -> Value {
    entry[key] = value;
    entry
}

/// The import request's JSON text: `{info, messages, location}`, with the session info and
/// each message exactly as the stream holds them. Each is checked to be one JSON value but
/// never decoded into a `Value`, which would sort its keys: OpenCode keeps a tool call's
/// input in the order it was stored, and sends the model that order.
pub(crate) fn import_body(
    info: &[u8],
    records: &[(String, Vec<u8>)],
    directory: &str,
) -> Result<Vec<u8>, serde_json::Error> {
    let check =
        |bytes: &[u8]| serde_json::from_slice::<&serde_json::value::RawValue>(bytes).map(drop);
    check(info)?;
    let mut body = b"{\"info\":".to_vec();
    body.extend_from_slice(info);
    body.extend_from_slice(b",\"messages\":[");
    for (at, (_, payload)) in records.iter().enumerate() {
        check(payload)?;
        if at > 0 {
            body.push(b',');
        }
        body.extend_from_slice(payload);
    }
    body.extend_from_slice(b"],\"location\":");
    body.extend_from_slice(&serde_json::to_vec(&json!({ "directory": directory }))?);
    body.push(b'}');
    Ok(body)
}

#[cfg(test)]
mod tests {
    use super::import_body;

    #[test]
    fn a_second_import_waits_until_the_other_chats_messages_are_released() {
        let files = tempfile::tempdir().unwrap();
        let path = files.path().join("opencode.db");
        let db = rusqlite::Connection::open(&path).unwrap();
        db.execute_batch(
            "CREATE TABLE session_message(id TEXT PRIMARY KEY, session_id TEXT NOT NULL);
            INSERT INTO session_message VALUES ('the-first-message','chat-on-this-computer');",
        )
        .unwrap();
        let records = vec![("the-first-message".into(), Vec::new())];
        assert!(super::import_collision(&path, "restored-chat", &records).unwrap());
        assert!(!super::import_collision(&path, "chat-on-this-computer", &records).unwrap());
        db.execute("DELETE FROM session_message", []).unwrap();
        assert!(!super::import_collision(&path, "restored-chat", &records).unwrap());
    }

    /// The import request carries the session info and every message as the stream holds
    /// them, keys in their stored order, and refuses a message that isn't one JSON value.
    #[test]
    fn an_import_carries_each_message_byte_for_byte() {
        let records = vec![
            (
                "m1".to_owned(),
                br#"{"id":"m1","type":"assistant","content":[{"input":{"oldString":"a","newString":"b"}}]}"#.to_vec(),
            ),
            ("m2".to_owned(), br#"{"id":"m2","type":"user","text":"hi"}"#.to_vec()),
        ];
        let body = import_body(br#"{"id":"ses_1","title":"t"}"#, &records, "/work/p").unwrap();
        assert_eq!(
            String::from_utf8(body).unwrap(),
            r#"{"info":{"id":"ses_1","title":"t"},"messages":[{"id":"m1","type":"assistant","content":[{"input":{"oldString":"a","newString":"b"}}]},{"id":"m2","type":"user","text":"hi"}],"location":{"directory":"/work/p"}}"#
        );
        let broken = vec![("m3".to_owned(), br#"{"id":"m3""#.to_vec())];
        assert!(import_body(b"{}", &broken, "/work/p").is_err());
    }
}

fn write_journal(
    path: &std::path::Path,
    write: impl FnOnce(&mut std::fs::File) -> std::io::Result<()>,
) -> std::io::Result<()> {
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| std::path::Path::new("."));
    std::fs::create_dir_all(parent)?;
    // Stage beside the destination so readers can't open a partial journal.
    // The temporary file is private, and publication must not replace an existing file.
    let mut staged = crate::private_fs::temp_file_in(parent)?;
    write(staged.as_file_mut())?;
    staged.as_file().sync_all()?;
    staged.persist_noclobber(path)?;
    #[cfg(unix)]
    std::fs::File::open(parent)?.sync_all()?;
    Ok(())
}

#[cfg(any(test, feature = "test-seams"))]
#[test]
fn a_failed_journal_write_leaves_the_final_path_free_for_retry() {
    use std::io::Write;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sessions/journal.jsonl");
    let error = write_journal(&path, |file| {
        file.write_all(b"{\"n\":")?;
        Err(std::io::Error::other("injected short write"))
    })
    .unwrap_err();
    assert_eq!(error.to_string(), "injected short write");
    assert!(!path.exists(), "the failed restore left a partial journal");
    assert_eq!(
        std::fs::read_dir(path.parent().unwrap()).unwrap().count(),
        0
    );

    let complete = b"{\"n\":1}\n";
    write_journal(&path, |file| file.write_all(complete)).unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), complete);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
}

#[cfg(any(test, feature = "test-seams"))]
#[test]
fn a_journal_created_during_restore_is_not_replaced() {
    use std::io::Write;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal.jsonl");
    let host = b"host journal\n";
    let error = write_journal(&path, |file| {
        assert!(
            !path.exists(),
            "restore published before finishing the write"
        );
        std::fs::write(&path, host)?;
        file.write_all(b"restored journal\n")
    })
    .unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::AlreadyExists);
    assert_eq!(std::fs::read(&path).unwrap(), host);
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
}
