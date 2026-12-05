//! Reading a stream back from Engram: to check a cursor after our store was restored, and
//! to rebuild a session's missing harness data (`agent_streams.restore`).
use super::cursor::{Cursor, Cursors, Partial, Position, Put, Unconfirmed, WINDOW};
use super::door::{Door, DoorError, Transport, PAYLOAD_CAP};
use super::frame::{self, Decoder, Frame, Kind};
use super::hash;
use super::sources::{Source, SourceError};
use super::writer::{Outcome, Writer};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Weak};

/// A stream read back and verified against Engram's digest.
pub(crate) struct ReadBack {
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
pub(crate) async fn read_stream<T: Transport + ?Sized>(
    door: &Door<T>,
    container: &str,
    sink: impl FnMut(Frame) -> Result<(), String>,
) -> Result<ReadBack, Outcome> {
    let (read, decoder, _) = read_frames(door, container, sink).await?;
    decoder
        .finish()
        .map_err(|error| Outcome::stop(error.code(), error.to_string()))?;
    Ok(read)
}

/// Verify all durable bytes, retaining the incomplete tail and the hash state just
/// before it. Only cursor recovery may use an incomplete frame.
async fn read_frames<T: Transport + ?Sized>(
    door: &Door<T>,
    container: &str,
    mut sink: impl FnMut(Frame) -> Result<(), String>,
) -> Result<(ReadBack, Decoder, hash::State), Outcome> {
    let digest = door
        .digest(container, None)
        .await
        .map_err(|error| Outcome::refused("session.digest", error))?;
    let mut state = hash::from_midstate(&digest.midstate, digest.floor)
        .map_err(|error| Outcome::stop("agent_stream_midstate_invalid", error.to_string()))?;
    let mut boundary_state = state.clone();
    let mut decoder = Decoder::new(digest.floor);
    let mut from = digest.floor;
    while from < digest.end {
        let limit = (digest.end - from).min(PAYLOAD_CAP as u64);
        let page = door
            .read(container, from, limit)
            .await
            .map_err(|error| Outcome::refused("session.read", error))?;
        if page.bytes.is_empty() {
            return Err(Outcome::Retry(DoorError::new(
                "unavailable",
                "a read page made no progress",
            )));
        }
        for frame in decoder
            .feed(&page.bytes)
            .map_err(|error| Outcome::stop(error.code(), error.to_string()))?
        {
            sink(frame).map_err(|why| Outcome::stop("agent_stream_replay_refused", why))?;
        }
        // A newly completed frame ends in this page. Keep a hash there in case
        // Engram later loses the following, incomplete frame.
        let boundary = decoder.offset().saturating_sub(from) as usize;
        if boundary != 0 {
            state.update(&page.bytes[..boundary]);
            boundary_state = state.clone();
        }
        state.update(&page.bytes[boundary..]);
        from = page.end_offset;
    }
    if state.hex() != digest.digest {
        return Err(Outcome::stop(
            "agent_stream_read_digest_mismatch",
            format!(
                "the bytes read through {} don't match Engram's digest",
                digest.end
            ),
        ));
    }
    Ok((
        ReadBack {
            end: digest.end,
            floor: digest.floor,
            state,
        },
        decoder,
        boundary_state,
    ))
}

/// What a stream's frames rebuild.
#[derive(Debug, Default)]
pub(crate) struct Replay {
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
}

impl Replay {
    pub(crate) fn apply(&mut self, frame: Frame) -> Result<(), String> {
        match frame.kind {
            Kind::Header => {
                self.header = Some(
                    serde_json::from_slice(&frame.payload)
                        .map_err(|error| format!("header frame: {error}"))?,
                )
            }
            Kind::SessionInfo => self.info = Some(frame.payload),
            Kind::RecordPut => {
                #[derive(serde::Deserialize)]
                struct Id {
                    id: String,
                }
                let id = serde_json::from_slice::<Id>(&frame.payload)
                    .map_err(|error| format!("record_put frame at {}: {error}", frame.start))?
                    .id;
                self.put(id, frame.payload);
            }
            Kind::RecordRemove => {
                #[derive(serde::Deserialize)]
                struct Ids {
                    ids: Vec<String>,
                }
                let ids = serde_json::from_slice::<Ids>(&frame.payload)
                    .map_err(|error| format!("record_remove frame at {}: {error}", frame.start))?
                    .ids;
                let gone: BTreeSet<String> = ids.into_iter().collect();
                self.records.retain(|(id, _)| !gone.contains(id));
                self.reindex();
            }
            Kind::Blob => {
                #[derive(serde::Deserialize)]
                struct Blob {
                    hash: String,
                }
                let blob = serde_json::from_slice::<Blob>(&frame.payload)
                    .map_err(|error| format!("blob frame at {}: {error}", frame.start))?;
                self.blobs.insert(blob.hash);
            }
            Kind::RecordSnapshot => {
                #[derive(serde::Deserialize)]
                struct Snapshot<'a> {
                    #[serde(borrow)]
                    info: &'a serde_json::value::RawValue,
                    #[serde(borrow)]
                    messages: Vec<&'a serde_json::value::RawValue>,
                }
                let snapshot =
                    serde_json::from_slice::<Snapshot<'_>>(&frame.payload).map_err(|error| {
                        format!("record_snapshot frame at {}: {error}", frame.start)
                    })?;
                self.info = Some(snapshot.info.get().as_bytes().to_vec());
                self.records.clear();
                self.index.clear();
                self.blobs.clear();
                for message in snapshot.messages {
                    #[derive(serde::Deserialize)]
                    struct Id {
                        id: String,
                    }
                    let id = serde_json::from_str::<Id>(message.get())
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

/// Stand the cursor at Engram's verified end. Rebuild the producer's position from
/// complete frames, and recover a partial file frame only if the source still matches.
pub(crate) async fn reread<T: Transport + ?Sized>(
    writer: &Writer<T>,
    cursor: &mut Cursor,
    source: &Source,
) -> Outcome {
    let offsets = match writer.door.offsets(&cursor.container).await {
        Ok(offsets) => offsets,
        Err(error) => return Outcome::refused("session.offsets", error),
    };
    let mut replay = Replay::default();
    let (read, decoder, boundary_state) =
        match read_frames(&writer.door, &cursor.container, |frame| replay.apply(frame)).await {
            Ok(read) => read,
            Err(outcome) => return outcome,
        };
    let since_snapshot = read.end - replay.snapshot_at.unwrap_or(read.floor);
    let (position, puts) = match source {
        Source::File { .. } => {
            let mut state = hash::State::default();
            state.update(&replay.file);
            let tail = replay.file.len().saturating_sub(WINDOW as usize);
            (
                Position::File {
                    offset: replay.file.len() as u64,
                    prefix: hash::save(&state),
                    window: hash::digest_hex(&replay.file[tail..]),
                },
                Vec::new(),
            )
        }
        Source::Records {
            database, native, ..
        } => {
            let puts = record_index(&replay);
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
                    info: replay.info.as_deref().map(hash::digest_hex),
                    since_snapshot,
                    blobs: replay.blobs.clone(),
                },
                puts,
            )
        }
    };
    let boundary = decoder.offset();
    let partial = match recover_partial(source, &position, cursor.partial.as_ref(), decoder).await {
        Ok(partial) => partial,
        Err(outcome) => return outcome,
    };
    let mut next = cursor.clone();
    next.end = read.end;
    next.hash = hash::save(&read.state);
    next.position = position.clone();
    next.unconfirmed = vec![Unconfirmed {
        end: boundary,
        hash: hash::save(&boundary_state),
        position,
    }];
    next.cloud = offsets.covered().min(read.end);
    next.forget_uncovered_fill();
    next.partial = partial;
    next.retention = None;
    if let Err(error) = writer.cursors.reset(&next, &puts) {
        return Outcome::Retry(DoorError::new(
            "unavailable",
            format!("cursor write failed: {error}"),
        ));
    }
    tracing::warn!(target: "agent_streams", session = %cursor.session_ref, from = cursor.end, to = read.end,
        "a stream's cursor now stands at Engram's end, read back and verified");
    *cursor = next;
    Outcome::Done
}

async fn recover_partial(
    source: &Source,
    position: &Position,
    known: Option<&Partial>,
    decoder: Decoder,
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
    let partial = tokio::task::spawn_blocking(move || {
        super::files::recover_partial(
            &path,
            &position,
            start,
            kind,
            len,
            &decoder.tail()[frame::HEADER_LEN..],
        )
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
    let mut replay = Replay::default();
    let read = read_stream(door, &cursor.container, |frame| replay.apply(frame)).await?;
    if read.end != cursor.end || read.state.hex() != digest {
        return Err(Outcome::Retry(DoorError::new(
            "unavailable",
            "Engram's end changed while rebuilding the record index",
        )));
    }
    Ok(record_index(&replay))
}

fn record_index(replay: &Replay) -> Vec<Put> {
    replay
        .records
        .iter()
        .map(|(id, payload)| Put {
            id: id.clone(),
            bytes: payload.len() as u64,
            digest: hash::digest_hex(payload),
        })
        .collect()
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
pub(crate) trait ImportHost: Send + Sync {
    /// Whether the server holds session `native`; `Err` when the server can't answer.
    async fn holds(&self, native: &str) -> Result<bool, String>;
    /// The version of the server whose state folder is `server`.
    async fn version(&self, server: &str) -> Result<String, String>;
    /// `POST /api/experimental/session/import` with `body`, the request's JSON text, to
    /// the server whose state folder is `server`; the reply's `data`.
    async fn import(&self, server: &str, body: Vec<u8>) -> Result<Value, String>;
}

#[async_trait::async_trait]
impl ImportHost for crate::opencode2::Opencode2Host {
    async fn holds(&self, native: &str) -> Result<bool, String> {
        let client = self
            .running_client()
            .await
            .ok_or("the OpenCode 2 server isn't running")?;
        Ok(client
            .session(native)
            .await
            .map_err(|error| error.to_string())?
            .is_some())
    }

    async fn version(&self, server: &str) -> Result<String, String> {
        super::server::version(server).await
    }

    async fn import(&self, server: &str, body: Vec<u8>) -> Result<Value, String> {
        super::server::import(server, body).await
    }
}

/// `agent_streams.restore`: rebuild the harness data of streamed sessions whose data is
/// missing, by replaying their streams. A dry run lists what would be rebuilt; a session
/// whose harness data is present is left alone and said so.
pub struct Restorer {
    pub(crate) door: Door<dyn Transport>,
    pub(crate) cursors: Arc<Cursors>,
    pub(crate) move_cursors: Option<Arc<Cursors>>,
    pub(crate) heads: Arc<dyn RestoreHeads>,
    pub(crate) opencode2: Option<Arc<dyn ImportHost>>,
}

/// Where each streamed session's harness data belongs, from the runner's records.
pub(crate) trait RestoreHeads: Send + Sync {
    fn head(&self, session_ref: &str) -> Option<super::producer::Head>;

    fn begin_restore(
        &self,
        _session_ref: &str,
    ) -> Result<Option<crate::agent_data::freeze::Activity>, (String, String)> {
        Ok(None)
    }
}

pub(crate) struct RunnerRecords(pub Weak<crate::runner::Runner>);

impl RestoreHeads for RunnerRecords {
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
        runner
            .move_activity(session_ref, crate::agent_data::freeze::Work::Write)
            .map(Some)
            .map_err(|refusal| (refusal.code, refusal.message))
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
        opencode2: Option<Arc<crate::opencode2::Opencode2Host>>,
    ) -> Result<Self, crate::Error> {
        Ok(Self {
            door: Door::new(door),
            cursors: Arc::new(Cursors::for_naming(store, super::ContainerNaming::Legacy)?),
            move_cursors: None,
            heads: Arc::new(RunnerRecords(Arc::downgrade(runner))),
            opencode2: opencode2.map(|host| host as Arc<dyn ImportHost>),
        })
    }

    pub(crate) fn with_move_cursors(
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
            sessions.push(match self.one(&cursor, request.dry_run).await {
                Ok(action) => with(entry, "action", json!(action)),
                Err((code, message)) => {
                    with(entry, "refused", json!({"code": code, "message": message}))
                }
            });
        }
        Ok(json!({"dry_run": request.dry_run, "sessions": sessions}))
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
            Source::Records { native, .. } => self
                .import_host()?
                .holds(native)
                .await
                .map_err(|why| refuse("opencode2_unavailable", why))?,
        };
        if present {
            return Ok("present");
        }
        if dry_run {
            return Ok("rebuild");
        }
        let _move_activity = self.heads.begin_restore(&cursor.session_ref)?;
        let mut replay = Replay::default();
        read_stream(&self.door, &cursor.container, |frame| replay.apply(frame))
            .await
            .map_err(|outcome| match outcome {
                Outcome::Stop { code, message } => (code, message),
                Outcome::Retry(error) => (error.code, error.message),
                other => refuse("agent_stream_read_failed", format!("{other:?}")),
            })?;
        match &head.source {
            Source::File { path } => {
                write_journal(path, |file| std::io::Write::write_all(file, &replay.file))
                    .map_err(|error| refuse("agent_stream_write_failed", error.to_string()))?;
            }
            Source::Records { native, server, .. } => {
                let host = self.import_host()?;
                if !replay.blobs.is_empty() {
                    return Err(refuse(
                        "agent_stream_blob_restore_unsupported",
                        "the stream holds media by reference, which OpenCode's import doesn't take"
                            .into(),
                    ));
                }
                let streamed_version = replay
                    .header
                    .as_ref()
                    .and_then(|header| header["host_version"].as_str().map(str::to_owned))
                    .unwrap_or_else(|| cursor.host_version.clone());
                let version = host
                    .version(server)
                    .await
                    .map_err(|why| refuse("opencode2_unavailable", why))?;
                if version != streamed_version {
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
                let body = import_body(info, &replay.records, &head.project_root)
                    .map_err(|error| refuse("agent_stream_replay_refused", error.to_string()))?;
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
            }
        }
        tracing::info!(target: "agent_streams", session = %cursor.session_ref, container = %cursor.container, harness = %cursor.harness,
            "rebuilt a session's harness data from its stream");
        Ok("rebuilt")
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

#[cfg(test)]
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

#[cfg(test)]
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
