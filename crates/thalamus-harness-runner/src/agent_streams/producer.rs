//! The one background task that produces every agent stream.
//!
//! Each round it gives every steady stream with new data a pass, then the one stream in
//! its first fill, newest activity first, so a first fill never delays another session's
//! new messages. A pass derives frames from the harness data with read-only handles,
//! never takes a session's lock, and runs on this task, not on any step or turn path:
//! hosts only [`super::note`] a change, which never blocks.
use super::backup;
use super::cursor::{Cursor, Cursors, IdChanges, Position};
use super::door::{
    Digest, Door, DoorError, FragmentCapability, Offsets, SpawnIdentity, Transport, OFFSETS_WATCH,
};
use super::frame::Kind;
use super::records::Edits;
use super::restore::{self, Recovery};
use super::runner_state::RunnerFrame;
use super::sources::{Out, Produced, Source, SourceError};
use super::writer::{Outcome, PendingFrame, Writer};
use super::{Change, ContainerNaming, Pacing};
use crate::agent_data::export::Journal;
use cortexkit_store::SqliteStore;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;
use tokio::time::Instant;

// The Subconscious daemon gives a ModuleManaged route 24 watch credits. Keep one route
// and let additional streams poll rather than wait for a credit to open a watch.
const OFFSET_WATCH_LIMIT: usize = 24;
// Engram asks for a slow offsets read to catch a silent watch. Only read while
// pacing or retention is actually waiting for coverage.
const OFFSET_BACKSTOP: Duration = Duration::from_secs(60);
const WATCH_SLOT_LOG_INTERVAL: Duration = Duration::from_secs(60);
const RECOVERY_READ_LIMIT: usize = 2;
// Naming the chat is best effort; a stalled door must not hold up the writer's normal retry path.
const FRAGMENT_BIND_BUDGET: Duration = Duration::from_secs(5);
const FRAGMENT_BIND_BACKOFF: Duration = Duration::from_secs(60);

fn retry_pause(error: &DoorError, backoff: Duration) -> Duration {
    if error.code == super::refusals::RESTORE_RECOVERY_PENDING {
        backoff.max(Duration::from_millis(super::refusals::RESTORE_RETRY_MS))
    } else {
        backoff
    }
}

/// The length and time of a chat's database and of its log: what tells a write to it without
/// opening it.
type Stamp = [Option<(u64, std::time::SystemTime)>; 2];

fn stamp(file: &std::path::Path) -> Stamp {
    let mut log = file.as_os_str().to_owned();
    log.push("-wal");
    [file, std::path::Path::new(&log)].map(|path| {
        let meta = std::fs::metadata(path).ok()?;
        Some((meta.len(), meta.modified().ok()?))
    })
}

/// One session the producer streams.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Head {
    pub session_ref: String,
    pub harness: String,
    pub native: String,
    pub source: Source,
    /// The session's project folder, where a restored OpenCode 2 session is imported.
    pub project_root: String,
    /// When the session was last active (runner clock, ms): first fills go newest first.
    pub last_activity: u64,
}

/// The sessions to stream: every one the runner holds a record for whose messages are
/// backed up.
#[async_trait::async_trait]
pub trait Heads: Send + Sync {
    async fn heads(&self) -> Result<Vec<Head>, crate::Error>;

    fn backup_changed(&self, _session_ref: &str) {}

    fn follows_folder(&self) -> bool {
        false
    }
}

/// What the producer asks the hosts: OpenCode 2's public session info and the version of
/// the host a stream's header names.
#[async_trait::async_trait]
pub trait Hosts: Send + Sync {
    /// The session's public `Session.Info`, encoded, from the server whose state folder is
    /// `server`; `None` when the server holds no such session or isn't running.
    async fn session_info(&self, server: &str, native: &str) -> Result<Option<Vec<u8>>, String>;
    /// The version of the host `head` runs on, for the stream's header; `None` while an
    /// OpenCode 2 server's can't be read, since a restore compares it with the receiving
    /// server's. A file host whose version isn't known answers `unknown`.
    async fn version(&self, head: &Head) -> Option<String>;
    /// The host that keeps each chat in a database of its own, when the module runs one.
    fn journals(&self) -> Option<Arc<dyn super::journal::ChatFolders>> {
        None
    }
}

/// Reports which streams are stopped, for the module's health: `None` when none is.
pub(crate) type StopSink = Arc<dyn Fn(Option<String>) + Send + Sync>;

/// How long a refusal that ends by itself, such as Engram taking a stream's lease, may keep a
/// stream waiting before health names it.
const HELD_UP_LONG: Duration = Duration::from_secs(60 * 60);

/// A stream's state in this run of the producer.
struct Stream {
    head: Head,
    cursor: Option<Cursor>,
    /// The harness data may hold something the stream doesn't.
    dirty: bool,
    /// Compare the session's record ids with the stream's on the next caught-up pass.
    removals: bool,
    /// Look at every streamed record for edits, or the whole file prefix for changes, before
    /// the stream is caught up.
    full_scan: bool,
    /// Look at the ended run's records for edits.
    run_ended: bool,
    /// The last time all records of an OpenCode 2 session were compared.
    compared: Option<Compared>,
    /// Where a full comparison of a chat's database goes on.
    scan: Option<super::journal::Scan>,
    /// The chat's database as it was before the last pass read it.
    stamp: Option<Stamp>,
    retry_at: Option<Instant>,
    backoff: Duration,
    /// Since when Engram, which is there, takes nothing more of the stream for now, and the
    /// code of its first refusal.
    held_up: Option<(Instant, String)>,
    stopped: Option<(String, String)>,
    backup: backup::Progress,
    /// When Engram is asked again about a stream that another computer held.
    ask_again: Option<Instant>,
    /// Engram was asked again, and the stream hasn't gone on since.
    asked_again: bool,
    pending: Option<PendingFrame>,
    /// A cover, export, or cursor check owns the cursor until its result is applied.
    covering: bool,
    recovery: Option<Box<Recovery>>,
    move_version: Option<String>,
    /// When `session.offsets` was last read for this stream.
    polled: Option<Instant>,
    offsets_watch: Option<OffsetsWatch>,
    watch_retry_at: Option<Instant>,
    watch_backoff: Duration,
    waiting_for_watch_slot: bool,
    fragment_bound: Option<SpawnIdentity>,
    fragment_retry: Option<(SpawnIdentity, Instant, Duration)>,
}

/// What the next checks of an OpenCode 2 session's records go by.
#[derive(Clone, Copy)]
struct Compared {
    at: Instant,
    /// The newest edit stamp streamed then.
    stamp: i64,
    /// The newest record streamed when an ended run's records, or all, were last compared.
    seq: i64,
}

impl Stream {
    fn new(head: Head) -> Self {
        Self {
            head,
            cursor: None,
            dirty: true,
            removals: true,
            full_scan: true,
            run_ended: false,
            compared: None,
            scan: None,
            stamp: None,
            retry_at: None,
            backoff: Duration::ZERO,
            held_up: None,
            stopped: None,
            backup: backup::Progress::default(),
            ask_again: None,
            asked_again: false,
            pending: None,
            covering: false,
            recovery: None,
            move_version: None,
            polled: None,
            offsets_watch: None,
            watch_retry_at: None,
            watch_backoff: Duration::ZERO,
            waiting_for_watch_slot: false,
            fragment_bound: None,
            fragment_retry: None,
        }
    }

    /// The code of a refusal that has kept the stream waiting for so long that a person should
    /// know: what they write meanwhile isn't backed up.
    fn held_up_long(&self) -> Option<&str> {
        let (since, code) = self.held_up.as_ref()?;
        (since.elapsed() >= HELD_UP_LONG).then_some(code)
    }

    fn ahead(&self) -> u64 {
        self.cursor
            .as_ref()
            .map_or(0, |cursor| cursor.end.saturating_sub(cursor.cloud))
    }

    fn waiting_to_admit(&self) -> bool {
        self.dirty
            || self
                .cursor
                .as_ref()
                .is_some_and(|cursor| cursor.partial.is_some())
    }

    fn admitted_end(&self) -> u64 {
        self.cursor.as_ref().map_or(0, |cursor| cursor.end)
    }

    fn covered(&self) -> bool {
        self.cursor.as_ref().is_some_and(|cursor| cursor.covered)
    }

    fn ready(&self, now: Instant) -> bool {
        self.stopped.is_none() && !self.covering && self.retry_at.is_none_or(|at| at <= now)
    }
}

#[derive(Default)]
struct WatchReading {
    latest: Option<Offsets>,
    end: Option<DoorError>,
}

struct OffsetsWatch {
    opened: Instant,
    reading: tokio::sync::watch::Receiver<WatchReading>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for OffsetsWatch {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// A running producer. Dropping it stops the task.
pub struct Producer {
    task: tokio::task::JoinHandle<()>,
    pub stopped: Arc<Mutex<Option<String>>>,
    pub cover: Cover,
    pub discard: Option<super::discard::Service>,
    pub bring_back: Option<super::bring_back::Service>,
}

type Waiter = tokio::sync::oneshot::Sender<Result<Digest, DoorError>>;

struct Export {
    cut: String,
    base: Option<Digest>,
    snapshot: Vec<u8>,
}

struct MoveRequest {
    head: Head,
    waiter: Waiter,
    export: Option<Export>,
    version: Option<String>,
}

enum Request {
    Move(Box<MoveRequest>),
    Quiesce(String, tokio::sync::oneshot::Sender<bool>),
    Resume(String),
}

struct MoveStream<'a> {
    key: String,
    cursors: Arc<Cursors>,
    stream: &'a mut Stream,
}

#[derive(Clone)]
pub struct Cover(tokio::sync::mpsc::Sender<Request>);

impl Cover {
    /// Catch up the frozen head's stream, then wait for Engram to confirm it holds the
    /// admitted bytes durably at the returned end offset.
    /// The move request supplies the deadline for the whole cut, not one per head.
    #[cfg(any(test, feature = "test-seams"))]
    pub(crate) async fn session(&self, head: Head) -> Result<Digest, DoorError> {
        self.session_at_version(head, None).await
    }

    pub(crate) async fn session_at_version(
        &self,
        head: Head,
        version: Option<String>,
    ) -> Result<Digest, DoorError> {
        self.request(head, None, version).await
    }

    /// Append one frozen runner snapshot during prepare. A retry uses the
    /// journaled stream prefix and the cursor to resume or confirm the same frame
    /// instead of asking the harness producer to derive another one.
    pub(crate) async fn runner_state(
        &self,
        head: Head,
        cut: &str,
        base: Option<Digest>,
        snapshot: Vec<u8>,
    ) -> Result<Digest, DoorError> {
        self.request(
            head,
            Some(Export {
                cut: cut.into(),
                base,
                snapshot,
            }),
            None,
        )
        .await
    }

    async fn request(
        &self,
        head: Head,
        export: Option<Export>,
        version: Option<String>,
    ) -> Result<Digest, DoorError> {
        let (reply, result) = tokio::sync::oneshot::channel();
        self.0
            .send(Request::Move(Box::new(MoveRequest {
                head,
                waiter: reply,
                export,
                version,
            })))
            .await
            .map_err(|_| producer_gone())?;
        result.await.map_err(|_| producer_gone())?
    }

    pub(super) async fn quiesce(&self, session: &str) -> Result<bool, DoorError> {
        let (reply, result) = tokio::sync::oneshot::channel();
        self.0
            .send(Request::Quiesce(session.to_owned(), reply))
            .await
            .map_err(|_| producer_gone())?;
        result.await.map_err(|_| producer_gone())
    }

    /// A session of the same name may be streamed again: the container is empty and the
    /// earlier session's cursor is gone.
    pub(crate) async fn resume(&self, session: &str) {
        let _ = self.0.send(Request::Resume(session.to_owned())).await;
    }
}

fn producer_gone() -> DoorError {
    DoorError::new("unavailable", "the agent-stream producer stopped")
}

pub fn move_container(session_ref: &str) -> String {
    // Engram and agent-data/v1 both use the same 32 lowercase hex session reference.
    session_ref.to_owned()
}

pub(crate) const STREAM_NOT_READY: &str = "stream_not_ready";
pub(crate) const STREAM_SOURCE_MISSING: &str = "stream_source_missing";

/// Whether `cursor` belongs to a chat that a move brought, and its stream isn't known to be
/// complete. The part up to the cut came from the other computer, and an old build may have left
/// a cursor from before the move, so nothing is sent at its end unseen.
fn unfinished_after_move(journal: &Journal, key: &str, cursor: Option<&Cursor>) -> bool {
    cursor.is_some_and(|cursor| cursor.first_fill_end.is_none())
        && crate::agent_data::receive::handoff::arrived(&journal.0, key).unwrap_or(true)
}

fn stream_not_ready() -> DoorError {
    DoorError::new(
        STREAM_NOT_READY,
        "the session-ref stream has not completed its first fill",
    )
}

fn stream_discarded() -> DoorError {
    DoorError::new(STREAM_NOT_READY, "the agent's retirement was confirmed")
}

async fn append_runner_state(
    writer: &Writer<dyn Transport>,
    cursor: &mut Cursor,
    journal: Journal,
    export: Export,
) -> Result<Digest, DoorError> {
    let session = cursor.session_ref.clone();
    let frame = RunnerFrame::new(export.snapshot)?;
    let store_error = |error: crate::Error| DoorError::new("unavailable", error.to_string());
    let prefix = match journal.prefix(&export.cut, &session).map_err(store_error)? {
        Some(prefix) => prefix,
        None => {
            let Some(base) = export.base else {
                // Only prepare starts a frame, and it always passes the end it reached.
                return Err(DoorError::new(
                    "unavailable",
                    "prepare did not write this cut's runner state; abort the cut and prepare again",
                ));
            };
            if cursor.end != base.end
                || cursor.partial.is_some()
                || super::hash::load(&cursor.hash).map_err(store_error)?.hex() != base.digest
            {
                return Err(DoorError::new(
                    "unavailable",
                    "the stream changed after catch-up; retry the prepare",
                ));
            }
            let prefix = frame.journal_entry(cursor);
            if !journal
                .begin(&export.cut, &session, &prefix)
                .map_err(store_error)?
            {
                return Err(DoorError::new(
                    "runner_state_not_frozen",
                    "the session is no longer frozen by this cut's prepare",
                ));
            }
            prefix
        }
    };
    let digest = writer.write_runner_state(cursor, &frame, &prefix).await?;
    journal
        .covered(&export.cut, &session, &digest)
        .map_err(store_error)?;
    Ok(digest)
}

type CoverResult = (String, Cursor, Outcome, u64, Duration);
type CheckResult = (String, Cursor, Outcome, Option<Box<Recovery>>);

impl Drop for Producer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub struct Parts {
    pub store: Arc<SqliteStore>,
    pub door: Arc<dyn Transport>,
    pub heads: Arc<dyn Heads>,
    pub hosts: Arc<dyn Hosts>,
    pub pacing: Pacing,
    pub naming: ContainerNaming,
    /// The store was restored under this run: check every cursor against Engram first.
    pub restored: bool,
    pub stops: StopSink,
}

/// Start the producer with legacy backup naming. `hosts` answers what a stream's header and
/// a head's session info need from the module's hosts.
pub fn start(
    store: Arc<SqliteStore>,
    door: Arc<dyn Transport>,
    runner: &Arc<crate::runner::Runner>,
    hosts: Arc<dyn Hosts>,
    restored: bool,
) -> Result<Producer, crate::Error> {
    start_with_naming(
        store,
        door,
        runner,
        hosts,
        restored,
        ContainerNaming::Legacy,
    )
}

pub fn start_with_naming(
    store: Arc<SqliteStore>,
    door: Arc<dyn Transport>,
    runner: &Arc<crate::runner::Runner>,
    hosts: Arc<dyn Hosts>,
    restored: bool,
    naming: ContainerNaming,
) -> Result<Producer, crate::Error> {
    spawn(Parts {
        heads: Arc::new(RunnerHeads::new(store.clone(), runner)),
        hosts,
        store,
        door,
        pacing: Pacing::default(),
        restored,
        naming,
        stops: Arc::new(|_| {}),
    })
}

pub fn spawn(mut parts: Parts) -> Result<Producer, crate::Error> {
    let stopped = Arc::new(Mutex::new(None));
    let report = Arc::downgrade(&stopped);
    let sink = parts.stops;
    parts.stops = Arc::new(move |reason| {
        if let Some(report) = report.upgrade() {
            *report.lock().unwrap_or_else(|p| p.into_inner()) = reason.clone();
        }
        sink(reason);
    });
    let mut task = task(parts)?;
    let (tx, rx) = tokio::sync::mpsc::channel(256);
    task.cover_requests = Some(rx);
    Ok(Producer {
        task: tokio::spawn(async move { task.run().await }),
        stopped,
        cover: Cover(tx),
        discard: None,
        bring_back: None,
    })
}

fn task(parts: Parts) -> Result<Task, crate::Error> {
    let cursors = Arc::new(Cursors::for_naming(parts.store.clone(), parts.naming)?);
    super::discard::take_up_stopped(&parts.store)?;
    let fenced = super::discard::fenced(&parts.store)?;
    let (inbox, wake) = super::subscribe(&parts.store);
    let backup_kept = backup::load(&parts.store)?;
    let export_journal = Journal(parts.store);
    let suspended_exports = export_journal.suspended()?;
    let door = Door::new(parts.door);
    Ok(Task {
        check_door: door.with_read_limit(RECOVERY_READ_LIMIT),
        writer: Writer {
            door,
            cursors: cursors.clone(),
        },
        cursors,
        heads: parts.heads,
        hosts: parts.hosts,
        pacing: parts.pacing,
        naming: parts.naming,
        stops: parts.stops,
        streams: BTreeMap::new(),
        #[cfg(test)]
        header_time: None,
        fragment_binds: tokio::task::JoinSet::new(),
        fragment_warnings: BTreeSet::new(),
        backup_kept,
        backup_heads: BTreeSet::new(),
        backup_clock: backup::Clock::new(),
        fenced,
        filling: None,
        restored: parts.restored,
        recheck: BTreeSet::new(),
        checks: tokio::task::JoinSet::new(),
        covers: tokio::task::JoinSet::new(),
        cover_requests: None,
        move_covers: BTreeMap::new(),
        move_exports: Vec::new(),
        export_journal,
        suspended_exports,
        inbox,
        wake,
        swept: None,
        measured: false,
        logged_watch_slots: None,
    })
}

/// The producer's task driven a round at a time, for tests.
#[cfg(any(test, feature = "test-seams"))]
pub struct Driver {
    task: Task,
}

#[cfg(any(test, feature = "test-seams"))]
impl Driver {
    pub fn new(parts: Parts) -> Result<Self, crate::Error> {
        Ok(Self { task: task(parts)? })
    }

    #[cfg(test)]
    pub(crate) fn set_header_time(&mut self, time: u64) {
        self.task.header_time = Some(time);
    }

    #[cfg(test)]
    pub(crate) async fn finish_fragment_bind(&mut self) {
        if let Some(Ok(result)) = self.task.fragment_binds.join_next().await {
            self.task.fragment_bound(result);
        }
    }

    #[cfg(test)]
    pub(crate) fn anchor_backup_clock(&mut self, at: Instant, epoch_ms: u64) {
        self.task.backup_clock = backup::Clock::anchored(at, epoch_ms);
    }

    #[cfg(test)]
    pub(crate) fn cover(&mut self) -> Cover {
        let (send, receive) = tokio::sync::mpsc::channel(1);
        self.task.cover_requests = Some(receive);
        Cover(send)
    }

    /// One round, after any cover in flight has answered.
    pub(crate) async fn round(&mut self) -> bool {
        while let Some(Ok((session, cursor, outcome, bytes, took))) =
            self.task.covers.join_next().await
        {
            self.task.covered(&session, cursor, outcome, bytes, took);
        }
        let worked = self.task.round().await;
        while let Some(Ok(result)) = self.task.checks.join_next().await {
            self.task.checked(result);
        }
        worked
    }

    /// Rounds until one runs nothing.
    pub async fn settle(&mut self) {
        for _ in 0..10_000 {
            let worked = self.round().await;
            if !worked && self.task.covers.is_empty() {
                return;
            }
        }
        panic!("the producer never settled");
    }

    pub(crate) fn cursor(&self, key: &str) -> Option<Cursor> {
        self.task
            .streams
            .get(key)
            .and_then(|stream| stream.cursor.clone())
    }

    pub fn stopped(&self, key: &str) -> Option<(String, String)> {
        self.task
            .streams
            .get(key)
            .and_then(|stream| stream.stopped.clone())
    }

    pub fn cursors(&self) -> &Cursors {
        &self.task.cursors
    }

    pub(crate) fn request_cover(
        &mut self,
        head: Head,
    ) -> tokio::sync::oneshot::Receiver<Result<super::door::Digest, DoorError>> {
        let (reply, result) = tokio::sync::oneshot::channel();
        self.task.request_cover(head, reply, None);
        result
    }
}

type BindResult = (String, String, String, SpawnIdentity, Result<(), DoorError>);

struct Task {
    writer: Writer<dyn Transport>,
    cursors: Arc<Cursors>,
    heads: Arc<dyn Heads>,
    hosts: Arc<dyn Hosts>,
    pacing: Pacing,
    naming: ContainerNaming,
    stops: StopSink,
    streams: BTreeMap<String, Stream>,
    #[cfg(test)]
    header_time: Option<u64>,
    fragment_binds: tokio::task::JoinSet<BindResult>,
    fragment_warnings: BTreeSet<String>,
    backup_kept: BTreeMap<String, backup::Kept>,
    backup_heads: BTreeSet<String>,
    backup_clock: backup::Clock,
    /// Once deletion is confirmed, neither discovery nor a queued move may resurrect
    /// its producer. The fence is reloaded before the first round after a restart.
    fenced: BTreeSet<String>,
    /// The stream whose first fill is admitting now: one at a time.
    filling: Option<String>,
    restored: bool,
    /// Streams whose cursor is checked against Engram before their next pass.
    recheck: BTreeSet<String>,
    /// Cursor checks run off the admit loop, including while other cursors are checked.
    checks: tokio::task::JoinSet<CheckResult>,
    check_door: Door<dyn Transport>,
    covers: tokio::task::JoinSet<CoverResult>,
    cover_requests: Option<tokio::sync::mpsc::Receiver<Request>>,
    move_covers: BTreeMap<String, Vec<Waiter>>,
    move_exports: Vec<MoveRequest>,
    export_journal: Journal,
    suspended_exports: BTreeSet<String>,
    inbox: Arc<Mutex<Vec<(String, Change)>>>,
    wake: Arc<tokio::sync::Notify>,
    swept: Option<Instant>,
    /// The first covered first fill's upload rate was logged.
    measured: bool,
    logged_watch_slots: Option<Instant>,
}

impl Task {
    async fn run(&mut self) {
        loop {
            let mut fragments = self.writer.door.fragment_capability();
            let worked = self.round().await;
            if worked {
                tokio::task::yield_now().await;
                continue;
            }
            let next_round = Instant::now() + self.idle_wait();
            loop {
                tokio::select! {
                    _ = self.wake.notified() => break,
                    // A fragment reply or capability change must not start another backup round.
                    _ = self.writer.door.fragment_capability_changed(&fragments) => {
                        fragments = self.writer.door.fragment_capability();
                        self.bind_fragments();
                    }
                    Some(Ok(result)) = self.fragment_binds.join_next() => {
                        self.fragment_bound(result);
                        self.bind_fragments();
                    }
                    Some(Ok((session, cursor, outcome, bytes, took))) = self.covers.join_next() => {
                        self.covered(&session, cursor, outcome, bytes, took);
                        break;
                    }
                    Some(Ok(result)) = self.checks.join_next() => {
                        self.checked(result);
                        break;
                    }
                    Some(request) = async {
                        match &mut self.cover_requests {
                            Some(requests) => requests.recv().await,
                            None => std::future::pending().await,
                        }
                    } => {
                        self.request(request);
                        break;
                    }
                    _ = tokio::time::sleep_until(next_round) => break,
                }
            }
        }
    }

    /// One round: sweep for sessions, take notes, then give each stream that has work one
    /// pass. Answers whether anything ran.
    async fn round(&mut self) -> bool {
        let now = Instant::now();
        while let Some(request) = self.cover_requests.as_mut().and_then(|r| r.try_recv().ok()) {
            self.request(request);
        }
        self.move_covers.retain(|_, waiters| {
            waiters.retain(|waiter| !waiter.is_closed());
            !waiters.is_empty()
        });
        self.drain_completed_covers();
        while let Some(Ok(result)) = self.checks.try_join_next() {
            self.checked(result);
        }
        if !self.suspended_exports.is_empty() {
            if let Ok(on_disk) = self.export_journal.suspended() {
                self.suspended_exports.retain(|key| {
                    if on_disk.contains(key) || self.streams.get(key).is_some_and(|s| s.covering) {
                        return true;
                    }
                    // Activation can replace the cursor and record index while the
                    // producer is suspended. Drop both caches before the next sweep or
                    // write; no producer pass reads the index until this suspension ends.
                    self.cursors.forget_message_bytes(key);
                    self.streams.remove(key);
                    self.recheck.remove(key);
                    self.swept = None;
                    false
                });
            }
        }
        if self
            .swept
            .is_none_or(|at| now.duration_since(at) >= self.pacing.sweep)
        {
            self.sweep().await;
            self.swept = Some(now);
        }
        for request in std::mem::take(&mut self.move_exports) {
            self.request_export(request);
        }
        self.take_notes();
        for key in &self.backup_heads {
            if let Some(stream) = self.streams.get_mut(key) {
                if stream.waiting_to_admit() {
                    stream
                        .backup
                        .start_waiting(self.backup_clock.ms(Instant::now()));
                }
            }
        }
        let mut worked = self.check(now);
        worked |= self.ended_watches();
        // Steady streams first, most recently active first.
        let mut steady: Vec<(u64, String)> = self
            .streams
            .iter()
            .filter(|(key, stream)| {
                !self.recheck.contains(*key)
                    && !self.suspended_exports.contains(*key)
                    && stream.covered()
                    && stream.ready(now)
                    && self.has_work(stream)
            })
            .map(|(key, stream)| (stream.head.last_activity, key.clone()))
            .collect();
        steady.sort_by(|a, b| b.cmp(a));
        for (_, key) in steady {
            worked |= self.pass(&key).await;
        }
        // Then one first fill.
        if let Some(key) = self.next_fill(now) {
            worked |= self.pass(&key).await;
        }
        // A caught-up stream may hold parts even if it never writes again after a restart.
        self.bind_fragments();
        worked |= self.ended_watches();
        worked |= self.release_watches();
        self.report_backup();
        worked
    }

    fn report_backup(&mut self) {
        let now = Instant::now();
        let now_ms = self.backup_clock.ms(now);
        let empty = backup::Kept::default();
        for key in &self.backup_heads {
            if self.fenced.contains(key)
                || self.suspended_exports.contains(key)
                || self.recheck.contains(key)
            {
                continue;
            }
            let Some(stream) = self.streams.get_mut(key) else {
                continue;
            };
            let waiting = stream.waiting_to_admit();
            let end = stream.admitted_end();
            let advanced = stream.backup.observe(waiting, end, now_ms);
            let previous = self.backup_kept.get(key).unwrap_or(&empty);
            let status = stream.backup.status(
                previous.status.as_ref(),
                stream.stopped.as_ref().map(|(code, _)| code.as_str()),
                stream
                    .held_up
                    .as_ref()
                    .map(|(_, code)| code.as_str())
                    .or(stream.backup.retrying.then_some("unavailable")),
                advanced,
                now,
                &self.backup_clock,
            );
            let status_changed = status != previous.status;
            let next = backup::Kept {
                status,
                wait: stream.backup.waiting(),
            };
            if &next == previous {
                continue;
            }
            match backup::save(&self.export_journal.0, key, &next, status_changed, now_ms) {
                Ok(changed) => {
                    if changed && status_changed {
                        self.heads.backup_changed(key);
                    }
                    if next == empty {
                        self.backup_kept.remove(key);
                    } else {
                        self.backup_kept.insert(key.clone(), next);
                    }
                }
                Err(error) => {
                    tracing::warn!(target: "agent_streams", session = %key, %error, "couldn't record the chat's backup status")
                }
            }
        }
    }

    fn request(&mut self, request: Request) {
        match request {
            Request::Move(request) => self.move_request(*request),
            Request::Quiesce(key, reply) => {
                self.drain_completed_covers();
                self.fenced.insert(key.clone());
                self.recheck.remove(&key);
                if self.filling.as_ref() == Some(&key) {
                    self.filling = None;
                }
                for waiter in self.move_covers.remove(&key).unwrap_or_default() {
                    let _ = waiter.send(Err(stream_discarded()));
                }
                // A background export or cursor check can still write. Drain it before
                // the stream's cursor and Engram container are discarded.
                let drained = !self.streams.get(&key).is_some_and(|stream| stream.covering);
                if drained {
                    self.streams.remove(&key);
                }
                let _ = reply.send(drained);
            }
            Request::Resume(key) => {
                self.fenced.remove(&key);
                self.streams.remove(&key);
                self.cursors.forget_message_bytes(&key);
                self.swept = None;
            }
        }
    }

    fn drain_completed_covers(&mut self) {
        while let Some(result) = self.covers.try_join_next() {
            if let Ok((session, cursor, outcome, bytes, took)) = result {
                self.covered(&session, cursor, outcome, bytes, took);
            }
        }
    }

    fn move_request(&mut self, request: MoveRequest) {
        if request.export.is_some() {
            self.move_exports.push(request);
        } else {
            self.request_cover(request.head, request.waiter, request.version);
        }
    }

    fn request_export(&mut self, request: MoveRequest) {
        if request.waiter.is_closed() {
            return;
        }
        if self.fenced.contains(&request.head.session_ref) {
            let _ = request.waiter.send(Err(stream_discarded()));
            return;
        }
        if let Err(error) = self.check_stream_handoff(&request.head.session_ref) {
            let _ = request.waiter.send(Err(error));
            return;
        }
        let checking = self.recheck.contains(&request.head.session_ref);
        let MoveStream {
            key,
            cursors,
            stream,
        } = match self.move_stream_cursor(&request.head) {
            Ok(Some(selected)) => selected,
            Ok(None) => {
                let _ = request.waiter.send(Err(DoorError::new(
                    "unavailable",
                    "the session-ref stream is not ready for export",
                )));
                return;
            }
            Err(error) => {
                let _ = request
                    .waiter
                    .send(Err(DoorError::new("unavailable", error.to_string())));
                return;
            }
        };
        if stream.covering || checking {
            self.move_exports.push(request);
            return;
        }
        let MoveRequest {
            mut waiter, export, ..
        } = request;
        let export = export.expect("only snapshot appends are queued");
        let cursor = stream.cursor.clone().expect("move stream has a cursor");
        stream.covering = true;
        stream.offsets_watch = None;
        self.suspended_exports.insert(key.clone());
        self.recheck.remove(&key);
        let journal = self.export_journal.clone();
        let writer = Writer {
            door: self.writer.door.clone(),
            cursors,
        };
        self.covers.spawn(async move {
            let started = Instant::now();
            let mut cursor = cursor;
            // A caller can go away while Engram holds bytes ahead of the cursor.
            // Drop its payload; the next request reconciles from the durable prefix.
            let result = tokio::select! {
                biased;
                _ = waiter.closed() => None,
                result = append_runner_state(&writer, &mut cursor, journal, export) => Some(result),
            };
            if let Some(result) = result {
                let _ = waiter.send(result);
            }
            (key, cursor, Outcome::Done, 0, started.elapsed())
        });
    }

    /// Select the same completed session-ref stream and cursor store that prepare covered.
    fn move_stream_cursor(&mut self, head: &Head) -> Result<Option<MoveStream<'_>>, crate::Error> {
        if self.naming != ContainerNaming::SessionRef {
            return Ok(None);
        }
        let key = head.session_ref.clone();
        let stream = self
            .streams
            .entry(key.clone())
            .or_insert_with(|| Stream::new(head.clone()));
        if stream.cursor.is_none() {
            stream.cursor = self.cursors.load(&key)?;
            if unfinished_after_move(&self.export_journal, &key, stream.cursor.as_ref()) {
                self.recheck.insert(key.clone());
            }
        }
        if stream
            .cursor
            .as_ref()
            .is_none_or(|cursor| cursor.first_fill_end.is_none() || cursor.container != key)
        {
            return Ok(None);
        }
        Ok(Some(MoveStream {
            key,
            cursors: self.cursors.clone(),
            stream,
        }))
    }

    fn request_cover(&mut self, head: Head, waiter: Waiter, version: Option<String>) {
        if waiter.is_closed() {
            return;
        }
        if self.fenced.contains(&head.session_ref) {
            let _ = waiter.send(Err(stream_discarded()));
            return;
        }
        if let Err(error) = self.check_stream_handoff(&head.session_ref) {
            let _ = waiter.send(Err(error));
            return;
        }
        if self.naming != ContainerNaming::SessionRef {
            let _ = waiter.send(Err(stream_not_ready()));
            return;
        }
        let key = head.session_ref.clone();
        if !self.streams.contains_key(&key) {
            let mut stream = Stream::new(head.clone());
            match self.cursors.load(&key) {
                Ok(cursor) => {
                    if self.checks_first(&key, cursor.as_ref()) {
                        self.recheck.insert(key.clone());
                    }
                    stream.cursor = cursor;
                    let kept = self.backup_kept.get(&key).and_then(|entry| entry.wait);
                    stream.backup.seed(stream.admitted_end(), kept);
                }
                Err(error) => {
                    let _ = waiter.send(Err(DoorError::new("unavailable", error.to_string())));
                    return;
                }
            }
            self.streams.insert(key.clone(), stream);
        }
        let stream = self.streams.get_mut(&key).expect("stream installed");
        if self.recheck.contains(&key)
            || stream
                .cursor
                .as_ref()
                .is_none_or(|cursor| cursor.first_fill_end.is_none())
        {
            let _ = waiter.send(Err(stream_not_ready()));
            return;
        }
        if let Some((code, message)) = &stream.stopped {
            let _ = waiter.send(Err(DoorError::new(code, message.clone())));
            return;
        }
        if let Some(version) = version {
            stream.move_version = Some(version);
        }
        stream.head = head;
        stream.dirty = true;
        stream.retry_at = None;
        self.move_covers.entry(key).or_default().push(waiter);
    }

    fn has_work(&self, stream: &Stream) -> bool {
        let Some(cursor) = &stream.cursor else {
            return true;
        };
        stream.dirty
            || cursor.partial.is_some()
            || cursor.retention.is_some()
            || self.first_fill_pending(cursor)
    }

    fn first_fill_pending(&self, cursor: &Cursor) -> bool {
        self.naming == ContainerNaming::SessionRef && cursor.first_fill_end.is_none()
    }

    fn next_fill(&mut self, now: Instant) -> Option<String> {
        if let Some(key) = &self.filling {
            if self
                .streams
                .get(key)
                .is_some_and(|stream| !stream.covered() && stream.ready(now))
                && !self.recheck.contains(key)
                && !self.suspended_exports.contains(key)
            {
                return Some(key.clone());
            }
            // A fill that can't run now keeps its retry time, not the slot.
            self.filling = None;
        }
        let next = self
            .streams
            .iter()
            .filter(|(key, stream)| {
                !self.recheck.contains(*key)
                    && !self.suspended_exports.contains(*key)
                    && !stream.covered()
                    && stream.ready(now)
            })
            .max_by_key(|(_, stream)| stream.head.last_activity)
            .map(|(key, _)| key.clone())?;
        self.filling = Some(next.clone());
        Some(next)
    }

    fn idle_wait(&self) -> Duration {
        let now = Instant::now();
        let mut wait = self.pacing.sweep;
        for stream in self.streams.values() {
            if let Some(at) = stream.retry_at {
                wait = wait.min(at.saturating_duration_since(now));
            }
            if let Some(at) = stream.watch_retry_at.filter(|at| *at > now) {
                wait = wait.min(at - now);
            }
            if stream.stopped.is_none()
                && !stream.covering
                && (stream.dirty
                    || stream
                        .cursor
                        .as_ref()
                        .is_some_and(|c| c.retention.is_some() || self.first_fill_pending(c)))
            {
                wait = wait.min(self.pacing.poll);
            }
        }
        wait.max(Duration::from_millis(10))
    }

    /// Whether a stored cursor is compared with Engram before anything is sent from it.
    fn checks_first(&self, key: &str, cursor: Option<&Cursor>) -> bool {
        self.restored && cursor.is_some()
            || unfinished_after_move(&self.export_journal, key, cursor)
    }

    fn check_stream_handoff(&self, key: &str) -> Result<(), DoorError> {
        if crate::agent_data::receive::handoff::fenced(
            &self.export_journal.0,
            key,
            self.naming == ContainerNaming::SessionRef,
        )
        .map_err(|error| DoorError::new("unavailable", error.to_string()))?
        {
            return Err(DoorError::new(
                "stream_handoff_pending",
                "the moved stream cannot be written here until Engram hands it off",
            ));
        }
        Ok(())
    }

    /// Find new sessions to stream, and streams whose harness data grew.
    async fn sweep(&mut self) {
        let heads = match self.heads.heads().await {
            Ok(heads) => heads,
            Err(error) => {
                tracing::warn!(target: "agent_streams", %error, "couldn't list the sessions to stream");
                return;
            }
        };
        let moving = match crate::agent_data::receive::handoff::fences(
            &self.export_journal.0,
            self.naming == ContainerNaming::SessionRef,
        ) {
            Ok(keys) => keys,
            Err(error) => {
                tracing::warn!(target: "agent_streams", %error, "couldn't read the moved-stream write fences");
                return;
            }
        };
        // The container still holds an earlier session of the same name.
        let owed = match super::discard::owed(&self.export_journal.0) {
            Ok(keys) => keys,
            Err(error) => {
                tracing::warn!(target: "agent_streams", %error, "couldn't read the owed stream discards");
                return;
            }
        };
        let now = Instant::now();
        let due = |stream: &Stream| stream.ask_again.is_some_and(|at| at <= now);
        let left = match crate::agent_data::receive::handoff::moved_away(&self.export_journal.0) {
            Ok(keys) => keys,
            Err(error) => {
                tracing::warn!(target: "agent_streams", %error, "couldn't read which chats moved away");
                return;
            }
        };
        self.backup_heads.clear();
        for head in heads {
            if self.fenced.contains(&head.session_ref)
                || moving.contains(&head.session_ref)
                || owed.contains(&head.session_ref)
            {
                continue;
            }
            if !left.contains(&head.session_ref) {
                self.backup_heads.insert(head.session_ref.clone());
            }
            match self.streams.get_mut(&head.session_ref) {
                Some(stream) => {
                    if self.heads.follows_folder()
                        && head.harness == crate::runner::host::PI
                        && stream.head.project_root != head.project_root
                    {
                        // Pi may change only the first line at the same file path and
                        // byte length. Compare the prefix even when its tail still fits.
                        stream.dirty = true;
                        stream.full_scan = true;
                        stream.head.project_root.clone_from(&head.project_root);
                    }
                    if matches!((&stream.head.source, &head.source),
                        (Source::File { path: old }, Source::File { path: new })
                        | (Source::Journal { file: old, .. }, Source::Journal { file: new, .. })
                            if old != new)
                    {
                        stream.dirty = true;
                        stream.full_scan = true;
                    }
                    stream.head.last_activity = head.last_activity;
                    stream.head.source = head.source;
                    if due(stream) && !left.contains(&head.session_ref) {
                        stream.ask_again = None;
                        stream.asked_again = true;
                        stream.stopped = None;
                        stream.dirty = true;
                    }
                }
                None => {
                    let key = head.session_ref.clone();
                    let mut stream = Stream::new(head);
                    match self.cursors.load(&key) {
                        Ok(cursor) => {
                            if self.checks_first(&key, cursor.as_ref()) {
                                self.recheck.insert(key.clone());
                            }
                            stream.cursor = cursor;
                            let kept = self.backup_kept.get(&key).and_then(|entry| entry.wait);
                            stream.backup.seed(stream.admitted_end(), kept);
                        }
                        Err(error) => {
                            tracing::warn!(target: "agent_streams", session = %key, %error, "couldn't read a stream's cursor");
                            continue;
                        }
                    }
                    self.streams.insert(key, stream);
                }
            }
        }
        // A file that grew past its stream, or a database whose session has newer rows:
        // a size, or one indexed read of the newest `seq`, per stream.
        let records: Vec<(String, std::path::PathBuf, String)> = self
            .streams
            .iter()
            .filter(|(_, stream)| !stream.dirty && stream.cursor.is_some())
            .filter_map(|(key, stream)| match &stream.head.source {
                Source::Records {
                    database, native, ..
                } => Some((key.clone(), database.clone(), native.clone())),
                Source::File { .. } | Source::Journal { .. } => None,
            })
            .collect();
        let newest = tokio::task::spawn_blocking(move || super::records::newest(&records))
            .await
            .unwrap_or_default();
        for (key, stream) in self.streams.iter_mut() {
            if stream.dirty {
                continue;
            }
            let Some(cursor) = &stream.cursor else {
                continue;
            };
            stream.dirty = match (&stream.head.source, &cursor.position) {
                (Source::File { path }, Position::File { offset, .. }) => {
                    std::fs::metadata(path).is_ok_and(|meta| meta.len() != *offset)
                }
                (Source::Records { .. }, Position::Records { seq, .. }) => {
                    newest.get(key).is_some_and(|newest| newest > seq)
                }
                (Source::Journal { file, .. }, _) => stream.stamp != Some(stamp(file)),
                _ => false,
            };
        }
    }

    fn take_notes(&mut self) {
        let notes = std::mem::take(&mut *self.inbox.lock().unwrap_or_else(|p| p.into_inner()));
        for (session, change) in notes {
            let Some(stream) = self.streams.get_mut(&session) else {
                // A session the producer doesn't know yet is found by the next sweep.
                if change == Change::Finished {
                    self.swept = None;
                }
                continue;
            };
            stream.dirty = true;
            match change {
                Change::Finished => {}
                Change::RunEnded
                    if matches!(stream.head.source, Source::Records { .. })
                        && stream
                            .compared
                            .is_some_and(|last| last.at.elapsed() < self.pacing.compare_all) =>
                {
                    stream.run_ended = true;
                }
                Change::RunEnded => {
                    stream.removals = true;
                    stream.full_scan = true;
                    stream.scan = None;
                }
                Change::Removed => stream.removals = true,
            }
        }
    }

    /// The bytes this stream may admit now: its own window less what it is ahead of the
    /// cloud, and the total window less what every stream of its kind is ahead.
    fn room(&self, key: &str) -> u64 {
        // A move waits for the end of the stream, not for its upload.
        if self.move_covers.contains_key(key) {
            return u64::MAX;
        }
        let stream = &self.streams[key];
        let covered = stream.covered();
        let (window, total) = if covered {
            (self.pacing.steady_window, self.pacing.steady_total)
        } else {
            (self.pacing.first_fill_window, self.pacing.first_fill_total)
        };
        let ahead_all: u64 = self
            .streams
            .values()
            .filter(|other| other.covered() == covered)
            .map(Stream::ahead)
            .sum();
        window
            .saturating_sub(stream.ahead())
            .min(total.saturating_sub(ahead_all))
    }

    fn ended_watches(&mut self) -> bool {
        let mut stopped = Vec::new();
        for (key, stream) in &mut self.streams {
            let Some(watch) = &stream.offsets_watch else {
                continue;
            };
            let (end, had_notice) = {
                let reading = watch.reading.borrow();
                (reading.end.clone(), reading.latest.is_some())
            };
            let Some(error) = end else { continue };
            let lived = watch.opened.elapsed();
            stream.offsets_watch = None;
            // A handoff is a writer stop, not an unavailable notification path.
            if error.code == "container_handed_off" {
                stopped.push((key.clone(), error));
                continue;
            }
            if had_notice {
                stream.polled = None; // Poll now instead of waiting out the slow backstop.
                if lived >= self.pacing.backoff_max {
                    stream.watch_backoff = Duration::ZERO;
                }
            }
            stream.watch_backoff = if stream.watch_backoff.is_zero() {
                self.pacing.backoff_start
            } else {
                (stream.watch_backoff * 2).min(self.pacing.backoff_max)
            };
            stream.watch_retry_at =
                Some(Instant::now() + retry_pause(&error, stream.watch_backoff));
        }
        let mut worked = false;
        for (key, error) in stopped {
            worked |= self.settle(&key, Outcome::refused(OFFSETS_WATCH, error));
        }
        worked
    }

    fn release_watches(&mut self) -> bool {
        let unused: Vec<_> = self
            .streams
            .iter()
            .filter(|(key, stream)| {
                (stream.offsets_watch.is_some() || stream.waiting_for_watch_slot)
                    && (stream.stopped.is_some()
                        || stream.covering
                        || self.recheck.contains(*key)
                        || !self.has_work(stream)
                        || (self.room(key) != 0
                            && stream.cursor.as_ref().is_none_or(|c| c.retention.is_none())))
            })
            .map(|(key, _)| key.clone())
            .collect();
        let mut released = false;
        for key in unused {
            let stream = self.streams.get_mut(&key).expect("present");
            released |= stream.offsets_watch.take().is_some();
            stream.waiting_for_watch_slot = false;
        }
        let waiting = self
            .streams
            .values()
            .filter(|stream| stream.waiting_for_watch_slot)
            .count();
        let now = Instant::now();
        if waiting > 0
            && self
                .logged_watch_slots
                .is_none_or(|at| now.duration_since(at) >= WATCH_SLOT_LOG_INTERVAL)
        {
            self.logged_watch_slots = Some(now);
            tracing::info!(target: "agent_streams", polling_streams = waiting, limit = OFFSET_WATCH_LIMIT,
                "Engram offsets watch slots full; remaining streams are polling");
        }
        released && waiting > 0
    }

    fn start_offsets_watch(&mut self, key: &str, container: &str, now: Instant) {
        let stream = &self.streams[key];
        if stream.offsets_watch.is_some() || stream.watch_retry_at.is_some_and(|at| now < at) {
            return;
        }
        let has_slot = self
            .streams
            .values()
            .filter(|stream| stream.offsets_watch.is_some())
            .count()
            < OFFSET_WATCH_LIMIT;
        let stream = self.streams.get_mut(key).expect("present");
        stream.waiting_for_watch_slot = !has_slot;
        if !has_slot {
            return;
        }
        stream.watch_retry_at = None;
        let (publish, reading) = tokio::sync::watch::channel(WatchReading::default());
        let door = self.writer.door.clone();
        let wake = self.wake.clone();
        let container = container.to_owned();
        let task = tokio::spawn(async move {
            let end = door
                .follow_offsets(&container, &|offsets| {
                    publish.send_modify(|reading| reading.latest = Some(offsets));
                    wake.notify_one();
                })
                .await;
            publish.send_modify(|reading| reading.end = Some(end));
            wake.notify_one();
        });
        stream.offsets_watch = Some(OffsetsWatch {
            opened: now,
            reading,
            task,
        });
    }

    async fn refresh_offsets(&mut self, key: &str, cursor: &mut Cursor) -> Outcome {
        let now = Instant::now();
        self.start_offsets_watch(key, &cursor.container, now);
        let stream = self.streams.get_mut(key).expect("present");
        let mut interval = self.pacing.poll;
        let mut since = stream.polled;
        if let Some(watch) = &stream.offsets_watch {
            let (latest, end) = {
                let reading = watch.reading.borrow();
                (reading.latest, reading.end.clone())
            };
            if end.is_none() {
                since = since.max(Some(watch.opened));
                if let Some(offsets) = latest {
                    interval = OFFSET_BACKSTOP;
                    // A notice can race our own admit or cover. It may grant room at
                    // the same end, but only a fresh unary read can trigger recovery.
                    if offsets.durable_offset == cursor.end && offsets.covered() > cursor.cloud {
                        return self.writer.observed(cursor, offsets).await;
                    }
                }
            }
            // A terminal may have arrived after this round started. Leave it for
            // ended_watches to handle before falling back on the next round.
            else {
                return Outcome::Waiting;
            }
        }
        if since.is_some_and(|at| now.duration_since(at) < interval) {
            return Outcome::Done;
        }
        stream.polled = Some(now);
        self.writer.poll(cursor).await
    }

    /// One pass for one stream. Answers whether it admitted or changed anything.
    async fn pass(&mut self, key: &str) -> bool {
        let Some(stream) = self.streams.get(key) else {
            return false;
        };
        let head = stream.head.clone();
        if stream.cursor.is_none() {
            let Some(host_version) = self.hosts.version(&head).await else {
                return self.settle(
                    key,
                    Outcome::Retry(DoorError::new(
                        "unavailable",
                        "the OpenCode 2 server's version can't be read yet",
                    )),
                );
            };
            let container = self.naming.container(&head.session_ref);
            let cursor = Cursor::first(&head, container, host_version);
            if let Err(error) = self.cursors.create(&cursor) {
                tracing::warn!(target: "agent_streams", session = %key, %error, "couldn't record a new stream");
                return false;
            }
            self.streams.get_mut(key).expect("present").cursor = Some(cursor);
        }
        let mut cursor = self.streams[key].cursor.clone().expect("set above");
        // A snapshot's checkpoint and trim come before anything new.
        let mut retention_waiting = false;
        if cursor.retention.is_some() {
            let outcome = self.writer.retain(&mut cursor).await;
            self.streams.get_mut(key).expect("present").cursor = Some(cursor.clone());
            if !matches!(outcome, Outcome::Done | Outcome::Waiting) {
                return self.settle(key, outcome);
            }
            retention_waiting = outcome == Outcome::Waiting && !self.move_covers.contains_key(key);
        }
        let mut room = self.room(key);
        if room == 0 || retention_waiting {
            let outcome = self.refresh_offsets(key, &mut cursor).await;
            self.streams.get_mut(key).expect("present").cursor = Some(cursor.clone());
            if outcome != Outcome::Done {
                return self.settle(key, outcome);
            }
            if retention_waiting
                && cursor
                    .retention
                    .as_ref()
                    .is_some_and(|r| cursor.cloud >= r.end)
            {
                let outcome = self.writer.retain(&mut cursor).await;
                self.streams.get_mut(key).expect("present").cursor = Some(cursor.clone());
                if outcome != Outcome::Done {
                    return self.settle(key, outcome);
                }
            }
            room = self.room(key);
            if room == 0 {
                return false;
            }
        }
        let stream = self.streams.get_mut(key).expect("present");
        if let Source::Journal { file, .. } = &stream.head.source {
            // Taken before the read, so a write during it is found by the next sweep.
            stream.stamp = Some(stamp(file));
        }
        let produced = match self.derive(key, &cursor, room).await {
            Ok(produced) => produced,
            Err(SourceError::Busy(why)) => {
                tracing::debug!(target: "agent_streams", session = %key, why, "harness data busy");
                return self.settle(key, Outcome::Retry(DoorError::new("unavailable", why)));
            }
            Err(SourceError::MoveFileMissing) => {
                for waiter in self.move_covers.remove(key).unwrap_or_default() {
                    let _ = waiter.send(Err(DoorError::new(
                        STREAM_SOURCE_MISSING,
                        "the harness session file is missing; the stream may not hold its tail",
                    )));
                }
                // Leave the writer running; the next round can treat the missing file
                // as it would for any ordinary backup.
                return true;
            }
            Err(SourceError::Unsupported { code, message }) => {
                return self.settle(key, Outcome::stop(code, message));
            }
        };
        let mut frames = produced.frames;
        let noted = if cursor.end == 0 && cursor.partial.is_none() {
            frames.insert(0, self.header(&cursor));
            None
        } else {
            self.note_version(&head, &cursor, &mut frames).await
        };
        let had_frames = !frames.is_empty();
        let started = cursor.end;
        let mut pending = self.streams.get_mut(key).expect("present").pending.take();
        let outcome = self
            .writer
            .write(&mut cursor, frames, room, &mut pending)
            .await;
        let stream = self.streams.get_mut(key).expect("present");
        stream.pending = pending;
        stream.cursor = Some(cursor.clone());
        if outcome == Outcome::Done {
            stream.scan = produced.scan;
        }
        if outcome == Outcome::Done && produced.caught_up {
            if let Position::Records {
                seq, time_updated, ..
            } = cursor.position
            {
                if stream.full_scan {
                    stream.compared = Some(Compared {
                        at: Instant::now(),
                        stamp: time_updated,
                        seq,
                    });
                } else if let Some(last) = stream.compared.as_mut().filter(|_| stream.run_ended) {
                    last.seq = seq;
                }
            }
            stream.dirty = false;
            stream.removals = false;
            stream.full_scan = false;
            stream.run_ended = false;
        }
        let moved = cursor.end != started;
        if let Some((end, version)) = noted.filter(|(end, _)| *end <= cursor.end) {
            if let Err(error) = super::version::remember(&self.export_journal.0, key, end, &version)
            {
                tracing::warn!(target: "agent_streams", session = %key, %error, "a noted server version will be noted again");
            }
        }
        let caught_up = outcome == Outcome::Done && produced.caught_up;
        let worked = self.settle(key, outcome) || moved;
        // A first fill covers once: when it is fully admitted, or its window is full.
        let stream = &self.streams[key];
        let moving = self.move_covers.contains_key(key);
        let final_cover = moving && caught_up && cursor.partial.is_none();
        let finish_fill = self.first_fill_pending(&cursor) && caught_up && cursor.partial.is_none();
        let should_cover = final_cover
            || finish_fill
            || (!stream.covered()
                && (caught_up || (self.room(key) == 0 && cursor.cloud < cursor.end)));
        if stream.stopped.is_none() && !stream.covering && should_cover {
            self.start_cover(key, final_cover, finish_fill);
        }
        worked || (had_frames && moved) || produced.progressed
    }

    fn bind_fragments(&mut self) {
        if let Some(Ok(result)) = self.fragment_binds.try_join_next() {
            self.fragment_bound(result);
        }
        if !self.fragment_binds.is_empty() {
            return;
        }
        let FragmentCapability::Provided(engram) = self.writer.door.fragment_capability() else {
            return;
        };
        let now = Instant::now();
        for (key, stream) in &self.streams {
            if self.fenced.contains(key)
                || self.suspended_exports.contains(key)
                || stream.fragment_bound.as_ref() == Some(&engram)
                || stream
                    .fragment_retry
                    .as_ref()
                    .is_some_and(|(run, at, _)| *run == engram && *at > now)
            {
                continue;
            }
            let Some(cursor) = &stream.cursor else {
                continue;
            };
            let Ok(Some((record, first_message))) = self
                .export_journal
                .0
                .with_read(|conn| crate::runner::store::fragment_binding(conn, key))
            else {
                continue;
            };
            let header = serde_json::json!({"v": 1, "harness": record.harness, "session": key});
            let lifetime = record.incarnation();
            let alive_since = first_message.unwrap_or_else(|| thalamus_harness_support::now().0);
            let door = self.writer.door.clone();
            let container = cursor.container.clone();
            let key = key.clone();
            self.fragment_binds.spawn(async move {
                let call = door.fragment_bind(&engram, &container, &lifetime, header, alive_since);
                let result = tokio::time::timeout(FRAGMENT_BIND_BUDGET, call)
                    .await
                    .unwrap_or_else(|_| {
                        Err(DoorError::new("unavailable", "fragment bind timed out"))
                    });
                (key, container, lifetime, engram, result)
            });
            break;
        }
    }

    fn fragment_bound(&mut self, (key, container, lifetime, engram, result): BindResult) {
        if self.writer.door.fragment_capability() != FragmentCapability::Provided(engram.clone())
            || self.fenced.contains(&key)
            || self.suspended_exports.contains(&key)
        {
            return;
        }
        let Some(stream) = self.streams.get_mut(&key).filter(|stream| {
            stream
                .cursor
                .as_ref()
                .is_some_and(|cursor| cursor.container == container)
        }) else {
            return;
        };
        let still_current = self.export_journal.0.with_read(|conn| {
            Ok(crate::runner::store::fragment_binding(conn, &key)?
                .is_some_and(|(record, _)| record.incarnation() == lifetime))
        });
        if !matches!(still_current, Ok(true)) {
            return;
        }
        match result {
            Ok(()) => {
                stream.fragment_bound = Some(engram);
                stream.fragment_retry = None;
            }
            Err(error) => {
                let delay = stream
                    .fragment_retry
                    .as_ref()
                    .filter(|(run, _, _)| *run == engram)
                    .map_or(FRAGMENT_BIND_BUDGET, |(_, _, last)| {
                        (*last * 2).min(FRAGMENT_BIND_BACKOFF)
                    });
                stream.fragment_retry = Some((engram, Instant::now() + delay, delay));
                if self.fragment_warnings.insert(key) {
                    tracing::warn!(target: "agent_streams", code = super::door::fragment_error_code(&error.code),
                        "couldn't name the chat to the backup; will try again");
                }
            }
        }
    }

    /// Before a server of another version writes on, say so in the stream. Answers where the
    /// note ends, and the version.
    async fn note_version(
        &self,
        head: &Head,
        cursor: &Cursor,
        frames: &mut Vec<Out>,
    ) -> Option<(u64, String)> {
        let Position::Records { since_snapshot, .. } = &cursor.position else {
            return None;
        };
        // A half sent frame goes on alone, and a snapshot starts the stream anew.
        if cursor.partial.is_some() || frames.first().is_none_or(|first| first.snapshot) {
            return None;
        }
        let version = self.hosts.version(head).await?;
        let store = &self.export_journal.0;
        if !super::version::needs_note(store, cursor, *since_snapshot, &version).ok()? {
            return None;
        }
        let payload = super::version::note(&version);
        let bytes = (super::frame::HEADER_LEN + payload.len()) as u64;
        frames.insert(
            0,
            Out {
                kind: Kind::RecordRemove,
                payload,
                after: cursor.position.clone(),
                ids: IdChanges::default(),
                snapshot: false,
            },
        );
        for frame in frames {
            if let Position::Records { since_snapshot, .. } = &mut frame.after {
                *since_snapshot += bytes;
            }
        }
        Some((cursor.end + bytes, version))
    }

    fn header(&self, cursor: &Cursor) -> Out {
        let now = crate::now().0;
        #[cfg(test)]
        let now = self.header_time.unwrap_or(now);
        let payload = serde_json::to_vec(&serde_json::json!({
            "format": super::frame::FRAME_VERSION,
            "harness": cursor.harness,
            "session_ref": cursor.session_ref,
            "native_session": cursor.native_session,
            "host_version": cursor.host_version,
            "created_at_ms": now,
        }))
        .expect("a header encodes");
        Out {
            kind: Kind::Header,
            payload,
            after: cursor.position.clone(),
            ids: IdChanges::default(),
            snapshot: false,
        }
    }

    /// Derive the frames past the cursor's position, off this task's thread. A stream that
    /// isn't covered is covered once it fills its `room`.
    async fn derive(&self, key: &str, cursor: &Cursor, room: u64) -> Result<Produced, SourceError> {
        let stream = &self.streams[key];
        let budget = self.pacing.pass_budget;
        let cover_at = if cursor.covered { u64::MAX } else { room };
        match stream.head.source.clone() {
            Source::File { path } => {
                if cursor.partial.is_some() && stream.pending.is_some() {
                    return Ok(Produced {
                        frames: Vec::new(),
                        caught_up: false,
                        ..Produced::default()
                    });
                }
                let position = cursor.position.clone();
                let partial = cursor.partial.clone();
                let full_check = stream.full_scan;
                let missing_file = self.missing_file(key, cursor);
                tokio::task::spawn_blocking(move || {
                    super::files::produce(super::files::Input {
                        path: &path,
                        position: &position,
                        full_check,
                        cover_at,
                        missing_file,
                        budget,
                        partial: partial.as_ref(),
                    })
                })
                .await
                .map_err(|error| SourceError::Busy(error.to_string()))?
            }
            Source::Records {
                database,
                native,
                server,
            } => {
                let info = self
                    .hosts
                    .session_info(&server, &native)
                    .await
                    .map_err(SourceError::Busy)?
                    .ok_or_else(|| SourceError::Busy("the server holds no such session".into()))?;
                let cursors = self.cursors.clone();
                let session_ref = key.to_owned();
                let position = cursor.position.clone();
                let partial = cursor.partial.clone();
                let filling =
                    stream.full_scan && (!cursor.covered || self.first_fill_pending(cursor));
                let edits = match (stream.full_scan, stream.compared) {
                    // No pass of this fill has compared yet, so the comparison leaves out no
                    // row, however old its last edit is.
                    (true, None) if filling => Edits::All { since: i64::MIN },
                    (true, last) => Edits::All {
                        // The module hasn't compared this session since it started. Before the
                        // restart it compared all rows at least once in this time, so older
                        // ones need no second look.
                        since: last.map_or_else(
                            || {
                                let Position::Records { time_updated, .. } = &position else {
                                    return i64::MIN;
                                };
                                let ago = self.pacing.compare_all.as_millis();
                                time_updated.saturating_sub(i64::try_from(ago).unwrap_or(i64::MAX))
                            },
                            |last| last.stamp,
                        ),
                    },
                    (false, Some(last)) if stream.run_ended => Edits::Run { after: last.seq },
                    _ => Edits::Recent,
                };
                let removals = stream.removals;
                let ratio = self.pacing.snapshot_ratio;
                tokio::task::spawn_blocking(move || {
                    let busy = |error: crate::Error| SourceError::Busy(error.to_string());
                    let message_bytes = cursors.message_bytes(&session_ref).map_err(busy)?;
                    super::records::produce(super::records::Input {
                        database: &database,
                        native: &native,
                        position: &position,
                        cursors: &cursors,
                        session_ref: &session_ref,
                        message_bytes,
                        info: &info,
                        edits,
                        filling,
                        cover_at,
                        partial: partial.as_ref(),
                        check_removals: removals,
                        budget,
                        snapshot_ratio: ratio,
                    })
                })
                .await
                .map_err(|error| SourceError::Busy(error.to_string()))?
            }
            source @ Source::Journal { .. } => {
                // The frame that is only partly in the stream goes on from memory.
                if cursor.partial.is_some() && stream.pending.is_some() {
                    return Ok(Produced::default());
                }
                let host = self
                    .hosts
                    .journals()
                    .ok_or_else(|| SourceError::Busy("this chat's host isn't running".into()))?;
                let cursors = self.cursors.clone();
                let session_ref = key.to_owned();
                let position = cursor.position.clone();
                let partial = cursor.partial.clone();
                let full_scan = stream.full_scan;
                let removals = stream.removals;
                let scan = stream.scan.clone();
                let missing_file = self.missing_file(key, cursor);
                tokio::task::spawn_blocking(move || {
                    let rules = host.rules(&source).map_err(SourceError::Busy)?;
                    let Source::Journal { file, .. } = &source else {
                        unreachable!("matched above")
                    };
                    super::journal::produce(super::journal::Input {
                        file,
                        rules: rules.as_ref(),
                        position: &position,
                        held: &super::journal::Streamed {
                            cursors: &cursors,
                            session_ref: &session_ref,
                        },
                        full_scan,
                        scan,
                        check_removals: removals,
                        missing_file,
                        budget,
                        partial: partial.as_ref(),
                    })
                })
                .await
                .map_err(|error| SourceError::Busy(error.to_string()))?
            }
        }
    }

    fn missing_file(&self, key: &str, cursor: &Cursor) -> super::files::MissingFile {
        if self.move_covers.contains_key(key) {
            super::files::MissingFile::RefuseMove
        } else if self.first_fill_pending(cursor) {
            super::files::MissingFile::RetryFill
        } else {
            super::files::MissingFile::Allow
        }
    }

    fn start_cover(&mut self, key: &str, final_cover: bool, finish_fill: bool) {
        let stream = self.streams.get_mut(key).expect("present");
        let Some(cursor) = stream.cursor.clone() else {
            return;
        };
        stream.covering = true;
        if self.filling.as_deref() == Some(key) {
            self.filling = None;
        }
        let writer = Writer {
            door: self.writer.door.clone(),
            cursors: self.cursors.clone(),
        };
        let key = key.to_owned();
        let container = final_cover.then(|| move_container(&key));
        let waiters = if final_cover {
            self.move_covers.remove(&key).unwrap_or_default()
        } else {
            Vec::new()
        };
        let version = if final_cover {
            stream.move_version.take()
        } else {
            None
        };
        // Only an upload tells anything about its rate.
        let bytes = match final_cover {
            true => 0,
            false => cursor.end.saturating_sub(cursor.cloud),
        };
        self.covers.spawn(async move {
            let started = Instant::now();
            let mut cursor = cursor;
            let outcome = if container.as_ref().is_some_and(|id| id != &cursor.container) {
                Outcome::Retry(DoorError::new(
                    "unavailable",
                    "the stream cursor names a different Engram container",
                ))
            } else {
                match &container {
                    Some(_) => writer.poll(&mut cursor).await,
                    None => writer.cover(&mut cursor).await,
                }
            };
            let outcome = if finish_fill && outcome == Outcome::Done {
                if cursor.cloud < cursor.end {
                    Outcome::Retry(DoorError::new(
                        "unavailable",
                        "Engram did not cover the first fill's end",
                    ))
                } else if let Err(error) = writer.cursors.finish_first_fill(&cursor) {
                    Outcome::Retry(DoorError::new(
                        "unavailable",
                        format!("cursor write failed: {error}"),
                    ))
                } else {
                    cursor.first_fill_end = Some(cursor.end);
                    outcome
                }
            } else {
                outcome
            };
            if !waiters.is_empty() {
                let mut covered = match &outcome {
                    Outcome::Done => {
                        writer
                            .door
                            .digest(
                                container
                                    .as_deref()
                                    .expect("move cover mapped its container"),
                                Some(cursor.end),
                            )
                            .await
                    }
                    Outcome::Retry(error) => Err(error.clone()),
                    Outcome::Stop { code, message } => Err(DoorError::new(code, message.clone())),
                    _ => Err(DoorError::new(
                        "unavailable",
                        "Engram doesn't hold the requested stream end",
                    )),
                };
                if let Some(version) =
                    version.filter(|version| covered.is_ok() && *version != cursor.host_version)
                {
                    match writer.cursors.note_move_version(&key, &version) {
                        Ok(()) => cursor.host_version = version,
                        Err(error) => {
                            covered = Err(DoorError::new("unavailable", error.to_string()))
                        }
                    }
                }
                for waiter in waiters {
                    let _ = waiter.send(covered.clone());
                }
            }
            (key, cursor, outcome, bytes, started.elapsed())
        });
    }

    fn covered(&mut self, key: &str, cursor: Cursor, outcome: Outcome, bytes: u64, took: Duration) {
        if self.fenced.contains(key) {
            self.streams.remove(key);
            return;
        }
        let Some(stream) = self.streams.get_mut(key) else {
            return;
        };
        stream.covering = false;
        if outcome == Outcome::Done
            && self.naming == ContainerNaming::SessionRef
            && stream
                .cursor
                .as_ref()
                .is_some_and(|c| c.first_fill_end.is_none())
        {
            tracing::info!(target: "agent_streams", session = %key, harness = %cursor.harness,
                admitted_bytes = cursor.end, covered_bytes = cursor.cloud,
                cover_bytes = bytes, cover_ms = took.as_millis() as u64,
                complete = cursor.first_fill_end.is_some(), "head backup first-fill progress");
        }
        stream.cursor = Some(cursor);
        if outcome == Outcome::Done && !self.measured && bytes > 0 {
            self.measured = true;
            let rate = bytes as f64 / took.as_secs_f64().max(0.001);
            tracing::info!(target: "agent_streams", session = %key, bytes, took_ms = took.as_millis() as u64,
                bytes_per_second = rate as u64, "the first first-fill cover's upload rate");
        }
        self.settle(key, outcome);
    }

    /// Apply a pass's outcome to its stream. Answers whether the stream changed.
    fn settle(&mut self, key: &str, outcome: Outcome) -> bool {
        let stream = self.streams.get_mut(key).expect("present");
        match outcome {
            Outcome::Done => {
                stream.retry_at = None;
                stream.backoff = Duration::ZERO;
                let told = stream.held_up_long().is_some() || stream.asked_again;
                stream.held_up = None;
                stream.backup.retrying = false;
                stream.asked_again = false;
                if told {
                    self.report_stops();
                }
                false
            }
            Outcome::Waiting => false,
            Outcome::Retry(error) => {
                stream.backup.retrying = true;
                stream.backoff = if stream.backoff.is_zero() {
                    self.pacing.backoff_start
                } else {
                    (stream.backoff * 2).min(self.pacing.backoff_max)
                };
                let pause = retry_pause(&error, stream.backoff);
                stream.retry_at = Some(Instant::now() + pause);
                // The shared live door reports unavailable once per outage, not per stream.
                if error.code != "unavailable" {
                    tracing::info!(target: "agent_streams", session = %key, code = %error.code, error_message = %error.message,
                        backoff_ms = pause.as_millis() as u64, "stream paused; retrying later");
                    stream
                        .held_up
                        .get_or_insert_with(|| (Instant::now(), error.code.clone()));
                }
                if stream.held_up_long().is_some() {
                    self.report_stops();
                }
                if self.filling.as_deref() == Some(key) && !pause.is_zero() {
                    // Run another round before sleeping until this fill's retry.
                    self.filling = None;
                    true
                } else {
                    false
                }
            }
            Outcome::Stop { code, message } => {
                if code == "cut_pending_handoff" {
                    let cut =
                        crate::agent_data::receive::handoff::cut_id(&self.export_journal.0, key);
                    tracing::warn!(target: "agent_streams", session = %key, ?cut, %code, error_message = %message, "stream stopped while Engram hands off the cut");
                } else if super::refusals::ownership_stop(&code) || stream.asked_again {
                    tracing::debug!(target: "agent_streams", session = %key, %code, "stream handed off");
                } else {
                    tracing::error!(target: "agent_streams", session = %key, %code, error_message = %message, "stream stopped");
                }
                for waiter in self.move_covers.remove(key).unwrap_or_default() {
                    let _ = waiter.send(Err(DoorError::new(&code, message.clone())));
                }
                stream.ask_again = super::refusals::held_elsewhere(&code)
                    .then(|| Instant::now() + super::refusals::HELD_ELSEWHERE_RETRY);
                stream.stopped = Some((code, message));
                stream.backup.refused_at = Some(Instant::now());
                stream.retry_at = None;
                self.report_stops();
                true
            }
            Outcome::Rewound => {
                stream.dirty = true;
                stream.scan = None;
                stream.pending = None;
                true
            }
            Outcome::Reread => {
                stream.dirty = true;
                stream.scan = None;
                stream.pending = None;
                // Verify Engram's bytes before admitting again at its newer end.
                stream.retry_at = None;
                self.recheck.insert(key.to_owned());
                true
            }
        }
    }

    fn report_stops(&self) {
        let stopped: Vec<String> = self
            .streams
            .iter()
            .filter_map(|(key, stream)| match &stream.stopped {
                // After a move this is the usual answer. A chat that Engram was asked about
                // again still lives here.
                Some((code, _)) if super::refusals::ownership_stop(code) && !stream.asked_again => {
                    None
                }
                Some((code, _)) => Some(format!(
                    "agent stream stopped: {key}: {}",
                    backup::cause(code, false).code
                )),
                None => stream.held_up_long().map(|code| {
                    format!(
                        "not backed up for over an hour: {key}: {}",
                        backup::cause(code, true).code
                    )
                }),
            })
            .collect();
        (self.stops)(match stopped.as_slice() {
            [] => None,
            [one] => Some(one.clone()),
            [first, rest @ ..] => Some(format!("{first}; and {} more", rest.len())),
        });
    }

    /// After a store restore, or when Engram holds more of a stream than its cursor: check
    /// each cursor against Engram's offsets and digest, and where they disagree read the
    /// stream back and stand the cursor at Engram's end, verified. Never admits at a
    /// guessed offset.
    fn check(&mut self, now: Instant) -> bool {
        self.recheck.retain(|key| self.streams.contains_key(key));
        let keys: Vec<_> = self
            .recheck
            .iter()
            .filter(|key| !self.suspended_exports.contains(*key) && self.streams[*key].ready(now))
            .cloned()
            .collect();
        let worked = !keys.is_empty();
        for key in keys {
            let stream = self.streams.get_mut(&key).expect("present");
            let Some(mut cursor) = stream.cursor.clone() else {
                self.recheck.remove(&key);
                continue;
            };
            stream.covering = true;
            stream.retry_at = None;
            stream.offsets_watch = None;
            let mut recovery = stream.recovery.take();
            let source = stream.head.source.clone();
            let writer = Writer {
                door: self.check_door.clone(),
                cursors: self.cursors.clone(),
            };
            self.checks.spawn(async move {
                let outcome = if recovery.is_some() {
                    Outcome::Reread
                } else {
                    restore::verify(&writer, &mut cursor).await
                };
                let outcome = match outcome {
                    Outcome::Reread => {
                        restore::reread(&writer, &mut cursor, &source, &mut recovery).await
                    }
                    other => other,
                };
                (key, cursor, outcome, recovery)
            });
        }
        worked
    }

    fn checked(&mut self, (key, cursor, outcome, recovery): CheckResult) {
        if self.fenced.contains(&key) {
            self.streams.remove(&key);
            return;
        }
        let Some(stream) = self.streams.get_mut(&key) else {
            return;
        };
        stream.covering = false;
        stream.recovery = recovery;
        stream.cursor = Some(cursor);
        stream.full_scan = true;
        stream.scan = None;
        stream.removals = true;
        if matches!(
            outcome,
            Outcome::Done | Outcome::Rewound | Outcome::Stop { .. }
        ) {
            self.recheck.remove(&key);
            stream.retry_at = None;
            stream.backoff = Duration::ZERO;
        }
        self.settle(&key, outcome);
    }
}

/// The runner's backed-up sessions, read from its store. A session record is decoded again only
/// when its row changed.
pub struct RunnerHeads {
    store: Arc<SqliteStore>,
    runner: Weak<crate::runner::Runner>,
    cache: Arc<Mutex<HeadCache>>,
}

#[derive(Default)]
struct HeadCache {
    seen: HashMap<String, (i64, Option<Head>)>,
    #[cfg(any(test, feature = "test-seams"))]
    decode_thread: Option<std::thread::ThreadId>,
    #[cfg(any(test, feature = "test-seams"))]
    decodes: usize,
    #[cfg(any(test, feature = "test-seams"))]
    eviction_checks: usize,
}

impl RunnerHeads {
    pub fn new(store: Arc<SqliteStore>, runner: &Arc<crate::runner::Runner>) -> Self {
        Self {
            store,
            runner: Arc::downgrade(runner),
            cache: Arc::default(),
        }
    }
}

#[async_trait::async_trait]
impl Heads for RunnerHeads {
    fn backup_changed(&self, session_ref: &str) {
        if let Some(runner) = self.runner.upgrade() {
            runner.store.window_changed(session_ref);
        }
    }

    fn follows_folder(&self) -> bool {
        self.runner
            .upgrade()
            .is_some_and(|runner| runner.follows_folder())
    }

    async fn heads(&self) -> Result<Vec<Head>, crate::Error> {
        let Some(runner) = self.runner.upgrade() else {
            return Ok(Vec::new());
        };
        let store = self.store.clone();
        let cache = self.cache.clone();
        tokio::task::spawn_blocking(move || {
            let mut cache = cache.lock().unwrap_or_else(|p| p.into_inner());
            let rows: Vec<(String, i64)> = store.with_read(|conn| {
                conn.prepare("SELECT session_ref, updated_at FROM harness_runner_session")?
                    .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
                    .collect::<rusqlite::Result<Vec<_>>>()
            })?;
            let refs: HashSet<_> = rows.iter().map(|(reference, _)| reference).collect();
            #[cfg(any(test, feature = "test-seams"))]
            let mut eviction_checks = 0;
            cache.seen.retain(|key, _| {
                #[cfg(any(test, feature = "test-seams"))]
                {
                    eviction_checks += 1;
                }
                refs.contains(key)
            });
            #[cfg(any(test, feature = "test-seams"))]
            {
                cache.eviction_checks += eviction_checks;
            }
            let mut heads = Vec::new();
            for (session_ref, updated) in rows {
                // An empty chat must never overwrite or shorten its stream.
                if runner.is_returning(&session_ref) || runner.is_deleted_wait(&session_ref) {
                    continue;
                }
                if let Some((at, head)) = cache.seen.get(&session_ref) {
                    if *at == updated {
                        heads.extend(head.clone());
                        continue;
                    }
                }
                #[cfg(any(test, feature = "test-seams"))]
                {
                    cache.decode_thread.replace(std::thread::current().id());
                    cache.decodes += 1;
                }
                let head = match runner.session(&session_ref) {
                    Ok(Some(record)) => head_of(&session_ref, &record),
                    _ => None,
                };
                heads.extend(head.clone());
                cache.seen.insert(session_ref, (updated, head));
            }
            Ok(heads)
        })
        .await?
    }
}

pub fn head_of(session_ref: &str, record: &crate::runner::SessionRecord) -> Option<Head> {
    if !super::backs_up(record) {
        return None;
    }
    let (source, native) = Source::of(record.content.as_ref()?)?;
    Some(Head {
        session_ref: session_ref.to_owned(),
        harness: record.harness.clone(),
        native,
        source,
        project_root: record.project_root.clone(),
        last_activity: record.last_activity,
    })
}

/// For tests: the hosts of sessions kept in files: no session info, and one version for the header.
#[cfg(any(test, feature = "test-seams"))]
pub struct FileHosts(pub String);

#[cfg(any(test, feature = "test-seams"))]
#[async_trait::async_trait]
impl Hosts for FileHosts {
    async fn session_info(&self, _server: &str, _native: &str) -> Result<Option<Vec<u8>>, String> {
        Ok(None)
    }
    async fn version(&self, _head: &Head) -> Option<String> {
        Some(self.0.clone())
    }
}

#[cfg(test)]
mod head_discovery_tests {
    use super::*;

    fn seed_session_rows(store: &SqliteStore, count: usize) {
        store
            .with_conn_fenced(|tx| {
                for id in 0..count {
                    tx.execute(
                        "INSERT INTO harness_runner_session(session_ref, record, updated_at)
                     VALUES (?1, '{}', 0)",
                        [format!("cached-{id}")],
                    )?;
                }
                Ok(())
            })
            .unwrap();
    }

    #[tokio::test]
    async fn session_decode_runs_off_the_async_producer_thread() {
        let fixture = crate::runner::stand_in::fixture();
        seed_session_rows(&fixture.store, 1);
        let heads = RunnerHeads::new(fixture.store.clone(), &fixture.runner);
        assert!(heads.heads().await.unwrap().is_empty());
        assert_ne!(
            heads.cache.lock().unwrap().decode_thread.unwrap(),
            std::thread::current().id()
        );
    }

    /// Some hundred chats that ask for a backup and rest: a sweep decodes no record and asks
    /// Engram nothing.
    #[tokio::test]
    async fn idle_chats_cost_a_sweep_no_decoding_and_no_door_call() {
        use crate::agent_streams::stand_in::StandInDoor;
        use crate::runner::{host::PI, stand_in, store::harness_content::ContentLocator};
        use crate::test_assembly::StoreAssembly as _;
        const CHATS: usize = 300;
        let fixture = stand_in::fixture_for(PI);
        let mut owner = stand_in::owner();
        owner.identity = subc_protocol::BindIdentity::new(PI, "s1");
        let start = serde_json::json!({"prompt":"hello", "send_id":"first",
            "retention_policy":{"keep":"forever","archive_after_days":0,"backup":true,"request_dumps":false}});
        fixture.call(&owner, "session.send", start).await.unwrap();
        let reference = owner.session_ref().unwrap();
        fixture.handover_finished(&reference).await;
        let mut record = fixture.runner.session(&reference).unwrap().unwrap();
        let store = crate::runner::store::Store::open(fixture.store.clone()).unwrap();
        for chat in 0..CHATS {
            let file = fixture._dir.path().join(format!("chat-{chat}.jsonl"));
            std::fs::write(&file, format!("{{\"chat\":{chat}}}\n")).unwrap();
            record.content = Some(ContentLocator::Pi {
                file,
                session: format!("native-{chat}"),
            });
            store
                .write(&format!("{chat:032x}"), |tx| tx.put_session(&record, 1))
                .unwrap();
        }
        let door = Arc::new(StandInDoor::uploading());
        let heads = Arc::new(RunnerHeads::new(fixture.store.clone(), &fixture.runner));
        let mut driver = Driver::new(Parts {
            store: fixture.store.clone(),
            door: door.clone(),
            heads: heads.clone(),
            hosts: Arc::new(FileHosts("1".into())),
            // Every round sweeps.
            pacing: Pacing {
                sweep: Duration::ZERO,
                ..Pacing::default()
            },
            naming: ContainerNaming::SessionRef,
            restored: false,
            stops: Arc::new(|_| {}),
        })
        .unwrap();
        driver.settle().await;
        for chat in 0..CHATS {
            assert!(!door.stream(&format!("{chat:032x}")).1.is_empty());
        }
        let decoded = heads.cache.lock().unwrap().decodes;
        assert!(decoded >= CHATS);
        let asked = door.all_calls();
        for _ in 0..5 {
            assert!(!driver.round().await);
        }
        assert_eq!(heads.cache.lock().unwrap().decodes, decoded);
        assert_eq!(door.all_calls(), asked);
    }

    #[tokio::test]
    async fn head_discovery_evicts_with_one_lookup_per_cached_session() {
        let fixture = crate::runner::stand_in::fixture();
        let count = 64;
        seed_session_rows(&fixture.store, count);
        let heads = RunnerHeads::new(fixture.store.clone(), &fixture.runner);
        heads.heads().await.unwrap();
        fixture
            .store
            .with_conn_fenced(|tx| {
                tx.execute(
                    "DELETE FROM harness_runner_session WHERE session_ref = 'cached-0'",
                    [],
                )?;
                Ok(())
            })
            .unwrap();
        heads.heads().await.unwrap();
        let cache = heads.cache.lock().unwrap();
        assert_eq!(cache.seen.len(), count - 1);
        assert_eq!(
            cache.eviction_checks, count,
            "eviction should look up each cached session once"
        );
    }
}
