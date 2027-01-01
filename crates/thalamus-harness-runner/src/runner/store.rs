//! The runner's durable records, in the `harness_runner` namespace of the module store.
//!
//! Every record is a JSON document validated by its Rust type before it is written. A
//! write that also appends stream events does both in one transaction, so a subscriber
//! never sees an event whose state change was lost, or a state change without its event.
//!
//! Each session's event log also has a change signal: a `watch` channel the writer bumps
//! after a transaction that appended events has committed. A subscription waits on it
//! instead of polling the store, so an idle session costs no reads at all.
use super::{Cursor, Error};
use crate::sqlite_integer::read_u64;
use cortexkit_store::SqliteStore;
use rusqlite::{params, OptionalExtension, Transaction};
use serde::{de::DeserializeOwned, Serialize};
use serde_json::Value;
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
};
use tokio::sync::watch;

// A healthy store call that takes the shared writer finishes in under a millisecond, so
// one that spends more than a quarter second is logged with its call site. The time is
// the whole call's: waiting for the writer, holding it, and whatever the call reads or
// syncs before it writes. While sessions are served that is a warning; the start-up
// passes report at info (see `WriterTiming::at_open`).
const LONG_WRITER_CALL: std::time::Duration = std::time::Duration::from_millis(250);

/// How many prepared statements a connection of the store keeps for its next use. Storing
/// one message runs some forty different ones; with rusqlite's default of 16, each would
/// push the others out and be prepared again for every message.
const STATEMENTS_KEPT: usize = 256;

struct WriterTiming<'a> {
    session: &'a str,
    caller: &'static std::panic::Location<'static>,
    started: std::time::Instant,
    callback: std::cell::Cell<Option<(std::time::Instant, std::time::Instant)>>,
    /// Work that runs once while the runner starts, before it serves any request.
    at_open: bool,
}

#[cfg(any(test, feature = "test-seams"))]
type WriterClock = Box<dyn FnMut() -> std::time::Instant>;

#[cfg(any(test, feature = "test-seams"))]
thread_local! {
    static WRITER_CLOCK: std::cell::RefCell<Option<WriterClock>> = const { std::cell::RefCell::new(None) };
}

fn writer_now() -> std::time::Instant {
    #[cfg(any(test, feature = "test-seams"))]
    if let Some(now) = WRITER_CLOCK.with_borrow_mut(|clock| clock.as_mut().map(|read| read())) {
        return now;
    }
    std::time::Instant::now()
}

struct WriterCallback<'a, 's> {
    timing: &'a WriterTiming<'s>,
    began: std::time::Instant,
}

impl Drop for WriterCallback<'_, '_> {
    fn drop(&mut self) {
        let ended = writer_now();
        self.timing.callback.set(Some((self.began, ended)));
        #[cfg(all(test, feature = "test-support"))]
        super::tests_window_writer_cost::finish_callback(ended - self.began);
    }
}

impl<'a> WriterTiming<'a> {
    #[track_caller]
    fn new(session: &'a str) -> Self {
        Self {
            session,
            caller: std::panic::Location::caller(),
            started: writer_now(),
            callback: Default::default(),
            at_open: false,
        }
    }

    fn callback(&self) -> WriterCallback<'_, 'a> {
        WriterCallback {
            timing: self,
            began: writer_now(),
        }
    }

    /// For work that runs once while the runner starts, before it serves any request:
    /// `Store::open` and the passes `Runner::new` runs right after it. Such work covers
    /// the whole store and delays only the start, so a long one is logged at info as the
    /// start's cost; a warning on every start would teach its reader to skip warnings.
    /// `Store::open`'s own line includes the time of the passes it calls. Never use it
    /// for a call that can also run while sessions are served.
    #[track_caller]
    fn at_open() -> WriterTiming<'static> {
        WriterTiming {
            session: "",
            caller: std::panic::Location::caller(),
            started: writer_now(),
            callback: Default::default(),
            at_open: true,
        }
    }
}

impl Drop for WriterTiming<'_> {
    fn drop(&mut self) {
        let finished = writer_now();
        let elapsed = finished - self.started;
        #[cfg(any(test, feature = "test-seams"))]
        if let Some((began, ended)) = self.callback.get() {
            super::tests_intake_cost::wrote(
                self.caller,
                began - self.started,
                ended - began,
                finished - ended,
            );
        }
        if WATCHING.load(Ordering::Relaxed) > 0 && !self.session.is_empty() {
            let mut watched = WATCHED_WRITES.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(longest) = watched.get_mut(self.session) {
                *longest = (*longest).max(elapsed);
            }
        }
        if elapsed <= LONG_WRITER_CALL {
            return;
        }
        let held_ms = elapsed.as_millis() as u64;
        let caller = format_args!("{}:{}", self.caller.file(), self.caller.line()).to_string();
        if self.at_open {
            tracing::info!(target: "store", held_ms, %caller, "store open pass");
        } else {
            // The store exposes callback entry and exit, not the writer lock or commit.
            // Before includes acquiring and opening the transaction (and journaling a
            // removal); after includes commit or rollback and the return from the store.
            let (began, ended) = self.callback.get().unwrap_or((finished, finished));
            let before_callback_ms = (began - self.started).as_millis() as u64;
            let callback_ms = (ended - began).as_millis() as u64;
            let after_callback_ms = (finished - ended).as_millis() as u64;
            tracing::warn!(target: "store", session = self.session, held_ms, %caller,
                before_callback_ms, callback_ms, after_callback_ms,
                "long writer call");
        }
    }
}

#[cfg(test)]
mod writer_timing_tests {
    use super::*;
    use std::{cell::Cell, rc::Rc, sync::mpsc, time::Duration};

    #[test]
    fn long_writer_call_logs_callback_phases_separately() {
        let rig = super::super::stand_in::fixture();
        let (lines, _logs) = crate::logging::tests::Lines::of(&["long writer call"]);
        let limit = Duration::from_secs(5);
        std::thread::scope(|scope| {
            let (holding, held) = mpsc::channel();
            let (started, release) = mpsc::channel();
            let db = rig.store.clone();
            scope.spawn(move || {
                db.with_conn(|_| {
                    holding.send(()).unwrap();
                    release.recv_timeout(limit).unwrap();
                    Ok(())
                })
                .unwrap();
            });
            held.recv_timeout(limit).unwrap();

            // A second writer starts while the first owns the store. A virtual clock
            // makes the four observations independent of scheduling and disk speed.
            let start = std::time::Instant::now();
            let reads = Rc::new(Cell::new(0));
            let clock_reads = reads.clone();
            WRITER_CLOCK.with_borrow_mut(|clock| {
                *clock = Some(Box::new(move || {
                    let index = clock_reads.get();
                    if index == 0 {
                        started.send(()).unwrap();
                    }
                    clock_reads.set(index + 1);
                    start + Duration::from_millis([0, 85, 275, 341][index])
                }));
            });
            let result = rig.runner.store.write("writer-phases", |_| {
                assert_eq!(reads.get(), 2, "callback entry must be measured first");
                Ok(())
            });
            WRITER_CLOCK.with_borrow_mut(|clock| *clock = None);
            result.unwrap();
        });

        let logged = lines.taken();
        assert_eq!(logged.len(), 1, "{logged:?}");
        let fields = &logged[0].fields;
        assert_eq!(fields["session"], "writer-phases");
        assert_eq!(fields["held_ms"], "341");
        assert_eq!(fields["before_callback_ms"], "85");
        assert_eq!(fields["callback_ms"], "190");
        assert_eq!(fields["after_callback_ms"], "66");
    }
}

/// The sessions whose longest store write call someone measures ([`WriteWatch`]), each
/// with the longest so far, and how many watches are open, so that a write of an
/// unwatched session costs one atomic read.
static WATCHED_WRITES: Mutex<std::collections::BTreeMap<String, std::time::Duration>> =
    Mutex::new(std::collections::BTreeMap::new());
static WATCHING: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// Measures the longest store write call (waiting for the writer and holding it, as the
/// "long writer call" warning counts it) made for one session while it is open. One watch
/// per session at a time.
pub struct WriteWatch {
    session: String,
}

impl WriteWatch {
    pub fn new(session: &str) -> Self {
        WATCHED_WRITES
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(session.to_owned(), std::time::Duration::ZERO);
        WATCHING.fetch_add(1, Ordering::Relaxed);
        Self {
            session: session.to_owned(),
        }
    }

    /// The longest write call for the session since the watch opened.
    pub fn longest(&self) -> std::time::Duration {
        WATCHED_WRITES
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&self.session)
            .copied()
            .unwrap_or_default()
    }
}

impl Drop for WriteWatch {
    fn drop(&mut self) {
        WATCHED_WRITES
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&self.session);
        WATCHING.fetch_sub(1, Ordering::Relaxed);
    }
}

mod budget_release;
pub(crate) mod call_identity;
pub(crate) mod call_times;
mod card_withdrawal;
mod carried_sends;
pub mod claude_paths;
pub(crate) mod client_messages;
pub(crate) mod closed_parts;
mod damage;
pub use damage::DatabaseDamage;
pub mod dead_lines;
pub(crate) mod deleted_calls;
pub(crate) mod display_rules;
pub mod entries;
pub mod entry_codec;
pub(super) mod event_prune;
pub(crate) mod handed_back_calls;
mod held_steps;
pub(crate) mod kept_calls;
mod live_names;
pub(crate) mod post_tool;
pub(crate) mod pre_tool;
pub mod repair_hidden_pi_replies;
pub mod retention;
pub mod retention_fence;
// Fork answer records, kept apart from the head's own records.
pub(crate) mod forks;
pub mod harness_content;
pub mod lifetime_numbers;
pub(crate) mod media;
pub mod media_backfill;
mod message_counts;
pub mod message_numbers;
pub(crate) mod model_digest;
pub mod moved_messages;
mod native_sessions;
pub(crate) mod number_fill;
pub mod number_unknown;
pub(crate) mod output_refs;
pub(crate) mod own_signs;
#[cfg(any(test, feature = "test-seams"))]
pub mod pause;
// Payer records waiting for their row or for the payer store (`crate::payer`).
pub mod payer_queue;
pub(crate) mod projections;
pub(crate) mod provider_notice_keys;
pub mod records;
pub mod refusal_health;
mod ride_refs;
pub mod scenario_copies;
pub(super) mod scope_sessions;
pub(crate) mod sealed_moves;
mod step_pictures;
mod stopped_steps;

/// A message a send delivered, with what its send says about who wrote it.
#[derive(Clone, Debug, Default)]
pub(crate) struct DeliveredMessage {
    pub mid: String,
    pub sender: Option<String>,
    pub template: Option<String>,
    /// llm-runner `notice_keep`: the scope owner marked the notice as carrying the person's
    /// own words.
    pub keep: bool,
    /// The send's `notice` mark (llm-runner `message_marks`), counted only on a send record
    /// whose `notice_maps` says so, which no record written before that field existed does.
    pub notice: bool,
    /// An app sent it for a person: the send has a `client_message_id`, the id an app gives
    /// the message a person typed.
    pub from_app: bool,
}
pub mod deferred_interrupts;
pub mod failing_turns;
mod pi_call_names;
pub(crate) mod report_acks;
pub(crate) mod request_answers;
pub(crate) mod restore_calls;
pub(crate) mod run_folds;
pub(crate) mod run_request_facts;
pub mod session_facts;
pub(crate) mod session_parts;
pub(crate) mod session_usage;
pub(crate) mod signed_floor;
pub(crate) mod step_refusals;
pub(crate) mod stop_all_replies;
pub mod tool_call_records;
pub(crate) mod tool_catalogs;
pub(crate) mod tool_changes;
pub(super) mod tool_result;
pub mod transcript;
pub mod truncate;
pub(crate) mod unread_rows;
pub(crate) mod uploads;
pub mod window;

pub(super) use held_steps::HeldStepUsage;

/// The store library reports a failed transaction by its text alone. A message the
/// harness changed under a served id must reach the runner's refusal by name, so the
/// typed error is noted on its way out of the transaction and restored afterwards.
fn served_change<T>(
    seen: &std::cell::RefCell<Option<String>>,
    result: rusqlite::Result<T>,
) -> rusqlite::Result<T> {
    if let Err(rusqlite::Error::ToSqlConversionFailure(inner)) = &result {
        if let Some(entries::EntryError::ServedBytesChanged { mid }) =
            inner.downcast_ref::<entries::EntryError>()
        {
            *seen.borrow_mut() = Some(mid.clone());
        }
    }
    result
}

fn typed_store_error(changed: Option<String>, error: cortexkit_store::StoreError) -> Error {
    match changed {
        Some(mid) => Box::new(entries::EntryError::ServedBytesChanged { mid }),
        None => error.into(),
    }
}

/// Per session, for tests: calls that read message bodies from the harness.
#[cfg(any(test, feature = "test-seams"))]
pub static HOST_BODY_READS: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<String, u64>>,
> = std::sync::LazyLock::new(Default::default);

/// For tests: calls that read message bodies from the harness, by the store connection
/// the reading thread held while it waited for the harness's answer. Counted per thread,
/// since every session test uses the same session reference: a test on a one-thread
/// runtime reads its own counts.
#[cfg(any(test, feature = "test-seams"))]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HeldReads {
    /// With the store's single writer held: every session's store work waited meanwhile.
    pub writer: u64,
    /// With one of the store's few pooled read connections held.
    pub pool: u64,
    /// With no store connection held.
    pub free: u64,
}

#[cfg(any(test, feature = "test-seams"))]
impl std::ops::Sub for HeldReads {
    type Output = Self;
    fn sub(self, before: Self) -> Self {
        Self {
            writer: self.writer - before.writer,
            pool: self.pool - before.pool,
            free: self.free - before.free,
        }
    }
}

/// Whether the calling thread is running the body of a [`Store::write`] or
/// [`Store::remove`], holding the store's writer. Tests check it where a lock that must
/// never be taken with the writer held is locked; outside test builds it is always false.
pub(crate) fn holds_writer() -> bool {
    #[cfg(any(test, feature = "test-seams"))]
    return HOLDING.with(|held| held.get().0 > 0);
    #[cfg(not(any(test, feature = "test-seams")))]
    false
}

#[cfg(any(test, feature = "test-seams"))]
thread_local! {
    /// How many writer and pooled store connections the calling thread holds open.
    static HOLDING: std::cell::Cell<(u32, u32)> = const { std::cell::Cell::new((0, 0)) };
    static HELD_BODY_READS: std::cell::Cell<HeldReads> = const {
        std::cell::Cell::new(HeldReads { writer: 0, pool: 0, free: 0 })
    };
}

/// For tests: the calling thread's body reads so far ([`HeldReads`]).
#[cfg(any(test, feature = "test-seams"))]
pub fn held_body_reads() -> HeldReads {
    HELD_BODY_READS.with(std::cell::Cell::get)
}

/// For tests: marks the calling thread as holding a store connection until dropped, so
/// [`held_body_reads`] can tell which body reads wait on the harness with one held.
#[cfg(any(test, feature = "test-seams"))]
pub(crate) struct Holding {
    writer: bool,
}

#[cfg(any(test, feature = "test-seams"))]
impl Holding {
    pub(crate) fn writer() -> Self {
        HOLDING.with(|held| held.set((held.get().0 + 1, held.get().1)));
        Self { writer: true }
    }
    pub(crate) fn pool() -> Self {
        HOLDING.with(|held| held.set((held.get().0, held.get().1 + 1)));
        Self { writer: false }
    }
}

#[cfg(any(test, feature = "test-seams"))]
impl Drop for Holding {
    fn drop(&mut self) {
        HOLDING.with(|held| {
            let (writer, pool) = held.get();
            held.set(if self.writer {
                (writer - 1, pool)
            } else {
                (writer, pool - 1)
            })
        });
    }
}

/// For tests: count one read of bodies from the harness in [`held_body_reads`], by the
/// connection the calling thread holds.
#[cfg(any(test, feature = "test-seams"))]
pub(crate) fn count_held_body_read() {
    let (writer, pool) = HOLDING.with(|held| held.get());
    HELD_BODY_READS.with(|reads| {
        let mut counted = reads.get();
        if writer > 0 {
            counted.writer += 1;
        } else if pool > 0 {
            counted.pool += 1;
        } else {
            counted.free += 1;
        }
        reads.set(counted);
    });
}

/// Per session, for tests: whole session records decoded, and their bytes.
#[cfg(any(test, feature = "test-seams"))]
pub static RECORD_DECODES: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<String, (u64, u64)>>,
> = std::sync::LazyLock::new(Default::default);

/// [`Store::lineage_cursor`]'s query. It repeats the index's expression and its
/// condition word for word, which is what lets SQLite read it through
/// `harness_runner_event_lineage` instead of walking the session's events.
pub(crate) const LINEAGE_START: &str = "SELECT wal_seq, sub_index FROM harness_runner_event \
     WHERE session_ref=?1 AND json_valid(event) AND json_extract(event,'$.lineage_id')=?2 \
     ORDER BY wal_seq DESC, sub_index DESC LIMIT 1";

/// How many raises of its history version a session keeps the record of.
pub(crate) const HISTORY_REWRITES_KEPT: u64 = 1_000;

/// [`Tx::line_changed_from`]'s query: the lowest ordinal, over the rows line `?2` holds
/// up to its end, whose entry line `?3` lacks or holds with another id or checksum, or
/// where `?3` holds an entry `?2` had none for. Entries below `?2`'s first row were not
/// served from it, and entries from its end on are appends, so neither counts.
const LINE_CHANGED_FROM: &str = "SELECT MIN(ordinal) FROM (
     SELECT o.ordinal FROM harness_runner_entry o
      WHERE o.session_ref=?1 AND o.lineage=?2
        AND NOT EXISTS(SELECT 1 FROM harness_runner_entry n WHERE n.session_ref=?1 AND n.lineage=?3
            AND n.ordinal=o.ordinal AND n.mid=o.mid AND n.entry_digest=o.entry_digest)
     UNION ALL
     SELECT n.ordinal FROM harness_runner_entry n
      WHERE n.session_ref=?1 AND n.lineage=?3
        AND n.ordinal>=(SELECT MIN(ordinal) FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2)
        AND n.ordinal<(SELECT entry_count FROM harness_runner_lineage WHERE session_ref=?1 AND lineage=?2)
        AND NOT EXISTS(SELECT 1 FROM harness_runner_entry o WHERE o.session_ref=?1 AND o.lineage=?2
            AND o.ordinal=n.ordinal))";

/// A session's change signal: how often what is stored of it changed, and how often only its live
/// words did. A reader that doesn't follow the words needn't wake for them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Changes {
    pub stored: u64,
    pub words: u64,
}

#[derive(Clone)]
pub struct Store {
    db: damage::MainDatabase,
    pub cuts: crate::agent_data::cuts::Cuts,
    pub routing: Arc<std::sync::RwLock<Option<Arc<crate::routing::Relay>>>>,
    pub(super) budget_release_wake: Arc<tokio::sync::Notify>,
    discovery_runner: std::sync::Weak<super::Runner>,
    /// The payer store, once the module opened it (`Runner::enable_payer`).
    pub payer: Arc<std::sync::RwLock<Option<Arc<crate::payer::Payer>>>>,
    /// In-memory cache facts shared with the runner so writes can stage step hints.
    pub(super) cache_policy: Arc<super::cache_policy::State>,
    pub(super) step_publisher:
        Arc<std::sync::RwLock<Option<Arc<crate::session_events::Publisher>>>>,
    pub step_causes: Arc<super::step_events::causes::Requests>,
    pub(super) step_message_id: Arc<std::sync::atomic::AtomicBool>,
    pub(super) claude_code_step_key: Arc<std::sync::atomic::AtomicBool>,
    pub(super) step_cache_chain: Arc<std::sync::atomic::AtomicBool>,
    high_water: Option<Arc<thalamus_high_water::HighWater>>,
    /// Readers of each session's harness store, from which host messages are read back.
    pub content: Arc<harness_content::ContentSources>,
    /// Per session: a counter bumped after each committed write that appended events.
    signals: Arc<Mutex<HashMap<String, watch::Sender<Changes>>>>,
    native_sessions: Arc<Mutex<native_sessions::Index>>,
    refusal_health: Arc<Mutex<refusal_health::Index>>,
    /// What `own_signs.sql` decided for this store, once it was asked.
    own_signs: Arc<std::sync::OnceLock<bool>>,
    session_facts: Arc<Mutex<session_facts::Cache>>,
    imported: Arc<std::sync::RwLock<std::collections::HashSet<String>>>,
    /// How many times the event log was read, so tests can prove an idle subscription
    /// costs nothing.
    event_reads: Arc<AtomicU64>,
    pub(super) block_order_mismatches: Arc<AtomicU64>,
    pub(super) block_order_display_end_timeouts: Arc<AtomicU64>,
    /// Sessions whose current history line changed, for the task that deletes the lines
    /// they left ([`dead_lines`]).
    pub(crate) lines_changed: Arc<dead_lines::Changed>,
    /// Sessions whose event log may hold rows no current subscription can read.
    pub(super) event_prune: Arc<event_prune::Queue>,
    /// When chats at rest are next asked for old answers ([`request_answers`]).
    pub(super) step_answers_due: Arc<std::sync::atomic::AtomicU64>,
    /// Sessions written since the watcher's sweep last took them ([`Written`]).
    pub written: Arc<Written>,
    #[cfg(any(test, feature = "test-seams"))]
    write_transactions: Arc<AtomicU64>,
    /// Write transactions by the source line that opened each, for tests that find
    /// which code writes.
    #[cfg(any(test, feature = "test-seams"))]
    write_sites: Arc<Mutex<std::collections::BTreeMap<String, u64>>>,
    #[cfg(any(test, feature = "test-seams"))]
    before_tombstone_prune: Arc<Mutex<Option<TombstonePruneHook>>>,
}

#[cfg(any(test, feature = "test-seams"))]
type TombstonePruneHook = Box<dyn FnOnce() + Send>;

type LaunchCommits = std::cell::RefCell<Vec<Box<dyn super::host::LaunchLease>>>;

pub struct Tx<'a> {
    launch_commits: Option<&'a LaunchCommits>,
    imported: bool,
    pub tx: &'a Transaction<'a>,
    pub(in crate::runner) session_ref: &'a str,
    events: Vec<Value>,
    extra_control_appended: bool,
    /// Whether this transaction put a call on hold or took one off.
    pub(super) held_changed: std::cell::Cell<bool>,
    notice_sends: std::cell::RefCell<std::collections::BTreeSet<String>>,
    notice_runs: std::cell::RefCell<std::collections::BTreeSet<String>>,
    step_hints: Option<super::step_events::HintQueue>,
    /// Runs this transaction wrote in a terminal state, with how each ended: routing
    /// hears of them once the transaction commits.
    finished_runs: std::cell::RefCell<std::collections::BTreeMap<String, crate::routing::RunEnd>>,
    /// First transitions to a terminal state, in this transaction's write order.
    new_endings: std::cell::RefCell<Vec<String>>,
    budget_release_added: std::cell::Cell<bool>,
    routing_release_added: std::cell::Cell<bool>,
    /// The model steps this transaction finished. Once it commits, the relay marks their
    /// admissions used and clears the account wait for runs that got an answer.
    finished_steps: std::cell::RefCell<FinishedSteps>,
    high_water: Option<&'a thalamus_high_water::HighWater>,
    /// Where host message bodies are read back from; `None` only for the removals
    /// journal's replay, which reads no message.
    content: Option<&'a harness_content::ContentSources>,
    /// Host message bodies this transaction stored, so its own later reads of them
    /// don't go back to the harness.
    fresh: std::cell::RefCell<std::collections::HashMap<String, String>>,
    /// Rows of messages from another harness that this transaction removed with their
    /// messages, for one it stores again.
    cut_moved: moved_messages::CutMoved,
    /// The deliveries whose messages this transaction removed, for a message it stores that
    /// holds their words.
    cut_sends: carried_sends::CutSends,
    /// The calls kept for such messages, removed and stored again in the same way.
    cut_calls: kept_calls::CutCalls,
    block_order_mismatches: std::cell::RefCell<std::collections::BTreeMap<String, &'static str>>,
    /// The session's window transport row as this transaction last decoded it, with its
    /// sequence number ([`Tx::transport_shared`]).
    transport: std::cell::RefCell<Option<(u64, std::rc::Rc<Value>)>>,
    /// The session's record as this transaction last decoded it for a step's hint, with the
    /// text it was decoded from ([`Tx::hinted_session`]).
    hinted_session: std::cell::RefCell<Option<std::rc::Rc<HintedSession>>>,
    /// Set when this transaction ended or retired the session's lifetime. The writer
    /// signals the session's watchers after the commit even when no event was appended,
    /// so a waiting window watch can publish the tool gate's denial without delay.
    lifetime_changed: std::cell::Cell<bool>,
    /// Set when this transaction moved the session to another history line. The writer
    /// raises the session in [`Store::lines_changed`] after the commit.
    line_changed: std::cell::Cell<bool>,
    /// Set when this transaction changed how an already ended run ended, or whose chat the
    /// session is: the chat's failed turns are then read again ([`failing_turns`]).
    turns_reread: std::cell::Cell<bool>,
    native_session: std::cell::RefCell<Option<Option<native_sessions::Association>>>,
    session_record_changes: std::cell::RefCell<std::collections::BTreeSet<String>>,
    /// The payer store, on a write the store opened while it is open: a session record
    /// written declares its session there, and a stored step is matched to its payer row.
    payer: Option<&'a crate::payer::Payer>,
    /// What the session record this transaction wrote last says of the session's payer. The
    /// payer store learns of it once the transaction has committed.
    payer_observed: std::cell::RefCell<Option<crate::payer::Observed>>,
}

/// What a step's hint takes from the session's record, kept for the next step the same
/// transaction stores.
struct HintedSession {
    raw: String,
    session: super::SessionRecord,
    /// The digests of the tools and of the system text the session applies, worked out
    /// once they are needed: they hash every tool definition and the whole system text.
    surface: std::cell::OnceCell<(String, String)>,
}

/// By run, provider, model and whether the step completed successfully: when the newest such
/// step ended, by its host's time.
type FinishedSteps = std::collections::BTreeMap<(String, String, String, bool), Option<u64>>;

/// What [`Tx::retire_unhanded`] found for a delivery.
pub enum Retired {
    /// Nothing the ledger holds could still reach a host: no receipt, or one already
    /// recorded not sent.
    Nothing,
    /// A held delivery was recorded not sent. The ledger's readers hear of it once the
    /// transaction commits: publish it then, or drop it if the write rolls back.
    Now(Box<thalamus_harness::ledger::ReceiptNotification>),
    /// The delivery was handed to a host, or its outcome is known otherwise.
    Handed,
}

fn ledger_error(error: thalamus_harness::LedgerError) -> rusqlite::Error {
    match error {
        thalamus_harness::LedgerError::Sqlite(error) => error,
        other => rusqlite::Error::ToSqlConversionFailure(Box::new(other)),
    }
}

pub struct Admission {
    pub billing_owner: Option<cortexkit_role_llm_runner::BillingOwner>,
    pub billing_owner_changed: bool,
    pub scope: Option<crate::management::SessionScope>,
    pub owner: super::Owner,
    pub senders: session_parts::Shared<Vec<cortexkit_role_llm_runner::delivery_order::PlanSender>>,
    /// The plan's readers (llm-runner `app_readers`), when it names any.
    pub readers: Option<Vec<String>>,
    pub provider: Option<String>,
    /// A host-started head no adoption has taken over yet (`SessionRecord::awaiting_adopt`).
    pub awaiting_adopt: bool,
}

fn encode<T: Serialize>(value: &T) -> rusqlite::Result<String> {
    serde_json::to_string(value).map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))
}
fn decode<T: DeserializeOwned>(text: &str) -> rusqlite::Result<T> {
    // A record this build cannot read came from a newer writer; it is refused by name
    // rather than skipped or treated as corruption.
    serde_json::from_str(text).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(
            0,
            rusqlite::types::Type::Text,
            format!("runner record from a newer writer: {e}").into(),
        )
    })
}

pub(crate) struct FragmentSession {
    pub(crate) harness: String,
    session: String,
    lineage: String,
    incarnation: Option<String>,
    expired: bool,
}

impl FragmentSession {
    pub(crate) fn incarnation(self) -> String {
        self.incarnation
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| super::legacy_incarnation(&self.session, &self.lineage))
    }
}

pub(crate) fn fragment_session(
    conn: &rusqlite::Connection,
    session_ref: &str,
) -> rusqlite::Result<Option<FragmentSession>> {
    // The stream and discard workers don't need the session's shared record parts.
    conn.prepare_cached(
        "SELECT json_extract(record,'$.harness'), json_extract(record,'$.session'),
                json_extract(record,'$.lineage'), json_extract(record,'$.incarnation'),
                json_extract(record,'$.expired_at') IS NOT NULL
         FROM harness_runner_session WHERE session_ref=?1",
    )?
    .query_row([session_ref], |row| {
        Ok(FragmentSession {
            harness: row.get(0)?,
            session: row.get(1)?,
            lineage: row.get(2)?,
            incarnation: row.get(3)?,
            expired: row.get(4)?,
        })
    })
    .optional()
}

pub(crate) fn fragment_binding(
    conn: &rusqlite::Connection,
    session_ref: &str,
) -> rusqlite::Result<Option<(FragmentSession, Option<u64>)>> {
    let Some(record) = fragment_session(conn, session_ref)?.filter(|r| !r.expired) else {
        return Ok(None);
    };
    // The index preserves the host's written time across moves. Activity and store update
    // times can be much newer than the messages already held in the backup.
    let first = conn
        .prepare_cached(
            "SELECT written_at FROM harness_runner_message_index WHERE session_ref=?1
             ORDER BY ordinal LIMIT 1",
        )?
        .query_row([session_ref], |row| read_u64(row, 0))
        .optional()?;
    Ok(Some((record, first)))
}

pub(crate) mod user_commands;

impl<'a> Tx<'a> {
    /// A handle on a transaction the runner did not open. At startup a restore
    /// can end stale work and append events before the high-water clocks open.
    pub fn detached(tx: &'a Transaction<'a>, session_ref: &'a str) -> Self {
        Tx {
            launch_commits: None,
            imported: false,
            tx,
            session_ref,
            events: Vec::new(),
            extra_control_appended: false,
            held_changed: Default::default(),
            notice_sends: Default::default(),
            notice_runs: Default::default(),
            step_hints: None,
            finished_runs: Default::default(),
            new_endings: Default::default(),
            budget_release_added: Default::default(),
            routing_release_added: Default::default(),
            finished_steps: Default::default(),
            high_water: None,
            lifetime_changed: Default::default(),
            line_changed: Default::default(),
            turns_reread: Default::default(),
            native_session: Default::default(),
            session_record_changes: Default::default(),
            content: None,
            fresh: Default::default(),
            cut_moved: Default::default(),
            cut_sends: Default::default(),
            cut_calls: Default::default(),
            block_order_mismatches: Default::default(),
            transport: Default::default(),
            hinted_session: Default::default(),
            payer: None,
            payer_observed: Default::default(),
        }
    }

    /// Append the events queued on a [`Self::detached`] handle, and the notices for the
    /// senders of the sends it wrote. Nobody listens yet while the store is being opened.
    pub(super) fn finish_detached(self) -> rusqlite::Result<()> {
        self.flush().map(drop)
    }
}

impl Tx<'_> {
    pub(super) fn note_block_order_mismatch(&self, mid: &str, profile: &'static str) {
        use crate::compaction::*;
        let harness = match profile {
            PI_SERIALIZER_PROFILE => super::host::PI,
            OPENCODE2_SERIALIZER_PROFILE => super::host::OPENCODE2,
            ANTHROPIC_SERIALIZER_PROFILE => super::host::CLAUDE_CODE,
            _ => profile,
        };
        self.block_order_mismatches
            .borrow_mut()
            .insert(mid.to_owned(), harness);
    }

    /// Read only the stored owner, senders, and provider for admission, without
    /// deserializing transcript history.
    pub fn admission(&self) -> rusqlite::Result<Option<Admission>> {
        type Row = (
            String,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<bool>,
            Option<String>,
            Option<bool>,
        );
        let row: Option<Row> = self
            .tx
            .query_row(
                "SELECT json_extract(record, '$.owner'),
                        json_extract(record, '$.senders'),
                        json_extract(record, '$.launch.scope'),
                        json_extract(record, '$.readers'),
                        json_extract(record, '$.compaction.provider'),
                        json_extract(record, '$.awaiting_adopt'),
                        json_extract(record, '$.billing_owner'),
                        json_extract(record, '$.billing_owner_changed')
                 FROM harness_runner_session WHERE session_ref=?1",
                [self.session_ref],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                        r.get(6)?,
                        r.get(7)?,
                    ))
                },
            )
            .optional()?;
        let Some((owner, senders, scope, readers, provider, awaiting_adopt, billing, changed)) =
            row
        else {
            return Ok(None);
        };
        Ok(Some(Admission {
            billing_owner: billing.as_deref().map(decode).transpose()?,
            billing_owner_changed: changed.unwrap_or(false),
            scope: scope.as_deref().map(decode).transpose()?,
            owner: decode(&owner)?,
            // The senders are a part of the record, which the row names by digest.
            senders: senders
                .as_deref()
                .map(|text| self.decode_row(text))
                .transpose()?
                .unwrap_or_default(),
            readers: readers.as_deref().map(decode).transpose()?,
            provider,
            awaiting_adopt: awaiting_adopt.unwrap_or(false),
        }))
    }

    /// Forget the frozen host system prefix, so the next model request freezes it
    /// afresh: a flush or an applied plan change rebuilds the prefix.
    pub(crate) fn drop_system_prefix(&self) -> rusqlite::Result<()> {
        self.tx.execute(
            "DELETE FROM harness_runner_system WHERE session_ref=?1",
            [self.session_ref],
        )?;
        Ok(())
    }
    pub fn session<T: DeserializeOwned>(&self) -> rusqlite::Result<Option<T>> {
        let record = self
            .tx
            .prepare_cached(
                "SELECT CASE WHEN json_extract(record,'$.answer_check') IS NULL
                          AND json_extract(record,'$.plan_identity') IS NOT NULL
                     THEN coalesce((SELECT json_set(record,'$.answer_check',
                                                    json_extract(a.answer,'$.check'))
                                    FROM harness_runner_request_answers a
                                    WHERE a.session_ref=?1 AND a.route=?2 AND a.request_id=?3
                                      AND a.plan_identity=json_extract(record,'$.plan_identity')
                                      AND json_extract(a.answer,'$.generation')=coalesce(
                                          json_extract(record,'$.baseline.applied_generation'),0)),
                                   record)
                     ELSE record END
                 FROM harness_runner_session WHERE session_ref=?1",
            )?
            .query_row(
                params![
                    self.session_ref,
                    request_answers::PLAN_CHECK_ROUTE,
                    request_answers::PLAN_CHECK_ID
                ],
                |r| r.get::<_, String>(0),
            )
            .optional()?;
        #[cfg(any(test, feature = "test-seams"))]
        if let Some(record) = &record {
            super::tests_sweep_cost::decoded(std::any::type_name::<T>(), record.len());
            if std::any::type_name::<T>().ends_with("SessionRecord") {
                let mut counts = RECORD_DECODES.lock().unwrap_or_else(|p| p.into_inner());
                let entry = counts.entry(self.session_ref.to_owned()).or_default();
                entry.0 += 1;
                entry.1 += record.len() as u64;
            }
        }
        record.map(|t| self.decode_row(&t)).transpose()
    }

    /// Read only these JSON paths, in order, as a read-only view of the session.
    /// SQLite returns a JSON array, which serde can decode into a struct in field
    /// order. The view must not be written back: it omits the rest of the record.
    pub(crate) fn session_projection<T: DeserializeOwned>(
        &self,
        paths: &[&str],
    ) -> rusqlite::Result<Option<T>> {
        self.session_projection_size(paths).map(|(value, _)| value)
    }

    fn session_projection_size<T: DeserializeOwned>(
        &self,
        paths: &[&str],
    ) -> rusqlite::Result<(Option<T>, bool)> {
        assert!(
            paths.len() > 1,
            "a session projection is an array of members"
        );
        let parameters = (2..paths.len() + 2)
            .map(|i| format!("?{i}"))
            .collect::<Vec<_>>()
            .join(",");
        let sql = format!("SELECT json_extract(record,{parameters}) FROM harness_runner_session WHERE session_ref=?1");
        #[cfg(any(test, feature = "test-seams"))]
        let sql_cost = super::tests_sweep_cost::work(std::any::type_name::<T>());
        let raw = self
            .tx
            .query_row(
                &sql,
                rusqlite::params_from_iter(
                    std::iter::once(self.session_ref).chain(paths.iter().copied()),
                ),
                |row| row.get::<_, String>(0),
            )
            .optional()?;
        #[cfg(any(test, feature = "test-seams"))]
        drop(sql_cost);
        let small = raw
            .as_ref()
            .is_some_and(|raw| raw.len() <= session_facts::MAX_PROJECTION_BYTES);
        let value = raw
            .map(|raw| {
                #[cfg(any(test, feature = "test-seams"))]
                super::tests_sweep_cost::decoded(std::any::type_name::<T>(), raw.len());
                self.decode_row(&raw)
            })
            .transpose()?;
        Ok((value, small))
    }

    /// Session-row changes must name the actual affected session, which need not be
    /// the transaction's session. The commit path retires those sessions' facts.
    fn change_session_record(
        &self,
        reference: &str,
        sql: &str,
        fields: &[&dyn rusqlite::ToSql],
    ) -> rusqlite::Result<()> {
        let mut statement = self.tx.prepare_cached(sql)?;
        let parameters =
            std::iter::once(&reference as &dyn rusqlite::ToSql).chain(fields.iter().copied());
        if statement.execute(rusqlite::params_from_iter(parameters))? != 0 {
            self.session_record_changes
                .borrow_mut()
                .insert(reference.to_owned());
        }
        Ok(())
    }

    pub(super) fn head_backup(
        &self,
    ) -> rusqlite::Result<Option<crate::agent_streams::backup::HeadState>> {
        crate::agent_streams::backup::read(self.tx, self.session_ref)
    }

    pub(super) fn set_session_hold(&self, hold: &super::hold::State) -> rusqlite::Result<()> {
        let hold = serde_json::to_string(hold)
            .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
        self.change_session_record(
            self.session_ref,
            "UPDATE harness_runner_session SET record=json_set(record,'$.hold',json(?2)) WHERE session_ref=?1",
            &[&hold],
        )?;
        // A hold hides a stored account wait without changing its age or reason in storage.
        // Notify the sender when its status shows or hides the account wait.
        self.notice_sends.borrow_mut().extend(self.send_wait_ids()?);
        Ok(())
    }
    pub fn put_session<T: Serialize + 'static>(
        &self,
        record: &T,
        now: u64,
    ) -> rusqlite::Result<()> {
        let lease = (record as &dyn std::any::Any)
            .downcast_ref::<super::SessionRecord>()
            .and_then(|record| record.launch_commit.take());
        self.put_session_kind(record, now, false)?;
        if let Some(lease) = lease {
            self.launch_commits
                .ok_or(rusqlite::Error::InvalidQuery)?
                .borrow_mut()
                .push(lease);
        }
        Ok(())
    }

    fn put_session_kind<T: Serialize>(
        &self,
        record: &T,
        now: u64,
        preserve_history: bool,
    ) -> rusqlite::Result<()> {
        // The record's large members go to the parts table; the row refers to them.
        let (mut next, parts) = session_parts::as_parts(|| serde_json::to_value(record))
            .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
        if next["expired_at"].is_null() {
            crate::runner::store::retention_fence::activate(self.tx, self.session_ref)?;
        }
        let old = self.session::<Value>()?.unwrap_or(Value::Null);
        self.keep_plan_check(&old, &next, now)?;
        if next["ended_reason"].is_null() && next["expired_at"].is_null() {
            if let Some(notes) = old.get("media_notes") {
                next["media_notes"] = notes.clone();
            }
        }
        // A host operation can write a copy it read before the owner set a hold.
        // Only the hold operation changes the hold of a session that still lives.
        if let Some(next) = next.as_object_mut() {
            next.remove("hold");
            if ["released", "ended_reason", "expired_at"]
                .iter()
                .all(|field| next.get(*field).is_none_or(serde_json::Value::is_null))
            {
                if let Some(hold) = old.get("hold") {
                    next.insert("hold".into(), hold.clone());
                }
            }
        }
        if !next["ended_reason"].is_null() || !next["expired_at"].is_null() {
            self.tx.execute(
                "DELETE FROM harness_runner_media_boundary WHERE session_ref=?1",
                [self.session_ref],
            )?;
        }
        // The index owns this boundary. A typed rewrite may be older than the first
        // indexed message; only a newly admitted Pi session starts at zero.
        if next["harness"] == crate::runner::host::PI {
            if old.is_null() {
                next["pi_seal_boundary"] = Value::from(0);
            } else if let Some(boundary) = old.get("pi_seal_boundary") {
                next["pi_seal_boundary"] = boundary.clone();
            }
        }
        // The intake sets this mark, and the pass that brought the message in writes its own copy
        // of the record afterwards.
        if old["own_signs"] == true {
            next["own_signs"] = Value::from(true);
        }
        // The signed floor names an entry the line holds, in the same write that moves the
        // session to a line without its entry (a revert).
        if let Some(lineage) = next["lineage"].as_str() {
            crate::runner::signed_floor::settle(self, lineage)?;
        }
        // A session first recorded by a build that stores replies on the digest of their
        // served form has nothing to reseal ([`Tx::reseal_replies`]); without this mark the
        // pass would read every one of its replies back from its host, which for a session
        // that arrives with a long history means thousands of reads.
        if old.is_null() {
            self.mark_replies_resealed()?;
        }
        // Reads serve a session's server fallback facts once its record says so (display
        // rule 7, `display_rules`). A new record has no page served without them, so it
        // starts marked; an older record keeps the mark once set, whatever a writer's copy
        // holds, since a copy read before the raise that set it would otherwise clear it
        // and take the facts away under the raised version.
        if old.is_null() || old[display_rules::SERVES_SERVER_FALLBACK] == true {
            next[display_rules::SERVES_SERVER_FALLBACK] = true.into();
        }
        // The render fence belongs to the session, not a lineage or its window.
        // Typed session rewrites, cuts and expiry must preserve its high-water mark.
        next["render_seq"] = serde_json::json!(self
            .render_seq()?
            .max(next["render_seq"].as_u64().unwrap_or(0)));
        if ["ended_reason", "expired_at", "parked"]
            .iter()
            .any(|field| next[*field] != old[*field])
        {
            self.lifetime_changed.set(true);
        }
        if next["head_scope"] != old["head_scope"]
            || next["launch"]["agent"] != old["launch"]["agent"]
        {
            self.turns_reread.set(true);
        }
        // The line the session leaves is dead once this write commits, and the dead-line
        // task deletes it ([`dead_lines`]).
        if old["lineage"].is_string() && old["lineage"] != next["lineage"] {
            self.line_changed.set(true);
        }
        if next["lineage"].is_string() {
            let previous = old["history_version"].as_u64().unwrap_or(0);
            let rewritten = !preserve_history
                && old["lineage"].is_string()
                && old["lineage"] != next["lineage"];
            // A cut changes only the read bound; a revert or a rewriting recovery
            // changes history. The stored record fences stale callers in both cases.
            let version = previous
                .checked_add(u64::from(rewritten))
                .ok_or(rusqlite::Error::InvalidQuery)?;
            next["history_version"] = version.into();
            if rewritten && next["expired_at"].is_null() {
                // What the move changed, while both lines' rows are still stored: a
                // replacement keeps the old line's rows until the move is complete.
                let changed_from = self.line_changed_from(
                    old["lineage"].as_str().unwrap_or_default(),
                    next["lineage"].as_str().unwrap_or_default(),
                )?;
                self.record_history_rewrite(version, changed_from)?;
            }
        }
        if let Some(lineage) = next["lineage"]
            .as_str()
            .filter(|_| next["expired_at"].is_null())
        {
            // A line's first entry takes ordinal 1, or the one after the session's border
            // (`Tx::create_lineage`).
            let created = self.tx.execute(
                "INSERT OR IGNORE INTO harness_runner_lineage(session_ref,lineage,entry_count) VALUES (?1,?2,1)",
                params![self.session_ref, lineage],
            )?;
            if created > 0 {
                self.tx.execute(
                    "INSERT INTO harness_runner_window(session_ref,lineage,first_ordinal) VALUES (?1,?2,1)",
                    params![self.session_ref, lineage],
                )?;
                self.start_after_border(lineage)?;
            }
        }
        if let Some(handle) = self.high_water {
            let count = ["lineage_no", "lineage_generation", "history_version"]
                .into_iter()
                .map(|field| {
                    next[field]
                        .as_u64()
                        .unwrap_or(0)
                        .saturating_sub(old[field].as_u64().unwrap_or(0))
                })
                .sum();
            handle
                .admit(self.tx, thalamus_high_water::LINEAGES.name, count)
                .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
        }
        if !next["content"].is_null() && next["content"] != old["content"] {
            let locator = serde_json::from_value(next["content"].clone())
                .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
            self.put_content_locator(&locator)?;
        }
        self.store_parts(parts)?;
        // The signed-floor rule is written separately with its boundary. A typed
        // session snapshot never replaces that rule, even if it predates the floor.
        self.change_session_record(
            self.session_ref,
            "INSERT INTO harness_runner_session(session_ref,record,updated_at) VALUES (?1,?2,?3)
             ON CONFLICT(session_ref) DO UPDATE SET record=CASE
                WHEN json_type(harness_runner_session.record,'$.reasoning_floor') IS NULL THEN excluded.record
                ELSE json_set(excluded.record,'$.reasoning_floor',json_extract(harness_runner_session.record,'$.reasoning_floor'))
             END, updated_at=excluded.updated_at",
            &[&encode(&next)?, &(now as i64)],
        )?;
        if old.is_null() {
            self.set_media_size_boundary(0)?;
        }
        let native = native_sessions::Association::of(&next);
        if native != native_sessions::Association::of(&old) {
            *self.native_session.borrow_mut() = Some(native);
        }
        // The write can still be rolled back, so what the record says of the session's payer
        // waits here for the commit.
        if self.payer.is_some() {
            if let Some(observed) = crate::payer::Observed::of(&next) {
                let mut waiting = self.payer_observed.borrow_mut();
                *waiting = Some(observed.after(waiting.take()));
            }
        }
        Ok(())
    }
    /// The lowest ordinal whose entry differs between the session's line `old` and line
    /// `new` ([`LINE_CHANGED_FROM`]), `None` when `new` only appends to `old`. A line the
    /// store no longer catalogues is taken as changed from the first ordinal.
    fn line_changed_from(&self, old: &str, new: &str) -> rusqlite::Result<Option<u64>> {
        let catalogued: bool = self.tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM harness_runner_lineage WHERE session_ref=?1 AND lineage=?2)",
            params![self.session_ref, old],
            |r| r.get(0),
        )?;
        if !catalogued {
            return Ok(Some(1));
        }
        let lowest: Option<i64> = self.tx.query_row(
            LINE_CHANGED_FROM,
            params![self.session_ref, old, new],
            |r| r.get(0),
        )?;
        Ok(lowest.map(|ordinal| ordinal.max(0) as u64))
    }
    /// Record that raising the session's history version to `version` changed its
    /// history from ordinal `changed_from` on (`None`: changed none of it), keeping only
    /// the session's newest [`HISTORY_REWRITES_KEPT`] records.
    pub(crate) fn record_history_rewrite(
        &self,
        version: u64,
        changed_from: Option<u64>,
    ) -> rusqlite::Result<()> {
        let as_sql = |value: u64| i64::try_from(value).map_err(|_| rusqlite::Error::InvalidQuery);
        self.tx.execute(
            "INSERT OR REPLACE INTO harness_runner_history_rewrite(session_ref,history_version,changed_from) VALUES (?1,?2,?3)",
            params![self.session_ref, as_sql(version)?, changed_from.map(as_sql).transpose()?],
        )?;
        self.tx.execute(
            "DELETE FROM harness_runner_history_rewrite WHERE session_ref=?1 AND history_version<=?2",
            params![
                self.session_ref,
                as_sql(version.saturating_sub(HISTORY_REWRITES_KEPT))?
            ],
        )?;
        Ok(())
    }
    /// [`Self::record_history_rewrite`] for the history version the session's record
    /// holds now, which the caller has just raised.
    pub(crate) fn note_history_rewrite(&self, changed_from: Option<u64>) -> rusqlite::Result<()> {
        let version: Option<i64> = self
            .tx
            .query_row(
                "SELECT json_extract(record,'$.history_version') FROM harness_runner_session WHERE session_ref=?1",
                [self.session_ref],
                |r| r.get(0),
            )
            .optional()?
            .flatten();
        match version {
            Some(version) => self.record_history_rewrite(version.max(0) as u64, changed_from),
            None => Ok(()),
        }
    }
    /// The ordinal the session's newest history rewrite changed its history from (an
    /// undo cut from the end of its line, or a move to a new line), when it recorded one.
    pub(crate) fn newest_history_change(&self) -> rusqlite::Result<Option<u64>> {
        let lowest: Option<i64> = self
            .tx
            .query_row(
                "SELECT changed_from FROM harness_runner_history_rewrite WHERE session_ref=?1
                 ORDER BY history_version DESC LIMIT 1",
                [self.session_ref],
                |r| r.get(0),
            )
            .optional()?
            .flatten();
        Ok(lowest.map(|ordinal| ordinal.max(0) as u64))
    }
    /// Whether every raise of the session's history version after `since`, up to
    /// `current`, left the entries up to `ordinal` unchanged: each raise has its record
    /// ([`Self::record_history_rewrite`]) and none changed an ordinal at or below it.
    pub fn history_kept_through(
        &self,
        since: u64,
        current: u64,
        ordinal: u64,
    ) -> rusqlite::Result<bool> {
        let (Ok(since_sql), Ok(current_sql)) = (i64::try_from(since), i64::try_from(current))
        else {
            return Ok(false);
        };
        if since > current {
            return Ok(false);
        }
        let (count, lowest): (i64, Option<i64>) = self.tx.query_row(
            "SELECT COUNT(*), MIN(changed_from) FROM harness_runner_history_rewrite
             WHERE session_ref=?1 AND history_version>?2 AND history_version<=?3",
            params![self.session_ref, since_sql, current_sql],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        Ok(count == current_sql - since_sql
            && lowest.is_none_or(|lowest| lowest.max(0) as u64 > ordinal))
    }
    pub fn send<T: DeserializeOwned>(&self, send_id: &str) -> rusqlite::Result<Option<T>> {
        self.tx
            .query_row(
                "SELECT record FROM harness_runner_send WHERE session_ref=?1 AND send_id=?2",
                [self.session_ref, send_id],
                |r| r.get::<_, String>(0),
            )
            .optional()?
            .map(|t| Self::decode_send(&t))
            .transpose()
    }
    fn decode_send<T: DeserializeOwned>(record: &str) -> rusqlite::Result<T> {
        records::decoded(records::Kind::Send);
        decode(record)
    }
    pub(super) fn send_for_notice(
        &self,
        send_id: &str,
    ) -> rusqlite::Result<Option<(String, super::SendRecord)>> {
        self.tx
            .prepare_cached(
                "SELECT json_extract(record,'$.sender'),record FROM harness_runner_send
                 WHERE session_ref=?1 AND send_id=?2",
            )?
            .query_row([self.session_ref, send_id], |row| {
                row.get::<_, Option<String>>(0)?
                    .map(|sender| Ok((sender, row.get::<_, String>(1)?)))
                    .transpose()
            })
            .optional()?
            .flatten()
            .map(|(sender, record)| Ok((sender, Self::decode_send(&record)?)))
            .transpose()
    }
    pub fn put_send<T: Serialize>(&self, send_id: &str, record: &T) -> rusqlite::Result<()> {
        let seq: i64 = self.tx.query_row(
            "SELECT COALESCE((SELECT seq FROM harness_runner_send WHERE session_ref=?1 AND send_id=?2),
                    (SELECT COALESCE(MAX(seq),0)+1 FROM harness_runner_send WHERE session_ref=?1))",
            [self.session_ref, send_id],
            |r| r.get(0),
        )?;
        records::encoded(records::Kind::Send);
        // Host I/O can leave observation holding an older send snapshot. Only the
        // wait setter and the receipt/run transitions own the restart wait.
        self.tx.execute(
            "INSERT INTO harness_runner_send(session_ref,send_id,seq,record) VALUES (?1,?2,?3,?4)
             ON CONFLICT(session_ref,send_id) DO UPDATE SET record=CASE
               WHEN json_type(record,'$.send_awaits') IS NOT NULL
                 AND json_extract(excluded.record,'$.state')='accepted'
                 AND json_extract(excluded.record,'$.not_delivered') IS NULL
                 AND COALESCE(json_extract(excluded.record,'$.delivered.as'),'pending')='pending'
                 AND json_extract(excluded.record,'$.delivery') IS NOT 'steer'
                 AND json_extract(excluded.record,'$.delivery_id')=json_extract(record,'$.delivery_id')
                 AND json_extract(excluded.record,'$.run_id')=json_extract(record,'$.run_id')
               THEN json_set(excluded.record,'$.send_awaits',json_extract(record,'$.send_awaits'))
               WHEN json_type(excluded.record,'$.send_awaits') IS NOT NULL
               THEN json_remove(excluded.record,'$.send_awaits')
               ELSE excluded.record END",
            params![self.session_ref, send_id, seq, encode(record)?],
        )?;
        records::written(records::Kind::Send);
        self.notice_sends.borrow_mut().insert(send_id.to_owned());
        Ok(())
    }

    pub(super) fn set_send_awaits(
        &self,
        send_id: &str,
        wait: Option<&cortexkit_role_llm_runner::awaits::RunAwaits>,
    ) -> rusqlite::Result<()> {
        let changed = match wait {
            Some(wait) => self.tx.prepare_cached(
                "UPDATE harness_runner_send SET record=json_set(record,'$.send_awaits',json(?3))
                 WHERE session_ref=?1 AND send_id=?2 AND json_extract(record,'$.send_awaits') IS NOT ?3",
            )?.execute(params![self.session_ref, send_id, encode(wait)?])?,
            None => self.tx.prepare_cached(
                "UPDATE harness_runner_send SET record=json_remove(record,'$.send_awaits')
                 WHERE session_ref=?1 AND send_id=?2 AND json_type(record,'$.send_awaits') IS NOT NULL",
            )?.execute(params![self.session_ref, send_id])?,
        };
        if changed != 0 {
            self.notice_sends.borrow_mut().insert(send_id.to_owned());
        }
        Ok(())
    }

    pub(super) fn send_wait_ids(&self) -> rusqlite::Result<Vec<String>> {
        self.tx
            .prepare_cached(
                "SELECT send_id FROM harness_runner_send
             WHERE session_ref=?1 AND json_extract(record,'$.state')='accepted'
               AND json_extract(record,'$.lineage')=(SELECT json_extract(record,'$.lineage')
                   FROM harness_runner_session WHERE session_ref=?1)
               AND COALESCE(json_extract(record,'$.delivered.as'),'pending')='pending'
                AND json_type(record,'$.send_awaits') IS NOT NULL
              ORDER BY seq",
            )?
            .query_map([self.session_ref], |row| row.get(0))?
            .collect()
    }

    pub(super) fn clear_send_wait_for_run(
        &self,
        send_id: &str,
        run_id: &str,
    ) -> rusqlite::Result<()> {
        let changed = self
            .tx
            .prepare_cached(
                "UPDATE harness_runner_send SET record=json_remove(record,'$.send_awaits')
             WHERE session_ref=?1 AND send_id=?2 AND json_extract(record,'$.run_id')=?3
               AND json_type(record,'$.send_awaits') IS NOT NULL",
            )?
            .execute(params![self.session_ref, send_id, run_id])?;
        if changed != 0 {
            self.notice_sends.borrow_mut().insert(send_id.to_owned());
        }
        Ok(())
    }
    /// What the delivery ledger, which keeps its receipts in this same store, holds for
    /// delivery `id`, read in this transaction.
    pub fn delivery_receipt(
        &self,
        id: &str,
    ) -> rusqlite::Result<Option<thalamus_harness::ledger::Receipt>> {
        thalamus_harness::Ledger::record_in_transaction(
            self.tx,
            &thalamus_harness::contract::DeliveryId(id.to_owned()),
        )
        .map_err(ledger_error)
    }

    /// Every retained delivery under a send's stable id stem, including earlier
    /// hand-over attempts. Decode failures are not evidence of an unsent prompt.
    pub fn deliveries_under(
        &self,
        stem: &str,
    ) -> rusqlite::Result<Vec<thalamus_harness::ledger::Receipt>> {
        let mut query = self
            .tx
            .prepare("SELECT id FROM harness_delivery WHERE id >= ?1 AND id < ?2 ORDER BY id")?;
        let ids = query
            .query_map(params![format!("{stem}:"), format!("{stem};")], |row| {
                row.get::<_, String>(0)
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        ids.into_iter()
            .map(|id| {
                self.delivery_receipt(&id)?
                    .ok_or(rusqlite::Error::InvalidQuery)
            })
            .collect()
    }
    /// Make sure delivery `id` can never reach a host, in this transaction, for a write
    /// that ends its send as never delivered: an `accepted` receipt (held, never handed
    /// over) becomes `not_sent`. A delivery already handed to a host can't be taken back
    /// here, and is answered [`Retired::Handed`] so the caller writes nothing.
    pub fn retire_unhanded(
        &self,
        ledger: &thalamus_harness::Ledger,
        id: &str,
        now: u64,
    ) -> rusqlite::Result<Retired> {
        use thalamus_harness::ledger::{NotSentReason, ReceiptState, Timestamp};
        let Some(receipt) = self.delivery_receipt(id)? else {
            return Ok(Retired::Nothing);
        };
        match receipt.state {
            ReceiptState::NotSent { .. } => Ok(Retired::Nothing),
            ReceiptState::Accepted => ledger
                .transition_in_transaction(
                    self.tx,
                    &thalamus_harness::contract::DeliveryId(id.to_owned()),
                    ReceiptState::NotSent {
                        reason: NotSentReason::NoLongerCurrent,
                    },
                    Timestamp(now),
                )
                .map(|notice| Retired::Now(Box::new(notice)))
                .map_err(ledger_error),
            _ => Ok(Retired::Handed),
        }
    }

    /// Settle a handed delivery after the host proved its refused prompt never landed.
    /// The caller checks the receipt is still handed over and writes the typed run
    /// failure and send outcome in this same transaction.
    pub(crate) fn retire_refused(
        &self,
        ledger: &thalamus_harness::Ledger,
        delivery: &thalamus_harness::contract::DeliveryId,
        now: u64,
    ) -> rusqlite::Result<thalamus_harness::ledger::ReceiptNotification> {
        use thalamus_harness::{
            contract::DeliverError,
            ledger::{NotSentReason, ReceiptState, Timestamp},
        };
        ledger
            .transition_in_transaction(
                self.tx,
                delivery,
                ReceiptState::NotSent {
                    reason: NotSentReason::AdapterRefused {
                        refusal: DeliverError::NotAdmitted,
                    },
                },
                Timestamp(now),
            )
            .map_err(ledger_error)
    }

    /// Record in this transaction that delivery `id`, handed to a host that has since
    /// ended, provably never reached the model: the host that followed holds no message of
    /// it, and the prompt the ended host left waiting to run was withdrawn
    /// ([`crate::runner::held_ends`]). A receipt still `handed_to_host` goes `not_sent`
    /// with a `not_forwarded` proof. One a stop's sweep already made `outcome_unknown` goes
    /// `not_sent` `host_exited_before_landing`, the one way the receipt contract lets an
    /// unknown outcome settle as not sent (the host is gone and its history lacks the
    /// delivery), as a restart's recovery settles one. Either lets the send be handed over
    /// again. Answers the notice to publish once the write commits, or `None` when the
    /// receipt is in neither state any more.
    pub(crate) fn never_forwarded(
        &self,
        ledger: &thalamus_harness::Ledger,
        id: &str,
        now: u64,
    ) -> rusqlite::Result<Option<thalamus_harness::ledger::ReceiptNotification>> {
        use thalamus_harness::ledger::{
            not_forwarded_causes, NotForwarded, NotSentReason, ReceiptState, Timestamp,
        };
        let delivery = thalamus_harness::contract::DeliveryId(id.to_owned());
        match self.delivery_receipt(id)?.map(|receipt| receipt.state) {
            Some(ReceiptState::HandedToHost) => ledger
                .refuse_not_forwarded_in_transaction(
                    self.tx,
                    &delivery,
                    thalamus_harness::contract::DeliverError::TransportUnavailable,
                    NotForwarded {
                        cause: not_forwarded_causes::NOT_FORWARDED.into(),
                        blocked_by: None,
                    },
                    Timestamp(now),
                )
                .map(Some)
                .map_err(ledger_error),
            Some(ReceiptState::OutcomeUnknown) => ledger
                .transition_in_transaction(
                    self.tx,
                    &delivery,
                    ReceiptState::NotSent {
                        reason: NotSentReason::HostExitedBeforeLanding,
                    },
                    Timestamp(now),
                )
                .map(Some)
                .map_err(ledger_error),
            _ => Ok(None),
        }
    }

    /// Fence even a delivery whose adapter is still starting its host, before its
    /// first ledger admission. Its later admission sees this terminal receipt.
    pub fn retire_unadmitted(
        &self,
        ledger: &thalamus_harness::Ledger,
        request: thalamus_harness::ledger::DeliveryRequest,
        now: u64,
    ) -> rusqlite::Result<Retired> {
        let id = request.delivery_id.0.clone();
        ledger
            .accept_in_transaction(self.tx, request, thalamus_harness::ledger::Timestamp(now))
            .map_err(ledger_error)?;
        self.retire_unhanded(ledger, &id, now)
    }
    /// (a send delivered with a tool result also carries its own entry's bytes).
    pub fn send_delivered<T: DeserializeOwned>(
        &self,
        send_id: &str,
    ) -> rusqlite::Result<Option<T>> {
        self.tx
            .query_row(
                "SELECT json_extract(record, '$.delivered') FROM harness_runner_send WHERE session_ref=?1 AND send_id=?2",
                [self.session_ref, send_id],
                |r| { records::decoded(records::Kind::Send); r.get::<_, Option<String>>(0) },
            )
            .optional()?
            .flatten()
            .map(|t| decode(&t))
            .transpose()
    }
    pub fn sends<T: DeserializeOwned>(&self) -> rusqlite::Result<Vec<T>> {
        self.record_rows(
            "SELECT record FROM harness_runner_send WHERE session_ref=?1 ORDER BY seq",
            records::Kind::Send,
        )
    }
    /// The sends that rode a tool result (llm-runner's `tool_result` delivery), oldest
    /// first, read through the index of such sends: every other send is skipped, so this
    /// grows with the session's tool-result deliveries, not with all its sends.
    pub fn tool_result_sends<T: DeserializeOwned>(&self) -> rusqlite::Result<Vec<T>> {
        self.record_rows(
            "SELECT record FROM harness_runner_send INDEXED BY harness_runner_landing_mid \
             WHERE session_ref=?1 AND json_extract(record,'$.ordered.tool_result') IS NOT NULL \
             ORDER BY seq",
            records::Kind::Send,
        )
    }
    /// Whether any send of the session rode a tool result.
    pub(crate) fn has_tool_result_sends(&self) -> rusqlite::Result<bool> {
        self.tx
            .prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM harness_runner_send INDEXED BY harness_runner_landing_mid \
                 WHERE session_ref=?1 AND json_extract(record,'$.ordered.tool_result') IS NOT NULL)",
            )?
            .query_row([self.session_ref], |row| row.get(0))
    }
    /// [`Tx::open_turn_notes_at`]'s query. It repeats the expression and condition of its
    /// index (`open_turn_notes.sql`) word for word, which SQLite needs to use the index.
    pub(crate) const OPEN_TURN_NOTES_AT: &'static str =
        "SELECT record FROM harness_runner_send INDEXED BY harness_runner_open_turn_note \
         WHERE session_ref=?1 \
         AND CASE WHEN instr(json_extract(record,'$.ordered.tool_result.call_key'), json_extract(record,'$.ordered.tool_result.mid')||'/')=1 \
             THEN substr(json_extract(record,'$.ordered.tool_result.call_key'), length(json_extract(record,'$.ordered.tool_result.mid'))+2) \
             ELSE json_extract(record,'$.ordered.tool_result.call_key') END = ?2 \
         AND json_extract(record,'$.ordered.landed_as') IN ('turn_system','turn_system_cleared') \
         AND json_extract(record,'$.ordered.turn_note_skipped') IS NULL \
         AND json_extract(record,'$.state')='accepted' \
         AND json_extract(record,'$.lineage')=(SELECT json_extract(record,'$.lineage') \
             FROM harness_runner_session WHERE session_ref=?1) \
         ORDER BY seq";
    /// The sends of the session's current history line that went out as turn notes
    /// (llm-runner's `turn_system` or `turn_system_cleared` delivery,
    /// `runner::turn_notes`) after the call `tool_use_id` and that no skip ended, oldest
    /// first. Reads only the notes at that call.
    pub fn open_turn_notes_at<T: DeserializeOwned>(
        &self,
        tool_use_id: &str,
    ) -> rusqlite::Result<Vec<T>> {
        let mut query = self.tx.prepare_cached(Self::OPEN_TURN_NOTES_AT)?;
        let raw = query.query_map([self.session_ref, tool_use_id], |row| {
            row.get::<_, String>(0)
        })?;
        raw.map(|raw| {
            records::decoded(records::Kind::Send);
            decode(&raw?)
        })
        .collect()
    }
    /// [`Tx::turn_note_sends_among`]'s query. The send ids are one JSON array parameter,
    /// so a plan naming many rides stays under SQLite's limit on parameters. The join
    /// starts from the ids: ordered by `seq` alone, SQLite would walk the session's sends
    /// in that order to skip a sort.
    pub(crate) const TURN_NOTE_SENDS_AMONG: &'static str = "SELECT s.record \
         FROM json_each(?2) AS j CROSS JOIN harness_runner_send AS s \
         WHERE s.session_ref=?1 AND s.send_id=j.value \
         AND json_extract(s.record,'$.ordered.tool_result') IS NOT NULL \
         AND json_extract(s.record,'$.ordered.landed_as') IN ('turn_system','turn_system_cleared') \
         AND json_extract(s.record,'$.state')='accepted' \
         AND json_extract(s.record,'$.lineage')=(SELECT json_extract(record,'$.lineage') \
             FROM harness_runner_session WHERE session_ref=?1) \
         ORDER BY s.seq";
    /// The turn notes of the session's current history line among `ids` (each named once),
    /// skipped ones included, oldest first:
    /// one lookup of the send table's key per id, so a model request reads only the notes
    /// its plan's rides name, not every note or tool-result send the session ever had.
    pub fn turn_note_sends_among<T: DeserializeOwned>(
        &self,
        ids: &[&str],
    ) -> rusqlite::Result<Vec<T>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let mut query = self.tx.prepare_cached(Self::TURN_NOTE_SENDS_AMONG)?;
        let raw = query.query_map(params![self.session_ref, encode(&ids)?], |row| {
            row.get::<_, String>(0)
        })?;
        raw.map(|raw| {
            records::decoded(records::Kind::Send);
            decode(&raw?)
        })
        .collect()
    }
    /// [`Tx::tool_result_sends_on`]'s query. The messages are one JSON array parameter,
    /// so a whole transcript's ids stay under SQLite's limit on parameters.
    pub(crate) const TOOL_RESULT_SENDS_ON: &'static str =
        "SELECT record FROM harness_runner_send INDEXED BY harness_runner_landing_mid \
         WHERE session_ref=?1 \
         AND json_extract(record,'$.ordered.tool_result.mid') IN (SELECT value FROM json_each(?2)) \
         AND json_extract(record,'$.ordered.tool_result') IS NOT NULL \
         ORDER BY seq";
    /// The sends of [`Self::tool_result_sends`] whose tool result is in one of the
    /// messages `mids`, oldest first: one lookup of the same index per message, so
    /// mapping a few messages reads only their sends, not every send that ever rode a
    /// tool result in the session.
    pub fn tool_result_sends_on<T: DeserializeOwned>(
        &self,
        mids: &[&str],
    ) -> rusqlite::Result<Vec<T>> {
        if mids.is_empty() {
            return Ok(Vec::new());
        }
        let mut query = self.tx.prepare_cached(Self::TOOL_RESULT_SENDS_ON)?;
        let raw = query.query_map(params![self.session_ref, encode(&mids)?], |row| {
            row.get::<_, String>(0)
        })?;
        raw.map(|raw| {
            records::decoded(records::Kind::Send);
            decode(&raw?)
        })
        .collect()
    }
    pub fn run<T: DeserializeOwned>(&self, run_id: &str) -> rusqlite::Result<Option<T>> {
        self.load_run(run_id, true)
    }
    pub fn put_run<T: Serialize>(&self, run_id: &str, record: &T) -> rusqlite::Result<()> {
        self.store_run(run_id, record)
    }
    /// One run's record without its tool calls, as [`Tx::put_run`] stored it.
    pub fn run_summary<T: DeserializeOwned>(&self, run_id: &str) -> rusqlite::Result<Option<T>> {
        self.load_run(run_id, false)
    }
    /// Every run's record without its tool calls, oldest first.
    pub fn run_summaries<T: DeserializeOwned>(&self) -> rusqlite::Result<Vec<T>> {
        self.all_runs(false)
    }
    pub fn runs<T: DeserializeOwned>(&self) -> rusqlite::Result<Vec<T>> {
        self.all_runs(true)
    }
    pub fn adopt<T: DeserializeOwned>(&self, send_id: &str) -> rusqlite::Result<Option<T>> {
        self.tx
            .query_row(
                "SELECT record FROM harness_runner_adopt WHERE session_ref=?1 AND send_id=?2",
                [self.session_ref, send_id],
                |r| r.get::<_, String>(0),
            )
            .optional()?
            .map(|t| decode(&t))
            .transpose()
    }
    pub fn put_adopt<T: Serialize>(&self, send_id: &str, record: &T) -> rusqlite::Result<()> {
        self.tx.execute(
            "INSERT INTO harness_runner_adopt(session_ref,send_id,record) VALUES (?1,?2,?3)
             ON CONFLICT(session_ref,send_id) DO UPDATE SET record=excluded.record",
            params![self.session_ref, send_id, encode(record)?],
        )?;
        Ok(())
    }
    /// Queue a durable stream event; it is written with the rest of this transaction.
    pub(super) fn annotate_cut_control(&mut self, mid: &str, id: &str, cause: &str) {
        for control in &mut self.events {
            let Some(event) = control.get_mut("event") else {
                continue;
            };
            if event["type"] == "tool_finished"
                && event["mid"] == mid
                && event["tool_call_id"] == id
            {
                super::cut_steps::annotate_finish(event, cause);
            }
        }
    }

    pub fn event(&mut self, event: Value) {
        self.events.push(event);
    }

    /// Queue an event of this write and return the WAL position every event of the write
    /// gets. The caller can publish that position after commit to fence live frames that
    /// follow the event.
    pub(super) fn first_event(&mut self, event: Value) -> rusqlite::Result<u64> {
        let wal_seq = self.next_event_batch()?;
        self.event(event);
        Ok(wal_seq as u64)
    }

    fn next_event_batch(&self) -> rusqlite::Result<i64> {
        let last = self
            .tx
            .prepare_cached(
                "SELECT COALESCE(MAX(wal_seq),0) FROM harness_runner_event WHERE session_ref=?1",
            )?
            .query_row([self.session_ref], |r| read_u64(r, 0))?;
        let family = crate::high_water::EVENT_LOG.name;
        let floor = match self.high_water {
            Some(handle) => handle.floor(family),
            // Restore installs its floor before settling the incoming queue.
            None if thalamus_harness::high_water::exists(self.tx, "high_water_floor")? => self
                .tx
                .query_row(
                    "SELECT floor FROM high_water_floor WHERE family=?1",
                    [family],
                    |row| read_u64(row, 0),
                )
                .optional()?
                .unwrap_or(0),
            None => 0,
        };
        crate::high_water::next_batch_after(last.max(floor))
    }

    fn has_event_anchor(&self) -> bool {
        // Match the property LINEAGE_START indexes, including cuts that keep their line id.
        self.events
            .iter()
            .any(|event| event["lineage_id"].is_string())
    }
    pub fn tombstone(&self, lineage: &str, expired_at: u64) -> rusqlite::Result<()> {
        self.tx.execute(
            "INSERT OR IGNORE INTO harness_runner_tombstone(session_ref,lineage,expired_at) VALUES (?1,?2,?3)",
            params![self.session_ref, lineage, expired_at as i64],
        )?;
        Ok(())
    }
    /// The session record's lifetime facts, read without decoding the record or touching
    /// its transcript: whether it expired or its current lineage has a tombstone (retired),
    /// whether it ended for good or parked, and its bound native session. `None`
    /// when the runner holds no record of the session.
    pub(crate) fn lifetime(&self) -> rusqlite::Result<Option<crate::bridge::shim_v4::Lifetime>> {
        self.tx
            .query_row(
                "SELECT json_extract(s.record,'$.expired_at') IS NOT NULL
                        OR EXISTS(SELECT 1 FROM harness_runner_tombstone t
                                  WHERE t.session_ref=s.session_ref
                                    AND t.lineage=json_extract(s.record,'$.lineage')),
                        json_extract(s.record,'$.ended_reason') IS NOT NULL,
                        COALESCE(json_extract(s.record,'$.parked'),0),
                        json_extract(s.record,'$.host.native_id'),
                        json_extract(s.record,'$.change.pending.failure.withheld'),
                        CASE WHEN json_extract(s.record,'$.change.pending.policy')='notes_until_rebuild'
                              THEN json_extract(s.record,'$.change.pending.removed') END,
                         CASE WHEN EXISTS(
                             SELECT 1 FROM harness_runner_run r
                             WHERE r.session_ref=s.session_ref
                               AND r.run_id=json_extract(s.record,'$.change.mid_run.run_id')
                               AND json_extract(r.summary,'$.state')='active'
                               AND json_extract(r.summary,'$.lineage')=json_extract(s.record,'$.lineage')
                         ) THEN json_extract(s.record,'$.change.mid_run.removed') END
                 FROM harness_runner_session s WHERE s.session_ref=?1",
                [self.session_ref],
                |r| {
                    let withheld: Option<String> = r.get(4)?;
                    let removed: Option<String> = r.get(5)?;
                    let mid_run_removed: Option<String> = r.get(6)?;
                    Ok(crate::bridge::shim_v4::Lifetime {
                        retired: r.get(0)?,
                        ended: r.get(1)?,
                        parked: r.get(2)?,
                        native: r.get(3)?,
                        withheld: withheld
                            .and_then(|text| serde_json::from_str(&text).ok())
                            .unwrap_or_default(),
                        removed: removed
                            .and_then(|text| serde_json::from_str(&text).ok())
                            .unwrap_or_default(),
                        mid_run_removed: mid_run_removed
                            .and_then(|text| serde_json::from_str(&text).ok())
                            .unwrap_or_default(),
                    })
                },
            )
            .optional()
    }
    /// The session's history lines whose lifetimes ended.
    pub fn tombstoned_lineages(&self) -> rusqlite::Result<std::collections::BTreeSet<String>> {
        self.tx
            .prepare_cached("SELECT lineage FROM harness_runner_tombstone WHERE session_ref=?1")?
            .query_map([self.session_ref], |row| row.get(0))?
            .collect()
    }
    /// Whether `lineage`'s tombstone already records the host's copy as deleted.
    pub fn tombstone_host_deleted(&self, lineage: &str) -> rusqlite::Result<bool> {
        Ok(self
            .tx
            .query_row(
                "SELECT deleted FROM harness_runner_tombstone WHERE session_ref=?1 AND lineage=?2",
                params![self.session_ref, lineage],
                |r| r.get::<_, i64>(0),
            )
            .optional()?
            .is_some_and(|deleted| deleted != 0))
    }
    pub fn tombstone_deleted(&self, lineage: &str) -> rusqlite::Result<()> {
        self.tx.execute(
            "UPDATE harness_runner_tombstone SET deleted=1 WHERE session_ref=?1 AND lineage=?2",
            params![self.session_ref, lineage],
        )?;
        // Keep the copied-usage boundary until the host's rows are gone, not merely retired.
        // Journal replay can precede the migration that installs the copy table.
        let copies_exist: bool = self.tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='harness_runner_scenario_copy')",
            [], |row| row.get(0),
        )?;
        if copies_exist {
            self.tx.execute(
                "DELETE FROM harness_runner_scenario_copy WHERE session_ref=?1 AND EXISTS(SELECT 1 FROM harness_runner_tombstone WHERE session_ref=?1 AND lineage=?2 AND deleted<>0)",
                params![self.session_ref, lineage],
            )?;
        }
        Ok(())
    }
    /// Erase the session-owned tables, including event/error and adoption payloads.
    pub fn erase_content(&self) -> rusqlite::Result<()> {
        self.erase_session_tables()
    }
    /// The turn events for the run starts and ends this transaction queued, read with
    /// the session's record in the same transaction.
    fn turn_notices(&self) -> rusqlite::Result<Vec<crate::session_events::Notice>> {
        let runs = |event: &Value| event["event"] == "run_started" || event["event"] == "run_ended";
        if !self.events.iter().any(runs) {
            return Ok(Vec::new());
        }
        if self
            .events
            .iter()
            .skip(thalamus_high_water::EVENTS_PER_WRITE as usize)
            .any(runs)
        {
            return Err(rusqlite::Error::ToSqlConversionFailure(
                "turn event position exceeds one batch".into(),
            ));
        }
        let Some(session) = self.session::<super::SessionRecord>()? else {
            return Ok(Vec::new());
        };
        let log_seq = self.next_event_batch()?;
        Ok(super::turn_events::notices(
            &session,
            &self.events,
            log_seq as u64,
            crate::now().0,
            |id| match self.run_state(id) {
                Ok(run) => run,
                Err(error) => {
                    tracing::warn!(target: "session_events", %error, "turn-end run references unavailable");
                    None
                }
            },
        ))
    }
    /// Append the queued events. True when there were any, so the caller signals the
    /// session's subscribers once the transaction has committed.
    fn flush(mut self) -> rusqlite::Result<bool> {
        let mut sends = self.notice_sends.take();
        for run in self.notice_runs.take() {
            sends.extend(self.tx.prepare_cached("SELECT send_id FROM harness_runner_send WHERE session_ref=?1 AND json_extract(record,'$.run_id')=?2")?
                .query_map(params![self.session_ref,run], |r| r.get::<_,String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?);
        }
        super::send_events::record_all(&self, sends.iter().map(String::as_str))?;
        for mut event in std::mem::take(&mut self.events) {
            if event["event"] == "message" {
                super::subscribe::record_legacy_message(&mut self, event)?;
                continue;
            }
            if event["event"] == "run_ended" {
                super::subscribe::record_run_end(&mut self, std::slice::from_ref(&event))?;
                // A reader that fetches late gets the run's last live words before its end.
                event["_order"] = super::subscribe::production_clock().into();
            }
            self.events.push(event);
        }
        if self.events.is_empty() && !self.extra_control_appended {
            return Ok(false);
        }
        if let Some(handle) = self.high_water {
            handle
                .admit(self.tx, crate::high_water::EVENT_LOG.name, 1)
                .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
        }
        if self.events.is_empty() {
            return Ok(true);
        }
        let wal_seq = self.next_event_batch()?;
        for (index, event) in self.events.iter().enumerate() {
            self.tx.prepare_cached("INSERT INTO harness_runner_event(session_ref,wal_seq,sub_index,event) VALUES (?1,?2,?3,?4)")?
                .execute(params![self.session_ref, wal_seq, index as i64, encode(event)?],
            )?;
        }
        Ok(true)
    }
}

/// What a write passes on a session that a move has frozen or taken away.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Passes {
    Nothing,
    Gate,
    /// For the release of a chat that has moved to another harness.
    GateAndFences,
    /// For the deletion of what is left of a chat that lives elsewhere.
    HeldElsewhere,
}

impl Store {
    pub(super) fn with_discovery_runner(mut self, runner: std::sync::Weak<super::Runner>) -> Self {
        self.discovery_runner = runner;
        self
    }

    #[track_caller]
    pub fn open_with_adapters(
        store: Arc<SqliteStore>,
        adapters: &'static dyn harness_content::ContentAdapters,
    ) -> Result<Self, Error> {
        let _timing = WriterTiming::at_open();
        crate::store_schema::migrate_main(&store)?;
        store.with_conn(|conn| {
            conn.set_prepared_statement_cache_capacity(STATEMENTS_KEPT);
            Ok(())
        })?;
        let content = Arc::new(harness_content::ContentSources::new(adapters));
        store.with_conn(|conn| {
            // Where each chat's messages begin and end. How many lie between is counted after
            // the start ([`message_counts`]).
            let invalid: bool = conn.query_row(&format!("SELECT EXISTS(SELECT 1 {}
                AND entry_count>COALESCE(first_ordinal,0) AND (
                    (SELECT MAX(ordinal) FROM harness_runner_entry e WHERE e.session_ref=l.session_ref AND e.lineage=l.lineage) IS NOT entry_count-1
                    OR (SELECT MIN(ordinal) FROM harness_runner_entry e WHERE e.session_ref=l.session_ref AND e.lineage=l.lineage) IS NOT COALESCE(first_ordinal,0)))", message_counts::READ_LINES), [], |r| r.get(0))?;
            if invalid { return Err(rusqlite::Error::InvalidQuery); }
            Ok(())
        })?;
        // Lineages whose entries were stored before run summaries existed get them once
        // here, so no status or result read ever sees entries without their summaries.
        let stale: Vec<(String, String, u64)> = store.with_conn(|conn| {
            let mut query = conn.prepare("SELECT session_ref, lineage, entry_count FROM harness_runner_lineage l WHERE entry_count>0 AND projection_through IS NOT entry_count AND (EXISTS(SELECT 1 FROM harness_runner_window w WHERE w.session_ref=l.session_ref AND w.lineage=l.lineage) OR NOT EXISTS(SELECT 1 FROM harness_runner_session s WHERE s.session_ref=l.session_ref))")?;
            let stale = query.query_map([], |r| Ok((r.get(0)?, r.get(1)?, read_u64(r, 2)?)))?.collect();
            stale
        })?;
        for (session_ref, lineage, count) in stale {
            store.with_conn_fenced(|tx| {
                let handle = Tx {
                    launch_commits: None,
                    imported: false,
                    tx,
                    session_ref: &session_ref,
                    events: Vec::new(),
                    extra_control_appended: false,
                    held_changed: Default::default(),
                    notice_sends: Default::default(),
                    notice_runs: Default::default(),
                    step_hints: None,
                    finished_runs: Default::default(),
                    new_endings: Default::default(),
                    budget_release_added: Default::default(),
                    routing_release_added: Default::default(),
                    finished_steps: Default::default(),
                    high_water: None,
                    lifetime_changed: Default::default(),
                    line_changed: Default::default(),
                    turns_reread: Default::default(),
                    native_session: Default::default(),
                    session_record_changes: Default::default(),
                    content: Some(&content),
                    fresh: Default::default(),
                    cut_moved: Default::default(),
                    cut_sends: Default::default(),
                    cut_calls: Default::default(),
                    block_order_mismatches: Default::default(),
                    transport: Default::default(),
                    hinted_session: Default::default(),
                    payer: None,
                    payer_observed: Default::default(),
                };
                // Backup restore can reinstall move fences before the runner opens. Rebuild
                // derived summaries without changing the saved messages or ending the move.
                crate::agent_data::fences::lifted(tx, || {
                    handle.rebuild_projections(&lineage, count)
                })
            })?;
        }
        media::convert_legacy(&store)?;
        // Rebuilding a fenced table drops its retention triggers, so they are put back before
        // anything writes. A new store gets them here too, although it has erased no session
        // yet: a write that they refuse then fails on every store alike, and in the tests, and
        // not only on a computer that has erased a chat.
        store.with_conn_fenced(|tx| Tx::detached(tx, "").install_retention_fences())?;
        let native_sessions = Arc::new(Mutex::new(native_sessions::Index::load(&store)?));
        let refusal_health = Arc::new(Mutex::new(refusal_health::Index::load(&store)?));
        let imported = store.with_read(super::import::store::installed_refs)?;
        let opened = Self {
            cuts: crate::agent_data::cuts::Cuts::open(store.clone())?,
            db: damage::MainDatabase::new(store),
            content,
            high_water: None,
            signals: Arc::default(),
            native_sessions,
            refusal_health,
            own_signs: Default::default(),
            session_facts: Default::default(),
            imported: Arc::new(std::sync::RwLock::new(imported.into_iter().collect())),
            routing: Arc::default(),
            budget_release_wake: Arc::default(),
            discovery_runner: std::sync::Weak::new(),
            payer: Arc::default(),
            cache_policy: Arc::default(),
            step_publisher: Arc::default(),
            step_causes: Arc::default(),
            step_message_id: Arc::new(std::sync::atomic::AtomicBool::new(
                super::step_events::MESSAGE_ID,
            )),
            claude_code_step_key: Arc::new(std::sync::atomic::AtomicBool::new(
                super::step_events::STEP_KEY_AND_OWNER_SESSION,
            )),
            step_cache_chain: Arc::new(std::sync::atomic::AtomicBool::new(
                super::step_events::CACHE_CHAIN,
            )),
            event_reads: Arc::default(),
            block_order_mismatches: Arc::default(),
            block_order_display_end_timeouts: Arc::default(),
            lines_changed: Arc::default(),
            event_prune: Arc::default(),
            step_answers_due: Arc::default(),
            written: Arc::default(),
            #[cfg(any(test, feature = "test-seams"))]
            write_transactions: Arc::default(),
            #[cfg(any(test, feature = "test-seams"))]
            write_sites: Arc::default(),
            #[cfg(any(test, feature = "test-seams"))]
            before_tombstone_prune: Arc::default(),
        };
        opened.drop_unnamed_parts()?;
        opened.load_parts()?;
        Ok(opened)
    }

    pub(super) fn note_installed_import(&self, reference: &str) {
        self.imported
            .write()
            .expect("import records cache")
            .insert(reference.to_owned());
    }

    pub(super) fn forget_installed_import(&self, reference: &str) {
        self.imported
            .write()
            .expect("import records cache")
            .remove(reference);
    }

    pub(super) fn has_import(&self, reference: &str) -> bool {
        self.imported
            .read()
            .expect("import records cache")
            .contains(reference)
    }
    pub fn with_high_water(mut self, handle: Arc<thalamus_high_water::HighWater>) -> Self {
        self.high_water = Some(handle);
        self
    }
    pub fn epoch(&self) -> Option<String> {
        self.high_water
            .as_ref()
            .and_then(|h| h.report().last_scrub_epoch.clone())
    }
    pub fn lineage_floor(&self) -> u64 {
        self.high_water
            .as_ref()
            .map_or(0, |h| h.floor(thalamus_high_water::LINEAGES.name))
    }
    /// Record that session `lost` of a restored store is repaired, so later starts no longer
    /// list it ([`crate::high_water::runner_state::settle_lost_sessions`]), and keep
    /// `before_restore`, the host messages its store lacked at the repair
    /// ([`restore_calls`]), in the same transaction: a start never finds the repair settled
    /// without them, or them kept and the repair still to do.
    pub fn settle_restored(
        &self,
        lost: &crate::high_water::runner_state::LostSession,
        before_restore: &[String],
    ) -> Result<(), Error> {
        let high_water = self.high_water.is_some();
        self.write(&lost.session, |tx| {
            tx.keep_restore_messages(before_restore, crate::now().0)?;
            if high_water {
                thalamus_high_water::HighWater::settle_in(
                    tx.tx,
                    crate::high_water::runner_state::OWNER,
                    &thalamus_high_water::Affected {
                        subject: lost.session.clone(),
                        generation: lost.generation,
                    },
                )?;
            }
            Ok(())
        })
    }
    /// Whether the store keeps a change signal for `session_ref`.
    #[cfg(any(test, feature = "test-seams"))]
    pub(crate) fn has_signal(&self, session_ref: &str) -> bool {
        self.signals
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains_key(session_ref)
    }
    pub fn moved_tags(&self, reference: &str) -> Result<bool, Error> {
        Ok(self
            .db
            .with_read(|conn| thalamus_harness::high_water::is_moved_reference(conn, reference))?)
    }
    fn sender(&self, session_ref: &str) -> watch::Sender<Changes> {
        self.signals
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .entry(session_ref.to_owned())
            .or_insert_with(|| watch::channel(Changes::default()).0)
            .clone()
    }
    /// A receiver of `session_ref`'s change signal. It sees every bump made after it was
    /// created, so a reader that subscribes before reading never misses an append. It
    /// subscribes under the map's lock, so [`Store::forget_unread_signals`] never drops
    /// the sender between its lookup and the subscription.
    pub fn changes(&self, session_ref: &str) -> watch::Receiver<Changes> {
        self.signals
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .entry(session_ref.to_owned())
            .or_insert_with(|| watch::channel(Changes::default()).0)
            .subscribe()
    }
    /// Drop the change signal of each session `forget` names that no reader receives: a
    /// later reader or change makes a fresh one.
    pub(crate) fn forget_unread_signals(&self, forget: impl Fn(&String) -> bool) {
        self.signals
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .retain(|session, sender| !forget(session) || sender.receiver_count() > 0);
    }
    pub(crate) fn window_changed(&self, session_ref: &str) {
        self.sender(session_ref)
            .send_modify(|changes| changes.stored = changes.stored.wrapping_add(1));
    }
    #[cfg(test)]
    pub(crate) fn event_reads(&self) -> u64 {
        self.event_reads.load(Ordering::SeqCst)
    }
    /// Live words of the session changed, and nothing that is stored.
    pub(crate) fn words_changed(&self, session_ref: &str) {
        self.sender(session_ref)
            .send_modify(|changes| changes.words = changes.words.wrapping_add(1));
    }
    /// Write transactions so far by the source line that opened each (reads through
    /// [`Store::read`] are not counted).
    #[cfg(any(test, feature = "test-seams"))]
    pub fn write_sites(&self) -> std::collections::BTreeMap<String, u64> {
        self.write_sites.lock().unwrap().clone()
    }
    #[cfg(any(test, feature = "test-seams"))]
    pub fn write_transactions(&self) -> u64 {
        self.write_transactions.load(Ordering::SeqCst)
    }
    /// Run `f` in one immediate transaction on `session_ref`'s records. The events it
    /// queues are appended before the commit.
    ///
    /// Lock rule: no lock guard taken inside the transaction outlives the commit into
    /// the work that follows it. That work, the tail, holds no guard the transaction or
    /// its caller took, so it may take the store's writer again, as routing's outbox
    /// does when a write ends a run. The guards this write takes inside its own
    /// transaction are released in the step right after the commit, which never takes
    /// the store. A caller that must keep a guard it took inside the transaction until
    /// after the commit (`Runner::live_events`, so a poll can't pass a committed
    /// finish before its announcements are published) returns it in its value and
    /// releases it in [`Self::write_then`]'s `after_commit`, never after `write` returns.
    #[track_caller]
    pub fn write<T>(
        &self,
        session_ref: &str,
        f: impl FnOnce(&mut Tx<'_>) -> rusqlite::Result<T>,
    ) -> Result<T, Error> {
        self.count_write_site();
        self.transact(session_ref, Passes::Nothing, f, |value| value)
    }

    /// [`Self::write`], then `after_commit` on the transaction's value as soon as the
    /// transaction has committed and released its own guards, before the tail runs.
    /// `after_commit` releases whatever guard the value carries out of the transaction,
    /// and must never take the store.
    #[track_caller]
    pub fn write_then<T, U>(
        &self,
        session_ref: &str,
        f: impl FnOnce(&mut Tx<'_>) -> rusqlite::Result<T>,
        after_commit: impl FnOnce(T) -> U,
    ) -> Result<U, Error> {
        self.count_write_site();
        self.transact(session_ref, Passes::Nothing, f, after_commit)
    }

    #[track_caller]
    fn count_write_site(&self) {
        #[cfg(any(test, feature = "test-seams"))]
        {
            let at = std::panic::Location::caller();
            *self
                .write_sites
                .lock()
                .unwrap()
                .entry(format!("{}:{}", at.file(), at.line()))
                .or_default() += 1;
        }
    }

    /// [`Self::write`] on a session that may be frozen or have moved away. The fences still
    /// refuse a change of what moves with it ([`crate::agent_data::fences`]).
    pub(super) fn write_past_gate<T>(
        &self,
        session_ref: &str,
        f: impl FnOnce(&mut Tx<'_>) -> rusqlite::Result<T>,
    ) -> Result<T, Error> {
        self.transact(session_ref, Passes::Gate, f, |value| value)
    }

    /// [`Self::write`] for a change that the opening of the store makes to every chat it finds.
    /// `None` for a chat that refuses it: most often one that has left for another harness or
    /// computer, or is on its way there, whose copy here must stay as it is. It is left out
    /// then, because one chat must never keep all others from starting. A database that takes
    /// no change at all is noticed by the write that ends the opening's work.
    pub(super) fn change_at_open<T>(
        &self,
        session_ref: &str,
        f: impl FnOnce(&mut Tx<'_>) -> rusqlite::Result<T>,
    ) -> Option<T> {
        match self.transact(session_ref, Passes::Nothing, f, |value| value) {
            Ok(value) => Some(value),
            Err(error) => {
                tracing::info!(target: "runner", session = %session_ref, %error,
                    "a chat was left out of a change that this version makes to every chat");
                None
            }
        }
    }

    /// [`Self::write_past_gate`] for the release of a chat that has moved to another harness,
    /// which the fences let through, too.
    #[track_caller]
    pub(super) fn write_harness_release<T>(
        &self,
        session_ref: &str,
        f: impl FnOnce(&mut Tx<'_>) -> rusqlite::Result<T>,
    ) -> Result<T, Error> {
        self.transact(session_ref, Passes::GateAndFences, f, |value| value)
    }

    /// [`Self::write_past_gate`] for the owner's release of a chat that lives on another
    /// computer or in an archive ([`crate::agent_data::cuts::is_held`]).
    #[track_caller]
    pub(super) fn write_held_elsewhere<T>(
        &self,
        session_ref: &str,
        f: impl FnOnce(&mut Tx<'_>) -> rusqlite::Result<T>,
    ) -> Result<T, Error> {
        self.transact(session_ref, Passes::HeldElsewhere, f, |value| value)
    }

    #[track_caller]
    fn transact<T, U>(
        &self,
        session_ref: &str,
        passes: Passes,
        f: impl FnOnce(&mut Tx<'_>) -> rusqlite::Result<T>,
        after_commit: impl FnOnce(T) -> U,
    ) -> Result<U, Error> {
        #[cfg(any(test, feature = "test-seams"))]
        {
            self.write_transactions.fetch_add(1, Ordering::SeqCst);
            super::tests_sweep_cost::count("runner write transaction", 1);
            crate::step_cost::add(|totals| totals.store_write_transactions += 1);
        }
        let publisher = self
            .step_publisher
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let payer = self.payer.read().unwrap_or_else(|p| p.into_inner()).clone();
        let changed = std::cell::RefCell::new(None);
        let line_changed = std::cell::Cell::new(false);
        let event_anchor = std::cell::Cell::new(false);
        let budget_release_added = std::cell::Cell::new(false);
        let routing_release_added = std::cell::Cell::new(false);
        let block_order_mismatches = std::cell::RefCell::new(Default::default());
        let timing = WriterTiming::new(session_ref);
        let launch_commits = std::cell::RefCell::new(Vec::new());
        let mut frozen = None;
        #[cfg(any(test, feature = "test-seams"))]
        super::agent_data::tests::at_gate_edge(super::agent_data::tests::GateEdge::WriterWaiting);
        let result = self
            .db
            .with_conn_fenced(|tx| {
                let _callback = timing.callback();
                #[cfg(all(test, feature = "test-support"))]
                super::tests_window_writer_cost::start_callback(timing.caller.file());
                // Prepare takes the same writer. Check after it is acquired so a queued
                // write cannot use an admission check made before the freeze committed.
                let admission = match passes {
                    Passes::Nothing => self.cuts.gate.check(session_ref),
                    Passes::Gate | Passes::GateAndFences | Passes::HeldElsewhere => Ok(()),
                };
                if let Err(refusal) = admission {
                    frozen = Some(refusal);
                    return Err(rusqlite::Error::InvalidQuery);
                }
                #[cfg(any(test, feature = "test-seams"))]
                let _holding = Holding::writer();
                let mut handle = Tx {
                    launch_commits: Some(&launch_commits),
                    imported: self.has_import(session_ref),
                    tx,
                    session_ref,
                    events: Vec::new(),
                    extra_control_appended: false,
                    held_changed: Default::default(),
                    notice_sends: Default::default(),
                    notice_runs: Default::default(),
                    step_hints: publisher.as_ref().map(|_| super::step_events::HintQueue {
                        pending: Default::default(),
                        message_id: self.step_message_id.load(Ordering::Relaxed),
                        claude_code_step_key: self.claude_code_step_key.load(Ordering::Relaxed),
                        cache_chain: self.step_cache_chain.load(Ordering::Relaxed),
                        cache_policy: self.cache_policy.clone(),
                        causes: self.step_causes.clone(),
                        routing: self
                            .routing
                            .read()
                            .unwrap_or_else(|p| p.into_inner())
                            .clone(),
                    }),
                    finished_runs: Default::default(),
                    new_endings: Default::default(),
                    budget_release_added: Default::default(),
                    routing_release_added: Default::default(),
                    finished_steps: Default::default(),
                    high_water: self.high_water.as_deref(),
                    lifetime_changed: Default::default(),
                    line_changed: Default::default(),
                    turns_reread: Default::default(),
                    native_session: Default::default(),
                    session_record_changes: Default::default(),
                    content: Some(&self.content),
                    fresh: Default::default(),
                    cut_moved: Default::default(),
                    cut_sends: Default::default(),
                    cut_calls: Default::default(),
                    block_order_mismatches: Default::default(),
                    transport: Default::default(),
                    hinted_session: Default::default(),
                    payer: payer.as_deref(),
                    payer_observed: Default::default(),
                };
                let result = match passes {
                    Passes::GateAndFences => {
                        super::harness_move::retiring_source(tx, session_ref, || f(&mut handle))
                    }
                    Passes::HeldElsewhere => {
                        crate::agent_data::cuts::past_held_fence(tx, session_ref, || f(&mut handle))
                    }
                    Passes::Nothing | Passes::Gate => f(&mut handle),
                };
                let value = served_change(&changed, result)?;
                block_order_mismatches.replace(handle.block_order_mismatches.take());
                line_changed.set(handle.line_changed.get());
                event_anchor.set(handle.has_event_anchor());
                let lifetime = handle.lifetime_changed.get();
                let finished = handle.finished_runs.take();
                let ending_ids = handle.new_endings.take();
                let endings: Vec<_> = ending_ids
                    .iter()
                    .filter_map(|id| Some((id.as_str(), finished.get(id)?)))
                    .collect();
                let answered = handle.finished_steps.take();
                let hints = handle.step_hints.as_ref().map(|hints| hints.pending.take());
                let turns = match &hints {
                    Some(_) => handle.turn_notices()?,
                    None => Vec::new(),
                };
                let native = handle.native_session.take();
                let reread = handle.turns_reread.get();
                let refusal = if !endings.is_empty()
                    || lifetime
                    || native.is_some()
                    || line_changed.get()
                    || reread
                {
                    let index = self
                        .refusal_health
                        .lock()
                        .unwrap_or_else(|p| p.into_inner());
                    let next = index.next_or_none(tx, session_ref, &endings, reread);
                    Some((index, next))
                } else {
                    None
                };
                let touched = handle.session_record_changes.take();
                let payer_observed = handle.payer_observed.take();
                budget_release_added.set(handle.budget_release_added.get());
                routing_release_added.set(handle.routing_release_added.get());
                let appended = handle.flush()?;
                let session_records = self.session_record_commit(tx, touched)?;
                // Hold publication until the commit returns, in writer order. Readers
                // see neither an uncommitted host move nor an older move published late.
                let native = native.map(|next| {
                    (
                        self.native_sessions
                            .lock()
                            .unwrap_or_else(|p| p.into_inner()),
                        next,
                    )
                });
                let payer_change = payer
                    .as_deref()
                    .zip(payer_observed)
                    .map(|(payer, observed)| payer.commit(session_ref, observed));
                // The session-event notices' bodies are stored here, in this transaction,
                // so nothing after the commit stores them; the publisher's queue stays
                // locked until they are queued after the commit (`Publisher::stage`).
                // Taken last, so the commit is all it waits behind.
                let notices = match (&publisher, hints) {
                    (Some(publisher), Some(hints)) => {
                        let (hints, missing): (Vec<_>, Vec<_>) = hints
                            .into_iter()
                            .map(|hint| (hint.notice, hint.missing_cache))
                            .unzip();
                        let ordered = super::event_publish::order(turns, hints);
                        let staged = (!ordered.is_empty()).then(|| publisher.stage(tx, ordered));
                        Some((staged, missing))
                    }
                    _ => None,
                };

                Ok((
                    value,
                    appended || lifetime,
                    (answered, finished, !ending_ids.is_empty()),
                    notices,
                    native,
                    refusal,
                    session_records,
                    payer_change,
                ))
            })
            .map_err(|error| match frozen {
                Some(refusal) => refusal.into(),
                None => typed_store_error(changed.into_inner(), error),
            });
        drop(timing);
        let (
            value,
            appended,
            (answered, finished, ended),
            notices,
            native,
            refusal,
            session_records,
            payer_change,
        ) = result?;
        #[cfg(any(test, feature = "test-seams"))]
        pause::at(pause::Point::WriteCommitted);
        // The step right after the commit: it releases every guard this transaction
        // took (`session_records`, `native`, `refusal`, `payer_change` and the publisher's
        // queue) and never takes the store. Its order is the order these took effect in
        // before.
        for (mid, harness) in block_order_mismatches.into_inner() {
            self.block_order_mismatch(session_ref, &mid, harness);
        }
        if budget_release_added.get() {
            self.budget_release_wake.notify_one();
        }
        if let Some(committed) = session_records {
            committed.publish();
        }
        if let Some((mut index, next)) = native {
            index.update(session_ref, next);
        }
        if let Some((mut index, next)) = refusal {
            index.update(session_ref, next);
        }
        if line_changed.get() {
            self.lines_changed.raise(session_ref);
        }
        if event_anchor.get() {
            self.event_prune.raise(session_ref);
        }
        self.written.mark(session_ref);
        let payer_changed = payer_change.is_some();
        if let Some(committed) = payer_change {
            committed.publish();
        }
        // The transaction has committed. Queueing never waits on the bus or the store.
        if let Some((staged, missing)) = notices {
            if let Some(staged) = staged {
                staged.queue();
            }
            if let Some(payer) = &payer {
                for reason in missing.into_iter().flatten() {
                    tracing::debug!(target: "payer", session = %session_ref, reason = reason.as_str(),
                        "a step event went out without cache facts");
                    payer.count_step_without_cache(reason);
                }
            }
        }
        // The caller releases the guards it carried out of the transaction.
        let value = after_commit(value);
        if routing_release_added.get() {
            self.wake_provisional_releases();
        }
        // The tail: no guard taken in the transaction is held from here on, so this may
        // take the payer store's writer, or this store's again (routing's outbox, when a
        // run ended).
        if let Some(payer) = payer.as_ref().filter(|_| payer_changed) {
            payer.declare_known(session_ref);
        }
        // A committed launch may send the session's first request, so it goes on only once
        // the session is declared.
        for lease in launch_commits.into_inner() {
            lease.committed();
        }
        self.finish_routing(session_ref, answered, finished);
        self.prepare_next_fold(session_ref, ended);
        if let Some(payer) = &payer {
            payer.committed();
        }
        // `with_conn_fenced` has committed by the time it returns, so a woken subscriber
        // reads the events this write appended (or the lifetime it ended).
        if appended {
            self.sender(session_ref)
                .send_modify(|changes| changes.stored = changes.stored.wrapping_add(1));
        }
        Ok(value)
    }
    /// Run `f` as a journaled removal of `session_ref`: the removal is appended to the
    /// store's removals journal (`kind`, `ids`) and synced first, then `f` runs in the
    /// transaction that records it as applied. The write is fenced like [`Store::write`],
    /// and the events `f` queues are appended before the commit.
    #[track_caller]
    pub fn remove<T>(
        &self,
        session_ref: &str,
        kind: &str,
        ids: Vec<String>,
        f: impl FnOnce(&mut Tx<'_>) -> rusqlite::Result<T>,
    ) -> Result<T, Error> {
        #[cfg(any(test, feature = "test-seams"))]
        {
            self.write_transactions.fetch_add(1, Ordering::SeqCst);
            crate::step_cost::add(|totals| totals.store_write_transactions += 1);
        }
        // cortexkit-store's `remove` (from 0.4.1) is a fenced write: it checks the
        // writer's lease fence inside its own IMMEDIATE transaction before it appends
        // the record, and runs this erase in that same transaction. So a superseded
        // writer (an older process whose lease a newer one has taken) is refused
        // before anything reaches the journal, where the next open would replay it.
        // No fence check is added here, which is why the workspace requires 0.4.1: in
        // 0.4.0 `remove` appended first and did not fence the erase.
        let payer = self.payer.read().unwrap_or_else(|p| p.into_inner()).clone();
        let mut out = None;
        let line_changed = std::cell::Cell::new(false);
        let event_anchor = std::cell::Cell::new(false);
        let budget_release_added = std::cell::Cell::new(false);
        let routing_release_added = std::cell::Cell::new(false);
        let timing = WriterTiming::new(session_ref);
        // Within the erase: when the retirement's own work ends, and when the batched
        // writes it left are flushed, so a long erase names which of the three took it.
        let work_ended = std::cell::Cell::new(None::<std::time::Instant>);
        let flushed = std::cell::Cell::new(None::<std::time::Instant>);
        let result = self
            .db
            .remove(kind, ids, |tx, _| {
                let _callback = timing.callback();
                #[cfg(any(test, feature = "test-seams"))]
                let _holding = Holding::writer();
                let mut handle = Tx {
                    launch_commits: None,
                    imported: self.has_import(session_ref),
                    tx,
                    session_ref,
                    events: Vec::new(),
                    extra_control_appended: false,
                    held_changed: Default::default(),
                    notice_sends: Default::default(),
                    notice_runs: Default::default(),
                    step_hints: None,
                    finished_runs: Default::default(),
                    new_endings: Default::default(),
                    budget_release_added: Default::default(),
                    routing_release_added: Default::default(),
                    finished_steps: Default::default(),
                    high_water: self.high_water.as_deref(),
                    lifetime_changed: Default::default(),
                    line_changed: Default::default(),
                    turns_reread: Default::default(),
                    native_session: Default::default(),
                    session_record_changes: Default::default(),
                    content: Some(&self.content),
                    fresh: Default::default(),
                    cut_moved: Default::default(),
                    cut_sends: Default::default(),
                    cut_calls: Default::default(),
                    block_order_mismatches: Default::default(),
                    transport: Default::default(),
                    hinted_session: Default::default(),
                    payer: payer.as_deref(),
                    payer_observed: Default::default(),
                };
                let value = f(&mut handle)?;
                work_ended.set(Some(std::time::Instant::now()));
                line_changed.set(handle.line_changed.get());
                event_anchor.set(handle.has_event_anchor());
                let lifetime = handle.lifetime_changed.get();
                let finished = handle.finished_runs.take();
                let ending_ids = handle.new_endings.take();
                let endings: Vec<_> = ending_ids
                    .iter()
                    .filter_map(|id| Some((id.as_str(), finished.get(id)?)))
                    .collect();
                let answered = handle.finished_steps.take();
                let native = handle.native_session.take();
                let refusal_index = self
                    .refusal_health
                    .lock()
                    .unwrap_or_else(|p| p.into_inner());
                let refusal = refusal_index.next_or_none(
                    tx,
                    session_ref,
                    &endings,
                    handle.turns_reread.get(),
                );
                let touched = handle.session_record_changes.take();
                let payer_observed = handle.payer_observed.take();
                budget_release_added.set(handle.budget_release_added.get());
                routing_release_added.set(handle.routing_release_added.get());
                let appended = handle.flush()? || lifetime;
                flushed.set(Some(std::time::Instant::now()));
                let session_records = self.session_record_commit(tx, touched)?;
                let native = native.map(|next| {
                    (
                        self.native_sessions
                            .lock()
                            .unwrap_or_else(|p| p.into_inner()),
                        next,
                    )
                });
                let refusal = (refusal_index, refusal);
                let payer_change = payer
                    .as_deref()
                    .zip(payer_observed)
                    .map(|(payer, observed)| payer.commit(session_ref, observed));
                out = Some((
                    value,
                    appended,
                    (answered, finished, !ending_ids.is_empty()),
                    native,
                    refusal,
                    session_records,
                    payer_change,
                ));
                Ok(())
            })
            .map_err(|error| crate::removals::describe(&error));
        if let Some((began, ended)) = timing.callback.get().filter(|_| out.is_some()) {
            if timing.started.elapsed() > LONG_WRITER_CALL {
                let ms = |d: std::time::Duration| d.as_millis() as u64;
                let work = work_ended.get().unwrap_or(ended);
                let flush = flushed.get().unwrap_or(ended);
                tracing::warn!(target: "store", session = session_ref,
                    before_erase_ms = ms(began - timing.started),
                    erase_ms = ms(ended - began),
                    work_ms = ms(work - began),
                    flush_ms = ms(flush.saturating_duration_since(work)),
                    after_flush_ms = ms(ended.saturating_duration_since(flush)),
                    commit_ms = ms(ended.elapsed()),
                    "long removal phases");
            }
        }
        drop(timing);
        result?;
        if budget_release_added.get() {
            self.budget_release_wake.notify_one();
        }
        if routing_release_added.get() {
            self.wake_provisional_releases();
        }
        if line_changed.get() {
            self.lines_changed.raise(session_ref);
        }
        if event_anchor.get() {
            self.event_prune.raise(session_ref);
        }
        self.written.mark(session_ref);
        let (
            value,
            appended,
            (answered, finished, ended),
            native,
            (mut refusal_index, refusal),
            session_records,
            payer_change,
        ) = out.expect("a removal that committed ran its erase");
        if let Some(committed) = session_records {
            committed.publish();
        }
        if let Some((mut index, next)) = native {
            index.update(session_ref, next);
        }
        refusal_index.update(session_ref, refusal);
        drop(refusal_index);
        let payer_changed = payer_change.is_some();
        if let Some(committed) = payer_change {
            committed.publish();
        }
        // Every guard the removal took inside its transaction is released above, so the
        // tail may take the store's writer again, as [`Store::write`]'s does.
        if let Some(payer) = payer.as_ref().filter(|_| payer_changed) {
            payer.declare_known(session_ref);
        }
        self.finish_routing(session_ref, answered, finished);
        self.prepare_next_fold(session_ref, ended);
        if let Some(payer) = &payer {
            payer.committed();
        }
        if appended {
            self.sender(session_ref)
                .send_modify(|changes| changes.stored = changes.stored.wrapping_add(1));
        }
        Ok(value)
    }
    /// One batch of the pass that drops message bodies the runner still holds
    /// (`Tx::release_held`), in three steps so that no store connection is held while
    /// the harness answers: pick rows on a read snapshot, read their messages from the
    /// harness on a blocking thread, then apply in one write that skips any row changed
    /// since the pick. A batch that comes back with `changed` set may be partly applied:
    /// the caller must not record the pass as done and must run it again.
    pub async fn release_held_later(
        &self,
        session_ref: &str,
        codec: &'static dyn entry_codec::EntryCodec,
        after: Option<(String, u64)>,
        limit: usize,
    ) -> Result<entries::Released, Error> {
        let batch = self.snapshot(session_ref, |tx| tx.pick_held(codec, after, limit))?;
        let store = self.clone();
        let session_ref = session_ref.to_owned();
        tokio::task::spawn_blocking(move || {
            let batch = batch.read(true)?;
            store.write(&session_ref, |tx| tx.release_held(batch))
        })
        .await?
    }

    /// One batch of the pass that moves replies to their cleaned digest
    /// (`Tx::reseal_replies`), in the three steps of [`Self::release_held_later`] and
    /// with the same rule for a batch that comes back `changed`.
    pub(crate) async fn reseal_replies_later(
        &self,
        session_ref: &str,
        codec: &'static dyn entry_codec::EntryCodec,
        after: Option<(String, u64)>,
        limit: usize,
        now: u64,
    ) -> Result<entries::Released, Error> {
        let batch = self.snapshot(session_ref, |tx| tx.pick_replies(after, limit))?;
        let store = self.clone();
        let session_ref = session_ref.to_owned();
        tokio::task::spawn_blocking(move || {
            let batch = batch.read(false)?;
            store.write(&session_ref, |tx| tx.reseal_replies(codec, batch, now))
        })
        .await?
    }

    /// As [`Self::reseal_replies_later`], for the replies named `mids` alone: the ones
    /// reads found on the digest of an earlier served form
    /// ([`harness_content::EarlierSeals`]).
    pub(crate) async fn reseal_named_later(
        &self,
        session_ref: &str,
        codec: &'static dyn entry_codec::EntryCodec,
        mids: Vec<String>,
        now: u64,
    ) -> Result<entries::Released, Error> {
        let batch = self.snapshot(session_ref, |tx| tx.pick_replies_named(&mids))?;
        let store = self.clone();
        let session_ref = session_ref.to_owned();
        tokio::task::spawn_blocking(move || {
            let batch = batch.read(false)?;
            store.write(&session_ref, |tx| tx.reseal_replies(codec, batch, now))
        })
        .await?
    }

    /// One batch of the pass that drops the arguments call records still hold
    /// (`Tx::release_call_args`), in the three steps of [`Self::release_held_later`] and
    /// with the same rule for a batch that comes back `changed`.
    pub(crate) async fn release_call_args_later(
        &self,
        session_ref: &str,
        codec: &'static dyn entry_codec::EntryCodec,
        after: Option<(String, u64)>,
        limit: usize,
    ) -> Result<entries::Released, Error> {
        let batch = self.snapshot(session_ref, |tx| tx.pick_call_args(after, limit))?;
        let store = self.clone();
        let session_ref = session_ref.to_owned();
        tokio::task::spawn_blocking(move || {
            let batch = batch.read()?;
            store.write(&session_ref, |tx| tx.release_call_args(codec, batch))
        })
        .await?
    }

    pub(super) fn database_damage(&self) -> DatabaseDamage {
        self.db.damage.clone()
    }

    /// Whether the store's single writer becomes free within `wait`. The check runs on a
    /// blocking thread because the writer is a synchronous mutex; a check that outlives
    /// `wait` finishes later on that thread, taking and releasing the writer without
    /// doing anything.
    pub async fn writer_free_within(&self, wait: std::time::Duration) -> bool {
        let db = self.db.clone();
        let check = tokio::task::spawn_blocking(move || db.with_conn(|_| Ok(())).is_ok());
        matches!(tokio::time::timeout(wait, check).await, Ok(Ok(true)))
    }
    /// A read in one transaction, so the records it sees come from one snapshot. It runs
    /// on one of the store's read connections ([`Store::snapshot`]), so it never waits
    /// for the writer; it can queue no events and write nothing.
    #[cfg_attr(any(test, feature = "test-seams"), track_caller)]
    pub fn read<T>(
        &self,
        session_ref: &str,
        f: impl FnOnce(&Tx<'_>) -> rusqlite::Result<T>,
    ) -> Result<T, Error> {
        self.snapshot(session_ref, f)
    }
    /// [`Tx::entry_page_index`], reading the bodies the runner doesn't hold back from the
    /// harness only after the store's connection is released: that read can be a slow
    /// HTTP request, and every session's store work waits while the connection is held.
    /// The calling thread waits for the harness; [`Store::entry_page_later`] awaits it.
    pub(crate) fn entry_page_unlocked(
        &self,
        session_ref: &str,
        lineage: &str,
        start: u64,
        limit: usize,
        max_bytes: usize,
    ) -> Result<entries::Page, Error> {
        let (mut page, read) = self.snapshot(session_ref, |tx| {
            let mut page = tx.entry_page_index(lineage, start, limit, max_bytes)?;
            let read = tx.body_read(&mut page.entries)?;
            Ok((page, read))
        })?;
        page.entries =
            entries::fill_bodies(page.entries, read).map_err(|error| Box::new(error) as Error)?;
        Ok(page)
    }
    /// [`Store::entry_page_unlocked`], awaiting the harness's answer instead of blocking
    /// the calling thread on it. The harness is asked for the page's messages in runs: a
    /// server that takes tens of milliseconds for a message takes seconds for a hundred
    /// asked for one by one.
    pub(crate) async fn entry_page_later(
        &self,
        session_ref: &str,
        lineage: &str,
        start: u64,
        limit: usize,
        max_bytes: usize,
    ) -> Result<entries::Page, Error> {
        let (catalog, entries) = self
            .entries_runs_later(session_ref, lineage, false, |tx| {
                let page = tx.entry_page_index(lineage, start, limit, max_bytes)?;
                Ok((page.catalog, page.entries))
            })
            .await?;
        Ok(entries::Page { catalog, entries })
    }
    /// Entries with their bodies, read in two steps so no store connection is held while
    /// the harness answers: `index` picks the entries' index rows on a pooled read
    /// connection (with any value it also wants from that snapshot), then the bodies the
    /// runner doesn't hold are read back from the harness, awaited, once the connection
    /// is released. That read can be a slow HTTP request to a server every session
    /// shares. Each body read back is checked against the digest its index row took at
    /// intake ([`entries::fill_bodies`]), so it is the body of exactly the entry the
    /// snapshot named, or refused by name. With `cached`, bodies read lately are served
    /// from memory and kept there ([`harness_content::BodyCache`]), for a message reads
    /// ask for again and again.
    pub async fn entries_later<A>(
        &self,
        session_ref: &str,
        cached: bool,
        index: impl FnOnce(&Tx<'_>) -> rusqlite::Result<(A, Vec<entries::Entry>)>,
    ) -> Result<(A, Vec<entries::Entry>), Error> {
        let (first, found, read) = self.snapshot(session_ref, |tx| {
            let (first, mut found) = index(tx)?;
            let read = tx.body_read(&mut found)?;
            Ok((first, found, read))
        })?;
        let read = read.map(|read| if cached { read.cached() } else { read });
        let found = entries::fill_bodies_later(found, read)
            .await
            .map_err(|error| Box::new(error) as Error)?;
        Ok((first, found))
    }
    /// [`Store::entries_later`] for a caller that can't await: the calling thread waits
    /// for the harness, but no store connection is held meanwhile.
    pub(crate) fn entries_unlocked<A>(
        &self,
        session_ref: &str,
        index: impl FnOnce(&Tx<'_>) -> rusqlite::Result<(A, Vec<entries::Entry>)>,
    ) -> Result<(A, Vec<entries::Entry>), Error> {
        let (first, found, read) = self.snapshot(session_ref, |tx| {
            let (first, mut found) = index(tx)?;
            let read = tx.body_read(&mut found)?;
            Ok((first, found, read))
        })?;
        let found = entries::fill_bodies(found, read).map_err(|error| Box::new(error) as Error)?;
        Ok((first, found))
    }
    /// One entry the index row `index` picks, its body read back from the harness, if
    /// the runner doesn't hold it, only after the store's connection is released
    /// ([`Store::entries_later`]).
    pub(crate) async fn entry_later(
        &self,
        session_ref: &str,
        cached: bool,
        index: impl FnOnce(&Tx<'_>) -> rusqlite::Result<Option<entries::Entry>>,
    ) -> Result<Option<entries::Entry>, Error> {
        let ((), found) = self
            .entries_later(session_ref, cached, |tx| {
                Ok(((), index(tx)?.into_iter().collect()))
            })
            .await?;
        Ok(found.into_iter().next())
    }
    /// Read a consistent snapshot of what was committed, on one of the store's pooled
    /// read connections rather than the writer: a read neither waits behind a write nor
    /// holds one up. It sees every write that committed before its first query, never
    /// a write still in progress, so a read that must see its own transaction's rows
    /// belongs inside that [`Store::write`]. The snapshot keeps the WAL from being reset
    /// while it is open, and the pool is small, so `f` stays short: it never reads a
    /// message body from the harness. A read that needs bodies picks its entries' index
    /// rows here and reads the bodies once the connection is released
    /// ([`Store::entries_later`]).
    #[cfg_attr(any(test, feature = "test-seams"), track_caller)]
    pub fn snapshot<T>(
        &self,
        session_ref: &str,
        f: impl FnOnce(&Tx<'_>) -> rusqlite::Result<T>,
    ) -> Result<T, Error> {
        #[cfg(any(test, feature = "test-seams"))]
        let _cost = (
            super::tests_sweep_cost::read(),
            super::tests_intake_cost::read(),
        );
        let changed = std::cell::RefCell::new(None);
        self.db
            .with_snapshot(|tx| {
                #[cfg(any(test, feature = "test-seams"))]
                let _holding = Holding::pool();
                served_change(&changed, f(&self.reading(tx, session_ref)))
            })
            .map_err(|error| typed_store_error(changed.into_inner(), error))
    }
    /// Run `f` with one of the pooled read connections for all the snapshots that it takes on
    /// this thread. Each is still a snapshot of its own, so `f` sees what is committed meanwhile.
    /// For work that takes many of them, such as one message of a page: getting a connection
    /// each time costs more than most of its queries.
    pub(crate) fn with_one_connection<T>(&self, f: impl FnOnce() -> T) -> Result<T, Error> {
        Ok(self.db.with_one_connection(f)?)
    }
    /// A handle for reading in `tx`: it queues no events and admits nothing.
    pub(crate) fn reading<'a>(&'a self, tx: &'a Transaction<'a>, session_ref: &'a str) -> Tx<'a> {
        Tx {
            launch_commits: None,
            imported: self.has_import(session_ref),
            tx,
            session_ref,
            events: Vec::new(),
            extra_control_appended: false,
            held_changed: Default::default(),
            notice_sends: Default::default(),
            notice_runs: Default::default(),
            step_hints: None,
            finished_runs: Default::default(),
            new_endings: Default::default(),
            budget_release_added: Default::default(),
            routing_release_added: Default::default(),
            finished_steps: Default::default(),
            high_water: None,
            lifetime_changed: Default::default(),
            line_changed: Default::default(),
            turns_reread: Default::default(),
            native_session: Default::default(),
            session_record_changes: Default::default(),
            content: Some(&self.content),
            fresh: Default::default(),
            cut_moved: Default::default(),
            cut_sends: Default::default(),
            cut_calls: Default::default(),
            block_order_mismatches: Default::default(),
            transport: Default::default(),
            hinted_session: Default::default(),
            payer: None,
            payer_observed: Default::default(),
        }
    }

    pub(super) fn block_order_mismatch(&self, session: &str, mid: &str, harness: &str) {
        self.block_order_mismatches.fetch_add(1, Ordering::Relaxed);
        tracing::warn!(target: "thalamus-harness.display", session, mid, harness,
            "recorded block order does not match stored parts");
    }
    /// Whether `publisher` keeps its notices' bodies in this store, where a write stores
    /// them in its own transaction.
    pub(super) fn holds_bodies_of(&self, publisher: &crate::session_events::Publisher) -> bool {
        publisher.stores_in(&self.db)
    }
    fn wake_provisional_releases(&self) {
        if let Some(relay) = self
            .routing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
        {
            relay.wake_provisional_releases();
        }
    }

    fn finish_routing(
        &self,
        session: &str,
        steps: FinishedSteps,
        finished: std::collections::BTreeMap<String, crate::routing::RunEnd>,
    ) {
        if let Some(runner) = self
            .discovery_runner
            .upgrade()
            .filter(|_| !finished.is_empty())
        {
            let provider = runner.plan_provider();
            for run in finished.keys() {
                if let Some(provider) = &provider {
                    crate::native_tools::end_person_steers_for_run(provider, run);
                }
                runner.finish_run_wait(session, run);
            }
            if finished.values().any(crate::routing::RunEnd::unconnected) {
                runner.note_failed_connection(session);
            }
        }
        if let Some(relay) = self
            .routing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
        {
            for ((run, provider, model, completed), ended) in steps {
                relay.step_finished(session, &run, &provider, &model);
                if completed {
                    relay.answered(session, &run, ended);
                }
            }
            for (run, end) in finished {
                relay.run_ended(session, &run, &end);
            }
        }
    }

    fn prepare_next_fold(&self, session: &str, ended: bool) {
        if ended {
            if let Some(runner) = self.discovery_runner.upgrade() {
                runner.queue_tool_discovery(session);
            }
        }
    }

    pub fn last_cursor(&self, session_ref: &str) -> Result<Option<Cursor>, Error> {
        Ok(self.db.with_read(|c| {
            c.query_row(
                "SELECT wal_seq, sub_index FROM harness_runner_subscribe_event WHERE session_ref=?1 ORDER BY wal_seq DESC, sub_index DESC LIMIT 1",
                [session_ref],
                |r| Ok(Cursor { epoch: self.epoch(), wal_seq: r.get::<_, i64>(0)? as u64, sub_index: r.get::<_, i64>(1)? as u64, session: Some(Cursor::session_of(session_ref)) }),
            )
            .optional()
        })?)
    }

    /// The newest admission or transition event naming `lineage`: where the current
    /// lineage began. Read through `harness_runner_event_lineage` ([`LINEAGE_START`]).
    pub(crate) fn lineage_cursor(
        &self,
        session_ref: &str,
        lineage: &str,
    ) -> Result<Option<Cursor>, Error> {
        Ok(self.db.with_read(|c| {
            c.query_row(LINEAGE_START, [session_ref, lineage], |row| {
                Ok(Cursor {
                    epoch: self.epoch(),
                    wal_seq: read_u64(row, 0)?,
                    sub_index: read_u64(row, 1)?,
                    session: Some(Cursor::session_of(session_ref)),
                })
            })
            .optional()
        })?)
    }
    /// Whether `cursor` names an event this session holds. Every cursor the runner
    /// issues for a session names one of its events, so one that names none names an
    /// event no longer kept (or was made up).
    pub(crate) fn holds_event(&self, session_ref: &str, cursor: &Cursor) -> Result<bool, Error> {
        let (Ok(wal_seq), Ok(sub_index)) = (
            i64::try_from(cursor.wal_seq),
            i64::try_from(cursor.sub_index),
        ) else {
            return Ok(false);
        };
        Ok(self.db.with_read(|c| {
            c.query_row(
                "SELECT EXISTS(SELECT 1 FROM harness_runner_subscribe_event WHERE session_ref=?1 AND wal_seq=?2 AND sub_index=?3)",
                params![session_ref, wal_seq, sub_index],
                |row| row.get(0),
            )
        })?)
    }
    /// Durable events strictly after `after` (from the first event when `None`), at most
    /// `limit` of them, in stream order.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn events_after(
        &self,
        session_ref: &str,
        after: Option<Cursor>,
        limit: usize,
    ) -> Result<Vec<(Cursor, Value)>, Error> {
        let rows = self.snapshot(session_ref, |tx| {
            self.event_rows_after(tx, after.as_ref(), limit)
        })?;
        decode_event_rows(rows)
    }

    pub(super) fn event_rows_after(
        &self,
        tx: &Tx<'_>,
        after: Option<&Cursor>,
        limit: usize,
    ) -> rusqlite::Result<Vec<(Cursor, String)>> {
        let (wal, sub) = after.map_or((0, -1), |c| (c.wal_seq as i64, c.sub_index as i64));
        self.event_reads.fetch_add(1, Ordering::SeqCst);
        let session = Some(Cursor::session_of(tx.session_ref));
        let mut query = tx.tx.prepare(
            "SELECT wal_seq, sub_index, event FROM harness_runner_subscribe_event WHERE session_ref=?1 AND (wal_seq, sub_index) > (?2, ?3) ORDER BY wal_seq, sub_index LIMIT ?4",
        )?;
        let rows = query.query_map(params![tx.session_ref, wal, sub, limit as i64], |r| {
            Ok((
                Cursor {
                    epoch: self.epoch(),
                    wal_seq: r.get::<_, i64>(0)? as u64,
                    sub_index: r.get::<_, i64>(1)? as u64,
                    session: session.clone(),
                },
                r.get::<_, String>(2)?,
            ))
        })?;
        rows.collect()
    }
    /// Whether a session hosted on `harness` is recorded and not expired.
    pub fn holds_live_session(&self, harness: &str) -> Result<bool, Error> {
        Ok(self.db.with_read(|c| {
            c.query_row(
                "SELECT EXISTS(SELECT 1 FROM harness_runner_session WHERE json_valid(record) AND json_extract(record,'$.harness')=?1 AND json_extract(record,'$.expired_at') IS NULL)",
                [harness],
                |r| r.get::<_, bool>(0),
            )
        })?)
    }
    /// Whether the server named by a content locator has an unexpired session.
    pub(crate) fn holds_live_opencode2_session_on(&self, server: &str) -> Result<bool, Error> {
        Ok(self.db.with_read(|c| {
            c.query_row(
                "SELECT EXISTS(SELECT 1 FROM harness_runner_session WHERE CASE WHEN json_valid(record) THEN json_extract(record,'$.harness')=?1 AND json_extract(record,'$.expired_at') IS NULL AND json_extract(record,'$.content.harness')=?1 AND json_extract(record,'$.content.server')=?2 ELSE 0 END)",
                [crate::runner::host::OPENCODE2, server],
                |r| r.get::<_, bool>(0),
            )
        })?)
    }
    /// Startup's Pi adoption index reads each Pi session row once, never its
    /// entries or journal. Malformed records remain for per-session recovery.
    #[cfg(any(unix, windows, test))]
    pub(crate) fn pi_session_files(&self) -> Result<Vec<(String, std::path::PathBuf)>, Error> {
        Ok(self.db.with_read(|c| {
            let mut query = c.prepare("SELECT json_extract(record,'$.key'), json_extract(record,'$.content.file') FROM harness_runner_session WHERE CASE WHEN json_valid(record) THEN json_extract(record,'$.harness')='pi' AND json_extract(record,'$.content.harness')='pi' AND json_type(record,'$.key')='text' AND json_type(record,'$.content.file')='text' ELSE 0 END ORDER BY session_ref")?;
            let files = query.query_map([], |row| {
                Ok((row.get::<_, String>(0)?, std::path::PathBuf::from(row.get::<_, String>(1)?)))
            })?.collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(files)
        })?)
    }

    /// The sessions the watcher, startup recovery and the shutdown seal visit: each whose
    /// current lineage has a window, and each expired one whose cleanup hasn't finished.
    /// An expired session whose cleanup finished has nothing left to do, and the store
    /// keeps its record for good, so listing it would make every pass visit every session
    /// ever expired. A session written again is still found through [`Store::written`].
    pub fn session_refs(&self) -> Result<Vec<String>, Error> {
        #[cfg(any(test, feature = "test-seams"))]
        let _cost = super::tests_sweep_cost::work("session_refs backstop SQL");
        Ok(self.db.with_read(|c| {
            // Leave malformed records to per-session recovery: decoding one bad
            // record here would prevent every other session from recovering.
            let mut query =
                c.prepare("SELECT session_ref FROM harness_runner_session s WHERE CASE WHEN json_valid(record) THEN ((json_extract(record,'$.expired_at') IS NOT NULL AND NOT EXISTS(SELECT 1 FROM harness_runner_cleanup c WHERE c.session_ref=s.session_ref AND c.lineage=json_extract(s.record,'$.lineage') AND c.compaction=0 AND c.shim=0 AND c.host=0)) OR EXISTS(SELECT 1 FROM harness_runner_window w WHERE w.session_ref=s.session_ref AND w.lineage=json_extract(s.record,'$.lineage'))) ELSE 1 END ORDER BY session_ref")?;
            let mut refs = query
                .query_map([], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            if self.cuts.gate.has_closed() {
                refs.retain(|reference| !self.cuts.gate.closed(reference));
            }
            Ok(refs)
        })?)
    }
}

/// Decode once the read connection is back in the pool.
pub(super) fn decode_event_rows(
    rows: Vec<(Cursor, String)>,
) -> Result<Vec<(Cursor, Value)>, Error> {
    Ok(rows
        .into_iter()
        .map(|(cursor, text)| Ok((cursor, decode(&text)?)))
        .collect::<rusqlite::Result<_>>()?)
}

/// The sessions written since the watcher's sweep last took them. Every committed write
/// of a session's records ([`Store::write`] and [`Store::remove`]) marks its session, so
/// the sweep visits a session that something changed on its next tick without having
/// to visit every session to find it. Kept in memory only: the first sweep after a
/// start visits every session anyway.
#[derive(Default)]
pub struct Written(Mutex<std::collections::BTreeSet<String>>);

impl Written {
    /// Note that `session_ref` was written. Writes not of one session (an empty
    /// reference) have no session for the sweep to visit, and are not noted.
    pub(crate) fn mark(&self, session_ref: &str) {
        if session_ref.is_empty() {
            return;
        }
        let mut written = self.0.lock().unwrap_or_else(|p| p.into_inner());
        if !written.contains(session_ref) {
            written.insert(session_ref.to_owned());
        }
    }

    /// Every session written since the last call, leaving none.
    pub fn take(&self) -> std::collections::BTreeSet<String> {
        std::mem::take(&mut *self.0.lock().unwrap_or_else(|p| p.into_inner()))
    }
}
