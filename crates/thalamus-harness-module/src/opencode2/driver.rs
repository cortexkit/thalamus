//! Brings each hosted session's finished messages into the runner. The server's event
//! stream says when a session changed; the driver then reads the session's newest messages
//! through the API until it reaches one the runner already stored, and hands the new ones
//! to the runner, oldest first, in batches. A message is handed over only
//! once it is finished, so an assistant message still being written waits for the next
//! pass. Events missed while the stream was down are covered by a pass over every session
//! when it reconnects.
//!
//! Only an event that can change the rows the runner takes in starts a pass ([`effect`]):
//! a reply's streamed text doesn't, since the reply is handed over only once its step
//! ends. When passes run, and how a failing pass backs off, is [`schedule`]'s.
//!
//! The same stream carries a reply's text while the model writes it. The driver passes it
//! on as live display frames under the reply's message id ([`live`]), so readers see the
//! words before the message is stored; the stored message then replaces them. It also
//! says when the reply hands a tool call to execution, which the driver passes on as the
//! call's start, so readers see a call while it runs rather than once its reply is stored.
use super::Opencode2Host;
use crate::bridge::shim_v4::{Batch, Message};
use crate::runner::store::entry_codec::opencode2::model_role;
use crate::runner::window_ingest::{OpencodeOrder, PartOfRead, ReadSoFar, Then};
use crate::runner::{Runner, Undo, UndoWitness};
use schedule::{Activity, Failure, Note, Schedule};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, Weak};
use thalamus_harness_opencode::v2::Client;

#[cfg(test)]
use crate::runner::tests_intake_cost as cost;

mod gaps;
mod late;
pub(crate) mod moved;
pub(crate) mod provisional;
mod schedule;
mod steer_order;

/// Messages per page read from the server.
const PAGE: u32 = 100;
/// The first page of a pass, newest first. Most passes find the newest message already
/// stored, and an operation starts one on every call, so the first read asks for only a
/// few messages; a later page asks for [`PAGE`].
const FIRST_PAGE: u32 = 8;
/// How long a pass waits for the server's word on whether the chat is at work.
const ACTIVE_WAIT: std::time::Duration = std::time::Duration::from_secs(2);
/// The most messages one batch hands the runner, and how many an intake's first batch does.
const BATCH: usize = 500;
const FIRST_BATCH: usize = moved::BATCH;
/// The most JSON one batch hands the runner; a single longer message is a batch of its own.
const BATCH_BYTES: usize = 2 << 20;
/// How long storing one batch should take. A batch is one transaction on the store's only
/// writer, which every session shares and which no write of an intake may hold longer
/// than 250 ms, so this leaves room for a computer that is suddenly busier.
const BATCH_TIME: std::time::Duration = std::time::Duration::from_millis(80);

/// The reason a session's running turn ends with when the driver can't take in the
/// session's messages: the one the runner already gives a transcript it can't read
/// (`window_ingest`), so the run ends `error`, class `runner`, as a refused step does.
pub(crate) const STUCK_REASON: &str = "transcript_unreadable";

/// Per session, for tests: how many passes reported to the runner, and how many messages
/// passes read from the server.
#[cfg(test)]
pub(crate) static PASS_COUNTS: std::sync::LazyLock<Mutex<HashMap<String, (u64, u64)>>> =
    std::sync::LazyLock::new(Default::default);

/// Per session, for tests: how many passes the driver started by itself (an event or its
/// schedule, not a caller), and the type of every event the stream delivered for it.
#[cfg(test)]
pub(crate) static DRIVER_PASSES: std::sync::LazyLock<Mutex<HashMap<String, u64>>> =
    std::sync::LazyLock::new(Default::default);
#[cfg(test)]
pub(crate) static EVENT_TYPES: std::sync::LazyLock<
    Mutex<HashMap<String, std::collections::BTreeMap<String, u64>>>,
> = std::sync::LazyLock::new(Default::default);

/// A lock that a test holds to keep the driver's own passes of session `native` waiting.
/// Unlike [`Driver::hold_pass_for_test`], it lets a send or a read catch up meanwhile.
#[cfg(test)]
pub(crate) fn own_passes_for_test(native: &str) -> Arc<tokio::sync::Mutex<()>> {
    static HELD: std::sync::LazyLock<Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>> =
        std::sync::LazyLock::new(Default::default);
    let mut held = HELD.lock().unwrap();
    held.entry(native.to_owned()).or_default().clone()
}

pub struct Driver {
    host: Arc<Opencode2Host>,
    runner: Weak<Runner>,
    /// Each session's pass schedule: when the driver reads it next, and its failed passes.
    schedules: Mutex<HashMap<String, Arc<Schedule>>>,
    /// One pass at a time per session, whether a wake-up or a caller started it.
    passes: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    catch_ups: Mutex<HashMap<String, CatchUp>>,
    /// Per session, the queue of live events its task turns into frames for the runner.
    live: Mutex<HashMap<String, Arc<live::Queue>>>,
    /// Per session, the rows newer than the newest stored message that the last pass
    /// handed the runner, each with a hash of its contents. OpenCode keeps rows the
    /// runner never stores (an `idle` row, an agent or model switch), and they stay
    /// newer than every stored message, so without this every pass would hand them
    /// over again. A row whose contents changed since (an answer still being written)
    /// is handed again. A new server's launch bound also changes what can be stored:
    /// an unchanged unfinished reply may now be abandoned.
    handed: Mutex<HashMap<String, Handed>>,
    /// Per session, the messages OpenCode said it rewrote (`session.message.content.updated`)
    /// since the last pass. A pass reads only messages newer than the newest the runner
    /// stores, so it reads each of these again by id for the host's kept transcript.
    rewritten: Mutex<HashMap<String, std::collections::BTreeSet<String>>>,
    named_rows: Mutex<HashMap<String, std::collections::HashSet<String>>>,
    /// The durable log cursor and any gap after it, by session.
    seqs: Mutex<HashMap<String, Sequence>>,
    gaps: Mutex<gaps::Work>,
    /// Signalled when a server becomes ready for log reads ([`Self::server_ready`]), so a
    /// recovery that found none ready runs then.
    server_ready: Arc<tokio::sync::Notify>,
    /// Per session, the moved rows file a pass refused ([`moved`]), until a later check
    /// passes or the file is gone.
    refused: Mutex<HashMap<String, moved::Refused>>,
    /// Per session, what the driver knows of its newest stored reply: final, or stored
    /// before it was final, so it may still change on the server ([`provisional`]). A
    /// session not listed has a newest reply not checked since the driver started.
    newest_replies: Mutex<HashMap<String, provisional::NewestReply>>,
    pub(super) tool_steps: super::tool_step::Streams,
    /// For tests: simulate an earlier driver that never checked for changed replies.
    #[cfg(test)]
    pub(crate) skip_reply_checks: std::sync::atomic::AtomicBool,
    #[cfg(test)]
    retake_pause: Mutex<Option<provisional::RetakePause>>,
    /// Holds the next pass right before it hands over the messages it read.
    #[cfg(test)]
    hand_over_pause: Mutex<Option<provisional::RetakePause>>,
    /// For tests: `true` keeps the event stream down (it is left, and not connected
    /// again until this is `false`), and how many times it connected.
    #[cfg(test)]
    stream_down: tokio::sync::watch::Sender<bool>,
    #[cfg(test)]
    connections: std::sync::atomic::AtomicU64,
    #[cfg(test)]
    event_client: std::sync::OnceLock<Arc<Client>>,
    /// For tests: deliver text and reasoning starts late ([`late_starts::LateStarts`]).
    #[cfg(test)]
    pub(crate) late_starts: late_starts::LateStarts,
}

#[derive(PartialEq, Eq)]
struct Handed {
    hashes: HashMap<String, u64>,
    launched_at_ms: Option<u64>,
}

#[derive(Clone)]
struct CatchUp {
    launched_at_ms: Option<u64>,
    lineage: String,
    held: Option<String>,
    /// Seek the surviving anchor newest-first without retaining rows, then take in
    /// the interval after it oldest-first so each committed batch is a durable prefix.
    order: &'static str,
    cursor: Option<String>,
}

/// Whether the chat is at work, as its server says. A server that is busy with the turns of its
/// other chats holds nobody up: the chat is looked at again a little later.
async fn activity_of(client: &Client, native: &str) -> Activity {
    match tokio::time::timeout(ACTIVE_WAIT, client.active(native)).await {
        Ok(Ok(true)) => Activity::Busy,
        Ok(Ok(false)) => Activity::Idle,
        Ok(Err(_)) | Err(_) => Activity::Unknown,
    }
}

struct Pass {
    activity: Activity,
    handed: bool,
    /// A read budget ended the pass before it could finish. Unlike an unfinished
    /// reply, more history can be taken in now without waiting for the host to write.
    more_history: bool,
}

impl Pass {
    fn done(activity: Activity, handed: bool) -> Self {
        Self {
            activity,
            handed,
            more_history: false,
        }
    }

    fn more(handed: bool) -> Self {
        Self {
            activity: Activity::Busy,
            handed,
            more_history: true,
        }
    }
}

#[derive(Clone, Copy)]
struct Sequence {
    through: u64,
    /// The newest event seen past a hole. Keep the cursor before the hole until a log
    /// accounts for it, even if later notifications arrive out of order.
    dirty_through: Option<u64>,
}

impl From<u64> for Sequence {
    fn from(through: u64) -> Self {
        Self {
            through,
            dirty_through: None,
        }
    }
}

impl Driver {
    pub fn start(host: Arc<Opencode2Host>, runner: Weak<Runner>) -> Arc<Self> {
        let driver = Arc::new(Self {
            host,
            runner,
            schedules: Mutex::new(HashMap::new()),
            passes: Mutex::new(HashMap::new()),
            catch_ups: Mutex::new(HashMap::new()),
            handed: Mutex::new(HashMap::new()),
            rewritten: Mutex::new(HashMap::new()),
            named_rows: Mutex::new(HashMap::new()),
            seqs: Mutex::new(HashMap::new()),
            gaps: Mutex::new(gaps::Work::default()),
            server_ready: Arc::default(),
            refused: Mutex::new(HashMap::new()),
            newest_replies: Mutex::new(HashMap::new()),
            tool_steps: Default::default(),
            #[cfg(test)]
            skip_reply_checks: Default::default(),
            #[cfg(test)]
            retake_pause: Default::default(),
            #[cfg(test)]
            hand_over_pause: Default::default(),
            live: Mutex::new(HashMap::new()),
            #[cfg(test)]
            stream_down: tokio::sync::watch::channel(false).0,
            #[cfg(test)]
            connections: Default::default(),
            #[cfg(test)]
            event_client: Default::default(),
            #[cfg(test)]
            late_starts: Default::default(),
        });
        tokio::spawn(follow(Arc::downgrade(&driver)));
        driver
    }

    /// `native`'s schedule, made when the session first needs one.
    fn schedule(&self, native: &str) -> Arc<Schedule> {
        self.schedules
            .lock()
            .unwrap()
            .entry(native.to_owned())
            .or_default()
            .clone()
    }

    /// Schedule a pass over `native`'s messages, starting the session's task the first
    /// time.
    pub fn wake(self: &Arc<Self>, native: &str) {
        let schedule = self.schedule(native);
        if !schedule.changed(self.host.activity()) {
            return;
        }
        let driver = Arc::downgrade(self);
        let native = native.to_owned();
        tokio::spawn(schedule::run(schedule, move || {
            let driver = driver.clone();
            let native = native.clone();
            async move {
                let driver = driver.upgrade()?;
                #[cfg(test)]
                {
                    *DRIVER_PASSES
                        .lock()
                        .unwrap()
                        .entry(native.clone())
                        .or_default() += 1;
                }
                #[cfg(test)]
                let _held = own_passes_for_test(&native).lock_owned().await;
                let outcome = driver.pass(&native, false).await.map(|pass| pass.activity);
                driver.note(&native, &outcome);
                Some(outcome)
            }
        }));
    }

    /// Take `event`, one the server published for hosted session `native`: schedule a
    /// pass when it can change what the runner holds, and pass the reply events among
    /// them to the session's live task, which turns them into live frames.
    pub(super) fn event(self: &Arc<Self>, native: &str, event: &Value) {
        self.tool_steps.observe(native, event);
        #[cfg(test)]
        super::retry_observation::record(
            native,
            || serde_json::json!({"kind": "host_event", "event": event}),
        );
        let kind = event["type"].as_str().unwrap_or_default();
        if matches!(kind, "session.retry.scheduled" | "session.step.started") {
            if let (Some(runner), Some((_, reference))) =
                (self.runner.upgrade(), self.host.hosted(native))
            {
                observe_retry(&runner, &reference, event);
            }
        }
        #[cfg(test)]
        {
            *EVENT_TYPES
                .lock()
                .unwrap()
                .entry(native.to_owned())
                .or_default()
                .entry(kind.to_owned())
                .or_default() += 1;
        }
        match kind {
            "session.execution.succeeded"
            | "session.execution.failed"
            | "session.execution.interrupted" => self
                .schedule(native)
                .execution_ended(tokio::time::Instant::now()),
            "session.execution.started" => self.schedule(native).execution_started(),
            // OpenCode 2.2.3 publishes this when it replaces a stored assistant message's
            // content, which can be a message the runner already stores and so one no
            // pass reads again.
            "session.message.content.updated" => {
                if let Some(mid) = rewritten_message(&event["data"]) {
                    self.rewritten
                        .lock()
                        .unwrap()
                        .entry(native.to_owned())
                        .or_default()
                        .insert(mid.to_owned());
                }
            }
            _ => {}
        }
        if effect::of(kind) == effect::Effect::Pass {
            self.note_row(native, event);
            self.wake(native);
        }
        if live::relevant(event)
            || ((live::ends_display(kind) || live::drains_display(kind))
                && self
                    .runner
                    .upgrade()
                    .is_some_and(|runner| runner.block_order_on(crate::runner::host::OPENCODE2)))
        {
            self.live(native, event);
        } else if live::ends_display(kind) {
            // Ordered blocks are off, so the live lane makes no frame for a step's end,
            // but its task still logs how the reply streamed once the reply ends.
            self.live_reply_ended(native, event);
        }
        // Each durable event carries its place in the session's own sequence.
        let durable = &event["durable"];
        if let Some(seq) = durable["seq"]
            .as_u64()
            .filter(|_| durable["aggregateID"].as_str() == Some(native))
        {
            let recovering = self.gap_pending(native);
            let mut seqs = self.seqs.lock().unwrap();
            if recovering && !seqs.contains_key(native) {
                return;
            }
            let seen = seqs.entry(native.to_owned()).or_insert_with(|| seq.into());
            if seq > seen.through {
                if !recovering && seen.dirty_through.is_none() && seq == seen.through + 1 {
                    seen.through = seq;
                } else {
                    seen.dirty_through =
                        Some(seen.dirty_through.map_or(seq, |dirty| dirty.max(seq)));
                }
            }
        }
    }

    /// Queue `event` for `native`'s live task, starting the task with the session's first
    /// live event.
    fn live(self: &Arc<Self>, native: &str, event: &Value) {
        let queue = {
            let mut queues = self.live.lock().unwrap();
            if let Some(queue) = queues.get(native) {
                queue.clone()
            } else {
                let queue = Arc::new(live::Queue::default());
                queues.insert(native.to_owned(), queue.clone());
                tokio::spawn(live::follow(
                    Arc::downgrade(self),
                    native.to_owned(),
                    queue.clone(),
                ));
                queue
            }
        };
        let mut slim = live::slim(event);
        if live::starts_reply(event) {
            slim[live::ANNOUNCED] = self.schedule(native).announced().into();
        }
        #[cfg(test)]
        let events = self.late_starts.reorder(slim);
        #[cfg(not(test))]
        let events = [slim];
        for event in events {
            if queue.push(event) {
                // The event stream itself is intact. Only the live projection fell behind;
                // read the session's rows to recover what it couldn't show in real time.
                self.wake(native);
            }
        }
    }

    /// Queue `event`'s reply-end marker for `native`'s live task, if the session has one.
    fn live_reply_ended(&self, native: &str, event: &Value) {
        let Some(mid) = event["data"]["assistantMessageID"].as_str() else {
            return;
        };
        let queue = self.live.lock().unwrap().get(native).cloned();
        if let Some(queue) = queue {
            queue.push(serde_json::json!({"type": live::REPLY_ENDED,
                "data": {"assistantMessageID": mid}}));
        }
    }

    /// The event stream connected, at the start or again after it dropped, and the events
    /// published meanwhile are lost. A reply being written may have started content items
    /// no live task saw, and every hosted session gets a pass, which reads what the lost
    /// events added or removed. A pass reads only messages newer than the newest the
    /// runner stores, though, so a stored message rewritten meanwhile is something it
    /// never sees, and a kept transcript holding one would be wrong: each session's kept
    /// transcript is kept only when the session's durable log accounts for every event
    /// the stream missed (none at all, most often), and the messages those events
    /// rewrote are read again at the next pass, as for a rewrite the stream delivered.
    /// The log is read from the newest sequence the stream delivered for the session; a
    /// transcript whose session's sequence isn't known, whose log can't be read through
    /// to its end, or whose log leaves an event out, is dropped, and its next read reads
    /// the server again.
    async fn recover_all(self: &Arc<Self>, client: &Client) {
        let mut followed = Vec::new();
        // Even a session whose transcript isn't kept needs the row ids from its log: a
        // row stored late can sort before the first row already indexed, and its next
        // pass must still find that row's id.
        for (_, _, native) in self.host.hosted_sessions() {
            if self.reconcile(client, &native).await {
                followed.push(native);
            }
        }
        self.host.events_connected(&followed).await;
        for native in self.host.catch_up_sessions() {
            self.wake(&native);
        }
        #[cfg(test)]
        self.connections
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }

    /// Reconcile the lost events of one session. Only a complete durable log can
    /// preserve its kept transcript; logged rewrites still need a reread at the next pass.
    async fn reconcile(&self, client: &Client, native: &str) -> bool {
        let Some(sequence) = self.seqs.lock().unwrap().get(native).copied() else {
            return false;
        };
        let after = sequence.through;
        match client.session_log(native, after).await {
            Ok(log) => {
                // The log accounts for what the stream missed only when it lists
                // every event from `after` through the sequence it was read to.
                // OpenCode 2.2.3 keeps each session's sequence but not always the
                // events themselves, and an event the log doesn't list is a change
                // nothing describes.
                let listed: Vec<u64> = log
                    .events
                    .iter()
                    .filter_map(|event| event["durable"]["seq"].as_u64())
                    .collect();
                let whole = log.synced.is_some_and(|synced| {
                    synced >= after
                        && sequence.dirty_through.is_none_or(|dirty| synced >= dirty)
                        && listed.len() == log.events.len()
                        && listed.iter().copied().eq(after + 1..=synced)
                });
                if !whole {
                    tracing::info!(target: "opencode2", session = %native, after, synced = ?log.synced,
                            listed = listed.len(), "the session changed while the event stream was down in ways its log doesn't list; its kept transcript is read again");
                    return false;
                }
                for event in &log.events {
                    self.note_row(native, event);
                }
                let rewritten: Vec<String> = log
                    .events
                    .iter()
                    .filter(|event| event["type"] == "session.message.content.updated")
                    .filter_map(|event| rewritten_message(&event["data"]))
                    .map(str::to_owned)
                    .collect();
                if !rewritten.is_empty() {
                    self.rewritten
                        .lock()
                        .unwrap()
                        .entry(native.to_owned())
                        .or_default()
                        .extend(rewritten);
                }
                if let Some(synced) = log.synced {
                    let mut seqs = self.seqs.lock().unwrap();
                    if let Some(seen) = seqs.get_mut(native) {
                        seen.through = seen.through.max(synced);
                        if seen.dirty_through.is_some_and(|dirty| dirty <= synced) {
                            seen.dirty_through = None;
                        }
                    }
                }
                return true;
            }
            Err(error) => {
                tracing::info!(target: "opencode2", session = %native, %error,
                        "the session's log couldn't be read after the event stream connected again; its kept transcript is read again");
            }
        }
        false
    }

    async fn recover_gap(self: &Arc<Self>, client: &Client, session_id: Option<&str>) {
        let Some(native) = session_id else {
            self.recover_all(client).await;
            return;
        };
        if !self.host.is_hosted(native) {
            return;
        }
        if !self.reconcile(client, native).await {
            self.host.events_missed(native).await;
        }
        self.wake(native);
    }

    /// Tell live readers that events were missed before handling later events, without
    /// waiting for the host log to recover the durable history.
    fn mark_live_gap(&self, session: Option<&str>) {
        let queues = self.live.lock().unwrap();
        if let Some(native) = session {
            if let Some(queue) = queues.get(native) {
                queue.reconnected();
            }
        } else {
            for queue in queues.values() {
                queue.reconnected();
            }
        }
    }

    pub(super) fn gap_pending(&self, native: &str) -> bool {
        self.gaps.lock().unwrap().contains(native)
    }

    /// A server is ready for log reads: run a recovery that found none ready. The signal
    /// is kept when no recovery waits, so one that starts waiting later runs at once.
    pub(super) fn server_ready(&self) {
        self.server_ready.notify_one();
    }

    #[cfg(test)]
    async fn catch_up(self: &Arc<Self>, client: &Client, session_id: Option<&str>) {
        self.mark_live_gap(session_id);
        self.recover_gap(client, session_id).await;
    }

    /// For tests: keep the event stream down (`true`), as a dropped connection does, or
    /// let it connect again.
    #[cfg(test)]
    pub(crate) fn keep_stream_down(&self, down: bool) {
        self.stream_down.send_replace(down);
    }

    /// For tests: how many times the event stream connected, each counted once the
    /// driver has dealt with what the stream missed before it.
    #[cfg(test)]
    pub(crate) fn stream_connections(&self) -> u64 {
        self.connections.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Drop everything the driver keeps for `native`, which is no longer hosted here: its
    /// schedule and live task end, and what it remembered of the last pass goes.
    pub(crate) fn forget(&self, native: &str) {
        if let Some(schedule) = self.schedules.lock().unwrap().remove(native) {
            schedule.close();
        }
        if let Some(queue) = self.live.lock().unwrap().remove(native) {
            queue.close();
        }
        self.passes.lock().unwrap().remove(native);
        self.catch_ups.lock().unwrap().remove(native);
        self.handed.lock().unwrap().remove(native);
        self.rewritten.lock().unwrap().remove(native);
        self.named_rows.lock().unwrap().remove(native);
        self.seqs.lock().unwrap().remove(native);
        self.refused.lock().unwrap().remove(native);
        self.newest_replies.lock().unwrap().remove(native);
        self.tool_steps.forget(native);
    }

    /// Whether a step of `native` needs a pass before it reads the session: `false` only
    /// when `newest`, the newest message the step renders, is already stored and no
    /// rewrite of a stored message waits for a pass, and the session's newest reply is
    /// known final ([`provisional`]), so a pass would hand the runner nothing the step
    /// reads. Anything it can't tell answers `true`.
    pub(crate) fn bring_in_needed(&self, native: &str, newest: &str) -> bool {
        if self.gap_pending(native)
            || self.catch_ups.lock().unwrap().contains_key(native)
            || self.named_rows.lock().unwrap().contains_key(native)
        {
            return true;
        }
        if self
            .rewritten
            .lock()
            .unwrap()
            .get(native)
            .is_some_and(|mids| !mids.is_empty())
        {
            return true;
        }
        if !matches!(
            self.newest_replies.lock().unwrap().get(native),
            Some(provisional::NewestReply::Final(_))
        ) {
            return true;
        }
        let (Some(runner), Some((_, reference))) =
            (self.runner.upgrade(), self.host.hosted(native))
        else {
            return true;
        };
        !matches!(runner.message_stored(&reference, newest), Ok(true))
    }

    /// Bring `native`'s new finished messages in now, so what the runner stores is
    /// current before a caller counts on it. When the server has nothing the runner
    /// doesn't hold, nothing else is done: the runner's own state is already current,
    /// and the driver's own passes look after a running session. Answers whether any pass
    /// handed the runner anything: new or changed messages, or an undo.
    pub(crate) async fn bring_in(self: &Arc<Self>, native: &str) -> Result<bool, crate::Error> {
        // Adoption keeps its history-intake guard until this call returns. Reaching
        // a per-pass read limit isn't a failure or the end of that history: keep the
        // guard while following the continuation, without keeping earlier page bodies.
        let mut handed = false;
        loop {
            let outcome = self.pass(native, true).await;
            self.note(
                native,
                &outcome
                    .as_ref()
                    .map(|pass| pass.activity)
                    .map_err(Clone::clone),
            );
            let pass = outcome.map_err(|failure| -> crate::Error { failure.to_string().into() })?;
            handed |= pass.handed;
            if !pass.more_history {
                return Ok(handed);
            }
            tokio::task::yield_now().await;
        }
    }

    /// Record a pass's `outcome` in the session's failures. A session whose passes keep
    /// failing the same way at ingest is stuck: that is logged once, and its running turn
    /// ends as one whose transcript the runner can't read ([`hold_up_run`]); a later pass
    /// that succeeds lifts that again.
    fn note(&self, native: &str, outcome: &Result<Activity, Failure>) {
        let Some((_, reference)) = self.host.hosted(native) else {
            return;
        };
        let note = self
            .schedule(native)
            .failures
            .lock()
            .unwrap()
            .note(outcome, tokio::time::Instant::now());
        let runner = self.runner.upgrade();
        match (note, outcome) {
            (
                Note::Parked,
                Err(Failure::Parked {
                    during_ingest: true,
                }),
            ) => {
                tracing::warn!(target: "opencode2", session = %native, reference = %reference,
                    reason = "host_parked", "a transcript pass was refused because the session is parked; automatic intake waits for the session to wake");
            }
            (Note::Recovered, _) => {
                tracing::info!(target: "opencode2", session = %native, reference = %reference, "the session's messages are taken in again");
                if let Some(runner) = runner {
                    release_run(&runner, &reference);
                }
            }
            (Note::Failed, Err(failure)) => {
                tracing::warn!(target: "opencode2", session = %native, %failure, "reading a session's new messages failed; the next pass waits a moment");
            }
            (Note::Stuck { first }, Err(failure)) => {
                if first {
                    let at = match failure {
                        Failure::Ingest { at, .. } => at.as_deref(),
                        Failure::Parked { .. } | Failure::Read(_) | Failure::Busy(_) => None,
                    };
                    tracing::error!(target: "opencode2", session = %native, reference = %reference,
                        message_id = at.unwrap_or("none"), %failure,
                        "the session's messages can't be taken in; its running turn ends, and the driver keeps retrying");
                }
                if let Some(runner) = runner {
                    hold_up_run(&runner, &reference);
                }
            }
            _ => {}
        }
    }

    /// Bring `native`'s new finished messages in. Answers whether the session is still
    /// running, and whether the pass handed the runner anything (new or changed messages,
    /// or an undo). With `quiet`, a pass that finds nothing new and nothing removed stops
    /// there, without reporting to the runner, and none waits to hear whether the session
    /// runs (each answers [`Activity::Unknown`]).
    async fn pass(self: &Arc<Self>, native: &str, quiet: bool) -> Result<Pass, Failure> {
        let _activity = self.host.activity();
        let lock = self.pass_lock(native);
        let _pass = lock.lock().await;
        let Some(runner) = self.runner.upgrade() else {
            return Ok(Pass::done(Activity::Idle, false));
        };
        let Some((_, reference)) = self.host.hosted(native) else {
            return Ok(Pass::done(Activity::Idle, false));
        };
        // A session of a restored store takes nothing in until its recovery has checked it
        // against the server's history (`crate::runner::restored`), which a pass would
        // otherwise change under the check. The next event or operation passes again.
        if runner.restore_waits(&reference) {
            return Ok(Pass::done(Activity::Unknown, false));
        }
        let client = self.host.running_client().await;
        #[cfg(test)]
        let client = client.or_else(|| self.event_client.get().cloned());
        let Some(client) = client else {
            return Ok(Pass::done(Activity::Idle, false));
        };
        Box::pin(self.pass_on_server(runner, client, native, reference, quiet)).await
    }

    fn pass_lock(&self, native: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.passes
            .lock()
            .unwrap()
            .entry(native.to_owned())
            .or_default()
            .clone()
    }

    #[cfg(test)]
    pub(crate) async fn hold_pass_for_test(
        &self,
        native: &str,
    ) -> tokio::sync::OwnedMutexGuard<()> {
        self.pass_lock(native).lock_owned().await
    }

    async fn pass_on_server(
        self: &Arc<Self>,
        runner: Arc<Runner>,
        client: Arc<Client>,
        native: &str,
        reference: String,
        quiet: bool,
    ) -> Result<Pass, Failure> {
        let read =
            |error: thalamus_harness_opencode::http::ClientError| Failure::Read(error.to_string());
        let stored = |detail: String| Failure::Ingest { detail, at: None };
        // Noted before the server's messages are read: a reply this pass hands over drops
        // only the calls handed out before the read ([`crate::runner::DispatchMark`]).
        let read_at = runner.dispatch_mark();
        let mentions = self
            .named_rows
            .lock()
            .unwrap()
            .get(native)
            .cloned()
            .unwrap_or_default();
        let record = runner
            .session(&reference)
            .map_err(|refusal| stored(format!("{refusal:?}")))?
            .ok_or_else(|| stored("session_missing".into()))?;
        if record.history_intake_open && !runner.admit_history_pass(&reference).await {
            return Ok(Pass::done(Activity::Idle, false));
        }
        if !quiet && record.parked {
            return Err(Failure::Parked {
                during_ingest: false,
            });
        }
        let launched_at_ms = self.host.launched_at_ms(&client).await;
        let retry_free_seals = self.host.retry_free_seals(&client).await;
        // Newest first, back to the newest message the runner holds.
        let mut newest_held = runner
            .newest_stored_mid(&reference)
            .map_err(|error| stored(error.to_string()))?;
        // A session moved in whose history waits in a rows file takes the file in first,
        // so the list below stops at the file's last message instead of reading the whole
        // session ([`moved`]). The check's read of the server's newest page is this list's
        // first page.
        let mut first_page = Box::pin(self.moved_rows(
            &runner,
            &client,
            native,
            &reference,
            &record.lineage,
            newest_held.as_deref(),
            read_at,
        ))
        .await?;
        let took_file = first_page.is_some();
        if took_file {
            newest_held = runner
                .newest_stored_mid(&reference)
                .map_err(|error| stored(error.to_string()))?;
        }
        let resume = self
            .catch_ups
            .lock()
            .unwrap()
            .get(native)
            .cloned()
            .filter(|saved| {
                !took_file
                    && saved.launched_at_ms == launched_at_ms
                    && saved.lineage == record.lineage
                    && saved.held == newest_held
            });
        let order = resume.as_ref().map_or("desc", |saved| saved.order);
        let seeking = resume.is_some() && order == "desc";
        let ascending = order == "asc";
        let resumed_cursor = resume.and_then(|saved| saved.cursor);
        let mut next_catch_up = None;
        let mut fresh = Vec::new();
        let mut survivor = if ascending { newest_held.clone() } else { None };
        let mut survivor_row = None;
        // What the server lists just older than the survivor: the rest of the page it was
        // met on, and where the list goes on from there. An undo checks its cut on them.
        let mut older = Vec::new();
        let mut older_next: Option<String> = None;
        let mut cursor = resumed_cursor.clone();
        let mut seen: HashSet<_> = cursor.iter().cloned().collect();
        use super::fetch_budget::{continuation, Budget, INTAKE_BYTES, INTAKE_ROWS};
        let mut budget = Budget::new(INTAKE_BYTES, INTAKE_ROWS);
        // Where a pass that hands something over spent its time, logged once at its end. A
        // model request waits on such a pass whenever its newest message isn't stored yet,
        // so these are the parts of a step's `bring_in_ms`.
        let started = std::time::Instant::now();
        'pages: loop {
            let size = budget.limit(if cursor.is_none() { FIRST_PAGE } else { PAGE });
            let page = if size == 0 || budget.bytes_left() == 0 {
                None
            } else if let Some((rows, cursors)) = first_page.take() {
                let bytes =
                    rows.iter().map(super::json_size).sum::<usize>() + super::json_size(&cursors);
                Some((rows, cursors, bytes))
            } else if let Some(page) = self
                .page_on_disk(native, order, cursor.as_deref(), size, budget.bytes_left())
                .await
            {
                Some(page)
            } else {
                #[cfg(test)]
                let _part = cost::part("list: page from the server");
                match client
                    .messages_bounded(native, order, cursor.as_deref(), size, budget.bytes_left())
                    .await
                {
                    Ok(page) => Some(page),
                    Err(thalamus_harness_opencode::http::ClientError::TooLarge)
                        if budget.bytes != 0 =>
                    {
                        None
                    }
                    Err(error) => return Err(read(error)),
                }
            };
            if page
                .as_ref()
                .is_some_and(|(rows, _, _)| rows.len() > size as usize)
            {
                return Err(Failure::Read("transcript_page_exceeds_row_limit".into()));
            }
            let Some((rows, cursors, _)) =
                page.filter(|(rows, _, bytes)| budget.charge(*bytes, rows.len()))
            else {
                if ascending {
                    next_catch_up = Some(("asc", cursor));
                    break;
                }
                // Walking on to the oldest message only looks for one the runner stores. A
                // chat it never stored a message of has none, and starts at its oldest.
                let (order, cursor) = if runner
                    .never_stored_a_message(&reference)
                    .map_err(|error| stored(error.to_string()))?
                {
                    ("asc", None)
                } else {
                    ("desc", cursor)
                };
                self.save_catch_up(
                    native,
                    CatchUp {
                        launched_at_ms,
                        lineage: record.lineage,
                        held: newest_held,
                        order,
                        cursor,
                    },
                );
                return Ok(Pass::more(false));
            };
            #[cfg(test)]
            {
                PASS_COUNTS
                    .lock()
                    .unwrap()
                    .entry(native.to_owned())
                    .or_default()
                    .1 += rows.len() as u64;
            }
            #[cfg(test)]
            let _part = cost::part("list: look for the newest stored message");
            let met = if ascending {
                None
            } else {
                let ids = rows
                    .iter()
                    .map(|row| row["id"].as_str().unwrap_or_default());
                runner
                    .first_stored(&reference, ids)
                    .map_err(|error| stored(error.to_string()))?
            };
            if rows
                .iter()
                .take(met.unwrap_or(rows.len()))
                .any(|row| !row["id"].is_string())
            {
                return Err(stored("message without an id".into()));
            }
            let mut listing = rows.into_iter();
            let unstored = listing.by_ref().take(met.unwrap_or(usize::MAX));
            if seeking {
                unstored.for_each(drop);
            } else {
                fresh.extend(unstored);
            }
            if let Some(row) = listing.next() {
                survivor = row["id"].as_str().map(str::to_owned);
                survivor_row = Some(row);
                older = listing.collect();
                older_next = cursors["next"].as_str().map(str::to_owned);
                break 'pages;
            }
            match continuation(&cursors, &mut seen)
                .map_err(|reason| Failure::Read(reason.into()))?
            {
                Some(next) => cursor = Some(next),
                None => break,
            }
        }
        if seeking {
            let cursor = survivor
                .as_deref()
                .map(super::fetch_budget::ascending_after);
            next_catch_up = Some(("asc", cursor));
        } else if !ascending {
            fresh.reverse();
        }
        let listed = started.elapsed();
        // OpenCode removes a session's newest messages when a person undoes turns, and
        // then the first stored message met walking the server's list isn't the newest
        // one the runner stored (or none is met at all). A message the runner stored in
        // another order than the server lists it looks the same with nothing removed, so
        // only the runner's newest message being gone from the server proves an undo.
        let removed = match &newest_held {
            Some(newest) if survivor.as_ref() != Some(newest) => {
                let gone = client
                    .message(native, newest)
                    .await
                    .map_err(read)?
                    .is_none();
                if !gone {
                    tracing::info!(target: "opencode2", session = %native, newest = %newest, survivor = ?survivor,
                        "the server lists the runner's messages in another order; nothing was removed");
                }
                gone
            }
            _ => false,
        };
        let older_ids = if removed {
            older
                .iter()
                .filter_map(|row: &Value| row["id"].as_str().map(str::to_owned))
                .collect()
        } else {
            Vec::new()
        };
        // Only a contiguous read can place a steer against earlier turns. The older
        // portion of the page is already in hand; never fetch more for attribution.
        let order = if !seeking && !ascending && !removed && !took_file {
            steer_order::read(&older, survivor_row.as_ref(), &fresh)
        } else {
            None
        };
        let late = if seeking || ascending || mentions.is_empty() {
            Vec::new()
        } else {
            Box::pin(self.late_rows(
                &runner,
                &client,
                native,
                &reference,
                &mentions,
                &fresh,
                older,
                older_next.clone(),
            ))
            .await?
        };
        // OpenCode can finish a cut reply as it starts the next turn. Check it after
        // listing the new rows, so a pass that sees the next answer takes in the settled
        // cut reply before that answer takes its place as the newest stored reply.
        let retaken =
            Box::pin(self.check_newest_reply(&runner, &client, native, &reference, read_at))
                .await?;
        let checked = started.elapsed();
        // The host's kept transcript takes what the pass read, so a step's read of the
        // window needs nothing from the server. After an undo this also drops the removed
        // messages from it, in the same pass that cuts them from the runner's line.
        // Both are boxed so that the pass's own future, already large in a debug build,
        // doesn't grow by theirs.
        #[cfg(test)]
        let part = cost::part("keep: the host's window");
        let rewritten = Box::pin(self.read_rewritten(&client, native, &fresh, ascending)).await;
        let reread = started.elapsed();
        if seeking || ascending {
            self.host.events_missed(native).await;
        } else if late.is_empty() {
            Box::pin(self.host.passed(
                native,
                survivor.as_deref(),
                &fresh,
                rewritten.as_deref(),
                removed,
            ))
            .await;
        } else {
            self.host.events_missed(native).await;
        }
        #[cfg(test)]
        drop(part);
        let mut edited = false;
        if let Some(rows) = rewritten.as_deref() {
            match Box::pin(runner.refresh_opencode2_edits(&reference, rows, retry_free_seals)).await
            {
                Ok(changed) => edited = changed,
                Err(error) => {
                    self.keep_rewrites(native, rows.iter().map(|(mid, _)| mid.clone()));
                    return Err(handing_failure(error.into(), None));
                }
            }
            if edited {
                runner.compaction_wrote(&reference);
            }
        }
        #[cfg(test)]
        let part = cost::part("keep: hash the rows");
        let hashes: HashMap<String, u64> = fresh
            .iter()
            .filter_map(|row| Some((row["id"].as_str()?.to_owned(), row_hash(row))))
            .collect();
        #[cfg(test)]
        drop(part);
        let handed = Handed {
            hashes,
            launched_at_ms,
        };
        let unchanged = late.is_empty() && self.handed.lock().unwrap().get(native) == Some(&handed);
        if quiet
            && !record.history_intake_open
            && !seeking
            && !ascending
            && unchanged
            && !removed
            && !took_file
            && !retaken
        {
            self.finish_named_rows(native, &mentions);
            return Ok(Pass::done(Activity::Unknown, edited));
        }
        let kept = started.elapsed();
        let rows = fresh.len();
        #[cfg(test)]
        {
            PASS_COUNTS
                .lock()
                .unwrap()
                .entry(native.to_owned())
                .or_default()
                .0 += 1;
        }
        // A retake can copy the kept prefix to a new line. The ids we listed are the
        // same, but intake must write to the line the retake left current.
        let mut lineage = if retaken {
            runner
                .session(&reference)
                .map_err(|refusal| stored(format!("{refusal:?}")))?
                .ok_or_else(|| stored("session_missing".into()))?
                .lineage
        } else {
            record.lineage
        };
        // The runner keeps only the messages that survived the undo: in place, cutting the
        // removed ones from the end of its history line, when the server confirms they
        // are exactly its newest entries; else by copying the survivors to a new line.
        if removed {
            let witness = ServerWitness {
                client: &client,
                native,
                older: older_ids,
                older_next,
            };
            let undo = runner
                .undo_in_place(&reference, survivor.as_deref(), &witness)
                .await
                .map_err(|error| handing_failure(error.to_string(), survivor.clone()))?;
            match undo {
                Undo::Cut => {
                    tracing::info!(target: "opencode2", session = %native, survivor = ?survivor,
                        "messages the runner held were removed; cut them from the end of its history line");
                }
                // Another write changed the line while the cut was checked: the next pass
                // looks again.
                Undo::Retry => return Err(Failure::Busy("undo_line_changed".into())),
                Undo::Copy(reason) => {
                    self.keep_survivors(&runner, native, &reference, survivor.as_deref(), reason)
                        .await?;
                }
            }
            lineage = runner
                .session(&reference)
                .map_err(|refusal| stored(format!("{refusal:?}")))?
                .ok_or_else(|| stored("session_missing".into()))?
                .lineage;
        }
        let oldest = fresh
            .first()
            .and_then(|row| row["id"].as_str())
            .map(str::to_owned);
        // OpenCode records a turn it failed itself (a plugin refused the turn's model
        // request, say) only on the `idle` row that ends the turn, which the runner never
        // stores; the host keeps how each turn read here ended, to answer how a run's turn
        // ended (`Host::turn_ending`). Noted before the rows are handed over, while
        // `survivor` still ends the turn of the stored messages, and only when the rows
        // read changed since the last pass handed them over. Until the rows are stored, the
        // host says that the end waits (`Host::turn_end_waits`).
        if !unchanged {
            self.note_turn_ends(&runner, native, &reference, survivor.as_deref(), &fresh);
        }
        let (mut fresh, order) = if late.is_empty() {
            (fresh, order.as_ref())
        } else {
            // Point reads can find missing rows anywhere in native history. They
            // don't establish order against the rest of the batch.
            (late.into_iter().chain(fresh).collect(), None)
        };
        if retry_free_seals {
            for row in &mut fresh {
                crate::runner::store::harness_content::omit_opencode2_retry(row);
            }
        }
        #[cfg(test)]
        {
            let pause = self.hand_over_pause.lock().unwrap().take();
            if let Some(pause) = pause {
                pause.published.send(()).unwrap();
                pause.resume.await.unwrap();
            }
        }
        let host = self.host.clone();
        let last = record.history_intake_open && next_catch_up.is_none();
        let stored_now = ingest_ordered(
            &runner,
            &reference,
            &lineage,
            fresh,
            read_at,
            launched_at_ms,
            order,
            last,
            Some(&self.schedule(native)),
            |id, mid| host.land(id, mid),
            || host.turns_stored(native),
        )
        .await
        .map_err(|error| handing_failure(error.to_string(), oldest))?;
        self.note_stored_replies(native, &stored_now);
        if seeking || ascending {
            if ascending && stored_now.stopped_at.is_some() {
                // Don't wait for the model request that may itself be waiting for
                // this pass. The scheduled reader will revisit the unfinished row.
                let held = runner
                    .newest_stored_mid(&reference)
                    .map_err(|error| stored(error.to_string()))?;
                let cursor = held
                    .as_deref()
                    .map(super::fetch_budget::ascending_after)
                    .or(resumed_cursor);
                self.catch_ups.lock().unwrap().insert(
                    native.to_owned(),
                    CatchUp {
                        launched_at_ms,
                        lineage,
                        held,
                        order: "asc",
                        cursor,
                    },
                );
                return Ok(Pass::done(
                    Activity::Busy,
                    removed || retaken || stored_now.wrote || took_file || edited,
                ));
            }
            if let Some((order, cursor)) = next_catch_up {
                let held = runner
                    .newest_stored_mid(&reference)
                    .map_err(|error| stored(error.to_string()))?;
                self.save_catch_up(
                    native,
                    CatchUp {
                        launched_at_ms,
                        lineage,
                        held,
                        order,
                        cursor,
                    },
                );
                return Ok(Pass::more(
                    removed || retaken || stored_now.wrote || took_file || edited,
                ));
            }
            self.catch_ups.lock().unwrap().remove(native);
            self.wake(native);
        } else {
            self.catch_ups.lock().unwrap().remove(native);
            self.finish_named_rows(native, &mentions);
        }
        self.handed
            .lock()
            .unwrap()
            .insert(native.to_owned(), handed);
        if removed {
            // The provider hears of the removal even when nothing new was written.
            runner.compaction_wrote(&reference);
        }
        let stored_at = started.elapsed();
        let handed_over = removed || retaken || !unchanged;
        if handed_over {
            // The session's agent stream, if it has one, follows what this pass handed over:
            // a note never blocks, and the stream is written by its own task.
            if removed || retaken {
                runner.note_agent_stream_change(&reference, crate::agent_streams::Change::Removed);
            }
            runner.note_agent_stream_change(&reference, crate::agent_streams::Change::Finished);
        }
        let ended = {
            let (runner, reference) = (Arc::downgrade(&runner), reference.clone());
            move |activity| {
                if handed_over && activity == Activity::Idle {
                    let change = crate::agent_streams::Change::RunEnded;
                    if let Some(runner) = runner.upgrade() {
                        runner.note_agent_stream_change(&reference, change);
                    }
                }
            }
        };
        // Everything is stored by now, and who asked for a quiet pass waits for nothing else.
        let activity = if quiet {
            let native = native.to_owned();
            tokio::spawn(async move { ended(activity_of(&client, &native).await) });
            Activity::Unknown
        } else {
            let activity = activity_of(&client, native).await;
            ended(activity);
            activity
        };
        let ms = |from: std::time::Duration, to: std::time::Duration| {
            to.saturating_sub(from).as_millis() as u64
        };
        tracing::info!(target: "opencode2", session = %native, rows, removed,
            list_ms = ms(std::time::Duration::ZERO, listed),
            check_ms = ms(listed, checked),
            reread_ms = ms(checked, reread),
            keep_ms = ms(reread, kept),
            store_ms = ms(kept, stored_at),
            active_ms = ms(stored_at, started.elapsed()),
            "a pass handed the runner messages");
        Ok(Pass::done(activity, handed_over || took_file || edited))
    }

    fn save_catch_up(self: &Arc<Self>, native: &str, progress: CatchUp) {
        self.catch_ups
            .lock()
            .unwrap()
            .insert(native.to_owned(), progress);
        self.wake(native);
    }

    /// Keep in the host how each turn among `fresh` ended ([`turn_ends`]), each named by
    /// the ids the runner may read as its run's newest prompt. The turn the stored messages
    /// end in is named by its run's newest prompt, read from the runner's store through
    /// `survivor`: a read made only when that turn failed or was interrupted, or when the
    /// host keeps such a turn of this session that it may have gone on from.
    fn note_turn_ends(
        &self,
        runner: &Runner,
        native: &str,
        reference: &str,
        survivor: Option<&str>,
        fresh: &[Value],
    ) {
        let mut ends = Vec::new();
        for end in turn_ends(fresh, |id| self.host.is_asked_marker(native, id)) {
            let mut prompts = end.switches;
            match end.prompt {
                Some(prompt) => prompts.push(prompt),
                None => {
                    if end.ended.is_none() && !self.host.keeps_ended_turns(native) {
                        continue;
                    }
                    let Some(survivor) = survivor else {
                        continue;
                    };
                    match runner.turn_prompt(reference, survivor) {
                        Ok(Some(prompt)) => prompts.push(prompt),
                        Ok(None) => continue,
                        Err(error) => {
                            tracing::warn!(target: "opencode2", session = %native, %error,
                                "the prompt of the turn a pass read the end of can't be read; the run ends as its stored messages say");
                            continue;
                        }
                    }
                }
            }
            ends.push((prompts, end.ended));
        }
        if !ends.is_empty() {
            self.host.turns_ended(native, ends);
        }
    }

    /// The page of `native` that the server would list, from the server's database. The server
    /// answers between the turns of its other chats; an event goes out only after its change is in
    /// the database. A reply that is being written lacks its live words here, and a pass takes in
    /// nothing of such a reply. `None` when the server has to be asked, as for a page forwards.
    async fn page_on_disk(
        &self,
        native: &str,
        order: &str,
        cursor: Option<&str>,
        limit: u32,
        bytes: usize,
    ) -> Option<(Vec<Value>, Value, usize)> {
        #[cfg(test)]
        let _part = cost::part("list: page from the database");
        let before = match cursor {
            _ if order != "desc" => return None,
            Some(cursor) => Some(super::fetch_budget::is_before(cursor)?),
            None => None,
        };
        let (server, native) = (self.host.server_key(), native.to_owned());
        tokio::task::spawn_blocking(move || {
            let before = before.as_deref();
            super::content::page_before(&server, &native, before, limit as usize, bytes)
        })
        .await
        .ok()?
    }

    /// Message `mid` from the server's database, unless the server may know more of it.
    async fn finished_on_disk(&self, native: &str, mid: &str) -> Option<Value> {
        let (server, native) = (self.host.server_key(), native.to_owned());
        let mid = mid.to_owned();
        let row = tokio::task::spawn_blocking(move || {
            super::content::messages_on_disk(&server, &native, &[&mid]).remove(&mid)
        });
        row.await
            .ok()?
            .filter(|row| row["type"] != "assistant" || row["time"]["completed"].is_number())
    }

    /// The messages OpenCode rewrote since `native`'s last pass, each as the server serves
    /// it now (`None` when it holds none by that id), for the host's kept transcript:
    /// those not among `fresh`, which the pass read anyway. An ascending pass does not
    /// feed the kept window and may list an indexed message again, so it checks the seal
    /// of any announced rewrite among `fresh` too. `None` when one can't be read, and the
    /// kept transcript is then read again whole.
    async fn read_rewritten(
        &self,
        client: &Client,
        native: &str,
        fresh: &[Value],
        ascending: bool,
    ) -> Option<Vec<(String, Option<Value>)>> {
        let Some(mids) = self.rewritten.lock().unwrap().remove(native) else {
            return Some(Vec::new());
        };
        let mut rows = Vec::new();
        for mid in &mids {
            if let Some(row) = fresh
                .iter()
                .find(|row| row["id"].as_str() == Some(mid.as_str()))
            {
                if ascending {
                    rows.push((mid.clone(), Some(row.clone())));
                }
                continue;
            }
            let row = match self.finished_on_disk(native, mid).await {
                Some(row) => Some(row),
                None => match client.message(native, mid).await {
                    Ok(row) => row,
                    Err(_) => {
                        self.keep_rewrites(native, mids);
                        return None;
                    }
                },
            };
            rows.push((mid.clone(), row));
        }
        Some(rows)
    }

    fn keep_rewrites(&self, native: &str, mids: impl IntoIterator<Item = String>) {
        self.rewritten
            .lock()
            .unwrap()
            .entry(native.to_owned())
            .or_default()
            .extend(mids);
    }

    /// Keep an undo's survivors by copying them to a new history line: the whole
    /// session is read from the server, and every message up to `survivor` is handed to
    /// [`Runner::keep_surviving_history`]. The undo couldn't be applied in place, for
    /// `reason`.
    async fn keep_survivors(
        &self,
        runner: &Arc<Runner>,
        native: &str,
        reference: &str,
        survivor: Option<&str>,
        reason: &str,
    ) -> Result<(), Failure> {
        let survivors: Vec<Value> = match survivor {
            Some(id) => {
                let rows = self
                    .host
                    .finished_messages(native)
                    .await
                    .map_err(|error| Failure::Read(format!("{error:?}")))?;
                let through = rows
                    .iter()
                    .position(|row| row["id"].as_str() == Some(id))
                    .ok_or_else(|| Failure::Ingest {
                        detail: "the surviving message is missing from the transcript".into(),
                        at: Some(id.to_owned()),
                    })?;
                rows.into_iter()
                    .take(through + 1)
                    .filter(|row| model_role(row).is_some())
                    .collect()
            }
            None => Vec::new(),
        };
        tracing::info!(target: "opencode2", session = %native, survivors = survivors.len(), reason,
            "messages the runner held were removed; keeping the survivors on a new history line");
        runner
            .keep_surviving_history(reference, survivors)
            .await
            .map_err(|error| handing_failure(error.to_string(), survivor.map(str::to_owned)))
    }
}

/// The server's answers to an undo's checks of its cut ([`UndoWitness`]).
struct ServerWitness<'a> {
    client: &'a Client,
    native: &'a str,
    /// The ids the pass's last page listed after the survivor, that is, older than it.
    older: Vec<String>,
    /// The cursor that goes on from that page, unless it was the list's last.
    older_next: Option<String>,
}

#[async_trait::async_trait]
impl UndoWitness for ServerWitness<'_> {
    async fn holds(&self, mid: &str) -> Result<bool, String> {
        Ok(self
            .client
            .message(self.native, mid)
            .await
            .map_err(|error| error.to_string())?
            .is_some())
    }

    /// The rest of the survivor's page, topped up with the next page when it holds less
    /// than a page.
    async fn listed_older(&self) -> Result<(Vec<String>, bool), String> {
        let mut ids = self.older.clone();
        let Some(next) = self.older_next.as_deref() else {
            return Ok((ids, true));
        };
        if ids.len() >= PAGE as usize {
            return Ok((ids, false));
        }
        let (rows, cursors) = self
            .client
            .messages(self.native, "desc", Some(next), PAGE)
            .await
            .map_err(|error| error.to_string())?;
        ids.extend(
            rows.iter()
                .filter_map(|row| row["id"].as_str().map(str::to_owned)),
        );
        Ok((ids, cursors["next"].as_str().is_none()))
    }
}

/// What a pass failed with when the runner refused the messages it handed over with
/// `detail`. The runner refuses `session_busy` or `store_busy` before reading anything
/// when other work holds the session's lock or the store's writer past its wait: one
/// session's long store work then delays another session's messages but is no fault in them,
/// so it is [`Failure::Busy`], which is retried and never ends the session's turn.
/// Parking is deliberate and likewise says nothing about the transcript. Other
/// refusals are [`Failure::Ingest`], with `at` the oldest message the pass couldn't get past.
fn handing_failure(detail: String, at: Option<String>) -> Failure {
    use crate::bridge::shim_v4::{SESSION_BUSY, STORE_BUSY};
    if detail == "host_parked" {
        Failure::Parked {
            during_ingest: true,
        }
    } else if detail == SESSION_BUSY || detail == STORE_BUSY {
        Failure::Busy(detail)
    } else {
        Failure::Ingest { detail, at }
    }
}

/// How one turn ended, as far as the rows a pass read show ([`turn_ends`]).
#[derive(Debug, PartialEq)]
pub(crate) struct TurnEnd {
    /// The row that opened the turn; `None` for the turn the runner's stored messages end
    /// in, which the rows read go on with.
    pub prompt: Option<String>,
    /// The model and folder switch rows written during the turn. The runner stores them
    /// in the user role, so one of them may be what it reads as the run's newest prompt.
    pub switches: Vec<String>,
    /// How the `idle` row that is the turn's last word says it ended, when that row says
    /// it failed or was interrupted.
    pub ended: Option<IdleEnding>,
}

/// A turn's end as OpenCode 2's `idle` row records it, for the outcomes the runner can't
/// read from the turn's stored messages alone. A succeeded turn isn't one: its stored
/// reply already says how it ended.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum IdleEnding {
    /// `outcome: failed`, with the row's error as OpenCode wrote it (`{type, message}`).
    Failed(Value),
    /// `outcome: interrupted`: the turn was stopped, and its last reply may have been cut
    /// before it was written, or after it failed and was waiting to be retried.
    Interrupted,
}

impl IdleEnding {
    /// The ending `row` records, when it is an `idle` row that failed or was interrupted.
    fn of(row: &Value) -> Option<Self> {
        if row["type"] != "idle" {
            return None;
        }
        match row["outcome"].as_str() {
            Some("failed") => Some(Self::Failed(row["error"].clone())),
            Some("interrupted") => Some(Self::Interrupted),
            _ => None,
        }
    }
}

/// How each turn that `fresh` reaches into ended, `fresh` being a session's rows after the
/// newest one the runner stores, oldest first. A turn runs from the row that opens it (a
/// prompt, or any other row the model sees in the user role) to the next such row. Its
/// last word is its newest row other than a model, agent or folder switch: a failed or
/// interrupted `idle` row there is how OpenCode ended the turn, which it may record
/// nowhere else ([`IdleEnding`]). Any other last word (a reply, a step still being
/// written, the `idle` row of a turn that succeeded) is a turn that didn't end that way,
/// or went on after it did. A turn with no row past its prompt in `fresh` says nothing
/// either way and isn't listed.
///
/// An `idle` row with no other row since the turn's previous `idle` row is not the
/// turn's last word: OpenCode 2 (2.2.3 and 2.3.0) drains a session again right after a
/// failed drain (seen after a steer joined the turn), and that drain runs nothing and
/// writes an `idle` row of `outcome: succeeded` a few milliseconds after the failed one.
/// The turn still ended as the first `idle` row says. A drain that does run something (a
/// retried step, say) writes a reply first, and its own `idle` row is then the turn's
/// last word.
///
/// The compaction row of a marker the runner asked for isn't the turn's last word either. A
/// marker that was written names its checkpoint in its metadata; any other is known by its
/// id, which `asked` names, until the module restarts. OpenCode runs such a marker (queued
/// by the runner) only once the turn is over (2.5.1 and 2.6.4 `SessionRunner.drain`), in
/// the same drain or in one of its own. After a turn that failed, the marker's own drain
/// ends with an `idle` row of `outcome: succeeded`, and the turn still ended as the `idle`
/// row before the marker says. When the module refuses the marker because the view it was
/// asked for is gone, the drain fails: a failed `idle` row right after a failed marker is
/// the marker's, after a turn that had already finished. Any other failed `idle` row ends
/// its turn as above.
pub(crate) fn turn_ends(fresh: &[Value], asked: impl Fn(&str) -> bool) -> Vec<TurnEnd> {
    let mut ends = Vec::new();
    let mut turn = TurnEnd {
        prompt: None,
        switches: Vec::new(),
        ended: None,
    };
    let mut said = false;
    // Whether the turn's last word so far is an `idle` row.
    let mut idled = false;
    // Whether the newest row read is a failed marker the runner asked for, whose failed
    // `idle` row is then passed over too.
    let mut marker_failed = false;
    for row in fresh {
        let id = row["id"].as_str().map(str::to_owned);
        match row["type"].as_str() {
            Some("model-switched" | "location-switched") => turn.switches.extend(id),
            Some("agent-switched") => {}
            Some("compaction")
                if row["metadata"]["cortexkit_checkpoint"].is_object()
                    || id.as_deref().is_some_and(&asked) =>
            {
                marker_failed = row["status"] == "failed";
            }
            Some("idle") if marker_failed && row["outcome"] == "failed" => {
                marker_failed = false;
            }
            _ if model_role(row) == Some("user") => {
                marker_failed = false;
                let next = TurnEnd {
                    prompt: id,
                    switches: Vec::new(),
                    ended: None,
                };
                let ended = std::mem::replace(&mut turn, next);
                idled = false;
                if std::mem::take(&mut said) {
                    ends.push(ended);
                }
            }
            Some("idle") if idled => marker_failed = false,
            _ => {
                marker_failed = false;
                said = true;
                idled = row["type"] == "idle";
                turn.ended = IdleEnding::of(row);
            }
        }
    }
    if said {
        ends.push(turn);
    }
    ends
}

/// End `reference`'s running turn as one whose transcript the runner can't read: its
/// active run (or its newest pending one) ends `error`, class `runner`, with
/// [`STUCK_REASON`], once the host stops without an answer, as a refused step does. A
/// refusal already recorded for the session (a compaction refusal, say) is kept.
pub(crate) fn hold_up_run(runner: &Runner, reference: &str) {
    if runner.step_refusal(reference).is_none() {
        if let Err(error) = runner.record_step_refusal(reference, STUCK_REASON) {
            tracing::warn!(target: "opencode2", session = %reference, %error,
                "the transcript read failure could not be recorded against its run");
        }
    }
}

/// Lift what [`hold_up_run`] recorded, once the session's messages are taken in again: a
/// turn that goes on ends as its own messages say.
pub(crate) fn release_run(runner: &Runner, reference: &str) {
    if runner
        .step_refusal(reference)
        .is_some_and(|refusal| refusal.reason == STUCK_REASON)
    {
        runner.set_step_refusal(reference, None);
    }
}

#[cfg(test)]
pub(crate) async fn ingest(
    runner: &Arc<Runner>,
    reference: &str,
    lineage: &str,
    fresh: Vec<Value>,
    read_at: crate::runner::DispatchMark,
    launched_at_ms: Option<u64>,
    land: impl Fn(&str, &str) -> Result<(), crate::Error>,
) -> Result<Stored, crate::Error> {
    ingest_ordered(
        runner,
        reference,
        lineage,
        fresh,
        read_at,
        launched_at_ms,
        None,
        false,
        None,
        land,
        || (),
    )
    .await
}

/// Hand `fresh`, the session's messages newer than any the runner holds (oldest first),
/// to the runner, as the driver does after each read. A message the runner delivered
/// names its delivery, and `land` settles that receipt before the runner reads the
/// message, so the run it belongs to knows its prompt arrived. Messages up to the first
/// unfinished reply from the current server are stored; the rest wait for a later pass.
/// An unfinished reply older than `launched_at_ms` is stored as abandoned. A reply whose live words
/// `schedule` holds is stored once they went out. `read_at` is where the
/// runner's hand-outs of calls stood when the messages were read
/// ([`Runner::batch_read_at`]). `taken_in` is called once the messages are stored, before the
/// runner looks at the session's runs. Answers what [`store_rows`] stored.
#[allow(clippy::too_many_arguments)]
async fn ingest_ordered(
    runner: &Arc<Runner>,
    reference: &str,
    lineage: &str,
    fresh: Vec<Value>,
    read_at: crate::runner::DispatchMark,
    launched_at_ms: Option<u64>,
    order: Option<&OpencodeOrder>,
    last: bool,
    schedule: Option<&Schedule>,
    land: impl Fn(&str, &str) -> Result<(), crate::Error>,
    taken_in: impl FnOnce(),
) -> Result<Stored, crate::Error> {
    #[cfg(test)]
    let part = cost::part("store: rows");
    let stored = store_rows_inner(
        runner,
        reference,
        lineage,
        fresh,
        read_at,
        &land,
        IntakeSource {
            launched_at_ms,
            order,
            last,
            schedule,
            ..IntakeSource::default()
        },
    )
    .await?;
    taken_in();
    #[cfg(test)]
    drop(part);
    #[cfg(test)]
    let part = cost::part("store: output references");
    settle_replies(runner, reference, &stored.replies).await;
    #[cfg(test)]
    drop(part);
    #[cfg(test)]
    let _part = cost::part("store: observe after the intake");
    after_intake(runner, reference, stored.wrote).await;
    Ok(stored)
}

/// What [`store_rows`] stored.
pub(crate) struct Stored {
    /// Whether it stored any message.
    pub wrote: bool,
    /// The finished replies among the rows, as they were handed over.
    pub replies: Vec<Value>,
    /// The id of the unfinished reply it stopped at, when it stopped at one.
    pub stopped_at: Option<String>,
    /// The unfinished replies it stored as they stood because the server that streamed
    /// them was gone (`launched_at_ms`), oldest first. OpenCode may still change them.
    pub abandoned: Vec<String>,
}

/// The first part of [`ingest`]: land the receipts of `fresh`'s delivered messages and
/// store its messages, up to the first unfinished reply, in batches of [`BATCH`].
///
/// With `abandoned_before`, `fresh` is part of a history that has ended at that message
/// (a moved session's rows file). There an unfinished reply other than that message can
/// never finish: it is a reply its old host gave up on (OpenCode 1 left 56 in one
/// 131,000-message session), so it is stored as it is, not waited for. It is not among
/// the finished replies, so nothing settles it.
/// `historical` suppresses lifecycle events for moved-file batches without changing
/// their storage or reply settlement. Ordinary server reads still publish as before.
/// With `launched_at_ms`, a live server read can also store replies created before that
/// server was launched: only the server that streamed them could have finished them.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn store_rows(
    runner: &Arc<Runner>,
    reference: &str,
    lineage: &str,
    fresh: Vec<Value>,
    read_at: crate::runner::DispatchMark,
    land: &impl Fn(&str, &str) -> Result<(), crate::Error>,
    abandoned_before: Option<&str>,
    historical: bool,
    launched_at_ms: Option<u64>,
) -> Result<Stored, crate::Error> {
    store_rows_inner(
        runner,
        reference,
        lineage,
        fresh,
        read_at,
        land,
        IntakeSource {
            abandoned_before,
            historical,
            launched_at_ms,
            order: None,
            last: false,
            schedule: None,
        },
    )
    .await
}

#[derive(Default)]
struct IntakeSource<'a> {
    abandoned_before: Option<&'a str>,
    historical: bool,
    launched_at_ms: Option<u64>,
    order: Option<&'a OpencodeOrder>,
    last: bool,
    /// Whose live words may wait until the messages before their reply are stored.
    schedule: Option<&'a Schedule>,
}

async fn store_rows_inner(
    runner: &Arc<Runner>,
    reference: &str,
    lineage: &str,
    fresh: Vec<Value>,
    read_at: crate::runner::DispatchMark,
    land: &impl Fn(&str, &str) -> Result<(), crate::Error>,
    IntakeSource {
        abandoned_before,
        historical,
        launched_at_ms,
        order,
        last,
        schedule,
    }: IntakeSource<'_>,
) -> Result<Stored, crate::Error> {
    for row in &fresh {
        let delivery = &row["metadata"][crate::runner::store::entry_codec::opencode2::DELIVERY_KEY];
        if let (Some(id), Some(mid)) = (delivery["delivery_id"].as_str(), row["id"].as_str()) {
            if let Err(error) = land(id, mid) {
                tracing::warn!(target: "opencode2", session = %reference, delivery = %id, %error, "a delivered message's receipt did not land");
            }
        }
    }
    // Nothing this intake leaves out later comes up again among its own rows, and each
    // batch checks the list again as it is stored.
    let excluded = runner.excluded_host_messages(reference)?;
    let so_far = ReadSoFar::default();
    let mut pace = Pace::default();
    let mut messages = Vec::new();
    let mut wrote = false;
    let mut replies = Vec::new();
    let mut stopped_at = None;
    let intake = Intake {
        runner,
        reference,
        lineage,
        read_at,
        historical,
        launched_at_ms,
        order,
        so_far: &so_far,
        observes: true,
        last: false,
    };
    let mut abandoned = std::collections::HashSet::new();
    let mut abandoned_order = Vec::new();
    for row in fresh {
        if model_role(&row).is_none() {
            continue;
        }
        if let Some(mid) = row["id"].as_str() {
            if excluded.contains(mid) {
                continue;
            }
        }
        if row["type"] == "assistant" {
            let id = row["id"].as_str();
            let unfinished = !row["time"]["completed"].is_number();
            let previous_server = launched_at_ms.is_some_and(|launched| {
                row["time"]["created"]
                    .as_u64()
                    .is_some_and(|created| created < launched)
            });
            if unfinished && abandoned_before.is_some_and(|newest| id != Some(newest)) {
                messages.push(message(row)?);
                continue;
            }
            // A polite stop can finish writing the cut reply as aborted. Like an
            // unfinished reply from the previous server, it is not the resumed step, unless
            // it sent a tool call: the call may have run, so the model must see it.
            if previous_server && (unfinished || row["error"]["type"] == "aborted") {
                if let Some(id) = id {
                    if runner.waits_for_restart(reference)? {
                        if !runner.reply_sent_calls(reference, id)? {
                            runner.exclude_host_message(reference, id).await?;
                            continue;
                        }
                        runner.keep_cut_reply(reference, id).await?;
                    }
                    if unfinished {
                        abandoned.insert(id.to_owned());
                        abandoned_order.push(id.to_owned());
                    }
                }
            }
            // The reply a person stopped, or one its server left unfinished after a stop. The
            // messages before it are stored first, so that it is counted under its own run
            // and at its own place. No observation comes in between: the run ends only once
            // the runner has the reply's usage.
            let stopped = row["error"]["type"] == "aborted" || (unfinished && previous_server);
            if stopped && !historical && abandoned_before.is_none() {
                wrote |= !messages.is_empty();
                let before = Intake {
                    observes: false,
                    ..intake
                };
                before
                    .store(std::mem::take(&mut messages), &mut abandoned, &mut pace)
                    .await?;
                let mid = id.ok_or("message without an id")?.to_owned();
                let reply = crate::runner::StoppedReply {
                    lineage,
                    message: message(row.clone())?.0,
                    facts: None,
                    run: None,
                    ids: vec![mid.clone()],
                };
                if runner.drop_stopped_reply(reference, reply, read_at).await? {
                    abandoned.remove(&mid);
                    abandoned_order.retain(|abandoned| *abandoned != mid);
                    so_far.row_left_out();
                    continue;
                }
            }
            if unfinished {
                if previous_server {
                    messages.push(message(row)?);
                    continue;
                }
                stopped_at = id.map(str::to_owned);
                break;
            }
            let held = schedule.zip(id);
            if let Some((schedule, id)) = held.filter(|(words, id)| words.holds_words(id)) {
                wrote |= !messages.is_empty();
                let before = Intake {
                    observes: false,
                    ..intake
                };
                before
                    .store(std::mem::take(&mut messages), &mut abandoned, &mut pace)
                    .await?;
                schedule.let_words_go(id).await;
            }
            replies.push(row.clone());
        }
        messages.push(message(row)?);
    }
    wrote |= !messages.is_empty();
    let last = last && stopped_at.is_none();
    if last && messages.is_empty() {
        runner.close_history_intake(reference, lineage).await?;
    } else {
        Intake { last, ..intake }
            .store(messages, &mut abandoned, &mut pace)
            .await?;
    }
    Ok(Stored {
        wrote,
        replies,
        stopped_at,
        abandoned: abandoned_order,
    })
}

/// How many messages an intake's next batch may hold: as many as the last one's time says
/// fit in [`BATCH_TIME`].
struct Pace {
    rows: usize,
}

impl Default for Pace {
    fn default() -> Self {
        Self { rows: FIRST_BATCH }
    }
}

impl Pace {
    /// How many of `sizes`, the bytes of the messages still to store, the next batch takes.
    fn next(&self, sizes: &[usize]) -> usize {
        let mut bytes = 0;
        let fit = sizes
            .iter()
            .take(self.rows)
            .take_while(|size| {
                bytes += **size;
                bytes <= BATCH_BYTES
            })
            .count();
        fit.max(1).min(sizes.len())
    }

    /// A batch of `rows` messages took `took`. The next one grows to at most twice what
    /// was allowed, since the messages after these may be longer.
    fn took(&mut self, rows: usize, took: std::time::Duration) {
        let each = took.as_secs_f64() / rows.max(1) as f64;
        let fit = (BATCH_TIME.as_secs_f64() / each.max(1e-6)) as usize;
        self.rows = fit.min(self.rows * 2).clamp(1, BATCH);
    }
}

/// How [`store_rows_inner`] hands messages to the runner.
#[derive(Clone, Copy)]
struct Intake<'a> {
    runner: &'a Runner,
    reference: &'a str,
    lineage: &'a str,
    read_at: crate::runner::DispatchMark,
    historical: bool,
    launched_at_ms: Option<u64>,
    order: Option<&'a OpencodeOrder>,
    so_far: &'a ReadSoFar,
    /// Whether the runner looks at the session's runs after the last batch. Without it, a
    /// stopped reply that the caller has yet to deal with follows.
    observes: bool,
    last: bool,
}

impl Intake<'_> {
    /// Store `messages`, each with its JSON's length, oldest first, in batches as `pace`
    /// says, taking the replies among them that `abandoned` names off it. Other sessions'
    /// writes and tasks get their turn between two batches.
    async fn store(
        self,
        messages: Vec<(Message, usize)>,
        abandoned: &mut std::collections::HashSet<String>,
        pace: &mut Pace,
    ) -> Result<(), crate::Error> {
        let Self {
            runner,
            reference,
            read_at,
            launched_at_ms,
            ..
        } = self;
        let (messages, sizes): (Vec<Message>, Vec<usize>) = messages.into_iter().unzip();
        let mut messages = messages.into_iter().peekable();
        let mut stored = 0;
        while stored < sizes.len() {
            let taken = pace.next(&sizes[stored..]);
            stored += taken;
            let batch: Vec<Message> = messages.by_ref().take(taken).collect();
            // Whether a message follows this batch, and whether that is a person's prompt.
            let following = messages.peek().map(|next| next.message["type"] == "user");
            let abandoned_in_batch: Vec<String> = batch
                .iter()
                .filter(|message| abandoned.remove(&message.mid))
                .map(|message| message.mid.clone())
                .collect();
            let batch = Batch {
                historical: self.historical,
                lineage: self.lineage.to_owned(),
                base: None,
                messages: batch,
                steps: Vec::new(),
                refusal: None,
            };
            #[cfg(test)]
            let _part = cost::part("store: batch");
            let started = std::time::Instant::now();
            let then = match following {
                Some(true) => Then::Prompt,
                None if self.last => Then::HistoryEnd,
                None if self.observes => Then::End,
                _ => Then::MoreOfTheTurn,
            };
            let part = PartOfRead {
                order: self.order,
                so_far: self.so_far,
                then,
            };
            runner
                .batch_of_read(reference, batch, read_at, part)
                .await?;
            pace.took(taken, started.elapsed());
            for mid in abandoned_in_batch {
                tracing::warn!(target: "opencode2", session = %reference, message_id = %mid,
                    launched_at_ms, "stored an unfinished reply as abandoned: it predates the current server launch and its streaming server is gone");
            }
            if following.is_some() {
                tokio::task::yield_now().await;
            }
        }
        Ok(())
    }
}

/// The second part of [`ingest`], for `replies`, the finished replies just stored.
pub(crate) async fn settle_replies(runner: &Arc<Runner>, reference: &str, replies: &[Value]) {
    // Each reply's output references: the tagged tool outputs the model named in its
    // reply, resolved against the part numbers its own request showed it. Also called
    // with no new reply, so references left unresolved by a failure or a restart are
    // finished on the session's next pass.
    runner.record_output_refs(reference, replies).await;
    // The stored replies replace the live text readers were shown while they were written.
    runner.finish_live(
        reference,
        replies.iter().filter_map(|row| row["id"].as_str()),
    );
}

/// The last part of [`ingest`], once per intake: the runner observes the host, and hears
/// whether anything was `wrote`.
pub(crate) async fn after_intake(runner: &Arc<Runner>, reference: &str, wrote: bool) {
    runner.host_reported(reference).await;
    // A user message's `message_started` event is held until the message is stored and
    // the send that delivered it is bound to it, so its sender reads back; any held
    // start that is now complete goes out.
    runner.settle_held_starts(reference);
    // The session's compaction provider hears of what was written.
    if wrote {
        runner.compaction_wrote(reference);
    }
}

/// `row` as a batch hands it over, and the length of its JSON.
fn message(row: Value) -> Result<(Message, usize), crate::Error> {
    let (digest, bytes) = crate::runner::store::transcript::digest_and_len(&row);
    let message = Message {
        mid: row["id"]
            .as_str()
            .ok_or("message without an id")?
            .to_owned(),
        live: false,
        point_read: false,
        tag_rendered: None,
        digest,
        edit: None,
        tags: Vec::new(),
        message: row,
    };
    Ok((message, bytes))
}

/// The session an event concerns, wherever the event shape keeps it.
fn event_session(event: &Value) -> Option<&str> {
    ["data", "properties"]
        .iter()
        .find_map(|field| event[*field]["sessionID"].as_str())
        .or_else(|| event["sessionID"].as_str())
}

/// The message a `session.message.content.updated` event with `data` rewrote.
fn rewritten_message(data: &Value) -> Option<&str> {
    data["messageID"]
        .as_str()
        .or_else(|| data["assistantMessageID"].as_str())
}

/// Take the server's events, which its holder follows, for as long as the driver lives,
/// handing each event to the session it names. Log reads run on a separate task, so
/// neither a slow session nor a server call can hold up another session's events.
async fn follow(driver: Weak<Driver>) {
    let Some(mut events) = driver
        .upgrade()
        .and_then(|driver| driver.host.take_events())
    else {
        return;
    };
    #[cfg(test)]
    let mut down = match driver.upgrade() {
        Some(current) => current.stream_down.subscribe(),
        None => return,
    };
    let Some(server_ready) = driver.upgrade().map(|current| current.server_ready.clone()) else {
        return;
    };
    let mut recovery = tokio::task::JoinSet::new();
    let mut gap_activity = None;
    // Set while a recovery waits for a server to become ready: catch-ups only queue.
    let mut waiting = false;
    loop {
        let incoming = async {
            #[cfg(test)]
            return next_event(&mut events, &mut down).await;
            #[cfg(not(test))]
            events.recv().await
        };
        let event = tokio::select! {
            event = incoming => event,
            finished = recovery.join_next(), if !recovery.is_empty() => {
                let Some(current) = driver.upgrade() else { return };
                waiting = matches!(finished, Some(Ok(Recovered::NoServer)));
                if waiting {
                    current.gaps.lock().unwrap().restore();
                } else {
                    current.gaps.lock().unwrap().done();
                    recover_queued(&current, &mut recovery);
                    if recovery.is_empty() {
                        gap_activity.take();
                    }
                }
                continue;
            }
            _ = server_ready.notified(), if waiting => {
                waiting = false;
                let Some(current) = driver.upgrade() else { return };
                recover_queued(&current, &mut recovery);
                continue;
            }
        };
        let Some(event) = event else {
            return;
        };
        let Some(current) = driver.upgrade() else {
            return;
        };
        match event {
            super::held::HeldEvent::CatchUp { session_id } => {
                if gap_activity.is_none() {
                    gap_activity = current.host.activity();
                }
                current.gaps.lock().unwrap().note(session_id.as_deref());
                current.tool_steps.gap(session_id.as_deref());
                current.mark_live_gap(session_id.as_deref());
                if !waiting {
                    recover_queued(&current, &mut recovery);
                }
            }
            super::held::HeldEvent::Event(data) => {
                let Ok(event) = serde_json::from_str::<Value>(&data) else {
                    continue;
                };
                let Some(session) = event_session(&event) else {
                    continue;
                };
                if current.host.is_hosted(session) {
                    current.event(session, &event);
                }
            }
        }
    }
}

/// How a recovery task ended.
enum Recovered {
    Ran,
    /// No server could take its log reads: a server whose predecessor's runs are still
    /// ending takes no log reads until they have ended, and a server that has ended takes
    /// none at all. Its sessions stay pending, and it runs again once a server is ready.
    NoServer,
}

fn recover_queued(driver: &Arc<Driver>, task: &mut tokio::task::JoinSet<Recovered>) {
    if !task.is_empty() {
        return;
    }
    let scope = driver.gaps.lock().unwrap().take();
    if !matches!(scope, gaps::Gaps::None) {
        let driver = driver.clone();
        task.spawn(async move {
            let client = driver.host.running_client().await;
            #[cfg(test)]
            let client = client.or_else(|| driver.event_client.get().cloned());
            let Some(client) = client else {
                return Recovered::NoServer;
            };
            match scope {
                gaps::Gaps::All => driver.recover_gap(&client, None).await,
                gaps::Gaps::Scoped(sessions) => {
                    for native in sessions {
                        driver.recover_gap(&client, Some(&native)).await;
                    }
                }
                gaps::Gaps::None => {}
            }
            Recovered::Ran
        });
    }
}

/// The next of `events`, for a test that can keep the stream down
/// ([`Driver::keep_stream_down`]): while it is down, events are lost, as a dropped stream
/// loses them, and once it is up again the driver catches up.
#[cfg(test)]
async fn next_event(
    events: &mut thalamus_holder::events::Receiver<super::held::HeldEvent>,
    down: &mut tokio::sync::watch::Receiver<bool>,
) -> Option<super::held::HeldEvent> {
    loop {
        if *down.borrow_and_update() {
            tokio::select! {
                event = events.recv() => {
                    event?;
                }
                up = down.wait_for(|down| !*down) => {
                    up.ok()?;
                    return Some(super::held::HeldEvent::CatchUp { session_id: None });
                }
            }
            continue;
        }
        tokio::select! {
            event = events.recv() => return event,
            changed = down.changed() => changed.ok()?,
        }
    }
}

/// Which of OpenCode 2's session events can change what the runner takes in, by type.
/// Read from OpenCode 2.3.0's `@opencode/schema` (`session-event.ts` `Definitions` and
/// `session-status-event.ts`) and from how its core stores each one
/// (`session/message-updater.ts` and the session projector): an event that adds,
/// completes, updates or removes a message row, changes the inbox, or ends an execution
/// starts a pass. A type not listed here starts one too, so an event a later OpenCode adds
/// costs a pass rather than a missed change; the real-server tests check that every type
/// a turn publishes is listed.
pub(crate) mod effect {
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub(crate) enum Effect {
        /// A pass follows shortly.
        Pass,
        /// It streams or shapes the reply still being written, which a pass hands over only
        /// once its step ends: it feeds the live lane alone.
        Stream,
        /// It changes nothing a pass reads (the session's title, its usage, its execution
        /// starting).
        Nothing,
    }

    /// Events about the reply being written. `session.step.started` adds the reply's row,
    /// unfinished; when the step before it never ended, it also marks that one finished,
    /// which the pass after the execution's end (or the safety pass) then hands over.
    pub(crate) const STREAM: &[&str] = &[
        "session.step.started",
        "session.step.streamed",
        "session.step.first-token",
        "session.text.started",
        "session.text.delta",
        "session.text.ended",
        "session.reasoning.started",
        "session.reasoning.delta",
        "session.reasoning.ended",
        "session.tool.input.started",
        "session.tool.input.delta",
        "session.tool.input.ended",
        "session.tool.called",
        "session.tool.progress",
        "session.retry.scheduled",
        "session.compaction.delta",
    ];

    /// Events that touch no message row and no inbox item.
    pub(crate) const NOTHING: &[&str] = &[
        "session.created",
        "session.viewed",
        "session.archived",
        "session.unarchived",
        "session.renamed",
        "session.metadata.updated",
        "session.permissions",
        "session.deleted",
        "session.usage.recorded",
        "session.usage.updated",
        "session.execution.started",
    ];

    /// Events that change the rows the runner takes in, the inbox, or whether the session
    /// runs.
    pub(crate) const PASS: &[&str] = &[
        "session.step.ended",
        "session.step.failed",
        "session.tool.success",
        "session.tool.failed",
        "session.message.content.updated",
        "session.inbox.enqueued",
        "session.inbox.delivered",
        "session.inbox.cancelled",
        "session.inbox.delivery.changed",
        "session.execution.succeeded",
        "session.execution.failed",
        "session.execution.interrupted",
        "session.revert.staged",
        "session.revert.cleared",
        "session.revert.committed",
        "session.agent.selected",
        "session.model.selected",
        "session.moved",
        "session.forked",
        "session.instructions.updated",
        "session.synthetic",
        "session.skill.activated",
        "session.shell.started",
        "session.shell.ended",
        "session.compaction.started",
        "session.compaction.ended",
        "session.compaction.failed",
        "session.status",
        "session.idle",
    ];

    pub(crate) fn of(kind: &str) -> Effect {
        if STREAM.contains(&kind) {
            Effect::Stream
        } else if NOTHING.contains(&kind) {
            Effect::Nothing
        } else {
            if !PASS.contains(&kind) {
                tracing::debug!(target: "opencode2", kind, "an event type the driver doesn't list starts a pass");
            }
            Effect::Pass
        }
    }

    /// Whether the driver lists `kind`.
    #[cfg(test)]
    pub(crate) fn known(kind: &str) -> bool {
        [STREAM, NOTHING, PASS]
            .iter()
            .any(|list| list.contains(&kind))
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        /// Every session event OpenCode 2.3.0 defines is listed exactly once, and only
        /// the reply's own streaming and bookkeeping events start no pass.
        #[test]
        fn every_opencode_2_3_0_session_event_is_listed_once() {
            // `SessionEvent.Definitions`, its durable-only `usage.recorded` and
            // `message.content.updated`, and `SessionStatusEvent.Definitions`.
            let defined = [
                "session.created",
                "session.agent.selected",
                "session.model.selected",
                "session.moved",
                "session.renamed",
                "session.metadata.updated",
                "session.permissions",
                "session.viewed",
                "session.archived",
                "session.unarchived",
                "session.usage.updated",
                "session.deleted",
                "session.forked",
                "session.inbox.delivered",
                "session.inbox.enqueued",
                "session.inbox.cancelled",
                "session.inbox.delivery.changed",
                "session.execution.started",
                "session.execution.succeeded",
                "session.execution.failed",
                "session.execution.interrupted",
                "session.instructions.updated",
                "session.synthetic",
                "session.skill.activated",
                "session.shell.started",
                "session.shell.ended",
                "session.step.started",
                "session.step.streamed",
                "session.step.first-token",
                "session.step.ended",
                "session.step.failed",
                "session.text.started",
                "session.text.delta",
                "session.text.ended",
                "session.reasoning.started",
                "session.reasoning.delta",
                "session.reasoning.ended",
                "session.tool.input.started",
                "session.tool.input.delta",
                "session.tool.input.ended",
                "session.tool.called",
                "session.tool.progress",
                "session.tool.success",
                "session.tool.failed",
                "session.retry.scheduled",
                "session.compaction.started",
                "session.compaction.delta",
                "session.compaction.ended",
                "session.compaction.failed",
                "session.revert.staged",
                "session.revert.cleared",
                "session.revert.committed",
                "session.usage.recorded",
                "session.message.content.updated",
                "session.status",
                "session.idle",
            ];
            let listed: Vec<&str> = [STREAM, NOTHING, PASS].concat();
            let mut sorted = listed.clone();
            sorted.sort_unstable();
            sorted.dedup();
            assert_eq!(sorted.len(), listed.len(), "a type is listed twice");
            let mut expected = defined.to_vec();
            expected.sort_unstable();
            assert_eq!(sorted, expected);
            for kind in [
                "session.text.delta",
                "session.reasoning.delta",
                "session.step.started",
                "session.step.first-token",
            ] {
                assert_eq!(of(kind), Effect::Stream, "{kind}");
            }
            for kind in [
                "session.step.ended",
                "session.execution.succeeded",
                "session.inbox.delivered",
                "session.revert.committed",
                "session.a.later.one",
            ] {
                assert_eq!(of(kind), Effect::Pass, "{kind}");
            }
        }
    }
}

pub(crate) fn observe_retry(runner: &crate::runner::Runner, session: &str, event: &Value) {
    use crate::runner::host_retry::{RetryScheduled, RetryTime};

    let data = &event["data"];
    match event["type"].as_str() {
        Some("session.retry.scheduled") => {
            #[cfg(test)]
            crate::runner::host_retry::tests::record(
                "opencode2-event",
                &serde_json::json!({"type": event["type"], "data": data}),
            );
            let (Some(at), Some(attempt)) = (
                data["at"].as_u64(),
                data["attempt"].as_u64().and_then(|n| u32::try_from(n).ok()),
            ) else {
                return;
            };
            // A provider's refusal before any reply leaves no other trace: OpenCode writes
            // no message for it and logs no provider error.
            tracing::info!(target: "opencode2", session, attempt, at,
                status = ?data["error"]["status"].as_u64(),
                error_type = data["error"]["type"].as_str().unwrap_or("-"),
                "OpenCode scheduled a model retry");
            runner.host_retry_scheduled(
                session,
                RetryScheduled {
                    when: RetryTime::At(at),
                    attempt,
                    reason: RetryScheduled::reason(
                        data["error"]["status"].as_u64(),
                        data["error"]["type"].as_str(),
                    ),
                    status: data["error"]["status"].as_u64(),
                },
            );
        }
        // The retried step can be written to a fresh assistant message, so the step that
        // starts next ends the wait whatever reply it names.
        Some("session.step.started") => runner.host_retry_cleared(session),
        _ => {}
    }
}

/// For tests: real OpenCode 2 events of one session in the order a slow durable event
/// gives them. OpenCode publishes an item's start durably and its fragments ephemerally,
/// so a fragment can overtake its start, which a test can't make the real server do.
#[cfg(test)]
pub(crate) mod late_starts {
    use serde_json::Value;
    use std::sync::Mutex;

    #[derive(Default)]
    pub(crate) struct LateStarts(Mutex<State>);

    #[derive(Default)]
    struct State {
        /// How many fragments overtake each text or reasoning start; none when 0.
        fragments: usize,
        /// The start held back now, and how many fragments passed it.
        held: Option<(Value, usize)>,
        overtaken: usize,
    }

    impl LateStarts {
        /// From now on, let `fragments` fragments overtake each text or reasoning start.
        pub(crate) fn after(&self, fragments: usize) {
            self.0.lock().unwrap().fragments = fragments;
        }

        /// How many starts arrived after fragments of their item.
        pub(crate) fn overtaken(&self) -> usize {
            self.0.lock().unwrap().overtaken
        }

        /// The events to pass on now that `event` came. Durable events stay in order.
        pub(super) fn reorder(&self, event: Value) -> Vec<Value> {
            let mut state = self.0.lock().unwrap();
            let kind = event["type"].as_str().unwrap_or_default();
            if state.fragments == 0 {
                return vec![event];
            }
            if matches!(kind, "session.text.started" | "session.reasoning.started") {
                let earlier = state.held.replace((event, 0));
                return earlier.into_iter().map(|(start, _)| start).collect();
            }
            let fragment = matches!(kind, "session.text.delta" | "session.reasoning.delta");
            match state.held.take() {
                Some((start, passed)) if fragment && passed + 1 < state.fragments => {
                    state.held = Some((start, passed + 1));
                    vec![event]
                }
                Some((start, _)) if fragment => {
                    state.overtaken += 1;
                    vec![event, start]
                }
                Some((start, _)) => vec![start, event],
                None => vec![event],
            }
        }
    }
}

/// A reply's live text, from the server's event stream to the runner's live frames.
mod live {
    use super::Driver;
    use serde_json::{json, Value};
    use std::collections::{HashMap, VecDeque};
    use std::sync::{Arc, Mutex, Weak};
    use tokio::sync::Notify;

    /// The event types that start a reply, add a content item to it, stream its text or
    /// hand one of its tool calls to execution.
    const TYPES: &[&str] = &[
        "session.step.started",
        "session.text.started",
        "session.reasoning.started",
        "session.tool.input.started",
        "session.tool.called",
        "session.text.delta",
        "session.reasoning.delta",
        "session.message.content.updated",
    ];

    pub(super) fn relevant(event: &Value) -> bool {
        event["type"]
            .as_str()
            .is_some_and(|kind| TYPES.contains(&kind))
    }

    pub(super) fn starts_reply(event: &Value) -> bool {
        event["type"] == "session.step.started"
    }

    /// A wait of a reply's first words that a reader notices, and that the log names.
    const NOTICEABLE_WAIT: std::time::Duration = std::time::Duration::from_millis(300);

    /// On a reply's start: how many changes the server had announced by then.
    pub(super) const ANNOUNCED: &str = "announced";

    pub(super) fn ends_display(kind: &str) -> bool {
        matches!(kind, "session.step.ended" | "session.step.failed")
    }

    pub(super) fn drains_display(kind: &str) -> bool {
        matches!(
            kind,
            "session.execution.succeeded"
                | "session.execution.failed"
                | "session.execution.interrupted"
        )
    }

    /// The members of `event` the live lane reads: a tool call's id, name and input besides
    /// a fragment's place and text, and when the event was made, which OpenCode keeps on a
    /// call as when it ran. A content replacement carries the reply's whole content, which
    /// the lane never needs.
    pub(super) fn slim(event: &Value) -> Value {
        let data = &event["data"];
        let kept: serde_json::Map<String, Value> = [
            "assistantMessageID",
            "ordinal",
            "delta",
            "id",
            "name",
            "input",
        ]
        .into_iter()
        .filter_map(|key| Some((key.to_owned(), data.get(key)?.clone())))
        .collect();
        let mut slim = json!({"type": event["type"], "data": kept});
        if let Some(created) = event.get("created") {
            slim["created"] = created.clone();
        }
        slim
    }

    /// How much one live queue can retain while its task waits on the runner.
    pub(super) const QUEUE_BYTES: usize = 1 << 20;
    const QUEUE_EVENTS: usize = 4096;

    /// One session's live events, waiting for its task. Overflow falls back to the
    /// stored messages rather than applying fragments at potentially wrong positions.
    #[derive(Default)]
    pub(super) struct Queue {
        waiting: Mutex<Waiting>,
        ready: Notify,
    }

    #[derive(Default)]
    struct Waiting {
        events: VecDeque<Value>,
        /// Estimated retained bytes of all queued events, including tool inputs.
        bytes: usize,
        /// The live projection fell behind since its task last took the queue.
        gap: bool,
        closed: bool,
    }

    impl Queue {
        /// True on the transition to a gap, so the producer can schedule a catch-up.
        pub(super) fn push(&self, event: Value) -> bool {
            let mut waiting = self.waiting.lock().unwrap();
            if waiting.closed || waiting.gap {
                return false;
            }
            let bytes = crate::runner::store::harness_content::kept_row_heap(&event);
            let overflow =
                waiting.events.len() >= QUEUE_EVENTS || bytes > QUEUE_BYTES - waiting.bytes;
            if overflow {
                waiting.gap = true;
                waiting.events.clear();
                waiting.bytes = 0;
            } else {
                waiting.bytes += bytes;
                waiting.events.push_back(event);
            }
            drop(waiting);
            self.ready.notify_one();
            overflow
        }

        /// Everything queued, and whether fragments were dropped since the last take;
        /// `None` once the queue is closed.
        pub(super) async fn take(&self) -> Option<(Vec<Value>, bool)> {
            loop {
                {
                    let mut waiting = self.waiting.lock().unwrap();
                    if waiting.closed {
                        return None;
                    }
                    if !waiting.events.is_empty() || waiting.gap {
                        waiting.bytes = 0;
                        let gap = std::mem::take(&mut waiting.gap);
                        return Some((waiting.events.drain(..).collect(), gap));
                    }
                }
                self.ready.notified().await;
            }
        }

        /// What is queued now. Events from before a gap are gone, and [`Self::take`] tells of it.
        pub(super) fn arrived(&self) -> Vec<Value> {
            let mut waiting = self.waiting.lock().unwrap();
            waiting.bytes = 0;
            waiting.events.drain(..).collect()
        }

        /// End the queue: its task stops, and what it held goes.
        pub(super) fn close(&self) {
            let mut waiting = self.waiting.lock().unwrap();
            waiting.closed = true;
            waiting.events.clear();
            drop(waiting);
            self.ready.notify_one();
        }

        /// Mark where the server's event stream dropped and connected again, in order
        /// with the events around it: what was published in between never arrives
        /// ([`batch`]).
        pub(super) fn reconnected(&self) {
            self.push(json!({"type": RECONNECTED}));
        }
    }

    /// The type of the marker [`Queue::reconnected`] queues. No OpenCode event has it.
    const RECONNECTED: &str = "thalamus.events.reconnected";

    /// The live frames `events` make, in order, and whether words a reader was being shown
    /// went missing. Where the stream connected again, the events published while it was
    /// down are lost: a reply being written may have started content items there, so the
    /// positions its later fragments would be counted from no longer hold, and its words
    /// from that time were never streamed. The positions of every reply are forgotten, so
    /// the reply in flight streams nothing more (readers get it once it is stored), and
    /// readers are told words are missing when a reply's positions were known.
    pub(super) fn batch(
        replies: &mut HashMap<String, Reply>,
        events: &[Value],
    ) -> (Vec<Value>, bool) {
        let mut made = Vec::new();
        let mut lost = false;
        for event in events {
            if event["type"] == RECONNECTED {
                lost |= replies.values().any(|reply| !reply.pending);
                forget(replies, "reconnected");
            } else {
                made.extend(frames(replies, event));
            }
        }
        (made, lost)
    }

    /// Where a reply's streamed fragments sit in its content. OpenCode 2 adds one content
    /// item per text, reasoning or tool-input start, in the order they start, and numbers
    /// text and reasoning fragments each from 0 within the reply. A stored row's parts are
    /// its content items by position, so a fragment's part is the position of the item its
    /// start added. A tool call's name comes only with its input's start, so the reply
    /// keeps each call's position and name, by call id, when its input starts.
    ///
    /// OpenCode 2 publishes a reply's step and item starts as durable events and its
    /// fragments as ephemeral ones, and the two can reach the stream out of order: a
    /// fragment can arrive before the start of its item, or of its reply. Such a fragment
    /// waits in `early` until that start arrives and then streams in order. A reply known
    /// only from such fragments is `pending`: it has no positions until its step's start.
    #[derive(Default)]
    pub(super) struct Reply {
        next: u32,
        text: HashMap<u64, u32>,
        reasoning: HashMap<u64, u32>,
        tools: HashMap<String, (u32, String)>,
        pending: bool,
        early: Vec<Early>,
        early_bytes: usize,
        /// Early fragments outgrew [`EARLY_BYTES`]: the reply's text reaches readers once
        /// it's stored, as a reply with unknown positions does.
        overflowed: bool,
        seen: Seen,
    }

    /// A fragment that arrived before its item's start.
    struct Early {
        text: bool,
        ordinal: u64,
        delta: String,
    }

    /// How much early text one reply may hold while it waits for a start.
    const EARLY_BYTES: usize = 256 * 1024;

    /// How one reply's fragments reached the live lane, logged once when the reply ends
    /// or is forgotten: how many fragments the stream carried, how many went out as live
    /// frames, how many waited for a start (and how many of those went out once it came),
    /// and how many could never be placed.
    #[derive(Default)]
    struct Seen {
        fragments: u64,
        framed: u64,
        early: u64,
        flushed: u64,
        unplaced: u64,
        first: Option<std::time::Instant>,
        last: Option<std::time::Instant>,
    }

    /// The type of the marker the driver queues when a reply's step ends while ordered
    /// blocks are off, so the reply's summary is logged at its end. No OpenCode event has
    /// it, and it makes no frame.
    pub(super) const REPLY_ENDED: &str = "thalamus.reply.ended";

    impl Reply {
        fn placeholder() -> Self {
            Self {
                pending: true,
                ..Self::default()
            }
        }

        /// Log how this reply's fragments reached the live lane, once.
        fn report(&mut self, mid: &str, why: &str) {
            if self.seen.fragments == 0 && self.seen.early == 0 {
                return;
            }
            let seen = std::mem::take(&mut self.seen);
            let span_ms = seen.first.zip(seen.last).map_or(0, |(first, last)| {
                last.duration_since(first).as_millis() as u64
            });
            tracing::info!(target: "opencode2", mid, why, fragments = seen.fragments,
                framed = seen.framed, early = seen.early, flushed = seen.flushed,
                unplaced = seen.unplaced, waiting = self.early.len(),
                overflowed = self.overflowed, span_ms,
                "a reply's live text reached the runner");
        }

        /// Hold `delta` until its item's start arrives, within [`EARLY_BYTES`].
        fn wait(&mut self, text: bool, ordinal: u64, delta: &str) {
            if self.overflowed || self.early_bytes + delta.len() > EARLY_BYTES {
                self.overflowed = true;
                self.early.clear();
                self.early_bytes = 0;
                self.seen.unplaced += 1;
                return;
            }
            self.seen.early += 1;
            self.early_bytes += delta.len();
            self.early.push(Early {
                text,
                ordinal,
                delta: delta.to_owned(),
            });
        }

        /// The early fragments of the item `(text, ordinal)` just started at `part`, as
        /// live frames in the order they arrived.
        fn release(&mut self, mid: &str, text: bool, ordinal: u64, part: u32) -> Vec<Value> {
            let mut out = Vec::new();
            let mut kept = Vec::new();
            for early in std::mem::take(&mut self.early) {
                if early.text == text && early.ordinal == ordinal {
                    self.early_bytes -= early.delta.len();
                    self.seen.flushed += 1;
                    self.seen.framed += 1;
                    out.push(delta_frame(mid, text, part, &early.delta));
                } else {
                    kept.push(early);
                }
            }
            self.early = kept;
            out
        }
    }

    fn delta_frame(mid: &str, text: bool, part: u32, delta: &str) -> Value {
        json!({"kind": "display", "event": {
            "type": if text { "text_delta" } else { "reasoning_delta" },
            "mid": mid, "part": part.to_string(), "delta": delta}})
    }

    /// Forget every reply in `replies`, logging each one's summary first.
    pub(super) fn forget(replies: &mut HashMap<String, Reply>, why: &str) {
        for (mid, mut reply) in replies.drain() {
            reply.report(&mid, why);
        }
    }

    /// The live frames `event` makes, given the reply whose start this stream saw. A
    /// reply whose step started before the stream connected has no known positions, so
    /// its text isn't streamed: readers get it once it's stored. A session writes one
    /// reply at a time, so a reply's start forgets the ones before it.
    pub(super) fn frames(replies: &mut HashMap<String, Reply>, event: &Value) -> Vec<Value> {
        use crate::bridge::shim_v4::{block_started, BlockMessage};

        let kind = event["type"].as_str().unwrap_or_default();
        if drains_display(kind) {
            let mut mids: Vec<_> = replies
                .iter()
                .filter(|(_, reply)| !reply.pending)
                .map(|(mid, _)| mid.as_str())
                .collect();
            mids.sort_unstable();
            return if mids.is_empty() {
                Vec::new()
            } else {
                vec![crate::bridge::shim_v4::display_drained(mids)]
            };
        }
        let data = &event["data"];
        let Some(mid) = data["assistantMessageID"].as_str() else {
            return Vec::new();
        };
        let ordinal = data["ordinal"].as_u64();
        match kind {
            "session.step.started" => {
                let mut reply = match replies.remove(mid) {
                    Some(early) if early.pending => Reply {
                        pending: false,
                        ..early
                    },
                    _ => Reply::default(),
                };
                forget(replies, "next_reply");
                if reply.seen.first.is_none() {
                    reply.seen.first = Some(std::time::Instant::now());
                }
                replies.insert(mid.to_owned(), reply);
                vec![json!({"kind": "control", "role": "assistant",
                    "event": {"type": "message_started", "mid": mid, "unless_stored": true}})]
            }
            kind @ ("session.text.started" | "session.reasoning.started") => {
                let reply = replies.get_mut(mid).filter(|reply| !reply.pending);
                if let (Some(reply), Some(ordinal)) = (reply, ordinal) {
                    let at = reply.next;
                    reply.next += 1;
                    let text = kind == "session.text.started";
                    let (fragments, block) = if text {
                        (&mut reply.text, "text")
                    } else {
                        (&mut reply.reasoning, "reasoning")
                    };
                    fragments.insert(ordinal, at);
                    let mut out = vec![block_started(BlockMessage::Mid(mid), at, block, None)];
                    out.extend(reply.release(mid, text, ordinal, at));
                    return out;
                }
                Vec::new()
            }
            "session.tool.input.started" => {
                if let Some(reply) = replies.get_mut(mid).filter(|reply| !reply.pending) {
                    let at = reply.next;
                    reply.next += 1;
                    let call = data["id"].as_str();
                    let name = data["name"].as_str();
                    let tool = call.zip(name);
                    if let Some((call, name)) = tool {
                        reply.tools.insert(call.to_owned(), (at, name.to_owned()));
                    }
                    let mut start = block_started(BlockMessage::Mid(mid), at, "tool_call", tool);
                    if tool.is_none() {
                        if let Some(call) = call {
                            start["tool_call_id"] = json!(call);
                        }
                        if let Some(name) = name {
                            start["name"] = json!(name);
                        }
                    }
                    return vec![start];
                }
                Vec::new()
            }
            // OpenCode 2 handed one of the reply's tool calls to execution: the call runs
            // from now on, and the reply is stored only once its step ends, after the call
            // returns. Its start goes out now, so readers see a long call while it runs;
            // storing the reply later starts no call twice (`record_stored_opencode2`).
            // OpenCode keeps the event's `created` time on the call as when it ran, the
            // time the stored call's start carries too. A call whose name this stream
            // never saw (its reply started before the stream connected) starts only once
            // its reply is stored, as its reply's own start does.
            "session.tool.called" => {
                let Some(call) = data["id"].as_str().filter(|call| !call.is_empty()) else {
                    return Vec::new();
                };
                let Some((_, name)) = replies
                    .get(mid)
                    .filter(|reply| !reply.pending)
                    .and_then(|reply| reply.tools.get(call))
                else {
                    return Vec::new();
                };
                let mut started = json!({"type": "tool_started", "mid": mid,
                    "tool_call_id": call, "name": name, "arguments": data["input"],
                    "unless_stored": true});
                if let Some(at) = event["created"].as_u64() {
                    started["started_at"] = json!(at);
                }
                vec![json!({"kind": "control", "role": "assistant", "event": started})]
            }
            kind @ ("session.text.delta" | "session.reasoning.delta") => {
                let text = kind == "session.text.delta";
                let (Some(ordinal), Some(delta)) = (ordinal, data["delta"].as_str()) else {
                    return Vec::new();
                };
                let reply = replies
                    .entry(mid.to_owned())
                    .or_insert_with(Reply::placeholder);
                let now = std::time::Instant::now();
                reply.seen.fragments += 1;
                reply.seen.first.get_or_insert(now);
                reply.seen.last = Some(now);
                let part = if reply.pending {
                    None
                } else {
                    if text { &reply.text } else { &reply.reasoning }
                        .get(&ordinal)
                        .copied()
                };
                if let Some(part) = part {
                    reply.seen.framed += 1;
                    return vec![delta_frame(mid, text, part, delta)];
                }
                reply.wait(text, ordinal, delta);
                Vec::new()
            }
            // OpenCode 2 replaced the reply's content outright: positions no longer hold.
            "session.message.content.updated" => {
                if let Some(mut reply) = replies.remove(mid) {
                    reply.report(mid, "replaced");
                }
                Vec::new()
            }
            REPLY_ENDED => {
                if let Some(reply) = replies.get_mut(mid) {
                    reply.report(mid, "ended");
                }
                Vec::new()
            }
            kind if ends_display(kind) => {
                if let Some(reply) = replies.get_mut(mid) {
                    reply.report(mid, "ended");
                }
                vec![crate::bridge::shim_v4::display_ended(mid)]
            }
            _ => Vec::new(),
        }
    }

    /// Turn `native`'s events into live frames and hand them to the runner in order, as
    /// many at once as have arrived, with a display gap when streamed text was dropped or
    /// lost while the stream was down. A reply's start waits until the runner has stored the
    /// messages before it: a message that joined the turn is read from the server a moment after
    /// its event, and readers would otherwise see it appear above words they already have.
    pub(super) async fn follow(driver: Weak<Driver>, native: String, queue: Arc<Queue>) {
        let mut replies: HashMap<String, Reply> = HashMap::new();
        while let Some((mut events, mut dropped)) = queue.take().await {
            if dropped {
                forget(&mut replies, "queue_overflow");
            }
            while dropped || !events.is_empty() {
                let mut held = None;
                let announced = events.first().and_then(|first| first[ANNOUNCED].as_u64());
                if let Some(announced) = announced {
                    let Some(schedule) = driver.upgrade().map(|driver| driver.schedule(&native))
                    else {
                        return;
                    };
                    let since = tokio::time::Instant::now();
                    let reply = events[0]["data"]["assistantMessageID"]
                        .as_str()
                        .unwrap_or_default();
                    let (out, stored) = schedule
                        .hold_words(reply, announced, crate::bridge::shim_v4::WORDS_WAIT)
                        .await;
                    held = Some(out);
                    let waited = since.elapsed();
                    if !stored {
                        tracing::info!(target: "opencode2", session = %native,
                            "a reply's live text goes ahead of messages that aren't stored yet");
                    } else if waited > NOTICEABLE_WAIT {
                        tracing::info!(target: "opencode2", session = %native,
                            waited_ms = waited.as_millis() as u64,
                            "a reply's live text waited for the messages before it");
                    }
                    // The reply may be stored as soon as its words went out, so what came
                    // meanwhile goes with them.
                    events.extend(queue.arrived());
                }
                let later = events.iter().skip(1).position(starts_reply);
                let rest = later.map(|at| events.split_off(at + 1));
                let (batch, lost) = batch(&mut replies, &events);
                let gap = std::mem::take(&mut dropped) || lost;
                events = rest.unwrap_or_default();
                if batch.is_empty() && !gap {
                    continue;
                }
                let Some(driver) = driver.upgrade() else {
                    return;
                };
                let (Some(runner), Some((_, reference))) =
                    (driver.runner.upgrade(), driver.host.hosted(&native))
                else {
                    continue;
                };
                drop(driver);
                let batch = crate::bridge::shim_v4::EventBatch { batch, gap };
                if let Err(error) = runner.ingest_events(&reference, batch).await {
                    tracing::debug!(target: "opencode2", session = %native, error, "live frames were not taken");
                }
                drop(held);
            }
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        fn event(kind: &str, data: Value) -> Value {
            json!({"type": kind, "data": data})
        }

        #[test]
        fn a_step_end_marks_the_last_display_without_forgetting_its_live_calls() {
            let mut replies = HashMap::new();
            let mid = json!({"assistantMessageID": "msg_a"});
            frames(&mut replies, &event("session.step.started", mid.clone()));
            let tool =
                json!({"assistantMessageID": "msg_a", "id": "call_a", "name": "echo", "input": {}});
            frames(
                &mut replies,
                &event("session.tool.input.started", tool.clone()),
            );
            assert_eq!(
                frames(&mut replies, &event("session.step.ended", mid)),
                vec![crate::bridge::shim_v4::display_ended("msg_a")]
            );
            let called = frames(&mut replies, &event("session.tool.called", tool));
            assert_eq!(called[0]["event"]["type"], "tool_started");
        }

        /// A fragment's part is the position of the content item its start added, counted
        /// across text, reasoning and tool inputs, while fragments number per kind.
        #[test]
        fn a_fragment_streams_under_its_content_position() {
            let mut replies = HashMap::new();
            let at = |ordinal| json!({"assistantMessageID": "msg_a", "ordinal": ordinal});
            let started = frames(
                &mut replies,
                &event(
                    "session.step.started",
                    json!({"assistantMessageID": "msg_a"}),
                ),
            );
            assert_eq!(
                started[0]["event"],
                json!({"type": "message_started", "mid": "msg_a", "unless_stored": true})
            );
            frames(&mut replies, &event("session.reasoning.started", at(0)));
            frames(
                &mut replies,
                &event(
                    "session.tool.input.started",
                    json!({"assistantMessageID": "msg_a", "id": "call_1"}),
                ),
            );
            frames(&mut replies, &event("session.text.started", at(0)));
            let mut delta = at(0);
            delta["delta"] = json!("Hel");
            let text = frames(&mut replies, &event("session.text.delta", delta.clone()));
            assert_eq!(
                text[0]["event"],
                json!({"type": "text_delta", "mid": "msg_a", "part": "2", "delta": "Hel"})
            );
            let reasoning = frames(&mut replies, &event("session.reasoning.delta", delta));
            assert_eq!(reasoning[0]["event"]["part"], "0");
            assert_eq!(reasoning[0]["event"]["type"], "reasoning_delta");
        }

        /// A reply whose step start the stream never saw, or whose content OpenCode
        /// replaced, streams nothing: its positions are unknown.
        #[test]
        fn a_reply_without_known_positions_streams_nothing() {
            let mut replies = HashMap::new();
            let delta = json!({"assistantMessageID": "msg_b", "ordinal": 0, "delta": "x"});
            assert!(frames(&mut replies, &event("session.text.delta", delta.clone())).is_empty());
            let start = json!({"assistantMessageID": "msg_b", "ordinal": 0});
            assert!(frames(&mut replies, &event("session.text.started", start.clone())).is_empty());
            assert!(frames(&mut replies, &event("session.text.delta", delta.clone())).is_empty());
            frames(
                &mut replies,
                &event(
                    "session.step.started",
                    json!({"assistantMessageID": "msg_c"}),
                ),
            );
            frames(
                &mut replies,
                &event(
                    "session.text.started",
                    json!({"assistantMessageID": "msg_c", "ordinal": 0}),
                ),
            );
            frames(
                &mut replies,
                &event(
                    "session.message.content.updated",
                    json!({"assistantMessageID": "msg_c"}),
                ),
            );
            let late = json!({"assistantMessageID": "msg_c", "ordinal": 0, "delta": "y"});
            assert!(frames(&mut replies, &event("session.text.delta", late)).is_empty());
        }

        /// OpenCode 2 can publish a fragment before the start of its item (a durable
        /// event) reaches the stream. The fragment waits for that start and then goes out
        /// right after it, under the item's position, in the order the fragments came.
        #[test]
        fn a_fragment_before_its_items_start_streams_once_the_start_arrives() {
            let mut replies = HashMap::new();
            let at = |ordinal| json!({"assistantMessageID": "msg_a", "ordinal": ordinal});
            let delta = |ordinal, text: &str| {
                let mut delta = at(ordinal);
                delta["delta"] = json!(text);
                delta
            };
            frames(
                &mut replies,
                &event(
                    "session.step.started",
                    json!({"assistantMessageID": "msg_a"}),
                ),
            );
            frames(&mut replies, &event("session.reasoning.started", at(0)));
            assert!(frames(&mut replies, &event("session.text.delta", delta(0, "Hel"))).is_empty());
            assert!(frames(&mut replies, &event("session.text.delta", delta(0, "lo"))).is_empty());
            let started = frames(&mut replies, &event("session.text.started", at(0)));
            assert_eq!(started.len(), 3, "{started:?}");
            assert_eq!(
                started[0],
                crate::bridge::shim_v4::block_started(
                    crate::bridge::shim_v4::BlockMessage::Mid("msg_a"),
                    1,
                    "text",
                    None
                )
            );
            assert_eq!(
                started[1]["event"],
                json!({"type": "text_delta", "mid": "msg_a", "part": "1", "delta": "Hel"})
            );
            assert_eq!(started[2]["event"]["delta"], "lo");
            let next = frames(&mut replies, &event("session.text.delta", delta(0, "!")));
            assert_eq!(next[0]["event"]["part"], "1");
        }

        /// A fragment can come before its reply's step start too. The reply then waits
        /// without positions; its step start and item start place the fragment.
        #[test]
        fn a_fragment_before_its_replys_start_streams_once_both_starts_arrive() {
            let mut replies = HashMap::new();
            let early = json!({"assistantMessageID": "msg_a", "ordinal": 0, "delta": "Hi"});
            assert!(frames(&mut replies, &event("session.text.delta", early)).is_empty());
            let started = frames(
                &mut replies,
                &event(
                    "session.step.started",
                    json!({"assistantMessageID": "msg_a"}),
                ),
            );
            assert_eq!(started[0]["event"]["type"], "message_started");
            let text = frames(
                &mut replies,
                &event(
                    "session.text.started",
                    json!({"assistantMessageID": "msg_a", "ordinal": 0}),
                ),
            );
            assert_eq!(
                text[1]["event"],
                json!({"type": "text_delta", "mid": "msg_a", "part": "0", "delta": "Hi"})
            );
        }

        /// Early text beyond the bound is dropped whole: the reply reaches readers once
        /// it's stored, and nothing partial streams.
        #[test]
        fn early_text_beyond_its_bound_waits_for_the_stored_reply() {
            let mut replies = HashMap::new();
            frames(
                &mut replies,
                &event(
                    "session.step.started",
                    json!({"assistantMessageID": "msg_a"}),
                ),
            );
            let chunk = "x".repeat(EARLY_BYTES / 2 + 1);
            for _ in 0..2 {
                let delta = json!({"assistantMessageID": "msg_a", "ordinal": 0, "delta": chunk});
                assert!(frames(&mut replies, &event("session.text.delta", delta)).is_empty());
            }
            let started = frames(
                &mut replies,
                &event(
                    "session.text.started",
                    json!({"assistantMessageID": "msg_a", "ordinal": 0}),
                ),
            );
            assert_eq!(
                started,
                vec![crate::bridge::shim_v4::block_started(
                    crate::bridge::shim_v4::BlockMessage::Mid("msg_a"),
                    0,
                    "text",
                    None
                )]
            );
        }

        /// The marker the driver queues at a step's end makes no frame, and logs the
        /// reply's summary once: here two fragments that waited for their start and went
        /// out with it, and one that went out at once.
        #[test]
        fn the_reply_end_marker_makes_no_frame() {
            #[derive(Clone, Default)]
            struct Logs(Arc<Mutex<Vec<u8>>>);
            impl std::io::Write for Logs {
                fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                    self.0.lock().unwrap().extend_from_slice(bytes);
                    Ok(bytes.len())
                }
                fn flush(&mut self) -> std::io::Result<()> {
                    Ok(())
                }
            }
            let logs = Logs::default();
            let capture = logs.clone();
            let subscriber = tracing_subscriber::fmt()
                .without_time()
                .with_ansi(false)
                .with_writer(move || capture.clone())
                .finish();
            let mut replies = HashMap::new();
            let text = |kind: &str, delta: Option<&str>| {
                let mut data = json!({"assistantMessageID": "msg_a", "ordinal": 0});
                if let Some(delta) = delta {
                    data["delta"] = json!(delta);
                }
                event(kind, data)
            };
            let ended = json!({"type": REPLY_ENDED, "data": {"assistantMessageID": "msg_a"}});
            let started = json!({"assistantMessageID": "msg_a"});
            let started = event("session.step.started", started);
            // `tracing` turns a log line off for good when a thread without a listener writes it
            // for the first time while this test listens. So it's written once before.
            let mut before = HashMap::new();
            frames(&mut before, &started);
            frames(&mut before, &text("session.text.started", None));
            frames(&mut before, &text("session.text.delta", Some("a")));
            frames(&mut before, &ended);
            tracing::subscriber::with_default(subscriber, || {
                frames(&mut replies, &started);
                frames(&mut replies, &text("session.text.delta", Some("a")));
                frames(&mut replies, &text("session.text.delta", Some("b")));
                frames(&mut replies, &text("session.text.started", None));
                frames(&mut replies, &text("session.text.delta", Some("c")));
                assert!(frames(&mut replies, &ended).is_empty());
                assert!(frames(&mut replies, &ended).is_empty());
            });
            let out = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
            let lines: Vec<_> = out.lines().collect();
            assert_eq!(lines.len(), 1, "{out}");
            for field in [
                "why=\"ended\"",
                "fragments=3",
                "framed=3",
                "early=2",
                "flushed=2",
                "unplaced=0",
            ] {
                assert!(lines[0].contains(field), "{field} in {out}");
            }
        }

        /// A reply that hands a tool call to execution starts the call at once, with the
        /// name its input's start gave, its arguments and the event's time, which OpenCode
        /// keeps on the call as when it ran; the runner drops the start if the reply is
        /// stored by then. A call whose input start the stream never saw (its reply started
        /// before the stream connected) doesn't start until its reply is stored.
        #[test]
        fn a_call_handed_to_execution_starts_while_it_runs() {
            let called = |mid: &str| {
                let mut called = event(
                    "session.tool.called",
                    json!({"assistantMessageID": mid, "id": "call_1",
                        "input": {"command": "sleep 20"}, "executed": false}),
                );
                called["created"] = json!(1_700_000_000_123u64);
                called
            };
            let start = json!({"kind": "control", "role": "assistant", "event": {
                "type": "tool_started", "mid": "msg_c", "tool_call_id": "call_1",
                "name": "bash", "arguments": {"command": "sleep 20"},
                "started_at": 1_700_000_000_123u64, "unless_stored": true}});
            let input_started = event(
                "session.tool.input.started",
                json!({"assistantMessageID": "msg_c", "id": "call_1", "name": "bash"}),
            );
            let mut replies = HashMap::new();
            frames(
                &mut replies,
                &event(
                    "session.step.started",
                    json!({"assistantMessageID": "msg_c"}),
                ),
            );
            // The slimmed events the live queue holds keep every member the start reads.
            assert_eq!(
                frames(&mut replies, &slim(&input_started)),
                vec![json!({"kind": "block_started", "mid": "msg_c", "part": "0",
                    "block": "tool_call", "tool_call_id": "call_1", "name": "bash"})]
            );
            assert_eq!(
                frames(&mut replies, &slim(&called("msg_c"))),
                vec![start.clone()]
            );
            assert_eq!(frames(&mut replies, &called("msg_c")), vec![start]);
            // The call's input took the reply's first content position.
            frames(
                &mut replies,
                &event(
                    "session.text.started",
                    json!({"assistantMessageID": "msg_c", "ordinal": 0}),
                ),
            );
            let text = frames(
                &mut replies,
                &event(
                    "session.text.delta",
                    json!({"assistantMessageID": "msg_c", "ordinal": 0, "delta": "x"}),
                ),
            );
            assert_eq!(text[0]["event"]["part"], "1");
            let mut unseen = HashMap::new();
            assert!(frames(&mut unseen, &input_started).is_empty());
            assert!(frames(&mut unseen, &called("msg_c")).is_empty());
            assert!(relevant(&called("msg_c")));
        }

        /// A saturated queue reports a gap rather than applying out-of-order placements.
        #[tokio::test]
        async fn a_full_live_queue_reports_a_gap_and_restarts_after_the_take() {
            let queue = Queue::default();
            let delta = |text: &str| {
                slim(&event(
                    "session.text.delta",
                    json!({"assistantMessageID": "msg_c", "ordinal": 0, "delta": text}),
                ))
            };
            queue.push(slim(&event(
                "session.step.started",
                json!({"assistantMessageID": "msg_c", "sessionID": "ses_c"}),
            )));
            let chunk = "x".repeat(QUEUE_BYTES / 4);
            for _ in 0..4 {
                queue.push(delta(&chunk));
            }
            queue.push(delta("lost"));
            queue.push(slim(&event(
                "session.text.started",
                json!({"assistantMessageID": "msg_c", "ordinal": 1}),
            )));
            queue.push(slim(&event(
                "session.message.content.updated",
                json!({"assistantMessageID": "msg_c", "content": [{"type": "text", "text": chunk}]}),
            )));
            let (events, gap) = queue.take().await.unwrap();
            assert!(gap, "incomplete live positions require a gap");
            assert!(events.is_empty());
            queue.push(delta("after"));
            let (events, gap) = queue.take().await.unwrap();
            assert!(!gap);
            assert_eq!(events[0]["data"]["delta"], "after");
            queue.close();
            queue.push(delta("closed"));
            assert!(queue.take().await.is_none());
        }

        #[tokio::test]
        async fn live_queue_bounds_tool_inputs_and_event_count() {
            let queue = Queue::default();
            for _ in 0..3 {
                queue.push(slim(&event(
                    "session.tool.called",
                    json!({"input": "x".repeat(QUEUE_BYTES / 2)}),
                )));
            }
            let (events, gap) = taken(&queue).await;
            assert!(gap, "tool inputs must count towards the byte limit");
            assert!(events.is_empty());
            for _ in 0..=4096 {
                queue.push(Value::Null);
            }
            let (events, gap) = taken(&queue).await;
            assert!(gap, "even empty entries count towards the event limit");
            assert!(events.is_empty());
        }

        /// The positions of a finished reply are dropped when the next one starts: the
        /// lane keeps one reply's, not one per reply the session ever wrote.
        #[test]
        fn a_new_reply_forgets_the_positions_of_the_last() {
            let mut replies = HashMap::new();
            for mid in ["msg_1", "msg_2", "msg_3"] {
                frames(
                    &mut replies,
                    &event("session.step.started", json!({"assistantMessageID": mid})),
                );
            }
            assert_eq!(replies.keys().collect::<Vec<_>>(), ["msg_3"]);
        }

        /// What `queue` holds, failing rather than waiting when it holds nothing.
        async fn taken(queue: &Queue) -> (Vec<Value>, bool) {
            tokio::time::timeout(std::time::Duration::from_secs(5), queue.take())
                .await
                .expect("nothing was queued")
                .unwrap()
        }

        /// Where the event stream dropped and connected again, the reply being written
        /// streams nothing more: a content item it started while the stream was down
        /// would put its later fragments under the wrong part. Readers are told words are
        /// missing. The next reply streams as usual, and a reconnect with no reply's
        /// positions known tells readers nothing.
        #[tokio::test]
        async fn a_reconnected_stream_stops_the_reply_in_flight_and_marks_a_gap() {
            let queue = Queue::default();
            let push = |kind: &str, data: Value| queue.push(slim(&event(kind, data)));
            let at =
                |mid: &str, ordinal: u64| json!({"assistantMessageID": mid, "ordinal": ordinal});
            let delta = |mid: &str, ordinal: u64, text: &str| json!({"assistantMessageID": mid, "ordinal": ordinal, "delta": text});
            let deltas = |frames: &[Value]| -> Vec<Value> {
                frames
                    .iter()
                    .filter(|frame| frame["event"]["type"] == "text_delta")
                    .map(|frame| frame["event"].clone())
                    .collect()
            };
            let mut replies = HashMap::new();
            push(
                "session.step.started",
                json!({"assistantMessageID": "msg_a"}),
            );
            push("session.text.started", at("msg_a", 0));
            push("session.text.delta", delta("msg_a", 0, "Hel"));
            queue.reconnected();
            // While the stream was down the reply started a tool input, its content item 1,
            // so its next text is item 2.
            push("session.text.started", at("msg_a", 1));
            push("session.text.delta", delta("msg_a", 1, "lo"));
            let (events, dropped) = taken(&queue).await;
            assert!(!dropped);
            let (frames, lost) = batch(&mut replies, &events);
            assert!(lost, "readers weren't told words are missing");
            assert_eq!(
                deltas(&frames),
                [json!({"type": "text_delta", "mid": "msg_a", "part": "0", "delta": "Hel"})]
            );
            push(
                "session.step.started",
                json!({"assistantMessageID": "msg_b"}),
            );
            push("session.text.started", at("msg_b", 0));
            push("session.text.delta", delta("msg_b", 0, "next"));
            let (events, _) = taken(&queue).await;
            let (frames, lost) = batch(&mut replies, &events);
            assert!(!lost);
            assert_eq!(
                deltas(&frames),
                [json!({"type": "text_delta", "mid": "msg_b", "part": "0", "delta": "next"})]
            );
            queue.reconnected();
            let (events, _) = taken(&queue).await;
            assert_eq!(batch(&mut HashMap::new(), &events), (Vec::new(), false));
        }
    }
}

/// A hash of a row's contents, to tell whether a row was already handed over as it is.
fn row_hash(row: &Value) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    row.to_string().hash(&mut hasher);
    hasher.finish()
}

/// A driver for tests elsewhere in the crate. It hosts one of a runner's sessions on an
/// OpenCode 2 host that has no server, so it never runs a pass of its own; a test tells
/// it how each pass ended, and the driver records and acts on that as on a real pass.
#[cfg(test)]
pub(crate) struct TestDriver {
    driver: Arc<Driver>,
    native: String,
    _store: Arc<cortexkit_store::SqliteStore>,
}

#[cfg(test)]
impl TestDriver {
    /// A driver hosting `runner`'s session `reference`.
    pub(crate) fn hosting(runner: &Arc<Runner>, reference: &str) -> Self {
        let root = crate::tests::scratch::scratch("opencode2-test-driver");
        let (store, ledger) = crate::tests::open(&root.join("store.db"));
        let host = Arc::new(Opencode2Host::new(
            ledger,
            super::Config {
                fork_tools: false,
                worker_server: false,
                drain_max_minutes: crate::config::default_drain_max_minutes(),
                executable: root.join("opencode"),
                plugin: root.join("plugin"),
                loader: None,
                providers: serde_json::json!({}),
                hosts: Default::default(),
            },
            &root,
        ));
        // Some of a pass's test state is kept by the chat's name for the whole process.
        use std::sync::atomic::{AtomicU32, Ordering};
        static COUNT: AtomicU32 = AtomicU32::new(0);
        let count = COUNT.fetch_add(1, Ordering::Relaxed);
        let native = format!("ses_test_driver_{count}");
        host.attached.lock().unwrap().insert(
            "test-driver".into(),
            super::Attached {
                session: super::SessionId(native.clone()),
                reference: reference.to_owned(),
                directory: root.display().to_string(),
            },
        );
        let driver = Driver::start(host.clone(), Arc::downgrade(runner));
        let _ = host.driver.set(Arc::downgrade(&driver));
        Self {
            driver,
            native,
            _store: store,
        }
    }

    /// Whether a step of the hosted session whose newest message is `newest` needs a pass
    /// first, as the host answers it ([`Opencode2Host::bring_in_needed`]).
    pub(crate) fn bring_in_needed(&self, newest: &str) -> bool {
        self.driver.host.bring_in_needed(&self.native, newest)
    }

    /// Record the session's newest reply as checked and final, as a pass that read it
    /// back finished from the server does.
    pub(crate) fn newest_reply_checked(&self) {
        let reference = self.driver.host.hosted(&self.native).unwrap().1;
        let runner = self.driver.runner.upgrade().unwrap();
        let newest = runner
            .newest_reply(&reference)
            .unwrap()
            .map(|reply| reply.mid);
        self.driver
            .know_reply(&self.native, provisional::NewestReply::Final(newest));
    }

    /// Hand the driver the event OpenCode publishes when it rewrites stored message `mid`.
    pub(crate) fn rewrote(&self, mid: &str) {
        self.driver.event(
            &self.native,
            &serde_json::json!({"type": "session.message.content.updated",
                "data": {"sessionID": self.native, "messageID": mid}}),
        );
    }

    /// Report a pass that failed because the runner refused its batch with `refusal`. The
    /// refusal is classified as a real pass classifies it, and the driver then records
    /// the failure and acts on it as it does after a real pass.
    pub(crate) fn batch_refused(&self, refusal: &str) {
        let failure = handing_failure(refusal.to_owned(), Some("msg_oldest".into()));
        self.driver.note(&self.native, &Err(failure));
    }

    /// Report a pass that took the session's messages in while the session still runs.
    pub(crate) fn pass_succeeded(&self) {
        self.driver.note(&self.native, &Ok(Activity::Busy));
    }

    /// Record that the runner asked OpenCode for a compaction marker under message id `id`,
    /// as asking for one does ([`Opencode2Host::marker_asked`]).
    pub(crate) fn marker_asked(&self, id: &str) {
        self.driver.host.marker_asked(&self.native, id);
    }

    /// How the host reports the turn whose newest prompt is `latest_user` ended, as the
    /// runner asks it ([`crate::runner::host::Host::local_turn_ending`]).
    pub(crate) fn turn_ending(&self, latest_user: &str) -> Option<crate::runner::host::TurnEnding> {
        crate::runner::host::Host::local_turn_ending(
            &*self.driver.host,
            "test-driver",
            &super::SessionId(self.native.clone()),
            &[],
            Some(latest_user),
        )
    }

    /// Whether the host says that the runner lacks messages of the turn that `latest_user`
    /// names and that ended ([`crate::runner::host::Host::turn_end_waits`]).
    pub(crate) fn turn_end_waits(&self, latest_user: &str) -> bool {
        let session = super::SessionId(self.native.clone());
        crate::runner::host::Host::turn_end_waits(&*self.driver.host, &session, Some(latest_user))
    }
}

#[cfg(test)]
mod history_intake_tests;
#[cfg(test)]
mod live_order_tests;
#[cfg(test)]
mod marker_refused_tests;
#[cfg(test)]
mod newest_on_disk_tests;
#[cfg(test)]
mod turn_end_tests;

#[cfg(test)]
mod rewrite_tests;
#[cfg(test)]
mod stopped_reply_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// The runner's refusals for a session lock or store writer it couldn't get in time are
    /// contention, which never makes a session stuck; every other refusal of a pass's
    /// messages is about the messages, at the oldest one the pass couldn't get past.
    #[test]
    fn only_refusals_about_the_messages_count_as_ingest_failures() {
        use crate::bridge::shim_v4::{SESSION_BUSY, STORE_BUSY};
        for busy in [SESSION_BUSY, STORE_BUSY] {
            assert_eq!(
                handing_failure(busy.into(), Some("msg_a".into())),
                Failure::Busy(busy.into())
            );
        }
        for refusal in ["invalid_message", "window_unreadable", "session_missing"] {
            assert_eq!(
                handing_failure(refusal.into(), Some("msg_a".into())),
                Failure::Ingest {
                    detail: refusal.into(),
                    at: Some("msg_a".into())
                }
            );
        }
    }

    #[tokio::test]
    async fn stuck_transcript_log_keeps_its_explanation_and_message_id() {
        use tracing_subscriber::prelude::*;

        let driver = catch_up_driver("opencode2-stuck-transcript-log");
        let logs = tempfile::TempDir::new().unwrap();
        let mut config = cortexkit_log::Config::in_dir(crate::MODULE_ID, logs.path());
        config.spec = Some("error".into());
        let (layer, handle) = cortexkit_log::layer(config).unwrap();
        let subscriber = tracing_subscriber::registry().with(layer);
        let failure = Err(handing_failure(
            "invalid_message".into(),
            Some("msg_unread".into()),
        ));
        tracing::subscriber::with_default(subscriber, || {
            for _ in 0..schedule::STUCK_AFTER {
                driver.note("ses_a", &failure);
            }
        });

        let line = std::fs::read_to_string(handle.path()).unwrap();
        assert!(
            line.contains("the session's messages can't be taken in; its running turn ends, and the driver keeps retrying"),
            "{line}"
        );
        assert!(line.contains("message_id=msg_unread"), "{line}");
    }

    /// A failed `idle` row is the failure of the turn it is the last word of, as OpenCode
    /// 2.2.3 writes it: the turn of the stored messages when no prompt read comes before
    /// it, else the prompt's. Switch rows neither open a turn nor are its last word, but
    /// name it too; a turn that goes on after the failed row, or ends with any other row,
    /// is no failure; a prompt with nothing after it yet says nothing. An `idle` row right
    /// after another, as OpenCode 2.2.3 and 2.3.0 write for a drain that ran nothing,
    /// isn't the turn's last word; an interrupted `idle` row ends its turn as interrupted.
    #[test]
    fn a_failed_idle_row_is_the_failure_of_the_turn_it_ends() {
        let error = json!({"type": "unknown", "message": "Cannot send this request"});
        let row = |id: &str, kind: &str| json!({"id": id, "type": kind, "time": {"created": 1}});
        let failed = json!({"id": "msg_idle", "type": "idle", "outcome": "failed",
            "error": error, "time": {"created": 2}});
        let succeeded = json!({"id": "msg_done", "type": "idle", "outcome": "succeeded"});
        // No row is a marker the runner asked for.
        let none = |_: &str| false;
        let end = |prompt: Option<&str>, switches: &[&str], failed: Option<&Value>| TurnEnd {
            prompt: prompt.map(str::to_owned),
            switches: switches.iter().map(|id| (*id).to_owned()).collect(),
            ended: failed.cloned().map(IdleEnding::Failed),
        };
        // As read when a queued prompt starts right after the failure: the failed row ends
        // the stored messages' turn, and the next turn is answered and succeeds.
        let fresh = [
            failed.clone(),
            row("msg_model", "model-switched"),
            row("msg_agent", "agent-switched"),
            row("msg_next", "user"),
            row("msg_answer", "assistant"),
            succeeded.clone(),
        ];
        assert_eq!(
            turn_ends(&fresh, none),
            vec![
                end(None, &["msg_model"], Some(&error)),
                end(Some("msg_next"), &[], None)
            ]
        );
        // A turn read from its prompt on, failed after a step, with a switch inside it.
        let fresh = [
            row("msg_prompt", "user"),
            row("msg_step", "assistant"),
            row("msg_place", "location-switched"),
            failed.clone(),
        ];
        assert_eq!(
            turn_ends(&fresh, none),
            vec![end(Some("msg_prompt"), &["msg_place"], Some(&error))]
        );
        // The turn went on after its failed row: no failure.
        let fresh = [failed.clone(), row("msg_more", "assistant")];
        assert_eq!(turn_ends(&fresh, none), vec![end(None, &[], None)]);
        // As OpenCode 2.2.3 and 2.3.0 write a turn whose steered step the provider
        // refused: the failed reply, the failed `idle` row, and right after it the `idle`
        // row of a drain that ran nothing. That last row says nothing about the turn,
        // which failed, nor does a switch written between the two.
        let fresh = [
            row("msg_refused", "assistant"),
            failed.clone(),
            row("msg_model", "model-switched"),
            succeeded.clone(),
        ];
        assert_eq!(
            turn_ends(&fresh, none),
            vec![end(None, &["msg_model"], Some(&error))]
        );
        // A drain after the failure that does run something writes its reply before its
        // own `idle` row, which is then the turn's last word, as before.
        let fresh = [
            row("msg_refused", "assistant"),
            failed.clone(),
            row("msg_retried", "assistant"),
            succeeded.clone(),
        ];
        assert_eq!(turn_ends(&fresh, none), vec![end(None, &[], None)]);
        // An interrupted turn ends so, and a drain that runs nothing after it changes
        // nothing either.
        let interrupted = json!({"id": "msg_stop", "type": "idle", "outcome": "interrupted"});
        let fresh = [
            row("msg_prompt", "user"),
            interrupted.clone(),
            succeeded.clone(),
        ];
        assert_eq!(
            turn_ends(&fresh, none),
            vec![TurnEnd {
                prompt: Some("msg_prompt".into()),
                switches: Vec::new(),
                ended: Some(IdleEnding::Interrupted),
            }]
        );
        // A prompt with nothing after it yet: its turn says nothing, and the stored
        // messages' turn has no row here at all.
        assert_eq!(turn_ends(&[row("msg_new", "user")], none), Vec::new());
        assert_eq!(turn_ends(&[], none), Vec::new());
    }

    /// A turn that failed while the runner's compaction marker waited behind it, as OpenCode
    /// 2.5.1 wrote it: the marker is written after the turn's failed `idle` row, and its own
    /// drain ends with a succeeded one. The turn failed all the same; without that, its run
    /// never ends.
    #[test]
    fn a_marker_written_after_a_failed_turn_keeps_the_failure() {
        let error = json!({"type": "provider.transport", "message": "ECONNREFUSED"});
        let reply = json!({"id": "msg_reply", "type": "assistant", "finish": "error"});
        let failed = json!({"id": "msg_idle", "type": "idle", "outcome": "failed", "error": error});
        let marker = json!({"id": "msg_marker", "type": "compaction", "status": "completed",
            "reason": "manual"});
        let succeeded = json!({"id": "msg_done", "type": "idle", "outcome": "succeeded"});
        let asked = |id: &str| id == "msg_marker";
        let end = |ended: Option<IdleEnding>| {
            vec![TurnEnd {
                prompt: None,
                switches: Vec::new(),
                ended,
            }]
        };
        let rows = [
            reply.clone(),
            failed.clone(),
            marker.clone(),
            succeeded.clone(),
        ];
        let failure = end(Some(IdleEnding::Failed(error)));
        assert_eq!(turn_ends(&rows, asked), failure);
        // After a restart nobody remembers the id, and the marker says itself what it is.
        let mut named = marker.clone();
        named["metadata"] = json!({"cortexkit_checkpoint": {"checkpoint": 7}});
        let restarted = [reply.clone(), failed, named, succeeded.clone()];
        assert_eq!(turn_ends(&restarted, |_| false), failure);
        // As read again once the runner stores the reply.
        assert_eq!(turn_ends(&rows[1..], asked), failure);
        // A turn that finished before the marker ends as its reply says.
        assert_eq!(turn_ends(&[reply, marker, succeeded], asked), end(None));
    }

    /// OpenCode runs a compaction marker the runner asked for once the turn is over, in the
    /// same drain, and a refused marker fails that drain: its failed compaction row and the
    /// failed `idle` row right after it are the marker's failure, not the finished turn's.
    /// A failed compaction OpenCode ran of its own accord (one the runner never asked for)
    /// still fails its turn, and so does a failed `idle` row with another row between it
    /// and the marker.
    #[test]
    fn a_refused_marker_the_runner_asked_for_does_not_fail_the_finished_turn() {
        let refused = json!({"type": "unknown", "message": "thalamus_compaction_refused"});
        let row = |id: &str, kind: &str| json!({"id": id, "type": kind, "time": {"created": 1}});
        let reply = json!({"id": "msg_reply", "type": "assistant", "finish": "stop"});
        let compaction = |id: &str| {
            json!({"id": id, "type": "compaction", "status": "failed",
            "reason": "manual", "error": refused})
        };
        let failed = json!({"id": "msg_idle", "type": "idle", "outcome": "failed",
            "error": refused});
        let asked = |id: &str| id == "msg_marker";
        let end = |prompt: Option<&str>, failed: bool| TurnEnd {
            prompt: prompt.map(str::to_owned),
            switches: Vec::new(),
            ended: failed.then(|| IdleEnding::Failed(refused.clone())),
        };
        // The turn's final reply, the refused marker and the drain's failure, read in one
        // pass: the turn ends as its reply says.
        let fresh = [
            row("msg_prompt", "user"),
            reply.clone(),
            compaction("msg_marker"),
            failed.clone(),
        ];
        assert_eq!(
            turn_ends(&fresh, asked),
            vec![end(Some("msg_prompt"), false)]
        );
        // The same failure read in a pass after the reply's: nothing is said of the turn.
        let fresh = [compaction("msg_marker"), failed.clone()];
        assert_eq!(turn_ends(&fresh, asked), Vec::new());
        // The next turn's rows follow as usual.
        let fresh = [
            reply.clone(),
            compaction("msg_marker"),
            failed.clone(),
            row("msg_next", "user"),
            row("msg_answer", "assistant"),
        ];
        assert_eq!(
            turn_ends(&fresh, asked),
            vec![end(None, false), end(Some("msg_next"), false)]
        );
        // A compaction the runner didn't ask for (OpenCode's own, or a person's) still
        // fails the turn it ran in.
        let fresh = [
            row("msg_prompt", "user"),
            reply.clone(),
            compaction("msg_other"),
            failed.clone(),
        ];
        assert_eq!(
            turn_ends(&fresh, asked),
            vec![end(Some("msg_prompt"), true)]
        );
        // Only the failed `idle` row right after the marker is passed over.
        let fresh = [
            reply.clone(),
            compaction("msg_marker"),
            row("msg_step", "assistant"),
            failed.clone(),
        ];
        assert_eq!(turn_ends(&fresh, asked), vec![end(None, true)]);
    }

    /// A session that stops being hosted takes its schedule, live queue and handed rows
    /// with it, and its tasks end.
    #[tokio::test]
    async fn forgetting_a_session_drops_its_state_and_ends_its_tasks() {
        let root = crate::tests::scratch::scratch("opencode2-driver-forget");
        let (_store, ledger) = crate::tests::open(&root.join("store.db"));
        let host = Arc::new(Opencode2Host::new(
            ledger,
            super::super::Config {
                fork_tools: false,
                worker_server: false,
                drain_max_minutes: crate::config::default_drain_max_minutes(),
                executable: root.join("opencode"),
                plugin: root.join("plugin"),
                loader: None,
                providers: json!({}),
                hosts: Default::default(),
            },
            &root,
        ));
        let driver = Driver::start(host, Weak::new());
        let native = "ses_forgotten";
        driver.wake(native);
        driver.live(
            native,
            &json!({"type": "session.step.started", "data": {"assistantMessageID": "msg_f"}}),
        );
        driver.handed.lock().unwrap().insert(
            native.into(),
            Handed {
                hashes: HashMap::from([("msg_idle".into(), 1)]),
                launched_at_ms: None,
            },
        );
        let schedule = driver.schedules.lock().unwrap()[native].clone();
        let queue = driver.live.lock().unwrap()[native].clone();
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        driver.forget(native);
        assert!(driver.schedules.lock().unwrap().is_empty());
        assert!(driver.live.lock().unwrap().is_empty());
        assert!(driver.handed.lock().unwrap().is_empty());
        assert!(driver.passes.lock().unwrap().is_empty());
        // Each task held its own handle; once they end, only the test's are left.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while Arc::strong_count(&schedule) > 1 || Arc::strong_count(&queue) > 1 {
            assert!(
                std::time::Instant::now() < deadline,
                "a forgotten session's task kept running"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }

    /// When the event stream connects again, every session's live queue learns where, in
    /// order with its events, so a reply its task was streaming stops there.
    #[tokio::test]
    async fn a_reconnect_reaches_every_live_queue() {
        let root = crate::tests::scratch::scratch("opencode2-driver-reconnect");
        let (_store, ledger) = crate::tests::open(&root.join("store.db"));
        let host = Arc::new(Opencode2Host::new(
            ledger,
            super::super::Config {
                fork_tools: false,
                worker_server: false,
                drain_max_minutes: crate::config::default_drain_max_minutes(),
                executable: root.join("opencode"),
                plugin: root.join("plugin"),
                loader: None,
                providers: json!({}),
                hosts: Default::default(),
            },
            &root,
        ));
        let driver = Driver::start(host, Weak::new());
        let queues: Vec<Arc<live::Queue>> = (0..2).map(|_| Arc::default()).collect();
        for (n, queue) in queues.iter().enumerate() {
            driver
                .live
                .lock()
                .unwrap()
                .insert(format!("ses_live_{n}"), queue.clone());
        }
        // No server answers here; no session has a known event sequence to recover.
        let client = Client::new(thalamus_harness_opencode::http::ServerEndpoint {
            base_url: "http://127.0.0.1:9/".into(),
            password: "unused".into(),
        })
        .unwrap();
        driver.catch_up(&client, None).await;
        for queue in queues {
            let (events, _) = tokio::time::timeout(std::time::Duration::from_secs(5), queue.take())
                .await
                .expect("the reconnect queued nothing")
                .unwrap();
            let mut replies = HashMap::from([("msg_a".to_owned(), live::Reply::default())]);
            let (frames, lost) = live::batch(&mut replies, &events);
            assert!(frames.is_empty() && lost, "{events:?}");
            assert!(replies.is_empty());
        }
    }

    #[test]
    fn block_order_driver_announces_text_reasoning_and_tools_in_one_sequence() {
        let native = |kind, data: Value| {
            let mut event = json!({"type":kind, "data":data});
            event["data"]["assistantMessageID"] = json!("msg_a");
            event
        };
        let (frames, lost) = live::batch(
            &mut HashMap::new(),
            &[
                native("session.step.started", json!({})),
                native("session.reasoning.started", json!({"ordinal":0})),
                native(
                    "session.tool.input.started",
                    json!({"id":"call", "name":"read"}),
                ),
                native("session.text.started", json!({"ordinal":0})),
                native("session.text.delta", json!({"ordinal":0, "delta":"done"})),
            ],
        );
        assert!(!lost);
        assert_eq!(
            &frames[1..4],
            &[
                json!({"kind":"block_started", "mid":"msg_a", "part":"0", "block":"reasoning"}),
                json!({"kind":"block_started", "mid":"msg_a", "part":"1", "block":"tool_call", "tool_call_id":"call", "name":"read"}),
                json!({"kind":"block_started", "mid":"msg_a", "part":"2", "block":"text"}),
            ]
        );
        assert_eq!(frames[4]["event"]["part"], "2");
    }

    /// A loopback server that answers every request with `reply`, a whole HTTP response,
    /// and a client of it.
    async fn answering(reply: String) -> Client {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let reply = reply.clone();
                tokio::spawn(async move {
                    let mut request = [0u8; 4096];
                    let _ = socket.read(&mut request).await;
                    let _ = socket.write_all(reply.as_bytes()).await;
                    let _ = socket.shutdown().await;
                });
            }
        });
        Client::new(thalamus_harness_opencode::http::ServerEndpoint {
            base_url: format!("http://127.0.0.1:{port}/"),
            password: "unused".into(),
        })
        .unwrap()
    }

    /// A session log, as OpenCode 2.2.3's log route answers it: `events`, then the marker
    /// naming the sequence the log was read through.
    fn log_reply(events: &[Value], synced: u64) -> String {
        let mut body = String::new();
        for event in events {
            body.push_str(&format!("data: {event}\n\n"));
        }
        body.push_str(&format!(
            "data: {}\n\n",
            json!({"type": "log.synced", "aggregateID": "ses_a", "seq": synced})
        ));
        format!(
            "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\nconnection: close\r\n\r\n{body}"
        )
    }

    fn catch_up_host(label: &str) -> Arc<Opencode2Host> {
        let root = crate::tests::scratch::scratch(label);
        let (_store, ledger) = crate::tests::open(&root.join("store.db"));
        let host = Arc::new(Opencode2Host::new(
            ledger,
            super::super::Config {
                fork_tools: false,
                worker_server: false,
                drain_max_minutes: crate::config::default_drain_max_minutes(),
                executable: root.join("opencode"),
                plugin: root.join("plugin"),
                providers: json!({}),
                hosts: Default::default(),
                loader: None,
            },
            &root,
        ));
        for native in ["ses_a", "ses_b", "ses_c"] {
            host.attached.lock().unwrap().insert(
                native.into(),
                super::super::Attached {
                    session: super::super::SessionId(native.into()),
                    reference: native.into(),
                    directory: root.display().to_string(),
                },
            );
        }
        host
    }

    fn catch_up_driver(label: &str) -> Arc<Driver> {
        Driver::start(catch_up_host(label), Weak::new())
    }

    #[tokio::test]
    async fn bringing_in_history_follows_the_continuation_but_not_an_unfinished_reply() {
        use crate::runner::stand_in::{fixture, owner};

        let fixture = fixture();
        let binding = owner();
        let reference = binding.session_ref().unwrap();
        fixture
            .call(
                &binding,
                "session.send",
                json!({"prompt": "first", "send_id": "first",
            "model": {"provider": "anthropic", "model": "claude-opus-5"}}),
            )
            .await
            .unwrap();
        fixture.handover_finished(&reference).await;
        let hosted = TestDriver::hosting(&fixture.runner, &reference);
        let driver = &hosted.driver;
        let held = fixture.runner.newest_stored_mid(&reference).unwrap();
        let lineage = fixture.runner.session(&reference).unwrap().unwrap().lineage;
        // Start at the cursor a bounded descending pass would leave. Its next pass
        // finds the anchor, then the ascending pass can commit rows after the anchor.
        driver.catch_ups.lock().unwrap().insert(
            hosted.native.clone(),
            CatchUp {
                launched_at_ms: None,
                lineage,
                held: held.clone(),
                order: "desc",
                cursor: Some("before-budget-end".into()),
            },
        );
        let fake = super::super::prompt_tests::server_replying(6, false, false, move |request| {
            if request.contains("cursor=before-budget-end") {
                let anchor: Vec<_> = held.iter().map(|mid| json!({"id":mid})).collect();
                (200, json!({"data":anchor}))
            } else if request.contains("/message?") {
                (200, json!({"data":[
                    {"id":"msg_intake_prompt", "type":"user", "text":"last prompt", "time":{"created":3}},
                    {"id":"msg_unfinished_reply", "type":"assistant", "content":[], "time":{"created":4}},
                ]}))
            } else {
                panic!("unexpected request: {request}");
            }
        }).await;
        assert!(driver.event_client.set(fake.client.clone()).is_ok());
        let outcome = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            Box::pin(driver.bring_in(&hosted.native)),
        )
        .await
        .expect("intake waited for the unfinished reply");
        assert!(outcome.unwrap());
        assert!(fixture
            .runner
            .message_stored(&reference, "msg_intake_prompt")
            .unwrap());
        assert!(!fixture
            .runner
            .message_stored(&reference, "msg_unfinished_reply")
            .unwrap());
        driver.forget(&hosted.native);
    }

    #[tokio::test]
    async fn an_attachment_gap_does_not_hold_back_another_sessions_live_events() {
        use super::super::held::HeldEvent;
        let driver = catch_up_driver("opencode2-slow-catch-up");
        driver.seqs.lock().unwrap().insert("ses_a".into(), 5.into());
        keep_test_transcripts(&driver).await;
        let slow = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        driver
            .event_client
            .set(Arc::new(
                Client::new(thalamus_harness_opencode::http::ServerEndpoint {
                    base_url: format!("http://{}/", slow.local_addr().unwrap()),
                    password: "unused".into(),
                })
                .unwrap(),
            ))
            .unwrap_or_else(|_| panic!("event client already set"));
        let live = Arc::new(live::Queue::default());
        driver
            .live
            .lock()
            .unwrap()
            .insert("ses_b".into(), live.clone());
        let events = &driver.host.events.0;
        events.send(HeldEvent::CatchUp {
            session_id: Some("ses_a".into()),
        });
        // Keep the server socket open without answering the log request.
        let (_blocked, _) = tokio::time::timeout(std::time::Duration::from_secs(5), slow.accept())
            .await
            .unwrap()
            .unwrap();
        events.send(HeldEvent::Event(
            json!({"type": "session.step.started",
            "data": {"sessionID": "ses_b", "assistantMessageID": "msg_live"}})
            .to_string(),
        ));
        let got = tokio::time::timeout(std::time::Duration::from_secs(1), live.take()).await;
        let (batch, _) = got
            .expect("another session's live event waited for the blocked log")
            .unwrap();
        assert_eq!(batch[0]["data"]["assistantMessageID"], "msg_live");
    }

    #[tokio::test]
    async fn an_attachment_event_queue_bounds_bytes_and_reports_a_gap() {
        use super::super::held::HeldEvent;
        let host = catch_up_host("opencode2-event-queue-bytes");
        let mut events = host.take_events().unwrap();
        let bytes = 3 * 1024 * 1024;
        for _ in 0..4 {
            host.events.0.send(HeldEvent::Event("x".repeat(bytes)));
        }
        let mut queued = 0;
        let mut gap = false;
        for _ in 0..4 {
            match tokio::time::timeout(std::time::Duration::from_millis(100), events.recv()).await {
                Ok(Some(HeldEvent::Event(data))) => queued += data.len(),
                Ok(Some(HeldEvent::CatchUp { session_id: None })) => gap = true,
                _ => break,
            }
        }
        assert!(
            queued <= 8 * 1024 * 1024,
            "attachment queued {queued} bytes past its budget"
        );
        assert!(gap, "discarded events did not produce a recoverable gap");
        host.events.0.send(HeldEvent::Event("after".into()));
        assert!(matches!(events.recv().await, Some(HeldEvent::Event(data)) if data == "after"));
    }

    async fn keep_test_transcripts(driver: &Driver) {
        let mut transcripts = driver.host.transcripts.lock().await;
        for native in ["ses_a", "ses_b", "ses_c"] {
            let mut held = super::super::Held::new(vec![json!({"id": "msg_1"})], true, None);
            held.epoch = transcripts.epoch;
            transcripts.keep(native, held);
        }
    }

    async fn oversized_holder_catch_up(driver: &Arc<Driver>, session: Option<&str>) {
        let mut event = json!({"type": "session.message.content.updated",
            "data": {"content": "x".repeat(thalamus_holder::process::EVENT_BYTES)}});
        if let Some(session) = session {
            event["data"]["sessionID"] = json!(session);
        }
        let wire = thalamus_holder::process::forwarded_event_for_test(event.to_string());
        let message =
            thalamus_holder::protocol::receive::<_, thalamus_holder::protocol::FromHolder>(
                &mut format!("{wire}\n").as_bytes(),
            )
            .await
            .unwrap()
            .unwrap();
        let thalamus_holder::protocol::FromHolder::CatchUp { session_id, .. } = message else {
            panic!("the oversized event was not replaced by a catch-up");
        };
        driver.seqs.lock().unwrap().insert("ses_a".into(), 5.into());
        driver
            .catch_up(&answering(log_reply(&[], 6)).await, session_id.as_deref())
            .await;
    }

    #[tokio::test]
    async fn oversized_holder_event_wakes_and_invalidates_only_its_session() {
        let driver = catch_up_driver("opencode2-scoped-oversize");
        keep_test_transcripts(&driver).await;
        let queues: Vec<Arc<live::Queue>> = (0..3).map(|_| Arc::default()).collect();
        for (native, queue) in ["ses_a", "ses_b", "ses_c"].into_iter().zip(&queues) {
            driver
                .live
                .lock()
                .unwrap()
                .insert(native.into(), queue.clone());
        }
        let epoch = driver.host.transcripts.lock().await.epoch;
        oversized_holder_catch_up(&driver, Some("ses_a")).await;
        let mut woken: Vec<_> = driver.schedules.lock().unwrap().keys().cloned().collect();
        woken.sort();
        assert_eq!(
            woken,
            ["ses_a"],
            "an identified discarded event woke unrelated sessions"
        );
        let transcripts = driver.host.transcripts.lock().await;
        assert_eq!(transcripts.epoch, epoch);
        assert!(!transcripts.held.contains_key("ses_a"));
        assert!(transcripts.held.contains_key("ses_b"));
        assert!(transcripts.held.contains_key("ses_c"));
        drop(transcripts);
        assert_eq!(driver.seqs.lock().unwrap()["ses_a"].through, 5);
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(1), queues[0].take())
                .await
                .unwrap()
                .is_some()
        );
        for queue in &queues[1..] {
            assert!(
                tokio::time::timeout(std::time::Duration::from_millis(20), queue.take())
                    .await
                    .is_err(),
                "an unrelated live queue received a gap"
            );
        }
    }

    #[tokio::test]
    async fn oversized_holder_event_without_session_recovers_globally() {
        let driver = catch_up_driver("opencode2-global-oversize");
        keep_test_transcripts(&driver).await;
        oversized_holder_catch_up(&driver, None).await;
        let mut woken: Vec<_> = driver.schedules.lock().unwrap().keys().cloned().collect();
        woken.sort();
        assert_eq!(woken, ["ses_a", "ses_b", "ses_c"]);
        let transcripts = driver.host.transcripts.lock().await;
        assert!(transcripts.held.is_empty());
        assert_eq!(transcripts.epoch, 1);
    }

    #[tokio::test]
    async fn global_catch_up_recovers_late_row_ids_without_a_kept_transcript() {
        let driver = catch_up_driver("opencode2-uncached-global-log");
        driver.seqs.lock().unwrap().insert("ses_a".into(), 5.into());
        let delivered = json!({"type": "session.inbox.delivered",
            "durable": {"aggregateID": "ses_a", "seq": 6, "version": 1},
            "data": {"sessionID": "ses_a", "messageID": "msg_late"}});
        driver
            .catch_up(&answering(log_reply(&[delivered], 6)).await, None)
            .await;
        assert!(driver.host.transcripts.lock().await.held.is_empty());
        assert!(
            driver
                .named_rows
                .lock()
                .unwrap()
                .get("ses_a")
                .is_some_and(|rows| rows.contains("msg_late")),
            "the next pass needs the log's row id to look behind the newest indexed row"
        );
    }

    #[tokio::test]
    async fn a_scoped_catch_up_rereads_logged_rewrites_and_drops_unreadable_transcripts() {
        let rewrite = json!({"type": "session.message.content.updated",
            "durable": {"aggregateID": "ses_a", "seq": 6, "version": 1},
            "data": {"sessionID": "ses_a", "messageID": "msg_1", "content": []}});
        for (reply, known, kept, rewritten) in [
            (log_reply(&[], 5), true, true, false),
            (log_reply(&[rewrite], 6), true, true, true),
            (log_reply(&[], 6), true, false, false),
            ("HTTP/1.1 500 Internal Server Error\r\ncontent-length: 0\r\nconnection: close\r\n\r\n".into(), true, false, false),
            (log_reply(&[], 5), false, false, false),
        ] {
            let driver = catch_up_driver("opencode2-scoped-log");
            keep_test_transcripts(&driver).await;
            if known {
                driver.seqs.lock().unwrap().insert("ses_a".into(), 5.into());
            }
            driver.catch_up(&answering(reply).await, Some("ses_a")).await;
            let transcripts = driver.host.transcripts.lock().await;
            assert_eq!(transcripts.epoch, 0);
            assert_eq!(transcripts.held.contains_key("ses_a"), kept);
            assert!(transcripts.held.contains_key("ses_b"));
            assert!(transcripts.held.contains_key("ses_c"));
            assert_eq!(driver.rewritten.lock().unwrap().get("ses_a").is_some_and(|ids| ids.contains("msg_1")), rewritten);
        }
    }

    #[tokio::test]
    async fn a_sequence_jump_does_not_skip_a_missing_rewrite_on_reconnect() {
        let driver = catch_up_driver("opencode2-missed-rewrite");
        keep_test_transcripts(&driver).await;
        driver.seqs.lock().unwrap().insert("ses_a".into(), 5.into());
        let rewrite = json!({"type": "session.message.content.updated",
            "durable": {"aggregateID": "ses_a", "seq": 6, "version": 1},
            "data": {"sessionID": "ses_a", "messageID": "msg_1"}});
        let later = json!({"type": "session.usage.updated",
            "durable": {"aggregateID": "ses_a", "seq": 7, "version": 1},
            "data": {"sessionID": "ses_a"}});
        driver.event("ses_a", &later);
        assert_eq!(
            driver.seqs.lock().unwrap()["ses_a"].through,
            5,
            "a later event skipped the missing rewrite"
        );
        let client = answering(log_reply(&[rewrite, later], 7)).await;
        assert!(driver.reconcile(&client, "ses_a").await);
        assert!(driver.rewritten.lock().unwrap()["ses_a"].contains("msg_1"));
        assert_eq!(driver.seqs.lock().unwrap()["ses_a"].through, 7);
    }

    #[tokio::test]
    async fn scoped_invalidation_waits_for_an_in_flight_transcript_read() {
        let driver = catch_up_driver("opencode2-scoped-in-flight");
        let reading = driver.host.transcripts.lock().await.reading("ses_a");
        let guard = reading.lock().await;
        let host = driver.host.clone();
        let mut invalidating = tokio::spawn(async move { host.events_missed("ses_a").await });
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(20), &mut invalidating)
                .await
                .is_err()
        );
        keep_test_transcripts(&driver).await;
        drop(guard);
        invalidating.await.unwrap();
        let transcripts = driver.host.transcripts.lock().await;
        assert!(!transcripts.held.contains_key("ses_a"));
        assert!(transcripts.held.contains_key("ses_b"));
        assert_eq!(transcripts.epoch, 0);
    }

    /// When the event stream connects again, a session's kept transcript stays only when
    /// its log, read from the newest sequence the stream delivered, lists every event
    /// through the sequence it was read to; a message such an event rewrote waits for the
    /// next pass. A log with an event left out, a log that can't be read, or a session
    /// whose sequence the stream never delivered drops the transcript.
    #[tokio::test]
    async fn a_kept_transcript_outlives_a_reconnect_only_when_its_log_accounts_for_the_gap() {
        let root = crate::tests::scratch::scratch("opencode2-driver-reconnect-log");
        let (_store, ledger) = crate::tests::open(&root.join("store.db"));
        let host = Arc::new(Opencode2Host::new(
            ledger,
            super::super::Config {
                fork_tools: false,
                worker_server: false,
                drain_max_minutes: crate::config::default_drain_max_minutes(),
                executable: root.join("opencode"),
                plugin: root.join("plugin"),
                loader: None,
                providers: json!({}),
                hosts: Default::default(),
            },
            &root,
        ));
        let driver = Driver::start(host.clone(), Weak::new());
        for native in ["ses_a", "ses_b"] {
            host.attach_session(
                native,
                super::super::Attached {
                    session: super::super::SessionId(native.into()),
                    reference: native.into(),
                    directory: root.display().to_string(),
                },
                false,
            );
        }
        let rewrite = json!({"type": "session.message.content.updated",
            "durable": {"aggregateID": "ses_a", "seq": 6, "version": 1},
            "data": {"sessionID": "ses_a", "messageID": "msg_1", "content": []}});
        let failed =
            "HTTP/1.1 500 Internal Server Error\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
                .to_owned();
        for (label, reply, kept, rewritten) in [
            ("nothing missed", log_reply(&[], 5), true, false),
            (
                "a listed rewrite",
                log_reply(std::slice::from_ref(&rewrite), 6),
                true,
                true,
            ),
            ("an event left out", log_reply(&[], 6), false, false),
            (
                "a log that ends early",
                log_reply(&[rewrite], 7),
                false,
                false,
            ),
            ("a log that can't be read", failed, false, false),
        ] {
            for native in ["ses_a", "ses_b"] {
                let rows = (0..3).map(|n| json!({"id": format!("msg_{n}")})).collect();
                host.transcripts
                    .lock()
                    .await
                    .keep(native, super::super::Held::new(rows, false, None));
                let epoch = host.transcripts.lock().await.epoch;
                host.transcripts
                    .lock()
                    .await
                    .held
                    .get_mut(native)
                    .unwrap()
                    .0
                    .epoch = epoch;
            }
            // The stream delivered `ses_a`'s events through sequence 5, none of `ses_b`'s.
            driver.seqs.lock().unwrap().insert("ses_a".into(), 5.into());
            driver.rewritten.lock().unwrap().clear();
            driver.catch_up(&answering(reply).await, None).await;
            let transcripts = host.transcripts.lock().await;
            assert_eq!(transcripts.held.contains_key("ses_a"), kept, "{label}");
            assert!(!transcripts.held.contains_key("ses_b"), "{label}");
            drop(transcripts);
            assert_eq!(
                driver
                    .rewritten
                    .lock()
                    .unwrap()
                    .get("ses_a")
                    .is_some_and(|mids| mids.contains("msg_1")),
                rewritten,
                "{label}"
            );
        }
    }
}
