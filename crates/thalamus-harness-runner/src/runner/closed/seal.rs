//! The job that copies a chat's closed messages into sealed files.
//!
//! A chat's messages before its applied cut are never sent to a model again. This job writes
//! them, up to the chat's border ([`Runner::closed_border`]), once into the chat's part
//! ([`super::files`]), reads each one back and compares it with what the harness holds. Only then does the part count as reaching that message
//! (`store::closed_parts`). The chat itself reads its harness as before; a change of harness
//! relies on the part.
//!
//! One chat is sealed at a time, outside its session lock, so neither a turn nor a request
//! waits for the job. It rests longer than it works ([`REST`]) and doesn't start a page while
//! the chat runs a turn. A turn can take hours, so chats that rest are sealed before those that
//! run one. A chat whose change of harness was asked for goes first and doesn't rest.
//!
//! What the files hold beyond the recorded end was left by a stop in between. It is compared
//! like the rest, never trusted.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, Weak};
use std::time::{Duration, Instant};

use thalamus_harness_archive::{
    normalize, part_address, ArchiveError, ClosedMessage, SealedPart, SealedThrough, Writer,
};

#[cfg(test)]
pub(in crate::runner) mod tests;
#[cfg(test)]
mod translated_tests;

use super::files::{blocking, part_name, ClosedFiles};
use super::{closed_message_digest, message_size, ClosedBase, ClosedHistory};
use crate::agent_data::parts::hold::Turn;
use crate::runner::store::closed_parts::ClosedPart;
use crate::runner::{Refusal, Runner};
use cortexkit_role_llm_runner::errors::sealed_part_reasons as reasons;
use cortexkit_role_llm_runner::sealed::SealBlocked;

/// How many messages one sealed step holds. The files name every message again with each
/// step, and closing a step reads it whole.
const STEP: u64 = 4_096;
/// How many messages are read from the harness at once.
const PAGE: usize = 256;
/// What is written together at most: a whole step, or this many bytes of it. The files name every
/// message again with each write, so a step isn't written in small pieces. Only the active chat's
/// messages are held, so this bounds the memory that the job takes for all chats.
const WRITE_BYTES: usize = 64 << 20;
/// The job works at most this share of the time: one part work, three parts rest. A chat can
/// change its harness within seconds only when its closed messages are sealed, so after an update
/// that sealed none of them the job shouldn't take a day.
const REST: u32 = 3;
const LONGEST_REST: Duration = Duration::from_secs(10);
/// How long the job waits before it looks again whether the chat's turn is over.
const TURN: Duration = Duration::from_secs(2);
/// How long the job waits for the chat's turn to end before it lets go of the chat, when another
/// one rests or replaced files are due for deletion. The messages that it has read but not written yet are read again when it comes back.
const PATIENCE: Duration = Duration::from_secs(10);
/// How long the job waits after a failure that can pass, and while the key can't be read.
const RETRY: Duration = Duration::from_secs(300);
/// After this many failures in a row that can pass, a change of harness stops waiting.
const TRIES: u32 = 3;
/// How often the job looks for files that newer ones replaced long enough ago.
const COLLECT: Duration = Duration::from_secs(3600);
/// How long one call for a change of harness waits for the job before it answers how far the
/// job is.
const ASKED: Duration = Duration::from_secs(1);

/// The job's queue, and the chats it gave up on until the next start.
#[derive(Default)]
pub struct Seals {
    queue: Mutex<Queue>,
    /// Woken after each page and at each chat's end.
    pub(crate) progress: tokio::sync::Notify,
    /// Woken when a change of harness waits, also while the job pauses for the key or disk.
    asked: tokio::sync::Notify,
    /// Held while a chat is sealed and while replaced files are deleted. A part has one writer
    /// at a time, and the other would be refused.
    writing: tokio::sync::Mutex<()>,
    /// Replaced files are due for deletion. The job lets go of a chat whose turn it waits for.
    cleaning: AtomicBool,
}

/// How far the job is, in chats.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Progress {
    /// The chats it was asked for since the start.
    pub chats: usize,
    /// Those with messages it still has to seal, or to look at.
    pub waiting: usize,
    /// Those it gave up on until the next start.
    pub refused: usize,
}

/// Why the job gave up on a chat.
#[derive(Clone)]
struct GivenUp {
    /// A contract reason.
    reason: &'static str,
    /// The message that can't be sealed, where it is one.
    message: Option<u64>,
    /// For the log: it can hold what a library said about the chat's content.
    why: String,
}

#[derive(Default)]
struct Queue {
    seen: HashSet<String>,
    waiting: VecDeque<String>,
    active: Option<String>,
    /// The active chat was asked for again: it runs once more.
    again: bool,
    /// Chats whose change of harness waits: first, and without rest.
    hurried: HashSet<String>,
    worker: bool,
    /// The key couldn't be read at the last try. Logged when it changes, not at each try.
    locked: bool,
    /// The chats that can't be sealed. Each is tried again only after a restart.
    refused: HashMap<String, GivenUp>,
    /// How many tries in a row failed for a reason that can pass.
    failed: HashMap<String, u32>,
    /// Chats whose part broke and was started again since the start, so that a chat whose files
    /// break each time isn't written forever. A part started again for an undo isn't counted.
    restarted: HashSet<String>,
}

impl Seals {
    fn queue(&self) -> std::sync::MutexGuard<'_, Queue> {
        self.queue.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Queue `reference`. Answers whether the caller starts the worker.
    fn ask(&self, reference: &str, hurried: bool) -> bool {
        let mut queue = self.queue();
        if queue.refused.contains_key(reference) {
            return false;
        }
        queue.seen.insert(reference.to_owned());
        if hurried {
            queue.hurried.insert(reference.to_owned());
            self.asked.notify_waiters();
        }
        if queue.active.as_deref() == Some(reference) {
            queue.again = true;
        } else {
            let at = queue
                .waiting
                .iter()
                .position(|waiting| waiting == reference);
            match (at, hurried) {
                (Some(_), false) => {}
                (at, true) => {
                    if let Some(at) = at {
                        queue.waiting.remove(at);
                    }
                    queue.waiting.push_front(reference.to_owned());
                }
                (None, false) => queue.waiting.push_back(reference.to_owned()),
            }
        }
        !std::mem::replace(&mut queue.worker, true)
    }

    /// The chats that wait, when none of them has a change of harness waiting.
    fn unhurried(&self) -> Vec<String> {
        let queue = self.queue();
        let hurried = |waiting: &String| queue.hurried.contains(waiting);
        if queue.waiting.iter().any(hurried) {
            return Vec::new();
        }
        queue.waiting.iter().cloned().collect()
    }

    /// Take the next chat: `resting` if it still waits and no change of harness does, or else the
    /// first.
    fn take(&self, resting: Option<&str>) -> Option<String> {
        let mut queue = self.queue();
        let first_hurries = queue
            .waiting
            .front()
            .is_some_and(|first| queue.hurried.contains(first));
        let at = resting
            .filter(|_| !first_hurries)
            .and_then(|resting| queue.waiting.iter().position(|waiting| waiting == resting))
            .unwrap_or(0);
        queue.active = queue.waiting.remove(at);
        queue.again = false;
        if queue.active.is_none() {
            queue.worker = false;
        }
        queue.active.clone()
    }

    /// The active chat's try is over. A shared blocker stops the worker, not just this chat.
    fn ended(&self, reference: &str, paused: bool) {
        let mut queue = self.queue();
        queue.active = None;
        if paused {
            queue.again = false;
            queue.waiting.push_front(reference.to_owned());
        } else if std::mem::take(&mut queue.again) {
            queue.waiting.push_back(reference.to_owned());
        } else {
            queue.hurried.remove(reference);
        }
    }

    fn hurried(&self, reference: &str) -> bool {
        self.queue().hurried.contains(reference)
    }

    fn so_far(&self) -> Progress {
        let queue = self.queue();
        Progress {
            chats: queue.seen.len(),
            waiting: queue.waiting.len() + usize::from(queue.active.is_some()),
            refused: queue.refused.len(),
        }
    }

    /// Whether another chat's change of harness waits for the job.
    fn other_hurried(&self, reference: &str) -> bool {
        let queue = self.queue();
        queue
            .waiting
            .iter()
            .any(|waiting| waiting != reference && queue.hurried.contains(waiting))
    }

    /// Why `reference` can't be sealed, if the job gave up on it since the start.
    pub fn refused(&self, reference: &str) -> Option<String> {
        self.queue()
            .refused
            .get(reference)
            .map(|given_up| given_up.why.clone())
    }

    /// Why a change of harness shouldn't wait for the job any longer, as a contract reason.
    fn unable(&self, reference: &str) -> Option<&'static str> {
        let queue = self.queue();
        if let Some(given_up) = queue.refused.get(reference) {
            return Some(given_up.reason);
        }
        if queue.locked {
            return Some(reasons::KEY_UNAVAILABLE);
        }
        (queue.failed.get(reference) >= Some(&TRIES)).then_some(reasons::IO)
    }

    /// The key could or couldn't be read. Without it no chat is sealed.
    fn locked(&self, locked: bool) {
        let was = std::mem::replace(&mut self.queue().locked, locked);
        if locked && !was {
            tracing::warn!(target: "closed", retry_in_ms = RETRY.as_millis() as u64,
                "closed messages can't be sealed: the vault gives no key for them");
        } else if was && !locked {
            tracing::info!(target: "closed", "the key for closed messages is there; sealing goes on");
        }
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub fn idle(&self) -> bool {
        !self.queue().worker
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub fn is_locked(&self) -> bool {
        self.queue().locked
    }
}

/// Why sealing a chat stopped before its border.
#[derive(Debug)]
enum Stop {
    /// The chat's history changed meanwhile. The job looks at it again.
    Changed,
    /// Another chat's change of harness waits.
    Yield,
    /// The vault gives no key. No other chat can be sealed either.
    Locked,
    /// The archive disk is too full to create or grow a part.
    LowSpace,
    /// The chat is held for a move, which can end without taking it away.
    Held,
    /// Something that can pass: the harness or the disk.
    Later(String),
    /// Messages were undone after they were sealed. The files are sound, but have to be written
    /// again.
    Undone(String),
    /// The files don't hold what the harness holds, or can't be read.
    Broken(String),
    /// The chat can't be sealed, because of this message where it is one.
    Never(Option<u64>, String),
}

/// What became of a try to start a chat's part again.
enum Restart {
    /// The part and its files are gone: the chat is sealed from its first message.
    Done,
    /// A move needs the part's files as they are. It can end without taking the chat away.
    Held,
    /// Something else relies on the part, it was started again before, or its files can't go.
    Refused,
}

impl From<Refusal> for Stop {
    fn from(refusal: Refusal) -> Self {
        match refusal.code.as_ref() {
            "history_changed" => Self::Changed,
            // The harness's own copy of a message can't be read or placed.
            "closed_message_unavailable" => {
                let detail = refusal.detail.unwrap_or_default();
                let why = format!("message {}: {}", detail["ordinal"], refusal.message);
                Self::Never(detail["ordinal"].as_u64(), why)
            }
            _ => Self::Later(refusal.message),
        }
    }
}

impl From<ArchiveError> for Stop {
    fn from(error: ArchiveError) -> Self {
        match error {
            ArchiveError::KeyUnavailable => Self::Locked,
            ArchiveError::Fenced | ArchiveError::Io(_) => Self::Later(error.to_string()),
            ArchiveError::Unreadable(_) | ArchiveError::Part(_) => Self::Broken(error.to_string()),
            ArchiveError::Unsupported { ordinal, .. } => {
                Self::Never(Some(ordinal), error.to_string())
            }
        }
    }
}

/// What a chat's sealed messages allow a change of harness to do now.
#[derive(Clone, Debug, PartialEq)]
pub(in crate::runner) enum ForMove {
    /// Everything up to the border is sealed and compared.
    Sealed(SealedThrough),
    /// Messages after `done` up to number `total` still have to be sealed.
    Behind { done: u64, total: u64 },
    /// Nothing of the chat is closed yet: it moves whole.
    Nothing,
    /// A page still needs to be written, or the whole chat would have to be copied, and only
    /// `free` bytes are left.
    LowSpace { free: u64 },
    /// The messages can't be sealed, for this contract reason.
    Unable(&'static str),
}

#[derive(Clone, Copy, PartialEq)]
enum Blocked {
    Key,
    Disk,
}

async fn worker(runner: Weak<Runner>) {
    loop {
        // The runner is let go between chats, so that the job never keeps it alive.
        let Some(current) = runner.upgrade() else {
            return;
        };
        let resting = current.resting_chat();
        let Some(reference) = current.seals.take(resting.as_deref()) else {
            return;
        };
        let blocked = {
            let _writing = current.seals.writing.lock().await;
            current.seal_chat(&reference).await
        };
        current.seals.ended(&reference, blocked.is_some());
        if blocked != Some(Blocked::Disk) {
            current.seals.locked(blocked == Some(Blocked::Key));
        }
        current.seals.progress.notify_waiters();
        drop(current);
        if blocked.is_some() && !pause(&runner).await {
            return;
        }
    }
}

/// Wait before trying a shared blocker again. `false` when the runner is gone.
async fn pause(runner: &Weak<Runner>) -> bool {
    let until = tokio::time::Instant::now() + RETRY;
    while tokio::time::Instant::now() < until {
        let Some(current) = runner.upgrade() else {
            return false;
        };
        // Short waits, so that a runner that is let go isn't held for the whole pause.
        if tokio::time::timeout(TURN, current.seals.asked.notified())
            .await
            .is_ok()
        {
            return true;
        }
    }
    true
}

/// Delete replaced files once an hour, for as long as the runner lives.
async fn collector(runner: Weak<Runner>) {
    while let Some(current) = runner.upgrade() {
        current.collect_replaced(crate::now().0).await;
        drop(current);
        tokio::time::sleep(COLLECT).await;
    }
}

impl Runner {
    /// Delete the files of every part that newer ones replaced long enough ago. A chat that is
    /// idle or runs in another session doesn't open its part again, so its part is found here.
    pub(super) async fn collect_replaced(&self, now: u64) {
        let Some(files) = self.closed_files.get() else {
            return;
        };
        let parts = match self.store.collectable_parts(now) {
            Ok(parts) => parts,
            Err(error) => {
                tracing::warn!(target: "closed", %error, "the sealed files to clean up couldn't be listed");
                return;
            }
        };
        self.seals
            .cleaning
            .store(!parts.is_empty(), Ordering::Relaxed);
        for part in parts {
            let _writing = self.seals.writing.lock().await;
            // The files of a part that a move takes or brings are looked at again after it.
            let Some(_turn) = self.part_turn(&part) else {
                continue;
            };
            let collected = match files.collect(&part, now).await {
                Ok(next) => self
                    .store
                    .collect_part_at(&part, next)
                    .map_err(|error| error.to_string()),
                // The job waits for the key too, and says so.
                Err(ArchiveError::KeyUnavailable) => break,
                Err(error) => Err(error.to_string()),
            };
            if let Err(error) = collected {
                tracing::warn!(target: "closed", part, %error, "the replaced files of a chat's sealed messages stay for now");
            }
        }
        self.seals.cleaning.store(false, Ordering::Relaxed);
    }

    /// Why the job gave up on `reference`, for a test's failure message.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn why_unsealed(&self, reference: &str) -> Option<String> {
        self.seals.refused(reference)
    }

    /// Keep closed messages in `files`. Without this call the runner seals nothing.
    pub fn set_closed_files(&self, files: ClosedFiles) {
        let _ = self.closed_files.set(files);
    }

    pub(crate) fn closed_files(&self) -> Option<&ClosedFiles> {
        self.closed_files.get()
    }

    /// How far the job is. `None` when no messages are sealed here.
    pub fn sealing_so_far(&self) -> Option<Progress> {
        self.closed_files().map(|_| self.seals.so_far())
    }

    pub fn sealed_history_space_warning(&self) -> Option<&'static str> {
        let files = self.closed_files()?;
        files.space_warning()?;
        let _ = files.lacks_space(false);
        files.space_warning()
    }

    /// Queue every chat that can have closed messages, the one used last first: what a start
    /// does.
    pub(crate) fn start_sealing(&self) {
        if self.closed_files.get().is_none() {
            return;
        }
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(collector(self.self_ref.clone()));
            let runner = self.self_ref.clone();
            runtime.spawn(async move {
                if let Some(runner) = runner.upgrade() {
                    runner.sweep_arriving().await;
                }
            });
        }
        match self.store.sealing_sessions() {
            Ok(sessions) => {
                for reference in sessions {
                    self.queue_sealing(&reference, false);
                }
            }
            Err(error) => {
                tracing::warn!(target: "closed", %error, "the chats to seal couldn't be listed; each is sealed when its next view applies");
            }
        }
    }

    /// The right to change the files of part `name`. `None` while a move to or from another
    /// computer needs them as they are.
    pub(in crate::runner) fn part_turn(&self, name: &str) -> Option<Turn> {
        let address = part_address(&part_name(name)).ok()?;
        self.store.cuts.parts.enter(&address)
    }

    /// Seal `reference` up to its border, soon. `hurried` is for a change of harness that waits
    /// for it.
    pub(crate) fn queue_sealing(&self, reference: &str, hurried: bool) {
        if self.closed_files.get().is_none() || !self.seals.ask(reference, hurried) {
            return;
        }
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                runtime.spawn(worker(self.self_ref.clone()));
            }
            Err(_) => self.seals.queue().worker = false,
        }
    }

    /// Seal one chat, and say whether to pause the whole queue before trying again.
    async fn seal_chat(&self, reference: &str) -> Option<Blocked> {
        for _ in 0..3 {
            let stop = match self.seal_to_border(reference).await {
                Ok(()) => {
                    self.seals.queue().failed.remove(reference);
                    return None;
                }
                Err(stop) => stop,
            };
            let undone = matches!(stop, Stop::Undone(_));
            match stop {
                Stop::Locked => return Some(Blocked::Key),
                Stop::LowSpace => return Some(Blocked::Disk),
                Stop::Changed => {}
                Stop::Yield => {
                    self.queue_sealing(reference, false);
                    return None;
                }
                Stop::Held => {
                    self.seal_later(reference);
                    return None;
                }
                Stop::Later(why) => {
                    *self
                        .seals
                        .queue()
                        .failed
                        .entry(reference.to_owned())
                        .or_default() += 1;
                    tracing::warn!(target: "closed", session = reference, %why,
                        retry_in_ms = RETRY.as_millis() as u64,
                        "a chat's closed messages couldn't be sealed now");
                    self.seal_later(reference);
                    return None;
                }
                Stop::Undone(why) | Stop::Broken(why) => {
                    match self.restart_part(reference, &why, undone).await {
                        Restart::Done => {}
                        Restart::Held => {
                            self.seal_later(reference);
                            return None;
                        }
                        Restart::Refused => {
                            self.stop_sealing(reference, reasons::DAMAGED, None, why);
                            return None;
                        }
                    }
                }
                Stop::Never(message, why) => {
                    self.stop_sealing(reference, reasons::UNSUPPORTED, message, why);
                    return None;
                }
            }
        }
        // The chat keeps changing. Its next view asks again.
        None
    }

    fn seal_later(&self, reference: &str) {
        let runner = self.self_ref.clone();
        let reference = reference.to_owned();
        tokio::spawn(async move {
            tokio::time::sleep(RETRY).await;
            if let Some(runner) = runner.upgrade() {
                runner.queue_sealing(&reference, false);
            }
        });
    }

    fn stop_sealing(
        &self,
        reference: &str,
        reason: &'static str,
        message: Option<u64>,
        why: String,
    ) {
        tracing::warn!(target: "closed", session = reference, %why,
            "a chat's closed messages can't be sealed; the chat goes on without");
        let given_up = GivenUp {
            reason,
            message,
            why,
        };
        self.seals
            .queue()
            .refused
            .insert(reference.to_owned(), given_up);
    }

    /// What `session.head` says when a change of harness would be refused now because the chat
    /// can't be sealed, and time alone doesn't change that (llm-runner `sealed_history.blocked`).
    /// `None` promises nothing: nobody may have looked yet.
    pub(in crate::runner) async fn seal_blocked(&self, reference: &str) -> Option<SealBlocked> {
        let given_up = self.seals.queue().refused.get(reference).cloned();
        let damaged = || {
            let closed = self.store.read(reference, |tx| tx.closed_session());
            matches!(closed, Ok(Some(closed)) if closed.part.damaged.is_some())
        };
        // Any other chat would have to be looked through to tell.
        if given_up.is_none() && !damaged() {
            return None;
        }
        let (reason, message) = match self.sealed_now(reference).await.ok()? {
            // The chat can have changed since, so that what is sealed is enough.
            ForMove::Behind { .. } => {
                let given_up = given_up?;
                (given_up.reason, given_up.message)
            }
            ForMove::Unable(reason) => (reason, None),
            ForMove::Sealed(_) | ForMove::Nothing | ForMove::LowSpace { .. } => return None,
        };
        let about = match message {
            Some(message) => format!("message {message} can't be sealed"),
            None => "the chat's sealed messages can't be used".to_owned(),
        };
        let message = format!("{about}; the log of Third-Party Harnesses says why");
        Some(SealBlocked::new(reason).with_message(message))
    }

    /// Delete the chat's part and forget it, so that the next try starts at the first message.
    /// After an undo (`undone`) it can be done as often as needed, after broken files only once.
    async fn restart_part(&self, reference: &str, why: &str, undone: bool) -> Restart {
        let Some(files) = self.closed_files.get() else {
            return Restart::Refused;
        };
        let closed = match self.store.read(reference, |tx| tx.closed_session()) {
            Ok(Some(closed)) => closed,
            _ => return Restart::Refused,
        };
        let name = closed.part.part.clone();
        let again = !undone && self.seals.queue().restarted.contains(reference);
        if again || closed.spans() || closed.undo_floor > 0 {
            let now = crate::now().0;
            let marked = self
                .store
                .write(reference, |tx| tx.damage_closed_part(&name, why, now));
            if let Err(error) = marked {
                tracing::warn!(target: "closed", session = reference, %error, "a damaged part couldn't be marked");
            }
            return Restart::Refused;
        }
        let Some(_turn) = self.part_turn(&name) else {
            return Restart::Held;
        };
        if !matches!(
            self.store
                .read(reference, |tx| tx.closed_part_is_only_ours(&closed.part)),
            Ok(true)
        ) {
            return Restart::Held;
        }
        if !undone {
            self.seals.queue().restarted.insert(reference.to_owned());
        }
        tracing::warn!(target: "closed", session = reference, part = name, %why,
            "a chat's sealed files are written again from the start");
        if let Err(error) = files.remove(&name).await {
            tracing::warn!(target: "closed", session = reference, %error, "a part's files couldn't be deleted");
            return Restart::Refused;
        }
        match self.store.write(reference, |tx| tx.drop_closed_part(&name)) {
            Ok(()) => Restart::Done,
            Err(_) => Restart::Refused,
        }
    }

    /// Seal the chat's messages up to its border.
    async fn seal_to_border(&self, reference: &str) -> Result<(), Stop> {
        let Some(files) = self.closed_files.get() else {
            return Ok(());
        };
        let sealed = self.session(reference)?.is_some_and(|session| {
            session.compaction.is_some() && crate::agent_streams::is_agent_head(&session)
        });
        if !sealed || self.has_left(reference) {
            return Ok(());
        }
        // The store takes no write of a chat that is held for a move, so what is sealed now
        // couldn't be recorded. The files would run ahead of the record, and the chat's next
        // session goes on writing them from there.
        if self.store.cuts.gate.check(reference).is_err() {
            return Err(Stop::Held);
        }
        let Some(cut) = self.closed_cut(reference)? else {
            return Ok(());
        };
        let history = self.closed_history(reference).await?;
        // At or before the border of the last change of harness everything is another session's.
        let border = self.group_before(&history, cut).await?;
        let Some(border) = border.filter(|border| *border >= history.first) else {
            return Ok(());
        };
        let Some(mut part) = self.closed_part(reference)? else {
            return Ok(());
        };
        let end = |part: &ClosedPart| {
            part.through()
                .map_or(part.first, |through| through.ordinal + 1)
        };
        // The last message before the session's own is another session's, which compared it.
        if let Some(through) = part
            .through()
            .filter(|through| through.ordinal + 1 != history.first)
        {
            let there = history.mids(self, through.ordinal, through.ordinal)?;
            if there.is_none_or(|mids| mids[0] != through.mid) {
                return Err(Stop::Undone(format!(
                    "message {} was undone after it was sealed",
                    through.ordinal
                )));
            }
        }
        if let Some(sealed) = &part.reference {
            if self.positional_archive(&history, sealed).await? {
                return Err(Stop::Broken(
                    "the old archive numbered a translated prefix by position".into(),
                ));
            }
        }
        if end(&part) > border {
            return Ok(());
        }
        let started = Instant::now();
        let from = end(&part);
        // Taken before the writer, so that a move finds the files at rest once it is given back.
        let turn = self.part_turn(&part.part).ok_or(Stop::Held)?;
        files.writing_key().await?;
        self.require_space(reference)?;
        let mut writer = files
            .writer(&part.part, part.first, part.tag_before)
            .await?;
        while end(&part) <= border {
            self.require_space(reference)?;
            let from = end(&part);
            let mut digests = HashMap::new();
            // Files that already reach further were sealed before a stop, and only have to be
            // compared. An interrupted step is finished with the messages it was started for.
            if writer.pending_step().is_some() || writer.next_ordinal() == from {
                let (first, last) = match writer.pending_step() {
                    Some((first, count)) => (first, first + count as u64 - 1),
                    None => (from, self.step_end(&history, from, border).await?),
                };
                writer = self
                    .write_step(&turn, &history, writer, (first, last), &mut digests)
                    .await?;
            }
            go_on(&turn)?;
            if writer.pending_step().is_some() {
                self.require_space(reference)?;
            }
            let (kept, sealed) = blocking(move || async move {
                let sealed = match writer.pending_step() {
                    Some(_) => writer.seal(crate::now().0).await?,
                    None => writer.sealed().await?,
                };
                Ok((writer, sealed))
            })
            .await?;
            writer = kept;
            self.compare(&turn, files, &history, (&sealed, from), digests)
                .await?;
            history.current(self)?;
            let moved = self
                .store
                .write(reference, |tx| {
                    let from = part.reference.as_ref();
                    tx.move_closed_through(&part.part, from, &sealed, crate::now().0)
                })
                .map_err(|e| Stop::Later(e.to_string()))?;
            if moved.is_err() {
                return Err(Stop::Changed);
            }
            part.reference = Some(sealed);
        }
        tracing::info!(target: "closed", session = reference, from, through = end(&part) - 1,
            elapsed_ms = started.elapsed().as_millis() as u64,
            "a chat's closed messages are sealed and compared");
        Ok(())
    }

    /// Where a change of harness would divide the chat now: the last message that can stay
    /// behind in sealed files. The message at the applied cut has to go along, because the
    /// marker, the view and every read look the cut up among the messages in use. A call and
    /// its results stay together. Never before the border of the last change of harness.
    /// `None` when no message can stay behind.
    #[cfg(test)]
    pub(in crate::runner) async fn closed_border(
        &self,
        reference: &str,
    ) -> Result<Option<u64>, Refusal> {
        Ok(self.border_and_history(reference).await?.0)
    }

    async fn border_and_history(
        &self,
        reference: &str,
    ) -> Result<(Option<u64>, Option<ClosedHistory>), Refusal> {
        let border: Result<_, Stop> = async {
            let Some(cut) = self.closed_cut(reference)? else {
                let before = self.messages_before(reference)?;
                return Ok(((before > 0).then_some(before), None));
            };
            let history = self.closed_history(reference).await?;
            Ok((self.group_before(&history, cut).await?, Some(history)))
        }
        .await;
        border.map_err(|stop| {
            Refusal::transient(&format!("the chat's border can't be found: {stop:?}"))
        })
    }

    /// What `reference`'s sealed messages allow a change of harness to do now. While something
    /// is left to seal, the job is asked to do it first, and gets a moment for it. The caller
    /// holds no lock of the session: the job reads it.
    pub(in crate::runner) async fn sealed_for_move(
        &self,
        reference: &str,
    ) -> Result<ForMove, Refusal> {
        let Some(files) = self.closed_files.get() else {
            return Ok(ForMove::Unable(reasons::UNSUPPORTED));
        };
        let state = self.sealed_now(reference).await?;
        let out_of_space = |state: &ForMove| -> Result<Option<ForMove>, Refusal> {
            if !matches!(state, ForMove::Behind { .. }) {
                return Ok(None);
            }
            files
                .lacks_space(true)
                .map(|free| free.map(|free| ForMove::LowSpace { free }))
                .map_err(|why| Refusal::transient(&why.to_string()))
        };
        if let Some(low) = out_of_space(&state)? {
            return Ok(low);
        }
        if !matches!(state, ForMove::Behind { .. }) {
            return Ok(state);
        }
        // A chat that was given up isn't tried again.
        if self.seals.refused(reference).is_none() {
            let progress = self.seals.progress.notified();
            tokio::pin!(progress);
            progress.as_mut().enable();
            self.queue_sealing(reference, true);
            let _ = tokio::time::timeout(ASKED, progress).await;
        }
        let state = self.sealed_now(reference).await?;
        if let Some(low) = out_of_space(&state)? {
            return Ok(low);
        }
        Ok(match (self.seals.unable(reference), state) {
            (Some(reason), ForMove::Behind { .. }) => ForMove::Unable(reason),
            (_, state) => state,
        })
    }

    async fn sealed_now(&self, reference: &str) -> Result<ForMove, Refusal> {
        let closed = self.store.read(reference, |tx| tx.closed_session())?;
        let (border, history) = self.border_and_history(reference).await?;
        let Some(border) = border else {
            // Messages that were sealed once, or that a view cuts off, can't move as if they had
            // never been closed.
            let once = closed.as_ref().is_some_and(|closed| {
                closed.part.reference.is_some()
                    || !closed.earlier.is_empty()
                    || !closed.given.is_empty()
            });
            return Ok(if once || self.cuts_off(reference)? {
                ForMove::Unable(reasons::UNSUPPORTED)
            } else {
                ForMove::Nothing
            });
        };
        let part = closed.as_ref().map(|closed| &closed.part);
        if part.is_some_and(|part| part.damaged.is_some()) {
            return Ok(ForMove::Unable(reasons::DAMAGED));
        }
        // A freeze can arrive before the first background pass after upgrade.
        // Never hand the destination a part written with the old positional tags.
        if let (Some(history), Some(sealed)) =
            (history, part.and_then(|part| part.reference.as_ref()))
        {
            if history.unknown.is_some() && sealed.through.ordinal == border {
                match self.positional_archive(&history, sealed).await {
                    Ok(true) => {
                        return Ok(ForMove::Behind {
                            done: 0,
                            total: border,
                        })
                    }
                    Ok(false) => (),
                    Err(_) => return Ok(ForMove::Unable(reasons::UNSUPPORTED)),
                }
            }
        }
        // A chat that came from another module has its older messages in that module's parts.
        let earlier = closed.as_ref().and_then(|closed| closed.earlier.last());
        let through = part
            .and_then(ClosedPart::through)
            .or(earlier.map(|part| &part.through));
        Ok(match through {
            Some(through) if through.ordinal == border => ForMove::Sealed(through.clone()),
            // The cut moved back behind sealed messages. The next session would have to write
            // these numbers again, which the files don't allow yet.
            Some(through) if through.ordinal > border => ForMove::Unable(reasons::UNSUPPORTED),
            through => ForMove::Behind {
                done: through.map_or(0, |through| through.ordinal),
                total: border,
            },
        })
    }

    /// Before conversion adopted unknown stretches, a background copy could
    /// already have been made from positional tags. Look at the first numbered
    /// row only; its representation identifies which rule wrote the part.
    async fn positional_archive(
        &self,
        history: &ClosedHistory,
        part: &SealedPart,
    ) -> Result<bool, Stop> {
        let Some(unknown) = history.unknown else {
            return Ok(false);
        };
        let Some(from) = (unknown.from..=unknown.cut).find_map(|at| history.line.indexed(at))
        else {
            return Ok(false);
        };
        let indexed = self
            .store
            .read(&history.reference, |tx| tx.lowest_numbered_from(from))
            .map_err(|why| Stop::Later(why.to_string()))?;
        let Some(first) = indexed
            .and_then(|(at, _)| history.line.mapped(at))
            .filter(|&at| unknown.holds(at) && at <= part.through.ordinal)
        else {
            return Ok(false);
        };
        let files = self.closed_files.get().ok_or(Stop::Changed)?;
        let reader = files.reader(part).await?;
        let stored = blocking(move || async move { reader.rows(first, 1).await }).await?;
        let row = stored.first().ok_or(Stop::Changed)?;
        Ok(!row.closed.entry.numbers_unknown)
    }

    /// Usually the message before the one that starts the tool turn of `at`.
    async fn group_before(&self, history: &ClosedHistory, at: u64) -> Result<Option<u64>, Stop> {
        // The last unknown message cannot travel in the active tail. Leave it
        // in the part only if a message remains and no result is separated.
        if history.lost_through(at) && at < history.last {
            let next = self
                .closed_page(history, at + 1, 1, usize::MAX, None)
                .await?;
            if next
                .messages
                .first()
                .is_some_and(|row| row.results.is_empty())
            {
                return Ok(Some(at));
            }
            return Err(Stop::Never(
                Some(at),
                "the end of an unknown stretch splits a tool call".into(),
            ));
        }
        let mut start = at;
        while start > history.first {
            let page = self
                .closed_page(history, start, 1, usize::MAX, None)
                .await?;
            let carries = page.messages.first().map(|found| !found.results.is_empty());
            match carries {
                Some(true) => start -= 1,
                Some(false) if history.unknown.is_some_and(|unknown| unknown.holds(start)) => {
                    return Err(Stop::Never(
                        Some(start),
                        "the cut leaves an unknown stretch in use".into(),
                    ));
                }
                Some(false) => return Ok(Some(start - 1)),
                None => return Err(Stop::Changed),
            }
        }
        Ok((history.first > 1).then(|| history.first - 1))
    }

    /// Whether the applied view has a cut, or the chat came here behind the cut of a view that
    /// still waits.
    fn cuts_off(&self, reference: &str) -> Result<bool, Refusal> {
        let Some(compaction) = self.compaction() else {
            return Ok(false);
        };
        let views = compaction.sessions.views(reference);
        let views = views.map_err(|error| Refusal::transient(&error))?;
        let applied = views.applied.as_ref();
        Ok(views.moved.is_some()
            || applied.is_some_and(|view| crate::neutral::views::cut_through(view).is_some()))
    }

    /// The message at the cut that the chat's requests are rendered from.
    fn closed_cut(&self, reference: &str) -> Result<Option<u64>, Stop> {
        let Some(compaction) = self.compaction() else {
            return Ok(None);
        };
        let views = compaction.sessions.views(reference).map_err(Stop::Later)?;
        Ok(views
            .base
            .as_ref()
            .filter(|_| views.applied.is_some())
            .map(|base| base.ordinal))
    }

    /// The chat's part, started when it has none. `None` for one that can't be used.
    fn closed_part(&self, reference: &str) -> Result<Option<ClosedPart>, Stop> {
        let later = |error: crate::runner::Error| Stop::Later(error.to_string());
        let known = self
            .store
            .read(reference, |tx| tx.closed_session())
            .map_err(later)?;
        if let Some(closed) = known {
            return Ok(
                Some(closed.part).filter(|part| part.damaged.is_none() && closed.last.is_none())
            );
        }
        // A chat that came from another harness goes on after its border. A part that started
        // at message 1 there would claim messages this session never held.
        let border = self
            .store
            .read(reference, |tx| tx.border())
            .map_err(|error| {
                let why = format!("the chat's recorded border can't be read: {error}");
                Stop::Never(None, why)
            })?;
        let (first, tag_before) =
            border.map_or((1, 0), |border| (border.ordinal + 1, border.tag_checkpoint));
        self.require_space(reference)?;
        let name = format!("part_{}", uuid::Uuid::new_v4().simple());
        self.store
            .write(reference, |tx| {
                tx.start_closed_part(&name, first, tag_before, &[], crate::now().0)
            })
            .map_err(later)?;
        Ok(self
            .store
            .read(reference, |tx| tx.closed_session())
            .map_err(later)?
            .map(|closed| closed.part))
    }

    /// Where a step from message `from` ends: at most [`STEP`] messages on, never past `border`,
    /// and never between a call and its result.
    async fn step_end(&self, history: &ClosedHistory, from: u64, border: u64) -> Result<u64, Stop> {
        let mut last = border.min(from + STEP - 1);
        while last < border {
            let next = self
                .closed_page(history, last + 1, 1, usize::MAX, None)
                .await?;
            if next
                .messages
                .first()
                .is_none_or(|next| next.results.is_empty())
            {
                break;
            }
            last += 1;
        }
        Ok(last)
    }

    /// Write messages `first` to `last`, except those that the interrupted step already holds.
    /// `digests` gets the digest of each one as the harness has it.
    async fn write_step(
        &self,
        turn: &Turn,
        history: &ClosedHistory,
        mut writer: Writer,
        (first, last): (u64, u64),
        digests: &mut HashMap<u64, String>,
    ) -> Result<Writer, Stop> {
        let Some(mids) = history.mids(self, first, last)? else {
            return Err(Stop::Undone(
                "an interrupted step names undone messages".into(),
            ));
        };
        let unfinished = writer.pending_step().is_some();
        writer.begin_step(mids).map_err(|error| {
            if unfinished {
                Stop::Broken(error.to_string())
            } else {
                error.into()
            }
        })?;
        let mut base = None;
        while writer.next_ordinal() <= last {
            let at = writer.next_ordinal();
            let (messages, next) = self
                .read_to(turn, history, (at, last), WRITE_BYTES, base)
                .await?;
            base = next;
            go_on(turn)?;
            self.require_space(&history.reference)?;
            let started = Instant::now();
            let (kept, written) = blocking(move || async move {
                let messages = messages
                    .into_iter()
                    .map(normalize)
                    .collect::<Result<Vec<_>, _>>()?;
                let written: Vec<_> = messages
                    .iter()
                    .filter_map(|message| Some((message.entry.ordinal, digest(message)?)))
                    .collect();
                writer.append_page(messages).await?;
                Ok((writer, written))
            })
            .await?;
            writer = kept;
            digests.extend(written);
            self.seals.progress.notify_waiters();
            self.rest(turn, &history.reference, started.elapsed()).await;
        }
        Ok(writer)
    }

    /// Read messages `at` to `last` in small pages, with a rest after each, until they fill one
    /// write of at most `bytes`. When they don't fit together, they end before a turn that may go
    /// on. The checkpoint for the message after them is answered too.
    async fn read_to(
        &self,
        turn: &Turn,
        history: &ClosedHistory,
        (at, last): (u64, u64),
        bytes: usize,
        mut base: Option<ClosedBase>,
    ) -> Result<(Vec<ClosedMessage>, Option<ClosedBase>), Stop> {
        let reference = &history.reference;
        let mut messages: Vec<ClosedMessage> = Vec::new();
        let mut held = 0;
        let refusal = loop {
            let next = at + messages.len() as u64;
            if next > last {
                return Ok((messages, base));
            }
            self.wait_for_turn(turn, reference).await?;
            let started = Instant::now();
            let room = usize::try_from(last - next + 1).unwrap_or(PAGE).min(PAGE);
            let page = self
                .closed_page(history, next, room, (bytes - held).max(1), base)
                .await;
            let page = match page {
                Ok(page) => page,
                // The next message doesn't fit beside the others. Any other reason comes up again
                // when the next write starts with it.
                Err(refusal)
                    if refusal.code == "closed_message_unavailable" && !messages.is_empty() =>
                {
                    break refusal
                }
                Err(refusal) => return Err(refusal.into()),
            };
            for message in &page.messages {
                held += message_size(message)?;
            }
            messages.extend(page.messages);
            base = page.next;
            self.seals.progress.notify_waiters();
            self.rest(turn, reference, started.elapsed()).await;
        };
        // They can end between a call and its result. The last message that carries no result
        // starts a turn that may go on, so it goes with the next write.
        let open = messages
            .iter()
            .rposition(|message| message.results.is_empty())
            .unwrap_or(0);
        if open == 0 {
            // One turn alone doesn't fit, or can't be read to its end.
            return Err(refusal.into());
        }
        let base = messages[open].tag_base.map(|tag| ClosedBase {
            ordinal: at + open as u64 - 1,
            tag,
        });
        messages.truncate(open);
        Ok((messages, base))
    }

    /// Read messages `from` to the end of `sealed` back and compare each with the harness's.
    async fn compare(
        &self,
        turn: &Turn,
        files: &ClosedFiles,
        history: &ClosedHistory,
        (sealed, from): (&SealedPart, u64),
        mut digests: HashMap<u64, String>,
    ) -> Result<(), Stop> {
        let reader = files.reader(sealed).await?;
        let mut at = from;
        while at <= sealed.through.ordinal {
            go_on(turn)?;
            let started = Instant::now();
            let source = reader.clone();
            let stored = blocking(move || async move { source.page(at, PAGE).await }).await;
            let stored = stored.map_err(|error| match error {
                // The writer read each message back in this form before it wrote it.
                ArchiveError::Unsupported { .. } => Stop::Broken(error.to_string()),
                error => error.into(),
            })?;
            if stored.is_empty() {
                return Err(Stop::Broken(format!(
                    "message {at} is missing in the files"
                )));
            }
            for message in stored {
                let expected = match digests.remove(&at) {
                    Some(digest) => Some(digest),
                    // Written before a stop: the harness is asked again.
                    None => self
                        .closed_page(history, at, 1, usize::MAX, None)
                        .await?
                        .messages
                        .pop()
                        .and_then(|message| digest(&normalize(message).ok()?)),
                };
                let ordinal = message.entry.ordinal;
                if ordinal != at || expected.is_none() || expected != digest(&message) {
                    return Err(Stop::Broken(format!(
                        "message {at} differs from the harness's copy"
                    )));
                }
                at += 1;
            }
            self.rest(turn, &history.reference, started.elapsed()).await;
        }
        Ok(())
    }

    /// Stop when the disk lacks room. A chat whose change of harness waits may use more of it.
    fn require_space(&self, reference: &str) -> Result<(), Stop> {
        let files = self.closed_files.get().ok_or(Stop::Changed)?;
        match files.lacks_space(self.seals.hurried(reference)) {
            Ok(None) => Ok(()),
            Ok(Some(_)) => Err(Stop::LowSpace),
            Err(error) => Err(Stop::Later(error.to_string())),
        }
    }

    /// The first waiting chat that runs no turn.
    fn resting_chat(&self) -> Option<String> {
        let mut waiting = self.seals.unhurried().into_iter();
        waiting.find(|waiting| self.active_run_id(waiting).is_none())
    }

    /// Wait while the chat runs a turn, unless its change of harness waits for the job. After
    /// [`PATIENCE`], another chat that rests and the deletion of replaced files go first.
    async fn wait_for_turn(&self, turn: &Turn, reference: &str) -> Result<(), Stop> {
        go_on(turn)?;
        let since = tokio::time::Instant::now();
        while !self.seals.hurried(reference) {
            if self.seals.other_hurried(reference) {
                return Err(Stop::Yield);
            }
            if self.active_run_id(reference).is_none() {
                break;
            }
            let cleaning = self.seals.cleaning.load(Ordering::Relaxed);
            if since.elapsed() >= PATIENCE && (cleaning || self.resting_chat().is_some()) {
                return Err(Stop::Yield);
            }
            tokio::time::sleep(TURN).await;
            go_on(turn)?;
        }
        Ok(())
    }

    async fn rest(&self, turn: &Turn, reference: &str, worked: Duration) {
        if !self.seals.hurried(reference) {
            let rest = tokio::time::sleep((worked * REST).min(LONGEST_REST));
            tokio::select! {
                () = rest => {}
                () = turn.wanted() => {}
            }
        }
    }
}

/// Stop when a move waits for the part's files. What is written so far stays: the next step
/// goes on from there.
fn go_on(turn: &Turn) -> Result<(), Stop> {
    if turn.is_wanted() {
        Err(Stop::Held)
    } else {
        Ok(())
    }
}

/// The digest of a message in the form that the files store ([`normalize`]).
fn digest(message: &ClosedMessage) -> Option<String> {
    closed_message_digest(message).ok()
}
