//! Intake of a hosted Pi session's entries from Pi's own session file.
//!
//! The module reads Pi's journal without writing to it. In ordinary append-only
//! catch-up it reads after its last cursor. Without a cursor, such as on attach,
//! it checks the newest stored entries again, and branch or edit reconciliation
//! can look further back. The extension's live text deltas are not journal intake.
//!
//! The journal can also change what the runner's history line already holds:
//! - a `context_edit` entry replaces or hides an earlier entry's content (Pi hides a
//!   reply whose stream failed before it retries, for one);
//! - the active path can move to another branch, leaving the line's newest entries.
//!
//! Either way the line is cut back in place to the last entry the journal still serves
//! as the line holds it, and the journal's entries after that one are stored as new
//! ([`crate::runner::host_journal`]). An edit of the newest reply so costs one entry.
use super::*;
use crate::bridge::shim_v4::{Batch, Message, Step};
use crate::runner::host_journal::{LineCutDone, PiPromotionEntries, PiReplay, Standing};
use crate::runner::store::harness_content::ContentLocator;
use cortexkit_role_llm_runner::serializer_profile::{pi_served_body, PiEdit};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use thalamus_harness_pi::content::{Found, Journal, PathBatch};

/// How many of the line's newest entries the first read after an attach reads again from
/// the journal. The module may have stopped between Pi writing an edit and the line
/// taking it, so that read checks the line's newest entries against the journal instead
/// of trusting them.
const RECHECK_ENTRIES: u64 = 32;
/// The most entries, and bytes of entries, one store write takes in: a long catch-up (a
/// session attached with history the line doesn't hold yet) is stored in pieces, so no
/// write holds the store's writer for long.
const WRITE_ENTRIES: usize = 200;
const WRITE_BYTES: usize = 4 << 20;
/// How many ids to compare at a time when looking for a shared fork point.
const FORK_LOOK: usize = 64;

/// One session's journal and the reader's place in it.
pub(super) struct Reader {
    journal: Arc<Mutex<Journal>>,
    #[cfg(all(test, debug_assertions))]
    cost_path: PathBuf,
    turn: Arc<Mutex<JournalTurn>>,
    replay: Mutex<PiReplay>,
    /// The newest journal entry taken in, of any kind. `None` until the first read after
    /// an attach, and again after a read that failed part way: the next read then starts
    /// from the line's own newest entries.
    cursor: Option<String>,
}

/// A session's reader, which one read at a time uses, with the file it reads.
type ReaderRef = Arc<tokio::sync::Mutex<Reader>>;

struct Shared {
    file: PathBuf,
    session: String,
    generation: Option<String>,
    reader: ReaderRef,
    turn: Arc<Mutex<JournalTurn>>,
}

#[derive(Clone, Default)]
struct JournalTurn {
    user: Option<String>,
    stop_reason: Option<String>,
}

impl JournalTurn {
    fn take(&mut self, entry: &Value, edit: Option<&Value>) {
        if entry["type"] != "message" {
            return;
        }
        match entry["message"]["role"].as_str() {
            Some("user") => {
                self.user = id_of(entry).map(str::to_owned);
                self.stop_reason = None;
            }
            Some("assistant") => {
                self.stop_reason = (!edit.is_some_and(|edit| edit["replacement"].is_null()))
                    .then(|| entry["message"]["stopReason"].as_str())
                    .flatten()
                    .map(str::to_owned);
            }
            _ => {}
        }
    }
}

#[derive(Default)]
enum PromotionPlace {
    #[default]
    BeforePrompt,
    BeforeTrigger,
    InTurn,
    PastTurn,
}

impl PromotionPlace {
    fn take(&mut self, mid: &str, expected_trigger: &str, entry: &Value) -> bool {
        if id_of(entry) == Some(mid) {
            *self = Self::BeforeTrigger;
        } else if let Some(trigger) = crate::pi_head::promotion_trigger(entry) {
            *self = if matches!(self, Self::BeforeTrigger) && trigger == expected_trigger {
                Self::InTurn
            } else {
                Self::PastTurn
            };
        } else if entry["type"] == "message"
            && entry["message"]["role"] == "user"
            && matches!(self, Self::BeforeTrigger | Self::InTurn)
        {
            // A later person message must go through the ordinary turn-owner rules.
            *self = Self::PastTurn;
        }
        matches!(self, Self::InTurn) && counted(entry)
    }
}

/// Each attached session's reader, by session reference.
#[derive(Default)]
pub(in crate::pi_head) struct Intake {
    readers: Mutex<BTreeMap<String, Shared>>,
    /// Of each session, the reply whose words came last, by its `live_id`.
    speaking: Mutex<BTreeMap<String, String>>,
    #[cfg(test)]
    pub(super) submit_gate: Mutex<Option<Arc<tokio::sync::Semaphore>>>,
    /// How many store writes took entries in, for the test that a long catch-up is
    /// stored in pieces.
    #[cfg(test)]
    pub(super) writes: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    pub(super) stop_after_write: std::sync::atomic::AtomicUsize,
}

impl Intake {
    pub(in crate::pi_head) async fn tool_position(
        &self,
        reference: &str,
        native: &str,
        key: &str,
        call: &str,
    ) -> Option<crate::runner::host::ToolPosition> {
        let (mid, id) = key
            .strip_prefix(native)?
            .strip_prefix('/')?
            .split_once('/')?;
        if id != call {
            return None;
        }
        let reader = {
            let readers = self.readers.lock().unwrap();
            let shared = readers
                .get(reference)
                .filter(|shared| shared.session == native)?;
            shared.reader.clone()
        };
        let journal = reader.lock().await.journal.clone();
        let mid = mid.to_owned();
        let call = call.to_owned();
        read(&journal, move |journal| {
            Ok(journal
                .entries(&[&mid])?
                .get(&mid)
                .and_then(|row| super::super::structured::tool_position(&mid, &call, &row.entry)))
        })
        .await
        .ok()?
    }

    /// Forget `reference`'s place in its journal: its Pi attached again.
    pub(super) fn forget(&self, reference: &str) {
        self.readers.lock().unwrap().remove(reference);
        self.speaking.lock().unwrap().remove(reference);
    }

    /// Whether `events` hold the first words of a reply. Pi streams a reply's words under its
    /// `live_id`, until the reply is stored.
    pub(super) fn starts_words(&self, reference: &str, events: &Value) -> bool {
        let frames = events["batch"].as_array();
        let newest = frames.into_iter().flatten().rev().find_map(|frame| {
            let words = frame["kind"] == "display";
            words.then(|| frame["event"]["live_id"].as_str()).flatten()
        });
        let Some(newest) = newest else {
            return false;
        };
        let mut speaking = self.speaking.lock().unwrap();
        let before = speaking.insert(reference.to_owned(), newest.to_owned());
        before.as_deref() != Some(newest)
    }

    pub(in crate::pi_head) fn aborted(
        &self,
        reference: &str,
        session: &str,
        generation: &str,
        user: &str,
    ) -> bool {
        let readers = self.readers.lock().unwrap();
        readers.get(reference).is_some_and(|shared| {
            if shared.session != session || shared.generation.as_deref() != Some(generation) {
                return false;
            }
            let turn = shared.turn.lock().unwrap();
            turn.user.as_deref() == Some(user) && turn.stop_reason.as_deref() == Some("aborted")
        })
    }
}

pub(crate) fn counted(entry: &Value) -> bool {
    // The trigger starts Pi's turn over the stored prompt. It is not a second entry
    // of the turn, and neither the transcript nor a render plan should count it.
    crate::pi_head::promotion_trigger(entry).is_none()
        && matches!(
            entry["type"].as_str(),
            Some("message" | "custom_message" | "branch_summary")
        )
}

fn resume_marker(entry: &Value) -> bool {
    entry["type"] == "custom_message" && entry["customType"] == "thalamus_resume"
}

fn abandoned_reply(entry: &Value) -> bool {
    entry["type"] == "message"
        && entry["message"]["role"] == "assistant"
        && entry["message"]["stopReason"] == "aborted"
}

/// A reply that failed before its first word. A step that a spending limit stops ends so: the
/// sign-in plugin sends no request, and Pi stores the refusal as the reply.
fn unsent_reply(entry: &Value) -> bool {
    let message = &entry["message"];
    entry["type"] == "message"
        && message["role"] == "assistant"
        && message["stopReason"] == "error"
        && message["content"].as_array().is_none_or(Vec::is_empty)
}

/// How far a read takes in Pi's journal.
#[derive(Clone, Copy, PartialEq)]
enum Until {
    End,
    /// Without the reply that the journal ends with, if it ends with one.
    NewestReply,
}

/// Take the reply that `batch` ends with off it, with what follows it.
fn leave_newest_reply(batch: &mut PathBatch) {
    let is_reply = |found: &Found| found.entry["message"]["role"] == "assistant";
    let before = |found: &Found| counted(&found.entry) && !is_reply(found);
    let end = batch
        .entries
        .iter()
        .rposition(before)
        .map_or(0, |at| at + 1);
    if batch.entries[end..].iter().any(is_reply) {
        batch.entries.truncate(end);
    }
}

fn id_of(entry: &Value) -> Option<&str> {
    entry["id"].as_str().filter(|id| !id.is_empty())
}

fn last_id(batch: &PathBatch) -> Result<String, &'static str> {
    batch
        .entries
        .last()
        .and_then(|found| id_of(&found.entry))
        .map(str::to_owned)
        .ok_or("invalid_message")
}

fn note_cut(end: &mut Option<u64>, ordinal: u64) {
    *end = Some(end.map_or(ordinal, |end| end.min(ordinal)));
}

/// An entry's id and the body that the runner compares and serves.
pub(crate) fn standing_row(found: &Found) -> Result<(String, Value), &'static str> {
    Ok((
        id_of(&found.entry).ok_or("invalid_message")?.to_owned(),
        served(found)?,
    ))
}

/// The body the runner stores and serves for a journal entry. The private-use character
/// the module puts before a message that starts with `/`, so that Pi doesn't run it as a
/// command, is taken off. When Pi's active path edits the entry (a `context_edit`), the
/// body is the entry as the last such edit leaves it.
fn served(found: &Found) -> Result<Value, &'static str> {
    let mut entry = found.entry.clone();
    crate::pi_head::unmark_entry(&mut entry);
    let edit = match &found.last_edit {
        None => PiEdit::None,
        Some(edit) if edit["replacement"].is_null() => PiEdit::Removed,
        Some(edit) => PiEdit::Replaced(&edit["replacement"]),
    };
    pi_served_body(&entry, edit).map_err(|_| "invalid_message")
}

pub(in crate::pi_head) fn restored_tail(
    record: &crate::runner::SessionRecord,
    file: &Path,
    native: &str,
) -> Result<
    Option<crate::runner::host::StoredMessageIdentity>,
    thalamus_harness::read_surface::ReadError,
> {
    use thalamus_harness::read_surface::ReadError;
    let tail = Journal::new(file, native)
        .newest_in_tail(WRITE_BYTES as u64, |entry| {
            counted(entry)
                && !id_of(entry).is_some_and(|id| record.excluded_message_ids().contains(id))
        })
        .map_err(|error| match error {
            thalamus_harness_pi::content::Error::Io(_) => ReadError::TransportUnavailable,
            _ => ReadError::Unsupported,
        })?;
    tail.map(|found| {
        let (mid, body) = standing_row(&found).map_err(|_| ReadError::Unsupported)?;
        crate::runner::host::stored_message_identity(record, mid, &body)
    })
    .transpose()
}

/// A blocking read of the journal, off the async runtime's threads.
async fn read<T: Send + 'static>(
    journal: &Arc<Mutex<Journal>>,
    read: impl FnOnce(&mut Journal) -> Result<T, thalamus_harness_pi::content::Error> + Send + 'static,
) -> Result<T, &'static str> {
    let journal = journal.clone();
    tokio::task::spawn_blocking(move || {
        read(&mut journal.lock().unwrap_or_else(|p| p.into_inner()))
    })
    .await
    .map_err(|_| "journal_unreadable")?
    .map_err(|error| {
        tracing::warn!(target: "pi_head", %error, "a Pi session's journal could not be read");
        "journal_unreadable"
    })
}

impl Endpoint {
    pub(super) async fn gate_submit_execute(
        &self,
        reference: &str,
        session: &str,
        value: &Value,
    ) -> Result<Option<Value>, &'static str> {
        use crate::pi_head::structured::{self, Order};
        use cortexkit_role_llm_runner::structured_output::SUBMIT_RESULT_TOOL;
        let identity = structured::key(session, value);
        let mid = identity.map(|(_, mid)| mid);
        let Some(run) = self.runner.journal_submit_run(reference, mid)? else {
            return Ok(None);
        };
        let unmatched = || Some(json!({"accepted":false,"reason":"unmatched_call_key"}));
        let Some((key, mid)) = identity else {
            return Ok(unmatched());
        };
        let tool = value["tool"].as_str().ok_or("invalid_request")?;
        if tool == SUBMIT_RESULT_TOOL {
            if let Some(answer) = run.journal_submit_answer(key, &value["args"]) {
                return Ok(Some(answer));
            }
        }
        // Store the reply's assignment before answering a new execute. In particular,
        // a keyed request can't attach a reply from an earlier turn to the live run.
        self.take_in(reference, false).await?;
        let Some(run) = self.runner.journal_submit_run(reference, Some(mid))? else {
            return Ok(unmatched());
        };
        let Some(start) = run.start_message.clone() else {
            return Ok(unmatched());
        };
        let Some((reader, bound_session)) = self.reader(reference)? else {
            return Ok(unmatched());
        };
        if bound_session != session {
            return Ok(unmatched());
        }
        let journal = reader.lock().await.journal.clone();
        let path = read(&journal, move |journal| journal.path_after(Some(&start))).await?;
        let Some(path) = path else {
            return Ok(unmatched());
        };
        let call = value["call_id"].as_str().ok_or("invalid_request")?;
        let order = structured::order(&path, mid, call, tool);
        let skipped = || json!({"accepted":false,"reason":"skipped_after_submit"});
        if matches!(order, Some(Order::Before | Order::After))
            && !self.tools.recorded(reference, value)
        {
            let limits = self
                .runner
                .run_limits(reference)
                .map_err(|_| "shim_unavailable")?;
            if let Some(max) = limits.max_steps {
                if self.runner.pi_tool_at_step_limit(reference, mid, max)? {
                    // Pi sees the whole reply before any call, so a valid submit on
                    // the last step skips even its earlier siblings. An invalid or
                    // missing submit cannot take precedence over the limit.
                    let valid = structured::submit_arguments(&path, mid)
                        .is_some_and(|args| run.journal_submit_is_valid(args));
                    return Ok(Some(if valid {
                        skipped()
                    } else {
                        tool_refused_at_step_limit()
                    }));
                }
            }
        }
        match order {
            Some(Order::After) => Ok(Some(skipped())),
            Some(Order::Before) if self.runner.owns_submit_reply(reference, &run, mid)? => Ok(None),
            Some(Order::Counted(position, args)) if args == &value["args"] => {
                #[cfg(test)]
                {
                    let gate = self.intake.submit_gate.lock().unwrap().clone();
                    if let Some(gate) = gate {
                        gate.acquire()
                            .await
                            .expect("submit test gate stays open")
                            .forget();
                    }
                }
                if let Some(answer) = self.tools.interrupt_tool_answer(reference) {
                    return Ok(Some(answer));
                }
                self.runner
                    .accept_journal_submit(reference, &run.run_id, key, mid, position, args)
                    .await
                    .map(Some)
            }
            _ => Ok(unmatched()),
        }
    }

    /// `reference`'s reader, and the session's id in Pi.
    fn reader(&self, reference: &str) -> Result<Option<(ReaderRef, String)>, &'static str> {
        let record = self
            .runner
            .session(reference)
            .map_err(|_| "shim_unavailable")?
            .ok_or("session_missing")?;
        let Some(ContentLocator::Pi { file, session }) = record.content else {
            return Err("journal_unknown");
        };
        #[cfg(test)]
        crate::runner::store::harness_content::check_history_read(&session)
            .map_err(|_| "journal_read_forbidden")?;
        #[cfg(any(unix, windows))]
        if record
            .launch
            .private_host_paths
            .as_ref()
            .is_some_and(|paths| paths.session_dir.join("session.jsonl") == file)
            && crate::pi_head::on_demand::session_file_missing(&file)
            && self
                .runner
                .pi_took_nothing(reference)
                .map_err(|_| "shim_unavailable")?
        {
            return Ok(None);
        }
        let generation = self
            .host
            .attached
            .lock()
            .unwrap()
            .get(&record.key)
            .filter(|attached| attached.session.0 == session)
            .and_then(|attached| attached.rpc.as_ref().map(|(hash, _)| hash.clone()));
        let mut readers = self.intake.readers.lock().unwrap();
        if let Some(shared) = readers.get(reference) {
            if shared.file == file && shared.session == session && shared.generation == generation {
                return Ok(Some((shared.reader.clone(), session)));
            }
        }
        let turn = Arc::new(Mutex::new(JournalTurn::default()));
        let reader = Arc::new(tokio::sync::Mutex::new(Reader {
            journal: Arc::new(Mutex::new(Journal::new(&file, &session))),
            #[cfg(all(test, debug_assertions))]
            cost_path: file.clone(),
            turn: turn.clone(),
            replay: Mutex::default(),
            cursor: None,
        }));
        readers.insert(
            reference.to_owned(),
            Shared {
                file,
                session: session.clone(),
                generation,
                reader: reader.clone(),
                turn,
            },
        );
        Ok(Some((reader, session)))
    }

    /// Take in what Pi wrote to the session's journal since the last read. `step` says a
    /// model request is about to be rendered: the runner then also records that the
    /// request includes everything up to the newest entry, as each step confirms.
    ///
    /// A session's reads run one at a time. A refusal the store or the session's lock
    /// gives for being busy is retried for a few seconds, since nothing was written.
    ///
    /// Deliveries an earlier module instance handed to this Pi are settled first, from the
    /// journal after the line's newest entry ([`Runner::recover_pi_handoffs`]): once this
    /// read stores the entries a delivery landed as, that evidence is behind the line's
    /// newest entry and a later look would no longer find it. Until they can be settled the
    /// read is refused [`crate::pi_head::RECOVERING`], which the extension waits out.
    pub(crate) async fn take_in(&self, reference: &str, step: bool) -> Result<(), &'static str> {
        self.take_in_for(reference, step, None).await
    }

    /// [`Self::take_in`] before the first words of a reply. A short reply can stand in the journal
    /// by then. It is left for the read after its words, because the runner drops the words of a
    /// reply that is stored.
    pub(super) async fn take_in_before_words(&self, reference: &str) -> Result<(), &'static str> {
        self.take_in_until(reference, false, None, Until::NewestReply)
            .await
    }

    /// [`Self::take_in`] for the model request whose request id is `request`, which its
    /// step confirmation names: a retry of that same request then records nothing again
    /// ([`crate::runner::Runner::batch_read_at`]).
    pub(crate) async fn take_in_for(
        &self,
        reference: &str,
        step: bool,
        request: Option<&str>,
    ) -> Result<(), &'static str> {
        self.take_in_until(reference, step, request, Until::End)
            .await
    }

    async fn take_in_until(
        &self,
        reference: &str,
        step: bool,
        request: Option<&str>,
        until: Until,
    ) -> Result<(), &'static str> {
        use crate::bridge::shim_v4::{SESSION_BUSY, STORE_BUSY};
        self.runner
            .recover_pi_handoffs(&self.host, reference)
            .await
            .map_err(|error| {
                tracing::warn!(target: "pi_head", session = %reference, %error,
                    "the adopted Pi's handoffs could not be reconciled before intake");
                crate::pi_head::RECOVERING
            })?;
        let Some((reader, session)) = self.reader(reference)? else {
            return Ok(());
        };
        let session = session.as_str();
        let mut reader = reader.lock().await;
        let settled_retry = self.host.settled_retry(reference);
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let result = on_heap(|| {
                self.take_in_once(reference, session, step, request, until, &mut reader)
            })
            .await;
            reader
                .journal
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .finish_intake();
            match result {
                Ok(()) => {
                    drop(reader);
                    if settled_retry.is_some_and(|(rpc, generation)| rpc.ingested_retry(generation))
                    {
                        on_heap(|| self.stored_by_pi(reference, false)).await;
                    }
                    return Ok(());
                }
                Err(reason) => {
                    let busy = reason == SESSION_BUSY || reason == STORE_BUSY || reason == "reopen";
                    if !busy || tokio::time::Instant::now() >= deadline {
                        tracing::warn!(target: "pi_head", session = %reference, %reason,
                            "a Pi session's journal could not be taken in");
                        return Err(reason);
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                }
            }
        }
    }

    async fn take_in_once(
        &self,
        reference: &str,
        session: &str,
        step: bool,
        request: Option<&str>,
        until: Until,
        reader: &mut Reader,
    ) -> Result<(), &'static str> {
        // Calls handed out from here on belong to steps this read doesn't show yet.
        let read_at = self.runner.dispatch_mark();
        // The reader's place is given up until this read is done: one that stops part
        // way (refused, or dropped with the request that asked for it) may have stored
        // some of what it read, so the read after it checks the line again.
        let cursor = reader.cursor.take();
        // A first read checks the line's newest entries against the journal again.
        let recheck = cursor.is_none();
        if recheck {
            *reader.turn.lock().unwrap() = JournalTurn::default();
        }
        let mut after = match &cursor {
            Some(cursor) => Some(cursor.clone()),
            None => self.runner.line_entry_back(reference, RECHECK_ENTRIES)?,
        };
        let line_empty = recheck && after.is_none();
        // Where the line is known to agree with the journal: the ordinal after `after`,
        // when `after` is one of the line's own entries.
        let mut agreed_end: Option<u64> = None;
        if recheck {
            if let Some(anchor) = &after {
                agreed_end = self
                    .runner
                    .first_on_line(reference, std::slice::from_ref(anchor))?
                    .map(|(_, ordinal)| ordinal + 1);
            }
        }
        read(&reader.journal, Journal::start_intake).await?;
        let mut found = self.path_batch(reader, after.clone()).await?;
        let branched = found.is_none();
        let mut prior_user = None;
        if branched {
            // Discard a reply from the old branch even if the new branch has no reply.
            prior_user = std::mem::take(&mut *reader.turn.lock().unwrap()).user;
            let fork = self.fork(reference, reader).await?;
            tracing::warn!(target: "pi_head", session = %reference, left = ?after, shared = ?fork.as_ref().map(|(mid, _)| mid),
                "Pi's active path left the session's newest entries; the history is cut back to the newest entry both hold. \
                 Another process writing the same session file causes this too");
            agreed_end = Some(fork.as_ref().map_or(0, |(_, ordinal)| ordinal + 1));
            after = fork.map(|(mid, _)| mid);
            found = self.path_batch(reader, after.clone()).await?;
        }
        let mut batch = found.ok_or("journal_moved")?;
        let checked = (recheck && !line_empty) || branched;
        let (mut prefix, keep_end, changed) = if checked || after.is_some() {
            self.reconcile(
                reference,
                reader,
                after.as_deref(),
                &batch,
                checked,
                agreed_end,
            )
            .await?
        } else {
            (0, None, None)
        };
        let mut replace = None;
        let mut cut = false;
        let mut previously_stored = BTreeSet::new();
        if let Some(keep_end) = keep_end {
            if !recheck && !branched {
                prior_user = std::mem::take(&mut *reader.turn.lock().unwrap()).user;
            }
            match self.runner.cut_line_from(reference, keep_end).await? {
                LineCutDone::Nothing => {}
                LineCutDone::Cut(removed) => {
                    tracing::info!(target: "pi_head", session = %reference, removed = removed.len(), keep_end,
                        "the session's newest entries were cut to follow Pi's journal");
                    cut = true;
                    previously_stored.extend(removed);
                }
                LineCutDone::Unfit { reason, kept } => {
                    tracing::warn!(target: "pi_head", session = %reference, reason, kept,
                        "the session's history can't be cut in place to follow Pi's journal; its kept entries move to a new line");
                    replace = Some(kept);
                }
            }
            if cut || replace.is_some() {
                after = self.runner.line_mid_before(reference, keep_end)?;
                batch = self
                    .path_batch(reader, after.clone())
                    .await?
                    .ok_or("journal_moved")?;
                prefix = 0;
                if replace.is_some() {
                    // The rewrite records removed ids for later pages. On this first page,
                    // don't match an already recorded user entry to a pending delivery again.
                    previously_stored = self.stored_users(reference, &batch)?;
                }
            }
        }
        let mut turn = reader.turn.lock().unwrap().clone();
        if prior_user.is_some() && prior_user == after {
            turn.user = prior_user;
        }
        let mut stored = false;
        let restart_enabled = self.runner.resume_after_restart();
        let restart_wait = self
            .runner
            .waits_for_restart(reference)
            .map_err(|_| "shim_unavailable")?;
        let repeats_step = self
            .runner
            .repeats_a_step(reference)
            .map_err(|_| "shim_unavailable")?;
        let promotion = self
            .runner
            .live_pi_promotion(reference)
            .map_err(|_| "shim_unavailable")?;
        let promoted_page = |mids: BTreeSet<String>| {
            let (run_id, resume) = promotion.as_ref().filter(|_| !mids.is_empty())?;
            Some(PiPromotionEntries {
                run_id: run_id.clone(),
                resume: resume.clone(),
                mids,
            })
        };
        let mut place = PromotionPlace::default();
        // The cursor may already be past the trigger. Prove only the short prefix
        // through it, then follow the pages intake was already going to visit.
        if let (Some((_, resume)), Some(cursor)) = (&promotion, &after) {
            let (mid, cursor) = (resume.mid.clone(), cursor.clone());
            #[cfg(all(test, debug_assertions))]
            let path = reader.cost_path.clone();
            if let Some(rows) = read(&reader.journal, move |journal| {
                #[cfg(all(test, debug_assertions))]
                let before = journal.read_cost();
                let proof = journal.intake_bounded_prefix(
                    &mid,
                    &cursor,
                    PROMOTION_LOOK_ROWS,
                    PROMOTION_LOOK_BYTES,
                );
                #[cfg(all(test, debug_assertions))]
                {
                    let (bytes, indexed) = journal.read_cost();
                    let rows = proof
                        .as_ref()
                        .ok()
                        .and_then(Option::as_ref)
                        .map_or(0, Vec::len);
                    promotion_cost::record(
                        &path,
                        bytes - before.0,
                        indexed.saturating_sub(before.1) + rows,
                        true,
                    );
                }
                proof
            })
            .await?
            {
                place = PromotionPlace::BeforeTrigger;
                for row in &rows {
                    place.take(&resume.mid, &resume.trigger, row);
                }
            }
        }
        loop {
            // With a prefix, the line already holds entries of this batch.
            if until == Until::NewestReply && !batch.more && prefix == 0 {
                leave_newest_reply(&mut batch);
            }
            if !batch.entries.is_empty() {
                after = Some(last_id(&batch)?);
            }
            let mut entries = Vec::new();
            let mut absent = BTreeSet::new();
            let mut promotion_mids = BTreeSet::new();
            for found in batch.entries {
                let promoted = promotion.as_ref().is_some_and(|(_, resume)| {
                    place.take(&resume.mid, &resume.trigger, &found.entry)
                });
                if !counted(&found.entry) {
                    continue;
                }
                if resume_marker(&found.entry) {
                    // The turn goes on after its Pi died in the middle of a reply. How that
                    // reply ended no longer says how the turn does.
                    turn.stop_reason = None;
                    *reader.turn.lock().unwrap() = turn.clone();
                }
                let id = id_of(&found.entry).ok_or("invalid_message")?;
                if self
                    .runner
                    .excluded_host_message(reference, id)
                    .map_err(|_| "shim_unavailable")?
                {
                    // Read again after a restart: the reply that a stop dropped is still
                    // Pi's word that the turn is over. One a restart cut says nothing.
                    let prompt = self
                        .runner
                        .stopped_prompt(reference)
                        .map_err(|_| "shim_unavailable")?;
                    if abandoned_reply(&found.entry) && prompt.is_some() {
                        turn.user = turn.user.or(prompt);
                        turn.take(&found.entry, found.last_edit.as_ref());
                        *reader.turn.lock().unwrap() = turn.clone();
                        on_heap(|| self.stored_by_pi(reference, true)).await;
                    }
                    continue;
                }
                if prefix > 0 {
                    prefix -= 1;
                    turn.take(&found.entry, found.last_edit.as_ref());
                } else {
                    // The stopped step goes out again when the run goes on. Its first attempt
                    // would end the run then, because it is the run's newest reply.
                    let repeated = repeats_step && unsent_reply(&found.entry)
                        || restart_wait && abandoned_reply(&found.entry);
                    if repeated || restart_enabled && resume_marker(&found.entry) {
                        self.runner
                            .exclude_host_message(reference, id)
                            .await
                            .map_err(|_| "shim_unavailable")?;
                        continue;
                    }
                    if abandoned_reply(&found.entry) && !previously_stored.contains(id) {
                        // The entries before it are stored first, so that the reply is
                        // counted under its own run and at its own place. Nothing observes
                        // the run in between: it ends only once the runner has the usage.
                        let page = promoted_page(std::mem::take(&mut promotion_mids));
                        stored |= on_heap(|| {
                            self.store_entries(
                                reference,
                                session,
                                std::mem::take(&mut entries),
                                &absent,
                                &previously_stored,
                                false,
                                None,
                                replace.take(),
                                read_at,
                                &reader.turn,
                                &mut turn,
                                &reader.replay,
                                page.as_ref(),
                                false,
                            )
                        })
                        .await?;
                        let run = promotion
                            .as_ref()
                            .filter(|_| promoted)
                            .map(|(run_id, _)| run_id.clone());
                        if self
                            .drop_stopped_reply(reference, &found, run, read_at, &reader.replay)
                            .await?
                        {
                            if turn.user.is_none() {
                                turn.user = self
                                    .runner
                                    .stopped_prompt(reference)
                                    .map_err(|_| "shim_unavailable")?;
                            }
                            turn.take(&found.entry, found.last_edit.as_ref());
                            *reader.turn.lock().unwrap() = turn.clone();
                            // The run ends now, before a later prompt is taken in. When it
                            // had ended before, the runner must not look yet: Pi can stand
                            // idle after turns that this read still has to store, and the
                            // next waiting message would go out ahead of them.
                            if self
                                .runner
                                .stop_is_open(reference)
                                .map_err(|_| "shim_unavailable")?
                            {
                                on_heap(|| self.stored_by_pi(reference, true)).await;
                            }
                            continue;
                        }
                    }
                    if !previously_stored.contains(id) {
                        absent.insert(id.to_owned());
                    }
                    if promoted {
                        promotion_mids.insert(id.to_owned());
                    }
                    entries.push(found);
                }
            }
            let page_promotion = promoted_page(promotion_mids);
            #[cfg(all(test, debug_assertions))]
            if let Some(page) = &page_promotion {
                promotion_cost::record(&reader.cost_path, 0, page.mids.len(), true);
            }
            stored |= on_heap(|| {
                self.store_entries(
                    reference,
                    session,
                    entries,
                    &absent,
                    &previously_stored,
                    step && !batch.more,
                    request,
                    replace.take(),
                    read_at,
                    &reader.turn,
                    &mut turn,
                    &reader.replay,
                    page_promotion.as_ref(),
                    true,
                )
            })
            .await?;
            if !batch.more {
                break;
            }
            batch = self
                .path_batch(reader, after.clone())
                .await?
                .ok_or("journal_moved")?;
        }
        if let Some(from) = changed {
            self.runner.record_transcript_change(reference, from).await;
        }
        if stored || cut || step || changed.is_some() {
            // The provider hears of what changed, and the runner checks whether Pi owes a
            // marker for history the applied view leaves out.
            self.runner.compaction_wrote(reference);
        }
        reader.cursor = after;
        *reader.replay.lock().unwrap() = PiReplay::default();
        Ok(())
    }

    async fn path_batch(
        &self,
        reader: &Reader,
        after: Option<String>,
    ) -> Result<Option<PathBatch>, &'static str> {
        read(&reader.journal, move |journal| {
            journal.intake_after(after.as_deref(), WRITE_ENTRIES, WRITE_BYTES)
        })
        .await
    }

    /// Compare bounded batches before writing anything. An edit near the end of the
    /// scan can change an entry near its start, or an entry before the scan's anchor.
    async fn reconcile(
        &self,
        reference: &str,
        reader: &Reader,
        after: Option<&str>,
        first: &PathBatch,
        checked: bool,
        mut end: Option<u64>,
    ) -> Result<(usize, Option<u64>, Option<u64>), &'static str> {
        let mut prefix = 0;
        let mut agreeing = checked;
        let mut changed: Option<u64> = None;
        let mut next;
        let mut batch = first;
        let excluded = self
            .runner
            .excluded_host_messages(reference)
            .map_err(|_| "shim_unavailable")?;
        loop {
            if checked {
                let rows = batch
                    .entries
                    .iter()
                    .filter(|found| counted(&found.entry))
                    .filter(|found| !id_of(&found.entry).is_some_and(|id| excluded.contains(id)))
                    .map(standing_row)
                    .collect::<Result<Vec<_>, _>>()?;
                for standing in self.runner.line_standing(reference, &rows)? {
                    if let (true, Standing::Same(ordinal)) = (agreeing, standing) {
                        prefix += 1;
                        end = Some(ordinal + 1);
                    } else {
                        agreeing = false;
                    }
                    if let Standing::Changed(ordinal) = standing {
                        note_cut(&mut changed, ordinal);
                    }
                }
            }
            for target in batch
                .entries
                .iter()
                .filter(|found| found.entry["type"] == "context_edit")
                .filter_map(|found| found.entry["targetId"].as_str())
            {
                self.edited(reference, reader, target.to_owned(), &mut changed)
                    .await?;
            }
            if !batch.more {
                break;
            }
            let cursor = last_id(batch)?;
            next = self
                .path_batch(reader, Some(cursor))
                .await?
                .ok_or("journal_moved")?;
            batch = &next;
        }
        if let Some(after) = after.filter(|_| checked) {
            let mut offset = None;
            loop {
                let anchor = after.to_owned();
                let (targets, next) = read(&reader.journal, move |journal| {
                    journal.intake_abandoned_edits(&anchor, offset, WRITE_BYTES)
                })
                .await?;
                for target in targets {
                    self.edited(reference, reader, target, &mut changed).await?;
                }
                if next.is_none() {
                    break;
                }
                offset = next;
            }
        }
        if let Some(changed) = changed {
            note_cut(&mut end, changed);
        }
        Ok((prefix, end, changed))
    }

    async fn edited(
        &self,
        reference: &str,
        reader: &Reader,
        target: String,
        changed: &mut Option<u64>,
    ) -> Result<(), &'static str> {
        if let Some(found) = read(&reader.journal, {
            let target = target.clone();
            move |journal| journal.intake_entry(&target)
        })
        .await?
        .filter(|found| counted(&found.entry))
        {
            if let [Standing::Changed(ordinal)] = self
                .runner
                .line_standing(reference, &[(target, served(&found)?)])?
                .as_slice()
            {
                note_cut(changed, *ordinal);
            }
        }
        Ok(())
    }

    fn stored_users(
        &self,
        reference: &str,
        first: &PathBatch,
    ) -> Result<BTreeSet<String>, &'static str> {
        let rows = first
            .entries
            .iter()
            .filter(|found| {
                found.entry["type"] == "message" && found.entry["message"]["role"] == "user"
            })
            .map(standing_row)
            .collect::<Result<Vec<_>, _>>()?;
        let standings = self.runner.line_standing(reference, &rows)?;
        Ok(rows
            .into_iter()
            .zip(standings)
            .filter_map(|((id, _), standing)| (standing != Standing::Absent).then_some(id))
            .collect())
    }

    /// The newest entry Pi's active path and the session's line both hold, with its
    /// ordinal, or `None` when the line holds nothing. A line that holds entries, none of
    /// them on the journal's path, is not this journal's history: refused, never replaced.
    async fn fork(
        &self,
        reference: &str,
        reader: &Reader,
    ) -> Result<Option<(String, u64)>, &'static str> {
        let mut skip = 0;
        loop {
            let ids = read(&reader.journal, move |journal| {
                journal.intake_newest(skip, FORK_LOOK)
            })
            .await?;
            if let Some(shared) = self.runner.first_on_line(reference, &ids)? {
                return Ok(Some(shared));
            }
            if ids.len() < FORK_LOOK {
                return match self.runner.line_entry_back(reference, 0)? {
                    None => Ok(None),
                    Some(_) => {
                        tracing::error!(target: "pi_head", session = %reference, journal_entries = skip + ids.len(),
                            "Pi's journal holds none of the session's stored entries; the session's history is left as it is");
                        Err("journal_diverged")
                    }
                };
            }
            skip += ids.len();
        }
    }

    /// Leave out `found`, a reply Pi wrote as aborted, when a stop of its run ended it
    /// ([`Runner::drop_stopped_reply`]). `run` names that run when the entries before the
    /// reply don't. Answers `false` for a reply that is stored like any other.
    async fn drop_stopped_reply(
        &self,
        reference: &str,
        found: &Found,
        run: Option<String>,
        read_at: crate::runner::DispatchMark,
        replay: &Mutex<PiReplay>,
    ) -> Result<bool, &'static str> {
        let mid = id_of(&found.entry).ok_or("invalid_message")?.to_owned();
        let lineage = self
            .runner
            .session(reference)
            .map_err(|_| "shim_unavailable")?
            .ok_or("session_missing")?
            .lineage;
        // The line held it before this read moved its entries.
        if replay.lock().unwrap().had(&lineage, &mid) {
            return Ok(false);
        }
        let reply = crate::runner::StoppedReply {
            lineage: &lineage,
            message: Message {
                digest: crate::runner::store::transcript::digest(&found.entry),
                mid: mid.clone(),
                live: false,
                point_read: false,
                tag_rendered: None,
                edit: found.last_edit.clone(),
                tags: Vec::new(),
                message: found.entry.clone(),
            },
            facts: None,
            run,
            ids: vec![mid],
        };
        self.runner
            .drop_stopped_reply(reference, reply, read_at)
            .await
    }

    /// Store `entries`, the journal's counted entries the line doesn't hold, oldest
    /// first, in bounded writes. The user messages among them that the line never held
    /// (`absent`) are the deliveries Pi stored since the last read; each lands before the
    /// write that stores its entry. With `step`, the last write also records the model
    /// request's confirmation. `replace` is set when the line couldn't be cut in place:
    /// its first so many entries move to a new line and `entries` follow them, in one
    /// write. With `observes` false the runner doesn't look at the session's runs, and the
    /// caller reports the host itself. Answers whether any entry was stored.
    #[allow(clippy::too_many_arguments)]
    async fn store_entries(
        &self,
        reference: &str,
        session: &str,
        entries: Vec<Found>,
        absent: &BTreeSet<String>,
        previously_stored: &BTreeSet<String>,
        step: bool,
        request: Option<&str>,
        replace: Option<usize>,
        read_at: crate::runner::DispatchMark,
        known_turn: &Mutex<JournalTurn>,
        turn: &mut JournalTurn,
        replay: &Mutex<PiReplay>,
        promotion: Option<&crate::runner::host_journal::PiPromotionEntries>,
        observes: bool,
    ) -> Result<bool, &'static str> {
        let mut messages = Vec::with_capacity(entries.len());
        for found in entries {
            let mid = id_of(&found.entry).ok_or("invalid_message")?.to_owned();
            messages.push(Message {
                digest: crate::runner::store::transcript::digest(&found.entry),
                mid,
                live: false,
                point_read: false,
                tag_rendered: None,
                edit: found.last_edit,
                tags: Vec::new(),
                message: found.entry,
            });
        }
        // A step's request includes everything up to the newest entry: the last one
        // stored here, else the newest the line already holds.
        let through = match messages.last() {
            Some(message) => Some(message.mid.clone()),
            None if step => self
                .runner
                .newest_stored_mid(reference)
                .map_err(|_| "shim_unavailable")?,
            None => None,
        };
        let confirmation = || {
            step.then(|| through.clone())
                .flatten()
                .map(|mid| Step {
                    included_through_mid: Some(mid),
                    request_id: request.map(str::to_owned),
                    ..Step::default()
                })
                .into_iter()
                .collect::<Vec<_>>()
        };
        let lineage = |runner: &Runner| -> Result<String, &'static str> {
            Ok(runner
                .session(reference)
                .map_err(|_| "shim_unavailable")?
                .ok_or("session_missing")?
                .lineage)
        };
        let mut stored = false;
        if messages.is_empty() && replace.is_none() {
            *known_turn.lock().unwrap() = turn.clone();
            let steps = confirmation();
            if !steps.is_empty() {
                let batch = Batch {
                    historical: false,
                    lineage: lineage(&self.runner)?,
                    base: None,
                    messages: Vec::new(),
                    steps,
                    refusal: None,
                };
                self.runner.batch_read_at(reference, batch, read_at).await?;
                on_heap(|| self.stored_by_pi(reference, false)).await;
            }
            return Ok(false);
        }
        let mut pending = messages.into_iter().peekable();
        loop {
            let mut chunk = Vec::new();
            let mut bytes = 0;
            while let Some(next) = pending.peek() {
                // An entry's size as Pi wrote it is near enough for a bound.
                let size = next.message.to_string().len();
                if !chunk.is_empty()
                    && replace.is_none()
                    && (chunk.len() >= WRITE_ENTRIES || bytes + size > WRITE_BYTES)
                {
                    break;
                }
                bytes += size;
                chunk.push(pending.next().expect("peeked"));
            }
            let last = pending.peek().is_none();
            for message in &chunk {
                turn.take(&message.message, message.edit.as_ref());
            }
            let batch_lineage = lineage(&self.runner)?;
            let fresh: Vec<Value> = chunk
                .iter()
                .filter(|message| absent.contains(&message.mid))
                .filter(|message| !replay.lock().unwrap().had(&batch_lineage, &message.mid))
                .map(|message| &message.message)
                .filter(|entry| entry["type"] == "message" && entry["message"]["role"] == "user")
                .cloned()
                .collect();
            let landed = self.land(reference, session, fresh)?;
            let batch = Batch {
                historical: false,
                lineage: batch_lineage,
                base: None,
                messages: chunk,
                steps: if last { confirmation() } else { Vec::new() },
                refusal: None,
            };
            let publish = || *known_turn.lock().unwrap() = turn.clone();
            let ack = self
                .runner
                .batch_with_host_facts(
                    reference,
                    batch,
                    replace,
                    read_at,
                    crate::runner::host_journal::PiHostFacts {
                        publish: &publish,
                        replay,
                        promotion,
                        cut_mids: previously_stored,
                        observes,
                    },
                )
                .await?;
            stored |= !ack.assigned.is_empty();
            #[cfg(test)]
            let writes = self
                .intake
                .writes
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                + 1;
            if observes {
                self.stored_by_pi(reference, landed).await;
            }
            #[cfg(test)]
            if self
                .intake
                .stop_after_write
                .compare_exchange(
                    writes,
                    0,
                    std::sync::atomic::Ordering::Relaxed,
                    std::sync::atomic::Ordering::Relaxed,
                )
                .is_ok()
            {
                return Err("intake_stopped_for_test");
            }
            if last {
                return Ok(stored);
            }
        }
    }
}
