//! Intake of a hosted Pi session's entries from Pi's own session file.
//!
//! Pi is the only writer of its session file (its journal) and writes each entry there as
//! it appends it. The module reads the journal itself, as it follows OpenCode's store:
//! each read takes the entries Pi appended after the newest one taken before, so its cost
//! follows what is new, never the session's history. Nothing is sent by the extension.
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
use crate::runner::host_journal::{LineCutDone, Standing};
use crate::runner::store::harness_content::ContentLocator;
use cortexkit_role_llm_runner::serializer_profile::{pi_served_body, PiEdit};
use std::collections::{BTreeMap, BTreeSet};
use thalamus_harness_pi::content::{Found, Journal};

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
/// How far back the first look for the newest entry the line and a moved active path
/// share goes; each further look goes four times as far.
const FORK_LOOK: usize = 64;

/// One session's journal and the reader's place in it.
pub(super) struct Reader {
    journal: Arc<Mutex<Journal>>,
    turn: Arc<Mutex<JournalTurn>>,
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

/// Each attached session's reader, by session reference.
#[derive(Default)]
pub(in crate::pi_head) struct Intake {
    readers: Mutex<BTreeMap<String, Shared>>,
    #[cfg(test)]
    pub(super) submit_gate: Mutex<Option<Arc<tokio::sync::Semaphore>>>,
    /// How many store writes took entries in, for the test that a long catch-up is
    /// stored in pieces.
    #[cfg(test)]
    pub(super) writes: std::sync::atomic::AtomicUsize,
}

impl Intake {
    /// Forget `reference`'s place in its journal: its Pi attached again.
    pub(super) fn forget(&self, reference: &str) {
        self.readers.lock().unwrap().remove(reference);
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

fn counted(entry: &Value) -> bool {
    matches!(
        entry["type"].as_str(),
        Some("message" | "custom_message" | "branch_summary")
    )
}

fn id_of(entry: &Value) -> Option<&str> {
    entry["id"].as_str().filter(|id| !id.is_empty())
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
        #[cfg(unix)]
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
            turn: turn.clone(),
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

    /// [`Self::take_in`] for the model request whose request id is `request`, which its
    /// step confirmation names: a retry of that same request then records nothing again
    /// ([`crate::runner::Runner::batch_read_at`]).
    pub(crate) async fn take_in_for(
        &self,
        reference: &str,
        step: bool,
        request: Option<&str>,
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
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            match self
                .take_in_once(reference, session, step, request, &mut reader)
                .await
            {
                Ok(()) => return Ok(()),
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
        let wanted = after.clone();
        let mut found = read(&reader.journal, move |journal| {
            journal.path_after(wanted.as_deref())
        })
        .await?;
        let branched = found.is_none();
        let mut prior_user = None;
        if branched {
            // Discard a reply from the old branch even if the new branch has no reply.
            prior_user = std::mem::take(&mut *reader.turn.lock().unwrap()).user;
            // `after` is no longer on Pi's active path: the path moved to another branch.
            // The line is cut after the newest entry both still hold.
            let fork = self.fork(reference, reader).await?;
            tracing::warn!(target: "pi_head", session = %reference, left = ?after, shared = ?fork.as_ref().map(|(mid, _)| mid),
                "Pi's active path left the session's newest entries; the history is cut back to the newest entry both hold. \
                 Another process writing the same session file causes this too");
            agreed_end = Some(fork.as_ref().map_or(0, |(_, ordinal)| ordinal + 1));
            after = fork.map(|(mid, _)| mid);
            let wanted = after.clone();
            found = read(&reader.journal, move |journal| {
                journal.path_after(wanted.as_deref())
            })
            .await?;
        }
        let mut found = found.ok_or("journal_moved")?;
        let checked = recheck || agreed_end.is_some();
        // An edit the active path no longer holds (one on a branch it moved away from, or
        // on one it left while the module was down) may have changed an entry it still
        // holds from before the branches parted. Pi serves that entry unedited again, so
        // it is looked at as an edit's target is. Such an edit was written after the
        // entry both branches share, so only the lines after `after` are read for it.
        let left_behind = match after.clone().filter(|_| checked) {
            Some(after) => read(&reader.journal, move |journal| {
                journal.edit_targets_off_path_after(&after)
            })
            .await?
            .unwrap_or_default(),
            None => Vec::new(),
        };
        // The entries the read brought that count, and the entries an edit among them
        // (or one left behind) changes that it didn't bring.
        let listed: BTreeSet<String> = found
            .iter()
            .filter_map(|found| id_of(&found.entry).map(str::to_owned))
            .collect();
        let outside: Vec<String> = found
            .iter()
            .filter(|found| found.entry["type"] == "context_edit")
            .filter_map(|found| found.entry["targetId"].as_str())
            .chain(left_behind.iter().map(String::as_str))
            .filter(|target| !listed.contains(*target))
            .map(str::to_owned)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let mut keep_end = agreed_end.filter(|_| checked);
        // Ids the line didn't hold before this read: the only ones a delivery can land on.
        let mut absent: BTreeSet<String> = BTreeSet::new();
        let mut prefix = 0;
        if line_empty {
            absent = listed.clone();
        } else {
            let mut rows = Vec::new();
            if checked {
                for found in found.iter().filter(|found| counted(&found.entry)) {
                    let id = id_of(&found.entry).ok_or("invalid_message")?;
                    rows.push((id.to_owned(), served(found)?));
                }
            }
            let within = rows.len();
            if !outside.is_empty() {
                let targets = outside.clone();
                let edited = read(&reader.journal, move |journal| {
                    let ids: Vec<&str> = targets.iter().map(String::as_str).collect();
                    journal.entries(&ids)
                })
                .await?;
                for target in &outside {
                    // A target the active path doesn't hold, or one the line never
                    // counted, changes nothing the line holds.
                    if let Some(found) = edited.get(target).filter(|found| counted(&found.entry)) {
                        rows.push((target.clone(), served(found)?));
                    }
                }
            }
            let standing = if rows.is_empty() {
                Vec::new()
            } else {
                self.runner.line_standing(reference, &rows)?
            };
            if checked {
                prefix = standing[..within]
                    .iter()
                    .take_while(|standing| matches!(standing, Standing::Same(_)))
                    .count();
                if let Some(Standing::Same(ordinal)) = prefix.checked_sub(1).map(|at| standing[at])
                {
                    keep_end = Some(ordinal + 1);
                }
                for ((id, _), standing) in rows[..within].iter().zip(&standing[..within]) {
                    if *standing == Standing::Absent {
                        absent.insert(id.clone());
                    }
                }
                // `keep_end` now ends the line where it stops agreeing with the journal:
                // an entry the line holds past that point (one the journal's path no
                // longer has there) is cut with the rest and stored again in its place.
            } else {
                absent = found
                    .iter()
                    .filter(|found| counted(&found.entry))
                    .filter_map(|found| id_of(&found.entry).map(str::to_owned))
                    .collect();
            }
            for standing in &standing {
                if let Standing::Changed(ordinal) = standing {
                    keep_end = Some(keep_end.map_or(*ordinal, |end| end.min(*ordinal)));
                }
            }
        }
        // The line is cut where it stops agreeing with the journal, and the journal's
        // entries from there on are read again, under their edits.
        let mut replace: Option<usize> = None;
        let mut cut = false;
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
                }
                LineCutDone::Unfit { reason, kept } => {
                    tracing::warn!(target: "pi_head", session = %reference, reason, kept,
                        "the session's history can't be cut in place to follow Pi's journal; its kept entries move to a new line");
                    replace = Some(kept);
                }
            }
            if cut || replace.is_some() {
                // The line now ends with this entry, which is where the read stands if
                // the journal holds nothing after it.
                after = self.runner.line_mid_before(reference, keep_end)?;
                let wanted = after.clone();
                found = read(&reader.journal, move |journal| {
                    journal.path_after(wanted.as_deref())
                })
                .await?
                .ok_or("journal_moved")?;
                prefix = 0;
            }
        }
        let newest = found
            .last()
            .and_then(|found| id_of(&found.entry))
            .map(str::to_owned);
        let mut turn = reader.turn.lock().unwrap().clone();
        if prior_user.is_some() && prior_user == after {
            // The new path still starts after the same prompt, but its reply is new.
            turn.user = prior_user;
        }
        for found in found
            .iter()
            .filter(|found| counted(&found.entry))
            .take(prefix)
        {
            turn.take(&found.entry, found.last_edit.as_ref());
        }
        let entries: Vec<Found> = found
            .into_iter()
            .filter(|found| counted(&found.entry))
            .skip(prefix)
            .collect();
        let stored = self
            .store_entries(
                reference,
                session,
                entries,
                &absent,
                step,
                request,
                replace,
                read_at,
                &reader.turn,
                &mut turn,
            )
            .await?;
        if stored || cut || step {
            // The provider hears of what changed, and the runner checks whether Pi owes a
            // marker for history the applied view leaves out.
            self.runner.compaction_wrote(reference);
        }
        // Nothing after the entry the read started from: that is where it stands.
        reader.cursor = newest.or(after);
        Ok(())
    }

    /// The newest entry Pi's active path and the session's line both hold, with its
    /// ordinal, or `None` when the line holds nothing. A line that holds entries, none of
    /// them on the journal's path, is not this journal's history: refused, never replaced.
    async fn fork(
        &self,
        reference: &str,
        reader: &Reader,
    ) -> Result<Option<(String, u64)>, &'static str> {
        let mut look = FORK_LOOK;
        loop {
            let (ids, whole) =
                read(&reader.journal, move |journal| journal.newest_ids(look)).await?;
            if let Some(shared) = self.runner.first_on_line(reference, &ids)? {
                return Ok(Some(shared));
            }
            if whole {
                return match self.runner.line_entry_back(reference, 0)? {
                    None => Ok(None),
                    Some(_) => {
                        tracing::error!(target: "pi_head", session = %reference, journal_entries = ids.len(),
                            "Pi's journal holds none of the session's stored entries; the session's history is left as it is");
                        Err("journal_diverged")
                    }
                };
            }
            look = look.saturating_mul(4);
        }
    }

    /// Store `entries`, the journal's counted entries the line doesn't hold, oldest
    /// first, in bounded writes. The user messages among them that the line never held
    /// (`absent`) are the deliveries Pi stored since the last read; each lands before the
    /// write that stores its entry. With `step`, the last write also records the model
    /// request's confirmation. `replace` is set when the line couldn't be cut in place:
    /// its first so many entries move to a new line and `entries` follow them, in one
    /// write. Answers whether any entry was stored.
    #[allow(clippy::too_many_arguments)]
    async fn store_entries(
        &self,
        reference: &str,
        session: &str,
        entries: Vec<Found>,
        absent: &BTreeSet<String>,
        step: bool,
        request: Option<&str>,
        replace: Option<usize>,
        read_at: crate::runner::DispatchMark,
        known_turn: &Mutex<JournalTurn>,
        turn: &mut JournalTurn,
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
                self.stored_by_pi(reference, false).await;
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
            let fresh: Vec<Value> = chunk
                .iter()
                .filter(|message| absent.contains(&message.mid))
                .map(|message| &message.message)
                .filter(|entry| entry["type"] == "message" && entry["message"]["role"] == "user")
                .cloned()
                .collect();
            let landed = self.land(reference, session, &fresh)?;
            let batch = Batch {
                historical: false,
                lineage: lineage(&self.runner)?,
                base: None,
                messages: chunk,
                steps: if last { confirmation() } else { Vec::new() },
                refusal: None,
            };
            let publish = || *known_turn.lock().unwrap() = turn.clone();
            let ack = self
                .runner
                .batch_with_host_facts(reference, batch, replace, read_at, &publish)
                .await?;
            stored |= !ack.assigned.is_empty();
            #[cfg(test)]
            self.intake
                .writes
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.stored_by_pi(reference, landed).await;
            if last {
                return Ok(stored);
            }
        }
    }
}
