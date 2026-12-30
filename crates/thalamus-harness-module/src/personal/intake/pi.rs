//! Bringing what a person's Pi stored into the runner's index of the chat.
//!
//! Pi's file holds all branches of a chat, and the index only the one that Pi goes on with.
//! Mostly there are just new entries at the end. When the person goes back in the chat, or Pi
//! hides or shortens an earlier entry, the index is cut back to the last entry that both
//! agree on, and what follows in the file is stored again.
use super::{first_indexed, newest_held, note_compaction, Compacted, Live};
use crate::{
    bridge::shim_v4::{Batch, Message, SESSION_BUSY, STORE_BUSY},
    opencode2::driver::after_intake,
    pi_head::{counted, standing_row},
    runner::{
        host::HostState,
        host_journal::{LineCutDone, Standing},
        store::transcript::digest,
        DispatchMark, Runner,
    },
};
use serde_json::Value;
use std::{
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};
use thalamus_harness_pi::content::{Error, Found, Journal, PathBatch};
use tokio::time::Instant;

pub(in crate::personal) mod notices;

/// How many indexed entries the first walk after a start reads again.
const RECHECK: u64 = 32;
/// The most that one page holds, and one write stores.
const PAGE_ENTRIES: usize = 200;
const PAGE_BYTES: usize = 4 << 20;
/// How many entries at a time are looked through for one that the index has, too.
const SHARED: usize = 64;
/// How long a write waits for a busy store.
const BUSY: Duration = Duration::from_secs(5);

const CHANGED: &str = "the chat changed while it was read";

fn notice(entry: &Value) -> Option<(&str, &str)> {
    if entry["type"] != "custom_message" || entry["customType"] != "cortexkit-notice" {
        return None;
    }
    Some((
        entry["details"]["cortexkit"]["id"].as_str()?,
        entry["id"].as_str()?,
    ))
}

pub(in crate::personal) struct PiChat {
    file: std::path::PathBuf,
    session: String,
    journal: Arc<Mutex<Journal>>,
    /// The newest entry taken in, of any kind. `None` after a start and after a failed walk.
    cursor: Mutex<Option<String>>,
}

impl PiChat {
    pub(in crate::personal) fn new(file: &Path, session: &str) -> Self {
        Self {
            file: file.to_owned(),
            session: session.to_owned(),
            journal: Arc::new(Mutex::new(Journal::new(file, session))),
            cursor: Mutex::default(),
        }
    }

    pub(in crate::personal) fn id(&self) -> &str {
        &self.session
    }

    pub(super) fn file(&self) -> &Path {
        &self.file
    }

    pub(super) async fn copied_from(&self) -> Result<Option<String>, crate::Error> {
        Ok(self
            .read(Journal::intake_compaction)
            .await?
            .and_then(|entry| {
                entry["details"]["cortexkit_checkpoint"]["session"]
                    .as_str()
                    .map(str::to_owned)
            }))
    }

    async fn read<T: Send + 'static>(
        &self,
        read: impl FnOnce(&mut Journal) -> Result<T, Error> + Send + 'static,
    ) -> Result<T, crate::Error> {
        let journal = self.journal.clone();
        let read = tokio::task::spawn_blocking(move || {
            read(&mut journal.lock().unwrap_or_else(|p| p.into_inner()))
        });
        Ok(read
            .await
            .unwrap_or_else(|error| std::panic::resume_unwind(error.into_panic()))?)
    }

    /// The entries behind `after` on the branch that Pi goes on with, or `None` when that
    /// branch doesn't have it.
    async fn page(&self, after: Option<String>) -> Result<Option<PathBatch>, crate::Error> {
        self.read(move |journal| journal.intake_after(after.as_deref(), PAGE_ENTRIES, PAGE_BYTES))
            .await
    }

    /// Whether Pi still works on the chat, as far as its newest entry says.
    pub(in crate::personal) async fn state(&self) -> HostState {
        let (file, session) = (self.file.clone(), self.session.clone());
        let newest = tokio::task::spawn_blocking(move || {
            Journal::new(&file, &session).newest_in_tail(PAGE_BYTES as u64, counted)
        });
        match newest.await {
            Ok(Ok(Some(newest))) => state_after(&newest.entry),
            Ok(Ok(None)) => HostState::Idle,
            // Pi writes a new chat's file with its first reply.
            Ok(Err(Error::Io(error))) if error.kind() == std::io::ErrorKind::NotFound => {
                HostState::Busy
            }
            _ => HostState::Unknown,
        }
    }
}

fn state_after(entry: &Value) -> HostState {
    let message = &entry["message"];
    if message["role"] == "assistant" && message["stopReason"] != "toolUse" {
        HostState::Idle
    } else {
        HostState::Busy
    }
}

pub(super) async fn walk(
    runner: &Arc<Runner>,
    app_db: Option<&cortexkit_store::SqliteStore>,
    reference: &str,
    live: &Live,
    chat: &PiChat,
) -> Result<(), crate::Error> {
    // Calls handed out from here on belong to replies that this walk can't show yet.
    let read_at = runner.dispatch_mark();
    let from = chat.cursor.lock().unwrap_or_else(|p| p.into_inner()).take();
    let walk = Walk {
        runner,
        reference,
        live,
        chat,
        read_at,
        app_db,
    };
    chat.read(Journal::start_intake).await?;
    if let Some(db) = app_db {
        super::fork::prepare(runner, db, reference, live).await?;
    }
    let mut walked = walk.go(from, app_db.is_none()).await;
    if app_db.is_some() && walked.is_ok() && live.compaction_unknown() {
        match walk.compaction().await {
            Ok(found) => note_compaction(runner, reference, live, found).await,
            Err(error) => walked = Err(error),
        }
    }
    let finished = chat
        .read(|journal| {
            journal.finish_intake();
            Ok(())
        })
        .await;
    *chat.cursor.lock().unwrap_or_else(|p| p.into_inner()) = walked?;
    finished
}

struct Walk<'a> {
    runner: &'a Arc<Runner>,
    reference: &'a str,
    live: &'a Live,
    chat: &'a PiChat,
    read_at: DispatchMark,
    app_db: Option<&'a cortexkit_store::SqliteStore>,
}

impl Walk<'_> {
    /// Answers the newest entry taken in.
    async fn go(
        &self,
        cursor: Option<String>,
        whole_path: bool,
    ) -> Result<Option<String>, crate::Error> {
        let (runner, reference) = (self.runner, self.reference);
        let mut recheck = cursor.is_none();
        let mut after = match (whole_path, cursor) {
            (true, _) => None,
            (false, Some(cursor)) => Some(cursor),
            (false, None) => runner.line_entry_back(reference, RECHECK)?,
        };
        let (mut wrote, mut changed) = (false, None::<u64>);
        'from: loop {
            let held = newest_held(runner, reference)?;
            let mut last_same = self.ordinal(after.as_deref())?;
            if std::mem::take(&mut recheck) {
                if let Some(ordinal) = self.unedited(after.as_deref()).await? {
                    changed = Some(changed.map_or(ordinal, |first| first.min(ordinal)));
                    after = self.cut(ordinal).await?;
                    continue 'from;
                }
            }
            loop {
                let Some(page) = self.chat.page(after.clone()).await? else {
                    let shared = self.shared().await?;
                    // With no entry in common, the person started over from the chat's first
                    // message. A file without any entry is missing or was emptied: no word
                    // about the chat.
                    if shared.is_none()
                        && self
                            .chat
                            .page(None)
                            .await?
                            .is_none_or(|page| page.entries.is_empty())
                    {
                        return Err("Pi's file has no entries".into());
                    }
                    let end = shared.map_or(0, |ordinal| ordinal + 1);
                    changed = Some(changed.map_or(end, |first| first.min(end)));
                    after = self.cut(end).await?;
                    // An edit on the branch that Pi left doesn't count any more.
                    recheck = true;
                    continue 'from;
                };
                for found in &page.entries {
                    if found.entry["type"] == "compaction" {
                        self.live.stored(std::slice::from_ref(&found.entry));
                    }
                    if let (Some(db), Some((message, id))) = (self.app_db, notice(&found.entry)) {
                        if let Some(session) = self
                            .runner
                            .session(reference)
                            .map_err(|error| error.message)?
                        {
                            super::super::notices::db::pi_observed(
                                db,
                                &session.session,
                                message,
                                id,
                            )
                            .map_err(|error| error.message)?;
                        }
                    }
                }
                let next = page.entries.last().map(|found| found.entry["id"].clone());
                let mut from = None::<u64>;
                for target in page
                    .entries
                    .iter()
                    .filter(|found| found.entry["type"] == "context_edit")
                    .filter_map(|found| found.entry["targetId"].as_str())
                {
                    if let Some(ordinal) = self.changed(target).await? {
                        from = Some(from.map_or(ordinal, |first| first.min(ordinal)));
                    }
                }
                let entries: Vec<Found> = page
                    .entries
                    .into_iter()
                    .filter(|found| counted(&found.entry))
                    .collect();
                let rows = entries
                    .iter()
                    .map(standing_row)
                    .collect::<Result<Vec<_>, _>>()?;
                let mut fresh = Vec::new();
                for (found, standing) in entries
                    .into_iter()
                    .zip(runner.line_standing(reference, &rows)?)
                {
                    match standing {
                        Standing::Same(ordinal) => last_same = Some(ordinal),
                        Standing::Changed(ordinal) => {
                            from = Some(from.map_or(ordinal, |first| first.min(ordinal)));
                        }
                        Standing::Absent => fresh.push(found),
                    }
                }
                // What the index has beyond the last entry seen isn't on this branch.
                let beyond = held.is_some_and(|held| last_same.is_none_or(|last| last < held));
                if from.is_none() && beyond && (!fresh.is_empty() || !page.more) {
                    from = Some(last_same.map_or(0, |last| last + 1));
                }
                if let Some(ordinal) = from {
                    changed = Some(changed.map_or(ordinal, |first| first.min(ordinal)));
                    after = self.cut(ordinal).await?;
                    continue 'from;
                }
                if !fresh.is_empty() {
                    self.store(fresh, None).await?;
                    wrote = true;
                }
                if let Some(id) = next {
                    after = id.as_str().map(str::to_owned);
                }
                if !page.more {
                    break 'from;
                }
            }
        }
        if let Some(ordinal) = changed {
            runner.record_transcript_change(reference, ordinal).await;
        }
        after_intake(runner, reference, wrote || changed.is_some()).await;
        Ok(after)
    }

    fn ordinal(&self, mid: Option<&str>) -> Result<Option<u64>, crate::Error> {
        let Some(mid) = mid else {
            return Ok(None);
        };
        Ok(self
            .runner
            .first_on_line(self.reference, &[mid.to_owned()])?
            .map(|(_, ordinal)| ordinal))
    }

    /// The ordinal of entry `target` when the index has it with another content.
    async fn changed(&self, target: &str) -> Result<Option<u64>, crate::Error> {
        let target = target.to_owned();
        let found = self
            .chat
            .read(move |journal| journal.intake_entry(&target))
            .await?;
        let Some(found) = found.filter(|found| counted(&found.entry)) else {
            return Ok(None);
        };
        let row = standing_row(&found)?;
        Ok(
            match self.runner.line_standing(self.reference, &[row])?[..] {
                [Standing::Changed(ordinal)] => Some(ordinal),
                _ => None,
            },
        )
    }

    /// The first indexed entry that was stored under an edit of a branch that Pi has left.
    async fn unedited(&self, after: Option<&str>) -> Result<Option<u64>, crate::Error> {
        let Some(after) = after else {
            return Ok(None);
        };
        let (mut first, mut offset) = (None::<u64>, None);
        loop {
            let anchor = after.to_owned();
            let (targets, next) = self
                .chat
                .read(move |journal| journal.intake_abandoned_edits(&anchor, offset, PAGE_BYTES))
                .await?;
            for target in targets {
                if let Some(ordinal) = self.changed(&target).await? {
                    first = Some(first.map_or(ordinal, |first| first.min(ordinal)));
                }
            }
            if next.is_none() {
                return Ok(first);
            }
            offset = next;
        }
    }

    /// The ordinal of the newest entry that Pi's branch and the index share.
    async fn shared(&self) -> Result<Option<u64>, crate::Error> {
        let mut skip = 0;
        loop {
            let ids = self
                .chat
                .read(move |journal| journal.intake_newest(skip, SHARED))
                .await?;
            if let Some((_, ordinal)) = self.runner.first_on_line(self.reference, &ids)? {
                return Ok(Some(ordinal));
            }
            if ids.len() < SHARED {
                return Ok(None);
            }
            skip += ids.len();
        }
    }

    /// The newest compaction on the branch that Pi goes on with. Pi's own requests hold the
    /// entries from the one that it keeps first.
    async fn compaction(&self) -> Result<Option<Compacted>, crate::Error> {
        let Some(entry) = self.chat.read(Journal::intake_compaction).await? else {
            return Ok(None);
        };
        let id = entry["id"].as_str().ok_or(CHANGED)?.to_owned();
        let ours = entry["details"]["cortexkit_checkpoint"]["session"] == self.chat.session;
        let through = if ours {
            None
        } else {
            let kept = entry["firstKeptEntryId"].as_str().unwrap_or(&id).to_owned();
            let before = |kept: String| {
                move |skip, limit| {
                    let kept = kept.clone();
                    async move {
                        self.chat
                            .read(move |journal| journal.intake_before(&kept, skip, limit))
                            .await
                            .map(Option::unwrap_or_default)
                    }
                }
            };
            first_indexed(self.runner, self.reference, before(kept)).await?
        };
        let copied = !ours && entry["details"]["cortexkit_checkpoint"]["session"].is_string();
        Ok(Some(Compacted {
            id,
            through,
            copied,
        }))
    }

    /// Removes the index's entries from ordinal `end` on, and answers the entry before them.
    async fn cut(&self, end: u64) -> Result<Option<String>, crate::Error> {
        self.live.look_for_compaction();
        let before = || match end {
            0 => Ok(None),
            end => self.runner.line_mid_before(self.reference, end),
        };
        match self.runner.cut_line_from(self.reference, end).await? {
            LineCutDone::Nothing => {}
            LineCutDone::Cut(removed) => {
                tracing::info!(target: "personal", session = %self.reference, removed = removed.len(),
                    "the chat goes on from an earlier message; the later ones left its index");
            }
            LineCutDone::Unfit { reason, kept } => {
                tracing::info!(target: "personal", session = %self.reference, reason, kept,
                    "the chat goes on from an earlier message; the earlier ones move to a new line of the index");
                // One write moves them and stores the first page behind them.
                let page = self.chat.page(before()?).await?.ok_or(CHANGED)?;
                let entries = page
                    .entries
                    .into_iter()
                    .filter(|found| counted(&found.entry))
                    .collect();
                self.store(entries, Some(kept)).await?;
            }
        }
        Ok(before()?)
    }

    /// Stores `entries` at the end of the index, or behind its first `kept` ones.
    async fn store(&self, entries: Vec<Found>, kept: Option<usize>) -> Result<(), crate::Error> {
        let (runner, reference) = (self.runner, self.reference);
        let deadline = Instant::now() + BUSY;
        loop {
            let lineage = runner
                .session(reference)
                .map_err(|refusal| refusal.message)?
                .ok_or("the chat isn't open")?
                .lineage;
            let messages = entries
                .iter()
                .map(|found| {
                    let mut entry = found.entry.clone();
                    // The Pi journal keeps display for redraws, not for the index's digests.
                    crate::runner::store::harness_content::omit_pi_tool_display(&mut entry);
                    Ok(Message {
                        digest: digest(&entry),
                        mid: found.entry["id"].as_str().ok_or(CHANGED)?.to_owned(),
                        live: false,
                        point_read: false,
                        tag_rendered: None,
                        edit: found.last_edit.clone(),
                        tags: Vec::new(),
                        message: entry,
                    })
                })
                .collect::<Result<_, crate::Error>>()?;
            let batch = Batch {
                historical: false,
                lineage,
                base: None,
                messages,
                steps: Vec::new(),
                refusal: None,
            };
            let read_at = self.read_at;
            let stored = match kept {
                None => runner.batch_read_at(reference, batch, read_at).await,
                Some(count) => {
                    runner
                        .replace_after_prefix(reference, count, batch, Default::default(), read_at)
                        .await
                }
            };
            match stored {
                Ok(_) => return Ok(()),
                Err(SESSION_BUSY | STORE_BUSY) if Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(reason) => return Err(reason.into()),
            }
        }
    }
}
