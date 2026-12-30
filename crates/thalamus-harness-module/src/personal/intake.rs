//! Bringing what a person's app stored into the runner's index of the chat: OpenCode's
//! messages here, Pi's in [`pi`].
//!
//! The index and the store have the same order here, because this is its only source. So one
//! walk from a few messages before the newest indexed one shows everything: what is new, what
//! OpenCode rewrote, and what an undo removed.
use super::live::{blocking, Live, Store};
use crate::{
    opencode2::driver::{after_intake, settle_replies, store_rows},
    runner::{
        host_journal::{LineCutDone, Standing},
        person_store::{MessagePage, OpenCodeChat, PAGE_SIZE},
        store::entry_codec::opencode2::model_role,
        Runner,
    },
};
use serde_json::Value;
use std::{sync::Arc, time::Duration};
use tokio::time::Instant;

pub(super) mod fork;
pub(super) mod pi;

/// How many indexed messages each walk reads again. OpenCode finishes and corrects its newest
/// messages, never old ones.
const RECHECK: u64 = 8;
/// How long the store is looked at again for a message that a request carries already.
const SOON: Duration = Duration::from_millis(25);

#[derive(Debug)]
pub(super) struct UnreadablePicture {
    pub(super) mid: String,
    code: &'static str,
}

impl std::fmt::Display for UnreadablePicture {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            out,
            "a picture of message {} can't be read: {}",
            self.mid, self.code
        )
    }
}

impl std::error::Error for UnreadablePicture {}

/// Takes in the chat's messages until `newest`, the newest one that a request carries, is
/// among them, or until `deadline`. Answers whether it is.
pub(super) async fn bring_in(
    runner: &Arc<Runner>,
    db: &cortexkit_store::SqliteStore,
    reference: &str,
    live: &Live,
    newest: Option<&str>,
    deadline: Instant,
) -> Result<bool, crate::Error> {
    let chat = match &live.store {
        Store::OpenCode(chat) => chat,
        // Pi's plugin numbers what isn't in the file yet, and there is nothing to wait for: a
        // file that exists has every entry before the request goes out.
        Store::Pi(chat) => {
            return pi::walk(runner, Some(db), reference, live, chat)
                .await
                .map(|()| true)
        }
    };
    fork::prepare(runner, db, reference, live).await?;
    loop {
        walk(runner, reference, live, chat, false).await?;
        if live.compaction_unknown() {
            let found = compaction(runner, reference, chat).await?;
            note_compaction(runner, reference, live, found).await;
        }
        let Some(newest) = newest.map(str::to_owned) else {
            return Ok(true);
        };
        // It may be of a kind that the index leaves out, so the store itself says whether the
        // walk reached it.
        let there = blocking(chat, move |chat| chat.raw_messages(&[newest.as_str()])).await?;
        if !there.is_empty() {
            return Ok(true);
        }
        if Instant::now() + SOON >= deadline {
            return Ok(false);
        }
        tokio::time::sleep(SOON).await;
    }
}

/// A new list checks the whole path, not just the end a live app normally changes. A source
/// write during a previous attempt may have changed a message a long way behind the end.
pub(super) async fn index_for_list(
    runner: &Arc<Runner>,
    reference: &str,
    live: &Live,
) -> Result<(), crate::Error> {
    match &live.store {
        Store::OpenCode(chat) => walk(runner, reference, live, chat, true).await,
        Store::Pi(chat) => pi::walk(runner, None, reference, live, chat).await,
    }
}

/// The newest compaction of a chat, as its app stored it.
struct Compacted {
    id: String,
    copied: bool,
    /// The newest indexed message that it replaces, when the app made it by itself. `None` for
    /// one that CortexKit wrote for this chat, and when it replaces none.
    through: Option<String>,
}

/// Tells the runner whether the app's requests start with a compaction of its own now. When
/// that can't be said yet, the next intake looks again; the request at hand goes on.
async fn note_compaction(runner: &Runner, reference: &str, live: &Live, found: Option<Compacted>) {
    let id = found.as_ref().map(|found| found.id.clone());
    let copied = found.as_ref().is_some_and(|found| found.copied);
    let own = found.and_then(|found| Some((found.id, found.through?)));
    match runner.personal_compaction(reference, own).await {
        Ok(()) => live.compaction_found(id, copied),
        Err(refusal) => {
            tracing::info!(target: "personal", session = %reference, code = %refusal.code,
                reason = %refusal.message, "the app's own compaction is looked at again");
        }
    }
}

/// The first message of the index among those that `ids` answers, page after page.
async fn first_indexed<F: std::future::Future<Output = Result<Vec<String>, crate::Error>>>(
    runner: &Runner,
    reference: &str,
    ids: impl Fn(usize, usize) -> F,
) -> Result<Option<String>, crate::Error> {
    let mut skip = 0;
    loop {
        let page = ids(skip, PAGE_SIZE).await?;
        if let Some((mid, _)) = runner.first_on_line(reference, &page)? {
            return Ok(Some(mid));
        }
        if page.len() < PAGE_SIZE {
            return Ok(None);
        }
        skip += page.len();
    }
}

async fn compaction(
    runner: &Runner,
    reference: &str,
    chat: &OpenCodeChat,
) -> Result<Option<Compacted>, crate::Error> {
    let Some(found) = blocking(chat, OpenCodeChat::latest_compaction).await? else {
        return Ok(None);
    };
    let through = if found.written_for.as_deref() == Some(chat.id()) {
        None
    } else {
        // OpenCode repeats its newest messages as text in the compaction itself, so nothing
        // before it goes out as a message any more.
        first_indexed(runner, reference, |skip, limit| async move {
            Ok(blocking(chat, move |chat| chat.ids_before(found.seq, skip, limit)).await?)
        })
        .await?
    };
    Ok(Some(Compacted {
        id: found.id,
        copied: found
            .written_for
            .as_deref()
            .is_some_and(|owner| owner != chat.id()),
        through,
    }))
}

async fn page(
    chat: &OpenCodeChat,
    after: Option<String>,
) -> Result<Option<MessagePage>, crate::Error> {
    Ok(blocking(chat, move |chat| {
        chat.raw_after(after.as_deref(), PAGE_SIZE)
    })
    .await?)
}

async fn walk(
    runner: &Arc<Runner>,
    reference: &str,
    live: &Live,
    chat: &OpenCodeChat,
    whole_path: bool,
) -> Result<(), crate::Error> {
    // Calls handed out from here on belong to replies that this walk can't show yet.
    let read_at = runner.dispatch_mark();
    let mut after = if whole_path {
        None
    } else {
        anchor(runner, reference, chat).await?
    };
    let mut held = newest_held(runner, reference)?;
    let mut last_same = match &after {
        Some(mid) => runner
            .first_on_line(reference, std::slice::from_ref(mid))?
            .map(|(_, ordinal)| ordinal),
        None => None,
    };
    let (mut wrote, mut changed) = (false, false);
    loop {
        let Some(found) = page(chat, after.clone()).await? else {
            // The person undid a turn between two pages. The next walk sees all of it.
            return Err("the chat changed while it was read".into());
        };
        let next = found.rows.last().map(|row| row.id.clone());
        let mut rows = Vec::with_capacity(found.rows.len());
        for row in &found.rows {
            let json = row.json.as_ref().map_err(|error| UnreadablePicture {
                mid: row.id.clone(),
                code: error.code,
            })?;
            rows.push(serde_json::from_str::<Value>(json)?);
        }
        live.stored(&rows);
        let named: Vec<(String, Value)> = found
            .rows
            .iter()
            .map(|row| row.id.clone())
            .zip(rows)
            .collect();
        let standing = runner.line_standing(reference, &named)?;
        let (mut fresh, mut edits) = (Vec::new(), Vec::new());
        let mut rewrite = None::<u64>;
        for ((id, row), standing) in named.into_iter().zip(standing) {
            match standing {
                Standing::Same(ordinal) => last_same = Some(ordinal),
                Standing::Changed(ordinal) if whole_path => {
                    rewrite = Some(rewrite.map_or(ordinal, |first| first.min(ordinal)));
                }
                Standing::Changed(ordinal) => {
                    last_same = Some(ordinal);
                    edits.push((id, Some(row)));
                }
                Standing::Absent => fresh.push(row),
            }
        }
        if let Some(first) = rewrite {
            // A rewritten message can take a different number of parts. No app request has
            // seen this index yet, so store its suffix again with the ordinary intake numbering.
            cut(runner, reference, chat, first).await?;
            after = runner.line_mid_before(reference, first)?;
            last_same = after.as_ref().map(|_| first - 1);
            held = None;
            changed = true;
            continue;
        }
        if held.is_some_and(|held| last_same.is_none_or(|last| last < held)) {
            // Every page before this one held only indexed messages, so what the index has
            // beyond them isn't in the store any more.
            if !fresh.is_empty() || !found.has_more {
                live.look_for_compaction();
                cut(
                    runner,
                    reference,
                    chat,
                    last_same.map_or(0, |last| last + 1),
                )
                .await?;
                held = None;
                changed = true;
            }
        }
        changed |= runner
            .refresh_opencode2_edits(reference, &edits, false)
            .await?;
        if !fresh.is_empty() {
            let lineage = runner
                .session(reference)
                .map_err(|refusal| refusal.message)?
                .ok_or("the chat isn't open")?
                .lineage;
            // OpenCode works on a chat's messages in their order. So an unfinished reply with
            // others behind it stays as it is, and only the newest one is waited for.
            let end = next.clone().filter(|_| !found.has_more);
            let stored = store_rows(
                runner,
                reference,
                &lineage,
                fresh,
                read_at,
                &|_, _| Ok(()),
                Some(end.as_deref().unwrap_or_default()),
                false,
                None,
            )
            .await?;
            wrote |= stored.wrote;
            settle_replies(runner, reference, &stored.replies).await;
            if stored.stopped_at.is_some() {
                break;
            }
        }
        #[cfg(test)]
        live.note_intake_page(found.rows.len())?;
        if !found.has_more {
            break;
        }
        after = next;
    }
    after_intake(runner, reference, wrote || changed).await;
    Ok(())
}

/// The ordinal of the newest message in the index.
fn newest_held(runner: &Runner, reference: &str) -> Result<Option<u64>, crate::Error> {
    let Some(mid) = runner.newest_stored_mid(reference)? else {
        return Ok(None);
    };
    Ok(runner
        .first_on_line(reference, &[mid])?
        .map(|(_, ordinal)| ordinal))
}

/// The indexed message that the walk starts after: a few before the newest, or further back
/// when an undo removed those, too. `None` starts at the chat's first message.
async fn anchor(
    runner: &Runner,
    reference: &str,
    chat: &OpenCodeChat,
) -> Result<Option<String>, crate::Error> {
    let mut back = RECHECK;
    let mut last = None;
    loop {
        let Some(mid) = runner.line_entry_back(reference, back)? else {
            return Ok(None);
        };
        // The oldest one again: nothing of the index is in the store.
        if last.as_ref() == Some(&mid) {
            return Ok(None);
        }
        let look = mid.clone();
        if !blocking(chat, move |chat| chat.raw_messages(&[look.as_str()]))
            .await?
            .is_empty()
        {
            return Ok(Some(mid));
        }
        last = Some(mid);
        back = back.saturating_mul(8);
    }
}

/// Removes the index's messages from ordinal `end` on, which OpenCode no longer has.
async fn cut(
    runner: &Arc<Runner>,
    reference: &str,
    chat: &OpenCodeChat,
    end: u64,
) -> Result<(), crate::Error> {
    // A chat that is gone altogether was deleted, or its store was replaced. Neither is an undo.
    if blocking(chat, OpenCodeChat::info).await?.is_none() {
        return Err("the chat isn't in the app's store any more".into());
    }
    match runner.cut_line_from(reference, end).await? {
        LineCutDone::Nothing => {}
        LineCutDone::Cut(removed) => {
            tracing::info!(target: "personal", session = %reference, removed = removed.len(),
                "the app removed messages; they left the chat's index");
        }
        LineCutDone::Unfit { reason, kept } => {
            tracing::info!(target: "personal", session = %reference, reason, kept,
                "the app removed messages; the chat's others move to a new line of the index");
            let last = match end.checked_sub(1) {
                Some(_) => runner.line_mid_before(reference, end)?,
                None => None,
            };
            runner
                .keep_surviving_history(reference, survivors(chat, last).await?)
                .await?;
        }
    }
    Ok(())
}

/// The chat's messages up to `last`.
async fn survivors(chat: &OpenCodeChat, last: Option<String>) -> Result<Vec<Value>, crate::Error> {
    let mut rows = Vec::new();
    let Some(last) = last else {
        return Ok(rows);
    };
    let mut after = None;
    loop {
        let found = page(chat, after)
            .await?
            .ok_or("the chat changed while it was read")?;
        for row in &found.rows {
            let value: Value =
                serde_json::from_str(row.json.as_ref().map_err(|error| error.code)?)?;
            if model_role(&value).is_some() {
                rows.push(value);
            }
            if row.id == last {
                return Ok(rows);
            }
        }
        if !found.has_more {
            return Err("the chat changed while it was read".into());
        }
        after = found.rows.last().map(|row| row.id.clone());
    }
}
