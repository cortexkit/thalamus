//! Immutable transcript rows. Callers hold the session transaction for writes and one
//! `Store::snapshot` for related catalog, page, and projection reads. These APIs are
//! the sole transcript authority; session records contain metadata only.
use super::{params, OptionalExtension, Tx};
use crate::neutral::reply_text::{Cleaning, Replies};
use crate::sqlite_integer::{optional_sql_i64, read_optional_u64, read_u64, read_usize, sql_i64};
use rusqlite::{types::Type, Row};
use serde_json::value::RawValue;

// Wire frames are smaller than many image messages. Keep storage independently
// bounded, with headroom below SQLite's one-billion-byte per-value ceiling.
pub(crate) const MAX_ENTRY_BYTES: usize = 256 * 1024 * 1024;
pub(crate) const MAX_PAGE_ENTRIES: usize = 500;

#[derive(Debug)]
pub(crate) enum EntryError {
    ReplyTooLarge {
        bytes: usize,
        cap: usize,
    },
    StorageTooLarge {
        bytes: usize,
    },
    Invalid(&'static str),
    UnknownLineage,
    /// The harness's store no longer holds a host message the runner numbered.
    ContentMissing {
        mid: String,
    },
    /// A host message's served form no longer has the digest taken at intake.
    ServedBytesChanged {
        mid: String,
    },
    /// The harness's store couldn't be read.
    ContentUnreadable(String),
    /// The entry codec read no id from the row at `position` (counted from 0) of the
    /// rows being stored, for the reason given.
    IdUnreadable {
        position: usize,
        reason: &'static str,
    },
}
impl std::fmt::Display for EntryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ReplyTooLarge { bytes, cap } => write!(
                f,
                "reply_too_large: entry requires {bytes} bytes, cap is {cap}"
            ),
            Self::StorageTooLarge { bytes } => write!(f, "entry_storage_too_large: entry requires {bytes} bytes, storage cap is {MAX_ENTRY_BYTES}"),
            Self::Invalid(reason) => write!(f, "invalid_entry: {reason}"),
            Self::UnknownLineage => f.write_str("unknown_lineage"),
            Self::ContentMissing { mid } => write!(f, "content_missing: the harness no longer holds message {mid}"),
            Self::ServedBytesChanged { mid } => write!(f, "served_bytes_changed: message {mid} changed in the harness's store"),
            Self::ContentUnreadable(error) => write!(f, "content_unreadable: {error}"),
            Self::IdUnreadable { position, reason } => {
                write!(f, "entry_id_unreadable: row {position}: {reason}")
            }
        }
    }
}
impl std::error::Error for EntryError {}
/// `error` as the error a store transaction returns, so its text is the one the store's
/// failure reports and a caller can still read it back by type.
pub(crate) fn refusal(error: EntryError) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(error))
}

/// Whether `error` is [`Tx::entry_catalog`] saying that the history line holds no message
/// yet.
pub(crate) fn unknown_lineage(error: &rusqlite::Error) -> bool {
    let rusqlite::Error::ToSqlConversionFailure(inner) = error else {
        return false;
    };
    matches!(inner.downcast_ref(), Some(EntryError::UnknownLineage))
}

/// Codec-derived metadata travels separately from the original JSON string. The
/// codec owns message/parts validation and canonical semantic/content digests.
#[derive(Clone, Debug)]
pub struct EntryInput<'a> {
    pub mid: &'a str,
    pub raw: &'a str,
    pub written_at: u64,
    pub role: &'a str,
    pub parent_mid: Option<&'a str>,
    pub origin: &'a str,
    pub host_semantic_digest: &'a str,
    pub entry_digest: &'a str,
    pub run_id: Option<&'a str>,
    pub delivered_as: Option<&'a str>,
    pub anchor_mid: Option<&'a str>,
    /// Whether the run that wrote this message rendered tags, not the current run.
    pub tag_rendered: bool,
}
#[derive(Debug, PartialEq, Eq)]
pub struct Entry {
    pub ordinal: u64,
    pub mid: String,
    /// The served message. A host message's body is read back from the harness's store
    /// by [`Tx::hydrate`]; every entry a store read returns has it.
    pub raw: String,
    pub written_at: u64,
    pub role: String,
    pub parent_mid: Option<String>,
    pub origin: String,
    pub host_semantic_digest: String,
    pub entry_digest: String,
    pub run_id: Option<String>,
    pub delivered_as: Option<String>,
    pub anchor_mid: Option<String>,
    pub tag_rendered: bool,
}
/// One batch of [`Tx::release_held`]: the key to continue after (`None` once every held
/// row was visited), and how many bodies were released and kept.
#[derive(Debug, PartialEq, Eq)]
pub struct Released {
    pub next: Option<(String, u64)>,
    pub released: usize,
    pub kept: usize,
    /// A picked row changed between the pick and the apply, so it was skipped while the
    /// batch's other rows were applied. The caller must not mark the pass complete and
    /// must run it again over the same rows: from this batch's cursor, or from the start
    /// of the pass.
    pub changed: bool,
    /// How many of the replies [`Tx::reseal_replies`] moved are served with a text that
    /// differs from the one their old digest named. Always 0 for the other passes.
    pub retexted: usize,
}

type MaintenanceRow = (String, u64, String, String, Option<String>, bool);

/// Rows and the reader needed to check them, detached from the snapshot that picked
/// them. Host I/O must finish before a writer is taken to apply the batch.
pub(crate) struct ReplyBatch {
    rows: Vec<MaintenanceRow>,
    next: Option<(String, u64)>,
    reader: std::sync::Arc<dyn super::harness_content::HarnessContent>,
    found: std::collections::HashMap<String, serde_json::Value>,
}

impl ReplyBatch {
    /// Read every picked body when releasing held copies, or only the unheld replies
    /// when resealing. The caller runs this after dropping the read snapshot.
    pub(crate) fn read(mut self, held: bool) -> rusqlite::Result<Self> {
        let mids: Vec<_> = self
            .rows
            .iter()
            .filter(|row| held || row.4.is_none())
            .map(|row| row.2.as_str())
            .collect();
        if !mids.is_empty() {
            #[cfg(any(test, feature = "test-seams"))]
            super::count_held_body_read();
            self.found = self
                .reader
                .messages(&mids)
                .map_err(|error| refusal(EntryError::ContentUnreadable(error)))?;
        }
        Ok(self)
    }
}
#[derive(Debug, PartialEq, Eq)]
pub struct Catalog {
    pub lineage: String,
    pub first_ordinal: u64,
    /// The ordinal the line's next entry takes: one past its newest entry, or its first
    /// ordinal while it holds none. Stored in the `entry_count` column.
    pub end: u64,
    pub host_count: u64,
    pub last_mid: Option<String>,
    pub last_assistant_ordinal: Option<u64>,
    pub latest_attributed_run: Option<String>,
    pub source_epoch: Option<String>,
    pub source_revision: Option<String>,
    pub source_cursor: Option<String>,
    pub tagged_through: Option<u64>,
    pub projection_through: Option<u64>,
}
#[derive(Clone, Copy, Default)]
pub struct SourceCheckpoint<'a> {
    pub epoch: Option<&'a str>,
    pub revision: Option<&'a str>,
    pub cursor: Option<&'a str>,
}
#[derive(Debug)]
pub struct Page {
    pub catalog: Catalog,
    pub entries: Vec<Entry>,
}

pub(super) const COLUMNS: &str = "ordinal, mid, raw, written_at, role, parent_mid, origin,
                      host_semantic_digest, entry_digest, run_id, delivered_as, anchor_mid, tag_rendered";
const RANGE: &str = "SELECT ordinal, raw_bytes FROM harness_runner_entry
    WHERE session_ref=?1 AND lineage=?2 AND ordinal>=?3 ORDER BY ordinal LIMIT ?4";
/// The ordinals of a line's runner-written entries up to an ordinal
/// ([`Tx::runner_written_through`]), from the origin index, which covers the query.
const RUNNER_WRITTEN: &str = "SELECT ordinal FROM harness_runner_entry
    INDEXED BY harness_runner_entry_origin_order
    WHERE session_ref=?1 AND lineage=?2 AND origin='runner' AND ordinal<=?3 ORDER BY ordinal";

/// Where [`Tx::placed_after`] places a message the index doesn't hold.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Placed {
    /// The ordinal of the entry the message sits just before.
    pub before: u64,
    /// When the host wrote the entry just before the message, if there is one.
    pub previous_written_at: Option<u64>,
    /// When the host wrote the entry just after the message, if there is one.
    pub next_written_at: Option<u64>,
}

#[cfg(any(test, feature = "test-seams"))]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Visits {
    pub body_rows: usize,
    pub body_bytes: usize,
    pub written_rows: usize,
    pub written_bytes: usize,
    pub rebuild_rows: usize,
    pub vm_steps: i32,
    /// Run-summary rows written.
    pub projection_writes: usize,
    /// Descriptor records read, and their stored bytes.
    pub media_rows: usize,
    pub media_bytes: usize,
}
#[cfg(any(test, feature = "test-seams"))]
thread_local! {
    static VISITS: std::cell::Cell<Visits> = const { std::cell::Cell::new(Visits {
        body_rows: 0, body_bytes: 0, written_rows: 0, written_bytes: 0,
        rebuild_rows: 0, vm_steps: 0, projection_writes: 0, media_rows: 0, media_bytes: 0,
    }) };
}
#[cfg(any(test, feature = "test-seams"))]
pub fn take_visits() -> Visits {
    VISITS.replace(Visits::default())
}
#[cfg(any(test, feature = "test-seams"))]
pub(super) fn visit(f: impl FnOnce(&mut Visits)) {
    VISITS.with(|cell| {
        let before = cell.get();
        let mut value = before;
        f(&mut value);
        cell.set(value);
        // The same work, added to the process-wide totals the scaling benchmark reads per
        // model step; this thread-local copy only sees work done on the calling thread.
        crate::step_cost::add(|totals| {
            let moved = |after: usize, before: usize| after.saturating_sub(before) as u64;
            totals.store_rows_read += moved(value.body_rows, before.body_rows);
            totals.store_bytes_read += moved(value.body_bytes, before.body_bytes);
            totals.store_rows_written += moved(value.written_rows, before.written_rows);
            totals.store_bytes_written += moved(value.written_bytes, before.written_bytes);
            totals.store_rebuild_rows += moved(value.rebuild_rows, before.rebuild_rows);
            totals.store_projection_writes +=
                moved(value.projection_writes, before.projection_writes);
            totals.store_media_rows += moved(value.media_rows, before.media_rows);
        });
    });
}

/// Count one descriptor record of `bytes` stored bytes read, for the cost tests.
pub(super) fn visit_media(bytes: usize) {
    #[cfg(any(test, feature = "test-seams"))]
    visit(|v| {
        v.media_rows += 1;
        v.media_bytes += bytes;
    });
    #[cfg(not(any(test, feature = "test-seams")))]
    let _ = bytes;
}

/// One entry row, its body still to be read back from the harness when the runner
/// doesn't hold it (`raw` empty). Store reads pass rows through [`Tx::hydrate`].
pub(super) fn extract(row: &Row<'_>) -> rusqlite::Result<Entry> {
    let raw: Option<String> = row.get(2)?;
    let raw = raw.unwrap_or_default();
    #[cfg(any(test, feature = "test-seams"))]
    visit(|v| {
        v.body_rows += 1;
        v.body_bytes += raw.len();
    });
    // Corrupt rows must not become fabricated empty messages.
    if !raw.is_empty() {
        serde_json::from_str::<Box<RawValue>>(&raw)
            .map_err(|e| rusqlite::Error::FromSqlConversionFailure(2, Type::Text, Box::new(e)))?;
    }
    Ok(Entry {
        ordinal: read_u64(row, 0)?,
        mid: row.get(1)?,
        raw,
        written_at: read_u64(row, 3)?,
        role: row.get(4)?,
        parent_mid: row.get(5)?,
        origin: row.get(6)?,
        host_semantic_digest: row.get(7)?,
        entry_digest: row.get(8)?,
        run_id: row.get(9)?,
        delivered_as: row.get(10)?,
        anchor_mid: row.get(11)?,
        tag_rendered: row.get(12)?,
    })
}

/// What reading entries' bodies back from the harness needs from the store: the
/// session's reader and how its replies are served. Taken under a
/// transaction ([`Tx::body_read`]); [`fill_bodies`] or [`fill_bodies_later`] then reads
/// the bodies, which can mean a slow HTTP request, after the store's connection is
/// released.
#[derive(Clone)]
pub(crate) struct BodyRead {
    session_ref: String,
    reader: std::sync::Arc<dyn super::harness_content::HarnessContent>,
    replies: Replies,
    cache: std::sync::Arc<super::harness_content::BodyCache>,
    /// Where this read notes a reply it serves with a text its digest doesn't name.
    earlier: std::sync::Arc<super::harness_content::EarlierSeals>,
    /// Whether this read takes bodies from, and leaves them in, [`Self::cache`].
    cached: bool,
    /// Sparse tool selections need room for the intervening non-tool host rows.
    full_pages: bool,
    /// The notes Antigravity's agent stored with the results of these tool steps, by step.
    notes: std::collections::HashMap<String, StepNotes>,
    /// The pictures to put on the steps that have any, by step.
    pictures: std::collections::HashMap<String, crate::runner::step_pictures::StepPictures>,
}

/// The notes on the calls of the reply before a tool step.
#[derive(Clone)]
struct StepNotes {
    /// The reply that made the step's call.
    reply: String,
    /// Each note's call (`<reply id>/<call id>`) and the bytes it added to the result.
    notes: std::sync::Arc<Vec<(String, String)>>,
}

impl StepNotes {
    /// Leave the notes out of `step`'s result: readers are told of them beside it
    /// (`runner::notices`).
    fn leave_out(&self, step: &mut serde_json::Value) {
        let Some(call) = step["toolCallId"].as_str() else {
            return;
        };
        let key = format!("{}/{call}", self.reply);
        let notes: Vec<&str> = self
            .notes
            .iter()
            .filter(|(call, _)| *call == key)
            .map(|(_, note)| note.as_str())
            .collect();
        crate::neutral::antigravity::strip_notes(step, &notes);
    }
}

/// A message's place in its chat, and the digest that it was taken in under.
pub(crate) struct TakenIn {
    pub mid: String,
    pub ordinal: u64,
    pub digest: String,
}

/// The messages of `taken_in` as the harness's own files hold them
/// ([`HarnessContent::on_disk`]), without those that changed since.
///
/// [`HarnessContent::on_disk`]: super::harness_content::HarnessContent::on_disk
pub(crate) fn unchanged_on_disk(
    reader: &dyn super::harness_content::HarnessContent,
    replies: Replies,
    taken_in: &[TakenIn],
) -> std::collections::HashMap<String, serde_json::Value> {
    let mids: Vec<&str> = taken_in.iter().map(|entry| entry.mid.as_str()).collect();
    let mut found = reader.on_disk(&mids);
    for entry in taken_in {
        let unchanged = found.get(&entry.mid).is_some_and(|message| {
            let served = super::harness_content::served_if_unchanged(
                reader.profile(),
                replies.at(entry.ordinal),
                message,
                &entry.digest,
            );
            matches!(served, Ok(Some(_)))
        });
        if !unchanged {
            found.remove(&entry.mid);
        }
    }
    found
}

impl BodyRead {
    /// This read, served from the bodies read lately where it can be
    /// ([`super::harness_content::BodyCache`]), for a message reads ask for again and
    /// again: a session's newest reply.
    pub(crate) fn cached(self) -> Self {
        Self {
            cached: true,
            ..self
        }
    }

    fn key(&self, entry: &Entry) -> super::harness_content::BodyKey {
        super::harness_content::BodyKey {
            session_ref: self.session_ref.clone(),
            mid: entry.mid.clone(),
            digest: entry.entry_digest.clone(),
            cleaning: self.replies.at(entry.ordinal),
        }
    }

    /// The positions of `entries` whose bodies must come from the harness, after filling
    /// in the ones the cache holds, when this read uses it.
    fn wanted(&self, entries: &mut [Entry]) -> Vec<usize> {
        let mut wanted = Vec::new();
        for (index, entry) in entries.iter_mut().enumerate() {
            if !entry.raw.is_empty() {
                continue;
            }
            match (self.cached || super::super::recovery_reads::local_only())
                .then(|| self.cache.get(&self.key(entry)))
                .flatten()
            {
                Some(body) => entry.raw = body,
                None => wanted.push(index),
            }
        }
        wanted
    }

    /// Put each body the harness answered (`found`) in its entry, checked against the
    /// digest taken at intake. A message the store no longer holds, or whose served form
    /// changed, is refused by name.
    fn served(
        &self,
        entries: &mut [Entry],
        wanted: Vec<usize>,
        found: &mut std::collections::HashMap<String, serde_json::Value>,
    ) -> rusqlite::Result<()> {
        for index in wanted {
            let entry = &mut entries[index];
            let stored = found.remove(&entry.mid).ok_or_else(|| {
                tracing::warn!(target: "runner", session = %self.session_ref, mid = %entry.mid, "the harness no longer holds a numbered message");
                refusal(EntryError::ContentMissing { mid: entry.mid.clone() })
            })?;
            if !self.serve(entry, &stored)? {
                tracing::warn!(target: "runner", session = %self.session_ref, mid = %entry.mid, "a numbered message changed in the harness's store; refusing to serve it");
                return Err(refusal(EntryError::ServedBytesChanged {
                    mid: entry.mid.clone(),
                }));
            }
        }
        Ok(())
    }

    /// Put `stored` in `entry` as its body. `false`, with nothing put, when it isn't the message
    /// that the entry's digest was taken of.
    fn serve(&self, entry: &mut Entry, stored: &serde_json::Value) -> rusqlite::Result<bool> {
        let served = super::harness_content::served_with_seal(
            self.reader.profile(),
            self.replies.at(entry.ordinal),
            stored,
            &entry.entry_digest,
        )
        .map_err(|error| refusal(EntryError::ContentUnreadable(error)))?;
        let Some((mut served, sealed)) = served else {
            return Ok(false);
        };
        // The reply is still served in the text its digest names, which the current
        // cleaning rule would give differently: the session's sweep moves it to that
        // text's digest and raises the history version in the same write.
        if sealed == (super::harness_content::Sealed::Earlier { retexted: true }) {
            self.earlier.note(&self.session_ref, &entry.mid);
        }
        // Only now: the digest is of the step as the agent stored it.
        if let Some(pictures) = self.pictures.get(&entry.mid) {
            pictures.show(&mut served);
        }
        if let Some(notes) = self.notes.get(&entry.mid) {
            notes.leave_out(&mut served);
        }
        entry.raw = serde_json::to_string(&served)
            .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
        if self.cached {
            self.cache.put(self.key(entry), &entry.raw);
        }
        Ok(true)
    }

    /// Fill in what the harness's own files hold ([`HarnessContent::on_disk`]). Answers the
    /// positions of `wanted` that its host must be asked for. The host runs every turn of its
    /// chats, so a question to it waits for them and holds them up.
    ///
    /// [`HarnessContent::on_disk`]: super::harness_content::HarnessContent::on_disk
    fn fill_from_disk(&self, entries: &mut [Entry], mut wanted: Vec<usize>) -> Vec<usize> {
        if wanted.is_empty() || super::super::recovery_reads::local_only() {
            return wanted;
        }
        let mids: Vec<&str> = wanted.iter().map(|&i| entries[i].mid.as_str()).collect();
        let found = self.reader.on_disk(&mids);
        if !found.is_empty() {
            wanted.retain(|&index| {
                let entry = &mut entries[index];
                let stored = found.get(&entry.mid);
                !stored.is_some_and(|stored| self.serve(entry, stored).unwrap_or(false))
            });
        }
        wanted
    }

    /// [`Self::fill_from_disk`] on a blocking thread.
    async fn fill_from_disk_later(
        self: &std::sync::Arc<Self>,
        mut entries: Vec<Entry>,
        wanted: Vec<usize>,
    ) -> rusqlite::Result<(Vec<Entry>, Vec<usize>)> {
        if wanted.is_empty() || !self.reader.requires_live_host() {
            return Ok((entries, wanted));
        }
        let read = self.clone();
        let local_only = super::super::recovery_reads::local_only();
        if local_only {
            return Ok((entries, wanted));
        }
        tokio::task::spawn_blocking(move || {
            let wanted = read.fill_from_disk(&mut entries, wanted);
            (entries, wanted)
        })
        .await
        .map_err(|_| {
            refusal(EntryError::ContentUnreadable(
                "harness store unreadable: the read stopped".into(),
            ))
        })
    }

    fn counted(&self) {
        #[cfg(any(test, feature = "test-seams"))]
        {
            *super::HOST_BODY_READS
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .entry(self.session_ref.clone())
                .or_default() += 1;
            super::count_held_body_read();
        }
    }
}

/// Fill in each entry's body the runner doesn't hold from the harness's store, in one
/// read, and check every one against the digest taken at intake. A message the store no
/// longer holds, or whose served form changed, is refused by name. `read` is `None`
/// when no entry lacks its body. The calling thread waits for the harness; a caller that
/// can await it uses [`fill_bodies_later`].
pub(crate) fn fill_bodies(
    mut entries: Vec<Entry>,
    read: Option<BodyRead>,
) -> rusqlite::Result<Vec<Entry>> {
    let Some(read) = read else {
        return Ok(entries);
    };
    let wanted = read.wanted(&mut entries);
    let wanted = read.fill_from_disk(&mut entries, wanted);
    if wanted.is_empty() {
        return Ok(entries);
    }
    let mids: Vec<&str> = wanted.iter().map(|&i| entries[i].mid.as_str()).collect();
    read.counted();
    let mut found = (if super::super::recovery_reads::local_only() {
        read.reader.recovery_messages(&mids)
    } else {
        read.reader.messages(&mids)
    })
    .map_err(|error| refusal(EntryError::ContentUnreadable(error)))?;
    read.served(&mut entries, wanted, &mut found)?;
    Ok(entries)
}

/// Fill in each body of `entries` the runner doesn't hold from the bodies read lately,
/// when `read` keeps them ([`BodyRead::cached`]), and say whether any must still come
/// from the harness. A caller holding a session's lock releases it only for that read.
pub(crate) fn needs_harness(entries: &mut [Entry], read: Option<&BodyRead>) -> bool {
    read.is_some_and(|read| !read.wanted(entries).is_empty())
}

/// [`fill_bodies`], awaiting the harness instead of blocking the calling thread on it.
pub(crate) async fn fill_bodies_later(
    entries: Vec<Entry>,
    read: Option<BodyRead>,
) -> rusqlite::Result<Vec<Entry>> {
    fill_bodies_with_run(entries, read, None).await
}

/// The number fill's consecutive index range, using host runs rather than unrelated
/// by-id reads. `previous` is the nearest host message below the range. Runner-written
/// entries are never sent to the host, and held host bodies can split a missing run.
pub(crate) async fn fill_run_bodies_later(
    entries: Vec<Entry>,
    read: Option<BodyRead>,
    previous: Option<String>,
) -> rusqlite::Result<Vec<Entry>> {
    fill_bodies_with_run(entries, read, Some(previous)).await
}

async fn fill_bodies_with_run(
    mut entries: Vec<Entry>,
    read: Option<BodyRead>,
    run_after: Option<Option<String>>,
) -> rusqlite::Result<Vec<Entry>> {
    let Some(read) = read else {
        return Ok(entries);
    };
    let wanted = read.wanted(&mut entries);
    let read = std::sync::Arc::new(read);
    let (mut entries, wanted) = read.fill_from_disk_later(entries, wanted).await?;
    if wanted.is_empty() {
        return Ok(entries);
    }
    read.counted();
    let mut found = if let Some(mut previous) =
        run_after.filter(|_| !super::super::recovery_reads::local_only())
    {
        let mut found = std::collections::HashMap::new();
        let mut run = Vec::new();
        for (index, entry) in entries.iter().enumerate() {
            if entry.origin != "host" {
                continue;
            }
            if wanted.binary_search(&index).is_ok() {
                run.push(entry.mid.clone());
            } else {
                if !run.is_empty() {
                    found.extend(
                        read.reader
                            .clone()
                            .messages_run_later(std::mem::take(&mut run), previous, read.full_pages)
                            .await
                            .map_err(|error| refusal(EntryError::ContentUnreadable(error)))?,
                    );
                }
                previous = Some(entry.mid.clone());
            }
        }
        if !run.is_empty() {
            found.extend(
                read.reader
                    .clone()
                    .messages_run_later(run, previous, read.full_pages)
                    .await
                    .map_err(|error| refusal(EntryError::ContentUnreadable(error)))?,
            );
        }
        found
    } else {
        let mids: Vec<String> = wanted.iter().map(|&i| entries[i].mid.clone()).collect();
        messages_later(&read, mids)
            .await
            .map_err(|error| refusal(EntryError::ContentUnreadable(error)))?
    };
    read.served(&mut entries, wanted, &mut found)?;
    Ok(entries)
}

/// [`fill_bodies_later`], answering each entry on its own: an entry whose message the
/// harness no longer holds, or holds changed, is `None`, and the others are still
/// served. A harness that can't be read at all refuses them all.
pub(crate) async fn fill_each_later(
    mut entries: Vec<Entry>,
    read: Option<BodyRead>,
) -> rusqlite::Result<Vec<Option<Entry>>> {
    let Some(read) = read else {
        return Ok(entries.into_iter().map(Some).collect());
    };
    let wanted = read.wanted(&mut entries);
    let read = std::sync::Arc::new(read);
    let (mut entries, wanted) = read.fill_from_disk_later(entries, wanted).await?;
    let mut found = if wanted.is_empty() {
        Default::default()
    } else {
        let mids: Vec<String> = wanted.iter().map(|&i| entries[i].mid.clone()).collect();
        read.counted();
        messages_later(&read, mids)
            .await
            .map_err(|error| refusal(EntryError::ContentUnreadable(error)))?
    };
    let mut gone = std::collections::BTreeSet::new();
    for index in wanted {
        match read.served(&mut entries, vec![index], &mut found) {
            Ok(()) => {}
            Err(rusqlite::Error::ToSqlConversionFailure(error))
                if !super::super::recovery_reads::local_only()
                    && matches!(
                        error.downcast_ref::<EntryError>(),
                        Some(
                            EntryError::ContentMissing { .. }
                                | EntryError::ServedBytesChanged { .. }
                        )
                    ) =>
            {
                gone.insert(index);
            }
            Err(error) => return Err(error),
        }
    }
    Ok(entries
        .into_iter()
        .enumerate()
        .map(|(index, entry)| (!gone.contains(&index)).then_some(entry))
        .collect())
}

async fn messages_later(
    read: &BodyRead,
    mids: Vec<String>,
) -> Result<std::collections::HashMap<String, serde_json::Value>, String> {
    if super::super::recovery_reads::local_only() {
        let reader = read.reader.clone();
        tokio::task::spawn_blocking(move || {
            reader.recovery_messages(&mids.iter().map(String::as_str).collect::<Vec<_>>())
        })
        .await
        .map_err(|error| error.to_string())?
    } else {
        read.reader.clone().messages_later(mids).await
    }
}

impl super::Store {
    /// Hydrate a sparse selection in transcript order, without changing the caller's
    /// event order. Gaps are skipped by the run reader; an unusable page falls back to
    /// by-id reads, with the same intake-digest checks on every body served.
    ///
    /// `full_pages` asks the harness for whole pages, for a caller that reads on through
    /// the session; without it a page holds little more than the messages wanted.
    pub(crate) async fn entries_runs_later<A>(
        &self,
        session_ref: &str,
        lineage: &str,
        full_pages: bool,
        index: impl FnOnce(&Tx<'_>) -> rusqlite::Result<(A, Vec<Entry>)>,
    ) -> Result<(A, Vec<Entry>), super::Error> {
        let (first, found, read, previous) = self.snapshot(session_ref, |tx| {
            let (first, mut found) = index(tx)?;
            found.sort_by_key(|entry| entry.ordinal);
            let previous = match found.iter().find(|entry| entry.origin == "host") {
                Some(entry) => tx.tx.query_row(
                    "SELECT mid FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND ordinal<?3 AND origin='host' ORDER BY ordinal DESC LIMIT 1",
                    params![session_ref, lineage, sql_i64(entry.ordinal)?], |row| row.get(0),
                ).optional()?,
                None => None,
            };
            let read = tx.body_read(&mut found)?;
            Ok((first, found, read, previous))
        })?;
        // Cache keys include the session, message, intake digest and cleaning rule, so
        // a later page can reuse verified bytes without borrowing another version.
        let read = read.map(|read| BodyRead {
            full_pages,
            ..read.cached()
        });
        Ok((first, fill_run_bodies_later(found, read, previous).await?))
    }
}

#[cfg(test)]
mod recovery_body_tests {
    use super::super::harness_content::{BodyCache, HarnessContent};
    use super::*;
    use serde_json::Value;
    use std::collections::HashMap;
    use std::sync::Arc;

    struct UnavailableHttp;
    impl HarnessContent for UnavailableHttp {
        fn profile(&self) -> &'static str {
            "opencode2"
        }
        fn requires_live_host(&self) -> bool {
            true
        }
        fn messages(&self, _: &[&str]) -> Result<HashMap<String, Value>, String> {
            panic!("an Unknown held host received a body request");
        }
    }

    fn entry(mid: &str) -> Entry {
        Entry {
            ordinal: 1,
            mid: mid.into(),
            raw: String::new(),
            written_at: 1,
            role: "user".into(),
            parent_mid: None,
            origin: "host".into(),
            host_semantic_digest: "native".into(),
            entry_digest: "served".into(),
            run_id: None,
            delivered_as: None,
            anchor_mid: None,
            tag_rendered: false,
        }
    }

    fn reader() -> BodyRead {
        BodyRead {
            session_ref: "owner/session".into(),
            reader: Arc::new(UnavailableHttp),
            replies: Replies::AS_WRITTEN,
            cache: Arc::new(BodyCache::default()),
            earlier: Arc::default(),
            cached: false,
            full_pages: false,
            notes: Default::default(),
            pictures: Default::default(),
        }
    }

    /// A host that runs, and whose files hold `disk`. It notes what it is asked for itself.
    struct Running {
        disk: HashMap<String, Value>,
        host: HashMap<String, Value>,
        asked: std::sync::Mutex<Vec<String>>,
    }
    impl HarnessContent for Running {
        fn profile(&self) -> &'static str {
            crate::compaction::OPENCODE2_SERIALIZER_PROFILE
        }
        fn requires_live_host(&self) -> bool {
            true
        }
        fn on_disk(&self, mids: &[&str]) -> HashMap<String, Value> {
            let held = |mid: &&str| Some((mid.to_string(), self.disk.get(*mid)?.clone()));
            mids.iter().filter_map(held).collect()
        }
        fn messages(&self, mids: &[&str]) -> Result<HashMap<String, Value>, String> {
            let mut asked = self.asked.lock().unwrap();
            asked.extend(mids.iter().map(|mid| mid.to_string()));
            let held = |mid: &&str| Some((mid.to_string(), self.host.get(*mid)?.clone()));
            Ok(mids.iter().filter_map(held).collect())
        }
    }

    /// The files can be behind the host: the newest reply may not be written yet, or not in the
    /// form in which it was taken in.
    #[tokio::test]
    async fn the_host_is_asked_only_for_what_its_files_do_not_hold_as_it_was_taken_in() {
        let message = |id: &str, text: &str| serde_json::json!({"id":id,"type":"user","text":text,"time":{"created":1}});
        let host: HashMap<_, _> = ["same", "older", "absent"]
            .map(|id| (id.to_owned(), message(id, "as taken in")))
            .into();
        let mut disk = host.clone();
        disk.insert("older".into(), message("older", "before"));
        disk.remove("absent");
        let digests: Vec<(u64, &str, String)> = ["same", "older", "absent"]
            .iter()
            .zip(1..)
            .map(|(mid, ordinal)| {
                let served = super::super::harness_content::served_message(
                    crate::compaction::OPENCODE2_SERIALIZER_PROFILE,
                    Replies::AS_WRITTEN.at(ordinal),
                    &host[*mid],
                );
                let digest = super::super::harness_content::entry_digest(&served.unwrap());
                (ordinal, *mid, digest)
            })
            .collect();
        let entries = || -> Vec<Entry> {
            let taken = digests.iter().map(|(ordinal, mid, digest)| Entry {
                ordinal: *ordinal,
                entry_digest: digest.clone(),
                ..entry(mid)
            });
            taken.collect()
        };
        let running = Arc::new(Running {
            disk,
            host,
            asked: Default::default(),
        });
        let read = BodyRead {
            reader: running.clone(),
            ..reader()
        };
        let asked = || std::mem::take(&mut *running.asked.lock().unwrap());
        let whole = |filled: &[Entry]| filled.iter().all(|entry| entry.raw.contains("as taken in"));

        let filled = fill_bodies_later(entries(), Some(read.clone())).await;
        assert!(whole(&filled.unwrap()));
        assert_eq!(asked(), ["older", "absent"]);
        let filled = fill_run_bodies_later(entries(), Some(read.clone()), None).await;
        assert!(whole(&filled.unwrap()));
        assert_eq!(asked(), ["older", "absent"]);
        let filled = fill_each_later(entries(), Some(read.clone())).await;
        assert_eq!(filled.unwrap().iter().flatten().count(), 3);
        assert_eq!(asked(), ["older", "absent"]);
        assert!(whole(&fill_bodies(entries(), Some(read)).unwrap()));
        assert_eq!(asked(), ["older", "absent"]);
        let taken_in = digests.iter().map(|(ordinal, mid, digest)| TakenIn {
            mid: mid.to_string(),
            ordinal: *ordinal,
            digest: digest.clone(),
        });
        let taken_in: Vec<_> = taken_in.collect();
        let on_disk = unchanged_on_disk(&*running, Replies::AS_WRITTEN, &taken_in);
        assert_eq!(on_disk.keys().collect::<Vec<_>>(), ["same"]);
    }

    #[tokio::test]
    async fn recovery_body_reads_use_the_cache_and_never_an_unknown_hosts_http_api() {
        let read = reader();
        let body = r#"{"id":"cached","role":"user","parts":[{"type":"text","text":"kept"}]}"#;
        read.cache.put(read.key(&entry("cached")), body);
        crate::runner::recovery_reads::LOCAL_BODIES
            .scope((), async {
                let cached = fill_bodies_later(vec![entry("cached")], Some(read.clone()))
                    .await
                    .unwrap();
                assert_eq!(cached[0].raw, body);
                assert!(
                    fill_bodies_later(vec![entry("cached"), entry("missing")], Some(read.clone()))
                        .await
                        .is_err(),
                    "a mixed cached/missing page must refuse as a whole"
                );
                assert!(fill_each_later(vec![entry("missing")], Some(read.clone()))
                    .await
                    .is_err());
                assert!(fill_bodies(vec![entry("missing")], Some(read)).is_err());
            })
            .await;
    }
}

impl Tx<'_> {
    pub fn media_size_boundary(&self) -> rusqlite::Result<Option<u64>> {
        self.tx
            .prepare_cached(
                "SELECT ordinal FROM harness_runner_media_boundary WHERE session_ref=?1",
            )?
            .query_row([self.session_ref], |row| read_u64(row, 0))
            .optional()
    }

    pub(super) fn set_media_size_boundary(&self, ordinal: u64) -> rusqlite::Result<()> {
        self.tx
            .prepare_cached(
                "INSERT OR IGNORE INTO harness_runner_media_boundary(session_ref,ordinal)
             SELECT ?1,?2 FROM harness_runner_session WHERE session_ref=?1
                 AND json_extract(record,'$.ended_reason') IS NULL
                 AND json_extract(record,'$.expired_at') IS NULL",
            )?
            .execute(params![self.session_ref, sql_i64(ordinal)?])?;
        Ok(())
    }

    /// Like the Pi seal boundary, use the stored index, not the position in the
    /// host's returned window. A cut, marker or runner-only entry can shift that.
    pub(crate) fn media_sized_messages(
        &self,
        mids: &[&str],
    ) -> rusqlite::Result<std::collections::HashSet<String>> {
        let Some(boundary) = self.media_size_boundary()? else {
            return Ok(Default::default());
        };
        if boundary == 0 {
            return Ok(mids.iter().map(|mid| (*mid).to_owned()).collect());
        }
        self.tx.prepare_cached(
            "SELECT i.mid FROM json_each(?2) requested CROSS JOIN harness_runner_message_index i
             WHERE i.session_ref=?1 AND i.mid=requested.value AND i.ordinal>=?3",
        )?.query_map(params![self.session_ref, super::encode(&mids)?, sql_i64(boundary)?], |row| row.get(0))?.collect()
    }

    /// Fill in each entry's body the runner doesn't hold from the harness's store
    /// ([`fill_bodies`]), within this transaction. A reader that can wait for the
    /// harness should use [`Tx::body_read`] instead and fill after the transaction.
    pub(crate) fn hydrate(&self, mut entries: Vec<Entry>) -> rusqlite::Result<Vec<Entry>> {
        let read = self.body_read(&mut entries)?;
        fill_bodies(entries, read)
    }

    /// Fill in the bodies this transaction itself wrote, and take what reading the
    /// rest from the harness needs: `None` when every entry has its body.
    pub(crate) fn body_read(&self, entries: &mut [Entry]) -> rusqlite::Result<Option<BodyRead>> {
        let mut missing = false;
        for entry in entries.iter_mut() {
            if !entry.raw.is_empty() {
                continue;
            }
            if let Some(raw) = self.fresh.borrow().get(&entry.mid) {
                entry.raw = raw.clone();
                continue;
            }
            missing = true;
        }
        if !missing {
            return Ok(None);
        }
        let sources = self.content.ok_or_else(|| {
            refusal(EntryError::ContentUnreadable(
                "no harness store in this transaction".into(),
            ))
        })?;
        let reader = self.content_reader()?;
        let (notes, pictures) = if reader.profile() == crate::compaction::GEMINI_SERIALIZER_PROFILE
        {
            (self.step_notes(entries)?, self.pictures_of(entries)?)
        } else {
            Default::default()
        };
        Ok(Some(BodyRead {
            session_ref: self.session_ref.to_owned(),
            reader,
            replies: self.replies()?,
            cache: sources.bodies.clone(),
            earlier: sources.earlier.clone(),
            cached: false,
            full_pages: false,
            notes,
            pictures,
        }))
    }

    /// The notes stored with the results among Antigravity steps `entries`, through the index
    /// of the replies whose results carry any.
    fn step_notes(
        &self,
        entries: &[Entry],
    ) -> rusqlite::Result<std::collections::HashMap<String, StepNotes>> {
        let mut found = std::collections::HashMap::new();
        if !self.has_tool_result_sends()? {
            return Ok(found);
        }
        let Some((lineage, _)) =
            self.session_projection::<(String, String)>(&["$.lineage", "$.harness"])?
        else {
            return Ok(found);
        };
        let mut by_reply = std::collections::HashMap::new();
        for entry in entries.iter().filter(|entry| entry.role == "user") {
            let Some(reply) = self.assistant_before(&lineage, entry.ordinal)? else {
                continue;
            };
            let notes = match by_reply.get(&reply) {
                Some(notes) => std::sync::Arc::clone(notes),
                None => {
                    let sends: Vec<crate::runner::SendRecord> =
                        self.tool_result_sends_on(&[reply.as_str()])?;
                    let notes: std::sync::Arc<Vec<_>> = std::sync::Arc::new(
                        crate::runner::tool_result::landings(&sends, &lineage)
                            .into_iter()
                            .map(|(_, landing)| {
                                (landing.call_key.clone(), landing.rendered.clone())
                            })
                            .collect(),
                    );
                    by_reply.insert(reply.clone(), notes.clone());
                    notes
                }
            };
            if !notes.is_empty() {
                found.insert(entry.mid.clone(), StepNotes { reply, notes });
            }
        }
        Ok(found)
    }

    /// The pictures of the Antigravity steps among `entries`.
    fn pictures_of(
        &self,
        entries: &[Entry],
    ) -> rusqlite::Result<
        std::collections::HashMap<String, crate::runner::step_pictures::StepPictures>,
    > {
        let mut found = std::collections::HashMap::new();
        if !self.has_step_pictures()? {
            return Ok(found);
        }
        for entry in entries.iter().filter(|entry| entry.role == "user") {
            if let Some(pictures) = self.step_pictures(&entry.mid, &entry.entry_digest)? {
                found.insert(entry.mid.clone(), pictures);
            }
        }
        Ok(found)
    }

    /// [`Self::hydrate`] for one entry.
    pub(crate) fn hydrate_one(&self, entry: Option<Entry>) -> rusqlite::Result<Option<Entry>> {
        match entry {
            Some(entry) => Ok(self.hydrate(vec![entry])?.pop()),
            None => Ok(None),
        }
    }

    /// Pick the next batch for [`Self::reseal_replies`], which moves a session's model
    /// replies to the digest of their cleaned served form, for a session that serves its
    /// replies cleaned
    /// ([`Self::replies`]). A reply ingested before replies were served cleaned
    /// had its digest and descriptor record taken over the strip list's form alone;
    /// reads accept that digest too (`harness_content::served_if_unchanged`), but the
    /// descriptor record must describe the bytes now served. Each such reply whose
    /// harness copy is unchanged gets the cleaned form's digest and a new descriptor
    /// record, and a body the runner holds is replaced by its cleaned form. A reply
    /// already on the cleaned digest is left alone; one the harness changed or no longer
    /// holds is kept as it is, and reads refuse it as they did.
    pub(crate) fn pick_replies(
        &self,
        after: Option<(String, u64)>,
        limit: usize,
    ) -> rusqlite::Result<ReplyBatch> {
        let (lineage, ordinal) = after.unwrap_or_default();
        let rows: Vec<MaintenanceRow> = self
            .tx
            .prepare(
                "SELECT lineage, ordinal, mid, entry_digest, raw, tag_rendered FROM harness_runner_entry
                 WHERE session_ref=?1 AND role='assistant' AND (lineage, ordinal) > (?2, ?3)
                 ORDER BY lineage, ordinal LIMIT ?4",
            )?
            .query_map(
                params![
                    self.session_ref,
                    lineage,
                    sql_i64(ordinal)? - i64::from(lineage.is_empty()),
                    sql_i64(limit)?
                ],
                |r| Ok((r.get(0)?, read_u64(r, 1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?)),
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let next = rows
            .last()
            .filter(|_| rows.len() == limit)
            .map(|(lineage, ordinal, ..)| (lineage.clone(), *ordinal));
        Ok(ReplyBatch {
            rows,
            next,
            reader: self.content_reader()?,
            found: Default::default(),
        })
    }

    /// Pick the replies named `mids` for [`Self::reseal_replies`]: the ones reads found
    /// on the digest of an earlier served form (`harness_content::EarlierSeals`). The
    /// batch has no cursor: it is the whole of what was found.
    pub(crate) fn pick_replies_named(&self, mids: &[String]) -> rusqlite::Result<ReplyBatch> {
        let mut rows: Vec<MaintenanceRow> = Vec::new();
        let mut pick = self.tx.prepare(
            "SELECT lineage, ordinal, mid, entry_digest, raw, tag_rendered FROM harness_runner_entry
             WHERE session_ref=?1 AND role='assistant' AND mid=?2",
        )?;
        for mid in mids {
            let found = pick
                .query_map(params![self.session_ref, mid], |r| {
                    Ok((
                        r.get(0)?,
                        read_u64(r, 1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<MaintenanceRow>>>()?;
            rows.extend(found);
        }
        Ok(ReplyBatch {
            rows,
            next: None,
            reader: self.content_reader()?,
            found: Default::default(),
        })
    }

    /// Apply a batch from [`Self::pick_replies`], as that doc describes, to each row that
    /// is still as picked: same lineage, ordinal, mid, digest, held body and
    /// `tag_rendered`. A row that changed is skipped and `changed` is set, so the caller
    /// runs the batch again.
    ///
    /// A reply is moved from either earlier served form: the uncleaned one (the stored
    /// message without the members its harness adds for its own bookkeeping, tags and
    /// all), or the one the earlier cleaning rule gave. When a moved reply's text differs from
    /// the one the earlier cleaning rule served, readers may hold that earlier text, so
    /// the session's history version rises by one in this same write (once for the
    /// batch) and they read the session again.
    pub(crate) fn reseal_replies(
        &self,
        codec: &dyn super::entry_codec::EntryCodec,
        batch: ReplyBatch,
        now: u64,
    ) -> rusqlite::Result<Released> {
        let ReplyBatch {
            rows,
            next,
            reader,
            found,
        } = batch;
        let profile = reader.profile();
        let replies = self.replies()?;
        let (mut released, mut kept, mut changed, mut retexted) = (0, 0, false, 0);
        let unreadable = |error: String| refusal(EntryError::ContentUnreadable(error));
        for (lineage, ordinal, mid, digest, raw, tag_rendered) in rows {
            if !self.maintenance_row_unchanged(
                &lineage,
                ordinal,
                &mid,
                &digest,
                &raw,
                tag_rendered,
            )? {
                changed = true;
                continue;
            }
            let body = match &raw {
                Some(raw) => serde_json::from_str::<serde_json::Value>(raw).map_err(|e| {
                    rusqlite::Error::FromSqlConversionFailure(4, Type::Text, Box::new(e))
                })?,
                None => match found.get(&mid) {
                    Some(body) => body.clone(),
                    None => {
                        kept += 1;
                        continue;
                    }
                },
            };
            let stripped =
                super::harness_content::served_message(profile, Cleaning::AsWritten, &body)
                    .map_err(unreadable)?;
            let cleaned =
                super::harness_content::served_message(profile, replies.at(ordinal), &body)
                    .map_err(unreadable)?;
            if super::harness_content::is_digest_of(&cleaned, &digest) || cleaned == stripped {
                continue;
            }
            let before = super::harness_content::served_cleaned_before(profile, &body)
                .map_err(unreadable)?;
            if !super::harness_content::is_digest_of(&stripped, &digest)
                && !super::harness_content::is_digest_of(&before, &digest)
            {
                kept += 1;
                continue;
            }
            if before != cleaned {
                retexted += 1;
            }
            let held = raw
                .is_some()
                .then(|| serde_json::to_string(&cleaned))
                .transpose()
                .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
            self.tx.execute(
                "UPDATE harness_runner_entry SET entry_digest=?4, raw=COALESCE(?5, raw)
                 WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3",
                params![
                    self.session_ref,
                    lineage,
                    sql_i64(ordinal)?,
                    super::harness_content::entry_digest(&cleaned),
                    held
                ],
            )?;
            self.tx.execute(
                "DELETE FROM harness_runner_entry_media WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3",
                params![self.session_ref, lineage, sql_i64(ordinal)?],
            )?;
            self.store_entry_description(
                &lineage,
                ordinal,
                &mid,
                codec.describe(&cleaned, tag_rendered),
            );
            self.rewrite_block_orders(&mid, profile, &cleaned)?;
            released += 1;
        }
        if retexted > 0 {
            self.raise_history_version(now)?;
        }
        Ok(Released {
            next,
            released,
            kept,
            changed,
            retexted,
        })
    }

    fn maintenance_row_unchanged(
        &self,
        lineage: &str,
        ordinal: u64,
        mid: &str,
        digest: &str,
        raw: &Option<String>,
        tag_rendered: bool,
    ) -> rusqlite::Result<bool> {
        self.tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM harness_runner_entry
            WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3 AND mid=?4
            AND entry_digest=?5 AND raw IS ?6 AND tag_rendered=?7)",
            params![
                self.session_ref,
                lineage,
                sql_i64(ordinal)?,
                mid,
                digest,
                raw,
                tag_rendered
            ],
            |r| r.get(0),
        )
    }

    /// How this session serves its model replies ([`crate::runner::SessionRecord::replies`]).
    /// A session with no record yet serves them as stored.
    pub(crate) fn replies(&self) -> rusqlite::Result<Replies> {
        if let Some(known) = self
            .content
            .and_then(|sources| sources.replies(self.session_ref))
        {
            return Ok(known);
        }
        // Only the members that decide it, so a record this build can't fully decode (one
        // a newer writer left) still answers.
        #[derive(serde::Deserialize)]
        struct Members {
            #[serde(default)]
            render_tags: bool,
            #[serde(default)]
            compaction: Option<serde::de::IgnoredAny>,
            #[serde(default)]
            frozen: crate::runner::Shared<serde_json::Map<String, serde_json::Value>>,
            #[serde(default)]
            signs_after: Option<u64>,
        }
        let Some(session) = self.session::<Members>()? else {
            return Ok(Replies::AS_WRITTEN);
        };
        let replies = crate::runner::replies_of(
            session.render_tags,
            session.compaction.is_some(),
            &session.frozen,
            session.signs_after,
        );
        if let Some(sources) = self.content {
            sources.remember_replies(self.session_ref, replies);
        }
        Ok(replies)
    }

    /// This session's harness reader, opened from its recorded locator.
    pub fn content_reader(
        &self,
    ) -> rusqlite::Result<std::sync::Arc<dyn super::harness_content::HarnessContent>> {
        self.recorded_reader()?.ok_or_else(|| {
            refusal(EntryError::ContentUnreadable(
                "no harness store recorded for the session".into(),
            ))
        })
    }

    /// [`Self::content_reader`], or `None` for a session without a recorded harness store, whose
    /// messages the runner holds itself.
    pub(crate) fn recorded_reader(
        &self,
    ) -> rusqlite::Result<Option<std::sync::Arc<dyn super::harness_content::HarnessContent>>> {
        let sources = self.content.ok_or_else(|| {
            refusal(EntryError::ContentUnreadable(
                "no harness store in this transaction".into(),
            ))
        })?;
        let reader = match sources.open_reader(self.session_ref) {
            Some(reader) => reader,
            None => {
                let Some(locator) = self.content_locator()? else {
                    return Ok(None);
                };
                sources
                    .reader(
                        self.session_ref,
                        &locator,
                        self.host_text_rules()?,
                        self.border()?.is_some(),
                    )
                    .map_err(|error| refusal(EntryError::ContentUnreadable(error)))?
            }
        };
        // Read again for every use: the reader stays open while a restart adds to them.
        if reader.leaves_out() {
            reader.leave_out(self.excluded_message_ids()?);
        }
        Ok(Some(reader))
    }

    /// The host messages a restart left behind, which the session never shows. Only the one
    /// member is read: an agent's record holds its whole plan beside it.
    pub(crate) fn excluded_message_ids(
        &self,
    ) -> rusqlite::Result<std::collections::BTreeSet<String>> {
        // A projection reads at least two members; the second only fills the array.
        Ok(self
            .session_projection::<(
                Option<std::collections::BTreeSet<String>>,
                serde::de::IgnoredAny,
            )>(&["$.excluded_message_ids", "$.lineage"])?
            .and_then(|(excluded, _)| excluded)
            .unwrap_or_default())
    }

    /// The host-text rules version the session was recorded with when it was created
    /// (`host::Launch::host_text_rules`), which says what its reader takes out of the
    /// messages it reads: 0 for a session recorded with none.
    pub(crate) fn host_text_rules(&self) -> rusqlite::Result<u32> {
        let rules: Option<i64> = self
            .tx
            .query_row(
                "SELECT json_extract(record,'$.launch.host_text_rules') FROM harness_runner_session WHERE session_ref=?1",
                params![self.session_ref],
                |r| r.get(0),
            )
            .optional()?
            .flatten();
        Ok(rules
            .and_then(|rules| u32::try_from(rules).ok())
            .unwrap_or(0))
    }

    /// Where this session's messages live in its harness's store, once recorded.
    pub fn content_locator(
        &self,
    ) -> rusqlite::Result<Option<super::harness_content::ContentLocator>> {
        let locator: Option<String> = self
            .tx
            .prepare_cached(
                "SELECT locator FROM harness_runner_content_source WHERE session_ref=?1",
            )?
            .query_row(params![self.session_ref], |r| r.get(0))
            .optional()?;
        locator
            .map(|locator| serde_json::from_str(&locator))
            .transpose()
            .map_err(|e| rusqlite::Error::FromSqlConversionFailure(0, Type::Text, Box::new(e)))
    }

    /// Pick up to `limit` message bodies the runner still holds, after `after` (a lineage
    /// and ordinal) and in key order, that [`Self::release_held`] may drop, with the
    /// cursor to continue from.
    pub(crate) fn pick_held(
        &self,
        codec: &dyn super::entry_codec::EntryCodec,
        after: Option<(String, u64)>,
        limit: usize,
    ) -> rusqlite::Result<ReplyBatch> {
        let (lineage, ordinal) = after.unwrap_or_default();
        let rows = self
            .tx
            .prepare(
                "SELECT lineage, ordinal, mid, entry_digest, raw, tag_rendered FROM harness_runner_entry
                 WHERE session_ref=?1 AND raw IS NOT NULL AND (lineage, ordinal) > (?2, ?3)
                 ORDER BY lineage, ordinal LIMIT ?4",
            )?
            .query_map(
                params![
                    self.session_ref,
                    lineage,
                    sql_i64(ordinal)? - i64::from(lineage.is_empty()),
                    sql_i64(limit)?
                ],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        read_u64(r, 1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, String>(4)?,
                        r.get::<_, bool>(5)?,
                    ))
                },
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let next = rows
            .last()
            .filter(|_| rows.len() == limit)
            .map(|(lineage, ordinal, ..)| (lineage.clone(), *ordinal));
        let mut candidates = Vec::new();
        for (lineage, ordinal, mid, digest, raw, tag_rendered) in rows {
            let value: serde_json::Value = serde_json::from_str(&raw).map_err(|e| {
                rusqlite::Error::FromSqlConversionFailure(4, Type::Text, Box::new(e))
            })?;
            if codec.decode(&value).native && super::harness_content::is_digest_of(&value, &digest)
            {
                candidates.push((lineage, ordinal, mid, digest, Some(raw), tag_rendered));
            }
        }
        Ok(ReplyBatch {
            rows: candidates,
            next,
            reader: self.content_reader()?,
            found: Default::default(),
        })
    }

    /// Drop each held body of a batch from [`Self::pick_held`] whose row is still as
    /// picked and that the harness holds too: its served form there, under the strip rule
    /// for that message, has the digest taken at intake. A message served with members
    /// its strip list now leaves out stays held, as do bodies the harness never stores
    /// and bodies whose copy there differs. A row that changed since the pick is skipped
    /// and sets `changed`.
    pub(crate) fn release_held(&self, batch: ReplyBatch) -> rusqlite::Result<Released> {
        let ReplyBatch {
            rows,
            next,
            reader,
            found,
        } = batch;
        let replies = self.replies()?;
        let (mut released, mut kept, mut changed) = (0, 0, false);
        for (lineage, ordinal, mid, digest, raw, tag_rendered) in &rows {
            if !self.maintenance_row_unchanged(
                lineage,
                *ordinal,
                mid,
                digest,
                raw,
                *tag_rendered,
            )? {
                changed = true;
                continue;
            }
            let stored: serde_json::Value =
                serde_json::from_str(raw.as_deref().unwrap()).map_err(|e| {
                    rusqlite::Error::FromSqlConversionFailure(4, Type::Text, Box::new(e))
                })?;
            // A message served with a member its profile now strips keeps its body: the
            // host may still rewrite that member, and a digest only detects the change,
            // it can't restore what was served.
            if super::harness_content::carries_stripped(reader.profile(), &stored)
                .map_err(|error| refusal(EntryError::ContentUnreadable(error)))?
            {
                kept += 1;
                tracing::info!(target: "runner", session = self.session_ref, %mid, "a message served before its strip list was adopted keeps its body");
                continue;
            }
            let same = found.get(mid).is_some_and(|live| {
                let cleaning = replies.at(*ordinal);
                super::harness_content::served_if_unchanged(
                    reader.profile(),
                    cleaning,
                    live,
                    digest,
                )
                .is_ok_and(|served| served.is_some())
            });
            if !same {
                kept += 1;
                tracing::warn!(target: "runner", session = self.session_ref, %mid, "a held message differs from the harness's copy; keeping the runner's copy");
                continue;
            }
            self.tx.execute(
                "UPDATE harness_runner_entry SET raw=NULL
                 WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3",
                params![self.session_ref, lineage, sql_i64(*ordinal)?],
            )?;
            released += 1;
        }
        Ok(Released {
            next,
            released,
            kept,
            changed,
            retexted: 0,
        })
    }

    /// Record where this session's messages live. A changed locator replaces the old
    /// one and drops its open reader.
    pub fn put_content_locator(
        &self,
        locator: &super::harness_content::ContentLocator,
    ) -> rusqlite::Result<()> {
        let encoded = serde_json::to_string(locator)
            .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
        let changed = self.tx.execute(
            "INSERT INTO harness_runner_content_source(session_ref,harness,locator) VALUES (?1,?2,?3)
             ON CONFLICT(session_ref) DO UPDATE SET harness=excluded.harness, locator=excluded.locator
             WHERE locator IS NOT excluded.locator",
            params![self.session_ref, locator.harness(), encoded],
        )?;
        if changed > 0 {
            if let Some(sources) = self.content {
                sources.forget(self.session_ref);
            }
        }
        Ok(())
    }
}

impl Tx<'_> {
    pub(crate) fn pi_seal_boundary(&self) -> rusqlite::Result<Option<u64>> {
        self.tx.prepare_cached("SELECT json_extract(record,'$.pi_seal_boundary') FROM harness_runner_session WHERE session_ref=?1")?
            .query_row([self.session_ref],
            |row| read_optional_u64(row, 0),
        ).optional().map(Option::flatten)
    }

    fn set_pi_seal_boundary(&self, ordinal: u64) -> rusqlite::Result<()> {
        self.tx.execute(
            "UPDATE harness_runner_session SET record=json_set(record,'$.pi_seal_boundary',?2)
             WHERE session_ref=?1 AND json_type(record,'$.pi_seal_boundary') IS NULL",
            params![self.session_ref, sql_i64(ordinal)?],
        )?;
        Ok(())
    }

    /// Classify only the messages being mapped. A window's position in a host read
    /// is not its message ordinal: markers and runner-only entries can shift it.
    pub(crate) fn pi_api_sealed_messages(
        &self,
        mids: &[&str],
    ) -> rusqlite::Result<std::collections::HashSet<String>> {
        let Some(boundary) = self.pi_seal_boundary()? else {
            return Ok(Default::default());
        };
        if boundary == 0 {
            return Ok(mids.iter().map(|mid| (*mid).to_owned()).collect());
        }
        // Start from the requested ids and probe the index, rather than scan the
        // session's part of the index to find the ids in this one window.
        self.tx.prepare_cached(
            "SELECT i.mid FROM json_each(?2) requested CROSS JOIN harness_runner_message_index i
             WHERE i.session_ref=?1 AND i.mid=requested.value AND i.ordinal>=?3",
        )?.query_map(params![self.session_ref, super::encode(&mids)?, sql_i64(boundary)?], |row| row.get(0))?.collect()
    }

    /// Create a lineage's catalog and window rows. Lineage ids are never reused, so rows
    /// already present were made for this same lineage, by a moved session's adoption
    /// cut anchoring it before its first message, and are kept as they are.
    /// Create a history line's rows if they don't exist. A line's first entry takes
    /// ordinal 1 (llm-runner counts from 1; a read from 0 means the first entry), or the
    /// one after the border of a session whose closed messages are in sealed files.
    pub fn create_lineage(&self, lineage: &str) -> rusqlite::Result<()> {
        let created = self.tx.execute(
            "INSERT OR IGNORE INTO harness_runner_lineage(session_ref,lineage,entry_count) VALUES (?1,?2,1)",
            params![self.session_ref, lineage],
        )?;
        self.tx.execute(
            "INSERT OR IGNORE INTO harness_runner_window(session_ref,lineage,first_ordinal) VALUES (?1,?2,1)",
            params![self.session_ref, lineage],
        )?;
        if created > 0 {
            self.start_after_border(lineage)?;
        }
        Ok(())
    }

    pub fn entry_catalog(&self, lineage: &str) -> rusqlite::Result<Catalog> {
        self.tx
            .prepare_cached(
                "SELECT lineage, entry_count, host_count, last_mid,
                last_assistant_ordinal, latest_attributed_run, source_epoch,
                source_revision, source_cursor, tagged_through, projection_through
            FROM harness_runner_lineage WHERE session_ref=?1 AND lineage=?2",
            )?
            .query_row(params![self.session_ref, lineage], |r| {
                Ok(Catalog {
                    lineage: r.get(0)?,
                    first_ordinal: self.window_first(lineage)?,
                    end: read_u64(r, 1)?,
                    host_count: read_u64(r, 2)?,
                    last_mid: r.get(3)?,
                    last_assistant_ordinal: read_optional_u64(r, 4)?,
                    latest_attributed_run: r.get(5)?,
                    source_epoch: r.get(6)?,
                    source_revision: r.get(7)?,
                    source_cursor: r.get(8)?,
                    tagged_through: read_optional_u64(r, 9)?,
                    projection_through: read_optional_u64(r, 10)?,
                })
            })
            .optional()?
            .ok_or_else(|| refusal(EntryError::UnknownLineage))
    }

    /// Allocate only from the catalog in the caller's session-serialized transaction.
    /// Duplicate MIDs refuse; retries must verify existing content before appending.
    /// The messages are OpenCode 2 rows.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn append_entries(
        &self,
        lineage: &str,
        inputs: &[EntryInput<'_>],
        source: SourceCheckpoint<'_>,
    ) -> rusqlite::Result<u64> {
        self.append_entries_as(
            crate::compaction::OPENCODE2_SERIALIZER_PROFILE,
            lineage,
            inputs,
            source,
        )
    }

    /// [`Self::append_entries`] for messages of the serializer profile `profile`.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn append_entries_as(
        &self,
        profile: &str,
        lineage: &str,
        inputs: &[EntryInput<'_>],
        source: SourceCheckpoint<'_>,
    ) -> rusqlite::Result<u64> {
        for input in inputs {
            if input.raw.len() > MAX_ENTRY_BYTES {
                return Err(refusal(EntryError::StorageTooLarge {
                    bytes: input.raw.len(),
                }));
            }
        }
        let values: Vec<serde_json::Value> = inputs
            .iter()
            .map(|input| serde_json::from_str(input.raw))
            .collect::<Result<_, _>>()
            .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
        let codec = super::entry_codec::for_profile(profile)?;
        let decoded: Vec<_> = values.iter().map(|value| codec.decode(value)).collect();
        self.append_decoded_entries(lineage, inputs, &decoded.iter().collect::<Vec<_>>(), source)
    }

    pub(super) fn append_decoded_entries(
        &self,
        lineage: &str,
        inputs: &[EntryInput<'_>],
        decoded: &[&super::entry_codec::DecodedEntry<'_>],
        source: SourceCheckpoint<'_>,
    ) -> rusqlite::Result<u64> {
        if inputs.len() != decoded.len() {
            return Err(rusqlite::Error::InvalidQuery);
        }
        let catalog = self.entry_catalog(lineage)?;
        let start = catalog.end;
        let mut needs_pi_boundary = decoded
            .first()
            .is_some_and(|entry| entry.codec.profile() == crate::compaction::PI_SERIALIZER_PROFILE)
            && self.pi_seal_boundary()?.is_none();
        let mut needs_media_boundary = self.media_size_boundary()?.is_none();
        let replies = self.replies()?;
        // Summaries that do not describe exactly the entries before this append (rows
        // stored before summaries existed, or a reset catalog) are rebuilt first.
        if catalog.projection_through != Some(start) {
            self.rebuild_projections(lineage, start)?;
        }
        // A message the harness stores is kept only as an index row once the session's
        // harness store is known, so a read can always get its body back. Every host
        // stores a message before the runner hears of it: OpenCode 2 writes its rows
        // before the plugin sees it finished, Claude Code's journal holds it before it is
        // handed over, and Pi 1.5 writes an entry to its journal in the same call that
        // adds it to the session (buffering only until the session's first user or
        // assistant message), while the extension hands entries over only at a model
        // request or a turn's end, after that message. A body is kept only while the
        // session's harness store isn't known yet.
        let readable = self.content_locator()?.is_some();
        let mut host_count = catalog.host_count;
        let mut assistant = catalog.last_assistant_ordinal;
        let mut run = catalog.latest_attributed_run.as_deref();
        let mut last = catalog.last_mid.as_deref();
        // The highest part number given through the message before each one stored here,
        // which its own numbers follow (`message_numbers`).
        let mut through = self.numbers_before_append(start.saturating_sub(1), last)?;
        let translated_tail =
            super::super::harness_move::seed_with_floor(self.tx, self.session_ref, lineage)?;
        if let Some((seed, source_floor)) = &translated_tail {
            if last == Some(seed.tail_mid.as_str()) && start == seed.tail_ordinal + 1 {
                through = if source_floor.is_some() {
                    // If the kept message has no tags, the prior index rows may
                    // have positional numbers from behind the cut, not its checkpoint.
                    Some(seed.checkpoint_after_tail())
                } else {
                    through.max(Some(seed.tag_floor))
                };
            }
        }
        // A message from another harness keeps the time it was first written. The files that a
        // change of harness writes can't always say it.
        let mids: Vec<&str> = inputs.iter().map(|input| input.mid).collect();
        self.return_moved_messages(&mids)?;
        self.keep_sends_of(&mids);
        let bodies = decoded.iter().map(|entry| entry.value);
        self.carry_sends(&mids.iter().copied().zip(bodies).collect::<Vec<_>>())?;
        self.return_kept_calls(&mids)?;
        let moved_at = self.moved_times(&mids)?;
        let mut own_signs = false;
        for (offset, input) in inputs.iter().enumerate() {
            let written_at = moved_at.get(input.mid).copied().unwrap_or(input.written_at);
            if input.raw.len() > MAX_ENTRY_BYTES {
                return Err(refusal(EntryError::StorageTooLarge {
                    bytes: input.raw.len(),
                }));
            }
            if input.mid.is_empty() {
                return Err(refusal(EntryError::Invalid("empty message id")));
            }
            serde_json::from_str::<&RawValue>(input.raw)
                .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
            let ordinal = start
                .checked_add(offset as u64)
                .filter(|n| *n < i64::MAX as u64)
                .ok_or_else(|| refusal(EntryError::Invalid("ordinal overflow")))?;
            // The served form: the message without the members its profile's strip list
            // leaves out. Its digest is the one every later read is checked against.
            let codec = decoded[offset].codec;
            let stripped = super::harness_content::served_message(
                codec.profile(),
                replies.at(ordinal),
                decoded[offset].value,
            )
            .map_err(|error| refusal(EntryError::ContentUnreadable(error)))?;
            let stripped = (&stripped != decoded[offset].value).then_some(stripped);
            let served_raw = match &stripped {
                Some(served) => std::borrow::Cow::Owned(
                    serde_json::to_string(served)
                        .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?,
                ),
                None => std::borrow::Cow::Borrowed(input.raw),
            };
            let entry_digest = match &stripped {
                Some(served) => {
                    std::borrow::Cow::Owned(super::harness_content::entry_digest(served))
                }
                None => std::borrow::Cow::Borrowed(input.entry_digest),
            };
            let served = stripped.as_ref().unwrap_or(decoded[offset].value);
            if input.role == "assistant" {
                self.rewrite_block_orders(input.mid, codec.profile(), served)?;
            }
            own_signs |= replies.at(ordinal) == Cleaning::CopiedNumbers
                && served_raw.contains('§')
                && super::harness_content::has_own_signs(codec.profile(), served);
            // Readers get the step with its pictures. Its digest above stays the one of the body
            // alone, by which every later read knows the step. While the runner can't read the
            // harness's store it keeps the body itself, serves it as it is and records no pictures:
            // what a reader got once must stay the same.
            let from_harness = readable && decoded[offset].native;
            let shown_raw = match decoded[offset].pictures.as_ref().filter(|_| from_harness) {
                Some(pictures) => {
                    self.put_step_pictures(input.mid, entry_digest.as_ref(), pictures)?;
                    let mut shown = decoded[offset].value.clone();
                    pictures.show(&mut shown);
                    std::borrow::Cow::Owned(shown.to_string())
                }
                None => std::borrow::Cow::Borrowed(served_raw.as_ref()),
            };
            let stored_raw = if from_harness {
                self.fresh
                    .borrow_mut()
                    .insert(input.mid.to_owned(), shown_raw.to_string());
                None
            } else {
                Some(served_raw.as_ref())
            };
            self.tx.prepare_cached("INSERT INTO harness_runner_entry
                (session_ref,lineage,ordinal,mid,raw,written_at,role,parent_mid,origin,
                 host_semantic_digest,entry_digest,run_id,delivered_as,anchor_mid,tag_rendered,raw_bytes)
                VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16)")?
                    .execute(params![
                    self.session_ref,
                    lineage,
                    sql_i64(ordinal)?,
                    input.mid,
                    stored_raw,
                    sql_i64(written_at)?,
                    input.role,
                    input.parent_mid,
                    input.origin,
                    input.host_semantic_digest,
                    entry_digest.as_ref(),
                    input.run_id,
                    input.delivered_as,
                    input.anchor_mid,
                    input.tag_rendered,
                    sql_i64(shown_raw.len())?
                ],
            )?;
            // A message stored again after a move to a new line removed its entry takes its
            // new number here (`Tx::line_assignment`); a message keeping its number, as the
            // survivors of such a move do, keeps its row as it was.
            // Rebuilding a line can reinsert already indexed messages; only the
            // first new message fixes the seal boundary for a pre-upgrade session.
            if needs_pi_boundary && self.message_assignment(input.mid)?.is_none() {
                self.set_pi_seal_boundary(ordinal)?;
                needs_pi_boundary = false;
            }
            if needs_media_boundary && self.message_assignment(input.mid)?.is_none() {
                self.set_media_size_boundary(ordinal)?;
                needs_media_boundary = false;
            }
            self.tx.prepare_cached("INSERT INTO harness_runner_message_index(session_ref,mid,ordinal,written_at) VALUES (?1,?2,?3,?4) ON CONFLICT(session_ref,mid) DO UPDATE SET ordinal=excluded.ordinal,written_at=excluded.written_at WHERE ordinal<>excluded.ordinal")?.execute(params![self.session_ref,input.mid,sql_i64(ordinal)?,sql_i64(written_at)?])?;
            // An entry the runner wrote itself is no message of the host's transcript, so
            // none of its parts is numbered.
            let counted = if input.origin == "host" {
                self.count_numbered_parts(codec, decoded[offset].value, input.mid, written_at)?
            } else {
                Some(0)
            };
            through = match &translated_tail {
                Some((seed, _)) if input.mid == seed.tail_mid && ordinal == seed.tail_ordinal => {
                    // This entry already has its source part numbers. Its
                    // successor still starts above the move's numbering checkpoint.
                    Some(seed.checkpoint_after_tail())
                }
                _ => self.put_message_numbers(ordinal, input.mid, through, counted)?,
            };
            // The receipt of a send that rode a result this message holds names it from now on.
            if input.origin == "host" {
                let held = codec.held_results(decoded[offset].value);
                self.name_ride_rows(lineage, ordinal, input.mid, &held)?;
            }
            if let Some(run) = input.run_id {
                self.count_step_facts(&crate::runner::step_events::RecordedStep {
                    lineage,
                    ordinal,
                    mid: input.mid,
                    run_id: run,
                    row: decoded[offset].value,
                    facts: &decoded[offset].run_facts,
                })?;
            }
            #[cfg(any(test, feature = "test-seams"))]
            visit(|v| {
                v.written_rows += 1;
                v.written_bytes += input.raw.len();
            });
            self.store_entry_description(
                lineage,
                ordinal,
                input.mid,
                codec.describe(
                    stripped.as_ref().unwrap_or(decoded[offset].value),
                    input.tag_rendered,
                ),
            );
            host_count += u64::from(input.origin == "host");
            // Host reply cursors drive request rendering and provisional-row repair. A
            // runner-only final answer has no native row those operations may inspect.
            if input.role == "assistant" && input.origin == "host" {
                assistant = Some(ordinal);
                // A reply of the model's past the messages a restore's repair kept: their
                // calls are all behind it (`restore_calls`).
                self.reply_stored_past_restore(input.mid, ordinal)?;
            }
            if input.run_id.is_some() {
                run = input.run_id;
            }
            last = Some(input.mid);
        }
        if own_signs {
            self.note_own_signs()?;
        }
        let count = start + inputs.len() as u64;
        self.tx.prepare_cached("UPDATE harness_runner_window SET row_count=row_count+?3 WHERE session_ref=?1 AND lineage=?2")?.execute(params![self.session_ref,lineage,sql_i64(inputs.len())?])?;
        self.project_decoded_appended(lineage, start, inputs, decoded)?;
        self.tx
            .prepare_cached(
                "UPDATE harness_runner_lineage SET entry_count=?3, host_count=?4,
                last_mid=?5, last_assistant_ordinal=?6, latest_attributed_run=?7,
                source_epoch=?8, source_revision=?9, source_cursor=?10, projection_through=?3
            WHERE session_ref=?1 AND lineage=?2",
            )?
            .execute(params![
                self.session_ref,
                lineage,
                sql_i64(count)?,
                sql_i64(host_count)?,
                last,
                optional_sql_i64(assistant)?,
                run,
                source.epoch,
                source.revision,
                source.cursor
            ])?;
        Ok(count)
    }

    /// Compute and store an entry's descriptor record and media index rows from its
    /// full bytes, the one time they are decoded and hashed. A record that cannot be
    /// computed is logged and left out rather than refusing the entry: a descriptors
    /// read computes a missing record from the stored body once, the same way.
    /// `tag_rendered` is the entry's producing-run bit, which decides cleaning. The
    /// message is described by its session's own codec, as intake describes it.
    pub(crate) fn describe_entry(
        &self,
        lineage: &str,
        ordinal: u64,
        mid: &str,
        raw: &str,
        tag_rendered: bool,
    ) {
        let described = serde_json::from_str::<serde_json::Value>(raw)
            .map_err(|e| e.to_string())
            .and_then(|message| match self.entry_harness() {
                Ok(Some(harness)) => super::entry_codec::for_harness(&harness)
                    .map_err(|e| e.to_string())?
                    .describe(&message, tag_rendered),
                Ok(None) => Err("the session has no record to name its host".to_owned()),
                Err(error) => Err(error.to_string()),
            });
        self.store_entry_description(lineage, ordinal, mid, described);
    }

    /// The harness this session's entries are stored under ([`Self::describe_entry`]),
    /// `None` for a session with no record.
    pub(super) fn entry_harness(&self) -> rusqlite::Result<Option<String>> {
        Ok(self
            .tx
            .query_row(
                "SELECT json_extract(record,'$.harness') FROM harness_runner_session WHERE session_ref=?1",
                [self.session_ref],
                |r| r.get(0),
            )
            .optional()?
            .flatten())
    }

    fn store_entry_description(
        &self,
        lineage: &str,
        ordinal: u64,
        mid: &str,
        described: super::entry_codec::Description,
    ) {
        let outcome = match described {
            Ok((described, parts, media)) => self
                .put_entry_media(lineage, ordinal, &described, &parts)
                .and_then(|()| self.put_media_index(lineage, mid, &media))
                .map_err(|e| e.to_string()),
            Err(error) => Err(error),
        };
        if let Err(error) = outcome {
            tracing::warn!(target: "runner", reason = "entry_descriptors_unrecorded", ordinal, %error, "descriptor record not stored with the entry");
        }
    }

    /// The JSON value at `path` (an SQLite JSON path) in the stored message `mid` of
    /// `lineage`, as text, when the runner holds that message's body: one payload of one
    /// message, with nothing else of the message returned (`Some(None)` when `path`
    /// names nothing). `None` when the runner doesn't hold the body: the caller reads it
    /// back from the harness after its transaction and takes the value with
    /// [`Self::json_value`]. It counts as one body read.
    pub fn held_entry_value(
        &self,
        lineage: &str,
        mid: &str,
        path: &str,
    ) -> rusqlite::Result<Option<Option<String>>> {
        let held: Option<Option<String>> = self
            .tx
            .query_row(
                "SELECT json_extract(raw, ?4) FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND mid=?3 AND raw IS NOT NULL",
                params![self.session_ref, lineage, mid, path],
                |r| r.get(0),
            )
            .optional()?;
        #[cfg(any(test, feature = "test-seams"))]
        if let Some(Some(value)) = &held {
            visit(|v| {
                v.body_rows += 1;
                v.body_bytes += value.len();
            });
        }
        Ok(held)
    }

    /// The JSON value at `path` (an SQLite JSON path) in `raw`, a message body read back
    /// from the harness, as text. It counts as one body read.
    pub(crate) fn json_value(&self, raw: &str, path: &str) -> rusqlite::Result<Option<String>> {
        let value: Option<String> =
            self.tx
                .query_row("SELECT json_extract(?1, ?2)", params![raw, path], |r| {
                    r.get(0)
                })?;
        #[cfg(any(test, feature = "test-seams"))]
        if let Some(value) = &value {
            visit(|v| {
                v.body_rows += 1;
                v.body_bytes += value.len();
            });
        }
        Ok(value)
    }

    pub fn entry_ordinal(&self, lineage: &str, mid: &str) -> rusqlite::Result<Option<u64>> {
        self.tx.prepare_cached("SELECT ordinal FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND mid=?3")?.query_row(params![self.session_ref, lineage, mid], |r| read_u64(r, 0)).optional()
    }

    /// Metadata only, newest first. The cursor and limit bound work even on a
    /// history with no assistant reply. The caller fetches only assistant bodies.
    pub(crate) fn media_reply_page(
        &self,
        lineage: &str,
        before: u64,
        limit: u32,
    ) -> rusqlite::Result<Vec<(u64, String, bool)>> {
        self.tx
            .prepare_cached(
                "SELECT ordinal,mid,role='assistant' AND origin='host' FROM harness_runner_entry
             WHERE session_ref=?1 AND lineage=?2 AND ordinal<?3 ORDER BY ordinal DESC LIMIT ?4",
            )?
            .query_map(
                params![
                    self.session_ref,
                    lineage,
                    sql_i64(before.min(i64::MAX as u64))?,
                    limit
                ],
                |row| Ok((read_u64(row, 0)?, row.get(1)?, row.get(2)?)),
            )?
            .collect()
    }

    /// The following native message ids, skipping the runner's own side rows.
    /// Pi stores one result per call, and Claude Code stores them together.
    pub(crate) fn media_result_mids(
        &self,
        lineage: &str,
        after: u64,
        count: usize,
    ) -> rusqlite::Result<Vec<String>> {
        self.tx
            .prepare_cached(
                "SELECT mid FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2
             AND ordinal>?3 AND origin='host' ORDER BY ordinal LIMIT ?4",
            )?
            .query_map(
                params![
                    self.session_ref,
                    lineage,
                    sql_i64(after)?,
                    sql_i64(count as u64)?
                ],
                |row| row.get(0),
            )?
            .collect()
    }

    /// The ordinals of the entries on `lineage` that the runner wrote itself (origin
    /// `runner`) at or below `through`, lowest first. The host's transcript doesn't hold
    /// them, so a mapping of the host's messages numbers its entries without them. The
    /// query reads the origin index alone, so its cost follows how many such entries the
    /// line holds, not how long the line is, and no message body is read.
    pub(crate) fn runner_written_through(
        &self,
        lineage: &str,
        through: u64,
    ) -> rusqlite::Result<Vec<u64>> {
        let mut query = self.tx.prepare(RUNNER_WRITTEN)?;
        let ordinals = query
            .query_map(
                params![
                    self.session_ref,
                    lineage,
                    sql_i64(through.min(i64::MAX as u64))?
                ],
                |row| read_u64(row, 0),
            )?
            .collect();
        ordinals
    }

    /// The first and the newest ordinal the index holds on `lineage`.
    pub(crate) fn entry_bounds(&self, lineage: &str) -> rusqlite::Result<Option<(u64, u64)>> {
        self.tx
            .query_row(
                "SELECT ordinal, (SELECT MAX(ordinal) FROM harness_runner_entry
                     WHERE session_ref=?1 AND lineage=?2)
                 FROM harness_runner_entry
                 WHERE session_ref=?1 AND lineage=?2 ORDER BY ordinal LIMIT 1",
                params![self.session_ref, lineage],
                |row| Ok((read_u64(row, 0)?, read_u64(row, 1)?)),
            )
            .optional()
    }

    /// The greatest ordinal after `from` whose entry's id sorts below `mid`, a message the
    /// index doesn't hold on `lineage`. The message sits right after that entry, so every
    /// entry after it sorts above `mid`. Nothing is asked of the entries before that one: a
    /// session moved in from another host keeps older ids that sort anywhere, and messages
    /// written within milliseconds of each other can be indexed with their ids swapped.
    ///
    /// From 0 it reads every id below `mid` in the `mid` index; from a later ordinal only
    /// the entries after it.
    pub(crate) fn highest_below(
        &self,
        lineage: &str,
        mid: &str,
        from: u64,
    ) -> rusqlite::Result<Option<u64>> {
        let below: Option<i64> = if from == 0 {
            self.tx.query_row(
                "SELECT MAX(ordinal) FROM harness_runner_entry
                 WHERE session_ref=?1 AND lineage=?2 AND mid<?3",
                params![self.session_ref, lineage, mid],
                |row| row.get(0),
            )?
        } else {
            // `+mid` keeps SQLite from choosing the `mid` index here.
            self.tx.query_row(
                "SELECT MAX(ordinal) FROM harness_runner_entry
                 WHERE session_ref=?1 AND lineage=?2 AND ordinal>?4 AND +mid<?3",
                params![self.session_ref, lineage, mid, sql_i64(from)?],
                |row| row.get(0),
            )?
        };
        Ok(below.map(|below| below as u64))
    }

    /// The place right after the entry at `below` (0: before every entry): the ordinal of
    /// the entry a message there sits just before (one past the line's newest when none
    /// follows), and the write times of its neighbours, so the caller can check them
    /// against the message's own.
    pub(crate) fn placed_after(&self, lineage: &str, below: u64) -> rusqlite::Result<Placed> {
        let written_at = |ordinal: u64| -> rusqlite::Result<Option<u64>> {
            self.tx
                .query_row(
                    "SELECT written_at FROM harness_runner_entry
                     WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3",
                    params![self.session_ref, lineage, sql_i64(ordinal)?],
                    |row| read_u64(row, 0),
                )
                .optional()
        };
        Ok(Placed {
            before: below + 1,
            previous_written_at: if below == 0 { None } else { written_at(below)? },
            next_written_at: written_at(below + 1)?,
        })
    }

    /// The id and stored checksum of the entry at `ordinal`, without reading its body.
    pub(crate) fn entry_identity(
        &self,
        lineage: &str,
        ordinal: u64,
    ) -> rusqlite::Result<Option<(String, String)>> {
        self.tx.prepare_cached("SELECT mid,entry_digest FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3")?
            .query_row(params![self.session_ref, lineage, sql_i64(ordinal)?], |r| Ok((r.get(0)?, r.get(1)?))).optional()
    }

    /// The run that message `ordinal` belongs to.
    pub(crate) fn entry_run(
        &self,
        lineage: &str,
        ordinal: u64,
    ) -> rusqlite::Result<Option<String>> {
        self.tx
            .prepare_cached(
                "SELECT run_id FROM harness_runner_entry
                 WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3",
            )?
            .query_row(
                params![self.session_ref, lineage, sql_i64(ordinal)?],
                |row| row.get(0),
            )
            .optional()
            .map(Option::flatten)
    }

    pub fn entry_size(&self, lineage: &str, ordinal: u64) -> rusqlite::Result<Option<usize>> {
        self.tx.prepare_cached("SELECT raw_bytes FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3")?
            .query_row(params![self.session_ref,lineage,sql_i64(ordinal)?], |r| read_usize(r, 0)).optional()
    }

    pub(crate) fn media_entry_size(
        &self,
        lineage: &str,
        mid: &str,
    ) -> rusqlite::Result<Option<usize>> {
        self.tx.query_row("SELECT raw_bytes FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND mid=?3 AND origin='host'",
            params![self.session_ref, lineage, mid], |row| read_usize(row, 0)).optional()
    }

    pub fn entry_by_mid(&self, lineage: &str, mid: &str) -> rusqlite::Result<Option<Entry>> {
        self.entry_index_by_mid(lineage, mid)
            .and_then(|e| self.hydrate_one(e))
    }

    /// [`Self::entry_by_mid`]'s index row, its body there only when the runner holds it:
    /// the caller reads the rest back from the harness after its transaction
    /// ([`Tx::body_read`]).
    pub fn entry_index_by_mid(&self, lineage: &str, mid: &str) -> rusqlite::Result<Option<Entry>> {
        self.tx.query_row(&format!("SELECT {COLUMNS} FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND mid=?3"),
            params![self.session_ref, lineage, mid], extract).optional()
    }

    /// The message id at `ordinal`, from the entry's index columns; no body is read.
    pub(crate) fn entry_mid(
        &self,
        lineage: &str,
        ordinal: u64,
    ) -> rusqlite::Result<Option<String>> {
        self.tx
            .prepare_cached("SELECT mid FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3")?
                .query_row(params![self.session_ref, lineage, sql_i64(ordinal)?],
                |r| r.get(0),
            )
            .optional()
    }

    /// The index rows of the entries for `mids` on `lineage` that the store holds, their
    /// bodies there only where the runner holds them: the caller reads the rest back from
    /// the harness after its transaction. A mid the store doesn't hold is left out.
    pub(crate) fn entry_indexes_by_mid(
        &self,
        lineage: &str,
        mids: &[&str],
    ) -> rusqlite::Result<Vec<Entry>> {
        let mut query = self.tx.prepare(&format!("SELECT {COLUMNS} FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND mid=?3"))?;
        let mut found = Vec::new();
        for mid in mids {
            if let Some(entry) = query
                .query_row(params![self.session_ref, lineage, mid], extract)
                .optional()?
            {
                found.push(entry);
            }
        }
        Ok(found)
    }

    /// What `mids` were taken in as. A mid the store doesn't hold is left out.
    pub(crate) fn entry_digests(
        &self,
        lineage: &str,
        mids: &[&str],
    ) -> rusqlite::Result<Vec<TakenIn>> {
        let mut query = self.tx.prepare_cached(
            "SELECT mid,ordinal,entry_digest FROM harness_runner_entry
             WHERE session_ref=?1 AND lineage=?2 AND mid=?3",
        )?;
        let mut found = Vec::with_capacity(mids.len());
        for mid in mids {
            let entry = query.query_row(params![self.session_ref, lineage, mid], |row| {
                Ok(TakenIn {
                    mid: row.get(0)?,
                    ordinal: read_u64(row, 1)?,
                    digest: row.get(2)?,
                })
            });
            found.extend(entry.optional()?);
        }
        Ok(found)
    }

    /// Store the new served bytes of an OpenCode row without moving its place on the
    /// line or counting another delivery or step. An event about an unchanged entry
    /// (or an entry not yet indexed) is not a transcript change.
    pub(crate) fn reseal_opencode2_edit(
        &self,
        lineage: &str,
        mid: &str,
        body: &serde_json::Value,
        replies: Replies,
        retry_free_seals: bool,
    ) -> rusqlite::Result<Option<u64>> {
        use super::harness_content::{entry_digest, served_if_unchanged, served_message};
        let profile = crate::compaction::OPENCODE2_SERIALIZER_PROFILE;
        let unreadable = |error| refusal(EntryError::ContentUnreadable(error));
        let Some(entry) = self.entry_index_by_mid(lineage, mid)? else {
            return Ok(None);
        };
        let cleaning = replies.at(entry.ordinal);
        if entry.origin != "host"
            || served_if_unchanged(profile, cleaning, body, &entry.entry_digest)
                .map_err(unreadable)?
                .is_some()
        {
            return Ok(None);
        }
        let mut served = served_message(profile, cleaning, body).map_err(unreadable)?;
        if retry_free_seals {
            super::harness_content::omit_opencode2_retry(&mut served);
        }
        let raw = served.to_string();
        let ordinal = sql_i64(entry.ordinal)?;
        self.tx.execute(
            "UPDATE harness_runner_entry
             SET entry_digest=?4, raw=CASE WHEN raw IS NOT NULL THEN ?5 END, raw_bytes=?6
             WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3",
            params![
                self.session_ref,
                lineage,
                ordinal,
                entry_digest(&served),
                raw,
                sql_i64(raw.len())?
            ],
        )?;
        self.tx.execute(
            "DELETE FROM harness_runner_entry_media WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3",
            params![self.session_ref, lineage, ordinal],
        )?;
        self.tx.execute(
            "DELETE FROM harness_runner_media WHERE session_ref=?1 AND lineage=?2 AND mid=?3",
            params![self.session_ref, lineage, mid],
        )?;
        self.describe_entry(lineage, entry.ordinal, mid, &raw, entry.tag_rendered);
        if entry.role == "assistant" {
            self.rewrite_block_orders(mid, profile, &served)?;
            if cleaning == Cleaning::CopiedNumbers
                && super::harness_content::has_own_signs(profile, &served)
            {
                self.note_own_signs()?;
            }
        }
        Ok(Some(entry.ordinal))
    }

    /// The index rows of run `run_id`'s entries on `lineage` and of every entry between
    /// them, oldest first, followed by the one entry after the run's last: the message
    /// holding the results of the run's last calls can belong to the next run. Bodies are
    /// there only where the runner holds them, as [`Self::entry_indexes_by_mid`] gives
    /// them. Empty for a run that stored no entry.
    pub(crate) fn run_entry_window(
        &self,
        lineage: &str,
        run_id: &str,
    ) -> rusqlite::Result<Vec<Entry>> {
        let mut query = self.tx.prepare(&format!(
            "SELECT {COLUMNS} FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 \
             AND ordinal>=(SELECT MIN(ordinal) FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND run_id=?3) \
             AND ordinal<=(SELECT MAX(ordinal)+1 FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND run_id=?3) \
             ORDER BY ordinal"
        ))?;
        let found: rusqlite::Result<Vec<_>> = query
            .query_map(params![self.session_ref, lineage, run_id], extract)?
            .collect();
        #[cfg(any(test, feature = "test-seams"))]
        if let Ok(rows) = &found {
            crate::runner::tests_sweep_cost::count("run window rows with bodies", rows.len());
        }
        found
    }

    /// The id and ordinal of the newest assistant entry on `lineage`, at or before ordinal
    /// `at_most` when one is given, from the index columns alone: no body is read. `None`
    /// when the line holds none.
    pub fn newest_assistant_entry(
        &self,
        lineage: &str,
        at_most: Option<u64>,
    ) -> rusqlite::Result<Option<(String, u64)>> {
        let at_most = i64::try_from(at_most.unwrap_or(i64::MAX as u64)).unwrap_or(i64::MAX);
        self.tx.query_row("SELECT mid,ordinal FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND role='assistant' AND ordinal<=?3 ORDER BY ordinal DESC LIMIT 1",
            params![self.session_ref, lineage, at_most], |r| Ok((r.get(0)?, read_u64(r, 1)?))).optional()
    }

    /// Whether `lineage` holds any entry.
    pub(crate) fn line_holds_entries(&self, lineage: &str) -> rusqlite::Result<bool> {
        self.tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2)",
            params![self.session_ref, lineage],
            |r| r.get(0),
        )
    }

    /// Pick entries by size from an inclusive starting ordinal, then fetch only the
    /// accepted range. Entries the runner holds no body for keep an empty `raw`.
    pub fn entry_page_index(
        &self,
        lineage: &str,
        start: u64,
        limit: usize,
        max_bytes: usize,
    ) -> rusqlite::Result<Page> {
        let catalog = self.entry_catalog(lineage)?;
        let cap = max_bytes.min(MAX_ENTRY_BYTES);
        let mut statement = self.tx.prepare(RANGE)?;
        let mut candidates = statement.query(params![
            self.session_ref,
            lineage,
            sql_i64(start.min(i64::MAX as u64))?,
            sql_i64(limit.min(MAX_PAGE_ENTRIES))?
        ])?;
        let mut ordinals = Vec::new();
        let mut bytes = 0;
        while let Some(row) = candidates.next()? {
            let size = read_usize(row, 1)?;
            if size > cap - bytes {
                if ordinals.is_empty() {
                    return Err(refusal(EntryError::ReplyTooLarge { bytes: size, cap }));
                }
                break;
            }
            bytes += size;
            ordinals.push(read_u64(row, 0)?);
        }
        drop(candidates);
        #[cfg(any(test, feature = "test-seams"))]
        visit(|v| v.vm_steps += statement.get_status(rusqlite::StatementStatus::VmStep));
        let mut entries = Vec::new();
        if let (Some(low), Some(high)) = (ordinals.iter().min(), ordinals.iter().max()) {
            let mut statement = self.tx.prepare(&format!("SELECT {COLUMNS} FROM harness_runner_entry
                WHERE session_ref=?1 AND lineage=?2 AND ordinal>=?3 AND ordinal<=?4 ORDER BY ordinal LIMIT ?5"))?;
            entries = statement
                .query_map(
                    params![
                        self.session_ref,
                        lineage,
                        sql_i64(*low)?,
                        sql_i64(*high)?,
                        sql_i64(ordinals.len())?
                    ],
                    extract,
                )?
                .collect::<rusqlite::Result<_>>()?;
            #[cfg(any(test, feature = "test-seams"))]
            visit(|v| v.vm_steps += statement.get_status(rusqlite::StatementStatus::VmStep));
        }
        Ok(Page { catalog, entries })
    }

    /// Up to `count` index rows of `lineage` just before ordinal `before` (or the newest
    /// ones when `None`), oldest first: no body is read. A host that walks its file's
    /// history back from the newest end against the runner's reads these pages instead
    /// of [`Self::full_entry_index`], so its cost follows how far back the two differ,
    /// not the history's length.
    pub fn entry_index_before(
        &self,
        lineage: &str,
        before: Option<u64>,
        count: usize,
    ) -> rusqlite::Result<Vec<Entry>> {
        let before = before.map_or(i64::MAX, |before| i64::try_from(before).unwrap_or(i64::MAX));
        let mut statement = self.tx.prepare(&format!(
            "SELECT {COLUMNS} FROM harness_runner_entry
                WHERE session_ref=?1 AND lineage=?2 AND ordinal<?3 ORDER BY ordinal DESC LIMIT ?4"
        ))?;
        let mut entries: Vec<Entry> = statement
            .query_map(
                params![self.session_ref, lineage, before, sql_i64(count)?],
                extract,
            )?
            .collect::<rusqlite::Result<_>>()?;
        entries.reverse();
        Ok(entries)
    }

    /// Read the retained window without fetching bodies from the harness. Entries the
    /// runner holds no body for keep an empty `raw`, so callers can compare the line
    /// with the harness even if it has deleted a message.
    pub fn full_entry_index(&self, lineage: &str) -> rusqlite::Result<Page> {
        let catalog = self.entry_catalog(lineage)?;
        let mut statement = self.tx.prepare(&format!("SELECT {COLUMNS} FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 ORDER BY ordinal"))?;
        let entries: Vec<Entry> = statement
            .query_map(params![self.session_ref, lineage], extract)?
            .collect::<rusqlite::Result<_>>()?;
        if entries.len() as u64 != catalog.end - catalog.first_ordinal
            || entries
                .iter()
                .enumerate()
                .any(|(i, e)| e.ordinal != catalog.first_ordinal + i as u64)
        {
            return Err(refusal(EntryError::Invalid(
                "entry catalog is not contiguous",
            )));
        }
        #[cfg(any(test, feature = "test-seams"))]
        visit(|v| v.rebuild_rows += entries.len());
        Ok(Page { catalog, entries })
    }
}

#[cfg(test)]
mod tests;
