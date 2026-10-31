//! Immutable transcript rows. Callers hold the session transaction for writes and one
//! `Store::snapshot` for related catalog, page, and projection reads. These APIs are
//! the sole transcript authority; session records contain metadata only.
use super::{params, OptionalExtension, Tx};
use rusqlite::{types::Type, Row};
use serde_json::value::RawValue;

// Wire frames are smaller than many image messages. Keep storage independently
// bounded, with headroom below SQLite's one-billion-byte per-value ceiling.
pub(crate) const MAX_ENTRY_BYTES: usize = 256 * 1024 * 1024;
pub(crate) const MAX_PAGE_ENTRIES: usize = 500;

#[derive(Debug)]
pub(crate) enum EntryError {
    ReplyTooLarge { bytes: usize, cap: usize },
    StorageTooLarge { bytes: usize },
    Invalid(&'static str),
    UnknownLineage,
    UnknownMid,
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
            Self::UnknownMid => f.write_str("unknown_mid"),
        }
    }
}
impl std::error::Error for EntryError {}
fn refusal(error: EntryError) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(error))
}

/// Codec-derived metadata travels separately from the original JSON string. The
/// codec owns message/parts validation and canonical semantic/content digests.
#[derive(Clone, Debug)]
pub(crate) struct EntryInput<'a> {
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
pub(crate) struct Entry {
    pub ordinal: u64,
    pub mid: String,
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
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Catalog {
    pub lineage: String,
    pub first_ordinal: u64,
    pub entry_count: u64,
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
pub(crate) struct SourceCheckpoint<'a> {
    pub epoch: Option<&'a str>,
    pub revision: Option<&'a str>,
    pub cursor: Option<&'a str>,
}
pub(crate) enum PageFrom<'a> {
    Range(u64),
    AfterMid(&'a str),
    Tail,
}
#[derive(Debug)]
pub(crate) struct Page {
    pub catalog: Catalog,
    pub entries: Vec<Entry>,
}

pub(super) const COLUMNS: &str = "ordinal, mid, raw, written_at, role, parent_mid, origin,
                      host_semantic_digest, entry_digest, run_id, delivered_as, anchor_mid, tag_rendered";
const RANGE: &str = "SELECT ordinal, raw_bytes FROM harness_runner_entry
    WHERE session_ref=?1 AND lineage=?2 AND ordinal>=?3 ORDER BY ordinal LIMIT ?4";
const TAIL: &str = "SELECT ordinal, raw_bytes FROM harness_runner_entry
    WHERE session_ref=?1 AND lineage=?2 AND ordinal>=?3 ORDER BY ordinal DESC LIMIT ?4";

#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Visits {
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
#[cfg(test)]
thread_local! {
    static VISITS: std::cell::Cell<Visits> = const { std::cell::Cell::new(Visits {
        body_rows: 0, body_bytes: 0, written_rows: 0, written_bytes: 0,
        rebuild_rows: 0, vm_steps: 0, projection_writes: 0, media_rows: 0, media_bytes: 0,
    }) };
    /// Ordinals of the entry bodies read, in read order, so a test can name the entries
    /// an operation visited outside the range it served.
    static VISITED: std::cell::RefCell<Vec<u64>> = const { std::cell::RefCell::new(Vec::new()) };
}
#[cfg(test)]
pub(crate) fn take_visits() -> Visits {
    VISITED.with(|visited| visited.borrow_mut().clear());
    VISITS.replace(Visits::default())
}
#[cfg(test)]
pub(crate) fn take_visited() -> Vec<u64> {
    VISITED.with(|visited| std::mem::take(&mut *visited.borrow_mut()))
}
#[cfg(test)]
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

pub(crate) fn rebuild_from_input(rows: usize) {
    #[cfg(test)]
    visit(|visits| visits.rebuild_rows += rows);
    #[cfg(not(test))]
    let _ = rows;
}

/// Count one descriptor record of `bytes` stored bytes read, for the cost tests.
pub(super) fn visit_media(bytes: usize) {
    #[cfg(test)]
    visit(|v| {
        v.media_rows += 1;
        v.media_bytes += bytes;
    });
    #[cfg(not(test))]
    let _ = bytes;
}

pub(super) fn extract(row: &Row<'_>) -> rusqlite::Result<Entry> {
    let raw: String = row.get(2)?;
    #[cfg(test)]
    {
        visit(|v| {
            v.body_rows += 1;
            v.body_bytes += raw.len();
        });
        let ordinal: u64 = row.get(0)?;
        VISITED.with(|visited| visited.borrow_mut().push(ordinal));
    }
    // Corrupt rows must not become fabricated empty messages.
    serde_json::from_str::<Box<RawValue>>(&raw)
        .map_err(|e| rusqlite::Error::FromSqlConversionFailure(2, Type::Text, Box::new(e)))?;
    Ok(Entry {
        ordinal: row.get(0)?,
        mid: row.get(1)?,
        raw,
        written_at: row.get(3)?,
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

impl Tx<'_> {
    /// Create a lineage's catalog and window rows. Lineage ids are never reused, so rows
    /// already present were made for this same lineage, by a moved session's adoption
    /// cut anchoring it before its first message, and are kept as they are.
    pub(crate) fn create_lineage(&self, lineage: &str) -> rusqlite::Result<()> {
        self.tx.execute(
            "INSERT OR IGNORE INTO harness_runner_lineage(session_ref,lineage) VALUES (?1,?2)",
            params![self.session_ref, lineage],
        )?;
        self.tx.execute(
            "INSERT OR IGNORE INTO harness_runner_window(session_ref,lineage) VALUES (?1,?2)",
            params![self.session_ref, lineage],
        )?;
        Ok(())
    }

    pub(crate) fn entry_catalog(&self, lineage: &str) -> rusqlite::Result<Catalog> {
        self.tx
            .query_row(
                "SELECT lineage, entry_count, host_count, last_mid,
                last_assistant_ordinal, latest_attributed_run, source_epoch,
                source_revision, source_cursor, tagged_through, projection_through
            FROM harness_runner_lineage WHERE session_ref=?1 AND lineage=?2",
                params![self.session_ref, lineage],
                |r| {
                    Ok(Catalog {
                        lineage: r.get(0)?,
                        first_ordinal: self.window_first(lineage)?,
                        entry_count: r.get(1)?,
                        host_count: r.get(2)?,
                        last_mid: r.get(3)?,
                        last_assistant_ordinal: r.get(4)?,
                        latest_attributed_run: r.get(5)?,
                        source_epoch: r.get(6)?,
                        source_revision: r.get(7)?,
                        source_cursor: r.get(8)?,
                        tagged_through: r.get(9)?,
                        projection_through: r.get(10)?,
                    })
                },
            )
            .optional()?
            .ok_or_else(|| refusal(EntryError::UnknownLineage))
    }

    /// Allocate only from the catalog in the caller's session-serialized transaction.
    /// Duplicate MIDs refuse; retries must verify existing content before appending.
    #[cfg(test)]
    pub(crate) fn append_entries(
        &self,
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
        let codec = super::entry_codec::for_profile(crate::compaction::SERIALIZER_PROFILE)?;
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
        let start = catalog.entry_count;
        // Summaries that do not describe exactly the entries before this append (rows
        // stored before summaries existed, or a reset catalog) are rebuilt first.
        if catalog.projection_through != Some(start) {
            self.rebuild_projections(lineage, start)?;
        }
        let mut host_count = catalog.host_count;
        let mut assistant = catalog.last_assistant_ordinal;
        let mut run = catalog.latest_attributed_run.as_deref();
        let mut last = catalog.last_mid.as_deref();
        for (offset, input) in inputs.iter().enumerate() {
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
            let stored_raw = input.raw;
            self.tx.execute(
                "INSERT INTO harness_runner_entry
                (session_ref,lineage,ordinal,mid,raw,written_at,role,parent_mid,origin,
                 host_semantic_digest,entry_digest,run_id,delivered_as,anchor_mid,tag_rendered,raw_bytes)
                VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16)",
                params![
                    self.session_ref,
                    lineage,
                    ordinal,
                    input.mid,
                    stored_raw,
                    input.written_at,
                    input.role,
                    input.parent_mid,
                    input.origin,
                    input.host_semantic_digest,
                    input.entry_digest,
                    input.run_id,
                    input.delivered_as,
                    input.anchor_mid,
                    input.tag_rendered,
                    stored_raw.len()
                ],
            )?;
            self.tx.execute("INSERT OR IGNORE INTO harness_runner_message_index(session_ref,mid,ordinal,written_at) VALUES (?1,?2,?3,?4)", params![self.session_ref,input.mid,ordinal,input.written_at])?;
            if let Some(run) = input.run_id {
                self.count_step_facts(input.mid, run, &decoded[offset].run_facts)?;
            }
            #[cfg(test)]
            visit(|v| {
                v.written_rows += 1;
                v.written_bytes += input.raw.len();
            });
            self.store_entry_description(
                lineage,
                ordinal,
                input.mid,
                decoded[offset]
                    .codec
                    .describe(decoded[offset].value, input.tag_rendered),
            );
            host_count += u64::from(input.origin == "host");
            if input.role == "assistant" {
                assistant = Some(ordinal);
            }
            if input.run_id.is_some() {
                run = input.run_id;
            }
            last = Some(input.mid);
        }
        let count = start + inputs.len() as u64;
        self.tx.execute("UPDATE harness_runner_window SET row_count=row_count+?3 WHERE session_ref=?1 AND lineage=?2", params![self.session_ref,lineage,inputs.len()])?;
        self.project_decoded_appended(lineage, start, inputs, decoded)?;
        self.fold_compaction_facts(lineage, start, inputs, decoded)?;
        self.tx.execute(
            "UPDATE harness_runner_lineage SET entry_count=?3, host_count=?4,
                last_mid=?5, last_assistant_ordinal=?6, latest_attributed_run=?7,
                source_epoch=?8, source_revision=?9, source_cursor=?10, projection_through=?3
            WHERE session_ref=?1 AND lineage=?2",
            params![
                self.session_ref,
                lineage,
                count,
                host_count,
                last,
                assistant,
                run,
                source.epoch,
                source.revision,
                source.cursor
            ],
        )?;
        Ok(count)
    }

    /// Compute and store an entry's descriptor record and media index rows from its
    /// full bytes, the one time they are decoded and hashed. A record that cannot be
    /// computed is logged and left out rather than refusing the entry: a descriptors
    /// read computes a missing record from the stored body once, the same way.
    /// `tag_rendered` is the entry's producing-run bit, which decides cleaning.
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
            .and_then(|message| crate::runner::media::describe(&message, tag_rendered));
        self.store_entry_description(lineage, ordinal, mid, described);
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
    /// `lineage`, as text: one payload of one message, with nothing else of the
    /// message returned. It counts as one body read.
    pub(crate) fn entry_value(
        &self,
        lineage: &str,
        mid: &str,
        path: &str,
    ) -> rusqlite::Result<Option<String>> {
        let value: Option<Option<String>> = self
            .tx
            .query_row(
                "SELECT json_extract(raw, ?4) FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND mid=?3",
                params![self.session_ref, lineage, mid, path],
                |r| r.get(0),
            )
            .optional()?;
        let value = value.flatten();
        #[cfg(test)]
        if let Some(value) = &value {
            visit(|v| {
                v.body_rows += 1;
                v.body_bytes += value.len();
            });
        }
        Ok(value)
    }

    pub(crate) fn entry_ordinal(&self, lineage: &str, mid: &str) -> rusqlite::Result<Option<u64>> {
        self.tx.query_row("SELECT ordinal FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND mid=?3",
            params![self.session_ref, lineage, mid], |r| r.get(0)).optional()
    }

    pub(crate) fn entry_size(
        &self,
        lineage: &str,
        ordinal: u64,
    ) -> rusqlite::Result<Option<usize>> {
        self.tx.query_row("SELECT raw_bytes FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3", params![self.session_ref,lineage,ordinal], |r| r.get(0)).optional()
    }

    pub(crate) fn entry_by_mid(&self, lineage: &str, mid: &str) -> rusqlite::Result<Option<Entry>> {
        self.tx.query_row(&format!("SELECT {COLUMNS} FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND mid=?3"),
            params![self.session_ref, lineage, mid], extract).optional()
    }

    pub(crate) fn newest_entry(&self, lineage: &str) -> rusqlite::Result<Option<Entry>> {
        self.tx.query_row(&format!("SELECT {COLUMNS} FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 ORDER BY ordinal DESC LIMIT 1"),
            params![self.session_ref, lineage], extract).optional()
    }

    /// Size-only candidates do not materialize bodies. Fetch only the accepted range,
    /// including for tail reads; never use OFFSET or decode an oversized lookahead.
    pub(crate) fn entry_page(
        &self,
        lineage: &str,
        from: PageFrom<'_>,
        limit: usize,
        max_bytes: usize,
    ) -> rusqlite::Result<Page> {
        let catalog = self.entry_catalog(lineage)?;
        let start = match from {
            PageFrom::Range(n) => n,
            PageFrom::AfterMid(mid) => {
                self.entry_ordinal(lineage, mid)?
                    .ok_or_else(|| refusal(EntryError::UnknownMid))?
                    + 1
            }
            PageFrom::Tail => 0,
        };
        let cap = max_bytes.min(MAX_ENTRY_BYTES);
        let sql = if matches!(from, PageFrom::Tail) {
            TAIL
        } else {
            RANGE
        };
        let mut statement = self.tx.prepare(sql)?;
        let mut candidates = statement.query(params![
            self.session_ref,
            lineage,
            start.min(i64::MAX as u64),
            limit.min(MAX_PAGE_ENTRIES)
        ])?;
        let mut ordinals = Vec::new();
        let mut bytes = 0;
        while let Some(row) = candidates.next()? {
            let size: usize = row.get(1)?;
            if size > cap - bytes {
                if ordinals.is_empty() {
                    return Err(refusal(EntryError::ReplyTooLarge { bytes: size, cap }));
                }
                break;
            }
            bytes += size;
            ordinals.push(row.get::<_, u64>(0)?);
        }
        drop(candidates);
        #[cfg(test)]
        visit(|v| v.vm_steps += statement.get_status(rusqlite::StatementStatus::VmStep));
        let mut entries = Vec::new();
        if let (Some(low), Some(high)) = (ordinals.iter().min(), ordinals.iter().max()) {
            let mut statement = self.tx.prepare(&format!("SELECT {COLUMNS} FROM harness_runner_entry
                WHERE session_ref=?1 AND lineage=?2 AND ordinal>=?3 AND ordinal<=?4 ORDER BY ordinal LIMIT ?5"))?;
            entries = statement
                .query_map(
                    params![self.session_ref, lineage, low, high, ordinals.len()],
                    extract,
                )?
                .collect::<rusqlite::Result<_>>()?;
            #[cfg(test)]
            visit(|v| v.vm_steps += statement.get_status(rusqlite::StatementStatus::VmStep));
        }
        Ok(Page { catalog, entries })
    }

    /// Read the retained window for an explicit rebuild, never pre-cut content.
    /// Ordinary ingest uses point lookups instead of materializing this window.
    pub(crate) fn full_entry_snapshot(&self, lineage: &str) -> rusqlite::Result<Page> {
        let catalog = self.entry_catalog(lineage)?;
        let mut statement = self.tx.prepare(&format!("SELECT {COLUMNS} FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 ORDER BY ordinal"))?;
        let entries: Vec<Entry> = statement
            .query_map(params![self.session_ref, lineage], extract)?
            .collect::<rusqlite::Result<_>>()?;
        if entries.len() as u64 != catalog.entry_count - catalog.first_ordinal
            || entries
                .iter()
                .enumerate()
                .any(|(i, e)| e.ordinal != catalog.first_ordinal + i as u64)
        {
            return Err(refusal(EntryError::Invalid(
                "entry catalog is not contiguous",
            )));
        }
        #[cfg(test)]
        visit(|v| v.rebuild_rows += entries.len());
        Ok(Page { catalog, entries })
    }
}

#[cfg(test)]
mod tests;
