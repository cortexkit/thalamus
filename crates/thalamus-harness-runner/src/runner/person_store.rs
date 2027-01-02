//! Read the persisted HTTP rows of a person's OpenCode 2 chat. This reader does not
//! apply the server's in-memory streaming overlay or its model-context transformations.

mod db;
mod kept;
mod layout;
mod media;
mod projection;
mod rows;
#[cfg(test)]
mod tests;

use super::store::harness_content::{HarnessContent, Row};
pub use kept::{KeptPage, KEPT_PAGE_BYTES};
use rusqlite::{params, params_from_iter, OptionalExtension};
use serde::Deserialize;
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Maximum message rows, message ids or session ids in one read transaction.
pub const PAGE_SIZE: usize = 128;
pub const CHAT_PAGE_SIZE: usize = 500;

type Result<T> = std::result::Result<T, Error>;

/// A read that must not be interpreted as a missing message or deleted chat.
#[derive(Debug)]
pub struct Error {
    pub code: &'static str,
    pub detail: String,
}

impl Error {
    fn new(code: &'static str, detail: impl Into<String>) -> Self {
        Self {
            code,
            detail: detail.into(),
        }
    }

    /// Whether one message has a shape that this build can't read, and the others can still be.
    pub fn concerns_one_message(&self) -> bool {
        self.code.starts_with("opencode_row_")
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(out, "{}: {}", self.code, self.detail)
    }
}

impl std::error::Error for Error {}

/// An OpenCode store identified by the file at `path` when opened. Clones share an
/// idle read-only connection; each operation takes and releases its own snapshot.
#[derive(Clone)]
pub struct OpenCodeStore(Arc<db::Store>);

/// One chat in the store, using OpenCode's native id, not a Thalamus session ref.
#[derive(Clone)]
pub struct OpenCodeChat {
    store: OpenCodeStore,
    id: String,
}

#[derive(Debug, PartialEq, Eq)]
pub struct ChatInfo {
    pub directory: PathBuf,
    pub parent_id: Option<String>,
    pub fork: Option<Fork>,
    pub side: bool,
    /// A staged undo does not remove rows. OpenCode still returns them until commit.
    pub staged_undo: Option<String>,
    /// The version that wrote the chat; not used to select its reader.
    pub version: String,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Fork {
    pub session_id: String,
    pub boundary: ForkBoundary,
}

/// Whether the fork includes the boundary message from its source.
#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ForkBoundary {
    Before {
        #[serde(rename = "messageID")]
        message_id: String,
    },
    Through {
        #[serde(rename = "messageID")]
        message_id: String,
    },
}

#[derive(Debug, PartialEq, Eq)]
pub struct Compaction {
    pub id: String,
    pub seq: i64,
    /// The stored compaction can name its first kept message (`metadata.keepID`).
    /// OpenCode rebuilds the kept text when loading context; the HTTP row does not.
    pub keep_id: Option<String>,
    /// The chat that CortexKit wrote this compaction for (`metadata.cortexkit_checkpoint`).
    /// OpenCode's own ones have none, and a fork's copy names the chat it was copied from.
    pub written_for: Option<String>,
}

/// A persisted OpenCode message, before any of the runner's served-body transforms.
#[derive(Debug, PartialEq, Eq)]
pub struct RawMessage {
    pub id: String,
    /// OpenCode's event log order, not a contiguous position or message number.
    pub seq: i64,
    pub kind: String,
    /// There are no complete JSON bytes to serve for an id whose media can't be read.
    /// Such a failure is local to this message, not the other messages on its page.
    pub json: std::result::Result<String, MediaError>,
    /// Whether this row is settled. SQLite can lag the server for a streaming reply.
    pub finished: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MediaError {
    pub code: &'static str,
    pub reference: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, Deserialize)]
pub struct ChangeMark {
    epoch: u64,
    /// `None` if the layout lacks a per-chat counter or the chat has no event yet.
    pub event_seq: Option<i64>,
    pub has_event_counter: bool,
    data_version: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Change {
    Unchanged,
    Changed,
    /// The per-chat counter is the same, but the store changed. Recheck the raw
    /// bytes of the page boundary before continuing; other chats may be writing.
    CheckBoundary,
}

impl ChangeMark {
    /// The persisted part of a mark. Connection-local counters are only comparable while a
    /// reader is held; callers keeping a version must also identify the database and its write-ahead log.
    pub fn session_event(self) -> Option<i64> {
        self.event_seq
    }

    /// Compare marks from the same chat and store handle only.
    pub fn compare(self, old: Self) -> Change {
        if self.epoch != old.epoch
            || self.event_seq != old.event_seq
            || self.has_event_counter != old.has_event_counter
        {
            Change::Changed
        } else if self.data_version == old.data_version {
            Change::Unchanged
        } else if self.has_event_counter {
            Change::CheckBoundary
        } else {
            Change::Changed
        }
    }
}

#[derive(Debug)]
pub struct MessagePage {
    pub rows: Vec<RawMessage>,
    pub mark: ChangeMark,
    /// Use the last returned id as the next `after` if another page exists.
    pub has_more: bool,
}

impl OpenCodeStore {
    pub fn open(path: &Path) -> Result<Self> {
        Ok(Self(db::Store::open(path, None)?))
    }

    /// Open a database whose filesystem blobs are not in the stock sibling `blobs`
    /// directory. Supply the actual blob directory, not the OpenCode data root.
    pub fn open_with_blob_directory(path: &Path, blob_directory: &Path) -> Result<Self> {
        Ok(Self(db::Store::open(path, Some(blob_directory))?))
    }

    pub fn chat(&self, id: impl Into<String>) -> OpenCodeChat {
        OpenCodeChat {
            store: self.clone(),
            id: id.into(),
        }
    }

    /// Provider and model of the chat that the person used last. Subagents don't count, and
    /// neither does a chat that has no model yet.
    pub fn newest_model(&self) -> Result<Option<(String, String)>> {
        self.0.read(|conn, _, _| {
            Ok(conn
                .query_row(
                    "SELECT json_extract(model,'$.providerID'), json_extract(model,'$.id')
                     FROM session_v2 WHERE parent_id IS NULL AND model IS NOT NULL
                     ORDER BY time_updated DESC LIMIT 1",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?)
        })
    }

    /// A bounded page of the caller's ids, in caller order. A missing or unreadable
    /// database returns an error, never a page of purported deletions.
    pub fn missing_chats(&self, ids: &[&str]) -> Result<Vec<String>> {
        if ids.len() > CHAT_PAGE_SIZE {
            return Err(Error::new("opencode_page_too_large", "too many chat ids"));
        }
        self.0.read(|conn, _, _| {
            let mut query = conn.prepare(&format!(
                "SELECT id FROM session_v2 WHERE id IN ({})",
                std::iter::repeat_n("?", ids.len())
                    .collect::<Vec<_>>()
                    .join(",")
            ))?;
            let present = query
                .query_map(params_from_iter(ids), |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<HashSet<_>>>()?;
            Ok(ids
                .iter()
                .filter(|&&id| !present.contains(id))
                .map(|&id| id.into())
                .collect())
        })
    }
}

impl OpenCodeChat {
    pub(in crate::runner) fn list_part_context(
        &self,
        ids: &[&str],
    ) -> Result<Vec<(Value, Vec<u64>)>> {
        check_limit(ids.len())?;
        self.store.0.read(|conn, _, _| {
            let selected: Option<String> = conn.query_row(
                "SELECT * FROM session_v2 WHERE id=?1", [&self.id],
                |row| match row.as_ref().column_index("model") {
                    Ok(column) => row.get(column),
                    Err(_) => Ok(None),
                },
            ).optional()?.flatten();
            let mut next_model = conn.prepare_cached(
                "SELECT json_extract(reply.data,'$.model') FROM session_message AS current
                 JOIN session_message AS reply ON reply.session_id=current.session_id
                 WHERE current.id=?1 AND reply.type='assistant' AND reply.seq>current.seq
                   AND json_type(reply.data,'$.model')='object' ORDER BY reply.seq LIMIT 1",
            )?;
            let mut ordinals = conn.prepare_cached(
                "SELECT ordinal FROM session_part WHERE session_id=?1 AND message_id=?2 ORDER BY ordinal",
            )?;
            ids.iter().map(|id| {
                let model = next_model.query_row([id], |row| row.get::<_, String>(0)).optional()?;
                let model = model.as_deref().or(selected.as_deref()).map(serde_json::from_str).transpose()?.unwrap_or(Value::Null);
                let ordinals = ordinals.query_map(params![self.id, id], |row| crate::sqlite_integer::read_u64(row, 0))?
                    .collect::<rusqlite::Result<_>>()?;
                Ok((model, ordinals))
            }).collect()
        })
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn info(&self) -> Result<Option<ChatInfo>> {
        self.store.0.read(|conn, layout, _| {
            let metadata = if layout.session_metadata {
                "CASE WHEN typeof(metadata)='text' THEN metadata END"
            } else {
                "NULL"
            };
            let row = conn
                .query_row(
                    &format!("SELECT directory, parent_id, fork_session_id, fork_boundary, revert, version, {metadata}
                 FROM session_v2 WHERE id=?1"),
                    [&self.id],
                    |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get(1)?,
                            r.get::<_, Option<String>>(2)?,
                            r.get::<_, Option<String>>(3)?,
                            r.get::<_, Option<String>>(4)?,
                            r.get(5)?,
                            r.get::<_, Option<String>>(6)?,
                        ))
                    },
                )
                .optional()?;
            let Some((directory, parent_id, source, boundary, revert, version, metadata)) = row else {
                return Ok(None);
            };
            let bad = || Error::new("opencode_row_unreadable", self.id.clone());
            let fork = match (source, boundary) {
                (Some(session_id), Some(boundary)) => Some(Fork {
                    session_id,
                    boundary: serde_json::from_str(&boundary).map_err(|_| bad())?,
                }),
                (None, None) => None,
                _ => return Err(bad().into()),
            };
            #[derive(Deserialize)]
            struct Revert {
                #[serde(rename = "messageID")]
                message_id: String,
            }
            let staged_undo = revert
                .as_deref()
                .map(serde_json::from_str::<Revert>)
                .transpose()
                .map_err(|_| bad())?
                .map(|revert| revert.message_id);
            Ok(Some(ChatInfo {
                directory: directory.into(),
                parent_id,
                fork,
                side: metadata.as_deref().and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                    .is_some_and(|metadata| metadata["$opencode_experimental_side"].as_bool() == Some(true)),
                staged_undo,
                version,
            }))
        })
    }

    /// Fetch exact ids, in the caller's order. Missing messages are omitted.
    pub fn raw_messages(&self, ids: &[&str]) -> Result<Vec<RawMessage>> {
        check_limit(ids.len())?;
        self.store.0.read(|conn, layout, _| {
            let mut statement = conn.prepare(
                "SELECT id, type, seq, data FROM session_message WHERE id=?1 AND session_id=?2",
            )?;
            let mut rows = Vec::new();
            for id in ids {
                if let Some(record) = statement
                    .query_row(params![id, self.id], rows::stored)
                    .optional()?
                {
                    #[cfg(any(test, feature = "test-seams"))]
                    self.store.0.count_hydration();
                    rows.push(rows::hydrate(conn, layout, &self.id, record)?);
                }
            }
            #[cfg(test)]
            tests::count_steps(&statement);
            Ok(rows)
        })
    }

    /// Read oldest first. `None` means the supplied anchor is no longer in this chat;
    /// an empty page means the anchor is valid but no more rows follow.
    pub fn raw_after(&self, after: Option<&str>, limit: usize) -> Result<Option<MessagePage>> {
        self.page(after, limit, None)
    }

    fn page(
        &self,
        after: Option<&str>,
        limit: usize,
        previous: Option<(ChangeMark, &RawMessage)>,
    ) -> Result<Option<MessagePage>> {
        check_limit(limit)?;
        if limit == 0 {
            return Err(Error::new(
                "opencode_page_limit",
                "a message page must not be empty by request",
            ));
        }
        self.store.0.read(|conn, layout, epoch| {
            let mark = db::mark(conn, layout, epoch, &self.id)?;
            if let Some((before, boundary)) = previous {
                let changed = match mark.compare(before) {
                    Change::Unchanged => false,
                    Change::Changed => true,
                    Change::CheckBoundary => {
                        let record = conn.query_row(
                            "SELECT id, type, seq, data FROM session_message WHERE id=?1 AND session_id=?2",
                            params![boundary.id, self.id], rows::stored,
                        ).optional()?;
                        let now = record.map(|record| rows::hydrate(conn, layout, &self.id, record)).transpose()?;
                        now.as_ref() != Some(boundary)
                    }
                };
                if changed {
                    return Err(Error::new("opencode_chat_changed", "the chat changed between pages").into());
                }
            }
            let lower = match after {
                Some(id) => {
                    let Some(seq) = conn.query_row(
                        "SELECT seq FROM session_message WHERE id=?1 AND session_id=?2",
                        params![id, self.id], |row| row.get(0),
                    ).optional()? else { return Ok(None); };
                    seq
                }
                None => i64::MIN,
            };
            let sql = if after.is_some() {
                "SELECT id, type, seq, data FROM session_message
                 WHERE session_id=?1 AND seq>?2 ORDER BY seq LIMIT ?3"
            } else {
                "SELECT id, type, seq, data FROM session_message
                 WHERE session_id=?1 AND seq>=?2 ORDER BY seq LIMIT ?3"
            };
            let mut statement = conn.prepare(sql)?;
            let mut cursor = statement.query(params![self.id, lower, (limit + 1) as i64])?;
            let mut rows = Vec::with_capacity(limit);
            while rows.len() < limit {
                let Some(row) = cursor.next()? else { break; };
                #[cfg(any(test, feature = "test-seams"))]
                self.store.0.count_hydration();
                rows.push(rows::hydrate(conn, layout, &self.id, rows::stored(row)?)?);
            }
            let has_more = rows.len() == limit && cursor.next()?.is_some();
            #[cfg(test)]
            {
                drop(cursor);
                tests::count_steps(&statement);
            }
            Ok(Some(MessagePage { rows, mark, has_more }))
        })
    }

    pub fn newest(&self) -> Result<Option<RawMessage>> {
        self.store.0.read(|conn, layout, _| {
            let mut query = conn.prepare(
                "SELECT id, type, seq, data FROM session_message WHERE session_id=?1 ORDER BY seq DESC LIMIT 1",
            )?;
            let record = query.query_row([&self.id], rows::stored).optional()?;
            #[cfg(test)]
            tests::count_steps(&query);
            record.map(|record| rows::hydrate(conn, layout, &self.id, record)).transpose()
        })
    }

    /// The `limit` messages before message `before`, newest first; the newest ones without it.
    pub fn messages_before(&self, before: Option<&str>, limit: usize) -> Result<Vec<RawMessage>> {
        check_limit(limit)?;
        self.store.0.read(|conn, layout, _| {
            let mut query = conn.prepare_cached(
                "SELECT id, type, seq, data FROM session_message
                 WHERE session_id=?1 AND (?3 IS NULL OR
                     seq<(SELECT seq FROM session_message WHERE id=?3 AND session_id=?1))
                 ORDER BY seq DESC LIMIT ?2",
            )?;
            let mut found = query.query(params![self.id, limit as i64, before])?;
            let mut rows = Vec::with_capacity(limit);
            while let Some(row) = found.next()? {
                rows.push(rows::hydrate(conn, layout, &self.id, rows::stored(row)?)?);
            }
            Ok(rows)
        })
    }

    /// Seek backward through the compaction index, without visiting other message
    /// kinds. Status is inside the row JSON, so a failed or running compaction
    /// must be inspected before moving on to an earlier one.
    pub fn latest_compaction(&self) -> Result<Option<Compaction>> {
        self.store.0.read(|conn, layout, _| {
            let row = conn
                .query_row(&layout.compaction_query, [&self.id], |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get::<_, String>(2)?))
                })
                .optional()?;
            row.map(|(id, seq, data)| {
                let value: Value = serde_json::from_str(&data)?;
                let keep_id = value["metadata"]["keepID"].as_str().map(str::to_owned);
                let written_for = value["metadata"]["cortexkit_checkpoint"]["session"]
                    .as_str()
                    .map(str::to_owned);
                Ok(Compaction {
                    id,
                    seq,
                    keep_id,
                    written_for,
                })
            })
            .transpose()
        })
    }

    /// The ids of up to `limit` messages before `seq`, newest first, without the newest `skip`.
    pub fn ids_before(&self, seq: i64, skip: usize, limit: usize) -> Result<Vec<String>> {
        self.store.0.read(|conn, _, _| {
            let mut query = conn.prepare(
                "SELECT id FROM session_message WHERE session_id=?1 AND seq<?2
                 ORDER BY seq DESC LIMIT ?3 OFFSET ?4",
            )?;
            let ids = query
                .query_map(params![self.id, seq, limit as i64, skip as i64], |row| {
                    row.get(0)
                })?
                .collect::<rusqlite::Result<Vec<String>>>()?;
            Ok(ids)
        })
    }

    pub fn change_mark(&self) -> Result<ChangeMark> {
        self.store
            .0
            .read(|conn, layout, epoch| db::mark(conn, layout, epoch, &self.id))
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub fn hydrations_for_test(&self) -> usize {
        self.store
            .0
            .hydrations
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    fn transcript_since(&self, after: Option<&str>) -> Result<Option<Vec<Value>>> {
        let mut result = Vec::new();
        let mut previous: Option<(ChangeMark, RawMessage)> = None;
        loop {
            let anchor = previous.as_ref().map(|(_, row)| row.id.as_str()).or(after);
            let check = previous.as_ref().map(|(mark, row)| (*mark, row));
            let Some(mut page) = self.page(anchor, PAGE_SIZE, check)? else {
                return Ok(None);
            };
            // A reply that OpenCode still writes is no part of the chat yet.
            if !page.has_more && page.rows.last().is_some_and(|row| !row.finished) {
                page.rows.pop();
            }
            previous = if page.has_more {
                page.rows.pop().map(|row| (page.mark, row))
            } else {
                None
            };
            for row in page.rows.iter().chain(previous.iter().map(|(_, row)| row)) {
                result.extend(parsed(row)?);
            }
            if !page.has_more {
                return Ok(Some(result));
            }
        }
    }
}

impl HarnessContent for OpenCodeChat {
    fn profile(&self) -> &'static str {
        crate::compaction::OPENCODE2_SERIALIZER_PROFILE
    }

    fn messages(&self, mids: &[&str]) -> std::result::Result<HashMap<String, Value>, String> {
        // A sparse run can use the same primary-key seeks without walking over messages
        // it did not ask for. The caller that wants successive rows uses raw_after.
        self.transcript_rows(mids, usize::MAX)
    }

    fn transcript_rows(
        &self,
        mids: &[&str],
        max_bytes: usize,
    ) -> std::result::Result<HashMap<String, Value>, String> {
        let mut rows = HashMap::new();
        let mut bytes = 0usize;
        for mids in mids.chunks(PAGE_SIZE) {
            for row in self.raw_messages(mids).map_err(|error| error.to_string())? {
                if rows.contains_key(&row.id) {
                    continue;
                }
                let Ok(json) = &row.json else {
                    continue;
                };
                bytes = bytes.saturating_add(json.len());
                if bytes > max_bytes {
                    return Err(
                        "opencode_page_bytes: requested transcript rows exceed the byte limit"
                            .into(),
                    );
                }
                if let Some(value) = parsed(&row).map_err(|error| error.to_string())? {
                    rows.insert(row.id, value);
                }
            }
        }
        Ok(rows)
    }

    fn transcript(&self) -> std::result::Result<Vec<Value>, String> {
        self.transcript_since(None)
            .map(|rows| rows.unwrap_or_default())
            .map_err(|error| error.to_string())
    }

    fn transcript_after(
        &self,
        after: Option<&str>,
    ) -> std::result::Result<Option<Vec<Row>>, String> {
        self.transcript_since(after)
            .map(|rows| rows.map(|rows| rows.into_iter().map(Arc::new).collect()))
            .map_err(|error| error.to_string())
    }
}

// HarnessContent cannot carry a per-row failure. Do not serve partial bodies through
// it; a raw reader can distinguish an absent row from one with unavailable media.
fn parsed(row: &RawMessage) -> Result<Option<Value>> {
    row.json
        .as_ref()
        .ok()
        .map(|json| {
            serde_json::from_str(json)
                .map_err(|_| Error::new("opencode_row_unreadable", row.id.clone()))
        })
        .transpose()
}

fn check_limit(count: usize) -> Result<()> {
    if count > PAGE_SIZE {
        Err(Error::new(
            "opencode_page_limit",
            format!("at most {PAGE_SIZE} ids or rows per page"),
        ))
    } else {
        Ok(())
    }
}
