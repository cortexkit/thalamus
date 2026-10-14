//! Reads Claude Code's session JSONL by UUID. A delivery counts as landed only when exactly
//! one persisted row has both its delivery UUID and exact text; transcript pages expose the
//! active history chain incrementally to the runner. The version-specific row and cursor rules
//! are recorded in `.cortexkit/internal-docs/investigations/harness-step3-claude-code.md` §2.4 and §6.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::Path;

use serde_json::Value;
use uuid::Uuid;

pub type RowId = Uuid;

/// A persisted chain row, including attachments, boundaries and meta user messages.
/// The raw value keeps fields that later Claude Code versions may add.
#[derive(Clone, Debug, PartialEq)]
pub struct Row {
    pub uuid: RowId,
    pub parent_uuid: Option<RowId>,
    pub is_meta: bool,
    pub raw: Value,
}

impl Row {
    pub fn is_compact_boundary(&self) -> bool {
        self.raw["type"] == "system" && self.raw["subtype"] == "compact_boundary"
    }

    fn delivery_uuid(&self) -> Option<Uuid> {
        match self.raw["type"].as_str()? {
            "user" => Some(self.uuid),
            "attachment" if self.raw["attachment"]["type"] == "queued_command" => {
                value_uuid(&self.raw["attachment"]["source_uuid"])
            }
            _ => None,
        }
    }

    fn delivery_text(&self) -> Option<String> {
        let content = if self.raw["type"] == "user" {
            &self.raw["message"]["content"]
        } else {
            &self.raw["attachment"]["prompt"]
        };
        plain_text(content)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Landing {
    Landed { row: RowId },
    Absent,
    Conflict,
}

#[derive(Clone, Debug, PartialEq)]
pub struct TranscriptPage {
    pub rows: Vec<Row>,
    /// The last returned row, only when another page remains.
    pub next: Option<RowId>,
}

pub type Page = Result<TranscriptPage, PageError>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PageError {
    InvalidCursor(RowId),
    ZeroLimit,
    AmbiguousRow(RowId),
    MissingParent(RowId),
    Cycle(RowId),
    InvalidCompaction(RowId),
}

#[derive(Debug)]
pub enum ReadError {
    Io(std::io::Error),
    InvalidJson {
        line: usize,
        source: serde_json::Error,
    },
    InvalidRow {
        line: usize,
    },
}

impl std::fmt::Display for ReadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(error) => write!(f, "cannot read Claude Code session: {error}"),
            Self::InvalidJson { line, source } => {
                write!(f, "invalid JSON on line {line}: {source}")
            }
            Self::InvalidRow { line } => write!(f, "invalid chain row on line {line}"),
        }
    }
}

impl std::error::Error for ReadError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::InvalidJson { source, .. } => Some(source),
            Self::InvalidRow { .. } => None,
        }
    }
}

/// An immutable snapshot of the LF-terminated rows in a session file.
/// Reopen to observe appended rows; a failed read must not masquerade as absent landing evidence.
#[derive(Debug)]
pub struct SessionFile {
    rows: Vec<Row>,
    by_uuid: HashMap<RowId, Vec<usize>>,
}

impl SessionFile {
    /// Read `<config>/projects/<slug>/<session uuid>.jsonl` without changing the file.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, ReadError> {
        let bytes = fs::read(path).map_err(ReadError::Io)?;
        Self::from_bytes(&bytes)
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, ReadError> {
        // Even valid JSON without its LF may still be an in-progress append, not a committed row.
        let complete = bytes
            .iter()
            .rposition(|byte| *byte == b'\n')
            .map_or(0, |at| at + 1);
        let mut rows = Vec::new();
        let mut by_uuid: HashMap<RowId, Vec<usize>> = HashMap::new();
        for (line, bytes) in bytes[..complete]
            .split_inclusive(|byte| *byte == b'\n')
            .enumerate()
        {
            let raw: Value =
                serde_json::from_slice(bytes).map_err(|source| ReadError::InvalidJson {
                    line: line + 1,
                    source,
                })?;
            if !raw.is_object() {
                return Err(ReadError::InvalidRow { line: line + 1 });
            }
            // Queue operations and bookkeeping have no row UUID and are not landing evidence.
            if raw.get("uuid").is_none() {
                continue;
            }
            let uuid = value_uuid(&raw["uuid"]).ok_or(ReadError::InvalidRow { line: line + 1 })?;
            let parent_uuid = match raw.get("parentUuid") {
                None | Some(Value::Null) => None,
                Some(value) => {
                    Some(value_uuid(value).ok_or(ReadError::InvalidRow { line: line + 1 })?)
                }
            };
            let is_meta = raw["isMeta"].as_bool().unwrap_or(false);
            by_uuid.entry(uuid).or_default().push(rows.len());
            rows.push(Row {
                uuid,
                parent_uuid,
                is_meta,
                raw,
            });
        }
        Ok(Self { rows, by_uuid })
    }

    /// Search all persisted rows, including rows cut from the current context.
    /// Return `Conflict` if multiple rows identify this delivery UUID or the stored text differs:
    /// either case prevents the delivery ledger from proving a unique, byte-identical landing.
    pub fn landing(&self, uuid: Uuid, text: &str) -> Landing {
        let mut matches = self
            .rows
            .iter()
            .filter(|row| row.delivery_uuid() == Some(uuid));
        let Some(row) = matches.next() else {
            return Landing::Absent;
        };
        if matches.next().is_some() || row.delivery_text().as_deref() != Some(text) {
            return Landing::Conflict;
        }
        Landing::Landed { row: row.uuid }
    }

    /// Page the active main chain oldest first, exclusively after the row-UUID cursor.
    /// Meta rows remain visible because `isMeta` also marks plugin and command messages, not just
    /// system notices. Notice attribution belongs to the delivery ledger in `thalamus-harness`.
    pub fn page(&self, cursor: Option<RowId>, limit: usize) -> Page {
        if limit == 0 {
            return Err(PageError::ZeroLimit);
        }
        let (chain, parents) = self.active_chain()?;
        let start = match cursor {
            None => 0,
            Some(uuid) => {
                chain
                    .iter()
                    .position(|&at| self.rows[at].uuid == uuid)
                    .ok_or(PageError::InvalidCursor(uuid))?
                    + 1
            }
        };
        let end = start.saturating_add(limit).min(chain.len());
        let rows: Vec<Row> = chain[start..end]
            .iter()
            .map(|&at| {
                let mut row = self.rows[at].clone();
                if let Some(parent) = parents.get(&row.uuid) {
                    row.parent_uuid = Some(*parent);
                }
                row
            })
            .collect();
        let next = (end < chain.len()).then(|| rows.last().expect("nonzero page limit").uuid);
        Ok(TranscriptPage { rows, next })
    }

    fn row_index(&self, uuid: RowId) -> Result<usize, PageError> {
        match self.by_uuid.get(&uuid).map(Vec::as_slice) {
            Some([index]) => Ok(*index),
            Some(_) => Err(PageError::AmbiguousRow(uuid)),
            None => Err(PageError::MissingParent(uuid)),
        }
    }

    fn active_chain(&self) -> Result<(Vec<usize>, HashMap<RowId, RowId>), PageError> {
        let (parents, tails) = self.compaction_links()?;
        let mut leaf = self
            .rows
            .iter()
            .rposition(|row| row.raw["isSidechain"] != true);
        // Compaction can retain old rows without appending them again. Redirect from the new
        // compact boundary or summary anchor to the last retained row so paging includes them.
        let mut redirected = HashSet::new();
        while let Some(index) = leaf {
            let uuid = self.rows[index].uuid;
            match tails.get(&uuid).filter(|&&tail| tail != uuid) {
                Some(&tail) => {
                    if !redirected.insert(uuid) {
                        return Err(PageError::Cycle(uuid));
                    }
                    leaf = Some(self.row_index(tail)?);
                }
                None => break,
            }
        }
        let mut at = leaf;
        let mut seen = HashSet::new();
        let mut chain = Vec::new();
        while let Some(index) = at {
            let row = &self.rows[index];
            if !seen.insert(row.uuid) {
                return Err(PageError::Cycle(row.uuid));
            }
            self.row_index(row.uuid)?;
            chain.push(index);
            // logicalParentUuid records provenance, not retained context. Crossing it would
            // resurrect messages that the compact operation deliberately removed.
            let parent = if row.is_compact_boundary() {
                None
            } else {
                parents.get(&row.uuid).copied().or(row.parent_uuid)
            };
            at = match parent {
                Some(parent) => Some(self.row_index(parent)?),
                None => None,
            };
        }
        chain.reverse();
        Ok((chain, parents))
    }

    fn compaction_links(&self) -> Result<CompactionLinks, PageError> {
        let mut parents = HashMap::new();
        let mut tails = HashMap::new();
        for boundary in self
            .rows
            .iter()
            .filter(|row| row.is_compact_boundary() && row.raw["isSidechain"] != true)
        {
            let metadata = field(&boundary.raw, "compactMetadata", "compact_metadata");
            let messages = field(metadata, "preservedMessages", "preserved_messages");
            let segment = field(metadata, "preservedSegment", "preserved_segment");
            let invalid = || PageError::InvalidCompaction(boundary.uuid);
            // An ordered preservedMessages UUID list supersedes the preservedSegment range:
            // retained rows need not have been contiguous in the old parent chain.
            let (anchor, kept) = if !messages.is_null() {
                let anchor =
                    value_uuid(field(messages, "anchorUuid", "anchor_uuid")).ok_or_else(invalid)?;
                let kept = messages["uuids"]
                    .as_array()
                    .ok_or_else(invalid)?
                    .iter()
                    .map(|value| value_uuid(value).ok_or_else(invalid))
                    .collect::<Result<Vec<_>, _>>()?;
                (anchor, kept)
            } else if !segment.is_null() {
                let anchor =
                    value_uuid(field(segment, "anchorUuid", "anchor_uuid")).ok_or_else(invalid)?;
                let head =
                    value_uuid(field(segment, "headUuid", "head_uuid")).ok_or_else(invalid)?;
                let mut at =
                    value_uuid(field(segment, "tailUuid", "tail_uuid")).ok_or_else(invalid)?;
                let mut kept = Vec::new();
                let mut seen = HashSet::new();
                loop {
                    if !seen.insert(at) {
                        return Err(PageError::Cycle(at));
                    }
                    let row = &self.rows[self.row_index(at)?];
                    kept.push(at);
                    if at == head {
                        break;
                    }
                    at = parents
                        .get(&at)
                        .copied()
                        .or(row.parent_uuid)
                        .ok_or_else(invalid)?;
                }
                kept.reverse();
                (anchor, kept)
            } else {
                continue;
            };
            self.row_index(anchor)?;
            let mut previous = anchor;
            let mut seen = HashSet::from([anchor]);
            for &uuid in &kept {
                self.row_index(uuid)?;
                if !seen.insert(uuid) {
                    return Err(PageError::Cycle(uuid));
                }
                parents.insert(uuid, previous);
                previous = uuid;
            }
            if let Some(&tail) = kept.last() {
                tails.insert(boundary.uuid, tail);
                tails.insert(anchor, tail);
                for uuid in kept {
                    tails.insert(uuid, tail);
                }
            }
        }
        Ok((parents, tails))
    }
}

type CompactionLinks = (HashMap<RowId, RowId>, HashMap<RowId, RowId>);

fn field<'a>(value: &'a Value, persisted: &str, streamed: &str) -> &'a Value {
    value
        .get(persisted)
        .or_else(|| value.get(streamed))
        .unwrap_or(&Value::Null)
}

fn value_uuid(value: &Value) -> Option<Uuid> {
    Uuid::parse_str(value.as_str()?).ok()
}

fn plain_text(content: &Value) -> Option<String> {
    match content {
        Value::String(text) => Some(text.clone()),
        Value::Array(parts) => parts
            .iter()
            .map(|part| {
                (part["type"] == "text")
                    .then(|| part["text"].as_str())
                    .flatten()
            })
            .collect::<Option<String>>(),
        _ => None,
    }
}

#[cfg(test)]
#[path = "transcript/tests.rs"]
mod tests;
