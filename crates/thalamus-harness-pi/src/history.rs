//! On-demand, read-only history of Pi's append-only JSONL journal. The window's
//! first entry, not the last physical line, chooses the branch to walk; a session
//! with no window walks from Pi's own leaf, the journal's last entry.
use serde::{Deserialize, Serialize};
use serde_json::{value::RawValue, Value};
use std::{
    fs::File,
    io::{self, Read, Seek, SeekFrom},
    path::Path,
    time::SystemTime,
};

const BLOCK_BYTES: usize = 8192;
const MAX_HEADER_BYTES: usize = 64 << 10;
const MAX_ENTRY_BYTES: usize = 64 << 20;
pub const MAX_PAGE_ENTRIES: usize = 200;

/// Portable journal incarnation evidence. Creation time is optional because some
/// filesystems do not expose it. Exact header bytes also detect Pi's in-place
/// format migrations, which change the header version but retain the session id.
/// This is not an inode/file-index guarantee against arbitrary external edits
/// that preserve both the header and the cursor's entry at its original offset.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileIdentity {
    created: Option<SystemTime>,
    header: String,
}

/// An exclusive backward-page boundary at the start of a complete JSONL entry.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Cursor {
    pub identity: FileIdentity,
    pub offset: u64,
    pub entry_id: String,
}

#[derive(Debug)]
pub enum Error {
    Io(io::Error),
    InvalidFile(&'static str),
    InvalidEntry,
    InvalidLimit,
    EntryTooLarge,
    CursorExpired,
    /// A forward read would have walked past its bound of counted entries.
    TooFar,
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(error) => error.fmt(f),
            Self::InvalidFile(reason) => write!(f, "invalid Pi history: {reason}"),
            Self::InvalidEntry => f.write_str("invalid Pi history entry"),
            Self::InvalidLimit => f.write_str("invalid history limit"),
            Self::EntryTooLarge => f.write_str("Pi history entry too large"),
            Self::CursorExpired => f.write_str("cursor_expired"),
            Self::TooFar => f.write_str("history seek too far"),
        }
    }
}
impl std::error::Error for Error {}
impl From<io::Error> for Error {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

#[derive(Debug)]
pub struct Entry {
    pub cursor: Cursor,
    pub raw: Box<RawValue>,
    parent_id: Option<String>,
    counted: bool,
}

/// Entry kinds that take a message ordinal under llm-runner's Pi counting rule:
/// conversation messages, extension messages and branch summaries. The rest
/// (session info, model and thinking changes, labels, compactions, context edits)
/// are control entries a history page leaves out.
fn counted(kind: &str) -> bool {
    matches!(kind, "message" | "custom_message" | "branch_summary")
}

/// Entries are oldest first, in parent-chain order, without control records.
/// Resume before the first entry's cursor when `more` is true.
#[derive(Debug)]
pub struct Page {
    pub entries: Vec<Entry>,
    pub more: bool,
}

pub struct HistoryReader {
    file: File,
    length: u64,
    identity: FileIdentity,
    block_start: u64,
    block: Vec<u8>,
    bytes_read: u64,
}

impl HistoryReader {
    /// Open only for reading. All metadata and cursor evidence come from this
    /// handle; appends after open are left for the next request.
    pub fn open(path: &Path, session_id: &str) -> Result<Self, Error> {
        let file = File::open(path)?;
        let metadata = file.metadata()?;
        if !metadata.is_file() {
            return Err(Error::InvalidFile("not a regular file"));
        }
        let mut reader = Self {
            file,
            length: metadata.len(),
            identity: FileIdentity {
                created: metadata.created().ok(),
                header: String::new(),
            },
            block_start: 0,
            block: Vec::new(),
            bytes_read: 0,
        };
        let header = reader.line_at(0, MAX_HEADER_BYTES)?;
        let value: Value = serde_json::from_slice(&header)
            .map_err(|_| Error::InvalidFile("invalid session header"))?;
        if value["type"] != "session" || value["id"].as_str() != Some(session_id) {
            return Err(Error::InvalidFile("session header mismatch"));
        }
        reader.identity.header = String::from_utf8(header)
            .map_err(|_| Error::InvalidFile("non-UTF-8 session header"))?;
        Ok(reader)
    }

    /// Actual file bytes read, including header and cursor validation. Cache hits
    /// do not increment the counter; no full-file index is built or retained.
    pub fn bytes_read(&self) -> u64 {
        self.bytes_read
    }

    fn byte(&mut self, at: u64) -> Result<u8, Error> {
        if at >= self.length {
            return Err(Error::CursorExpired);
        }
        if self.block.is_empty()
            || at < self.block_start
            || at >= self.block_start + self.block.len() as u64
        {
            self.block_start = at / BLOCK_BYTES as u64 * BLOCK_BYTES as u64;
            let size = (self.length - self.block_start).min(BLOCK_BYTES as u64) as usize;
            self.block.resize(size, 0);
            self.file.seek(SeekFrom::Start(self.block_start))?;
            self.file.read_exact(&mut self.block)?;
            self.bytes_read += size as u64;
        }
        Ok(self.block[(at - self.block_start) as usize])
    }

    fn line_at(&mut self, offset: u64, max: usize) -> Result<Vec<u8>, Error> {
        if offset >= self.length || (offset != 0 && self.byte(offset - 1)? != b'\n') {
            return Err(Error::CursorExpired);
        }
        let mut raw = Vec::new();
        for at in offset..self.length {
            let byte = self.byte(at)?;
            if byte == b'\n' {
                return Ok(raw);
            }
            if raw.len() == max {
                return Err(Error::EntryTooLarge);
            }
            raw.push(byte);
        }
        Err(Error::CursorExpired)
    }

    fn previous_line(&mut self, end: &mut u64) -> Result<Option<(u64, Vec<u8>)>, Error> {
        if *end == 0 {
            return Ok(None);
        }
        // A missing LF at the snapshot's EOF is an uncommitted/torn append, even
        // if its bytes happen to parse as JSON. Discard it without allocating it.
        if *end == self.length && self.byte(*end - 1)? != b'\n' {
            while *end > 0 && self.byte(*end - 1)? != b'\n' {
                *end -= 1;
            }
            if *end == 0 {
                return Ok(None);
            }
        }
        *end -= 1;
        let mut raw = Vec::new();
        while *end > 0 && self.byte(*end - 1)? != b'\n' {
            *end -= 1;
            if raw.len() == MAX_ENTRY_BYTES {
                return Err(Error::EntryTooLarge);
            }
            raw.push(self.byte(*end)?);
        }
        raw.reverse();
        Ok(Some((*end, raw)))
    }

    fn entry(&self, offset: u64, raw: Vec<u8>) -> Result<Option<Entry>, Error> {
        if raw.iter().all(u8::is_ascii_whitespace) {
            return Ok(None);
        }
        #[derive(Deserialize)]
        struct Fields {
            #[serde(rename = "type")]
            kind: String,
            id: String,
            #[serde(rename = "parentId")]
            parent_id: Option<String>,
        }
        let fields: Fields = serde_json::from_slice(&raw).map_err(|_| Error::InvalidEntry)?;
        if fields.kind == "session" {
            return Ok(None);
        }
        if fields.id.is_empty() || fields.parent_id.as_ref().is_some_and(String::is_empty) {
            return Err(Error::InvalidEntry);
        }
        let raw = String::from_utf8(raw).map_err(|_| Error::InvalidEntry)?;
        Ok(Some(Entry {
            cursor: Cursor {
                identity: self.identity.clone(),
                offset,
                entry_id: fields.id,
            },
            raw: RawValue::from_string(raw).map_err(|_| Error::InvalidEntry)?,
            parent_id: fields.parent_id,
            counted: counted(&fields.kind),
        }))
    }

    /// Locate the authoritative first window entry from the tail, never from the
    /// beginning. Only this initial lookup may cross newer window entries.
    pub fn cursor(&mut self, entry_id: &str) -> Result<Option<Cursor>, Error> {
        let mut end = self.length;
        while let Some((offset, raw)) = self.previous_line(&mut end)? {
            if let Some(entry) = self.entry(offset, raw)? {
                if entry.cursor.entry_id == entry_id {
                    return Ok(Some(entry.cursor));
                }
            }
        }
        Ok(None)
    }

    fn validate(&mut self, cursor: &Cursor) -> Result<Entry, Error> {
        if cursor.identity != self.identity {
            return Err(Error::CursorExpired);
        }
        let raw = self.line_at(cursor.offset, MAX_ENTRY_BYTES)?;
        self.entry(cursor.offset, raw)?
            .filter(|entry| entry.cursor.entry_id == cursor.entry_id)
            .ok_or(Error::CursorExpired)
    }

    fn parent(&mut self, offset: u64, parent_id: Option<&str>) -> Result<Option<Entry>, Error> {
        let Some(parent) = parent_id else {
            return Ok(None);
        };
        let mut end = offset;
        while let Some((offset, raw)) = self.previous_line(&mut end)? {
            if let Some(candidate) = self.entry(offset, raw)? {
                if candidate.cursor.entry_id == parent {
                    return Ok(Some(candidate));
                }
            }
        }
        // A named parent must exist before its child; don't silently truncate a
        // history whose journal was rewritten, truncated or corrupted.
        Err(Error::CursorExpired)
    }

    /// The journal's last committed entry, which is Pi's leaf: the active path ends
    /// there. None for a journal holding only its header.
    pub fn leaf(&mut self) -> Result<Option<Cursor>, Error> {
        let mut end = self.length;
        while let Some((offset, raw)) = self.previous_line(&mut end)? {
            if let Some(entry) = self.entry(offset, raw)? {
                return Ok(Some(entry.cursor));
            }
        }
        Ok(None)
    }

    /// Up to `limit` counted entries before `before` on its chain, oldest first.
    pub fn page(&mut self, before: &Cursor, limit: usize) -> Result<Page, Error> {
        let anchor = self.validate(before)?;
        self.walk(anchor, false, limit)
    }

    /// Up to `limit` counted entries ending with `through` itself, oldest first.
    pub fn page_through(&mut self, through: &Cursor, limit: usize) -> Result<Page, Error> {
        let anchor = self.validate(through)?;
        self.walk(anchor, true, limit)
    }

    fn walk(&mut self, start: Entry, include_start: bool, limit: usize) -> Result<Page, Error> {
        if limit == 0 || limit > MAX_PAGE_ENTRIES {
            return Err(Error::InvalidLimit);
        }
        let mut offset = start.cursor.offset;
        let mut parent_id = start.parent_id.clone();
        let mut entries = Vec::new();
        if include_start && start.counted {
            entries.push(start);
        }
        while let Some(parent) = self.parent(offset, parent_id.as_deref())? {
            offset = parent.cursor.offset;
            parent_id = parent.parent_id.clone();
            if parent.counted {
                if entries.len() == limit {
                    entries.reverse();
                    return Ok(Page {
                        entries,
                        more: true,
                    });
                }
                entries.push(parent);
            }
        }
        entries.reverse();
        Ok(Page {
            entries,
            more: false,
        })
    }

    /// Up to `limit` counted entries after `after` (and `after` itself when
    /// `inclusive`) on the chain that ends at `end`, oldest first. `end` itself is
    /// included only when `include_end`. `more` says counted entries remain between
    /// the last returned one and `end`. The journal links entries only to their
    /// parents, so the read walks back from `end` to `after`; a walk that passes
    /// `max_entries` counted entries before reaching `after` is refused as `TooFar`,
    /// and an `after` that isn't on the chain as `CursorExpired`.
    pub fn after(
        &mut self,
        end: &Cursor,
        include_end: bool,
        after: &Cursor,
        inclusive: bool,
        limit: usize,
        max_entries: usize,
    ) -> Result<Page, Error> {
        if limit == 0 || limit > MAX_PAGE_ENTRIES {
            return Err(Error::InvalidLimit);
        }
        self.validate(after)?;
        let mut current = self.validate(end)?;
        let mut include = include_end;
        // Newest first while walking; only the `limit` oldest before `after` are kept.
        let mut kept = std::collections::VecDeque::with_capacity(limit + 1);
        let mut more = false;
        let mut walked = 0usize;
        loop {
            let reached = current.cursor.entry_id == after.entry_id;
            let (offset, parent_id) = (current.cursor.offset, current.parent_id.clone());
            if current.counted && (if reached { inclusive } else { include }) {
                walked += 1;
                if walked > max_entries {
                    return Err(Error::TooFar);
                }
                kept.push_back(current);
                if kept.len() > limit {
                    kept.pop_front();
                    more = true;
                }
            }
            if reached {
                let mut entries: Vec<Entry> = kept.into_iter().collect();
                entries.reverse();
                return Ok(Page { entries, more });
            }
            include = true;
            current = self
                .parent(offset, parent_id.as_deref())?
                .ok_or(Error::CursorExpired)?;
        }
    }

    /// Point lookup on the first window entry's ancestor chain, inclusive of the
    /// anchor. An abandoned branch can never satisfy a point read.
    pub fn message(&mut self, anchor: &Cursor, mid: &str) -> Result<Option<Entry>, Error> {
        let mut current = self.validate(anchor)?;
        loop {
            if current.cursor.entry_id == mid {
                return Ok(current.counted.then_some(current));
            }
            let Some(parent) = self.parent(current.cursor.offset, current.parent_id.as_deref())?
            else {
                return Ok(None);
            };
            current = parent;
        }
    }
}

#[cfg(test)]
mod tests;
