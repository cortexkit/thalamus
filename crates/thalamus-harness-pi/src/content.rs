//! Point reads of Pi entries from the session's own JSONL journal, so the runner keeps no
//! copy of an entry Pi already stores. Read-only: Pi is the only writer of its journal.
//!
//! Pi appends one JSON line per entry and rewrites the whole file only when it writes the
//! header of an empty file, migrates a file from an older format on load, or starts a new
//! file for a branch. The active path is the `parentId` chain from the leaf, the last
//! entry in file order. Lines off that chain belong to abandoned branches and are never
//! served.
//!
//! The index holds, for entries on the active path walked so far, each entry's byte
//! offset, and for each target the offset of the active path's last `context_edit`. It is
//! built backward from the end of the file only as far as reads need, so a read near the
//! leaf never touches older history, and grows forward with Pi's appends. A walk for an
//! entry that is no longer on the active path ends at that entry's own line, since the
//! lines a walk passes between two entries of the path are noted as off it; only an id
//! the journal doesn't hold at all is looked for back to the root. Any sign that
//! the file was rewritten (it got shorter, its header or creation time changed, an
//! indexed line no longer names its entry) or that the leaf moved to another branch drops
//! the index and rebuilds it from the end.
use serde::Deserialize;
use serde_json::Value;
use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::SystemTime;

mod intake;
pub use intake::PathBatch;

const BLOCK_BYTES: usize = 64 << 10;
/// How much of the file's start a read takes for the session's header line, which every
/// read checks; a longer header is read on from there.
const HEADER_BYTES: u64 = 4 << 10;
pub const MAX_LINE_BYTES: usize = 64 << 20;

#[derive(Debug)]
pub enum Error {
    Io(io::Error),
    /// The file isn't this session's journal, or a line isn't a Pi entry.
    Invalid(String),
    /// The caller's serving of an entry ([`Journal::served_after`]) refused it, for this
    /// reason.
    Served(String),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(error) => write!(f, "Pi journal unreadable: {error}"),
            Self::Invalid(reason) => write!(f, "Pi journal invalid: {reason}"),
            Self::Served(reason) => f.write_str(reason),
        }
    }
}

impl std::error::Error for Error {}

impl From<io::Error> for Error {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

/// An entry as served for reading: its stored JSON, and the stored JSON of the active
/// path's last `context_edit` that targets it, if any.
#[derive(Debug, Clone, PartialEq)]
pub struct Found {
    pub entry: Value,
    pub last_edit: Option<Value>,
}

#[derive(Deserialize)]
struct Fields {
    #[serde(rename = "type")]
    kind: String,
    #[serde(default)]
    id: Option<String>,
    #[serde(rename = "parentId", default)]
    parent_id: Option<String>,
    #[serde(rename = "targetId", default)]
    target_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
struct Identity {
    header: Vec<u8>,
    created: Option<SystemTime>,
}

#[derive(Default)]
struct Index {
    identity: Option<Identity>,
    /// End of the last complete line the index covers.
    end: u64,
    /// The newest entry on the active path.
    leaf: Option<String>,
    /// The entries on the active path walked so far, by id: each one's line offset.
    on_path: HashMap<Arc<str>, u64>,
    /// The same entries in path order, oldest first. A walk adds the parent of the oldest
    /// one and Pi appends after the newest, so they are always one unbroken stretch of the
    /// path ending at the leaf, in rising offsets, and the entries after one of them are
    /// found from its offset alone. A window read so costs its window, however far back
    /// point reads have walked.
    order: VecDeque<(u64, Arc<str>)>,
    /// The ids of the lines a backward walk passed that are not on the active path, such
    /// as an abandoned branch's. Ids are unique in the journal, so an id found here is
    /// answered as off the path without walking on to the root.
    off_path: HashSet<String>,
    /// Target id to the offset of the active path's last edit of it.
    edits: HashMap<String, u64>,
    /// The offset of the newest compaction among the entries walked so far.
    compaction: Option<u64>,
    /// Where a backward walk resumes: the oldest walked entry's offset and the parent it
    /// still needs. `None` once the walk reached the root.
    frontier: Option<(u64, String)>,
    /// How many indexed entries reads of the entries after one have looked at, for the
    /// test that a window read costs its window.
    #[cfg(test)]
    examined: std::cell::Cell<usize>,
}

impl Index {
    /// `id`, at `offset`, is the active path's new leaf.
    fn push_newest(&mut self, id: &str, offset: u64) {
        let id: Arc<str> = id.into();
        self.on_path.insert(id.clone(), offset);
        self.order.push_back((offset, id));
    }

    /// `id`, at `offset`, is the parent of the oldest entry walked so far.
    fn push_oldest(&mut self, id: &str, offset: u64) {
        let id: Arc<str> = id.into();
        self.on_path.insert(id.clone(), offset);
        self.order.push_front((offset, id));
    }

    /// The walked entries after the one whose line starts at `start` (all of them when
    /// `None`), oldest first, each with its line offset.
    fn after(&self, start: Option<u64>) -> Vec<(u64, Arc<str>)> {
        let from = start.map_or(0, |start| {
            self.order.partition_point(|(at, _)| *at <= start)
        });
        #[cfg(test)]
        self.examined
            .set(self.examined.get() + self.order.len() - from);
        self.order.range(from..).cloned().collect()
    }

    /// Whether a walk already knows where `id` stands: on the active path, or off it.
    fn placed(&self, id: &str) -> bool {
        self.on_path.contains_key(id) || self.off_path.contains(id)
    }
}

/// One session's journal, read on demand.
pub struct Journal {
    path: PathBuf,
    session: String,
    intake_file: Option<File>,
    index: Index,
    /// A stretch of the file, kept for the length of one lookup so a walk or a run of
    /// neighbouring entries reads each byte once: one block, or, when a backward walk
    /// meets a line that begins before the cached bytes, that line with the block before.
    cache_start: u64,
    cache: Vec<u8>,
    /// Bytes read from the file, for the cost test.
    #[cfg(any(test, debug_assertions))]
    bytes_read: u64,
    /// Bytes copied to put lines together that begin before the cached bytes.
    #[cfg(test)]
    bytes_joined: u64,
    /// Lines already parsed for a windowed read ([`Self::path_after`]), by offset. A line
    /// never changes while the file keeps its identity, so the next read parses only
    /// lines new since; lines before the window are dropped.
    parsed: HashMap<u64, Value>,
    /// The rows a windowed read of served rows ([`Self::served_after`]) answered, by the
    /// offset of each entry's line and of its last edit's, with the memory each takes,
    /// and their sum. Like [`Self::parsed`], a row is taken again only while the file
    /// keeps its identity and the active path its branch; anything else drops them all.
    served: HashMap<(u64, Option<u64>), (Arc<Value>, usize)>,
    served_heap: usize,
}

impl Journal {
    /// Validate the active path of a fixed journal, or check a single named entry
    /// on that path. Unlike a history read, verification does not retain rows or
    /// build an index for subsequent queries.
    pub fn verify_path(path: &Path, session: &str, wanted: Option<&str>) -> Result<bool, Error> {
        Self::verify_file(path, File::open(path)?, session, wanted)
    }

    /// Validate the active path on the descriptor the caller already verified.
    pub fn verify_file(
        path: &Path,
        mut file: File,
        session: &str,
        wanted: Option<&str>,
    ) -> Result<bool, Error> {
        let mut reader = Self::new(path, session);
        reader.refresh(&mut file)?;
        let mut last_edit = wanted.and_then(|id| reader.index.edits.get(id).copied());
        if let Some(leaf) = reader.index.leaf.as_deref() {
            if wanted.is_none() || wanted == Some(leaf) {
                let offset = reader.index.on_path[leaf];
                if reader.read_entry(&mut file, offset)?["id"].as_str()
                    != reader.index.leaf.as_deref()
                {
                    return Err(Error::Invalid(
                        "journal changed while it was being read".into(),
                    ));
                }
                if wanted.is_some() {
                    return reader.verify_edit(&mut file, wanted, last_edit);
                }
            }
        }
        let mut frontier = reader.index.frontier.take();
        while let Some((mut end, parent)) = frontier.take() {
            loop {
                let Some((offset, line)) = reader.line_before(&mut file, end)? else {
                    return Err(Error::Invalid(format!(
                        "entry {parent} named as a parent is not in the journal"
                    )));
                };
                end = offset;
                let Some(fields) = parse(&line)? else {
                    continue;
                };
                let id = fields.id.as_deref();
                if id == Some(parent.as_str()) {
                    if last_edit.is_none()
                        && fields.kind == "context_edit"
                        && wanted.is_some()
                        && fields.target_id.as_deref() == wanted
                    {
                        last_edit = Some(offset);
                    }
                    if wanted == id {
                        return reader.verify_edit(&mut file, wanted, last_edit);
                    }
                    frontier = fields.parent_id.map(|parent| (offset, parent));
                    break;
                }
                if wanted.is_some() && wanted == id && fields.kind != "session" {
                    return Ok(false);
                }
            }
        }
        Ok(wanted.is_none())
    }

    fn verify_edit(
        &mut self,
        file: &mut File,
        wanted: Option<&str>,
        offset: Option<u64>,
    ) -> Result<bool, Error> {
        if let Some(offset) = offset {
            let edit = self.read_entry(file, offset)?;
            if edit["type"] != "context_edit" || edit["targetId"].as_str() != wanted {
                return Err(Error::Invalid(
                    "journal changed while it was being read".into(),
                ));
            }
        }
        Ok(true)
    }

    pub fn new(path: &Path, session: &str) -> Self {
        Self {
            path: path.to_owned(),
            session: session.to_owned(),
            intake_file: None,
            index: Index::default(),
            cache_start: 0,
            cache: Vec::new(),
            #[cfg(any(test, debug_assertions))]
            bytes_read: 0,
            #[cfg(test)]
            bytes_joined: 0,
            parsed: HashMap::new(),
            served: HashMap::new(),
            served_heap: 0,
        }
    }

    #[cfg(any(test, debug_assertions))]
    pub fn read_cost(&self) -> (u64, usize) {
        (
            self.bytes_read,
            self.index.order.len() + self.index.off_path.len() + self.parsed.len(),
        )
    }

    /// The named entries on the active path, each with the active path's last edit of
    /// it. An id the active path doesn't hold is absent from the answer.
    pub fn entries(&mut self, ids: &[&str]) -> Result<HashMap<String, Found>, Error> {
        match self.lookup(ids) {
            Err(Rewritten) => {
                // An indexed line no longer names its entry: the file was rewritten.
                self.index = Index::default();
                self.lookup(ids)
                    .map_err(|_| Error::Invalid("journal changed while it was being read".into()))?
            }
            Ok(result) => result,
        }
    }

    /// Every entry on the active path, oldest first, each with the active path's last
    /// edit of it: the session as Pi builds it, control entries (compactions, model
    /// changes, edits) included.
    pub fn path(&mut self) -> Result<Vec<Found>, Error> {
        Ok(self.path_after(None)?.unwrap_or_default())
    }

    /// The entries after entry `after` on the active path (all of them when `after` is
    /// `None`), oldest first, as [`Self::path`] gives them; `None` when `after` isn't on
    /// the active path. Only the lines from `after` to the leaf are read: the walk back
    /// from the leaf stops at `after`, and the lines parsed for one call are kept for the
    /// next, so a call after Pi appended parses only the new lines. Nothing before
    /// `after` is kept.
    pub fn path_after(&mut self, after: Option<&str>) -> Result<Option<Vec<Found>>, Error> {
        match self.read_after(after) {
            Err(Rewritten) => {
                self.index = Index::default();
                self.parsed.clear();
                self.read_after(after)
                    .map_err(|_| Error::Invalid("journal changed while it was being read".into()))?
            }
            Ok(result) => result,
        }
    }

    /// Prove `after` on the active path and read its raw suffix within both budgets.
    /// `None` means the anchor is absent or the suffix cannot be proved within the
    /// budgets. A cold proof never indexes a prefix before the bounded tail.
    pub fn bounded_tail_after(
        &mut self,
        after: &str,
        rows: usize,
        bytes: u64,
    ) -> Result<Option<Vec<Value>>, Error> {
        let mut file = File::open(&self.path)?;
        let length = file.metadata()?.len();
        self.index = Index::default();
        self.parsed.clear();
        self.forget_served();
        self.load(&mut file, 0, HEADER_BYTES.min(length))?;
        let Some(header_end) = self.cache.iter().position(|byte| *byte == b'\n') else {
            return Ok(None);
        };
        self.check_header(&self.cache[..header_end])?;
        let floor = length.saturating_sub(bytes);
        self.start_from_tail(&mut file, length, floor)?;
        self.bounded_prefix(&mut file, after, None, rows, bytes, floor)
    }

    /// Read the newest matching entry and its active edit without walking any of
    /// the path before the tail budget. Use a fresh reader for this proof.
    pub fn newest_in_tail(
        mut self,
        bytes: u64,
        matches: impl Fn(&Value) -> bool,
    ) -> Result<Option<Found>, Error> {
        let mut file = File::open(&self.path)?;
        let length = file.metadata()?.len();
        let header = self.read_header(&mut file, length)?;
        self.check_header(&header)?;
        let floor = length.saturating_sub(bytes);
        self.start_from_tail(&mut file, length, floor)?;
        if self.index.end != length {
            return Err(io::Error::from(io::ErrorKind::WouldBlock).into());
        }
        let mut seen = 0;
        loop {
            if seen == self.index.order.len() {
                if self.index.frontier.is_none() {
                    return if seen != 0 || floor == 0 {
                        Ok(None)
                    } else {
                        Err(Error::Invalid(
                            "the tail does not reach a journal entry".into(),
                        ))
                    };
                }
                self.walk_from(&mut file, floor, &|index| index.order.len() > seen)?;
                if seen == self.index.order.len() {
                    return Err(Error::Invalid(
                        "the newest message is outside the tail budget".into(),
                    ));
                }
            }
            let (at, id) = self.index.order[self.index.order.len() - 1 - seen].clone();
            let entry = self.read_entry(&mut file, at)?;
            if entry["id"].as_str() != Some(&*id) {
                return Err(Error::Invalid(
                    "journal changed while reading its tail".into(),
                ));
            }
            if matches(&entry) {
                let last_edit = self
                    .index
                    .edits
                    .get(&*id)
                    .copied()
                    .map(|at| self.read_entry(&mut file, at))
                    .transpose()?;
                return Ok(Some(Found { entry, last_edit }));
            }
            seen += 1;
        }
    }

    fn bounded_prefix(
        &mut self,
        file: &mut File,
        after: &str,
        through: Option<&str>,
        rows: usize,
        bytes: u64,
        floor: u64,
    ) -> Result<Option<Vec<Value>>, Error> {
        let order_end = match through {
            None => self.index.end,
            Some(id) => {
                let Some(&offset) = self.index.on_path.get(id) else {
                    return Ok(None);
                };
                let Some((_, end)) = self.line_from_budget(
                    file,
                    offset,
                    usize::try_from(bytes).unwrap_or(usize::MAX),
                )?
                else {
                    return Ok(None);
                };
                end
            }
        };
        let floor = floor.max(order_end.saturating_sub(bytes));
        let was_indexed = self.index.order.len() + self.index.off_path.len();
        self.walk_from(file, floor, &|index| {
            index.placed(after) || index.order.len() + index.off_path.len() - was_indexed > rows
        })?;
        let Some(&start) = self.index.on_path.get(after).filter(|at| **at >= floor) else {
            return Ok(None);
        };
        let first = self.index.order.partition_point(|(at, _)| *at <= start);
        let end = self.index.order.partition_point(|(at, _)| *at < order_end);
        if start >= order_end || end - first > rows {
            return Ok(None);
        }
        let mut entries = Vec::with_capacity(end - first);
        for i in first..end {
            let (at, id) = self.index.order[i].clone();
            let entry = self.read_entry(file, at)?;
            if entry["id"].as_str() != Some(&*id) {
                return Err(Error::Invalid(
                    "journal changed while it was being read".into(),
                ));
            }
            entries.push(entry);
        }
        Ok(Some(entries))
    }

    /// The ids of the newest entries on the active path, newest first: at least `limit`
    /// of them when the path is that long, and whether they reach the path's first entry.
    /// A journal that doesn't exist yet has none. A reader that lost its place on the path
    /// (the path moved to another branch) asks for these to find the newest entry it
    /// still knows, at the cost of the entries it looks through, not the journal.
    pub fn newest_ids(&mut self, limit: usize) -> Result<(Vec<String>, bool), Error> {
        let mut file = match File::open(&self.path) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok((Vec::new(), true))
            }
            Err(error) => return Err(error.into()),
        };
        self.cache.clear();
        self.refresh(&mut file)?;
        self.walk(&mut file, &|index| index.order.len() >= limit)?;
        let ids = self
            .index
            .order
            .iter()
            .rev()
            .map(|(_, id)| id.to_string())
            .collect();
        Ok((ids, self.index.frontier.is_none()))
    }

    fn read_after(
        &mut self,
        after: Option<&str>,
    ) -> Result<Result<Option<Vec<Found>>, Error>, Rewritten> {
        let mut file = match File::open(&self.path) {
            Ok(file) => file,
            // Pi writes a session's file only once its first reply ends; until then the
            // session's entries are held in memory by Pi, and none are on disk, so the
            // path is empty and no entry starts a window on it.
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(Ok(after.is_none().then(Vec::new)))
            }
            Err(error) => return Ok(Err(error.into())),
        };
        self.cache.clear();
        if let Err(error) = self.refresh(&mut file) {
            return Ok(Err(error));
        }
        if let Err(error) = self.walk_until(&mut file, after) {
            return Ok(Err(error));
        }
        let start = match after {
            None => None,
            Some(after) => match self.index.on_path.get(after) {
                Some(at) => Some(*at),
                None => return Ok(Ok(None)),
            },
        };
        match start {
            // Lines before the window are never read again for it.
            Some(start) => self.parsed.retain(|at, _| *at >= start),
            // A whole-path read keeps nothing: it would hold the whole journal.
            None => self.parsed.clear(),
        }
        let path = self.index.after(start);
        let keep = start.is_some();
        let mut out = Vec::with_capacity(path.len());
        for (offset, id) in path {
            let entry = match self.parsed_entry(&mut file, offset, keep) {
                Ok(entry) => entry,
                Err(error) => return Ok(Err(error)),
            };
            if entry["id"].as_str() != Some(&*id) {
                return Err(Rewritten);
            }
            let last_edit = match self.index.edits.get(&*id).copied() {
                Some(at) => match self.parsed_entry(&mut file, at, keep) {
                    Ok(edit) => Some(edit),
                    Err(error) => return Ok(Err(error)),
                },
                None => None,
            };
            out.push(Found { entry, last_edit });
        }
        Ok(Ok(Some(out)))
    }

    /// The entries after entry `after` on the active path, as [`Self::path_after`] finds
    /// them, each served by `serve` from the entry and the active path's last edit of it,
    /// which also answers how much memory the served row takes; `None` when `after` isn't
    /// on the active path. The rows a windowed read serves are kept and shared with the
    /// answer, so the next read serves only entries new since, or whose last edit
    /// changed, and hands the rest back as they are. They are dropped whenever what
    /// [`Self::parsed`] keeps is (the file was replaced, shortened or rewritten), when the
    /// active path moves to another branch, and when nothing is read after an entry:
    /// a whole-path read keeps nothing. `serve`'s refusal is answered as
    /// [`Error::Served`].
    pub fn served_after<F>(&mut self, after: Option<&str>, serve: F) -> Result<Served, Error>
    where
        F: Fn(Value, Option<&Value>) -> Result<(Value, usize), String>,
    {
        let result = match self.serve_after(after, &serve) {
            Err(Rewritten) => {
                self.index = Index::default();
                self.parsed.clear();
                self.forget_served();
                self.serve_after(after, &serve)
                    .map_err(|_| Error::Invalid("journal changed while it was being read".into()))?
            }
            Ok(result) => result,
        };
        // A read that failed part way kept only some of its rows: none are kept.
        if result.is_err() {
            self.forget_served();
        }
        result
    }

    /// How much memory the rows [`Self::served_after`] keeps take, as its `serve` counted
    /// them.
    pub fn served_heap(&self) -> usize {
        self.served_heap
    }

    /// Drop the rows [`Self::served_after`] keeps: the next read serves every entry again.
    pub fn forget_served(&mut self) {
        self.served.clear();
        self.served_heap = 0;
    }

    fn serve_after<F>(
        &mut self,
        after: Option<&str>,
        serve: &F,
    ) -> Result<Result<Served, Error>, Rewritten>
    where
        F: Fn(Value, Option<&Value>) -> Result<(Value, usize), String>,
    {
        let mut file = match File::open(&self.path) {
            Ok(file) => file,
            // As in `read_after`: no file yet is an empty path.
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                self.forget_served();
                return Ok(Ok(after.is_none().then(Vec::new)));
            }
            Err(error) => return Ok(Err(error.into())),
        };
        self.cache.clear();
        if let Err(error) = self.refresh(&mut file) {
            return Ok(Err(error));
        }
        if let Err(error) = self.walk_until(&mut file, after) {
            return Ok(Err(error));
        }
        let start = match after {
            None => None,
            Some(after) => match self.index.on_path.get(after) {
                Some(at) => Some(*at),
                None => return Ok(Ok(None)),
            },
        };
        let path: Vec<(u64, Arc<str>, Option<u64>)> = self
            .index
            .after(start)
            .into_iter()
            .map(|(at, id)| {
                let edit = self.index.edits.get(&*id).copied();
                (at, id, edit)
            })
            .collect();
        // The rows this read serves, which replace what was kept: rows before the window
        // are never served again for it.
        let mut kept = HashMap::with_capacity(path.len());
        let mut heap = 0;
        let mut out = Vec::with_capacity(path.len());
        for (offset, id, edit) in path {
            let key = (offset, edit);
            let (row, size) = match self.served.remove(&key) {
                Some(served) => served,
                None => {
                    let entry = match self.read_entry(&mut file, offset) {
                        Ok(entry) => entry,
                        Err(error) => return Ok(Err(error)),
                    };
                    if entry["id"].as_str() != Some(&*id) {
                        return Err(Rewritten);
                    }
                    let last_edit = match edit {
                        Some(at) => match self.read_entry(&mut file, at) {
                            Ok(edit) => Some(edit),
                            Err(error) => return Ok(Err(error)),
                        },
                        None => None,
                    };
                    match serve(entry, last_edit.as_ref()) {
                        Ok((served, size)) => (Arc::new(served), size),
                        Err(reason) => return Ok(Err(Error::Served(reason))),
                    }
                }
            };
            heap += size;
            out.push(row.clone());
            kept.insert(key, (row, size));
        }
        if start.is_some() {
            self.served = kept;
            self.served_heap = heap;
        } else {
            // A whole-path read keeps nothing: it would hold the whole journal.
            self.forget_served();
        }
        Ok(Ok(Some(out)))
    }

    fn parsed_entry(&mut self, file: &mut File, offset: u64, keep: bool) -> Result<Value, Error> {
        if let Some(entry) = self.parsed.get(&offset) {
            return Ok(entry.clone());
        }
        let entry = self.read_entry(file, offset)?;
        if keep {
            self.parsed.insert(offset, entry.clone());
        }
        Ok(entry)
    }

    /// Walk the active path backward, indexing every entry on it, until `stop` is placed
    /// (indexed, or passed and found off the path) or the path's first entry is indexed
    /// (always, when `stop` is `None`). A window that starts after an entry no longer on
    /// the path is so answered from that entry's own line, the window's first offset,
    /// rather than from the root.
    fn walk_until(&mut self, file: &mut File, stop: Option<&str>) -> Result<(), Error> {
        self.walk(file, &|index| stop.is_some_and(|stop| index.placed(stop)))
    }

    /// Walk the active path backward, one parent at a time, indexing every entry on it,
    /// until `done` holds or the path's first entry is indexed. The lines between two
    /// neighbouring entries of the path are off it; each one passed is noted
    /// ([`Index::off_path`]), so a walk for an entry off the path ends at that entry's
    /// line.
    fn walk(&mut self, file: &mut File, done: &dyn Fn(&Index) -> bool) -> Result<(), Error> {
        self.walk_from(file, 0, done)
    }

    fn walk_from(
        &mut self,
        file: &mut File,
        floor: u64,
        done: &dyn Fn(&Index) -> bool,
    ) -> Result<(), Error> {
        while !done(&self.index) {
            let Some((mut end, want)) = self.index.frontier.clone() else {
                return Ok(());
            };
            let mut found = false;
            while let Some((offset, line)) = self.line_before_floor(file, end, floor)? {
                end = offset;
                let Some(fields) = parse(&line)? else {
                    continue;
                };
                if fields.id.as_deref() != Some(want.as_str()) {
                    if let Some(id) = fields.id.filter(|_| fields.kind != "session") {
                        self.index.off_path.insert(id);
                        if done(&self.index) {
                            return Ok(());
                        }
                    }
                    continue;
                }
                self.index.push_oldest(&want, offset);
                if fields.kind == "compaction" {
                    self.index.compaction.get_or_insert(offset);
                }
                // Walking backward, the first edit of a target met is the path's last.
                if fields.kind == "context_edit" {
                    if let Some(target) = fields.target_id {
                        self.index.edits.entry(target).or_insert(offset);
                    }
                }
                self.index.frontier = fields.parent_id.map(|parent| (offset, parent));
                found = true;
                break;
            }
            if !found {
                if floor != 0 {
                    return Ok(());
                }
                return Err(Error::Invalid(format!(
                    "entry {want} named as a parent is not in the journal"
                )));
            }
        }
        Ok(())
    }

    fn lookup(&mut self, ids: &[&str]) -> Result<Result<HashMap<String, Found>, Error>, Rewritten> {
        let mut file = match File::open(&self.path) {
            Ok(file) => file,
            Err(error) => return Ok(Err(error.into())),
        };
        // The file may have changed since the last lookup.
        self.cache.clear();
        if let Err(error) = self.refresh(&mut file) {
            return Ok(Err(error));
        }
        let wanted: HashSet<&str> = ids.iter().copied().collect();
        if let Err(error) = self.walk_back(&mut file, &wanted) {
            return Ok(Err(error));
        }
        // In the order of the file, so that neighbouring entries come from the same block
        // read: the block kept from the last read runs forward from it. Each place is a line's
        // offset, the wanted id, and whether the line is the entry's last edit.
        let mut places = Vec::new();
        for id in wanted {
            if let Some(&offset) = self.index.on_path.get(id) {
                places.push((offset, id, false));
                places.extend(self.index.edits.get(id).map(|at| (*at, id, true)));
            }
        }
        places.sort_unstable();
        let mut out = HashMap::new();
        let mut edits = Vec::new();
        for (offset, id, is_edit) in places {
            let line = match self.read_entry(&mut file, offset) {
                Ok(line) => line,
                Err(error) => return Ok(Err(error)),
            };
            if is_edit {
                if line["type"] != "context_edit" || line["targetId"].as_str() != Some(id) {
                    return Err(Rewritten);
                }
                edits.push((id, line));
            } else {
                if line["id"].as_str() != Some(id) {
                    return Err(Rewritten);
                }
                let found = Found {
                    entry: line,
                    last_edit: None,
                };
                out.insert(id.to_owned(), found);
            }
        }
        for (id, edit) in edits {
            if let Some(found) = out.get_mut(id) {
                found.last_edit = Some(edit);
            }
        }
        Ok(Ok(out))
    }

    /// Bring the index up to the file as it is now: rebuild it if the file was rewritten,
    /// otherwise take in the lines appended since.
    fn refresh(&mut self, file: &mut File) -> Result<(), Error> {
        let metadata = file.metadata()?;
        let length = metadata.len();
        let identity = Identity {
            header: self.read_header(file, length)?,
            created: metadata.created().ok(),
        };
        if self.index.identity.as_ref() != Some(&identity) || length < self.index.end {
            // A new or shortened file: what was parsed at an offset may not be there now.
            self.parsed.clear();
            self.forget_served();
            self.index = Index {
                identity: Some(identity),
                ..Index::default()
            };
            return self.start_from_end(file, length);
        }
        // Lines appended since: each must extend the active path from its leaf. Anything
        // else (a branch switch) rebuilds the index from the new end.
        let mut at = self.index.end;
        while let Some((line, next)) = self.line_from(file, at)? {
            if next > length {
                break;
            }
            if let Some(fields) = parse(&line)? {
                if fields.kind != "session" {
                    let id = fields.id.clone().unwrap_or_default();
                    if fields.parent_id != self.index.leaf {
                        // Another branch: its rows are served afresh.
                        self.forget_served();
                        self.index = Index {
                            identity: self.index.identity.take(),
                            ..Index::default()
                        };
                        return self.start_from_end(file, length);
                    }
                    if fields.kind == "context_edit" {
                        if let Some(target) = fields.target_id {
                            self.index.edits.insert(target, at);
                        }
                    }
                    if fields.kind == "compaction" {
                        self.index.compaction = Some(at);
                    }
                    self.index.push_newest(&id, at);
                    self.index.leaf = Some(id);
                }
            }
            at = next;
            self.index.end = next;
        }
        Ok(())
    }

    fn read_header(&mut self, file: &mut File, length: u64) -> Result<Vec<u8>, Error> {
        self.load(file, 0, HEADER_BYTES.min(length))?;
        let header = self
            .line_from(file, 0)?
            .map(|(line, _)| line)
            .unwrap_or_default();
        self.check_header(&header)?;
        Ok(header)
    }

    fn check_header(&self, header: &[u8]) -> Result<(), Error> {
        let header_value: Value = serde_json::from_slice(header)
            .map_err(|_| Error::Invalid("no session header".into()))?;
        if header_value["type"] != "session" || header_value["id"].as_str() != Some(&self.session) {
            return Err(Error::Invalid(
                "the file isn't this session's journal".into(),
            ));
        }
        Ok(())
    }

    /// Start a fresh index at the last complete entry, the leaf.
    fn start_from_end(&mut self, file: &mut File, length: u64) -> Result<(), Error> {
        self.start_from_tail(file, length, 0)
    }

    fn start_from_tail(&mut self, file: &mut File, length: u64, floor: u64) -> Result<(), Error> {
        let mut end = self.complete_end_floor(file, length, floor)?;
        self.index.end = end;
        while let Some((offset, line)) = self.line_before_floor(file, end, floor)? {
            end = offset;
            let Some(fields) = parse(&line)? else {
                continue;
            };
            if fields.kind == "session" {
                break;
            }
            let id = fields.id.clone().unwrap_or_default();
            self.index.push_newest(&id, offset);
            if fields.kind == "compaction" {
                self.index.compaction = Some(offset);
            }
            if fields.kind == "context_edit" {
                if let Some(target) = fields.target_id {
                    self.index.edits.insert(target, offset);
                }
            }
            self.index.leaf = Some(id);
            self.index.frontier = fields.parent_id.map(|parent| (offset, parent));
            break;
        }
        Ok(())
    }

    /// Walk the active path backward until every wanted id is placed (indexed, or passed
    /// and found off the path) or the path ends.
    fn walk_back(&mut self, file: &mut File, wanted: &HashSet<&str>) -> Result<(), Error> {
        self.walk(file, &|index| wanted.iter().all(|id| index.placed(id)))
    }

    fn read_entry(&mut self, file: &mut File, offset: u64) -> Result<Value, Error> {
        let (line, _) = self
            .line_from(file, offset)?
            .ok_or_else(|| Error::Invalid("an indexed line is past the end".into()))?;
        serde_json::from_slice(&line).map_err(|_| Error::Invalid("an entry isn't JSON".into()))
    }

    /// The line starting at `offset` without its newline, and the offset after it; `None`
    /// when no complete line starts there (a torn append is never read).
    fn line_from(&mut self, file: &mut File, offset: u64) -> Result<Option<(Vec<u8>, u64)>, Error> {
        self.line_from_budget(file, offset, usize::MAX)
    }

    fn line_from_budget(
        &mut self,
        file: &mut File,
        offset: u64,
        budget: usize,
    ) -> Result<Option<(Vec<u8>, u64)>, Error> {
        let mut line = Vec::new();
        let mut at = offset;
        loop {
            let (block_start, block) = self.block_from(file, at)?;
            let skip = (at - block_start) as usize;
            if skip >= block.len() {
                return Ok(None);
            }
            let bytes = &block[skip..];
            let newline = bytes.iter().position(|b| *b == b'\n');
            let size = line.len() + newline.unwrap_or(bytes.len());
            if size > budget {
                return Ok(None);
            }
            if size > MAX_LINE_BYTES {
                return Err(Error::Invalid("an entry is larger than 64 MiB".into()));
            }
            if let Some(newline) = newline {
                line.extend_from_slice(&bytes[..newline]);
                let next = offset + line.len() as u64 + 1;
                return Ok(Some((line, next)));
            }
            line.extend_from_slice(bytes);
            at += bytes.len() as u64;
        }
    }

    /// The end of the last complete line at or before `length`, or zero if none
    /// is found within the requested range.
    fn complete_end_floor(
        &mut self,
        file: &mut File,
        length: u64,
        floor: u64,
    ) -> Result<u64, Error> {
        let mut end = length;
        while end > floor {
            let (block_start, block) = self.block_before(file, end)?;
            if let Some(at) = block
                .iter()
                .rposition(|b| *b == b'\n')
                .filter(|at| block_start + *at as u64 >= floor)
            {
                return Ok(block_start + at as u64 + 1);
            }
            end = block_start;
        }
        Ok(0)
    }

    /// The complete line ending just before `end` (which follows a newline), and its
    /// start offset.
    fn line_before(&mut self, file: &mut File, end: u64) -> Result<Option<(u64, Vec<u8>)>, Error> {
        self.line_before_floor(file, end, 0)
    }

    fn line_before_floor(
        &mut self,
        file: &mut File,
        end: u64,
        floor: u64,
    ) -> Result<Option<(u64, Vec<u8>)>, Error> {
        if end <= floor {
            return Ok(None);
        }
        // `end - 1` is the newline closing the line; find the newline before it.
        let content_end = end - 1;
        if content_end == 0 {
            return Ok(Some((0, Vec::new())));
        }
        self.block_before(file, content_end)?;
        let last_newline = |bytes: &[u8]| bytes.iter().rposition(|b| *b == b'\n');
        let mut newline = last_newline(&self.cache[..(content_end - self.cache_start) as usize]);
        // Where the bytes searched so far start, and the blocks of them that aren't in the
        // cache, newest first. They are put into the cache only once the line's start is
        // found: a cache that grew by each block would copy a long line again and again.
        let mut searched_from = self.cache_start;
        let mut earlier = Vec::new();
        let line_start = loop {
            if let Some(at) = newline {
                break searched_from + at as u64 + 1;
            }
            if searched_from == 0 {
                break 0;
            }
            if searched_from < floor {
                return Ok(None);
            }
            if content_end - searched_from > MAX_LINE_BYTES as u64 {
                return Err(Error::Invalid("an entry is larger than 64 MiB".into()));
            }
            let block = self.read_block_before(file, searched_from)?;
            searched_from -= block.len() as u64;
            newline = last_newline(&block);
            earlier.push(block);
        };
        if !earlier.is_empty() {
            self.extend_back(searched_from, &earlier, end);
        }
        if line_start < floor {
            return Ok(None);
        }
        let from = (line_start - self.cache_start) as usize;
        let to = (content_end - self.cache_start) as usize;
        Ok(Some((line_start, self.cache[from..to].to_vec())))
    }

    /// The block of the file that ends at `to`, read past the cache.
    fn read_block_before(&mut self, file: &mut File, to: u64) -> Result<Vec<u8>, Error> {
        let from = to.saturating_sub(BLOCK_BYTES as u64);
        let mut block = vec![0; (to - from) as usize];
        file.seek(SeekFrom::Start(from))?;
        file.read_exact(&mut block)
            .map_err(|_| Error::Invalid("journal changed while it was being read".into()))?;
        #[cfg(any(test, debug_assertions))]
        {
            self.bytes_read += block.len() as u64;
        }
        Ok(block)
    }

    /// Put the blocks before the cached bytes, `earlier` (newest first, the oldest starting
    /// at `from`), into the cache, ahead of them, keeping the cached bytes before
    /// `keep_until`. A backward walk that meets a line begun before the cache so finds its
    /// start without reading its end again, and the next step back finds the line before it
    /// already cached: the walk reads each byte once.
    fn extend_back(&mut self, from: u64, earlier: &[Vec<u8>], keep_until: u64) {
        let cached_end = self.cache_start + self.cache.len() as u64;
        let end = keep_until.min(cached_end);
        let kept = (end - self.cache_start) as usize;
        let mut cache = Vec::with_capacity((end - from) as usize);
        for block in earlier.iter().rev() {
            cache.extend_from_slice(block);
        }
        cache.extend_from_slice(&self.cache[..kept]);
        #[cfg(test)]
        {
            self.bytes_joined += cache.len() as u64;
        }
        self.cache = cache;
        self.cache_start = from;
    }

    /// Cached bytes from `at` onward: the cache when it covers `at`, else a block read
    /// starting there. Empty at the end of the file.
    fn block_from(&mut self, file: &mut File, at: u64) -> Result<(u64, &[u8]), Error> {
        let covered = at >= self.cache_start && at < self.cache_start + self.cache.len() as u64;
        if !covered {
            self.load(file, at, at + BLOCK_BYTES as u64)?;
        }
        Ok((self.cache_start, &self.cache))
    }

    /// Cached bytes ending at `end`: the cache when it covers the byte before `end`, else
    /// a block read ending there.
    fn block_before(&mut self, file: &mut File, end: u64) -> Result<(u64, &[u8]), Error> {
        let covered = end > self.cache_start && end <= self.cache_start + self.cache.len() as u64;
        if !covered {
            self.load(file, end.saturating_sub(BLOCK_BYTES as u64), end)?;
        }
        let len = (end - self.cache_start) as usize;
        Ok((self.cache_start, &self.cache[..len]))
    }

    fn load(&mut self, file: &mut File, from: u64, to: u64) -> Result<(), Error> {
        self.cache.resize((to - from) as usize, 0);
        file.seek(SeekFrom::Start(from))?;
        let mut filled = 0;
        while filled < self.cache.len() {
            let read = file.read(&mut self.cache[filled..])?;
            if read == 0 {
                break;
            }
            filled += read;
        }
        self.cache.truncate(filled);
        self.cache_start = from;
        #[cfg(any(test, debug_assertions))]
        {
            self.bytes_read += filled as u64;
        }
        Ok(())
    }
}

struct Rewritten;

/// What [`Journal::served_after`] answers: the served rows, or `None` when the entry
/// they follow isn't on the active path.
pub type Served = Option<Vec<Arc<Value>>>;

fn parse(line: &[u8]) -> Result<Option<Fields>, Error> {
    if line.iter().all(u8::is_ascii_whitespace) {
        return Ok(None);
    }
    serde_json::from_slice(line)
        .map(Some)
        .map_err(|_| Error::Invalid("a line isn't a Pi entry".into()))
}

#[cfg(test)]
mod tests;
