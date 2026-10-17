//! Versioned reader for the rollout files Codex 0.144.0 writes to disk.
//!
//! Codex appends one JSONL file per thread at
//! `$CODEX_HOME/sessions/YYYY/MM/DD/rollout-<local-time>-<thread-id>.jsonl`,
//! where the local time looks like `2026-10-17T10-45-48`. Every line is an
//! object `{"timestamp", "type", "payload"}`. The first line is a
//! `session_meta` row whose `cli_version` is the only format marker the file
//! carries, so this reader accepts exactly the measured `0.144.0` and refuses
//! any other version by name.
//!
//! Row types are split by what a wrong guess would cost:
//!
//! - The six measured top-level types (`session_meta`, `world_state`,
//!   `turn_context`, `response_item`, `compacted`, `event_msg`) are read.
//! - Any other top-level type is refused by name. Codex rebuilds a resumed
//!   thread's model history from top-level rows, so an unrecognised one could
//!   change what the model saw.
//! - `event_msg` rows carry lifecycle and UI events. A subtype this reader does
//!   not know is skipped and recorded as a [`SkippedRow`], never dropped
//!   silently. The one exception is `thread_rolled_back`: Codex drops earlier
//!   turns from history when it reads that event, and this reader does not
//!   apply rollbacks, so it is refused like an unknown top-level row.
//!
//! Codex writes each row followed by a newline. Bytes after the last newline
//! are an unfinished write and are held back until their newline arrives, even
//! when they already parse as JSON.
//!
//! A [`Cursor`] names a row boundary by file identity, byte offset, row index
//! and a digest of every byte before the offset. Appends keep it valid; a
//! replaced, truncated or rewritten file refuses it.

use serde::{Deserialize, Serialize};
use std::fmt;
use std::fs::File;
use std::io::Read;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

mod locate;
mod parse;

pub use locate::{locate, rollout_thread_id};

/// The only rollout format version this reader accepts, as written in the
/// `session_meta` row's `cli_version`.
pub const CLI_VERSION: &str = "0.144.0";

/// The only `session_meta.history_mode` measured on 0.144.0. Compaction rows
/// are only understood for this mode.
pub const HISTORY_MODE: &str = "legacy";

/// Why a rollout file or a cursor into it was refused.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TranscriptError {
    /// The file could not be opened, inspected or read.
    Io { path: PathBuf, message: String },
    /// No complete row has been written yet.
    Empty,
    /// The first row is not `session_meta`; `found` is its type.
    MissingSessionMeta { found: String },
    /// A second `session_meta` row; that layout was never measured.
    RepeatedSessionMeta { line: u64 },
    /// `session_meta.cli_version` is not [`CLI_VERSION`].
    UnsupportedVersion { found: String },
    /// `session_meta.history_mode` is not [`HISTORY_MODE`].
    UnsupportedHistoryMode { found: String },
    /// A row whose meaning could change the thread's history and which this
    /// reader does not understand. `row_type` is the top-level type, or
    /// `event_msg:<subtype>` for a history-changing event.
    UnsupportedCriticalRow { line: u64, row_type: String },
    /// A row that is not valid JSON or lacks a field the 0.144.0 format has.
    Malformed { line: u64, reason: String },
    /// The file name's thread id disagrees with `session_meta.id`.
    ThreadIdMismatch {
        file_name: String,
        session_meta: String,
    },
    /// The cursor belongs to a different file: the path now names a new file,
    /// for example one written elsewhere and renamed over the original.
    CursorFileReplaced,
    /// The file no longer has complete rows up to the cursor's offset.
    CursorTruncated { offset: u64, available: u64 },
    /// The bytes before the cursor changed, or the offset no longer falls on
    /// the row boundary the cursor recorded.
    CursorRewritten { offset: u64 },
    /// No rollout file under the Codex home names this thread.
    NotFound { thread_id: String },
    /// More than one rollout file names this thread.
    Ambiguous {
        thread_id: String,
        paths: Vec<PathBuf>,
    },
    /// A thread id that does not have the UUID shape Codex uses.
    InvalidThreadId { thread_id: String },
}

impl fmt::Display for TranscriptError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io { path, message } => {
                write!(f, "cannot read Codex rollout {}: {message}", path.display())
            }
            Self::Empty => write!(f, "Codex rollout has no complete row yet"),
            Self::MissingSessionMeta { found } => write!(
                f,
                "Codex rollout must start with a session_meta row, found {found:?}"
            ),
            Self::RepeatedSessionMeta { line } => write!(
                f,
                "Codex rollout has a second session_meta row at line {line}"
            ),
            Self::UnsupportedVersion { found } => write!(
                f,
                "unsupported Codex rollout version {found:?}; expected {CLI_VERSION}"
            ),
            Self::UnsupportedHistoryMode { found } => write!(
                f,
                "unsupported Codex rollout history mode {found:?}; expected {HISTORY_MODE}"
            ),
            Self::UnsupportedCriticalRow { line, row_type } => write!(
                f,
                "unsupported critical Codex rollout row {row_type:?} at line {line}"
            ),
            Self::Malformed { line, reason } => {
                write!(f, "malformed Codex rollout row at line {line}: {reason}")
            }
            Self::ThreadIdMismatch {
                file_name,
                session_meta,
            } => write!(
                f,
                "Codex rollout {file_name:?} names a different thread than its session_meta id {session_meta:?}"
            ),
            Self::CursorFileReplaced => {
                write!(f, "transcript cursor belongs to a file that was replaced")
            }
            Self::CursorTruncated { offset, available } => write!(
                f,
                "transcript cursor at byte {offset} is past the {available} complete bytes left in the file"
            ),
            Self::CursorRewritten { offset } => write!(
                f,
                "Codex rollout was rewritten before the transcript cursor at byte {offset}"
            ),
            Self::NotFound { thread_id } => {
                write!(f, "no Codex rollout file for thread {thread_id}")
            }
            Self::Ambiguous { thread_id, paths } => write!(
                f,
                "{} Codex rollout files claim thread {thread_id}",
                paths.len()
            ),
            Self::InvalidThreadId { thread_id } => {
                write!(f, "not a Codex thread id: {thread_id:?}")
            }
        }
    }
}

impl std::error::Error for TranscriptError {}

pub type Result<T> = std::result::Result<T, TranscriptError>;

/// Which file a cursor belongs to: the device and inode of the opened file.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct FileIdentity {
    pub device: u64,
    pub inode: u64,
}

/// A position between two complete rows of one rollout file.
///
/// `row` counts every complete line before `offset`, including skipped ones.
/// `digest` is a 64-bit FNV-1a hash of all bytes before `offset`; it lets a
/// later read notice a file rewritten in place, which keeps its inode.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Cursor {
    pub file: FileIdentity,
    pub offset: u64,
    pub row: u64,
    pub digest: u64,
}

/// Identity fields from the `session_meta` row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionMeta {
    /// Codex's thread id; app-server `threadId` values use the same string.
    pub thread_id: String,
    pub session_id: Option<String>,
    pub cli_version: String,
    pub history_mode: String,
    /// Model context window in effect when the thread started.
    pub window_id: Option<String>,
    pub model_provider: Option<String>,
    /// Workspace when the thread started. A resumed or moved thread keeps
    /// this historical value even when Codex runs somewhere else.
    pub cwd: Option<String>,
}

/// One complete, understood rollout row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Row {
    /// Zero-based line index in the file, counting skipped rows.
    pub index: u64,
    /// Byte offset of the row's first byte.
    pub offset: u64,
    /// Row length in bytes, including its newline.
    pub len: u64,
    pub timestamp: String,
    /// The row's own turn id when it carries one, otherwise the turn opened by
    /// the latest `task_started` that has not ended yet.
    pub turn_id: Option<String>,
    pub kind: RowKind,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RowKind {
    SessionMeta,
    WorldState,
    TurnContext,
    /// A model history item. Its payload is kept opaque: encrypted reasoning
    /// and tool payloads are never decoded here.
    ResponseItem {
        item_type: String,
        role: Option<String>,
    },
    Compacted(Compaction),
    Event(Event),
}

/// The measured `event_msg` subtypes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    TaskStarted,
    TaskComplete,
    TurnAborted {
        reason: Option<String>,
    },
    /// A user message as Codex accepted it. `client_id` is the
    /// `clientUserMessageId` the client sent with `turn/start` or `turn/steer`.
    UserMessage {
        client_id: Option<String>,
        message: String,
    },
    AgentMessage,
    TokenCount,
    ContextCompacted,
}

/// A row this reader did not understand but could safely skip.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SkippedRow {
    pub index: u64,
    pub offset: u64,
    pub row_type: String,
    pub subtype: String,
}

/// A `compacted` row: the point where Codex replaced its native history.
///
/// From this row on, Codex's model history is the `replacement_history` the
/// row carries, not the rows before it. Those earlier rows stay in the file
/// and remain readable, but they are no longer what the model sees. This
/// reader counts the replacement items and does not try to reconstruct which
/// earlier items were dropped.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Compaction {
    /// Line index of the `compacted` row; native history was cut before it.
    pub row: u64,
    pub offset: u64,
    /// Number of items in `replacement_history`, or `None` when the row has
    /// no replacement history.
    pub replacement_items: Option<usize>,
    pub window_number: Option<u64>,
    pub window_id: Option<String>,
    pub previous_window_id: Option<String>,
    pub first_window_id: Option<String>,
}

/// One turn, from its `task_started` row to its terminal row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TurnSpan {
    pub turn_id: String,
    pub started_row: u64,
    pub end: TurnEnd,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TurnEnd {
    /// No terminal row yet: the turn is running, or its host stopped before
    /// recording an end.
    Open,
    Completed {
        row: u64,
    },
    Aborted {
        row: u64,
        reason: Option<String>,
    },
}

/// The answer to "did the message sent with this client id land?".
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Delivery {
    /// No complete `user_message` row carries the client id.
    Absent,
    /// Exactly one row carries the client id and its text matches byte for byte.
    Landed {
        row: u64,
        offset: u64,
        turn_id: Option<String>,
    },
    /// Exactly one row carries the client id but its text differs.
    TextMismatch { row: u64 },
    /// Several rows carry the client id. No row is picked as the match.
    Conflict { rows: Vec<u64> },
}

/// Rows written after a cursor, and the cursor to resume from next time.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Page<'a> {
    pub rows: &'a [Row],
    pub skipped: &'a [SkippedRow],
    pub next: Cursor,
}

/// The complete rows of one rollout file at the moment it was read.
#[derive(Clone, Debug)]
pub struct Transcript {
    file: FileIdentity,
    meta: SessionMeta,
    rows: Vec<Row>,
    skipped: Vec<SkippedRow>,
    turns: Vec<TurnSpan>,
    /// `boundaries[k]` is the offset and prefix digest after the first `k`
    /// complete lines; `boundaries[0]` is the start of the file.
    boundaries: Vec<(u64, u64)>,
    held_tail: u64,
}

impl Transcript {
    /// Reads a rollout file. Its name must be a Codex rollout name whose thread
    /// id matches the `session_meta` row.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let io = |error: std::io::Error| TranscriptError::Io {
            path: path.to_path_buf(),
            message: error.to_string(),
        };
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or_default()
            .to_string();
        let Some(named_thread) = rollout_thread_id(&name) else {
            return Err(TranscriptError::Io {
                path: path.to_path_buf(),
                message: "not a Codex rollout file name".into(),
            });
        };
        let named_thread = named_thread.to_string();
        // Identity and bytes come from the same open handle, so a file renamed
        // over the path between the two steps cannot mix them.
        let mut handle = File::open(path).map_err(io)?;
        let metadata = handle.metadata().map_err(io)?;
        let identity = FileIdentity {
            device: metadata.dev(),
            inode: metadata.ino(),
        };
        let mut bytes = Vec::new();
        handle.read_to_end(&mut bytes).map_err(io)?;
        let transcript = Self::parse(identity, &bytes)?;
        if transcript.meta.thread_id != named_thread {
            return Err(TranscriptError::ThreadIdMismatch {
                file_name: name,
                session_meta: transcript.meta.thread_id,
            });
        }
        Ok(transcript)
    }

    /// Parses rollout bytes already read from the file `file`.
    pub fn parse(file: FileIdentity, bytes: &[u8]) -> Result<Self> {
        // Only bytes up to the last newline are finished rows.
        let complete = bytes.iter().rposition(|b| *b == b'\n').map_or(0, |i| i + 1);
        let (body, tail) = bytes.split_at(complete);
        let mut reader = parse::RowReader::default();
        let mut boundaries = vec![(0, FNV_BASIS)];
        let (mut offset, mut digest) = (0u64, FNV_BASIS);
        for (index, line) in body.split_inclusive(|b| *b == b'\n').enumerate() {
            let text = line.strip_suffix(b"\n").unwrap_or(line);
            reader.push(index as u64, offset, line.len() as u64, text)?;
            digest = fnv1a(digest, line);
            offset += line.len() as u64;
            boundaries.push((offset, digest));
        }
        let parse::RowReader {
            meta,
            rows,
            skipped,
            turns,
            ..
        } = reader;
        Ok(Self {
            file,
            meta: meta.ok_or(TranscriptError::Empty)?,
            rows,
            skipped,
            turns,
            boundaries,
            held_tail: tail.len() as u64,
        })
    }

    pub fn file(&self) -> FileIdentity {
        self.file
    }

    pub fn meta(&self) -> &SessionMeta {
        &self.meta
    }

    pub fn thread_id(&self) -> &str {
        &self.meta.thread_id
    }

    pub fn rows(&self) -> &[Row] {
        &self.rows
    }

    pub fn skipped(&self) -> &[SkippedRow] {
        &self.skipped
    }

    /// Bytes after the last newline, held back as an unfinished write.
    pub fn held_tail_bytes(&self) -> u64 {
        self.held_tail
    }

    /// Turns in the order their `task_started` rows appear.
    pub fn turns(&self) -> &[TurnSpan] {
        &self.turns
    }

    /// Every `compacted` row, oldest first.
    pub fn compactions(&self) -> impl Iterator<Item = &Compaction> {
        self.rows.iter().filter_map(|row| match &row.kind {
            RowKind::Compacted(compaction) => Some(compaction),
            _ => None,
        })
    }

    /// The latest compaction: Codex's current native history starts there.
    pub fn history_cut(&self) -> Option<&Compaction> {
        self.compactions().last()
    }

    /// A cursor before the first row.
    pub fn start(&self) -> Cursor {
        self.cursor_at(0)
    }

    /// A cursor after the last complete row.
    pub fn end(&self) -> Cursor {
        self.cursor_at(self.boundaries.len() - 1)
    }

    fn cursor_at(&self, row: usize) -> Cursor {
        let (offset, digest) = self.boundaries[row];
        Cursor {
            file: self.file,
            offset,
            row: row as u64,
            digest,
        }
    }

    /// Rows completed after `cursor`. Refuses a cursor from another file, or
    /// one whose earlier bytes were truncated or rewritten.
    pub fn since(&self, cursor: &Cursor) -> Result<Page<'_>> {
        if cursor.file != self.file {
            return Err(TranscriptError::CursorFileReplaced);
        }
        let complete = self.end().offset;
        if cursor.offset > complete {
            return Err(TranscriptError::CursorTruncated {
                offset: cursor.offset,
                available: complete,
            });
        }
        let boundary = usize::try_from(cursor.row)
            .ok()
            .and_then(|row| self.boundaries.get(row));
        if boundary != Some(&(cursor.offset, cursor.digest)) {
            return Err(TranscriptError::CursorRewritten {
                offset: cursor.offset,
            });
        }
        let rows = self.rows.partition_point(|row| row.index < cursor.row);
        let skipped = self.skipped.partition_point(|row| row.index < cursor.row);
        Ok(Page {
            rows: &self.rows[rows..],
            skipped: &self.skipped[skipped..],
            next: self.end(),
        })
    }

    /// Looks up the `user_message` row carrying `client_id` and compares its
    /// text with `text` byte for byte. Rows before a compaction stay in the
    /// file, so a delivery remains findable after Codex compacts.
    pub fn delivery(&self, client_id: &str, text: &str) -> Delivery {
        let found: Vec<(&Row, &str)> = self
            .rows
            .iter()
            .filter_map(|row| match &row.kind {
                RowKind::Event(Event::UserMessage {
                    client_id: Some(id),
                    message,
                }) if id == client_id => Some((row, message.as_str())),
                _ => None,
            })
            .collect();
        match found.as_slice() {
            [] => Delivery::Absent,
            [(row, message)] if message.as_bytes() == text.as_bytes() => Delivery::Landed {
                row: row.index,
                offset: row.offset,
                turn_id: row.turn_id.clone(),
            },
            [(row, _)] => Delivery::TextMismatch { row: row.index },
            many => Delivery::Conflict {
                rows: many.iter().map(|(row, _)| row.index).collect(),
            },
        }
    }
}

const FNV_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

/// 64-bit FNV-1a. Its definition is fixed, so persisted cursors stay valid
/// across Rust releases, unlike the standard library's default hasher. It
/// detects accidental rewrites, not deliberate collisions.
fn fnv1a(mut hash: u64, bytes: &[u8]) -> u64 {
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    hash
}

#[cfg(test)]
mod tests;
