//! Claude Code 2.1.318's request journal, read from its session file without keeping any
//! message body.
//!
//! Next to its conversation rows, Claude Code writes a journal of every main-thread model
//! request into the session file (`<config>/projects/<cwd slug>/<session id>.jsonl`):
//!
//! - `api-request` `{id, base, keep, tail}`: request `id` sent the first `keep` messages of
//!   request `base`, then one message per content hash in `tail`;
//! - `api-request-blob` `{hash, message}`: a message no conversation row holds as it was
//!   sent (a role `system` message, a prompt merged with the record of an interrupt),
//!   stored once under its hash;
//! - `api-request-shape`: the system prompt and tool list, which this reader doesn't need.
//!
//! A hash in `tail` names a blob or a run of conversation rows: consecutive `user` rows, or
//! the `assistant` rows sharing one provider message id, where every prefix of a run is a
//! message of its own. The hash is SHA-256 over the message in Claude Code's canonical
//! JSON: keys sorted, no whitespace, non-ASCII kept, `cache_control` left out, and string
//! content written as one text block. This is the scheme `probes/claude-code-spike/
//! reader.py` mirrors, which rebuilt every measured request byte for byte; Claude Code
//! hashes a blob's whole message, so a blob is found by the hash stored with it.
//!
//! The reader keeps only where things are: the byte range of each line holding a message,
//! and each request's base, keep count and tail hashes. A message body is read back from
//! the file when it is served, and each refresh reads only the lines appended since the
//! last one.
//!
//! The session's entries are the messages of its newest request, as Claude Code merged
//! them: the rule the compaction contract gives Claude Code for counting entries, each
//! served in the runner contract's `anthropic-messages` form (a Messages API message). An
//! entry's id is its content hash, with `.<n>` added for the n-th repeat of an identical
//! earlier message in that request, so the id depends only on what the file says, never
//! on when or how often it was read.
mod file;
pub(crate) const LINE_LIMIT: usize = file::LINE_LIMIT;
pub mod held_continuation;
pub mod host_parts;
pub mod image_note;
pub mod marker;
mod move_verify;
pub mod restart_continuation;
pub(crate) use move_verify::verify as verify_move;

use crate::runner::harness_move::transcript::MOVED_PIECES;
use crate::runner::DispatchMark;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

type Hash = [u8; 32];

/// Identifies the synthetic request that seeds the open segment of a translated head.
pub(crate) const MOVE_IN_REQUEST_SOURCE: &str = "thalamus-harness-move";

const CUT_RETRY_NOTE: &str = "Your response above was cut off mid-stream. Resume directly from where it stops — no apology, no recap. If none of it survived, answer the request from the start.";

/// Why the journal can't give a session's entries or a message's body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JournalError {
    /// The session file couldn't be read.
    Unreadable(String),
    /// A line the reader had indexed no longer parses, or no longer holds what it held:
    /// the file was changed underneath the reader.
    Changed(String),
    /// A request names a base request or a message hash the file doesn't hold.
    Unresolved(String),
}

impl std::fmt::Display for JournalError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unreadable(detail) => write!(f, "the session file can't be read: {detail}"),
            Self::Changed(detail) => {
                write!(f, "the session file changed under its reader: {detail}")
            }
            Self::Unresolved(detail) => write!(f, "the request journal is incomplete: {detail}"),
        }
    }
}

impl std::error::Error for JournalError {}

/// Where one line of the file is: its first byte and its length without the newline.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Span {
    offset: u64,
    len: u32,
}

#[derive(Clone, Debug)]
enum Source {
    /// An `api-request-blob` line holding the message.
    Blob(Span),
    /// The conversation rows whose content blocks, in order, are the message's content.
    Rows(Vec<Span>),
    /// The first message Claude Code sent after a compaction marker, without the marker and
    /// the command's records it merged in front ([`marker::split`]): the blocks of the
    /// `api-request-blob` line at `span`, whose hash is `blob`, from block `skip` on.
    Trimmed { blob: Hash, span: Span, skip: usize },
    /// One of the chat's messages that a harness move wrote into one row with others
    /// ([`Piece`]): blocks `from` to `to` of the message in the line at `span`, whose hash
    /// is `whole`.
    Piece {
        whole: Hash,
        span: Span,
        from: usize,
        to: usize,
    },
}

/// A message that a harness move wrote into one user row with those next to it. Claude Code
/// makes one message of user messages in a row whenever it sends them, so the move writes
/// them as one. The chat still has each of them, with a number of its own, and so does the
/// history here.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Piece {
    hash: Hash,
    blocks: usize,
}

#[derive(Clone, Debug)]
struct Indexed {
    role: String,
    source: Source,
}

#[derive(Clone, Debug)]
struct Request {
    id: String,
    base: Option<String>,
    keep: usize,
    tail: Vec<Hash>,
    /// The request's line number in the file, counting from 0.
    line: u64,
    /// How many compaction boundaries came before it in the file: the stretch of the
    /// session's history its messages belong to.
    segment: usize,
    started_at_ms: Option<u64>,
    model: String,
}

/// A message of the session's history before its newest compaction boundary, as the
/// journal named it when that boundary was read ([`Journal::settle`]).
#[derive(Clone, Debug, PartialEq, Eq)]
struct Settled {
    hash: Hash,
    mid: String,
    hash_mid: String,
}

/// The role a message is sent in, for the three roles Claude Code's requests use.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Role {
    User,
    Assistant,
    System,
}

impl Role {
    fn of(role: &str) -> Option<Self> {
        match role {
            "user" => Some(Self::User),
            "assistant" => Some(Self::Assistant),
            "system" => Some(Self::System),
            _ => None,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::User => "user",
            Self::Assistant => "assistant",
            Self::System => "system",
        }
    }
}

/// What the journal keeps about the settled history ([`Journal::settled`]) so that a read
/// never walks it whole: the settled history only grows, a boundary at a time, so each
/// index grows with it ([`Journal::keep_settled`]) and is never rebuilt.
#[derive(Debug, Default)]
struct SettledIndex {
    /// Every position of each message hash in the settled history, ascending. Its length
    /// is how often the message occurs there, which the ids of later repeats count on.
    positions: HashMap<Hash, Vec<usize>>,
    /// The position of each settled entry, by its id. Settled ids are unique.
    at: HashMap<String, usize>,
    /// The role of each settled entry's message, by position: `None` for a message the
    /// file didn't hold yet when it was settled, or one in another role, whose role is
    /// looked up when the history is read ([`Self::unroled`]).
    roles: Vec<Option<Role>>,
    /// The positions whose role is `None` in [`Self::roles`], ascending.
    unroled: Vec<usize>,
}

/// The newest request's displayed entries and their lookup indexes. All position lists
/// are kept in request order, so replacing the tail only pops and appends positions.
#[derive(Default)]
struct OpenIndex {
    entries: Vec<Settled>,
    positions: HashMap<Hash, Vec<usize>>,
    by_mid: HashMap<String, Vec<usize>>,
    /// First position of each hash the file does not yet hold, for an ordered error.
    missing: std::collections::BTreeSet<usize>,
}

impl OpenIndex {
    fn count(&self, hash: &Hash) -> usize {
        self.positions.get(hash).map_or(0, Vec::len)
    }

    fn push(&mut self, entry: Settled, present: bool) {
        let at = self.entries.len();
        let positions = self.positions.entry(entry.hash).or_default();
        if positions.is_empty() && !present {
            self.missing.insert(at);
        }
        positions.push(at);
        self.by_mid.entry(entry.mid.clone()).or_default().push(at);
        self.entries.push(entry);
    }

    fn truncate(&mut self, keep: usize) {
        while self.entries.len() > keep {
            let entry = self.entries.pop().unwrap();
            if pop_position(&mut self.positions, &entry.hash) {
                self.missing.remove(&self.entries.len());
            }
            pop_position(&mut self.by_mid, &entry.mid);
        }
    }

    fn found(&mut self, hash: &Hash) {
        if let Some(at) = self
            .positions
            .get(hash)
            .and_then(|positions| positions.first())
        {
            self.missing.remove(at);
        }
    }
}

/// Returns whether the removed position was the only occurrence of the key.
fn pop_position<K: Eq + std::hash::Hash>(index: &mut HashMap<K, Vec<usize>>, key: &K) -> bool {
    let positions = index.get_mut(key).unwrap();
    positions.pop();
    positions.is_empty() && index.remove(key).is_some()
}

#[derive(Clone, Default)]
struct AssistantIds {
    ordered: Vec<String>,
    position: HashMap<String, usize>,
}

impl AssistantIds {
    fn len(&self) -> usize {
        self.ordered.len()
    }

    fn insert(&mut self, mid: &str) {
        if let std::collections::hash_map::Entry::Vacant(entry) =
            self.position.entry(mid.to_owned())
        {
            entry.insert(self.ordered.len());
            self.ordered.push(mid.to_owned());
        }
    }
}

/// A compaction boundary Claude Code wrote ([`marker`]).
#[derive(Clone, Debug)]
struct Boundary {
    /// The boundary row's uuid.
    uuid: String,
    /// How many messages of the session's history come before it.
    at: usize,
    /// The boundary row's time, in Unix milliseconds.
    time_ms: Option<u64>,
    /// The marker text of the user row Claude Code wrote right after it, once read: the
    /// row whose parent is the boundary and whose whole content is one marker.
    marker: Option<String>,
}

/// The run of rows the next row may join: its role, its provider message id, the rows so
/// far, and the hasher over the canonical message up to and including their last block.
struct OpenRun {
    role: String,
    message_id: Option<String>,
    rows: Vec<Span>,
    hasher: Sha256,
    blocks: usize,
    visible_hasher: Sha256,
    visible_blocks: usize,
}

impl OpenRun {
    /// Adds the row at `span` holding `message` and answers the hash of the run's message
    /// through it.
    fn take(&mut self, message: &Value, span: Span) -> Hash {
        for block in as_blocks(&message["content"]) {
            if !matches!(
                block["type"].as_str(),
                Some("thinking" | "redacted_thinking")
            ) {
                if self.visible_blocks > 0 {
                    self.visible_hasher.update(b",");
                }
                self.visible_hasher.update(block.to_string().as_bytes());
                self.visible_blocks += 1;
            }
            if self.blocks > 0 {
                self.hasher.update(b",");
            }
            self.hasher.update(canonical(&block, true).as_bytes());
            self.blocks += 1;
        }
        self.rows.push(span);
        let mut finished = self.hasher.clone();
        finished.update(b"],\"role\":");
        finished.update(Value::String(self.role.clone()).to_string().as_bytes());
        finished.update(b"}");
        finished.finalize().into()
    }
}

/// Right after a compaction boundary Claude Code re-sends a summary that no request
/// names by its rows, so the first run after the boundary is skipped, as `reader.py` does.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Priming {
    Off,
    Start,
    Seen {
        role: String,
        message_id: Option<String>,
    },
}

/// One entry of the session: its id and the role its message is sent in.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EntryRef {
    pub mid: String,
    pub role: String,
    pub body_hash: String,
    /// The id builds before provider message ids gave the entry: its content hash, with
    /// `.<n>` for the n-th repeat of an identical earlier message. It equals `mid` for an
    /// entry still keyed by its content hash.
    pub hash_mid: String,
}

/// The entry a message of a model request is ([`Journal::known`]): its id, its ordinal
/// (its position in the file's history, from 1), and the part id of each of its blocks
/// as served (`crate::neutral::claude_code::part_ids`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KnownEntry {
    pub mid: String,
    pub ordinal: u64,
    pub parts: Vec<Option<String>>,
}

/// How a call ended as the `tool_result` Claude Code stored for it tells: the rows of a
/// run's call list that a stored result gives.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoredResult {
    /// The call's permission was refused, so its tool never ran.
    NotExecuted,
    /// The result is an error.
    Failed,
    Succeeded,
}

/// What Claude Code recorded about a model response beside the answer it wrote: the model
/// that answered and the provider's `usage` object as it came (`input_tokens`,
/// `output_tokens`, `cache_read_input_tokens`, `cache_creation_input_tokens`, ...).
#[derive(Clone, Debug, PartialEq)]
pub struct Response {
    pub model: String,
    pub usage: Value,
    pub facts: crate::bridge::shim_v4::StepFacts,
}

impl Response {
    pub(crate) fn step_facts(&self, mid: &str) -> crate::bridge::shim_v4::StepFacts {
        let count = |key: &str| self.usage[key].as_u64();
        let counts = [
            count("input_tokens"),
            count("cache_read_input_tokens"),
            count("cache_creation_input_tokens"),
            count("output_tokens"),
        ];
        let reported = self.model != "<synthetic>"
            && !matches!(
                self.facts.row_kind,
                Some(
                    crate::bridge::shim_v4::RowKind::Synthetic
                        | crate::bridge::shim_v4::RowKind::ApiError
                )
            )
            && counts.iter().any(Option::is_some);
        let reading = |count: Option<u64>| count.filter(|_| reported);
        crate::bridge::shim_v4::StepFacts {
            mid: mid.into(),
            provider: "anthropic".into(),
            model: self.model.clone(),
            input_tokens: reading(counts[0]),
            cached_input_tokens: reading(counts[1]),
            cache_write_tokens: reading(counts[2]),
            output_tokens: reading(counts[3]),
            cache_write_split: if reported {
                let split = &self.usage["cache_creation"];
                (
                    split["ephemeral_5m_input_tokens"].as_u64(),
                    split["ephemeral_1h_input_tokens"].as_u64(),
                )
            } else {
                (None, None)
            },
            reply_marker: self.facts.row_kind == Some(crate::bridge::shim_v4::RowKind::Normal)
                && self
                    .facts
                    .host_message_id
                    .as_deref()
                    .is_some_and(|id| !id.is_empty()),
            // Claude Code writes `output_tokens_details.thinking_tokens` beside every
            // answer, 0 when the response reported none. So a 0 here is unknown, and any
            // other count is the one the response reported. A new answer's count comes
            // from the response itself (`claude_code::host`'s `step_facts`), where a
            // reported 0 can be told apart.
            reasoning_tokens: reading(
                self.usage["output_tokens_details"]["thinking_tokens"]
                    .as_u64()
                    .filter(|&count| count > 0),
            ),
            ..self.facts.clone()
        }
    }
}

/// Where the runner's hand-outs of plan tool calls stand now ([`DispatchMark`]), asked just
/// before each read of a session's file; `None` while no runner is attached.
pub(crate) type ReadMarks = std::sync::Arc<dyn Fn() -> Option<DispatchMark> + Send + Sync>;

/// The most reads a journal keeps marks for while their rows wait to be handed over; past
/// it, the newest reads are merged.
const UNHANDED_READS: usize = 64;

/// The journal of one session file, read incrementally.
pub struct Journal {
    path: PathBuf,
    /// The byte offset just after the last complete line read.
    read_to: u64,
    #[cfg(test)]
    point_read_bytes: std::sync::atomic::AtomicU64,
    /// How many complete lines were read.
    lines: u64,
    /// Whether lines were read since the host's last pass over the journal took them
    /// ([`Self::take_grown`]), whoever's refresh read them.
    grown: bool,
    /// Asked before each read for where the runner's hand-outs of plan tool calls stand;
    /// a journal without it notes no marks.
    marks: Option<ReadMarks>,
    /// The reads whose rows the host hasn't handed the runner yet, oldest first: the
    /// offset each read through, and where the hand-outs stood just before it read
    /// ([`Self::unhanded_since`]).
    unhanded: Vec<(u64, DispatchMark)>,
    messages: HashMap<Hash, Indexed>,
    /// Provider identities remain distinct even when their bodies are identical.
    assistant_ids: HashMap<Hash, AssistantIds>,
    assistant_bodies: HashMap<String, Hash>,
    assistant_rows: HashMap<String, Vec<Span>>,
    /// How many content blocks the rows of each answer the file holds, by provider message
    /// id: Claude Code writes an answer one row per block.
    assistant_blocks: HashMap<String, usize>,
    tool_messages: HashMap<String, std::collections::BTreeSet<String>>,
    latest_tool_message: HashMap<String, String>,
    /// The row holding each call's result, by the call's `tool_use` id: each answer that
    /// made a call of that id (its provider message id) with the row holding its result.
    /// Kept by call id so the results of given calls are found without walking every
    /// result the file holds ([`Self::results_among`]).
    tool_results: HashMap<String, Vec<(String, Span)>>,
    visible_fingerprints: HashMap<String, Hash>,
    assistants_by_fingerprint: HashMap<Hash, std::collections::BTreeSet<String>>,
    unlinked_blobs: std::collections::HashSet<Hash>,
    logged_unlinked: std::sync::Mutex<std::collections::HashSet<(Hash, usize)>>,
    requests: Vec<Request>,
    by_id: HashMap<String, usize>,
    run: Option<OpenRun>,
    /// The user rows since the newest answer, kept open across request records. A request
    /// ends `run`, but Claude Code still sends adjacent user rows as one message: a turn
    /// stopped right after a tool result leaves the result's row, the request it went out
    /// in, then the interrupt marker's row, and every later request names the result and
    /// the marker merged. Set only once a request has fallen inside the stretch, so it
    /// always holds more rows than `run`.
    carried: Option<OpenRun>,
    priming: Priming,
    /// The line holding each delivered prompt: a `user` row by its uuid (the uuid the
    /// stdin line carried), or a `queued_command` attachment by the uuid it came from.
    deliveries: HashMap<String, (u64, Option<Span>)>,
    /// For each `user` row by its uuid, how many `queue-operation` `dequeue` rows came
    /// right before it (since the user row before). Claude Code 2.1.318 dequeues every
    /// prompt it takes into a turn just before writing that turn's user row, one row for
    /// all of them when it took several together ([`Self::dequeued_before`]).
    dequeued: HashMap<String, usize>,
    /// The `dequeue` rows read since the newest `user` row.
    dequeues: usize,
    /// The assistant run answering each request, by request id: its newest prefix.
    replies: HashMap<String, Hash>,
    reply_ids: HashMap<String, String>,
    /// Request ids that assistant rows name (`requestRef`) but no `api-request` entry has
    /// had yet, with when the reader first met each.
    unjournalled: HashMap<String, Instant>,
    /// The newest request's messages, by hash.
    latest: Result<Vec<Hash>, JournalError>,
    open_index: OpenIndex,
    #[cfg(test)]
    latest_mids: Vec<String>,
    #[cfg(test)]
    open_index_valid: bool,
    /// The system texts of the newest prompt snapshot ([`PROMPT_SNAPSHOT`]), once the file
    /// holds one: `Some(None)` when its `systemPrompt` isn't a list of texts.
    snapshot: Option<Option<Vec<String>>>,
    /// The rule taking Claude Code's image notes out of every message read, on a session
    /// whose host-text rules say so ([`image_note`]).
    image_notes: Option<image_note::Notes>,
    /// Whether every message read has the continuations a run's output cap held taken out,
    /// on a session whose host-text rules say so ([`held_continuation`]).
    continuations_out: bool,
    restart_continuations: Option<restart_continuation::Aliases>,
    /// The rule finding the session's image notes whether or not its reader takes them
    /// out, which [`Journal::host_blocks`] marks: `None` for a session file outside a
    /// private session folder, whose notes are never recognised.
    note_marks: Option<image_note::Notes>,
    /// The host-text rows Claude Code wrote ([`host_parts::host_row`]), by the byte
    /// offset of their line, with their host code.
    host_rows: HashMap<u64, &'static str>,
    /// The user rows since the last answer row that showed anything (an answer of
    /// reasoning alone doesn't count): the user messages Claude Code merges into one when
    /// it sends them, whatever request lines it wrote between them.
    user_stretch: Vec<Span>,
    /// Where [`Self::user_stretch`] is kept in [`Self::marker_stretches`], once one of its
    /// rows holds a marker's text.
    stretch_at: Option<usize>,
    /// Each stretch of user rows holding a marker's text, Claude Code's interrupt row or
    /// another ([`host_parts::holds_marker`]), every row of it read so far: the rows a blob
    /// holding a marker's text is traced to.
    marker_stretches: Vec<Vec<Span>>,
    /// The user message hashes more than one line set of the file gives (two messages of
    /// the same content): which of them an entry is can't be told, so neither is traced.
    ambiguous: std::collections::HashSet<Hash>,
    last_main_refusal: Option<String>,
    continuation_rows: std::collections::HashSet<u64>,
    /// Candidate wrapped safety notes, stored as request blobs instead of bare rows.
    wrapped_safety_blobs: std::collections::HashSet<Hash>,
    /// The wrapped cut-retry note, only after its own main-thread row proves its origin.
    wrapped_cut_retry: Option<Hash>,
    /// The session's history before its newest compaction boundary, frozen as each
    /// boundary is read ([`Self::settle`]): what the requests after it no longer carry.
    settled: Result<Vec<Settled>, JournalError>,
    /// The indexes over [`Self::settled`] while it can be read; empty once it can't.
    settled_index: SettledIndex,
    /// For the tests that check the indexed reads against the whole-history computation
    /// they replaced: this journal names its entries by that computation
    /// (`reference.rs`).
    #[cfg(test)]
    whole_path: bool,
    /// The compaction boundaries Claude Code wrote, in file order.
    boundaries: Vec<Boundary>,
    /// Whether a request was journalled since the newest boundary (or since the start).
    segment_open: bool,
    /// The first message Claude Code sent after a marker, by its blob's hash: the hash of
    /// that message without the marker and the command's records ([`marker::split`]).
    unmerged: HashMap<Hash, Hash>,
    /// Omit a standalone `/compact` marker and its command records ([`marker`]) from
    /// displayed history. The raw request path still counts it in `base` and `keep`.
    standalone_marker: Option<Hash>,
    /// Whether the newest boundary was written by a harness move, whose request record names
    /// the moved messages after it.
    translated_segment: bool,
    translated_effort: HashSet<Hash>,
    /// Whether the messages since the newest boundary (or the start) are those a harness
    /// move brought here after a border, whose numbers the move's list has already given.
    moved_after_border: bool,
    /// The messages of the chat that a moved user row holds, by the hash of the one message
    /// Claude Code makes of them, for each row that holds more than one.
    moved_pieces: HashMap<Hash, Vec<Piece>>,
    /// When a request first carried each message, in Unix milliseconds.
    carried_at: HashMap<Hash, u64>,
    /// When a request first carried each repeat of an identical earlier message, by the
    /// repeat's own id ([`repeat_id`]): [`Self::carried_at`] has only the first one's time.
    repeat_carried_at: HashMap<String, u64>,
    /// The part id of each block of a message as served, by the message's hash, kept once
    /// read ([`Self::known`]).
    part_ids: HashMap<Hash, Vec<Option<String>>>,
    /// The messages [`Self::marker_messages`] last answered, with what they were read
    /// from. Every request after a compaction marker asks for the same messages (those
    /// after the message where the applied view's summary ends, up to the marker) until
    /// the view ends its summary elsewhere or Claude Code writes another marker, and
    /// reading them means reading and parsing each one's line from the file again.
    marker_read: std::sync::Mutex<Option<MarkerRead>>,
    /// How many message lines [`Self::wire_bytes`] read, for the tests that check a
    /// repeated marker read reads none.
    #[cfg(test)]
    wire_reads: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    work: work_tests::Work,
}

/// Messages read for a compaction marker ([`Journal::marker_messages`]): the marker's
/// text, the messages' hashes with the offset of the line each was read from, and their
/// bytes. A later read for the same marker naming the same messages read from the same
/// lines answers the same bytes, since the file is only ever appended to.
struct MarkerRead {
    marker: String,
    from: Vec<(Hash, u64)>,
    messages: Vec<Vec<u8>>,
}

/// The `attachment` row type Claude Code records the system prompt it sends under, as
/// measured on 2.1.318: `{"attachment": {"type": "prompt_snapshot", "systemPrompt":
/// [<text>, ...], "tools": [...], ...}}`. Claude Code writes it when the session first
/// launches, and a `--resume` relaunch sends the texts the snapshot holds as its `system`
/// blocks, whatever that relaunch's `--system-prompt-file` says.
pub const PROMPT_SNAPSHOT: &str = "prompt_snapshot";

fn hex(hash: &Hash) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(2 * hash.len());
    for byte in hash {
        out.push(char::from(DIGITS[usize::from(byte >> 4)]));
        out.push(char::from(DIGITS[usize::from(byte & 0x0f)]));
    }
    out
}

fn unhex(text: &str) -> Option<Hash> {
    if text.len() != 64 || !text.is_ascii() {
        return None;
    }
    let mut out = [0u8; 32];
    for (index, slot) in out.iter_mut().enumerate() {
        *slot = u8::from_str_radix(&text[index * 2..index * 2 + 2], 16).ok()?;
    }
    Some(out)
}

/// `value` in Claude Code's canonical JSON: object keys sorted, no whitespace, non-ASCII
/// characters written as themselves, and, with `omit_cache_control`, every
/// `cache_control` member left out at any depth.
pub fn canonical(value: &Value, omit_cache_control: bool) -> String {
    let mut out = String::new();
    write_canonical(value, omit_cache_control, &mut out);
    out
}

fn write_canonical(value: &Value, omit: bool, out: &mut String) {
    match value {
        Value::Object(members) => {
            let mut keys: Vec<&String> = members
                .keys()
                .filter(|key| !(omit && key.as_str() == "cache_control"))
                .collect();
            keys.sort();
            out.push('{');
            for (index, key) in keys.into_iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                out.push_str(&Value::String(key.clone()).to_string());
                out.push(':');
                write_canonical(&members[key], omit, out);
            }
            out.push('}');
        }
        Value::Array(items) => {
            out.push('[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                write_canonical(item, omit, out);
            }
            out.push(']');
        }
        other => out.push_str(&other.to_string()),
    }
}

/// `message`'s content as a block list: a string is one text block.
fn as_blocks(content: &Value) -> Vec<Value> {
    match content {
        Value::String(text) => vec![json!({"type": "text", "text": text})],
        Value::Array(blocks) => blocks.clone(),
        Value::Null => Vec::new(),
        other => vec![other.clone()],
    }
}

/// Whether `message`, a conversation row's message, is an answer row of reasoning alone:
/// an assistant row whose blocks are all thinking, as Claude Code writes an answer that
/// showed nothing. Claude Code writes one row per block, so an answer with text or calls
/// after its reasoning has a later row that isn't.
fn reasoning_alone(message: &Value) -> bool {
    message["role"] == "assistant"
        && message["content"].as_array().is_some_and(|blocks| {
            !blocks.is_empty()
                && blocks.iter().all(|block| {
                    matches!(
                        block["type"].as_str(),
                        Some("thinking" | "redacted_thinking")
                    )
                })
        })
}

/// The hash the session's history names `message` by, a message of a request as Claude
/// Code sent it: its [`message_hash`], or for the first message Claude Code sends after a
/// compaction marker, the hash of that message without the marker and the command's
/// records merged in front of it ([`marker::split`]), which is how the journal indexes it.
pub fn entry_hash(message: &Value) -> String {
    if message["role"] == "user" {
        let blocks = as_blocks(&message["content"]);
        if let Some((_, skip)) = marker::split(&blocks) {
            return message_hash(&json!({"role": "user", "content": blocks[skip..].to_vec()}));
        }
    }
    message_hash(message)
}

/// Claude Code's content hash of `message`: SHA-256 over its canonical JSON without cache
/// markers, string content written as one text block.
pub fn message_hash(message: &Value) -> String {
    let mut message = message.clone();
    if let Some(content) = message.get("content").cloned() {
        message["content"] = Value::Array(as_blocks(&content));
    }
    hex(&Sha256::digest(canonical(&message, true).as_bytes()).into())
}

/// The id of a message `hash` that `repeats` identical messages came before: its hash,
/// and for a repeat, how many came before it.
fn repeat_id(hash: &Hash, repeats: usize) -> String {
    if repeats == 0 {
        hex(hash)
    } else {
        format!("{}.{repeats}", hex(hash))
    }
}

/// The hash an entry id names.
fn hash_of_mid(mid: &str) -> Option<Hash> {
    unhex(mid.split('.').next()?)
}

/// The text a message holds: its string content, or its text blocks' text.
fn message_text(message: &Value) -> String {
    match &message["content"] {
        Value::String(text) => text.clone(),
        Value::Array(blocks) => blocks
            .iter()
            .filter(|block| block["type"] == "text")
            .filter_map(|block| block["text"].as_str())
            .collect::<Vec<_>>()
            .join("\n"),
        _ => String::new(),
    }
}

/// When a line of the session file was written, by its `timestamp`, in Unix milliseconds.
fn timestamp_ms(line: &Value) -> Option<u64> {
    line["timestamp"]
        .as_str()
        .and_then(|stamp| async_nats::datetime::parse_rfc3339(stamp).ok())
        .and_then(|time| u64::try_from(time.unix_timestamp_nanos() / 1_000_000).ok())
}

/// A session-file line, its message as written.
#[derive(serde::Deserialize)]
struct RawLine {
    message: Box<serde_json::value::RawValue>,
}

/// A JSON object's members in the order its text holds them, each value as written.
#[derive(Clone)]
struct Members(Vec<(String, Box<serde_json::value::RawValue>)>);

impl<'de> serde::Deserialize<'de> for Members {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visit;
        impl<'de> serde::de::Visitor<'de> for Visit {
            type Value = Members;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a JSON object")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Members, A::Error> {
                let mut members = Vec::new();
                while let Some(member) =
                    map.next_entry::<String, Box<serde_json::value::RawValue>>()?
                {
                    members.push(member);
                }
                Ok(Members(members))
            }
        }
        deserializer.deserialize_map(Visit)
    }
}

impl Members {
    /// The object as JSON text, its members in order and as written.
    fn write(&self) -> String {
        let members: Vec<String> = self
            .0
            .iter()
            .map(|(key, value)| format!("{}:{}", Value::String(key.clone()), value.get()))
            .collect();
        format!("{{{}}}", members.join(","))
    }
}

/// The blocks of `content`, a message's content as written, each without a cache marker:
/// string content is one text block.
fn raw_blocks(content: &serde_json::value::RawValue) -> Result<Vec<Members>, serde_json::Error> {
    use serde_json::value::RawValue;
    let text = content.get();
    if text == "null" {
        return Ok(Vec::new());
    }
    if text.starts_with('"') {
        return Ok(vec![Members(vec![
            (
                "type".to_owned(),
                RawValue::from_string("\"text\"".to_owned())?,
            ),
            ("text".to_owned(), RawValue::from_string(text.to_owned())?),
        ])]);
    }
    let blocks: Vec<Members> = serde_json::from_str(text)?;
    Ok(blocks
        .into_iter()
        .map(|block| {
            Members(
                block
                    .0
                    .into_iter()
                    .filter(|(key, _)| key != "cache_control")
                    .collect(),
            )
        })
        .collect())
}

/// The text of `block`, as written, when it is a plain text block: its type and its text,
/// nothing else.
fn plain_text(block: &Members) -> Option<&str> {
    let member = |name: &str| {
        block
            .0
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.get())
    };
    (block.0.len() == 2 && member("type") == Some("\"text\""))
        .then(|| member("text"))
        .flatten()
        .filter(|text| text.starts_with('"'))
}

/// Whether `message`'s own blocks (not those inside a tool result) hold a block of each
/// type in `media`, as many of each type as `media` names.
fn carries_media(message: &Value, media: &[&str]) -> bool {
    let blocks = as_blocks(&message["content"]);
    media.iter().all(|kind| {
        let wanted = media.iter().filter(|other| *other == kind).count();
        blocks.iter().filter(|block| block["type"] == *kind).count() >= wanted
    })
}

/// The form a message is served in: the message as Claude Code sends it when it isn't
/// the request's last message. That is, without cache markers (llm-runner's
/// `anthropic-messages` strip rule), a user or system message holding exactly one plain
/// text block written as that text (Claude Code's own rule, which held for every request
/// measured), and each plan tool's call named as the model sees it.
pub fn served_form(message: &Value) -> Value {
    let mut served = cortexkit_role_llm_runner::serializer_profile::strip_cache_control(message);
    let one_text = served["role"] != "assistant"
        && served["content"].as_array().is_some_and(|blocks| {
            blocks.len() == 1
                && blocks[0]["type"] == "text"
                && blocks[0]["text"].is_string()
                && blocks[0].as_object().is_some_and(|block| block.len() == 2)
        });
    if one_text {
        served["content"] = served["content"][0]["text"].clone();
    }
    if let Some(blocks) = served.get_mut("content").and_then(Value::as_array_mut) {
        for block in blocks {
            if block["type"] != "tool_use" {
                continue;
            }
            let renamed = block["name"]
                .as_str()
                .and_then(super::tool_names::model_name)
                .map(str::to_owned);
            if let Some(name) = renamed {
                block["name"] = Value::String(name);
            }
        }
    }
    served
}

/// A Claude Code message as the runner's compaction entry mapper reads it.
pub(crate) fn transcript_message(
    mid: &str,
    role: &str,
    message: &Value,
    created: Option<u64>,
) -> Value {
    json!({"id":mid, "type":"message", "role":role, "message":served_form(message), "time":{"created":created}})
}

fn is_effort_frame(message: &Value) -> bool {
    message.as_object().is_some_and(|fields| fields.len() == 3)
        && message["role"] == "system"
        && message["content"].as_array().is_some_and(Vec::is_empty)
        && message["output_config"]
            .as_object()
            .is_some_and(|fields| fields.len() == 1)
        && message["output_config"]["effort"]
            .as_str()
            .is_some_and(|effort| !effort.is_empty())
}

impl Journal {
    /// A reader of the session file at `path`, which need not exist yet, serving every
    /// message as Claude Code wrote it: the reader of a session recorded with no host-text
    /// rules.
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self::for_session(path, 0)
    }

    /// A reader of the session file at `path` for a session recorded with host-text rules
    /// `rules` (0 when it was recorded with none): from [`image_note::SINCE`] on, every
    /// message it reads has Claude Code's image notes taken out, as the gateway takes them
    /// out of the session's model requests ([`image_note::Notes::for_session`]).
    pub fn for_session(path: impl Into<PathBuf>, rules: u32) -> Self {
        let path = path.into();
        let image_notes = image_note::Notes::for_session(&path, rules);
        let note_marks = image_notes.clone().or_else(|| {
            super::process::session_folder(&path).map(|folder| image_note::Notes::new(&folder))
        });
        Self {
            image_notes,
            continuations_out: held_continuation::applies(rules),
            restart_continuations: None,
            note_marks,
            host_rows: HashMap::new(),
            user_stretch: Vec::new(),
            stretch_at: None,
            marker_stretches: Vec::new(),
            ambiguous: Default::default(),
            last_main_refusal: None,
            continuation_rows: Default::default(),
            wrapped_safety_blobs: Default::default(),
            wrapped_cut_retry: None,
            settled: Ok(Vec::new()),
            settled_index: SettledIndex::default(),
            #[cfg(test)]
            whole_path: false,
            boundaries: Vec::new(),
            segment_open: false,
            unmerged: HashMap::new(),
            standalone_marker: None,
            translated_segment: false,
            translated_effort: HashSet::new(),
            moved_after_border: false,
            moved_pieces: HashMap::new(),
            carried_at: HashMap::new(),
            repeat_carried_at: HashMap::new(),
            part_ids: HashMap::new(),
            marker_read: Default::default(),
            #[cfg(test)]
            wire_reads: Default::default(),
            #[cfg(test)]
            work: Default::default(),
            path,
            read_to: 0,
            #[cfg(test)]
            point_read_bytes: std::sync::atomic::AtomicU64::new(0),
            lines: 0,
            grown: false,
            marks: None,
            unhanded: Vec::new(),
            messages: HashMap::new(),
            assistant_ids: HashMap::new(),
            assistant_bodies: HashMap::new(),
            assistant_rows: HashMap::new(),
            assistant_blocks: HashMap::new(),
            tool_messages: HashMap::new(),
            tool_results: HashMap::new(),
            latest_tool_message: HashMap::new(),
            visible_fingerprints: HashMap::new(),
            assistants_by_fingerprint: HashMap::new(),
            unlinked_blobs: Default::default(),
            logged_unlinked: Default::default(),
            requests: Vec::new(),
            by_id: HashMap::new(),
            run: None,
            carried: None,
            priming: Priming::Off,
            deliveries: HashMap::new(),
            dequeued: HashMap::new(),
            dequeues: 0,
            replies: HashMap::new(),
            reply_ids: HashMap::new(),
            unjournalled: HashMap::new(),
            latest: Ok(Vec::new()),
            open_index: OpenIndex::default(),
            #[cfg(test)]
            latest_mids: Vec::new(),
            #[cfg(test)]
            open_index_valid: false,
            snapshot: None,
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// The system texts of the newest prompt snapshot the file holds
    /// ([`PROMPT_SNAPSHOT`]): `None` before Claude Code wrote one, `Some(None)` when its
    /// `systemPrompt` isn't a list of texts.
    pub fn prompt_snapshot(&self) -> Option<Option<&[String]>> {
        self.snapshot.as_ref().map(Option::as_deref)
    }

    /// This journal, noting before each read where the runner's hand-outs of plan tool
    /// calls stand, as `marks` answers ([`Self::unhanded_since`]).
    pub(crate) fn noting_reads(mut self, marks: ReadMarks) -> Self {
        self.marks = Some(marks);
        self
    }

    /// Read the lines appended since the last refresh. A line still being written (no
    /// newline yet) waits for the next refresh. Answers whether any line was read. A
    /// missing file is a session that hasn't written anything yet.
    ///
    /// Every reader of a session's file reads through here, so a read that takes in rows
    /// notes where the hand-outs of plan tool calls stood just before it, whoever made it:
    /// the host's pass that later hands those rows to the runner drops only the calls
    /// handed out before they were read.
    pub fn refresh(&mut self) -> Result<bool, JournalError> {
        let mark = self.marks.as_ref().and_then(|marks| marks());
        let read = self.read_appended();
        // A read that failed may have read some rows before it did.
        if let Some(mark) = mark.filter(|_| !matches!(read, Ok(false))) {
            self.unhanded.push((self.read_to, mark));
            if self.unhanded.len() > UNHANDED_READS {
                // Two reads merged count as read when the older one read: a mark too early
                // only keeps calls longer.
                let (through, _) = self.unhanded.remove(UNHANDED_READS);
                self.unhanded[UNHANDED_READS - 1].0 = through;
            }
        }
        read
    }

    /// Where the runner's hand-outs of plan tool calls stood when the oldest rows read but
    /// not yet handed to the runner were read, by whichever reader; `None` when every row
    /// read was handed over.
    pub(crate) fn unhanded_since(&self) -> Option<DispatchMark> {
        self.unhanded.first().map(|(_, mark)| *mark)
    }

    /// The byte offset just after the last complete line read.
    pub fn read_through(&self) -> u64 {
        self.read_to
    }

    /// The host handed the runner every row up to byte `offset`: the reads through it no
    /// longer count as unhanded, and reads past it keep their marks.
    pub fn handed_through(&mut self, offset: u64) {
        self.unhanded.retain(|(through, _)| *through > offset);
    }

    /// Whether any refresh read lines since this was last asked. Every reader of the
    /// session refreshes the one journal (a read for the gateway, the history or the
    /// session's compaction among them), so a refresh's own answer tells only the reader
    /// that made it of new lines; the host's pass over the journal asks here, so lines
    /// another reader took in are still news to it.
    pub fn take_grown(&mut self) -> bool {
        std::mem::take(&mut self.grown)
    }

    fn take_line(&mut self, bytes: &[u8], span: Span) {
        let line = self.lines;
        let Ok(entry) = serde_json::from_slice::<Value>(bytes) else {
            // Not a record this reader knows; it ends no run, as `reader.py` skips it.
            return;
        };
        match entry["type"].as_str() {
            Some("system") if entry["subtype"] == "compact_boundary" => {
                // The requests after a boundary carry only what follows it: the history
                // before it is kept as the journal named it.
                self.settle();
                self.boundaries.push(Boundary {
                    uuid: entry["uuid"].as_str().unwrap_or_default().to_owned(),
                    at: self.settled.as_ref().map_or(0, Vec::len),
                    time_ms: timestamp_ms(&entry),
                    marker: None,
                });
                self.standalone_marker = None;
                self.translated_segment = false;
                self.translated_effort.clear();
                self.moved_after_border = false;
                self.run = None;
                self.carried = None;
                self.last_main_refusal = None;
                self.priming = Priming::Start;
                self.user_stretch.clear();
                self.stretch_at = None;
            }
            Some("api-request-blob") => {
                if let Some(hash) = entry["hash"].as_str().and_then(unhex) {
                    let role = entry["message"]["role"].as_str().unwrap_or_default();
                    if role == "user"
                        && self
                            .messages
                            .get(&hash)
                            .is_some_and(|indexed| matches!(indexed.source, Source::Rows(_)))
                    {
                        self.ambiguous.insert(hash);
                    }
                    self.messages.entry(hash).or_insert(Indexed {
                        role: role.to_owned(),
                        source: Source::Blob(span),
                    });
                    self.open_index.found(&hash);
                    self.take_pieces(&entry, hash, span);
                    if (self.translated_segment || self.moved_after_border)
                        && is_effort_frame(&entry["message"])
                    {
                        self.translated_effort.insert(hash);
                        self.reindex_hidden_prefix(hash, 1);
                    }
                    if role == "user" {
                        if let Some(resume) = &mut self.restart_continuations {
                            let previous = self.latest.as_ref().ok().and_then(|path| path.last());
                            resume.note_blob(hash, &entry["message"], previous.copied());
                        }
                        if host_parts::is_wrapped_safety_note(&entry["message"]["content"]) {
                            self.wrapped_safety_blobs.insert(hash);
                        }
                        self.take_marker_blob(hash, &entry["message"]["content"], span);
                    }
                    if role == "assistant" {
                        let blocks = as_blocks(&entry["message"]["content"]);
                        let has_tool = blocks.iter().any(|block| block["type"] == "tool_use");
                        let unique = if has_tool {
                            let mut ids = blocks
                                .iter()
                                .filter(|block| block["type"] == "tool_use")
                                .filter_map(|block| block["id"].as_str())
                                .filter_map(|id| self.tool_messages.get(id))
                                .flatten();
                            ids.next().filter(|first| ids.all(|id| id == *first))
                        } else {
                            let fingerprint: Hash =
                                Sha256::digest(serde_json::to_vec(&blocks).expect("JSON blocks"))
                                    .into();
                            self.assistants_by_fingerprint
                                .get(&fingerprint)
                                .filter(|ids| ids.len() == 1)
                                .and_then(|ids| ids.first())
                        };
                        if let Some(mid) = unique.cloned() {
                            self.unlinked_blobs.remove(&hash);
                            self.name_assistant(hash, mid);
                        } else {
                            // Equal body hashes can already name distinct responses. An
                            // unlinked blob must not inherit one of those identities.
                            self.unlinked_blobs.insert(hash);
                        }
                    }
                }
            }
            Some("api-request") => self.take_request(&entry, line),
            Some("attachment") => {
                let attachment = &entry["attachment"];
                if attachment["type"] == "queued_command" {
                    if let Some(source) = attachment["source_uuid"].as_str() {
                        self.deliveries
                            .entry(source.to_owned())
                            .or_insert((line, Some(span)));
                    }
                }
                if attachment["type"] == PROMPT_SNAPSHOT {
                    self.snapshot = Some(
                        attachment["systemPrompt"]
                            .as_array()
                            .map(|texts| {
                                texts
                                    .iter()
                                    .map(|text| text.as_str().map(str::to_owned))
                                    .collect::<Option<Vec<_>>>()
                            })
                            .unwrap_or_default(),
                    );
                }
            }
            Some("queue-operation") => {
                if entry["operation"] == "dequeue" {
                    self.dequeues += 1;
                }
            }
            Some(kind @ ("user" | "assistant")) => {
                if let Some(resume) = &mut self.restart_continuations {
                    if resume.note_row(&entry) {
                        self.dequeues = 0;
                        return;
                    }
                }
                if kind == "user" {
                    let dequeues = std::mem::take(&mut self.dequeues);
                    if let Some(uuid) = entry["uuid"].as_str() {
                        self.deliveries
                            .entry(uuid.to_owned())
                            .or_insert((line, None));
                        self.dequeued.entry(uuid.to_owned()).or_insert(dequeues);
                    }
                    self.take_marker_row(&entry);
                }
                self.take_row(&entry, span);
            }
            _ => {}
        }
    }

    fn take_request(&mut self, entry: &Value, line: u64) {
        // An open user stretch carries on past the request (`carried`); the next row
        // starts a new run either way.
        if let Some(run) = self.run.take().filter(|run| run.role == "user") {
            self.carried.get_or_insert(run);
        }
        self.last_main_refusal = None;
        let Some(id) = entry["id"].as_str() else {
            return;
        };
        let tail: Option<Vec<Hash>> = entry["tail"]
            .as_array()
            .map(|tail| {
                tail.iter()
                    .map(|hash| hash.as_str().and_then(unhex))
                    .collect()
            })
            .unwrap_or(Some(Vec::new()));
        let base = entry["base"]
            .as_str()
            .filter(|base| !base.is_empty())
            .map(str::to_owned);
        let keep = entry["keep"].as_u64().unwrap_or(0) as usize;
        let valid_tail = tail.is_some();
        if entry["querySource"] == MOVE_IN_REQUEST_SOURCE
            && self
                .boundaries
                .last()
                .is_some_and(|boundary| boundary.marker.is_some())
            && tail.as_ref().is_some_and(|tail| !tail.is_empty())
        {
            self.translated_segment = true;
        }
        if entry["querySource"] == MOVE_IN_REQUEST_SOURCE && entry["movedAfterBorder"] == true {
            self.moved_after_border = true;
        }
        let request = Request {
            id: id.to_owned(),
            base,
            keep,
            tail: tail.unwrap_or_default(),
            line,
            segment: self.boundaries.len(),
            started_at_ms: timestamp_ms(entry),
            model: entry["params"]["model"]
                .as_str()
                .unwrap_or_default()
                .to_owned(),
        };
        if let Some(at) = timestamp_ms(entry) {
            for hash in &request.tail {
                self.carried_at.entry(*hash).or_insert(at);
            }
        }
        // A request after a boundary starts the history after it: it never extends one
        // from before.
        let open = std::mem::replace(&mut self.segment_open, true);
        self.unjournalled.remove(id);
        let extends = open
            && request
                .base
                .as_deref()
                .is_some_and(|base| self.requests.last().is_some_and(|last| last.id == base));
        self.by_id.insert(request.id.clone(), self.requests.len());
        self.requests.push(request);
        let latest_index = self.requests.len() - 1;
        if !valid_tail {
            self.latest = Err(JournalError::Unresolved(format!(
                "request {id} names a hash that isn't one"
            )));
            self.open_index = OpenIndex::default();
            #[cfg(test)]
            self.latest_mids.clear();
            return;
        }
        // Keep the entries and indexes for the copied prefix: these are the same entries,
        // even if new assistant rows would give the same bodies different names now.
        let request = &self.requests[latest_index];
        let previous = self
            .latest
            .as_ref()
            .ok()
            .and_then(|path| path.last())
            .copied();
        let kept = match (&mut self.latest, extends) {
            (Ok(path), true) if keep <= path.len() => {
                #[cfg(test)]
                self.work.copy_hashes(request.tail.len());
                path.truncate(keep);
                path.extend_from_slice(&request.tail);
                keep
            }
            _ => {
                self.latest = self.path_of(latest_index);
                0
            }
        };
        self.index_no_visible_output();
        self.finish_restart_continuation(previous);
        #[cfg(test)]
        if self.whole_path {
            let previous = std::mem::take(&mut self.latest_mids);
            if let Ok(path) = &self.latest {
                let shown = self.shown(path, self.boundaries.len());
                self.latest_mids =
                    self.segment_mids(&shown, self.reply_ids.get(id).map(String::as_str));
                let kept = self.shown_before(path, self.boundaries.len(), kept);
                self.latest_mids[..kept].clone_from_slice(&previous[..kept]);
                let carried = self.requests.last().and_then(|last| last.started_at_ms);
                for at in kept..shown.len() {
                    let hash_mid = self.history_mid(self.boundaries.len(), &shown, at);
                    if let (true, Some(at)) = (hash_mid.contains('.'), carried) {
                        self.repeat_carried_at.entry(hash_mid).or_insert(at);
                    }
                }
            }
            return;
        }
        self.update_open_index(kept, id);
    }

    fn update_open_index(&mut self, keep: usize, id: &str) {
        let hidden = self
            .latest
            .as_ref()
            .map_or([false; 2], |path| self.hidden(path, self.boundaries.len()));
        let visible_keep = self.latest.as_ref().map_or(keep, |path| {
            self.shown_before(path, self.boundaries.len(), keep)
        });
        self.open_index.truncate(visible_keep);
        #[cfg(test)]
        {
            self.open_index_valid = true;
            self.latest_mids.truncate(visible_keep);
        }
        let Ok(path) = &self.latest else { return };
        let first = path.first().map(|hash| self.shown_first(*hash));
        let resume = &self.restart_continuations;
        let moved = &self.moved_pieces;
        let pieces = |hash: Hash| {
            let pieces = moved.get(&hash);
            let alone = pieces.is_none().then_some(hash);
            alone
                .into_iter()
                .chain(pieces.into_iter().flatten().map(|piece| piece.hash))
        };
        let suffix = || {
            path.iter()
                .enumerate()
                .skip(keep)
                .filter(|(at, _)| !hidden.get(*at).is_some_and(|hidden| *hidden))
                .flat_map(|(at, hash)| {
                    pieces(if at == 0 {
                        first.unwrap()
                    } else {
                        resume
                            .as_ref()
                            .map_or(*hash, |aliases| aliases.original(*hash))
                    })
                })
        };
        // New names need the total multiplicity of their body in the new request, not
        // just the count up to their own position. Count only the portion being replaced.
        let mut remaining = HashMap::<Hash, usize>::new();
        for hash in suffix() {
            *remaining.entry(hash).or_default() += 1;
        }
        let exclude = self.reply_ids.get(id).map(String::as_str);
        let carried = self.requests.last().and_then(|last| last.started_at_ms);
        for hash in suffix() {
            let occurrence = self.settled_count(&hash) + self.open_index.count(&hash);
            let unseen = remaining.get_mut(&hash).unwrap();
            let total = occurrence + *unseen;
            *unseen -= 1;
            let hash_mid = repeat_id(&hash, occurrence);
            if let (true, Some(at)) = (occurrence > 0, carried) {
                self.repeat_carried_at.entry(hash_mid.clone()).or_insert(at);
            }
            let mid = self
                .assistant_mid(&hash, occurrence, total, exclude)
                .unwrap_or(&hash_mid)
                .to_owned();
            #[cfg(test)]
            {
                self.work.named(1);
                self.latest_mids.push(mid.clone());
            }
            self.open_index.push(
                Settled {
                    hash,
                    mid,
                    hash_mid,
                },
                self.messages.contains_key(&hash),
            );
        }
    }

    /// After an empty reply, Claude Code can append its no-visible-output prompt to its
    /// preceding tool results without writing a journal row containing the merged message.
    /// Recover it from those rows only when their exact content matches the request hash.
    fn index_no_visible_output(&mut self) {
        let Some(&hash) = self.latest.as_ref().ok().and_then(|path| path.last()) else {
            return;
        };
        if self.messages.contains_key(&hash) {
            return;
        }
        let Some((&last, before)) = self.user_stretch.split_last() else {
            return;
        };
        if self.host_rows.get(&last.offset) != Some(&host_parts::NO_VISIBLE_OUTPUT_CODE) {
            return;
        }
        let Ok(mut file) = self.open() else {
            return;
        };
        let mut rows = vec![last];
        let mut content = as_blocks(&json!(host_parts::NO_VISIBLE_OUTPUT));
        for &span in before.iter().rev() {
            let Ok(line) = self.read_line(&mut file, span) else {
                return;
            };
            let mut blocks = as_blocks(&line["message"]["content"]);
            if blocks.is_empty() || blocks.iter().any(|block| block["type"] != "tool_result") {
                return;
            }
            rows.push(span);
            blocks.append(&mut content);
            content = blocks;
            if message_hash(&json!({"role":"user", "content": &content})) == hex(&hash) {
                rows.reverse();
                self.messages.insert(
                    hash,
                    Indexed {
                        role: "user".into(),
                        source: Source::Rows(rows),
                    },
                );
                self.open_index.found(&hash);
                return;
            }
        }
    }

    /// The messages that `line`, a moved user row or its blob whose message has hash
    /// `whole`, holds ([`MOVED_PIECES`]). A line without them, or with counts that don't add
    /// up to its blocks, holds one.
    fn take_pieces(&mut self, line: &Value, whole: Hash, span: Span) {
        let Some(counts) = line[MOVED_PIECES].as_array() else {
            return;
        };
        let blocks = as_blocks(&line["message"]["content"]);
        let counts: Option<Vec<usize>> = counts
            .iter()
            .map(|count| usize::try_from(count.as_u64()?).ok())
            .collect();
        let Some(counts) = counts.filter(|counts| counts.iter().sum::<usize>() == blocks.len())
        else {
            return;
        };
        let mut from = 0;
        let mut pieces = Vec::with_capacity(counts.len());
        for count in counts {
            let to = from + count;
            let message = json!({"role": "user", "content": &blocks[from..to]});
            let hash = unhex(&message_hash(&message)).expect("a message's hash is one");
            if self.messages.get(&hash).is_some_and(
                |known| !matches!(known.source, Source::Piece { whole: from, .. } if from == whole),
            ) {
                self.ambiguous.insert(hash);
            }
            self.messages.entry(hash).or_insert(Indexed {
                role: "user".to_owned(),
                source: Source::Piece {
                    whole,
                    span,
                    from,
                    to,
                },
            });
            self.open_index.found(&hash);
            pieces.push(Piece {
                hash,
                blocks: count,
            });
            from = to;
        }
        self.moved_pieces.insert(whole, pieces);
    }

    /// The messages of the chat that message `hash` of a request holds: itself, or those a
    /// harness move wrote into one row.
    fn pieces(&self, hash: Hash) -> impl Iterator<Item = Hash> + '_ {
        let pieces = self.moved_pieces.get(&hash);
        let alone = pieces.is_none().then_some(hash);
        alone
            .into_iter()
            .chain(pieces.into_iter().flatten().map(|piece| piece.hash))
    }

    /// For each of `hashes`, messages of a request, how many blocks each message of the chat
    /// has that it holds, when it holds more than one.
    pub fn moved_pieces(&self, hashes: &[String]) -> Vec<Option<Vec<usize>>> {
        if self.moved_pieces.is_empty() {
            return vec![None; hashes.len()];
        }
        hashes
            .iter()
            .map(|hash| {
                let pieces = self.moved_pieces.get(&unhex(hash)?)?;
                Some(pieces.iter().map(|piece| piece.blocks).collect())
            })
            .collect()
    }

    fn take_row(&mut self, entry: &Value, span: Span) {
        let message = &entry["message"];
        // The companion follows the refused answer on the main thread, before the retry
        // request. Don't let a reference to an older refusal cross an intervening prompt.
        if entry["isSidechain"] == false {
            let refused = self.last_main_refusal.take();
            match (entry["type"].as_str(), message["role"].as_str()) {
                (Some("assistant"), Some("assistant"))
                    if message["stop_reason"] == "refusal" && !message["content"].is_null() =>
                {
                    self.last_main_refusal = message["id"]
                        .as_str()
                        .filter(|id| !id.is_empty())
                        .map(str::to_owned);
                }
                (Some("user"), Some("user"))
                    if entry["isMeta"] == true
                        && entry["turnCompanion"] == true
                        && entry.get("promptSource").is_none()
                        && refused
                            .as_deref()
                            .is_some_and(|id| entry["refusedMessageId"] == id) =>
                {
                    self.continuation_rows.insert(span.offset);
                }
                (Some("user"), Some("user")) if self.is_cut_retry_note(entry) => {
                    // This is a continuation of the live turn, not a new unowned prompt.
                    // Claude Code stores it bare but puts a wrapped blob in the request.
                    self.continuation_rows.insert(span.offset);
                    let wrapped = json!({"role":"user", "content": format!("<system-reminder>\n{CUT_RETRY_NOTE}\n</system-reminder>")});
                    self.wrapped_cut_retry = unhex(&message_hash(&wrapped));
                }
                _ => {}
            }
        } else if entry["isSidechain"] != true {
            self.last_main_refusal = None;
        }
        for block in as_blocks(&message["content"]) {
            if block["type"] == "tool_result" {
                if let Some(id) = block["tool_use_id"].as_str() {
                    if let Some(mid) = self.latest_tool_message.get(id) {
                        let rows = self.tool_results.entry(id.to_owned()).or_default();
                        match rows.iter_mut().find(|(answer, _)| answer == mid) {
                            Some((_, row)) => *row = span,
                            None => rows.push((mid.clone(), span)),
                        }
                    }
                }
            }
        }
        let (Some(role), false) = (message["role"].as_str(), message["content"].is_null()) else {
            self.run = None;
            self.carried = None;
            self.priming = Priming::Off;
            return;
        };
        let message_id = message["id"].as_str().map(str::to_owned);
        let continues = |run_role: &str, run_id: &Option<String>| {
            run_role == role && (role == "user" || (message_id.is_some() && *run_id == message_id))
        };
        let mut same = self
            .run
            .as_ref()
            .is_some_and(|run| continues(&run.role, &run.message_id));
        if self.priming != Priming::Off {
            let previous = std::mem::replace(
                &mut self.priming,
                Priming::Seen {
                    role: role.to_owned(),
                    message_id: message_id.clone(),
                },
            );
            let skip = match &previous {
                Priming::Start => true,
                Priming::Seen {
                    role: seen_role,
                    message_id: seen_id,
                } => continues(seen_role, seen_id),
                Priming::Off => false,
            };
            if skip {
                return;
            }
            self.priming = Priming::Off;
            same = false;
        }
        if !same {
            let mut hasher = Sha256::new();
            hasher.update(b"{\"content\":[");
            self.run = Some(OpenRun {
                role: role.to_owned(),
                message_id: message_id.clone(),
                rows: Vec::new(),
                hasher,
                blocks: 0,
                visible_hasher: {
                    let mut hash = Sha256::new();
                    hash.update(b"[");
                    hash
                },
                visible_blocks: 0,
            });
        }
        // Host-text rows, and the stretches of user rows holding a marker's text, are kept
        // so a read can tell which of a message's blocks Claude Code wrote
        // ([`Journal::host_blocks`]).
        if role == "user" {
            self.user_stretch.push(span);
            // A safety-stop note counts only on the row the refusal tracking above took as
            // the refused answer's companion: its `refusedMessageId` names that answer.
            let host = host_parts::host_row(entry).filter(|code| {
                *code != cortexkit_role_llm_runner::display::host_codes::SAFETY_STOP_NOTE
                    || self.continuation_rows.contains(&span.offset)
            });
            if let Some(code) = host {
                self.host_rows.insert(span.offset, code);
            }
            if (host.is_some() || host_parts::holds_marker(&message["content"]))
                && self.stretch_at.is_none()
            {
                self.stretch_at = Some(self.marker_stretches.len());
                self.marker_stretches.push(Vec::new());
            }
            if let Some(at) = self.stretch_at {
                self.marker_stretches[at].clone_from(&self.user_stretch);
            }
        } else {
            self.carried = None;
            if !reasoning_alone(message) {
                // Claude Code leaves an answer of reasoning alone out of every request, so
                // the user rows on either side of it reach the model merged into one message.
                self.user_stretch.clear();
                self.stretch_at = None;
            }
        }
        let run = self.run.as_mut().expect("a run was opened above");
        let hash = run.take(message, span);
        let starts = run.rows.len() == 1;
        if role == "user" && self.messages.contains_key(&hash) {
            self.ambiguous.insert(hash);
        }
        self.messages.entry(hash).or_insert(Indexed {
            role: role.to_owned(),
            source: Source::Rows(run.rows.clone()),
        });
        self.open_index.found(&hash);
        // The same row as part of the stretch merged across a request, when one is open.
        if let Some(carried) = &mut self.carried {
            let merged = carried.take(message, span);
            if merged != hash {
                if self.messages.contains_key(&merged) {
                    self.ambiguous.insert(merged);
                }
                self.messages.entry(merged).or_insert(Indexed {
                    role: role.to_owned(),
                    source: Source::Rows(carried.rows.clone()),
                });
                self.open_index.found(&merged);
            }
        }
        if role == "assistant" {
            if message["model"] != "<synthetic>" {
                if let Some(mid) = message_id.filter(|id| id.starts_with("msg_")) {
                    if let Some(request) = entry["requestRef"].as_str() {
                        self.reply_ids.insert(request.to_owned(), mid.clone());
                    }
                    self.assistant_rows.insert(mid.clone(), run.rows.clone());
                    self.assistant_blocks.insert(mid.clone(), run.blocks);
                    let mut visible = run.visible_hasher.clone();
                    visible.update(b"]");
                    let fingerprint: Hash = visible.finalize().into();
                    for block in as_blocks(&message["content"]) {
                        if block["type"] == "tool_use" {
                            if let Some(id) = block["id"].as_str() {
                                self.latest_tool_message.insert(id.to_owned(), mid.clone());
                                self.tool_messages
                                    .entry(id.to_owned())
                                    .or_default()
                                    .insert(mid.clone());
                            }
                        }
                    }
                    self.index_fingerprint(&mid, fingerprint);
                    self.name_assistant(hash, mid);
                }
            }
            // Claude Code 2.1.318 omits requestRef on a main-thread API error. Its
            // synthetic row ends the newest unanswered request in this file, not a
            // provider answer or a request from before a compaction boundary.
            let request = entry["requestRef"].as_str().map(str::to_owned).or_else(|| {
                (entry["isApiErrorMessage"] == true
                    && message["model"] == "<synthetic>"
                    && entry["isSidechain"] == false
                    && self.segment_open)
                    .then(|| {
                        self.requests
                            .last()
                            .filter(|request| {
                                request.segment == self.boundaries.len()
                                    && !self.replies.contains_key(&request.id)
                            })
                            .map(|request| request.id.clone())
                    })
                    .flatten()
            });
            if let Some(request) = request {
                self.replies.insert(request.clone(), hash);
                if !self.by_id.contains_key(&request) {
                    self.unjournalled
                        .entry(request)
                        .or_insert_with(Instant::now);
                }
            }
        }
        // Behind the marker's own rows `hash` is of all of them together. The move writes a
        // blob for the message that follows them.
        if role == "user" && starts {
            self.take_pieces(entry, hash, span);
        }
    }

    fn is_cut_retry_note(&self, entry: &Value) -> bool {
        if entry["isMeta"] != true
            || entry["turnCompanion"] != true
            || entry["ownNote"] != true
            || entry.get("promptSource").is_some()
            || entry["message"]["content"] != CUT_RETRY_NOTE
        {
            return false;
        }
        let Some(span) = self
            .run
            .as_ref()
            .filter(|run| run.role == "assistant")
            .and_then(|run| run.rows.last())
            .copied()
        else {
            return false;
        };
        self.open()
            .and_then(|mut file| self.read_line(&mut file, span))
            .is_ok_and(|parent| {
                parent["isSidechain"] == false
                    && parent["uuid"]
                        .as_str()
                        .is_some_and(|id| entry["parentUuid"] == id)
            })
    }

    fn name_assistant(&mut self, hash: Hash, mid: String) {
        self.assistant_ids.entry(hash).or_default().insert(&mid);
        self.assistant_bodies.insert(mid, hash);
    }

    fn index_fingerprint(&mut self, mid: &str, fingerprint: Hash) {
        if let Some(old) = self
            .visible_fingerprints
            .insert(mid.to_owned(), fingerprint)
        {
            if old == fingerprint {
                return;
            }
            // Each provider id is a candidate only under its newest visible body. A
            // response can grow by more rows after its first fingerprint is indexed.
            let ids = self.assistants_by_fingerprint.get_mut(&old).unwrap();
            ids.remove(mid);
            if ids.is_empty() {
                self.assistants_by_fingerprint.remove(&old);
            }
        }
        self.assistants_by_fingerprint
            .entry(fingerprint)
            .or_default()
            .insert(mid.to_owned());
    }

    fn assistant_mid(
        &self,
        hash: &Hash,
        occurrence: usize,
        total: usize,
        exclude: Option<&str>,
    ) -> Option<&str> {
        if self.unlinked_blobs.contains(hash) {
            return None;
        }
        let ids = self.assistant_ids.get(hash)?;
        let excluded = exclude.and_then(|mid| ids.position.get(mid));
        if ids.len() - usize::from(excluded.is_some()) > total {
            return None;
        }
        let skipped = excluded.is_some_and(|&at| at <= occurrence);
        ids.ordered
            .get(occurrence + usize::from(skipped))
            .map(String::as_str)
    }

    /// A compaction boundary was read: the history the journal names so far (the newest
    /// request's messages and its answer) is kept as it was named, since the requests
    /// after the boundary start from it ([`marker`]). Nothing is kept again for a boundary
    /// with no request since the one before it.
    fn settle(&mut self) {
        if !self.segment_open {
            return;
        }
        match self.segment_refs(true) {
            Ok(segment) => self.keep_settled(segment),
            Err(error) => {
                if self.settled.is_ok() {
                    self.settled = Err(error);
                    self.settled_index = SettledIndex::default();
                }
            }
        }
        self.segment_open = false;
        self.latest = Ok(Vec::new());
        self.open_index = OpenIndex::default();
        #[cfg(test)]
        {
            self.latest_mids.clear();
            self.open_index_valid = false;
        }
    }

    /// Add `segment`, the history since the newest boundary as the journal names it, to the
    /// settled history, and to its indexes ([`SettledIndex`]). An id the settled history
    /// already holds can't be told apart from the earlier one by any read after it, so the
    /// history can't be read from then on.
    fn keep_settled(&mut self, segment: Vec<Settled>) {
        let Ok(settled) = &mut self.settled else {
            return;
        };
        let index = &mut self.settled_index;
        let newest = self.requests.last().and_then(|last| last.started_at_ms);
        for entry in segment {
            // A reply that no request carried before the boundary answered the newest one.
            if let (true, Some(at)) = (entry.hash_mid.contains('.'), newest) {
                self.repeat_carried_at
                    .entry(entry.hash_mid.clone())
                    .or_insert(at);
            }
            let at = settled.len();
            let repeated = match index.at.entry(entry.mid.clone()) {
                std::collections::hash_map::Entry::Occupied(_) => true,
                std::collections::hash_map::Entry::Vacant(slot) => {
                    slot.insert(at);
                    false
                }
            };
            // The computation the indexes replaced never noticed a repeated id.
            #[cfg(test)]
            let repeated = repeated && !self.whole_path;
            if repeated {
                self.settled = Err(JournalError::Unresolved(format!(
                    "the history names two messages {}",
                    entry.mid
                )));
                self.settled_index = SettledIndex::default();
                return;
            }
            index.positions.entry(entry.hash).or_default().push(at);
            let role = self
                .messages
                .get(&entry.hash)
                .and_then(|indexed| Role::of(&indexed.role));
            if role.is_none() {
                index.unroled.push(at);
            }
            index.roles.push(role);
            settled.push(entry);
        }
    }

    /// How many times message `hash` occurs in the settled history: none while that can't
    /// be read.
    fn settled_count(&self, hash: &Hash) -> usize {
        if self.settled.is_err() {
            return 0;
        }
        self.settled_index.positions.get(hash).map_or(0, Vec::len)
    }

    /// A user message blob holding `content`, whose hash is `hash`: when it is the first
    /// message Claude Code sent after a marker, the message it holds without the marker and
    /// the command's records is indexed under its own hash, read from the blob.
    fn take_marker_blob(&mut self, hash: Hash, content: &Value, span: Span) {
        let blocks = as_blocks(content);
        if self.translated_segment
            && marker::standalone(&blocks).is_some_and(|text| {
                self.boundaries.last().and_then(|b| b.marker.as_deref()) == Some(text)
            })
        {
            self.standalone_marker = Some(hash);
            self.reindex_hidden_prefix(hash, 0);
            return;
        }
        let Some((_, skip)) = marker::split(&blocks) else {
            return;
        };
        let trimmed = json!({"role": "user", "content": blocks[skip..].to_vec()});
        let Some(unmerged) = unhex(&message_hash(&trimmed)) else {
            return;
        };
        // A moved session's own request already names the message after its marker, which is
        // this one and no second message of the same content.
        let moved = self.translated_segment
            && self
                .requests
                .last()
                .is_some_and(|request| request.tail.first() == Some(&unmerged));
        if self.messages.contains_key(&unmerged) && !moved {
            self.ambiguous.insert(unmerged);
        }
        self.messages.entry(unmerged).or_insert(Indexed {
            role: "user".to_owned(),
            source: Source::Trimmed {
                blob: hash,
                span,
                skip,
            },
        });
        self.open_index.found(&unmerged);
        self.unmerged.insert(hash, unmerged);
        // A blob may arrive after a request that already named it. Its first entry's
        // displayed hash changes then, but the assigned ids still belong to those entries.
        // Only the occurrences of the old and new displayed hashes are renumbered, unless the
        // one entry becomes several.
        if !self.boundaries.is_empty()
            && self
                .latest
                .as_ref()
                .is_ok_and(|path| path.first() == Some(&hash))
        {
            if self.moved_pieces.contains_key(&unmerged) {
                self.reindex_open();
            } else {
                self.update_first_hash(unmerged);
            }
        }
    }

    fn reindex_hidden_prefix(&mut self, hash: Hash, at: usize) {
        if self
            .latest
            .as_ref()
            .is_ok_and(|path| self.hidden(path, self.boundaries.len())[at] && path[at] == hash)
        {
            self.reindex_open();
        }
    }

    /// Index the newest request's messages anew, from the first on.
    fn reindex_open(&mut self) {
        if let Some(id) = self.requests.last().map(|request| request.id.clone()) {
            self.update_open_index(0, &id);
        }
    }

    fn update_first_hash(&mut self, hash: Hash) {
        let Some(old) = self.open_index.entries.first().map(|entry| entry.hash) else {
            return;
        };
        if old == hash {
            return;
        }
        self.open_index.entries[0].hash = hash;
        // Both hashes are in the file, so changing the positions cannot leave missing
        // entries in the index.
        let old_positions = self.open_index.positions.get_mut(&old).unwrap();
        old_positions.remove(0);
        if old_positions.is_empty() {
            self.open_index.positions.remove(&old);
        }
        self.open_index
            .positions
            .entry(hash)
            .or_default()
            .insert(0, 0);
        for changed in [old, hash] {
            let before = self.settled_count(&changed);
            let Some(positions) = self.open_index.positions.get(&changed) else {
                continue;
            };
            #[cfg(test)]
            self.work.named(positions.len());
            for (repeat, &at) in positions.iter().enumerate() {
                self.open_index.entries[at].hash_mid = repeat_id(&changed, before + repeat);
            }
        }
    }

    /// A user row: when it is the row Claude Code wrote right after the newest boundary
    /// (its parent) and its whole content is one marker, the boundary is that marker's.
    fn take_marker_row(&mut self, entry: &Value) {
        let Some(boundary) = self.boundaries.last_mut() else {
            return;
        };
        if boundary.marker.is_some() || entry["parentUuid"].as_str() != Some(&boundary.uuid) {
            return;
        }
        let content = &entry["message"]["content"];
        let text = match content {
            Value::String(text) => Some(text.as_str()),
            Value::Array(blocks) => match blocks.as_slice() {
                [block] if block["type"] == "text" => block["text"].as_str(),
                _ => None,
            },
            _ => None,
        };
        if let Some(text) = text.filter(|text| marker::id_of(text).is_some()) {
            boundary.marker = Some(text.to_owned());
        }
    }

    /// `path`, the messages of a request of the history after `segment` boundaries, as the
    /// session's history holds them: the first message after a boundary without the marker
    /// and the command's records Claude Code merged in front of it.
    fn shown(&self, path: &[Hash], segment: usize) -> Vec<Hash> {
        #[cfg(test)]
        self.work.copy_hashes(path.len());
        let mut shown = path.to_vec();
        if let Some(resume) = &self.restart_continuations {
            for hash in &mut shown {
                *hash = resume.original(*hash);
            }
        }
        let hidden = self.hidden(path, segment);
        if segment > 0 && !hidden[0] {
            if let Some(first) = shown.first_mut() {
                if let Some(unmerged) = self.unmerged.get(first) {
                    *first = *unmerged;
                }
            }
        }
        for at in (0..hidden.len()).rev().filter(|at| hidden[*at]) {
            shown.remove(at);
        }
        if !self.moved_pieces.is_empty() {
            shown = shown
                .into_iter()
                .flat_map(|hash| self.pieces(hash))
                .collect();
        }
        shown
    }

    /// Which of the first two messages of `path`, a request of the history after `segment`
    /// boundaries, are no messages of the conversation: a standalone marker, and the effort
    /// control Claude Code 2.1.332 inserts after the first message it sends of a moved
    /// session. After a border more moved messages follow the control, and as an entry of
    /// its own it would shift the numbers the move's list has given them.
    fn hidden(&self, path: &[Hash], segment: usize) -> [bool; 2] {
        let marker = segment > 0
            && self
                .standalone_marker
                .is_some_and(|hash| path.first() == Some(&hash));
        let moved = self.moved_after_border && segment == self.boundaries.len();
        let control = (marker || moved)
            && path
                .get(1)
                .is_some_and(|hash| self.translated_effort.contains(hash));
        [marker, control]
    }

    /// How many messages of the history ([`Self::shown`]) the first `count` messages of
    /// `path` are.
    fn shown_before(&self, path: &[Hash], segment: usize, count: usize) -> usize {
        if !self.moved_pieces.is_empty() {
            return self.shown(&path[..count], segment).len();
        }
        let hidden = self.hidden(path, segment);
        count - hidden.iter().take(count).filter(|hidden| **hidden).count()
    }

    fn shown_first(&self, hash: Hash) -> Hash {
        let hash = self
            .restart_continuations
            .as_ref()
            .map_or(hash, |aliases| aliases.original(hash));
        if self.boundaries.is_empty() {
            hash
        } else {
            self.unmerged.get(&hash).copied().unwrap_or(hash)
        }
    }

    /// The ids of `shown`, the newest request's messages as the history holds them
    /// ([`Self::shown`]), named after the history kept before the newest boundary, so a
    /// repeat of an earlier message counts the kept ones too.
    ///
    /// A message's id depends on the kept history only through how often each message
    /// occurs there ([`Self::settled_count`]), so only `shown` is walked.
    #[cfg(test)]
    fn segment_mids(&self, shown: &[Hash], exclude: Option<&str>) -> Vec<String> {
        if self.whole_path {
            return self.reference_segment_mids(shown, exclude);
        }
        // How often each message occurs in the kept history and `shown` together.
        #[cfg(test)]
        self.work.named(shown.len());
        let mut totals = HashMap::<Hash, usize>::new();
        for hash in shown {
            *totals
                .entry(*hash)
                .or_insert_with(|| self.settled_count(hash)) += 1;
        }
        // How many of each came before the message being named, kept ones included.
        let mut seen = HashMap::<Hash, usize>::new();
        shown
            .iter()
            .map(|hash| {
                let occurrence = seen
                    .entry(*hash)
                    .or_insert_with(|| self.settled_count(hash));
                let mid = self
                    .assistant_mid(hash, *occurrence, totals[hash], exclude)
                    .map_or_else(|| repeat_id(hash, *occurrence), str::to_owned);
                *occurrence += 1;
                mid
            })
            .collect()
    }

    /// The history since the newest boundary: the newest request's messages and, with
    /// `with_reply`, its answer when the file holds one, each with its id and hash id.
    /// Empty when no request was journalled since that boundary.
    fn segment_refs(&self, with_reply: bool) -> Result<Vec<Settled>, JournalError> {
        let (segment, reply) = self.open_entries(with_reply)?;
        let mut entries = segment.into_owned();
        entries.extend(reply);
        Ok(entries)
    }

    fn open_entries(
        &self,
        with_reply: bool,
    ) -> Result<(std::borrow::Cow<'_, [Settled]>, Option<Settled>), JournalError> {
        if let Err(error) = &self.settled {
            return Err(error.clone());
        }
        if !self.segment_open {
            return Ok((std::borrow::Cow::Borrowed(&[]), None));
        }
        #[cfg(test)]
        if self.whole_path || !self.open_index_valid {
            return self
                .unindexed_segment_refs(with_reply)
                .map(|entries| (entries.into(), None));
        }
        self.latest.as_ref().map_err(Clone::clone)?;
        let reply = with_reply
            .then(|| {
                let request = self.latest_request()?;
                let hash = *self.replies.get(request)?;
                let n = self.settled_count(&hash) + self.open_index.count(&hash);
                let hash_mid = repeat_id(&hash, n);
                #[cfg(test)]
                self.work.named(1);
                let mid = self.reply_ids.get(request).unwrap_or(&hash_mid).clone();
                Some(Settled {
                    hash,
                    mid,
                    hash_mid,
                })
            })
            .flatten();
        Ok((std::borrow::Cow::Borrowed(&self.open_index.entries), reply))
    }

    #[cfg(test)]
    fn unindexed_segment_refs(&self, with_reply: bool) -> Result<Vec<Settled>, JournalError> {
        if self.whole_path {
            return self.reference_segment_refs(with_reply);
        }
        let latest = self.latest.as_ref().map_err(Clone::clone)?;
        let mut path = self.shown(latest, self.boundaries.len());
        if with_reply {
            if let Some(reply) = self
                .latest_request()
                .and_then(|request| self.replies.get(request))
            {
                path.push(*reply);
            }
        }
        // Each message's hash id: its hash, numbered on from its repeats in the kept
        // history.
        self.work.named(path.len());
        let mut seen = HashMap::<Hash, usize>::new();
        let hash_mids: Vec<String> = path
            .iter()
            .map(|hash| {
                let repeats = seen
                    .entry(*hash)
                    .or_insert_with(|| self.settled_count(hash));
                let mid = repeat_id(hash, *repeats);
                *repeats += 1;
                mid
            })
            .collect();
        self.work
            .copied(self.latest_mids.iter().map(String::len).sum());
        let mut mids = self.latest_mids.clone();
        if mids.len() < path.len() {
            mids.push(hash_mids.last().cloned().unwrap_or_default());
        }
        if with_reply {
            // The appended reply has explicit requestRef ownership, even if its
            // body equals an older response no longer present in this request.
            if let Some(mid) = self.latest_request().and_then(|id| self.reply_ids.get(id)) {
                if let Some(reply) = mids.last_mut() {
                    *reply = mid.clone();
                }
            }
        }
        Ok(path
            .into_iter()
            .zip(mids)
            .zip(hash_mids)
            .map(|((hash, mid), hash_mid)| Settled {
                hash,
                mid,
                hash_mid,
            })
            .collect())
    }

    /// The id the message at `at` of `shown`, a request's messages as the history holds
    /// them in the history after `segment` boundaries, is named by when it is no answer:
    /// its hash, and for a repeat of an identical earlier message of the history, how many
    /// came before it.
    fn history_mid(&self, segment: usize, shown: &[Hash], at: usize) -> String {
        #[cfg(test)]
        if self.whole_path {
            return self.reference_history_mid(segment, shown, at);
        }
        let hash = &shown[at];
        let before = match (
            segment
                .checked_sub(1)
                .and_then(|newest| self.boundaries.get(newest)),
            &self.settled,
        ) {
            (Some(boundary), Ok(settled)) => {
                // The kept history before that boundary: its first `end` messages.
                let end = boundary.at.min(settled.len());
                self.settled_index
                    .positions
                    .get(hash)
                    .map_or(0, |positions| positions.partition_point(|kept| *kept < end))
            }
            _ => 0,
        };
        let repeats = before + shown[..at].iter().filter(|other| *other == hash).count();
        repeat_id(hash, repeats)
    }

    fn hash_for_mid(&self, mid: &str) -> Option<Hash> {
        self.assistant_bodies
            .get(mid)
            .copied()
            .or_else(|| hash_of_mid(mid))
    }

    fn row_spans(&self, mid: &str) -> Option<&[Span]> {
        if let Some(spans) = self.assistant_rows.get(mid) {
            return Some(spans);
        }
        let hash = hash_of_mid(mid)?;
        if self.unlinked_blobs.contains(&hash) {
            return None;
        }
        if self
            .assistant_ids
            .get(&hash)
            .is_some_and(|ids| ids.len() > 1)
        {
            return None;
        }
        match &self.messages.get(&hash)?.source {
            Source::Rows(spans) => Some(spans),
            Source::Blob(_) | Source::Trimmed { .. } | Source::Piece { .. } => None,
        }
    }

    /// The messages of request `index`, by hash: its base's first `keep`, then its tail.
    fn path_of(&self, index: usize) -> Result<Vec<Hash>, JournalError> {
        let mut chain = vec![index];
        loop {
            let request = &self.requests[*chain.last().expect("never empty")];
            if request.keep == 0 {
                break;
            }
            let base = request.base.as_deref().ok_or_else(|| {
                JournalError::Unresolved(format!(
                    "request {} keeps {} messages of no base",
                    request.id, request.keep
                ))
            })?;
            let at = *self.by_id.get(base).ok_or_else(|| {
                JournalError::Unresolved(format!(
                    "request {} names base {base}, which the file doesn't hold",
                    request.id
                ))
            })?;
            if chain.contains(&at) {
                return Err(JournalError::Unresolved(format!(
                    "request {} is its own base",
                    request.id
                )));
            }
            chain.push(at);
        }
        let mut path: Vec<Hash> = Vec::new();
        for &at in chain.iter().rev() {
            let request = &self.requests[at];
            if request.keep > path.len() {
                return Err(JournalError::Unresolved(format!(
                    "request {} keeps {} messages of a base that sent {}",
                    request.id,
                    request.keep,
                    path.len()
                )));
            }
            path.truncate(request.keep);
            #[cfg(test)]
            self.work.copy_hashes(request.tail.len());
            path.extend_from_slice(&request.tail);
        }
        Ok(path)
    }

    /// How many model requests the journal holds.
    #[cfg(test)]
    pub fn request_count(&self) -> usize {
        self.requests.len()
    }

    /// The newest request's id.
    pub fn latest_request(&self) -> Option<&str> {
        self.requests.last().map(|request| request.id.as_str())
    }

    /// Whether the file holds the newest request's answer.
    pub fn latest_answered(&self) -> bool {
        self.latest_request()
            .is_some_and(|request| self.replies.contains_key(request))
    }

    /// A reply from the model, not an API error written locally by the host.
    pub(crate) fn has_model_reply(&self) -> bool {
        !self.assistant_rows.is_empty()
    }

    /// Whether Claude Code wrote any compaction boundary in this session. Only after one
    /// can a request's first message start with a marker of its own.
    pub fn wrote_boundary(&self) -> bool {
        !self.boundaries.is_empty()
    }

    /// The newest request's answer, as far as the file holds it: its provider message id,
    /// and how many content blocks its rows written so far hold. `None` when the file holds
    /// no answer to that request under a provider message id.
    pub fn latest_reply(&self) -> Option<(&str, usize)> {
        let request = self.latest_request()?;
        let mid = self.reply_ids.get(request)?;
        // The request's answer is the provider message whose rows end with the reply the
        // request names; a row written after it (one of Claude Code's own `<synthetic>`
        // rows, say) is a different body, and then no answer is named.
        if self.assistant_bodies.get(mid) != self.replies.get(request) {
            return None;
        }
        Some((mid, *self.assistant_blocks.get(mid)?))
    }

    /// The provider message ids of the answers the file holds that carry a `tool_use`
    /// block with id `tool_use`, in id order: more than one when two responses used the
    /// same id.
    pub fn tool_use_holders(&self, tool_use: &str) -> Vec<String> {
        self.tool_messages
            .get(tool_use)
            .map(|mids| mids.iter().cloned().collect())
            .unwrap_or_default()
    }

    pub(super) fn tool_position(
        &self,
        mid: &str,
        call: &str,
    ) -> Result<Option<crate::runner::host::ToolPosition>, JournalError> {
        let Some(hash) = self.assistant_bodies.get(mid) else {
            return Ok(None);
        };
        let body = self.read_message(&mut self.open()?, hash)?;
        tool_position_in(mid, call, &body, |id| {
            Ok(matches!(
                self.stored_result(mid, id)?,
                Some(StoredResult::NotExecuted)
            ))
        })
    }

    pub fn has_tool_use_holder(&self, tool_use: &str, message: &str) -> bool {
        self.tool_messages
            .get(tool_use)
            .is_some_and(|mids| mids.contains(message))
    }

    /// The provider message ids of the answers whose rows, as the file holds them, make
    /// up a message equal to `message` (by Claude Code's content hash, so cache markers
    /// aside): which answer an assistant message a request carries is, while the request
    /// sends it as it was written.
    pub fn answer_ids_of(&self, message: &Value) -> Vec<String> {
        unhex(&message_hash(message))
            .and_then(|hash| self.assistant_ids.get(&hash).map(|ids| ids.ordered.clone()))
            .unwrap_or_default()
    }

    /// How the file's `tool_result` for call `tool_use` of answer `mid` says the call
    /// ended, or `None` while the file holds no result for it.
    pub fn stored_result(
        &self,
        mid: &str,
        tool_use: &str,
    ) -> Result<Option<StoredResult>, JournalError> {
        let Some((row, block)) = self.result_row(mid, tool_use)? else {
            return Ok(None);
        };
        // Claude Code marks the call's permission on the result's row; a decision other
        // than `accept` means the tool never ran.
        let refused = row
            .get("permissionDecision")
            .filter(|decision| !decision.is_null())
            .is_some_and(|decision| decision["decision"] != "accept");
        Ok(Some(if refused {
            StoredResult::NotExecuted
        } else if block["is_error"] == true {
            StoredResult::Failed
        } else {
            StoredResult::Succeeded
        }))
    }

    /// The `tool_result` block the file holds for call `tool_use` of answer `mid`, as
    /// Claude Code stored it, or `None` while it holds none.
    pub fn result_block(&self, mid: &str, tool_use: &str) -> Result<Option<Value>, JournalError> {
        Ok(self.result_row(mid, tool_use)?.map(|(_, block)| block))
    }

    /// The user row holding the result of call `tool_use` of answer `mid`, and that
    /// result's `tool_result` block, or `None` while the file holds no result for it.
    fn result_row(
        &self,
        mid: &str,
        tool_use: &str,
    ) -> Result<Option<(Value, Value)>, JournalError> {
        let Some(span) = self.result_span(mid, tool_use) else {
            return Ok(None);
        };
        let row = self.read_line(&mut self.open()?, span)?;
        let Some(block) = as_blocks(&row["message"]["content"])
            .into_iter()
            .find(|block| block["type"] == "tool_result" && block["tool_use_id"] == tool_use)
        else {
            return Err(JournalError::Changed(format!(
                "the line at byte {} no longer holds the call's result",
                span.offset
            )));
        };
        Ok(Some((row, block)))
    }

    /// The row holding the result of call `tool_use` of answer `mid`, once the file holds
    /// one.
    fn result_span(&self, mid: &str, tool_use: &str) -> Option<Span> {
        self.tool_results
            .get(tool_use)?
            .iter()
            .find(|(answer, _)| answer == mid)
            .map(|(_, row)| *row)
    }

    /// The answer whose call `tool_use` has its result in the user entry whose message
    /// hashes to `body_hash` ([`EntryRef::body_hash`]): the one answer the index pairs
    /// with a `tool_result` row among that entry's own rows. `None` when the entry isn't
    /// made of rows the index knows, its hash names more than one message, or no row or
    /// more than one row qualifies. A `tool_use` id alone never decides it: an id another
    /// answer reused points at a row outside this entry.
    pub fn result_answer(&self, body_hash: &str, tool_use: &str) -> Option<String> {
        let hash = unhex(body_hash)?;
        if self.ambiguous.contains(&hash) {
            return None;
        }
        let Source::Rows(rows) = &self.messages.get(&hash)?.source else {
            return None;
        };
        let mut found = self
            .tool_results
            .get(tool_use)?
            .iter()
            .filter(|(_, span)| rows.contains(span));
        let (answer, _) = found.next()?;
        found.next().is_none().then(|| answer.clone())
    }

    /// The calls whose results the file holds, as `(answer id, tool_use id)`, among the
    /// `tool_use` ids `ids`.
    pub fn results_among(&self, ids: &std::collections::BTreeSet<String>) -> Vec<(String, String)> {
        let mut found: Vec<(String, String)> = ids
            .iter()
            .flat_map(|id| {
                self.tool_results
                    .get(id)
                    .into_iter()
                    .flatten()
                    .map(|(answer, _)| (answer.clone(), id.clone()))
            })
            .collect();
        found.sort();
        found
    }

    /// The session's entries: the newest request's messages, oldest first, and with
    /// `with_reply` the answer to that request when Claude Code has written it (a caller
    /// passes it once the turn that request belonged to has ended, so a reply still being
    /// written is never taken). Every message must be one the file holds.
    ///
    /// After a compaction boundary the newest request carries only what follows the
    /// boundary, so the history before it comes first, as the journal named it when the
    /// boundary was read ([`Self::settle`]), and the first message after the boundary
    /// stands without the marker and the command's records ([`marker::split`]). The
    /// entries before a marker keep their ids and positions, and the ones after it are
    /// numbered on from them.
    pub fn entries(&self, with_reply: bool) -> Result<Vec<EntryRef>, JournalError> {
        let history = self.history(with_reply)?;
        Ok((0..history.len()).map(|at| history.entry(at)).collect())
    }

    /// The session's entries ([`Self::entries`], with `with_reply`) as a view that makes
    /// each entry only when it is read ([`HistoryView`]). Fails as [`Self::entries`] does:
    /// when a message of the history isn't one the file holds.
    pub fn history(&self, with_reply: bool) -> Result<HistoryView<'_>, JournalError> {
        let settled = self.settled.as_ref().map_err(Clone::clone)?;
        let (segment, reply) = self.open_entries(with_reply)?;
        let late_roles = self
            .settled_index
            .unroled
            .iter()
            .map(|&at| Ok((at, self.message_role(&settled[at].hash)?)))
            .collect::<Result<_, JournalError>>()?;
        match &segment {
            std::borrow::Cow::Borrowed(_) => {
                if let Some(&at) = self.open_index.missing.first() {
                    self.message_role(&segment[at].hash)?;
                }
            }
            #[cfg(test)]
            std::borrow::Cow::Owned(entries) => {
                for entry in entries {
                    self.message_role(&entry.hash)?;
                }
            }
            #[cfg(not(test))]
            std::borrow::Cow::Owned(_) => unreachable!(),
        }
        if let Some(entry) = &reply {
            self.message_role(&entry.hash)?;
        }
        Ok(HistoryView {
            journal: self,
            settled,
            segment,
            reply,
            late_roles,
        })
    }

    fn message_role(&self, hash: &Hash) -> Result<&str, JournalError> {
        self.messages
            .get(hash)
            .map(|indexed| indexed.role.as_str())
            .ok_or_else(|| {
                JournalError::Unresolved(format!("message {} isn't in the file", hex(hash)))
            })
    }

    /// The messages of the request `id` as Claude Code sent them, cache markers aside,
    /// each in its block form; `None` for a request the journal doesn't hold.
    pub fn request_messages(&self, id: &str) -> Result<Option<Vec<Value>>, JournalError> {
        let Some(&index) = self.by_id.get(id) else {
            return Ok(None);
        };
        let path = self.path_of(index)?;
        let mut file = self.open()?;
        path.iter()
            .map(|hash| self.read_message(&mut file, hash))
            .collect::<Result<Vec<_>, _>>()
            .map(Some)
    }

    /// The served body of each named entry the file holds, by id ([`served_form`]).
    pub fn bodies(&self, mids: &[&str]) -> Result<HashMap<String, Value>, JournalError> {
        let mut out = HashMap::with_capacity(mids.len());
        if mids.is_empty() {
            return Ok(out);
        }
        let mut file = self.open()?;
        for &mid in mids {
            let Some(hash) = self.hash_for_mid(mid) else {
                continue;
            };
            if !self.messages.contains_key(&hash) {
                continue;
            }
            let message = self.read_message(&mut file, &hash)?;
            out.insert(mid.to_owned(), served_form(&message));
        }
        Ok(out)
    }

    /// The session's history as its compaction reads it, after message `after` (from its
    /// start when `None`): one row per entry ([`Self::entries`], with `with_reply`) and one
    /// per compaction marker Claude Code wrote, in order. `None` when `after` names
    /// neither. Rows:
    ///
    /// - an entry: `{"id": <mid>, "type": "message", "role", "message": <served form>,
    ///   "time": {"created": <ms>}}`, an answer's with the `model` and `usage` its response
    ///   recorded (none for one Claude Code wrote itself). An answer's time is when its last
    ///   row was written; any other message's, when a request first carried it;
    /// - a marker: `{"id": <the boundary row's uuid>, "type": "compaction", "marker":
    ///   <the marker text>, "time": {"created": <ms>}}`, once Claude Code wrote the marker's
    ///   row after its boundary.
    pub fn transcript(
        &self,
        with_reply: bool,
        after: Option<&str>,
    ) -> Result<Option<Vec<Value>>, JournalError> {
        let history = self.history(with_reply)?;
        let len = history.len();
        // Each marker stands just before the entry at its boundary's `at`, after every
        // entry when the history ends there. The boundaries' `at` never decrease while the
        // settled history can be read, so the markers standing before entry `at` are a
        // prefix of them.
        let markers: Vec<&Boundary> = self
            .boundaries
            .iter()
            .filter(|boundary| boundary.marker.is_some())
            .collect();
        let markers_before = |at: usize| markers.partition_point(|boundary| boundary.at <= at);
        // Where the rows start: at which entry, and at which marker.
        let (first_entry, first_marker) = match after {
            None => (0, 0),
            Some(after) => {
                // `after` as an entry, and as a marker, each with its place among the
                // rows; the earlier one counts.
                let entry = history
                    .position_of_mid(after)
                    .map(|at| (at + markers_before(at), at));
                let marker = markers
                    .iter()
                    .position(|boundary| boundary.uuid == after)
                    .map(|k| (k + markers[k].at.min(len), k));
                match (entry, marker) {
                    (Some((entry_row, _)), Some((marker_row, k))) if marker_row < entry_row => {
                        (markers[k].at.min(len), k + 1)
                    }
                    (Some((_, at)), _) => (at + 1, markers_before(at)),
                    (None, Some((_, k))) => (markers[k].at.min(len), k + 1),
                    (None, None) => return Ok(None),
                }
            }
        };
        if first_entry >= len && first_marker >= markers.len() {
            return Ok(Some(Vec::new()));
        }
        let marker_row = |boundary: &Boundary| {
            json!({
                "id": boundary.uuid,
                "type": "compaction",
                "marker": boundary.marker,
                "time": {"created": boundary.time_ms},
            })
        };
        let mut file = self.open()?;
        let mut rows = Vec::new();
        let mut next_marker = first_marker;
        for at in first_entry..len {
            while let Some(boundary) = markers
                .get(next_marker)
                .filter(|boundary| boundary.at <= at)
            {
                rows.push(marker_row(boundary));
                next_marker += 1;
            }
            rows.push(self.transcript_row(&mut file, &history.entry(at))?);
        }
        rows.extend(
            markers[next_marker..]
                .iter()
                .map(|boundary| marker_row(boundary)),
        );
        Ok(Some(rows))
    }

    /// The rows of entries `mids` as [`Self::transcript`] (with `with_reply`) gives them, by
    /// id, reading only those messages from the file: for a compaction read that needs a
    /// few entries before the session's window and would otherwise read every row. An id
    /// that names no entry is left out.
    pub fn transcript_rows(
        &self,
        with_reply: bool,
        mids: &[&str],
    ) -> Result<HashMap<String, Value>, JournalError> {
        self.transcript_rows_bounded(with_reply, mids, usize::MAX)
    }

    pub(crate) fn transcript_rows_bounded(
        &self,
        with_reply: bool,
        mids: &[&str],
        mut budget: usize,
    ) -> Result<HashMap<String, Value>, JournalError> {
        let mut out = HashMap::with_capacity(mids.len());
        if mids.is_empty() {
            return Ok(out);
        }
        let wanted: std::collections::HashSet<&str> = mids.iter().copied().collect();
        let mut file = self.open()?;
        let history = self.history(with_reply)?;
        let positions = history.positions_of_mids(&wanted);
        if budget != usize::MAX {
            for at in &positions {
                let entry = history.entry(*at);
                let source = unhex(&entry.body_hash).and_then(|hash| self.messages.get(&hash));
                let Some(source) = source else {
                    continue;
                };
                let spans = match &source.source {
                    Source::Blob(span)
                    | Source::Trimmed { span, .. }
                    | Source::Piece { span, .. } => std::slice::from_ref(span),
                    Source::Rows(spans) => spans.as_slice(),
                };
                for span in spans {
                    budget = budget.checked_sub(span.len as usize).ok_or_else(|| {
                        JournalError::Unreadable(
                            "the Claude Code move source page exceeds its byte limit".into(),
                        )
                    })?;
                }
            }
        }
        // Read in history order, as the first entry each id names.
        for at in positions {
            let entry = history.entry(at);
            let row = self.transcript_row(&mut file, &entry)?;
            out.insert(entry.mid, row);
        }
        Ok(out)
    }

    /// [`Self::transcript`]'s row for `entry`.
    fn transcript_row(&self, file: &mut File, entry: &EntryRef) -> Result<Value, JournalError> {
        let hash = unhex(&entry.body_hash).ok_or_else(|| {
            JournalError::Unresolved(format!("entry {} names no hash", entry.mid))
        })?;
        let message = self.read_message(file, &hash)?;
        let mut created = None;
        let mut assistant = None;
        if entry.role == "assistant" {
            // Claude Code writes an answer's model and usage on each of its rows; the last
            // one carries the counts the response ended with.
            if let Some(last) = self.row_spans(&entry.mid).and_then(<[Span]>::last) {
                let line = self.read_line(file, *last)?;
                created = timestamp_ms(&line);
                let reported =
                    line["message"]["model"] != "<synthetic>" && line["isApiErrorMessage"] != true;
                if reported {
                    assistant = Some((
                        line["message"]["model"].clone(),
                        line["message"]["usage"].clone(),
                    ));
                }
            }
        }
        let created = created.or_else(|| {
            if entry.hash_mid.contains('.') {
                // A repeat that no request carried yet answers the newest request.
                let newest = || self.requests.last()?.started_at_ms;
                let own = self.repeat_carried_at.get(&entry.hash_mid).copied();
                own.or_else(newest)
            } else {
                self.carried(&hash)
            }
        });
        let mut row = transcript_message(&entry.mid, &entry.role, &message, created);
        if let Some((model, usage)) = assistant {
            row["model"] = model;
            row["usage"] = usage;
        }
        Ok(row)
    }

    /// When a request first carried message `hash`: for the first message after a marker,
    /// when one first carried the blob it was read from.
    fn carried(&self, hash: &Hash) -> Option<u64> {
        self.carried_at
            .get(hash)
            .copied()
            .or_else(|| match &self.messages.get(hash)?.source {
                Source::Trimmed { blob: carrier, .. } | Source::Piece { whole: carrier, .. } => {
                    self.carried_at.get(carrier).copied()
                }
                _ => None,
            })
    }

    /// The compaction markers Claude Code wrote, in order: each one's marker text, once
    /// the marker's row after its boundary is in the file.
    pub fn markers(&self) -> Vec<&str> {
        self.boundaries
            .iter()
            .filter_map(|boundary| boundary.marker.as_deref())
            .collect()
    }

    /// The entries a model request carries, given `hashes`, the content hash of each of its
    /// messages ([`message_hash`]) in request order: for each message, its entry
    /// ([`KnownEntry`]), or `None` while the history doesn't hold it at that place. The
    /// request's messages are a stretch of the history ([`Self::entries`], with
    /// `with_reply`), found where most of them line up, the latest such stretch when more
    /// than one does; its newest messages may not be in the history yet (a request's
    /// journal entry follows it).
    pub fn known(
        &mut self,
        with_reply: bool,
        hashes: &[String],
    ) -> Result<Vec<Option<KnownEntry>>, JournalError> {
        if self.moved_pieces(hashes).iter().any(Option::is_some) {
            // A message that holds several of the chat's is answered with the first of them.
            let mut each = Vec::with_capacity(hashes.len());
            let mut first = Vec::with_capacity(hashes.len());
            for hash in hashes {
                first.push(each.len());
                match unhex(hash).filter(|hash| self.moved_pieces.contains_key(hash)) {
                    Some(whole) => each.extend(self.pieces(whole).map(|hash| hex(&hash))),
                    None => each.push(hash.clone()),
                }
            }
            let known = self.known(with_reply, &each)?;
            return Ok(first.into_iter().map(|at| known[at].clone()).collect());
        }
        let hidden = self
            .latest
            .as_ref()
            .ok()
            .and_then(|path| self.hidden(path, self.boundaries.len())[1].then(|| hex(&path[1])))
            .and_then(|hash| {
                hashes
                    .iter()
                    .position(|candidate| candidate == &hash)
                    .map(|at| (at, hash))
            });
        let mut visible;
        let hashes = if let Some((at, _)) = &hidden {
            visible = hashes.to_vec();
            visible.remove(*at);
            &visible[..]
        } else {
            hashes
        };
        // The request's stretch of the history, each entry's id and message hash.
        let (start, stretch) = {
            let history = self.history(with_reply)?;
            let (start, matched) = history.align(hashes);
            let stretch: Vec<(String, Hash)> = (start..start + matched)
                .map(|at| (history.mid(at).to_owned(), *history.hash(at)))
                .collect();
            (start, stretch)
        };
        let mut file = None;
        let mut known = Vec::with_capacity(hashes.len());
        for (at, (mid, hash)) in stretch.into_iter().enumerate() {
            let parts = match self.part_ids.get(&hash) {
                Some(parts) => parts.clone(),
                None => {
                    let file = match &mut file {
                        Some(file) => file,
                        None => file.insert(self.open()?),
                    };
                    let message = served_form(&self.read_message(file, &hash)?);
                    let parts = crate::neutral::claude_code::part_ids(&message);
                    self.part_ids.insert(hash, parts.clone());
                    parts
                }
            };
            known.push(Some(KnownEntry {
                mid,
                ordinal: (start + at + 1) as u64,
                parts,
            }));
        }
        known.resize(hashes.len(), None);
        if let Some((at, hash)) = hidden {
            // Account for the raw message in the gateway's parallel arrays without
            // inventing a timeline entry for the view planner to render.
            known.insert(
                at,
                Some(KnownEntry {
                    mid: hash,
                    ordinal: 0,
                    parts: Vec::new(),
                }),
            );
        }
        Ok(known)
    }

    /// The messages of the history from after message `cut` (from its start when `None`)
    /// up to the compaction marker `marker`, oldest first, each in the bytes Claude Code
    /// sends it in when it isn't a request's last message ([`Self::wire_bytes`]). Empty
    /// when `cut` comes after the marker. `None` when no boundary of the file holds that
    /// marker; an error when the history doesn't hold `cut`.
    pub fn marker_messages(
        &self,
        marker: &str,
        cut: Option<&str>,
    ) -> Result<Option<Vec<Vec<u8>>>, JournalError> {
        let Some(boundary) = self
            .boundaries
            .iter()
            .rev()
            .find(|boundary| boundary.marker.as_deref() == Some(marker))
        else {
            return Ok(None);
        };
        let settled = self.settled.as_ref().map_err(Clone::clone)?;
        let end = boundary.at.min(settled.len());
        let start = match cut {
            None => 0,
            Some(cut) => match self.settled_index.at.get(cut).filter(|at| **at < end) {
                Some(at) => at + 1,
                None if self.history(true)?.position_of_mid(cut).is_some() => end,
                None => {
                    return Err(JournalError::Unresolved(format!(
                        "the history holds no message {cut}"
                    )))
                }
            },
        };
        if start >= end {
            return Ok(Some(Vec::new()));
        }
        let from = settled[start..end]
            .iter()
            .map(|kept| {
                let offset = self
                    .messages
                    .get(&kept.hash)
                    .map(|indexed| match &indexed.source {
                        Source::Blob(span)
                        | Source::Trimmed { span, .. }
                        | Source::Piece { span, .. } => span.offset,
                        Source::Rows(spans) => spans.first().map_or(u64::MAX, |span| span.offset),
                    });
                (kept.hash, offset.unwrap_or(u64::MAX))
            })
            .collect::<Vec<_>>();
        let mut kept = self
            .marker_read
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(read) = kept
            .as_ref()
            .filter(|read| read.marker == marker && read.from == from)
        {
            return Ok(Some(read.messages.clone()));
        }
        let mut file = self.open()?;
        let messages = settled[start..end]
            .iter()
            .map(|kept| self.wire_bytes(&mut file, &kept.hash))
            .collect::<Result<Vec<_>, _>>()?;
        *kept = Some(MarkerRead {
            marker: marker.to_owned(),
            from,
            messages: messages.clone(),
        });
        Ok(Some(messages))
    }

    /// Message `hash` in the bytes Claude Code 2.1.318 sends it in when it isn't a
    /// request's last message: its members in Claude Code's order with the blocks as the
    /// file holds them, Claude Code's tool names and the escape character the host puts in
    /// front of a person's text starting with `/` kept, and no cache marker. A user or system message holding one plain
    /// text block goes as that text, as Claude Code sends it ([`served_form`]).
    fn wire_bytes(&self, file: &mut File, hash: &Hash) -> Result<Vec<u8>, JournalError> {
        #[cfg(test)]
        self.wire_reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let indexed = self.messages.get(hash).ok_or_else(|| {
            JournalError::Unresolved(format!("message {} isn't in the file", hex(hash)))
        })?;
        let changed = |offset: u64| {
            JournalError::Changed(format!("the line at byte {offset} no longer parses"))
        };
        let role = Value::String(indexed.role.clone()).to_string();
        let (members, blocks) = match &indexed.source {
            Source::Blob(span) | Source::Trimmed { span, .. } | Source::Piece { span, .. } => {
                let line = Self::read_text(file, *span)?;
                let line: RawLine =
                    serde_json::from_str(&line).map_err(|_| changed(span.offset))?;
                let members: Members =
                    serde_json::from_str(line.message.get()).map_err(|_| changed(span.offset))?;
                let content = members
                    .0
                    .iter()
                    .find(|(key, _)| key == "content")
                    .map(|(_, content)| raw_blocks(content))
                    .transpose()
                    .map_err(|_| changed(span.offset))?
                    .unwrap_or_default();
                let (from, to) = match &indexed.source {
                    Source::Trimmed { skip, .. } => (*skip, content.len()),
                    Source::Piece { from, to, .. } => (*from, *to),
                    _ => (0, content.len()),
                };
                let to = to.min(content.len());
                (members.0, content[from.min(to)..to].to_vec())
            }
            Source::Rows(spans) => {
                let mut blocks = Vec::new();
                for span in spans {
                    let line = Self::read_text(file, *span)?;
                    let line: RawLine =
                        serde_json::from_str(&line).map_err(|_| changed(span.offset))?;
                    let message: Members = serde_json::from_str(line.message.get())
                        .map_err(|_| changed(span.offset))?;
                    if let Some((_, content)) = message.0.iter().find(|(key, _)| key == "content") {
                        blocks.extend(raw_blocks(content).map_err(|_| changed(span.offset))?);
                    }
                }
                (Vec::new(), blocks)
            }
        };
        let content = match blocks.as_slice() {
            [block] if indexed.role != "assistant" => match plain_text(block) {
                Some(text) => text.to_owned(),
                None => format!("[{}]", block.write()),
            },
            _ => format!(
                "[{}]",
                blocks
                    .iter()
                    .map(Members::write)
                    .collect::<Vec<_>>()
                    .join(",")
            ),
        };
        // A blob keeps the members Claude Code sends beside the content (a system
        // message's `output_config`), in its order; a message made of rows is its role and
        // content.
        let mut out = Vec::new();
        if members.is_empty() {
            out.push(format!("\"role\":{role}"));
            out.push(format!("\"content\":{content}"));
        } else {
            for (key, value) in &members {
                let value = if key == "content" {
                    content.as_str()
                } else {
                    value.get()
                };
                out.push(format!("{}:{value}", Value::String(key.clone())));
            }
        }
        Ok(format!("{{{}}}", out.join(",")).into_bytes())
    }

    #[cfg(test)]
    pub(crate) fn marker_body_reads(&self) -> u64 {
        self.wire_reads.load(std::sync::atomic::Ordering::Relaxed) as u64
    }

    /// The line at `span`, as the file holds it.
    fn read_text(file: &mut File, span: Span) -> Result<String, JournalError> {
        file.seek(SeekFrom::Start(span.offset))
            .map_err(|error| JournalError::Unreadable(error.to_string()))?;
        let mut bytes = vec![0; span.len as usize];
        file.read_exact(&mut bytes)
            .map_err(|error| JournalError::Unreadable(error.to_string()))?;
        String::from_utf8(bytes).map_err(|_| {
            JournalError::Changed(format!("the line at byte {} isn't text", span.offset))
        })
    }

    /// The entry the prompt delivered under `uuid` landed in: the message of the first
    /// request journalled after the prompt's row that carries it. `None` while no request
    /// has carried it yet. A prompt with text is found by its text, newest message first.
    /// A prompt with no text (a send of files alone) is found by its files: the first new
    /// message of that request that is a user message whose own blocks hold one block of
    /// each type in `media`, the block types (`image`, `document`) of the files the prompt
    /// carried. The blocks are matched by type, not bytes: Claude Code shrinks an image
    /// larger than it sends before the request carries it.
    pub fn landing(
        &self,
        uuid: &str,
        text: &str,
        media: &[&str],
    ) -> Result<Option<String>, JournalError> {
        let Some(&(line, attachment)) = self.deliveries.get(uuid) else {
            return Ok(None);
        };
        let index = self
            .requests
            .partition_point(|request| request.line <= line);
        if index == self.requests.len() {
            return Ok(None);
        }
        let segment = self.requests[index].segment;
        let sent = self.path_of(index)?;
        let path = self.shown(&sent, segment);
        // `keep` counts the messages as they were sent, hidden ones included.
        let keep = self.requests[index].keep.min(sent.len());
        let first_new = self.shown_before(&sent, segment, keep).min(path.len());
        let mut file = self.open()?;
        if text.is_empty() {
            if media.is_empty() {
                return Ok(None);
            }
            for at in first_new..path.len() {
                let message = self.read_message(&mut file, &path[at])?;
                if message["role"] == "user" && carries_media(&message, media) {
                    return Ok(Some(self.history_mid(segment, &path, at)));
                }
            }
            return Ok(None);
        }
        // Claude Code can put its queued-command reminder inside a tool result.
        // Tool output alone is never evidence: require this delivery's own
        // attachment and the complete rendering Claude Code recorded for it.
        let queued = attachment
            .map(|span| self.read_line(&mut file, span))
            .transpose()?;
        let rendered = queued.as_ref().and_then(|row| {
            let [block] = row["rendered"].as_array()?.as_slice() else {
                return None;
            };
            let body = block["content"].as_str()?;
            (row["renderedRole"] == "system"
                && row["attachment"]["source_uuid"] == uuid
                && row["attachment"]["prompt"] == text
                && body != text
                && body.contains(text))
            .then_some(body)
        });
        for at in (first_new..path.len()).rev() {
            let message = self.read_message(&mut file, &path[at])?;
            if message_text(&message).contains(text)
                || rendered.is_some_and(|body| {
                    message["role"] == "user"
                        && message["content"].as_array().is_some_and(|blocks| {
                            blocks.iter().any(|block| {
                                block["type"] == "tool_result"
                                    && block["content"].as_array().is_some_and(|items| {
                                        items.iter().any(|item| {
                                            item["type"] == "text" && item["text"] == body
                                        })
                                    })
                            })
                        })
                })
            {
                return Ok(Some(self.history_mid(segment, &path, at)));
            }
        }
        Ok(None)
    }

    /// How many prompts Claude Code dequeued right before writing the `user` row `uuid`
    /// (`queue-operation` `dequeue` rows since the user row before): the prompts that row
    /// holds. `None` while the file holds no user row under `uuid`.
    pub fn dequeued_before(&self, uuid: &str) -> Option<usize> {
        self.dequeued.get(uuid).copied()
    }

    /// Requests that answers in the file came from but that the journal hasn't recorded
    /// for at least `waited`. Claude Code writes a request's entry within a tenth of a
    /// second of sending it, so one missing for long means the journal is off or broken.
    pub fn unjournalled(&self, waited: Duration) -> Vec<String> {
        let now = Instant::now();
        let mut late: Vec<String> = self
            .unjournalled
            .iter()
            .filter(|(_, since)| now.duration_since(**since) >= waited)
            .map(|(id, _)| id.clone())
            .collect();
        late.sort();
        late
    }

    /// What Claude Code recorded about the model response that wrote the answer `mid`: the
    /// model and the provider's `usage` from the last of the conversation rows holding it.
    /// Claude Code writes the response's model and usage on each row of the response; the
    /// last row carries the counts the response ended with. `None` for an id that names no
    /// answer written as rows (a prompt, a blob, or a message the file doesn't hold).
    pub fn response(&self, mid: &str) -> Result<Option<Response>, JournalError> {
        let Some(indexed) = self
            .hash_for_mid(mid)
            .and_then(|hash| self.messages.get(&hash))
        else {
            return Ok(None);
        };
        if indexed.role != "assistant" {
            return Ok(None);
        }
        let Some(spans) = self.row_spans(mid) else {
            return Ok(None);
        };
        let Some(last) = spans.last() else {
            return Ok(None);
        };
        let line = self.read_line(&mut self.open()?, *last)?;
        let message = &line["message"];
        if message["role"] != "assistant" {
            return Err(JournalError::Changed(format!(
                "the line at byte {} no longer holds an answer",
                last.offset
            )));
        }
        let mut facts = self.row_facts(mid, spans)?;
        let request = line["requestRef"]
            .as_str()
            .and_then(|id| self.by_id.get(id))
            .and_then(|at| self.requests.get(*at))
            .or_else(|| {
                let hash = self.hash_for_mid(mid)?;
                self.requests
                    .iter()
                    .rev()
                    .find(|request| self.replies.get(&request.id) == Some(&hash))
            });
        // A finished normal answer proves a model step even after a restart. Claude Code
        // also writes API-error rows for requests the gateway never forwarded, so only
        // a gateway observation can supply timing for an API error or a partial answer.
        use crate::bridge::shim_v4::{RowKind, StepEnding, StepTiming};
        let ending = (facts.row_kind == Some(RowKind::Normal) && facts.finish_reason.is_some())
            .then_some(StepEnding::Completed);
        if let (Some(started_at_ms), Some(finished_at_ms), Some(ending)) = (
            request.and_then(|request| request.started_at_ms),
            facts.completed_at_ms,
            ending,
        ) {
            if started_at_ms <= finished_at_ms {
                facts.step_timing = Some(StepTiming {
                    started_at_ms,
                    finished_at_ms,
                    ending,
                });
            }
        }
        let model = message["model"]
            .as_str()
            .filter(|model| !model.is_empty() && *model != "<synthetic>")
            .or_else(|| {
                request
                    .map(|request| request.model.as_str())
                    .filter(|model| !model.is_empty())
            })
            .unwrap_or_else(|| message["model"].as_str().unwrap_or_default());
        Ok(Some(Response {
            model: model.to_owned(),
            usage: message["usage"].clone(),
            facts,
        }))
    }

    /// Facts stay beside the entry, never in the Messages API body sent to the model.
    pub fn entry_facts(
        &self,
        mid: &str,
    ) -> Result<crate::bridge::shim_v4::StepFacts, JournalError> {
        if let Some(response) = self.response(mid)? {
            return Ok(response.step_facts(mid));
        }
        match self.row_spans(mid) {
            Some(spans) => {
                let mut facts = self.row_facts(mid, spans)?;
                // The body alone confers no provenance. Don't mark a merged row or a
                // body shared by multiple native entries as a turn companion.
                facts.continues_turn = matches!(spans, [span] if self.continuation_rows.contains(&span.offset))
                    && self
                        .hash_for_mid(mid)
                        .is_some_and(|hash| !self.ambiguous.contains(&hash));
                Ok(facts)
            }
            None => {
                // Since 2.1.331 the retry request names a blob with the wrapped note,
                // not the bare companion row. Its content alone does not prove that
                // it continues the turn: the block must trace back to that native row.
                let cut_retry = self.hash_for_mid(mid).is_some_and(|hash| {
                    self.wrapped_cut_retry.as_ref() == Some(&hash)
                        && !self.ambiguous.contains(&hash)
                });
                let continues_turn = if self
                    .hash_for_mid(mid)
                    .is_some_and(|hash| self.wrapped_safety_blobs.contains(&hash))
                {
                    self.host_blocks(mid)?.iter().any(|block| {
                        block.code
                            == Some(
                                cortexkit_role_llm_runner::display::host_codes::SAFETY_STOP_NOTE,
                            )
                    })
                } else {
                    false
                };
                Ok(crate::bridge::shim_v4::StepFacts {
                    mid: mid.into(),
                    continues_turn: cut_retry || continues_turn,
                    ..Default::default()
                })
            }
        }
    }

    /// A page also shows result-row facts beside the call that produced that result.
    pub fn display_facts(
        &self,
        mid: &str,
    ) -> Result<crate::bridge::shim_v4::StepFacts, JournalError> {
        let mut facts = self.entry_facts(mid)?;
        for call in &mut facts.tool_calls {
            if call.started_at_ms.is_some() {
                if let Some(span) = self.result_span(mid, &call.call_id) {
                    let result = self.row_facts("", &[span])?;
                    if let Some(result) = result
                        .tool_calls
                        .iter()
                        .find(|result| result.call_id == call.call_id)
                    {
                        call.finished_at_ms = result.finished_at_ms;
                        call.permission_decision
                            .clone_from(&result.permission_decision);
                    }
                }
            }
        }
        Ok(facts)
    }

    fn row_facts(
        &self,
        mid: &str,
        spans: &[Span],
    ) -> Result<crate::bridge::shim_v4::StepFacts, JournalError> {
        use crate::bridge::shim_v4::{PermissionDecisionFacts, RowKind, StepFacts, ToolCallFacts};
        let mut facts = StepFacts {
            mid: mid.into(),
            ..Default::default()
        };
        let mut file = self.open()?;
        for span in spans {
            let row = self.read_line(&mut file, *span)?;
            let message = &row["message"];
            let at = row["timestamp"]
                .as_str()
                .and_then(|stamp| async_nats::datetime::parse_rfc3339(stamp).ok())
                .and_then(|time| u64::try_from(time.unix_timestamp_nanos() / 1_000_000).ok());
            if message["role"] == "assistant" {
                facts.host_request_id = row["requestId"].as_str().map(str::to_owned);
                facts.host_message_id = message["id"].as_str().map(str::to_owned);
                facts.completed_at_ms = at;
                facts.finish_reason = message["stop_reason"].as_str().map(str::to_owned);
                facts.row_kind = Some(if row["isApiErrorMessage"] == true {
                    RowKind::ApiError
                } else if message["model"] == "<synthetic>" {
                    RowKind::Synthetic
                } else {
                    RowKind::Normal
                });
            }
            for block in as_blocks(&message["content"]) {
                let (id, start) = match block["type"].as_str() {
                    Some("tool_use") => (block["id"].as_str(), true),
                    Some("tool_result") => (block["tool_use_id"].as_str(), false),
                    _ => continue,
                };
                if let Some(id) = id {
                    facts.tool_calls.push(ToolCallFacts {
                        call_id: id.into(),
                        started_at_ms: if start { at } else { None },
                        finished_at_ms: if start { None } else { at },
                        permission_decision: if start {
                            None
                        } else {
                            serde_json::from_value::<PermissionDecisionFacts>(
                                row["permissionDecision"].clone(),
                            )
                            .ok()
                        },
                    });
                }
            }
        }
        Ok(facts)
    }

    fn open(&self) -> Result<File, JournalError> {
        file::open_regular(&self.path).map_err(file::unreadable)
    }

    #[cfg(test)]
    pub(crate) fn read_bytes(&self) -> (u64, u64) {
        (
            self.read_to,
            self.point_read_bytes
                .load(std::sync::atomic::Ordering::Relaxed),
        )
    }

    fn read_line(&self, file: &mut File, span: Span) -> Result<Value, JournalError> {
        file.seek(SeekFrom::Start(span.offset))
            .map_err(|error| JournalError::Unreadable(error.to_string()))?;
        let mut bytes = vec![0; span.len as usize];
        file.read_exact(&mut bytes)
            .map_err(|error| JournalError::Unreadable(error.to_string()))?;
        #[cfg(test)]
        self.point_read_bytes
            .fetch_add(u64::from(span.len), std::sync::atomic::Ordering::Relaxed);
        serde_json::from_slice(&bytes).map_err(|_| {
            JournalError::Changed(format!("the line at byte {} no longer parses", span.offset))
        })
    }

    /// The message `hash` names, read from the file, as Claude Code sends it with its
    /// content as a block list, and with a person's text as it was sent: the mark the host
    /// put in front of a prompt Claude Code would take for a command is taken off
    /// ([`super::stream::prompt_text::restore_message`]) once the message is known to be the
    /// one Claude Code hashed. On a session that takes out the continuations a run's output
    /// cap held ([`held_continuation`]) and Claude Code's image notes ([`image_note`]), they
    /// are taken out then too, in that order, as the gateway takes them out of the model's
    /// requests.
    fn read_message(&self, file: &mut File, hash: &Hash) -> Result<Value, JournalError> {
        let (mut message, _) = self.read_raw(file, hash, false)?;
        super::stream::prompt_text::restore_message(&mut message);
        if self.continuations_out {
            held_continuation::strip_message(&mut message);
        }
        if let Some(notes) = &self.image_notes {
            notes.strip_message(&mut message);
        }
        Ok(message)
    }

    /// The message `hash` names as the file holds it, its content as a block list, before
    /// any reader rule, checked against its hash. With `traced`, also the host code of
    /// the row each block came from ([`host_parts::host_row`]): `None` for a block of
    /// any other row, and for every block of a blob [`Self::blob_origins`] can't trace.
    fn read_raw(
        &self,
        file: &mut File,
        hash: &Hash,
        traced: bool,
    ) -> Result<(Value, Vec<Option<&'static str>>), JournalError> {
        let indexed = self.messages.get(hash).ok_or_else(|| {
            JournalError::Unresolved(format!("message {} isn't in the file", hex(hash)))
        })?;
        let mut origins = Vec::new();
        let message = match &indexed.source {
            Source::Blob(span) => {
                let line = self.read_line(file, *span)?;
                if line["hash"].as_str() != Some(hex(hash).as_str()) {
                    return Err(JournalError::Changed(format!("blob {} moved", hex(hash))));
                }
                let mut message = line["message"].clone();
                if let Some(content) = message.get("content").cloned() {
                    message["content"] = Value::Array(as_blocks(&content));
                }
                message
            }
            Source::Rows(spans) => {
                let mut blocks = Vec::new();
                for span in spans {
                    let line = self.read_line(file, *span)?;
                    let row = as_blocks(&line["message"]["content"]);
                    if traced {
                        let code = self.host_rows.get(&span.offset).copied();
                        origins.extend(std::iter::repeat_n(code, row.len()));
                    }
                    blocks.extend(row);
                }
                json!({"role": indexed.role, "content": blocks})
            }
            Source::Trimmed { blob, span, skip } => {
                let line = self.read_line(file, *span)?;
                if line["hash"].as_str() != Some(hex(blob).as_str()) {
                    return Err(JournalError::Changed(format!("blob {} moved", hex(blob))));
                }
                let whole =
                    json!({"role": "user", "content": as_blocks(&line["message"]["content"])});
                if traced {
                    origins = self.blob_origins(file, blob, &whole)?;
                    origins.drain(..(*skip).min(origins.len()));
                }
                let blocks = whole["content"].as_array().map_or(&[][..], Vec::as_slice);
                json!({"role": "user", "content": blocks[(*skip).min(blocks.len())..].to_vec()})
            }
            Source::Piece { span, from, to, .. } => {
                let line = self.read_line(file, *span)?;
                let blocks = as_blocks(&line["message"]["content"]);
                let blocks = blocks.get(*from..*to).unwrap_or_default();
                if traced {
                    // Claude Code wrote none of a moved row's blocks itself.
                    origins = vec![None; blocks.len()];
                }
                json!({"role": "user", "content": blocks})
            }
        };
        if message_hash(&message) != hex(hash) {
            return Err(JournalError::Changed(format!(
                "message {} reads back with another hash",
                hex(hash)
            )));
        }
        if traced && matches!(indexed.source, Source::Blob(_)) {
            origins = self.blob_origins(file, hash, &message)?;
        }
        Ok((message, origins))
    }

    /// The interrupt code of the row each block of `blob`, the user message blob `hash`,
    /// came from: found by merging rows of a stretch of user rows holding a marker's text
    /// ([`Self::marker_stretches`]), any unbroken part of it, the way Claude Code merges
    /// consecutive user messages ([`host_parts::merged`]), keeping each merge with the
    /// blob's hash. Every block is `None` when no merge has it, when two such merges trace
    /// the blocks differently, or when no block of the blob could be a marker.
    fn blob_origins(
        &self,
        file: &mut File,
        hash: &Hash,
        blob: &Value,
    ) -> Result<Vec<Option<&'static str>>, JournalError> {
        let blocks = blob["content"].as_array().map_or(&[][..], Vec::as_slice);
        let untraced = vec![None; blocks.len()];
        if blob["role"] != "user"
            || !blocks
                .iter()
                .any(|block| host_parts::marker_block(block).is_some())
        {
            return Ok(untraced);
        }
        let expected = hex(hash);
        let mut traced: Option<Vec<Option<&'static str>>> = None;
        for stretch in &self.marker_stretches {
            let mut rows = Vec::with_capacity(stretch.len());
            let mut wrapped = Vec::new();
            for span in stretch {
                let line = self.read_line(file, *span)?;
                let origin = self.host_rows.get(&span.offset).copied();
                if let Some(block) = host_parts::wrapped_note(&line, origin) {
                    wrapped.push((rows.len(), block));
                }
                rows.push((origin, as_blocks(&line["message"]["content"])));
            }
            // Try the raw rows as well as the own-note rendering: a resumed session
            // can contain requests from either Claude Code version.
            let wire = (!wrapped.is_empty()).then(|| {
                let mut wire = rows.clone();
                for (at, block) in wrapped {
                    wire[at].1 = vec![block];
                }
                wire
            });
            for rows in std::iter::once(rows).chain(wire) {
                for start in 0..rows.len() {
                    for end in start + 1..=rows.len() {
                        let merged = host_parts::merged(rows[start..end].to_vec());
                        let (origins, content): (Vec<_>, Vec<_>) = merged.into_iter().unzip();
                        if message_hash(&json!({"role": "user", "content": content})) != expected {
                            continue;
                        }
                        match &traced {
                            Some(earlier) if *earlier != origins => return Ok(untraced),
                            Some(_) => {}
                            None => traced = Some(origins),
                        }
                    }
                }
            }
        }
        Ok(traced.unwrap_or(untraced))
    }

    /// The blocks of user message `mid` that Claude Code wrote, not the person, as the
    /// message is served: its interrupt markers and the image notes its reader keeps
    /// ([`host_parts`]). Empty for any other message, and for one the file doesn't hold.
    /// A message whose content another message shares ([`Self::ambiguous`]) marks no
    /// interrupt marker.
    pub fn host_blocks(&self, mid: &str) -> Result<Vec<host_parts::HostBlock>, JournalError> {
        let Some(hash) = self.hash_for_mid(mid) else {
            return Ok(Vec::new());
        };
        if self
            .messages
            .get(&hash)
            .is_none_or(|indexed| indexed.role != "user")
        {
            return Ok(Vec::new());
        }
        // A message whose content another one shares can't be traced to its rows.
        let traced = !self.ambiguous.contains(&hash);
        let (mut message, mut origins) = self.read_raw(&mut self.open()?, &hash, traced)?;
        super::stream::prompt_text::restore_message(&mut message);
        // A held continuation and its marker are no part of the message as served.
        if self.continuations_out {
            let taken = {
                let blocks = message["content"].as_array().map_or(&[][..], Vec::as_slice);
                let kinds: Vec<_> = blocks.iter().map(image_note::block_of).collect();
                held_continuation::plan(&kinds)
            };
            let traced_all = origins.len() == message["content"].as_array().map_or(0, Vec::len);
            for &at in taken.iter().rev() {
                if let Some(blocks) = message["content"].as_array_mut() {
                    blocks.remove(at);
                }
                if traced_all {
                    origins.remove(at);
                }
            }
        }
        let blocks = message["content"].as_array().map_or(&[][..], Vec::as_slice);
        Ok(host_parts::host_blocks(
            blocks,
            &origins,
            self.note_marks.as_ref(),
            self.image_notes.is_some(),
        ))
    }
}

/// A view of the settled history and newest request, borrowing the entries and their
/// indexes. The newest request's answer is separate because its rows can still grow.
pub struct HistoryView<'a> {
    journal: &'a Journal,
    settled: &'a [Settled],
    segment: std::borrow::Cow<'a, [Settled]>,
    reply: Option<Settled>,
    /// The role of each settled entry whose role the index doesn't hold
    /// ([`SettledIndex::unroled`]), by position.
    late_roles: HashMap<usize, &'a str>,
}

impl HistoryView<'_> {
    /// How many entries the history holds.
    pub fn len(&self) -> usize {
        self.settled.len() + self.segment.len() + usize::from(self.reply.is_some())
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// How many of the entries are settled: never renamed nor moved by any later read.
    pub fn settled_len(&self) -> usize {
        self.settled.len()
    }

    fn at(&self, at: usize) -> &Settled {
        match at.checked_sub(self.settled.len()) {
            None => &self.settled[at],
            Some(after) if after == self.segment.len() => self.reply.as_ref().unwrap(),
            Some(after) => &self.segment[after],
        }
    }

    /// The id of the entry at position `at`.
    pub fn mid(&self, at: usize) -> &str {
        &self.at(at).mid
    }

    /// The hash id of the entry at position `at` ([`EntryRef::hash_mid`]).
    pub fn hash_mid(&self, at: usize) -> &str {
        &self.at(at).hash_mid
    }

    fn hash(&self, at: usize) -> &Hash {
        &self.at(at).hash
    }

    /// The content hash of the entry at position `at`'s message, as
    /// [`EntryRef::body_hash`] writes it.
    pub fn body_hash(&self, at: usize) -> String {
        hex(self.hash(at))
    }

    fn role(&self, at: usize) -> &str {
        match at.checked_sub(self.settled.len()) {
            None => match self.journal.settled_index.roles[at] {
                Some(role) => role.as_str(),
                None => self.late_roles[&at],
            },
            Some(_) => &self.journal.messages[self.hash(at)].role,
        }
    }

    /// The entry at position `at`.
    pub fn entry(&self, at: usize) -> EntryRef {
        let Settled {
            hash,
            mid,
            hash_mid,
        } = self.at(at);
        let role = self.role(at);
        let journal = self.journal;
        if role == "assistant"
            && (journal.unlinked_blobs.contains(hash)
                || journal
                    .assistant_ids
                    .get(hash)
                    .is_some_and(|ids| ids.len() > 1))
            && !journal.assistant_rows.contains_key(mid)
            && journal
                .logged_unlinked
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .insert((*hash, at))
        {
            tracing::warn!(target: "claude_code", session = ?journal.path.file_stem(), slot = at + 1, "assistant blob has no unique provider identity");
        }
        EntryRef {
            mid: mid.clone(),
            role: role.to_owned(),
            body_hash: hex(hash),
            hash_mid: hash_mid.clone(),
        }
    }

    /// The position of the first entry named `mid`.
    pub fn position_of_mid(&self, mid: &str) -> Option<usize> {
        if let Some(&at) = self.journal.settled_index.at.get(mid) {
            return Some(at);
        }
        #[cfg(test)]
        if let std::borrow::Cow::Owned(entries) = &self.segment {
            return entries
                .iter()
                .position(|entry| entry.mid == mid)
                .map(|at| self.settled.len() + at);
        }
        self.journal
            .open_index
            .by_mid
            .get(mid)
            .map(|positions| self.settled.len() + positions[0])
            .or_else(|| {
                self.reply
                    .as_ref()
                    .filter(|reply| reply.mid == mid)
                    .map(|_| self.settled.len() + self.segment.len())
            })
    }

    /// The position of the first entry named by each of `mids` that the history holds,
    /// ascending, without scanning either stretch of the history.
    fn positions_of_mids(&self, mids: &std::collections::HashSet<&str>) -> Vec<usize> {
        let mut positions: Vec<usize> = mids
            .iter()
            .filter_map(|mid| self.position_of_mid(mid))
            .collect();
        positions.sort_unstable();
        positions
    }

    /// Where `wanted`, a request's message hashes in order ([`message_hash`]), lines up
    /// with the history: the position of its first message there and how many of its
    /// messages follow from there. The most that line up count; of as many, the latest
    /// place. Only the places holding its first message are tried.
    fn align(&self, wanted: &[String]) -> (usize, usize) {
        let len = self.len();
        // A hash is matched as the text an entry's body hash is written in: one that
        // isn't 64 lowercase hex digits matches no entry.
        let wanted: Vec<Option<Hash>> = wanted
            .iter()
            .map(|sent| {
                let digits = sent
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte));
                // The gateway names Claude Code's raw request hashes. Use the original
                // hash when the journal recorded an alias for a resume continuation.
                unhex(sent).filter(|_| digits).map(|hash| {
                    self.journal
                        .restart_continuations
                        .as_ref()
                        .map_or(hash, |aliases| aliases.original(hash))
                })
            })
            .collect();
        let Some(Some(first)) = wanted.first() else {
            return (len, 0);
        };
        #[cfg(test)]
        let unindexed: Vec<_> = match &self.segment {
            std::borrow::Cow::Owned(entries) => entries
                .iter()
                .enumerate()
                .filter_map(|(at, entry)| (entry.hash == *first).then_some(at))
                .collect(),
            std::borrow::Cow::Borrowed(_) => Vec::new(),
        };
        let settled = self
            .journal
            .settled_index
            .positions
            .get(first)
            .map_or(&[][..], Vec::as_slice);
        let segment = self
            .journal
            .open_index
            .positions
            .get(first)
            .map_or(&[][..], Vec::as_slice);
        #[cfg(test)]
        let segment = if matches!(self.segment, std::borrow::Cow::Owned(_)) {
            &unindexed
        } else {
            segment
        };
        let reply = self
            .reply
            .as_ref()
            .filter(|reply| reply.hash == *first)
            .map(|_| len - 1);

        let matches = |start, at: usize| {
            #[cfg(test)]
            self.journal.work.compared();
            wanted[at].as_ref() == Some(self.hash(start + at))
        };
        // A complete match at the newest possible position wins immediately. The indexes
        // avoid retrying from occurrences that are too close to the end to match fully.
        let segment_start = self.settled.len();
        if let Some(last) = len.checked_sub(wanted.len()) {
            let latest = |positions: &[usize], offset| {
                let limit = last.checked_sub(offset)?;
                let end = positions.partition_point(|&at| at <= limit);
                end.checked_sub(1).map(|i| positions[i] + offset)
            };
            if let Some(start) = reply
                .filter(|&at| at <= last)
                .or_else(|| latest(segment, segment_start))
                .or_else(|| latest(settled, 0))
            {
                if (1..wanted.len()).all(|at| matches(start, at)) {
                    return (start, wanted.len());
                }
            }
        }

        let mut best = (len, 0);
        let mut overlap = (0, 0);
        let mut prefix = None;
        for start in settled
            .iter()
            .copied()
            .chain(segment.iter().map(|at| segment_start + at))
            .chain(reply)
        {
            let (left, right) = overlap;
            // History inside the rightmost matched range is already known to equal the
            // request's prefix. Use the request's Z table (prefix lengths at offsets) to
            // skip repeated comparisons there. Each further successful comparison advances
            // the range's right edge; each candidate can cause at most one failed comparison.
            let mut n = 1;
            if start < right {
                let lengths = prefix.get_or_insert_with(|| {
                    prefix_lengths(wanted.len(), |a, b| {
                        #[cfg(test)]
                        self.journal.work.compared();
                        wanted[a] == wanted[b]
                    })
                });
                n = lengths[start - left].min(right - start);
            }
            if start + n >= right {
                let max = wanted.len().min(len - start);
                while n < max && matches(start, n) {
                    n += 1;
                }
                overlap = (start, start + n);
            }
            if n >= best.1 {
                best = (start, n);
            }
        }
        best
    }
}

/// How much of a sequence's prefix occurs at each offset, computed in linear time by
/// reusing matches inside the rightmost known prefix range.
fn prefix_lengths(len: usize, equal: impl Fn(usize, usize) -> bool) -> Vec<usize> {
    let mut lengths = vec![0; len];
    let (mut left, mut right) = (0, 0);
    for at in 1..len {
        let mut n = if at < right {
            lengths[at - left].min(right - at)
        } else {
            0
        };
        if at + n >= right {
            while at + n < len && equal(n, at + n) {
                n += 1;
            }
            (left, right) = (at, at + n);
        }
        lengths[at] = n;
    }
    lengths
}

#[cfg(test)]
pub(crate) mod compaction_tests;
#[cfg(test)]
mod heap_sizes;
#[cfg(test)]
mod index_tests;
#[cfg(test)]
pub(crate) mod lockstep_tests;
#[cfg(test)]
mod reference;
#[cfg(test)]
mod tests;
fn tool_position_in(
    mid: &str,
    call: &str,
    body: &Value,
    refused: impl Fn(&str) -> Result<bool, JournalError>,
) -> Result<Option<crate::runner::host::ToolPosition>, JournalError> {
    use crate::runner::host::{ModelToolCall, ToolPosition};

    let mut position = ToolPosition::find(
        mid,
        call,
        as_blocks(&body["content"])
            .into_iter()
            .filter(|block| block["type"] == "tool_use")
            .map(|block| ModelToolCall {
                id: block["id"].as_str().unwrap_or_default().to_owned(),
                name: block["name"]
                    .as_str()
                    .and_then(super::tool_names::model_name)
                    .unwrap_or_default()
                    .to_owned(),
                arguments: block["input"].clone(),
                refused: false,
            })
            .collect(),
    );
    if let Some(position) = &mut position {
        for earlier in &mut position.earlier {
            earlier.refused = refused(&earlier.id)?;
        }
    }
    Ok(position)
}

#[test]
fn claude_code_provider_step_includes_only_eligible_siblings() {
    use crate::native_tools::step::tests::{arguments, assert_sibling_step, CALLS};
    use serde_json::json;

    let mid = "msg_claude";
    let mut content = vec![json!({"type":"text","text":"Checking"})];
    content.extend(CALLS.iter().map(|(id, name)| json!({"type":"tool_use","id":id,"name":super::tool_names::claude_name(name),"input":arguments(id)})));
    let position = tool_position_in(mid, "later", &json!({"content":content}), |id| {
        Ok(id == "refused")
    })
    .unwrap()
    .unwrap();
    assert!(position.earlier[2].refused);
    assert_sibling_step(position);
}

#[cfg(test)]
mod work_tests;
