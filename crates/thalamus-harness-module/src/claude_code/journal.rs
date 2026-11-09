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
pub mod host_parts;
pub mod image_note;

use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

type Hash = [u8; 32];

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
            reasoning_tokens: reading(
                self.usage["output_tokens_details"]["thinking_tokens"].as_u64(),
            ),
            ..self.facts.clone()
        }
    }
}

/// The journal of one session file, read incrementally.
pub struct Journal {
    path: PathBuf,
    /// The byte offset just after the last complete line read.
    read_to: u64,
    /// How many complete lines were read.
    lines: u64,
    messages: HashMap<Hash, Indexed>,
    /// Provider identities remain distinct even when their bodies are identical.
    assistant_ids: HashMap<Hash, Vec<String>>,
    assistant_bodies: HashMap<String, Hash>,
    assistant_rows: HashMap<String, Vec<Span>>,
    /// How many content blocks the rows of each answer the file holds, by provider message
    /// id: Claude Code writes an answer one row per block.
    assistant_blocks: HashMap<String, usize>,
    tool_messages: HashMap<String, std::collections::BTreeSet<String>>,
    latest_tool_message: HashMap<String, String>,
    tool_result_rows: HashMap<(String, String), Span>,
    visible_fingerprints: HashMap<String, Hash>,
    unlinked_blobs: std::collections::HashSet<Hash>,
    logged_unlinked: std::sync::Mutex<std::collections::HashSet<(Hash, usize)>>,
    requests: Vec<Request>,
    by_id: HashMap<String, usize>,
    run: Option<OpenRun>,
    priming: Priming,
    /// The line holding each delivered prompt: a `user` row by its uuid (the uuid the
    /// stdin line carried), or a `queued_command` attachment by the uuid it came from.
    deliveries: HashMap<String, u64>,
    /// The assistant run answering each request, by request id: its newest prefix.
    replies: HashMap<String, Hash>,
    reply_ids: HashMap<String, String>,
    /// Request ids that assistant rows name (`requestRef`) but no `api-request` entry has
    /// had yet, with when the reader first met each.
    unjournalled: HashMap<String, Instant>,
    /// The newest request's messages, by hash.
    latest: Result<Vec<Hash>, JournalError>,
    latest_mids: Vec<String>,
    /// The system texts of the newest prompt snapshot ([`PROMPT_SNAPSHOT`]), once the file
    /// holds one: `Some(None)` when its `systemPrompt` isn't a list of texts.
    snapshot: Option<Option<Vec<String>>>,
    /// The rule taking Claude Code's image notes out of every message read, on a session
    /// whose host-text rules say so ([`image_note`]).
    image_notes: Option<image_note::Notes>,
    /// The rule finding the session's image notes whether or not its reader takes them
    /// out, which [`Journal::host_blocks`] marks: `None` for a session file outside a
    /// private session folder, whose notes are never recognised.
    note_marks: Option<image_note::Notes>,
    /// The interrupt rows Claude Code wrote ([`host_parts::interrupt_row`]), by the byte
    /// offset of their line, with their host code.
    interrupt_rows: HashMap<u64, &'static str>,
    /// The user rows since the last answer row: the user messages Claude Code merges into
    /// one when it sends them, whatever request lines it wrote between them.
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
}

/// The `attachment` row type Claude Code records the system prompt it sends under, as
/// measured on 2.1.318: `{"attachment": {"type": "prompt_snapshot", "systemPrompt":
/// [<text>, ...], "tools": [...], ...}}`. Claude Code writes it when the session first
/// launches, and a `--resume` relaunch sends the texts the snapshot holds as its `system`
/// blocks, whatever that relaunch's `--system-prompt-file` says.
pub const PROMPT_SNAPSHOT: &str = "prompt_snapshot";

fn hex(hash: &Hash) -> String {
    hash.iter().map(|byte| format!("{byte:02x}")).collect()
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

/// Claude Code's content hash of `message`: SHA-256 over its canonical JSON without cache
/// markers, string content written as one text block.
pub fn message_hash(message: &Value) -> String {
    let mut message = message.clone();
    if let Some(content) = message.get("content").cloned() {
        message["content"] = Value::Array(as_blocks(&content));
    }
    hex(&Sha256::digest(canonical(&message, true).as_bytes()).into())
}

/// The id of the entry at position `at` of `path`: its hash, and for a repeat of an
/// identical earlier message, how many came before it.
fn mid_at(path: &[Hash], at: usize) -> String {
    let hash = &path[at];
    let repeats = path[..at].iter().filter(|other| *other == hash).count();
    if repeats == 0 {
        hex(hash)
    } else {
        format!("{}.{repeats}", hex(hash))
    }
}

/// The ids of every entry of `path`, in order.
fn mids_of(path: &[Hash]) -> Vec<String> {
    let mut seen: HashMap<&Hash, usize> = HashMap::new();
    path.iter()
        .map(|hash| {
            let repeats = seen.entry(hash).or_default();
            let mid = if *repeats == 0 {
                hex(hash)
            } else {
                format!("{}.{repeats}", hex(hash))
            };
            *repeats += 1;
            mid
        })
        .collect()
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
            note_marks,
            interrupt_rows: HashMap::new(),
            user_stretch: Vec::new(),
            stretch_at: None,
            marker_stretches: Vec::new(),
            ambiguous: Default::default(),
            path,
            read_to: 0,
            lines: 0,
            messages: HashMap::new(),
            assistant_ids: HashMap::new(),
            assistant_bodies: HashMap::new(),
            assistant_rows: HashMap::new(),
            assistant_blocks: HashMap::new(),
            tool_messages: HashMap::new(),
            tool_result_rows: HashMap::new(),
            latest_tool_message: HashMap::new(),
            visible_fingerprints: HashMap::new(),
            unlinked_blobs: Default::default(),
            logged_unlinked: Default::default(),
            requests: Vec::new(),
            by_id: HashMap::new(),
            run: None,
            priming: Priming::Off,
            deliveries: HashMap::new(),
            replies: HashMap::new(),
            reply_ids: HashMap::new(),
            unjournalled: HashMap::new(),
            latest: Ok(Vec::new()),
            latest_mids: Vec::new(),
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

    /// Read the lines appended since the last refresh. A line still being written (no
    /// newline yet) waits for the next refresh. Answers whether any line was read. A
    /// missing file is a session that hasn't written anything yet.
    pub fn refresh(&mut self) -> Result<bool, JournalError> {
        let mut file = match File::open(&self.path) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(JournalError::Unreadable(error.to_string())),
        };
        let size = file
            .metadata()
            .map_err(|error| JournalError::Unreadable(error.to_string()))?
            .len();
        if size < self.read_to {
            return Err(JournalError::Changed(format!(
                "the file is {size} bytes, shorter than the {} already read",
                self.read_to
            )));
        }
        if size == self.read_to {
            return Ok(false);
        }
        file.seek(SeekFrom::Start(self.read_to))
            .map_err(|error| JournalError::Unreadable(error.to_string()))?;
        let mut bytes = Vec::with_capacity((size - self.read_to) as usize);
        file.take(size - self.read_to)
            .read_to_end(&mut bytes)
            .map_err(|error| JournalError::Unreadable(error.to_string()))?;
        let complete = match bytes.iter().rposition(|byte| *byte == b'\n') {
            Some(at) => at + 1,
            None => return Ok(false),
        };
        let start = self.read_to;
        let mut at = 0usize;
        for line in bytes[..complete].split_inclusive(|byte| *byte == b'\n') {
            let span = Span {
                offset: start + at as u64,
                len: (line.len() - 1) as u32,
            };
            at += line.len();
            self.take_line(&line[..line.len() - 1], span);
            self.lines += 1;
        }
        self.read_to = start + complete as u64;
        Ok(true)
    }

    fn take_line(&mut self, bytes: &[u8], span: Span) {
        let line = self.lines;
        let Ok(entry) = serde_json::from_slice::<Value>(bytes) else {
            // Not a record this reader knows; it ends no run, as `reader.py` skips it.
            return;
        };
        match entry["type"].as_str() {
            Some("system") if entry["subtype"] == "compact_boundary" => {
                self.run = None;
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
                    if role == "assistant" {
                        let blocks = as_blocks(&entry["message"]["content"]);
                        let has_tool = blocks.iter().any(|block| block["type"] == "tool_use");
                        let mut ids: std::collections::BTreeSet<_> = blocks
                            .iter()
                            .filter(|block| block["type"] == "tool_use")
                            .filter_map(|block| block["id"].as_str())
                            .filter_map(|id| self.tool_messages.get(id))
                            .flatten()
                            .cloned()
                            .collect();
                        if !has_tool {
                            let fingerprint: Hash =
                                Sha256::digest(serde_json::to_vec(&blocks).expect("JSON blocks"))
                                    .into();
                            ids.extend(
                                self.visible_fingerprints
                                    .iter()
                                    .filter(|(_, hash)| **hash == fingerprint)
                                    .map(|(mid, _)| mid.clone()),
                            );
                        }
                        if ids.len() == 1 {
                            self.unlinked_blobs.remove(&hash);
                            self.name_assistant(hash, ids.into_iter().next().unwrap());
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
                        self.deliveries.entry(source.to_owned()).or_insert(line);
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
            Some(kind @ ("user" | "assistant")) => {
                if kind == "user" {
                    if let Some(uuid) = entry["uuid"].as_str() {
                        self.deliveries.entry(uuid.to_owned()).or_insert(line);
                    }
                }
                self.take_row(&entry, span);
            }
            _ => {}
        }
    }

    fn take_request(&mut self, entry: &Value, line: u64) {
        self.run = None;
        let Some(id) = entry["id"].as_str() else {
            return;
        };
        let previous_mids = std::mem::take(&mut self.latest_mids);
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
        let request = Request {
            id: id.to_owned(),
            base,
            keep,
            tail: tail.clone().unwrap_or_default(),
            line,
        };
        self.unjournalled.remove(id);
        let previous = self.requests.last().map(|last| last.id.clone());
        self.by_id.insert(request.id.clone(), self.requests.len());
        self.requests.push(request);
        let latest_index = self.requests.len() - 1;
        if tail.is_none() {
            self.latest = Err(JournalError::Unresolved(format!(
                "request {id} names a hash that isn't one"
            )));
            return;
        }
        // The usual case: the request extends the one before it.
        let request = &self.requests[latest_index];
        let extends = request.base.is_some() && request.base == previous;
        let extended = match (&self.latest, extends) {
            (Ok(path), true) if keep <= path.len() => {
                let mut next = path[..keep].to_vec();
                next.extend_from_slice(&request.tail);
                Some(next)
            }
            _ => None,
        };
        self.latest = match extended {
            Some(path) => Ok(path),
            None => self.path_of(latest_index),
        };
        if let Ok(path) = &self.latest {
            self.latest_mids = self.mids(path, self.reply_ids.get(id).map(String::as_str));
            // A copied prefix names the same entries, not merely equal bodies.
            // New response rows must not rename those already identified entries.
            if extends && keep <= previous_mids.len() && keep <= self.latest_mids.len() {
                self.latest_mids[..keep].clone_from_slice(&previous_mids[..keep]);
            }
        }
    }

    fn take_row(&mut self, entry: &Value, span: Span) {
        let message = &entry["message"];
        for block in as_blocks(&message["content"]) {
            if block["type"] == "tool_result" {
                if let Some(id) = block["tool_use_id"].as_str() {
                    if let Some(mid) = self.latest_tool_message.get(id) {
                        self.tool_result_rows
                            .insert((mid.clone(), id.to_owned()), span);
                    }
                }
            }
        }
        let (Some(role), false) = (message["role"].as_str(), message["content"].is_null()) else {
            self.run = None;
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
        // Interrupt rows, and the stretches of user rows holding a marker's text, are kept
        // so a read can tell which of a message's blocks Claude Code wrote
        // ([`Journal::host_blocks`]).
        if role == "user" {
            self.user_stretch.push(span);
            let interrupt = host_parts::interrupt_row(entry);
            if let Some(code) = interrupt {
                self.interrupt_rows.insert(span.offset, code);
            }
            if (interrupt.is_some() || host_parts::holds_marker(&message["content"]))
                && self.stretch_at.is_none()
            {
                self.stretch_at = Some(self.marker_stretches.len());
                self.marker_stretches.push(Vec::new());
            }
            if let Some(at) = self.stretch_at {
                self.marker_stretches[at].clone_from(&self.user_stretch);
            }
        } else {
            self.user_stretch.clear();
            self.stretch_at = None;
        }
        let run = self.run.as_mut().expect("a run was opened above");
        for block in as_blocks(&message["content"]) {
            if !matches!(
                block["type"].as_str(),
                Some("thinking" | "redacted_thinking")
            ) {
                if run.visible_blocks > 0 {
                    run.visible_hasher.update(b",");
                }
                run.visible_hasher.update(block.to_string().as_bytes());
                run.visible_blocks += 1;
            }
            if run.blocks > 0 {
                run.hasher.update(b",");
            }
            run.hasher.update(canonical(&block, true).as_bytes());
            run.blocks += 1;
        }
        run.rows.push(span);
        let mut finished = run.hasher.clone();
        finished.update(b"],\"role\":");
        finished.update(Value::String(run.role.clone()).to_string().as_bytes());
        finished.update(b"}");
        let hash: Hash = finished.finalize().into();
        if role == "user" && self.messages.contains_key(&hash) {
            self.ambiguous.insert(hash);
        }
        self.messages.entry(hash).or_insert(Indexed {
            role: role.to_owned(),
            source: Source::Rows(run.rows.clone()),
        });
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
                    self.visible_fingerprints
                        .insert(mid.clone(), visible.finalize().into());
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
                    self.name_assistant(hash, mid);
                }
            }
            if let Some(request) = entry["requestRef"].as_str() {
                self.replies.insert(request.to_owned(), hash);
                if !self.by_id.contains_key(request) {
                    self.unjournalled
                        .entry(request.to_owned())
                        .or_insert_with(Instant::now);
                }
            }
        }
    }

    fn name_assistant(&mut self, hash: Hash, mid: String) {
        let ids = self.assistant_ids.entry(hash).or_default();
        if !ids.contains(&mid) {
            ids.push(mid.clone());
        }
        self.assistant_bodies.insert(mid, hash);
    }

    fn mids(&self, path: &[Hash], exclude: Option<&str>) -> Vec<String> {
        let mut totals = HashMap::<Hash, usize>::new();
        for hash in path {
            *totals.entry(*hash).or_default() += 1;
        }
        let mut seen = HashMap::<Hash, usize>::new();
        let mut candidates = HashMap::<Hash, Vec<&String>>::new();
        path.iter()
            .zip(mids_of(path))
            .map(|(hash, fallback)| {
                let occurrence = seen.entry(*hash).or_default();
                let mid = if self.unlinked_blobs.contains(hash) {
                    fallback
                } else {
                    let ids = candidates.entry(*hash).or_insert_with(|| {
                        self.assistant_ids
                            .get(hash)
                            .map(|ids| {
                                ids.iter()
                                    .filter(|mid| Some(mid.as_str()) != exclude)
                                    .collect()
                            })
                            .unwrap_or_default()
                    });
                    if ids.len() > totals[hash] {
                        fallback
                    } else {
                        ids.get(*occurrence)
                            .map(|mid| (*mid).clone())
                            .unwrap_or(fallback)
                    }
                };
                *occurrence += 1;
                mid
            })
            .collect()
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
            Source::Blob(_) => None,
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
            path.extend_from_slice(&request.tail);
        }
        Ok(path)
    }

    /// How many model requests the journal holds.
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

    /// The provider message ids of the answers whose rows, as the file holds them, make
    /// up a message equal to `message` (by Claude Code's content hash, so cache markers
    /// aside): which answer an assistant message a request carries is, while the request
    /// sends it as it was written.
    pub fn answer_ids_of(&self, message: &Value) -> Vec<String> {
        unhex(&message_hash(message))
            .and_then(|hash| self.assistant_ids.get(&hash).cloned())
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
        let Some(span) = self
            .tool_result_rows
            .get(&(mid.to_owned(), tool_use.to_owned()))
        else {
            return Ok(None);
        };
        let row = Self::read_line(&mut self.open()?, *span)?;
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

    /// The calls whose results the file holds, as `(answer id, tool_use id)`, among the
    /// `tool_use` ids `ids`.
    pub fn results_among(&self, ids: &std::collections::BTreeSet<String>) -> Vec<(String, String)> {
        let mut found: Vec<(String, String)> = self
            .tool_result_rows
            .keys()
            .filter(|(_, id)| ids.contains(id))
            .cloned()
            .collect();
        found.sort();
        found
    }

    /// The session's entries: the newest request's messages, oldest first, and with
    /// `with_reply` the answer to that request when Claude Code has written it (a caller
    /// passes it once the turn that request belonged to has ended, so a reply still being
    /// written is never taken). Every message must be one the file holds.
    pub fn entries(&self, with_reply: bool) -> Result<Vec<EntryRef>, JournalError> {
        let mut path = self.latest.clone()?;
        if with_reply {
            if let Some(reply) = self
                .latest_request()
                .and_then(|request| self.replies.get(request))
            {
                path.push(*reply);
            }
        }
        let mut mids = self.latest_mids.clone();
        if mids.len() < path.len() {
            mids.push(mid_at(&path, path.len() - 1));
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
        path.iter()
            .zip(mids)
            .zip(mids_of(&path))
            .enumerate()
            .map(|(slot, ((hash, mid), hash_mid))| {
                let indexed = self.messages.get(hash).ok_or_else(|| {
                    JournalError::Unresolved(format!("message {} isn't in the file", hex(hash)))
                })?;
                if indexed.role == "assistant" && (self.unlinked_blobs.contains(hash) || self.assistant_ids.get(hash).is_some_and(|ids| ids.len() > 1)) && !self.assistant_rows.contains_key(&mid)
                    && self.logged_unlinked.lock().unwrap_or_else(|poison| poison.into_inner()).insert((*hash, slot)) {
                    tracing::warn!(target: "claude_code", session = ?self.path.file_stem(), slot = slot + 1, "assistant blob has no unique provider identity");
                }
                Ok(EntryRef {
                    mid,
                    role: indexed.role.clone(),
                    body_hash: hex(hash),
                    hash_mid,
                })
            })
            .collect()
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
        let Some(&line) = self.deliveries.get(uuid) else {
            return Ok(None);
        };
        let Some(index) = self.requests.iter().position(|request| request.line > line) else {
            return Ok(None);
        };
        let path = self.path_of(index)?;
        let first_new = self.requests[index].keep.min(path.len());
        let mut file = self.open()?;
        if text.is_empty() {
            if media.is_empty() {
                return Ok(None);
            }
            for at in first_new..path.len() {
                let message = self.read_message(&mut file, &path[at])?;
                if message["role"] == "user" && carries_media(&message, media) {
                    return Ok(Some(mid_at(&path, at)));
                }
            }
            return Ok(None);
        }
        for at in (first_new..path.len()).rev() {
            let message = self.read_message(&mut file, &path[at])?;
            if message_text(&message).contains(text) {
                return Ok(Some(mid_at(&path, at)));
            }
        }
        Ok(None)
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
        let line = Self::read_line(&mut self.open()?, *last)?;
        let message = &line["message"];
        if message["role"] != "assistant" {
            return Err(JournalError::Changed(format!(
                "the line at byte {} no longer holds an answer",
                last.offset
            )));
        }
        Ok(Some(Response {
            model: message["model"].as_str().unwrap_or_default().to_owned(),
            usage: message["usage"].clone(),
            facts: self.row_facts(mid, spans)?,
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
            Some(spans) => self.row_facts(mid, spans),
            None => Ok(crate::bridge::shim_v4::StepFacts {
                mid: mid.into(),
                ..Default::default()
            }),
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
                if let Some(span) = self
                    .tool_result_rows
                    .get(&(mid.to_owned(), call.call_id.clone()))
                {
                    let result = self.row_facts("", &[*span])?;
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
            let row = Self::read_line(&mut file, *span)?;
            let message = &row["message"];
            let at = row["timestamp"]
                .as_str()
                .and_then(|stamp| async_nats::datetime::parse_rfc3339(stamp).ok())
                .and_then(|time| u64::try_from(time.unix_timestamp_nanos() / 1_000_000).ok());
            if message["role"] == "assistant" {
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
        File::open(&self.path).map_err(|error| JournalError::Unreadable(error.to_string()))
    }

    fn read_line(file: &mut File, span: Span) -> Result<Value, JournalError> {
        file.seek(SeekFrom::Start(span.offset))
            .map_err(|error| JournalError::Unreadable(error.to_string()))?;
        let mut bytes = vec![0; span.len as usize];
        file.read_exact(&mut bytes)
            .map_err(|error| JournalError::Unreadable(error.to_string()))?;
        serde_json::from_slice(&bytes).map_err(|_| {
            JournalError::Changed(format!("the line at byte {} no longer parses", span.offset))
        })
    }

    /// The message `hash` names, read from the file, as Claude Code sends it with its
    /// content as a block list, and with a person's text as it was sent: the mark the host
    /// put in front of a prompt Claude Code would take for a command is taken off
    /// ([`super::stream::prompt_text::restore_message`]) once the message is known to be the
    /// one Claude Code hashed. On a session that takes out Claude Code's image notes, they
    /// are taken out then too ([`image_note`]), as the gateway takes them out of the model's
    /// requests.
    fn read_message(&self, file: &mut File, hash: &Hash) -> Result<Value, JournalError> {
        let (mut message, _) = self.read_raw(file, hash, false)?;
        super::stream::prompt_text::restore_message(&mut message);
        if let Some(notes) = &self.image_notes {
            notes.strip_message(&mut message);
        }
        Ok(message)
    }

    /// The message `hash` names as the file holds it, its content as a block list, before
    /// any reader rule, checked against its hash. With `traced`, also the interrupt code of
    /// the row each block came from ([`host_parts::interrupt_row`]): `None` for a block of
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
                let line = Self::read_line(file, *span)?;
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
                    let line = Self::read_line(file, *span)?;
                    let row = as_blocks(&line["message"]["content"]);
                    if traced {
                        let code = self.interrupt_rows.get(&span.offset).copied();
                        origins.extend(std::iter::repeat_n(code, row.len()));
                    }
                    blocks.extend(row);
                }
                json!({"role": indexed.role, "content": blocks})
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
        let mut traced: Option<Vec<Option<&'static str>>> = None;
        for stretch in &self.marker_stretches {
            let mut rows = Vec::with_capacity(stretch.len());
            for span in stretch {
                let line = Self::read_line(file, *span)?;
                rows.push((
                    self.interrupt_rows.get(&span.offset).copied(),
                    as_blocks(&line["message"]["content"]),
                ));
            }
            for start in 0..rows.len() {
                for end in start + 1..=rows.len() {
                    let merged = host_parts::merged(rows[start..end].to_vec());
                    let (origins, content): (Vec<_>, Vec<_>) = merged.into_iter().unzip();
                    if message_hash(&json!({"role": "user", "content": content})) != hex(hash) {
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
        let (mut message, origins) = self.read_raw(&mut self.open()?, &hash, traced)?;
        super::stream::prompt_text::restore_message(&mut message);
        let blocks = message["content"].as_array().map_or(&[][..], Vec::as_slice);
        Ok(host_parts::host_blocks(
            blocks,
            &origins,
            self.note_marks.as_ref(),
            self.image_notes.is_some(),
        ))
    }
}

#[cfg(test)]
mod tests;
