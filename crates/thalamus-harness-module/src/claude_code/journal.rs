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
}

/// What Claude Code recorded about a model response beside the answer it wrote: the model
/// that answered and the provider's `usage` object as it came (`input_tokens`,
/// `output_tokens`, `cache_read_input_tokens`, `cache_creation_input_tokens`, ...).
#[derive(Clone, Debug, PartialEq)]
pub struct Response {
    pub model: String,
    pub usage: Value,
}

/// The journal of one session file, read incrementally.
pub struct Journal {
    path: PathBuf,
    /// The byte offset just after the last complete line read.
    read_to: u64,
    /// How many complete lines were read.
    lines: u64,
    messages: HashMap<Hash, Indexed>,
    requests: Vec<Request>,
    by_id: HashMap<String, usize>,
    run: Option<OpenRun>,
    priming: Priming,
    /// The line holding each delivered prompt: a `user` row by its uuid (the uuid the
    /// stdin line carried), or a `queued_command` attachment by the uuid it came from.
    deliveries: HashMap<String, u64>,
    /// The assistant run answering each request, by request id: its newest prefix.
    replies: HashMap<String, Hash>,
    /// Request ids that assistant rows name (`requestRef`) but no `api-request` entry has
    /// had yet, with when the reader first met each.
    unjournalled: HashMap<String, Instant>,
    /// The newest request's messages, by hash.
    latest: Result<Vec<Hash>, JournalError>,
}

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
    /// A reader of the session file at `path`, which need not exist yet.
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            read_to: 0,
            lines: 0,
            messages: HashMap::new(),
            requests: Vec::new(),
            by_id: HashMap::new(),
            run: None,
            priming: Priming::Off,
            deliveries: HashMap::new(),
            replies: HashMap::new(),
            unjournalled: HashMap::new(),
            latest: Ok(Vec::new()),
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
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
            }
            Some("api-request-blob") => {
                if let Some(hash) = entry["hash"].as_str().and_then(unhex) {
                    let role = entry["message"]["role"].as_str().unwrap_or_default();
                    self.messages.entry(hash).or_insert(Indexed {
                        role: role.to_owned(),
                        source: Source::Blob(span),
                    });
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
    }

    fn take_row(&mut self, entry: &Value, span: Span) {
        let message = &entry["message"];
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
            });
        }
        let run = self.run.as_mut().expect("a run was opened above");
        for block in as_blocks(&message["content"]) {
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
        self.messages.entry(hash).or_insert(Indexed {
            role: role.to_owned(),
            source: Source::Rows(run.rows.clone()),
        });
        if role == "assistant" {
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
        let mids = mids_of(&path);
        path.iter()
            .zip(mids)
            .map(|(hash, mid)| {
                let indexed = self.messages.get(hash).ok_or_else(|| {
                    JournalError::Unresolved(format!("message {} isn't in the file", hex(hash)))
                })?;
                Ok(EntryRef {
                    mid,
                    role: indexed.role.clone(),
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
            let Some(hash) = hash_of_mid(mid) else {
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

    /// The entry the prompt delivered under `uuid` with `text` landed in: the message of
    /// the first request journalled after the prompt's row that carries the text, newest
    /// first. `None` while no request has carried it yet.
    pub fn landing(&self, uuid: &str, text: &str) -> Result<Option<String>, JournalError> {
        let Some(&line) = self.deliveries.get(uuid) else {
            return Ok(None);
        };
        let Some(index) = self.requests.iter().position(|request| request.line > line) else {
            return Ok(None);
        };
        let path = self.path_of(index)?;
        let first_new = self.requests[index].keep.min(path.len());
        let mut file = self.open()?;
        for at in (first_new..path.len()).rev() {
            let message = self.read_message(&mut file, &path[at])?;
            if !text.is_empty() && message_text(&message).contains(text) {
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
        let Some(indexed) = hash_of_mid(mid).and_then(|hash| self.messages.get(&hash)) else {
            return Ok(None);
        };
        let ("assistant", Source::Rows(spans)) = (indexed.role.as_str(), &indexed.source) else {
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
        }))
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
    /// content as a block list.
    fn read_message(&self, file: &mut File, hash: &Hash) -> Result<Value, JournalError> {
        let indexed = self.messages.get(hash).ok_or_else(|| {
            JournalError::Unresolved(format!("message {} isn't in the file", hex(hash)))
        })?;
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
                    blocks.extend(as_blocks(&line["message"]["content"]));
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
        Ok(message)
    }
}

#[cfg(test)]
mod tests;
