//! A moved chat as Pi's own session file: version 3 of the journal that Pi 1.11 writes, one
//! JSON line for the session and one for each entry, every entry naming the one before it.
//!
//! The source's messages arrive as [`mapping::Row`]s, whatever harness or package they come
//! from. Pi keeps each tool result as a message of its own, so one row can become several
//! entries: its results first, in the order the source has them, then the rest of it.
//!
//! Pi loads what stands after the newest compaction entry on its path, and of what stands
//! before it only the entries from `firstKeptEntryId` on. The move's marker is such an entry
//! right after the cut that keeps nothing before it, so Pi loads exactly what follows the cut.
//!
//! A journal is only written for a move that leaves its closed messages in sealed files.

use super::{
    mapping::{self, Role, Row, Source},
    move_hosts::MoveHosts,
    result_cuts::{MappedCut, SourceCuts},
    sealed_list::Share,
    spool::Spool,
    transcript::{Finished, MoveList, Position, Settled},
};
use crate::runner::{compaction::MARKER_TEXT, provider_names::fleet_provider};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet},
    io::{self, Write},
};

/// The member of a compaction entry's `details` that names the runner's marker. Pi's
/// extension writes the same member into the markers the runner asks it for.
pub const MARKER_DETAIL: &str = "thalamus_marker";

/// The names a reply gets whose source doesn't say which model wrote it. No provider has
/// them: Pi sends a reply's reasoning only to the model the reply names.
const UNKNOWN_PROVIDER: &str = "thalamus-unknown";
const UNKNOWN_MODEL: &str = "unknown";
/// The provider whose signed reasoning is carried.
const ANTHROPIC: &str = "anthropic";
/// What Pi itself stores as the words of reasoning that the provider hid.
pub(super) const REDACTED: &str = "[Reasoning redacted]";
/// The most one line may hold. Pi's file has no limit of its own; the runner reads no more
/// than this at once.
const ROW_LIMIT: usize = super::SOURCE_PAGE_BYTES;

/// What the journal's session line and its marker say, and what the new chat runs on.
pub struct Session<'a> {
    /// The source session, which gives the new entries their ids.
    pub source_ref: &'a str,
    /// The new session's id in Pi.
    pub native: String,
    /// The name of the new session's route.
    pub name: String,
    /// The folder Pi runs in, as Pi resolves it: Pi compares the two when it opens the file.
    pub folder: String,
    pub created: u64,
    /// The provider of the model the chat goes on with.
    pub provider: &'a str,
}

pub struct Transcript<'a, W> {
    out: W,
    hosts: &'a dyn MoveHosts,
    session: Session<'a>,
    list: MoveList,
    /// Set for an OpenCode 2 source.
    mapping: Option<mapping::Mapping>,
    /// The entries written so far. Where the marker stands between them is known only once
    /// the last one is in.
    held: Vec<Held>,
    ids: HashSet<String>,
    /// The calls of the newest reply that no result has answered yet.
    open: Vec<Call>,
    /// The newest entry that names a numbered source entry.
    carrier: Option<u64>,
}

struct Held {
    source: Option<Source>,
    role: Role,
    has_tools: bool,
    row: Value,
    time_ms: u64,
    shares: Vec<Share>,
}

struct Call {
    id: String,
    name: String,
    /// The entry of its reply, by its place in `held`.
    at: usize,
}

/// A message of the journal before it has an id.
struct Message {
    role: Role,
    has_tools: bool,
    body: Value,
    shares: Vec<Share>,
}

impl<'a, W: Write> Transcript<'a, W> {
    pub fn new(
        out: W,
        session: Session<'a>,
        list: MoveList,
        opencode_source: bool,
        hosts: &'a dyn MoveHosts,
    ) -> Self {
        Self {
            out,
            hosts,
            session,
            list,
            mapping: opencode_source.then(|| mapping::Mapping::new(ROW_LIMIT).apart()),
            held: Vec::new(),
            ids: HashSet::new(),
            open: Vec::new(),
            carrier: None,
        }
    }

    /// What a move after a border collects for its list.
    pub(super) fn detail(&mut self) -> Option<&mut super::sealed_list::Detail> {
        self.list.detail.as_deref_mut()
    }

    pub fn spool(&self) -> &Spool {
        &self.list.messages
    }

    /// Take a row of an OpenCode 2 or Claude Code source.
    pub fn push(
        &mut self,
        source: Source,
        body: Option<&Value>,
        rides: crate::runner::request_rides::ResultRides,
        cuts: &SourceCuts,
    ) -> io::Result<()> {
        let rows = match (self.mapping.as_mut(), body) {
            (Some(mapping), Some(body)) => mapping
                .push_counted(source, body, rides, cuts, &self.list.messages)
                .map_err(io::Error::other)?,
            _ => {
                let mut row = mapping::claude_row(source, body);
                count_results(&mut row, cuts)?;
                vec![row]
            }
        };
        rows.into_iter().try_for_each(|row| self.row(row))
    }

    pub fn row(&mut self, row: Row) -> io::Result<()> {
        match row {
            Row::FlushDeferred => self.list.messages.flush_deferred(self.carrier),
            Row::NoEntry { source, merged } => {
                let merged_into = match (merged, self.carrier) {
                    (false, _) => None,
                    (true, Some(carrier)) => Some(carrier),
                    (true, None) => {
                        return Err(io::Error::other(
                            "the merged source row has no carrying entry",
                        ))
                    }
                };
                self.list.missing(source, merged_into)
            }
            Row::Entry(entry) => self.entry(entry),
        }
    }

    fn entry(&mut self, mut entry: mapping::Entry) -> io::Result<()> {
        let messages = match entry.role {
            Role::Assistant => self.reply(&entry)?.into_iter().collect(),
            Role::User => self.answers_and_prompt(&entry)?,
        };
        if messages.is_empty() {
            return match entry.source {
                Some(source) => self.list.missing(source, None),
                None => Ok(()),
            };
        }
        // The message itself stands for its source entry and has its marks. Only an entry
        // without words of its own is named by its first result.
        let named = messages
            .iter()
            .position(|message| !message.has_tools || message.role == Role::Assistant)
            .unwrap_or(0);
        for (at, message) in messages.into_iter().enumerate() {
            let own = if at == named {
                entry.source.take()
            } else {
                None
            };
            self.write(own, message, entry.time_ms)?;
        }
        Ok(())
    }

    /// The reply `entry` as Pi stores one, `None` when nothing of it is carried.
    fn reply(&mut self, entry: &mapping::Entry) -> io::Result<Option<Message>> {
        self.open.clear();
        let signed = self.carries_reasoning(entry);
        let at = self.held.len();
        let mut content = Vec::new();
        let mut ids = vec![None; entry.blocks.len()];
        for (index, block) in entry.blocks.iter().enumerate() {
            let position = content.len().to_string();
            match block["type"].as_str() {
                Some("text") => {
                    if let Some(text) = text(&block["text"]) {
                        ids[index] = Some(position);
                        content.push(text);
                    }
                }
                Some("thinking" | "redacted_thinking") if signed => {
                    if let Some(reasoning) = reasoning(block) {
                        ids[index] = Some(position);
                        content.push(reasoning);
                    }
                }
                Some("tool_use") => {
                    let id = required(&block["id"], "a tool call has no id")?;
                    let name = required(&block["name"], "a tool call has no name")?;
                    let name = self.hosts.claude_model_tool_name(name).unwrap_or(name);
                    let arguments = Some(&block["input"])
                        .filter(|input| input.is_object())
                        .cloned()
                        .unwrap_or_else(|| json!({}));
                    ids[index] = Some(id.to_owned());
                    content.push(json!({"type": "toolCall", "id": id, "name": name,
                        "arguments": arguments}));
                    self.open.push(Call {
                        id: id.to_owned(),
                        name: name.to_owned(),
                        at,
                    });
                }
                _ => {}
            }
        }
        if content.is_empty() {
            return Ok(None);
        }
        let (provider, model) = writer(entry).unwrap_or((UNKNOWN_PROVIDER, UNKNOWN_MODEL));
        let has_tools = !self.open.is_empty();
        Ok(Some(Message {
            role: Role::Assistant,
            has_tools,
            body: json!({
                "role": "assistant", "content": content,
                "api": api(provider), "provider": provider, "model": model,
                // Pi gives a call no key of the runner's unless its reply stopped for it, and
                // leaves an aborted reply out of every request.
                "stopReason": if has_tools { "toolUse" } else { "stop" },
                // The source billed the reply. Pi stores a count of nothing the same way.
                "usage": {
                    "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 0,
                    "cost": {"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0},
                },
                "timestamp": entry.time_ms,
            }),
            shares: entry.from.iter().map(|from| from.share(&ids)).collect(),
        }))
    }

    /// Whether the reasoning of `entry` goes along: only a signature Anthropic made, and only
    /// to a model of Anthropic's. Its words never go without the signature, and never as text.
    fn carries_reasoning(&self, entry: &mapping::Entry) -> bool {
        self.session.provider == ANTHROPIC
            && writer(entry).is_some_and(|(provider, _)| fleet_provider(provider) == ANTHROPIC)
    }

    /// A user entry as Pi stores it: each result it holds as a message of its own, then its
    /// words and pictures as one. A call that never got a result gets none here either: Pi
    /// itself answers it in every request.
    fn answers_and_prompt(&mut self, entry: &mapping::Entry) -> io::Result<Vec<Message>> {
        let mut messages = Vec::new();
        let mut content = Vec::new();
        let mut ids = vec![None; entry.blocks.len()];
        for (index, block) in entry.blocks.iter().enumerate() {
            match block["type"].as_str() {
                Some("tool_result") => {
                    let id = required(&block["tool_use_id"], "a tool result has no call id")?;
                    let Some(open) = self.open.iter().position(|call| call.id == id) else {
                        // Pi would send a result without its call, and a provider refuses
                        // that. Its words stay, as part of the prompt.
                        content.extend(unmatched(block));
                        continue;
                    };
                    let call = self.open.remove(open);
                    let cut = entry.cuts.iter().find(|cut| cut.block == index);
                    messages.push(self.answer(entry, index, &call, cut)?);
                }
                Some("text" | "image" | "document") => {
                    if let Some(block) = shown(block) {
                        ids[index] = Some(content.len().to_string());
                        content.push(block);
                    }
                }
                _ => {}
            }
        }
        if !content.is_empty() {
            // Pi takes no result for a call any more once a prompt follows it.
            self.open.clear();
            messages.push(Message {
                role: Role::User,
                has_tools: false,
                body: json!({"role": "user", "content": content, "timestamp": entry.time_ms}),
                shares: shares(entry, |block| ids[block].is_some(), &ids),
            });
        }
        Ok(messages)
    }

    /// The result in block `index` of `entry`, which answers `call`.
    fn answer(
        &mut self,
        entry: &mapping::Entry,
        index: usize,
        call: &Call,
        cut: Option<&MappedCut>,
    ) -> io::Result<Message> {
        let block = &entry.blocks[index];
        let mut content = Vec::new();
        // The pictures of the result, by their place in the mapped one and in Pi's.
        let mut pictures = Vec::new();
        match &block["content"] {
            Value::Array(blocks) => {
                for (at, block) in blocks.iter().enumerate() {
                    let Some(shown) = shown(block) else { continue };
                    if shown["type"] == "image" {
                        pictures.push((at.to_string(), content.len().to_string()));
                    }
                    content.push(shown);
                }
            }
            words => content.extend(text(words)),
        }
        let reply = &mut self.held[call.at];
        if let Some(cut) = cut {
            // Pi shows a result's counts by the key of its call alone.
            let mid = reply.row["id"].as_str().unwrap_or_default();
            self.list
                .messages
                .record_cut(&format!("{mid}/{}", call.id), None, cut.cut)?;
        }
        if let Some(carried) = reply
            .shares
            .iter_mut()
            .flat_map(|share| &mut share.parts)
            .find(|carried| carried.to == call.id)
        {
            // A source whose results are messages of their own names a picture by its place in
            // the result. The others have said which of the call's pictures stands where.
            carried.attachments = if carried.attachments.is_empty() {
                pictures
            } else {
                let places: HashMap<_, _> = pictures.into_iter().collect();
                std::mem::take(&mut carried.attachments)
                    .into_iter()
                    .filter_map(|(id, at)| Some((id, places.get(&at)?.clone())))
                    .collect()
            };
        }
        Ok(Message {
            role: Role::User,
            has_tools: true,
            body: json!({"role": "toolResult", "toolCallId": call.id, "toolName": call.name,
                "content": content, "isError": block["is_error"] == true,
                "timestamp": entry.time_ms}),
            shares: shares(
                entry,
                |block| block == index,
                &vec![None; entry.blocks.len()],
            ),
        })
    }

    fn write(&mut self, source: Option<Source>, message: Message, time_ms: u64) -> io::Result<()> {
        let id = self.fresh_id()?;
        // Pi's extension takes an entry's parent for the older one of the two.
        let time_ms = self
            .held
            .last()
            .map_or(time_ms, |before| before.time_ms.max(time_ms));
        let ordinal = self.list.next();
        self.list.entry(source.as_ref(), id.clone())?;
        if source
            .as_ref()
            .is_some_and(|source| source.ordinal.is_some())
        {
            self.carrier = Some(ordinal);
        }
        self.held.push(Held {
            source,
            role: message.role,
            has_tools: message.has_tools,
            row: json!({"type": "message", "id": id, "parentId": null,
                "timestamp": timestamp(time_ms), "message": message.body}),
            time_ms,
            shares: message.shares,
        });
        Ok(())
    }

    /// An id no message of the chat has. Pi numbers its entries with eight random digits and
    /// makes sure only that its own file has none twice. A chat's closed messages aren't in
    /// this file, so the moved entries take the longer form that Pi falls back to. They follow
    /// from the source, so that a preview names the same ones.
    fn fresh_id(&mut self) -> io::Result<String> {
        for attempt in 0_u64.. {
            let mut hash = Sha256::new();
            hash.update(self.session.source_ref);
            for part in [self.list.next(), attempt] {
                hash.update(b"\0");
                hash.update(part.to_be_bytes());
            }
            let mut bytes = [0; 16];
            bytes.copy_from_slice(&hash.finalize()[..16]);
            let id = uuid::Builder::from_random_bytes(bytes)
                .into_uuid()
                .to_string();
            if !self.list.is_closed(&id)? && self.ids.insert(id.clone()) {
                return Ok(id);
            }
        }
        unreachable!("a counter of 64 bits ran out")
    }

    pub fn finish(mut self, _numbers: super::Numbers) -> io::Result<Finished> {
        // The mapper holds results and a prompt until another message starts.
        if let Some(mut mapping) = self.mapping.take() {
            for row in mapping.finish() {
                self.row(row)?;
            }
        }
        for held in &mut self.held {
            let shares = std::mem::take(&mut held.shares);
            let row = &held.row;
            self.list.row(|| (row.clone(), shares));
        }
        let placed = self.list.place()?;
        let mut held = std::mem::take(&mut self.held);
        let session = &self.session;
        line(
            &mut self.out,
            &json!({"type": "session", "version": 3, "id": session.native,
                "timestamp": timestamp(session.created), "cwd": session.folder}),
        )?;
        let mut cut = None;
        let mut after_border = None;
        if let Some((placed, through)) = placed {
            let mut parent = Value::Null;
            let mut marker = None;
            for (at, held) in held.iter_mut().enumerate() {
                held.row["parentId"] =
                    std::mem::replace(&mut parent, json!(held.row["id"].as_str()));
                line(&mut self.out, &held.row)?;
                let Some(through) = through.as_ref().filter(|_| placed.marker == Some(at)) else {
                    continue;
                };
                let row = self.marker(through, placed.checkpoint, held.time_ms);
                parent = row["id"].clone();
                marker = row["details"][MARKER_DETAIL].as_str().map(str::to_owned);
                line(&mut self.out, &row)?;
            }
            cut = through;
            after_border = Some(Settled {
                marker,
                checkpoint: placed.checkpoint,
                numbers: placed.numbers,
                high: placed.high,
            });
        }
        self.out.flush()?;
        self.list
            .messages
            .finish(self.list.tag_floor, &self.list.newest)?;
        let (tail_source, tail_role, tail_has_tools) = match held.pop() {
            Some(newest) => (newest.source, Some(newest.role), newest.has_tools),
            None => (None, None, false),
        };
        Ok(Finished {
            after_border,
            list: self.list,
            cut,
            tail_source,
            tail_role,
            tail_has_tools,
        })
    }

    /// Pi's compaction entry after entry `through`, as the extension has Pi append one when the
    /// runner asks for a marker. Pi names the entry itself where it keeps nothing before it.
    fn marker(&self, through: &Position, checkpoint: u64, time_ms: u64) -> Value {
        let id = format!("{}-marker", self.session.native);
        json!({
            "type": "compaction", "id": id, "parentId": through.mid,
            "timestamp": timestamp(time_ms),
            "summary": MARKER_TEXT, "firstKeptEntryId": id, "tokensBefore": 0,
            "details": {
                "cortexkit_checkpoint": {
                    "checkpoint": checkpoint, "through": through.mid, "session": self.session.name,
                },
                MARKER_DETAIL: id,
            },
            "fromHook": true,
        })
    }
}

/// Give each result of a Claude Code row the counts its intake bound to the result's part,
/// which is its position. Counts bound to anything else refuse the move.
fn count_results(row: &mut Row, cuts: &SourceCuts) -> io::Result<()> {
    if cuts.is_empty() {
        return Ok(());
    }
    let unmatched = || {
        io::Error::other("the source's recorded cut counts don't match a result the move carries")
    };
    let Row::Entry(entry) = row else {
        return Err(unmatched());
    };
    for (part, bound) in cuts {
        let block: usize = part.parse().map_err(|_| unmatched())?;
        let call = entry
            .blocks
            .get(block)
            .filter(|block| block["type"] == "tool_result")
            .and_then(|block| block["tool_use_id"].as_str())
            .filter(|call| {
                bound
                    .call_key
                    .split_once('/')
                    .is_some_and(|(_, id)| id == *call)
            })
            .ok_or_else(unmatched)?;
        entry.cuts.push(MappedCut {
            call_id: call.to_owned(),
            block,
            cut: bound.cut,
        });
    }
    Ok(())
}

/// What a message took of `entry`: from each source message that gave one of the blocks it
/// `holds`, the parts named in `ids`.
fn shares(
    entry: &mapping::Entry,
    holds: impl Fn(usize) -> bool,
    ids: &[Option<String>],
) -> Vec<Share> {
    entry
        .from
        .iter()
        .filter(|from| from.blocks.clone().any(&holds))
        .map(|from| from.share(ids))
        .collect()
}

/// The provider and the model that wrote the reply, when the source names both.
fn writer(entry: &mapping::Entry) -> Option<(&str, &str)> {
    entry.provider.as_deref().zip(entry.model.as_deref())
}

/// The API Pi runs a provider's models through. It tells a request only whether a reply came
/// from the same model, which matters for reasoning alone.
fn api(provider: &str) -> &'static str {
    match fleet_provider(provider) {
        ANTHROPIC => "anthropic-messages",
        "openai" => "openai-responses",
        "google" => "google-generative-ai",
        _ => "openai-completions",
    }
}

fn required<'v>(value: &'v Value, message: &'static str) -> io::Result<&'v str> {
    value
        .as_str()
        .filter(|text| !text.is_empty())
        .ok_or_else(|| io::Error::other(message))
}

fn text(words: &Value) -> Option<Value> {
    let words = words.as_str().filter(|words| !words.is_empty())?;
    Some(json!({"type": "text", "text": words}))
}

/// A signed block of reasoning as Pi stores it, `None` without a provider's signature. The
/// module and its sign-in plugins mark their own notes with made-up ones.
fn reasoning(block: &Value) -> Option<Value> {
    let hidden = block["type"] == "redacted_thinking";
    let signature = if hidden {
        &block["data"]
    } else {
        &block["signature"]
    };
    let signature = signature
        .as_str()
        .filter(|signature| !signature.trim().is_empty() && !signature.starts_with("cortexkit-"))?;
    Some(if hidden {
        json!({"type": "thinking", "thinking": REDACTED, "thinkingSignature": signature,
            "redacted": true})
    } else {
        json!({"type": "thinking", "thinking": block["thinking"].as_str()?,
            "thinkingSignature": signature})
    })
}

/// A block of a prompt or a result as Pi stores it: Pi knows texts and pictures. A text file
/// becomes its text, and any other file only says that it was there.
fn shown(block: &Value) -> Option<Value> {
    let source = &block["source"];
    let mime = source["media_type"].as_str().unwrap_or_default();
    match (block["type"].as_str()?, source["type"].as_str()) {
        ("text", _) => text(&block["text"]),
        ("image", Some("base64")) => {
            Some(json!({"type": "image", "data": source["data"].as_str()?, "mimeType": mime}))
        }
        ("document", Some("text")) => text(&source["data"]),
        ("image" | "document", _) => {
            let name = block["title"].as_str().unwrap_or("attachment");
            text(&json!(format!("[file not carried: {name} ({mime})]")))
        }
        _ => None,
    }
}

/// The words of a result whose call isn't among the moved messages.
fn unmatched(block: &Value) -> Vec<Value> {
    let mut words = vec![json!({"type": "text", "text": "[Result of an earlier tool call]"})];
    match &block["content"] {
        Value::Array(blocks) => words.extend(blocks.iter().filter_map(shown)),
        output => words.extend(text(output)),
    }
    words
}

fn line(out: &mut impl Write, row: &Value) -> io::Result<()> {
    super::transcript::bounded_json(&mut *out, row, ROW_LIMIT - 1)?;
    out.write_all(b"\n")
}

/// A time as Pi writes it, always with three digits of milliseconds: its extension compares
/// two of them as text.
fn timestamp(time_ms: u64) -> String {
    let at = jiff::Timestamp::from_millisecond(i64::try_from(time_ms).unwrap_or_default())
        .unwrap_or(jiff::Timestamp::UNIX_EPOCH);
    format!("{at:.3}")
}
