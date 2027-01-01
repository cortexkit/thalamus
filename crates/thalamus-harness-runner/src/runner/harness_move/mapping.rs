//! The OpenCode 2 rows that make up a Claude Code entry, before transcript encoding.

use super::result_cuts::{MappedCut, SourceCuts};
use super::sealed_list::{BlockPart, Blocks};
use crate::runner::request_rides::ResultRides;
use crate::runner::store::entry_codec::opencode2::inline_media;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_role_llm_runner::content_digest::sha256_hex;
use serde_json::{json, Value};
use std::borrow::Cow;
use std::collections::HashSet;
use std::ops::Range;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Source {
    pub mid: String,
    /// The compaction entry ordinal, absent for rows written only to the runner index.
    pub ordinal: Option<u64>,
}

/// A destination pairs results with calls by id within a reply.
#[derive(Default)]
pub(super) struct CallIds<'a>(HashSet<&'a str>);

impl<'a> CallIds<'a> {
    pub fn id(&mut self, mid: &str, part: &str, id: &'a str) -> Cow<'a, str> {
        if self.0.insert(id) {
            return Cow::Borrowed(id);
        }
        let mut origin = Vec::with_capacity(mid.len() + 1 + part.len());
        origin.extend_from_slice(mid.as_bytes());
        // This byte cannot occur in either UTF-8 identifier.
        origin.push(0xff);
        origin.extend_from_slice(part.as_bytes());
        Cow::Owned(format!("call_{}", &sha256_hex(&origin)[..24]))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Role {
    User,
    Assistant,
}

impl Role {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::User => "user",
            Self::Assistant => "assistant",
        }
    }
}

#[derive(Clone, Debug)]
pub struct Entry {
    /// `None` for a tool-results entry belonging to the preceding assistant entry.
    pub source: Option<Source>,
    pub role: Role,
    pub blocks: Vec<Value>,
    pub time_ms: u64,
    pub model: Option<String>,
    /// The provider that ran `model`, by the name the source gives it. `None` when the
    /// source doesn't say: a signature is only good at the provider that made it, so a
    /// guess would send one where it is refused.
    pub provider: Option<String>,
    /// The counted source results this tool-results entry holds, by the position of each
    /// one's `tool_result` block. Later user content is appended after the results, so
    /// the positions stay valid when the entry absorbs it.
    pub cuts: Vec<MappedCut>,
    /// The source messages `blocks` come from, in order.
    pub from: Vec<Blocks>,
}

impl Entry {
    pub fn message(&self) -> Value {
        json!({"role": self.role.as_str(), "content": self.blocks})
    }

    pub fn has_tools(&self) -> bool {
        self.blocks
            .iter()
            .any(|b| matches!(b["type"].as_str(), Some("tool_use" | "tool_result")))
    }
}

pub enum Row {
    Entry(Entry),
    NoEntry { source: Source, merged: bool },
    FlushDeferred,
}

/// A model's reply in Anthropic's form, with the results of its calls.
pub(super) struct Reply {
    pub blocks: Vec<Value>,
    pub parts: Vec<BlockPart>,
    pub time_ms: u64,
    pub model: Option<String>,
    pub provider: Option<String>,
    /// The results, in the order they are written.
    pub results: Vec<Value>,
    pub cuts: Vec<MappedCut>,
    /// How many of `results`, from the first on, the reply's own message stores. The messages
    /// that store the others come later ([`Mapping::answered`]).
    pub inline: usize,
    pub answered_ms: u64,
}

/// A pending user entry can absorb the next user message. Only that entry's body
/// survives between pushes; intervening discarded rows carry ids and ordinals only.
pub struct Mapping {
    user: Option<Entry>,
    user_bytes: usize,
    line_limit: usize,
    /// Each user message stays an entry of its own.
    apart: bool,
    /// Whether `user` holds the results of the newest reply.
    answering: bool,
}

impl Mapping {
    pub fn new(line_limit: usize) -> Self {
        Self {
            user: None,
            user_bytes: 0,
            line_limit,
            apart: false,
            answering: false,
        }
    }

    /// Keep each user message, and a reply's results, an entry of its own.
    pub fn apart(mut self) -> Self {
        self.apart = true;
        self
    }

    fn add_user_bytes(&mut self, blocks: &[Value]) -> Result<(), String> {
        // Leave the native envelope room for the workdir, IDs, and framing.
        let remaining = (self.line_limit - 4096).saturating_sub(self.user_bytes);
        let size =
            super::transcript::bounded_json(std::io::sink(), &blocks, remaining).map_err(|_| {
                "merged Claude Code user row would exceed the journal line limit".to_owned()
            })?;
        self.user_bytes += size;
        Ok(())
    }
    pub fn push(
        &mut self,
        source: Source,
        row: &Value,
        rides: ResultRides,
        spool: &super::spool::Spool,
    ) -> Result<Vec<Row>, String> {
        self.push_counted(source, row, rides, &SourceCuts::new(), spool)
    }

    /// [`Self::push`] for a source row whose finished tool results have recorded cut
    /// counts, by source part ([`super::result_cuts::opencode_cuts`]). Each count goes with
    /// the one `tool_result` block the mapper writes for its call, and only with one the
    /// mapper actually writes.
    pub fn push_counted(
        &mut self,
        source: Source,
        row: &Value,
        mut rides: ResultRides,
        cuts: &SourceCuts,
        spool: &super::spool::Spool,
    ) -> Result<Vec<Row>, String> {
        let time_ms = row["time"]["created"].as_u64().unwrap_or_default();
        match row["type"].as_str() {
            Some("user") | Some("synthetic")
                if row["type"] == "user"
                    || row["metadata"]
                        .get(crate::runner::store::entry_codec::opencode2::DELIVERY_KEY)
                        .is_some() =>
            {
                let mut blocks = Vec::new();
                let mut parts = Vec::new();
                for (index, skill) in array(&row["skills"]).iter().enumerate() {
                    if let Some(text) = text_block(&skill["text"]) {
                        parts.push(BlockPart::new(blocks.len(), format!("skill:{index}")));
                        blocks.push(text);
                    }
                }
                if let Some(text) = text_block(&row["text"]) {
                    parts.push(BlockPart::new(blocks.len(), "text"));
                    blocks.push(text);
                }
                for (index, file) in array(&row["files"]).iter().enumerate() {
                    parts.push(BlockPart::new(blocks.len(), format!("file:{index}")));
                    blocks.push(attachment(file));
                }
                self.user(source, blocks, parts, time_ms, spool)
            }
            Some("assistant") => {
                let (blocks, results, counted, parts) =
                    assistant(row, &source.mid, &mut rides, cuts)?;
                let reply = Reply {
                    blocks,
                    parts,
                    time_ms,
                    model: row["model"]["id"].as_str().map(str::to_owned),
                    provider: row["model"]["providerID"]
                        .as_str()
                        .filter(|provider| !provider.is_empty())
                        .map(str::to_owned),
                    inline: results.len(),
                    results,
                    cuts: counted,
                    answered_ms: row["time"]["completed"].as_u64().unwrap_or(time_ms),
                };
                self.reply(source, reply, spool)
            }
            // Host-only notes, activity markers and switches aren't conversation rows.
            _ => self.discard(source, spool),
        }
    }

    /// Take a user message whose `blocks` are in Anthropic's form.
    pub(super) fn user(
        &mut self,
        source: Source,
        mut blocks: Vec<Value>,
        parts: Vec<BlockPart>,
        time_ms: u64,
        spool: &super::spool::Spool,
    ) -> Result<Vec<Row>, String> {
        if blocks.is_empty() {
            return self.discard(source, spool);
        }
        let from = Blocks {
            source: source.clone(),
            blocks: 0..blocks.len(),
            parts,
        };
        let mut ready = if self.apart {
            self.finish()
        } else {
            Vec::new()
        };
        self.add_user_bytes(&blocks)?;
        if let Some(user) = &mut self.user {
            user.from.push(from.shifted(user.blocks.len()));
            user.blocks.append(&mut blocks);
            if user.source.is_some() {
                spool
                    .defer(source, true)
                    .map_err(|error| error.to_string())?;
            } else {
                // Results belong to this user entry, rather than to an added
                // entry, when there is user text immediately after them.
                user.source = Some(source);
                ready.push(Row::FlushDeferred);
            }
        } else {
            self.user = Some(Entry {
                source: Some(source),
                role: Role::User,
                blocks,
                time_ms,
                model: None,
                provider: None,
                cuts: Vec::new(),
                from: vec![from],
            });
        }
        Ok(ready)
    }

    /// Take a model's reply. The results of its calls follow it in an entry of their own.
    pub(super) fn reply(
        &mut self,
        source: Source,
        reply: Reply,
        spool: &super::spool::Spool,
    ) -> Result<Vec<Row>, String> {
        if reply.blocks.is_empty() {
            return self.discard(source, spool);
        }
        let mut ready = self.finish();
        let answers = Blocks {
            source: source.clone(),
            blocks: 0..reply.inline,
            parts: Vec::new(),
        };
        ready.push(Row::Entry(Entry {
            from: vec![Blocks {
                source: source.clone(),
                blocks: 0..reply.blocks.len(),
                parts: reply.parts,
            }],
            source: Some(source),
            role: Role::Assistant,
            blocks: reply.blocks,
            time_ms: reply.time_ms,
            model: reply.model,
            provider: reply.provider,
            cuts: Vec::new(),
        }));
        if !reply.results.is_empty() {
            self.add_user_bytes(&reply.results)?;
            self.answering = true;
            self.user = Some(Entry {
                source: None,
                role: Role::User,
                blocks: reply.results,
                time_ms: reply.answered_ms,
                model: None,
                provider: None,
                cuts: reply.cuts,
                from: (reply.inline > 0).then_some(answers).into_iter().collect(),
            });
        }
        Ok(ready)
    }

    /// Name `source` as the message that stores the results at `blocks` of the newest reply.
    /// `false` when these results went out before: a message that came between them and this
    /// one has an entry of its own by then.
    pub(super) fn answered(&mut self, source: &Source, blocks: Range<usize>, time_ms: u64) -> bool {
        let Some(user) = self.user.as_mut().filter(|_| self.answering) else {
            return false;
        };
        if user.source.is_none() {
            user.time_ms = time_ms;
        }
        user.from.push(Blocks {
            source: source.clone(),
            blocks,
            parts: Vec::new(),
        });
        true
    }

    /// Take a message that becomes no entry.
    pub(super) fn discard(
        &self,
        source: Source,
        spool: &super::spool::Spool,
    ) -> Result<Vec<Row>, String> {
        if self.user.is_some() {
            spool
                .defer(source, false)
                .map_err(|error| error.to_string())?;
            Ok(Vec::new())
        } else {
            Ok(vec![Row::NoEntry {
                source,
                merged: false,
            }])
        }
    }

    pub fn finish(&mut self) -> Vec<Row> {
        self.user_bytes = 0;
        self.answering = false;
        self.user
            .take()
            .map(Row::Entry)
            .into_iter()
            .chain(std::iter::once(Row::FlushDeferred))
            .collect()
    }
}

/// The model Claude Code names on a reply it wrote itself, without asking a model.
const CLAUDE_STAND_IN: &str = "<synthetic>";

/// A served Claude Code row, which already holds the message as Claude Code sent it.
/// `body` is `None` for an entry the runner wrote itself.
pub fn claude_row(source: Source, body: Option<&Value>) -> Row {
    let message = body.filter(|row| row["type"] == "message");
    let role = message.and_then(|row| row["message"]["role"].as_str());
    let (Some(row), Some(role)) = (
        message,
        match role {
            Some("assistant") => Some(Role::Assistant),
            Some("user") => Some(Role::User),
            _ => None,
        },
    ) else {
        return Row::NoEntry {
            source,
            merged: false,
        };
    };
    let blocks = match &row["message"]["content"] {
        Value::String(text) => vec![json!({"type":"text","text":text})],
        Value::Array(blocks) => blocks.clone(),
        _ => Vec::new(),
    };
    let parts = crate::neutral::claude_code::part_ids(&row["message"])
        .into_iter()
        .enumerate()
        .filter_map(|(block, id)| Some(BlockPart::new(block, id?)))
        .collect();
    let model = row["model"]
        .as_str()
        .filter(|model| role == Role::Assistant && !model.is_empty() && *model != CLAUDE_STAND_IN)
        .map(str::to_owned);
    Row::Entry(Entry {
        from: vec![Blocks {
            source: source.clone(),
            blocks: 0..blocks.len(),
            parts,
        }],
        source: Some(source),
        role,
        blocks,
        time_ms: row["time"]["created"].as_u64().unwrap_or_default(),
        // Claude Code runs only Anthropic's models, and its rows name just the model.
        provider: model.is_some().then(|| "anthropic".to_owned()),
        model,
        cuts: Vec::new(),
    })
}

/// An assistant row's mapped blocks, the results entry its finished calls make, the
/// counted results among them, and the row's parts the blocks were made from.
type Mapped = (Vec<Value>, Vec<Value>, Vec<MappedCut>, Vec<BlockPart>);

fn assistant(
    row: &Value,
    mid: &str,
    rides: &mut ResultRides,
    cuts: &SourceCuts,
) -> Result<Mapped, String> {
    let anthropic = row["model"]["providerID"] == "anthropic";
    let mut blocks = Vec::new();
    let mut results = Vec::new();
    let mut counted = Vec::new();
    let mut parts = Vec::new();
    let mut ids = CallIds::default();
    let content = array(&row["content"]);
    for (index, part) in content.iter().enumerate() {
        let mapped = BlockPart::new(blocks.len(), index.to_string());
        match part["type"].as_str() {
            Some("text") => {
                if let Some(text) = text_block(&part["text"]) {
                    parts.push(mapped);
                    blocks.push(text);
                }
            }
            Some("reasoning") if anthropic => {
                if let (Some(thinking), Some(signature)) = (
                    part["text"].as_str(),
                    part["native"]["signature"].as_str().filter(|signature| {
                        !signature.trim().is_empty() && !signature.starts_with("cortexkit-")
                    }),
                ) {
                    parts.push(mapped);
                    blocks.push(
                        json!({"type": "thinking", "thinking": thinking, "signature": signature}),
                    );
                }
            }
            Some("tool") => {
                let call_id = part["id"].as_str().ok_or("tool call has no id")?;
                let same = |other: &&Value| other["type"] == "tool" && other["id"] == call_id;
                let later = content[index + 1..].iter().filter(same).count();
                let ride = ride_on(rides, &format!("{mid}/{call_id}"), index, later == 0);
                let id = ids.id(mid, &mapped.part, call_id);
                let (call, result) = tool(part, &id, ride.as_deref())?;
                parts.push(BlockPart {
                    attachments: carried_files(&part["state"], result.as_ref()),
                    ..mapped
                });
                blocks.push(call);
                if let (Some(_), Some(bound)) = (&result, cuts.get(&index.to_string())) {
                    counted.push(MappedCut {
                        call_id: id.into_owned(),
                        block: results.len(),
                        cut: bound.cut,
                    });
                }
                results.extend(result);
            }
            _ => {}
        }
    }
    if let Some(key) = rides.keys().next() {
        return Err(format!(
            "the tool-result ride on {key} has no carrying call"
        ));
    }
    Ok((blocks, results, counted, parts))
}

/// Take what rode on the result of the call `key` at `index` of its message out of `rides`, in
/// the order it was delivered. Two calls of a message can have the same key: each then gets what
/// was delivered on it, and the `last` one what names no call of the message.
fn ride_on(rides: &mut ResultRides, key: &str, index: usize, last: bool) -> Option<String> {
    let on = rides.get_mut(key)?;
    let (taken, left): (Vec<_>, Vec<_>) = std::mem::take(on)
        .into_iter()
        .partition(|(part, _)| last || usize::try_from(*part) == Ok(index));
    *on = left;
    if on.is_empty() {
        rides.remove(key);
    }
    let text: String = taken.into_iter().map(|(_, text)| text).collect();
    (!text.is_empty()).then_some(text)
}

/// The attachments of a finished call that its mapped `result` carries as files: each one's
/// position in the stored content, which is its id, and in the result's. A file this mapping
/// only names in words is no attachment there.
fn carried_files(state: &Value, result: Option<&Value>) -> Vec<(String, usize)> {
    let Some(content) = result.and_then(|result| result["content"].as_array()) else {
        return Vec::new();
    };
    let stored = array(&state["content"]);
    let failed = state["status"] == "error";
    // A failed call's texts become one text before its files.
    let mut at = if failed {
        let files = stored.iter().filter(|block| block["type"] != "text");
        content.len().saturating_sub(files.count())
    } else {
        0
    };
    let mut files = Vec::new();
    for (index, block) in stored.iter().enumerate() {
        if block["type"] == "text" {
            if !failed && block["text"].is_string() {
                at += 1;
            }
            continue;
        }
        if content
            .get(at)
            .is_some_and(|block| matches!(block["type"].as_str(), Some("image" | "document")))
        {
            files.push((index.to_string(), at));
        }
        at += 1;
    }
    files
}

fn tool(part: &Value, id: &str, ride: Option<&str>) -> Result<(Value, Option<Value>), String> {
    let name = part["name"].as_str().ok_or("tool call has no name")?;
    let state = &part["state"];
    let input = match &state["input"] {
        Value::String(raw) => serde_json::from_str::<Value>(raw).ok(),
        value => Some(value.clone()),
    }
    .filter(Value::is_object)
    .unwrap_or_else(|| json!({}));
    let call = json!({"type": "tool_use", "id": id, "name": format!("mcp__thalamus__{name}"), "input": input});
    let result = match state["status"].as_str() {
        Some("completed") => {
            let mut content = Vec::new();
            let stored = array(&state["content"]);
            for block in stored {
                if block["type"] == "text" {
                    if let Some(text) = block["text"].as_str() {
                        content.push(json!({"type":"text","text":text}));
                    }
                } else {
                    content.push(attachment(block));
                }
            }
            if let Some(ride) = ride {
                // OpenCode appends the stored bytes to the last text block, or
                // adds a text block after the last result item if it isn't text.
                if stored.last().is_some_and(|block| block["type"] == "text") {
                    if let Some(last) = content.last_mut() {
                        let text = last["text"].as_str().unwrap_or_default();
                        last["text"] = json!(format!("{text}{ride}"));
                    } else {
                        content.push(json!({"type":"text","text":ride}));
                    }
                } else {
                    content.push(json!({"type":"text","text":ride}));
                }
            }
            Some(json!({"type": "tool_result", "tool_use_id": id, "content": content}))
        }
        Some("error") => {
            let content = error_content(state, ride);
            Some(json!({"type":"tool_result","tool_use_id":id,"is_error":true,"content":content}))
        }
        _ if ride.is_some() => {
            return Err(format!(
                "the tool-result ride on {id} has no finished result"
            ))
        }
        _ => None,
    };
    Ok((call, result))
}

fn error_content(state: &Value, ride: Option<&str>) -> Value {
    let error = &state["error"];
    let mut detail = error["message"]
        .as_str()
        .or_else(|| error.as_str())
        .map(str::to_owned)
        .unwrap_or_else(|| {
            if error.is_null() {
                String::new()
            } else {
                error.to_string()
            }
        });
    let stored = array(&state["content"]);
    let texts: Vec<_> = stored
        .iter()
        .filter(|block| block["type"] == "text")
        .filter_map(|block| block["text"].as_str().filter(|text| !text.is_empty()))
        .collect();
    if texts.join("\n\n") != detail {
        let additional = texts
            .into_iter()
            .filter(|text| *text != detail)
            .collect::<Vec<_>>()
            .join("\n\n");
        if !detail.is_empty() && !additional.is_empty() {
            detail.push_str("\n\n");
        }
        detail.push_str(&additional);
    }
    detail.push_str(ride.unwrap_or_default());
    let files = stored.iter().filter(|block| block["type"] != "text");
    if files.clone().next().is_none() {
        return json!(detail);
    }
    let mut content = Vec::new();
    if !detail.is_empty() {
        content.push(json!({"type":"text","text":detail}));
    }
    content.extend(files.map(attachment));
    json!(content)
}

fn text_block(value: &Value) -> Option<Value> {
    let text = value.as_str().filter(|text| !text.is_empty())?;
    Some(json!({"type": "text", "text": text}))
}

pub(super) fn attachment(file: &Value) -> Value {
    let inline = inline_media(file);
    let mime = inline
        .as_ref()
        .map(|(_, mime, _)| mime.as_str())
        .or_else(|| file["mime"].as_str())
        .or_else(|| file["mediaType"].as_str())
        .unwrap_or("application/octet-stream");
    let name = file["name"].as_str().unwrap_or("attachment");
    let placeholder =
        || json!({"type":"text", "text":format!("[file not carried: {name} ({mime})]")});
    match (mime, inline.as_ref().map(|(_, _, bytes)| bytes.as_slice())) {
        ("image/jpeg" | "image/png" | "image/gif" | "image/webp", Some(bytes)) => {
            json!({"type":"image","source":{"type":"base64","media_type":mime,"data":STANDARD.encode(bytes)}})
        }
        ("application/pdf", Some(bytes)) => {
            json!({"type":"document","source":{"type":"base64","media_type":mime,"data":STANDARD.encode(bytes)}})
        }
        (mime, Some(bytes)) if mime.starts_with("text/") => std::str::from_utf8(bytes).map_or_else(
            |_| placeholder(),
            |text| {
                json!({
                    "type":"document","source":{"type":"text","media_type":"text/plain","data":text}
                })
            },
        ),
        _ => placeholder(),
    }
}

fn array(value: &Value) -> &[Value] {
    value.as_array().map_or(&[], Vec::as_slice)
}
