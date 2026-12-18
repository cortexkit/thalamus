//! The OpenCode 2 rows that make up a Claude Code entry, before transcript encoding.

use super::result_cuts::{MappedCut, SourceCuts};
use crate::runner::store::entry_codec::opencode2::inline_media;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use serde_json::{json, Value};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Source {
    pub mid: String,
    /// The compaction entry ordinal, absent for rows written only to the runner index.
    pub ordinal: Option<u64>,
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

#[derive(Debug)]
pub struct Entry {
    /// `None` for a tool-results entry belonging to the preceding assistant entry.
    pub source: Option<Source>,
    pub role: Role,
    pub blocks: Vec<Value>,
    pub time_ms: u64,
    pub model: Option<String>,
    /// The counted source results this tool-results entry holds, by the position of each
    /// one's `tool_result` block. Later user content is appended after the results, so
    /// the positions stay valid when the entry absorbs it.
    pub cuts: Vec<MappedCut>,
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

/// A pending user entry can absorb the next user message. Only that entry's body
/// survives between pushes; intervening discarded rows carry ids and ordinals only.
pub struct Mapping {
    user: Option<Entry>,
    user_bytes: usize,
    line_limit: usize,
}

impl Mapping {
    pub fn new(line_limit: usize) -> Self {
        Self {
            user: None,
            user_bytes: 0,
            line_limit,
        }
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
        rides: BTreeMap<String, String>,
        spool: &super::spool::Spool,
    ) -> Result<Vec<Row>, String> {
        self.push_counted(source, row, rides, &SourceCuts::new(), spool)
    }

    /// [`Self::push`] for a source row whose finished tool results have recorded cut
    /// counts, by call id ([`super::result_cuts::opencode_cuts`]). Each count goes with
    /// the one `tool_result` block the mapper writes for its call, and only with one the
    /// mapper actually writes.
    pub fn push_counted(
        &mut self,
        source: Source,
        row: &Value,
        mut rides: BTreeMap<String, String>,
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
                for skill in array(&row["skills"]) {
                    if let Some(text) = text_block(&skill["text"]) {
                        blocks.push(text);
                    }
                }
                blocks.extend(text_block(&row["text"]));
                for file in array(&row["files"]) {
                    blocks.push(attachment(file));
                }
                if blocks.is_empty() {
                    return self.discard(source, spool);
                }
                self.add_user_bytes(&blocks)?;
                let mut ready = Vec::new();
                if let Some(user) = &mut self.user {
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
                        cuts: Vec::new(),
                    });
                }
                Ok(ready)
            }
            Some("assistant") => {
                let (blocks, results, counted) = assistant(row, &source.mid, &mut rides, cuts)?;
                if blocks.is_empty() {
                    return self.discard(source, spool);
                }
                let mut ready = self.finish();
                ready.push(Row::Entry(Entry {
                    source: Some(source),
                    role: Role::Assistant,
                    blocks,
                    time_ms,
                    model: row["model"]["id"].as_str().map(str::to_owned),
                    cuts: Vec::new(),
                }));
                if !results.is_empty() {
                    self.add_user_bytes(&results)?;
                    self.user = Some(Entry {
                        source: None,
                        role: Role::User,
                        blocks: results,
                        time_ms: row["time"]["completed"].as_u64().unwrap_or(time_ms),
                        model: None,
                        cuts: counted,
                    });
                }
                Ok(ready)
            }
            // Host-only notes, activity markers and switches aren't conversation rows.
            _ => self.discard(source, spool),
        }
    }

    fn discard(&self, source: Source, spool: &super::spool::Spool) -> Result<Vec<Row>, String> {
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
        self.user
            .take()
            .map(Row::Entry)
            .into_iter()
            .chain(std::iter::once(Row::FlushDeferred))
            .collect()
    }
}

/// An assistant row's mapped blocks, the results entry its finished calls make, and the
/// counted results among them.
type Mapped = (Vec<Value>, Vec<Value>, Vec<MappedCut>);

fn assistant(
    row: &Value,
    mid: &str,
    rides: &mut BTreeMap<String, String>,
    cuts: &SourceCuts,
) -> Result<Mapped, String> {
    let anthropic = row["model"]["providerID"] == "anthropic";
    let mut blocks = Vec::new();
    let mut results = Vec::new();
    let mut counted = Vec::new();
    for part in array(&row["content"]) {
        match part["type"].as_str() {
            Some("text") => blocks.extend(text_block(&part["text"])),
            Some("reasoning") if anthropic => {
                if let (Some(thinking), Some(signature)) = (
                    part["text"].as_str(),
                    part["native"]["signature"].as_str().filter(|signature| {
                        !signature.trim().is_empty() && !signature.starts_with("cortexkit-")
                    }),
                ) {
                    blocks.push(
                        json!({"type": "thinking", "thinking": thinking, "signature": signature}),
                    );
                }
            }
            Some("tool") => {
                let call_id = part["id"].as_str().ok_or("tool call has no id")?;
                let ride = rides.remove(&format!("{mid}/{call_id}"));
                let (call, result) = tool(part, ride.as_deref())?;
                blocks.push(call);
                if let (Some(_), Some(bound)) = (&result, cuts.get(call_id)) {
                    counted.push(MappedCut {
                        call_id: call_id.to_owned(),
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
    Ok((blocks, results, counted))
}

fn tool(part: &Value, ride: Option<&str>) -> Result<(Value, Option<Value>), String> {
    let id = part["id"].as_str().ok_or("tool call has no id")?;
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

fn attachment(file: &Value) -> Value {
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
