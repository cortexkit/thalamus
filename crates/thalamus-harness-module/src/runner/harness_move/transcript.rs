//! Write a Claude Code transcript and its Magic Context move list in one pass.

use super::mapping::{Entry, Role, Row, Source};
use crate::claude_code::journal::{marker, message_hash};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{collections::HashMap, io, io::Write};
use uuid::Uuid;

const VERSION: &str = "2.1.332";

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(in crate::runner) struct Position {
    pub mid: String,
    pub ordinal: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub digest: Option<cortexkit_role_compaction::Digest>,
}

/// Magic Context's runner-entries move list. `source_entry`/`entry` are the source
/// and destination ordinals (null for a missing entry). `mid` always exists: it is
/// the destination content id, or the source id if there is no destination entry.
/// `source_mid` always names an indexed source row. `merged_into` points from
/// a numbered source row without its own destination entry to its carrying entry.
/// A destination-only `added` row
/// belongs to the source entry immediately before it. The list includes the newest
/// destination position and the highest part number issued by the source.
#[derive(Deserialize, Serialize)]
pub(super) struct MoveList {
    pub source_runner_entries: bool,
    pub tag_floor: u64,
    messages: Vec<MoveRow>,
    pub newest: Option<Position>,
}

impl MoveList {
    pub fn new(tag_floor: u64) -> Self {
        Self {
            source_runner_entries: true,
            tag_floor,
            messages: Vec::new(),
            newest: None,
        }
    }

    pub fn missing(&mut self, source: Source, merged_into: Option<u64>) {
        self.messages.push(MoveRow {
            source_entry: Some(source.ordinal),
            entry: None,
            mid: source.mid.clone(),
            source_mid: Some(source.mid),
            merged_into,
            added: false,
        });
    }

    pub fn entry(&mut self, source: Option<&Source>, mid: String) -> Option<Position> {
        let ordinal = self.newest.as_ref().map_or(1, |newest| newest.ordinal + 1);
        self.messages.push(MoveRow {
            source_entry: source.map(|s| s.ordinal),
            entry: Some(ordinal),
            source_mid: source.map(|s| s.mid.clone()),
            merged_into: None,
            mid: mid.clone(),
            added: source.is_none(),
        });
        self.newest.replace(Position {
            mid,
            ordinal,
            digest: None,
        })
    }

    pub fn message_ids(&self) -> std::collections::BTreeMap<String, String> {
        let destination = self
            .messages
            .iter()
            .filter_map(|row| row.entry.map(|at| (at, row.mid.as_str())))
            .collect::<HashMap<_, _>>();
        self.messages
            .iter()
            .filter_map(|row| {
                let source = row.source_mid.as_ref()?;
                let mid = row
                    .entry
                    .or(row.merged_into)
                    .and_then(|at| destination.get(&at))?;
                Some((source.clone(), (*mid).to_owned()))
            })
            .collect()
    }
}

pub(super) fn disambiguate(repeats: &mut HashMap<String, usize>, mid: &str) -> String {
    let count = repeats.entry(mid.to_owned()).or_default();
    let named = if *count == 0 {
        mid.to_owned()
    } else {
        format!("{mid}.{count}")
    };
    *count += 1;
    named
}

#[derive(Deserialize, Serialize)]
struct MoveRow {
    source_entry: Option<u64>,
    entry: Option<u64>,
    mid: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    source_mid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    merged_into: Option<u64>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    added: bool,
}

pub(super) struct Finished {
    pub list: MoveList,
    pub cut: Option<Position>,
    pub tail_source: Option<Source>,
    pub tail_role: Option<Role>,
    pub tail_has_tools: bool,
}

pub(super) struct Transcript<'a, W> {
    out: W,
    id: Uuid,
    cwd: &'a str,
    parent: Option<Uuid>,
    tool_assistant: Option<Uuid>,
    hashes: Vec<String>,
    repeats: HashMap<String, usize>,
    list: MoveList,
    cut: Option<Position>,
    pending: Option<Pending>,
}

struct Pending {
    entry: Entry,
    hash: String,
}

impl<'a, W: Write> Transcript<'a, W> {
    pub fn new(out: W, id: Uuid, cwd: &'a str, tag_floor: u64) -> Self {
        Self {
            out,
            id,
            cwd,
            parent: None,
            tool_assistant: None,
            hashes: Vec::new(),
            repeats: HashMap::new(),
            list: MoveList::new(tag_floor),
            cut: None,
            pending: None,
        }
    }

    pub fn push(&mut self, row: Row) -> io::Result<()> {
        match row {
            Row::NoEntry { source, merged } => {
                let merged_into = if merged {
                    Some(
                        self.list
                            .newest
                            .as_ref()
                            .ok_or_else(|| {
                                io::Error::other("the merged source row has no carrying entry")
                            })?
                            .ordinal,
                    )
                } else {
                    None
                };
                self.list.missing(source, merged_into);
            }
            Row::Entry(entry) => {
                if let Some(pending) = self.pending.take() {
                    self.write_entry(&pending.entry)?;
                    if self.hashes.is_empty() {
                        // The journal doesn't index the first conversation group by
                        // its rows, so the first request must name a blob for it.
                        self.blob(&pending)?;
                    }
                    self.hashes.push(pending.hash);
                }
                let hash = message_hash(&entry.message());
                let mid = disambiguate(&mut self.repeats, &hash);
                self.cut = self.list.entry(entry.source.as_ref(), mid);
                self.pending = Some(Pending { entry, hash });
            }
        }
        Ok(())
    }

    pub fn finish(mut self, numbers: super::Numbers) -> io::Result<Finished> {
        let mut tail_source = None;
        let mut tail_role = None;
        let mut tail_has_tools = false;
        if let Some(pending) = self.pending.take() {
            let at = pending.entry.time_ms;
            if !self.hashes.is_empty() {
                let hashes = std::mem::take(&mut self.hashes);
                self.request(at, &hashes)?;
            }
            self.write_boundary(at)?;
            self.write_entry(&pending.entry)?;
            // A user tail can share a physical row run with the marker records, so
            // its standalone body needn't have a matching conversation-row hash.
            self.blob(&pending)?;
            self.request(at, &[pending.hash])?;
            let newest = self
                .list
                .newest
                .as_mut()
                .expect("only a numbered entry can be pending");
            let row = crate::claude_code::journal::transcript_message(
                &newest.mid,
                pending.entry.role.as_str(),
                &pending.entry.message(),
                Some(at),
            );
            let mapped = crate::neutral::claude_code::entry(
                0,
                &row,
                newest.ordinal,
                &Default::default(),
                &Default::default(),
            )
            .map_err(|why| io::Error::other(why.reason))?
            .ok_or_else(|| io::Error::other("the Claude Code mapper left out the newest entry"))?;
            let mut mapped = [mapped];
            let checkpoint = numbers.map_or(self.list.tag_floor, |(low, _)| low.saturating_sub(1));
            crate::neutral::number(checkpoint, &mut mapped);
            newest.digest = Some(mapped[0].digest.clone());
            tail_has_tools = pending.entry.has_tools();
            tail_role = Some(pending.entry.role);
            tail_source = pending.entry.source;
        }
        self.out.flush()?;
        Ok(Finished {
            list: self.list,
            cut: self.cut,
            tail_source,
            tail_role,
            tail_has_tools,
        })
    }

    fn line(&mut self, row: &Value) -> io::Result<()> {
        serde_json::to_writer(&mut self.out, row)?;
        self.out.write_all(b"\n")
    }

    fn base(&mut self, kind: &str, time_ms: u64) -> Value {
        let uuid = Uuid::new_v4();
        let parent = self.parent.replace(uuid);
        json!({
            "type": kind, "uuid": uuid, "parentUuid": parent, "sessionId": self.id,
            "cwd": self.cwd, "version": VERSION, "timestamp": timestamp(time_ms),
            "isSidechain": false,
        })
    }

    fn blob(&mut self, pending: &Pending) -> io::Result<()> {
        self.line(&json!({"type": "api-request-blob", "sessionId": self.id,
            "hash": pending.hash, "message": pending.entry.message()}))
    }

    fn request(&mut self, at: u64, hashes: &[String]) -> io::Result<()> {
        self.line(
            &json!({"type": "api-request", "sessionId": self.id, "version": VERSION,
            "id": Uuid::new_v4(), "timestamp": timestamp(at), "querySource": crate::claude_code::journal::MOVE_IN_REQUEST_SOURCE,
            "base": null, "keep": 0, "tail": hashes}),
        )
    }

    fn write_entry(&mut self, entry: &Entry) -> io::Result<()> {
        match entry.role {
            Role::User => {
                let mut row = self.base("user", entry.time_ms);
                row["promptId"] = json!(Uuid::new_v4());
                row["message"] = entry.message();
                if entry.has_tools() {
                    row["sourceToolAssistantUUID"] = json!(self.tool_assistant);
                }
                self.line(&row)
            }
            Role::Assistant => {
                // The message id joins an assistant's blocks. It isn't a provider
                // reply id (`msg_…`): the journal names moved entries by content.
                let id = format!("move_{}", Uuid::new_v4());
                let stop = if entry.has_tools() {
                    "tool_use"
                } else {
                    "end_turn"
                };
                for (i, block) in entry.blocks.iter().enumerate() {
                    let mut row = self.base("assistant", entry.time_ms);
                    row["apiBlockIndex"] = json!(i);
                    row["message"] = json!({"id": id, "model": entry.model, "type": "message",
                        "role": "assistant", "content": [block], "stop_reason": stop,
                        "stop_sequence": null, "stop_details": null});
                    if block["type"] == "tool_use" {
                        self.tool_assistant = self.parent;
                    }
                    self.line(&row)?;
                }
                Ok(())
            }
        }
    }

    fn write_boundary(&mut self, time_ms: u64) -> io::Result<()> {
        let logical_parent = self.parent.take();
        let mut row = self.base("system", time_ms);
        row["subtype"] = json!("compact_boundary");
        row["logicalParentUuid"] = json!(logical_parent);
        row["content"] = json!("Conversation compacted");
        row["isMeta"] = json!(false);
        row["level"] = json!("info");
        // No preserved segment: only the newest destination entry follows the cut.
        row["compactMetadata"] = json!({"trigger": "manual", "preTokens": 0});
        self.line(&row)?;

        let id = self.parent.expect("the boundary has a UUID").to_string();
        let marker = marker::text(&id, self.list.tag_floor);
        let prompt = Uuid::new_v4();
        for (i, text) in [
            marker.clone(),
            marker::CAVEAT.into(),
            marker::command_record(&marker),
            marker::COMPACTED.into(),
        ]
        .into_iter()
        .enumerate()
        {
            let mut row = self.base("user", time_ms);
            row["promptId"] = json!(prompt);
            row["message"] = json!({"role": "user", "content": text});
            match i {
                0 => {
                    row["isVisibleInTranscriptOnly"] = json!(true);
                    row["isCompactSummary"] = json!(true);
                }
                1 => {
                    row["isMeta"] = json!(true);
                    row["rowSource"] = json!("harness");
                }
                _ => row["rowSource"] = json!("local"),
            }
            self.line(&row)?;
        }
        Ok(())
    }
}

fn timestamp(time_ms: u64) -> String {
    let ms = i64::try_from(time_ms).unwrap_or_default();
    jiff::Timestamp::from_millisecond(ms)
        .unwrap_or(jiff::Timestamp::UNIX_EPOCH)
        .to_string()
}
