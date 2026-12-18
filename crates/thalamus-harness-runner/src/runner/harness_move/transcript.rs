//! Write a Claude Code transcript and its Magic Context move list in one pass.

use super::{
    mapping::{Entry, Role, Row, Source},
    move_hosts::{ClaudeJournalFormat, MoveHosts},
    spool::{self, Spool},
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{io, io::Write};
use uuid::Uuid;

pub(super) fn bounded_json<W: Write>(
    out: W,
    value: &impl Serialize,
    limit: usize,
) -> io::Result<usize> {
    struct Bounded<W> {
        out: W,
        remaining: usize,
    }
    impl<W: Write> Write for Bounded<W> {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            if bytes.len() > self.remaining {
                return Err(io::Error::other(
                    "harness move record exceeds its byte limit",
                ));
            }
            let written = self.out.write(bytes)?;
            self.remaining -= written;
            Ok(written)
        }
        fn flush(&mut self) -> io::Result<()> {
            self.out.flush()
        }
    }
    let mut bounded = Bounded {
        out,
        remaining: limit,
    };
    serde_json::to_writer(&mut bounded, value)?;
    Ok(limit - bounded.remaining)
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct Position {
    pub mid: String,
    pub ordinal: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub digest: Option<cortexkit_role_compaction::Digest>,
}

/// Magic Context's runner-entries move list. `source_entry` is the source's compaction
/// ordinal; `entry` is the destination ordinal. A row without a source ordinal is only
/// sent if it has a destination entry, marked `added` without a `source_mid`.
/// An `added` row belongs to the preceding source entry. `merged_into` points from a
/// numbered source row without its own destination entry to its carrying entry.
#[derive(Serialize)]
pub struct MoveList {
    pub source_runner_entries: bool,
    pub tag_floor: u64,
    #[serde(serialize_with = "spool::messages")]
    pub messages: Spool,
    pub newest: Option<Position>,
}

impl MoveList {
    pub fn new(tag_floor: u64, messages: Spool) -> Self {
        Self {
            source_runner_entries: true,
            tag_floor,
            messages,
            newest: None,
        }
    }

    pub fn checkpoint(&self, numbers: super::Numbers) -> u64 {
        numbers.map_or(self.tag_floor, |(low, _)| low.saturating_sub(1))
    }

    pub(super) fn require_source_before_added(&self) -> Result<(), super::Refusal> {
        if self
            .messages
            .starts_with_added()
            .map_err(super::unavailable)?
        {
            return Err(super::Refusal::new(
                "harness_move_added_entry_without_source",
                "the translation starts with a destination-only entry before any source compaction entry",
                None,
            ));
        }
        Ok(())
    }

    pub fn missing(&mut self, source: Source, merged_into: Option<u64>) -> io::Result<()> {
        self.messages.record(MoveRow {
            source_entry: source.ordinal,
            entry: None,
            mid: source.mid.clone(),
            source_mid: Some(source.mid),
            merged_into,
            added: false,
        })
    }

    pub fn entry(&mut self, source: Option<&Source>, mid: String) -> io::Result<Option<Position>> {
        let ordinal = self.newest.as_ref().map_or(1, |newest| newest.ordinal + 1);
        self.messages.record(MoveRow {
            source_entry: source.and_then(|s| s.ordinal),
            entry: Some(ordinal),
            source_mid: source.map(|s| s.mid.clone()),
            merged_into: None,
            mid: mid.clone(),
            added: source.is_none(),
        })?;
        Ok(self.newest.replace(Position {
            mid,
            ordinal,
            digest: None,
        }))
    }
}

#[derive(Serialize)]
pub struct MoveRow {
    pub(super) source_entry: Option<u64>,
    pub(super) entry: Option<u64>,
    pub(super) mid: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) source_mid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) merged_into: Option<u64>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(super) added: bool,
}

pub struct Finished {
    pub list: MoveList,
    pub cut: Option<Position>,
    pub tail_source: Option<Source>,
    pub tail_role: Option<Role>,
    pub tail_has_tools: bool,
}

pub struct Transcript<'a, W> {
    out: W,
    hosts: &'a dyn MoveHosts,
    format: ClaudeJournalFormat,
    id: Uuid,
    cwd: &'a str,
    parent: Option<Uuid>,
    tool_assistant: Option<Uuid>,
    prefix_count: usize,
    list: MoveList,
    cut: Option<Position>,
    pending: Option<Pending>,
    /// The destination id of the entry pushed last when it was an assistant entry: the
    /// entry whose calls a tool-results entry pushed next answers.
    calls_from: Option<String>,
}

struct Pending {
    entry: Entry,
    hash: String,
}

impl<'a, W: Write> Transcript<'a, W> {
    pub fn spool(&self) -> &Spool {
        &self.list.messages
    }

    pub fn new(out: W, id: Uuid, cwd: &'a str, list: MoveList, hosts: &'a dyn MoveHosts) -> Self {
        Self {
            out,
            hosts,
            format: hosts.claude_journal_format(),
            id,
            cwd,
            parent: None,
            tool_assistant: None,
            prefix_count: 0,
            list,
            cut: None,
            pending: None,
            calls_from: None,
        }
    }

    pub fn push(&mut self, row: Row) -> io::Result<()> {
        match row {
            Row::FlushDeferred => self
                .list
                .messages
                .flush_deferred(self.list.newest.as_ref().map(|pos| pos.ordinal))?,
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
                self.list.missing(source, merged_into)?;
            }
            Row::Entry(entry) => {
                if let Some(pending) = self.pending.take() {
                    self.write_entry(&pending.entry)?;
                    if self.prefix_count == 0 {
                        // The journal doesn't index the first conversation group by
                        // its rows, so the first request must name a blob for it.
                        self.blob(&pending)?;
                    }
                    if self.prefix_count == (self.format.line_limit - 4096) / 67 {
                        return Err(io::Error::other("Claude Code's translated request record exceeds the journal line limit"));
                    }
                    self.list.messages.push_hash(&pending.hash)?;
                    self.prefix_count += 1;
                }
                let hash = self.hosts.claude_message_hash(&entry.message());
                let mid = self.list.messages.identify(&hash)?;
                if !entry.cuts.is_empty() {
                    self.record_cuts(&entry, &mid)?;
                }
                self.calls_from = (entry.role == Role::Assistant).then(|| mid.clone());
                self.cut = self.list.entry(entry.source.as_ref(), mid)?;
                self.pending = Some(Pending { entry, hash });
            }
        }
        Ok(())
    }

    /// Keep, for each counted result tool-results entry `entry` (destination id `mid`)
    /// holds, the destination's call key and the display part that shows the result, as
    /// Claude Code's own intake binds them: the call key names the assistant entry that
    /// made the call, and the part is where the Claude Code entry codec finds that
    /// call's one `tool_result` block. A call whose block can't be named exactly, or a
    /// result entry that doesn't follow its calls, refuses the move.
    fn record_cuts(&mut self, entry: &Entry, mid: &str) -> io::Result<()> {
        let Some(calls_from) = self.calls_from.clone().filter(|_| entry.role == Role::User) else {
            return Err(io::Error::other(
                "counted tool results don't follow their calls",
            ));
        };
        let codec =
            crate::runner::store::entry_codec::for_harness(crate::runner::host::CLAUDE_CODE)
                .map_err(io::Error::other)?;
        let message = entry.message();
        let parts = codec.result_parts(&message);
        for carried in &entry.cuts {
            let call = carried.call_id.as_str();
            let mut found = parts.iter().filter(|part| part.tool_call_id == call);
            let written = entry.blocks.get(carried.block).is_some_and(|block| {
                block["type"] == "tool_result" && block["tool_use_id"] == call
            });
            let part = match (found.next(), found.next()) {
                (Some(part), None) if written && part.part == carried.block.to_string() => part,
                _ => {
                    return Err(io::Error::other(format!(
                        "the moved result of call {call} can't be named exactly"
                    )))
                }
            };
            self.list.messages.record_cut(
                &format!("{calls_from}/{}", carried.call_id),
                Some((mid, &part.part)),
                carried.cut,
            )?;
        }
        Ok(())
    }

    pub fn finish(mut self, numbers: super::Numbers) -> io::Result<Finished> {
        let checkpoint = self.list.checkpoint(numbers);
        let mut tail_source = None;
        let mut tail_role = None;
        let mut tail_has_tools = false;
        if let Some(pending) = self.pending.take() {
            let at = pending.entry.time_ms;
            if self.prefix_count != 0 {
                Self::request(
                    &mut self.out,
                    self.id,
                    at,
                    &spool::Prefix(&self.list.messages),
                    &self.format,
                )?;
            }
            self.write_boundary(at, checkpoint)?;
            self.write_entry(&pending.entry)?;
            // A user tail can share a physical row run with the marker records, so
            // its standalone body needn't have a matching conversation-row hash.
            self.blob(&pending)?;
            Self::request(&mut self.out, self.id, at, &[pending.hash], &self.format)?;
            let newest = self
                .list
                .newest
                .as_mut()
                .expect("only a numbered entry can be pending");
            let row = self.hosts.claude_transcript_message(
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
            crate::neutral::number(checkpoint, &mut mapped);
            newest.digest = Some(mapped[0].digest.clone());
            tail_has_tools = pending.entry.has_tools();
            tail_role = Some(pending.entry.role);
            tail_source = pending.entry.source;
        }
        self.out.flush()?;
        self.list
            .messages
            .finish(self.list.tag_floor, &self.list.newest)?;
        Ok(Finished {
            list: self.list,
            cut: self.cut,
            tail_source,
            tail_role,
            tail_has_tools,
        })
    }

    fn line(&mut self, row: &Value) -> io::Result<()> {
        bounded_json(&mut self.out, row, self.format.line_limit - 1)?;
        self.out.write_all(b"\n")
    }

    fn base(&mut self, kind: &str, time_ms: u64) -> Value {
        let uuid = Uuid::new_v4();
        let parent = self.parent.replace(uuid);
        json!({
            "type": kind, "uuid": uuid, "parentUuid": parent, "sessionId": self.id,
            "cwd": self.cwd, "version": self.format.version, "timestamp": timestamp(time_ms),
            "isSidechain": false,
        })
    }

    fn blob(&mut self, pending: &Pending) -> io::Result<()> {
        self.line(&json!({"type": "api-request-blob", "sessionId": self.id,
            "hash": pending.hash, "message": pending.entry.message()}))
    }

    fn request(
        out: &mut W,
        session: Uuid,
        at: u64,
        tail: &impl Serialize,
        format: &ClaudeJournalFormat,
    ) -> io::Result<()> {
        #[derive(Serialize)]
        #[serde(rename_all = "camelCase")]
        struct Request<'a, T> {
            #[serde(rename = "type")]
            kind: &'static str,
            session_id: Uuid,
            version: &'static str,
            id: Uuid,
            timestamp: String,
            query_source: &'static str,
            base: Option<Uuid>,
            keep: u8,
            tail: &'a T,
        }
        let row = Request {
            kind: "api-request",
            session_id: session,
            version: format.version,
            id: Uuid::new_v4(),
            timestamp: timestamp(at),
            query_source: format.move_in_request_source,
            base: None,
            keep: 0,
            tail,
        };
        bounded_json(&mut *out, &row, format.line_limit - 1)?;
        out.write_all(b"\n")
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

    fn write_boundary(&mut self, time_ms: u64, checkpoint: u64) -> io::Result<()> {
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
        let marker = self.hosts.claude_marker_text(&id, checkpoint);
        let prompt = Uuid::new_v4();
        for (i, text) in self
            .hosts
            .claude_boundary_rows(marker)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn harness_move_refuses_an_added_runner_entry_before_any_source_entry() {
        let mut list = MoveList::new(0, Spool::memory());
        let runner_only = Source {
            mid: "runner-send".into(),
            ordinal: None,
        };
        list.missing(runner_only.clone(), None).unwrap();
        list.require_source_before_added().unwrap();
        list.entry(Some(&runner_only), "first".into()).unwrap();
        list.entry(
            Some(&Source {
                mid: "host".into(),
                ordinal: Some(1),
            }),
            "second".into(),
        )
        .unwrap();
        assert_eq!(
            list.require_source_before_added().unwrap_err().code,
            "harness_move_added_entry_without_source"
        );
    }
}
