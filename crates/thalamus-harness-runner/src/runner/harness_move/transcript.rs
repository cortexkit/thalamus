//! Write a Claude Code transcript and its Magic Context move list in one pass.

use super::{
    mapping::{Entry, Role, Row, Source},
    move_hosts::{ClaudeJournalFormat, MoveHosts},
    sealed_list::{Detail, Placed, Share},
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
    /// The number of the destination's first entry: 1, or the one after the border.
    #[serde(skip)]
    pub(super) first: u64,
    /// Tells whether an id already names a message at or before the border.
    #[serde(skip)]
    closed: Option<ClosedIds>,
    /// The first entry id that repeats a closed message's.
    #[serde(skip)]
    pub(super) repeated: Option<String>,
    /// What a move after a border collects for its list of version 2.
    #[serde(skip)]
    pub(super) detail: Option<Box<Detail>>,
}

pub(super) type ClosedIds = Box<dyn Fn(&str) -> io::Result<bool> + Send + Sync>;

impl MoveList {
    pub fn new(tag_floor: u64, messages: Spool) -> Self {
        Self {
            source_runner_entries: true,
            tag_floor,
            messages,
            newest: None,
            first: 1,
            closed: None,
            repeated: None,
            detail: None,
        }
    }

    /// Number the entries after the border at `ordinal`. `closed` tells whether an id
    /// already names a message at or before it: message ids are unique in the whole chat.
    pub(super) fn after_border(mut self, ordinal: u64, closed: ClosedIds, detail: Detail) -> Self {
        self.first = ordinal + 1;
        self.closed = Some(closed);
        self.detail = Some(Box::new(detail));
        self
    }

    /// Whether the move's list names each part's origin. A message's texts then stay apart:
    /// a joined text has no number and no edit of its own any more, and dropping one of the
    /// texts would drop them all.
    pub(super) fn detailed(&self) -> bool {
        self.detail.is_some()
    }

    /// Keep what the newest entry is and what it took, for a list that names it: the row as
    /// the destination's harness will serve it, and its shares of the source's messages.
    pub(super) fn row(&mut self, row: impl FnOnce() -> (Value, Vec<Share>)) {
        if let Some(detail) = &mut self.detail {
            let (row, shares) = row();
            detail.row(row, shares);
        }
    }

    /// The number the next entry takes.
    pub(super) fn next(&self) -> u64 {
        self.newest
            .as_ref()
            .map_or(self.first, |newest| newest.ordinal + 1)
    }

    /// The highest part number up to the border, 0 without one.
    pub(super) fn first_tag(&self) -> u64 {
        self.detail.as_ref().map_or(0, |detail| detail.tag())
    }

    /// Where the marker of a move after a border stands and how its rows are numbered, with
    /// the row it stands after. The newest entry takes its digest from it.
    pub(super) fn place(&mut self) -> io::Result<Option<(Placed, Option<Position>)>> {
        let Some(detail) = &mut self.detail else {
            return Ok(None);
        };
        let placed = detail
            .place()
            .map_err(|refusal| io::Error::other(refusal.message))?;
        Ok(placed.map(|placed| {
            let cut = placed.marker.map(|at| Position {
                mid: detail.mid(at).to_owned(),
                ordinal: self.first + at as u64,
                digest: None,
            });
            if let Some(newest) = &mut self.newest {
                newest.digest = Some(placed.digest.clone());
            }
            (placed, cut)
        }))
    }

    pub(super) fn is_closed(&self, mid: &str) -> io::Result<bool> {
        self.closed.as_ref().map_or(Ok(false), |closed| closed(mid))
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
        let ordinal = self.next();
        if self.repeated.is_none() && self.is_closed(&mid)? {
            self.repeated = Some(mid.clone());
        }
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

/// How a translation after a border ended ([`super::sealed_list::Placed`]).
pub struct Settled {
    /// The id of the marker the destination's harness will find in its history.
    pub marker: Option<String>,
    /// The highest part number up to the marker, or up to the border without one.
    pub checkpoint: u64,
    /// The newest row's numbers, and the highest one of all rows.
    pub numbers: super::Numbers,
    pub high: u64,
}

pub struct Finished {
    /// Set by a translation after a border. `cut` is then the row its marker stands after.
    pub after_border: Option<Settled>,
    pub list: MoveList,
    pub cut: Option<Position>,
    pub tail_source: Option<Source>,
    pub tail_role: Option<Role>,
    pub tail_has_tools: bool,
}

/// The member of a user row, and of its blob, that says how many blocks each message has
/// that the row holds, when it holds more than one ([`Transcript::finish_placed`]).
pub const MOVED_PIECES: &str = "movedPieces";

/// Identical messages can appear on separate visits to Claude Code. The
/// occurrence count starts over in each file, but sealed messages keep the
/// earlier file's IDs. Add the journal ID only to the message ID, never to
/// the hash used to match a request.
pub fn journal_suffix(session: Uuid) -> String {
    format!(".m{}", session.simple())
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
    /// The entries before `pending` of a move after a border: where the marker stands
    /// between them is known only once the last one is in.
    held: Vec<Pending>,
    /// Whether a move after a border has written its marker.
    after_marker: bool,
    /// The destination id of the entry pushed last when it was an assistant entry: the
    /// entry whose calls a tool-results entry pushed next answers.
    calls_from: Option<String>,
}

struct Pending {
    entry: Entry,
    hash: String,
    /// How many blocks each message of the chat has that this row holds, for a row that
    /// holds more than one.
    pieces: Vec<usize>,
}

impl<'a, W: Write> Transcript<'a, W> {
    /// What a move after a border collects for its list.
    pub(super) fn detail(&mut self) -> Option<&mut super::sealed_list::Detail> {
        self.list.detail.as_deref_mut()
    }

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
            held: Vec::new(),
            after_marker: false,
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
                    if self.list.detailed() {
                        self.held.push(pending);
                    } else {
                        self.write_carried(&pending)?;
                    }
                }
                let hash = self.hosts.claude_message_hash(&entry.message());
                let mut mid = self.list.messages.identify(&hash)?;
                if self.list.first > 1 {
                    mid.push_str(&journal_suffix(self.id));
                }
                if !entry.cuts.is_empty() {
                    self.record_cuts(&entry, &mid)?;
                }
                self.calls_from = (entry.role == Role::Assistant).then(|| mid.clone());
                self.cut = self.list.entry(entry.source.as_ref(), mid.clone())?;
                let hosts = self.hosts;
                self.list.row(|| {
                    let message = entry.message();
                    let ids = crate::neutral::claude_code::part_ids(&message);
                    let shares = entry.from.iter().map(|from| from.share(&ids)).collect();
                    let role = entry.role.as_str();
                    let row =
                        hosts.claude_transcript_message(&mid, role, &message, Some(entry.time_ms));
                    (row, shares)
                });
                self.pending = Some(Pending {
                    entry,
                    hash,
                    pieces: Vec::new(),
                });
            }
        }
        Ok(())
    }

    /// Write an entry that a later request record names.
    fn write_carried(&mut self, pending: &Pending) -> io::Result<()> {
        self.write_entry(&pending.entry, &pending.pieces)?;
        // The journal doesn't index the first conversation group by its rows, so the first
        // request must name a blob for it. After a marker that group is the marker's own rows
        // and a user message that follows them; a reply there is found by its rows, which
        // alone say when it was written.
        if self.prefix_count == 0 && (!self.after_marker || pending.entry.role == Role::User) {
            self.blob(pending)?;
        }
        if self.prefix_count == (self.format.line_limit - 4096) / 67 {
            return Err(io::Error::other(
                "Claude Code's translated request record exceeds the journal line limit",
            ));
        }
        self.list.messages.push_hash(&pending.hash)?;
        self.prefix_count += 1;
        Ok(())
    }

    /// Write the request record over the entries written since the last one.
    fn write_request(&mut self, at: u64) -> io::Result<()> {
        if self.prefix_count != 0 {
            Self::request(
                &mut self.out,
                self.id,
                at,
                &spool::Prefix(&self.list.messages),
                &self.format,
                self.list.detailed().then_some(self.list.first),
            )?;
        }
        self.prefix_count = 0;
        self.list.messages.clear_hashes()
    }

    /// The row for `held`, user messages in a row. Claude Code makes one message of them
    /// whenever it sends them, and changes the text between two of them when it does. So they
    /// are written as the one message already, which it then sends as it is, and the row says
    /// where each one ends. The reader of this file gives each its own number.
    fn joined(&self, held: &[Pending]) -> Pending {
        let mut entry = held[0].entry.clone();
        entry.blocks = held
            .iter()
            .flat_map(|pending| pending.entry.blocks.iter().cloned())
            .collect();
        Pending {
            hash: self.hosts.claude_message_hash(&entry.message()),
            entry,
            pieces: held
                .iter()
                .map(|pending| pending.entry.blocks.len())
                .collect(),
        }
    }

    /// Write the entries of a move after a border with the marker between them, and a request
    /// record for each side: Claude Code sends only what follows its newest marker.
    fn finish_placed(mut self) -> io::Result<Finished> {
        let placed = self.list.place()?;
        self.held.extend(self.pending.take());
        let held = std::mem::take(&mut self.held);
        let (tail_source, tail_role, tail_has_tools) = match held.last() {
            Some(newest) => (
                newest.entry.source.clone(),
                Some(newest.entry.role),
                newest.entry.has_tools(),
            ),
            None => (None, None, false),
        };
        let mut cut = None;
        let mut settled = None;
        if let Some((placed, through)) = placed {
            let mut marker = None;
            let mut from = 0;
            for (at, pending) in held.iter().enumerate() {
                let last = at + 1 == held.len();
                let cut = placed.marker == Some(at);
                let goes_on = !last
                    && !cut
                    && pending.entry.role == Role::User
                    && held[at + 1].entry.role == Role::User;
                if goes_on {
                    continue;
                }
                if from == at {
                    self.write_carried(pending)?;
                } else {
                    let joined = self.joined(&held[from..=at]);
                    self.write_carried(&joined)?;
                }
                from = at + 1;
                if !cut && !last {
                    continue;
                }
                let time = pending.entry.time_ms;
                self.write_request(time)?;
                if cut {
                    marker = Some(self.write_boundary(time, placed.checkpoint)?);
                    self.after_marker = true;
                }
            }
            cut = through;
            settled = Some(Settled {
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
        Ok(Finished {
            after_border: settled,
            list: self.list,
            cut,
            tail_source,
            tail_role,
            tail_has_tools,
        })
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
        if self.list.detailed() {
            return self.finish_placed();
        }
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
                    None,
                )?;
            }
            self.write_boundary(at, checkpoint)?;
            self.write_entry(&pending.entry, &[])?;
            // A user tail can share a physical row run with the marker records, so
            // its standalone body needn't have a matching conversation-row hash.
            self.blob(&pending)?;
            Self::request(
                &mut self.out,
                self.id,
                at,
                &[pending.hash],
                &self.format,
                None,
            )?;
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
            after_border: None,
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
        let mut row = json!({"type": "api-request-blob", "sessionId": self.id,
            "hash": pending.hash, "message": pending.entry.message()});
        if !pending.pieces.is_empty() {
            row[MOVED_PIECES] = json!(pending.pieces);
        }
        self.line(&row)
    }

    fn request(
        out: &mut W,
        session: Uuid,
        at: u64,
        tail: &impl Serialize,
        format: &ClaudeJournalFormat,
        first_after_border: Option<u64>,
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
            /// Tells the reader of this file that the move's list numbers these messages.
            /// Claude Code puts an effort control among them, which must take no number.
            #[serde(skip_serializing_if = "std::ops::Not::not")]
            moved_after_border: bool,
            /// Earlier translated files keep their original, unqualified ids.
            #[serde(skip_serializing_if = "std::ops::Not::not")]
            journal_scoped_ids: bool,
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
            moved_after_border: first_after_border.is_some(),
            journal_scoped_ids: first_after_border.is_some_and(|first| first > 1),
        };
        bounded_json(&mut *out, &row, format.line_limit - 1)?;
        out.write_all(b"\n")
    }

    fn write_entry(&mut self, entry: &Entry, pieces: &[usize]) -> io::Result<()> {
        match entry.role {
            Role::User => {
                let mut row = self.base("user", entry.time_ms);
                row["promptId"] = json!(Uuid::new_v4());
                row["message"] = entry.message();
                if !pieces.is_empty() {
                    row[MOVED_PIECES] = json!(pieces);
                }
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

    /// Write a compaction marker, and answer its id.
    fn write_boundary(&mut self, time_ms: u64, checkpoint: u64) -> io::Result<String> {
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
        Ok(id)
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
