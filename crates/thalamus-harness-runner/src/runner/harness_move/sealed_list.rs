//! The move list of a chat whose closed messages stay in sealed files: version 2 of the
//! compaction contract's list. It holds the destination's own entries after the
//! border and says for each one which parts of which source entries it was made from, so
//! that the compaction provider can carry its edits over to the new part ids.
//!
//! The translators say what each destination row took ([`Share`]). The rows themselves,
//! and the source's parts, come from the mapping `session.entries` is served with, never
//! from a second one: a provider compares them with what it reads later. Before the move
//! can be committed, [`compare`] maps the staged messages once more, from the bytes the
//! destination will read, and holds them against the list.

use super::{
    beside,
    mapping::{CallIds, Source},
    spool::Spool,
    unavailable, Refusal, CLAUDE_CODE,
};
use crate::neutral::reply_text::Cleaning;
use crate::neutral::{self, mapping::map_numbered_rows, Known};
use crate::runner::closed::Bodies;
use crate::runner::thinking;
use crate::runner_snapshot::display::Delivery;
use cortexkit_role_compaction::move_list::{
    EntryRef, MoveList, MoveRow, SourceAttachment, SourceEntry, SourcePart,
};
use cortexkit_role_compaction::part::{Part, PartBody, ToolStatus};
use cortexkit_role_compaction::read::Entry;
use cortexkit_role_llm_runner::harness_move as package;
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::Range;
use std::sync::Arc;
use thalamus_harness::ledger::delivery_text_sha256;

/// The blocks of a mapped message that come from one source message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Blocks {
    pub source: Source,
    pub blocks: Range<usize>,
    /// The source's parts among them. A result's block is no part of its own: it belongs
    /// to its call's.
    pub parts: Vec<BlockPart>,
}

/// The source part a block was made from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockPart {
    pub block: usize,
    pub part: String,
    /// For a call: the source ids of its result's attachments, each with its position in
    /// the mapped result.
    pub attachments: Vec<(String, usize)>,
}

impl BlockPart {
    pub fn new(block: usize, part: impl Into<String>) -> Self {
        Self {
            block,
            part: part.into(),
            attachments: Vec::new(),
        }
    }
}

impl Blocks {
    /// The same blocks after `by` others.
    pub fn shifted(mut self, by: usize) -> Self {
        self.blocks = self.blocks.start + by..self.blocks.end + by;
        for part in &mut self.parts {
            part.block += by;
        }
        self
    }

    /// What a destination row took when it holds these blocks as the parts `ids`, by block.
    pub fn share(&self, ids: &[Option<String>]) -> Share {
        Share {
            source: self.source.clone(),
            parts: self
                .parts
                .iter()
                .filter_map(|part| {
                    Some(Carried {
                        part: part.part.clone(),
                        to: ids.get(part.block)?.clone()?,
                        attachments: part
                            .attachments
                            .iter()
                            .map(|(id, to)| (id.clone(), to.to_string()))
                            .collect(),
                    })
                })
                .collect(),
        }
    }
}

/// What one destination row took from one source message: some of its parts, or only the
/// results it holds, which are parts of their calls and so of no message of their own.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Share {
    pub source: Source,
    pub parts: Vec<Carried>,
}

impl Share {
    pub fn results(source: Source) -> Self {
        Self {
            source,
            parts: Vec::new(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Carried {
    /// The source part's id.
    pub part: String,
    /// The id of the part it became in the destination row.
    pub to: String,
    /// The ids of a call's attachments, at the source and in the destination row.
    pub attachments: Vec<(String, String)>,
}

impl Carried {
    pub fn new(part: impl Into<String>, to: impl Into<String>) -> Self {
        Self {
            part: part.into(),
            to: to.into(),
            attachments: Vec::new(),
        }
    }
}

/// A source entry's parts, with what the comparison holds against the destination's.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct Origin {
    ordinal: u64,
    mid: String,
    parts: Vec<OriginPart>,
}

#[derive(Clone, Debug, PartialEq)]
struct OriginPart {
    id: String,
    body: Kind,
    /// The beginning of its text or output ([`words`]).
    words: Option<String>,
    attachments: Vec<String>,
}

#[derive(Clone, Debug, PartialEq)]
enum Kind {
    Text,
    Reasoning,
    Tool {
        call: String,
        renamed: Option<String>,
        finished: bool,
    },
    Other,
}

/// The first written line of `text`, or its beginning. A translator may add words before or
/// after a text or an output, never change the line itself.
fn words(text: &str) -> Option<String> {
    let line = text.lines().map(str::trim).find(|line| !line.is_empty())?;
    Some(line.chars().take(200).collect())
}

impl Origin {
    fn new(ordinal: u64, entry: &Entry) -> Self {
        let mut ids = CallIds::default();
        let parts = entry
            .parts
            .iter()
            .map(|part| {
                let (body, words, attachments) = match &part.body {
                    // An attached text file's part is the file with the host's words around
                    // it, and a destination has other words for it.
                    PartBody::Text { .. } if part.id.starts_with("file:") => {
                        (Kind::Other, None, Vec::new())
                    }
                    PartBody::Text { text } => (Kind::Text, words(text), Vec::new()),
                    PartBody::Reasoning { text, .. } => {
                        (Kind::Reasoning, text.as_deref().and_then(words), Vec::new())
                    }
                    PartBody::Tool(tool) => (
                        origin_call(
                            &mut ids,
                            &entry.mid,
                            &part.id,
                            &tool.call_id,
                            finished(&tool.status),
                        ),
                        // A failed call stored without an error reads as `null`.
                        tool.output
                            .as_deref()
                            .filter(|output| *output != "null")
                            .and_then(words),
                        tool.attachments()
                            .iter()
                            .map(|attachment| attachment.id.clone())
                            .collect(),
                    ),
                    _ => (Kind::Other, None, Vec::new()),
                };
                OriginPart {
                    id: part.id.clone(),
                    body,
                    words,
                    attachments,
                }
            })
            .collect();
        Self {
            ordinal,
            mid: entry.mid.clone(),
            parts,
        }
    }

    /// What a message in a move package holds, for the comparison with the translated rows. A
    /// part that its source no longer sent to the model is listed, but the translation may leave
    /// it out. Reasoning that stood only beside the message isn't: the source's
    /// `session.entries` has no such part, and only apps may learn of it.
    fn packaged(entry: &package::Entry) -> Self {
        let mut ids = CallIds::default();
        let parts = entry
            .parts
            .iter()
            .filter(|part| !thinking::is_beside(part.id()))
            .map(|part| {
                let (body, words, attachments, omitted) = match part {
                    package::Part::Text(text) => {
                        (Kind::Text, words(&text.text), Vec::new(), text.omitted)
                    }
                    package::Part::Reasoning(reasoning) => (
                        Kind::Reasoning,
                        reasoning.text.as_deref().and_then(words),
                        Vec::new(),
                        reasoning.omitted,
                    ),
                    package::Part::Tool(tool) => (
                        origin_call(
                            &mut ids,
                            &entry.source_mid,
                            part.id(),
                            &tool.call_id,
                            tool.status != package::ToolStatus::Running,
                        ),
                        packaged_output(tool).and_then(words),
                        tool.attachments
                            .iter()
                            .flatten()
                            .map(|attachment| match attachment {
                                package::Attachment::File(file) => file.id.clone(),
                                package::Attachment::Opaque(opaque) => opaque.id.clone(),
                                _ => String::new(),
                            })
                            .collect(),
                        tool.omitted,
                    ),
                    _ => (Kind::Other, None, Vec::new(), false),
                };
                OriginPart {
                    id: part.id().to_owned(),
                    body: if omitted { Kind::Other } else { body },
                    words,
                    attachments,
                }
            })
            .collect();
        Self {
            ordinal: entry.source_entry,
            mid: entry.source_mid.clone(),
            parts,
        }
    }

    fn listed(&self, parts: Vec<SourcePart>) -> SourceEntry {
        SourceEntry::new(EntryRef::new(self.ordinal, self.mid.clone()), parts)
    }
}

fn origin_call<'a>(
    ids: &mut CallIds<'a>,
    mid: &str,
    part: &str,
    call: &'a str,
    finished: bool,
) -> Kind {
    let renamed = match ids.id(mid, part, call) {
        std::borrow::Cow::Owned(id) => Some(id),
        std::borrow::Cow::Borrowed(_) => None,
    };
    Kind::Tool {
        call: call.to_owned(),
        renamed,
        finished,
    }
}

/// The text a call's result begins with, however the package stores the result.
fn packaged_output(tool: &package::ToolPart) -> Option<&str> {
    let mut parts = tool.output_parts.iter().flatten();
    tool.output.as_deref().or_else(|| {
        parts.find_map(|part| match part {
            package::ResultPart::Text(text) => Some(text.text.as_str()),
            _ => None,
        })
    })
}

fn finished(status: &ToolStatus) -> bool {
    matches!(status, ToolStatus::Completed | ToolStatus::Error)
}

/// Rows mapped to entries a reply at a time: a call's results stand between its reply and
/// the next one on every harness, so no more rows than those have to be held.
struct Mapper {
    harness: &'static str,
    rows: Vec<(u64, Arc<Value>)>,
}

impl Mapper {
    fn new(harness: &'static str) -> Self {
        Self {
            harness,
            rows: Vec::new(),
        }
    }

    fn push(&mut self, ordinal: u64, row: Arc<Value>) -> Result<Vec<Mapped>, Refusal> {
        let reply = row["type"] == "assistant"
            || matches!(row["role"].as_str(), Some("assistant" | "model"));
        let done = if reply { self.take()? } else { Vec::new() };
        self.rows.push((ordinal, row));
        Ok(done)
    }

    fn take(&mut self) -> Result<Vec<Mapped>, Refusal> {
        let rows = std::mem::take(&mut self.rows);
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let bodies: Vec<&Value> = rows.iter().map(|(_, row)| &**row).collect();
        // The rows have the text that the source serves: what it has of section signs stays.
        let served = Known {
            signs_after: Some(0),
            ..Known::default()
        };
        let mut entries: HashMap<String, Entry> = map_rows(self.harness, &bodies, &served, 1)?
            .into_iter()
            .map(|entry| (entry.mid.clone(), entry))
            .collect();
        Ok(rows
            .iter()
            .map(|(ordinal, row)| {
                let mid = row["id"].as_str().unwrap_or_default();
                let entry = entries.remove(mid).map(|mut entry| {
                    entry.ordinal = *ordinal;
                    entry
                });
                Mapped {
                    ordinal: *ordinal,
                    mid: mid.to_owned(),
                    entry,
                }
            })
            .collect())
    }
}

struct Mapped {
    ordinal: u64,
    mid: String,
    /// None for a stored row that `session.entries` doesn't serve.
    entry: Option<Entry>,
}

/// `rows` as `session.entries` maps them.
fn map_rows<R: std::borrow::Borrow<Value>>(
    harness: &str,
    rows: &[R],
    known: &Known,
    first: u64,
) -> Result<Vec<Entry>, Refusal> {
    map_numbered_rows(harness, rows, known, first, 0)
        .map(|(entries, _)| entries)
        .map_err(|error| unavailable(format!("a moved message can't be read back: {error:?}")))
}

/// What a translation collects for its list while it walks the source.
pub struct Detail {
    harness: &'static str,
    rows: Vec<Value>,
    /// What each row took, beside `rows`.
    shares: Vec<Vec<Share>>,
    read: Mapper,
    origins: Vec<Origin>,
    /// The ids of the source's entries after the border, in order.
    pub(super) moved: Vec<String>,
    /// The harness's own messages of these entries. What stands beside them is read with them.
    pub(super) bodies: Bodies,
    /// What stands beside these entries, when the package they came in is all that says it.
    pub(super) told: beside::Sources,
    /// The digests a send's text can have in each text of a user message with several, by
    /// message and part: the text's own, and that of the words inside Claude Code's wrapper
    /// around a message sent during a turn.
    texts: HashMap<String, HashMap<String, Vec<String>>>,
    /// The highest part number up to the border.
    tag: u64,
    /// The number of the message the source's view cuts at.
    pub(super) cut: u64,
    /// What the destination's record says of section signs (`Store::moved_signs`).
    signs: Option<u64>,
}

/// What the destination's rows say together, once the last one is in.
pub(super) struct Placed {
    /// The row the harness's marker stands after, counted from the first one.
    pub marker: Option<usize>,
    /// The highest part number up to the marker, or up to the border without one.
    pub checkpoint: u64,
    /// The newest row's own numbers, the highest one of all, and its digest.
    pub numbers: super::Numbers,
    pub high: u64,
    pub digest: cortexkit_role_compaction::Digest,
}

impl Detail {
    /// `source` is the harness whose rows [`Self::source`] gets, `None` when the messages come
    /// from a package ([`Self::message`]).
    pub(super) fn new(
        source: Option<&'static str>,
        destination: &'static str,
        tag: u64,
        signs: Option<u64>,
    ) -> Self {
        Self {
            tag,
            cut: 0,
            signs,
            harness: destination,
            rows: Vec::new(),
            shares: Vec::new(),
            read: Mapper::new(source.unwrap_or_default()),
            origins: Vec::new(),
            moved: Vec::new(),
            bodies: Bodies::new(),
            told: beside::Sources::new(),
            texts: HashMap::new(),
        }
    }

    /// The source's entry `ordinal`, as its harness serves the row.
    pub(super) fn source(&mut self, ordinal: u64, row: Arc<Value>) -> Result<(), Refusal> {
        if row["message"]["role"] == "user" {
            let mut texts: HashMap<String, Vec<String>> = HashMap::new();
            for (index, block) in row["message"]["content"]
                .as_array()
                .into_iter()
                .flatten()
                .enumerate()
            {
                if let Some(text) = block["text"].as_str().filter(|_| block["type"] == "text") {
                    // Claude Code ends a text with a line feed when another one follows it.
                    let sent = [Some(text), text.strip_suffix('\n')];
                    let digests = sent.iter().flatten().copied().map(delivery_text_sha256);
                    texts.insert(index.to_string(), digests.collect());
                }
            }
            if texts.len() > 1 {
                let codec = crate::runner::store::entry_codec::for_harness(CLAUDE_CODE)
                    .map_err(unavailable)?;
                for (words, frame) in codec.steer_frames(&row["message"], true) {
                    texts
                        .entry(frame.part.to_string())
                        .or_default()
                        .push(delivery_text_sha256(words));
                }
                let mid = row["id"].as_str().unwrap_or_default();
                self.texts.insert(mid.to_owned(), texts);
            }
        }
        if let Some(mid) = row["id"].as_str() {
            self.bodies.insert(mid.to_owned(), row.clone());
        }
        let done = self.read.push(ordinal, row)?;
        self.read_entries(done);
        Ok(())
    }

    fn read_entries(&mut self, mapped: Vec<Mapped>) {
        self.origins
            .extend(mapped.into_iter().map(|row| match row.entry {
                Some(entry) => Origin::new(row.ordinal, &entry),
                None => Origin {
                    ordinal: row.ordinal,
                    mid: row.mid,
                    parts: Vec::new(),
                },
            }));
    }

    /// The source's next entry, when it comes from a move package instead of its harness.
    /// `slots` is the message's original layout, which the facts count by.
    pub(super) fn message(&mut self, entry: &package::Entry, slots: &[package::OriginalSlot]) {
        if entry.role == package::Role::User {
            let frames = entry.facts.as_ref().map(|facts| {
                let several = facts.host_frames.iter().flatten();
                (facts.host_frame.iter().chain(several)).collect::<Vec<_>>()
            });
            let place = |at| {
                let part = package::OriginalSlot::Part(at);
                let place = slots.iter().position(|slot| *slot == part)?;
                u32::try_from(place).ok()
            };
            let mut texts: HashMap<String, Vec<String>> = HashMap::new();
            for (at, part) in entry.parts.iter().enumerate() {
                let package::Part::Text(text) = part else {
                    continue;
                };
                let digests = texts.entry(text.id.clone()).or_default();
                digests.push(delivery_text_sha256(&text.text));
                let framed = frames.iter().flatten();
                let framed = framed.filter(|frame| Some(frame.part) == place(at));
                digests.extend(framed.filter_map(|frame| {
                    let end = text.text.len().checked_sub(frame.tail_bytes as usize)?;
                    let own = text.text.get(frame.head_bytes as usize..end)?;
                    Some(delivery_text_sha256(own))
                }));
            }
            if texts.len() > 1 {
                self.texts.insert(entry.source_mid.clone(), texts);
            }
        }
        self.origins.push(Origin::packaged(entry));
    }

    /// The destination's next entry, as its harness will serve the row, and what it took. A
    /// share whose source has no number in the chat names nothing the provider knows.
    pub(super) fn row(&mut self, row: Value, shares: Vec<Share>) {
        let mut taken: Vec<Share> = Vec::with_capacity(shares.len());
        for share in shares {
            match taken.iter_mut().find(|own| own.source == share.source) {
                Some(own) => own.parts.extend(share.parts),
                None if share.source.ordinal.is_some() => taken.push(share),
                None => {}
            }
        }
        self.rows.push(row);
        self.shares.push(taken);
    }

    /// The newest row's place among the rows.
    pub(super) fn last_row(&self) -> usize {
        self.rows.len().saturating_sub(1)
    }

    /// Name the pictures of the result of `call`, which row `row` made, as the destination
    /// does. `places` gives each picture's place in the mapped result and its name there. A
    /// source whose results are messages of their own names a picture by its place in the mapped
    /// result. The other sources have already said which of the call's pictures stands where.
    pub(super) fn name_pictures(&mut self, row: usize, call: &str, places: Vec<(String, String)>) {
        let carried = self
            .shares
            .get_mut(row)
            .into_iter()
            .flatten()
            .flat_map(|share| &mut share.parts)
            .find(|carried| carried.to == call);
        if let Some(carried) = carried {
            carried.attachments = if carried.attachments.is_empty() {
                places
            } else {
                let places: HashMap<_, _> = places.into_iter().collect();
                std::mem::take(&mut carried.attachments)
                    .into_iter()
                    .filter_map(|(id, at)| Some((id, places.get(&at)?.clone())))
                    .collect()
            };
        }
    }

    /// Where the marker stands and how the rows are numbered; `None` without a row.
    ///
    /// The marker stands where the provider's first view cuts, so that both agree from the
    /// start: after the last row up to which every row comes only from messages the source's
    /// view covers, and no call is parted from its result. A row that joins a covered message
    /// with a later one stays visible whole. This reads the same lists the provider gets.
    pub(super) fn place(&mut self) -> Result<Option<Placed>, Refusal> {
        let read = self.read.take()?;
        self.read_entries(read);
        let known = Known {
            signs_after: self.signs,
            ..Known::default()
        };
        let mut entries = map_rows(self.harness, &self.rows, &known, 1)?;
        if entries.len() != self.rows.len() {
            return Err(unavailable("a moved message isn't an entry of its harness"));
        }
        neutral::number(self.tag, &mut entries);
        let Some(newest) = entries.last() else {
            return Ok(None);
        };
        let listed = self.listed(entries.len());
        let mut kept = listed.iter();
        let covered = match self.cut {
            // The view covers nothing, not even a row that no source message stands behind.
            0 => 0,
            cut => kept
                .position(|sources| sources.iter().any(|source| source.ordinal > cut))
                // The first view always keeps the newest answer, even if a
                // summary covers it. It may be the only row after the border.
                .unwrap_or(entries.len() - 1),
        };
        let answered = answered(&self.rows);
        let marker = (0..covered).rev().find(|at| {
            !answered
                .iter()
                .any(|(call, result)| call <= at && at < result)
        });
        let tags = |entries: &[Entry]| {
            entries
                .iter()
                .flat_map(|entry| entry.parts.iter().filter_map(|part| part.tag))
                .max()
                .unwrap_or(self.tag)
        };
        let count = neutral::numbered_parts(newest);
        let high = tags(&entries);
        Ok(Some(Placed {
            marker,
            checkpoint: marker.map_or(self.tag, |at| tags(&entries[..=at])),
            numbers: (count > 0).then(|| (high + 1 - count, high)),
            high,
            digest: newest.digest.clone(),
        }))
    }

    pub(super) fn tag(&self) -> u64 {
        self.tag
    }

    /// The id of row `at`.
    pub(super) fn mid(&self, at: usize) -> &str {
        self.rows[at]["id"].as_str().unwrap_or_default()
    }

    /// Give each row of a user message that became several the marks of the sends its text
    /// came from. A row without its message's marks would show a module's words as the
    /// person's own. The message's facts are in `spool` by its own id, which only its first
    /// row stands for.
    fn split_marks(&self, spool: &Spool) -> Result<(), Refusal> {
        let mut rows: BTreeMap<&str, Vec<(&str, Vec<&str>)>> = BTreeMap::new();
        for (row, shares) in self.rows.iter().zip(&self.shares) {
            let user = matches!(row["type"].as_str(), Some("user")) || row["role"] == "user";
            for share in shares
                .iter()
                .filter(|share| user && !share.parts.is_empty())
            {
                let parts = share.parts.iter().map(|part| part.part.as_str()).collect();
                rows.entry(&share.source.mid)
                    .or_default()
                    .push((row["id"].as_str().unwrap_or_default(), parts));
            }
        }
        for (mid, rows) in rows.into_iter().filter(|(_, rows)| rows.len() > 1) {
            let mut sends = spool.deliveries(mid).map_err(unavailable)?;
            let Some(message) = sends.first().cloned() else {
                continue;
            };
            let texts = self.texts.get(mid);
            let mut marks: Vec<Vec<Delivery>> = rows
                .iter()
                .map(|(_, parts)| {
                    let digests: Vec<&String> = parts
                        .iter()
                        .filter_map(|part| texts?.get(*part))
                        .flatten()
                        .collect();
                    let own = sends.iter().position(|send| {
                        send.text_sha256
                            .as_ref()
                            .is_some_and(|digest| digests.contains(&digest))
                    });
                    vec![match own {
                        Some(at) => sends.remove(at),
                        // The message was shown with its first send's marks.
                        None => Delivery {
                            text_sha256: None,
                            ..message.clone()
                        },
                    }]
                })
                .collect();
            // A send names one message: its keys stay with the first row.
            for further in marks.iter_mut().skip(1).flatten() {
                further.send_id = None;
                further.client_message_id = None;
            }
            marks[0].append(&mut sends);
            for (at, ((row, _), marks)) in rows.iter().zip(&marks).enumerate() {
                spool
                    .set_deliveries(mid, (at > 0).then_some(*row), marks)
                    .map_err(unavailable)?;
            }
        }
        Ok(())
    }

    /// The list's rows and the source's entries behind them, once everything is translated
    /// and the sends of the source's messages are in `spool`. `sources` tell what stands beside
    /// each of these messages; what the rows get of it goes into the spool, too.
    pub(super) fn finish(
        mut self,
        spool: &Spool,
        sources: &beside::Sources,
        numbering: Numbering,
    ) -> Result<Rows, Refusal> {
        let read = self.read.take()?;
        self.read_entries(read);
        self.split_marks(spool)?;
        let sends = spool.message_facts().map_err(unavailable)?;
        let rows = beside::Rows {
            harness: self.harness,
            rows: &self.rows,
            shares: &self.shares,
        };
        let beside = beside::of(&rows, sources, &sends);
        spool.keep_beside(&beside).map_err(unavailable)?;
        let mut known = known(&self.rows, sends, numbering.owner.as_deref());
        known.signs_after = self.signs;
        known.written_at = beside
            .into_iter()
            .map(|message| (message.mid, message.written_at))
            .collect();
        let entries = numbering.number(self.harness, &self.rows, &known)?;
        if entries.len() != self.rows.len() {
            return Err(unavailable("a moved message isn't an entry of its harness"));
        }
        let messages = entries
            .iter()
            .zip(self.listed(entries.len()))
            .map(|(entry, source)| {
                let entry = (numbering.served)(entry);
                MoveRow::new(entry, (!source.is_empty()).then_some(source))
            })
            .collect();
        Ok(Rows {
            harness: self.harness,
            messages,
            origins: self.origins,
            known,
            numbering,
        })
    }

    /// For each destination entry, the source entries it lists, in the source's order.
    fn listed(&self, entries: usize) -> Vec<Vec<SourceEntry>> {
        let mut rows = vec![BTreeMap::new(); entries];
        let mut took: HashMap<u64, Vec<(usize, &Share)>> = HashMap::new();
        for (at, shares) in self.shares.iter().enumerate() {
            for share in shares {
                if let Some(ordinal) = share.source.ordinal {
                    took.entry(ordinal).or_default().push((at, share));
                }
            }
        }
        let mut last = 0;
        for origin in &self.origins {
            let Some(own) = took.get(&origin.ordinal) else {
                // No row took anything from this entry. The list names it all the same: a
                // provider must be able to tell "not carried" from "lost".
                if let Some(row) = rows.get_mut(last) {
                    let parts = origin
                        .parts
                        .iter()
                        .map(|part| SourcePart::new(part.id.clone(), Vec::new()));
                    row.insert(origin.ordinal, origin.listed(parts.collect()));
                }
                continue;
            };
            let carried: HashSet<&str> = own
                .iter()
                .flat_map(|(_, share)| share.parts.iter().map(|part| part.part.as_str()))
                .collect();
            for (nth, (at, share)) in own.iter().enumerate() {
                let parts = origin
                    .parts
                    .iter()
                    .filter_map(|part| {
                        let to: Vec<&Carried> = share
                            .parts
                            .iter()
                            .filter(|carried| carried.part == part.id)
                            .collect();
                        if !to.is_empty() {
                            return Some(part.listed(&to));
                        }
                        // A part without a counterpart is named once, in the entry's first row.
                        (nth == 0 && !carried.contains(part.id.as_str()))
                            .then(|| SourcePart::new(part.id.clone(), Vec::new()))
                    })
                    .collect();
                rows[*at].insert(origin.ordinal, origin.listed(parts));
                last = *at;
            }
        }
        rows.into_iter()
            .map(|row| row.into_values().collect())
            .collect()
    }
}

impl OriginPart {
    fn listed(&self, carried: &[&Carried]) -> SourcePart {
        let mut part = SourcePart::new(
            self.id.clone(),
            carried.iter().map(|carried| carried.to.clone()).collect(),
        );
        let attachments: Vec<SourceAttachment> = self
            .attachments
            .iter()
            .map(|id| {
                let to = carried
                    .iter()
                    .flat_map(|carried| &carried.attachments)
                    .filter(|(from, _)| from == id)
                    .map(|(_, to)| to.clone())
                    .collect();
                SourceAttachment::new(id.clone(), to)
            })
            .collect();
        // The contract sends them only when an id differs.
        if attachments
            .iter()
            .any(|attachment| attachment.to != [attachment.id.clone()])
        {
            part.attachments = Some(attachments);
        }
        part
    }
}

/// The places of each call among `rows` and of the row with its result, where that is another
/// one. OpenCode 2 stores a result with its call, so its rows have none.
fn answered(rows: &[Value]) -> Vec<(usize, usize)> {
    let mut calls: HashMap<&str, usize> = HashMap::new();
    let mut answered = Vec::new();
    for (at, row) in rows.iter().enumerate() {
        // Pi's result is a whole message, which names its call itself.
        if let Some(call) = row["message"]["toolCallId"].as_str() {
            answered.extend(calls.get(call).map(|call| (*call, at)));
            continue;
        }
        let blocks = row["message"]["content"].as_array();
        for part in blocks.or(row["parts"].as_array()).into_iter().flatten() {
            let call = part["functionCall"]["id"].as_str().or_else(|| {
                part["id"]
                    .as_str()
                    .filter(|_| matches!(part["type"].as_str(), Some("tool_use" | "toolCall")))
            });
            let result = part["functionResponse"]["id"]
                .as_str()
                .or_else(|| part["tool_use_id"].as_str());
            if let Some(call) = call {
                calls.insert(call, at);
            } else if let Some(call) = result.and_then(|id| calls.get(id)) {
                answered.push((*call, at));
            }
        }
    }
    answered
}

/// How the destination numbers its moved entries, and in which form it serves them.
pub(super) struct Numbering {
    /// The number of its first entry.
    pub first: u64,
    /// The highest part number up to the border.
    pub tag: u64,
    /// The module that owns the chat: its own prompts are no notices.
    pub owner: Option<String>,
    /// An entry as `session.entries` serves it in compact form.
    pub served: Box<dyn Fn(&Entry) -> Entry + Send + Sync>,
}

impl Numbering {
    fn number(&self, harness: &str, rows: &[Value], known: &Known) -> Result<Vec<Entry>, Refusal> {
        let mut entries = map_rows(harness, rows, known, self.first)?;
        neutral::number(self.tag, &mut entries);
        Ok(entries)
    }
}

/// What the runner will know about the moved rows besides their bodies. A session records its
/// pictures' sizes from its first message on, and a moved one starts with these. The marks of
/// the sends that wrote a message move with it.
fn known(rows: &[Value], facts: BTreeMap<String, Vec<Delivery>>, owner: Option<&str>) -> Known {
    let mut known = Known {
        media_sizes: rows
            .iter()
            .filter_map(|row| row["id"].as_str().map(str::to_owned))
            .collect(),
        ..Known::default()
    };
    let mut delivered = Vec::new();
    for (mid, sends) in facts {
        for (at, send) in sends.into_iter().enumerate() {
            known.sent.insert(mid.clone());
            // As everywhere, a message of several sends has the first one's mark or none.
            if let Some(agent) = send.marks.speaks_for.filter(|_| at == 0) {
                known.speaks_for.insert(mid.clone(), agent);
            }
            delivered.push(crate::runner::store::DeliveredMessage {
                mid: mid.clone(),
                sender: send.sender,
                template: send.template,
                keep: send.marks.keep,
                notice: send.marks.notice && send.notice_maps,
                from_app: send.client_message_id.is_some(),
            });
        }
    }
    known.notices = crate::runner::compaction::notice_origins(owner, delivered);
    known
}

/// The finished rows, and what the comparison holds the staged messages against.
pub(super) struct Rows {
    harness: &'static str,
    pub messages: Vec<MoveRow>,
    origins: Vec<Origin>,
    known: Known,
    numbering: Numbering,
}

impl Rows {
    /// The source's newest entry, or `None` when nothing is in use after the border.
    pub fn source_newest(&self) -> Option<EntryRef> {
        self.origins
            .last()
            .map(|origin| EntryRef::new(origin.ordinal, origin.mid.clone()))
    }
}

fn differs(source_entry: u64, why: &str) -> Refusal {
    Refusal::new(
        "harness_move_numbering_differs",
        &format!(
            "the moved messages don't match the source's from message {source_entry} on: {why}"
        ),
        Some(json!({"source_entry": source_entry})),
    )
}

/// The first member in which two entries differ, by name: the refusal goes to people and to
/// logs, so it never holds the content.
fn difference(staged: Option<&Entry>, listed: Option<&Entry>) -> Option<String> {
    let (staged, listed) = match (staged, listed) {
        (Some(staged), Some(listed)) => (json!(staged), json!(listed)),
        (None, None) => return None,
        (None, _) => return Some("a listed message wasn't written".into()),
        (_, None) => return Some("a written message isn't listed".into()),
    };
    let (staged, listed) = (staged.as_object()?, listed.as_object()?);
    staged
        .keys()
        .chain(listed.keys())
        .find(|member| staged.get(*member) != listed.get(*member))
        .map(|member| format!("`{member}` differs"))
}

/// The refusal of a list the contract's own check doesn't accept.
pub(super) fn check(list: &MoveList) -> Result<(), Refusal> {
    use cortexkit_role_compaction::move_list::{check, CheckError};
    check(list).map_err(|error| match error {
        CheckError::MessageIdRepeated { row } => {
            super::message_id_repeated(&list.messages[row].entry.mid)
        }
        CheckError::PartMapping { row }
        | CheckError::UnmappedPart { row }
        | CheckError::DestinationOrder { row }
        | CheckError::SourceIncomplete { row: Some(row) } => {
            differs(source_at(list, row), &error.to_string())
        }
        _ => differs(list.source_newest.ordinal, &error.to_string()),
    })
}

/// The source entry that row `at` of `list` starts with, or the last one before it.
fn source_at(list: &MoveList, at: usize) -> u64 {
    let own = list
        .messages
        .get(at)
        .and_then(|row| row.source.as_ref()?.first());
    own.or_else(|| {
        list.messages[..at.min(list.messages.len())]
            .iter()
            .rev()
            .find_map(|row| row.source.as_ref()?.last())
    })
    .map_or(list.sealed_through.ordinal + 1, |source| source.ordinal)
}

/// Hold the staged messages against the list, before the move can be committed. `staged` are
/// the rows as the destination will read them, in its order.
///
/// The list was made from what the translator meant to write. Here the destination's own
/// numbering of what was written must give the same entries, and each source part must have
/// become a part that says the same: a text the same text, a call the same call with its own
/// result. A result under the wrong call, which a reused call id makes possible, would
/// otherwise pass every count.
pub(super) fn compare(list: &MoveList, rows: &Rows, staged: &[Value]) -> Result<(), Refusal> {
    let entries = rows.numbering.number(rows.harness, staged, &rows.known)?;
    for at in 0..entries.len().max(list.messages.len()) {
        let staged = entries.get(at).map(|entry| (rows.numbering.served)(entry));
        let listed = list.messages.get(at).map(|row| &row.entry);
        if let Some(why) = difference(staged.as_ref(), listed) {
            return Err(differs(source_at(list, at), &why));
        }
    }
    let mut listed: HashMap<u64, Vec<(usize, &SourceEntry)>> = HashMap::new();
    for (at, row) in list.messages.iter().enumerate() {
        for source in row.source.iter().flatten() {
            listed.entry(source.ordinal).or_default().push((at, source));
        }
    }
    // Where the last call stands: calls keep their order.
    let mut call_at = None;
    for origin in &rows.origins {
        let differs = |why| differs(origin.ordinal, why);
        let own = listed
            .remove(&origin.ordinal)
            .ok_or_else(|| differs("the list leaves it out"))?;
        let mut seen = HashSet::new();
        for (at, source) in own {
            let entry = &entries[at];
            for part in &source.parts {
                let from = origin
                    .parts
                    .iter()
                    .find(|from| from.id == part.id)
                    .filter(|_| origin.mid == source.mid)
                    .ok_or_else(|| differs("the list names a part it doesn't have"))?;
                seen.insert(part.id.as_str());
                for to in &part.to {
                    let place = entry
                        .parts
                        .iter()
                        .position(|part| part.id == *to)
                        .ok_or_else(|| differs("the list names a part that wasn't written"))?;
                    if !from.became(&entry.parts[place], part) {
                        return Err(differs("a part became one that says something else"));
                    }
                    if matches!(from.body, Kind::Tool { .. }) {
                        if call_at.is_some_and(|before| before >= (at, place)) {
                            return Err(differs("a call changed its place"));
                        }
                        call_at = Some((at, place));
                    }
                }
                if part.to.is_empty() && matches!(from.body, Kind::Tool { .. }) {
                    return Err(differs("a call was left out"));
                }
            }
        }
        if origin
            .parts
            .iter()
            .any(|part| !seen.contains(part.id.as_str()))
        {
            return Err(differs("the list leaves out one of its parts"));
        }
    }
    if listed.is_empty() {
        Ok(())
    } else {
        Err(differs(
            list.source_newest.ordinal,
            "the list names a message the source doesn't have",
        ))
    }
}

impl OriginPart {
    /// Whether destination part `to` says what this part says. `listed` is the list's row
    /// for this part.
    fn became(&self, to: &Part, listed: &SourcePart) -> bool {
        // A model puts its `§N§` number in front of a reply. One side can have the reply as it
        // was written, and the other without the number, or without any section sign.
        let clean = |text: &str| Cleaning::EverySign.clean(text);
        let holds = |text: &str| {
            self.words.as_deref().is_none_or(|words| {
                text.contains(words) || clean(text).contains(clean(words).as_str())
            })
        };
        match (&self.body, &to.body) {
            (Kind::Text, PartBody::Text { text }) => holds(text),
            (Kind::Reasoning, PartBody::Reasoning { text, .. }) => {
                holds(text.as_deref().unwrap_or_default())
            }
            (
                Kind::Tool {
                    call,
                    renamed,
                    finished: done,
                },
                PartBody::Tool(tool),
            ) => {
                let attachments: HashSet<&str> = tool
                    .attachments()
                    .iter()
                    .map(|attachment| attachment.id.as_str())
                    .collect();
                let named = match &listed.attachments {
                    Some(listed) => {
                        listed.iter().map(|own| &own.id).eq(&self.attachments)
                            && listed
                                .iter()
                                .flat_map(|own| &own.to)
                                .all(|to| attachments.contains(to.as_str()))
                    }
                    None => self
                        .attachments
                        .iter()
                        .all(|id| attachments.contains(id.as_str())),
                };
                (tool.call_id == *call || renamed.as_ref() == Some(&tool.call_id))
                    && named
                    && (!done
                        || finished(&tool.status)
                            && holds(tool.output.as_deref().unwrap_or_default()))
            }
            (Kind::Other, PartBody::Text { .. } | PartBody::File(_)) => true,
            _ => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Antigravity's own messages have a reply with the number that the model wrote. Claude
    /// Code's mapping takes the number off.
    #[test]
    fn a_reply_became_the_same_reply_with_or_without_its_number() {
        let became = |from: &str, to: &str| {
            let part = OriginPart {
                id: "0".into(),
                body: Kind::Text,
                words: words(from),
                attachments: Vec::new(),
            };
            let body = PartBody::Text { text: to.into() };
            part.became(
                &Part::new("t0", body),
                &SourcePart::new("0", vec!["t0".into()]),
            )
        };
        assert!(became("§49562§ sent\n", "sent"));
        assert!(became("sent", "§49562§ sent\n"));
        assert!(became("§7§ Two lines\nof text", "§7§ Two lines\nof text"));
        assert!(!became("§49562§ sent\n", "something else"));
    }
}
