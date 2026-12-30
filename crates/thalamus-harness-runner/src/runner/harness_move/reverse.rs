//! Write a bounded stream of messages in Anthropic's form as an OpenCode 2 session import.

use super::{
    mapping::{self, Role, Row, Source},
    move_hosts::MoveHosts,
    move_in::Model,
    result_cuts::{MappedCut, SourceCuts},
    sealed_list::{BlockPart, Blocks, Share},
    transcript::{Finished, MoveList, Position, Settled},
    Direction, Leaving, Numbers,
};
use cortexkit_role_llm_runner::tool_result_limit::ResultCut;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, io, io::Write};
use uuid::Uuid;

pub struct Transcript<'a, W> {
    out: W,
    hosts: &'a dyn MoveHosts,
    source_ref: &'a str,
    native: String,
    folder: &'a str,
    model: Value,
    source_model: Value,
    cut: Option<Position>,
    list: MoveList,
    pending: Option<Pending>,
    /// The rows of a move after a border: where the marker stands between them is known
    /// only once the last one is in.
    held: Vec<Value>,
    wrote_row: bool,
    broca: bool,
}

struct Pending {
    /// `None` for a further text of the message the row before it names.
    source: Option<Source>,
    role: Role,
    has_tools: bool,
    row: Value,
    bytes: usize,
    /// The calls of this assistant row whose completed results carry recorded cut counts.
    cuts: Vec<(String, ResultCut)>,
    /// What this row took from the source's messages.
    shares: Vec<Share>,
}

impl<'a, W: Write> Transcript<'a, W> {
    /// What a move after a border collects for its list.
    pub(super) fn detail(&mut self) -> Option<&mut super::sealed_list::Detail> {
        self.list.detail.as_deref_mut()
    }

    pub(super) fn spool(&self) -> &super::spool::Spool {
        &self.list.messages
    }

    pub fn new(
        mut out: W,
        source_ref: &'a str,
        id: Uuid,
        source: impl Into<Leaving<'a>>,
        target: &Model,
        list: MoveList,
        hosts: &'a dyn MoveHosts,
    ) -> io::Result<Self> {
        let native = Direction::ToOpenCode.native(id);
        let source = source.into();
        let folder = source.project_root;
        let model = json!({"providerID":target.provider,"id":target.model});
        let source_model = source.model.map_or_else(
            || json!({"providerID":"anthropic","id":"claude-code"}),
            |model| json!({"providerID":model.provider,"id":model.id}),
        );
        let at = source.last_activity;
        let info = json!({"id":native,"projectID":"global","location":{"directory":folder},
            "agent":hosts.opencode_default_agent(),"model":model,"time":{"created":at,"updated":at},
            "tokens":zero_tokens(),"cost":0});
        out.write_all(b"{\"info\":")?;
        serde_json::to_writer(&mut out, &info)?;
        out.write_all(b",\"messages\":[")?;
        Ok(Self {
            out,
            hosts,
            source_ref,
            native,
            folder,
            model,
            source_model,
            cut: None,
            list,
            pending: None,
            held: Vec::new(),
            wrote_row: false,
            broca: false,
        })
    }

    pub fn for_broca(mut self) -> Self {
        self.broca = true;
        self
    }

    /// Whether this export carries recorded tool-result cut counts. A Model Runner export
    /// carries none: only an OpenCode 2 import's destination reads them.
    pub fn carries_cuts(&self) -> bool {
        !self.broca
    }

    /// Whether the rows go to Model Runner instead of a session of this runner.
    pub(super) fn is_for_broca(&self) -> bool {
        self.broca
    }

    pub fn push(&mut self, source: Source, row: Option<&Value>) -> io::Result<()> {
        self.push_counted(source, row, &SourceCuts::new())
    }

    /// [`Self::push`] for a source row whose result parts a Claude Code intake bound to
    /// recorded cut counts, by display part key ([`super::result_cuts::claude_cuts`]).
    /// Each count goes to the one OpenCode 2 tool part this mapper completes with that
    /// part's result. A bound part this row doesn't hold as a result, or a result whose
    /// tool part can't be told apart, refuses the move.
    pub fn push_counted(
        &mut self,
        source: Source,
        row: Option<&Value>,
        cuts: &SourceCuts,
    ) -> io::Result<()> {
        // Model Runner's map only names compaction entries; a runner-only row needs
        // neither a map row nor an exported placeholder for it to point to.
        if self.broca && source.ordinal.is_none() {
            return Ok(());
        }
        let Some(row) = row.filter(|row| row["type"] == "message") else {
            if !cuts.is_empty() {
                return Err(unmatched_cut(&source.mid));
            }
            self.missing(source, false)?;
            return Ok(());
        };
        let message = &row["message"];
        // The codec names a result part exactly as the source's intake named it when it
        // bound the counts.
        let parts: BTreeMap<String, &str> = if cuts.is_empty() {
            BTreeMap::new()
        } else {
            crate::runner::store::entry_codec::for_harness(crate::runner::host::CLAUDE_CODE)
                .map_err(io::Error::other)?
                .result_parts(message)
                .into_iter()
                .map(|part| (part.part, part.tool_call_id))
                .collect()
        };
        let mut counted = Vec::with_capacity(cuts.len());
        for (part, bound) in cuts {
            let answers = parts.get(part).filter(|call| {
                message["role"] == "user"
                    && bound
                        .call_key
                        .split_once('/')
                        .is_some_and(|(answer, id)| !answer.is_empty() && id == **call)
            });
            let (Some(call), Ok(block)) = (answers, part.parse()) else {
                return Err(unmatched_cut(&source.mid));
            };
            counted.push(MappedCut {
                call_id: (*call).to_owned(),
                block,
                cut: bound.cut,
            });
        }
        self.row(claude_row(source, row, counted))
    }

    /// Take one row of the pivot that every source is turned into. The results of a reply's
    /// calls stand in the entry right after it.
    pub(super) fn row(&mut self, row: Row) -> io::Result<()> {
        match row {
            // A message without a row of its own waits here for the row being written.
            Row::FlushDeferred => Ok(()),
            Row::NoEntry { source, merged } => self.missing(source, merged),
            Row::Entry(entry) => match entry.role {
                Role::Assistant => self.reply(entry),
                Role::User => self.user(entry),
            },
        }
    }

    fn reply(&mut self, entry: mapping::Entry) -> io::Result<()> {
        let (parts, origins) = assistant_parts(&entry.blocks, entry.time_ms, self.hosts)?;
        if parts.is_empty() {
            return match entry.source {
                Some(source) => self.missing(source, false),
                None => Ok(()),
            };
        }
        let has_tools = parts.iter().any(|part| part["type"] == "tool");
        let finish = if has_tools { "tool-calls" } else { "stop" };
        let model = match (&entry.provider, &entry.model) {
            (Some(provider), Some(model)) => json!({"providerID":provider,"id":model}),
            _ => self.source_model.clone(),
        };
        let row = json!({"type":"assistant","model":model,
            "agent":self.hosts.opencode_default_agent(),
            "finish":finish,"tokens":zero_tokens(),"cost":0,"content":parts});
        let held: Vec<_> = origins
            .into_iter()
            .enumerate()
            .map(|(to, block)| (block, to.to_string()))
            .collect();
        let shares = shares(&entry, &held);
        self.entry(
            entry.source,
            Role::Assistant,
            has_tools,
            row,
            entry.time_ms,
            shares,
        )
    }

    fn user(&mut self, entry: mapping::Entry) -> io::Result<()> {
        let mut results = Vec::new();
        for (index, block) in entry.blocks.iter().enumerate() {
            if block["type"] == "tool_result" {
                let cut = entry.cuts.iter().find(|counted| counted.block == index);
                self.tool_result(block, entry.time_ms, cut.map(|counted| counted.cut))?;
                results.push(index);
            }
        }
        if let Some(pending) = self.pending.as_mut() {
            let storing = entry
                .from
                .iter()
                .filter(|from| results.iter().any(|result| from.blocks.contains(result)));
            pending
                .shares
                .extend(storing.map(|from| Share::results(from.source.clone())));
        }
        let (text, files) = user_content(&entry.blocks);
        if text.is_empty() && files.is_empty() {
            return match entry.source {
                Some(source) => self.missing(source, !results.is_empty()),
                None => Ok(()),
            };
        }
        if self.list.detailed() {
            return self.user_rows(entry);
        }
        // OpenCode lands mid-turn user input as its own user row after
        // the assistant whose parts hold the completed calls.
        let mut row = json!({"type":"user","text":text});
        if !files.is_empty() {
            row["files"] = json!(files);
        }
        let share = entry.source.clone().map(Share::results);
        self.entry(
            entry.source,
            Role::User,
            false,
            row,
            entry.time_ms,
            share.into_iter().collect(),
        )
    }

    /// The rows of a user message with a border: OpenCode's user row holds one text, so each
    /// further text becomes a row of its own right after the first, which has the files. Every
    /// text so keeps its own number and the edits made to it.
    fn user_rows(&mut self, mut entry: mapping::Entry) -> io::Result<()> {
        let at = entry.time_ms;
        let source = entry.source.take();
        let mut texts = user_texts(&entry.blocks).into_iter();
        let mut files = Vec::new();
        let mut held = Vec::new();
        for (index, block) in entry.blocks.iter().enumerate() {
            if block["type"] == "text" {
                continue;
            }
            if let Some(file) = file(block, false) {
                held.push((index, format!("file:{}", files.len())));
                files.push(file);
            }
        }
        let first = texts.next();
        let mut row = json!({"type":"user","text":first.map_or("", |(_, text)| text)});
        if !files.is_empty() {
            row["files"] = json!(files);
        }
        held.extend(first.map(|(index, _)| (index, "text".to_owned())));
        self.entry(source, Role::User, false, row, at, shares(&entry, &held))?;
        for (index, text) in texts {
            let row = json!({"type":"user","text":text});
            let shares = shares(&entry, &[(index, "text".to_owned())]);
            self.entry(None, Role::User, false, row, at, shares)?;
        }
        Ok(())
    }

    fn tool_result(&mut self, result: &Value, at: u64, cut: Option<ResultCut>) -> io::Result<()> {
        let call_id = required(&result["tool_use_id"], "tool result has no call id")?;
        if let Some(pending) = &mut self.pending {
            let remaining = super::SOURCE_PAGE_BYTES - pending.bytes;
            pending.bytes += super::transcript::bounded_json(io::sink(), result, remaining)?;
            if let Some(cut) = cut {
                // Only counted results require proof that the destination
                // call key identifies exactly one tool part.
                let same_id = pending.row["content"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter(|part| part["type"] == "tool" && part["id"] == call_id)
                    .count();
                if same_id != 1 {
                    return Err(io::Error::other(format!(
                        "the result of call {call_id} can't be told apart to carry its cut counts"
                    )));
                }
                pending.cuts.push((call_id.to_owned(), cut));
            }
        } else if cut.is_some() {
            return Err(unmatched_cut(call_id));
        }
        let (index, part) = self
            .pending
            .as_mut()
            .and_then(|pending| pending.row["content"].as_array_mut())
            .and_then(|parts| {
                parts.iter_mut().enumerate().find(|(_, part)| {
                    part["type"] == "tool"
                        && part["id"] == call_id
                        && part["state"]["status"] == "streaming"
                })
            })
            .ok_or_else(|| io::Error::other(format!("tool result {call_id} has no open call")))?;
        let content = &result["content"];
        part["time"]["ran"] = json!(at);
        part["time"]["completed"] = json!(at);
        part["state"]["input"] = serde_json::from_str(
            part["state"]["input"]
                .as_str()
                .expect("only a streaming call accepts a result"),
        )?;
        let is_error = result["is_error"] == true;
        if is_error {
            part["state"]["status"] = json!("error");
            let detail = content.as_str().map_or_else(
                || {
                    blocks(content)
                        .iter()
                        .filter(|block| block["type"] == "text")
                        .filter_map(|block| block["text"].as_str().filter(|text| !text.is_empty()))
                        .collect::<Vec<_>>()
                        .join("\n\n")
                },
                str::to_owned,
            );
            part["state"]["error"] = json!({"type":"tool.error","message":detail});
        } else {
            part["state"]["status"] = json!("completed");
        }
        // OpenCode refuses an empty list on errors and renders any text in
        // it in addition to the error message. Keep only actual attachments.
        // Model Runner consumes the original export shape, including [].
        let mut parts = result_parts(content, !is_error);
        if parts.is_empty() && !is_error && !self.broca {
            // An empty list on one finished call makes OpenCode refuse the whole import. Our
            // OpenCode plugin stores an empty text for such an answer, too.
            parts.push(json!({"type":"text","text":""}));
        }
        if self.broca || !is_error || !parts.is_empty() {
            part["state"]["content"] = json!(parts);
        }
        if self.list.detailed() {
            let files = result_files(content, !is_error);
            let to = |at: &str| {
                let found = files.iter().find(|(from, _)| from == at);
                found.map(|(_, to)| to.clone())
            };
            if let Some(carried) = self.pending.as_mut().and_then(|pending| {
                pending
                    .shares
                    .iter_mut()
                    .flat_map(|share| &mut share.parts)
                    .find(|carried| carried.to == index.to_string())
            }) {
                // A source that names its attachments itself gives each one's place in
                // `content`. In a Claude Code row the place is the name.
                if carried.attachments.is_empty() {
                    carried.attachments = files;
                } else {
                    carried.attachments = std::mem::take(&mut carried.attachments)
                        .into_iter()
                        .filter_map(|(id, at)| Some((id, to(&at)?)))
                        .collect();
                }
            }
        }
        Ok(())
    }

    fn missing(&mut self, source: Source, merged: bool) -> io::Result<()> {
        if self.pending.is_some() {
            self.list.messages.defer(source, merged)?;
        } else {
            if self.broca {
                write_dropped_row(&mut self.out, &mut self.wrote_row, &source.mid)?;
            }
            self.list.missing(source, None)?;
        }
        Ok(())
    }

    fn entry(
        &mut self,
        source: Option<Source>,
        role: Role,
        has_tools: bool,
        row: Value,
        at: u64,
        shares: Vec<Share>,
    ) -> io::Result<()> {
        if let Some(previous) = self.number_pending()? {
            self.write_pending(previous.row, previous.shares)?;
        }
        let mut row = row;
        row["time"] = match role {
            Role::User => json!({"created":at}),
            Role::Assistant => json!({"created":at,"completed":at}),
        };
        let bytes = super::transcript::bounded_json(io::sink(), &row, super::SOURCE_PAGE_BYTES)?;
        self.pending = Some(Pending {
            source,
            role,
            has_tools,
            row,
            bytes,
            cuts: Vec::new(),
            shares,
        });
        Ok(())
    }

    fn number_pending(&mut self) -> io::Result<Option<Pending>> {
        let Some(mut pending) = self.pending.take() else {
            return Ok(None);
        };
        // Message ids are unique across the server's sessions. Namespace a
        // content id by its source, not the new native id, so a dry run gives the
        // same ids as the real move.
        let mut hash = Sha256::new();
        hash.update(self.source_ref);
        hash.update(b"\0");
        let mut content = pending.row.as_object().expect("mapped row").clone();
        content.remove("time");
        if let Some(parts) = content.get_mut("content").and_then(Value::as_array_mut) {
            for part in parts {
                part.as_object_mut().expect("mapped part").remove("time");
            }
        }
        serde_json::to_writer(&mut hash, &content)?;
        let hash = format!("msg_{:x}", hash.finalize());
        // This import chooses its own ids, so an id that a closed message has is passed over
        // like one that repeats in the import itself. A repeat gets `_1`, `_2` and so on: with a
        // dot, `msg_….1` has the form of Model Runner's own ids, and sealed files refuse it.
        let id = loop {
            let id = self.list.messages.identify(&hash)?.replace('.', "_");
            if !self.list.is_closed(&id)? {
                break id;
            }
        };
        pending.row["id"] = json!(id);
        pending.row["sessionID"] = json!(self.native);
        // OpenCode 2 keys a call by its message id and call id, and shows its counts by
        // that key alone.
        for (call, cut) in &pending.cuts {
            self.list
                .messages
                .record_cut(&format!("{id}/{call}"), None, *cut)?;
        }
        self.cut = self.list.entry(pending.source.as_ref(), id)?;
        Ok(Some(pending))
    }

    fn write_pending(&mut self, row: Value, shares: Vec<Share>) -> io::Result<()> {
        if self.list.detailed() {
            self.list.row(|| (row.clone(), shares));
            self.held.push(row);
            let ordinal = self.list.newest.as_ref().expect("just numbered").ordinal;
            return self.list.messages.flush_deferred(Some(ordinal));
        }
        write_row(&mut self.out, &mut self.wrote_row, row)?;
        if self.broca {
            self.list
                .messages
                .deferred_drops(|mid| write_dropped_row(&mut self.out, &mut self.wrote_row, mid))?;
        }
        let ordinal = self.list.newest.as_ref().expect("just numbered").ordinal;
        self.list.messages.flush_deferred(Some(ordinal))
    }

    /// OpenCode's own row for a finished compaction, standing after message `through`.
    fn marker(&self, through: &str, checkpoint: u64, at: &Value) -> Value {
        let id = marker_id(&self.native);
        json!({"id":id,"sessionID":self.native,"type":"compaction",
        "time":{"created":at},"status":"completed",
        "reason":"manual","model":self.model,
        "summary":self.hosts.claude_marker_text(&id, checkpoint),
        "metadata":{"cortexkit_checkpoint":{
            "checkpoint":checkpoint,"session":self.native,"through":through
        }}})
    }

    /// Write the rows of a move after a border with the marker between them.
    fn write_held(&mut self) -> io::Result<Option<(Settled, Option<Position>)>> {
        let Some((placed, cut)) = self.list.place()? else {
            return Ok(None);
        };
        for (at, row) in std::mem::take(&mut self.held).into_iter().enumerate() {
            let marker = cut
                .as_ref()
                .filter(|_| placed.marker == Some(at))
                .map(|cut| self.marker(&cut.mid, placed.checkpoint, &row["time"]["created"]));
            write_row(&mut self.out, &mut self.wrote_row, row)?;
            if let Some(marker) = marker {
                write_row(&mut self.out, &mut self.wrote_row, marker)?;
            }
        }
        let settled = Settled {
            marker: cut.is_some().then(|| marker_id(&self.native)),
            checkpoint: placed.checkpoint,
            numbers: placed.numbers,
            high: placed.high,
        };
        Ok(Some((settled, cut)))
    }

    pub fn finish(mut self, numbers: Numbers) -> io::Result<Finished> {
        let checkpoint = self.list.checkpoint(numbers);
        let mut tail_source = None;
        let mut tail_role = None;
        let mut tail_has_tools = false;
        if let Some(pending) = self.number_pending()? {
            let newest = self.list.newest.as_mut().expect("just numbered");
            let entry = crate::neutral::opencode2::entry(
                0,
                &pending.row,
                newest.ordinal,
                &Default::default(),
            )
            .map_err(|why| io::Error::other(why.reason))?
            .ok_or_else(|| io::Error::other("the OpenCode 2 mapper left out the newest entry"))?;
            let mut mapped = [entry];
            crate::neutral::number(checkpoint, &mut mapped);
            newest.digest = Some(mapped[0].digest.clone());
            if let Some(cut) = self
                .cut
                .as_ref()
                .filter(|_| !self.broca && !self.list.detailed())
            {
                let marker = self.marker(&cut.mid, checkpoint, &pending.row["time"]["created"]);
                write_row(&mut self.out, &mut self.wrote_row, marker)?;
            }
            tail_source = pending.source;
            if !self.broca
                || pending.role != Role::Assistant
                || super::broca::has_text(blocks(&pending.row["content"]))
            {
                tail_role = Some(pending.role);
            }
            tail_has_tools = pending.has_tools;
            self.write_pending(pending.row, pending.shares)?;
        }
        let mut after_border = None;
        if self.list.detailed() {
            self.cut = None;
            if let Some((settled, cut)) = self.write_held()? {
                self.cut = cut;
                after_border = Some(settled);
            }
        }
        // OpenCode 2's import takes the folder at the top level. Model Runner reads the file as
        // OpenCode 2's own export answer, which holds exactly `info` and `messages`.
        if self.broca {
            self.out.write_all(b"]}")?;
        } else {
            self.out.write_all(b"],\"location\":")?;
            serde_json::to_writer(&mut self.out, &json!({"directory":self.folder}))?;
            self.out.write_all(b"}")?;
        }
        self.out.flush()?;
        self.list
            .messages
            .finish(self.list.tag_floor, &self.list.newest)?;
        Ok(Finished {
            after_border,
            list: self.list,
            cut: self.cut,
            tail_source,
            tail_role,
            tail_has_tools,
        })
    }
}

fn unmatched_cut(at: &str) -> io::Error {
    io::Error::other(format!(
        "the source's recorded cut counts at {at} don't match a tool result the move carries"
    ))
}

fn write_row(out: &mut impl Write, wrote_row: &mut bool, row: Value) -> io::Result<()> {
    if std::mem::replace(wrote_row, true) {
        out.write_all(b",")?;
    }
    super::transcript::bounded_json(
        out,
        &crate::agent_streams::records::portable_value(row),
        super::SOURCE_PAGE_BYTES,
    )?;
    Ok(())
}

fn write_dropped_row(out: &mut impl Write, wrote_row: &mut bool, mid: &str) -> io::Result<()> {
    write_row(
        out,
        wrote_row,
        json!({"type":"idle","id":super::broca::dropped_id(mid)}),
    )
}

#[test]
fn harness_move_writes_account_neutral_assistant_and_compaction_rows() {
    let mut out = Vec::new();
    let mut wrote = false;
    for kind in ["assistant", "compaction", "user"] {
        write_row(
            &mut out,
            &mut wrote,
            json!({"type":kind,"credentialID":"cred_source",
            "native":{"credentialID":"provider-private-state"}}),
        )
        .unwrap();
    }
    let rows: Vec<Value> =
        serde_json::from_str(&format!("[{}]", String::from_utf8(out).unwrap())).unwrap();
    assert!(rows[..2]
        .iter()
        .all(|row| row.get("credentialID").is_none()));
    assert!(rows
        .iter()
        .all(|row| row["native"]["credentialID"] == "provider-private-state"));
    assert_eq!(rows[2]["credentialID"], "cred_source");
}

pub(super) fn marker_id(native: &str) -> String {
    format!("msg_move_{native}")
}

fn zero_tokens() -> Value {
    json!({"input":0,"output":0,"reasoning":0,"cache":{"read":0,"write":0}})
}

fn blocks(content: &Value) -> &[Value] {
    content.as_array().map_or(&[], Vec::as_slice)
}

fn required<'a>(value: &'a Value, message: &'static str) -> io::Result<&'a str> {
    value
        .as_str()
        .filter(|text| !text.is_empty())
        .ok_or_else(|| io::Error::other(message))
}

/// The entry a stored Claude Code row is: it already has Anthropic's form.
fn claude_row(source: Source, row: &Value, cuts: Vec<MappedCut>) -> Row {
    let message = &row["message"];
    let role = match message["role"].as_str() {
        Some("assistant") => Role::Assistant,
        Some("user") => Role::User,
        _ => {
            return Row::NoEntry {
                source,
                merged: false,
            }
        }
    };
    let blocks = match &message["content"] {
        Value::String(text) => vec![json!({"type":"text","text":text})],
        content => blocks(content).to_vec(),
    };
    let parts = crate::neutral::claude_code::part_ids(message)
        .into_iter()
        .enumerate()
        .filter_map(|(block, id)| Some(BlockPart::new(block, id?)))
        .collect();
    let model = row["model"].as_str().filter(|model| !model.is_empty());
    Row::Entry(mapping::Entry {
        from: vec![Blocks {
            source: source.clone(),
            blocks: 0..blocks.len(),
            parts,
        }],
        source: Some(source),
        role,
        blocks,
        time_ms: row["time"]["created"].as_u64().unwrap_or_default(),
        model: model.map(str::to_owned),
        provider: model.map(|_| "anthropic".to_owned()),
        cuts,
    })
}

/// What a row took from the source's messages when it holds the blocks `held` of `entry`, each
/// as the part named beside it.
fn shares(entry: &mapping::Entry, held: &[(usize, String)]) -> Vec<Share> {
    let mut ids = vec![None; entry.blocks.len()];
    for (block, id) in held {
        ids[*block] = Some(id.clone());
    }
    entry
        .from
        .iter()
        .filter(|from| held.iter().any(|(block, _)| from.blocks.contains(block)))
        .map(|from| from.share(&ids))
        .collect()
}

/// The parts of a reply, and for each the position of the block it was.
fn assistant_parts(
    blocks: &[Value],
    at: u64,
    hosts: &dyn MoveHosts,
) -> io::Result<(Vec<Value>, Vec<usize>)> {
    let mut parts = Vec::new();
    let mut origins = Vec::new();
    for (index, block) in blocks.iter().enumerate() {
        let before = parts.len();
        match block["type"].as_str() {
            Some("text") => parts.extend(text_part(&block["text"])),
            Some("thinking") => {
                if let (Some(text), Some(signature)) = (
                    block["thinking"].as_str(),
                    block["signature"].as_str().filter(|signature| {
                        !signature.trim().is_empty() && !signature.starts_with("cortexkit-")
                    }),
                ) {
                    parts.push(
                        json!({"type":"reasoning","text":text,"native":{"signature":signature},
                        "time":{"created":at,"completed":at}}),
                    );
                }
            }
            Some("redacted_thinking") => {
                if let Some(data) = block["data"].as_str().filter(|data| !data.is_empty()) {
                    parts.push(
                        json!({"type":"reasoning","text":"","native":{"redactedData":data},
                        "time":{"created":at,"completed":at}}),
                    );
                }
            }
            Some("tool_use") => {
                let id = required(&block["id"], "tool call has no id")?;
                let name = required(&block["name"], "tool call has no name")?;
                let name = hosts.claude_model_tool_name(name).unwrap_or(name);
                parts.push(
                    json!({"type":"tool","id":id,"name":name,"executed":false,"time":{"created":at},
                    "state":{"status":"streaming","input":block["input"].to_string()}}),
                );
            }
            _ => {}
        }
        if parts.len() > before {
            origins.push(index);
        }
    }
    Ok((parts, origins))
}

fn text_part(text: &Value) -> Option<Value> {
    text.as_str()
        .filter(|text| !text.is_empty())
        .map(|text| json!({"type":"text","text":text}))
}

fn file(block: &Value, tool: bool) -> Option<Value> {
    let source = &block["source"];
    let (mime, data) = match (block["type"].as_str()?, source["type"].as_str()?) {
        ("image" | "document", "base64") => {
            let mime = source["media_type"].as_str()?;
            match mime {
                "image/png" | "image/jpeg" | "image/webp" | "image/gif" | "application/pdf" => (),
                _ => return None,
            }
            (mime, source["data"].as_str()?.to_owned())
        }
        ("document", "text") => {
            use base64::Engine;
            let data = base64::engine::general_purpose::STANDARD.encode(source["data"].as_str()?);
            ("text/plain", data)
        }
        _ => return None,
    };
    let mut file = if tool {
        json!({"type":"file","mime":mime,"uri":format!("data:{mime};base64,{data}")})
    } else {
        json!({"mime":mime,"data":data,"source":{"type":"inline"}})
    };
    if let Some(title) = block["title"].as_str().filter(|title| !title.is_empty()) {
        file["name"] = json!(title);
    }
    Some(file)
}

fn user_content(blocks: &[Value]) -> (String, Vec<Value>) {
    let mut text = Vec::new();
    let mut files = Vec::new();
    for block in blocks {
        if block["type"] == "text" {
            text.extend(block["text"].as_str().filter(|text| !text.is_empty()));
        } else {
            files.extend(file(block, false));
        }
    }
    (text.join("\n\n"), files)
}

/// A user message's texts with their positions.
fn user_texts(blocks: &[Value]) -> Vec<(usize, &str)> {
    blocks
        .iter()
        .enumerate()
        .filter(|(_, block)| block["type"] == "text")
        .filter_map(|(index, block)| Some((index, block["text"].as_str()?)))
        .filter(|(_, text)| !text.is_empty())
        .collect()
}

/// The files of a result, as [`result_parts`] carries them: each one's position in the
/// source's content and in the destination's.
fn result_files(content: &Value, include_text: bool) -> Vec<(String, String)> {
    let mut files = Vec::new();
    let mut at = 0;
    for (index, block) in blocks(content).iter().enumerate() {
        if block["type"] == "text" {
            at += usize::from(include_text && text_part(&block["text"]).is_some());
        } else if file(block, true).is_some() {
            files.push((index.to_string(), at.to_string()));
            at += 1;
        }
    }
    files
}

fn result_parts(content: &Value, include_text: bool) -> Vec<Value> {
    if content.is_string() {
        return include_text
            .then(|| text_part(content))
            .flatten()
            .into_iter()
            .collect();
    }
    blocks(content)
        .iter()
        .filter_map(|block| {
            if block["type"] == "text" {
                include_text.then(|| text_part(&block["text"])).flatten()
            } else {
                file(block, true)
            }
        })
        .collect()
}
