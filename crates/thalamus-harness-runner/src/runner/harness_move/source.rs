//! A move package as a move's source: its messages become the same rows that a harness's own
//! messages become ([`super::mapping::Row`]), so that every destination takes them.
//!
//! The package has the form that every runner writes (`cortexkit_role_llm_runner::harness_move`).
//! This code must not depend on which harness or runner wrote it.
//!
//! A package keeps a result with its call and says which later message stores it. The rows need
//! it right after the call's reply. So a reply gives its row and its results together, and the
//! later message only adds its name to them. A call id that the chat uses again can't confuse
//! this: nothing is looked up by a call id across messages.

use super::{
    agy::{INTERRUPTED, MERGE_LIMIT},
    border::Border,
    mapping::{attachment, Mapping, Reply, Row, Source},
    package,
    result_cuts::MappedCut,
    sealed_list::{self, BlockPart},
    spool::Spool,
    unavailable, Destination, Direction, Finished, Head, Refusal, Runner, SOURCE_PAGE,
    SOURCE_PAGE_BYTES,
};
use crate::runner::closed::message_refusal;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_role_llm_runner::{
    errors::HARNESS_MOVE_PACKAGE_INVALID,
    harness_move::{
        Attachment, CodecError, Decoder, Entry, Header, Model, OriginalSlot, Part, ReasoningPart,
        ResultPart, Role, ToolPart, ToolStatus,
    },
    sealed::{FreezeThrough, SealedPart},
};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, HashMap},
    fs::File,
    io::{BufReader, Write},
    path::PathBuf,
};

/// When a page of a package has this many bytes, no further message is added to it.
const PAGE_BYTES: u64 = 8 * 1024 * 1024;
/// What stands between a tool's own output and each message that was delivered with it.
const BEFORE_DELIVERED: &str = "\n\n";
const DENIED: &str = "The call was denied.";

/// The package that a move reads, and what must be in it.
#[derive(Clone, Debug)]
pub(super) struct Package {
    pub folder: PathBuf,
    pub file: PathBuf,
    pub sha256: String,
    pub id: String,
    pub session_ref: String,
    /// The newest message as the freeze named it.
    pub through: FreezeThrough,
    pub parts: Vec<SealedPart>,
}

fn invalid(reason: &str, line: Option<u64>) -> Refusal {
    let mut detail = json!({ "reason": reason });
    if let Some(line) = line {
        detail["line"] = json!(line);
    }
    Refusal::new(
        HARNESS_MOVE_PACKAGE_INVALID,
        "the package can't be read as its source exported it",
        Some(detail),
    )
}

fn broken(error: CodecError) -> Refusal {
    invalid(error.reason.as_str(), Some(error.line))
}

/// A message of the package with the bytes of its media.
#[derive(Debug)]
struct Message {
    entry: Entry,
    slots: Vec<OriginalSlot>,
    /// In base64, by digest.
    media: HashMap<String, String>,
}

/// Reads a package in bounded pages. It holds one page at a time.
struct Reader {
    /// `None` once the whole package was read and found consistent.
    decoder: Option<Decoder<BufReader<File>>>,
    folder: PathBuf,
}

impl Reader {
    /// Open the package's file, whose bytes must have the recorded digest, and check that it is
    /// the package of this move.
    fn open(package: &Package) -> Result<(Self, Header), Refusal> {
        let file = super::files::verified(&package.file, &package.sha256)
            .map_err(|_| invalid("digest_mismatch", None))?;
        let decoder = Decoder::new(BufReader::new(file)).map_err(broken)?;
        let header = decoder.header().clone();
        let parts = header.sealed.as_ref().map(|sealed| &sealed.parts);
        let through = (header.through.source_entry, header.through.mid.as_str());
        if header.package_id != package.id
            || header.source.session_ref != package.session_ref
            || through != (package.through.source_entry, package.through.mid.as_str())
            || parts != Some(&package.parts)
        {
            return Err(invalid("header_mismatch", Some(1)));
        }
        let reader = Self {
            decoder: Some(decoder),
            folder: package.folder.clone(),
        };
        Ok((reader, header))
    }

    /// The next messages, none at the end. The end is reached only by a package that holds
    /// exactly what its header says, up to the newest message and not beyond it.
    fn page(&mut self) -> Result<Vec<Message>, Refusal> {
        let mut page = Vec::new();
        let mut bytes = 0;
        while let Some(decoder) = &mut self.decoder {
            if page.len() == SOURCE_PAGE || bytes >= PAGE_BYTES {
                break;
            }
            let Some(found) = decoder.next_entry().map_err(broken)? else {
                let decoder = self.decoder.take().expect("it was just read");
                decoder.finish().map_err(broken)?;
                break;
            };
            let (media, size) = self.media(&found.entry)?;
            bytes += size;
            page.push(Message {
                entry: found.entry,
                slots: found.slots,
                media,
            });
        }
        Ok(page)
    }

    /// The media that `entry` shows, and roughly how many bytes the message has.
    fn media(&self, entry: &Entry) -> Result<(HashMap<String, String>, u64), Refusal> {
        let named = references(entry);
        let mut size = text_bytes(entry);
        let mut media = HashMap::new();
        for (sha256, bytes) in named {
            if media.contains_key(sha256) {
                continue;
            }
            size = size.saturating_add(bytes);
            if size > SOURCE_PAGE_BYTES as u64 {
                return Err(message_refusal(
                    entry.source_entry,
                    &entry.source_mid,
                    "the message is larger than a move can carry",
                ));
            }
            let data = package::medium(&self.folder, sha256, bytes)?
                .ok_or_else(|| invalid("media_mismatch", None))?;
            media.insert(sha256.to_owned(), STANDARD.encode(data));
        }
        Ok((media, size))
    }
}

/// The digest and size of each file `entry` shows.
fn references(entry: &Entry) -> Vec<(&str, u64)> {
    let mut found = Vec::new();
    for part in &entry.parts {
        match part {
            Part::File(file) => found.push((file.sha256.as_str(), file.bytes)),
            Part::Tool(tool) => {
                for attachment in tool.attachments.iter().flatten() {
                    if let Attachment::File(file) = attachment {
                        found.push((&file.sha256, file.bytes));
                    }
                }
                for part in tool.output_parts.iter().flatten() {
                    if let ResultPart::File(file) = part {
                        found.push((&file.sha256, file.bytes));
                    }
                }
            }
            _ => {}
        }
    }
    found
}

fn text_bytes(entry: &Entry) -> u64 {
    let bytes = entry.parts.iter().map(|part| match part {
        Part::Text(text) => text.text.len(),
        Part::Tool(tool) => tool.output.as_ref().map_or(0, String::len),
        _ => 0,
    });
    bytes.sum::<usize>() as u64
}

/// Turns the messages of a package into rows, in order.
struct Rows {
    mapping: Mapping,
    /// The model whose signed reasoning the destination can send again, if there is one.
    keeps: Option<Model>,
    /// The time of the newest message that has one.
    at_ms: u64,
    /// Where each result of the newest reply stands among the reply's results, by the message
    /// that stores it and the place there.
    open: BTreeMap<(u64, u64), usize>,
}

impl Rows {
    /// `mapping` holds back results and prompts as the destination needs it. A provider takes
    /// back signed reasoning only from the exact model that made it, so `target` keeps its own
    /// alone. Only Anthropic's has a form in these rows.
    fn new(mapping: Mapping, target: Model, started_ms: i64) -> Self {
        Self {
            mapping,
            keeps: Some(target).filter(|target| target.provider == "anthropic"),
            at_ms: u64::try_from(started_ms).unwrap_or_default(),
            open: BTreeMap::new(),
        }
    }

    fn push(&mut self, message: &Message, spool: &Spool) -> Result<Vec<Row>, String> {
        let entry = &message.entry;
        let source = Source {
            mid: entry.source_mid.clone(),
            ordinal: Some(entry.source_entry),
        };
        if let Some(at) = entry.at_ms.and_then(|at| u64::try_from(at).ok()) {
            self.at_ms = at;
        }
        let answered = self.answers(&source, message);
        let rows = match entry.role {
            Role::User | Role::Tool => {
                let (blocks, parts) = user_blocks(message);
                if blocks.is_empty() {
                    None
                } else {
                    let at = self.at_ms;
                    Some(
                        self.mapping
                            .user(source.clone(), blocks, parts, at, spool)?,
                    )
                }
            }
            Role::Assistant => {
                let reply = self.reply(message);
                if reply.blocks.is_empty() {
                    None
                } else {
                    Some(self.mapping.reply(source.clone(), reply, spool)?)
                }
            }
            // The plan is the destination's own, and a harness's note to itself isn't said by
            // anybody in the chat.
            _ => None,
        };
        match rows {
            Some(rows) => Ok(rows),
            None if answered => {
                spool
                    .defer(source, true)
                    .map_err(|error| error.to_string())?;
                Ok(Vec::new())
            }
            None => self.mapping.discard(source, spool),
        }
    }

    fn finish(&mut self) -> Vec<Row> {
        self.mapping.finish()
    }

    /// Name this message beside the results it stores. Whether it could be.
    fn answers(&mut self, source: &Source, message: &Message) -> bool {
        let at = message.entry.source_entry;
        let results = message.slots.iter().zip(0..);
        let stored: Vec<usize> = results
            .filter(|(slot, _)| matches!(slot, OriginalSlot::Result(_)))
            .filter_map(|(_, index)| self.open.remove(&(at, index)))
            .collect();
        // The results stand in the order in which the later messages store them.
        let (Some(first), Some(last)) = (stored.iter().min(), stored.iter().max()) else {
            return false;
        };
        self.mapping.answered(source, *first..last + 1, self.at_ms)
    }

    fn reply(&mut self, message: &Message) -> Reply {
        let mut blocks = Vec::new();
        let mut parts = Vec::new();
        let mut answers: Vec<Answer> = Vec::new();
        let mut written_by: Option<Model> = None;
        for part in &message.entry.parts {
            let mapped = BlockPart::new(blocks.len(), part.id());
            match part {
                Part::Text(text) if !text.omitted => {
                    if let Some(block) = text_block(&text.text) {
                        parts.push(mapped);
                        blocks.push(block);
                    }
                }
                Part::Reasoning(reasoning) if !reasoning.omitted => {
                    let signed = reasoning.signature.as_ref();
                    if let Some(block) = self.reasoning(reasoning) {
                        parts.push(mapped);
                        blocks.push(block);
                        written_by =
                            signed.map(|by| Model::new(by.provider.clone(), by.model.clone()));
                    } else if written_by.is_none() {
                        written_by =
                            signed.map(|by| Model::new(by.provider.clone(), by.model.clone()));
                    }
                }
                Part::Tool(tool) if !tool.omitted => {
                    let answer = answer(tool, &message.media, answers.len());
                    parts.push(BlockPart {
                        attachments: answer
                            .as_ref()
                            .map(|answer| answer.attachments.clone())
                            .unwrap_or_default(),
                        ..mapped
                    });
                    blocks.push(call(tool));
                    answers.extend(answer);
                }
                _ => {}
            }
        }
        let (results, cuts, inline) = self.results(answers);
        Reply {
            blocks,
            parts,
            time_ms: self.at_ms,
            model: written_by.as_ref().map(|by| by.model.clone()),
            provider: written_by.map(|by| by.provider),
            results,
            cuts,
            inline,
            answered_ms: self.at_ms,
        }
    }

    /// Put the results of a reply in the order in which the source stores them, first those in
    /// the reply's own message, and keep where each of the others stands. The third member says
    /// how many the reply's own message has.
    fn results(&mut self, mut answers: Vec<Answer>) -> (Vec<Value>, Vec<MappedCut>, usize) {
        answers.sort_by_key(|answer| answer.stored);
        if !answers.is_empty() {
            let answers = answers.iter().enumerate();
            self.open = answers
                .filter_map(|(at, answer)| Some((answer.stored?, at)))
                .collect();
        }
        let inline = answers.iter().filter(|a| a.stored.is_none()).count();
        // A destination answers the calls of a reply by id. Two that share one are answered in
        // the order of the calls, so their results must stand in it.
        let mut places: HashMap<&str, Vec<usize>> = HashMap::new();
        for (at, answer) in answers.iter().enumerate() {
            places.entry(&answer.call_id).or_default().push(at);
        }
        let mut order: Vec<usize> = (0..answers.len()).collect();
        for places in places.values() {
            let mut calls = places.clone();
            calls.sort_by_key(|at| answers[*at].call);
            for (place, from) in places.iter().zip(calls) {
                order[*place] = from;
            }
        }
        let mut results = Vec::with_capacity(answers.len());
        let mut cuts = Vec::new();
        for (block, from) in order.into_iter().enumerate() {
            let answer = &answers[from];
            // Nobody can tell which of two calls with one id a count belongs to.
            if let Some(cut) = answer
                .cut
                .filter(|_| places[answer.call_id.as_str()].len() == 1)
            {
                cuts.push(MappedCut {
                    call_id: answer.call_id.clone(),
                    block,
                    cut,
                });
            }
            results.push(answer.block.clone());
        }
        (results, cuts, inline)
    }

    /// Reasoning goes only to the model that signed it, and never as plain text.
    fn reasoning(&self, part: &ReasoningPart) -> Option<Value> {
        let signature = part.signature.as_ref()?;
        let keeps = self.keeps.as_ref()?;
        if (&signature.provider, &signature.model) != (&keeps.provider, &keeps.model) {
            return None;
        }
        let data = String::from_utf8(STANDARD.decode(&signature.data).ok()?).ok()?;
        // A payload without even the size of a text is reasoning that the provider hid.
        if part.text.is_none() && part.text_bytes.is_none() {
            return Some(json!({"type":"redacted_thinking","data":data}));
        }
        let text = part.text.as_deref().unwrap_or_default();
        Some(json!({"type":"thinking","thinking":text,"signature":data}))
    }
}

/// The result of a call.
struct Answer {
    /// The call's position among the reply's finished calls, and its id.
    call: usize,
    call_id: String,
    /// The later message that stores the result, and the place there.
    stored: Option<(u64, u64)>,
    block: Value,
    /// The source ids of its attachments, each with its position in `block`.
    attachments: Vec<(String, usize)>,
    cut: Option<cortexkit_role_llm_runner::tool_result_limit::ResultCut>,
}

fn text_block(text: &str) -> Option<Value> {
    (!text.is_empty()).then(|| json!({"type":"text","text":text}))
}

fn file_block(
    name: Option<&str>,
    mime: &str,
    sha256: &str,
    media: &HashMap<String, String>,
) -> Value {
    let mut file = json!({"mime":mime,"data":media.get(sha256),"source":{"type":"inline"}});
    if let Some(name) = name {
        file["name"] = json!(name);
    }
    attachment(&file)
}

fn user_blocks(message: &Message) -> (Vec<Value>, Vec<BlockPart>) {
    let mut blocks = Vec::new();
    let mut parts = Vec::new();
    for part in &message.entry.parts {
        let block = match part {
            Part::Text(text) if !text.omitted => text_block(&text.text),
            Part::File(file) if !file.omitted => Some(file_block(
                file.name.as_deref(),
                &file.mime,
                &file.sha256,
                &message.media,
            )),
            _ => None,
        };
        if let Some(block) = block {
            parts.push(BlockPart::new(blocks.len(), part.id()));
            blocks.push(block);
        }
    }
    (blocks, parts)
}

/// The names in these rows are Claude Code's, as [`Mapping`] writes them too. Every destination
/// takes the prefix off or puts its own in its place.
fn call(tool: &ToolPart) -> Value {
    let input = match &tool.input {
        Value::String(raw) => serde_json::from_str::<Value>(raw).ok(),
        value => Some(value.clone()),
    }
    .filter(Value::is_object)
    .unwrap_or_else(|| json!({}));
    json!({"type":"tool_use","id":tool.call_id,"name":format!("mcp__thalamus__{}", tool.name),
        "input":input})
}

/// The result of `tool`, `None` for a call that never got one.
fn answer(tool: &ToolPart, media: &HashMap<String, String>, call: usize) -> Option<Answer> {
    if tool.status == ToolStatus::Running {
        return None;
    }
    let mut content = Vec::new();
    let mut attachments = Vec::new();
    content.extend(tool.output.as_deref().and_then(text_block));
    for found in tool.attachments.iter().flatten() {
        let Attachment::File(file) = found else {
            continue;
        };
        let block = file_block(file.name.as_deref(), &file.mime, &file.sha256, media);
        // A file that is only named in words is no attachment any more.
        if block["type"] != "text" {
            attachments.push((file.id.clone(), content.len()));
        }
        content.push(block);
    }
    for part in tool.output_parts.iter().flatten() {
        match part {
            ResultPart::Text(text) => content.extend(text_block(&text.text)),
            ResultPart::File(file) => {
                let name = file.name.as_deref();
                content.push(file_block(name, &file.mime, &file.sha256, media));
            }
            _ => {}
        }
    }
    let failed = matches!(tool.status, ToolStatus::Error | ToolStatus::Denied);
    if failed && content.is_empty() {
        // The provider refuses a failure without words.
        let reason = tool.approval.as_ref().and_then(|a| a.reason.as_deref());
        let words = match tool.status {
            ToolStatus::Denied => reason.unwrap_or(DENIED),
            _ => INTERRUPTED,
        };
        content.extend(text_block(words));
    }
    // The model read each message that was delivered with a result at the end of it.
    for delivered in &tool.delivered {
        let words = format!("{BEFORE_DELIVERED}{}", delivered.text);
        match content.last_mut().filter(|last| last["type"] == "text") {
            Some(last) => {
                let text = last["text"].as_str().unwrap_or_default();
                last["text"] = json!(format!("{text}{words}"));
            }
            None => content.push(json!({"type":"text","text":words})),
        }
    }
    let mut block = json!({"type":"tool_result","tool_use_id":tool.call_id,"content":content});
    if failed {
        block["is_error"] = json!(true);
    }
    Some(Answer {
        call,
        call_id: tool.call_id.clone(),
        stored: tool.result_entry.zip(tool.result_index),
        block,
        attachments,
        cut: tool.cut,
    })
}

impl Runner {
    /// Translate the messages of `package` into `destination`, as
    /// [`Runner::map_translation`] does with the messages that it reads from the harness.
    pub(super) async fn map_package<W: Write>(
        &self,
        reference: &str,
        head: &Head,
        package: &Package,
        (direction, target): (Direction, &super::move_in::Model),
        mut destination: Destination<'_, W>,
        border: &Border,
    ) -> Result<Finished, Refusal> {
        let line = self.whole_line(reference, &head.session).await?;
        self.after_border(reference, head, &line, border)?;
        let cut = self.view_cut(reference, head, &line)?;
        if let Some(detail) = destination.detail() {
            detail.cut = cut.map_or(0, |(_, number)| number);
        }
        let limit = match direction {
            Direction::ToClaude => self.move_hosts.claude_journal_format().line_limit,
            _ => MERGE_LIMIT,
        };
        // Two prompts in a row stay two messages on every harness.
        let mapping = Mapping::new(limit).apart();
        let owned = package.clone();
        let (mut reader, header) = package::blocking(move || Reader::open(&owned)).await?;
        let target = Model::new(target.provider.clone(), target.model.clone());
        let mut rows = Rows::new(mapping, target, header.created_at_ms);
        loop {
            let (kept, page) = package::blocking(move || {
                let page = reader.page()?;
                Ok((reader, page))
            })
            .await?;
            reader = kept;
            if page.is_empty() {
                break;
            }
            let read = self.packaged_reads(reference, head, &page)?;
            for (message, read) in page.iter().zip(read) {
                if let Some(detail) = destination.detail() {
                    detail.message(&message.entry, &message.slots);
                    detail.moved.extend(read);
                }
                let ready = rows.push(message, destination.spool());
                for row in ready.map_err(unavailable)? {
                    destination.row(row)?;
                }
            }
        }
        for row in rows.finish() {
            destination.row(row)?;
        }
        super::whole(destination.finish(None)?)
    }

    /// The messages of `page` as this runner's index knows them, by which the display facts of
    /// a moved message are looked up. `None` for one that the index doesn't have.
    fn packaged_reads(
        &self,
        reference: &str,
        head: &Head,
        page: &[Message],
    ) -> Result<Vec<Option<sealed_list::Read>>, Refusal> {
        let lineage = &head.session.lineage;
        Ok(self.store.snapshot(reference, |tx| {
            page.iter()
                .map(|message| {
                    let mid = &message.entry.source_mid;
                    let Some(ordinal) = tx.entry_ordinal(lineage, mid)? else {
                        return Ok(None);
                    };
                    let run = tx.entry_index_at(lineage, ordinal)?;
                    Ok(Some(sealed_list::Read {
                        mid: mid.clone(),
                        ordinal,
                        run: run.and_then(|entry| entry.run_id),
                        reply: message.entry.role == Role::Assistant,
                    }))
                })
                .collect()
        })?)
    }
}

#[cfg(test)]
mod tests;
