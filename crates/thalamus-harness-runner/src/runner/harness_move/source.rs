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
    beside,
    border::Border,
    mapping::{attachment, CallIds, Mapping, Reply, Row, Source},
    package::{
        self,
        facts::{Slot, Thought, Told},
    },
    result_cuts::MappedCut,
    sealed_list::BlockPart,
    spool::Spool,
    unavailable, Chat, Destination, Direction, Finished, Refusal, Runner, SOURCE_PAGE,
    SOURCE_PAGE_BYTES,
};
use crate::neutral::views::cut_through;
use crate::runner::closed::message_refusal;
use crate::runner_snapshot::display::Delivery;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_role_compaction::view::View;
use cortexkit_role_llm_runner::{
    errors::HARNESS_MOVE_PACKAGE_INVALID,
    harness_move::{
        Attachment, CodecError, Decoder, Entry, EntryFacts, Header, Model, OriginalSlot, Part,
        ReasoningPart, ResultPart, Role, ToolPart, ToolStatus,
    },
    message_marks::MessageMarks,
    sealed::{FreezeThrough, SealedPart},
};
use serde::Deserialize as _;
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
    /// The number of the message at which the source's view cuts, 0 without a cut. Only for a
    /// chat of another module: any other says it in its own records.
    pub cut: u64,
}

/// What a package's header says for the move list that the compaction provider reads.
#[derive(Clone, Debug)]
pub(super) struct ListFacts {
    /// The highest part number that the chat ever gave.
    pub tag_floor: u64,
    /// `None` for a chat without a compaction provider.
    pub compaction: Option<ListProvider>,
}

#[derive(Clone, Debug)]
pub(super) struct ListProvider {
    /// The only module that may read the list.
    pub provider: String,
    pub preset: String,
    /// The view that applied at the source, as its provider made it.
    pub view: Option<View>,
}

impl ListFacts {
    /// `None` for a header without `tag_floor`, which only an older build wrote.
    pub fn of(header: &Header) -> Result<Option<Self>, Refusal> {
        let Some(tag_floor) = header.tag_floor else {
            return Ok(None);
        };
        let compaction = header.compaction.as_ref().map(|item| {
            let view = item.view.as_ref().map(|view| {
                View::deserialize(view)
                    .ok()
                    .filter(View::verify)
                    .ok_or_else(|| invalid("invalid_compaction", Some(1)))
            });
            Ok::<_, Refusal>(ListProvider {
                provider: item.provider.clone(),
                preset: item.preset.clone(),
                view: view.transpose()?,
            })
        });
        Ok(Some(Self {
            tag_floor,
            compaction: compaction.transpose()?,
        }))
    }

    pub fn cut(&self) -> Option<&str> {
        let view = self.compaction.as_ref()?.view.as_ref()?;
        cut_through(view).map(String::as_str)
    }
}

pub(super) fn invalid(reason: &str, line: Option<u64>) -> Refusal {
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

pub(super) fn broken(error: CodecError) -> Refusal {
    invalid(error.reason.as_str(), Some(error.line))
}

/// A message of the package with the bytes of its media.
#[derive(Debug)]
struct Message {
    entry: Entry,
    slots: Vec<OriginalSlot>,
    /// In base64, by digest.
    media: HashMap<String, String>,
    /// Only calls that need a new id, by source part.
    renamed: HashMap<String, String>,
}

impl Message {
    fn call_id<'a>(&'a self, tool: &'a ToolPart) -> &'a str {
        self.renamed.get(&tool.id).unwrap_or(&tool.call_id)
    }

    /// Where a notice went out with an inline result. A reader that looks up deliveries by
    /// the original key can report the same delivery on both calls that share that key.
    fn notice_parts(&self) -> HashMap<&str, &str> {
        if self.renamed.is_empty() {
            return HashMap::new();
        }
        self.entry
            .facts
            .iter()
            .flat_map(|facts| &facts.notices)
            .filter_map(|notice| {
                let OriginalSlot::Part(at) = self.slots.get(notice.part as usize)? else {
                    return None;
                };
                Some((notice.send_id.as_str(), self.entry.parts[*at].id()))
            })
            .collect()
    }
}

fn renamed_calls(entry: &Entry) -> HashMap<String, String> {
    let mut ids = CallIds::default();
    entry
        .parts
        .iter()
        .filter_map(|part| {
            let Part::Tool(tool) = part else { return None };
            match ids.id(&entry.source_mid, &tool.id, &tool.call_id) {
                std::borrow::Cow::Owned(id) => Some((tool.id.clone(), id)),
                std::borrow::Cow::Borrowed(_) => None,
            }
        })
        .collect()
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
        let file = super::files::verify(&package.file, &package.sha256, || {
            invalid("digest_mismatch", None)
        })?;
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
                renamed: renamed_calls(&found.entry),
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
    let files = files(entry).into_iter();
    files.map(|(_, sha256, bytes)| (sha256, bytes)).collect()
}

/// The reference, digest and size of each file `entry` shows.
pub(super) fn files(entry: &Entry) -> Vec<(&str, &str, u64)> {
    let mut found = Vec::new();
    for part in &entry.parts {
        match part {
            Part::File(file) => found.push((&*file.media_ref, &*file.sha256, file.bytes)),
            Part::Tool(tool) => {
                for attachment in tool.attachments.iter().flatten() {
                    if let Attachment::File(file) = attachment {
                        found.push((&file.media_ref, &file.sha256, file.bytes));
                    }
                }
                for part in tool.output_parts.iter().flatten() {
                    if let ResultPart::File(file) = part {
                        found.push((&file.media_ref, &file.sha256, file.bytes));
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
    /// The last reply has results for all its calls, and only its results or
    /// empty closing rows of the same turn have followed it.
    exchange_run: Option<String>,
    closed_exchange: bool,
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
            exchange_run: None,
            closed_exchange: false,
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
        let run = entry.facts.as_ref().and_then(|facts| facts.run.as_ref());
        if !(entry.parts.is_empty()
            && (answered || entry.role == Role::Assistant)
            && run.is_some_and(|run| Some(&run.run_id) == self.exchange_run.as_ref()))
        {
            self.exchange_run = None;
        }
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
                if !reply.results.is_empty() && closed_calls(&entry.parts, reply.results.len()) {
                    self.exchange_run = run.map(|run| run.run_id.clone());
                }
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
        self.closed_exchange = self.exchange_run.is_some()
            && self.open.is_empty()
            && run.is_some_and(|run| run.is_final);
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
        let notices = message.notice_parts();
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
                    let id = message.call_id(tool);
                    let answer = answer(tool, &message.media, id, &notices);
                    parts.push(BlockPart {
                        attachments: answer
                            .as_ref()
                            .map(|answer| answer.attachments.clone())
                            .unwrap_or_default(),
                        ..mapped
                    });
                    blocks.push(call(tool, id));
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
        let mut results = Vec::with_capacity(answers.len());
        let mut cuts = Vec::new();
        for (block, answer) in answers.into_iter().enumerate() {
            if let Some(cut) = answer.cut {
                cuts.push(MappedCut {
                    call_id: answer.call_id,
                    block,
                    cut,
                });
            }
            results.push(answer.block);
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
fn call(tool: &ToolPart, id: &str) -> Value {
    let input = match &tool.input {
        Value::String(raw) => serde_json::from_str::<Value>(raw).ok(),
        value => Some(value.clone()),
    }
    .filter(Value::is_object)
    .unwrap_or_else(|| json!({}));
    json!({"type":"tool_use","id":id,"name":format!("mcp__thalamus__{}", tool.name),
        "input":input})
}

/// The result of `tool`, `None` for a call that never got one.
fn answer(
    tool: &ToolPart,
    media: &HashMap<String, String>,
    id: &str,
    notices: &HashMap<&str, &str>,
) -> Option<Answer> {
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
        if delivered
            .send_id
            .as_deref()
            .and_then(|id| notices.get(id))
            .is_some_and(|part| *part != tool.id)
        {
            continue;
        }
        let words = format!("{BEFORE_DELIVERED}{}", delivered.text);
        match content.last_mut().filter(|last| last["type"] == "text") {
            Some(last) => {
                let text = last["text"].as_str().unwrap_or_default();
                last["text"] = json!(format!("{text}{words}"));
            }
            None => content.push(json!({"type":"text","text":words})),
        }
    }
    let mut block = json!({"type":"tool_result","tool_use_id":id,"content":content});
    if failed {
        block["is_error"] = json!(true);
    }
    Some(Answer {
        call_id: id.to_owned(),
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
        chat: &Chat<'_>,
        package: &Package,
        (direction, target): (Direction, &super::move_in::Model),
        mut destination: Destination<'_, W>,
        border: &Border,
    ) -> Result<(Finished, bool), Refusal> {
        let cut = match chat.head {
            Some(head) => {
                let line = self.whole_line(chat.reference, &head.session).await?;
                self.after_border(chat.reference, head, &line, border)?;
                let cut = self.view_cut(chat.reference, head, &line)?;
                cut.map_or(0, |(_, number)| number)
            }
            None => package.cut,
        };
        if let Some(detail) = destination.detail() {
            detail.cut = cut;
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
        // This module's store has no sends and facts of another module's chat. The package has them.
        let mut told = chat.head.is_none().then(|| FromPackage::new(&header));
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
            for message in &page {
                if let Some(detail) = destination.detail() {
                    detail.message(&message.entry, &message.slots);
                    detail.moved.push(message.entry.source_mid.clone());
                    if let Some(told) = &mut told {
                        let source = told.source(message);
                        detail.told.insert(message.entry.source_entry, source);
                    }
                }
                if let Some(send) = message.entry.facts.as_ref().and_then(sent_by) {
                    if told.is_some() {
                        let mid = &message.entry.source_mid;
                        let kept = destination.spool().set_deliveries(mid, None, &[send]);
                        kept.map_err(unavailable)?;
                    }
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
        let translated = super::whole(destination.finish()?)?;
        let complete = chat.head.is_none()
            && rows.closed_exchange
            && translated.tail_has_tools
            && translated.after_border.is_some()
            && translated.list.newest.is_some()
            && chat.newest == Some(header.through.mid.as_str());
        Ok((translated, complete))
    }
}

/// A closing exchange must identify each call and its result unambiguously.
/// Earlier turns can be followed by another answer; the last one has no such proof.
fn closed_calls(parts: &[Part], answers: usize) -> bool {
    let mut calls = 0;
    let mut places = std::collections::BTreeSet::new();
    for part in parts {
        if let Part::Tool(tool) = part {
            if tool.omitted || tool.status == ToolStatus::Running {
                return false;
            }
            match (tool.result_entry, tool.result_index) {
                (Some(entry), Some(index)) if places.insert((entry, index)) => {}
                (None, None) => {}
                _ => return false,
            }
            calls += 1;
        }
    }
    calls == answers
}

/// Who sent each message of another module's chat, its times, its run and its other display
/// facts, read from the package's entries.
struct FromPackage {
    runner_module: String,
    written_at: u64,
    /// The call id of each call, by its message and part: a later message names the results it
    /// stores by these.
    calls: HashMap<(u64, String), String>,
}

impl FromPackage {
    fn new(header: &Header) -> Self {
        Self {
            runner_module: header.source.runner_module.clone(),
            written_at: u64::try_from(header.created_at_ms).unwrap_or_default(),
            calls: HashMap::new(),
        }
    }

    fn source(&mut self, message: &Message) -> beside::Source {
        let entry = &message.entry;
        let own = entry.parts.iter().filter_map(|part| match part {
            Part::Tool(tool) => Some((tool.id.clone(), message.call_id(tool).to_owned())),
            _ => None,
        });
        let own: Vec<(String, String)> = own.collect();
        for (part, call) in &own {
            let at = (entry.source_entry, part.clone());
            self.calls.insert(at, call.clone());
        }
        // A message without a time was written after the one before it.
        let at = entry.at_ms.and_then(|at| u64::try_from(at).ok());
        let told = entry.facts.as_ref();
        if let Some(at) = told.and_then(|facts| facts.written_at).or(at) {
            self.written_at = at;
        }
        let thoughts = thoughts(entry);
        beside::Source {
            written_at: self.written_at,
            results_at: None,
            told: (told.is_some() || !thoughts.is_empty()).then(|| {
                let mut facts = told.cloned().unwrap_or_default();
                if entry.role != Role::Assistant {
                    facts.turn_end_word = None;
                }
                let slots = message.slots.iter().map(|slot| match slot {
                    OriginalSlot::Part(at) => Slot::Part(entry.parts[*at].id().to_owned()),
                    OriginalSlot::Result(call) => {
                        let at = (call.source_entry, call.part_id.clone());
                        let id = self.calls.get(&at).cloned().unwrap_or_default();
                        Slot::Result(call.source_entry, id)
                    }
                    // A place that this build doesn't know names nothing here.
                    _ => Slot::Part(String::new()),
                });
                Told {
                    facts: named_carrier(facts, &self.runner_module),
                    incomplete_calls: Vec::new(),
                    slots: slots.collect(),
                    calls: own,
                    parts: entry
                        .parts
                        .iter()
                        .map(|part| (part.id().to_owned(), matches!(part, Part::Text(_))))
                        .collect(),
                    thoughts,
                }
            }),
        }
    }
}

/// The words of the reasoning of `entry`, a reply, or the summary that stands for them (runner
/// contract `harness_move.display_reasoning`). What the harness itself wrote into a reasoning
/// part isn't the model's thinking.
fn thoughts(entry: &Entry) -> Vec<Thought> {
    if entry.role != Role::Assistant {
        return Vec::new();
    }
    let by_host = |id: &str| {
        let marks = entry.facts.iter().flat_map(|facts| &facts.host_parts);
        marks.into_iter().any(|mark| mark.part == id)
    };
    let parts = entry.parts.iter().enumerate();
    let words = parts.filter_map(|(before, part)| {
        let Part::Reasoning(part) = part else {
            return None;
        };
        let words = [&part.text, &part.summary].into_iter().flatten();
        let text = words.into_iter().find(|text| !text.is_empty())?;
        (!by_host(&part.id)).then(|| Thought {
            part: Some(part.id.clone()),
            before,
            text: text.clone(),
        })
    });
    words.collect()
}

/// Name the runner that made a call's key wherever its own rows leave it out: beside this
/// runner's messages such a call would be taken for one of its own.
fn named_carrier(mut facts: EntryFacts, runner: &str) -> EntryFacts {
    let name = |key: bool, carrier: &mut Option<String>| {
        if key && carrier.is_none() {
            *carrier = Some(runner.to_owned());
        }
    };
    for call in &mut facts.tool_calls {
        name(call.call_key.is_some(), &mut call.call_carrier);
    }
    for time in &mut facts.tool_times {
        name(time.call_key.is_some(), &mut time.call_carrier);
    }
    for notice in &mut facts.notices {
        name(true, &mut notice.call_carrier);
    }
    if let Some(delivered) = &mut facts.delivered_as {
        name(delivered.call_key.is_some(), &mut delivered.call_carrier);
    }
    facts
}

/// The send that wrote the message with these facts, as this module's own store would have it.
/// `None` for a message that no send wrote.
fn sent_by(facts: &EntryFacts) -> Option<Delivery> {
    let sent = facts.sender.is_some()
        || facts.send_id.is_some()
        || facts.client_message_id.is_some()
        || facts.notice;
    sent.then(|| {
        let mut marks = MessageMarks::default();
        marks.speaks_for.clone_from(&facts.speaks_for);
        marks.notice = facts.notice;
        marks.keep = facts.keep;
        Delivery {
            sender: facts.sender.clone(),
            send_id: facts.send_id.clone(),
            client_message_id: facts.client_message_id.clone(),
            marks,
            text_sha256: None,
            delivered_as: None,
            template: None,
            notice_maps: facts.notice,
            changed_by: facts.changed_by.clone(),
        }
    })
}

#[cfg(test)]
mod tests;
