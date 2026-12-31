//! A request's messages rendered from a compaction view's render plan
//! (`neutral::plan::HostPlan`), in the Anthropic Messages form Claude Code sends.
//!
//! The plan names entries and their contract parts. The session's history tells which
//! entry each message of the request is and which part each of its content blocks is
//! ([`super::KnownMessage`]); the plan is then applied to Claude Code's own bytes, the way
//! the OpenCode 2 plugin applies it to OpenCode's messages (`opencode2-plugin/thalamus/
//! render.ts`, `renderWithPlan`):
//! - the messages the plan inserts (the view's summary head) go in at their plan
//!   position, as messages of text blocks;
//! - the entries the plan keeps follow in plan order, each one's dropped parts left out,
//!   and the messages newer than the plan covers follow as they are;
//! - a tool part is the `tool_use` block of an answer with its `tool_result` block in the
//!   next user message: they are left out or kept together. An output replacement
//!   replaces the result's `content`, an input replacement one member of the call's
//!   `input`;
//! - a part's number goes in front of its text as `§N§ `, an answer's text first cleaned
//!   of the numbers the model echoed; a tool part's number goes on its result;
//! - the sends that rode a tool part's result follow the result's text, as the gateway
//!   already writes them (`render.rs`);
//! - a message left with no blocks is not sent. That can leave two answers next to each
//!   other, which go out as they are: the provider reads them as one turn
//!   ([`settle_adjacent_answers`]).
//!
//! Every byte the plan doesn't change is Claude Code's, normalised as the session's history
//! reads a message: Claude Code's cache markers are taken off, and a user or system message
//! holding one plain text block is written as that text, as Claude Code writes every message
//! but its request's last. So a message reads the same in every request that carries it.
//! The gateway then puts its own cache markers on ([`cache_markers`]).

use super::media::MediaOrigin;
use super::render::{append_to_block, follow, join, text_block, Note, ResultSend};
use super::request::encoded;
use super::scan::{self, Edits, Malformed, Member, Span};
use super::KnownMessage;
use crate::neutral::plan::HostPlan;
use crate::neutral::views::Lowering;
use cortexkit_compaction_view::render::{PlanItem, PlanPart};
use std::collections::{BTreeSet, HashMap, HashSet};

fn walk(Malformed(at): Malformed) -> String {
    format!("a message could not be walked at byte {at}")
}

/// One message of a request: its bytes and its walked shape.
pub(super) struct Message {
    pub bytes: Vec<u8>,
    members: Vec<Member>,
    pub role: String,
    /// Where the `content` member's value is, when the message has one.
    content: Option<Span>,
    /// The content's blocks, each as its own bytes; string content is one text block.
    pub blocks: Vec<Vec<u8>>,
}

impl Message {
    pub(super) fn parse(bytes: Vec<u8>) -> Result<Self, String> {
        let root = scan::root(&bytes).map_err(walk)?;
        if !scan::is_object(&bytes, &root) {
            return Err("a message is not a JSON object".to_owned());
        }
        let members = scan::object(&bytes, &root).map_err(walk)?;
        let role = scan::member(&members, "role")
            .and_then(|role| scan::string(&bytes, &role.value))
            .ok_or("a message has no role")?;
        let content = scan::member(&members, "content").map(|content| content.value.clone());
        let blocks = match &content {
            None => Vec::new(),
            Some(span) if scan::is_array(&bytes, span) => scan::array(&bytes, span)
                .map_err(walk)?
                .into_iter()
                .map(|item| bytes[item].to_vec())
                .collect(),
            Some(span) if scan::string(&bytes, span).is_some() => {
                vec![literal_block(&bytes[span.clone()])]
            }
            Some(_) => return Err("a message's content is neither text nor a list".to_owned()),
        };
        Ok(Self {
            bytes,
            members,
            role,
            content,
            blocks,
        })
    }

    /// The message with `blocks` as its content and every other member as it was, its
    /// content normalised ([`content_bytes`]).
    pub(super) fn with_blocks(&self, blocks: &[Vec<u8>]) -> Result<Vec<u8>, String> {
        let content = content_bytes(&self.role, blocks);
        let mut edits = Edits::default();
        match &self.content {
            Some(span) => edits.replace(span.clone(), content),
            None => {
                let close = self.bytes.len() - 1;
                let mut added = if self.members.is_empty() {
                    Vec::new()
                } else {
                    b",".to_vec()
                };
                added.extend_from_slice(br#""content":"#);
                added.extend(content);
                edits.replace(close..close, added);
            }
        }
        edits.apply(&self.bytes).map_err(walk)
    }

    /// Whether the message holds a `tool_result` block.
    pub(super) fn has_results(&self) -> bool {
        self.blocks
            .iter()
            .any(|block| kind(block).as_deref() == Some("tool_result"))
    }

    /// Each cache marker's value Claude Code put on the message's blocks.
    pub(super) fn cache_markers(&self) -> Vec<Vec<u8>> {
        self.blocks
            .iter()
            .filter_map(|block| {
                let fields = fields(block).ok()?;
                let marker = scan::member(&fields, "cache_control")?;
                Some(block[marker.value.clone()].to_vec())
            })
            .collect()
    }
}

/// A text block holding the string literal `literal` as it is.
fn literal_block(literal: &[u8]) -> Vec<u8> {
    let mut block = br#"{"type":"text","text":"#.to_vec();
    block.extend_from_slice(literal);
    block.push(b'}');
    block
}

/// A message's content: a user or system message holding one plain text block is written
/// as that text, as Claude Code writes such a message when it isn't a request's last; any
/// other content is the list of its blocks.
fn content_bytes(role: &str, blocks: &[Vec<u8>]) -> Vec<u8> {
    if role != "assistant" {
        if let [only] = blocks {
            if let Some(literal) = plain_text(only) {
                return literal;
            }
        }
    }
    let mut out = b"[".to_vec();
    out.extend(blocks.join(&b","[..]));
    out.push(b']');
    out
}

/// The members of the block, or none for a block that isn't an object.
fn fields(block: &[u8]) -> Result<Vec<Member>, Malformed> {
    let root = scan::root(block)?;
    if !scan::is_object(block, &root) {
        return Ok(Vec::new());
    }
    scan::object(block, &root)
}

/// A block's `type`.
pub(super) fn kind(block: &[u8]) -> Option<String> {
    let fields = fields(block).ok()?;
    scan::string(block, &scan::member(&fields, "type")?.value)
}

/// A block's text, when it is a text block.
pub(super) fn text(block: &[u8]) -> Option<String> {
    let fields = fields(block).ok()?;
    let kind = scan::string(block, &scan::member(&fields, "type")?.value)?;
    (kind == "text")
        .then(|| scan::string(block, &scan::member(&fields, "text")?.value))
        .flatten()
}

/// The text literal of a plain text block: one with exactly a `type` of `text` and a
/// string `text`.
fn plain_text(block: &[u8]) -> Option<Vec<u8>> {
    let fields = fields(block).ok()?;
    if fields.len() != 2 || self::text(block).is_none() {
        return None;
    }
    let text = scan::member(&fields, "text")?;
    Some(block[text.value.clone()].to_vec())
}

/// The block without the cache marker Claude Code put on it.
pub(super) fn without_cache_marker(block: &[u8]) -> Result<Vec<u8>, String> {
    let fields = fields(block).map_err(walk)?;
    let Some(at) = fields.iter().position(|field| field.key == "cache_control") else {
        return Ok(block.to_vec());
    };
    let mut edits = Edits::default();
    for span in scan::member_removals(&fields, &[at]) {
        edits.remove(span);
    }
    edits.apply(block).map_err(walk)
}

/// The object `object` with member `key` holding `value`: in its place when the object
/// has one, else added last, as a JavaScript spread writes it.
fn with_member(object: &[u8], key: &str, value: &[u8]) -> Result<Vec<u8>, String> {
    let root = scan::root(object).map_err(walk)?;
    let fields = scan::object(object, &root).map_err(walk)?;
    let mut edits = Edits::default();
    match scan::member(&fields, key) {
        Some(member) => edits.replace(member.value.clone(), value.to_vec()),
        None => {
            let close = root.end - 1;
            let mut added = if fields.is_empty() {
                Vec::new()
            } else {
                b",".to_vec()
            };
            added.extend(encoded(key));
            added.push(b':');
            added.extend_from_slice(value);
            edits.replace(close..close, added);
        }
    }
    edits.apply(object).map_err(walk)
}

/// The number in front of a part's text.
fn prefix(tag: u64) -> String {
    format!("\u{a7}{tag}\u{a7} ")
}

/// The bytes `text` adds inside a string literal: its encoding without the quotes.
fn inner(text: &str) -> Vec<u8> {
    let literal = encoded(text);
    literal[1..literal.len() - 1].to_vec()
}

/// The text block with `§tag§ ` in front of its text; an answer's text (`clean`) is
/// numbered by the rules of `lowering` (`neutral::views::numbered_reply`).
fn prefixed_text(
    block: &[u8],
    tag: u64,
    clean: bool,
    lowering: Lowering,
) -> Result<Vec<u8>, String> {
    let fields = fields(block).map_err(walk)?;
    let literal = scan::member(&fields, "text")
        .map(|text| text.value.clone())
        .ok_or("a text block has no text")?;
    let written = scan::string(block, &literal).ok_or("a text block's text is not a string")?;
    let mut edits = Edits::default();
    let shown = clean.then(|| crate::neutral::views::numbered_reply(tag, &written, lowering));
    match shown {
        Some(shown) if shown == written => return Ok(block.to_vec()),
        Some(shown) if shown.strip_prefix(&prefix(tag)) != Some(written.as_str()) => {
            edits.replace(literal, encoded(&shown));
        }
        _ => edits.replace(literal.start + 1..literal.start + 1, inner(&prefix(tag))),
    }
    edits.apply(block).map_err(walk)
}

/// A replacement value that must be text.
fn replacement_text<'a>(field: &str, value: &'a serde_json::Value) -> Result<&'a str, String> {
    value
        .as_str()
        .ok_or_else(|| format!("the plan replaces {field} with something that isn't text"))
}

/// A content block of an entry with its part's instruction applied: its replaced text or
/// input member, then its number. A tool part's output, attachments and sends go on its
/// result instead ([`rendered_result`]). `prefixed` holds the parts of the message already
/// numbered: a part's number goes on its first text block only.
fn rendered_part(
    block: Vec<u8>,
    part: &PlanPart,
    clean: bool,
    lowering: Lowering,
    prefixed: &mut HashSet<String>,
) -> Result<Vec<u8>, String> {
    let mut block = block;
    for replace in &part.replace {
        let field = replace.field.as_str();
        if field == "text" {
            block = text_block(replacement_text(field, &replace.value)?);
        } else if let Some(name) = field
            .strip_prefix("input.")
            .filter(|_| kind(&block).as_deref() == Some("tool_use"))
        {
            let value = serde_json::to_vec(&replace.value).map_err(|error| error.to_string())?;
            let fields = fields(&block).map_err(walk)?;
            let input = match scan::member(&fields, "input") {
                Some(input) if scan::is_object(&block, &input.value) => {
                    with_member(&block[input.value.clone()], name, &value)?
                }
                Some(_) => return Err("a tool call's input is not an object".to_owned()),
                None => with_member(b"{}", name, &value)?,
            };
            block = with_member(&block, "input", &input)?;
        } else if !matches!(field, "output" | "attachments" | "delivered") {
            return Err(format!("the plan replaces part field {field}"));
        }
    }
    if let Some(tag) = part.tag.filter(|_| part.prefix) {
        if kind(&block).as_deref() == Some("text") && prefixed.insert(part.id.clone()) {
            block = prefixed_text(&block, tag, clean, lowering)?;
        }
    }
    Ok(block)
}

/// A `tool_result` block with its tool part's instruction applied: the replaced output
/// (its `content`), the attachments it keeps, its number in front of its text, then the
/// sends that rode it, as the OpenCode 2 plugin renders a result (`renderResult`, then
/// `withRides`).
fn rendered_result(block: Vec<u8>, part: &PlanPart, epoch: u32) -> Result<Vec<u8>, String> {
    let mut block = if epoch >= crate::neutral::views::RENDER_EPOCH_RESULT_EDITS {
        result_edits(&block, part)?
    } else {
        block
    };
    for replace in part
        .replace
        .iter()
        .filter(|_| epoch < crate::neutral::views::RENDER_EPOCH_RESULT_EDITS)
    {
        let field = replace.field.as_str();
        match field {
            "output" => {
                let value =
                    serde_json::to_vec(&replace.value).map_err(|error| error.to_string())?;
                block = with_member(&block, "content", &value)?;
            }
            "attachments" => block = kept_attachments(&block, &replace.value)?,
            "delivered" => {}
            _ if field.starts_with("input.") => {}
            _ => return Err(format!("the plan replaces tool result field {field}")),
        }
    }
    if let Some(tag) = part.tag.filter(|_| part.prefix) {
        block = numbered_result(&block, tag, part.empty_result_label.as_deref())?;
    }
    let rides: Vec<&str> = part
        .rides
        .iter()
        .filter_map(|ride| ride.delivered.text.as_deref())
        .collect();
    if !rides.is_empty() {
        let root = scan::root(&block).map_err(walk)?;
        let mut edits = Edits::default();
        append_to_block(&block, &root, &rides, &mut edits).map_err(walk)?;
        block = edits.apply(&block).map_err(walk)?;
    }
    Ok(block)
}

/// Apply both result fields against the stored content, before text removal can change
/// an attachment's position. Unedited blocks retain their original JSON bytes.
fn result_edits(block: &[u8], part: &PlanPart) -> Result<Vec<u8>, String> {
    let mut output = None;
    let mut keep = None;
    for replace in &part.replace {
        match replace.field.as_str() {
            "output" => output = Some(&replace.value),
            "attachments" => {
                keep = Some(
                    replace
                        .value
                        .as_array()
                        .ok_or("the plan's kept attachments are not a list")?
                        .iter()
                        .map(|id| {
                            id.as_str()
                                .ok_or("the plan's attachment id is not a string")
                        })
                        .collect::<Result<HashSet<_>, _>>()?,
                );
            }
            "delivered" => {}
            field if field.starts_with("input.") => {}
            field => return Err(format!("the plan replaces tool result field {field}")),
        }
    }
    let fields = fields(block).map_err(walk)?;
    let content = scan::member(&fields, "content");
    let items = match content.filter(|c| scan::is_array(block, &c.value)) {
        Some(content) => scan::array(block, &content.value).map_err(walk)?,
        None => {
            if keep.as_ref().is_some_and(|keep| !keep.is_empty()) {
                return Err("the plan keeps an attachment the result does not hold".into());
            }
            return match output {
                Some(output) => with_member(
                    block,
                    "content",
                    &serde_json::to_vec(output).map_err(|e| e.to_string())?,
                ),
                None => Ok(block.to_vec()),
            };
        }
    };
    if let Some(keep) = &keep {
        let existing: HashSet<_> = items
            .iter()
            .enumerate()
            .filter(|(_, item)| kind(&block[(*item).clone()]).as_deref() != Some("text"))
            .map(|(at, _)| at.to_string())
            .collect();
        if keep.iter().any(|id| !existing.contains(*id)) {
            return Err("the plan keeps an attachment the result does not hold".into());
        }
    }
    let Some(output) = output else {
        return match part.replace.iter().find(|edit| edit.field == "attachments") {
            Some(edit) => kept_attachments(block, &edit.value),
            None => Ok(block.to_vec()),
        };
    };
    let output = serde_json::to_vec(output).map_err(|e| e.to_string())?;
    let mut wrote = false;
    let mut kept_attachment = false;
    let mut blocks = Vec::new();
    for (at, item) in items.iter().enumerate() {
        let item = &block[item.clone()];
        if kind(item).as_deref() == Some("text") {
            if !wrote {
                blocks.push(with_member(item, "text", &output)?);
                wrote = true;
            }
        } else if keep
            .as_ref()
            .is_none_or(|keep| keep.contains(at.to_string().as_str()))
        {
            kept_attachment = true;
            blocks.push(item.to_vec());
        }
    }
    // An output with no remaining attachment keeps the host's established scalar form.
    if !kept_attachment {
        return with_member(block, "content", &output);
    }
    if !wrote {
        let mut text = br#"{"type":"text","text":"#.to_vec();
        text.extend(output);
        text.push(b'}');
        blocks.insert(0, text);
    }
    let mut content = b"[".to_vec();
    content.extend(blocks.join(&b","[..]));
    content.push(b']');
    with_member(block, "content", &content)
}

/// The result keeping, of its content's items, its text and those at the positions
/// `kept` lists.
fn kept_attachments(block: &[u8], kept: &serde_json::Value) -> Result<Vec<u8>, String> {
    let kept: HashSet<String> = kept
        .as_array()
        .ok_or("the plan's kept attachments are not a list")?
        .iter()
        .map(|position| match position {
            serde_json::Value::String(position) => position.clone(),
            other => other.to_string(),
        })
        .collect();
    let fields = fields(block).map_err(walk)?;
    let Some(content) =
        scan::member(&fields, "content").filter(|c| scan::is_array(block, &c.value))
    else {
        return Ok(block.to_vec());
    };
    let items = scan::array(block, &content.value).map_err(walk)?;
    let removed: Vec<usize> = items
        .iter()
        .enumerate()
        .filter(|(at, item)| {
            kind(&block[(*item).clone()]).as_deref() != Some("text")
                && !kept.contains(&at.to_string())
        })
        .map(|(at, _)| at)
        .collect();
    let mut edits = Edits::default();
    for span in scan::removals(&items, &removed) {
        edits.remove(span);
    }
    edits.apply(block).map_err(walk)
}

/// The result with `§tag§ ` in front of its text: at the start of string content, or of
/// its content's first text item; a result with no text item gets one in front holding
/// the number and `label`.
fn numbered_result(block: &[u8], tag: u64, label: Option<&str>) -> Result<Vec<u8>, String> {
    let number = prefix(tag);
    let labelled = || text_block(&format!("{number}{}", label.unwrap_or_default()));
    let fields = fields(block).map_err(walk)?;
    let mut edits = Edits::default();
    match scan::member(&fields, "content") {
        Some(content) if scan::string(block, &content.value).is_some() => {
            let at = content.value.start + 1;
            edits.replace(at..at, inner(&number));
        }
        Some(content) if scan::is_array(block, &content.value) => {
            let items = scan::array(block, &content.value).map_err(walk)?;
            let first_text = items
                .iter()
                .find(|item| text(&block[(*item).clone()]).is_some());
            match first_text {
                Some(item) => {
                    let item_fields = scan::object(block, item).map_err(walk)?;
                    let literal = scan::member(&item_fields, "text")
                        .ok_or("a text item has no text")?
                        .value
                        .clone();
                    edits.replace(literal.start + 1..literal.start + 1, inner(&number));
                }
                None => {
                    let mut added = labelled();
                    if !items.is_empty() {
                        added.push(b',');
                    }
                    let at = content.value.start + 1;
                    edits.replace(at..at, added);
                }
            }
        }
        _ => {
            let mut content = b"[".to_vec();
            content.extend(labelled());
            content.push(b']');
            return with_member(block, "content", &content);
        }
    }
    edits.apply(block).map_err(walk)
}

/// A message the plan inserts: its texts as text blocks, in the role it names.
fn inserted(role: &impl serde::Serialize, texts: &[String]) -> Result<Option<Out>, String> {
    let role = serde_json::to_value(role)
        .ok()
        .and_then(|role| role.as_str().map(str::to_owned))
        .ok_or("the plan inserts a message without a role")?;
    if texts.is_empty() {
        return Ok(None);
    }
    let blocks: Vec<Vec<u8>> = texts.iter().map(|text| text_block(text)).collect();
    let mut bytes = br#"{"role":"#.to_vec();
    bytes.extend(encoded(&role));
    bytes.extend_from_slice(br#","content":"#);
    bytes.extend(content_bytes(&role, &blocks));
    bytes.push(b'}');
    Ok(Some(Out {
        bytes,
        role,
        mid: None,
        source: None,
        media: MediaOrigin::default(),
    }))
}

/// One message of the rendered request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Out {
    pub bytes: Vec<u8>,
    pub role: String,
    /// The entry it renders; `None` for a message the plan inserts or a note.
    pub mid: Option<String>,
    /// Its position among the request's messages; `None` for a message the plan inserts
    /// or a note.
    pub source: Option<usize>,
    /// Where its media come from in the stored message it renders; empty for a message
    /// the plan inserts or a note, and while media limits are off.
    pub media: MediaOrigin,
}

/// How one of the request's messages is rendered.
enum Mode<'p> {
    /// An entry the plan keeps: its parts' instructions, by part id, and the parts it
    /// leaves out.
    Kept {
        parts: HashMap<&'p str, &'p PlanPart>,
        dropped: HashSet<&'p str>,
    },
    /// Newer than the plan covers: sent as it is.
    AsIs,
    /// An entry the plan doesn't keep, carrying the results of calls it keeps: sent with
    /// those results alone.
    ResultsOnly,
}

/// What becomes of a block. `Apply` carries the position of the message whose part it
/// is: a result's part belongs to its call, in the answer before it.
enum Fate<'p> {
    Keep,
    Drop,
    Apply(&'p PlanPart, usize),
}

/// Why a plan couldn't be rendered over a request. `edit` names the part, by its entry and
/// part id, whose view edits (its `replace` list) failed to apply, when they did: the
/// runner can then serve that view without that part's edits, and the request is rendered
/// again. A failure that isn't one part's edits names none.
#[derive(Debug)]
pub(super) struct RenderFailed {
    pub why: String,
    pub edit: Option<EditAt>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct EditAt {
    pub mid: String,
    pub part: String,
}

impl From<String> for RenderFailed {
    fn from(why: String) -> Self {
        Self { why, edit: None }
    }
}

impl From<RenderFailed> for String {
    fn from(failed: RenderFailed) -> Self {
        failed.why
    }
}

/// `why`, from rendering `part` of entry `mid`, laid on the part's edits when it has any:
/// with none, the failure is the request's own, not the view's.
fn located(why: String, mid: &str, part: &PlanPart) -> RenderFailed {
    let edit = (!part.replace.is_empty()).then(|| EditAt {
        mid: mid.to_owned(),
        part: part.id.clone(),
    });
    RenderFailed { why, edit }
}

/// Render `plan` over `messages`, the request's messages with Claude Code's marker taken
/// out, given what the session's history knows of each (`known`, by position). `Err` says
/// why the plan can't be rendered over them: the step is then refused.
pub(super) fn render_anthropic(
    messages: &[Message],
    known: &[KnownMessage],
    plan: &HostPlan,
    epoch: u32,
) -> Result<Vec<Out>, RenderFailed> {
    if messages.len() != known.len() {
        return Err("the request's messages and their entries don't pair"
            .to_owned()
            .into());
    }
    let mut by_mid: HashMap<&str, usize> = HashMap::new();
    for (at, message) in known.iter().enumerate() {
        if by_mid.insert(message.mid.as_str(), at).is_some() {
            return Err(format!("two of the request's messages are entry {}", message.mid).into());
        }
        if message.parts.len() != messages[at].blocks.len() {
            return Err(format!(
                "entry {} names {} parts for a message of {} blocks",
                message.mid,
                message.parts.len(),
                messages[at].blocks.len()
            )
            .into());
        }
    }
    enum Slot {
        Inserted(Out),
        Message(usize),
    }
    let mut slots = Vec::new();
    let mut modes: HashMap<usize, Mode<'_>> = HashMap::new();
    for item in &plan.items {
        match item {
            PlanItem::Insert { role, texts, .. } => {
                if let Some(out) = inserted(role, texts)? {
                    slots.push(Slot::Inserted(out));
                }
            }
            PlanItem::Entry { mid, parts, .. } => {
                let at = *by_mid.get(mid.as_str()).ok_or_else(|| {
                    format!("the plan keeps entry {mid}, which this request doesn't carry")
                })?;
                let dropped = plan
                    .drop
                    .get(mid)
                    .map(|parts| parts.iter().map(String::as_str).collect())
                    .unwrap_or_default();
                let parts = parts.iter().map(|part| (part.id.as_str(), part)).collect();
                if modes.insert(at, Mode::Kept { parts, dropped }).is_some() {
                    return Err(format!("the plan keeps entry {mid} twice").into());
                }
                slots.push(Slot::Message(at));
            }
        }
    }
    // The messages newer than the plan covers, in request order.
    let through = through_ordinal(plan, known)?;
    for (at, message) in known.iter().enumerate() {
        if !modes.contains_key(&at) && through.is_none_or(|through| message.ordinal > through) {
            modes.insert(at, Mode::AsIs);
            slots.push(Slot::Message(at));
        }
    }
    // A message holding the results of calls the plan keeps goes right after their answer,
    // even when the plan doesn't keep it.
    for (at, message) in messages.iter().enumerate().skip(1) {
        if modes.contains_key(&at) || !message.has_results() {
            continue;
        }
        let answer = slots
            .iter()
            .position(|slot| matches!(slot, Slot::Message(owner) if *owner == at - 1));
        if let Some(answer) = answer {
            modes.insert(at, Mode::ResultsOnly);
            slots.insert(answer + 1, Slot::Message(at));
        }
    }

    let lowering = Lowering {
        epoch,
        signs_above: plan.signs_above,
    };
    let mut out = Vec::with_capacity(slots.len());
    for slot in slots {
        match slot {
            Slot::Inserted(inserted) => out.push(inserted),
            Slot::Message(at) => {
                if let Some((bytes, media)) =
                    rendered_message(messages, known, &modes, at, lowering)?
                {
                    out.push(Out {
                        bytes,
                        role: messages[at].role.clone(),
                        mid: Some(known[at].mid.clone()),
                        source: Some(at),
                        media,
                    });
                }
            }
        }
    }
    settle_adjacent_answers(&mut out)?;
    Ok(out)
}

/// Answers come to stand next to each other when a view drops every call of an answer and
/// keeps its text: the message with the calls' results is then left out too. The provider
/// accepts that and joins them into one turn, but refuses a turn holding the reasoning of
/// more than one of its own answers. Reasoning can only go out unchanged or not at all, so
/// such a run of answers goes out without any.
fn settle_adjacent_answers(out: &mut Vec<Out>) -> Result<(), String> {
    let mut start = 0;
    while start < out.len() {
        let end = out[start..]
            .iter()
            .position(|message| message.role != "assistant")
            .map_or(out.len(), |length| start + length);
        if end - start > 1 {
            let answers = out[start..end]
                .iter()
                .map(|answer| Message::parse(answer.bytes.clone()))
                .collect::<Result<Vec<_>, _>>()?;
            let reasoning = |block: &Vec<u8>| {
                matches!(
                    kind(block).as_deref(),
                    Some("thinking" | "redacted_thinking")
                )
            };
            let count = answers
                .iter()
                .flat_map(|answer| &answer.blocks)
                .filter(|block| reasoning(block))
                .count();
            if count > 1 {
                for (message, answer) in out[start..end].iter_mut().zip(&answers) {
                    let mut kept = answer.blocks.clone();
                    kept.retain(|block| !reasoning(block));
                    message.bytes = if kept.is_empty() {
                        Vec::new()
                    } else {
                        answer.with_blocks(&kept)?
                    };
                }
            }
        }
        start = end + 1;
    }
    out.retain(|message| !message.bytes.is_empty());
    Ok(())
}

/// The ordinal of the newest entry the plan covers: the messages after it that no item
/// names are sent as they are. `None` when the plan covers none.
fn through_ordinal(plan: &HostPlan, known: &[KnownMessage]) -> Result<Option<u64>, String> {
    let Some(through) = &plan.through else {
        return Ok(None);
    };
    if let Some(message) = known.iter().find(|message| message.mid == *through) {
        return Ok(Some(message.ordinal));
    }
    plan.items
        .iter()
        .find_map(|item| match item {
            PlanItem::Entry { mid, ordinal, .. } if mid == through => Some(*ordinal),
            _ => None,
        })
        .map(Some)
        .ok_or_else(|| format!("the plan covers entry {through}, which this request doesn't carry"))
}

/// The message at `at` rendered by its mode, with where its media come from in the stored
/// message ([`MediaOrigin`]); `None` when no
/// block of it is left.
fn rendered_message(
    messages: &[Message],
    known: &[KnownMessage],
    modes: &HashMap<usize, Mode<'_>>,
    at: usize,
    lowering: Lowering,
) -> Result<Option<(Vec<u8>, MediaOrigin)>, RenderFailed> {
    let message = &messages[at];
    let clean = message.role == "assistant";
    let mut origin = MediaOrigin::default();
    // The position of the stored block among the stored message's media blocks.
    let mut stored_media = 0;
    let mut prefixed = HashSet::new();
    let mut blocks = Vec::with_capacity(message.blocks.len());
    for (index, block) in message.blocks.iter().enumerate() {
        let block = without_cache_marker(block)?;
        let stored_kind = kind(&block);
        if stored_kind.as_deref() == Some("tool_result") {
            let fate = result_fate(messages, known, modes, at, &block)?;
            let rendered = match fate {
                Fate::Keep => Some((block.clone(), None)),
                Fate::Drop => None,
                Fate::Apply(part, owner) => Some((
                    rendered_result(block.clone(), part, lowering.epoch)
                        .map_err(|why| located(why, &known[owner].mid, part))?,
                    Some(part),
                )),
            };
            if let Some((rendered, part)) = rendered {
                if let Some((call, survivors)) = result_origin(&block, &rendered, part) {
                    origin.results.insert(call, survivors);
                }
                blocks.push(rendered);
            }
            continue;
        }
        let media = matches!(stored_kind.as_deref(), Some("image" | "document"));
        let ordinal = media.then_some(stored_media);
        stored_media += usize::from(media);
        let rendered = match &modes[&at] {
            Mode::AsIs => Some(block),
            Mode::ResultsOnly => None,
            Mode::Kept { parts, dropped } => match &known[at].parts[index] {
                None => Some(block),
                Some(id) if dropped.contains(id.as_str()) => None,
                Some(id) => match parts.get(id.as_str()) {
                    None => Some(block),
                    Some(part) => Some(
                        rendered_part(block, part, clean, lowering, &mut prefixed)
                            .map_err(|why| located(why, &known[at].mid, part))?,
                    ),
                },
            },
        };
        if let Some(rendered) = rendered {
            if matches!(kind(&rendered).as_deref(), Some("image" | "document")) {
                origin.own.push(ordinal);
            }
            blocks.push(rendered);
        }
    }
    if blocks.is_empty() && !message.blocks.is_empty() {
        return Ok(None);
    }
    Ok(message
        .with_blocks(&blocks)
        .map(|bytes| Some((bytes, origin)))?)
}

/// The call a stored tool result answers and, for each non-text item its rendered form
/// keeps, in order, that item's position in the stored result: the stored non-text items
/// a kept-attachments edit (`part`) keeps, else all of them. `None` when the rendered
/// result doesn't hold exactly those items, so no stored place can be proved for them.
fn result_origin(
    stored: &[u8],
    rendered: &[u8],
    part: Option<&PlanPart>,
) -> Option<(String, Vec<Option<usize>>)> {
    let call = tool_use_id_of_result(stored)?;
    let keep: Option<HashSet<String>> = part.and_then(|part| {
        part.replace
            .iter()
            .find(|edit| edit.field == "attachments")
            .and_then(|edit| edit.value.as_array())
            .map(|kept| {
                kept.iter()
                    .map(|position| match position {
                        serde_json::Value::String(position) => position.clone(),
                        other => other.to_string(),
                    })
                    .collect()
            })
    });
    let survivors: Vec<Option<usize>> = nontext_items(stored)?
        .into_iter()
        .filter(|at| {
            keep.as_ref()
                .is_none_or(|keep| keep.contains(&at.to_string()))
        })
        .map(Some)
        .collect();
    (nontext_items(rendered)?.len() == survivors.len()).then_some((call, survivors))
}

/// The id of the call a `tool_result` block answers.
fn tool_use_id_of_result(block: &[u8]) -> Option<String> {
    let fields = fields(block).ok()?;
    scan::member(&fields, "tool_use_id").and_then(|id| scan::string(block, &id.value))
}

/// The positions of a tool result's non-text content items, in order; none when its
/// content is a string.
fn nontext_items(block: &[u8]) -> Option<Vec<usize>> {
    let fields = fields(block).ok()?;
    let Some(content) =
        scan::member(&fields, "content").filter(|c| scan::is_array(block, &c.value))
    else {
        return Some(Vec::new());
    };
    Some(
        scan::array(block, &content.value)
            .ok()?
            .into_iter()
            .enumerate()
            .filter(|(_, item)| kind(&block[item.clone()]).as_deref() != Some("text"))
            .map(|(at, _)| at)
            .collect(),
    )
}

/// What becomes of `result`, a `tool_result` block of the message at `at`: it follows its
/// call's tool part, in the answer just before it.
fn result_fate<'p>(
    messages: &[Message],
    known: &[KnownMessage],
    modes: &'p HashMap<usize, Mode<'p>>,
    at: usize,
    result: &[u8],
) -> Result<Fate<'p>, String> {
    if matches!(modes[&at], Mode::AsIs) {
        return Ok(Fate::Keep);
    }
    let fields = fields(result).map_err(walk)?;
    let call = scan::member(&fields, "tool_use_id")
        .and_then(|id| scan::string(result, &id.value))
        .ok_or("a tool result names no call")?;
    let owner = at
        .checked_sub(1)
        .filter(|owner| messages[*owner].role == "assistant");
    let held = owner.and_then(|owner| {
        messages[owner]
            .blocks
            .iter()
            .position(|block| tool_use_id(block).as_deref() == Some(call.as_str()))
            .map(|index| (owner, index))
    });
    let Some((owner, index)) = held else {
        return Err(format!(
            "the result of call {call} doesn't follow the answer making it"
        ));
    };
    Ok(match modes.get(&owner) {
        None | Some(Mode::ResultsOnly) => Fate::Drop,
        Some(Mode::AsIs) => Fate::Keep,
        Some(Mode::Kept { parts, dropped }) => match &known[owner].parts[index] {
            None => Fate::Keep,
            Some(id) if dropped.contains(id.as_str()) => Fate::Drop,
            Some(id) => parts
                .get(id.as_str())
                .map_or(Fate::Keep, |part| Fate::Apply(part, owner)),
        },
    })
}

/// The id of a `tool_use` block.
fn tool_use_id(block: &[u8]) -> Option<String> {
    let fields = fields(block).ok()?;
    if scan::string(block, &scan::member(&fields, "type")?.value)? != "tool_use" {
        return None;
    }
    scan::string(block, &scan::member(&fields, "id")?.value)
}

/// The call a `tool_result` block answers.
fn result_call(block: &[u8]) -> Option<String> {
    let fields = fields(block).ok()?;
    if scan::string(block, &scan::member(&fields, "type")?.value)? != "tool_result" {
        return None;
    }
    scan::string(block, &scan::member(&fields, "tool_use_id")?.value)
}

/// Place the plan notes and the turn notes (the `sends` that go out as a note) on the
/// rendered request `out`, as the gateway places them on a request it renders from the
/// plan alone (`render.rs`): each plan note right after the user message it names, by
/// entry id, or at the end of that message's content where a system message can't stand
/// after it; each turn note right after the message holding its call's result, or
/// appended to that result where a system message can't stand. A system message already
/// standing there takes the texts into its content. The sends that rode a result without
/// being a note come from the plan's parts instead ([`rendered_result`]). Answers the
/// `after` of every plan note, and the call key of every turn note, whose message the
/// request doesn't carry.
pub(super) fn place_notes(
    out: &mut Vec<Out>,
    notes: &[Note],
    sends: &[ResultSend],
) -> Result<(Vec<String>, Vec<String>), String> {
    let mut missing = Vec::new();
    let mut unplaced = Vec::new();
    let mut placed: Vec<(usize, Vec<&str>)> = Vec::new();
    for note in notes {
        let found = out.iter().position(|message| {
            message.role == "user" && message.mid.as_deref() == Some(note.after.as_str())
        });
        match found {
            Some(at) => follow(&mut placed, at, note.texts.iter().map(String::as_str)),
            None if !missing.contains(&note.after) => missing.push(note.after.clone()),
            None => {}
        }
    }
    // The texts appended to each result, by the message and the block holding it.
    let mut appended: Vec<((usize, usize), Vec<&str>)> = Vec::new();
    for send in sends.iter().filter(|send| send.note) {
        let Some((at, block)) = result_holder(out, send)? else {
            unplaced.push(send.call_key());
            continue;
        };
        if may_precede(out, at) {
            follow(&mut placed, at, [send.text.as_str()]);
            continue;
        }
        match appended.iter_mut().find(|(spot, _)| *spot == (at, block)) {
            Some((_, texts)) => texts.push(&send.text),
            None => appended.push(((at, block), vec![&send.text])),
        }
    }
    for ((at, block), texts) in appended {
        let message = Message::parse(out[at].bytes.clone())?;
        let mut blocks = message.blocks.clone();
        let root = scan::root(&blocks[block]).map_err(walk)?;
        let mut edits = Edits::default();
        append_to_block(&blocks[block], &root, &texts, &mut edits).map_err(walk)?;
        blocks[block] = edits.apply(&blocks[block]).map_err(walk)?;
        out[at].bytes = message.with_blocks(&blocks)?;
    }
    // Placed last first, so the positions still to place hold.
    placed.sort_by_key(|(at, _)| std::cmp::Reverse(*at));
    for (at, texts) in placed {
        if texts.is_empty() {
            continue;
        }
        let blocks: Vec<Vec<u8>> = texts.iter().map(|text| text_block(text)).collect();
        // A system message may stand only before an answer or at the end. A view can keep
        // two prompts and leave out the answer between them, so the message a plan note
        // follows may be followed by another user message: the note's texts then end that
        // message's own content, and the request still meets the provider's rules.
        if !may_precede(out, at) {
            let bytes = out[at].bytes.clone();
            let root = scan::root(&bytes).map_err(walk)?;
            let mut edits = Edits::default();
            join(&bytes, &root, &blocks, &mut edits).map_err(walk)?;
            out[at].bytes = edits.apply(&bytes).map_err(walk)?;
            continue;
        }
        match out.get(at + 1).filter(|next| next.role == "system") {
            Some(control) => {
                let bytes = control.bytes.clone();
                let root = scan::root(&bytes).map_err(walk)?;
                let mut edits = Edits::default();
                join(&bytes, &root, &blocks, &mut edits).map_err(walk)?;
                out[at + 1].bytes = edits.apply(&bytes).map_err(walk)?;
            }
            None => {
                let mut message = br#"{"role":"system","content":["#.to_vec();
                message.extend(blocks.join(&b","[..]));
                message.extend_from_slice(b"]}");
                out.insert(
                    at + 1,
                    Out {
                        bytes: message,
                        role: "system".to_owned(),
                        mid: None,
                        source: None,
                        media: MediaOrigin::default(),
                    },
                );
            }
        }
    }
    Ok((missing, unplaced))
}

/// Where the result of `send`'s call stands in `out`: the message holding it and its
/// block's position there. The call is the `tool_use` block with the send's id in the
/// answer whose entry is the send's answer; its result is in the message right after it.
fn result_holder(out: &[Out], send: &ResultSend) -> Result<Option<(usize, usize)>, String> {
    for (at, message) in out.iter().enumerate() {
        if message.role != "assistant" || message.mid.as_deref() != Some(send.mid.as_str()) {
            continue;
        }
        let answer = Message::parse(message.bytes.clone())?;
        let calls = |block: &Vec<u8>| tool_use_id(block).as_deref() == Some(send.tool_use.as_str());
        if !answer.blocks.iter().any(calls) {
            continue;
        }
        let Some(next) = out.get(at + 1).filter(|next| next.role == "user") else {
            return Ok(None);
        };
        let results = Message::parse(next.bytes.clone())?;
        return Ok(results
            .blocks
            .iter()
            .position(|block| result_call(block).as_deref() == Some(send.tool_use.as_str()))
            .map(|block| (at + 1, block)));
    }
    Ok(None)
}

/// Whether a system message placed right after the message at `at` would stand where the
/// provider takes one: before an answer, or at the end. A system message already standing
/// right after `at` is the one it would join.
fn may_precede(out: &[Out], at: usize) -> bool {
    let mut next = at + 1;
    if out
        .get(next)
        .is_some_and(|message| message.role == "system")
    {
        next += 1;
    }
    out.get(next)
        .is_none_or(|message| message.role == "assistant")
}

/// The position of the request's newest run among `messages`: its last user message
/// with at least one content block and no tool result. Returns 0 if there is none.
pub(super) fn run_start(messages: &[Message]) -> usize {
    messages
        .iter()
        .rposition(|message| {
            message.role == "user" && !message.blocks.is_empty() && !message.has_results()
        })
        .unwrap_or(0)
}

/// Whether the provider takes a cache marker on `block`: not on reasoning, and not on an
/// empty text.
fn cacheable(block: &[u8]) -> bool {
    match kind(block).as_deref() {
        None | Some("thinking" | "redacted_thinking") => false,
        Some("text") => text(block).is_some_and(|text| !text.is_empty()),
        Some(_) => true,
    }
}

/// The last block of `out[..end]` that takes a cache marker: its message and its position
/// there.
fn last_cacheable(out: &[Out], end: usize) -> Result<Option<(usize, usize)>, String> {
    for at in (0..end).rev() {
        let message = Message::parse(out[at].bytes.clone())?;
        if let Some(block) = message.blocks.iter().rposition(|block| cacheable(block)) {
            return Ok(Some((at, block)));
        }
    }
    Ok(None)
}

/// Put the gateway's cache markers, each holding `marker`, on the rendered request `out`,
/// whose messages carry none: one on the last block of the settled part (the messages
/// before the newest run, which starts at the request's message `run_start`), and one on
/// the newest message's last block. Either goes on the nearest block before it that takes
/// a marker; one block takes one marker.
pub(super) fn cache_markers(
    out: &mut [Out],
    run_start: usize,
    marker: &[u8],
) -> Result<(), String> {
    let settled_end = out
        .iter()
        .position(|message| message.source.is_some_and(|source| source >= run_start))
        .unwrap_or(out.len());
    let spots: BTreeSet<(usize, usize)> = [
        last_cacheable(out, settled_end)?,
        last_cacheable(out, out.len())?,
    ]
    .into_iter()
    .flatten()
    .collect();
    for (at, block) in spots {
        let message = Message::parse(out[at].bytes.clone())?;
        let mut blocks = message.blocks.clone();
        blocks[block] = with_member(&blocks[block], "cache_control", marker)?;
        out[at].bytes = message.with_blocks(&blocks)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
