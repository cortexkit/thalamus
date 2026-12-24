//! A tool result's text while its `post_tool` hooks change it, and the cut that follows them
//! (llm-runner §11.3.1).
//!
//! What a hook puts before or after a block is kept apart from the block's own text. The cut
//! measures and shortens only the own text, so an addition is never cut away and never
//! counts, except toward a host's own limit, which is measured on all the host receives.
//! Text that a `replace` left is the block's own text.
use super::{HostErrorLimit, HostFailedResults, Outcome};
use crate::tool_result;
use cortexkit_role_llm_runner::tool_result_limit::{self as limit, ResultCut};
use cortexkit_role_step_transform_provider::answer::Operation;
use cortexkit_role_tool_provider::result::{self, ContentPart, ImageContent, ToolResult};
use serde_json::{json, Value};

/// The members a result keeps after a hook replaced text in it. The same text can stand in
/// any other member, such as `structuredContent`, where no hook has seen it.
const KEPT_WHEN_REPLACED: &[&str] = &["isError", "errorCode", "held", "output_refs"];

#[derive(Default)]
struct Block {
    before: String,
    body: String,
    after: String,
}

impl Block {
    fn new(body: String) -> Self {
        Self {
            body,
            ..Self::default()
        }
    }

    fn added(&self) -> bool {
        !self.before.is_empty() || !self.after.is_empty()
    }

    fn text(&self) -> String {
        [&*self.before, &self.body, &self.after].concat()
    }
}

/// One part of a result, in its order.
enum Part {
    Text(Block),
    /// A picture. It counts toward no limit and stays where it is.
    Media(Value),
    /// A part of a type this runner doesn't know. A cut keeps it whole or drops it.
    Unknown(Value),
}

/// A result's text on its way through its hooks.
pub(crate) struct HookedText {
    parts: Vec<Part>,
    /// What was left out to fit the text into a hook call.
    left_out: Option<ResultCut>,
    changed: bool,
    replaced: bool,
}

/// The bytes that `text` takes between the quotes of a compact JSON string.
fn json_bytes(text: &str) -> usize {
    text.bytes().map(json_byte).sum()
}

fn json_byte(byte: u8) -> usize {
    match byte {
        b'"' | b'\\' | b'\n' | b'\r' | b'\t' | 0x08 | 0x0c => 2,
        0..=0x1f => 6,
        _ => 1,
    }
}

/// How much of the start of `text` is kept when `room` bytes of JSON are left for it: up to
/// the end of the last line that fits, or, when not even the first line fits, up to the last
/// character that does. A `\r\n` pair is never split.
fn keep(text: &str, room: usize) -> usize {
    let (mut used, mut line, mut end) = (0, 0, 0);
    for (at, char) in text.char_indices() {
        let next = at + char.len_utf8();
        used += json_bytes(&text[at..next]);
        if used > room {
            break;
        }
        end = next;
        if char == '\n' {
            line = next;
        }
    }
    if line > 0 {
        return line;
    }
    if text[..end].ends_with('\r') && text[end..].starts_with('\n') {
        end -= 1;
    }
    end
}

/// The note in its place: on a line of its own after `kept`, the last text before it.
fn note_after(kept: &str, cut: &ResultCut) -> String {
    let note = limit::cut_note(cut);
    if kept.is_empty() || kept.ends_with('\n') {
        note
    } else {
        format!("\n{note}")
    }
}

fn added_up(first: Option<ResultCut>, second: Option<ResultCut>) -> Option<ResultCut> {
    match (first, second) {
        (Some(a), Some(b)) => Some(ResultCut::new(
            a.lines_omitted + b.lines_omitted,
            a.bytes_omitted + b.bytes_omitted,
        )),
        (one, other) => one.or(other),
    }
}

impl HookedText {
    fn new(parts: Vec<Part>) -> Self {
        Self {
            parts,
            left_out: None,
            changed: false,
            replaced: false,
        }
    }

    /// The model's part of a completed reply, or `None` when it holds no text. `decoded` is
    /// the reply when it was negotiated as `tool-result/v1`; any other is read by the rules
    /// for older replies, as the cut and the hosts read it.
    pub(crate) fn of_result(body: &Value, decoded: Option<&ToolResult>) -> Option<Self> {
        let part = |part: &ContentPart, raw: Option<&Value>| {
            let raw = || raw.cloned().unwrap_or_else(|| json!(part));
            match part {
                ContentPart::Text { text } => Part::Text(Block::new(text.clone())),
                ContentPart::Image(_) => Part::Media(raw()),
                _ => Part::Unknown(raw()),
            }
        };
        let parts: Vec<Part> = if let Some(typed) = decoded {
            let raw = body["content"].as_array();
            let raw = |at: usize| raw.and_then(|raw| raw.get(at));
            let typed = typed.content.iter().enumerate();
            typed.map(|(at, typed)| part(typed, raw(at))).collect()
        } else if let Some(output) = tool_result::legacy_output(body).and_then(Value::as_str) {
            vec![Part::Text(Block::new(output.to_owned()))]
        } else {
            let projected = if body.is_object() {
                limit::project_legacy_envelope(body)
            } else {
                limit::project_legacy(body)
            };
            match projected {
                limit::LegacyModelProjection::Parts(parts) => {
                    parts.iter().map(|typed| part(typed, None)).collect()
                }
                limit::LegacyModelProjection::AdapterMediaRequired => body["content"]
                    .as_array()?
                    .iter()
                    .map(|raw| match raw["text"].as_str() {
                        Some(text) if raw["type"] == "text" => {
                            Part::Text(Block::new(text.to_owned()))
                        }
                        _ => Part::Media(raw.clone()),
                    })
                    .collect(),
                _ => return None,
            }
        };
        parts
            .iter()
            .any(|part| matches!(part, Part::Text(_)))
            .then(|| Self::new(parts))
    }

    pub(super) fn of_message(message: String) -> Self {
        Self::new(vec![Part::Text(Block::new(message))])
    }

    /// Whether anything is different from what the provider answered.
    pub(super) fn changed(&self) -> bool {
        self.changed || self.left_out.is_some()
    }

    pub(super) fn replaced(&self) -> bool {
        self.replaced
    }

    pub(crate) fn left_out(&self) -> Option<ResultCut> {
        self.left_out
    }

    /// The text blocks as the next hook gets them.
    pub(crate) fn blocks(&self) -> Vec<String> {
        self.text_blocks().map(Block::text).collect()
    }

    fn text_blocks(&self) -> impl Iterator<Item = &Block> {
        self.parts.iter().filter_map(|part| match part {
            Part::Text(block) => Some(block),
            _ => None,
        })
    }

    /// Bring the blocks, as compact JSON, down to `max` bytes by cutting the result's own
    /// text. Answers whether they fit: they don't when what hooks added is over it alone.
    pub(crate) fn fit(&mut self, max: usize) -> bool {
        // Each block takes its quotes and a comma; the last has no comma, and the array has
        // two brackets.
        const AROUND: usize = 3;
        let size = |block: &Block| {
            json_bytes(&block.before) + json_bytes(&block.body) + json_bytes(&block.after)
        };
        let whole = |block: &Block| AROUND + size(block);
        if 1 + self.text_blocks().map(whole).sum::<usize>() <= max {
            return true;
        }
        let added: usize = self
            .text_blocks()
            .filter(|block| block.added())
            .map(|block| AROUND + json_bytes(&block.before) + json_bytes(&block.after))
            .sum();
        let Some(mut room) = max.checked_sub(1 + added) else {
            return false;
        };
        let before = self.own_size();
        let mut past = false;
        self.parts.retain_mut(|part| match part {
            Part::Media(_) => true,
            Part::Unknown(_) => !past,
            Part::Text(block) => {
                let around = if block.added() { 0 } else { AROUND };
                let need = around + json_bytes(&block.body);
                if !past && need <= room {
                    room -= need;
                    return true;
                }
                let kept = if past {
                    0
                } else {
                    keep(&block.body, room.saturating_sub(around))
                };
                past = true;
                block.body.truncate(kept);
                kept > 0 || block.added()
            }
        });
        let after = self.own_size();
        let left_out = ResultCut::new(
            before.lines_omitted - after.lines_omitted,
            before.bytes_omitted - after.bytes_omitted,
        );
        self.left_out = added_up(self.left_out, Some(left_out));
        true
    }

    /// The own text as the shared cut reads it, with each picture as a stand-in.
    fn own(&self) -> ToolResult {
        let content = self.parts.iter().map(|part| match part {
            Part::Text(block) => ContentPart::text(&*block.body),
            Part::Media(_) => ContentPart::image(ImageContent::new("image/png", "", 1, 1)),
            Part::Unknown(raw) => ContentPart::Unknown(raw.clone()),
        });
        ToolResult::new(content.collect())
    }

    /// The lines and bytes of the own text, as the limits count them.
    fn own_size(&self) -> ResultCut {
        let own = self.own();
        ResultCut::new(
            result::model_visible_lines(&own),
            result::model_visible_bytes(&own),
        )
    }

    /// Apply a hook's operations. The caller has checked them against [`Self::blocks`].
    pub(crate) fn apply(&mut self, operations: &[Operation]) {
        let mut blocks: Vec<&mut Block> = self
            .parts
            .iter_mut()
            .filter_map(|part| match part {
                Part::Text(block) => Some(block),
                _ => None,
            })
            .collect();
        for operation in operations {
            let block = operation.block().and_then(|at| blocks.get_mut(at as usize));
            let Some(block) = block else { continue };
            match operation {
                Operation::Prepend { text, .. } => {
                    block.before.insert_str(0, text);
                    self.changed |= !text.is_empty();
                }
                Operation::Append { text, .. } => {
                    block.after.push_str(text);
                    self.changed |= !text.is_empty();
                }
                Operation::Replace { value, .. } => {
                    if *value == block.text() {
                        continue;
                    }
                    **block = Block::new(value.clone());
                    self.changed = true;
                    self.replaced = true;
                }
                _ => {}
            }
        }
    }

    /// Cut the own text to the shared limits, and to `host`'s when the result is all text,
    /// and put the parts back together. The note comes last.
    pub(super) fn finish(self, host: Option<&HostErrorLimit>) -> (Vec<Value>, Option<ResultCut>) {
        let texts_only = self.parts.iter().all(|part| matches!(part, Part::Text(_)));
        let Some(host) = host.filter(|_| texts_only) else {
            return self.composed(None);
        };
        // The shared cut fits the own text and its note to a limit. What hooks added, and a
        // note that counts more than this cut alone, take room of that limit.
        let units = |content: &[Value]| {
            let texts = content.iter().filter_map(|part| part["text"].as_str());
            texts.map(|text| host.unit.measure(text)).sum::<usize>()
                + content.len().saturating_sub(1) * host.unit.measure(&host.joiner)
        };
        let mut room = host.max;
        loop {
            let limit = HostErrorLimit::new(host.unit, room, host.joiner.clone());
            let composed = self.composed(Some(&limit));
            let over = units(&composed.0).saturating_sub(host.max);
            if over == 0 {
                return composed;
            }
            if room == 0 {
                tracing::warn!(target: "native_tools", over,
                    "what a result's hooks added is over the host's own limit by itself; the host will shorten it");
                return composed;
            }
            room = room.saturating_sub(over);
        }
    }

    fn composed(&self, host: Option<&HostErrorLimit>) -> (Vec<Value>, Option<ResultCut>) {
        let mut own = self.own();
        let cut = match host {
            Some(host) => limit::cut_for_host_limits(&mut own, None, Some(host)),
            None => limit::cut(&mut own),
        };
        if cut.is_some() {
            own.content.pop();
        }
        // The cut keeps every picture, and of the other parts the first ones.
        let kept = own.content.iter();
        let mut kept = kept.filter(|part| !matches!(part, ContentPart::Image(_)));
        let mut content = Vec::new();
        for part in &self.parts {
            match part {
                Part::Media(raw) => content.push(raw.clone()),
                Part::Unknown(raw) => {
                    if kept.next().is_some() {
                        content.push(raw.clone());
                    }
                }
                Part::Text(block) => {
                    let body = match kept.next() {
                        Some(ContentPart::Text { text }) => &**text,
                        _ if block.added() => "",
                        _ => continue,
                    };
                    let text = [&*block.before, body, &block.after].concat();
                    content.push(json!({"type": "text", "text": text}));
                }
            }
        }
        let cut = added_up(self.left_out, cut);
        if let Some(cut) = &cut {
            let last = content.iter().rev().find(|part| part["type"] == "text");
            let last = last.and_then(|part| part["text"].as_str());
            let note = note_after(last.unwrap_or_default(), cut);
            content.push(json!({"type": "text", "text": note}));
        }
        (content, cut)
    }

    /// The message when it is the block's own text alone, whole or as a hook replaced it.
    pub(super) fn plain_message(&self) -> Option<&str> {
        let block = self.text_blocks().next()?;
        (self.left_out.is_none() && !block.added()).then_some(&*block.body)
    }

    /// The refusal `code` with this text as its message, cut to the shared limits and to what
    /// `host` may be handed for the whole outcome. A message is one text, so the note stands
    /// in it on its own last line.
    pub(super) fn finish_refusal(
        self,
        code: String,
        detail: Value,
        host: Option<(HostFailedResults, HostErrorLimit)>,
        call: &str,
    ) -> (Outcome, Option<ResultCut>) {
        let empty = Block::default();
        let block = self.text_blocks().next().unwrap_or(&empty);
        let refusal = |message: &str, detail: &Value| Outcome::ProviderError {
            code: code.clone(),
            message: message.to_owned(),
            detail: detail.clone(),
        };
        // The message with the first `bytes` of the own text.
        let composed = |bytes: usize| {
            let kept = &block.body[..bytes];
            let cut = (bytes < block.body.len()).then(|| {
                let lines = result::text_lines(&block.body) - result::text_lines(kept);
                ResultCut::new(lines, block.body.len() - bytes)
            });
            let cut = added_up(self.left_out, cut);
            let mut message = [&*block.before, kept, &block.after].concat();
            if let Some(cut) = &cut {
                message.push_str(&note_after(&message, cut));
            }
            (message, cut)
        };
        let shared = limit::cut_refusal(&mut block.body.clone());
        let whole = block.body.len() - shared.map_or(0, |cut| cut.bytes_omitted);
        let Some((host, max)) = host else {
            let (message, cut) = composed(whole);
            return (refusal(&message, &detail), cut);
        };
        for detail in [&detail, &Value::Null] {
            let mut bytes = whole;
            loop {
                let (message, cut) = composed(bytes);
                let shown = (host.refusal_text)(&refusal(&message, detail));
                let over = max.unit.measure(&shown).saturating_sub(max.max);
                if over == 0 {
                    return (refusal(&message, detail), cut);
                }
                if bytes == 0 {
                    break;
                }
                // One byte of the text is at most six units of JSON (the escape of a control
                // character), so at least this many have to go.
                bytes = plain_prefix(&block.body, bytes.saturating_sub(over.div_ceil(6)));
            }
        }
        tracing::warn!(target: "native_tools", call_key = call,
            "what a refusal's hooks added is over the host's limit for failed results by itself; the host will shorten it");
        let (message, cut) = composed(0);
        (refusal(&message, &Value::Null), cut)
    }
}

/// The start of `text` within `max` bytes, up to its last whole line there, or up to its last
/// character when not even one line fits.
fn plain_prefix(text: &str, max: usize) -> usize {
    let mut end = max.min(text.len());
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    if let Some(line) = text[..end].rfind('\n') {
        return line + 1;
    }
    if text[..end].ends_with('\r') && text[end..].starts_with('\n') {
        end -= 1;
    }
    end
}

/// The provider's reply with `content` as its content. After a `replace` nothing else that
/// could repeat the replaced text stays; media in `content` and the call's state do.
pub(super) fn rebuilt(body: Value, content: Vec<Value>, failed: bool, replaced: bool) -> Value {
    let mut result = match body {
        Value::Object(members) => members,
        _ => Default::default(),
    };
    if replaced {
        result.retain(|name, _| KEPT_WHEN_REPLACED.contains(&name.as_str()));
        if failed {
            // An older reply can say so with an `error` object, which holds text.
            result.insert("isError".into(), json!(true));
        }
    }
    // Hosts prefer an older reply's `output` string to its content.
    if result.get("output").is_some_and(Value::is_string) {
        result.remove("output");
    }
    result.insert("content".into(), json!(content));
    Value::Object(result)
}

#[cfg(test)]
mod tests;
