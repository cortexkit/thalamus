//! The provider's response on its way back to Claude Code.
//!
//! The response streams through as it arrives; nothing waits for the whole stream. Two
//! things happen on the way. A tool call the model makes names a plan tool by the name
//! the model sees, and Claude Code finds its tool only by the MCP name, so the name in
//! each `content_block_start` of a `tool_use` block goes back to Claude Code's name. And
//! the usage the response reports (`message_start`, then `message_delta`) is read, for the
//! session to see when the response ends. Every other byte is passed on unchanged.
//!
//! A non-streamed message (Claude Code falls back to one when a stream fails) is held
//! until it is complete so its tool calls can be renamed. A message that exceeds the
//! buffer limit is passed through without renaming.
//!
//! A streamed response's text and reasoning are also told as they pass ([`LiveFrame`]),
//! under the provider message id the stored answer will carry, so readers can follow the
//! answer while the model writes it.

use super::{
    kept::{Assembler, KeptReply, KeptRequest},
    request::encoded,
    scan::{self, Edits},
    BoxError,
};
use crate::claude_code::tool_names;
use bytes::Bytes;
use hyper::body::{Body, Frame};
use serde_json::Value;
use std::{
    collections::BTreeSet,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

/// If a chunk leaves an unfinished line longer than this, pass that line through
/// without decoding it. A line completed in the current chunk is handled normally.
const LINE_CAP: usize = 1024 * 1024;

/// The largest non-streamed response held for renaming. A larger one is passed on as it
/// is, unrenamed.
const MESSAGE_CAP: usize = 64 * 1024 * 1024;

/// The token counts a response reported.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Usage {
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub cache_creation_input_tokens: Option<u64>,
    pub cache_read_input_tokens: Option<u64>,
    pub cache_write_5m: Option<u64>,
    pub cache_write_1h: Option<u64>,
    /// The output tokens the model spent thinking, when the response reported them
    /// (`output_tokens_details.thinking_tokens`). Claude Code writes that member beside
    /// every answer it stores, 0 when the response reported none, so only the response
    /// itself tells a reported count from none.
    pub reasoning_tokens: Option<u64>,
}

impl Usage {
    pub(super) fn payer_usage(&self) -> crate::payer::report::Usage {
        crate::payer::report::Usage {
            input: self.input_tokens,
            output: self.output_tokens,
            cache_write: self.cache_creation_input_tokens,
            cache_read: self.cache_read_input_tokens,
            cache_write_5m: self.cache_write_5m,
            cache_write_1h: self.cache_write_1h,
            reasoning: self.reasoning_tokens,
            reasoning_included_in_output: self.reasoning_tokens.map(|_| true),
        }
    }

    /// Take every count `usage` reports. A later report (`message_delta`) carries the
    /// final output count, and repeats or omits the others.
    fn update(&mut self, usage: &Value) {
        let count = |key: &str| usage.get(key).and_then(Value::as_u64);
        for (slot, key) in [
            (&mut self.input_tokens, "input_tokens"),
            (&mut self.output_tokens, "output_tokens"),
            (
                &mut self.cache_creation_input_tokens,
                "cache_creation_input_tokens",
            ),
            (&mut self.cache_read_input_tokens, "cache_read_input_tokens"),
        ] {
            if let Some(value) = count(key) {
                *slot = Some(value);
            }
        }
        if let Some(thinking) = usage
            .pointer("/output_tokens_details/thinking_tokens")
            .and_then(Value::as_u64)
        {
            self.reasoning_tokens = Some(thinking);
        }
        for (slot, key) in [
            (&mut self.cache_write_5m, "ephemeral_5m_input_tokens"),
            (&mut self.cache_write_1h, "ephemeral_1h_input_tokens"),
        ] {
            if let Some(value) = usage["cache_creation"][key].as_u64() {
                *slot = Some(value);
            }
        }
    }
}

/// How one model response ended, as the session sees it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ResponseOutcome {
    /// A stream's provider message id, even when the response was stopped partway.
    pub message_id: Option<String>,
    /// The provider's HTTP status.
    pub status: u16,
    pub usage: Usage,
    pub stop_reason: Option<String>,
    /// Whether the whole response reached Claude Code: a stream through its
    /// `message_stop`, or a whole message.
    pub complete: bool,
}

/// What the tee does with the bytes, by the kind of response.
enum Mode {
    /// A server-sent event stream: complete lines are read and passed on; `partial` holds
    /// the start of a line not yet ended. `passing` is set while a line too long to hold
    /// is passed on unread.
    Events { partial: Vec<u8>, passing: bool },
    /// A whole JSON message, held until it ends.
    Message { held: Vec<u8> },
    /// Anything else (an error response, or a message too large to hold): passed on as is.
    Raw,
}

/// Called once with the response's outcome when it ends, however it ends.
pub(super) type Finish = Box<dyn FnOnce(ResponseOutcome) + Send + Sync>;

/// Called with the response's provider message id and a `tool_use` block's id, for each
/// tool call the response makes, before any byte of that call reaches Claude Code.
pub(super) type Calls = Box<dyn Fn(&str, &str, &str) + Send + Sync>;

/// Called with the response's provider message id, how many content blocks it holds and
/// the counts it reported, once the whole response has come (a stream's `message_stop`,
/// or a whole message), before Claude Code is given its end.
pub(super) type Completed = Box<dyn Fn(&str, usize, &Usage) + Send + Sync>;

/// What a streamed response shows of itself while it passes, in the order it passes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LiveFrame {
    /// The response began (`message_start`): `message` is its provider message id, the
    /// id the answer is stored under once Claude Code writes it.
    Started { message: String },
    /// Content block `index` of response `message` began (`content_block_start`), before
    /// any of its words: `block` is its display kind (`text`, `reasoning`, `tool_call`, or
    /// `other` for redacted thinking and provider blocks), and a tool call's `call` holds
    /// its id and the model's name for its tool.
    BlockStarted {
        message: String,
        index: u64,
        block: &'static str,
        call: Option<(String, String)>,
    },
    /// Text the model wrote into content block `index` of response `message`: an answer's
    /// text (`text_delta`), or its reasoning (`thinking_delta`) when `reasoning`.
    Delta {
        message: String,
        index: u64,
        reasoning: bool,
        text: String,
    },
    /// A chunk of the arguments the model is writing for tool call `call` (`name`, the
    /// model's name for the tool), content block `index` of response `message`
    /// (`input_json_delta`): JSON text, which parses only once the call's arguments end.
    ToolInput {
        message: String,
        index: u64,
        call: String,
        name: String,
        text: String,
    },
    /// The response ended: `complete` when its whole stream reached Claude Code (through
    /// `message_stop`). Claude Code may store an incomplete one (cut, failed, or no longer
    /// read) as far as it got, or never, in which case what it showed is withdrawn.
    Ended { message: String, complete: bool },
}

/// Called with each [`LiveFrame`] of a streamed response.
pub(super) type Live = Box<dyn Fn(LiveFrame) + Send + Sync>;

/// The response body Claude Code reads.
pub(super) struct Tee<B> {
    inner: B,
    mode: Mode,
    offered: Arc<BTreeSet<String>>,
    outcome: ResponseOutcome,
    finish: Option<Finish>,
    ended: bool,
    calls: Option<Calls>,
    completed: Option<Completed>,
    live: Option<Live>,
    /// The provider message id from the stream's `message_start`.
    message_id: Option<String>,
    /// Only a later delta reports output on a cut stream; `message_start` values are provisional.
    streamed: bool,
    delta_output: bool,
    delta_reasoning: bool,
    /// How many content blocks the stream has started so far.
    blocks: usize,
    /// The tool calls the stream has started, by content block index: their id and the
    /// model's name for their tool, which their argument chunks don't repeat.
    calls_by_block: std::collections::HashMap<u64, (String, String)>,
    /// The kept request this is the response to, and its reply as it is put together:
    /// the reply is kept beside the request once the response ends (`kept.rs`).
    kept: Option<(Arc<KeptRequest>, Assembler)>,
}

impl<B> Tee<B> {
    /// `offered` is the plan tools the request offered, by the model's names; a tool
    /// call naming any other tool is passed on as the model wrote it.
    pub(super) fn new(
        inner: B,
        status: u16,
        content_type: &str,
        offered: Arc<BTreeSet<String>>,
        finish: Finish,
    ) -> Self {
        let mode = match (status, content_type) {
            (200, kind) if kind.starts_with("text/event-stream") => Mode::Events {
                partial: Vec::new(),
                passing: false,
            },
            (200, kind) if kind.starts_with("application/json") => {
                Mode::Message { held: Vec::new() }
            }
            _ => Mode::Raw,
        };
        Self {
            inner,
            streamed: matches!(mode, Mode::Events { .. }),
            mode,
            offered,
            outcome: ResponseOutcome {
                status,
                ..ResponseOutcome::default()
            },
            finish: Some(finish),
            ended: false,
            calls: None,
            completed: None,
            live: None,
            message_id: None,
            delta_output: false,
            delta_reasoning: false,
            blocks: 0,
            calls_by_block: Default::default(),
            kept: None,
        }
    }

    /// Keep the reply, assembled, beside `request` once the response ends.
    pub(super) fn with_kept(mut self, request: Arc<KeptRequest>) -> Self {
        self.kept = Some((request, Assembler::default()));
        self
    }

    /// Tell `live` of what a streamed response shows as it passes ([`LiveFrame`]).
    pub(super) fn with_live(mut self, live: Live) -> Self {
        self.live = Some(live);
        self
    }

    fn tell(&self, frame: LiveFrame) {
        if let Some(live) = &self.live {
            live(frame);
        }
    }

    /// Tell `calls` of every tool call the response makes ([`Calls`]).
    pub(super) fn with_calls(mut self, calls: Calls) -> Self {
        self.calls = Some(calls);
        self
    }

    /// Tell `completed` of the response once the whole of it has come ([`Completed`]).
    pub(super) fn with_completed(mut self, completed: Completed) -> Self {
        self.completed = Some(completed);
        self
    }

    /// Tell [`Completed`] that response `message` came whole, holding `blocks` content
    /// blocks, with the counts it reported.
    fn complete(&self, message: Option<&str>, blocks: usize) {
        if let (Some(completed), Some(message)) = (&self.completed, message) {
            completed(message, blocks, &self.outcome.usage);
        }
    }

    /// Tell [`Calls`] of the tool call `block` of message `message` makes, if it is one.
    fn call_seen(&self, message: Option<&str>, block: &Value) {
        if block["type"] != "tool_use" {
            return;
        }
        if let (Some(calls), Some(message), Some(id)) = (&self.calls, message, block["id"].as_str())
        {
            calls(message, id, block["name"].as_str().unwrap_or_default());
        }
    }

    /// Take in one chunk; the bytes ready to pass on.
    fn feed(&mut self, data: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        match &mut self.mode {
            Mode::Raw => out.extend_from_slice(data),
            Mode::Message { held } => {
                if held.len() + data.len() > MESSAGE_CAP {
                    out.append(held);
                    out.extend_from_slice(data);
                    self.mode = Mode::Raw;
                } else {
                    held.extend_from_slice(data);
                }
            }
            Mode::Events { .. } => {
                let mut rest = data;
                while !rest.is_empty() {
                    let Mode::Events { partial, passing } = &mut self.mode else {
                        unreachable!("the mode is events")
                    };
                    let newline = rest.iter().position(|&b| b == b'\n');
                    let take = newline.map_or(rest.len(), |at| at + 1);
                    let (piece, after) = rest.split_at(take);
                    rest = after;
                    if *passing {
                        out.extend_from_slice(piece);
                        *passing = newline.is_none();
                        continue;
                    }
                    partial.extend_from_slice(piece);
                    if newline.is_some() {
                        let line = std::mem::take(partial);
                        self.line(&line, &mut out);
                    } else if partial.len() > LINE_CAP {
                        out.append(partial);
                        *passing = true;
                    }
                }
            }
        }
        out
    }

    /// The response ended cleanly: the bytes still to pass on.
    fn end(&mut self) -> Vec<u8> {
        let mut out = Vec::new();
        match std::mem::replace(&mut self.mode, Mode::Raw) {
            Mode::Events { partial, .. } => {
                if !partial.is_empty() {
                    self.line(&partial, &mut out);
                }
            }
            Mode::Message { held } => {
                out = self.message(&held).unwrap_or(held);
            }
            Mode::Raw => self.outcome.complete = self.outcome.status == 200,
        }
        out
    }

    /// One whole stream line (with its line ending), passed on renamed or as it is.
    fn line(&mut self, line: &[u8], out: &mut Vec<u8>) {
        let ending = if line.ends_with(b"\r\n") {
            2
        } else {
            usize::from(line.ends_with(b"\n"))
        };
        let content = &line[..line.len() - ending];
        if let Some(data) = content.strip_prefix(b"data:") {
            let lead = usize::from(data.first() == Some(&b' '));
            if let Some(renamed) = self.event(&data[lead..]) {
                out.extend_from_slice(&line[..5 + lead]);
                out.extend_from_slice(&renamed);
                out.extend_from_slice(&line[line.len() - ending..]);
                return;
            }
        }
        out.extend_from_slice(line);
    }

    /// Read one event's data; the data renamed, when it names a plan tool.
    fn event(&mut self, data: &[u8]) -> Option<Vec<u8>> {
        // Only the few event types read here are parsed; input deltas, and text deltas
        // when nothing follows the response live, pass without it.
        let wanted = [
            &b"message_start"[..],
            b"message_delta",
            b"message_stop",
            b"content_block_start",
        ];
        let delta = self.live.is_some()
            && data
                .windows(b"content_block_delta".len())
                .any(|w| w == b"content_block_delta");
        let read_here = delta
            || wanted
                .iter()
                .any(|kind| data.windows(kind.len()).any(|w| w == *kind));
        // A reply that is kept is put together from every event it streams. The event is
        // decoded once, for the reply kept and for the reading below.
        if self.kept.is_none() && !read_here {
            return None;
        }
        let value: Value = serde_json::from_slice(data).ok()?;
        if let Some((_, assembler)) = &mut self.kept {
            assembler.event(&value);
        }
        if !read_here {
            return None;
        }
        match value.get("type").and_then(Value::as_str)? {
            "message_start" => {
                if let Some(usage) = value.pointer("/message/usage") {
                    self.outcome.usage.update(usage);
                }
                self.message_id = value
                    .pointer("/message/id")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                if let Some(message) = self.message_id.clone() {
                    self.tell(LiveFrame::Started { message });
                }
                None
            }
            "content_block_delta" => {
                let (Some(message), Some(index)) = (
                    self.message_id.clone(),
                    value.get("index").and_then(Value::as_u64),
                ) else {
                    return None;
                };
                let delta = value.get("delta")?;
                if delta.get("type").and_then(Value::as_str)? == "input_json_delta" {
                    let text = delta.get("partial_json").and_then(Value::as_str);
                    if let (Some((call, name)), Some(text)) = (
                        self.calls_by_block.get(&index).cloned(),
                        text.filter(|t| !t.is_empty()),
                    ) {
                        self.tell(LiveFrame::ToolInput {
                            message,
                            index,
                            call,
                            name,
                            text: text.to_owned(),
                        });
                    }
                    return None;
                }
                let (reasoning, text) = match delta.get("type").and_then(Value::as_str)? {
                    "text_delta" => (false, delta.get("text")),
                    "thinking_delta" => (true, delta.get("thinking")),
                    _ => return None,
                };
                if let Some(text) = text.and_then(Value::as_str).filter(|t| !t.is_empty()) {
                    self.tell(LiveFrame::Delta {
                        message,
                        index,
                        reasoning,
                        text: text.to_owned(),
                    });
                }
                None
            }
            "message_delta" => {
                if let Some(usage) = value.get("usage") {
                    self.delta_output |= usage["output_tokens"].is_u64();
                    self.delta_reasoning |= usage
                        .pointer("/output_tokens_details/thinking_tokens")
                        .is_some_and(Value::is_u64);
                    self.outcome.usage.update(usage);
                }
                if let Some(reason) = value.pointer("/delta/stop_reason").and_then(Value::as_str) {
                    self.outcome.stop_reason = Some(reason.to_owned());
                }
                None
            }
            "message_stop" => {
                self.outcome.complete = true;
                self.complete(self.message_id.as_deref(), self.blocks);
                None
            }
            "content_block_start" => {
                self.blocks += 1;
                let index = value.get("index").and_then(Value::as_u64);
                if let Some(block) = value.get("content_block") {
                    self.call_seen(self.message_id.as_deref(), block);
                    if let ("tool_use", Some(index), Some(call), Some(name)) = (
                        block["type"].as_str().unwrap_or_default(),
                        index,
                        block["id"].as_str(),
                        block["name"].as_str(),
                    ) {
                        self.calls_by_block
                            .insert(index, (call.to_owned(), name.to_owned()));
                    }
                    if let (Some(message), Some(index)) = (self.message_id.clone(), index) {
                        // The kinds the stored answer's parts show as, so a reader can match
                        // the live block with the stored part at the same position.
                        let kind = match block["type"].as_str() {
                            Some("text") => "text",
                            Some("thinking") => "reasoning",
                            Some("tool_use") => "tool_call",
                            _ => "other",
                        };
                        let call = self
                            .calls_by_block
                            .get(&index)
                            .filter(|_| kind == "tool_call")
                            .cloned();
                        self.tell(LiveFrame::BlockStarted {
                            message,
                            index,
                            block: kind,
                            call,
                        });
                    }
                }
                let top = scan::object(data, &scan::root(data).ok()?).ok()?;
                let block = scan::member(&top, "content_block")?;
                let fields = scan::object(data, &block.value).ok()?;
                let mut edits = Edits::default();
                rename_call(data, &fields, &self.offered, &mut edits);
                (!edits.is_empty())
                    .then(|| edits.apply(data).ok())
                    .flatten()
            }
            _ => None,
        }
    }

    /// A whole message: its tool calls renamed, and its usage read.
    fn message(&mut self, body: &[u8]) -> Option<Vec<u8>> {
        let value: Value = serde_json::from_slice(body).ok()?;
        if let Some((_, assembler)) = &mut self.kept {
            assembler.message(&value);
        }
        if let Some(usage) = value.get("usage") {
            self.outcome.usage.update(usage);
        }
        self.outcome.stop_reason = value
            .get("stop_reason")
            .and_then(Value::as_str)
            .map(str::to_owned);
        self.outcome.complete = value.get("type").and_then(Value::as_str) == Some("message");
        let blocks = value
            .get("content")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        for block in &blocks {
            self.call_seen(value.get("id").and_then(Value::as_str), block);
        }
        if self.outcome.complete {
            self.complete(value.get("id").and_then(Value::as_str), blocks.len());
        }
        let top = scan::object(body, &scan::root(body).ok()?).ok()?;
        let content = scan::member(&top, "content")?;
        let mut edits = Edits::default();
        for block in scan::array(body, &content.value).ok()? {
            if scan::is_object(body, &block) {
                let fields = scan::object(body, &block).ok()?;
                rename_call(body, &fields, &self.offered, &mut edits);
            }
        }
        edits.apply(body).ok()
    }

    fn finish(&mut self) {
        if let Some((request, assembler)) = self.kept.take() {
            request.finished(KeptReply {
                blocks: assembler.blocks(),
                stop_reason: self.outcome.stop_reason.clone(),
                complete: self.outcome.complete,
                ended_at_ms: super::step_now_ms(),
            });
        }
        if let Some(finish) = self.finish.take() {
            self.outcome.message_id.clone_from(&self.message_id);
            if !self.outcome.complete && self.streamed {
                if !self.delta_output {
                    self.outcome.usage.output_tokens = None;
                }
                if !self.delta_reasoning {
                    self.outcome.usage.reasoning_tokens = None;
                }
            }
            if let Some(message) = self.message_id.clone() {
                self.tell(LiveFrame::Ended {
                    message,
                    complete: self.outcome.complete,
                });
            }
            finish(std::mem::take(&mut self.outcome));
        }
    }
}

/// Rename a `tool_use` block's name back to Claude Code's name when it is one of the
/// offered plan tools.
fn rename_call(doc: &[u8], fields: &[scan::Member], offered: &BTreeSet<String>, edits: &mut Edits) {
    let is_call = scan::member(fields, "type")
        .and_then(|kind| scan::string(doc, &kind.value))
        .is_some_and(|kind| kind == "tool_use");
    if !is_call {
        return;
    }
    if let Some(name) = scan::member(fields, "name") {
        if let Some(model) = scan::string(doc, &name.value).filter(|n| offered.contains(n)) {
            edits.replace(
                name.value.clone(),
                encoded(&tool_names::claude_name(&model)),
            );
        }
    }
}

impl<B> Body for Tee<B>
where
    B: Body<Data = Bytes> + Unpin,
    B::Error: Into<BoxError>,
{
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, BoxError>>> {
        let this = self.get_mut();
        loop {
            if this.ended {
                return Poll::Ready(None);
            }
            match Pin::new(&mut this.inner).poll_frame(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Some(Ok(frame))) => match frame.into_data() {
                    Ok(data) => {
                        let out = this.feed(&data);
                        if !out.is_empty() {
                            return Poll::Ready(Some(Ok(Frame::data(Bytes::from(out)))));
                        }
                    }
                    // No upstream trailer is needed by Claude Code. Don't let trailers
                    // bypass the allowlist applied to the response headers.
                    Err(_) => continue,
                },
                Poll::Ready(Some(Err(error))) => {
                    this.ended = true;
                    this.finish();
                    return Poll::Ready(Some(Err(error.into())));
                }
                Poll::Ready(None) => {
                    this.ended = true;
                    let rest = this.end();
                    this.finish();
                    if !rest.is_empty() {
                        return Poll::Ready(Some(Ok(Frame::data(Bytes::from(rest)))));
                    }
                    return Poll::Ready(None);
                }
            }
        }
    }
}

impl<B> Drop for Tee<B> {
    /// A response Claude Code stopped reading (an interrupt) still reports its outcome,
    /// as incomplete.
    fn drop(&mut self) {
        self.finish();
    }
}

#[cfg(test)]
mod tests {
    use super::{ResponseOutcome, Tee};
    use bytes::Bytes;
    use http_body_util::BodyExt;
    use std::{
        collections::BTreeSet,
        sync::{Arc, Mutex},
    };

    /// An Anthropic-style stream with both spaced and compact JSON, to check that
    /// renaming preserves the original formatting.
    const STREAM: &str = concat!(
        "event: message_start\n",
        "data: {\"type\": \"message_start\", \"message\": {\"id\": \"msg_1\", \"type\": \"message\", \"role\": \"assistant\", \"content\": [], \"usage\": {\"input_tokens\": 1000, \"cache_creation_input_tokens\": 7, \"cache_read_input_tokens\": 900, \"output_tokens\": 1}}}\n\n",
        "event: content_block_start\n",
        "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
        "event: content_block_delta\n",
        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"call echo, \\\"name\\\": \\\"echo\\\"\"}}\n\n",
        "event: content_block_start\r\n",
        "data: {\"type\": \"content_block_start\", \"index\": 1, \"content_block\": {\"type\": \"tool_use\", \"id\": \"toolu_1\", \"name\": \"echo\", \"input\": {}}}\r\n\r\n",
        "event: content_block_start\n",
        "data:{\"type\":\"content_block_start\",\"index\":2,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_2\",\"name\":\"Bash\",\"input\":{}}}\n\n",
        "event: message_delta\n",
        "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\",\"stop_sequence\":null},\"usage\":{\"output_tokens\":50}}\n\n",
        "event: message_stop\n",
        "data: {\"type\":\"message_stop\"}\n\n",
    );

    async fn through(chunks: Vec<Vec<u8>>, status: u16, kind: &str) -> (Vec<u8>, ResponseOutcome) {
        let seen = Arc::new(Mutex::new(None));
        let record = seen.clone();
        let frames: Vec<Result<_, std::convert::Infallible>> = chunks
            .into_iter()
            .map(|chunk| Ok(hyper::body::Frame::data(Bytes::from(chunk))))
            .collect();
        let inner = http_body_util::StreamBody::new(futures_util::stream::iter(frames));
        let offered = Arc::new(BTreeSet::from(["echo".to_owned()]));
        let tee = Tee::new(
            inner,
            status,
            kind,
            offered,
            Box::new(move |outcome| *record.lock().unwrap() = Some(outcome)),
        );
        let out = tee.collect().await.unwrap().to_bytes().to_vec();
        let outcome = seen
            .lock()
            .unwrap()
            .take()
            .expect("the outcome is reported");
        (out, outcome)
    }

    fn expected_stream() -> String {
        STREAM.replace(
            "\"name\": \"echo\", \"input\"",
            "\"name\": \"mcp__thalamus__echo\", \"input\"",
        )
    }

    #[tokio::test]
    async fn only_the_offered_tool_call_is_renamed_however_the_stream_is_cut() {
        let bytes = STREAM.as_bytes();
        for size in [1, 2, 3, 7, 64, bytes.len()] {
            let chunks = bytes.chunks(size).map(<[u8]>::to_vec).collect();
            let (out, outcome) = through(chunks, 200, "text/event-stream; charset=utf-8").await;
            assert_eq!(
                String::from_utf8(out).unwrap(),
                expected_stream(),
                "chunks of {size}"
            );
            assert!(outcome.complete);
            assert_eq!(outcome.stop_reason.as_deref(), Some("tool_use"));
            assert_eq!(
                outcome.usage,
                super::Usage {
                    input_tokens: Some(1000),
                    output_tokens: Some(50),
                    cache_creation_input_tokens: Some(7),
                    cache_read_input_tokens: Some(900),
                    reasoning_tokens: None,
                    ..Default::default()
                }
            );
        }
    }

    #[tokio::test]
    async fn a_stream_that_stops_early_is_reported_incomplete() {
        let cut = STREAM.find("event: message_stop").unwrap();
        let (out, outcome) = through(
            vec![STREAM.as_bytes()[..cut].to_vec()],
            200,
            "text/event-stream",
        )
        .await;
        assert_eq!(
            out,
            expected_stream().as_bytes()[..cut + "mcp__thalamus__".len()]
        );
        assert!(!outcome.complete);
        assert_eq!(outcome.message_id.as_deref(), Some("msg_1"));
        assert_eq!(
            outcome.usage.output_tokens,
            Some(50),
            "message_delta reported output before the cut"
        );
    }

    #[tokio::test]
    async fn stopped_usage_keeps_zero_and_both_cache_lifetimes_when_the_stream_is_cut() {
        let body = concat!(
            "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_cut\",",
            "\"usage\":{\"input_tokens\":0,\"output_tokens\":1,\"cache_read_input_tokens\":55,\"cache_creation_input_tokens\":7,",
            "\"cache_creation\":{\"ephemeral_5m_input_tokens\":2,\"ephemeral_1h_input_tokens\":5}}}}\n\n",
            "event: message_delta\ndata: {\"type\":\"message_delta\",\"usage\":{\"output_tokens_details\":{\"thinking_tokens\":3}}}\n\n"
        );
        let (_, outcome) = through(vec![body.as_bytes().to_vec()], 200, "text/event-stream").await;
        assert!(!outcome.complete);
        assert_eq!(outcome.message_id.as_deref(), Some("msg_cut"));
        assert_eq!(
            serde_json::to_value(outcome.usage.payer_usage()).unwrap(),
            serde_json::json!({
                "input":0, "cache_read":55, "cache_write":7, "cache_write_5m":2, "cache_write_1h":5,
                "reasoning":3, "reasoning_included_in_output":true,
            })
        );
    }

    #[tokio::test]
    async fn a_whole_message_has_its_tool_calls_renamed() {
        let body = r#"{"id":"msg_1","type":"message","role":"assistant","content":[{"type":"text","text":"\"name\":\"echo\""},{"type":"tool_use","id":"t","name":"echo","input":{"name":"echo"}}],"stop_reason":"tool_use","usage":{"input_tokens":3,"output_tokens":4}}"#;
        let (out, outcome) = through(
            body.as_bytes().chunks(5).map(<[u8]>::to_vec).collect(),
            200,
            "application/json",
        )
        .await;
        assert_eq!(
            String::from_utf8(out).unwrap(),
            body.replace(
                r#""id":"t","name":"echo""#,
                r#""id":"t","name":"mcp__thalamus__echo""#
            )
        );
        assert!(outcome.complete);
        assert_eq!(outcome.usage.output_tokens, Some(4));
        assert_eq!(outcome.usage.reasoning_tokens, None, "none was reported");
        let reported = body.replace(
            r#""output_tokens":4}"#,
            r#""output_tokens":4,"output_tokens_details":{"thinking_tokens":3}}"#,
        );
        let (_, outcome) = through(vec![reported.into_bytes()], 200, "application/json").await;
        assert_eq!(outcome.usage.reasoning_tokens, Some(3));
    }

    #[tokio::test]
    async fn an_error_response_passes_unchanged() {
        let body = br#"{"type":"error","error":{"type":"overloaded_error","message":"echo"}}"#;
        let (out, outcome) = through(vec![body.to_vec()], 529, "application/json").await;
        assert_eq!(out, body);
        assert_eq!(outcome.status, 529);
        assert!(!outcome.complete);
    }

    /// Each tool call a response makes is told with the response's message id before any
    /// byte of it goes on to Claude Code, streamed or whole, for every call, plan tool or
    /// not.
    #[tokio::test]
    async fn each_tool_call_is_told_with_its_message_before_it_goes_on() {
        let whole = r#"{"id":"msg_2","type":"message","role":"assistant","content":[{"type":"tool_use","id":"toolu_3","name":"echo","input":{}}],"stop_reason":"tool_use","usage":{"input_tokens":3,"output_tokens":4}}"#;
        for (body, kind, calls) in [
            (
                STREAM,
                "text/event-stream",
                vec![("msg_1", "toolu_1"), ("msg_1", "toolu_2")],
            ),
            (whole, "application/json", vec![("msg_2", "toolu_3")]),
        ] {
            let told = Arc::new(Mutex::new(Vec::<(String, String)>::new()));
            let tell = told.clone();
            let frames: Vec<Result<_, std::convert::Infallible>> = body
                .as_bytes()
                .chunks(16)
                .map(|chunk| Ok(hyper::body::Frame::data(Bytes::copy_from_slice(chunk))))
                .collect();
            let mut tee = Tee::new(
                http_body_util::StreamBody::new(futures_util::stream::iter(frames)),
                200,
                kind,
                Arc::new(BTreeSet::from(["echo".to_owned()])),
                Box::new(|_| {}),
            )
            .with_calls(Box::new(move |message, call, _| {
                tell.lock()
                    .unwrap()
                    .push((message.to_owned(), call.to_owned()))
            }));
            let mut passed = String::new();
            while let Some(frame) = tee.frame().await {
                passed.push_str(std::str::from_utf8(&frame.unwrap().into_data().unwrap()).unwrap());
                for (_, call) in &calls {
                    if passed.contains(call) {
                        assert!(
                            told.lock().unwrap().iter().any(|(_, told)| told == call),
                            "{call} went on before it was told"
                        );
                    }
                }
            }
            let told: Vec<(String, String)> = told.lock().unwrap().clone();
            let calls: Vec<(String, String)> = calls
                .iter()
                .map(|(message, call)| ((*message).to_owned(), (*call).to_owned()))
                .collect();
            assert_eq!(told, calls);
        }
    }

    /// What a stream told live, frame by frame, with the bytes it passed on.
    async fn live_through(body: &str, chunk: usize) -> (Vec<super::LiveFrame>, String) {
        let told = Arc::new(Mutex::new(Vec::new()));
        let tell = told.clone();
        let frames: Vec<Result<_, std::convert::Infallible>> = body
            .as_bytes()
            .chunks(chunk)
            .map(|chunk| Ok(hyper::body::Frame::data(Bytes::copy_from_slice(chunk))))
            .collect();
        let tee = Tee::new(
            http_body_util::StreamBody::new(futures_util::stream::iter(frames)),
            200,
            "text/event-stream",
            Arc::new(BTreeSet::from(["echo".to_owned()])),
            Box::new(|_| {}),
        )
        .with_live(Box::new(move |frame| tell.lock().unwrap().push(frame)));
        let out = tee.collect().await.unwrap().to_bytes().to_vec();
        let told = told.lock().unwrap().clone();
        (told, String::from_utf8(out).unwrap())
    }

    #[tokio::test]
    async fn thinking_updates_counts_empty_reasoning_and_tool_use_as_two_blocks() {
        use http_body_util::StreamBody;
        use hyper::body::Frame;
        use std::convert::Infallible;

        let stream = super::super::tests::thinking_updates_reply("msg_updates").body;
        for size in [1, 17, stream.len()] {
            let chunks: Vec<_> = stream
                .chunks(size)
                .map(|part| Ok::<_, Infallible>(Frame::data(Bytes::copy_from_slice(part))))
                .collect();
            let told = Arc::new(Mutex::new(Vec::new()));
            let record = told.clone();
            let tee = Tee::new(
                StreamBody::new(futures_util::stream::iter(chunks)),
                200,
                "text/event-stream",
                Arc::new(BTreeSet::new()),
                Box::new(|_| {}),
            )
            .with_completed(Box::new(move |message, blocks, _| {
                record.lock().unwrap().push((message.to_owned(), blocks));
            }));
            let out = tee.collect().await.unwrap().to_bytes();
            assert_eq!(out.as_ref(), stream, "chunks of {size}");
            assert_eq!(
                *told.lock().unwrap(),
                [("msg_updates".into(), 2)],
                "chunks of {size}"
            );
        }
    }

    /// A tool call's arguments are told as they pass, under the call's id and the model's
    /// name for its tool from the call's block start, and every byte still goes on as it
    /// came (the tool's name in that start is renamed for Claude Code, as always).
    #[tokio::test]
    async fn a_tool_calls_arguments_are_told_under_its_call_and_tool() {
        use super::LiveFrame;
        let stream = concat!(
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_live\",\"content\":[],\"usage\":{\"input_tokens\":3}}}\n\n",
            "event: content_block_start\n",
            "data: {\"type\":\"content_block_start\",\"index\":1,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_say\",\"name\":\"say\",\"input\":{}}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"text\\\":\\\"Hel\"}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"\"}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"lo\\\"}\"}}\n\n",
            "event: message_stop\n",
            "data: {\"type\":\"message_stop\"}\n\n",
        );
        let input = |text: &str| LiveFrame::ToolInput {
            message: "msg_live".into(),
            index: 1,
            call: "toolu_say".into(),
            name: "say".into(),
            text: text.into(),
        };
        for size in [1, 5, stream.len()] {
            let (told, _) = live_through(stream, size).await;
            assert_eq!(
                told,
                vec![
                    LiveFrame::Started {
                        message: "msg_live".into()
                    },
                    LiveFrame::BlockStarted {
                        message: "msg_live".into(),
                        index: 1,
                        block: "tool_call",
                        call: Some(("toolu_say".into(), "say".into())),
                    },
                    input("{\"text\":\"Hel"),
                    input("lo\"}"),
                    LiveFrame::Ended {
                        message: "msg_live".into(),
                        complete: true
                    },
                ],
                "chunks of {size}"
            );
        }
    }

    /// A streamed answer's reasoning and text are told as they pass, under the response's
    /// message id and each block's index, between the response's start and its end, and
    /// every byte still goes on as it came. Input deltas and empty deltas tell nothing.
    #[tokio::test]
    async fn a_streams_text_and_reasoning_are_told_under_its_message_id() {
        use super::LiveFrame;
        let stream = concat!(
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_live\",\"content\":[],\"usage\":{\"input_tokens\":3}}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"thinking_delta\",\"thinking\":\"Hmm\"}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"signature_delta\",\"signature\":\"sig\"}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"text_delta\",\"text\":\"Hello\"}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"text_delta\",\"text\":\"\"}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\": \"content_block_delta\", \"index\": 1, \"delta\": {\"type\": \"text_delta\", \"text\": \", world\"}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":2,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{}\"}}\n\n",
            "event: message_stop\n",
            "data: {\"type\":\"message_stop\"}\n\n",
        );
        let delta = |index: u64, reasoning: bool, text: &str| LiveFrame::Delta {
            message: "msg_live".into(),
            index,
            reasoning,
            text: text.into(),
        };
        for size in [1, 5, stream.len()] {
            let (told, out) = live_through(stream, size).await;
            assert_eq!(out, stream, "chunks of {size}");
            assert_eq!(
                told,
                vec![
                    LiveFrame::Started {
                        message: "msg_live".into()
                    },
                    delta(0, true, "Hmm"),
                    delta(1, false, "Hello"),
                    delta(1, false, ", world"),
                    LiveFrame::Ended {
                        message: "msg_live".into(),
                        complete: true
                    },
                ],
                "chunks of {size}"
            );
        }
        // A stream cut before its end is told so, and the words it showed with it.
        let cut = stream.find("event: message_stop").unwrap();
        let (told, _) = live_through(&stream[..cut], 7).await;
        assert_eq!(
            told.last(),
            Some(&LiveFrame::Ended {
                message: "msg_live".into(),
                complete: false
            })
        );
        assert_eq!(told.len(), 5, "{told:?}");
    }

    /// Each content block's start is told before its words, at its own index, with the
    /// kind its stored part shows as; redacted thinking and provider blocks are `other`.
    #[tokio::test]
    async fn each_block_start_is_told_before_its_words_with_its_display_kind() {
        use super::LiveFrame;
        let stream = concat!(
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_live\",\"content\":[],\"usage\":{\"input_tokens\":3}}}\n\n",
            "event: content_block_start\n",
            "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"thinking\",\"thinking\":\"\"}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"thinking_delta\",\"thinking\":\"Hmm\"}}\n\n",
            "event: content_block_start\n",
            "data: {\"type\":\"content_block_start\",\"index\":1,\"content_block\":{\"type\":\"redacted_thinking\",\"data\":\"opaque\"}}\n\n",
            "event: content_block_start\n",
            "data: {\"type\":\"content_block_start\",\"index\":2,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
            "event: content_block_delta\n",
            "data: {\"type\":\"content_block_delta\",\"index\":2,\"delta\":{\"type\":\"text_delta\",\"text\":\"Hi\"}}\n\n",
            "event: content_block_start\n",
            "data: {\"type\":\"content_block_start\",\"index\":3,\"content_block\":{\"type\":\"server_tool_use\",\"id\":\"srvtoolu_1\",\"name\":\"web_search\",\"input\":{}}}\n\n",
            "event: content_block_start\n",
            "data: {\"type\":\"content_block_start\",\"index\":4,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_1\",\"name\":\"read\",\"input\":{}}}\n\n",
            "event: message_stop\n",
            "data: {\"type\":\"message_stop\"}\n\n",
        );
        let start =
            |index: u64, block: &'static str, call: Option<(&str, &str)>| LiveFrame::BlockStarted {
                message: "msg_live".into(),
                index,
                block,
                call: call.map(|(id, name)| (id.into(), name.into())),
            };
        let delta = |index: u64, reasoning: bool, text: &str| LiveFrame::Delta {
            message: "msg_live".into(),
            index,
            reasoning,
            text: text.into(),
        };
        for size in [1, 5, stream.len()] {
            let (told, out) = live_through(stream, size).await;
            assert_eq!(out, stream, "chunks of {size}");
            assert_eq!(
                told,
                vec![
                    LiveFrame::Started {
                        message: "msg_live".into()
                    },
                    start(0, "reasoning", None),
                    delta(0, true, "Hmm"),
                    start(1, "other", None),
                    start(2, "text", None),
                    delta(2, false, "Hi"),
                    start(3, "other", None),
                    start(4, "tool_call", Some(("toolu_1", "read"))),
                    LiveFrame::Ended {
                        message: "msg_live".into(),
                        complete: true
                    },
                ],
                "chunks of {size}"
            );
        }
    }
}
