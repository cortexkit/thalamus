//! The main-thread requests the gateway forwarded for each session, kept in memory so a
//! fork of the session can be based on one (`fork.rs`).
//!
//! A fork answers a side question from its head's newest model request as of the fork's
//! preparation, followed by the head's finished answer to it. Claude Code builds each
//! request from its session file in ways the module can't reproduce (its system reminders,
//! the billing line in its first system block), so a request is kept exactly as it went
//! to the provider: the bytes after rendering, with the gateway's cache markers. Each is
//! stamped with the time it was sent, and the reply streamed back for it is kept beside it,
//! as its assembled content blocks and its `stop_reason`, once the stream ends.
//!
//! A session keeps its last [`KEPT`] requests, and only its newest once it has sent
//! nothing for an hour. They stay while the session's process
//! stops between turns, since the newest of them is still the head's newest request, and
//! go once the module no longer hosts the session. This ring doesn't survive a module
//! restart; a prepared fork saves its own base separately.
use super::{credential::Account, GatewaySessions};
use crate::catalog_trust::Held;
use bytes::Bytes;
use hyper::HeaderMap;
use serde_json::Value;
use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    sync::{Arc, Mutex},
};

/// How many requests a session keeps. A request is roughly 0.3 to 1 MB, so this bounds a
/// head's kept requests at about 8 MB.
pub(super) const KEPT: usize = 8;

/// How long a session sends nothing before it keeps only its newest request.
const IDLE_KEEPS_ONE_MS: u64 = 60 * 60 * 1_000;

/// The headers of a kept request that are never kept: the launch secret Claude Code sends
/// as its key. The fork's request goes out with its own credential in their place.
const CREDENTIAL_HEADERS: &[&str] = &["authorization", "x-api-key"];

/// One main-thread request as the gateway forwarded it.
pub(crate) struct KeptRequest {
    /// The body exactly as it went to the provider.
    pub(super) body: Bytes,
    /// Claude Code's request headers, without its credential.
    pub(super) headers: HeaderMap,
    /// Only persisted on disk; the original headers still drive in-process asks.
    pub(super) replay_headers: HeaderMap,
    /// The path and query the request went to.
    pub(super) path: String,
    /// The model the request named.
    pub(super) model: String,
    /// When the request was sent, on this machine's wall clock in Unix milliseconds.
    pub(super) sent_at_ms: u64,
    /// The account the request was sent on.
    pub(super) account: Account,
    /// The version of the head's session plan whose system text and tools rendered this request.
    /// Without it, the fork cannot recover an authoritative tool catalog.
    pub(super) generation: Option<u64>,
    /// What the request's run held from the model catalog. Anything sent again from this
    /// request may go out only in the same trust period.
    pub(super) catalog: Held,
    /// What came back for it, once the response ended.
    reply: Mutex<Option<KeptReply>>,
}

/// The reply to a kept request, as far as it came.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct KeptReply {
    /// The content blocks the provider sent, assembled, under the model's names.
    pub blocks: Vec<Value>,
    pub stop_reason: Option<String>,
    /// Whether the whole reply came: a stream through its `message_stop`, or a whole message.
    pub complete: bool,
    /// When the response ended, on the same clock as [`KeptRequest::sent_at_ms`].
    pub ended_at_ms: u64,
}

impl KeptRequest {
    pub(super) fn new(
        body: Bytes,
        incoming: &HeaderMap,
        path: &str,
        model: &str,
        sent_at_ms: u64,
        account: Account,
    ) -> Self {
        let mut headers = incoming.clone();
        for name in CREDENTIAL_HEADERS {
            headers.remove(*name);
        }
        Self {
            body,
            replay_headers: super::forward::fork_replay_headers(
                incoming,
                &super::forward::Upstream::Subscription,
            ),
            headers,
            path: path.to_owned(),
            model: model.to_owned(),
            sent_at_ms,
            account,
            generation: None,
            catalog: Held::Data(None),
            reply: Mutex::new(None),
        }
    }

    pub(super) fn with_upstream(
        mut self,
        incoming: &HeaderMap,
        upstream: &super::forward::Upstream,
    ) -> Self {
        if upstream.gateway() {
            self.replay_headers = super::forward::fork_replay_headers(incoming, upstream);
        }
        self
    }

    pub(super) fn with_generation(mut self, generation: Option<u64>) -> Self {
        self.generation = generation;
        self
    }

    pub(super) fn with_catalog(mut self, held: Held) -> Self {
        self.catalog = held;
        self
    }

    /// The response to this request ended with `reply`. Only the first end counts.
    pub(super) fn finished(&self, reply: KeptReply) {
        self.reply
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get_or_insert(reply);
    }

    pub(super) fn reply(&self) -> Option<KeptReply> {
        self.reply.lock().unwrap_or_else(|p| p.into_inner()).clone()
    }

    /// The head's answer to this request as a fork's request carries it after the request:
    /// its content blocks, when the whole answer had come by `at_ms`, finished its turn
    /// (`end_turn`) and asks for no tool. Any other answer is left out: one still coming at
    /// the fork's preparation wasn't the head's answer then, and a tool call without its
    /// result is a request the provider refuses.
    pub(super) fn answer_by(&self, at_ms: u64) -> Option<Vec<Value>> {
        let reply = self.reply()?;
        let finished = reply.complete
            && reply.ended_at_ms <= at_ms
            && reply.stop_reason.as_deref() == Some("end_turn")
            && !reply.blocks.iter().any(|block| block["type"] == "tool_use");
        finished.then_some(reply.blocks)
    }
}

/// Every hosted session's kept requests, oldest first.
#[derive(Default)]
pub(super) struct Kept {
    sessions: Mutex<HashMap<String, VecDeque<Arc<Sent>>>>,
}

pub(super) struct Sent {
    at_ms: u64,
    headers: tokio::sync::watch::Sender<Headers>,
}

#[derive(Clone)]
enum Headers {
    Pending,
    Kept(Arc<KeptRequest>),
    Unavailable,
}

impl Sent {
    pub(super) fn request(&self) -> Option<Arc<KeptRequest>> {
        match &*self.headers.borrow() {
            Headers::Kept(request) => Some(request.clone()),
            _ => None,
        }
    }

    pub(super) async fn wait(&self) -> Option<Arc<KeptRequest>> {
        let mut headers = self.headers.subscribe();
        let ready = headers
            .wait_for(|state| !matches!(state, Headers::Pending))
            .await
            .ok()?;
        match &*ready {
            Headers::Kept(request) => Some(request.clone()),
            _ => None,
        }
    }
}

pub(super) struct Sending(Arc<Sent>);

impl Sending {
    pub(super) fn keep(self, request: KeptRequest) -> Arc<KeptRequest> {
        debug_assert_eq!(self.0.at_ms, request.sent_at_ms);
        let request = Arc::new(request);
        self.0.headers.send_replace(Headers::Kept(request.clone()));
        request
    }
}

impl Drop for Sending {
    fn drop(&mut self) {
        self.0.headers.send_if_modified(|state| {
            if matches!(state, Headers::Pending) {
                *state = Headers::Unavailable;
                true
            } else {
                false
            }
        });
    }
}

impl Kept {
    /// Make the send visible before waiting for headers. A fork must wait for this send
    /// rather than use an older request, even if this send eventually fails.
    pub(super) fn sending(
        &self,
        sessions: &dyn GatewaySessions,
        session_ref: &str,
        at_ms: u64,
    ) -> Sending {
        let sent = Arc::new(Sent {
            at_ms,
            headers: tokio::sync::watch::Sender::new(Headers::Pending),
        });
        let mut kept = self.sessions.lock().unwrap_or_else(|p| p.into_inner());
        kept.retain(|kept, _| kept == session_ref || sessions.hosts(kept));
        // A session that has sent nothing for an hour keeps only its newest request: a
        // fork prepared from now on is based on that one, and an older one's prompt cache
        // has expired anyway (an hour is the longest lifetime Anthropic offers).
        for (other, ring) in kept.iter_mut() {
            let idle = ring
                .back()
                .is_some_and(|newest| at_ms.saturating_sub(newest.at_ms) > IDLE_KEEPS_ONE_MS);
            if other != session_ref && idle {
                ring.drain(..ring.len() - 1);
            }
        }
        let ring = kept.entry(session_ref.to_owned()).or_default();
        ring.push_back(sent.clone());
        while ring.len() > KEPT {
            ring.pop_front();
        }
        Sending(sent)
    }

    #[cfg(test)]
    pub(super) fn keep(
        &self,
        sessions: &dyn GatewaySessions,
        session_ref: &str,
        request: KeptRequest,
    ) -> Arc<KeptRequest> {
        self.sending(sessions, session_ref, request.sent_at_ms)
            .keep(request)
    }

    /// The newest request session `session_ref` sent at or before `at_ms`, if it is still
    /// kept. A session that has sent more than [`KEPT`] requests since then keeps none of
    /// that moment, and never answers a newer one in its place.
    pub(super) fn sent(&self, session_ref: &str, at_ms: u64) -> Option<Arc<Sent>> {
        self.sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session_ref)?
            .iter()
            .rev()
            .find(|request| request.at_ms <= at_ms)
            .cloned()
    }

    /// Whether the newest request session `session_ref` sent is still waiting for the
    /// provider's answer.
    pub(super) fn in_flight(&self, session_ref: &str) -> bool {
        self.sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session_ref)
            .and_then(VecDeque::back)
            .is_some_and(|sent| matches!(&*sent.headers.borrow(), Headers::Pending))
    }

    #[cfg(test)]
    pub(super) fn base(&self, session_ref: &str, at_ms: u64) -> Option<Arc<KeptRequest>> {
        self.sent(session_ref, at_ms)?.request()
    }

    /// The model the newest kept request of session `session_ref` named.
    pub(super) fn newest_model(&self, session_ref: &str) -> Option<String> {
        self.sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session_ref)?
            .iter()
            .rev()
            .find_map(|sent| sent.request())
            .map(|request| request.model.clone())
    }

    /// Drop every request session `session_ref` sent.
    pub(super) fn forget(&self, session_ref: &str) {
        self.sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(session_ref);
    }

    /// The send times of session `session_ref`'s kept requests, oldest first, for a test.
    #[cfg(test)]
    pub(super) fn sent_at(&self, session_ref: &str) -> Vec<u64> {
        self.sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session_ref)
            .map(|ring| {
                ring.iter()
                    .filter_map(|sent| sent.request().map(|request| request.sent_at_ms))
                    .collect()
            })
            .unwrap_or_default()
    }
}

/// The token counts a reply reported in its `message_start` and `message_delta` usage.
/// A count the provider didn't report is `None`, never 0.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReplyUsage {
    pub input: Option<u64>,
    pub output: Option<u64>,
    pub cache_read: Option<u64>,
    pub cache_write: Option<u64>,
    /// The parts of `cache_write` written for five minutes and for an hour
    /// (`cache_creation.ephemeral_5m_input_tokens` and `ephemeral_1h_input_tokens`).
    pub cache_write_5m: Option<u64>,
    pub cache_write_1h: Option<u64>,
}

impl ReplyUsage {
    /// Take every count `usage` reports. A later report repeats or omits the earlier
    /// counts and carries the final output count.
    fn update(&mut self, usage: &Value) {
        let count = |pointer: &str| usage.pointer(pointer).and_then(Value::as_u64);
        for (slot, pointer) in [
            (&mut self.input, "/input_tokens"),
            (&mut self.output, "/output_tokens"),
            (&mut self.cache_read, "/cache_read_input_tokens"),
            (&mut self.cache_write, "/cache_creation_input_tokens"),
            (
                &mut self.cache_write_5m,
                "/cache_creation/ephemeral_5m_input_tokens",
            ),
            (
                &mut self.cache_write_1h,
                "/cache_creation/ephemeral_1h_input_tokens",
            ),
        ] {
            if let Some(value) = count(pointer) {
                *slot = Some(value);
            }
        }
    }

    /// Whether the reply reported any count.
    pub fn reported(&self) -> bool {
        self.input.is_some()
            || self.output.is_some()
            || self.cache_read.is_some()
            || self.cache_write.is_some()
    }
}

/// A reply's content blocks put together from the events of its stream, or taken from a
/// whole message.
#[derive(Default)]
pub(super) struct Assembler {
    /// The blocks by their index in the reply.
    blocks: BTreeMap<u64, Value>,
    /// A `tool_use` block's input as it streams, in pieces of JSON text.
    inputs: BTreeMap<u64, String>,
    /// The start of a stream line not yet ended.
    partial: Vec<u8>,
    pub(super) message_id: Option<String>,
    pub(super) stop_reason: Option<String>,
    /// The reply came whole: a stream's `message_stop`, or a whole message.
    pub(super) complete: bool,
    /// The stream carried an `error` event.
    pub(super) errored: bool,
    pub(super) usage: ReplyUsage,
}

impl Assembler {
    /// Take in one event of a streamed reply.
    pub(super) fn event(&mut self, event: &Value) {
        let index = || event.get("index").and_then(Value::as_u64);
        match event.get("type").and_then(Value::as_str) {
            Some("message_start") => {
                if let Some(usage) = event.pointer("/message/usage") {
                    self.usage.update(usage);
                }
                if let Some(id) = event.pointer("/message/id").and_then(Value::as_str) {
                    self.message_id = Some(id.to_owned());
                }
            }
            Some("content_block_start") => {
                if let (Some(index), Some(block)) = (index(), event.get("content_block")) {
                    self.blocks.insert(index, block.clone());
                }
            }
            Some("content_block_delta") => {
                let (Some(index), Some(delta)) = (index(), event.get("delta")) else {
                    return;
                };
                if let Some(json) = delta
                    .get("partial_json")
                    .and_then(Value::as_str)
                    .filter(|_| delta["type"] == "input_json_delta")
                {
                    self.inputs.entry(index).or_default().push_str(json);
                    return;
                }
                let Some(block) = self.blocks.get_mut(&index) else {
                    return;
                };
                let append = |block: &mut Value, key: &str, text: &str| {
                    let joined = format!("{}{text}", block[key].as_str().unwrap_or_default());
                    block[key] = Value::String(joined);
                };
                match delta.get("type").and_then(Value::as_str) {
                    Some("text_delta") => {
                        append(block, "text", delta["text"].as_str().unwrap_or_default())
                    }
                    Some("thinking_delta") => append(
                        block,
                        "thinking",
                        delta["thinking"].as_str().unwrap_or_default(),
                    ),
                    Some("signature_delta") => {
                        block["signature"] = delta["signature"].clone();
                    }
                    Some("citations_delta") => {
                        if !block["citations"].is_array() {
                            block["citations"] = Value::Array(Vec::new());
                        }
                        if let Some(citations) = block["citations"].as_array_mut() {
                            citations.push(delta["citation"].clone());
                        }
                    }
                    _ => {}
                }
            }
            Some("message_delta") => {
                if let Some(usage) = event.get("usage") {
                    self.usage.update(usage);
                }
                if let Some(reason) = event.pointer("/delta/stop_reason").and_then(Value::as_str) {
                    self.stop_reason = Some(reason.to_owned());
                }
            }
            Some("message_stop") => self.complete = true,
            Some("error") => self.errored = true,
            _ => {}
        }
    }

    /// Take in a whole, non-streamed reply.
    pub(super) fn message(&mut self, message: &Value) {
        if let Some(usage) = message.get("usage") {
            self.usage.update(usage);
        }
        self.message_id = message.get("id").and_then(Value::as_str).map(str::to_owned);
        self.stop_reason = message
            .get("stop_reason")
            .and_then(Value::as_str)
            .map(str::to_owned);
        self.complete = message.get("type").and_then(Value::as_str) == Some("message");
        self.errored = message.get("type").and_then(Value::as_str) == Some("error");
        for (index, block) in message
            .get("content")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .enumerate()
        {
            self.blocks.insert(index as u64, block.clone());
        }
    }

    /// Take in bytes of a server-sent event stream: each whole `data:` line is an event.
    pub(super) fn feed(&mut self, data: &[u8]) {
        self.partial.extend_from_slice(data);
        while let Some(at) = self.partial.iter().position(|&b| b == b'\n') {
            let line: Vec<u8> = self.partial.drain(..=at).collect();
            self.line(&line);
        }
    }

    /// The stream ended: a last line without its line ending is read too.
    pub(super) fn end(&mut self) {
        let line = std::mem::take(&mut self.partial);
        self.line(&line);
    }

    fn line(&mut self, line: &[u8]) {
        let line = line.strip_suffix(b"\n").unwrap_or(line);
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        let Some(data) = line.strip_prefix(b"data:") else {
            return;
        };
        if let Ok(event) = serde_json::from_slice::<Value>(data.trim_ascii_start()) {
            self.event(&event);
        }
    }

    /// The reply's content blocks in order, each `tool_use` block with the input its
    /// stream gave, and without members the provider left null.
    pub(super) fn blocks(&self) -> Vec<Value> {
        self.blocks
            .iter()
            .map(|(index, block)| {
                let mut block = block.clone();
                if let Some(input) = self
                    .inputs
                    .get(index)
                    .and_then(|text| serde_json::from_str::<Value>(text).ok())
                {
                    block["input"] = input;
                }
                if let Some(members) = block.as_object_mut() {
                    members.retain(|_, value| !value.is_null());
                }
                block
            })
            .collect()
    }
}

#[cfg(test)]
mod tests;
