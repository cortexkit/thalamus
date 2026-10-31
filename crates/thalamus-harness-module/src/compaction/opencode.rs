//! What the asynchronous compaction engine needs to know about OpenCode 1 messages:
//! which parts carry text and tags, which reasoning a provider signs, how a plan
//! becomes edits the thin shim applies, how large a request is, and what a
//! provider's "prompt too long" error states.
//!
//! The engine in runner-core never decodes host bytes; everything OpenCode-shaped
//! lives here.
use crate::bridge::shim::{Edit as ShimEdit, Field};
use cortexkit_role_llm_runner::tags::PartKind;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use thalamus_runner_core::compaction::{Edit, Harness, Part, Plan, Transcript};
use thalamus_runner_core::computed::{self, Content, Counted, PartRef};

/// A message OpenCode will not change in a way the model sees: a user message, or an
/// assistant message whose step has finished.
pub fn finished(message: &Value) -> bool {
    message["info"]["role"] == "user"
        || (message["info"]["role"] == "assistant"
            && message["info"]["time"]["completed"].is_number())
}

/// Whether a host message is a counted message (llm-runner §4.8, OpenCode 1): every
/// message except a finished compaction summary and a message whose every part is a
/// `compaction` part, such as the marker a native cut writes. The rule is the
/// contract's own function, given the message's `info` (OpenCode's message row data)
/// and its parts' types in order, so the runner and Magic Context's move count alike.
/// The runner never stores, orders or serves an uncounted message. A moved session's
/// standalone marker is a real message that also carries a compaction part, so it
/// counts: it sits at the adoption cut's `message_count`.
pub fn counted(message: &Value) -> bool {
    let parts = message["parts"].as_array().map_or(&[][..], Vec::as_slice);
    // The contract's rule leaves a dead step uncounted: an assistant with no parts that
    // was never completed and never marked with an error, whose loop died before the
    // model call. OpenCode never sends it to the model.
    cortexkit_role_llm_runner::tags::opencode1_message_counts_with_parts(
        &message["info"].to_string(),
        parts
            .iter()
            .map(|part| part["type"].as_str().unwrap_or_default()),
    )
}

/// A message whose every part is a `compaction` part: the marker a native cut writes.
pub fn compaction_only(message: &Value) -> bool {
    message["parts"].as_array().is_some_and(|parts| {
        !parts.is_empty() && parts.iter().all(|part| part["type"] == "compaction")
    })
}

/// OpenCode's native compaction records: the user message carrying a `compaction`
/// part and the assistant summary answering it. The runner writes them as host
/// bookkeeping; they are never transcript entries, read entries or tagged parts.
pub fn marker(message: &Value) -> bool {
    message["info"]["summary"] == true
        || message["parts"]
            .as_array()
            .is_some_and(|parts| parts.iter().any(|part| part["type"] == "compaction"))
}

/// The `info` member that marks a transcript entry the runner wrote itself: a send
/// delivered with a tool result. OpenCode never stores such an entry; its text reached
/// the model appended to that tool result's output, so the host's message array has no
/// message with its id.
pub const DELIVERED_SEND: &str = "thalamus_delivery";

/// Whether `message` is a runner-written entry for a send delivered with a tool
/// result (see [`DELIVERED_SEND`]) rather than a host message.
pub fn delivered_send(message: &Value) -> bool {
    message["info"][DELIVERED_SEND].is_object()
}

/// What a stored OpenCode part holds in the tag contract's terms, for a message of
/// `role`. Text is a text part's text (the model's own in an assistant message); a
/// finished tool call's output and attachments form one result, classified by the
/// shared tagger; a failed call's result text is its
/// error ([`failed_result`]), which is what OpenCode sends the model for it. A call
/// still pending or running has no result yet and does not count; OpenCode sends a
/// fixed "interrupted" error in its place, which carries no number. Reasoning and
/// user files never count, and OpenCode's bookkeeping parts (step markers, snapshots,
/// patches) render no text.
pub fn content(role: &str, part: &Value) -> Content {
    match part["type"].as_str() {
        Some("text") => {
            let text = part["text"].as_str().unwrap_or_default().to_owned();
            if role == "assistant" {
                Content::AssistantText(text)
            } else {
                Content::UserText(text)
            }
        }
        Some("tool") if part["state"]["status"] == "completed" => {
            let output = part["state"]["output"].as_str().unwrap_or_default();
            use cortexkit_role_llm_runner::tags::ToolResultBlock;
            let mut blocks = vec![ToolResultBlock::Text(output)];
            if let Some(files) = part["state"]["attachments"].as_array() {
                blocks.extend(files.iter().map(|file| {
                    if file["mime"]
                        .as_str()
                        .is_some_and(|mime| mime.starts_with("image/"))
                    {
                        ToolResultBlock::Image
                    } else {
                        ToolResultBlock::Media
                    }
                }));
            }
            computed::tool_result(&blocks)
        }
        Some("tool") if part["state"]["status"] == "error" => {
            Content::ToolResultText(failed_result(part).unwrap_or_default().to_owned())
        }
        Some("tool") => Content::Other(PartKind::ToolCall),
        Some("reasoning") => Content::Other(PartKind::Reasoning),
        Some("file") => Content::Other(PartKind::UserAttachment),
        Some("compaction") => Content::Other(PartKind::CompactionMarker),
        _ => Content::Other(PartKind::EmptyText),
    }
}

/// The parts of a lineage's entries as numbering sees them, in storage order, each
/// keyed `(message id, part index)` as the engine's transcript keys them.
/// `tag_rendered[i]` is whether the run that wrote entry `i` rendered tags.
pub fn stream(entries: &[(u64, Value)], tag_rendered: &[bool]) -> Vec<Counted> {
    let mut stream = NumberingStream::default();
    for (index, (_, message)) in entries.iter().enumerate() {
        stream.push(message, tag_rendered.get(index).copied().unwrap_or(false));
    }
    stream.parts
}

/// A lineage's numbering parts, built one entry at a time so a later step adds only
/// the entries appended since.
///
/// Every part renders where it is stored except a send delivered with a tool result:
/// its entry is stored after the host's rows, but the model reads its text inside the
/// tool result that carried it, so it takes that tool part's rendering position and
/// follows it.
#[derive(Clone, Debug, Default)]
pub struct NumberingStream {
    pub parts: Vec<Counted>,
    /// Each tool part's rendering position, by its part id and its call id.
    carriers: std::collections::HashMap<String, u64>,
}

impl NumberingStream {
    /// Add the next stored entry. `tag_rendered` is whether the run that wrote it
    /// rendered tags.
    pub fn push(&mut self, message: &Value, tag_rendered: bool) {
        if super::pi::is_row(message) {
            // A Pi row's blocks render where they are stored; Pi has no delivered
            // sends riding inside a tool result.
            let at = self.parts.len() as u64;
            self.parts
                .extend(super::pi::counted(message, tag_rendered, at));
            return;
        }
        let mid = message["info"]["id"].as_str().unwrap_or_default();
        let role = message["info"]["role"].as_str().unwrap_or_default();
        let writer = computed::writer(tag_rendered);
        let carried = delivered_send(message)
            .then(|| message["info"][DELIVERED_SEND]["call_key"].as_str())
            .flatten()
            .and_then(|key| self.carriers.get(key).copied());
        for (key, part) in message["parts"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or_default()
            .iter()
            .enumerate()
        {
            let classified = computed::classify(content(role, part), writer);
            let at = self.parts.len() as u64;
            let rendered_at = carried.unwrap_or(at);
            if part["type"] == "tool" {
                for id in [part["id"].as_str(), part["callID"].as_str()]
                    .into_iter()
                    .flatten()
                {
                    self.carriers.insert(id.to_owned(), rendered_at);
                }
            }
            self.parts.push(Counted {
                id: PartRef::new(mid, key.to_string()),
                digest: super::contract::digest::content_digest(part),
                kind: classified.kind,
                rendered_at,
            });
        }
    }
}

/// The message as every exposure shows it (a read, a notice's digest, the provider's
/// feed): the model's text in an assistant message cleaned of tag notation when the
/// run that wrote it rendered tags, everything else as stored. `None` when nothing
/// changes, so the stored bytes are served as they are.
pub fn exposed(message: &Value, tag_rendered: bool) -> Option<Value> {
    if !tag_rendered || message["info"]["role"] != "assistant" {
        return None;
    }
    let mut changed = message.clone();
    let mut any = false;
    for part in changed["parts"].as_array_mut()? {
        if part["type"] != "text" {
            continue;
        }
        let Some(text) = part["text"].as_str() else {
            continue;
        };
        let cleaned =
            cortexkit_role_llm_runner::tags::exposed_model_text(computed::writer(true), text);
        if cleaned != text {
            part["text"] = Value::String(cleaned.into_owned());
            any = true;
        }
    }
    any.then_some(changed)
}

/// The text OpenCode 1.18.35 sends the model as a failed call's result
/// (`session/message-v2.ts`, `toModelMessages`): the output the call produced before it
/// was interrupted, when its metadata records one, else its error text. The shim edits
/// that same string.
fn failed_result(part: &Value) -> Option<&str> {
    let state = &part["state"];
    if state["metadata"]["interrupted"] == true {
        if let Some(output) = state["metadata"]["output"].as_str() {
            return Some(output);
        }
    }
    state["error"].as_str()
}

/// The field of a part a tag or text edit changes: a tool's result (the shim edits its
/// output, or its error text for a failed call), else `text`.
fn field(part: &Value) -> Field {
    if part["type"] == "tool" {
        Field::Output
    } else {
        Field::Text
    }
}

/// OpenCode's part predicates for the views engine. Every reasoning part that carries
/// provider metadata is treated as signed: OpenCode keeps a provider's signature or
/// encrypted content there, and changing anything before it invalidates it.
pub struct OpenCode;

impl Harness for OpenCode {
    fn is_signed_reasoning(&self, part: &Part) -> bool {
        let Ok(value) = serde_json::from_str::<Value>(&part.bytes) else {
            return false;
        };
        value["type"] == "reasoning"
            && value["metadata"]
                .as_object()
                .is_some_and(|metadata| !metadata.is_empty())
    }
    fn content(&self, entry: &Transcript, part: &Part) -> Content {
        match serde_json::from_str::<Value>(&part.bytes) {
            Ok(value) => content(&entry.role, &value),
            Err(_) => Content::Other(PartKind::EmptyText),
        }
    }
    /// A tool call and its result are one OpenCode part, so no edit can separate them.
    fn tool_pair_split(&self, _: &[Transcript], _: &Plan) -> bool {
        false
    }
}

/// The engine's view of the stored entries, in ordinal order. `entries` holds each
/// entry's first-seen host message, and `tag_rendered[i]` whether the run that wrote
/// entry `i` rendered tags. An entry's turn is complete when a later user message
/// started a new run ([`RunFold`]), or when the newest message is an assistant message
/// that ended the run without an error and without asking for tools. A run that ended
/// in an error or an abort leaves its turn open until the next prompt.
pub fn transcript(entries: &[(u64, Value)], tag_rendered: &[bool]) -> Vec<Transcript> {
    let mut run = RunFold::default();
    let mut run_start = None;
    for (index, (ordinal, message)) in entries.iter().enumerate() {
        run = run.next(*ordinal, prompt(message), assistant_facts(message));
        if run.starts {
            run_start = Some(index);
        }
    }
    let settled = entries
        .last()
        .is_some_and(|(_, message)| settles_turn(message));
    let strips = model_of(entries).is_some_and(|(_, model)| strips_open_tool_reasoning(&model));
    entries
        .iter()
        .enumerate()
        .map(|(index, (ordinal, message))| {
            let completed = settled || run_start.is_some_and(|start| index < start);
            transcript_entry(
                *ordinal,
                message,
                completed,
                keeps_signed(completed, run.pair == Some(*ordinal), strips),
                tag_rendered.get(index).copied().unwrap_or(false),
            )
        })
        .collect()
}

/// Whether the step's model, named `provider/model` as OpenCode names it (the newest
/// user message's `providerID` and `modelID`), is known to accept a request whose final
/// assistant message still carries its tool calls forward with that message's signed
/// reasoning stripped. The question arises only when a strip would touch reasoning the
/// running request still continues from: today, the last assistant message of a run
/// that ended mid tool call, followed by a new prompt. Any other reasoning of a
/// completed turn is stripped as usual, whatever this answers.
///
/// Only exact names are listed. A wrong yes fails the step with a 400, so a model id
/// that is not listed, or that cannot be placed, gets no, and the view is refused
/// rather than risking a request the provider rejects.
///
/// - Yes for `anthropic/claude-opus-5-5`, `anthropic/claude-sonnet-5-5`,
///   `anthropic/claude-fable-5-1` and `anthropic/claude-haiku-5-5`. BROCA's live run of
///   2026-10-22 (`anthropic-thinking-strip-probe --model <id>`, among the examples of
///   `broca-module-serve` in the BROCA repository) sent each of these models, through
///   its production transport, a request mid tool loop with every signed thinking block
///   removed, the last assistant message's included, followed by its tool result. With
///   adaptive thinking and with budget-style thinking alike, each was accepted and kept
///   its cached prefix.
/// - Gemini models: no. Gemini binds a turn's function calls to their thought
///   signatures, and a call sent without its signature is rejected.
/// - Every other model, OpenAI's Responses models included: not verified, so no.
pub fn strips_open_tool_reasoning(model: &str) -> bool {
    matches!(
        model,
        "anthropic/claude-opus-5-5"
            | "anthropic/claude-sonnet-5-5"
            | "anthropic/claude-fable-5-1"
            | "anthropic/claude-haiku-5-5"
    )
}

/// Whether a plan that keeps an entry must keep its signed reasoning exactly as sent:
/// its turn has completed, so a view touching it can no longer wait, yet the request
/// still carries its tool calls forward (`carries_pair`) and the step's model is not
/// known to accept that reasoning stripped (`strips`). A view that replaces the whole
/// entry is unaffected.
pub fn keeps_signed(completed: bool, carries_pair: bool, strips: bool) -> bool {
    completed && carries_pair && !strips
}

/// How the session's runs stand after each stored entry, folded entry by entry. It
/// follows OpenCode 1.18.35's session loop (`session/prompt.ts`): a prompt sent while a
/// run is busy is stored at once and joins that run, whose loop re-reads the messages
/// before every step (`effect/runner.ts:115-122`, `session/prompt.ts:1088-1096`); the
/// loop exits only after an assistant message that finished without asking for tools
/// (`session/prompt.ts:1103-1130`) or that ended in an error, an abort included
/// (`session/processor.ts:694`, `session/prompt.ts:1319`). The next prompt then starts
/// a new run.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RunFold {
    /// A run is under way after this entry, so a user message next joins it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub open: bool,
    /// This entry is a user message that starts a new run.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub starts: bool,
    /// The newest assistant entry, by ordinal, when only user messages follow it and
    /// OpenCode sends it with a tool call, so the next request carries that call and its
    /// result forward.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pair: Option<u64>,
}

impl RunFold {
    /// The state after the entry at `ordinal`: a host user message when `prompt`, an
    /// assistant message when `assistant` is set, else a delivered send.
    pub fn next(self, ordinal: u64, prompt: bool, assistant: Option<AssistantFacts>) -> RunFold {
        if prompt {
            return RunFold {
                open: true,
                starts: !self.open,
                pair: self.pair,
            };
        }
        match assistant {
            Some(assistant) => RunFold {
                open: !assistant.ends_run,
                starts: false,
                pair: assistant.sends_tool_call.then_some(ordinal),
            },
            // A send delivered with a tool result rides inside the running run.
            None => RunFold {
                starts: false,
                ..self
            },
        }
    }
}

/// A user message the host stored: any user message except a send the runner
/// delivered with a tool result. Whether it starts a run depends on the run before it
/// ([`RunFold`]).
fn prompt(message: &Value) -> bool {
    message["info"]["role"] == "user" && !delivered_send(message)
}

/// What an assistant message means for its run.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct AssistantFacts {
    /// OpenCode's loop exits after this message: it ended in an error, or finished
    /// without asking for tools.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub ends_run: bool,
    /// OpenCode sends the message with at least one tool call whose result the request
    /// supplies.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub sends_tool_call: bool,
}

fn assistant_facts(message: &Value) -> Option<AssistantFacts> {
    let info = &message["info"];
    (info["role"] == "assistant").then_some(())?;
    let parts = message["parts"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default();
    // Tool calls the provider ran itself carry their result inside the message.
    let client_calls = || {
        parts
            .iter()
            .filter(|part| part["type"] == "tool" && part["metadata"]["providerExecuted"] != true)
    };
    let errored = !info["error"].is_null();
    // OpenCode 1.18.35 `toModelMessages` (`session/message-v2.ts:258-266`) leaves out an
    // assistant message with an error, unless the error is an abort and the message
    // holds more than step markers and reasoning; every tool call of a message it sends
    // goes with a result, an interrupted one with an error result
    // (`session/message-v2.ts:338-373`).
    let sent = !errored
        || (info["error"]["name"] == "MessageAbortedError"
            && parts
                .iter()
                .any(|part| part["type"] != "step-start" && part["type"] != "reasoning"));
    // The loop keeps going while the newest assistant message holds a tool call, even
    // after a provider reported `stop`, except one that abort cleanup marked
    // interrupted (`session/prompt.ts:96-99`, `1103-1109`).
    let asks_tools = client_calls().any(|part| {
        !(part["state"]["status"] == "error" && part["state"]["metadata"]["interrupted"] == true)
    });
    let finished = info["finish"]
        .as_str()
        .is_some_and(|finish| !matches!(finish, "tool-calls" | "unknown"));
    Some(AssistantFacts {
        ends_run: errored || (finished && !asks_tools),
        sends_tool_call: sent && client_calls().next().is_some(),
    })
}

/// An assistant message that ended without an error and without asking for tools: as
/// the newest entry, it completes the turn it belongs to.
fn settles_turn(message: &Value) -> bool {
    message["info"]["error"].is_null()
        && assistant_facts(message).is_some_and(|assistant| assistant.ends_run)
}

/// One entry as the engine sees it. `completed_turn` and `keep_signed` depend on later
/// entries, so the caller decides them (see [`transcript`]).
pub fn transcript_entry(
    ordinal: u64,
    message: &Value,
    completed_turn: bool,
    keep_signed: bool,
    tag_rendered: bool,
) -> Transcript {
    Transcript {
        ordinal,
        mid: message["info"]["id"]
            .as_str()
            .unwrap_or_default()
            .to_owned(),
        role: message["info"]["role"]
            .as_str()
            .unwrap_or_default()
            .to_owned(),
        parts: message["parts"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or_default()
            .iter()
            .enumerate()
            .map(|(i, part)| Part {
                key: i.to_string(),
                bytes: part.to_string(),
            })
            .collect(),
        completed_turn,
        keep_signed,
        tag_rendered,
    }
}

/// What the compaction service needs to know about one message, computed once when
/// the message is stored so a model step never parses it again for these answers.
/// Each field is the single-message case of the slice function named on it.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct MessageFacts {
    /// The characters [`estimate`] counts for the message under an empty plan.
    #[serde(default)]
    pub chars: u64,
    /// `(provider, provider/model)` of a user message that names its model
    /// ([`model_of`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<(String, String)>,
    /// A user message with a `model` object: what [`marker_pair`] attributes a
    /// native marker to.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub marker_user: bool,
    /// The message records a working path ([`marker_pair`]).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub path: bool,
    /// The whole request this assistant message measured ([`measured_input`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reading: Option<u64>,
    /// Its four usage counts when all four are present and not all zero ([`last_usage`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<(u64, u64, u64, u64)>,
    /// A provider's context-overflow refusal ([`overflow`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub overflow: Option<Overflow>,
    /// A user message the host stored ([`transcript`]); whether it starts a run is
    /// `run.starts`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub prompt: bool,
    /// For an assistant message, what it means for its run ([`transcript`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assistant: Option<AssistantFacts>,
    /// As the newest entry, the message completes its own turn ([`transcript`]).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub settled: bool,
    /// How the runs stand after this message, given the entries before it. Unlike the
    /// other fields this depends on the lineage, so [`message_facts`] leaves it at its
    /// default and the fold that stores the row fills it in with [`RunFold::next`].
    #[serde(default)]
    pub run: RunFold,
}

/// The [`MessageFacts`] of one message.
pub fn message_facts(message: &Value) -> MessageFacts {
    let one = [(0, message.clone())];
    let reading = request_tokens(message);
    MessageFacts {
        chars: message_chars(message) as u64,
        model: model_of(&one),
        marker_user: message["info"]["role"] == "user" && message["info"]["model"].is_object(),
        path: message["info"]["path"].is_object(),
        reading,
        usage: last_usage(&one),
        overflow: overflow(message),
        prompt: prompt(message),
        assistant: assistant_facts(message),
        settled: settles_turn(message),
        run: RunFold::default(),
    }
}

/// The `provider/model` name of the step: the newest user message's model.
pub fn model_of(entries: &[(u64, Value)]) -> Option<(String, String)> {
    entries.iter().rev().find_map(|(_, message)| {
        let info = &message["info"];
        (info["role"] == "user").then_some(())?;
        let provider = info["model"]["providerID"].as_str()?;
        let model = info["model"]["modelID"].as_str()?;
        Some((provider.to_owned(), format!("{provider}/{model}")))
    })
}

/// The whole request one assistant message measured, in tokens: OpenCode 1.18.35
/// stores `tokens.input` as the provider's input minus cache reads and cache writes
/// (`packages/opencode/src/session/session.ts:361-377`: AI SDK v6's `inputTokens`
/// includes cached tokens for every provider), so the request is
/// `input + cache.read + cache.write`. OpenCode records absent usage as 0, and aborted
/// or failed steps carry all-zero tokens, so a total of 0 is no reading: `None`.
fn request_tokens(message: &Value) -> Option<u64> {
    let info = &message["info"];
    (info["role"] == "assistant").then_some(())?;
    let tokens = &info["tokens"];
    let total = tokens["input"]
        .as_u64()?
        .checked_add(tokens["cache"]["read"].as_u64()?)?
        .checked_add(tokens["cache"]["write"].as_u64()?)?;
    (total > 0).then_some(total)
}

/// The newest finished assistant's stored usage, as `(input, cache_read,
/// cache_write, output)`. `None` unless that response records all four counts and at
/// least one is non-zero; an incomplete or empty response never borrows an older reading.
pub fn last_usage(entries: &[(u64, Value)]) -> Option<(u64, u64, u64, u64)> {
    let (_, message) = entries
        .iter()
        .rev()
        .find(|(_, message)| message["info"]["role"] == "assistant")?;
    let tokens = &message["info"]["tokens"];
    let input = tokens["input"].as_u64()?;
    let read = tokens["cache"]["read"].as_u64()?;
    let write = tokens["cache"]["write"].as_u64()?;
    let output = tokens["output"].as_u64()?;
    (input != 0 || read != 0 || write != 0 || output != 0).then_some((input, read, write, output))
}

/// The newest real reading of a whole request at or after ordinal `from`, as
/// `(ordinal, tokens)`. Rows without a reading are skipped, so an aborted step's
/// all-zero row never hides an earlier real one.
pub fn measured_input(entries: &[(u64, Value)], from: u64) -> Option<(u64, u64)> {
    entries
        .iter()
        .rev()
        .take_while(|(ordinal, _)| *ordinal >= from)
        .find_map(|(ordinal, message)| Some((*ordinal, request_tokens(message)?)))
}

/// What a context-overflow error stated. `limit` is set only when the provider's own
/// text names the window it enforced; it is never taken from a model catalog.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Overflow {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u64>,
}

/// OpenCode 1.18.35 records a provider's "prompt too long" refusal as an assistant
/// message whose `error.name` is `ContextOverflowError`, with the provider's text in
/// `error.data.message` and its raw body in `error.data.responseBody`.
pub fn overflow(message: &Value) -> Option<Overflow> {
    let error = &message["info"]["error"];
    if message["info"]["role"] != "assistant" || error["name"] != "ContextOverflowError" {
        return None;
    }
    let texts = [
        error["data"]["message"].as_str().unwrap_or_default(),
        error["data"]["responseBody"].as_str().unwrap_or_default(),
    ];
    Some(Overflow {
        limit: texts.iter().find_map(|text| stated_limit(text)),
    })
}

/// The limit a provider's overflow text states, in the phrasings providers use:
/// Anthropic's `N tokens > M maximum`, OpenAI's `maximum context length is M tokens`,
/// and `exceeds the context window of M tokens`.
fn stated_limit(text: &str) -> Option<u64> {
    let number_before = |rest: &str| -> Option<u64> {
        let digits: String = rest
            .trim_start()
            .chars()
            .take_while(|c| c.is_ascii_digit() || *c == ',')
            .filter(char::is_ascii_digit)
            .collect();
        digits.parse().ok()
    };
    if let Some(at) = text.find(" maximum") {
        // `... 210000 tokens > 200000 maximum`
        let head = &text[..at];
        let start = head
            .rfind(|c: char| !(c.is_ascii_digit() || c == ','))
            .map_or(0, |i| i + 1);
        if head[..start].trim_end().ends_with('>') {
            return number_before(&head[start..]);
        }
    }
    for marker in [
        "maximum context length is",
        "context window of",
        "context length of",
    ] {
        if let Some(at) = text.find(marker) {
            if let Some(limit) = number_before(&text[at + marker.len()..]) {
                return Some(limit);
            }
        }
    }
    None
}

/// A rough token count of what the model reads for one part: its text, a tool's
/// input and output, or a reasoning block. Host bookkeeping such as ids and
/// timestamps never reaches the model, so it is not counted.
/// The characters the estimator counts for one part. Pi's blocks are counted here too
/// (a plain-string content, `thinking`, `toolCall` and `image`), so one estimator
/// serves both hosts' plans.
pub(crate) fn part_chars(part: &Value) -> usize {
    if let Some(text) = part.as_str() {
        return text.len();
    }
    match part["type"].as_str() {
        Some("text" | "reasoning") => part["text"].as_str().map_or(0, str::len),
        Some("tool") => {
            part["state"]["input"].to_string().len()
                + part["state"]["output"].as_str().map_or(0, str::len)
        }
        Some("file") => part["url"].as_str().map_or(0, str::len),
        Some("thinking") => part["thinking"].as_str().map_or(0, str::len),
        Some("toolCall") => part["arguments"].to_string().len(),
        Some("image") => part["data"].as_str().map_or(0, str::len),
        _ => 0,
    }
}

fn message_chars(message: &Value) -> usize {
    match message["parts"].as_array() {
        Some(parts) => parts.iter().map(part_chars).sum(),
        // A Pi row names its parts through the contract's projection.
        None => super::pi::chars(message) as usize,
    }
}

/// The estimated input tokens of the next request under `plan`: four characters
/// per token over the text the model reads, with replacement messages counted in
/// place of the ranges they replace and dropped parts left out.
pub fn estimate(entries: &[(u64, Value)], plan: &Plan) -> u64 {
    let mut chars = 0usize;
    let mut covered = Vec::new();
    let mut removed = std::collections::HashSet::new();
    let mut replaced = std::collections::HashMap::new();
    for edit in &plan.edits {
        match edit {
            Edit::ReplaceRange { from, to, bytes } => {
                covered.push((*from, *to));
                if let Ok(Value::Array(messages)) = serde_json::from_str::<Value>(bytes) {
                    chars += messages.iter().map(message_chars).sum::<usize>();
                }
            }
            Edit::RemovePart { mid, part } => {
                removed.insert((mid.as_str(), part.as_str()));
            }
            Edit::ReplacePart { mid, part, bytes } => {
                let value: Value = serde_json::from_str(bytes).unwrap_or(Value::Null);
                replaced.insert((mid.as_str(), part.as_str()), part_chars(&value));
            }
            Edit::ReplaceText { mid, part, text } => {
                replaced.insert((mid.as_str(), part.as_str()), text.len());
            }
            Edit::PrependTag { text, .. } => chars += text.len(),
        }
    }
    for (ordinal, message) in entries {
        if covered
            .iter()
            .any(|(from, to)| from <= ordinal && ordinal < to)
        {
            continue;
        }
        let mid = message["info"]["id"].as_str().unwrap_or_default();
        for (index, part) in message["parts"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or_default()
            .iter()
            .enumerate()
        {
            let key = index.to_string();
            if removed.contains(&(mid, key.as_str())) {
                continue;
            }
            chars += replaced
                .get(&(mid, key.as_str()))
                .copied()
                .unwrap_or_else(|| part_chars(part));
        }
    }
    (chars as u64).div_ceil(4)
}

/// [`estimate`] without the entries: `count` entries whose characters total
/// `total_chars`, with `range_chars(from, to)` the characters of ordinals `from..to`
/// and `part(mid, key)` the ordinal of message `mid` and the characters of its part
/// `key` (`None` when the lineage has no such message or part). Covered ranges are
/// subtracted once each, however they overlap, and a part edit counts only outside
/// them, with a removal winning over a replacement of the same part, exactly as
/// [`estimate`] counts them.
pub fn estimate_with<E>(
    plan: &Plan,
    count: u64,
    total_chars: u64,
    range_chars: impl Fn(u64, u64) -> Result<u64, E>,
    part: impl Fn(&str, &str) -> Result<Option<(u64, u64)>, E>,
) -> Result<u64, E> {
    let mut added = 0u64;
    let mut covered = Vec::new();
    let mut removed = std::collections::BTreeSet::new();
    let mut replaced = std::collections::BTreeMap::new();
    for edit in &plan.edits {
        match edit {
            Edit::ReplaceRange { from, to, bytes } => {
                covered.push((*from, (*to).min(count)));
                if let Ok(Value::Array(messages)) = serde_json::from_str::<Value>(bytes) {
                    added += messages.iter().map(message_chars).sum::<usize>() as u64;
                }
            }
            Edit::RemovePart { mid, part } => {
                removed.insert((mid.as_str(), part.as_str()));
            }
            Edit::ReplacePart { mid, part, bytes } => {
                let value: Value = serde_json::from_str(bytes).unwrap_or(Value::Null);
                replaced.insert((mid.as_str(), part.as_str()), part_chars(&value) as u64);
            }
            Edit::ReplaceText { mid, part, text } => {
                replaced.insert((mid.as_str(), part.as_str()), text.len() as u64);
            }
            Edit::PrependTag { text, .. } => added += text.len() as u64,
        }
    }
    covered.retain(|(from, to)| from < to);
    covered.sort_unstable();
    let mut merged: Vec<(u64, u64)> = Vec::new();
    for (from, to) in covered {
        match merged.last_mut() {
            Some(last) if from <= last.1 => last.1 = last.1.max(to),
            _ => merged.push((from, to)),
        }
    }
    let inside = |ordinal: u64| {
        merged
            .iter()
            .any(|(from, to)| *from <= ordinal && ordinal < *to)
    };
    // Every subtraction removes characters `total_chars` counted: covered entries, and
    // edited parts of entries outside every covered range.
    let mut chars = total_chars;
    for (from, to) in &merged {
        chars = chars.saturating_sub(range_chars(*from, *to)?);
    }
    let keys: std::collections::BTreeSet<_> = removed
        .iter()
        .copied()
        .chain(replaced.keys().copied())
        .collect();
    for (mid, key) in keys {
        let Some((ordinal, original)) = part(mid, key)? else {
            continue;
        };
        if ordinal >= count || inside(ordinal) {
            continue;
        }
        chars = chars.saturating_sub(original);
        if !removed.contains(&(mid, key)) {
            chars += replaced[&(mid, key)];
        }
    }
    Ok((chars + added).div_ceil(4))
}

/// For each part of a message, in order: whether a text edit changes its tool output
/// (rather than its text), and the characters [`estimate`] counts for it.
pub type PartShapes = Vec<(bool, u64)>;

/// The [`PartShapes`] of `message`.
pub fn part_shapes(message: &Value) -> PartShapes {
    message["parts"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default()
        .iter()
        .map(|part| (field(part) == Field::Output, part_chars(part) as u64))
        .collect()
}

/// Where OpenCode's native compaction marker for an applied cut sits. Once written,
/// OpenCode itself leaves every message through the cut out of the array it hands
/// the shim, puts the marker pair first, and keeps the tail from `tail_mid` on.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WrittenMarker {
    pub through_ordinal: u64,
    pub compaction_mid: String,
    pub summary_mid: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tail_mid: Option<String>,
}

/// A stable id for a message the compaction provider wrote: the same content at the
/// same place gets the same id on every step, so OpenCode's request bytes, and the
/// prompt cache behind them, do not change between steps.
fn authored_id(from: u64, to: u64, index: usize, message: &Value) -> String {
    let digest = Sha256::digest(format!("{from}:{to}:{index}:{message}"));
    let hex: String = digest[..12].iter().map(|b| format!("{b:02x}")).collect();
    format!("msg_ckmc{hex}")
}

/// Fill the ids OpenCode needs on provider-authored messages, keeping any the
/// provider chose.
fn authored(from: u64, to: u64, bytes: &str) -> Result<Vec<Value>, &'static str> {
    let Ok(Value::Array(mut messages)) = serde_json::from_str::<Value>(bytes) else {
        return Err("replacement_not_array");
    };
    for (index, message) in messages.iter_mut().enumerate() {
        if !message.is_object() || !message["parts"].is_array() {
            return Err("replacement_message");
        }
        let id = match message["info"]["id"].as_str() {
            Some(id) if !id.is_empty() => id.to_owned(),
            _ => authored_id(from, to, index, message),
        };
        if !message["info"].is_object() {
            message["info"] = json!({});
        }
        message["info"]["id"] = json!(id);
        for (at, part) in message["parts"]
            .as_array_mut()
            .expect("checked array")
            .iter_mut()
            .enumerate()
        {
            if part.is_object() {
                if part["id"].as_str().is_none_or(str::is_empty) {
                    part["id"] = json!(format!("prt_{}_{at}", id.get(4..).unwrap_or(&id)));
                }
                part["messageID"] = json!(id);
            }
        }
    }
    Ok(messages)
}

/// Render replacement bodies once, leaving ordinal resolution, native marker removal
/// and tag rendering to the shim. Part edits still address native message ids.
pub fn render(
    plan: &Plan,
    entries: &[Transcript],
    marker: Option<&WrittenMarker>,
) -> Result<Vec<ShimEdit>, &'static str> {
    let lookup = Entries(entries);
    match render_with(plan, &lookup, marker) {
        Ok(rendered) => rendered,
        Err(never) => match never {},
    }
}

/// What [`render_with`] needs to know about the lineage a plan applies to.
pub trait RenderLookup {
    type Error;
    /// The first retained entry, which every view in this lineage must preserve.
    fn first(&self) -> Result<Option<(u64, String)>, Self::Error>;
    /// The message id at `ordinal`, addressed as [`thalamus_runner_core::compaction::plan::entry_at`]
    /// addresses it.
    fn mid_at(&self, ordinal: u64) -> Result<Option<String>, Self::Error>;
    /// The newest entry's ordinal and message id.
    fn last(&self) -> Result<Option<(u64, String)>, Self::Error>;
    /// Part `key` of message `mid`, read as a part index: its index and whether it is a
    /// tool part. `None` when the message, the index or valid part JSON is missing.
    fn part(&self, mid: &str, key: &str) -> Result<Option<(u32, bool)>, Self::Error>;
}

/// A complete slice of entries as a [`RenderLookup`].
struct Entries<'a>(&'a [Transcript]);
impl RenderLookup for Entries<'_> {
    type Error = std::convert::Infallible;
    fn first(&self) -> Result<Option<(u64, String)>, Self::Error> {
        Ok(None)
    }
    fn mid_at(&self, ordinal: u64) -> Result<Option<String>, Self::Error> {
        Ok(
            thalamus_runner_core::compaction::plan::entry_at(self.0, ordinal)
                .map(|e| e.mid.clone()),
        )
    }
    fn last(&self) -> Result<Option<(u64, String)>, Self::Error> {
        Ok(self.0.last().map(|e| (e.ordinal, e.mid.clone())))
    }
    fn part(&self, mid: &str, key: &str) -> Result<Option<(u32, bool)>, Self::Error> {
        let Some(entry) = self.0.iter().rev().find(|e| e.mid == mid) else {
            return Ok(None);
        };
        let Ok(index) = key.parse::<u32>() else {
            return Ok(None);
        };
        Ok(entry
            .parts
            .get(index as usize)
            .and_then(|part| serde_json::from_str::<Value>(&part.bytes).ok())
            .map(|value| (index, field(&value) == Field::Output)))
    }
}

/// [`render`] over a [`RenderLookup`]: the same edits, reading only the entries the
/// plan's edits name.
pub fn render_with<L: RenderLookup>(
    plan: &Plan,
    lookup: &L,
    marker: Option<&WrittenMarker>,
) -> Result<Result<Vec<ShimEdit>, &'static str>, L::Error> {
    let field_of = |tool: bool| if tool { Field::Output } else { Field::Text };
    let first = match (lookup.first()?, marker) {
        (None, Some(marker)) => {
            let ordinal = marker.through_ordinal + 1;
            lookup.mid_at(ordinal)?.map(|mid| (ordinal, mid))
        }
        (Some((first, _)), Some(marker)) if marker.through_ordinal >= first => {
            let ordinal = marker.through_ordinal + 1;
            lookup.mid_at(ordinal)?.map(|mid| (ordinal, mid))
        }
        (first, _) => first,
    };
    let mut out = Vec::new();
    for edit in &plan.edits {
        match edit {
            Edit::ReplaceRange { from, to, bytes } => {
                let mut messages = match authored(*from, *to, bytes) {
                    Ok(messages) => messages,
                    Err(problem) => return Ok(Err(problem)),
                };
                if to.checked_sub(*from) == Some(1) && messages.len() == 1 {
                    if let Some(mid) = lookup.mid_at(*from)? {
                        let original: Value =
                            serde_json::from_str(bytes).expect("authored checked JSON");
                        if original[0]["info"]["id"]
                            .as_str()
                            .is_some_and(|id| !id.is_empty() && id != mid)
                        {
                            return Ok(Err("replacement_mid_changed"));
                        }
                        messages[0]["info"]["id"] = json!(mid);
                        for part in messages[0]["parts"]
                            .as_array_mut()
                            .expect("authored checked parts")
                        {
                            if part.is_object() {
                                part["messageID"] = json!(mid);
                            }
                        }
                    }
                }
                let hidden = |ordinal| {
                    marker.is_some_and(|m| ordinal <= m.through_ordinal)
                        || first.as_ref().is_some_and(|(start, _)| ordinal < *start)
                };
                if from < to && !hidden(to - 1) {
                    if lookup.mid_at(*from)?.is_none() {
                        return Ok(Err("range_start"));
                    }
                    if lookup.mid_at(to - 1)?.is_none() {
                        return Ok(Err("range_end"));
                    }
                } else if from == to
                    && !messages.is_empty()
                    && !hidden(*to)
                    && lookup.mid_at(*to)?.is_none()
                    && *to != 0
                    && !first.as_ref().is_some_and(|(ordinal, _)| ordinal == to)
                    && !lookup
                        .last()?
                        .is_some_and(|(ordinal, _)| ordinal + 1 == *to)
                {
                    return Ok(Err("insert_anchor"));
                }
                // An unwritten cut already authorizes replacing its retained prefix.
                // The native marker will still anchor the raw message, not the summary
                // the view renders in its place. Without a new cut, keep that anchor.
                if marker.is_none_or(|marker| !marker.compaction_mid.is_empty()) {
                    if let Some((ordinal, mid)) = &first {
                        if *from <= *ordinal
                            && *ordinal < *to
                            && !messages.iter().any(|message| message["info"]["id"] == *mid)
                        {
                            return Ok(Err("first_mid_removed_requires_cut"));
                        }
                    }
                }
                if from < to || !messages.is_empty() {
                    out.push(ShimEdit::Replace {
                        from: *from,
                        to: *to,
                        messages,
                    });
                }
            }
            Edit::PrependTag { .. } => {}
            Edit::RemovePart { mid, part } => {
                let Some((index, _)) = lookup.part(mid, part)? else {
                    return Ok(Err("remove_part"));
                };
                out.push(ShimEdit::RemovePart {
                    mid: mid.clone(),
                    part: index,
                });
            }
            Edit::ReplaceText { mid, part, text } => {
                let Some((index, tool)) = lookup.part(mid, part)? else {
                    return Ok(Err("replace_text"));
                };
                // The core emits complete numbered media labels. The window owns
                // visible prefixes, but other replacement text must remain intact.
                let label = tool
                    .then(|| text.strip_prefix('§'))
                    .flatten()
                    .and_then(|text| text.split_once("§ "))
                    .and_then(|(number, label)| {
                        use cortexkit_role_llm_runner::tags;
                        let number = number.parse::<u64>().ok()?;
                        (number > 0
                            && (*text == tags::image_label(number)
                                || *text == tags::media_label(number)))
                        .then_some(label)
                    })
                    .unwrap_or(text);
                out.push(ShimEdit::ReplaceText {
                    mid: mid.clone(),
                    part: index,
                    text: label.to_owned(),
                    field: field_of(tool),
                });
            }
            Edit::ReplacePart { mid, part, bytes } => {
                let Some((index, _)) = lookup.part(mid, part)? else {
                    return Ok(Err("replace_part"));
                };
                let Ok(value) = serde_json::from_str::<Value>(bytes) else {
                    return Ok(Err("replace_part_json"));
                };
                if !value.is_object() {
                    return Ok(Err("replace_part_json"));
                }
                out.push(ShimEdit::ReplacePart {
                    mid: mid.clone(),
                    part: index,
                    value,
                });
            }
        }
    }
    Ok(Ok(out))
}

#[cfg(test)]
#[path = "opencode_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "opencode_turn_tests.rs"]
mod turn_tests;

#[cfg(test)]
#[path = "opencode_tag_vectors.rs"]
mod tag_vectors;

/// An id in OpenCode's ascending format, `msg_`/`prt_` plus twelve hex digits of the
/// creation time and a counter, then random letters. New runner cut pairs replace
/// their provisional message IDs with logical cut-point IDs before staging.
fn ascending(prefix: &str, now_ms: u64, counter: u64) -> String {
    const ALPHABET: &[u8] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
    let stamp = (now_ms.wrapping_mul(0x1000).wrapping_add(counter)) & 0xffff_ffff_ffff;
    let random: String = uuid::Uuid::new_v4()
        .as_bytes()
        .iter()
        .take(14)
        .map(|b| ALPHABET[*b as usize % ALPHABET.len()] as char)
        .collect();
    format!("{prefix}_{stamp:012x}{random}")
}

/// OpenCode's native compaction pair for an applied cut: a user message carrying a
/// `compaction` part, and the finished, error-free assistant summary answering it.
/// OpenCode then hands the shim only the pair and the messages after the cut. The
/// tail pointer names the first message after the cut, so that tail stays in the
/// array; without one OpenCode would drop it too. The pair is attributed to the newest
/// user message's agent and model and the newest recorded working path; `None` when
/// the transcript names none of them.
pub fn marker_pair(
    entries: &[(u64, Value)],
    native_session: &str,
    tail: Option<&str>,
    now_ms: u64,
) -> Option<(Value, Value)> {
    let user = entries
        .iter()
        .rev()
        .find(|(_, m)| m["info"]["role"] == "user" && m["info"]["model"].is_object());
    let path = entries
        .iter()
        .rev()
        .find(|(_, m)| m["info"]["path"].is_object());
    marker_pair_of(&user?.1, &path?.1, native_session, tail, now_ms)
}

/// [`marker_pair`] from the two messages it is attributed to: `user`, the newest user
/// message with a `model` object, and `pathed`, the newest message recording a
/// working path. The runner places this template with [`place_marker_pair_at_cut`]
/// once the new prepared lineage has its durable identity.
pub fn marker_pair_of(
    user: &Value,
    pathed: &Value,
    native_session: &str,
    tail: Option<&str>,
    now_ms: u64,
) -> Option<(Value, Value)> {
    // OpenCode records the agent on every user message and the working path on every
    // assistant message. A transcript without them gets no marker rather than an
    // invented agent or path.
    let agent = user["info"]["agent"].as_str()?;
    let model = &user["info"]["model"];
    let path = pathed["info"]["path"].clone();
    let compaction_id = ascending("msg", now_ms, 1);
    let summary_id = ascending("msg", now_ms, 2);
    let mut part = json!({
        "id": ascending("prt", now_ms, 1), "sessionID": native_session,
        "messageID": compaction_id, "type": "compaction", "auto": false,
    });
    if let Some(tail) = tail {
        part["tail_start_id"] = json!(tail);
    }
    let compaction = json!({
        "info": {"id": compaction_id, "sessionID": native_session, "role": "user",
                 "time": {"created": now_ms}, "agent": agent, "model": model},
        "parts": [part],
    });
    let summary = json!({
        "info": {"id": summary_id, "sessionID": native_session, "role": "assistant",
                 "parentID": compaction_id, "time": {"created": now_ms, "completed": now_ms},
                 "modelID": model["modelID"], "providerID": model["providerID"],
                 "mode": agent, "agent": agent, "path": path, "cost": 0,
                 "tokens": {"input": 0, "output": 0, "reasoning": 0, "cache": {"read": 0, "write": 0}},
                 "summary": true, "finish": "stop"},
        "parts": [{
            "id": ascending("prt", now_ms, 2), "sessionID": native_session,
            "messageID": summary_id, "type": "text",
            "text": "Earlier conversation is carried by the session's compaction provider.",
        }],
    });
    Some((compaction, summary))
}

/// A new marker records "history compacted up to here", not its later write time.
/// Stock OpenCode 1.18.35 loads by (time_created, id) (message-v2.ts:452), and
/// revert removes that loaded suffix (revert.ts:40,104-110). Keep the pair beside
/// its inclusive cut so reverting a retained tail cannot erase an earlier cut.
pub fn place_marker_pair_at_cut(
    marker: &mut Value,
    summary: &mut Value,
    cut: &Value,
    lineage: &str,
    tail: Option<&Value>,
) -> Result<(), &'static str> {
    let mid = cut["info"]["id"]
        .as_str()
        .filter(|mid| !mid.is_empty())
        .ok_or("cut_id_missing")?;
    let created = cut["info"]["time"]["created"]
        .as_u64()
        .ok_or("cut_time_missing")?;
    if lineage.is_empty()
        || marker["info"]["role"] != "user"
        || summary["info"]["role"] != "assistant"
        || summary["info"]["parentID"] != marker["info"]["id"]
        || marker["info"]["sessionID"] != summary["info"]["sessionID"]
        || marker["parts"][0]["type"] != "compaction"
        || !marker["parts"].is_array()
        || !summary["parts"].is_array()
    {
        return Err("marker_pair_identity");
    }
    if marker["info"]["id"] == summary["info"]["id"]
        || [
            (&*marker, &marker["info"]["id"]),
            (&*summary, &summary["info"]["id"]),
        ]
        .iter()
        .any(|(message, id)| {
            message["parts"].as_array().is_none_or(|parts| {
                parts.iter().any(|part| {
                    !part.is_object()
                        || part["messageID"] != **id
                        || part["sessionID"] != message["info"]["sessionID"]
                })
            })
        })
    {
        return Err("marker_pair_identity");
    }
    // Stock IDs have a fixed 26-character payload and never contain '!'. Extending
    // the complete cut MID therefore sorts before the next generated MID, even in
    // the same millisecond. The durable lineage identity separates distinct cuts;
    // re-preparing one candidate deliberately reuses its already stored pair.
    let marker_id = format!("{mid}!thalamus-cut-{lineage}-0");
    let summary_id = format!("{mid}!thalamus-cut-{lineage}-1");
    if let Some(tail) = tail {
        let tail_id = tail["info"]["id"].as_str().ok_or("cut_tail_id_missing")?;
        let tail_time = tail["info"]["time"]["created"]
            .as_u64()
            .ok_or("cut_tail_time_missing")?;
        if (created, summary_id.as_str()) >= (tail_time, tail_id) {
            return Err("cut_marker_order");
        }
    }
    for (message, id) in [(&mut *marker, &marker_id), (&mut *summary, &summary_id)] {
        message["info"]["id"] = json!(id);
        message["info"]["time"]["created"] = json!(created);
        for part in message["parts"]
            .as_array_mut()
            .ok_or("marker_pair_identity")?
        {
            part["messageID"] = json!(id);
        }
    }
    summary["info"]["parentID"] = json!(marker_id);
    // The retained tail is now after the pair. filterCompacted has already visited
    // it in reverse order; a tail_start_id would make it scan past the cut instead
    // of stopping here (message-v2.ts:538-550).
    marker["parts"][0]
        .as_object_mut()
        .ok_or("marker_pair_identity")?
        .remove("tail_start_id");
    Ok(())
}

/// Store messages in OpenCode 1.x's own tables the way its projector does: each
/// message row's `data` is the message without `id` and `sessionID`, and each part
/// row's `data` the part without `id`, `messageID` and `sessionID`. One transaction,
/// so OpenCode never reads the compaction message without its summary.
pub fn store_messages(database: &std::path::Path, messages: &[Value]) -> Result<(), crate::Error> {
    let mut conn = rusqlite::Connection::open(database)?;
    conn.busy_timeout(std::time::Duration::from_millis(1500))?;
    let tx = conn.transaction()?;
    for message in messages {
        let info = &message["info"];
        let mut data = info.clone();
        let object = data.as_object_mut().ok_or("marker_message")?;
        let id = object.remove("id").ok_or("marker_message")?;
        let session = object.remove("sessionID").ok_or("marker_message")?;
        let created = info["time"]["created"].as_u64().ok_or("marker_message")?;
        tx.execute(
            "INSERT OR IGNORE INTO message (id, session_id, time_created, time_updated, data) VALUES (?1,?2,?3,?3,?4)",
            rusqlite::params![id.as_str(), session.as_str(), created as i64, data.to_string()],
        )?;
        for part in message["parts"].as_array().ok_or("marker_message")? {
            let mut data = part.clone();
            let object = data.as_object_mut().ok_or("marker_part")?;
            let part_id = object.remove("id").ok_or("marker_part")?;
            object.remove("messageID");
            object.remove("sessionID");
            tx.execute(
                "INSERT OR IGNORE INTO part (id, message_id, session_id, time_created, time_updated, data) VALUES (?1,?2,?3,?4,?4,?5)",
                rusqlite::params![part_id.as_str(), id.as_str(), session.as_str(), created as i64, data.to_string()],
            )?;
        }
    }
    tx.commit()?;
    // Retries keep the same native IDs. An existing row is accepted only after
    // reading back exactly the marker and summary that the hook will adopt.
    for message in messages {
        let mut expected = message["info"].clone();
        let info = expected.as_object_mut().ok_or("marker_message")?;
        let id = info.remove("id").ok_or("marker_message")?;
        let session = info.remove("sessionID").ok_or("marker_message")?;
        let (stored_session, raw): (String, String) = conn.query_row(
            "SELECT session_id,data FROM message WHERE id=?1",
            [id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        if stored_session != session.as_str().ok_or("marker_message")?
            || serde_json::from_str::<Value>(&raw)? != expected
        {
            return Err("marker_readback_mismatch".into());
        }
        let parts = message["parts"].as_array().ok_or("marker_message")?;
        let count: usize = conn.query_row(
            "SELECT COUNT(*) FROM part WHERE message_id=?1",
            [id.as_str()],
            |row| row.get(0),
        )?;
        if count != parts.len() {
            return Err("marker_readback_mismatch".into());
        }
        for part in parts {
            let mut expected = part.clone();
            let data = expected.as_object_mut().ok_or("marker_part")?;
            let part_id = data.remove("id").ok_or("marker_part")?;
            data.remove("messageID");
            data.remove("sessionID");
            let raw: String = conn.query_row(
                "SELECT data FROM part WHERE id=?1 AND message_id=?2 AND session_id=?3",
                rusqlite::params![part_id.as_str(), id.as_str(), session.as_str()],
                |row| row.get(0),
            )?;
            if serde_json::from_str::<Value>(&raw)? != expected {
                return Err("marker_readback_mismatch".into());
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod counting_vector {
    use serde_json::{json, Value};

    /// The contract's §4.8 row list (`message-checkpoint.json`, `opencode1`), each row
    /// assembled as OpenCode's reader does (row data as `info`, its parts in order), is
    /// counted exactly as the vector lists.
    #[test]
    fn counted_matches_the_contract_row_list() {
        let vector: Value = serde_json::from_str(
            cortexkit_role_llm_runner::vectors::file("message-checkpoint.json").unwrap(),
        )
        .unwrap();
        let rows = vector["opencode1"]["rows"].as_array().unwrap();
        let parts = vector["opencode1"]["parts"].as_array().unwrap();
        let mut ordered: Vec<&Value> = rows.iter().collect();
        ordered.sort_by_key(|row| (row["time_created"].as_u64(), row["id"].as_str()));
        let counted: Vec<Value> = ordered
            .into_iter()
            .filter(|row| {
                // A malformed row stays a string `info`, as the contract counts it.
                let info = serde_json::from_str::<Value>(row["data"].as_str().unwrap())
                    .unwrap_or_else(|_| json!(row["data"]));
                let message = json!({"info": info, "parts": parts
                    .iter()
                    .filter(|part| part["message_id"] == row["id"])
                    .map(|part| serde_json::from_str::<Value>(part["data"].as_str().unwrap()).unwrap())
                    .collect::<Vec<_>>()});
                super::counted(&message)
            })
            .map(|row| row["id"].clone())
            .collect();
        assert_eq!(
            counted,
            *vector["opencode1"]["counted_ids"].as_array().unwrap()
        );
    }
}
